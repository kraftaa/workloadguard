//! Wait-event sampling for running tasks.
//!
//! Each task's destination session sets `postgres_fdw.application_name` to
//! `wg:<run tag>:<local pid>`, so the postgres_fdw connection it opens on the source can be matched back to the task.
//! Sampling `pg_stat_activity` on both sides at a fixed interval shows where a copy spends
//! its time: remote reading/sending, the link, local conversion/insert, or local writes.

use std::{
    collections::{BTreeMap, HashMap},
    sync::Mutex,
    time::Duration,
};

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use sqlx::{PgPool, postgres::PgPoolOptions};

/// Prefix of the `application_name` the source sees for a task's postgres_fdw connection.
/// The full name is `wg:<run tag>:<local pid>`; the run tag keeps concurrent runs against a
/// shared source from matching each other's sessions.
pub const APP_NAME_PREFIX: &str = "wg:";

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct TaskProfile {
    pub samples: u32,
    /// Destination session state per sample, by bucket.
    pub local: BTreeMap<String, u32>,
    /// Source (postgres_fdw remote) session state per sample, by bucket.
    pub remote: BTreeMap<String, u32>,
    #[serde(default)]
    pub verdict: String,
}

impl TaskProfile {
    fn share(map: &BTreeMap<String, u32>, total: u32, buckets: &[&str]) -> f64 {
        if total == 0 {
            return 0.0;
        }
        buckets
            .iter()
            .map(|b| *map.get(*b).unwrap_or(&0) as f64)
            .sum::<f64>()
            / total as f64
    }
    pub fn local_share(&self, buckets: &[&str]) -> f64 {
        Self::share(&self.local, self.samples, buckets)
    }
    pub fn remote_share(&self, buckets: &[&str]) -> f64 {
        Self::share(&self.remote, self.samples, buckets)
    }
}

/// Bucket for the destination session running the task's SQL.
pub fn classify_local(
    state: Option<&str>,
    wait_type: Option<&str>,
    wait: Option<&str>,
) -> &'static str {
    let wal = wait.is_some_and(|w| w.starts_with("WAL"));
    match state {
        None => "not_visible",
        Some("active") => match wait_type {
            None => "cpu",
            // postgres_fdw waits for the remote result as an Extension wait
            // (`PostgresFdwGetResult` on PG17+, plain `Extension` before).
            Some("Extension") => "waiting_on_remote",
            Some("IO" | "LWLock") if wal => "wal_write",
            Some("IO") => "disk_io",
            Some("Lock" | "LWLock" | "BufferPin") => "lock",
            _ => "other",
        },
        Some(_) => "other",
    }
}

/// Bucket for the source session postgres_fdw opened for the task.
pub fn classify_remote(
    found: bool,
    state: Option<&str>,
    wait_type: Option<&str>,
    wait: Option<&str>,
) -> &'static str {
    if !found {
        return "not_connected";
    }
    match state {
        None => "not_visible",
        Some("active") => match (wait_type, wait) {
            (None, _) => "cpu",
            (Some("Client"), Some("ClientWrite")) => "blocked_sending",
            (Some("IO"), _) => "disk_io",
            (Some("Lock" | "LWLock" | "BufferPin"), _) => "lock",
            _ => "other",
        },
        // postgres_fdw reads through a cursor; between FETCHes the remote sits idle in
        // its transaction while the local side processes the previous batch.
        Some("idle in transaction") => "waiting_for_fetch",
        Some("idle") => "idle",
        Some(_) => "other",
    }
}

/// Below this many samples a verdict is marked low confidence: wait events are point
/// samples, and a short task's split moves noticeably between identical runs.
pub const CONFIDENT_SAMPLES: u32 = 30;

/// One-line, plain-language reading of where the task spent its time.
pub fn diagnose(p: &TaskProfile) -> String {
    let verdict = read_waits(p);
    if p.samples >= 3 && p.samples < CONFIDENT_SAMPLES {
        format!("{verdict} (low confidence: {} samples)", p.samples)
    } else {
        verdict
    }
}

fn read_waits(p: &TaskProfile) -> String {
    if p.samples < 3 {
        return format!("too short to diagnose ({} samples)", p.samples);
    }
    let waiting_remote = p.local_share(&["waiting_on_remote"]);
    let local_cpu = p.local_share(&["cpu"]);
    let local_writes = p.local_share(&["wal_write", "disk_io"]);
    let local_lock = p.local_share(&["lock"]);
    let remote_seen = 1.0 - p.remote_share(&["not_connected", "not_visible"]);
    if waiting_remote >= 0.5 {
        if remote_seen < 0.5 {
            return "waiting on the source, but its session was not visible: check that the \
                    source DSN is the same instance the FDW server uses, and that the monitoring \
                    role can read other sessions' activity"
                .into();
        }
        let candidates = [
            (
                p.remote_share(&["cpu"]),
                "source CPU: reading and converting rows to send",
            ),
            (p.remote_share(&["disk_io"]), "source disk reads"),
            (
                p.remote_share(&["blocked_sending"]),
                "network: source is waiting to send",
            ),
            (p.remote_share(&["lock"]), "lock waits on the source"),
        ];
        // The source idle between FETCHes while the destination waits on it means the time
        // is in transit: per-FETCH round trips, not either server's work.
        if p.remote_share(&["waiting_for_fetch"]) >= 0.5 {
            return "round trips: the destination waits on the link while the source sits idle \
                    between fetches (network latency per FETCH; a larger fetch_size helps here)"
                .into();
        }
        let (share, label) = candidates
            .into_iter()
            .max_by(|a, b| a.0.total_cmp(&b.0))
            .unwrap();
        return if share >= 0.3 {
            format!("source is the limit: {label}")
        } else {
            "source is the limit, cause unclear from wait events".into()
        };
    }
    if local_cpu >= 0.5 {
        return "destination CPU is the limit: converting and inserting rows".into();
    }
    if local_writes >= 0.4 {
        return "destination disk writes are the limit (WAL / data files)".into();
    }
    if local_lock >= 0.3 {
        return "lock waits on the destination".into();
    }
    if p.remote_share(&["waiting_for_fetch"]) >= 0.6 {
        return format!(
            "destination is the limit (source idle between fetches): CPU {:.0}%, writes {:.0}%",
            local_cpu * 100.0,
            local_writes * 100.0
        );
    }
    "mixed: no single cause above the thresholds".into()
}

struct Tracking {
    pid: i32,
    profile: TaskProfile,
}

pub struct Profiler {
    local: PgPool,
    remote: PgPool,
    /// `wg:<run tag>:`
    name_prefix: String,
    tracked: Mutex<HashMap<String, Tracking>>,
}

/// `(state, wait_event_type, wait_event)` from `pg_stat_activity`.
type ActivityRow = (Option<String>, Option<String>, Option<String>);
/// An `ActivityRow` with the column that identifies its session in front.
type KeyedActivity<K> = (K, Option<String>, Option<String>, Option<String>);

impl Profiler {
    /// `run_tag` must be alphanumeric so it can't act as a LIKE wildcard.
    pub async fn connect(local_dsn: &str, remote_dsn: &str, run_tag: &str) -> Result<Self> {
        anyhow::ensure!(
            !run_tag.is_empty() && run_tag.chars().all(|c| c.is_ascii_alphanumeric()),
            "profiler run tag must be alphanumeric"
        );
        let pool = |dsn: &str| {
            PgPoolOptions::new()
                .max_connections(1)
                .acquire_timeout(Duration::from_secs(10))
                .connect_lazy(dsn)
        };
        Ok(Self {
            local: pool(local_dsn).context("profiler destination connection")?,
            remote: pool(remote_dsn).context("profiler source connection")?,
            name_prefix: format!("{APP_NAME_PREFIX}{run_tag}:"),
            tracked: Mutex::new(HashMap::new()),
        })
    }

    /// `application_name` for the postgres_fdw connection of the session with this pid.
    pub fn app_name(&self, pid: i32) -> String {
        format!("{}{pid}", self.name_prefix)
    }

    pub fn register(&self, task_id: &str, pid: i32) {
        self.tracked.lock().unwrap().insert(
            task_id.to_string(),
            Tracking {
                pid,
                profile: TaskProfile::default(),
            },
        );
    }

    pub fn finish(&self, task_id: &str) -> Option<TaskProfile> {
        let mut profile = self.tracked.lock().unwrap().remove(task_id)?.profile;
        profile.verdict = diagnose(&profile);
        Some(profile)
    }

    /// Take one sample of every tracked task. A failed source query still records the
    /// local side and counts the remote side as `sample_failed`.
    pub async fn sample(&self) -> Result<()> {
        let pids: Vec<i32> = self
            .tracked
            .lock()
            .unwrap()
            .values()
            .map(|t| t.pid)
            .collect();
        if pids.is_empty() {
            return Ok(());
        }
        let local: HashMap<i32, ActivityRow> = sqlx::query_as::<_, KeyedActivity<i32>>(
            "SELECT pid, state, wait_event_type, wait_event FROM pg_stat_activity WHERE pid = ANY($1)",
        )
        .bind(&pids)
        .fetch_all(&self.local)
        .await
        .context("sample destination pg_stat_activity")?
        .into_iter()
        .map(|(pid, s, t, w)| (pid, (s, t, w)))
        .collect();
        let remote = self.remote_sessions().await;

        let mut tracked = self.tracked.lock().unwrap();
        for t in tracked.values_mut() {
            t.profile.samples += 1;
            let l = local.get(&t.pid);
            let local_bucket = match l {
                Some((s, ty, w)) => classify_local(s.as_deref(), ty.as_deref(), w.as_deref()),
                None => "not_visible",
            };
            let remote_bucket = match &remote {
                Ok(sessions) => match sessions.get(&t.pid) {
                    Some((s, ty, w)) => {
                        classify_remote(true, s.as_deref(), ty.as_deref(), w.as_deref())
                    }
                    None => classify_remote(false, None, None, None),
                },
                Err(_) => "sample_failed",
            };
            *t.profile.local.entry(local_bucket.into()).or_default() += 1;
            *t.profile.remote.entry(remote_bucket.into()).or_default() += 1;
        }
        drop(tracked);
        remote.map(|_| ())
    }

    /// Source sessions opened by postgres_fdw for tracked tasks, keyed by local pid.
    /// When one task has several (several foreign servers), the active one wins.
    async fn remote_sessions(&self) -> Result<HashMap<i32, ActivityRow>> {
        let rows: Vec<KeyedActivity<String>> = sqlx::query_as(
            "SELECT application_name, state, wait_event_type, wait_event FROM pg_stat_activity \
             WHERE application_name LIKE $1",
        )
        .bind(format!("{}%", self.name_prefix))
        .fetch_all(&self.remote)
        .await
        .context("sample source pg_stat_activity")?;
        let mut sessions: HashMap<i32, ActivityRow> = HashMap::new();
        for (name, s, t, w) in rows {
            let Some(pid) = name
                .strip_prefix(self.name_prefix.as_str())
                .and_then(|p| p.parse::<i32>().ok())
            else {
                continue;
            };
            let active = s.as_deref() == Some("active");
            let replace = sessions
                .get(&pid)
                .is_none_or(|existing| active && existing.0.as_deref() != Some("active"));
            if replace {
                sessions.insert(pid, (s, t, w));
            }
        }
        Ok(sessions)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Counts are scaled by `scale`, so tests read as proportions of `samples`.
    fn scaled(
        scale: u32,
        samples: u32,
        local: &[(&str, u32)],
        remote: &[(&str, u32)],
    ) -> TaskProfile {
        TaskProfile {
            samples: samples * scale,
            local: local
                .iter()
                .map(|(k, v)| (k.to_string(), v * scale))
                .collect(),
            remote: remote
                .iter()
                .map(|(k, v)| (k.to_string(), v * scale))
                .collect(),
            verdict: String::new(),
        }
    }

    /// Enough samples for a confident verdict.
    fn profile(samples: u32, local: &[(&str, u32)], remote: &[(&str, u32)]) -> TaskProfile {
        scaled(10, samples, local, remote)
    }

    #[test]
    fn classifies_local_waits() {
        assert_eq!(classify_local(Some("active"), None, None), "cpu");
        assert_eq!(
            classify_local(
                Some("active"),
                Some("Extension"),
                Some("PostgresFdwGetResult")
            ),
            "waiting_on_remote"
        );
        assert_eq!(
            classify_local(Some("active"), Some("IO"), Some("WALSync")),
            "wal_write"
        );
        assert_eq!(
            classify_local(Some("active"), Some("LWLock"), Some("WALWrite")),
            "wal_write"
        );
        assert_eq!(
            classify_local(Some("active"), Some("IO"), Some("DataFileExtend")),
            "disk_io"
        );
        assert_eq!(classify_local(None, None, None), "not_visible");
    }

    #[test]
    fn classifies_remote_waits() {
        assert_eq!(classify_remote(false, None, None, None), "not_connected");
        assert_eq!(classify_remote(true, Some("active"), None, None), "cpu");
        assert_eq!(
            classify_remote(true, Some("active"), Some("Client"), Some("ClientWrite")),
            "blocked_sending"
        );
        assert_eq!(
            classify_remote(true, Some("idle in transaction"), None, None),
            "waiting_for_fetch"
        );
    }

    #[test]
    fn diagnoses_source_cpu() {
        let p = profile(
            10,
            &[("waiting_on_remote", 8), ("cpu", 2)],
            &[("cpu", 7), ("waiting_for_fetch", 3)],
        );
        assert_eq!(
            diagnose(&p),
            "source is the limit: source CPU: reading and converting rows to send"
        );
    }

    #[test]
    fn diagnoses_destination_cpu() {
        let p = profile(
            10,
            &[("cpu", 7), ("waiting_on_remote", 3)],
            &[("waiting_for_fetch", 7), ("cpu", 3)],
        );
        assert_eq!(
            diagnose(&p),
            "destination CPU is the limit: converting and inserting rows"
        );
    }

    #[test]
    fn idle_source_points_at_destination() {
        let p = profile(
            10,
            &[("cpu", 4), ("wal_write", 3), ("waiting_on_remote", 3)],
            &[("waiting_for_fetch", 9), ("cpu", 1)],
        );
        assert_eq!(
            diagnose(&p),
            "destination is the limit (source idle between fetches): CPU 40%, writes 30%"
        );
    }

    #[test]
    fn idle_source_with_waiting_destination_is_round_trips() {
        let p = profile(
            10,
            &[("waiting_on_remote", 7), ("cpu", 3)],
            &[("waiting_for_fetch", 8), ("cpu", 2)],
        );
        assert!(diagnose(&p).starts_with("round trips:"));
    }

    #[test]
    fn flags_invisible_source() {
        let p = profile(
            10,
            &[("waiting_on_remote", 9), ("cpu", 1)],
            &[("not_connected", 10)],
        );
        assert!(diagnose(&p).starts_with("waiting on the source, but its session was not visible"));
    }

    #[test]
    fn few_samples_are_marked_low_confidence() {
        let p = scaled(
            1,
            10,
            &[("cpu", 8), ("wal_write", 2)],
            &[("waiting_for_fetch", 10)],
        );
        assert_eq!(
            diagnose(&p),
            "destination CPU is the limit: converting and inserting rows (low confidence: 10 samples)"
        );
    }

    #[test]
    fn short_tasks_are_not_diagnosed() {
        assert_eq!(
            diagnose(&scaled(1, 2, &[("cpu", 2)], &[])),
            "too short to diagnose (2 samples)"
        );
    }
}
