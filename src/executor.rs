use std::{
    fs,
    sync::Arc,
    time::{Duration, Instant},
};

use anyhow::{Context, Result, bail};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sqlx::{PgPool, postgres::PgPoolOptions};

use crate::{
    checkpoint,
    profile::{Profiler, TaskProfile},
    scheduler::Task,
};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TaskResult {
    pub task_id: String,
    pub rows_affected: u64,
    pub duration_ms: u64,
    #[serde(default)]
    pub skipped_checkpointed: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub started_at: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub profile: Option<TaskProfile>,
}

#[derive(Clone)]
pub struct Executor {
    pool: PgPool,
    statement_timeout: Duration,
    profiler: Option<Arc<Profiler>>,
}

impl Executor {
    pub async fn connect(
        dsn: &str,
        max_connections: usize,
        statement_timeout_seconds: u64,
    ) -> Result<Self> {
        let pool = PgPoolOptions::new()
            .max_connections(max_connections as u32 + 1)
            .acquire_timeout(Duration::from_secs(15))
            .connect(dsn)
            .await
            .context("connect to destination PostgreSQL")?;
        checkpoint::ensure_schema(&pool)
            .await
            .context("initialize checkpoint schema")?;
        Ok(Self {
            pool,
            statement_timeout: Duration::from_secs(statement_timeout_seconds),
            profiler: None,
        })
    }
    pub fn with_profiler(mut self, profiler: Arc<Profiler>) -> Self {
        self.profiler = Some(profiler);
        self
    }
    pub fn pool(&self) -> &PgPool {
        &self.pool
    }

    pub async fn execute(&self, run_id: &str, task: &Task) -> Result<TaskResult> {
        let template = fs::read_to_string(&task.sql_file)
            .with_context(|| format!("read {}", task.sql_file))?;
        let sql = render(&template, task, false)?;
        let mut tx = self.pool.begin().await?;
        let lock_key = advisory_key(&task.id);
        let locked: bool = sqlx::query_scalar("SELECT pg_try_advisory_xact_lock($1)")
            .bind(lock_key)
            .fetch_one(&mut *tx)
            .await?;
        if !locked {
            bail!("another run holds the partition lock for {}", task.id);
        }
        if checkpoint::exists(&mut tx, run_id, &task.id).await? {
            tx.rollback().await?;
            return Ok(TaskResult {
                task_id: task.id.clone(),
                rows_affected: 0,
                duration_ms: 0,
                skipped_checkpointed: true,
                started_at: None,
                profile: None,
            });
        }
        sqlx::query("SELECT set_config('statement_timeout', $1, true)")
            .bind(format!("{}ms", self.statement_timeout.as_millis()))
            .execute(&mut *tx)
            .await?;
        if let Some(profiler) = &self.profiler {
            // Session-level so a postgres_fdw connection opened later in this session (it
            // reads the setting when it connects, then is cached) carries the same name.
            let pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
                .fetch_one(&mut *tx)
                .await?;
            sqlx::query("SELECT set_config('postgres_fdw.application_name', $1, false)")
                .bind(profiler.app_name(pid))
                .execute(&mut *tx)
                .await?;
            profiler.register(&task.id, pid);
        }
        let started_at = Utc::now();
        let started = Instant::now();
        let result = sqlx::query(&sql).execute(&mut *tx).await;
        let profile = self.profiler.as_ref().and_then(|p| p.finish(&task.id));
        let result = result.with_context(|| format!("execute task {}", task.id))?;
        let duration_ms = started.elapsed().as_millis() as u64;
        checkpoint::record(
            &mut tx,
            run_id,
            &task.id,
            &task.workload,
            result.rows_affected() as i64,
            duration_ms as i64,
        )
        .await?;
        if let (Some(start), Some(end)) = (task.xmin_start, task.xmin_end) {
            checkpoint::complete_xmin_batch(&mut tx, run_id, &task.workload, start, end).await?;
        }
        tx.commit().await?;
        Ok(TaskResult {
            task_id: task.id.clone(),
            rows_affected: result.rows_affected(),
            duration_ms,
            skipped_checkpointed: false,
            started_at: Some(started_at),
            profile,
        })
    }
}

pub fn validate_task_sql(task: &Task) -> Result<()> {
    let template =
        fs::read_to_string(&task.sql_file).with_context(|| format!("read {}", task.sql_file))?;
    let rendered = render(&template, task, true)?;
    if rendered.trim().is_empty() {
        bail!("{} SQL is empty", task.id);
    }
    Ok(())
}

fn render(template: &str, task: &Task, allow_unresolved_xmin: bool) -> Result<String> {
    let mut sql = template.to_string();
    let has_tokens = sql.contains("{{partition_start}}") || sql.contains("{{partition_end}}");
    match (&task.partition_start, &task.partition_end) {
        (Some(start), Some(end)) => {
            let literal = |v: &str| -> Result<String> {
                if task.numeric_partition {
                    Ok(v.parse::<i64>()
                        .with_context(|| format!("{} has a non-integer bound {v:?}", task.id))?
                        .to_string())
                } else {
                    Ok(sql_literal(v))
                }
            };
            sql = sql
                .replace("{{partition_start}}", &literal(start)?)
                .replace("{{partition_end}}", &literal(end)?);
        }
        (None, None) if has_tokens => bail!(
            "{} uses partition placeholders but has no partition",
            task.id
        ),
        (None, None) => {}
        _ => bail!("{} has an incomplete partition", task.id),
    }
    let has_xmin_tokens = sql.contains("{{xmin_start}}") || sql.contains("{{xmin_end}}");
    match (task.xmin_start, task.xmin_end) {
        (Some(start), Some(end)) => {
            if start < 0 || end < start {
                bail!("{} has invalid xmin bounds {start}..{end}", task.id);
            }
            sql = sql
                .replace("{{xmin_start}}", &start.to_string())
                .replace("{{xmin_end}}", &end.to_string());
        }
        (None, None) if has_xmin_tokens && task.incremental_xmin && allow_unresolved_xmin => {
            sql = sql
                .replace("{{xmin_start}}", "0")
                .replace("{{xmin_end}}", "1");
        }
        (None, None) if has_xmin_tokens => {
            bail!(
                "{} uses xmin placeholders without a resolved xmin batch",
                task.id
            )
        }
        (None, None) => {}
        _ => bail!("{} has incomplete xmin bounds", task.id),
    }
    if sql.contains("{{") {
        bail!("{} contains an unsupported template token", task.id);
    }
    Ok(sql)
}

fn sql_literal(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}
fn advisory_key(name: &str) -> i64 {
    let mut h: u64 = 0xcbf29ce484222325;
    for b in name.as_bytes() {
        h ^= *b as u64;
        h = h.wrapping_mul(0x100000001b3);
    }
    h as i64
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Utc;
    fn task() -> Task {
        Task {
            id: "x:2024".into(),
            workload: "x".into(),
            sql_file: "x".into(),
            partition_start: Some("2024-01-01".into()),
            partition_end: Some("2025-01-01".into()),
            estimated_seconds: 1,
            deadline_at: Utc::now(),
            priority: 1,
            depends_on: vec![],
            numeric_partition: false,
            xmin_start: None,
            xmin_end: None,
            incremental_xmin: false,
        }
    }
    #[test]
    fn safely_renders_partition() {
        assert_eq!(
            render(
                "SELECT {{partition_start}}, {{partition_end}}",
                &task(),
                false
            )
            .unwrap(),
            "SELECT '2024-01-01', '2025-01-01'"
        );
    }
    #[test]
    fn renders_id_range_unquoted() {
        let mut t = task();
        t.partition_start = Some("0".into());
        t.partition_end = Some("1000".into());
        t.numeric_partition = true;
        assert_eq!(
            render(
                "WHERE id >= {{partition_start}} AND id < {{partition_end}}",
                &t,
                false,
            )
            .unwrap(),
            "WHERE id >= 0 AND id < 1000"
        );
        t.partition_end = Some("1; DROP TABLE x".into());
        assert!(render("{{partition_end}}", &t, false).is_err());
    }
    #[test]
    fn rejects_unknown_token() {
        assert!(render("SELECT {{oops}}", &task(), false).is_err());
    }
    #[test]
    fn accepts_non_partitioned_sql() {
        let mut t = task();
        t.partition_start = None;
        t.partition_end = None;
        assert_eq!(render("SELECT 1", &t, false).unwrap(), "SELECT 1");
    }
    #[test]
    fn renders_resolved_xmin_bounds() {
        let mut t = task();
        t.partition_start = None;
        t.partition_end = None;
        t.incremental_xmin = true;
        t.xmin_start = Some(42);
        t.xmin_end = Some(84);
        assert_eq!(
            render(
                "WHERE source_xmin >= {{xmin_start}} AND source_xmin < {{xmin_end}}",
                &t,
                false,
            )
            .unwrap(),
            "WHERE source_xmin >= 42 AND source_xmin < 84"
        );
    }
    #[test]
    fn unresolved_xmin_is_validation_only() {
        let mut t = task();
        t.partition_start = None;
        t.partition_end = None;
        t.incremental_xmin = true;
        assert!(render("SELECT {{xmin_start}}, {{xmin_end}}", &t, false).is_err());
        assert_eq!(
            render("SELECT {{xmin_start}}, {{xmin_end}}", &t, true).unwrap(),
            "SELECT 0, 1"
        );
    }
}
