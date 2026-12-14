use std::{
    collections::BTreeMap,
    fs,
    path::{Path, PathBuf},
};

use anyhow::{Context, Result};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::{controller::AdmissionDecision, executor::TaskResult, metrics::PressureSnapshot};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RunReport {
    pub run_id: String,
    pub mode: String,
    pub started_at: DateTime<Utc>,
    pub finished_at: Option<DateTime<Utc>>,
    pub deadline_at: DateTime<Utc>,
    pub status: String,
    pub total_tasks: usize,
    #[serde(default)]
    pub task_ids: Vec<String>,
    #[serde(default)]
    pub manifest_fingerprint: Option<String>,
    pub completed_tasks: usize,
    pub deadline_at_risk: bool,
    pub metrics: Vec<PressureSnapshot>,
    pub decisions: Vec<AdmissionDecision>,
    pub task_results: Vec<TaskResult>,
    pub errors: Vec<String>,
}

impl RunReport {
    pub fn new(
        run_id: String,
        mode: &str,
        started_at: DateTime<Utc>,
        deadline_at: DateTime<Utc>,
        task_ids: Vec<String>,
        manifest_fingerprint: String,
    ) -> Self {
        let total_tasks = task_ids.len();
        Self {
            run_id,
            mode: mode.into(),
            started_at,
            finished_at: None,
            deadline_at,
            status: "running".into(),
            total_tasks,
            task_ids,
            manifest_fingerprint: Some(manifest_fingerprint),
            completed_tasks: 0,
            deadline_at_risk: false,
            metrics: vec![],
            decisions: vec![],
            task_results: vec![],
            errors: vec![],
        }
    }
}

pub fn write(report: &RunReport, root: &Path, formats: &[String]) -> Result<Vec<PathBuf>> {
    let dir = root.join(&report.run_id);
    fs::create_dir_all(&dir)?;
    let mut written = Vec::new();
    if formats.iter().any(|f| f == "json") {
        let path = dir.join("report.json");
        fs::write(&path, serde_json::to_vec_pretty(report)?).context("write JSON report")?;
        written.push(path);
    }
    if formats.iter().any(|f| f == "html") {
        let data = serde_json::to_string_pretty(report)?
            .replace('&', "&amp;")
            .replace('<', "&lt;")
            .replace('>', "&gt;");
        let html = format!(
            "<!doctype html><html><head><meta charset=\"utf-8\"><title>WorkloadGuard {}</title><style>body{{font:16px system-ui;max-width:1000px;margin:40px auto;padding:0 20px;color:#17212b}}.ok{{color:#16794b}}.risk{{color:#b42318}}pre{{background:#f4f6f8;padding:20px;overflow:auto;border-radius:8px}}table{{border-collapse:collapse;width:100%;font-size:14px}}th,td{{text-align:left;padding:6px 8px;border-bottom:1px solid #d0d7de;vertical-align:top}}td.n{{text-align:right;font-variant-numeric:tabular-nums}}</style></head><body><h1>WorkloadGuard run {}</h1><p>Status: <strong class=\"{}\">{}</strong></p><p>{}/{} tasks completed · deadline risk: {}</p>{}<h2>Machine-readable detail</h2><pre>{}</pre></body></html>",
            report.run_id,
            report.run_id,
            if report.deadline_at_risk {
                "risk"
            } else {
                "ok"
            },
            report.status,
            report.completed_tasks,
            report.total_tasks,
            report.deadline_at_risk,
            task_table(report),
            data
        );
        let path = dir.join("report.html");
        fs::write(&path, html).context("write HTML report")?;
        written.push(path);
    }
    Ok(written)
}

fn escape(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
}

/// Buckets as "name 72%", largest first.
fn breakdown(map: &BTreeMap<String, u32>, samples: u32) -> String {
    let mut parts: Vec<_> = map.iter().collect();
    parts.sort_by(|a, b| b.1.cmp(a.1).then(a.0.cmp(b.0)));
    parts
        .iter()
        .map(|(k, v)| format!("{k} {:.0}%", **v as f64 * 100.0 / samples.max(1) as f64))
        .collect::<Vec<_>>()
        .join(", ")
}

fn task_table(report: &RunReport) -> String {
    let mut results: Vec<_> = report
        .task_results
        .iter()
        .filter(|r| !r.skipped_checkpointed)
        .collect();
    if results.is_empty() {
        return String::new();
    }
    results.sort_by_key(|r| (r.started_at, r.task_id.clone()));
    let mut html = String::from(
        "<h2>Tasks</h2><table><tr><th>Task</th><th>Started (UTC)</th><th>Rows</th><th>Seconds</th><th>Rows/s</th><th>Destination session</th><th>Source session</th><th>Reading</th></tr>",
    );
    for r in results {
        let seconds = r.duration_ms as f64 / 1000.0;
        let rate = if r.duration_ms > 0 {
            format!("{:.0}", r.rows_affected as f64 / seconds)
        } else {
            "-".into()
        };
        let (local, remote, verdict) = match &r.profile {
            Some(p) => (
                breakdown(&p.local, p.samples),
                breakdown(&p.remote, p.samples),
                p.verdict.clone(),
            ),
            None => ("-".into(), "-".into(), "not profiled".into()),
        };
        html.push_str(&format!(
            "<tr><td>{}</td><td>{}</td><td class=\"n\">{}</td><td class=\"n\">{:.1}</td><td class=\"n\">{}</td><td>{}</td><td>{}</td><td>{}</td></tr>",
            escape(&r.task_id),
            r.started_at.map_or("-".into(), |t| t.format("%H:%M:%S").to_string()),
            r.rows_affected,
            seconds,
            rate,
            escape(&local),
            escape(&remote),
            escape(&verdict),
        ));
    }
    html.push_str("</table>");
    html
}

pub fn load(root: &Path, run_id: &str) -> Result<RunReport> {
    let path = root.join(run_id).join("report.json");
    serde_json::from_slice(&fs::read(&path).with_context(|| format!("read {}", path.display()))?)
        .context("parse run report")
}
