use std::{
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
            "<!doctype html><html><head><meta charset=\"utf-8\"><title>WorkloadGuard {}</title><style>body{{font:16px system-ui;max-width:1000px;margin:40px auto;padding:0 20px;color:#17212b}}.ok{{color:#16794b}}.risk{{color:#b42318}}pre{{background:#f4f6f8;padding:20px;overflow:auto;border-radius:8px}}</style></head><body><h1>WorkloadGuard run {}</h1><p>Status: <strong class=\"{}\">{}</strong></p><p>{}/{} tasks completed · deadline risk: {}</p><h2>Machine-readable detail</h2><pre>{}</pre></body></html>",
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
            data
        );
        let path = dir.join("report.html");
        fs::write(&path, html).context("write HTML report")?;
        written.push(path);
    }
    Ok(written)
}

pub fn load(root: &Path, run_id: &str) -> Result<RunReport> {
    let path = root.join(run_id).join("report.json");
    serde_json::from_slice(&fs::read(&path).with_context(|| format!("read {}", path.display()))?)
        .context("parse run report")
}
