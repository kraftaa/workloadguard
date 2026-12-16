//! Comparison of the same workload run at several fixed concurrency levels.
//!
//! Each level is an ordinary run with `min = initial = max` concurrency. The summary shows
//! total throughput (does more concurrency help?) next to per-chunk throughput (does each
//! chunk slow down?), which together locate the point where extra chunks stop paying off.

use std::{fs, path::Path};

use anyhow::{Context, Result};
use chrono::Duration;
use serde::{Deserialize, Serialize};

use crate::reporting::RunReport;

/// A level must add at least this much total throughput over the previous recommended
/// level to be recommended itself.
pub const MIN_GAIN: f64 = 0.10;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LevelRun {
    pub level: usize,
    pub run_id: String,
    pub status: String,
    /// First chunk start to last chunk end; excludes connection setup.
    pub wall_seconds: f64,
    pub rows: u64,
    /// Sum of chunk durations.
    pub chunk_seconds: f64,
}

impl LevelRun {
    pub fn from_report(level: usize, report: &RunReport) -> Self {
        let tasks: Vec<_> = report
            .task_results
            .iter()
            .filter(|t| !t.skipped_checkpointed)
            .collect();
        let rows = tasks.iter().map(|t| t.rows_affected).sum();
        let chunk_seconds = tasks.iter().map(|t| t.duration_ms as f64 / 1000.0).sum();
        let spans: Vec<_> = tasks
            .iter()
            .filter_map(|t| {
                t.started_at
                    .map(|s| (s, s + Duration::milliseconds(t.duration_ms as i64)))
            })
            .collect();
        let wall_seconds = match (
            spans.iter().map(|s| s.0).min(),
            spans.iter().map(|s| s.1).max(),
        ) {
            (Some(start), Some(end)) => (end - start).num_milliseconds() as f64 / 1000.0,
            _ => report.finished_at.map_or(0.0, |f| {
                (f - report.started_at).num_milliseconds() as f64 / 1000.0
            }),
        };
        Self {
            level,
            run_id: report.run_id.clone(),
            status: report.status.clone(),
            wall_seconds,
            rows,
            chunk_seconds,
        }
    }
    pub fn total_rate(&self) -> f64 {
        ratio(self.rows as f64, self.wall_seconds)
    }
    pub fn per_chunk_rate(&self) -> f64 {
        ratio(self.rows as f64, self.chunk_seconds)
    }
}

fn ratio(a: f64, b: f64) -> f64 {
    if b > 0.0 { a / b } else { 0.0 }
}

fn median(mut values: Vec<f64>) -> f64 {
    if values.is_empty() {
        return 0.0;
    }
    values.sort_by(f64::total_cmp);
    let mid = values.len() / 2;
    if values.len().is_multiple_of(2) {
        (values[mid - 1] + values[mid]) / 2.0
    } else {
        values[mid]
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LevelSummary {
    pub level: usize,
    pub runs: usize,
    pub wall_seconds: f64,
    pub rows: u64,
    pub total_rows_per_second: f64,
    pub chunk_rows_per_second: f64,
    /// Chunk-seconds per wall-second: how many chunks really overlapped on average.
    pub avg_chunks_running: f64,
    /// Total throughput relative to the lowest level.
    pub speedup: f64,
    /// Per-chunk throughput relative to the lowest level; below 1 means chunks slow each other.
    pub chunk_speed_ratio: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SweepReport {
    pub sweep_id: String,
    pub runs: Vec<LevelRun>,
    pub levels: Vec<LevelSummary>,
    pub recommended_level: Option<usize>,
    pub recommendation: String,
}

/// Medians per level across repeats, relative to the lowest level.
pub fn summarize(sweep_id: String, runs: Vec<LevelRun>) -> SweepReport {
    let mut levels: Vec<usize> = runs.iter().map(|r| r.level).collect();
    levels.sort_unstable();
    levels.dedup();
    let mut summaries: Vec<LevelSummary> = levels
        .iter()
        .map(|&level| {
            let mine: Vec<_> = runs.iter().filter(|r| r.level == level).collect();
            LevelSummary {
                level,
                runs: mine.len(),
                wall_seconds: median(mine.iter().map(|r| r.wall_seconds).collect()),
                rows: mine.iter().map(|r| r.rows).max().unwrap_or(0),
                total_rows_per_second: median(mine.iter().map(|r| r.total_rate()).collect()),
                chunk_rows_per_second: median(mine.iter().map(|r| r.per_chunk_rate()).collect()),
                avg_chunks_running: median(
                    mine.iter()
                        .map(|r| ratio(r.chunk_seconds, r.wall_seconds))
                        .collect(),
                ),
                speedup: 1.0,
                chunk_speed_ratio: 1.0,
            }
        })
        .collect();
    if let Some(base) = summaries.first().cloned() {
        for s in &mut summaries {
            s.speedup = ratio(s.total_rows_per_second, base.total_rows_per_second);
            s.chunk_speed_ratio = ratio(s.chunk_rows_per_second, base.chunk_rows_per_second);
        }
    }
    let (recommended_level, recommendation) = recommend(&summaries);
    SweepReport {
        sweep_id,
        runs,
        levels: summaries,
        recommended_level,
        recommendation,
    }
}

/// The highest level reached by steps that each add at least `MIN_GAIN` total throughput.
fn recommend(levels: &[LevelSummary]) -> (Option<usize>, String) {
    let Some(first) = levels.first() else {
        return (None, "no completed levels".into());
    };
    let mut best = first;
    for next in &levels[1..] {
        if next.total_rows_per_second >= best.total_rows_per_second * (1.0 + MIN_GAIN) {
            best = next;
        } else {
            return (
                Some(best.level),
                format!(
                    "concurrency {}: going to {} adds {:+.0}% total throughput (under {:.0}%)",
                    best.level,
                    next.level,
                    (ratio(next.total_rows_per_second, best.total_rows_per_second) - 1.0) * 100.0,
                    MIN_GAIN * 100.0
                ),
            );
        }
    }
    let reason = if levels.len() == 1 {
        "only one level measured".to_string()
    } else {
        "every step added throughput; try higher levels".to_string()
    };
    (
        Some(best.level),
        format!("concurrency {}: {reason}", best.level),
    )
}

pub fn render_text(report: &SweepReport) -> String {
    let mut out = format!(
        "{:>5} {:>4} {:>9} {:>12} {:>12} {:>12} {:>8} {:>9}\n",
        "LEVEL", "RUNS", "WALL s", "ROWS", "TOTAL r/s", "CHUNK r/s", "SPEEDUP", "OVERLAP"
    );
    for s in &report.levels {
        out.push_str(&format!(
            "{:>5} {:>4} {:>9.1} {:>12} {:>12.0} {:>12.0} {:>7.2}x {:>9.1}\n",
            s.level,
            s.runs,
            s.wall_seconds,
            s.rows,
            s.total_rows_per_second,
            s.chunk_rows_per_second,
            s.speedup,
            s.avg_chunks_running
        ));
    }
    out.push_str(&format!("\nrecommended: {}\n", report.recommendation));
    out
}

pub fn write(report: &SweepReport, root: &Path) -> Result<Vec<std::path::PathBuf>> {
    let dir = root.join(&report.sweep_id);
    fs::create_dir_all(&dir)?;
    let json = dir.join("sweep.json");
    fs::write(&json, serde_json::to_vec_pretty(report)?).context("write sweep JSON")?;
    let txt = dir.join("sweep.txt");
    fs::write(&txt, render_text(report)).context("write sweep text")?;
    Ok(vec![json, txt])
}

#[cfg(test)]
mod tests {
    use super::*;

    fn run(level: usize, wall: f64, rows: u64, chunk_seconds: f64) -> LevelRun {
        LevelRun {
            level,
            run_id: format!("r{level}"),
            status: "completed".into(),
            wall_seconds: wall,
            rows,
            chunk_seconds,
        }
    }

    #[test]
    fn summarizes_knee_shaped_sweep() {
        // Synthetic knee-shaped scaling: total throughput rises while chunks slow down.
        let report = summarize(
            "s".into(),
            vec![
                run(1, 163.0, 30_400_000, 163.0),
                run(4, 94.5, 30_400_000, 265.0),
            ],
        );
        let four = &report.levels[1];
        assert!((four.speedup - 1.72).abs() < 0.01);
        assert!((four.chunk_speed_ratio - 0.615).abs() < 0.01);
        assert!((four.avg_chunks_running - 2.8).abs() < 0.05);
        assert_eq!(report.recommended_level, Some(4));
    }

    #[test]
    fn stops_at_the_knee() {
        let report = summarize(
            "s".into(),
            vec![
                run(1, 100.0, 1000, 100.0),
                run(2, 55.0, 1000, 110.0),
                run(4, 52.0, 1000, 208.0),
            ],
        );
        assert_eq!(report.recommended_level, Some(2));
        assert!(
            report
                .recommendation
                .starts_with("concurrency 2: going to 4 adds +6%")
        );
    }

    #[test]
    fn medians_across_repeats() {
        let report = summarize(
            "s".into(),
            vec![
                run(1, 10.0, 100, 10.0),
                run(1, 20.0, 100, 20.0),
                run(1, 12.0, 100, 12.0),
            ],
        );
        assert_eq!(report.levels[0].runs, 3);
        assert!((report.levels[0].wall_seconds - 12.0).abs() < 1e-9);
    }

    #[test]
    fn empty_sweep_has_no_recommendation() {
        assert_eq!(summarize("s".into(), vec![]).recommended_level, None);
    }
}
