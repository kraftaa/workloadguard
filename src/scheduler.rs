use std::collections::{HashMap, HashSet};

use chrono::{DateTime, Duration, Utc};
use serde::{Deserialize, Serialize};

use crate::config::{Config, PartitionConfig, id_chunks, month_starts};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Task {
    pub id: String,
    pub workload: String,
    pub sql_file: String,
    pub partition_start: Option<String>,
    pub partition_end: Option<String>,
    pub estimated_seconds: u64,
    pub deadline_at: DateTime<Utc>,
    pub priority: i32,
    pub depends_on: Vec<String>,
    /// Partition bounds are integers and render unquoted.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub numeric_partition: bool,
    /// Resolved at run start from a safe source snapshot and durable destination state.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub xmin_start: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub xmin_end: Option<i64>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub incremental_xmin: bool,
}

impl Task {
    pub fn slack_seconds(&self, now: DateTime<Utc>) -> i64 {
        (self.deadline_at - now).num_seconds() - self.estimated_seconds as i64
    }
}

pub fn expand(config: &Config, started_at: DateTime<Utc>) -> Vec<Task> {
    let mut tasks = Vec::new();
    for w in &config.workloads {
        let deadline = started_at
            + Duration::minutes(
                w.deadline_minutes
                    .unwrap_or(config.execution.deadline_minutes) as i64,
            );
        let task = |id: String, bounds: Option<(String, String)>, numeric: bool| Task {
            id,
            workload: w.name.clone(),
            sql_file: config.base_dir.join(&w.sql_file).display().to_string(),
            partition_start: bounds.as_ref().map(|b| b.0.clone()),
            partition_end: bounds.map(|b| b.1),
            estimated_seconds: if w.partitions.is_some() {
                w.estimated_seconds_per_partition.or(w.estimated_seconds)
            } else {
                w.estimated_seconds.or(w.estimated_seconds_per_partition)
            }
            .unwrap(),
            deadline_at: deadline,
            priority: w.priority.weight(),
            depends_on: w.depends_on.clone(),
            numeric_partition: numeric,
            xmin_start: None,
            xmin_end: None,
            incremental_xmin: w.incremental.is_some(),
        };
        match &w.partitions {
            Some(PartitionConfig::Year { start, end }) => {
                for year in *start..*end {
                    tasks.push(task(
                        format!("{}:{year}", w.name),
                        Some((format!("{year}-01-01"), format!("{}-01-01", year + 1))),
                        false,
                    ));
                }
            }
            Some(PartitionConfig::Month { start, end }) => {
                let months = month_starts(start, end).expect("validated month range");
                let mut bounds: Vec<_> = months.iter().map(|m| m.to_string()).collect();
                bounds.push(format!("{end}-01"));
                for (month, pair) in months.iter().zip(bounds.windows(2)) {
                    tasks.push(task(
                        format!("{}:{}", w.name, month.format("%Y-%m")),
                        Some((pair[0].clone(), pair[1].clone())),
                        false,
                    ));
                }
            }
            Some(PartitionConfig::IdRange { start, end, step }) => {
                for (lo, hi) in id_chunks(*start, *end, *step) {
                    tasks.push(task(
                        format!("{}:{lo}-{hi}", w.name),
                        Some((lo.to_string(), hi.to_string())),
                        true,
                    ));
                }
            }
            None => tasks.push(task(w.name.clone(), None, false)),
        }
    }
    tasks
}

pub fn ready<'a>(
    tasks: &'a [Task],
    completed: &HashSet<String>,
    running: &HashSet<String>,
    now: DateTime<Utc>,
) -> Vec<&'a Task> {
    let complete_workloads: HashSet<_> = tasks
        .iter()
        .filter(|t| completed.contains(&t.id))
        .map(|t| t.workload.as_str())
        .collect();
    let workload_counts: HashMap<_, _> = tasks.iter().fold(HashMap::new(), |mut m, t| {
        *m.entry(t.workload.as_str()).or_insert(0usize) += 1;
        m
    });
    let completed_counts: HashMap<_, _> =
        tasks
            .iter()
            .filter(|t| completed.contains(&t.id))
            .fold(HashMap::new(), |mut m, t| {
                *m.entry(t.workload.as_str()).or_insert(0usize) += 1;
                m
            });
    let fully_complete = |name: &str| {
        complete_workloads.contains(name) && completed_counts.get(name) == workload_counts.get(name)
    };
    let mut candidates: Vec<_> = tasks
        .iter()
        .filter(|t| {
            !completed.contains(&t.id)
                && !running.contains(&t.id)
                && t.depends_on.iter().all(|d| fully_complete(d))
        })
        .collect();
    candidates.sort_by_key(|t| (t.slack_seconds(now), -t.priority, t.id.as_str()));
    candidates
}

pub fn projected_completion_seconds(tasks: &[Task], concurrency: usize) -> Option<u64> {
    if concurrency == 0 {
        return None;
    }
    let total: u64 = tasks.iter().map(|t| t.estimated_seconds).sum();
    Some(total.div_ceil(concurrency as u64))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn projection_handles_closed_admission() {
        assert_eq!(projected_completion_seconds(&[], 0), None);
    }
}
