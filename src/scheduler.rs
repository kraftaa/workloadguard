use std::collections::{HashMap, HashSet};

use chrono::{DateTime, Duration, Utc};
use serde::{Deserialize, Serialize};

use crate::config::{Config, PartitionConfig};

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
        match w.partitions {
            Some(PartitionConfig::Year { start, end }) => {
                for year in start..end {
                    tasks.push(Task {
                        id: format!("{}:{year}", w.name),
                        workload: w.name.clone(),
                        sql_file: config.base_dir.join(&w.sql_file).display().to_string(),
                        partition_start: Some(format!("{year}-01-01")),
                        partition_end: Some(format!("{}-01-01", year + 1)),
                        estimated_seconds: w
                            .estimated_seconds_per_partition
                            .or(w.estimated_seconds)
                            .unwrap(),
                        deadline_at: deadline,
                        priority: w.priority.weight(),
                        depends_on: w.depends_on.clone(),
                    });
                }
            }
            None => tasks.push(Task {
                id: w.name.clone(),
                workload: w.name.clone(),
                sql_file: config.base_dir.join(&w.sql_file).display().to_string(),
                partition_start: None,
                partition_end: None,
                estimated_seconds: w
                    .estimated_seconds
                    .unwrap_or_else(|| w.estimated_seconds_per_partition.unwrap()),
                deadline_at: deadline,
                priority: w.priority.weight(),
                depends_on: w.depends_on.clone(),
            }),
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
