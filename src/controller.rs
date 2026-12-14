use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::{
    config::{ExecutionConfig, ProtectionConfig, RequiredMetric},
    metrics::PressureSnapshot,
};

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum DecisionReason {
    MetricsStale,
    MetricsMissing,
    HardLimit,
    UnderPressure,
    SpareCapacity,
    Cooldown,
    Stable,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AdmissionDecision {
    pub observed_at: DateTime<Utc>,
    pub previous_limit: usize,
    pub allowed_concurrency: usize,
    pub reason: DecisionReason,
    pub detail: String,
}

pub struct Controller {
    protection: ProtectionConfig,
    execution: ExecutionConfig,
    allowed: usize,
    last_change: Option<DateTime<Utc>>,
}

impl Controller {
    pub fn new(protection: ProtectionConfig, execution: ExecutionConfig) -> Self {
        let allowed = execution.initial_concurrency;
        Self {
            protection,
            execution,
            allowed,
            last_change: None,
        }
    }
    pub fn allowed(&self) -> usize {
        self.allowed
    }
    pub fn evaluate(&mut self, m: &PressureSnapshot, now: DateTime<Utc>) -> AdmissionDecision {
        let previous = self.allowed;
        let age = m.age_seconds(now);
        let future = m.observed_at > now + chrono::Duration::seconds(5);
        let stale = age > self.protection.max_metrics_age_seconds || future;
        let missing_required =
            self.protection
                .required_metrics
                .iter()
                .any(|required| match required {
                    RequiredMetric::CpuPercent => m.cpu_percent.is_none(),
                    RequiredMetric::ReplicationLagSeconds => m.replication_lag_seconds.is_none(),
                });
        let cpu_hard = m
            .cpu_percent
            .is_some_and(|v| v >= self.protection.cpu_hard_limit_percent);
        let lag_hard = m
            .replication_lag_seconds
            .is_some_and(|v| v >= self.protection.max_replication_lag_seconds);
        let connections_hard = m.connection_percent() >= 90.0;
        let under_pressure = m
            .cpu_percent
            .is_some_and(|v| v >= self.protection.cpu_target_percent)
            || m.active_sessions >= self.protection.active_sessions_target
            || m.waiting_sessions > 0;
        let spare = m
            .cpu_percent
            .map(|v| v < self.protection.cpu_target_percent * 0.8)
            .unwrap_or(m.active_sessions < self.protection.active_sessions_target / 2)
            && m.waiting_sessions == 0
            && m.connection_percent() < 70.0;
        let cooldown = self
            .last_change
            .is_some_and(|t| (now - t).num_seconds() < self.execution.cooldown_seconds as i64);

        let (reason, detail) = if missing_required && self.protection.fail_closed {
            self.allowed = 0;
            (
                DecisionReason::MetricsMissing,
                "required CPU or replication-lag metric is unavailable".into(),
            )
        } else if stale && self.protection.fail_closed {
            self.allowed = 0;
            let detail = if future {
                "metrics timestamp is in the future".into()
            } else {
                format!("metrics are {age}s old")
            };
            (DecisionReason::MetricsStale, detail)
        } else if cpu_hard || lag_hard || connections_hard {
            self.allowed = 0;
            (
                DecisionReason::HardLimit,
                "a configured hard protection limit was reached".into(),
            )
        } else if under_pressure {
            self.allowed = (self.allowed / 2).max(self.execution.min_concurrency);
            (
                DecisionReason::UnderPressure,
                "pressure detected; multiplicative decrease".into(),
            )
        } else if spare && !cooldown {
            self.allowed = (self.allowed + 1)
                .min(self.execution.max_concurrency)
                .min(self.protection.max_extraction_connections);
            (
                DecisionReason::SpareCapacity,
                "spare capacity detected; additive increase".into(),
            )
        } else if cooldown {
            (
                DecisionReason::Cooldown,
                "waiting for cooldown before increasing".into(),
            )
        } else {
            (DecisionReason::Stable, "no control limit change".into())
        };
        if self.allowed != previous {
            self.last_change = Some(now);
        }
        AdmissionDecision {
            observed_at: now,
            previous_limit: previous,
            allowed_concurrency: self.allowed,
            reason,
            detail,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn configs() -> (ProtectionConfig, ExecutionConfig) {
        (
            ProtectionConfig {
                cpu_target_percent: 60.,
                cpu_hard_limit_percent: 80.,
                max_replication_lag_seconds: 10.,
                max_extraction_connections: 8,
                max_metrics_age_seconds: 120,
                fail_closed: true,
                active_sessions_target: 20,
                required_metrics: vec![
                    RequiredMetric::CpuPercent,
                    RequiredMetric::ReplicationLagSeconds,
                ],
            },
            ExecutionConfig {
                deadline_minutes: 300,
                min_concurrency: 1,
                max_concurrency: 8,
                initial_concurrency: 4,
                cooldown_seconds: 0,
                metrics_interval_seconds: 1,
                statement_timeout_seconds: 60,
            },
        )
    }
    fn metric(cpu: f64) -> PressureSnapshot {
        PressureSnapshot {
            observed_at: Utc::now(),
            cpu_percent: Some(cpu),
            replication_lag_seconds: Some(0.),
            read_latency_ms: None,
            active_sessions: 1,
            waiting_sessions: 0,
            total_connections: 5,
            max_connections: 100,
        }
    }
    #[test]
    fn hard_limit_closes_admission() {
        let (p, e) = configs();
        let mut c = Controller::new(p, e);
        let m = metric(90.);
        let d = c.evaluate(&m, m.observed_at);
        assert_eq!(d.allowed_concurrency, 0);
        assert_eq!(d.reason, DecisionReason::HardLimit);
    }
    #[test]
    fn aimd_decreases_then_increases() {
        let (p, e) = configs();
        let mut c = Controller::new(p, e);
        let m = metric(65.);
        assert_eq!(c.evaluate(&m, m.observed_at).allowed_concurrency, 2);
        let m2 = metric(10.);
        assert_eq!(c.evaluate(&m2, m2.observed_at).allowed_concurrency, 3);
    }
    #[test]
    fn future_metrics_close_admission() {
        let (p, e) = configs();
        let mut c = Controller::new(p, e);
        let m = metric(10.);
        let now = m.observed_at - chrono::Duration::minutes(1);
        let d = c.evaluate(&m, now);
        assert_eq!(d.allowed_concurrency, 0);
        assert_eq!(d.reason, DecisionReason::MetricsStale);
    }
    #[test]
    fn missing_required_metrics_close_admission() {
        let (p, e) = configs();
        let mut c = Controller::new(p, e);
        let mut m = metric(10.);
        m.cpu_percent = None;
        let d = c.evaluate(&m, m.observed_at);
        assert_eq!(d.allowed_concurrency, 0);
        assert_eq!(d.reason, DecisionReason::MetricsMissing);
    }
}
