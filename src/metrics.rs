use std::time::Duration;

use anyhow::{Context, Result};
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sqlx::{PgPool, postgres::PgPoolOptions};

use crate::config::SourceConfig;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PressureSnapshot {
    pub observed_at: DateTime<Utc>,
    pub cpu_percent: Option<f64>,
    pub replication_lag_seconds: Option<f64>,
    pub read_latency_ms: Option<f64>,
    pub active_sessions: i64,
    pub waiting_sessions: i64,
    pub total_connections: i64,
    pub max_connections: i64,
}

impl PressureSnapshot {
    pub fn age_seconds(&self, now: DateTime<Utc>) -> i64 {
        (now - self.observed_at).num_seconds().max(0)
    }
    pub fn connection_percent(&self) -> f64 {
        if self.max_connections <= 0 {
            100.0
        } else {
            self.total_connections as f64 * 100.0 / self.max_connections as f64
        }
    }
}

#[async_trait]
pub trait PressureCollector: Send + Sync {
    async fn collect(&self) -> Result<PressureSnapshot>;
}

pub struct PostgresCollector {
    pool: PgPool,
    source: SourceConfig,
}

impl PostgresCollector {
    pub async fn connect(source: SourceConfig) -> Result<Self> {
        let pool = PgPoolOptions::new()
            .max_connections(2)
            .acquire_timeout(Duration::from_secs(10))
            .connect(&source.connection)
            .await
            .context("connect to source PostgreSQL")?;
        Ok(Self { pool, source })
    }

    async fn optional_scalar(&self, query: &Option<String>) -> Result<Option<f64>> {
        match query {
            Some(sql) => Ok(Some(
                sqlx::query_scalar::<_, f64>(sql)
                    .fetch_one(&self.pool)
                    .await
                    .context("run custom metric query")?,
            )),
            None => Ok(None),
        }
    }
}

#[async_trait]
impl PressureCollector for PostgresCollector {
    async fn collect(&self) -> Result<PressureSnapshot> {
        let row: (i64, i64, i64, i64) = sqlx::query_as(
            "SELECT count(*) FILTER (WHERE pid <> pg_backend_pid() AND state = 'active')::bigint, \
                    count(*) FILTER (WHERE pid <> pg_backend_pid() AND state = 'active' AND wait_event IS NOT NULL)::bigint, \
                    count(*) FILTER (WHERE pid <> pg_backend_pid())::bigint, \
                    current_setting('max_connections')::bigint \
             FROM pg_stat_activity"
        ).fetch_one(&self.pool).await.context("collect pg_stat_activity metrics")?;
        Ok(PressureSnapshot {
            observed_at: Utc::now(),
            cpu_percent: self
                .optional_scalar(&self.source.metrics.cpu_percent_query)
                .await?,
            replication_lag_seconds: self
                .optional_scalar(&self.source.metrics.replication_lag_seconds_query)
                .await?,
            read_latency_ms: self
                .optional_scalar(&self.source.metrics.read_latency_ms_query)
                .await?,
            active_sessions: row.0,
            waiting_sessions: row.1,
            total_connections: row.2,
            max_connections: row.3,
        })
    }
}

#[derive(Clone)]
pub struct StaticCollector {
    snapshot: PressureSnapshot,
    refresh_timestamp: bool,
}
impl StaticCollector {
    pub fn new(snapshot: PressureSnapshot, refresh_timestamp: bool) -> Self {
        Self {
            snapshot,
            refresh_timestamp,
        }
    }
}
#[async_trait]
impl PressureCollector for StaticCollector {
    async fn collect(&self) -> Result<PressureSnapshot> {
        let mut snapshot = self.snapshot.clone();
        if self.refresh_timestamp {
            snapshot.observed_at = Utc::now();
        }
        Ok(snapshot)
    }
}
