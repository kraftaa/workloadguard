use anyhow::{Context, Result};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sqlx::{PgPool, Postgres, Transaction};

#[derive(Debug, Clone, Serialize, Deserialize, sqlx::FromRow)]
pub struct Checkpoint {
    pub run_id: String,
    pub task_id: String,
    pub workload: String,
    pub completed_at: DateTime<Utc>,
    pub rows_affected: i64,
    pub duration_ms: i64,
}

pub async fn ensure_schema(pool: &PgPool) -> Result<()> {
    sqlx::query("CREATE SCHEMA IF NOT EXISTS workloadguard")
        .execute(pool)
        .await?;
    sqlx::query("CREATE TABLE IF NOT EXISTS workloadguard.checkpoints (run_id text NOT NULL, task_id text NOT NULL, workload text NOT NULL, completed_at timestamptz NOT NULL DEFAULT now(), rows_affected bigint NOT NULL, duration_ms bigint NOT NULL, PRIMARY KEY(run_id, task_id))").execute(pool).await?;
    Ok(())
}

pub async fn completed(pool: &PgPool, run_id: &str) -> Result<Vec<Checkpoint>> {
    sqlx::query_as::<_, Checkpoint>("SELECT run_id, task_id, workload, completed_at, rows_affected, duration_ms FROM workloadguard.checkpoints WHERE run_id = $1 ORDER BY completed_at")
        .bind(run_id).fetch_all(pool).await.context("load checkpoints")
}

pub async fn record(
    tx: &mut Transaction<'_, Postgres>,
    run_id: &str,
    task_id: &str,
    workload: &str,
    rows: i64,
    duration_ms: i64,
) -> Result<()> {
    sqlx::query("INSERT INTO workloadguard.checkpoints (run_id, task_id, workload, rows_affected, duration_ms) VALUES ($1,$2,$3,$4,$5) ON CONFLICT (run_id,task_id) DO NOTHING")
        .bind(run_id).bind(task_id).bind(workload).bind(rows).bind(duration_ms).execute(&mut **tx).await?;
    Ok(())
}

pub async fn exists(
    tx: &mut Transaction<'_, Postgres>,
    run_id: &str,
    task_id: &str,
) -> Result<bool> {
    sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM workloadguard.checkpoints WHERE run_id = $1 AND task_id = $2)")
        .bind(run_id)
        .bind(task_id)
        .fetch_one(&mut **tx)
        .await
        .context("check task checkpoint")
}
