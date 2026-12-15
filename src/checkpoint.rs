use anyhow::{Context, Result, bail};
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
    sqlx::query("CREATE TABLE IF NOT EXISTS workloadguard.incremental_watermarks (workload text PRIMARY KEY, source_identity text NOT NULL, next_xid bigint NOT NULL CHECK (next_xid >= 0), updated_at timestamptz NOT NULL DEFAULT now())").execute(pool).await?;
    sqlx::query("CREATE TABLE IF NOT EXISTS workloadguard.incremental_batches (run_id text NOT NULL, workload text NOT NULL, source_identity text NOT NULL, lower_xid bigint NOT NULL CHECK (lower_xid >= 0), upper_xid bigint NOT NULL CHECK (upper_xid >= lower_xid), status text NOT NULL CHECK (status IN ('prepared', 'completed')), created_at timestamptz NOT NULL DEFAULT now(), completed_at timestamptz, PRIMARY KEY(run_id, workload))").execute(pool).await?;
    Ok(())
}

/// Advance the durable watermark in the same destination transaction as the
/// workload SQL and ordinary task checkpoint. The compare-and-set prevents a
/// stale or concurrent batch from overtaking another run.
pub async fn complete_xmin_batch(
    tx: &mut Transaction<'_, Postgres>,
    run_id: &str,
    workload: &str,
    lower_xid: i64,
    upper_xid: i64,
) -> Result<()> {
    let advanced = sqlx::query(
        "UPDATE workloadguard.incremental_watermarks AS w SET next_xid = $4, updated_at = now() FROM workloadguard.incremental_batches AS b WHERE b.run_id = $1 AND b.workload = $2 AND b.status = 'prepared' AND b.lower_xid = $3 AND b.upper_xid = $4 AND w.workload = b.workload AND w.source_identity = b.source_identity AND w.next_xid = b.lower_xid",
    )
    .bind(run_id)
    .bind(workload)
    .bind(lower_xid)
    .bind(upper_xid)
    .execute(&mut **tx)
    .await?;
    if advanced.rows_affected() != 1 {
        bail!(
            "xmin watermark for {workload} did not advance; the batch is missing, completed, or stale"
        );
    }
    let completed = sqlx::query("UPDATE workloadguard.incremental_batches SET status = 'completed', completed_at = now() WHERE run_id = $1 AND workload = $2 AND status = 'prepared'")
        .bind(run_id)
        .bind(workload)
        .execute(&mut **tx)
        .await?;
    if completed.rows_affected() != 1 {
        bail!("xmin batch for {workload} was not marked complete");
    }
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
