use std::collections::HashMap;

use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize};
use sqlx::{PgPool, postgres::PgPoolOptions};

use crate::{
    config::{Config, IncrementalConfig, WorkloadConfig},
    scheduler::Task,
};

#[derive(Debug, Clone, Serialize, Deserialize, sqlx::FromRow)]
pub struct XminBatch {
    pub workload: String,
    pub source_identity: String,
    pub lower_xid: i64,
    pub upper_xid: i64,
    pub status: String,
}

/// Resolve every xmin workload to one immutable, replayable batch. New batches
/// stop below the oldest transaction that was active in the source snapshot.
/// Resumes reuse the exact bounds stored for the original run.
pub async fn resolve_tasks(
    config: &Config,
    destination: &PgPool,
    run_id: &str,
    resume: bool,
    tasks: &mut [Task],
) -> Result<()> {
    let workloads: Vec<_> = config
        .workloads
        .iter()
        .filter_map(|workload| {
            workload
                .incremental
                .as_ref()
                .map(|incremental| (workload, incremental))
        })
        .collect();
    if workloads.is_empty() {
        return Ok(());
    }

    let source = PgPoolOptions::new()
        .max_connections(1)
        .connect(&config.source.connection)
        .await
        .context("connect to source for xmin horizon")?;
    let source_identity: String = sqlx::query_scalar(
        "SELECT (SELECT system_identifier::text FROM pg_control_system()) || ':' || (SELECT oid::text FROM pg_database WHERE datname = current_database())",
    )
    .fetch_one(&source)
    .await
    .context("read source system/database identity for xmin mode")?;
    let safe_horizon: i64 =
        sqlx::query_scalar("SELECT pg_snapshot_xmin(pg_current_snapshot())::text::bigint")
            .fetch_one(&source)
            .await
            .context("read safe source xmin horizon")?;

    let batches = if resume {
        let mut batches = HashMap::new();
        for (workload, _) in &workloads {
            let batch = load_batch(destination, run_id, &workload.name)
                .await?
                .with_context(|| {
                    format!(
                        "run {run_id} has no durable xmin batch for {}",
                        workload.name
                    )
                })?;
            if batch.source_identity != source_identity {
                bail!(
                    "source identity changed for xmin batch {} in run {run_id}",
                    workload.name
                );
            }
            batches.insert(workload.name.as_str(), batch);
        }
        batches
    } else {
        prepare_batches(
            destination,
            run_id,
            &source_identity,
            safe_horizon,
            &workloads,
        )
        .await?
    };

    for task in tasks.iter_mut().filter(|task| task.incremental_xmin) {
        let batch = batches
            .get(task.workload.as_str())
            .with_context(|| format!("missing xmin batch for {}", task.workload))?;
        task.xmin_start = Some(batch.lower_xid);
        task.xmin_end = Some(batch.upper_xid);
        task.id = format!(
            "{}:xmin:{}-{}",
            task.workload, batch.lower_xid, batch.upper_xid
        );
    }
    Ok(())
}

async fn load_batch(pool: &PgPool, run_id: &str, workload: &str) -> Result<Option<XminBatch>> {
    sqlx::query_as::<_, XminBatch>(
        "SELECT workload, source_identity, lower_xid, upper_xid, status FROM workloadguard.incremental_batches WHERE run_id = $1 AND workload = $2",
    )
    .bind(run_id)
    .bind(workload)
    .fetch_optional(pool)
    .await
    .context("load xmin batch")
}

async fn prepare_batches<'a>(
    pool: &PgPool,
    run_id: &str,
    source_identity: &str,
    safe_horizon: i64,
    workloads: &'a [(&'a WorkloadConfig, &'a IncrementalConfig)],
) -> Result<HashMap<&'a str, XminBatch>> {
    let mut tx = pool.begin().await?;
    let mut ordered = workloads.to_vec();
    ordered.sort_by_key(|(workload, _)| workload.name.as_str());
    for (workload, _) in &ordered {
        let locked: bool = sqlx::query_scalar(
            "SELECT pg_try_advisory_xact_lock(hashtextextended('workloadguard:xmin:' || $1, 0))",
        )
        .bind(&workload.name)
        .fetch_one(&mut *tx)
        .await?;
        if !locked {
            bail!(
                "another run is preparing an xmin batch for {}",
                workload.name
            );
        }
    }

    for (workload, _) in &ordered {
        let unfinished: Option<String> = sqlx::query_scalar(
            "SELECT run_id FROM workloadguard.incremental_batches WHERE workload = $1 AND status = 'prepared' AND run_id <> $2 ORDER BY created_at LIMIT 1",
        )
        .bind(&workload.name)
        .bind(run_id)
        .fetch_optional(&mut *tx)
        .await?;
        if let Some(other_run) = unfinished {
            bail!(
                "xmin workload {} has unfinished run {other_run}; resume it before starting a new batch",
                workload.name
            );
        }
    }

    let mut batches = HashMap::new();
    for (workload, incremental) in ordered {
        let state: Option<(String, i64)> = sqlx::query_as(
            "SELECT source_identity, next_xid FROM workloadguard.incremental_watermarks WHERE workload = $1 FOR UPDATE",
        )
        .bind(&workload.name)
        .fetch_optional(&mut *tx)
        .await?;
        let lower_xid = match state {
            Some((identity, _)) if identity != source_identity => {
                bail!(
                    "source identity changed for xmin workload {}; reset it only after a verified rebuild",
                    workload.name
                )
            }
            Some((_, next_xid)) => next_xid,
            None => {
                let initial = incremental.initial_xid();
                sqlx::query("INSERT INTO workloadguard.incremental_watermarks (workload, source_identity, next_xid) VALUES ($1, $2, $3)")
                    .bind(&workload.name)
                    .bind(source_identity)
                    .bind(initial)
                    .execute(&mut *tx)
                    .await?;
                initial
            }
        };
        if safe_horizon < lower_xid {
            bail!(
                "safe xmin horizon {safe_horizon} is behind stored watermark {lower_xid} for {}",
                workload.name
            );
        }
        sqlx::query("INSERT INTO workloadguard.incremental_batches (run_id, workload, source_identity, lower_xid, upper_xid, status) VALUES ($1, $2, $3, $4, $5, 'prepared')")
            .bind(run_id)
            .bind(&workload.name)
            .bind(source_identity)
            .bind(lower_xid)
            .bind(safe_horizon)
            .execute(&mut *tx)
            .await?;
        batches.insert(
            workload.name.as_str(),
            XminBatch {
                workload: workload.name.clone(),
                source_identity: source_identity.into(),
                lower_xid,
                upper_xid: safe_horizon,
                status: "prepared".into(),
            },
        );
    }
    tx.commit().await?;
    Ok(batches)
}
