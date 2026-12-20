use std::{collections::HashSet, time::Instant};

use anyhow::{Context, Result, bail};
use chrono::{DateTime, Duration, Utc};
use futures_util::TryStreamExt;
use serde::Serialize;
use sha2::{Digest, Sha256};
use sqlx::{Connection, PgConnection};

use crate::{
    controller::{AdmissionDecision, Controller, DecisionReason},
    metrics::PressureCollector,
};

const COPY_BATCH_BYTES: usize = 1024 * 1024;

#[derive(Debug, Clone)]
pub struct SyncOptions {
    pub source: String,
    pub target: String,
    pub source_schema: String,
    pub source_table: String,
    pub target_schema: String,
    pub target_table: String,
    pub watermark_column: String,
    pub initial_watermark: DateTime<Utc>,
    pub lookback_seconds: i64,
    pub reconcile_deletes: bool,
    pub run_id: String,
    pub initial_chunk_rows: u64,
    pub min_chunk_rows: u64,
    pub max_chunk_rows: u64,
    pub target_chunk_seconds: f64,
    pub metrics_interval_seconds: u64,
}

#[derive(Debug, Clone, Serialize)]
pub struct SyncResult {
    pub run_id: String,
    pub sync_key: String,
    pub source: String,
    pub target: String,
    pub lower_watermark: DateTime<Utc>,
    pub upper_watermark: DateTime<Utc>,
    pub rows_staged: u64,
    pub rows_upserted: u64,
    pub rows_deleted: u64,
    pub reconcile_deletes: bool,
    pub replayed_run: bool,
    pub chunks_completed: u64,
    pub adaptive: bool,
}

#[derive(Debug, Clone, Serialize)]
pub struct SyncChunkResult {
    pub lower_watermark: DateTime<Utc>,
    pub upper_watermark: DateTime<Utc>,
    pub requested_rows: u64,
    pub rows_staged: u64,
    pub rows_upserted: u64,
    pub duration_ms: u64,
    pub decision: Option<AdmissionDecision>,
}

#[derive(Debug, Clone, PartialEq, Eq, sqlx::FromRow)]
struct Column {
    name: String,
    data_type: String,
    not_null: bool,
    generated: String,
    type_schema: String,
}

pub async fn preflight_source(options: &SyncOptions) -> Result<()> {
    validate_options(options)?;
    let mut source = PgConnection::connect(&options.source)
        .await
        .context("connect to incremental sync source for preflight")?;
    table_columns(&mut source, &options.source_schema, &options.source_table)
        .await
        .context("inspect incremental sync source")?;
    let source_primary_key =
        primary_key(&mut source, &options.source_schema, &options.source_table).await?;
    if source_primary_key.is_empty() {
        bail!("incremental sync requires a source primary key");
    }
    verify_watermark(&mut source, options).await
}

#[derive(Debug, sqlx::FromRow)]
struct ChunkRunRow {
    sync_key: String,
    source_identity: String,
    lower_watermark: DateTime<Utc>,
    next_watermark: DateTime<Utc>,
    upper_watermark: DateTime<Utc>,
    status: String,
    rows_staged: i64,
    rows_upserted: i64,
    rows_deleted: i64,
    chunks_completed: i64,
    reconcile_deletes: bool,
    adaptive: bool,
    initial_chunk_rows: i64,
    min_chunk_rows: i64,
    max_chunk_rows: i64,
    target_chunk_seconds: f64,
    next_chunk_rows: i64,
}

pub async fn run(options: &SyncOptions) -> Result<SyncResult> {
    run_chunked(options, None, None).await
}

pub async fn run_chunked(
    options: &SyncOptions,
    collector: Option<&dyn PressureCollector>,
    mut controller: Option<&mut Controller>,
) -> Result<SyncResult> {
    validate_options(options)?;
    if collector.is_some() != controller.is_some() {
        bail!("adaptive incremental sync requires both a pressure collector and controller");
    }
    let adaptive = collector.is_some();
    let mut source = PgConnection::connect(&options.source)
        .await
        .context("connect to chunked incremental sync source")?;
    let mut target = PgConnection::connect(&options.target)
        .await
        .context("connect to chunked incremental sync target")?;
    verify_servers(&mut source, &mut target).await?;
    let source_identity = database_identity(&mut source).await?;
    let target_identity = database_identity(&mut target).await?;
    if source_identity == target_identity
        && options.source_schema == options.target_schema
        && options.source_table == options.target_table
    {
        bail!("source and target resolve to the same physical database table");
    }

    let columns = table_columns(&mut source, &options.source_schema, &options.source_table)
        .await
        .context("inspect incremental sync source")?;
    let target_columns = table_columns(&mut target, &options.target_schema, &options.target_table)
        .await
        .context("inspect incremental sync target")?;
    verify_columns(&columns, &target_columns)?;
    let source_primary_key =
        primary_key(&mut source, &options.source_schema, &options.source_table).await?;
    let target_primary_key =
        primary_key(&mut target, &options.target_schema, &options.target_table).await?;
    if source_primary_key.is_empty() || source_primary_key != target_primary_key {
        bail!("incremental sync requires matching non-empty source and target primary keys");
    }
    verify_watermark(&mut source, options).await?;

    let sync_key = sync_manifest_key(options, &columns, &source_primary_key)?;
    ensure_state_schema(&mut target).await?;
    ensure_chunked_state_schema(&mut target).await?;
    let proposed_upper: DateTime<Utc> = sqlx::query_scalar("SELECT clock_timestamp()")
        .fetch_one(&mut source)
        .await?;
    let mut run = prepare_chunked_run(
        &mut target,
        options,
        &source_identity,
        &sync_key,
        &source_primary_key,
        proposed_upper,
        adaptive,
    )
    .await?;
    if run.status == "completed" {
        return chunked_result(options, &run, true);
    }

    while run.next_watermark < run.upper_watermark {
        let decision =
            if let (Some(collector), Some(controller)) = (collector, controller.as_deref_mut()) {
                loop {
                    let metrics = collector.collect().await?;
                    let decision = controller.evaluate(&metrics, Utc::now());
                    if decision.allowed_concurrency > 0 {
                        break Some(decision);
                    }
                    tokio::time::sleep(std::time::Duration::from_secs(
                        options.metrics_interval_seconds,
                    ))
                    .await;
                }
            } else {
                None
            };
        execute_incremental_chunk(
            &mut source,
            &mut target,
            options,
            &sync_key,
            &columns,
            &source_primary_key,
            &run,
            decision,
        )
        .await?;
        run = load_chunked_run(&mut target, &options.run_id)
            .await?
            .context("incremental chunk run disappeared after checkpoint")?;
    }

    finish_chunked_run(&mut source, &mut target, options, &source_primary_key).await?;
    run = load_chunked_run(&mut target, &options.run_id)
        .await?
        .context("incremental chunk run disappeared after completion")?;
    chunked_result(options, &run, false)
}

fn sync_manifest_key(
    options: &SyncOptions,
    columns: &[Column],
    primary_key: &[String],
) -> Result<String> {
    let manifest = serde_json::json!({
        "source_schema": options.source_schema,
        "source_table": options.source_table,
        "target_schema": options.target_schema,
        "target_table": options.target_table,
        "watermark_column": options.watermark_column,
        "primary_key": primary_key,
        "columns": columns.iter().map(|column| serde_json::json!({
            "name": column.name,
            "type": column.data_type,
            "not_null": column.not_null,
        })).collect::<Vec<_>>(),
    });
    let mut digest = Sha256::new();
    digest.update(serde_json::to_vec(&manifest)?);
    Ok(format!("{:x}", digest.finalize()))
}

async fn prepare_chunked_run(
    target: &mut PgConnection,
    options: &SyncOptions,
    source_identity: &str,
    sync_key: &str,
    primary_key: &[String],
    proposed_upper: DateTime<Utc>,
    adaptive: bool,
) -> Result<ChunkRunRow> {
    sqlx::query("BEGIN").execute(&mut *target).await?;
    let result = async {
        lock_sync_target(target, options).await?;
        if let Some(run) = load_chunked_run(target, &options.run_id).await? {
            verify_chunked_run(&run, options, source_identity, sync_key, adaptive)?;
            return Ok(run);
        }
        let unfinished: Option<String> = sqlx::query_scalar("SELECT run_id FROM workloadguard.incremental_sync_chunk_runs WHERE sync_key = $1 AND status = 'running' LIMIT 1")
            .bind(sync_key)
            .fetch_optional(&mut *target)
            .await?;
        if let Some(run_id) = unfinished {
            bail!("incremental sync has unfinished run {run_id}; resume it before starting a new run");
        }
        let conflicting_key: Option<String> = sqlx::query_scalar("SELECT sync_key FROM workloadguard.incremental_sync_state WHERE target_schema = $1 AND target_table = $2 AND sync_key <> $3")
            .bind(&options.target_schema)
            .bind(&options.target_table)
            .bind(sync_key)
            .fetch_optional(&mut *target)
            .await?;
        if conflicting_key.is_some() {
            bail!("target table already has incremental state for a different sync definition");
        }
        sqlx::query("INSERT INTO workloadguard.incremental_sync_state (sync_key, source_identity, source_schema, source_table, target_schema, target_table, watermark_column, primary_key, next_watermark) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9) ON CONFLICT (sync_key) DO NOTHING")
            .bind(sync_key)
            .bind(source_identity)
            .bind(&options.source_schema)
            .bind(&options.source_table)
            .bind(&options.target_schema)
            .bind(&options.target_table)
            .bind(&options.watermark_column)
            .bind(primary_key)
            .bind(options.initial_watermark)
            .execute(&mut *target)
            .await?;
        let state: (String, DateTime<Utc>) = sqlx::query_as("SELECT source_identity, next_watermark FROM workloadguard.incremental_sync_state WHERE sync_key = $1 FOR UPDATE")
            .bind(sync_key)
            .fetch_one(&mut *target)
            .await?;
        if state.0 != source_identity {
            bail!("incremental sync source database identity changed; rebuild with new state");
        }
        if proposed_upper < state.1 {
            bail!("source clock moved behind the stored incremental watermark");
        }
        let lower = state.1.checked_sub_signed(Duration::seconds(options.lookback_seconds)).unwrap_or(DateTime::<Utc>::MIN_UTC);
        sqlx::query("INSERT INTO workloadguard.incremental_sync_chunk_runs (run_id, sync_key, source_identity, lower_watermark, next_watermark, upper_watermark, status, reconcile_deletes, adaptive, initial_chunk_rows, min_chunk_rows, max_chunk_rows, target_chunk_seconds, next_chunk_rows) VALUES ($1,$2,$3,$4,$4,$5,'running',$6,$7,$8,$9,$10,$11,$8)")
            .bind(&options.run_id)
            .bind(sync_key)
            .bind(source_identity)
            .bind(lower)
            .bind(proposed_upper)
            .bind(options.reconcile_deletes)
            .bind(adaptive)
            .bind(i64::try_from(options.initial_chunk_rows).context("initial chunk rows exceed i64")?)
            .bind(i64::try_from(options.min_chunk_rows).context("minimum chunk rows exceed i64")?)
            .bind(i64::try_from(options.max_chunk_rows).context("maximum chunk rows exceed i64")?)
            .bind(options.target_chunk_seconds)
            .execute(&mut *target)
            .await?;
        load_chunked_run(target, &options.run_id).await?.context("created incremental chunk run is missing")
    }.await;
    match result {
        Ok(run) => {
            sqlx::query("COMMIT").execute(target).await?;
            Ok(run)
        }
        Err(error) => {
            let _ = sqlx::query("ROLLBACK").execute(target).await;
            Err(error)
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn execute_incremental_chunk(
    source: &mut PgConnection,
    target: &mut PgConnection,
    options: &SyncOptions,
    sync_key: &str,
    columns: &[Column],
    primary_key: &[String],
    run: &ChunkRunRow,
    decision: Option<AdmissionDecision>,
) -> Result<SyncChunkResult> {
    let started = Instant::now();
    sqlx::query("BEGIN").execute(&mut *target).await?;
    let result = async {
        lock_sync_target(target, options).await?;
        let locked: (String, DateTime<Utc>, DateTime<Utc>) = sqlx::query_as("SELECT status, next_watermark, upper_watermark FROM workloadguard.incremental_sync_chunk_runs WHERE run_id = $1 FOR UPDATE")
            .bind(&options.run_id)
            .fetch_one(&mut *target)
            .await?;
        if locked.0 != "running" || locked.1 != run.next_watermark || locked.2 != run.upper_watermark {
            bail!("incremental chunk run position changed concurrently");
        }
        sqlx::query("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY").execute(&mut *source).await?;
        let chunk_upper = next_chunk_boundary(source, options, run.next_watermark, run.upper_watermark, u64::try_from(run.next_chunk_rows)?).await?;
        let source_name = qualified(&options.source_schema, &options.source_table);
        let target_name = qualified(&options.target_schema, &options.target_table);
        let column_list = columns.iter().map(|column| quote_ident(&column.name)).collect::<Vec<_>>().join(", ");
        let watermark = quote_ident(&options.watermark_column);
        sqlx::query(&format!("CREATE TEMP TABLE workloadguard_sync_rows (LIKE {target_name}) ON COMMIT DROP")).execute(&mut *target).await?;
        let changes_out = format!("COPY (SELECT {column_list} FROM {source_name} WHERE {watermark} >= $quoted${}$quoted$::timestamptz AND {watermark} < $quoted${}$quoted$::timestamptz ORDER BY {watermark}) TO STDOUT WITH (FORMAT binary)", run.next_watermark.to_rfc3339(), chunk_upper.to_rfc3339());
        let changes_in = format!("COPY pg_temp.workloadguard_sync_rows ({column_list}) FROM STDIN WITH (FORMAT binary)");
        let rows_staged = stream_copy(source, target, &changes_out, &changes_in).await.context("stream incremental chunk")?;
        sqlx::query("COMMIT").execute(&mut *source).await?;
        let rows_upserted = upsert_staged(target, &target_name, &column_list, columns, primary_key).await?;
        let duration_ms = started.elapsed().as_millis() as u64;
        let next_chunk_rows = resize_chunk_rows(options, u64::try_from(run.next_chunk_rows)?, duration_ms, decision.as_ref());
        sqlx::query("UPDATE workloadguard.incremental_sync_state SET next_watermark = GREATEST(next_watermark, $2), updated_at = now() WHERE sync_key = $1")
            .bind(sync_key)
            .bind(chunk_upper)
            .execute(&mut *target)
            .await?;
        sqlx::query("UPDATE workloadguard.incremental_sync_chunk_runs SET next_watermark = $2, rows_staged = rows_staged + $3, rows_upserted = rows_upserted + $4, chunks_completed = chunks_completed + 1, next_chunk_rows = $5 WHERE run_id = $1 AND status = 'running'")
            .bind(&options.run_id)
            .bind(chunk_upper)
            .bind(i64::try_from(rows_staged)?)
            .bind(i64::try_from(rows_upserted)?)
            .bind(i64::try_from(next_chunk_rows)?)
            .execute(&mut *target)
            .await?;
        sqlx::query("INSERT INTO workloadguard.incremental_sync_chunks (run_id, lower_watermark, upper_watermark, requested_rows, rows_staged, rows_upserted, duration_ms) VALUES ($1,$2,$3,$4,$5,$6,$7)")
            .bind(&options.run_id)
            .bind(run.next_watermark)
            .bind(chunk_upper)
            .bind(run.next_chunk_rows)
            .bind(i64::try_from(rows_staged)?)
            .bind(i64::try_from(rows_upserted)?)
            .bind(i64::try_from(duration_ms)?)
            .execute(&mut *target)
            .await?;
        Ok(SyncChunkResult { lower_watermark: run.next_watermark, upper_watermark: chunk_upper, requested_rows: u64::try_from(run.next_chunk_rows)?, rows_staged, rows_upserted, duration_ms, decision })
    }.await;
    match result {
        Ok(chunk) => {
            sqlx::query("COMMIT").execute(target).await?;
            Ok(chunk)
        }
        Err(error) => {
            let _ = sqlx::query("ROLLBACK").execute(source).await;
            let _ = sqlx::query("ROLLBACK").execute(target).await;
            Err(error)
        }
    }
}

async fn next_chunk_boundary(
    source: &mut PgConnection,
    options: &SyncOptions,
    lower: DateTime<Utc>,
    upper: DateTime<Utc>,
    chunk_rows: u64,
) -> Result<DateTime<Utc>> {
    let source_name = qualified(&options.source_schema, &options.source_table);
    let watermark = quote_ident(&options.watermark_column);
    let boundary: Option<DateTime<Utc>> = sqlx::query_scalar(&format!("SELECT {watermark} FROM {source_name} WHERE {watermark} >= $1 AND {watermark} < $2 ORDER BY {watermark} OFFSET $3 LIMIT 1"))
        .bind(lower)
        .bind(upper)
        .bind(i64::try_from(chunk_rows)?)
        .fetch_optional(&mut *source)
        .await?;
    match boundary {
        Some(boundary) if boundary > lower => Ok(boundary),
        Some(_) => Ok(sqlx::query_scalar(&format!("SELECT COALESCE(min({watermark}) FILTER (WHERE {watermark} > $1), $2) FROM {source_name} WHERE {watermark} < $2"))
            .bind(lower)
            .bind(upper)
            .fetch_one(source)
            .await?),
        None => Ok(upper),
    }
}

async fn upsert_staged(
    target: &mut PgConnection,
    target_name: &str,
    column_list: &str,
    columns: &[Column],
    primary_key: &[String],
) -> Result<u64> {
    let conflict_columns = primary_key
        .iter()
        .map(|column| quote_ident(column))
        .collect::<Vec<_>>()
        .join(", ");
    let primary_key_set: HashSet<_> = primary_key.iter().map(String::as_str).collect();
    let updates = columns
        .iter()
        .filter(|column| !primary_key_set.contains(column.name.as_str()))
        .map(|column| {
            let name = quote_ident(&column.name);
            format!("{name} = EXCLUDED.{name}")
        })
        .collect::<Vec<_>>();
    let action = if updates.is_empty() {
        "DO NOTHING".into()
    } else {
        format!("DO UPDATE SET {}", updates.join(", "))
    };
    Ok(sqlx::query(&format!("INSERT INTO {target_name} ({column_list}) SELECT {column_list} FROM pg_temp.workloadguard_sync_rows WHERE true ON CONFLICT ({conflict_columns}) {action}"))
        .execute(target)
        .await
        .context("upsert incremental chunk")?
        .rows_affected())
}

async fn finish_chunked_run(
    source: &mut PgConnection,
    target: &mut PgConnection,
    options: &SyncOptions,
    primary_key: &[String],
) -> Result<()> {
    sqlx::query("BEGIN").execute(&mut *target).await?;
    let result = async {
        lock_sync_target(target, options).await?;
        let run: (String, DateTime<Utc>, DateTime<Utc>) = sqlx::query_as("SELECT status, next_watermark, upper_watermark FROM workloadguard.incremental_sync_chunk_runs WHERE run_id = $1 FOR UPDATE")
            .bind(&options.run_id)
            .fetch_one(&mut *target)
            .await?;
        if run.0 == "completed" {
            return Ok(());
        }
        if run.1 != run.2 {
            bail!("cannot reconcile deletes before every incremental chunk is checkpointed");
        }
        let rows_deleted = if options.reconcile_deletes {
            sqlx::query("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY").execute(&mut *source).await?;
            let source_name = qualified(&options.source_schema, &options.source_table);
            let target_name = qualified(&options.target_schema, &options.target_table);
            let keys = primary_key.iter().map(|column| quote_ident(column)).collect::<Vec<_>>().join(", ");
            sqlx::query(&format!("CREATE TEMP TABLE workloadguard_sync_keys ON COMMIT DROP AS SELECT {keys} FROM {target_name} WITH NO DATA")).execute(&mut *target).await?;
            let copy_out = format!("COPY (SELECT {keys} FROM {source_name}) TO STDOUT WITH (FORMAT binary)");
            let copy_in = format!("COPY pg_temp.workloadguard_sync_keys ({keys}) FROM STDIN WITH (FORMAT binary)");
            stream_copy(source, target, &copy_out, &copy_in).await?;
            sqlx::query("COMMIT").execute(&mut *source).await?;
            sqlx::query("ANALYZE pg_temp.workloadguard_sync_keys").execute(&mut *target).await?;
            let matches = primary_key.iter().map(|column| {
                let name = quote_ident(column);
                format!("source_keys.{name} = target_rows.{name}")
            }).collect::<Vec<_>>().join(" AND ");
            sqlx::query(&format!("DELETE FROM {target_name} AS target_rows WHERE NOT EXISTS (SELECT 1 FROM pg_temp.workloadguard_sync_keys AS source_keys WHERE {matches})"))
                .execute(&mut *target).await?.rows_affected()
        } else { 0 };
        sqlx::query("UPDATE workloadguard.incremental_sync_chunk_runs SET status = 'completed', rows_deleted = $2, completed_at = now() WHERE run_id = $1")
            .bind(&options.run_id)
            .bind(i64::try_from(rows_deleted)?)
            .execute(&mut *target)
            .await?;
        Ok(())
    }.await;
    match result {
        Ok(()) => {
            sqlx::query("COMMIT").execute(target).await?;
            Ok(())
        }
        Err(error) => {
            let _ = sqlx::query("ROLLBACK").execute(source).await;
            let _ = sqlx::query("ROLLBACK").execute(target).await;
            Err(error)
        }
    }
}

async fn lock_sync_target(target: &mut PgConnection, options: &SyncOptions) -> Result<()> {
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))")
        .bind(format!(
            "workloadguard:incremental-sync:{}.{}",
            options.target_schema, options.target_table
        ))
        .execute(target)
        .await?;
    Ok(())
}

fn verify_chunked_run(
    run: &ChunkRunRow,
    options: &SyncOptions,
    source_identity: &str,
    sync_key: &str,
    adaptive: bool,
) -> Result<()> {
    if run.sync_key != sync_key || run.source_identity != source_identity {
        bail!("incremental sync run id belongs to a different source or sync definition");
    }
    if run.reconcile_deletes != options.reconcile_deletes
        || run.adaptive != adaptive
        || run.initial_chunk_rows != i64::try_from(options.initial_chunk_rows)?
        || run.min_chunk_rows != i64::try_from(options.min_chunk_rows)?
        || run.max_chunk_rows != i64::try_from(options.max_chunk_rows)?
        || (run.target_chunk_seconds - options.target_chunk_seconds).abs() > f64::EPSILON
    {
        bail!(
            "incremental sync run id was started with different chunk or reconciliation settings"
        );
    }
    Ok(())
}

async fn load_chunked_run(target: &mut PgConnection, run_id: &str) -> Result<Option<ChunkRunRow>> {
    sqlx::query_as("SELECT sync_key, source_identity, lower_watermark, next_watermark, upper_watermark, status, rows_staged, rows_upserted, rows_deleted, chunks_completed, reconcile_deletes, adaptive, initial_chunk_rows, min_chunk_rows, max_chunk_rows, target_chunk_seconds, next_chunk_rows FROM workloadguard.incremental_sync_chunk_runs WHERE run_id = $1")
        .bind(run_id)
        .fetch_optional(target)
        .await
        .context("load incremental chunk run")
}

fn chunked_result(options: &SyncOptions, run: &ChunkRunRow, replayed: bool) -> Result<SyncResult> {
    Ok(SyncResult {
        run_id: options.run_id.clone(),
        sync_key: run.sync_key.clone(),
        source: format!("{}.{}", options.source_schema, options.source_table),
        target: format!("{}.{}", options.target_schema, options.target_table),
        lower_watermark: run.lower_watermark,
        upper_watermark: run.upper_watermark,
        rows_staged: u64::try_from(run.rows_staged)?,
        rows_upserted: u64::try_from(run.rows_upserted)?,
        rows_deleted: u64::try_from(run.rows_deleted)?,
        reconcile_deletes: run.reconcile_deletes,
        replayed_run: replayed,
        chunks_completed: u64::try_from(run.chunks_completed)?,
        adaptive: run.adaptive,
    })
}

fn resize_chunk_rows(
    options: &SyncOptions,
    current: u64,
    duration_ms: u64,
    decision: Option<&AdmissionDecision>,
) -> u64 {
    if decision.is_none() {
        return current;
    }
    if decision.is_some_and(|item| item.reason == DecisionReason::UnderPressure) {
        return (current / 2).max(options.min_chunk_rows);
    }
    let elapsed = (duration_ms as f64 / 1000.0).max(0.001);
    let factor = (options.target_chunk_seconds / elapsed).clamp(0.5, 2.0);
    ((current as f64 * factor).round() as u64).clamp(options.min_chunk_rows, options.max_chunk_rows)
}

async fn ensure_chunked_state_schema(target: &mut PgConnection) -> Result<()> {
    sqlx::query("CREATE TABLE IF NOT EXISTS workloadguard.incremental_sync_chunk_runs (run_id text PRIMARY KEY, sync_key text NOT NULL REFERENCES workloadguard.incremental_sync_state(sync_key), source_identity text NOT NULL, lower_watermark timestamptz NOT NULL, next_watermark timestamptz NOT NULL, upper_watermark timestamptz NOT NULL, status text NOT NULL CHECK (status IN ('running','completed')), rows_staged bigint NOT NULL DEFAULT 0 CHECK (rows_staged >= 0), rows_upserted bigint NOT NULL DEFAULT 0 CHECK (rows_upserted >= 0), rows_deleted bigint NOT NULL DEFAULT 0 CHECK (rows_deleted >= 0), chunks_completed bigint NOT NULL DEFAULT 0 CHECK (chunks_completed >= 0), reconcile_deletes boolean NOT NULL, adaptive boolean NOT NULL, initial_chunk_rows bigint NOT NULL, min_chunk_rows bigint NOT NULL, max_chunk_rows bigint NOT NULL, target_chunk_seconds double precision NOT NULL, next_chunk_rows bigint NOT NULL, created_at timestamptz NOT NULL DEFAULT now(), completed_at timestamptz)")
        .execute(&mut *target).await?;
    sqlx::query("CREATE TABLE IF NOT EXISTS workloadguard.incremental_sync_chunks (run_id text NOT NULL REFERENCES workloadguard.incremental_sync_chunk_runs(run_id), lower_watermark timestamptz NOT NULL, upper_watermark timestamptz NOT NULL, requested_rows bigint NOT NULL, rows_staged bigint NOT NULL, rows_upserted bigint NOT NULL, duration_ms bigint NOT NULL, completed_at timestamptz NOT NULL DEFAULT now(), PRIMARY KEY(run_id, lower_watermark))")
        .execute(target).await?;
    Ok(())
}

async fn ensure_state_schema(target: &mut PgConnection) -> Result<()> {
    sqlx::query("CREATE SCHEMA IF NOT EXISTS workloadguard")
        .execute(&mut *target)
        .await?;
    sqlx::query("CREATE TABLE IF NOT EXISTS workloadguard.incremental_sync_state (sync_key text PRIMARY KEY, source_identity text NOT NULL, source_schema text NOT NULL, source_table text NOT NULL, target_schema text NOT NULL, target_table text NOT NULL, watermark_column text NOT NULL, primary_key text[] NOT NULL, next_watermark timestamptz NOT NULL, updated_at timestamptz NOT NULL DEFAULT now(), UNIQUE(target_schema, target_table))")
        .execute(&mut *target)
        .await?;
    Ok(())
}

async fn stream_copy(
    source: &mut PgConnection,
    target: &mut PgConnection,
    copy_out: &str,
    copy_in: &str,
) -> Result<u64> {
    let mut stream = source.copy_out_raw(copy_out).await?;
    let mut sink = target.copy_in_raw(copy_in).await?;
    let mut batch = Vec::with_capacity(COPY_BATCH_BYTES);
    loop {
        match stream.try_next().await {
            Ok(Some(chunk)) => {
                batch.extend_from_slice(&chunk);
                if batch.len() >= COPY_BATCH_BYTES {
                    if let Err(error) = sink.send(batch.as_slice()).await {
                        drop(stream);
                        let _ = sink.abort("incremental target stream failed").await;
                        return Err(error).context("stream incremental batch into target");
                    }
                    batch.clear();
                }
            }
            Ok(None) => break,
            Err(error) => {
                drop(stream);
                let _ = sink.abort("incremental source stream failed").await;
                return Err(error.into());
            }
        }
    }
    drop(stream);
    if !batch.is_empty()
        && let Err(error) = sink.send(batch.as_slice()).await
    {
        let _ = sink.abort("incremental target stream failed").await;
        return Err(error).context("stream final incremental batch into target");
    }
    sink.finish()
        .await
        .context("finish incremental binary COPY into target")
}

async fn verify_servers(source: &mut PgConnection, target: &mut PgConnection) -> Result<()> {
    let source_settings: (i32, String) = sqlx::query_as(
        "SELECT current_setting('server_version_num')::int, current_setting('server_encoding')",
    )
    .fetch_one(&mut *source)
    .await?;
    let target_settings: (i32, String) = sqlx::query_as(
        "SELECT current_setting('server_version_num')::int, current_setting('server_encoding')",
    )
    .fetch_one(&mut *target)
    .await?;
    if source_settings.0 / 10_000 != target_settings.0 / 10_000 {
        bail!("binary incremental sync requires matching PostgreSQL major versions");
    }
    if source_settings.1 != target_settings.1 {
        bail!("binary incremental sync requires matching server encodings");
    }
    Ok(())
}

async fn database_identity(connection: &mut PgConnection) -> Result<String> {
    sqlx::query_scalar(
        "SELECT system_identifier::text || ':' || current_database() FROM pg_control_system()",
    )
    .fetch_one(connection)
    .await
    .context("read PostgreSQL system/database identity")
}

async fn table_columns(
    connection: &mut PgConnection,
    schema: &str,
    table: &str,
) -> Result<Vec<Column>> {
    let columns = sqlx::query_as::<_, Column>(
        "SELECT a.attname AS name, pg_catalog.format_type(a.atttypid, a.atttypmod) AS data_type, a.attnotnull AS not_null, a.attgenerated::text AS generated, type_namespace.nspname AS type_schema FROM pg_catalog.pg_attribute a JOIN pg_catalog.pg_class c ON c.oid = a.attrelid JOIN pg_catalog.pg_namespace table_namespace ON table_namespace.oid = c.relnamespace JOIN pg_catalog.pg_type column_type ON column_type.oid = a.atttypid JOIN pg_catalog.pg_namespace type_namespace ON type_namespace.oid = column_type.typnamespace WHERE table_namespace.nspname = $1 AND c.relname = $2 AND c.relkind IN ('r','p') AND a.attnum > 0 AND NOT a.attisdropped ORDER BY a.attnum",
    )
    .bind(schema)
    .bind(table)
    .fetch_all(connection)
    .await?;
    if columns.is_empty() {
        bail!("table {schema}.{table} does not exist or has no columns");
    }
    if let Some(column) = columns.iter().find(|column| !column.generated.is_empty()) {
        bail!(
            "incremental sync does not support generated column {}",
            column.name
        );
    }
    if let Some(column) = columns
        .iter()
        .find(|column| column.type_schema != "pg_catalog")
    {
        bail!(
            "incremental sync supports built-in PostgreSQL types only; column {} uses {}",
            column.name,
            column.data_type
        );
    }
    Ok(columns)
}

fn verify_columns(source: &[Column], target: &[Column]) -> Result<()> {
    if source != target {
        bail!("source and target columns, types, generated status, or nullability differ");
    }
    Ok(())
}

async fn primary_key(
    connection: &mut PgConnection,
    schema: &str,
    table: &str,
) -> Result<Vec<String>> {
    sqlx::query_scalar(
        "SELECT COALESCE(array_agg(a.attname ORDER BY key_column.ordinality) FILTER (WHERE a.attname IS NOT NULL), ARRAY[]::name[])::text[] FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace LEFT JOIN pg_catalog.pg_index i ON i.indrelid = c.oid AND i.indisprimary LEFT JOIN LATERAL unnest(i.indkey) WITH ORDINALITY key_column(attnum, ordinality) ON true LEFT JOIN pg_catalog.pg_attribute a ON a.attrelid = c.oid AND a.attnum = key_column.attnum WHERE n.nspname = $1 AND c.relname = $2 AND c.relkind IN ('r','p')",
    )
    .bind(schema)
    .bind(table)
    .fetch_one(connection)
    .await
    .context("inspect incremental sync primary key")
}

async fn verify_watermark(source: &mut PgConnection, options: &SyncOptions) -> Result<()> {
    let watermark: Option<(String, bool, bool)> = sqlx::query_as(
        "SELECT pg_catalog.format_type(a.atttypid, a.atttypmod), a.attnotnull, EXISTS (SELECT 1 FROM pg_catalog.pg_index i JOIN pg_catalog.pg_class ic ON ic.oid = i.indexrelid JOIN pg_catalog.pg_am am ON am.oid = ic.relam CROSS JOIN LATERAL unnest(i.indkey) WITH ORDINALITY key_column(attnum, ordinality) WHERE i.indrelid = c.oid AND i.indisvalid AND i.indisready AND i.indpred IS NULL AND key_column.ordinality = 1 AND key_column.attnum = a.attnum AND am.amname IN ('btree','brin')) FROM pg_catalog.pg_attribute a JOIN pg_catalog.pg_class c ON c.oid = a.attrelid JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = $1 AND c.relname = $2 AND a.attname = $3 AND a.attnum > 0 AND NOT a.attisdropped",
    )
    .bind(&options.source_schema)
    .bind(&options.source_table)
    .bind(&options.watermark_column)
    .fetch_optional(source)
    .await?;
    let Some((data_type, not_null, indexed)) = watermark else {
        bail!(
            "watermark column {} does not exist",
            options.watermark_column
        );
    };
    if data_type != "timestamp with time zone" {
        bail!(
            "indexed incremental sync currently requires a timestamptz watermark; found {data_type}"
        );
    }
    if !not_null {
        bail!("incremental watermark must be NOT NULL");
    }
    if !indexed {
        bail!("incremental watermark must lead a valid btree or brin index");
    }
    Ok(())
}

fn validate_options(options: &SyncOptions) -> Result<()> {
    if options.source.trim().is_empty() || options.target.trim().is_empty() {
        bail!("incremental sync requires non-empty source and target connections");
    }
    for (label, value) in [
        ("source schema", &options.source_schema),
        ("source table", &options.source_table),
        ("target schema", &options.target_schema),
        ("target table", &options.target_table),
        ("watermark column", &options.watermark_column),
        ("run id", &options.run_id),
    ] {
        if value.is_empty() || value.contains('\0') {
            bail!("{label} must be non-empty and cannot contain a NUL byte");
        }
    }
    if options.lookback_seconds < 0 {
        bail!("--lookback-seconds cannot be negative");
    }
    if options.initial_chunk_rows == 0
        || options.min_chunk_rows == 0
        || options.min_chunk_rows > options.initial_chunk_rows
        || options.initial_chunk_rows > options.max_chunk_rows
        || !options.target_chunk_seconds.is_finite()
        || options.target_chunk_seconds <= 0.0
        || options.metrics_interval_seconds == 0
    {
        bail!("incremental sync chunk settings are invalid");
    }
    Ok(())
}

fn quote_ident(identifier: &str) -> String {
    format!("\"{}\"", identifier.replace('"', "\"\""))
}

fn qualified(schema: &str, table: &str) -> String {
    format!("{}.{}", quote_ident(schema), quote_ident(table))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn identifiers_are_quoted() {
        assert_eq!(qualified("Odd Schema", "a\"b"), "\"Odd Schema\".\"a\"\"b\"");
    }

    #[test]
    fn rejects_negative_lookback() {
        let mut options = options();
        options.lookback_seconds = -1;
        assert!(validate_options(&options).is_err());
    }

    #[test]
    fn adaptive_chunks_shrink_under_pressure_and_grow_when_fast() {
        let mut options = options();
        options.min_chunk_rows = 25;
        options.max_chunk_rows = 400;
        let pressure = AdmissionDecision {
            observed_at: Utc::now(),
            previous_limit: 2,
            allowed_concurrency: 1,
            reason: DecisionReason::UnderPressure,
            detail: "test".into(),
        };
        assert_eq!(resize_chunk_rows(&options, 100, 1_000, Some(&pressure)), 50);
        let spare = AdmissionDecision {
            reason: DecisionReason::SpareCapacity,
            ..pressure
        };
        assert_eq!(resize_chunk_rows(&options, 100, 500, Some(&spare)), 200);
    }

    fn options() -> SyncOptions {
        SyncOptions {
            source: "source".into(),
            target: "target".into(),
            source_schema: "public".into(),
            source_table: "events".into(),
            target_schema: "analytics".into(),
            target_table: "events".into(),
            watermark_column: "updated_at".into(),
            initial_watermark: DateTime::<Utc>::UNIX_EPOCH,
            lookback_seconds: 0,
            reconcile_deletes: false,
            run_id: "run".into(),
            initial_chunk_rows: 100,
            min_chunk_rows: 100,
            max_chunk_rows: 100,
            target_chunk_seconds: 2.0,
            metrics_interval_seconds: 1,
        }
    }
}
