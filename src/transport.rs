use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use chrono::Utc;
use futures_util::TryStreamExt;
use serde::Serialize;
use sqlx::{Connection, PgConnection};

use crate::{
    controller::{AdmissionDecision, Controller, DecisionReason},
    metrics::PressureCollector,
};

const COPY_BATCH_BYTES: usize = 1024 * 1024;
const PRESSURE_CLEAR_SAMPLES: u8 = 3;

pub struct CopyOptions {
    pub source: String,
    pub target: String,
    pub source_schema: String,
    pub source_table: String,
    pub target_schema: String,
    pub target_table: String,
    pub truncate_target: bool,
    pub append: bool,
}

#[derive(Debug, Clone, Serialize)]
pub struct CopyResult {
    pub source: String,
    pub target: String,
    pub format: &'static str,
    pub rows_copied: u64,
    pub bytes_streamed: u64,
    pub duration_ms: u64,
    pub rows_per_second: f64,
    pub mib_per_second: f64,
}

pub struct ChunkedCopyOptions {
    pub copy: CopyOptions,
    pub run_id: String,
    pub chunk_key: String,
    pub initial_chunk_rows: u64,
    pub min_chunk_rows: u64,
    pub max_chunk_rows: u64,
    pub target_chunk_seconds: f64,
    pub immutable_source: bool,
    pub metrics_interval_seconds: u64,
}

#[derive(Debug, Clone, Serialize)]
pub struct ChunkResult {
    pub lower_bound: i64,
    pub upper_bound: i64,
    pub rows_copied: u64,
    pub duration_ms: u64,
    pub requested_chunk_rows: u64,
    pub skipped_checkpointed: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub decision: Option<AdmissionDecision>,
}

#[derive(Debug, Clone, Serialize)]
pub struct ChunkedCopyResult {
    pub run_id: String,
    pub source: String,
    pub target: String,
    pub chunk_key: String,
    pub adaptive: bool,
    pub range_start: Option<i64>,
    pub range_end_exclusive: Option<i64>,
    pub chunks: Vec<ChunkResult>,
    /// Total rows represented by durable checkpoints after this invocation.
    pub rows_copied: u64,
    /// Rows physically streamed during this invocation (zero for a fully resumed run).
    pub rows_streamed_this_invocation: u64,
    pub duration_ms: u64,
    pub rows_per_second: f64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct Column {
    name: String,
    data_type: String,
}

pub async fn copy_table(options: &CopyOptions) -> Result<CopyResult> {
    copy_table_inner(options, None).await
}

pub async fn copy_table_with_schema_checkpoint(
    options: &CopyOptions,
    schema_run_id: &str,
    source_table: &str,
) -> Result<CopyResult> {
    copy_table_inner(options, Some((schema_run_id, source_table))).await
}

async fn copy_table_inner(
    options: &CopyOptions,
    schema_checkpoint: Option<(&str, &str)>,
) -> Result<CopyResult> {
    validate_options(options)?;
    let mut source = PgConnection::connect(&options.source)
        .await
        .context("connect to source PostgreSQL")?;
    let mut target = PgConnection::connect(&options.target)
        .await
        .context("connect to target PostgreSQL")?;

    verify_server_compatibility(&mut source, &mut target).await?;
    verify_distinct_physical_table(&mut source, &mut target, options).await?;
    let source_columns = table_columns(&mut source, &options.source_schema, &options.source_table)
        .await
        .context("inspect source table")?;
    let target_columns = table_columns(&mut target, &options.target_schema, &options.target_table)
        .await
        .context("inspect target table")?;
    verify_columns(&source_columns, &target_columns)?;

    let source_name = qualified(&options.source_schema, &options.source_table);
    let target_name = qualified(&options.target_schema, &options.target_table);
    let columns = source_columns
        .iter()
        .map(|column| quote_ident(&column.name))
        .collect::<Vec<_>>()
        .join(", ");

    sqlx::query("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
        .execute(&mut source)
        .await
        .context("start source snapshot")?;
    sqlx::query("BEGIN")
        .execute(&mut target)
        .await
        .context("start target transaction")?;

    if options.truncate_target {
        let truncate = format!("TRUNCATE TABLE {target_name}");
        if let Err(error) = sqlx::query(&truncate).execute(&mut target).await {
            rollback(&mut source, &mut target).await;
            return Err(error).context("truncate target table");
        }
    } else if !options.append {
        let lock = format!("LOCK TABLE {target_name} IN SHARE ROW EXCLUSIVE MODE");
        if let Err(error) = sqlx::query(&lock).execute(&mut target).await {
            rollback(&mut source, &mut target).await;
            return Err(error).context("lock target before empty-table check");
        }
        let nonempty = format!("SELECT EXISTS (SELECT 1 FROM {target_name} LIMIT 1)");
        match sqlx::query_scalar::<_, bool>(&nonempty)
            .fetch_one(&mut target)
            .await
        {
            Ok(true) => {
                rollback(&mut source, &mut target).await;
                bail!("target table is not empty; pass --append or --truncate-target explicitly");
            }
            Ok(false) => {}
            Err(error) => {
                rollback(&mut source, &mut target).await;
                return Err(error).context("check whether target table is empty");
            }
        }
    }

    let copy_out =
        format!("COPY (SELECT {columns} FROM {source_name}) TO STDOUT WITH (FORMAT binary)");
    let copy_in = format!("COPY {target_name} ({columns}) FROM STDIN WITH (FORMAT binary)");
    let started = Instant::now();
    // If either COPY setup fails, dropping the connections rolls back both open
    // transactions. Once COPY IN starts, every later error explicitly aborts it.
    let mut stream = source
        .copy_out_raw(&copy_out)
        .await
        .context("start binary COPY from source")?;
    let mut sink = target
        .copy_in_raw(&copy_in)
        .await
        .context("start binary COPY into target")?;
    let mut bytes_streamed = 0_u64;
    let mut batch = Vec::with_capacity(COPY_BATCH_BYTES);
    loop {
        match stream.try_next().await {
            Ok(Some(chunk)) => {
                bytes_streamed = bytes_streamed.saturating_add(chunk.len() as u64);
                batch.extend_from_slice(&chunk);
                if batch.len() < COPY_BATCH_BYTES {
                    continue;
                }
                if let Err(error) = sink.send(batch.as_slice()).await {
                    drop(stream);
                    let _ = sink.abort("source-to-target COPY stream failed").await;
                    rollback(&mut source, &mut target).await;
                    return Err(error).context("stream binary COPY into target");
                }
                batch.clear();
            }
            Ok(None) => break,
            Err(error) => {
                drop(stream);
                let _ = sink.abort("source COPY stream failed").await;
                rollback(&mut source, &mut target).await;
                return Err(error).context("stream binary COPY from source");
            }
        }
    }
    drop(stream);
    if !batch.is_empty()
        && let Err(error) = sink.send(batch.as_slice()).await
    {
        let _ = sink.abort("source-to-target COPY stream failed").await;
        rollback(&mut source, &mut target).await;
        return Err(error).context("stream final binary COPY batch into target");
    }
    let rows_copied = match sink.finish().await {
        Ok(rows) => rows,
        Err(error) => {
            rollback(&mut source, &mut target).await;
            return Err(error).context("finish binary COPY into target");
        }
    };
    if let Some((run_id, source_table)) = schema_checkpoint {
        let updated = sqlx::query("UPDATE workloadguard.snapshot_tables SET status = 'completed', rows_copied = $3, completed_at = now() WHERE run_id = $1 AND source_table = $2 AND status = 'running'")
            .bind(run_id)
            .bind(source_table)
            .bind(i64::try_from(rows_copied).context("snapshot row count exceeds i64")?)
            .execute(&mut target)
            .await;
        match updated {
            Ok(result) if result.rows_affected() == 1 => {}
            Ok(_) => {
                rollback(&mut source, &mut target).await;
                bail!("schema snapshot table state was not running for {source_table}");
            }
            Err(error) => {
                rollback(&mut source, &mut target).await;
                return Err(error).context("checkpoint streaming schema snapshot");
            }
        }
    }
    if let Err(error) = sqlx::query("COMMIT").execute(&mut target).await {
        let _ = sqlx::query("ROLLBACK").execute(&mut source).await;
        return Err(error).context("commit target COPY");
    }
    sqlx::query("COMMIT")
        .execute(&mut source)
        .await
        .context("finish source snapshot")?;

    let elapsed = started.elapsed();
    let seconds = elapsed.as_secs_f64();
    Ok(CopyResult {
        source: format!("{}.{}", options.source_schema, options.source_table),
        target: format!("{}.{}", options.target_schema, options.target_table),
        format: "postgres_binary_copy",
        rows_copied,
        bytes_streamed,
        duration_ms: elapsed.as_millis() as u64,
        rows_per_second: if seconds > 0.0 {
            rows_copied as f64 / seconds
        } else {
            0.0
        },
        mib_per_second: if seconds > 0.0 {
            bytes_streamed as f64 / 1024.0 / 1024.0 / seconds
        } else {
            0.0
        },
    })
}

pub async fn copy_table_chunked(
    options: &ChunkedCopyOptions,
    collector: Option<&dyn PressureCollector>,
    mut controller: Option<&mut Controller>,
) -> Result<ChunkedCopyResult> {
    validate_chunked_options(options, collector.is_some(), controller.is_some())?;
    let started = Instant::now();
    let adaptive = collector.is_some();
    let mut source = PgConnection::connect(&options.copy.source)
        .await
        .context("connect to source PostgreSQL")?;
    let mut target = PgConnection::connect(&options.copy.target)
        .await
        .context("connect to target PostgreSQL")?;
    verify_server_compatibility(&mut source, &mut target).await?;
    verify_distinct_physical_table(&mut source, &mut target, &options.copy).await?;
    let source_columns = table_columns(
        &mut source,
        &options.copy.source_schema,
        &options.copy.source_table,
    )
    .await
    .context("inspect source table")?;
    let target_columns = table_columns(
        &mut target,
        &options.copy.target_schema,
        &options.copy.target_table,
    )
    .await
    .context("inspect target table")?;
    verify_columns(&source_columns, &target_columns)?;
    verify_chunk_key(&mut source, options).await?;

    let source_name = qualified(&options.copy.source_schema, &options.copy.source_table);
    let target_name = qualified(&options.copy.target_schema, &options.copy.target_table);
    let key = quote_ident(&options.chunk_key);
    let columns = source_columns
        .iter()
        .map(|column| quote_ident(&column.name))
        .collect::<Vec<_>>()
        .join(", ");
    let source_identity: String = sqlx::query_scalar(
        "SELECT system_identifier::text || ':' || current_database() FROM pg_control_system()",
    )
    .fetch_one(&mut source)
    .await
    .context("read source system identity for resumable COPY")?;
    let bounds: (Option<i64>, Option<i64>) = sqlx::query_as(&format!(
        "SELECT min({key})::bigint, max({key})::bigint FROM {source_name}"
    ))
    .fetch_one(&mut source)
    .await
    .context("discover COPY key bounds")?;
    let Some(range_start) = bounds.0 else {
        prepare_empty_target(&mut target, options, &target_name).await?;
        return Ok(ChunkedCopyResult {
            run_id: options.run_id.clone(),
            source: format!(
                "{}.{}",
                options.copy.source_schema, options.copy.source_table
            ),
            target: format!(
                "{}.{}",
                options.copy.target_schema, options.copy.target_table
            ),
            chunk_key: options.chunk_key.clone(),
            adaptive,
            range_start: None,
            range_end_exclusive: None,
            chunks: vec![],
            rows_copied: 0,
            rows_streamed_this_invocation: 0,
            duration_ms: started.elapsed().as_millis() as u64,
            rows_per_second: 0.0,
        });
    };
    let range_end = bounds
        .1
        .context("source COPY key maximum is missing")?
        .checked_add(1)
        .context("chunk key maximum cannot be i64::MAX")?;

    ensure_copy_checkpoint_schema(&mut target).await?;
    let lock_name = format!(
        "workloadguard:copy:{}:{}",
        options.copy.target_schema, options.copy.target_table
    );
    let locked: bool = sqlx::query_scalar("SELECT pg_try_advisory_lock(hashtextextended($1, 0))")
        .bind(&lock_name)
        .fetch_one(&mut target)
        .await?;
    if !locked {
        bail!("another chunked COPY holds the target table lock");
    }
    prepare_copy_run(
        &mut target,
        options,
        &source_identity,
        range_start,
        range_end,
        &target_name,
    )
    .await?;

    let mut lower = range_start;
    let mut chunk_rows = options.initial_chunk_rows;
    let mut chunk_sizer = AdaptiveChunkSizer::new(options);
    let mut results = Vec::new();
    while lower < range_end {
        if let Some(checkpoint) = load_copy_checkpoint(&mut target, &options.run_id, lower).await? {
            lower = checkpoint.upper_bound;
            results.push(checkpoint);
            continue;
        }

        let decision =
            if let (Some(collector), Some(controller)) = (collector, controller.as_deref_mut()) {
                loop {
                    let metrics = collector.collect().await?;
                    let decision = controller.evaluate(&metrics, Utc::now());
                    if decision.allowed_concurrency > 0 {
                        break Some(decision);
                    }
                    tokio::time::sleep(Duration::from_secs(options.metrics_interval_seconds)).await;
                }
            } else {
                None
            };

        let upper = lower
            .saturating_add(i64::try_from(chunk_rows).context("chunk size exceeds i64")?)
            .min(range_end);
        let range_context = RangeCopyContext {
            source_name: &source_name,
            target_name: &target_name,
            columns: &columns,
            key: &key,
            run_id: &options.run_id,
        };
        let result = copy_range_once(
            &mut source,
            &mut target,
            &range_context,
            lower,
            upper,
            chunk_rows,
            decision,
        )
        .await?;
        if adaptive {
            chunk_rows = chunk_sizer.observe(
                result.duration_ms,
                result.decision.as_ref().map(|item| &item.reason),
            );
        }
        lower = upper;
        results.push(result);
    }

    let rows_copied = results.iter().map(|result| result.rows_copied).sum();
    let rows_streamed_this_invocation = results
        .iter()
        .filter(|result| !result.skipped_checkpointed)
        .map(|result| result.rows_copied)
        .sum();
    let duration = started.elapsed();
    Ok(ChunkedCopyResult {
        run_id: options.run_id.clone(),
        source: format!(
            "{}.{}",
            options.copy.source_schema, options.copy.source_table
        ),
        target: format!(
            "{}.{}",
            options.copy.target_schema, options.copy.target_table
        ),
        chunk_key: options.chunk_key.clone(),
        adaptive,
        range_start: Some(range_start),
        range_end_exclusive: Some(range_end),
        chunks: results,
        rows_copied,
        rows_streamed_this_invocation,
        duration_ms: duration.as_millis() as u64,
        rows_per_second: rows_streamed_this_invocation as f64 / duration.as_secs_f64(),
    })
}

struct RangeCopyContext<'a> {
    source_name: &'a str,
    target_name: &'a str,
    columns: &'a str,
    key: &'a str,
    run_id: &'a str,
}

async fn copy_range_once(
    source: &mut PgConnection,
    target: &mut PgConnection,
    context: &RangeCopyContext<'_>,
    lower: i64,
    upper: i64,
    requested_chunk_rows: u64,
    decision: Option<AdmissionDecision>,
) -> Result<ChunkResult> {
    sqlx::query("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
        .execute(&mut *source)
        .await?;
    sqlx::query("BEGIN").execute(&mut *target).await?;
    let copy_out = format!(
        "COPY (SELECT {} FROM {} WHERE {} >= {lower} AND {} < {upper}) TO STDOUT WITH (FORMAT binary)",
        context.columns, context.source_name, context.key, context.key
    );
    let copy_in = format!(
        "COPY {} ({}) FROM STDIN WITH (FORMAT binary)",
        context.target_name, context.columns
    );
    let started = Instant::now();
    let mut stream = source.copy_out_raw(&copy_out).await?;
    let mut sink = target.copy_in_raw(&copy_in).await?;
    let mut batch = Vec::with_capacity(COPY_BATCH_BYTES);
    loop {
        match stream.try_next().await {
            Ok(Some(chunk)) => {
                batch.extend_from_slice(&chunk);
                if batch.len() >= COPY_BATCH_BYTES {
                    if let Err(error) = sink.send(batch.as_slice()).await {
                        drop(stream);
                        let _ = sink.abort("chunked COPY stream failed").await;
                        rollback(source, target).await;
                        return Err(error).context("stream chunk into target");
                    }
                    batch.clear();
                }
            }
            Ok(None) => break,
            Err(error) => {
                drop(stream);
                let _ = sink.abort("source chunk stream failed").await;
                rollback(source, target).await;
                return Err(error).context("stream chunk from source");
            }
        }
    }
    drop(stream);
    if !batch.is_empty()
        && let Err(error) = sink.send(batch.as_slice()).await
    {
        let _ = sink.abort("chunked COPY stream failed").await;
        rollback(source, target).await;
        return Err(error).context("stream final chunk batch");
    }
    let rows = match sink.finish().await {
        Ok(rows) => rows,
        Err(error) => {
            rollback(source, target).await;
            return Err(error).context("finish chunked COPY");
        }
    };
    let duration_ms = started.elapsed().as_millis() as u64;
    let inserted = sqlx::query("INSERT INTO workloadguard.copy_chunks (run_id, lower_bound, upper_bound, rows_copied, duration_ms) VALUES ($1,$2,$3,$4,$5) ON CONFLICT DO NOTHING")
        .bind(context.run_id)
        .bind(lower)
        .bind(upper)
        .bind(i64::try_from(rows).context("row count exceeds i64")?)
        .bind(i64::try_from(duration_ms).context("duration exceeds i64")?)
        .execute(&mut *target)
        .await?;
    if inserted.rows_affected() != 1 {
        rollback(source, target).await;
        bail!("chunk checkpoint already exists unexpectedly for lower bound {lower}");
    }
    if let Err(error) = sqlx::query("COMMIT").execute(&mut *target).await {
        let _ = sqlx::query("ROLLBACK").execute(&mut *source).await;
        return Err(error).context("commit COPY chunk and checkpoint");
    }
    sqlx::query("COMMIT").execute(&mut *source).await?;
    Ok(ChunkResult {
        lower_bound: lower,
        upper_bound: upper,
        rows_copied: rows,
        duration_ms,
        requested_chunk_rows,
        skipped_checkpointed: false,
        decision,
    })
}

struct AdaptiveChunkSizer {
    current: u64,
    minimum: u64,
    maximum: u64,
    target_seconds: f64,
    pressure_latched: bool,
    clear_samples: u8,
}

impl AdaptiveChunkSizer {
    fn new(options: &ChunkedCopyOptions) -> Self {
        Self {
            current: options.initial_chunk_rows,
            minimum: options.min_chunk_rows,
            maximum: options.max_chunk_rows,
            target_seconds: options.target_chunk_seconds,
            pressure_latched: false,
            clear_samples: 0,
        }
    }

    fn observe(&mut self, duration_ms: u64, reason: Option<&DecisionReason>) -> u64 {
        if reason == Some(&DecisionReason::UnderPressure) {
            if !self.pressure_latched {
                self.current = (self.current / 2).max(self.minimum);
                self.pressure_latched = true;
            }
            self.clear_samples = 0;
            return self.current;
        }

        if self.pressure_latched {
            self.clear_samples = self.clear_samples.saturating_add(1);
            if self.clear_samples < PRESSURE_CLEAR_SAMPLES {
                return self.current;
            }
            self.pressure_latched = false;
            self.clear_samples = 0;
        }

        let actual_seconds = (duration_ms as f64 / 1000.0).max(0.001);
        let ratio = (self.target_seconds / actual_seconds).clamp(0.5, 2.0);
        let mut next = (self.current as f64 * ratio).round() as u64;
        if reason == Some(&DecisionReason::SpareCapacity) {
            next = next.max(self.current.saturating_add(self.current / 4));
        }
        self.current = next.clamp(self.minimum, self.maximum);
        self.current
    }
}

fn validate_chunked_options(
    options: &ChunkedCopyOptions,
    has_collector: bool,
    has_controller: bool,
) -> Result<()> {
    validate_options(&options.copy)?;
    if !options.immutable_source {
        bail!("chunked COPY requires --immutable-source because ranges use separate snapshots");
    }
    if options.run_id.trim().is_empty() || options.chunk_key.is_empty() {
        bail!("chunked COPY requires a run id and chunk key");
    }
    if options.initial_chunk_rows == 0
        || options.min_chunk_rows == 0
        || options.min_chunk_rows > options.initial_chunk_rows
        || options.initial_chunk_rows > options.max_chunk_rows
    {
        bail!("chunk rows must satisfy 1 <= min <= initial <= max");
    }
    if !options.target_chunk_seconds.is_finite() || options.target_chunk_seconds <= 0.0 {
        bail!("target chunk seconds must be positive");
    }
    if has_collector != has_controller {
        bail!("adaptive chunking requires both a pressure collector and controller");
    }
    if has_collector && options.metrics_interval_seconds == 0 {
        bail!("adaptive metrics interval must be positive");
    }
    Ok(())
}

async fn verify_chunk_key(source: &mut PgConnection, options: &ChunkedCopyOptions) -> Result<()> {
    let row: Option<(String, bool, bool)> = sqlx::query_as(
        "SELECT pg_catalog.format_type(a.atttypid, a.atttypmod), a.attnotnull, EXISTS (SELECT 1 FROM pg_catalog.pg_index i JOIN pg_catalog.pg_class ic ON ic.oid = i.indexrelid JOIN pg_catalog.pg_am am ON am.oid = ic.relam CROSS JOIN LATERAL unnest(i.indkey) WITH ORDINALITY k(attnum, ordinality) WHERE i.indrelid = c.oid AND i.indisvalid AND i.indisready AND k.ordinality = 1 AND k.attnum = a.attnum AND am.amname IN ('btree', 'brin')) FROM pg_catalog.pg_attribute a JOIN pg_catalog.pg_class c ON c.oid = a.attrelid JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = $1 AND c.relname = $2 AND a.attname = $3 AND a.attnum > 0 AND NOT a.attisdropped",
    )
    .bind(&options.copy.source_schema)
    .bind(&options.copy.source_table)
    .bind(&options.chunk_key)
    .fetch_optional(source)
    .await?;
    let Some((data_type, not_null, indexed)) = row else {
        bail!("chunk key {} does not exist", options.chunk_key);
    };
    if !matches!(data_type.as_str(), "smallint" | "integer" | "bigint") {
        bail!("chunk key must be smallint, integer, or bigint; found {data_type}");
    }
    if !indexed {
        bail!("chunk key must be the first column of a valid btree or brin index");
    }
    if !not_null {
        bail!("chunk key must be NOT NULL so range COPY cannot omit rows");
    }
    Ok(())
}

async fn prepare_empty_target(
    target: &mut PgConnection,
    options: &ChunkedCopyOptions,
    target_name: &str,
) -> Result<()> {
    sqlx::query("BEGIN").execute(&mut *target).await?;
    let result = async {
        if options.copy.truncate_target {
            sqlx::query(&format!("TRUNCATE TABLE {target_name}"))
                .execute(&mut *target)
                .await
                .context("truncate target for empty source")?;
        } else if !options.copy.append {
            sqlx::query(&format!(
                "LOCK TABLE {target_name} IN SHARE ROW EXCLUSIVE MODE"
            ))
            .execute(&mut *target)
            .await?;
            let nonempty: bool = sqlx::query_scalar(&format!(
                "SELECT EXISTS (SELECT 1 FROM {target_name} LIMIT 1)"
            ))
            .fetch_one(&mut *target)
            .await?;
            if nonempty {
                bail!("target table is not empty; pass --append or --truncate-target explicitly");
            }
        }
        Ok::<_, anyhow::Error>(())
    }
    .await;
    if let Err(error) = result {
        let _ = sqlx::query("ROLLBACK").execute(&mut *target).await;
        return Err(error);
    }
    sqlx::query("COMMIT").execute(target).await?;
    Ok(())
}

async fn ensure_copy_checkpoint_schema(target: &mut PgConnection) -> Result<()> {
    sqlx::query("CREATE SCHEMA IF NOT EXISTS workloadguard")
        .execute(&mut *target)
        .await?;
    sqlx::query("CREATE TABLE IF NOT EXISTS workloadguard.copy_runs (run_id text PRIMARY KEY, source_identity text NOT NULL, source_schema text NOT NULL, source_table text NOT NULL, target_schema text NOT NULL, target_table text NOT NULL, chunk_key text NOT NULL, range_start bigint NOT NULL, range_end bigint NOT NULL, created_at timestamptz NOT NULL DEFAULT now())")
        .execute(&mut *target)
        .await?;
    sqlx::query("CREATE TABLE IF NOT EXISTS workloadguard.copy_chunks (run_id text NOT NULL REFERENCES workloadguard.copy_runs(run_id), lower_bound bigint NOT NULL, upper_bound bigint NOT NULL CHECK (upper_bound > lower_bound), rows_copied bigint NOT NULL CHECK (rows_copied >= 0), duration_ms bigint NOT NULL CHECK (duration_ms >= 0), completed_at timestamptz NOT NULL DEFAULT now(), PRIMARY KEY(run_id, lower_bound))")
        .execute(target)
        .await?;
    Ok(())
}

#[derive(sqlx::FromRow)]
struct CopyRunRow {
    source_identity: String,
    source_schema: String,
    source_table: String,
    target_schema: String,
    target_table: String,
    chunk_key: String,
    range_start: i64,
    range_end: i64,
}

async fn prepare_copy_run(
    target: &mut PgConnection,
    options: &ChunkedCopyOptions,
    source_identity: &str,
    range_start: i64,
    range_end: i64,
    target_name: &str,
) -> Result<()> {
    let existing = sqlx::query_as::<_, CopyRunRow>("SELECT source_identity, source_schema, source_table, target_schema, target_table, chunk_key, range_start, range_end FROM workloadguard.copy_runs WHERE run_id = $1")
        .bind(&options.run_id)
        .fetch_optional(&mut *target)
        .await?;
    if let Some(run) = existing {
        let matches = run.source_identity == source_identity
            && run.source_schema == options.copy.source_schema
            && run.source_table == options.copy.source_table
            && run.target_schema == options.copy.target_schema
            && run.target_table == options.copy.target_table
            && run.chunk_key == options.chunk_key
            && run.range_start == range_start
            && run.range_end == range_end;
        if !matches {
            bail!("run id exists with a different source, target, key, or range");
        }
        return Ok(());
    }

    sqlx::query("BEGIN").execute(&mut *target).await?;
    if options.copy.truncate_target {
        if let Err(error) = sqlx::query(&format!("TRUNCATE TABLE {target_name}"))
            .execute(&mut *target)
            .await
        {
            let _ = sqlx::query("ROLLBACK").execute(&mut *target).await;
            return Err(error).context("truncate target for new chunked COPY run");
        }
    } else if !options.copy.append {
        sqlx::query(&format!(
            "LOCK TABLE {target_name} IN SHARE ROW EXCLUSIVE MODE"
        ))
        .execute(&mut *target)
        .await?;
        let nonempty: bool = sqlx::query_scalar(&format!(
            "SELECT EXISTS (SELECT 1 FROM {target_name} LIMIT 1)"
        ))
        .fetch_one(&mut *target)
        .await?;
        if nonempty {
            let _ = sqlx::query("ROLLBACK").execute(&mut *target).await;
            bail!("target table is not empty; pass --append or --truncate-target explicitly");
        }
    }
    let inserted = sqlx::query("INSERT INTO workloadguard.copy_runs (run_id, source_identity, source_schema, source_table, target_schema, target_table, chunk_key, range_start, range_end) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)")
        .bind(&options.run_id)
        .bind(source_identity)
        .bind(&options.copy.source_schema)
        .bind(&options.copy.source_table)
        .bind(&options.copy.target_schema)
        .bind(&options.copy.target_table)
        .bind(&options.chunk_key)
        .bind(range_start)
        .bind(range_end)
        .execute(&mut *target)
        .await;
    if let Err(error) = inserted {
        let _ = sqlx::query("ROLLBACK").execute(&mut *target).await;
        return Err(error).context("create chunked COPY run");
    }
    sqlx::query("COMMIT").execute(target).await?;
    Ok(())
}

async fn load_copy_checkpoint(
    target: &mut PgConnection,
    run_id: &str,
    lower_bound: i64,
) -> Result<Option<ChunkResult>> {
    let row: Option<(i64, i64, i64)> = sqlx::query_as("SELECT upper_bound, rows_copied, duration_ms FROM workloadguard.copy_chunks WHERE run_id = $1 AND lower_bound = $2")
        .bind(run_id)
        .bind(lower_bound)
        .fetch_optional(target)
        .await?;
    row.map(|(upper_bound, rows_copied, duration_ms)| {
        Ok(ChunkResult {
            lower_bound,
            upper_bound,
            rows_copied: u64::try_from(rows_copied).context("negative checkpoint row count")?,
            duration_ms: u64::try_from(duration_ms).context("negative checkpoint duration")?,
            requested_chunk_rows: u64::try_from(upper_bound - lower_bound)
                .context("invalid checkpoint bounds")?,
            skipped_checkpointed: true,
            decision: None,
        })
    })
    .transpose()
}

fn validate_options(options: &CopyOptions) -> Result<()> {
    if options.source.trim().is_empty() || options.target.trim().is_empty() {
        bail!("mirror copy requires non-empty source and target connection strings");
    }
    for (label, value) in [
        ("source schema", &options.source_schema),
        ("source table", &options.source_table),
        ("target schema", &options.target_schema),
        ("target table", &options.target_table),
    ] {
        if value.is_empty() || value.contains('\0') {
            bail!("{label} must be non-empty and cannot contain a NUL byte");
        }
    }
    if options.truncate_target && options.append {
        bail!("--truncate-target and --append are mutually exclusive");
    }
    if options.source == options.target
        && options.source_schema == options.target_schema
        && options.source_table == options.target_table
    {
        bail!("source and target resolve to the same connection and table");
    }
    Ok(())
}

async fn verify_server_compatibility(
    source: &mut PgConnection,
    target: &mut PgConnection,
) -> Result<()> {
    let source_version: i32 =
        sqlx::query_scalar("SELECT current_setting('server_version_num')::int")
            .fetch_one(&mut *source)
            .await?;
    let target_version: i32 =
        sqlx::query_scalar("SELECT current_setting('server_version_num')::int")
            .fetch_one(&mut *target)
            .await?;
    if source_version / 10_000 != target_version / 10_000 {
        bail!(
            "binary COPY requires the same PostgreSQL major version (source {}, target {})",
            source_version / 10_000,
            target_version / 10_000
        );
    }
    let source_encoding: String = sqlx::query_scalar("SELECT current_setting('server_encoding')")
        .fetch_one(&mut *source)
        .await?;
    let target_encoding: String = sqlx::query_scalar("SELECT current_setting('server_encoding')")
        .fetch_one(&mut *target)
        .await?;
    if source_encoding != target_encoding {
        bail!(
            "binary COPY requires matching server encodings (source {source_encoding}, target {target_encoding})"
        );
    }
    Ok(())
}

async fn verify_distinct_physical_table(
    source: &mut PgConnection,
    target: &mut PgConnection,
    options: &CopyOptions,
) -> Result<()> {
    let source_identity: (String, String) = sqlx::query_as(
        "SELECT system_identifier::text, current_database() FROM pg_control_system()",
    )
    .fetch_one(&mut *source)
    .await
    .context("read source database identity for COPY safety")?;
    let target_identity: (String, String) = sqlx::query_as(
        "SELECT system_identifier::text, current_database() FROM pg_control_system()",
    )
    .fetch_one(&mut *target)
    .await
    .context("read target database identity for COPY safety")?;
    if source_identity == target_identity
        && options.source_schema == options.target_schema
        && options.source_table == options.target_table
    {
        bail!("source and target resolve to the same physical database table");
    }
    Ok(())
}

async fn table_columns(
    connection: &mut PgConnection,
    schema: &str,
    table: &str,
) -> Result<Vec<Column>> {
    let exists: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = $1 AND c.relname = $2 AND c.relkind IN ('r', 'p'))",
    )
    .bind(schema)
    .bind(table)
    .fetch_one(&mut *connection)
    .await?;
    if !exists {
        bail!("table {}.{} does not exist", schema, table);
    }
    let columns = sqlx::query_as::<_, (String, String)>(
        "SELECT a.attname, pg_catalog.format_type(a.atttypid, a.atttypmod) FROM pg_catalog.pg_attribute a JOIN pg_catalog.pg_class c ON c.oid = a.attrelid JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = $1 AND c.relname = $2 AND a.attnum > 0 AND NOT a.attisdropped AND a.attgenerated = '' ORDER BY a.attnum",
    )
    .bind(schema)
    .bind(table)
    .fetch_all(connection)
    .await?
    .into_iter()
    .map(|(name, data_type)| Column { name, data_type })
    .collect::<Vec<_>>();
    if columns.is_empty() {
        bail!("table {}.{} has no copyable columns", schema, table);
    }
    Ok(columns)
}

fn verify_columns(source: &[Column], target: &[Column]) -> Result<()> {
    if source == target {
        return Ok(());
    }
    let describe = |columns: &[Column]| {
        columns
            .iter()
            .map(|column| format!("{} {}", column.name, column.data_type))
            .collect::<Vec<_>>()
            .join(", ")
    };
    bail!(
        "source and target copyable columns must match exactly\nsource: {}\ntarget: {}",
        describe(source),
        describe(target)
    )
}

fn quote_ident(identifier: &str) -> String {
    format!("\"{}\"", identifier.replace('"', "\"\""))
}

fn qualified(schema: &str, table: &str) -> String {
    format!("{}.{}", quote_ident(schema), quote_ident(table))
}

async fn rollback(source: &mut PgConnection, target: &mut PgConnection) {
    let _ = sqlx::query("ROLLBACK").execute(target).await;
    let _ = sqlx::query("ROLLBACK").execute(source).await;
}

#[cfg(test)]
mod tests {
    use super::*;

    fn options() -> CopyOptions {
        CopyOptions {
            source: "source".into(),
            target: "target".into(),
            source_schema: "public".into(),
            source_table: "events".into(),
            target_schema: "public".into(),
            target_table: "events".into(),
            truncate_target: false,
            append: false,
        }
    }

    #[test]
    fn quotes_identifiers() {
        assert_eq!(qualified("Odd Schema", "a\"b"), "\"Odd Schema\".\"a\"\"b\"");
    }

    #[test]
    fn rejects_conflicting_target_modes() {
        let mut value = options();
        value.truncate_target = true;
        value.append = true;
        assert!(validate_options(&value).is_err());
    }

    #[test]
    fn rejects_copying_a_table_onto_itself() {
        let mut value = options();
        value.target = value.source.clone();
        assert!(validate_options(&value).is_err());
    }

    #[test]
    fn requires_exact_column_compatibility() {
        let source = vec![Column {
            name: "id".into(),
            data_type: "bigint".into(),
        }];
        assert!(verify_columns(&source, &source).is_ok());
        let target = vec![Column {
            name: "id".into(),
            data_type: "integer".into(),
        }];
        assert!(verify_columns(&source, &target).is_err());
    }

    fn chunk_options() -> ChunkedCopyOptions {
        ChunkedCopyOptions {
            copy: options(),
            run_id: "run".into(),
            chunk_key: "id".into(),
            initial_chunk_rows: 200_000,
            min_chunk_rows: 25_000,
            max_chunk_rows: 1_000_000,
            target_chunk_seconds: 2.0,
            immutable_source: true,
            metrics_interval_seconds: 1,
        }
    }

    #[test]
    fn repeated_pressure_shrinks_only_once() {
        let mut sizer = AdaptiveChunkSizer::new(&chunk_options());
        assert_eq!(
            sizer.observe(500, Some(&DecisionReason::UnderPressure)),
            100_000
        );
        assert_eq!(
            sizer.observe(500, Some(&DecisionReason::UnderPressure)),
            100_000
        );
    }

    #[test]
    fn pressure_rearms_after_three_clear_samples() {
        let mut sizer = AdaptiveChunkSizer::new(&chunk_options());
        assert_eq!(
            sizer.observe(2_000, Some(&DecisionReason::UnderPressure)),
            100_000
        );
        for _ in 0..2 {
            assert_eq!(sizer.observe(2_000, Some(&DecisionReason::Stable)), 100_000);
        }
        assert_eq!(sizer.observe(2_000, Some(&DecisionReason::Stable)), 100_000);
        assert_eq!(
            sizer.observe(2_000, Some(&DecisionReason::UnderPressure)),
            50_000
        );
    }

    #[test]
    fn duration_feedback_is_bounded() {
        let mut options = chunk_options();
        options.initial_chunk_rows = 100_000;
        options.max_chunk_rows = 150_000;
        let mut sizer = AdaptiveChunkSizer::new(&options);
        assert_eq!(sizer.observe(10_000, None), 50_000);
        sizer.current = 100_000;
        assert_eq!(sizer.observe(100, None), 150_000);
    }
}
