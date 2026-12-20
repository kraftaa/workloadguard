use std::{
    collections::HashSet,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use anyhow::{Context, Result, anyhow, bail};
use chrono::{DateTime, Duration as ChronoDuration, Utc};
use clap::{Parser, Subcommand};
use sha2::{Digest, Sha256};
use tokio::task::JoinSet;
use tracing::{error, info, warn};
use uuid::Uuid;

use workloadguard::{
    checkpoint,
    config::Config,
    controller::Controller,
    executor::{Executor, TaskResult, validate_task_sql},
    incremental, incremental_sync,
    metrics::{PostgresCollector, PressureCollector, PressureSnapshot, StaticCollector},
    mirror::{self, PlanOptions},
    profile::Profiler,
    reporting::{self, RunReport},
    scheduler, sweep,
    transport::{self, ChunkedCopyOptions, CopyOptions},
};

#[derive(Parser)]
#[command(version, about)]
struct Cli {
    #[command(subcommand)]
    command: Command,
    #[arg(long, global = true, default_value = "config.yaml")]
    config: PathBuf,
    /// Read a PressureSnapshot JSON file instead of connecting to the source.
    #[arg(long, global = true)]
    metrics_file: Option<PathBuf>,
}

#[derive(Subcommand)]
enum Command {
    /// Validate configuration, SQL files, and dependency graph.
    Validate,
    /// Collect and display a source pressure snapshot.
    Inspect,
    /// Record controller recommendations without executing SQL.
    Observe {
        /// Number of observations; 0 continues until Ctrl-C.
        #[arg(long, default_value_t = 1)]
        iterations: u32,
    },
    /// Show expanded tasks, ordering, slack, and feasibility.
    Plan,
    /// Execute the configured workload.
    Run,
    /// Resume an interrupted run using durable destination checkpoints.
    Resume {
        #[arg(long)]
        run_id: String,
    },
    /// Run the workload once per fixed concurrency level and compare throughput.
    Sweep {
        /// Comma-separated concurrency levels, e.g. 1,2,4.
        #[arg(long, value_delimiter = ',', required = true)]
        levels: Vec<usize>,
        /// SQL run on the destination before every level, e.g. TRUNCATE of the target.
        #[arg(long, conflicts_with = "no_reset")]
        reset_sql: Option<PathBuf>,
        /// Run levels without resetting the destination (only for workloads that redo
        /// the same work every time).
        #[arg(long)]
        no_reset: bool,
        /// Repeat the whole sweep, alternating level order to cancel cache warm-up.
        #[arg(long, default_value_t = 1)]
        repeat: u32,
    },
    /// Print the JSON report for a run.
    Report {
        #[arg(long)]
        run_id: String,
    },
    /// Inspect PostgreSQL catalogs and propose a conservative synchronization plan.
    Mirror {
        #[command(subcommand)]
        command: Box<MirrorCommand>,
    },
}

#[derive(Subcommand)]
enum MirrorCommand {
    /// Build a read-only source-to-target plan. This never creates or copies data.
    Plan {
        #[arg(long)]
        source: String,
        #[arg(long)]
        target: String,
        #[arg(long, value_delimiter = ',', default_value = "public")]
        schema: Vec<String>,
        #[arg(long, default_value_t = 64)]
        small_table_mb: u64,
        /// Emit machine-readable JSON.
        #[arg(long)]
        json: bool,
    },
    /// Create a compatible target table if needed and copy one immutable source snapshot.
    Snapshot {
        #[arg(long)]
        source: String,
        #[arg(long)]
        target: String,
        #[arg(long, default_value = "public")]
        source_schema: String,
        #[arg(long)]
        source_table: String,
        #[arg(long)]
        target_schema: Option<String>,
        #[arg(long)]
        target_table: Option<String>,
        /// Explicitly replace rows in an existing target table for a new run.
        #[arg(long)]
        replace_existing: bool,
        /// Adapt integer-key range sizes using protection settings from --config.
        #[arg(long)]
        adaptive: bool,
        #[arg(long, default_value_t = 250_000)]
        chunk_rows: u64,
        #[arg(long, requires = "adaptive", default_value_t = 25_000)]
        min_chunk_rows: u64,
        #[arg(long, requires = "adaptive", default_value_t = 1_000_000)]
        max_chunk_rows: u64,
        #[arg(long, requires = "adaptive", default_value_t = 2.0)]
        target_chunk_seconds: f64,
        /// Required acknowledgement: resumable ranges use separate source snapshots.
        #[arg(long, required = true)]
        immutable_source: bool,
        /// Reuse this id to resume committed integer-key ranges.
        #[arg(long)]
        run_id: Option<String>,
        /// Emit machine-readable JSON.
        #[arg(long)]
        json: bool,
    },
    /// Snapshot every supported table in one schema with durable per-table resume state.
    SchemaSnapshot {
        #[arg(long)]
        source: String,
        #[arg(long)]
        target: String,
        #[arg(long, default_value = "public")]
        source_schema: String,
        #[arg(long)]
        target_schema: Option<String>,
        #[arg(long)]
        replace_existing: bool,
        #[arg(long)]
        adaptive: bool,
        #[arg(long, default_value_t = 250_000)]
        chunk_rows: u64,
        #[arg(long, requires = "adaptive", default_value_t = 25_000)]
        min_chunk_rows: u64,
        #[arg(long, requires = "adaptive", default_value_t = 1_000_000)]
        max_chunk_rows: u64,
        #[arg(long, requires = "adaptive", default_value_t = 2.0)]
        target_chunk_seconds: f64,
        #[arg(long, required = true)]
        immutable_source: bool,
        /// Reuse this parent id to skip completed tables and resume active ranges.
        #[arg(long)]
        run_id: Option<String>,
        #[arg(long)]
        json: bool,
    },
    /// Upsert rows selected by an indexed timestamptz watermark and optionally reconcile deletes.
    Sync {
        #[arg(long)]
        source: String,
        #[arg(long)]
        target: String,
        #[arg(long, default_value = "public")]
        source_schema: String,
        #[arg(long)]
        source_table: String,
        #[arg(long)]
        target_schema: Option<String>,
        #[arg(long)]
        target_table: Option<String>,
        /// Explicitly approved NOT NULL timestamptz column leading a btree or BRIN index.
        #[arg(long)]
        watermark_column: String,
        /// RFC 3339 lower bound used only when no durable cursor exists.
        #[arg(long, default_value = "1970-01-01T00:00:00Z")]
        initial_watermark: String,
        /// Re-read this many seconds before the durable cursor to cover late commits.
        #[arg(long, default_value_t = 300)]
        lookback_seconds: i64,
        /// Adapt future chunk sizes using protection settings from --config.
        #[arg(long)]
        adaptive: bool,
        #[arg(long, default_value_t = 50_000)]
        chunk_rows: u64,
        #[arg(long, requires = "adaptive", default_value_t = 5_000)]
        min_chunk_rows: u64,
        #[arg(long, requires = "adaptive", default_value_t = 500_000)]
        max_chunk_rows: u64,
        #[arg(long, requires = "adaptive", default_value_t = 2.0)]
        target_chunk_seconds: f64,
        /// Compare the complete source primary-key set and delete missing target rows.
        #[arg(long)]
        reconcile_deletes: bool,
        /// Idempotency key; retrying a completed ID returns its recorded result.
        #[arg(long)]
        run_id: Option<String>,
        #[arg(long)]
        json: bool,
    },
    /// Experimentally stream one pre-created table through PostgreSQL binary COPY.
    Copy {
        #[arg(long)]
        source: String,
        #[arg(long)]
        target: String,
        #[arg(long, default_value = "public")]
        source_schema: String,
        #[arg(long)]
        source_table: String,
        #[arg(long)]
        target_schema: Option<String>,
        #[arg(long)]
        target_table: Option<String>,
        /// Atomically truncate the target before copying.
        #[arg(long, conflicts_with = "append")]
        truncate_target: bool,
        /// Explicitly allow copying into a non-empty target.
        #[arg(long)]
        append: bool,
        /// Emit machine-readable JSON.
        #[arg(long)]
        json: bool,
        /// Indexed integer column used to divide the table into resumable ranges.
        #[arg(long, requires = "immutable_source")]
        chunk_key: Option<String>,
        /// Initial/fixed key-range width. Requires --chunk-key.
        #[arg(long, requires = "chunk_key", default_value_t = 250_000)]
        chunk_rows: u64,
        /// Adapt future range widths using protection settings from --config.
        #[arg(long, requires = "chunk_key")]
        adaptive: bool,
        #[arg(long, requires = "adaptive", default_value_t = 25_000)]
        min_chunk_rows: u64,
        #[arg(long, requires = "adaptive", default_value_t = 1_000_000)]
        max_chunk_rows: u64,
        #[arg(long, requires = "adaptive", default_value_t = 2.0)]
        target_chunk_seconds: f64,
        /// Required acknowledgement: ranges use separate source snapshots.
        #[arg(long, requires = "chunk_key")]
        immutable_source: bool,
        /// Reuse this id to resume completed range checkpoints.
        #[arg(long, requires = "chunk_key")]
        run_id: Option<String>,
    },
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .with_target(false)
        .compact()
        .with_writer(std::io::stderr)
        .init();
    let cli = Cli::parse();
    let config_path = cli.config.clone();
    if let Command::Mirror { command } = cli.command {
        match *command {
            MirrorCommand::Plan {
                source,
                target,
                schema,
                small_table_mb,
                json,
            } => {
                let options = PlanOptions::new(source, target, schema, small_table_mb)?;
                let plan = mirror::build_plan(&options).await?;
                mirror::print_plan(&plan, json)?;
            }
            MirrorCommand::Snapshot {
                source,
                target,
                source_schema,
                source_table,
                target_schema,
                target_table,
                replace_existing,
                adaptive,
                chunk_rows,
                min_chunk_rows,
                max_chunk_rows,
                target_chunk_seconds,
                immutable_source,
                run_id,
                json,
            } => {
                snapshot_table(
                    &config_path,
                    source,
                    target,
                    source_schema,
                    source_table,
                    target_schema,
                    target_table,
                    replace_existing,
                    adaptive,
                    chunk_rows,
                    min_chunk_rows,
                    max_chunk_rows,
                    target_chunk_seconds,
                    immutable_source,
                    run_id,
                    json,
                )
                .await?;
            }
            MirrorCommand::SchemaSnapshot {
                source,
                target,
                source_schema,
                target_schema,
                replace_existing,
                adaptive,
                chunk_rows,
                min_chunk_rows,
                max_chunk_rows,
                target_chunk_seconds,
                immutable_source,
                run_id,
                json,
            } => {
                snapshot_schema(
                    &config_path,
                    source,
                    target,
                    source_schema,
                    target_schema,
                    replace_existing,
                    adaptive,
                    chunk_rows,
                    min_chunk_rows,
                    max_chunk_rows,
                    target_chunk_seconds,
                    immutable_source,
                    run_id,
                    json,
                )
                .await?;
            }
            MirrorCommand::Sync {
                source,
                target,
                source_schema,
                source_table,
                target_schema,
                target_table,
                watermark_column,
                initial_watermark,
                lookback_seconds,
                adaptive,
                chunk_rows,
                min_chunk_rows,
                max_chunk_rows,
                target_chunk_seconds,
                reconcile_deletes,
                run_id,
                json,
            } => {
                sync_table(
                    &config_path,
                    source,
                    target,
                    source_schema,
                    source_table,
                    target_schema,
                    target_table,
                    watermark_column,
                    initial_watermark,
                    lookback_seconds,
                    adaptive,
                    chunk_rows,
                    min_chunk_rows,
                    max_chunk_rows,
                    target_chunk_seconds,
                    reconcile_deletes,
                    run_id,
                    json,
                )
                .await?;
            }
            MirrorCommand::Copy {
                source,
                target,
                source_schema,
                source_table,
                target_schema,
                target_table,
                truncate_target,
                append,
                json,
                chunk_key,
                chunk_rows,
                adaptive,
                min_chunk_rows,
                max_chunk_rows,
                target_chunk_seconds,
                immutable_source,
                run_id,
            } => {
                let options = CopyOptions {
                    source,
                    target,
                    target_schema: target_schema.unwrap_or_else(|| source_schema.clone()),
                    target_table: target_table.unwrap_or_else(|| source_table.clone()),
                    source_schema,
                    source_table,
                    truncate_target,
                    append,
                };
                if let Some(chunk_key) = chunk_key {
                    let run_id = run_id.unwrap_or_else(|| Uuid::new_v4().to_string());
                    if adaptive {
                        let adaptive_config = Config::load(&config_path)?;
                        if adaptive_config.source.connection != options.source
                            || adaptive_config.destination.connection != options.target
                        {
                            bail!(
                                "adaptive COPY requires --source/--target to match the configured source and destination"
                            );
                        }
                        let collector =
                            PostgresCollector::connect(adaptive_config.source.clone()).await?;
                        let mut controller = Controller::new(
                            adaptive_config.protection,
                            adaptive_config.execution.clone(),
                        );
                        let chunked = ChunkedCopyOptions {
                            copy: options,
                            run_id,
                            chunk_key,
                            initial_chunk_rows: chunk_rows,
                            min_chunk_rows,
                            max_chunk_rows,
                            target_chunk_seconds,
                            immutable_source,
                            metrics_interval_seconds: adaptive_config
                                .execution
                                .metrics_interval_seconds,
                        };
                        let result = transport::copy_table_chunked(
                            &chunked,
                            Some(&collector),
                            Some(&mut controller),
                        )
                        .await?;
                        print_chunked_copy_result(&result, json)?;
                    } else {
                        let chunked = ChunkedCopyOptions {
                            copy: options,
                            run_id,
                            chunk_key,
                            initial_chunk_rows: chunk_rows,
                            min_chunk_rows: chunk_rows,
                            max_chunk_rows: chunk_rows,
                            target_chunk_seconds,
                            immutable_source,
                            metrics_interval_seconds: 1,
                        };
                        let result = transport::copy_table_chunked(&chunked, None, None).await?;
                        print_chunked_copy_result(&result, json)?;
                    }
                } else {
                    let result = transport::copy_table(&options).await?;
                    if json {
                        println!("{}", serde_json::to_string_pretty(&result)?);
                    } else {
                        println!(
                            "copied {} rows ({:.1} MiB) in {:.3}s: {:.0} rows/s, {:.1} MiB/s",
                            result.rows_copied,
                            result.bytes_streamed as f64 / 1024.0 / 1024.0,
                            result.duration_ms as f64 / 1000.0,
                            result.rows_per_second,
                            result.mib_per_second
                        );
                    }
                }
            }
        }
        return Ok(());
    }

    let config = Config::load(&cli.config)?;
    let validation_tasks = scheduler::expand(&config, Utc::now());
    for task in &validation_tasks {
        validate_task_sql(task)?;
    }
    match cli.command {
        Command::Validate => println!(
            "valid: {} workloads, max concurrency {}",
            config.workloads.len(),
            config.execution.max_concurrency
        ),
        Command::Inspect => println!(
            "{}",
            serde_json::to_string_pretty(
                &collector(&config, cli.metrics_file.as_deref())
                    .await?
                    .collect()
                    .await?
            )?
        ),
        Command::Observe { iterations } => {
            observe(config, cli.metrics_file.as_deref(), iterations).await?
        }
        Command::Plan => print_plan(&config),
        Command::Run => run(config, cli.metrics_file.as_deref(), None).await?,
        Command::Sweep {
            levels,
            reset_sql,
            no_reset,
            repeat,
        } => {
            sweep(
                config,
                cli.metrics_file.as_deref(),
                levels,
                reset_sql,
                no_reset,
                repeat,
            )
            .await?
        }
        Command::Resume { run_id } => {
            run(config, cli.metrics_file.as_deref(), Some(run_id)).await?
        }
        Command::Report { run_id } => println!(
            "{}",
            serde_json::to_string_pretty(&reporting::load(&config.report_dir(), &run_id)?)?
        ),
        Command::Mirror { .. } => unreachable!("mirror commands return before config loading"),
    }
    Ok(())
}

fn print_chunked_copy_result(result: &transport::ChunkedCopyResult, json: bool) -> Result<()> {
    if json {
        println!("{}", serde_json::to_string_pretty(result)?);
    } else {
        println!(
            "run {}: streamed {} rows ({} total checkpointed) across {} chunks over {:.3}s: {:.0} rows/s{}",
            result.run_id,
            result.rows_streamed_this_invocation,
            result.rows_copied,
            result.chunks.len(),
            result.duration_ms as f64 / 1000.0,
            result.rows_per_second,
            if result.adaptive { " (adaptive)" } else { "" }
        );
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn snapshot_table(
    config_path: &Path,
    source: String,
    target: String,
    source_schema: String,
    source_table: String,
    target_schema: Option<String>,
    target_table: Option<String>,
    replace_existing: bool,
    adaptive: bool,
    chunk_rows: u64,
    min_chunk_rows: u64,
    max_chunk_rows: u64,
    target_chunk_seconds: f64,
    immutable_source: bool,
    run_id: Option<String>,
    json: bool,
) -> Result<()> {
    let target_schema = target_schema.unwrap_or_else(|| source_schema.clone());
    let target_table = target_table.unwrap_or_else(|| source_table.clone());
    if source == target && source_schema == target_schema && source_table == target_table {
        bail!("source and target resolve to the same connection and table");
    }
    let plan_options = PlanOptions::new(
        source.clone(),
        target.clone(),
        vec![source_schema.clone()],
        64,
    )?;
    let plan = mirror::build_plan(&plan_options).await?;
    let mut entry = plan
        .into_iter()
        .find(|entry| entry.schema == source_schema && entry.table == source_table)
        .with_context(|| {
            format!("source table {source_schema}.{source_table} was not discovered")
        })?;
    if chunk_rows == 0 {
        bail!("--chunk-rows must be greater than zero");
    }
    if adaptive
        && (min_chunk_rows == 0
            || min_chunk_rows > chunk_rows
            || chunk_rows > max_chunk_rows
            || !target_chunk_seconds.is_finite()
            || target_chunk_seconds <= 0.0)
    {
        bail!(
            "adaptive snapshot requires positive chunk sizes with min <= initial <= max and a positive target duration"
        );
    }
    if run_id.as_ref().is_some_and(|value| value.trim().is_empty()) {
        bail!("--run-id cannot be empty");
    }
    if entry.chunk_key.is_none() && adaptive {
        bail!(
            "adaptive snapshot requires a single smallint, integer, or bigint primary key; omit --adaptive for a single-transaction snapshot"
        );
    }
    if entry.chunk_key.is_none() && run_id.is_some() {
        bail!("--run-id requires an integer primary key because streaming COPY is not resumable");
    }
    let adaptive_config = if adaptive {
        let config = Config::load(config_path)?;
        if config.source.connection != source || config.destination.connection != target {
            bail!(
                "adaptive snapshot requires --source/--target to match the configured source and destination"
            );
        }
        Some(config)
    } else {
        None
    };
    let preparation = mirror::prepare_snapshot_target(&mirror::SnapshotTargetOptions {
        source: source.clone(),
        target: target.clone(),
        source_schema: source_schema.clone(),
        source_table: source_table.clone(),
        target_schema: target_schema.clone(),
        target_table: target_table.clone(),
    })
    .await?;
    entry.target_exists = !preparation.target_created;
    let copy = CopyOptions {
        source: source.clone(),
        target: target.clone(),
        source_schema,
        source_table,
        target_schema,
        target_table,
        truncate_target: replace_existing,
        append: false,
    };

    if let Some(chunk_key) = entry.chunk_key.clone() {
        let run_id = run_id.unwrap_or_else(|| Uuid::new_v4().to_string());
        eprintln!("snapshot run id: {run_id}");
        let chunked = ChunkedCopyOptions {
            copy,
            run_id,
            chunk_key,
            initial_chunk_rows: chunk_rows,
            min_chunk_rows: if adaptive { min_chunk_rows } else { chunk_rows },
            max_chunk_rows: if adaptive { max_chunk_rows } else { chunk_rows },
            target_chunk_seconds,
            immutable_source,
            metrics_interval_seconds: 1,
        };
        let result = if adaptive {
            let adaptive_config = adaptive_config
                .as_ref()
                .context("adaptive snapshot configuration is missing")?;
            let collector = PostgresCollector::connect(adaptive_config.source.clone()).await?;
            let mut controller = Controller::new(
                adaptive_config.protection.clone(),
                adaptive_config.execution.clone(),
            );
            let mut chunked = chunked;
            chunked.metrics_interval_seconds = adaptive_config.execution.metrics_interval_seconds;
            transport::copy_table_chunked(&chunked, Some(&collector), Some(&mut controller))
                .await
                .map_err(snapshot_copy_error)?
        } else {
            transport::copy_table_chunked(&chunked, None, None)
                .await
                .map_err(snapshot_copy_error)?
        };
        if json {
            println!(
                "{}",
                serde_json::to_string_pretty(&serde_json::json!({
                    "plan": entry,
                    "target": preparation,
                    "mode": if adaptive { "adaptive_chunked_copy" } else { "fixed_chunked_copy" },
                    "copy": result,
                }))?
            );
        } else {
            println!(
                "{} target {}",
                if preparation.target_created {
                    "created"
                } else {
                    "using"
                },
                preparation.target
            );
            print_chunked_copy_result(&result, false)?;
        }
    } else {
        let result = transport::copy_table(&copy)
            .await
            .map_err(snapshot_copy_error)?;
        if json {
            println!(
                "{}",
                serde_json::to_string_pretty(&serde_json::json!({
                    "plan": entry,
                    "target": preparation,
                    "mode": "streaming_copy",
                    "copy": result,
                }))?
            );
        } else {
            println!(
                "{} target {}",
                if preparation.target_created {
                    "created"
                } else {
                    "using"
                },
                preparation.target
            );
            println!(
                "copied {} rows in {:.3}s: {:.0} rows/s",
                result.rows_copied,
                result.duration_ms as f64 / 1000.0,
                result.rows_per_second
            );
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn sync_table(
    config_path: &Path,
    source: String,
    target: String,
    source_schema: String,
    source_table: String,
    target_schema: Option<String>,
    target_table: Option<String>,
    watermark_column: String,
    initial_watermark: String,
    lookback_seconds: i64,
    adaptive: bool,
    chunk_rows: u64,
    min_chunk_rows: u64,
    max_chunk_rows: u64,
    target_chunk_seconds: f64,
    reconcile_deletes: bool,
    run_id: Option<String>,
    json: bool,
) -> Result<()> {
    let target_schema = target_schema.unwrap_or_else(|| source_schema.clone());
    let target_table = target_table.unwrap_or_else(|| source_table.clone());
    let initial_watermark = DateTime::parse_from_rfc3339(&initial_watermark)
        .context("--initial-watermark must be an RFC 3339 timestamp")?
        .with_timezone(&Utc);
    let run_id = run_id.unwrap_or_else(|| Uuid::new_v4().to_string());
    eprintln!("incremental sync run id: {run_id}");

    let options = incremental_sync::SyncOptions {
        source: source.clone(),
        target: target.clone(),
        source_schema: source_schema.clone(),
        source_table: source_table.clone(),
        target_schema: target_schema.clone(),
        target_table: target_table.clone(),
        watermark_column,
        initial_watermark,
        lookback_seconds,
        reconcile_deletes,
        run_id,
        initial_chunk_rows: chunk_rows,
        min_chunk_rows: if adaptive { min_chunk_rows } else { chunk_rows },
        max_chunk_rows: if adaptive { max_chunk_rows } else { chunk_rows },
        target_chunk_seconds,
        metrics_interval_seconds: 1,
    };
    incremental_sync::preflight_source(&options).await?;
    let adaptive_config = if adaptive {
        let config = Config::load(config_path)?;
        if config.source.connection != source || config.destination.connection != target {
            bail!(
                "adaptive incremental sync requires --source/--target to match the configured source and destination"
            );
        }
        Some(config)
    } else {
        None
    };

    let preparation = mirror::prepare_snapshot_target(&mirror::SnapshotTargetOptions {
        source: source.clone(),
        target: target.clone(),
        source_schema: source_schema.clone(),
        source_table: source_table.clone(),
        target_schema: target_schema.clone(),
        target_table: target_table.clone(),
    })
    .await?;
    let result = if let Some(config) = adaptive_config {
        let collector = PostgresCollector::connect(config.source.clone()).await?;
        let mut controller = Controller::new(config.protection, config.execution.clone());
        let mut options = options;
        options.metrics_interval_seconds = config.execution.metrics_interval_seconds;
        incremental_sync::run_chunked(&options, Some(&collector), Some(&mut controller)).await?
    } else {
        incremental_sync::run_chunked(&options, None, None).await?
    };

    if json {
        println!(
            "{}",
            serde_json::to_string_pretty(&serde_json::json!({
                "target_preparation": preparation,
                "sync": result,
            }))?
        );
    } else if result.replayed_run {
        println!(
            "incremental sync {} was already completed: {} staged, {} upserted, {} deleted",
            result.run_id, result.rows_staged, result.rows_upserted, result.rows_deleted
        );
    } else {
        println!(
            "incremental sync {} completed: {} staged, {} upserted, {} deleted; cursor advanced to {}",
            result.run_id,
            result.rows_staged,
            result.rows_upserted,
            result.rows_deleted,
            result.upper_watermark.to_rfc3339()
        );
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn snapshot_schema(
    config_path: &Path,
    source: String,
    target: String,
    source_schema: String,
    target_schema: Option<String>,
    replace_existing: bool,
    adaptive: bool,
    chunk_rows: u64,
    min_chunk_rows: u64,
    max_chunk_rows: u64,
    target_chunk_seconds: f64,
    immutable_source: bool,
    run_id: Option<String>,
    json: bool,
) -> Result<()> {
    let target_schema = target_schema.unwrap_or_else(|| source_schema.clone());
    if source == target && source_schema == target_schema {
        bail!("source and target resolve to the same connection and schema");
    }
    if chunk_rows == 0
        || (adaptive
            && (min_chunk_rows == 0
                || min_chunk_rows > chunk_rows
                || chunk_rows > max_chunk_rows
                || !target_chunk_seconds.is_finite()
                || target_chunk_seconds <= 0.0))
    {
        bail!("schema snapshot chunk settings are invalid");
    }
    if run_id.as_ref().is_some_and(|value| value.trim().is_empty()) {
        bail!("--run-id cannot be empty");
    }
    let adaptive_config = if adaptive {
        let config = Config::load(config_path)?;
        if config.source.connection != source || config.destination.connection != target {
            bail!(
                "adaptive schema snapshot requires --source/--target to match the configured source and destination"
            );
        }
        Some(config)
    } else {
        None
    };

    let plan_options = PlanOptions::new(
        source.clone(),
        target.clone(),
        vec![source_schema.clone()],
        64,
    )?;
    let plan = mirror::build_plan(&plan_options).await?;
    if plan.is_empty() {
        bail!("no source tables were discovered in schema {source_schema}");
    }
    for entry in &plan {
        if adaptive && entry.chunk_key.is_none() && entry.size_bytes > 64 * 1024 * 1024 {
            bail!(
                "large table {}.{} has no integer primary key; adaptive schema snapshot refuses an unthrottled full-table stream",
                entry.schema,
                entry.table
            );
        }
        mirror::preflight_snapshot_source(&mirror::SnapshotTargetOptions {
            source: source.clone(),
            target: target.clone(),
            source_schema: source_schema.clone(),
            source_table: entry.table.clone(),
            target_schema: target_schema.clone(),
            target_table: entry.table.clone(),
        })
        .await
        .with_context(|| format!("preflight table {}.{}", entry.schema, entry.table))?;
    }

    let manifest = serde_json::json!({
        "source_schema": source_schema,
        "target_schema": target_schema,
        "replace_existing": replace_existing,
        "adaptive": adaptive,
        "chunk_rows": chunk_rows,
        "min_chunk_rows": min_chunk_rows,
        "max_chunk_rows": max_chunk_rows,
        "target_chunk_seconds": target_chunk_seconds,
        "tables": plan.iter().map(|entry| serde_json::json!({
            "table": entry.table,
            "primary_key": entry.primary_key,
            "chunk_key": entry.chunk_key,
        })).collect::<Vec<_>>(),
    });
    let mut digest = Sha256::new();
    digest.update(serde_json::to_vec(&manifest)?);
    let manifest_hash = format!("{:x}", digest.finalize());
    let run_id = run_id.unwrap_or_else(|| Uuid::new_v4().to_string());
    eprintln!("schema snapshot run id: {run_id}");
    let state = mirror::SchemaSnapshotState::prepare(
        &source,
        &target,
        &run_id,
        &source_schema,
        &target_schema,
        &manifest_hash,
    )
    .await?;
    let completed = state.completed_tables().await?;
    let mut results = Vec::with_capacity(plan.len());
    let mut total_rows = 0_u64;
    for entry in plan {
        if completed.contains(&entry.table) {
            results.push(serde_json::json!({
                "table": entry.table,
                "status": "skipped_completed",
            }));
            continue;
        }
        let mode = if entry.chunk_key.is_some() {
            if adaptive {
                "adaptive_chunked_copy"
            } else {
                "fixed_chunked_copy"
            }
        } else {
            "streaming_copy"
        };
        state.start_table(&entry.table, &entry.table, mode).await?;
        let table_name = entry.table.clone();
        let child_run_id = format!("{run_id}:{source_schema}:{table_name}");
        let execution = execute_schema_snapshot_table(
            entry,
            &source,
            &target,
            &source_schema,
            &target_schema,
            replace_existing,
            adaptive,
            adaptive_config.as_ref(),
            chunk_rows,
            min_chunk_rows,
            max_chunk_rows,
            target_chunk_seconds,
            immutable_source,
            &run_id,
            child_run_id,
        )
        .await;
        match execution {
            Ok((result, rows, completion_checkpointed)) => {
                if !completion_checkpointed {
                    state.complete_table(&table_name, rows).await?;
                }
                total_rows = total_rows.saturating_add(rows);
                results.push(result);
            }
            Err(error) => {
                state.fail_table(&table_name).await?;
                return Err(error).with_context(|| format!("snapshot table {table_name}"));
            }
        }
    }
    state.complete_run().await?;
    if json {
        println!(
            "{}",
            serde_json::to_string_pretty(&serde_json::json!({
                "run_id": run_id,
                "source_schema": source_schema,
                "target_schema": target_schema,
                "status": "completed",
                "rows_copied_this_invocation": total_rows,
                "tables": results,
            }))?
        );
    } else {
        println!(
            "schema snapshot {run_id} completed: {} tables, {total_rows} rows copied this invocation",
            results.len()
        );
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn execute_schema_snapshot_table(
    mut entry: mirror::PlanEntry,
    source: &str,
    target: &str,
    source_schema: &str,
    target_schema: &str,
    replace_existing: bool,
    adaptive: bool,
    adaptive_config: Option<&Config>,
    chunk_rows: u64,
    min_chunk_rows: u64,
    max_chunk_rows: u64,
    target_chunk_seconds: f64,
    immutable_source: bool,
    schema_run_id: &str,
    child_run_id: String,
) -> Result<(serde_json::Value, u64, bool)> {
    let preparation = mirror::prepare_snapshot_target(&mirror::SnapshotTargetOptions {
        source: source.into(),
        target: target.into(),
        source_schema: source_schema.into(),
        source_table: entry.table.clone(),
        target_schema: target_schema.into(),
        target_table: entry.table.clone(),
    })
    .await?;
    entry.target_exists = !preparation.target_created;
    let copy = CopyOptions {
        source: source.into(),
        target: target.into(),
        source_schema: source_schema.into(),
        source_table: entry.table.clone(),
        target_schema: target_schema.into(),
        target_table: entry.table.clone(),
        truncate_target: replace_existing,
        append: false,
    };
    if let Some(chunk_key) = entry.chunk_key.clone() {
        let mut chunked = ChunkedCopyOptions {
            copy,
            run_id: child_run_id,
            chunk_key,
            initial_chunk_rows: chunk_rows,
            min_chunk_rows: if adaptive { min_chunk_rows } else { chunk_rows },
            max_chunk_rows: if adaptive { max_chunk_rows } else { chunk_rows },
            target_chunk_seconds,
            immutable_source,
            metrics_interval_seconds: 1,
        };
        let result = if let Some(config) = adaptive_config {
            let collector = PostgresCollector::connect(config.source.clone()).await?;
            let mut controller =
                Controller::new(config.protection.clone(), config.execution.clone());
            chunked.metrics_interval_seconds = config.execution.metrics_interval_seconds;
            transport::copy_table_chunked(&chunked, Some(&collector), Some(&mut controller))
                .await
                .map_err(snapshot_copy_error)?
        } else {
            transport::copy_table_chunked(&chunked, None, None)
                .await
                .map_err(snapshot_copy_error)?
        };
        let rows = result.rows_copied;
        Ok((
            serde_json::json!({
                "table": entry.table,
                "status": "completed",
                "plan": entry,
                "target": preparation,
                "mode": if adaptive { "adaptive_chunked_copy" } else { "fixed_chunked_copy" },
                "copy": result,
            }),
            rows,
            false,
        ))
    } else {
        let result =
            transport::copy_table_with_schema_checkpoint(&copy, schema_run_id, &entry.table)
                .await
                .map_err(snapshot_copy_error)?;
        let rows = result.rows_copied;
        Ok((
            serde_json::json!({
                "table": entry.table,
                "status": "completed",
                "plan": entry,
                "target": preparation,
                "mode": "streaming_copy",
                "copy": result,
            }),
            rows,
            true,
        ))
    }
}

fn snapshot_copy_error(error: anyhow::Error) -> anyhow::Error {
    if error.to_string().contains("target table is not empty") {
        anyhow!(
            "target table is not empty; pass --replace-existing for a new snapshot or reuse the original --run-id to resume"
        )
    } else {
        error
    }
}

async fn collector(config: &Config, file: Option<&Path>) -> Result<Box<dyn PressureCollector>> {
    if let Some(path) = file {
        let mut value: serde_json::Value = serde_json::from_slice(
            &std::fs::read(path).with_context(|| format!("read {}", path.display()))?,
        )
        .context("parse pressure snapshot JSON")?;
        let refresh_timestamp = value.get("observed_at").and_then(|v| v.as_str()) == Some("now");
        if refresh_timestamp {
            value["observed_at"] = serde_json::Value::String(Utc::now().to_rfc3339());
        }
        let snapshot: PressureSnapshot =
            serde_json::from_value(value).context("validate pressure snapshot JSON")?;
        Ok(Box::new(StaticCollector::new(snapshot, refresh_timestamp)))
    } else {
        Ok(Box::new(
            PostgresCollector::connect(config.source.clone()).await?,
        ))
    }
}

fn print_plan(config: &Config) {
    let now = Utc::now();
    let mut tasks = scheduler::expand(config, now);
    tasks.sort_by_key(|t| (t.slack_seconds(now), -t.priority, t.id.clone()));
    println!(
        "{:<28} {:>9} {:>10}  DEPENDS ON",
        "TASK", "ESTIMATE", "SLACK"
    );
    for t in &tasks {
        println!(
            "{:<28} {:>7}s {:>8}s  {}",
            t.id,
            t.estimated_seconds,
            t.slack_seconds(now),
            if t.depends_on.is_empty() {
                "-".into()
            } else {
                t.depends_on.join(",")
            }
        );
    }
    let projected =
        scheduler::projected_completion_seconds(&tasks, config.execution.initial_concurrency)
            .unwrap();
    println!(
        "\n{} tasks · projected lower-bound {}s at concurrency {} · deadline {}s",
        tasks.len(),
        projected,
        config.execution.initial_concurrency,
        config.execution.deadline_minutes * 60
    );
    if projected > config.execution.deadline_minutes * 60 {
        println!("WARNING: estimated workload is not feasible at initial concurrency");
    }
}

fn manifest_fingerprint(tasks: &[scheduler::Task]) -> Result<String> {
    let mut ordered: Vec<_> = tasks.iter().collect();
    ordered.sort_by_key(|task| task.id.as_str());
    let mut digest = Sha256::new();
    for task in ordered {
        digest.update(serde_json::to_vec(task)?);
        digest
            .update(std::fs::read(&task.sql_file).with_context(|| {
                format!("read {} while fingerprinting manifest", task.sql_file)
            })?);
    }
    Ok(format!("{:x}", digest.finalize()))
}

/// Short alphanumeric tag for the profiler's application_name; resume ids are user input.
fn run_tag(run_id: &str) -> String {
    let tag: String = run_id
        .chars()
        .filter(|c| c.is_ascii_alphanumeric())
        .take(8)
        .collect();
    if tag.is_empty() { "run".into() } else { tag }
}

async fn observe(config: Config, metrics_file: Option<&Path>, iterations: u32) -> Result<()> {
    let collector = collector(&config, metrics_file).await?;
    let started = Utc::now();
    let tasks = scheduler::expand(&config, started);
    let deadline = started + ChronoDuration::minutes(config.execution.deadline_minutes as i64);
    let run_id = format!("observe-{}", Uuid::new_v4());
    let mut task_ids: Vec<_> = tasks.iter().map(|t| t.id.clone()).collect();
    task_ids.sort();
    let fingerprint = manifest_fingerprint(&tasks)?;
    let mut report = RunReport::new(run_id, "observe", started, deadline, task_ids, fingerprint);
    let mut controller = Controller::new(config.protection.clone(), config.execution.clone());
    let mut count = 0;
    loop {
        let metrics = collector.collect().await?;
        let decision = controller.evaluate(&metrics, Utc::now());
        let projected =
            scheduler::projected_completion_seconds(&tasks, decision.allowed_concurrency);
        report.deadline_at_risk =
            projected.is_none_or(|s| Utc::now() + ChronoDuration::seconds(s as i64) > deadline);
        println!(
            "{} limit={} reason={:?} deadline_risk={}",
            metrics.observed_at.to_rfc3339(),
            decision.allowed_concurrency,
            decision.reason,
            report.deadline_at_risk
        );
        report.metrics.push(metrics);
        report.decisions.push(decision);
        reporting::write(&report, &config.report_dir(), &config.report.formats)?;
        count += 1;
        if iterations != 0 && count >= iterations {
            break;
        }
        tokio::select! {
            _ = tokio::signal::ctrl_c() => break,
            _ = tokio::time::sleep(Duration::from_secs(config.execution.metrics_interval_seconds)) => {}
        }
    }
    report.status = "observed".into();
    report.finished_at = Some(Utc::now());
    let paths = reporting::write(&report, &config.report_dir(), &config.report.formats)?;
    for path in paths {
        println!("wrote {}", path.display());
    }
    Ok(())
}

async fn run(config: Config, metrics_file: Option<&Path>, resume_id: Option<String>) -> Result<()> {
    let report = execute_run(config, metrics_file, resume_id).await?;
    if report.status == "failed" {
        bail!(
            "one or more tasks failed; resume with --run-id {}",
            report.run_id
        );
    }
    Ok(())
}

async fn sweep(
    config: Config,
    metrics_file: Option<&Path>,
    mut levels: Vec<usize>,
    reset_sql: Option<PathBuf>,
    no_reset: bool,
    repeat: u32,
) -> Result<()> {
    if config.workloads.iter().any(|w| w.incremental.is_some()) {
        bail!("sweep does not support stateful incremental workloads");
    }
    if reset_sql.is_none() && !no_reset {
        bail!(
            "sweep re-runs the same workload; pass --reset-sql <file> to clear the destination \
             before each level, or --no-reset if the workload redoes its work every time"
        );
    }
    if repeat == 0 {
        bail!("--repeat must be at least 1");
    }
    levels.sort_unstable();
    levels.dedup();
    let cap = config.protection.max_extraction_connections;
    if levels.first() == Some(&0) || levels.last().is_some_and(|&l| l > cap) {
        bail!("levels must be between 1 and protection.max_extraction_connections ({cap})");
    }
    let reset = reset_sql
        .map(|path| {
            std::fs::read_to_string(&path).with_context(|| format!("read {}", path.display()))
        })
        .transpose()?;
    let reset_pool = match &reset {
        Some(_) => Some(
            sqlx::postgres::PgPoolOptions::new()
                .max_connections(1)
                .connect(&config.destination.connection)
                .await
                .context("connect to destination for --reset-sql")?,
        ),
        None => None,
    };
    let sweep_id = format!("sweep-{}", Uuid::new_v4());
    let mut runs = Vec::new();
    'outer: for round in 0..repeat {
        let order: Vec<usize> = if round % 2 == 0 {
            levels.clone()
        } else {
            levels.iter().rev().copied().collect()
        };
        for level in order {
            let mut level_config = config.clone();
            level_config.execution.min_concurrency = level;
            level_config.execution.initial_concurrency = level;
            level_config.execution.max_concurrency = level;
            level_config.validate()?;
            if let (Some(sql), Some(pool)) = (&reset, &reset_pool) {
                sqlx::raw_sql(sql)
                    .execute(pool)
                    .await
                    .context("run --reset-sql")?;
            }
            info!(level, round = round + 1, "sweep level starting");
            let report = execute_run(level_config, metrics_file, None).await?;
            let completed = report.status == "completed";
            runs.push(sweep::LevelRun::from_report(level, &report));
            if !completed {
                warn!(level, status = %report.status, "level did not complete; stopping sweep");
                break 'outer;
            }
        }
    }
    let completed: Vec<_> = runs
        .iter()
        .filter(|r| r.status == "completed")
        .cloned()
        .collect();
    let mut report = sweep::summarize(sweep_id, completed);
    report.runs = runs;
    print!("\n{}", sweep::render_text(&report));
    for path in sweep::write(&report, &config.report_dir())? {
        println!("wrote {}", path.display());
    }
    if report.runs.iter().any(|r| r.status != "completed") {
        bail!("sweep stopped early: a level did not complete");
    }
    Ok(())
}

async fn execute_run(
    config: Config,
    metrics_file: Option<&Path>,
    resume_id: Option<String>,
) -> Result<RunReport> {
    let collector = collector(&config, metrics_file).await?;
    let is_resume = resume_id.is_some();
    let run_id = resume_id
        .clone()
        .unwrap_or_else(|| Uuid::new_v4().to_string());
    let existing = resume_id
        .as_deref()
        .map(|id| reporting::load(&config.report_dir(), id))
        .transpose()?;
    let started = existing.as_ref().map_or_else(Utc::now, |r| r.started_at);
    let mut executor = Executor::connect(
        &config.destination.connection,
        config.execution.max_concurrency,
        config.execution.statement_timeout_seconds,
    )
    .await?;
    let mut tasks = scheduler::expand(&config, started);
    incremental::resolve_tasks(&config, executor.pool(), &run_id, is_resume, &mut tasks).await?;
    let deadline = existing.as_ref().map_or_else(
        || started + ChronoDuration::minutes(config.execution.deadline_minutes as i64),
        |r| r.deadline_at,
    );
    let mut current_task_ids: Vec<_> = tasks.iter().map(|t| t.id.clone()).collect();
    current_task_ids.sort();
    let current_fingerprint = manifest_fingerprint(&tasks)?;
    let mut report = existing.unwrap_or_else(|| {
        RunReport::new(
            run_id.clone(),
            "run",
            started,
            deadline,
            current_task_ids.clone(),
            current_fingerprint.clone(),
        )
    });
    report.status = "running".into();
    report.finished_at = None;
    if report.total_tasks != tasks.len() {
        bail!(
            "manifest changed since run {run_id}: report has {} tasks, current config has {}",
            report.total_tasks,
            tasks.len()
        );
    }
    if !report.task_ids.is_empty() && report.task_ids != current_task_ids {
        bail!("manifest task identities changed since run {run_id}");
    }
    if report
        .manifest_fingerprint
        .as_ref()
        .is_some_and(|fingerprint| fingerprint != &current_fingerprint)
    {
        bail!("manifest or SQL changed since run {run_id}");
    }
    report.task_ids = current_task_ids;
    report.manifest_fingerprint = Some(current_fingerprint);
    reporting::write(&report, &config.report_dir(), &config.report.formats)?;
    let sampler = if config.profile.enabled {
        let profiler = Arc::new(
            Profiler::connect(
                &config.destination.connection,
                &config.source.connection,
                &run_tag(&run_id),
            )
            .await?,
        );
        executor = executor.with_profiler(profiler.clone());
        let interval = Duration::from_millis(config.profile.sample_interval_ms);
        Some(tokio::spawn(async move {
            let mut ticker = tokio::time::interval(interval);
            // A slow sample must not trigger a catch-up burst that over-weights one moment.
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            let mut warned = false;
            loop {
                ticker.tick().await;
                match profiler.sample().await {
                    Ok(()) => warned = false,
                    Err(err) if !warned => {
                        warn!(error=%err, "profile sample failed; continuing");
                        warned = true;
                    }
                    Err(_) => {}
                }
            }
        }))
    } else {
        None
    };
    let executor = Arc::new(executor);
    let prior = checkpoint::completed(executor.pool(), &run_id).await?;
    let mut completed: HashSet<String> = prior.iter().map(|c| c.task_id.clone()).collect();
    let task_ids: HashSet<_> = tasks.iter().map(|t| t.id.as_str()).collect();
    if let Some(unknown) = completed.iter().find(|id| !task_ids.contains(id.as_str())) {
        bail!("checkpoint {unknown} does not exist in the current manifest");
    }
    report.completed_tasks = completed.len();
    let mut controller = Controller::new(config.protection.clone(), config.execution.clone());
    let mut running = HashSet::new();
    let mut joins: JoinSet<(String, Result<TaskResult>)> = JoinSet::new();
    let mut stop_requested = false;

    while completed.len() < tasks.len() {
        if Utc::now() >= deadline {
            report.deadline_at_risk = true;
            report.status = "deadline_exceeded".into();
            break;
        }
        let mut metrics_unavailable = false;
        if !stop_requested {
            match collector.collect().await {
                Ok(metrics) => {
                    let decision = controller.evaluate(&metrics, Utc::now());
                    report.metrics.push(metrics);
                    report.decisions.push(decision.clone());
                    let remaining: Vec<_> = tasks
                        .iter()
                        .filter(|task| !completed.contains(&task.id))
                        .cloned()
                        .collect();
                    report.deadline_at_risk = scheduler::projected_completion_seconds(
                        &remaining,
                        decision.allowed_concurrency,
                    )
                    .is_none_or(|seconds| {
                        Utc::now() + ChronoDuration::seconds(seconds as i64) > deadline
                    });
                    let slots = decision.allowed_concurrency.saturating_sub(running.len());
                    for task in scheduler::ready(&tasks, &completed, &running, Utc::now())
                        .into_iter()
                        .take(slots)
                    {
                        let task = task.clone();
                        running.insert(task.id.clone());
                        let executor = executor.clone();
                        let id = run_id.clone();
                        info!(task=%task.id, "admitted task");
                        joins.spawn(async move {
                            let task_id = task.id.clone();
                            (task_id, executor.execute(&id, &task).await)
                        });
                    }
                }
                Err(err) => {
                    metrics_unavailable = true;
                    report.deadline_at_risk = true;
                    let message = format!("metrics unavailable: {err:#}");
                    warn!(error=%err, "closing admission until metrics recover");
                    if report.errors.last() != Some(&message) {
                        report.errors.push(message);
                    }
                }
            }
        }

        reporting::write(&report, &config.report_dir(), &config.report.formats)?;
        if running.is_empty() {
            if controller.allowed() == 0 || metrics_unavailable {
                tokio::select! {
                    _ = tokio::signal::ctrl_c() => break,
                    _ = tokio::time::sleep(Duration::from_secs(config.execution.metrics_interval_seconds)) => {}
                }
                continue;
            }
            let ready = scheduler::ready(&tasks, &completed, &running, Utc::now());
            if ready.is_empty() {
                bail!("no runnable tasks remain; dependency state is inconsistent");
            }
        }

        tokio::select! {
            _ = tokio::signal::ctrl_c(), if !stop_requested => { warn!("shutdown requested; waiting for active transactions"); stop_requested = true; }
            result = joins.join_next(), if !running.is_empty() => {
                if let Some(result) = result {
                    let (task_id, result) = result.context("task worker panicked")?; running.remove(&task_id);
                    match result {
                        Ok(task_result) => { completed.insert(task_id.clone()); report.completed_tasks = completed.len(); report.task_results.push(task_result); info!(task=%task_id, "task complete"); }
                        Err(err) => { error!(task=%task_id, error=%err, "task failed"); report.errors.push(format!("{task_id}: {err:#}")); report.status = "failed".into(); stop_requested = true; }
                    }
                }
            }
            _ = tokio::time::sleep(Duration::from_secs(config.execution.metrics_interval_seconds)), if !running.is_empty() => {}
        }
        if stop_requested && running.is_empty() {
            break;
        }
    }
    if report.status == "running" {
        report.status = if completed.len() == tasks.len() {
            "completed"
        } else {
            "interrupted"
        }
        .into();
    }
    if let Some(sampler) = sampler {
        sampler.abort();
    }
    report.finished_at = Some(Utc::now());
    report.completed_tasks = completed.len();
    let paths = reporting::write(&report, &config.report_dir(), &config.report.formats)?;
    println!(
        "run {}: {} ({}/{})",
        run_id,
        report.status,
        completed.len(),
        tasks.len()
    );
    for path in paths {
        println!("wrote {}", path.display());
    }
    Ok(report)
}
