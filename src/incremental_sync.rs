use std::collections::HashSet;

use anyhow::{Context, Result, bail};
use chrono::{DateTime, Duration, Utc};
use futures_util::TryStreamExt;
use serde::Serialize;
use sha2::{Digest, Sha256};
use sqlx::{Connection, PgConnection, Row};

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
    let primary_key =
        primary_key(&mut source, &options.source_schema, &options.source_table).await?;
    if primary_key.is_empty() {
        bail!("incremental sync requires a source primary key");
    }
    verify_watermark(&mut source, options).await
}

pub async fn run(options: &SyncOptions) -> Result<SyncResult> {
    validate_options(options)?;
    let mut source = PgConnection::connect(&options.source)
        .await
        .context("connect to incremental sync source")?;
    let mut target = PgConnection::connect(&options.target)
        .await
        .context("connect to incremental sync target")?;

    verify_servers(&mut source, &mut target).await?;
    let source_identity = database_identity(&mut source).await?;
    let target_identity = database_identity(&mut target).await?;
    if source_identity == target_identity
        && options.source_schema == options.target_schema
        && options.source_table == options.target_table
    {
        bail!("source and target resolve to the same physical database table");
    }

    let source_columns = table_columns(&mut source, &options.source_schema, &options.source_table)
        .await
        .context("inspect incremental sync source")?;
    let target_columns = table_columns(&mut target, &options.target_schema, &options.target_table)
        .await
        .context("inspect incremental sync target")?;
    verify_columns(&source_columns, &target_columns)?;
    let source_primary_key =
        primary_key(&mut source, &options.source_schema, &options.source_table).await?;
    let target_primary_key =
        primary_key(&mut target, &options.target_schema, &options.target_table).await?;
    if source_primary_key.is_empty() || source_primary_key != target_primary_key {
        bail!("incremental sync requires matching non-empty source and target primary keys");
    }
    verify_watermark(&mut source, options).await?;

    let manifest = serde_json::json!({
        "source_schema": options.source_schema,
        "source_table": options.source_table,
        "target_schema": options.target_schema,
        "target_table": options.target_table,
        "watermark_column": options.watermark_column,
        "primary_key": source_primary_key,
        "columns": source_columns.iter().map(|column| serde_json::json!({
            "name": column.name,
            "type": column.data_type,
            "not_null": column.not_null,
        })).collect::<Vec<_>>(),
    });
    let mut digest = Sha256::new();
    digest.update(serde_json::to_vec(&manifest)?);
    let sync_key = format!("{:x}", digest.finalize());

    ensure_state_schema(&mut target).await?;
    sqlx::query("BEGIN").execute(&mut target).await?;
    let transaction_result = run_transaction(
        &mut source,
        &mut target,
        options,
        &source_identity,
        &sync_key,
        &source_columns,
        &source_primary_key,
    )
    .await;
    match transaction_result {
        Ok(result) => {
            sqlx::query("COMMIT")
                .execute(&mut target)
                .await
                .context("commit incremental sync target transaction")?;
            Ok(result)
        }
        Err(error) => {
            let _ = sqlx::query("ROLLBACK").execute(&mut source).await;
            let _ = sqlx::query("ROLLBACK").execute(&mut target).await;
            Err(error)
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_transaction(
    source: &mut PgConnection,
    target: &mut PgConnection,
    options: &SyncOptions,
    source_identity: &str,
    sync_key: &str,
    columns: &[Column],
    primary_key: &[String],
) -> Result<SyncResult> {
    let lock_name = format!(
        "workloadguard:incremental-sync:{}.{}",
        options.target_schema, options.target_table
    );
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))")
        .bind(lock_name)
        .execute(&mut *target)
        .await?;

    if let Some(result) = load_completed_run(target, options, source_identity, sync_key).await? {
        return Ok(result);
    }
    let conflicting_key: Option<String> = sqlx::query_scalar(
        "SELECT sync_key FROM workloadguard.incremental_sync_state WHERE target_schema = $1 AND target_table = $2 AND sync_key <> $3",
    )
    .bind(&options.target_schema)
    .bind(&options.target_table)
    .bind(sync_key)
    .fetch_optional(&mut *target)
    .await?;
    if conflicting_key.is_some() {
        bail!(
            "target table already has incremental state for a different source, schema, watermark, or column definition"
        );
    }

    let stored: Option<(String, DateTime<Utc>)> = sqlx::query_as(
        "SELECT source_identity, next_watermark FROM workloadguard.incremental_sync_state WHERE sync_key = $1 FOR UPDATE",
    )
    .bind(sync_key)
    .fetch_optional(&mut *target)
    .await?;
    let cursor = match stored {
        Some((identity, _)) if identity != source_identity => {
            bail!("incremental sync source database identity changed; rebuild with new state")
        }
        Some((_, watermark)) => watermark,
        None => options.initial_watermark,
    };
    let lower = cursor
        .checked_sub_signed(Duration::seconds(options.lookback_seconds))
        .unwrap_or(DateTime::<Utc>::MIN_UTC);

    sqlx::query("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
        .execute(&mut *source)
        .await?;
    let upper: DateTime<Utc> = sqlx::query_scalar("SELECT transaction_timestamp()")
        .fetch_one(&mut *source)
        .await?;
    if upper < cursor {
        bail!("source clock moved behind the stored incremental watermark");
    }

    let source_name = qualified(&options.source_schema, &options.source_table);
    let target_name = qualified(&options.target_schema, &options.target_table);
    let column_list = columns
        .iter()
        .map(|column| quote_ident(&column.name))
        .collect::<Vec<_>>()
        .join(", ");
    let watermark = quote_ident(&options.watermark_column);

    sqlx::query(&format!(
        "CREATE TEMP TABLE workloadguard_sync_rows (LIKE {target_name}) ON COMMIT DROP"
    ))
    .execute(&mut *target)
    .await?;
    let changes_out = format!(
        "COPY (SELECT {column_list} FROM {source_name} WHERE {watermark} >= $quoted${}$quoted$::timestamptz AND {watermark} < $quoted${}$quoted$::timestamptz ORDER BY {watermark}) TO STDOUT WITH (FORMAT binary)",
        lower.to_rfc3339(),
        upper.to_rfc3339()
    );
    let changes_in = format!(
        "COPY pg_temp.workloadguard_sync_rows ({column_list}) FROM STDIN WITH (FORMAT binary)"
    );
    let rows_staged = stream_copy(source, target, &changes_out, &changes_in)
        .await
        .context("stream indexed incremental rows")?;

    if options.reconcile_deletes {
        let key_columns = primary_key
            .iter()
            .map(|column| quote_ident(column))
            .collect::<Vec<_>>()
            .join(", ");
        sqlx::query(&format!(
            "CREATE TEMP TABLE workloadguard_sync_keys ON COMMIT DROP AS SELECT {key_columns} FROM {target_name} WITH NO DATA"
        ))
        .execute(&mut *target)
        .await?;
        let keys_out = format!(
            "COPY (SELECT {key_columns} FROM {source_name}) TO STDOUT WITH (FORMAT binary)"
        );
        let keys_in = format!(
            "COPY pg_temp.workloadguard_sync_keys ({key_columns}) FROM STDIN WITH (FORMAT binary)"
        );
        stream_copy(source, target, &keys_out, &keys_in)
            .await
            .context("stream source keys for delete reconciliation")?;
        sqlx::query("ANALYZE pg_temp.workloadguard_sync_keys")
            .execute(&mut *target)
            .await
            .context("analyze source keys for delete reconciliation")?;
    }
    sqlx::query("COMMIT")
        .execute(&mut *source)
        .await
        .context("finish incremental source snapshot")?;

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
    let conflict_action = if updates.is_empty() {
        "DO NOTHING".to_string()
    } else {
        format!("DO UPDATE SET {}", updates.join(", "))
    };
    let upsert = sqlx::query(&format!(
        "INSERT INTO {target_name} ({column_list}) SELECT {column_list} FROM pg_temp.workloadguard_sync_rows WHERE true ON CONFLICT ({conflict_columns}) {conflict_action}"
    ))
    .execute(&mut *target)
    .await
    .context("upsert incremental rows into target")?;

    let rows_deleted = if options.reconcile_deletes {
        let key_match = primary_key
            .iter()
            .map(|column| {
                let name = quote_ident(column);
                format!("source_keys.{name} = target_rows.{name}")
            })
            .collect::<Vec<_>>()
            .join(" AND ");
        sqlx::query(&format!(
            "DELETE FROM {target_name} AS target_rows WHERE NOT EXISTS (SELECT 1 FROM pg_temp.workloadguard_sync_keys AS source_keys WHERE {key_match})"
        ))
        .execute(&mut *target)
        .await
        .context("reconcile target deletes")?
        .rows_affected()
    } else {
        0
    };

    sqlx::query("INSERT INTO workloadguard.incremental_sync_state (sync_key, source_identity, source_schema, source_table, target_schema, target_table, watermark_column, primary_key, next_watermark) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9) ON CONFLICT (sync_key) DO UPDATE SET next_watermark = EXCLUDED.next_watermark, updated_at = now()")
        .bind(sync_key)
        .bind(source_identity)
        .bind(&options.source_schema)
        .bind(&options.source_table)
        .bind(&options.target_schema)
        .bind(&options.target_table)
        .bind(&options.watermark_column)
        .bind(primary_key)
        .bind(upper)
        .execute(&mut *target)
        .await?;
    sqlx::query("INSERT INTO workloadguard.incremental_sync_runs (run_id, sync_key, lower_watermark, upper_watermark, rows_staged, rows_upserted, rows_deleted, reconcile_deletes) VALUES ($1,$2,$3,$4,$5,$6,$7,$8)")
        .bind(&options.run_id)
        .bind(sync_key)
        .bind(lower)
        .bind(upper)
        .bind(i64::try_from(rows_staged).context("staged row count exceeds i64")?)
        .bind(i64::try_from(upsert.rows_affected()).context("upsert row count exceeds i64")?)
        .bind(i64::try_from(rows_deleted).context("delete row count exceeds i64")?)
        .bind(options.reconcile_deletes)
        .execute(&mut *target)
        .await?;

    Ok(SyncResult {
        run_id: options.run_id.clone(),
        sync_key: sync_key.into(),
        source: format!("{}.{}", options.source_schema, options.source_table),
        target: format!("{}.{}", options.target_schema, options.target_table),
        lower_watermark: lower,
        upper_watermark: upper,
        rows_staged,
        rows_upserted: upsert.rows_affected(),
        rows_deleted,
        reconcile_deletes: options.reconcile_deletes,
        replayed_run: false,
    })
}

async fn load_completed_run(
    target: &mut PgConnection,
    options: &SyncOptions,
    source_identity: &str,
    sync_key: &str,
) -> Result<Option<SyncResult>> {
    let row = sqlx::query("SELECT runs.sync_key, state.source_identity, runs.lower_watermark, runs.upper_watermark, runs.rows_staged, runs.rows_upserted, runs.rows_deleted, runs.reconcile_deletes FROM workloadguard.incremental_sync_runs AS runs JOIN workloadguard.incremental_sync_state AS state ON state.sync_key = runs.sync_key WHERE runs.run_id = $1")
        .bind(&options.run_id)
        .fetch_optional(&mut *target)
        .await?;
    let Some(row) = row else {
        return Ok(None);
    };
    let existing_key: String = row.try_get("sync_key")?;
    if existing_key != sync_key {
        bail!("incremental sync run id already belongs to a different sync definition");
    }
    if row.try_get::<String, _>("source_identity")? != source_identity {
        bail!("incremental sync source database identity changed");
    }
    if row.try_get::<bool, _>("reconcile_deletes")? != options.reconcile_deletes {
        bail!(
            "incremental sync run id was completed with a different delete-reconciliation setting"
        );
    }
    Ok(Some(SyncResult {
        run_id: options.run_id.clone(),
        sync_key: sync_key.into(),
        source: format!("{}.{}", options.source_schema, options.source_table),
        target: format!("{}.{}", options.target_schema, options.target_table),
        lower_watermark: row.try_get("lower_watermark")?,
        upper_watermark: row.try_get("upper_watermark")?,
        rows_staged: u64::try_from(row.try_get::<i64, _>("rows_staged")?)?,
        rows_upserted: u64::try_from(row.try_get::<i64, _>("rows_upserted")?)?,
        rows_deleted: u64::try_from(row.try_get::<i64, _>("rows_deleted")?)?,
        reconcile_deletes: row.try_get("reconcile_deletes")?,
        replayed_run: true,
    }))
}

async fn ensure_state_schema(target: &mut PgConnection) -> Result<()> {
    sqlx::query("CREATE SCHEMA IF NOT EXISTS workloadguard")
        .execute(&mut *target)
        .await?;
    sqlx::query("CREATE TABLE IF NOT EXISTS workloadguard.incremental_sync_state (sync_key text PRIMARY KEY, source_identity text NOT NULL, source_schema text NOT NULL, source_table text NOT NULL, target_schema text NOT NULL, target_table text NOT NULL, watermark_column text NOT NULL, primary_key text[] NOT NULL, next_watermark timestamptz NOT NULL, updated_at timestamptz NOT NULL DEFAULT now(), UNIQUE(target_schema, target_table))")
        .execute(&mut *target)
        .await?;
    sqlx::query("CREATE TABLE IF NOT EXISTS workloadguard.incremental_sync_runs (run_id text PRIMARY KEY, sync_key text NOT NULL REFERENCES workloadguard.incremental_sync_state(sync_key), lower_watermark timestamptz NOT NULL, upper_watermark timestamptz NOT NULL, rows_staged bigint NOT NULL CHECK (rows_staged >= 0), rows_upserted bigint NOT NULL CHECK (rows_upserted >= 0), rows_deleted bigint NOT NULL CHECK (rows_deleted >= 0), reconcile_deletes boolean NOT NULL, completed_at timestamptz NOT NULL DEFAULT now())")
        .execute(target)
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
        let options = SyncOptions {
            source: "source".into(),
            target: "target".into(),
            source_schema: "public".into(),
            source_table: "events".into(),
            target_schema: "analytics".into(),
            target_table: "events".into(),
            watermark_column: "updated_at".into(),
            initial_watermark: DateTime::<Utc>::UNIX_EPOCH,
            lookback_seconds: -1,
            reconcile_deletes: false,
            run_id: "run".into(),
        };
        assert!(validate_options(&options).is_err());
    }
}
