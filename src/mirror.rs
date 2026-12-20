use std::collections::HashSet;

use anyhow::{Context, Result, bail};
use serde::Serialize;
use sqlx::{FromRow, PgPool};

pub struct PlanOptions {
    pub source: String,
    pub target: String,
    pub schemas: Vec<String>,
    pub small_table_bytes: i64,
}

impl PlanOptions {
    pub fn new(
        source: String,
        target: String,
        schemas: Vec<String>,
        small_table_mb: u64,
    ) -> Result<Self> {
        if source.trim().is_empty() || target.trim().is_empty() {
            bail!("mirror plan requires non-empty source and target connection strings");
        }
        if schemas.is_empty() || schemas.iter().any(|schema| schema.trim().is_empty()) {
            bail!("mirror plan requires at least one non-empty schema");
        }
        if small_table_mb == 0 {
            bail!("--small-table-mb must be greater than zero");
        }
        let small_table_bytes = i64::try_from(small_table_mb)
            .ok()
            .and_then(|value| value.checked_mul(1024 * 1024))
            .context("--small-table-mb is too large")?;
        Ok(Self {
            source,
            target,
            schemas,
            small_table_bytes,
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Strategy {
    FullRefresh,
    IncrementalUpsertWithReconciliation,
    ChunkedSnapshot,
}

impl Strategy {
    fn label(self) -> &'static str {
        match self {
            Self::FullRefresh => "full refresh",
            Self::IncrementalUpsertWithReconciliation => "incremental + reconcile",
            Self::ChunkedSnapshot => "chunked snapshot",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Transport {
    StreamingCopy,
}

#[derive(Debug, Clone, Serialize)]
pub struct PlanEntry {
    pub schema: String,
    pub table: String,
    pub size_bytes: i64,
    pub estimated_rows: i64,
    pub target_exists: bool,
    pub primary_key: Vec<String>,
    pub chunk_key: Option<String>,
    pub watermark_column: Option<String>,
    pub strategy: Strategy,
    pub planned_transport: Transport,
    pub execution_available: bool,
    pub rationale: String,
    pub caution: Option<String>,
}

#[derive(Debug, FromRow)]
struct TableMetadata {
    schema_name: String,
    table_name: String,
    size_bytes: i64,
    estimated_rows: i64,
    primary_key: Option<Vec<String>>,
    primary_key_type: Option<String>,
    watermark_column: Option<String>,
}

const DISCOVERY_SQL: &str = r#"
SELECT
    n.nspname AS schema_name,
    c.relname AS table_name,
    CASE WHEN c.relkind = 'p' THEN COALESCE((
        SELECT sum(pg_total_relation_size(tree.relid))
        FROM pg_catalog.pg_partition_tree(c.oid) AS tree
        WHERE tree.isleaf
    ), 0)::bigint ELSE pg_total_relation_size(c.oid)::bigint END AS size_bytes,
    CASE WHEN c.relkind = 'p' THEN COALESCE((
        SELECT sum(GREATEST(child.reltuples, 0))
        FROM pg_catalog.pg_partition_tree(c.oid) AS tree
        JOIN pg_catalog.pg_class AS child ON child.oid = tree.relid
        WHERE tree.isleaf
    ), 0)::bigint ELSE GREATEST(c.reltuples, 0)::bigint END AS estimated_rows,
    pk.columns AS primary_key,
    pk.column_type AS primary_key_type,
    watermark.column_name AS watermark_column
FROM pg_catalog.pg_class AS c
JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace
LEFT JOIN LATERAL (
    SELECT
        array_agg(a.attname ORDER BY key_column.ordinality)::text[] AS columns,
        CASE WHEN count(*) = 1 THEN max(pg_catalog.format_type(a.atttypid, a.atttypmod)) END AS column_type
    FROM pg_catalog.pg_index AS i
    CROSS JOIN LATERAL unnest(i.indkey) WITH ORDINALITY AS key_column(attnum, ordinality)
    JOIN pg_catalog.pg_attribute AS a
      ON a.attrelid = i.indrelid AND a.attnum = key_column.attnum
    WHERE i.indrelid = c.oid AND i.indisprimary
) AS pk ON true
LEFT JOIN LATERAL (
    SELECT a.attname AS column_name
    FROM pg_catalog.pg_index AS i
    CROSS JOIN LATERAL unnest(i.indkey) WITH ORDINALITY AS key_column(attnum, ordinality)
    JOIN pg_catalog.pg_attribute AS a
      ON a.attrelid = i.indrelid AND a.attnum = key_column.attnum
    WHERE i.indrelid = c.oid
      AND i.indisvalid
      AND i.indisready
      AND i.indpred IS NULL
      AND key_column.ordinality = 1
      AND a.attname IN ('updated_at', 'modified_at', 'last_updated_at')
      AND a.atttypid = 'timestamptz'::regtype
    ORDER BY CASE a.attname
        WHEN 'updated_at' THEN 1
        WHEN 'modified_at' THEN 2
        ELSE 3
    END
    LIMIT 1
) AS watermark ON true
WHERE c.relkind IN ('r', 'p')
  AND NOT c.relispartition
  AND n.nspname = ANY($1::text[])
ORDER BY n.nspname, c.relname
"#;

const TARGET_TABLES_SQL: &str = r#"
SELECT n.nspname, c.relname
FROM pg_catalog.pg_class AS c
JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace
WHERE c.relkind IN ('r', 'p')
  AND NOT c.relispartition
  AND n.nspname = ANY($1::text[])
"#;

pub async fn build_plan(options: &PlanOptions) -> Result<Vec<PlanEntry>> {
    let (source, target) = tokio::try_join!(
        PgPool::connect(&options.source),
        PgPool::connect(&options.target)
    )
    .context("connect to source and target PostgreSQL databases")?;

    let source_tables = sqlx::query_as::<_, TableMetadata>(DISCOVERY_SQL)
        .bind(&options.schemas)
        .fetch_all(&source)
        .await
        .context("inspect source PostgreSQL catalog")?;
    let target_tables: HashSet<(String, String)> =
        sqlx::query_as::<_, (String, String)>(TARGET_TABLES_SQL)
            .bind(&options.schemas)
            .fetch_all(&target)
            .await
            .context("inspect target PostgreSQL catalog")?
            .into_iter()
            .collect();

    Ok(source_tables
        .into_iter()
        .map(|table| classify(table, &target_tables, options.small_table_bytes))
        .collect())
}

fn classify(
    table: TableMetadata,
    target_tables: &HashSet<(String, String)>,
    small_table_bytes: i64,
) -> PlanEntry {
    let primary_key = table.primary_key.unwrap_or_default();
    let key_is_chunkable = primary_key.len() == 1
        && table
            .primary_key_type
            .as_deref()
            .is_some_and(|kind| matches!(kind, "smallint" | "integer" | "bigint"));
    let chunk_key = key_is_chunkable.then(|| primary_key[0].clone());
    let (strategy, rationale, caution) = if table.size_bytes <= small_table_bytes {
        (
            Strategy::FullRefresh,
            format!(
                "table is at or below the {} MiB small-table threshold",
                small_table_bytes / 1024 / 1024
            ),
            None,
        )
    } else if !primary_key.is_empty() && table.watermark_column.is_some() {
        (
            Strategy::IncrementalUpsertWithReconciliation,
            "primary key and indexed timestamp watermark were discovered".into(),
            Some(
                "timestamp polling does not capture deletes; schedule explicit reconciliation"
                    .into(),
            ),
        )
    } else if key_is_chunkable {
        (
            Strategy::ChunkedSnapshot,
            "large table has a single range-chunkable primary key".into(),
            Some("this is a snapshot strategy; continuous changes require a verified watermark or logical decoding".into()),
        )
    } else {
        (
            Strategy::FullRefresh,
            "no safe indexed incremental key or range-chunkable primary key was discovered".into(),
            Some("large full refresh may be expensive; add a reliable indexed watermark or use logical decoding".into()),
        )
    };
    let target_exists =
        target_tables.contains(&(table.schema_name.clone(), table.table_name.clone()));

    PlanEntry {
        schema: table.schema_name,
        table: table.table_name,
        size_bytes: table.size_bytes,
        estimated_rows: table.estimated_rows,
        target_exists,
        primary_key,
        chunk_key,
        watermark_column: table.watermark_column,
        strategy,
        planned_transport: Transport::StreamingCopy,
        execution_available: true,
        rationale,
        caution,
    }
}

pub fn print_plan(entries: &[PlanEntry], json: bool) -> Result<()> {
    if json {
        println!("{}", serde_json::to_string_pretty(entries)?);
        return Ok(());
    }
    if entries.is_empty() {
        println!("No ordinary or partitioned source tables found in the selected schemas.");
        return Ok(());
    }

    println!(
        "{:<36} {:>10} {:>12}  {:<25} TARGET",
        "TABLE", "SIZE MiB", "EST. ROWS", "STRATEGY"
    );
    for entry in entries {
        println!(
            "{:<36} {:>10.1} {:>12}  {:<25} {}",
            format!("{}.{}", entry.schema, entry.table),
            entry.size_bytes as f64 / 1024.0 / 1024.0,
            entry.estimated_rows,
            entry.strategy.label(),
            if entry.target_exists {
                "exists"
            } else {
                "create required"
            }
        );
        println!("  because: {}", entry.rationale);
        if let Some(caution) = &entry.caution {
            println!("  caution: {caution}");
        }
    }
    println!("\nRead-only plan: no schema or data changes were made.");
    println!("Use `mirror snapshot` to create and copy one planned table.");
    Ok(())
}

pub struct SnapshotTargetOptions {
    pub source: String,
    pub target: String,
    pub source_schema: String,
    pub source_table: String,
    pub target_schema: String,
    pub target_table: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct TargetPreparation {
    pub target_created: bool,
    pub target: String,
    pub primary_key: Vec<String>,
}

#[derive(Debug, FromRow)]
struct SnapshotColumn {
    name: String,
    data_type: String,
    not_null: bool,
    generated: String,
    type_schema: String,
}

const SNAPSHOT_COLUMNS_SQL: &str = r#"
SELECT
    a.attname AS name,
    pg_catalog.format_type(a.atttypid, a.atttypmod) AS data_type,
    a.attnotnull AS not_null,
    a.attgenerated::text AS generated,
    type_namespace.nspname AS type_schema
FROM pg_catalog.pg_attribute AS a
JOIN pg_catalog.pg_class AS c ON c.oid = a.attrelid
JOIN pg_catalog.pg_namespace AS table_namespace ON table_namespace.oid = c.relnamespace
JOIN pg_catalog.pg_type AS column_type ON column_type.oid = a.atttypid
JOIN pg_catalog.pg_namespace AS type_namespace ON type_namespace.oid = column_type.typnamespace
WHERE table_namespace.nspname = $1
  AND c.relname = $2
  AND c.relkind IN ('r', 'p')
  AND a.attnum > 0
  AND NOT a.attisdropped
ORDER BY a.attnum
"#;

const SNAPSHOT_PRIMARY_KEY_SQL: &str = r#"
SELECT COALESCE(
    array_agg(a.attname ORDER BY key_column.ordinality) FILTER (WHERE a.attname IS NOT NULL),
    ARRAY[]::name[]
)::text[]
FROM pg_catalog.pg_class AS c
JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace
LEFT JOIN pg_catalog.pg_index AS i ON i.indrelid = c.oid AND i.indisprimary
LEFT JOIN LATERAL unnest(i.indkey) WITH ORDINALITY AS key_column(attnum, ordinality) ON true
LEFT JOIN pg_catalog.pg_attribute AS a ON a.attrelid = c.oid AND a.attnum = key_column.attnum
WHERE n.nspname = $1 AND c.relname = $2 AND c.relkind IN ('r', 'p')
"#;

pub async fn prepare_snapshot_target(options: &SnapshotTargetOptions) -> Result<TargetPreparation> {
    let (source, target) = tokio::try_join!(
        PgPool::connect(&options.source),
        PgPool::connect(&options.target)
    )
    .context("connect to source and target PostgreSQL databases")?;
    verify_snapshot_compatibility(&source, &target).await?;
    verify_distinct_snapshot_table(&source, &target, options).await?;

    let (columns, primary_key) =
        snapshot_source_definition(&source, &options.source_schema, &options.source_table).await?;

    let target_exists: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = $1 AND c.relname = $2 AND c.relkind IN ('r', 'p'))",
    )
    .bind(&options.target_schema)
    .bind(&options.target_table)
    .fetch_one(&target)
    .await?;
    let target_name = format!(
        "{}.{}",
        quote_ident(&options.target_schema),
        quote_ident(&options.target_table)
    );
    if target_exists {
        verify_existing_snapshot_target(
            &target,
            &columns,
            &primary_key,
            &options.target_schema,
            &options.target_table,
        )
        .await?;
        return Ok(TargetPreparation {
            target_created: false,
            target: target_name,
            primary_key,
        });
    }

    let mut definitions = columns
        .iter()
        .map(|column| {
            format!(
                "{} {}{}",
                quote_ident(&column.name),
                column.data_type,
                if column.not_null { " NOT NULL" } else { "" }
            )
        })
        .collect::<Vec<_>>();
    if !primary_key.is_empty() {
        definitions.push(format!(
            "PRIMARY KEY ({})",
            primary_key
                .iter()
                .map(|column| quote_ident(column))
                .collect::<Vec<_>>()
                .join(", ")
        ));
    }

    let mut transaction = target.begin().await?;
    sqlx::query(&format!(
        "CREATE SCHEMA IF NOT EXISTS {}",
        quote_ident(&options.target_schema)
    ))
    .execute(&mut *transaction)
    .await
    .context("create target schema")?;
    sqlx::query(&format!(
        "CREATE TABLE {target_name} ({})",
        definitions.join(", ")
    ))
    .execute(&mut *transaction)
    .await
    .context("create target table")?;
    transaction.commit().await?;

    Ok(TargetPreparation {
        target_created: true,
        target: target_name,
        primary_key,
    })
}

pub async fn preflight_snapshot_source(options: &SnapshotTargetOptions) -> Result<()> {
    let (source, target) = tokio::try_join!(
        PgPool::connect(&options.source),
        PgPool::connect(&options.target)
    )
    .context("connect to source and target PostgreSQL databases")?;
    verify_snapshot_compatibility(&source, &target).await?;
    verify_distinct_snapshot_table(&source, &target, options).await?;
    let (columns, primary_key) =
        snapshot_source_definition(&source, &options.source_schema, &options.source_table).await?;
    let target_exists: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = $1 AND c.relname = $2 AND c.relkind IN ('r', 'p'))",
    )
    .bind(&options.target_schema)
    .bind(&options.target_table)
    .fetch_one(&target)
    .await?;
    if target_exists {
        verify_existing_snapshot_target(
            &target,
            &columns,
            &primary_key,
            &options.target_schema,
            &options.target_table,
        )
        .await?;
    }
    Ok(())
}

async fn verify_existing_snapshot_target(
    target: &PgPool,
    source_columns: &[SnapshotColumn],
    source_primary_key: &[String],
    target_schema: &str,
    target_table: &str,
) -> Result<()> {
    let (target_columns, target_primary_key) =
        snapshot_source_definition(target, target_schema, target_table).await?;
    let compatible = source_columns.len() == target_columns.len()
        && source_columns
            .iter()
            .zip(&target_columns)
            .all(|(source, target)| {
                source.name == target.name
                    && source.data_type == target.data_type
                    && source.not_null == target.not_null
            })
        && source_primary_key == target_primary_key;
    if !compatible {
        bail!(
            "existing target {target_schema}.{target_table} columns, nullability, or primary key do not match the source"
        );
    }
    Ok(())
}

async fn snapshot_source_definition(
    source: &PgPool,
    source_schema: &str,
    source_table: &str,
) -> Result<(Vec<SnapshotColumn>, Vec<String>)> {
    let columns = sqlx::query_as::<_, SnapshotColumn>(SNAPSHOT_COLUMNS_SQL)
        .bind(source_schema)
        .bind(source_table)
        .fetch_all(source)
        .await
        .context("inspect source columns for snapshot target")?;
    if columns.is_empty() {
        bail!("source table {source_schema}.{source_table} does not exist or has no columns");
    }
    if let Some(column) = columns.iter().find(|column| !column.generated.is_empty()) {
        bail!(
            "automatic target creation does not support generated column {}",
            column.name
        );
    }
    if let Some(column) = columns
        .iter()
        .find(|column| column.type_schema != "pg_catalog")
    {
        bail!(
            "automatic target creation supports built-in PostgreSQL types only; column {} uses {}",
            column.name,
            column.data_type
        );
    }
    let primary_key: Vec<String> = sqlx::query_scalar(SNAPSHOT_PRIMARY_KEY_SQL)
        .bind(source_schema)
        .bind(source_table)
        .fetch_one(source)
        .await
        .context("inspect source primary key")?;
    Ok((columns, primary_key))
}

async fn verify_snapshot_compatibility(source: &PgPool, target: &PgPool) -> Result<()> {
    let (source_version, target_version): (i32, i32) = tokio::try_join!(
        sqlx::query_scalar("SELECT current_setting('server_version_num')::int").fetch_one(source),
        sqlx::query_scalar("SELECT current_setting('server_version_num')::int").fetch_one(target)
    )?;
    if source_version / 10_000 != target_version / 10_000 {
        bail!("automatic binary snapshot requires matching PostgreSQL major versions");
    }
    let (source_encoding, target_encoding): (String, String) = tokio::try_join!(
        sqlx::query_scalar("SELECT current_setting('server_encoding')").fetch_one(source),
        sqlx::query_scalar("SELECT current_setting('server_encoding')").fetch_one(target)
    )?;
    if source_encoding != target_encoding {
        bail!("automatic binary snapshot requires matching server encodings");
    }
    Ok(())
}

async fn verify_distinct_snapshot_table(
    source: &PgPool,
    target: &PgPool,
    options: &SnapshotTargetOptions,
) -> Result<()> {
    let source_identity: (String, String) = sqlx::query_as(
        "SELECT system_identifier::text, current_database() FROM pg_control_system()",
    )
    .fetch_one(source)
    .await
    .context("read source database identity for snapshot safety")?;
    let target_identity: (String, String) = sqlx::query_as(
        "SELECT system_identifier::text, current_database() FROM pg_control_system()",
    )
    .fetch_one(target)
    .await
    .context("read target database identity for snapshot safety")?;
    if source_identity == target_identity
        && options.source_schema == options.target_schema
        && options.source_table == options.target_table
    {
        bail!("source and target resolve to the same physical database table");
    }
    Ok(())
}

pub struct SchemaSnapshotState {
    pool: PgPool,
    run_id: String,
}

impl SchemaSnapshotState {
    pub async fn prepare(
        source_connection: &str,
        target_connection: &str,
        run_id: &str,
        source_schema: &str,
        target_schema: &str,
        manifest_hash: &str,
    ) -> Result<Self> {
        let (source, target) = tokio::try_join!(
            PgPool::connect(source_connection),
            PgPool::connect(target_connection)
        )
        .context("connect to source and target for schema snapshot state")?;
        let source_identity: String = sqlx::query_scalar(
            "SELECT system_identifier::text || ':' || current_database() FROM pg_control_system()",
        )
        .fetch_one(&source)
        .await
        .context("read source system/database identity for schema snapshot")?;
        sqlx::query("CREATE SCHEMA IF NOT EXISTS workloadguard")
            .execute(&target)
            .await?;
        sqlx::query("CREATE TABLE IF NOT EXISTS workloadguard.snapshot_runs (run_id text PRIMARY KEY, source_identity text NOT NULL, source_schema text NOT NULL, target_schema text NOT NULL, manifest_hash text NOT NULL, status text NOT NULL CHECK (status IN ('running','completed')), created_at timestamptz NOT NULL DEFAULT now(), completed_at timestamptz)")
            .execute(&target)
            .await?;
        sqlx::query("CREATE TABLE IF NOT EXISTS workloadguard.snapshot_tables (run_id text NOT NULL REFERENCES workloadguard.snapshot_runs(run_id), source_table text NOT NULL, target_table text NOT NULL, mode text NOT NULL, status text NOT NULL CHECK (status IN ('running','failed','completed')), rows_copied bigint, started_at timestamptz NOT NULL DEFAULT now(), completed_at timestamptz, PRIMARY KEY (run_id, source_table))")
            .execute(&target)
            .await?;

        let existing: Option<(String, String, String, String)> = sqlx::query_as(
            "SELECT source_identity, source_schema, target_schema, manifest_hash FROM workloadguard.snapshot_runs WHERE run_id = $1",
        )
        .bind(run_id)
        .fetch_optional(&target)
        .await?;
        if let Some((identity, existing_source, existing_target, existing_manifest)) = existing {
            if identity != source_identity
                || existing_source != source_schema
                || existing_target != target_schema
                || existing_manifest != manifest_hash
            {
                bail!("schema snapshot run id exists with a different source or table manifest");
            }
        } else {
            sqlx::query("INSERT INTO workloadguard.snapshot_runs (run_id, source_identity, source_schema, target_schema, manifest_hash, status) VALUES ($1,$2,$3,$4,$5,'running')")
                .bind(run_id)
                .bind(source_identity)
                .bind(source_schema)
                .bind(target_schema)
                .bind(manifest_hash)
                .execute(&target)
                .await?;
        }
        Ok(Self {
            pool: target,
            run_id: run_id.into(),
        })
    }

    pub async fn completed_tables(&self) -> Result<HashSet<String>> {
        Ok(sqlx::query_scalar::<_, String>(
            "SELECT source_table FROM workloadguard.snapshot_tables WHERE run_id = $1 AND status = 'completed'",
        )
        .bind(&self.run_id)
        .fetch_all(&self.pool)
        .await?
        .into_iter()
        .collect())
    }

    pub async fn start_table(
        &self,
        source_table: &str,
        target_table: &str,
        mode: &str,
    ) -> Result<()> {
        sqlx::query("INSERT INTO workloadguard.snapshot_tables (run_id, source_table, target_table, mode, status) VALUES ($1,$2,$3,$4,'running') ON CONFLICT (run_id, source_table) DO UPDATE SET target_table = EXCLUDED.target_table, mode = EXCLUDED.mode, status = 'running', rows_copied = NULL, started_at = now(), completed_at = NULL WHERE workloadguard.snapshot_tables.status <> 'completed'")
            .bind(&self.run_id)
            .bind(source_table)
            .bind(target_table)
            .bind(mode)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    pub async fn complete_table(&self, source_table: &str, rows_copied: u64) -> Result<()> {
        let updated = sqlx::query("UPDATE workloadguard.snapshot_tables SET status = 'completed', rows_copied = $3, completed_at = now() WHERE run_id = $1 AND source_table = $2 AND status = 'running'")
            .bind(&self.run_id)
            .bind(source_table)
            .bind(i64::try_from(rows_copied).context("snapshot row count exceeds i64")?)
            .execute(&self.pool)
            .await?;
        if updated.rows_affected() != 1 {
            bail!("schema snapshot table state was not running for {source_table}");
        }
        Ok(())
    }

    pub async fn fail_table(&self, source_table: &str) -> Result<()> {
        sqlx::query("UPDATE workloadguard.snapshot_tables SET status = 'failed' WHERE run_id = $1 AND source_table = $2 AND status = 'running'")
            .bind(&self.run_id)
            .bind(source_table)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    pub async fn complete_run(&self) -> Result<()> {
        let incomplete: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM workloadguard.snapshot_tables WHERE run_id = $1 AND status <> 'completed'",
        )
        .bind(&self.run_id)
        .fetch_one(&self.pool)
        .await?;
        if incomplete != 0 {
            bail!("schema snapshot still has {incomplete} incomplete table(s)");
        }
        sqlx::query("UPDATE workloadguard.snapshot_runs SET status = 'completed', completed_at = now() WHERE run_id = $1")
            .bind(&self.run_id)
            .execute(&self.pool)
            .await?;
        Ok(())
    }
}

fn quote_ident(identifier: &str) -> String {
    format!("\"{}\"", identifier.replace('"', "\"\""))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn metadata(
        size_bytes: i64,
        primary_key_type: Option<&str>,
        watermark: Option<&str>,
    ) -> TableMetadata {
        TableMetadata {
            schema_name: "public".into(),
            table_name: "events".into(),
            size_bytes,
            estimated_rows: 100,
            primary_key: primary_key_type.map(|_| vec!["id".into()]),
            primary_key_type: primary_key_type.map(str::to_owned),
            watermark_column: watermark.map(str::to_owned),
        }
    }

    #[test]
    fn small_tables_use_full_refresh() {
        let plan = classify(
            metadata(1, Some("bigint"), Some("updated_at")),
            &HashSet::new(),
            64,
        );
        assert_eq!(plan.strategy, Strategy::FullRefresh);
    }

    #[test]
    fn indexed_watermark_requires_reconciliation() {
        let plan = classify(
            metadata(128, Some("bigint"), Some("updated_at")),
            &HashSet::new(),
            64,
        );
        assert_eq!(plan.strategy, Strategy::IncrementalUpsertWithReconciliation);
        assert!(plan.caution.unwrap().contains("deletes"));
    }

    #[test]
    fn large_integer_primary_key_uses_chunked_snapshot() {
        let plan = classify(metadata(128, Some("bigint"), None), &HashSet::new(), 64);
        assert_eq!(plan.strategy, Strategy::ChunkedSnapshot);
        assert_eq!(plan.chunk_key.as_deref(), Some("id"));
    }

    #[test]
    fn timestamp_primary_key_is_not_marked_executable_by_integer_chunker() {
        let plan = classify(
            metadata(128, Some("timestamp with time zone"), None),
            &HashSet::new(),
            64,
        );
        assert_eq!(plan.strategy, Strategy::FullRefresh);
        assert!(plan.chunk_key.is_none());
    }

    #[test]
    fn unsafe_large_table_falls_back_with_warning() {
        let plan = classify(metadata(128, Some("uuid"), None), &HashSet::new(), 64);
        assert_eq!(plan.strategy, Strategy::FullRefresh);
        assert!(plan.caution.is_some());
    }

    #[test]
    fn snapshot_identifiers_are_quoted() {
        assert_eq!(quote_ident("Odd\"Name"), "\"Odd\"\"Name\"");
    }
}
