use std::time::Instant;

use anyhow::{Context, Result, bail};
use futures_util::TryStreamExt;
use serde::Serialize;
use sqlx::{Connection, PgConnection};

const COPY_BATCH_BYTES: usize = 1024 * 1024;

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

#[derive(Debug, Clone, PartialEq, Eq)]
struct Column {
    name: String,
    data_type: String,
}

pub async fn copy_table(options: &CopyOptions) -> Result<CopyResult> {
    validate_options(options)?;
    let mut source = PgConnection::connect(&options.source)
        .await
        .context("connect to source PostgreSQL")?;
    let mut target = PgConnection::connect(&options.target)
        .await
        .context("connect to target PostgreSQL")?;

    verify_server_compatibility(&mut source, &mut target).await?;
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
}
