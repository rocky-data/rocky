//! DuckDB warehouse adapter implementing [`WarehouseAdapter`].
//!
//! Wraps [`DuckDbConnector`] behind the generic warehouse interface,
//! enabling DuckDB to be used through the adapter registry alongside
//! Databricks and future warehouse adapters.
//!
//! The wrapped connector is held in `Arc<Mutex<>>` so that the same
//! database can also be used by [`crate::discovery::DuckDbDiscoveryAdapter`]
//! when DuckDB is registered as both warehouse and discovery for one pipeline.

use std::sync::{Arc, Mutex};

use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use tokio::task::spawn_blocking;

use rocky_core::failure_class::{FailureClass, TransientKind};
use rocky_core::state::{StoredBytes, StoredBytesBasis, UpstreamReads};
use rocky_core::traits::{
    AdapterError, AdapterResult, ExecutionStats, ExplainResult, ObjectKind, QueryResult,
    SqlDialect, WarehouseAdapter,
};
use rocky_ir::{ColumnInfo, TableRef};
use rocky_sql::validation;

use crate::DuckDbConnector;
use crate::dialect::{
    DELETE_INSERT_BEGIN, DELETE_INSERT_COMMIT, DELETE_INSERT_STAGE_ROWS, DuckDbSqlDialect,
};

/// The first cell of the first row as a `u64`. The connector returns
/// integers as strings.
fn first_u64(rows: &[Vec<serde_json::Value>]) -> Option<u64> {
    rows.first()?.first()?.as_str()?.parse().ok()
}

/// A file-backed DuckDB database a measured table lives in.
struct FileDatabase {
    /// The catalog name DuckDB gave the database.
    name: String,
    /// The database file, as `duckdb_databases()` reports it.
    path: String,
}

fn table_label(table: &TableRef) -> String {
    format!("{}.{}.{}", table.catalog, table.schema, table.table)
}

/// The file-backed DuckDB database `table` lives in, or `None` for an
/// in-memory or non-DuckDB catalog (nothing to measure).
fn resolve_file_database(
    conn: &DuckDbConnector,
    table: &TableRef,
) -> AdapterResult<Option<FileDatabase>> {
    validation::validate_identifier(&table.schema).map_err(AdapterError::new)?;
    validation::validate_identifier(&table.table).map_err(AdapterError::new)?;
    let catalog_filter = if table.catalog.is_empty() {
        "database_name = current_catalog()".to_string()
    } else {
        validation::validate_identifier(&table.catalog).map_err(AdapterError::new)?;
        format!("lower(database_name) = lower('{}')", table.catalog)
    };
    let db = conn
        .execute_sql(&format!(
            "SELECT database_name, path, type FROM duckdb_databases() WHERE {catalog_filter}"
        ))
        .map_err(AdapterError::new)?;
    let Some(row) = db.rows.first() else {
        return Err(AdapterError::msg("the table's database is not attached"));
    };
    let Some(name) = row.first().and_then(|v| v.as_str()).map(str::to_string) else {
        return Err(AdapterError::msg("duckdb_databases() returned no name"));
    };
    let path = row.get(1).and_then(|v| v.as_str()).map(str::to_string);
    let is_duckdb = row.get(2).and_then(|v| v.as_str()) == Some("duckdb");
    let Some(path) = path.filter(|_| is_duckdb) else {
        return Ok(None);
    };
    validation::validate_identifier(&name).map_err(AdapterError::new)?;
    Ok(Some(FileDatabase { name, path }))
}

/// Plain `CHECKPOINT` of one database. Never `FORCE CHECKPOINT`, which
/// aborts other connections' open transactions.
fn checkpoint_database(conn: &DuckDbConnector, db: &FileDatabase) -> AdapterResult<()> {
    // Not bounded: a large WAL makes this slow while it holds the connector,
    // so log the time to make a slow end-of-run checkpoint visible.
    let started = std::time::Instant::now();
    conn.execute_statement(&format!("CHECKPOINT \"{}\"", db.name))
        .map_err(AdapterError::new)?;
    tracing::info!(
        database = %db.name,
        elapsed_ms = started.elapsed().as_millis() as u64,
        "checkpointed a DuckDB database to measure stored bytes"
    );
    record_checkpoint(&db.path);
    Ok(())
}

/// The allocated-blocks figure for one table of a checkpointed database.
fn count_allocated_bytes(
    conn: &DuckDbConnector,
    database: &str,
    schema: &str,
    name: &str,
) -> AdapterResult<Option<StoredBytes>> {
    let block_size = conn
        .execute_sql(&format!(
            "SELECT block_size FROM pragma_database_size() WHERE database_name = '{database}'"
        ))
        .map_err(AdapterError::new)?;
    let block_size = first_u64(&block_size.rows)
        .ok_or_else(|| AdapterError::msg("pragma_database_size() returned no block size"))?;
    if block_size == 0 {
        return Ok(None);
    }

    // Constant segments report `block_id = -1` and occupy no block.
    let target = format!("{database}.{schema}.{name}");
    let blocks = conn
        .execute_sql(&format!(
            "SELECT \
               (SELECT count(*) FROM pragma_storage_info('{target}') \
                WHERE NOT persistent), \
               (SELECT count(DISTINCT b) FROM ( \
                  SELECT block_id AS b FROM pragma_storage_info('{target}') \
                  UNION ALL \
                  SELECT unnest(additional_block_ids) FROM pragma_storage_info('{target}') \
                ) WHERE b >= 0)"
        ))
        .map_err(AdapterError::new)?;
    let row = blocks.rows.first();
    let cell = |i: usize| {
        row.and_then(|r| r.get(i))
            .and_then(|v| v.as_str())
            .and_then(|v| v.parse::<u64>().ok())
    };
    let (Some(not_persistent), Some(block_count)) = (cell(0), cell(1)) else {
        return Err(AdapterError::msg(
            "pragma_storage_info() returned no counts",
        ));
    };
    // No data block (an empty table, or only constant segments): the table
    // still has metadata this count leaves out, so 0 would be a wrong answer.
    // Unknown instead.
    if not_persistent > 0 || block_count == 0 {
        return Ok(None);
    }
    let Some(bytes) = block_count.checked_mul(block_size) else {
        return Err(AdapterError::msg("stored bytes overflow u64"));
    };
    Ok(Some(StoredBytes {
        bytes,
        basis: StoredBytesBasis::AllocatedBlocks,
    }))
}

/// How many `CHECKPOINT`s the stored-bytes measurement has issued in this
/// process, per database file. Read by tests through
/// [`checkpoints_issued_for_test`]; one map entry per database file.
static CHECKPOINTS_ISSUED: std::sync::LazyLock<
    Mutex<std::collections::HashMap<std::path::PathBuf, u64>>,
> = std::sync::LazyLock::new(Mutex::default);

fn checkpoint_key(path: &std::path::Path) -> std::path::PathBuf {
    std::fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf())
}

fn record_checkpoint(path: &str) {
    if let Ok(mut map) = CHECKPOINTS_ISSUED.lock() {
        *map.entry(checkpoint_key(std::path::Path::new(path)))
            .or_default() += 1;
    }
}

/// Test hook: how many `CHECKPOINT`s [`WarehouseAdapter::stored_tables_bytes`]
/// has issued against the database file at `path` in this process.
#[doc(hidden)]
pub fn checkpoints_issued_for_test(path: &std::path::Path) -> u64 {
    CHECKPOINTS_ISSUED
        .lock()
        .ok()
        .and_then(|map| map.get(&checkpoint_key(path)).copied())
        .unwrap_or(0)
}

/// DuckDB warehouse adapter wrapping [`DuckDbConnector`] behind the
/// [`WarehouseAdapter`] trait.
///
/// Uses `Arc<Mutex<>>` so the same connector can be shared with a
/// [`crate::discovery::DuckDbDiscoveryAdapter`]. `duckdb::Connection` is
/// `Send` but not `Sync`, so the mutex is required.
///
/// The synchronous DuckDB C++ driver is CPU/IO-bound and would block a
/// tokio worker thread for the full duration of every query if called
/// inline. Each adapter method instead clones the `Arc<Mutex<…>>` into a
/// [`tokio::task::spawn_blocking`] closure that takes the lock and runs the
/// driver call on the blocking thread pool, keeping the async reactor free.
/// `Mutex<DuckDbConnector>` is `Send + Sync` (the inner `Connection` is
/// `Send`), so moving the handle into the closure is sound; the
/// `MutexGuard` itself never crosses an `.await`.
pub struct DuckDbWarehouseAdapter {
    connector: Arc<Mutex<DuckDbConnector>>,
    dialect: DuckDbSqlDialect,
    /// Test-only override that makes [`Self::supports_concurrent_execution`]
    /// report `true` so the CLI's intra-layer concurrent execution path can
    /// be exercised against real DuckDB storage in unit tests. Always `false`
    /// in production: the single `Mutex` connection just serializes work.
    concurrent_for_test: bool,
    /// The catalog DuckDB assigned the primary database, known only when this
    /// adapter opened the database itself (so it saw the path). Adapters built
    /// from an existing connector never saw one and report `None`.
    default_catalog: Option<String>,
}

impl DuckDbWarehouseAdapter {
    /// Create an adapter wrapping an in-memory DuckDB database.
    pub fn in_memory() -> Result<Self, crate::DuckDbError> {
        let connector = DuckDbConnector::in_memory()?;
        Ok(Self {
            connector: Arc::new(Mutex::new(connector)),
            dialect: DuckDbSqlDialect::plain(),
            concurrent_for_test: false,
            default_catalog: Some(crate::dialect::catalog_name_for_path(":memory:")),
        })
    }

    /// Create an in-memory adapter with explicit extension settings.
    pub fn in_memory_with(opts: &crate::ExtensionOptions) -> Result<Self, crate::DuckDbError> {
        let connector = DuckDbConnector::in_memory_with(opts)?;
        Ok(Self {
            connector: Arc::new(Mutex::new(connector)),
            dialect: DuckDbSqlDialect::plain(),
            concurrent_for_test: false,
            default_catalog: Some(crate::dialect::catalog_name_for_path(":memory:")),
        })
    }

    /// Create an adapter wrapping a persistent DuckDB database file.
    pub fn open(path: &std::path::Path) -> Result<Self, crate::DuckDbError> {
        Self::open_with(path, &crate::ExtensionOptions::default())
    }

    /// Create a persistent adapter with explicit extension settings.
    pub fn open_with(
        path: &std::path::Path,
        opts: &crate::ExtensionOptions,
    ) -> Result<Self, crate::DuckDbError> {
        let connector = DuckDbConnector::open_with(path, opts)?;
        Ok(Self {
            connector: Arc::new(Mutex::new(connector)),
            dialect: DuckDbSqlDialect::plain(),
            concurrent_for_test: false,
            default_catalog: Some(crate::dialect::catalog_name_for_path(
                &path.to_string_lossy(),
            )),
        })
    }

    /// Create an adapter over an existing database opened read-only. See
    /// [`DuckDbConnector::open_read_only_with`].
    ///
    /// # Errors
    ///
    /// As [`DuckDbConnector::open_read_only_with`].
    pub fn open_read_only_with(
        path: &std::path::Path,
        opts: &crate::ExtensionOptions,
    ) -> Result<Self, crate::DuckDbError> {
        let connector = DuckDbConnector::open_read_only_with(path, opts)?;
        Ok(Self {
            connector: Arc::new(Mutex::new(connector)),
            dialect: DuckDbSqlDialect::plain(),
            concurrent_for_test: false,
            default_catalog: Some(crate::dialect::catalog_name_for_path(
                &path.to_string_lossy(),
            )),
        })
    }

    /// Create an adapter over an existing database opened read-only and
    /// sealed. See [`DuckDbConnector::open_sealed_read_only_with`].
    ///
    /// # Errors
    ///
    /// As [`DuckDbConnector::open_sealed_read_only_with`].
    pub fn open_sealed_read_only_with(
        path: &std::path::Path,
        opts: &crate::ExtensionOptions,
    ) -> Result<Self, crate::DuckDbError> {
        let connector = DuckDbConnector::open_sealed_read_only_with(path, opts)?;
        Ok(Self {
            connector: Arc::new(Mutex::new(connector)),
            dialect: DuckDbSqlDialect::plain(),
            concurrent_for_test: false,
            default_catalog: Some(crate::dialect::catalog_name_for_path(
                &path.to_string_lossy(),
            )),
        })
    }

    /// Create a sealed in-memory adapter. See
    /// [`DuckDbConnector::in_memory_sealed_with`].
    ///
    /// # Errors
    ///
    /// As [`DuckDbConnector::in_memory_sealed_with`].
    pub fn in_memory_sealed_with(
        opts: &crate::ExtensionOptions,
    ) -> Result<Self, crate::DuckDbError> {
        let connector = DuckDbConnector::in_memory_sealed_with(opts)?;
        Ok(Self {
            connector: Arc::new(Mutex::new(connector)),
            dialect: DuckDbSqlDialect::plain(),
            concurrent_for_test: false,
            default_catalog: Some(crate::dialect::catalog_name_for_path(":memory:")),
        })
    }

    /// Create an adapter from an existing connector.
    pub fn new(connector: DuckDbConnector) -> Self {
        Self {
            connector: Arc::new(Mutex::new(connector)),
            dialect: DuckDbSqlDialect::plain(),
            concurrent_for_test: false,
            default_catalog: None,
        }
    }

    /// Create an adapter from an existing shared connector.
    /// Used by the registry when registering DuckDB as both warehouse and
    /// discovery from a single `[adapter.NAME]` block.
    pub fn from_shared(connector: Arc<Mutex<DuckDbConnector>>) -> Self {
        Self {
            connector,
            dialect: DuckDbSqlDialect::plain(),
            concurrent_for_test: false,
            default_catalog: None,
        }
    }

    /// Test-only: flip [`Self::supports_concurrent_execution`] to `true`.
    ///
    /// Production DuckDB always runs serial (one blocking `Mutex`
    /// connection). This builder lets concurrency tests drive the CLI's
    /// intra-layer concurrent execution path against real DuckDB storage —
    /// the `Mutex` still serializes the actual driver calls, so it stays
    /// correct, but the concurrent control-flow (fan-out, barrier, ordered
    /// collect) is genuinely exercised.
    #[doc(hidden)]
    pub fn with_concurrent_for_test(mut self, concurrent: bool) -> Self {
        self.concurrent_for_test = concurrent;
        self
    }

    /// Attach the `[[adapter.<name>.attach]]` catalogs to this adapter's
    /// connection, and make its dialect know each one's kind
    /// (ADR-ICEBERG-DUCKDB, ADR-DUCKLAKE). Call it once, right after opening.
    ///
    /// # Errors
    ///
    /// An invalid alias, a missing extension, or a failed secret or attach.
    pub fn with_attachments(
        mut self,
        entries: &[rocky_core::config::DuckDbAttach],
        opts: &crate::ExtensionOptions,
    ) -> Result<Self, crate::DuckDbError> {
        if entries.is_empty() {
            return Ok(self);
        }
        let own_catalog = self.default_catalog.clone().unwrap_or_default();
        {
            let conn = self
                .connector
                .lock()
                .map_err(|e| crate::DuckDbError::AttachInvalid {
                    alias: entries[0].alias().to_string(),
                    detail: format!("connection mutex poisoned: {e}"),
                })?;
            conn.attach_catalogs(entries, &own_catalog, opts)?;
        }
        self.dialect = DuckDbSqlDialect::with_attachments(entries);
        Ok(self)
    }

    /// Returns a clone of the underlying connector handle for sharing
    /// with a [`crate::discovery::DuckDbDiscoveryAdapter`].
    pub fn shared_connector(&self) -> Arc<Mutex<DuckDbConnector>> {
        Arc::clone(&self.connector)
    }
}

/// The schema DuckDB 2.0 names in `... does not exist because schema "<s>"
/// does not exist.`
///
/// DuckDB 2.0 reports a missing CATALOG this way too: `nosuch.main.t` gives
/// `schema "nosuch.main"`. Rocky's identifiers cannot contain a `.`
/// (`rocky-sql` validation), so a dotted name here means the catalog is
/// missing, which is a config mismatch, not an absent object.
/// The query behind [`WarehouseAdapter::skip_gate_change_marker`] (#2962).
/// `table_ref` must come from the dialect's validated formatter.
fn skip_gate_marker_sql(table_ref: &str) -> String {
    format!(
        "SELECT CAST(COUNT(*) AS VARCHAR), \
         CAST(COALESCE(SUM(hash(*COLUMNS(*))), 0) AS VARCHAR) FROM {table_ref}"
    )
}

/// `<row count>:<hash sum>` from the marker query, or `None` when either
/// cell is missing.
fn skip_gate_marker_from(result: &QueryResult) -> Option<String> {
    let row = result.rows.first()?;
    let cell = |i: usize| match row.get(i)? {
        serde_json::Value::String(s) => Some(s.clone()),
        serde_json::Value::Number(n) => Some(n.to_string()),
        _ => None,
    };
    Some(format!("{}:{}", cell(0)?, cell(1)?))
}

pub(crate) fn missing_schema_in(message: &str) -> Option<&str> {
    let (_, rest) = message.split_once(" does not exist because schema \"")?;
    let (schema, tail) = rest.split_once('"')?;
    tail.starts_with(" does not exist.").then_some(schema)
}

#[async_trait]
impl WarehouseAdapter for DuckDbWarehouseAdapter {
    fn dialect(&self) -> &dyn SqlDialect {
        &self.dialect
    }

    fn is_missing_object_error(&self, error: &AdapterError) -> bool {
        let Some(crate::DuckDbError::Database(driver_error)) =
            error.inner().downcast_ref::<crate::DuckDbError>()
        else {
            return false;
        };
        let message = driver_error.to_string();
        ((message.starts_with("Catalog Error: Table with name ")
            || message.starts_with("Catalog Error: Schema with name "))
            && message.contains(" does not exist!"))
            || (message.starts_with("Catalog Error: Table with name ")
                && missing_schema_in(&message).is_some_and(|schema| !schema.contains('.')))
    }

    /// DuckDB folds identifier case, so this is a dialect constant and needs
    /// no round trip (#1281).
    ///
    /// "Identifiers … are always case-insensitive … DuckDB also treats quoted
    /// identifiers as case-insensitive" (case is preserved for display only) —
    /// duckdb.org/docs/stable/sql/dialect/keywords_and_identifiers
    async fn identifier_case_significance(
        &self,
    ) -> AdapterResult<rocky_core::traits::CaseSignificance> {
        Ok(rocky_core::traits::CaseSignificance::Insignificant)
    }

    /// The name DuckDB gives the primary database — the file's base name, or
    /// `memory` — which is where a catalogless `schema.table` resolves. Known
    /// from the path the adapter opened, with no round trip; `None` for an
    /// adapter built from an existing connector, which never saw one.
    fn default_catalog(&self) -> Option<String> {
        self.default_catalog.clone()
    }

    /// DuckDB runs in this process, so its statements end when the process
    /// ends. There is nothing to cancel.
    fn in_flight_statements(&self) -> Vec<rocky_core::statement_cancel::StatementHandle> {
        Vec::new()
    }

    /// See [`Self::in_flight_statements`].
    async fn cancel_statement(
        &self,
        _handle: &rocky_core::statement_cancel::StatementHandle,
    ) -> AdapterResult<rocky_core::statement_cancel::CancelOutcome> {
        Ok(rocky_core::statement_cancel::CancelOutcome::Unsupported)
    }

    async fn execute_statement(&self, sql: &str) -> AdapterResult<()> {
        let conn = Arc::clone(&self.connector);
        let sql = sql.to_string();
        spawn_blocking(move || {
            let conn = conn
                .lock()
                .map_err(|e| AdapterError::msg(format!("mutex poisoned: {e}")))?;
            conn.execute_statement(&sql).map_err(AdapterError::new)
        })
        .await
        .map_err(|e| join_error(&e))?
    }

    /// Reports `rows_affected` for one `INSERT`, `UPDATE`, `DELETE` or
    /// `MERGE` statement (DuckDB's changed-row count); `None` for anything
    /// else. See [`DuckDbConnector::execute_statement_counting_rows`].
    async fn execute_statement_with_stats(
        &self,
        sql: &str,
    ) -> AdapterResult<rocky_core::traits::ExecutionStats> {
        let conn = Arc::clone(&self.connector);
        let sql = sql.to_string();
        spawn_blocking(move || {
            let conn = conn
                .lock()
                .map_err(|e| AdapterError::msg(format!("mutex poisoned: {e}")))?;
            let rows_affected = conn
                .execute_statement_counting_rows(&sql)
                .map_err(AdapterError::new)?;
            Ok(rocky_core::traits::ExecutionStats {
                rows_affected,
                ..rocky_core::traits::ExecutionStats::default()
            })
        })
        .await
        .map_err(|e| join_error(&e))?
    }

    fn measures_upstream_reads(&self) -> bool {
        true
    }

    /// Profiles the statement under the connection lock and reads its table
    /// scans; see [`crate::upstream_reads`]. A profile that cannot be read
    /// gives `None`, never a failed statement.
    async fn execute_statement_with_upstream_reads(
        &self,
        sql: &str,
    ) -> AdapterResult<(
        rocky_core::traits::ExecutionStats,
        Option<rocky_core::state::UpstreamReads>,
    )> {
        let conn = Arc::clone(&self.connector);
        let sql = sql.to_string();
        spawn_blocking(move || {
            let conn = conn
                .lock()
                .map_err(|e| AdapterError::msg(format!("mutex poisoned: {e}")))?;
            let (rows_affected, reads) = conn
                .execute_statement_measured(&sql)
                .map_err(AdapterError::new)?;
            Ok((
                rocky_core::traits::ExecutionStats {
                    rows_affected,
                    ..rocky_core::traits::ExecutionStats::default()
                },
                reads,
            ))
        })
        .await
        .map_err(|e| join_error(&e))?
    }

    async fn execute_delete_insert(
        &self,
        statements: &[String],
        measure_reads: bool,
    ) -> AdapterResult<Vec<(ExecutionStats, Option<UpstreamReads>)>> {
        let [begin, body @ .., commit] = statements else {
            return Err(AdapterError::msg(
                "DuckDB partition replacement needs a transaction",
            ));
        };
        if begin != DELETE_INSERT_BEGIN || commit != DELETE_INSERT_COMMIT {
            return Err(AdapterError::msg(
                "DuckDB partition replacement needs a transaction",
            ));
        }
        let conn = Arc::clone(&self.connector);
        let statements = body.to_vec();
        // The generated transaction markers protect exported SQL too.
        // Here the connection owns the transaction so it can roll back on error.
        // Keep the connection lock until the replacement commits or rolls back.
        spawn_blocking(move || {
            let conn = conn
                .lock()
                .map_err(|e| AdapterError::msg(format!("mutex poisoned: {e}")))?;
            let transaction = conn.conn.unchecked_transaction().map_err(AdapterError::new)?;
            let reports = statements
                .iter()
                .map(|sql| {
                    // Only the snapshot query reads the model's inputs.
                    // The other statements read internal staging or the target.
                    let reads_upstream = sql.starts_with(DELETE_INSERT_STAGE_ROWS);
                    let (rows_affected, reads) = if measure_reads && reads_upstream {
                        conn.execute_statement_measured(sql)?
                    } else {
                        (conn.execute_statement_counting_rows(sql)?, measure_reads.then(UpstreamReads::default))
                    };
                    Ok((
                        ExecutionStats {
                            rows_affected,
                            ..ExecutionStats::default()
                        },
                        reads,
                    ))
                })
                .collect::<Result<Vec<_>, crate::DuckDbError>>();
            match reports {
                Ok(reports) => {
                    transaction.commit().map_err(|err| {
                        AdapterError::msg(format!(
                            "DuckDB partition replacement COMMIT failed ({err}); check the target before retrying"
                        ))
                    })?;
                    Ok(reports)
                }
                Err(cause) => {
                    transaction.rollback().map_err(|rollback| {
                        AdapterError::msg(format!(
                            "DuckDB partition replacement failed ({cause}); rollback also failed ({rollback})"
                        ))
                    })?;
                    Err(AdapterError::new(cause))
                }
            }
        })
        .await
        .map_err(|e| join_error(&e))?
    }

    fn supports_object_kind_probe(&self) -> bool {
        true
    }

    async fn atomic_drop_and_create(
        &self,
        drop_sql: &str,
        create_sql: &str,
    ) -> AdapterResult<Option<rocky_core::traits::ExecutionStats>> {
        let conn = Arc::clone(&self.connector);
        let drop_sql = drop_sql.to_string();
        let create_sql = create_sql.to_string();
        spawn_blocking(move || {
            let conn = conn
                .lock()
                .map_err(|e| AdapterError::msg(format!("mutex poisoned: {e}")))?;
            conn.atomic_drop_and_create(&drop_sql, &create_sql)
                .map_err(AdapterError::new)?;
            Ok(Some(rocky_core::traits::ExecutionStats::default()))
        })
        .await
        .map_err(|e| join_error(&e))?
    }

    async fn overwrite_in_place(
        &self,
        target: &str,
        select_sql: &str,
    ) -> AdapterResult<Option<rocky_core::traits::ExecutionStats>> {
        let conn = Arc::clone(&self.connector);
        let target = target.to_string();
        let select_sql = select_sql.to_string();
        // The lock is held for the whole transaction, so no other adapter
        // call can run a statement inside it.
        spawn_blocking(move || {
            let conn = conn
                .lock()
                .map_err(|e| AdapterError::msg(format!("mutex poisoned: {e}")))?;
            let mut session: &DuckDbConnector = &conn;
            crate::iceberg::overwrite_in_place(&mut session, &target, &select_sql)
                .map_err(AdapterError::new)?;
            Ok(Some(rocky_core::traits::ExecutionStats::default()))
        })
        .await
        .map_err(|e| join_error(&e))?
    }

    async fn execute_query(&self, sql: &str) -> AdapterResult<QueryResult> {
        let conn = Arc::clone(&self.connector);
        let sql = sql.to_string();
        spawn_blocking(move || {
            let conn = conn
                .lock()
                .map_err(|e| AdapterError::msg(format!("mutex poisoned: {e}")))?;
            let result = conn.execute_sql(&sql).map_err(AdapterError::new)?;
            Ok(QueryResult {
                columns: result.columns,
                rows: result.rows,
            })
        })
        .await
        .map_err(|e| join_error(&e))?
    }

    fn classify_failure(&self, err: &AdapterError) -> FailureClass {
        classify_duckdb_failure(err)
    }

    async fn fetch_arrow_batch(&self, sql: &str) -> AdapterResult<RecordBatch> {
        // `duckdb 1.20000` pins workspace `arrow 60`, so `query_arrow`
        // returns batches directly type-compatible with the trait's
        // `arrow::record_batch::RecordBatch`. No IPC bridge required —
        // the connector concatenates multi-batch result sets in place.
        let conn = Arc::clone(&self.connector);
        let sql = sql.to_string();
        spawn_blocking(move || {
            let conn = conn
                .lock()
                .map_err(|e| AdapterError::msg(format!("mutex poisoned: {e}")))?;
            conn.query_arrow_batch(&sql).map_err(AdapterError::new)
        })
        .await
        .map_err(|e| join_error(&e))?
    }

    /// A content hash of the table: its row count and the sum of one hash
    /// per row (#2962). DuckDB has no per-table change signal, so this reads
    /// every row. The gate asks only with `--skip-unchanged` on.
    ///
    /// `hash(*COLUMNS(*))` hashes the whole row as one value, so a swap of
    /// values between rows moves the marker. A per-column sum would miss
    /// it. The sum does not depend on the scan order. The marker is
    /// veto-only: a DuckDB upgrade that changes `hash` costs one extra
    /// build. Replication `prune_unchanged` does not use it.
    async fn skip_gate_change_marker(&self, table: &TableRef) -> AdapterResult<Option<String>> {
        // Each part is validated, then double-quoted, so a reserved word
        // (`"order"`) or a digit-leading name (`"2024_orders"`) parses.
        // DuckDB ignores case in quoted names, so this is the same table the
        // model reads. A bare name (no catalog, no schema) resolves on this
        // connection as the model's own read does (#3073).
        let mut parts = Vec::new();
        for part in [&table.catalog, &table.schema, &table.table] {
            if !part.is_empty() {
                validation::validate_identifier(part).map_err(AdapterError::new)?;
                parts.push(format!("\"{part}\""));
            }
        }
        let table_ref = parts.join(".");
        let sql = skip_gate_marker_sql(&table_ref);
        let result = self.execute_query(&sql).await?;
        Ok(skip_gate_marker_from(&result))
    }

    async fn describe_table(&self, table: &TableRef) -> AdapterResult<Vec<ColumnInfo>> {
        // Route through the dialect's validated formatter so identifiers are
        // checked before interpolation, rather than building the ref inline.
        let table_ref =
            self.dialect()
                .format_table_ref(&table.catalog, &table.schema, &table.table)?;

        let conn = Arc::clone(&self.connector);
        spawn_blocking(move || {
            let conn = conn
                .lock()
                .map_err(|e| AdapterError::msg(format!("mutex poisoned: {e}")))?;

            let result = conn
                .execute_sql(&format!("DESCRIBE {table_ref}"))
                .map_err(AdapterError::new)?;

            // DuckDB DESCRIBE returns: column_name, column_type, null, key, default, extra
            let columns = result
                .rows
                .iter()
                .filter_map(|row| {
                    let name = row.first()?.as_str()?.to_string();
                    let data_type = row.get(1)?.as_str()?.to_string();
                    let nullable = row
                        .get(2)
                        .and_then(|v| v.as_str())
                        // Only an explicit `NO` is NOT NULL: a value Rocky
                        // does not recognise must not clear a contract's
                        // nullability check (#2614).
                        .map(|v| !v.eq_ignore_ascii_case("NO"))
                        .unwrap_or(true);
                    Some(ColumnInfo {
                        name,
                        data_type,
                        nullable,
                    })
                })
                .collect();

            Ok(columns)
        })
        .await
        .map_err(|e| join_error(&e))?
    }

    /// `DESCRIBE SELECT * FROM query('<sql>')` binds the query and does not
    /// run it.
    ///
    /// `query()` takes the text as a string literal and refuses it unless
    /// DuckDB's own parser reads one complete `SELECT`. In plain brackets,
    /// text such as `SELECT 1); DROP TABLE t; SELECT (2` would end the
    /// subquery, and the driver runs every statement before the last one.
    ///
    /// The `SELECT *` matters: it renames a repeated column as `CREATE TABLE
    /// AS` does (`id`, `id_1`). A bare `DESCRIBE <sql>` returns `id` twice.
    async fn describe_query(&self, sql: &str) -> AdapterResult<Vec<ColumnInfo>> {
        let result = self
            .execute_query(&format!(
                "DESCRIBE SELECT * FROM query({})",
                crate::sql_literal(sql)
            ))
            .await?;
        result
            .rows
            .iter()
            .map(|row| {
                let text = |i: usize| row.get(i).and_then(|v| v.as_str());
                match (text(0), text(1)) {
                    (Some(name), Some(data_type)) => Ok(ColumnInfo {
                        name: name.to_string(),
                        data_type: data_type.to_string(),
                        nullable: text(2).is_none_or(|v| !v.eq_ignore_ascii_case("NO")),
                    }),
                    _ => Err(AdapterError::msg(format!(
                        "unexpected DESCRIBE row: {row:?}"
                    ))),
                }
            })
            .collect()
    }

    /// The file space each table's column segments occupy: the distinct
    /// storage blocks they sit in, times the database's block size. An
    /// estimate ([`StoredBytesBasis::AllocatedBlocks`]); see that variant for
    /// the error sources.
    ///
    /// Runs one plain `CHECKPOINT` per distinct file database in the batch,
    /// never `FORCE CHECKPOINT`. A small write lives in the WAL until a
    /// checkpoint, and `pragma_storage_info` reports such segments as not
    /// persistent with no block, so without it a small table reads as zero
    /// blocks (probed on DuckDB 1.5.6: a 1,000-row and a 50-row table had 0
    /// blocks before the checkpoint, 1 each after). The checkpoint moves data
    /// DuckDB would move at close anyway; it changes no table contents.
    ///
    /// The whole batch holds the connection lock, so no statement lands
    /// between a checkpoint and the counts. The runner calls this after every
    /// model finished, so no other model's transaction is open: a
    /// `CHECKPOINT` inside an open transaction with local changes fails and
    /// aborts that transaction (probed on DuckDB 1.5.6).
    ///
    /// An entry is `None` (unknown) for an in-memory or non-DuckDB catalog, a
    /// database whose checkpoint failed, a zero block size, a table with no
    /// data block (empty, or only constant segments), any segment still not
    /// persistent after the checkpoint, or a read that failed. Each failure is
    /// logged and costs only that table's figure.
    async fn stored_tables_bytes(
        &self,
        tables: &[TableRef],
    ) -> AdapterResult<Vec<Option<StoredBytes>>> {
        if tables.is_empty() {
            return Ok(Vec::new());
        }
        let conn = Arc::clone(&self.connector);
        let tables = tables.to_vec();
        spawn_blocking(move || {
            let conn = conn
                .lock()
                .map_err(|e| AdapterError::msg(format!("mutex poisoned: {e}")))?;
            let databases: Vec<Option<FileDatabase>> = tables
                .iter()
                .map(|table| match resolve_file_database(&conn, table) {
                    Ok(db) => db,
                    Err(e) => {
                        tracing::debug!(
                            table = %table_label(table),
                            error = %e,
                            "could not resolve the table's database; stored bytes unknown"
                        );
                        None
                    }
                })
                .collect();
            let mut checkpointed = std::collections::BTreeMap::<String, bool>::new();
            for db in databases.iter().flatten() {
                if checkpointed.contains_key(&db.name) {
                    continue;
                }
                let ok = match checkpoint_database(&conn, db) {
                    Ok(()) => true,
                    Err(e) => {
                        tracing::warn!(
                            database = %db.name,
                            error = %e,
                            "CHECKPOINT failed; stored bytes of this database's tables \
                             are unknown (the run is not affected)"
                        );
                        false
                    }
                };
                checkpointed.insert(db.name.clone(), ok);
            }
            Ok(tables
                .iter()
                .zip(&databases)
                .map(|(table, db)| {
                    let db = db.as_ref()?;
                    if !checkpointed.get(&db.name).copied().unwrap_or(false) {
                        return None;
                    }
                    match count_allocated_bytes(&conn, &db.name, &table.schema, &table.table) {
                        Ok(bytes) => bytes,
                        Err(e) => {
                            tracing::debug!(
                                table = %table_label(table),
                                error = %e,
                                "could not count the table's storage blocks; stored bytes unknown"
                            );
                            None
                        }
                    }
                })
                .collect())
        })
        .await
        .map_err(|e| join_error(&e))?
    }

    /// `information_schema.tables.table_type` distinguishes `'BASE TABLE'`
    /// from `'VIEW'` for any attached catalog (#2037) — verified live:
    /// `SELECT table_catalog, table_schema, table_name, table_type FROM
    /// information_schema.tables` returns `BASE TABLE` / `VIEW` rows across
    /// `ATTACH`ed databases, not just the default `memory` catalog. Mirrors
    /// [`SqlDialect::list_tables_sql`]'s two-part vs three-part handling.
    ///
    /// Two things a literal, case-sensitive equality would get wrong —
    /// both verified live on DuckDB 1.5.5:
    ///
    /// - DuckDB resolves and collides identifiers case-insensitively (the
    ///   sibling [`Self::describe_table`]'s `DESCRIBE` goes through the
    ///   same resolution), but `information_schema.tables` reports the
    ///   name in whatever case it was created with. A target created as
    ///   `"Orders_View"` and configured as `orders_view` would otherwise
    ///   match no row — `Unknown` — and skip the check. Every column
    ///   compares `lower(...) = lower('...')`.
    /// - An empty `catalog` (unqualified target — the shape
    ///   `CREATE OR REPLACE TABLE schema.table` runs under) omits the
    ///   `table_catalog` filter rather than matching a literal empty
    ///   string, but two same-named `schema.table` pairs in different
    ///   `ATTACH`ed catalogs then return two rows in undefined order, and
    ///   `.first()` could report either one's kind. `current_catalog()` is
    ///   exactly what DuckDB itself resolves that unqualified statement
    ///   against, so it disambiguates the same way the real DDL would.
    async fn object_kind(&self, table: &TableRef) -> AdapterResult<ObjectKind> {
        validation::validate_identifier(&table.schema).map_err(AdapterError::new)?;
        validation::validate_identifier(&table.table).map_err(AdapterError::new)?;
        let sql = if table.catalog.is_empty() {
            format!(
                "SELECT table_type FROM information_schema.tables \
                 WHERE lower(table_schema) = lower('{}') \
                 AND lower(table_name) = lower('{}') \
                 AND table_catalog = current_catalog()",
                table.schema, table.table
            )
        } else {
            validation::validate_identifier(&table.catalog).map_err(AdapterError::new)?;
            format!(
                "SELECT table_type FROM information_schema.tables \
                 WHERE lower(table_catalog) = lower('{}') \
                 AND lower(table_schema) = lower('{}') \
                 AND lower(table_name) = lower('{}')",
                table.catalog, table.schema, table.table
            )
        };

        let conn = Arc::clone(&self.connector);
        spawn_blocking(move || {
            let conn = conn
                .lock()
                .map_err(|e| AdapterError::msg(format!("mutex poisoned: {e}")))?;
            let result = conn.execute_sql(&sql).map_err(AdapterError::new)?;
            let kind = result
                .rows
                .first()
                .and_then(|row| row.first())
                .and_then(|v| v.as_str())
                .map(|table_type| match table_type {
                    "VIEW" => ObjectKind::View,
                    "BASE TABLE" => ObjectKind::Table,
                    // A DuckDB `table_type` Rocky doesn't model (e.g. a
                    // temporary table) — unknown, not a guess.
                    _ => ObjectKind::Unknown,
                })
                .unwrap_or(ObjectKind::Unknown); // no row: target doesn't exist yet.
            Ok(kind)
        })
        .await
        .map_err(|e| join_error(&e))?
    }

    async fn promotion_destination_kind(
        &self,
        table: &TableRef,
    ) -> AdapterResult<Option<ObjectKind>> {
        // These values are SQL string literals, not identifier fragments.
        // Doubling quotes preserves names that are valid only when quoted.
        let literal = |name: &str| format!("'{}'", name.replace('\'', "''"));
        let catalog = if table.catalog.is_empty() {
            "current_catalog()".to_string()
        } else {
            literal(&table.catalog)
        };
        let schema = literal(&table.schema);
        let name = literal(&table.table);
        let namespace_sql = format!(
            "SELECT schema_name FROM information_schema.schemata WHERE lower(catalog_name) = lower({catalog}) AND lower(schema_name) = lower({schema})"
        );
        let kind_sql = format!(
            "SELECT table_type FROM information_schema.tables WHERE lower(table_catalog) = lower({catalog}) AND lower(table_schema) = lower({schema}) AND lower(table_name) = lower({name})"
        );
        let conn = Arc::clone(&self.connector);
        spawn_blocking(move || {
            let conn = conn
                .lock()
                .map_err(|e| AdapterError::msg(format!("mutex poisoned: {e}")))?;
            if conn
                .execute_sql(&namespace_sql)
                .map_err(AdapterError::new)?
                .rows
                .is_empty()
            {
                return Err(AdapterError::msg(
                    "promotion destination namespace does not exist",
                ));
            }
            let result = conn.execute_sql(&kind_sql).map_err(AdapterError::new)?;
            match result
                .rows
                .first()
                .and_then(|row| row.first())
                .and_then(|v| v.as_str())
            {
                None => Ok(None),
                Some("BASE TABLE") => Ok(Some(ObjectKind::Table)),
                Some("VIEW") => Ok(Some(ObjectKind::View)),
                Some(other) => Err(AdapterError::msg(format!(
                    "unknown promotion destination kind: {other}"
                ))),
            }
        })
        .await
        .map_err(|e| join_error(&e))?
    }

    async fn explain(&self, sql: &str) -> AdapterResult<ExplainResult> {
        let explain_sql = format!("EXPLAIN {sql}");
        let conn = Arc::clone(&self.connector);
        spawn_blocking(move || {
            let conn = conn
                .lock()
                .map_err(|e| AdapterError::msg(format!("mutex poisoned: {e}")))?;
            let result = conn.execute_sql(&explain_sql).map_err(AdapterError::new)?;

            // DuckDB EXPLAIN returns a two-column result: explain_key, explain_value.
            // Concatenate all values into the raw explain string.
            let raw_explain = result
                .rows
                .iter()
                .filter_map(|row| row.get(1).and_then(|v| v.as_str()))
                .collect::<Vec<_>>()
                .join("\n");

            Ok(ExplainResult {
                estimated_bytes_scanned: None,
                estimated_rows: None,
                estimated_compute_units: None,
                raw_explain,
            })
        })
        .await
        .map_err(|e| join_error(&e))?
    }

    fn supports_concurrent_execution(&self) -> bool {
        // Production DuckDB shares a single blocking `Arc<Mutex>` connection,
        // so concurrent execution just serializes through the mutex (and
        // would thrash the blocking pool). The CLI forces serial execution
        // for adapters that report `false`. The test-only override flips this
        // so the concurrent execution path can be exercised against real
        // DuckDB storage.
        self.concurrent_for_test
    }

    async fn list_tables(&self, catalog: &str, schema: &str) -> AdapterResult<Vec<String>> {
        validation::validate_identifier(schema).map_err(AdapterError::new)?;
        // An attached catalog is never the default, so its tables are listed
        // by catalog too (ADR-ICEBERG-DUCKDB D2, ADR-DUCKLAKE D5). With an
        // attachment, the database's own schema is read from its own catalog
        // only, so a same-named lake schema adds nothing. A plain DuckDB
        // database keeps the catalog-blind query.
        let sql = if self.dialect.is_attached_catalog(catalog) {
            validation::validate_identifier(catalog).map_err(AdapterError::new)?;
            format!(
                "SELECT table_name FROM information_schema.tables \
                 WHERE lower(table_catalog) = lower('{catalog}') AND table_schema = '{schema}'"
            )
        } else if self.dialect.has_attachments() {
            format!(
                "SELECT table_name FROM information_schema.tables \
                 WHERE table_catalog = current_database() AND table_schema = '{schema}'"
            )
        } else {
            format!(
                "SELECT table_name FROM information_schema.tables WHERE table_schema = '{schema}'"
            )
        };
        let conn = Arc::clone(&self.connector);
        spawn_blocking(move || {
            let conn = conn
                .lock()
                .map_err(|e| AdapterError::msg(format!("mutex poisoned: {e}")))?;
            let result = conn.execute_sql(&sql).map_err(AdapterError::new)?;
            let tables = result
                .rows
                .iter()
                .filter_map(|row| row.first().and_then(|v| v.as_str()).map(str::to_lowercase))
                .collect();
            Ok(tables)
        })
        .await
        .map_err(|e| join_error(&e))?
    }
}

/// Convert a [`tokio::task::JoinError`] (panic or cancellation of the
/// `spawn_blocking` task) into an [`AdapterError`]. A panic inside the
/// blocking closure surfaces here rather than aborting the worker.
fn join_error(e: &tokio::task::JoinError) -> AdapterError {
    AdapterError::msg(format!("duckdb blocking task failed: {e}"))
}

/// Classify a DuckDB adapter error for the run loop's classified-retry layer.
///
/// DuckDB runs in-process, so almost every failure is a *deterministic* SQL or
/// logic error that re-running would reproduce verbatim — those are
/// [`FailureClass::Permanent`] and must not be retried. The one genuinely
/// transient class is file-lock / write-conflict contention when several
/// processes (or writers) share one database file: those clear on their own,
/// so they are [`FailureClass::Transient`]. This never returns `Unknown`: an
/// in-process error the phrase-set doesn't recognise is treated as permanent,
/// which fails closed (no retry) — the safe direction.
#[must_use]
pub fn classify_duckdb_failure(err: &AdapterError) -> FailureClass {
    // Match on the rendered message (uppercased) — DuckDB surfaces contention
    // as opaque `duckdb::Error` variants whose text is the reliable signal.
    let msg = err.to_string().to_uppercase();
    // One transaction wrote two attached databases (DuckLake allows one).
    // The same statements fail the same way on every attempt.
    if msg.contains("IN A TRANSACTION THAT HAS ALREADY MODIFIED DATABASE") {
        return FailureClass::Permanent;
    }
    // A DuckLake commit conflict (`Failed to commit DuckLake transaction.
    // Transaction conflict - …`) is a `TransactionContext Error` and stays
    // transient: the losing transaction wrote nothing, so a retry of an
    // idempotent statement is safe (ADR-DUCKLAKE D2).
    let is_lock_contention = msg.contains("COULD NOT SET LOCK ON FILE")
        || msg.contains("CONFLICTING LOCK")
        || msg.contains("DATABASE IS LOCKED")
        || msg.contains("COULD NOT OBTAIN A LOCK")
        // Optimistic-concurrency write conflicts under concurrent writers.
        || msg.contains("WRITE-WRITE CONFLICT")
        || msg.contains("CONFLICT ON TUPLE")
        || msg.contains("TRANSACTIONCONTEXT ERROR");
    if is_lock_contention {
        FailureClass::Transient(TransientKind::ServerBusy)
    } else {
        FailureClass::Permanent
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn cancel_is_unsupported_and_nothing_is_in_flight() {
        let adapter = DuckDbWarehouseAdapter::in_memory().unwrap();
        assert!(adapter.in_flight_statements().is_empty());
        let outcome = adapter
            .cancel_statement(&rocky_core::statement_cancel::StatementHandle::new("any"))
            .await
            .unwrap();
        assert_eq!(
            outcome,
            rocky_core::statement_cancel::CancelOutcome::Unsupported
        );
    }

    #[tokio::test]
    async fn real_describe_missing_error_confirms_absence() {
        let adapter = DuckDbWarehouseAdapter::in_memory().unwrap();
        let missing = adapter
            .describe_table(&TableRef {
                catalog: "memory".into(),
                schema: "main".into(),
                table: "missing".into(),
            })
            .await
            .unwrap_err();
        assert!(adapter.is_missing_object_error(&missing), "{missing}");
        assert!(!adapter.is_missing_object_error(&AdapterError::msg(
            "Catalog Error: Table with name missing does not exist!"
        )));
    }

    /// DuckDB 2.0 words a missing catalog as a missing `catalog.schema`
    /// schema. That is a config mismatch, not an absent object: the shadow
    /// lifecycle must stop, not go on to create in a database that is not
    /// attached.
    #[tokio::test]
    async fn real_describe_missing_catalog_error_is_not_an_absent_object() {
        let adapter = DuckDbWarehouseAdapter::in_memory().unwrap();
        let missing = adapter
            .describe_table(&TableRef {
                catalog: "nosuch".into(),
                schema: "main".into(),
                table: "missing".into(),
            })
            .await
            .unwrap_err();
        assert!(!adapter.is_missing_object_error(&missing), "{missing}");
        assert_eq!(
            missing_schema_in(
                "Catalog Error: Table with name \"nosuch.main.t\" does not exist because \
                 schema \"nosuch.main\" does not exist."
            ),
            Some("nosuch.main")
        );
    }

    #[tokio::test]
    async fn real_describe_missing_schema_error_confirms_absence() {
        let adapter = DuckDbWarehouseAdapter::in_memory().unwrap();
        let missing = adapter
            .describe_table(&TableRef {
                catalog: "memory".into(),
                schema: "missing_schema".into(),
                table: "missing".into(),
            })
            .await
            .unwrap_err();
        assert!(adapter.is_missing_object_error(&missing), "{missing}");
    }

    /// With an attachment, `list_tables` reads the own schema from the own
    /// catalog only, and an attached schema from its catalog. A second
    /// in-memory database stands in for the lake (no extension needed).
    #[tokio::test]
    async fn list_tables_keeps_the_own_and_attached_catalogs_apart() {
        let mut adapter = DuckDbWarehouseAdapter::in_memory().unwrap();
        for sql in [
            "ATTACH ':memory:' AS lake",
            "CREATE SCHEMA demo",
            "CREATE TABLE demo.own_t (id INTEGER)",
            "CREATE SCHEMA lake.demo",
            "CREATE TABLE lake.demo.lake_t (id INTEGER)",
        ] {
            adapter.execute_statement(sql).await.unwrap();
        }
        adapter.dialect =
            DuckDbSqlDialect::with_catalogs([("lake", rocky_core::traits::CatalogKind::DuckLake)]);
        assert_eq!(
            adapter.list_tables("memory", "demo").await.unwrap(),
            vec!["own_t"]
        );
        assert_eq!(
            adapter.list_tables("lake", "demo").await.unwrap(),
            vec!["lake_t"]
        );
    }

    #[test]
    fn classify_lock_contention_is_transient() {
        for phrase in [
            "IO Error: Could not set lock on file \"poc.duckdb\": Resource temporarily unavailable",
            "database is locked",
            "Conflicting lock is held",
            "TransactionContext Error: Write-write conflict on tuple",
            // Measured on DuckDB 2.0 with ducklake 417a9117f5.
            "TransactionContext Error: Failed to commit: Failed to commit DuckLake \
             transaction.\nTransaction conflict - attempting to insert into table with \
             index \"1\"",
        ] {
            let err = AdapterError::msg(phrase.to_string());
            assert_eq!(
                classify_duckdb_failure(&err),
                FailureClass::Transient(TransientKind::ServerBusy),
                "phrase should classify transient: {phrase}"
            );
            assert!(classify_duckdb_failure(&err).is_retryable());
        }
    }

    #[test]
    fn classify_sql_and_logic_errors_are_permanent_never_retried() {
        for phrase in [
            "Catalog Error: Table with name orders does not exist!",
            "Binder Error: Referenced column \"missing\" not found",
            "Parser Error: syntax error at or near \"SELCT\"",
            "Conversion Error: Could not convert string 'x' to INT32",
            "Constraint Error: NOT NULL constraint failed",
            // Measured: one transaction writing the lake and the main file.
            "TransactionContext Error: Attempting to write to database \"dl\" in a \
             transaction that has already modified database \"main_db\"",
        ] {
            let err = AdapterError::msg(phrase.to_string());
            let class = classify_duckdb_failure(&err);
            assert_eq!(
                class,
                FailureClass::Permanent,
                "phrase should classify permanent: {phrase}"
            );
            // The dangerous direction — a permanent error must never retry.
            assert!(!class.is_retryable(), "must not retry: {phrase}");
        }
    }

    #[test]
    fn duckdb_classify_never_returns_unknown() {
        // In-process: an unrecognised error is deterministic ⇒ permanent, not
        // unknown, so it still fails closed to no-retry.
        let err = AdapterError::msg("some entirely novel duckdb message".to_string());
        assert_eq!(classify_duckdb_failure(&err), FailureClass::Permanent);
    }

    #[test]
    fn adapter_trait_method_delegates_to_classifier() {
        let adapter = DuckDbWarehouseAdapter::in_memory().unwrap();
        let transient = AdapterError::msg("Could not set lock on file".to_string());
        assert!(adapter.classify_failure(&transient).is_retryable());
        let permanent = AdapterError::msg("Catalog Error: no such table".to_string());
        assert!(!adapter.classify_failure(&permanent).is_retryable());
    }

    fn tref(catalog: &str, table: &str) -> TableRef {
        TableRef {
            catalog: catalog.into(),
            schema: "main".into(),
            table: table.into(),
        }
    }

    /// One batch over five tables in two file databases issues exactly one
    /// `CHECKPOINT` per database. The small tables still sit in the WAL
    /// before the batch, so non-zero whole-block counts prove the checkpoint
    /// ran before the counts. Each form of the name (catalogless, three-part,
    /// attached catalog) resolves, and the answer keeps the input order.
    #[tokio::test]
    async fn stored_tables_bytes_checkpoints_each_database_once() {
        let dir = tempfile::TempDir::new().unwrap();
        let main_path = dir.path().join("w.duckdb");
        let other_path = dir.path().join("other.duckdb");
        let adapter = DuckDbWarehouseAdapter::open(&main_path).unwrap();
        for sql in [
            "CREATE TABLE main.small AS SELECT range AS id FROM range(10)".to_string(),
            "CREATE TABLE main.big AS SELECT range AS id, range * 2.5 AS amount, \
             'name_' || (range % 1000) AS name FROM range(1000000)"
                .to_string(),
            "CREATE TABLE main.empty (id BIGINT)".to_string(),
            format!("ATTACH '{}' AS other", other_path.display()),
            "CREATE TABLE other.main.t AS SELECT range AS id FROM range(10)".to_string(),
        ] {
            adapter.execute_statement(&sql).await.unwrap();
        }
        let got = adapter
            .stored_tables_bytes(&[
                tref("", "small"),
                tref("w", "big"),
                tref("other", "t"),
                tref("", "empty"),
                tref("", "missing"),
            ])
            .await
            .unwrap();
        let block = 262_144;
        let bytes: Vec<Option<u64>> = got.iter().map(|s| s.map(|s| s.bytes)).collect();
        assert_eq!(bytes[0], Some(block), "10 rows occupy one block");
        let big = bytes[1].expect("a three-part name is measured");
        assert!(
            big > block && big.is_multiple_of(block),
            "a million rows: {big}"
        );
        assert_eq!(
            bytes[2],
            Some(block),
            "an attached file catalog is measured"
        );
        assert_eq!(bytes[3], None, "no data block is unknown, not 0");
        assert_eq!(bytes[4], None, "a failed read costs only that table");
        assert!(
            got.iter()
                .flatten()
                .all(|s| s.basis == StoredBytesBasis::AllocatedBlocks)
        );
        assert_eq!(checkpoints_issued_for_test(&main_path), 1);
        assert_eq!(checkpoints_issued_for_test(&other_path), 1);
    }

    /// An in-memory database has no file blocks: unknown, never zero, and
    /// nothing is checkpointed.
    #[tokio::test]
    async fn stored_tables_bytes_is_unknown_in_memory() {
        let adapter = DuckDbWarehouseAdapter::in_memory().unwrap();
        adapter
            .execute_statement("CREATE TABLE main.t AS SELECT range AS id FROM range(10)")
            .await
            .unwrap();
        let got = adapter.stored_tables_bytes(&[tref("", "t")]).await.unwrap();
        assert_eq!(got, vec![None]);
    }

    #[tokio::test]
    async fn test_adapter_execute_statement() {
        let adapter = DuckDbWarehouseAdapter::in_memory().unwrap();
        adapter
            .execute_statement("CREATE TABLE t (id INTEGER, name VARCHAR)")
            .await
            .unwrap();
        adapter
            .execute_statement("INSERT INTO t VALUES (1, 'Alice')")
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn delete_insert_rolls_back_when_the_insert_fails() {
        let adapter = DuckDbWarehouseAdapter::in_memory().unwrap();
        adapter
            .execute_statement(
                "CREATE TABLE tgt (region INT, amount INT NOT NULL);
                 INSERT INTO tgt VALUES (NULL, 10), (7, 10), (8, 10);
                 CREATE TABLE incoming (region INT, amount INT);
                 INSERT INTO incoming VALUES (NULL, NULL), (7, 20);",
            )
            .await
            .unwrap();
        let dialect = adapter.dialect();
        let target = "memory.main.tgt";
        let source = "SELECT region, amount FROM incoming";
        let statements = dialect.delete_insert_sql(target, &["region".into()], source);
        let target_rows = "SELECT region, amount FROM tgt ORDER BY region NULLS FIRST";
        let before = adapter.execute_query(target_rows).await.unwrap().rows;

        let error = adapter
            .execute_delete_insert(&statements, true)
            .await
            .unwrap_err();
        assert!(error.to_string().contains("NOT NULL"), "{error}");
        assert_eq!(
            adapter.execute_query(target_rows).await.unwrap().rows,
            before
        );

        adapter
            .execute_statement("UPDATE incoming SET amount = 20")
            .await
            .unwrap();
        let reports = adapter
            .execute_delete_insert(&statements, false)
            .await
            .unwrap();
        let counted_rows: Vec<_> = reports
            .iter()
            .filter_map(|report| report.0.rows_affected)
            .collect();
        assert_eq!(counted_rows, vec![2, 1, 1, 2]);
        let after = adapter.execute_query(target_rows).await.unwrap();
        assert_eq!(
            after.rows,
            vec![
                vec![serde_json::Value::Null, serde_json::json!("20")],
                vec![serde_json::json!("7"), serde_json::json!("20")],
                before[2].clone(),
            ]
        );
    }

    /// #2962: the marker moves on a same-count `UPDATE`, on a swap of
    /// values between rows, and on a column named like an alias. It stays
    /// put on no write and on a write that restores the rows.
    #[tokio::test]
    async fn skip_gate_change_marker_moves_on_a_same_count_write() {
        let adapter = DuckDbWarehouseAdapter::in_memory().unwrap();
        adapter
            .execute_statement(
                "CREATE SCHEMA raw; CREATE TABLE raw.o (r INTEGER, q VARCHAR); \
                 INSERT INTO raw.o VALUES (5, 'a'), (6, NULL)",
            )
            .await
            .unwrap();
        let table = TableRef {
            catalog: String::new(),
            schema: "raw".to_string(),
            table: "o".to_string(),
        };
        let marker = || async { adapter.skip_gate_change_marker(&table).await.unwrap() };

        let first = marker().await.expect("a table has a marker");
        assert!(first.starts_with("2:"), "{first}");
        assert_eq!(marker().await.as_deref(), Some(first.as_str()));

        adapter
            .execute_statement("UPDATE raw.o SET q = 'b' WHERE r = 5")
            .await
            .unwrap();
        let updated = marker().await.unwrap();
        assert_ne!(updated, first, "a same-count UPDATE moves the marker");

        // Swap `q` between the two rows: (5, 'b'), (6, NULL) becomes
        // (5, NULL), (6, 'b'), so each column keeps the same values.
        adapter
            .execute_statement(
                "UPDATE raw.o SET q = NULL WHERE r = 5; UPDATE raw.o SET q = 'b' WHERE r = 6",
            )
            .await
            .unwrap();
        let swapped = marker().await.unwrap();
        assert_ne!(swapped, updated, "a swap between rows moves the marker");

        adapter
            .execute_statement(
                "UPDATE raw.o SET q = 'a' WHERE r = 5; UPDATE raw.o SET q = NULL WHERE r = 6",
            )
            .await
            .unwrap();
        assert_eq!(
            marker().await.unwrap(),
            first,
            "the same rows, the same marker"
        );

        adapter
            .execute_statement("DELETE FROM raw.o")
            .await
            .unwrap();
        assert_eq!(marker().await.unwrap(), "0:0");
    }

    #[tokio::test]
    async fn skip_gate_change_marker_errors_on_a_missing_table() {
        let adapter = DuckDbWarehouseAdapter::in_memory().unwrap();
        let table = TableRef {
            catalog: String::new(),
            schema: "main".to_string(),
            table: "absent".to_string(),
        };
        assert!(adapter.skip_gate_change_marker(&table).await.is_err());
    }

    #[tokio::test]
    async fn test_adapter_execute_query() {
        let adapter = DuckDbWarehouseAdapter::in_memory().unwrap();
        adapter
            .execute_statement("CREATE TABLE t (id INTEGER, name VARCHAR)")
            .await
            .unwrap();
        adapter
            .execute_statement("INSERT INTO t VALUES (1, 'Alice')")
            .await
            .unwrap();

        let result = adapter.execute_query("SELECT * FROM t").await.unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.columns, vec!["id", "name"]);
    }

    #[tokio::test]
    async fn test_adapter_describe_table() {
        let adapter = DuckDbWarehouseAdapter::in_memory().unwrap();
        adapter
            .execute_statement(
                "CREATE TABLE main.t (id INTEGER NOT NULL, name VARCHAR, amount DECIMAL(10,2))",
            )
            .await
            .unwrap();

        let table = TableRef {
            catalog: String::new(),
            schema: "main".to_string(),
            table: "t".to_string(),
        };
        let cols = adapter.describe_table(&table).await.unwrap();
        assert_eq!(cols.len(), 3);
        assert_eq!(cols[0].name, "id");
        assert!(!cols[0].nullable);
        assert_eq!(cols[1].name, "name");
        assert!(cols[1].nullable);
    }

    #[tokio::test]
    async fn test_adapter_dialect() {
        let adapter = DuckDbWarehouseAdapter::in_memory().unwrap();
        let sql = adapter.dialect().create_table_as("t", "SELECT 1");
        assert!(sql.contains("CREATE OR REPLACE TABLE t"));
    }

    #[tokio::test]
    async fn describe_query_names_and_types_match_a_table_built_from_it() {
        let adapter = DuckDbWarehouseAdapter::in_memory().unwrap();
        for (i, sql) in [
            "SELECT 1 AS id, 'a' AS id, 2.50 AS ID, NULL AS n",
            "SELECT [1] AS l, {'a': NULL} AS s, 'x' COLLATE NOCASE AS c",
            r#"SELECT 1 AS "a "" b", 2 -- comment"#,
            "SELECT * FROM test_all_types()",
        ]
        .into_iter()
        .enumerate()
        {
            let described = adapter.describe_query(sql).await.expect(sql);
            adapter
                .execute_statement(&format!("CREATE TABLE built_{i} AS {sql}\n"))
                .await
                .expect(sql);
            let built = adapter
                .execute_query(&format!(
                    "SELECT column_name, data_type FROM information_schema.columns \
                     WHERE table_name = 'built_{i}' ORDER BY ordinal_position"
                ))
                .await
                .unwrap();
            let described: Vec<_> = described
                .iter()
                .map(|c| (c.name.as_str(), c.data_type.as_str()))
                .collect();
            let built: Vec<_> = built
                .rows
                .iter()
                .map(|r| (r[0].as_str().unwrap(), r[1].as_str().unwrap()))
                .collect();
            assert_eq!(described, built, "{sql}");
        }
        assert!(
            adapter
                .describe_query("SELECT nope FROM nowhere")
                .await
                .is_err()
        );
        // Text that is not one complete query is refused and never runs.
        for sql in [
            "SELECT 1); DROP TABLE built_0; SELECT (2",
            "SELECT 1; DROP TABLE built_0",
            "DROP TABLE built_0",
        ] {
            assert!(adapter.describe_query(sql).await.is_err(), "{sql}");
        }
        adapter
            .execute_query("SELECT count(*) FROM built_0")
            .await
            .expect("the table must survive");
    }

    /// Conformance test for the default `clone_table_for_branch` impl.
    ///
    /// DuckDB doesn't override the trait method, so this case proves the
    /// portable CTAS default actually clones rows from the source schema
    /// into the branch schema. Future native-clone adapters
    /// (Databricks SHALLOW CLONE, Snowflake CLONE, BigQuery COPY) will
    /// add their own per-adapter cases; the DuckDB path stays the
    /// canonical regression test for the default implementation.
    #[tokio::test]
    async fn clone_table_for_branch_default_path() {
        let adapter = DuckDbWarehouseAdapter::in_memory().unwrap();

        // Stand up a base schema with one row in it.
        adapter
            .execute_statement("CREATE SCHEMA IF NOT EXISTS demo")
            .await
            .unwrap();
        adapter
            .execute_statement("CREATE TABLE demo.orders AS SELECT 1 AS id, 'a' AS name")
            .await
            .unwrap();

        // Create the branch schema and clone the table into it.
        adapter
            .execute_statement("CREATE SCHEMA IF NOT EXISTS branch__pr1")
            .await
            .unwrap();

        let source = TableRef {
            catalog: String::new(),
            schema: "demo".into(),
            table: "orders".into(),
        };
        adapter
            .clone_table_for_branch(&source, "branch__pr1")
            .await
            .expect("default CTAS clone must succeed on DuckDB");

        // Verify the cloned table contains the original row.
        let result = adapter
            .execute_query("SELECT id FROM branch__pr1.orders")
            .await
            .unwrap();
        assert_eq!(result.rows.len(), 1, "cloned table should carry the row");

        // Validation guard: rejects identifiers that would otherwise enable
        // SQL injection through the branch / source / table names.
        assert!(
            adapter
                .clone_table_for_branch(&source, "branch; DROP TABLE demo.orders; --")
                .await
                .is_err(),
            "branch_schema must be validated as a SQL identifier"
        );
    }

    /// Live conformance test for the Arrow inter-adapter path.
    ///
    /// Marked `#[ignore]` because it links the bundled DuckDB C++ binary
    /// (already in the dev dependency graph, but the explicit gate keeps
    /// the default `cargo test` profile lean) and exercises the
    /// `query_arrow` → workspace-arrow-60 path end-to-end. Run with:
    ///
    /// ```bash
    /// cargo test -p rocky-duckdb -- --ignored fetch_arrow_batch
    /// ```
    #[ignore]
    #[tokio::test]
    async fn fetch_arrow_batch_returns_workspace_arrow_batch() {
        use arrow::array::{Int32Array, StringArray};
        use arrow::datatypes::DataType;

        let adapter = DuckDbWarehouseAdapter::in_memory().unwrap();
        let batch = adapter
            .fetch_arrow_batch("SELECT 1 AS n, 'foo' AS s")
            .await
            .expect("fetch_arrow_batch should succeed on rocky-duckdb");

        // Schema — 2 columns, named + typed as expected.
        let schema = batch.schema();
        assert_eq!(schema.fields().len(), 2, "expected 2 columns");
        assert_eq!(schema.field(0).name(), "n");
        assert_eq!(schema.field(0).data_type(), &DataType::Int32);
        assert_eq!(schema.field(1).name(), "s");
        assert_eq!(schema.field(1).data_type(), &DataType::Utf8);

        // Rows + values.
        assert_eq!(batch.num_rows(), 1);
        let n = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("column 0 must downcast to Int32Array");
        assert_eq!(n.value(0), 1);
        let s = batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("column 1 must downcast to StringArray");
        assert_eq!(s.value(0), "foo");
    }

    /// Codex review of #2142 (fresh-context, live on DuckDB 1.5.5): a target
    /// created with a quoted mixed-case identifier stores that exact case in
    /// `information_schema.tables.table_name`, but a Rocky model targets it
    /// by its configured (typically lowercase) name — `DESCRIBE`, which
    /// `describe_table` uses, resolves that case-insensitively, same as any
    /// unquoted DuckDB reference. A literal-case `object_kind` query would
    /// find no row for `"Orders_View"` when asked about `orders_view` —
    /// `Unknown` — silently skipping the #2037 reconciliation check.
    #[tokio::test]
    async fn object_kind_matches_case_insensitively() {
        let adapter = DuckDbWarehouseAdapter::in_memory().unwrap();
        for ddl in [
            "CREATE SCHEMA tgt",
            // Quoted so DuckDB preserves this exact mixed case in
            // information_schema, instead of folding it like an unquoted
            // identifier would.
            r#"CREATE VIEW tgt."Orders_View" AS SELECT 1 AS id"#,
        ] {
            adapter.execute_statement(ddl).await.unwrap();
        }

        let kind = adapter
            .object_kind(&TableRef {
                catalog: String::new(),
                schema: "TGT".into(),
                table: "orders_view".into(),
            })
            .await
            .unwrap();
        assert_eq!(
            kind,
            ObjectKind::View,
            "a mixed-case stored name must still resolve, matching DESCRIBE's own \
             case-insensitive lookup"
        );
    }

    /// Codex review of #2142: both prior tests used an empty `catalog`
    /// (two-part `schema.table`, resolved against `current_catalog()`).
    /// #2037's own repro names a three-part target (`vs.main.orders_view`)
    /// in an `ATTACH`ed catalog — the branch that filters on
    /// `table_catalog` explicitly. Exercise that branch directly, for both
    /// object kinds, so it is not the untested one.
    #[tokio::test]
    async fn object_kind_resolves_a_three_part_attached_catalog_target() {
        let adapter = DuckDbWarehouseAdapter::in_memory().unwrap();
        for ddl in [
            "ATTACH ':memory:' AS vs",
            "CREATE TABLE vs.main.orders AS SELECT 1 AS id",
            "CREATE VIEW vs.main.orders_view AS SELECT * FROM vs.main.orders",
        ] {
            adapter.execute_statement(ddl).await.unwrap();
        }

        let table_kind = adapter
            .object_kind(&TableRef {
                catalog: "vs".into(),
                schema: "main".into(),
                table: "orders".into(),
            })
            .await
            .unwrap();
        assert_eq!(table_kind, ObjectKind::Table);

        let view_kind = adapter
            .object_kind(&TableRef {
                catalog: "vs".into(),
                schema: "main".into(),
                table: "orders_view".into(),
            })
            .await
            .unwrap();
        assert_eq!(view_kind, ObjectKind::View);
    }

    /// The second safety layer of `rocky estimate`, tested on its own: even a
    /// statement that reaches this adapter cannot change the database.
    #[tokio::test]
    async fn the_read_only_adapter_refuses_a_write() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("r.duckdb");
        drop(crate::DuckDbConnector::open(&path).unwrap());
        let adapter =
            DuckDbWarehouseAdapter::open_read_only_with(&path, &Default::default()).unwrap();
        let refused = adapter.execute_statement("CREATE TABLE t (id INT)").await;
        assert!(refused.is_err(), "a read-only database accepted a write");
    }
}
