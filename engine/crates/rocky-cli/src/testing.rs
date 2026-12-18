//! Test-only warehouse doubles shared across `rocky-cli`'s unit tests.
//!
//! Compiled **only** under `cfg(test)` — `lib.rs` declares this module behind
//! that gate, and so does the `"recording"` arm in
//! [`crate::registry::AdapterRegistry::from_config`]. A released `rocky` binary
//! contains none of it, and `KNOWN_ADAPTER_TYPES` is untouched, so
//! `rocky validate`'s V017 and the "did you mean?" suggester still see exactly
//! the nine real adapter types.
//!
//! # Why this exists (#1609)
//!
//! `rocky run` refuses some configurations before it touches the warehouse.
//! Proving a refusal landed *early* used to mean reading control flow, then
//! checking one DuckDB observation — "does the target schema exist?". That
//! observation cannot distinguish "nothing was issued" from "the catalog step
//! ran and the schema step did not", because DuckDB's
//! [`SqlDialect::create_catalog_sql`] returns `None` and there is no catalog
//! statement to observe.
//!
//! [`RecordingWarehouseAdapter`] answers the question directly: it records
//! every call in order and executes nothing, and its dialect **does** emit a
//! `CREATE CATALOG` statement. A run that refuses before touching the
//! warehouse leaves an empty log; a run that does not leaves the catalog
//! statement first.
//!
//! ```text
//!   [adapter.rec] type = "recording"     ── registry (cfg(test) arm) ──┐
//!   path = "<unique key>"                                             ▼
//!   test ── recorder("<unique key>") ─────────────────────► Arc<CallLog>
//!                                        (same Arc, keyed by `path`)
//! ```
//!
//! The log is keyed by the adapter's `path`, so two tests running
//! concurrently in the same process never share one — give each test a unique
//! key (a temp-dir path is convenient and already unique).

use std::collections::HashMap;
use std::sync::{Arc, LazyLock, Mutex};

use chrono::{DateTime, Utc};
use rocky_core::traits::{
    AdapterError, AdapterResult, ExecutionStats, LiteralEscape, QueryResult, SqlDialect,
    WarehouseAdapter,
};
use rocky_ir::{ColumnInfo, ColumnSelection, MetadataColumn, TableRef};

/// One call the run made on the warehouse adapter, in the order it was made.
///
/// `ExecuteStatement` is the write surface: catalog creation, schema creation,
/// pre-drops, `CREATE TABLE AS`, `INSERT`, `MERGE`. Tag / workspace-binding /
/// grant emission on a real warehouse also lands here, because the governance
/// adapters build SQL and hand it to `execute_statement`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum AdapterCall {
    /// `execute_statement` / `execute_statement_with_stats` — the write surface.
    ExecuteStatement(String),
    /// `execute_query` — a read.
    ExecuteQuery(String),
    /// `describe_table` — a metadata read.
    DescribeTable(String),
    /// `list_tables` — a metadata read.
    ListTables { catalog: String, schema: String },
}

/// An ordered, shared record of what a run asked the warehouse to do.
#[derive(Debug, Default)]
pub(crate) struct CallLog(Mutex<Vec<AdapterCall>>);

impl CallLog {
    fn push(&self, call: AdapterCall) {
        self.0.lock().expect("call log mutex").push(call);
    }

    /// Every call, in order.
    pub(crate) fn calls(&self) -> Vec<AdapterCall> {
        self.0.lock().expect("call log mutex").clone()
    }

    /// Only the statements the run executed, in order — the write surface.
    pub(crate) fn statements(&self) -> Vec<String> {
        self.calls()
            .into_iter()
            .filter_map(|c| match c {
                AdapterCall::ExecuteStatement(sql) => Some(sql),
                _ => None,
            })
            .collect()
    }
}

/// Every recorder handed out so far, keyed by the adapter's configured `path`.
static RECORDERS: LazyLock<Mutex<HashMap<String, Arc<CallLog>>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

/// The shared [`CallLog`] for `key`, creating it if this is the first ask.
///
/// The registry calls this with the adapter's `path`; the test calls it with
/// the same string to read the log back. Keys must be unique per test — the
/// map is process-global and `cargo test` runs tests in parallel threads.
pub(crate) fn recorder(key: &str) -> Arc<CallLog> {
    let mut map = RECORDERS.lock().expect("recorder registry mutex");
    Arc::clone(map.entry(key.to_string()).or_default())
}

/// A warehouse adapter that records every call and executes nothing.
///
/// Deliberately **not** a decorator over a real adapter. A decorator has to
/// mirror whichever `SqlDialect` methods the wrapped adapter overrides, and a
/// method it forgets silently changes the SQL under test. This double owns its
/// own dialect, so what it emits is stated here and nowhere else.
///
/// Reads (`execute_query`, `describe_table`, `list_tables`) are recorded and
/// then refused. Refusing rather than answering keeps the double honest — it
/// holds no data — and the refusals are on paths the caller already handles:
/// `run`'s source-table listing falls back to the discovered table set, and the
/// transformation existence probe treats a non-retryable failure as "absent".
pub(crate) struct RecordingWarehouseAdapter {
    log: Arc<CallLog>,
    dialect: RecordingDialect,
}

impl RecordingWarehouseAdapter {
    /// Build an adapter recording into the log registered under `key`.
    pub(crate) fn new(key: &str) -> Self {
        Self {
            log: recorder(key),
            dialect: RecordingDialect,
        }
    }
}

#[async_trait::async_trait]
impl WarehouseAdapter for RecordingWarehouseAdapter {
    fn dialect(&self) -> &dyn SqlDialect {
        &self.dialect
    }

    async fn execute_statement(&self, sql: &str) -> AdapterResult<()> {
        self.log
            .push(AdapterCall::ExecuteStatement(sql.to_string()));
        Ok(())
    }

    async fn execute_statement_with_stats(&self, sql: &str) -> AdapterResult<ExecutionStats> {
        self.execute_statement(sql).await?;
        Ok(ExecutionStats::default())
    }

    async fn execute_query(&self, sql: &str) -> AdapterResult<QueryResult> {
        self.log.push(AdapterCall::ExecuteQuery(sql.to_string()));
        Err(AdapterError::msg(
            "the recording adapter holds no data and does not answer queries",
        ))
    }

    async fn describe_table(&self, table: &TableRef) -> AdapterResult<Vec<ColumnInfo>> {
        self.log.push(AdapterCall::DescribeTable(table.full_name()));
        Err(AdapterError::msg(
            "the recording adapter holds no tables to describe",
        ))
    }

    async fn list_tables(&self, catalog: &str, schema: &str) -> AdapterResult<Vec<String>> {
        self.log.push(AdapterCall::ListTables {
            catalog: catalog.to_string(),
            schema: schema.to_string(),
        });
        Err(AdapterError::msg(
            "the recording adapter holds no tables to list",
        ))
    }

    /// One statement at a time, so a recorded log is a total order rather than
    /// an interleaving.
    fn supports_concurrent_execution(&self) -> bool {
        false
    }
}

/// The dialect the recording adapter reports.
///
/// The one thing it does that DuckDB's dialect does not is answer
/// [`SqlDialect::create_catalog_sql`] with `Some`. That is the whole point: a
/// catalog-bearing warehouse issues a catalog statement *before* the schema
/// statement, so a guard that lands between the two is observable here and is
/// not observable on DuckDB.
pub(crate) struct RecordingDialect;

impl SqlDialect for RecordingDialect {
    fn watermark_hold_back(
        &self,
        timestamp_col: &str,
        held_max: &chrono::DateTime<chrono::Utc>,
        nulls: rocky_core::traits::NullTimestamps,
    ) -> AdapterResult<String> {
        rocky_sql::validation::validate_identifier(timestamp_col).map_err(AdapterError::new)?;
        let literal = format!("TIMESTAMP '{}'", held_max.format("%Y-%m-%d %H:%M:%S%.f"));
        Ok(rocky_core::traits::hold_back_predicate(
            timestamp_col,
            &literal,
            nulls,
        ))
    }

    fn literal_escape(&self) -> LiteralEscape {
        LiteralEscape::Standard
    }

    fn format_table_ref(&self, catalog: &str, schema: &str, table: &str) -> AdapterResult<String> {
        rocky_sql::validation::format_table_ref(catalog, schema, table).map_err(AdapterError::new)
    }

    fn create_table_as(&self, target: &str, select_sql: &str) -> String {
        format!("CREATE OR REPLACE TABLE {target} AS\n{select_sql}")
    }

    fn insert_into(&self, target: &str, select_sql: &str) -> String {
        format!("INSERT INTO {target}\n{select_sql}")
    }

    fn merge_into(
        &self,
        target: &str,
        source_sql: &str,
        _keys: &[Arc<str>],
        _update_cols: &ColumnSelection,
    ) -> AdapterResult<String> {
        Ok(format!("MERGE INTO {target} USING ({source_sql}) s"))
    }

    fn select_clause(
        &self,
        columns: &ColumnSelection,
        metadata: &[MetadataColumn],
    ) -> AdapterResult<String> {
        let mut sql = String::from("SELECT ");
        match columns {
            ColumnSelection::All => sql.push('*'),
            ColumnSelection::Explicit(cols) => {
                for col in cols.iter() {
                    rocky_sql::validation::validate_identifier(col).map_err(AdapterError::new)?;
                }
                sql.push_str(&cols.join(", "));
            }
        }
        // Same three guards every real dialect applies (#1594). A double that
        // skipped them would let a test pass on SQL no shipped adapter emits.
        for mc in metadata {
            rocky_sql::validation::validate_identifier(mc.name()).map_err(AdapterError::new)?;
            rocky_core::sql_gen::validate_sql_type(mc.data_type()).map_err(AdapterError::new)?;
            rocky_sql::validation::reject_statement_terminator(
                "metadata_columns[].value",
                mc.value(),
            )
            .map_err(AdapterError::new)?;
            sql.push_str(&format!(
                ", CAST({} AS {}) AS {}",
                mc.value(),
                mc.data_type(),
                mc.name()
            ));
        }
        Ok(sql)
    }

    fn watermark_where(
        &self,
        timestamp_col: &str,
        last_watermark: Option<&DateTime<Utc>>,
    ) -> AdapterResult<String> {
        let literal = last_watermark
            .map(|t| t.format("%Y-%m-%d %H:%M:%S%.f").to_string())
            .unwrap_or_else(|| "1970-01-01 00:00:00".to_string());
        Ok(format!("WHERE {timestamp_col} > TIMESTAMP '{literal}'"))
    }

    fn describe_table_sql(&self, table_ref: &str) -> String {
        format!("DESCRIBE {table_ref}")
    }

    fn drop_table_sql(&self, table_ref: &str) -> String {
        format!("DROP TABLE IF EXISTS {table_ref}")
    }

    /// `Some`, unlike DuckDB — see the type's doc comment.
    fn create_catalog_sql(&self, name: &str) -> Option<AdapterResult<String>> {
        Some(
            rocky_sql::validation::validate_identifier(name)
                .map_err(AdapterError::new)
                .map(|_| format!("CREATE CATALOG IF NOT EXISTS \"{name}\"")),
        )
    }

    fn create_schema_sql(&self, catalog: &str, schema: &str) -> Option<AdapterResult<String>> {
        Some(
            rocky_sql::validation::validate_identifier(catalog)
                .and_then(|_| rocky_sql::validation::validate_identifier(schema))
                .map_err(AdapterError::new)
                .map(|_| format!("CREATE SCHEMA IF NOT EXISTS \"{catalog}\".\"{schema}\"")),
        )
    }

    fn tablesample_clause(&self, percent: u32) -> Option<String> {
        Some(format!("TABLESAMPLE ({percent} PERCENT)"))
    }

    fn insert_overwrite_partition(
        &self,
        target: &str,
        partition_filter: &str,
        select_sql: &str,
    ) -> AdapterResult<Vec<String>> {
        Ok(vec![format!(
            "INSERT INTO {target} REPLACE WHERE {partition_filter}\n{select_sql}"
        )])
    }
}

/// Serialises every test in this crate that mutates `DAGSTER_PIPES_CONTEXT`
/// / `DAGSTER_PIPES_MESSAGES` and every Pipes-detecting entry point. The
/// `pipes` and `run_audit` tests set them, and
/// `cargo test` runs a crate's tests in parallel threads within ONE process
/// by default, so env vars are shared, process-global state across all of
/// them. Earlier file-local locks did not protect callers in other test
/// modules. `PipesEmitter::requested_channel` and audit detection now take
/// this lock on reads too; a test already holding it can re-enter on the
/// same thread while setting its fixture.
///
/// A panic in one env-mutating test (deliberate, in a mutation-check)
/// poisons this lock for every test after it in the same run; the lock
/// exists to serialise access to shared env vars, not to propagate one
/// test's panic into unrelated ones, so every acquisition recovers the
/// guard instead of unwrapping it.
pub(crate) static PIPES_ENV_LOCK: Mutex<()> = Mutex::new(());

thread_local! {
    static HOLDS_PIPES_ENV_LOCK: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

pub(crate) struct PipesEnvGuard(Option<std::sync::MutexGuard<'static, ()>>);

impl Drop for PipesEnvGuard {
    fn drop(&mut self) {
        if self.0.is_some() {
            HOLDS_PIPES_ENV_LOCK.with(|held| held.set(false));
        }
    }
}

pub(crate) fn lock_pipes_env() -> PipesEnvGuard {
    if HOLDS_PIPES_ENV_LOCK.with(std::cell::Cell::get) {
        return PipesEnvGuard(None);
    }
    let guard = PIPES_ENV_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    HOLDS_PIPES_ENV_LOCK.with(|held| held.set(true));
    PipesEnvGuard(Some(guard))
}

/// A warehouse adapter that wraps a real in-memory DuckDB adapter but fails
/// the selected warehouse call with a typed
/// Databricks `ConnectorError`, wrapped in
/// `rocky_core::traits::AdapterError` — the same wrapper every
/// `WarehouseAdapter` method actually returns in production (#2064).
///
/// Exists so a test can drive `rocky run`'s real `run()` entry point through
/// a transformation model's runtime failure and assert the classified
/// `failure_kind` / `cooldown_seconds` `run()` records (#2143), without a
/// live Databricks credential. Content-addressed tests can instead fail the
/// model query or post-commit MSCK. Unselected calls delegate to DuckDB,
/// except the one source query the content-addressed fixture answers here.
#[cfg(feature = "duckdb")]
pub(crate) struct FailingWriteWarehouseAdapter {
    inner: rocky_duckdb::adapter::DuckDbWarehouseAdapter,
    failure: FailingWriteKind,
}

#[cfg(feature = "duckdb")]
pub(crate) enum FailingWriteKind {
    Auth,
    RateLimit,
    CircuitBreaker,
    ContentQueryRateLimit,
    ContentQueryCircuitBreaker,
    ContentMsckRateLimit,
    ContentMsckCircuitBreaker,
    /// Fails nothing. Answers the content-addressed fixture query and
    /// accepts the post-commit MSCK, so a content-addressed run succeeds.
    ContentOk,
    /// Fails nothing. `observed_table_version` answers `Some(42)`, as a
    /// Delta table on Databricks would (RV1-P1b).
    ObserveVersion,
    /// Fails nothing but `observed_table_version`, which errors. The run
    /// must still succeed and record `observe_failed` (RV1-P1b).
    ObserveFail,
    /// Touches no database: every statement and query succeeds (queries
    /// return no rows), `describe_table` answers `(id INTEGER, updated_at
    /// TIMESTAMP)` and `observed_table_version` answers `Some(42)`. Drives a
    /// `snapshot` pipeline, whose SCD2 SQL DuckDB rejects, through `run()`.
    AcceptAll,
    /// Fails nothing but `stored_tables_bytes`, which errors. The run must
    /// still succeed and record unknown stored bytes.
    StoredBytesFail,
}

#[cfg(feature = "duckdb")]
impl FailingWriteWarehouseAdapter {
    pub(crate) fn new(
        inner: rocky_duckdb::adapter::DuckDbWarehouseAdapter,
        failure: FailingWriteKind,
    ) -> Self {
        Self { inner, failure }
    }

    fn injected_error(&self) -> AdapterError {
        use rocky_databricks::connector::ConnectorError;
        let error = match self.failure {
            FailingWriteKind::Auth => ConnectorError::ApiError {
                status: 401,
                body: "injected auth failure".to_string(),
            },
            FailingWriteKind::RateLimit
            | FailingWriteKind::ContentQueryRateLimit
            | FailingWriteKind::ContentMsckRateLimit => ConnectorError::ApiError {
                status: 429,
                body: "injected rate limit".to_string(),
            },
            FailingWriteKind::CircuitBreaker
            | FailingWriteKind::ContentQueryCircuitBreaker
            | FailingWriteKind::ContentMsckCircuitBreaker => ConnectorError::CircuitBreakerOpen {
                consecutive_failures: 5,
                cooldown_seconds: Some(180),
            },
            FailingWriteKind::ContentOk
            | FailingWriteKind::ObserveVersion
            | FailingWriteKind::ObserveFail
            | FailingWriteKind::AcceptAll => ConnectorError::StatementFailed {
                id: "injected".to_string(),
                message: "injected DESCRIBE HISTORY failure".to_string(),
            },
            FailingWriteKind::StoredBytesFail => ConnectorError::StatementFailed {
                id: "injected".to_string(),
                message: "injected stored-bytes failure".to_string(),
            },
        };
        AdapterError::new(error)
    }
}

#[cfg(feature = "duckdb")]
#[async_trait::async_trait]
impl WarehouseAdapter for FailingWriteWarehouseAdapter {
    fn dialect(&self) -> &dyn SqlDialect {
        self.inner.dialect()
    }

    async fn execute_statement(&self, sql: &str) -> AdapterResult<()> {
        if matches!(self.failure, FailingWriteKind::AcceptAll) {
            return Ok(());
        }
        if matches!(
            self.failure,
            FailingWriteKind::ContentOk
                | FailingWriteKind::ObserveVersion
                | FailingWriteKind::ObserveFail
                | FailingWriteKind::StoredBytesFail
        ) {
            if sql.starts_with("MSCK REPAIR TABLE ") {
                return Ok(());
            }
            return self.inner.execute_statement(sql).await;
        }
        if matches!(
            self.failure,
            FailingWriteKind::ContentQueryRateLimit | FailingWriteKind::ContentQueryCircuitBreaker
        ) {
            return self.inner.execute_statement(sql).await;
        }
        if matches!(
            self.failure,
            FailingWriteKind::ContentMsckRateLimit | FailingWriteKind::ContentMsckCircuitBreaker
        ) && !sql.starts_with("MSCK REPAIR TABLE ")
        {
            return self.inner.execute_statement(sql).await;
        }
        Err(self.injected_error())
    }

    async fn execute_query(&self, sql: &str) -> AdapterResult<QueryResult> {
        if matches!(self.failure, FailingWriteKind::AcceptAll) {
            return Ok(QueryResult {
                columns: vec![],
                rows: vec![],
            });
        }
        if matches!(
            self.failure,
            FailingWriteKind::ContentQueryRateLimit | FailingWriteKind::ContentQueryCircuitBreaker
        ) && sql.contains("content_addressed_failure_probe")
        {
            return Err(self.injected_error());
        }
        if sql.contains("FROM raw.events") {
            return Ok(QueryResult {
                columns: vec!["content_addressed_failure_probe".to_string()],
                rows: vec![vec![serde_json::json!(1)]],
            });
        }
        self.inner.execute_query(sql).await
    }

    async fn describe_table(&self, table: &TableRef) -> AdapterResult<Vec<ColumnInfo>> {
        if matches!(self.failure, FailingWriteKind::AcceptAll) {
            return Ok(vec![
                ColumnInfo {
                    name: "id".to_string(),
                    data_type: "INTEGER".to_string(),
                    nullable: false,
                },
                ColumnInfo {
                    name: "updated_at".to_string(),
                    data_type: "TIMESTAMP".to_string(),
                    nullable: false,
                },
            ]);
        }
        self.inner.describe_table(table).await
    }

    fn classify_failure(&self, err: &AdapterError) -> rocky_core::failure_class::FailureClass {
        self.inner.classify_failure(err)
    }

    async fn observed_table_version(&self, table: &TableRef) -> AdapterResult<Option<u64>> {
        match self.failure {
            FailingWriteKind::ObserveVersion | FailingWriteKind::AcceptAll => Ok(Some(42)),
            FailingWriteKind::ObserveFail => Err(self.injected_error()),
            _ => self.inner.observed_table_version(table).await,
        }
    }

    async fn stored_tables_bytes(
        &self,
        tables: &[TableRef],
    ) -> AdapterResult<Vec<Option<rocky_core::state::StoredBytes>>> {
        match self.failure {
            FailingWriteKind::StoredBytesFail => Err(self.injected_error()),
            _ => self.inner.stored_tables_bytes(tables).await,
        }
    }
}

/// A Databricks-dialect warehouse for the #2234 view-governance guard.
/// It answers the governance probe with canned rows (or a failure) and
/// records every query and statement in order.
pub(crate) struct GovernedViewWarehouse {
    dialect: rocky_databricks::dialect::DatabricksSqlDialect,
    probe: Result<Vec<Vec<serde_json::Value>>, String>,
    log: std::sync::Mutex<Vec<String>>,
}

impl GovernedViewWarehouse {
    pub(crate) fn new(probe: Result<Vec<Vec<serde_json::Value>>, String>) -> Self {
        Self {
            dialect: rocky_databricks::dialect::DatabricksSqlDialect,
            probe,
            log: std::sync::Mutex::new(Vec::new()),
        }
    }

    pub(crate) fn log(&self) -> Vec<String> {
        self.log.lock().unwrap().clone()
    }
}

#[async_trait::async_trait]
impl rocky_core::traits::WarehouseAdapter for GovernedViewWarehouse {
    fn dialect(&self) -> &dyn rocky_core::traits::SqlDialect {
        &self.dialect
    }

    async fn execute_statement(&self, sql: &str) -> rocky_core::traits::AdapterResult<()> {
        self.log.lock().unwrap().push(format!("statement: {sql}"));
        Ok(())
    }

    async fn execute_query(
        &self,
        sql: &str,
    ) -> rocky_core::traits::AdapterResult<rocky_core::traits::QueryResult> {
        if !sql.contains("information_schema.table_tags") {
            return Err(rocky_core::traits::AdapterError::msg("unexpected query"));
        }
        self.log.lock().unwrap().push("probe".to_string());
        match &self.probe {
            Ok(rows) => Ok(rocky_core::traits::QueryResult {
                columns: vec![],
                rows: rows.clone(),
            }),
            Err(msg) => Err(rocky_core::traits::AdapterError::msg(msg.clone())),
        }
    }

    async fn describe_table(
        &self,
        _table: &rocky_ir::TableRef,
    ) -> rocky_core::traits::AdapterResult<Vec<rocky_ir::ColumnInfo>> {
        Err(rocky_core::traits::AdapterError::msg("no describe"))
    }
}

// ---------------------------------------------------------------------------
// Scripted source with sync state (`[...discovery.sync] wait = true`)
// ---------------------------------------------------------------------------

/// A discovery adapter that reports one connector (`raw__acme`, table
/// `orders`) and answers each sync-state poll from a script. The last answer
/// repeats. Registered by the `"test-sync-source"` arm in the registry, keyed
/// by the adapter's `path`.
pub(crate) struct ScriptedSyncSource {
    polls: Mutex<std::collections::VecDeque<Vec<rocky_core::source_sync::SourceSyncState>>>,
    calls: std::sync::atomic::AtomicU32,
    /// Polls after this many calls fail. `u32::MAX` means never.
    fail_after: std::sync::atomic::AtomicU32,
    /// Connector ids a sync request was made for, in order.
    triggers: Mutex<Vec<String>>,
    /// When set, every sync request is refused like an HTTP 403.
    forbid_triggers: std::sync::atomic::AtomicBool,
}

impl ScriptedSyncSource {
    /// Replace the script. The next poll gets the first entry.
    pub(crate) fn script(&self, polls: Vec<Vec<rocky_core::source_sync::SourceSyncState>>) {
        *self.polls.lock().expect("sync script mutex") = polls.into();
        self.calls.store(0, std::sync::atomic::Ordering::SeqCst);
        self.fail_after
            .store(u32::MAX, std::sync::atomic::Ordering::SeqCst);
        self.triggers
            .lock()
            .expect("sync trigger log mutex")
            .clear();
        self.forbid_triggers
            .store(false, std::sync::atomic::Ordering::SeqCst);
    }

    /// Connector ids a sync request was made for since the last
    /// [`Self::script`].
    pub(crate) fn triggered(&self) -> Vec<String> {
        self.triggers
            .lock()
            .expect("sync trigger log mutex")
            .clone()
    }

    /// Refuse every sync request like an HTTP 403. Call after
    /// [`Self::script`], which resets it.
    pub(crate) fn forbid_triggers(&self) {
        self.forbid_triggers
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }

    /// Make every poll after the first `n` fail with `boom`. Call after
    /// [`Self::script`], which resets it.
    pub(crate) fn fail_after(&self, n: u32) {
        self.fail_after
            .store(n, std::sync::atomic::Ordering::SeqCst);
    }

    /// How many sync-state polls the run made.
    pub(crate) fn polls(&self) -> u32 {
        self.calls.load(std::sync::atomic::Ordering::SeqCst)
    }
}

static SYNC_SOURCES: LazyLock<Mutex<HashMap<String, Arc<ScriptedSyncSource>>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

/// The shared [`ScriptedSyncSource`] for `key`, creating it on first ask.
pub(crate) fn sync_source(key: &str) -> Arc<ScriptedSyncSource> {
    let mut map = SYNC_SOURCES.lock().expect("sync source registry mutex");
    Arc::clone(map.entry(key.to_string()).or_insert_with(|| {
        Arc::new(ScriptedSyncSource {
            polls: Mutex::new(Default::default()),
            calls: std::sync::atomic::AtomicU32::new(0),
            fail_after: std::sync::atomic::AtomicU32::new(u32::MAX),
            triggers: Mutex::new(Vec::new()),
            forbid_triggers: std::sync::atomic::AtomicBool::new(false),
        })
    }))
}

#[async_trait::async_trait]
impl rocky_core::traits::DiscoveryAdapter for ScriptedSyncSource {
    async fn discover(
        &self,
        _schema_prefix: &str,
    ) -> AdapterResult<rocky_core::source::DiscoveryResult> {
        Ok(rocky_core::source::DiscoveryResult::ok(vec![
            rocky_core::source::DiscoveredConnector {
                id: "c1".into(),
                schema: "raw__acme".into(),
                source_type: "shopify".into(),
                last_sync_at: None,
                tables: vec![rocky_core::source::DiscoveredTable {
                    name: "orders".into(),
                    row_count: None,
                }],
                metadata: Default::default(),
                external_object_ids: Vec::new(),
            },
        ]))
    }

    async fn trigger_source_sync(
        &self,
        connector_id: &str,
    ) -> Result<
        Option<chrono::DateTime<chrono::Utc>>,
        rocky_core::source_sync::SourceSyncTriggerError,
    > {
        self.triggers
            .lock()
            .expect("sync trigger log mutex")
            .push(connector_id.to_string());
        if self
            .forbid_triggers
            .load(std::sync::atomic::Ordering::SeqCst)
        {
            return Err(rocky_core::source_sync::SourceSyncTriggerError::Forbidden(
                "this key cannot start syncs; use a key with a role that can run syncs, or set trigger = false"
                    .into(),
            ));
        }
        Ok(None)
    }

    async fn source_sync_states(
        &self,
        _schema_prefix: &str,
        _include: &(dyn for<'s> Fn(&'s rocky_core::source_sync::SourceSyncState) -> bool + Sync),
    ) -> AdapterResult<Option<Vec<rocky_core::source_sync::SourceSyncState>>> {
        let n = self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        if n >= self.fail_after.load(std::sync::atomic::Ordering::SeqCst) {
            return Err(AdapterError::msg("boom"));
        }
        let mut polls = self.polls.lock().expect("sync script mutex");
        if polls.len() > 1 {
            Ok(polls.pop_front())
        } else {
            Ok(polls.front().cloned())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The double records in order, and separates the write surface from reads.
    #[tokio::test]
    async fn the_recorder_keeps_calls_in_order_and_separates_writes_from_reads() {
        let log = recorder("testing::order-probe");
        let adapter = RecordingWarehouseAdapter::new("testing::order-probe");

        adapter.execute_statement("CREATE CATALOG c").await.unwrap();
        let _ = adapter.execute_query("SELECT 1").await;
        adapter.execute_statement("CREATE SCHEMA s").await.unwrap();

        assert_eq!(
            log.calls(),
            vec![
                AdapterCall::ExecuteStatement("CREATE CATALOG c".into()),
                AdapterCall::ExecuteQuery("SELECT 1".into()),
                AdapterCall::ExecuteStatement("CREATE SCHEMA s".into()),
            ]
        );
        assert_eq!(
            log.statements(),
            vec!["CREATE CATALOG c", "CREATE SCHEMA s"]
        );
    }

    /// The property the #1594 test leans on: this dialect answers
    /// `create_catalog_sql`, so a catalog statement exists to be counted.
    #[test]
    fn the_recording_dialect_emits_a_catalog_statement() {
        let recording = RecordingDialect.create_catalog_sql("fixture");
        assert!(
            recording.is_some_and(|r| r.is_ok_and(|sql| sql.contains("CREATE CATALOG"))),
            "the recording dialect must emit a catalog statement"
        );
    }

    /// The grounding for the sentence above: DuckDB emits none, which is why a
    /// DuckDB-only observation cannot tell "no statement was issued" from "the
    /// catalog statement was issued and the schema statement was not".
    #[cfg(feature = "duckdb")]
    #[test]
    fn duckdb_emits_no_catalog_statement_which_is_why_this_double_exists() {
        use rocky_core::traits::SqlDialect as _;
        assert!(
            rocky_duckdb::dialect::DuckDbSqlDialect::plain()
                .create_catalog_sql("fixture")
                .is_none(),
            "DuckDB gained a catalog statement — the justification for this \
             double's own dialect needs rewriting, not deleting"
        );
    }
}

/// How a [`CancellableWarehouseAdapter`] answers a cancel request.
#[derive(Clone, Copy)]
pub(crate) enum CancelAnswer {
    Accept,
    Fail,
    Hang,
}

/// Lists what its [`InFlightStatements`] holds and records each cancel.
pub(crate) struct CancellableWarehouseAdapter {
    inner: RecordingWarehouseAdapter,
    pub(crate) in_flight: rocky_core::statement_cancel::InFlightStatements,
    answer: CancelAnswer,
    pub(crate) cancelled: Mutex<Vec<rocky_core::statement_cancel::StatementHandle>>,
    /// When set, `execute_query` lists a `query` statement and never answers.
    hang_queries: bool,
}

impl CancellableWarehouseAdapter {
    pub(crate) fn new(answer: CancelAnswer) -> Self {
        Self {
            inner: RecordingWarehouseAdapter::new(&format!(
                "statement-cancel-{}",
                uuid::Uuid::new_v4()
            )),
            in_flight: rocky_core::statement_cancel::InFlightStatements::new(),
            answer,
            cancelled: Mutex::new(Vec::new()),
            hang_queries: false,
        }
    }

    /// Like [`Self::new`], but `execute_query` lists a `query` statement
    /// and waits forever, as a long query does.
    pub(crate) fn with_hanging_queries(answer: CancelAnswer) -> Self {
        Self {
            hang_queries: true,
            ..Self::new(answer)
        }
    }
}

#[async_trait::async_trait]
impl WarehouseAdapter for CancellableWarehouseAdapter {
    fn dialect(&self) -> &dyn SqlDialect {
        self.inner.dialect()
    }
    async fn execute_statement(&self, sql: &str) -> AdapterResult<()> {
        self.inner.execute_statement(sql).await
    }
    async fn execute_query(&self, sql: &str) -> AdapterResult<QueryResult> {
        if self.hang_queries {
            let _guard = self
                .in_flight
                .register(rocky_core::statement_cancel::StatementHandle::new("query"));
            return std::future::pending().await;
        }
        self.inner.execute_query(sql).await
    }
    async fn describe_table(&self, table: &TableRef) -> AdapterResult<Vec<ColumnInfo>> {
        self.inner.describe_table(table).await
    }
    fn in_flight_statements(&self) -> Vec<rocky_core::statement_cancel::StatementHandle> {
        self.in_flight.snapshot()
    }
    async fn cancel_statement(
        &self,
        handle: &rocky_core::statement_cancel::StatementHandle,
    ) -> AdapterResult<rocky_core::statement_cancel::CancelOutcome> {
        use rocky_core::statement_cancel::CancelOutcome;
        self.cancelled.lock().unwrap().push(handle.clone());
        match self.answer {
            CancelAnswer::Accept => Ok(CancelOutcome::Requested),
            CancelAnswer::Fail => Err(AdapterError::msg("cancel refused")),
            CancelAnswer::Hang => std::future::pending().await,
        }
    }
}

/// Serialises the tests that run a forced exit, or hold a statement the
/// process-wide tracker lists. A forced exit cancels every tracked adapter's
/// statements, so under `cargo test` (one process) two such tests would
/// cancel each other's; `cargo nextest` gives each its own process.
pub(crate) static FORCED_EXIT_TESTS: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
