//! Databricks warehouse adapter implementing [`WarehouseAdapter`] and [`BatchCheckAdapter`].

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, Utc};

use rocky_catalog_core::{
    CatalogClient, CatalogError, TableRef as CatalogTableRef, TableSchema as CatalogTableSchema,
};
use rocky_core::statement_cancel::{CancelOutcome, StatementHandle};
use rocky_core::traits::{
    AdapterError, AdapterResult, BatchCheckAdapter, BatchReading, ChunkChecksum, ExecutionStats,
    Freshness, FreshnessResult, ObjectKind, PkRange, QueryResult, RowCountResult, SqlDialect,
    WarehouseAdapter,
};
use rocky_ir::{ColumnInfo, TableRef};
use tracing::{debug, warn};

use crate::batch::{self, BatchTableRef};
use crate::connector::DatabricksConnector;
use crate::dialect::DatabricksSqlDialect;
use crate::unity_catalog_client::UnityCatalogClient;

/// Databricks warehouse adapter wrapping [`DatabricksConnector`] behind the
/// [`WarehouseAdapter`] trait.
///
/// An optional [`UnityCatalogClient`] can be wired in via
/// [`DatabricksWarehouseAdapter::with_catalog_client`]. The registry wires
/// one in for every Databricks adapter. It adds one thing to
/// [`WarehouseAdapter::describe_table`]: the NOT NULL flag of a managed
/// Delta table's columns, which `DESCRIBE TABLE` does not report. Column
/// names, types and order always come from `DESCRIBE TABLE`, so two tables
/// described in the same run never use different type spellings (#2912).
pub struct DatabricksWarehouseAdapter {
    connector: DatabricksConnector,
    dialect: DatabricksSqlDialect,
    catalog_client: Option<UnityCatalogClient>,
    /// How long one Unity REST nullability read may take before the
    /// describe keeps the SQL answer.
    catalog_read_timeout: Duration,
    /// Set after a REST timeout, transport error (`429`, `5xx`, connect) or
    /// `401`: later describes on this adapter skip REST, so a slow or
    /// refusing Unity endpoint costs one call, not one per table. The flag
    /// lives as long as the adapter, which today is one command run (each
    /// command builds its own `AdapterRegistry`); a long-lived registry
    /// would keep REST off until it is rebuilt.
    catalog_reads_disabled: AtomicBool,
    /// Set after the first REST failure has been logged at `warn`.
    catalog_failure_warned: AtomicBool,
    /// Set once the warehouse's session zone has been read as UTC.
    watermark_zone_utc: tokio::sync::OnceCell<()>,
}

impl DatabricksWarehouseAdapter {
    pub fn new(connector: DatabricksConnector) -> Self {
        Self {
            connector,
            dialect: DatabricksSqlDialect,
            catalog_client: None,
            catalog_read_timeout: DEFAULT_CATALOG_READ_TIMEOUT,
            catalog_reads_disabled: AtomicBool::new(false),
            catalog_failure_warned: AtomicBool::new(false),
            watermark_zone_utc: tokio::sync::OnceCell::new(),
        }
    }

    /// Attach a [`UnityCatalogClient`] for REST-backed nullability reads.
    ///
    /// When set, [`WarehouseAdapter::describe_table`] first describes the
    /// table with `DESCRIBE TABLE`, then reads the table from Unity REST and
    /// marks a column NOT NULL where Unity reports it NOT NULL (managed Delta
    /// tables only, see `schema_from_table_info`). Any REST failure keeps the
    /// SQL answer unchanged. A SQL failure is returned as before, and REST is
    /// not called. [`WarehouseAdapter::list_tables`] does not use REST.
    #[must_use]
    pub fn with_catalog_client(mut self, client: UnityCatalogClient) -> Self {
        self.catalog_client = Some(client);
        self
    }

    /// Set how long one Unity REST nullability read may take (default
    /// 15 seconds). After a timeout, REST is skipped for the rest of the run.
    #[must_use]
    pub fn with_catalog_read_timeout(mut self, timeout: Duration) -> Self {
        self.catalog_read_timeout = timeout;
        self
    }

    /// Access the underlying connector (for adapter-specific operations).
    pub fn connector(&self) -> &DatabricksConnector {
        &self.connector
    }

    /// Access the optionally-wired Unity REST catalog client.
    pub fn catalog_client(&self) -> Option<&UnityCatalogClient> {
        self.catalog_client.as_ref()
    }
}

/// Project a warehouse-side three-part [`rocky_ir::TableRef`] onto the
/// catalog-agnostic [`rocky_catalog_core::TableRef`] shape.
///
/// Unity is rigidly `catalog.schema.table`, so the IR's three fields map
/// straight onto `catalog = Some(_)`, `namespace = [schema]`, `name = table`.
/// Adapters that target multi-level Iceberg namespaces would project
/// differently; this helper is Databricks-specific.
fn ir_to_catalog_ref(table: &TableRef) -> CatalogTableRef {
    CatalogTableRef {
        catalog: Some(table.catalog.clone()),
        namespace: vec![table.schema.clone()],
        name: table.table.clone(),
    }
}

/// Default bound on one Unity REST nullability read. The read is optional,
/// so a slow endpoint must not hold a describe for the client's 120 seconds.
const DEFAULT_CATALOG_READ_TIMEOUT: Duration = Duration::from_secs(15);

/// Mark a `DESCRIBE TABLE` column NOT NULL where Unity REST reports it NOT
/// NULL. Names, types and order stay as SQL reported them. Names match
/// ignoring ASCII case, as Databricks column names do. A column Unity does
/// not list, or reports nullable, keeps the SQL answer (nullable).
fn overlay_rest_nullability(
    mut sql_cols: Vec<ColumnInfo>,
    rest: &CatalogTableSchema,
) -> Vec<ColumnInfo> {
    for col in &mut sql_cols {
        if rest
            .columns
            .iter()
            .any(|r| !r.nullable && r.name.eq_ignore_ascii_case(&col.name))
        {
            col.nullable = false;
        }
    }
    sql_cols
}

fn promotion_queries(
    dialect: &dyn SqlDialect,
    table: &TableRef,
) -> AdapterResult<(String, String)> {
    let catalog = dialect.quote_identifier(&table.catalog.replace('`', "``"));
    let schema = rocky_core::sql_gen::string_literal(dialect, &table.schema);
    let name = rocky_core::sql_gen::string_literal(dialect, &table.table);
    Ok((
        format!(
            "SELECT schema_name FROM {catalog}.information_schema.schemata WHERE lower(schema_name) = lower({schema})"
        ),
        format!(
            "SELECT table_type FROM {catalog}.information_schema.tables WHERE lower(table_schema) = lower({schema}) AND lower(table_name) = lower({name})"
        ),
    ))
}

fn promotion_kind(result: &QueryResult) -> AdapterResult<Option<ObjectKind>> {
    match result.rows.as_slice() {
        [] => Ok(None),
        [row] => match row.first().and_then(|v| v.as_str()) {
            Some(
                "MANAGED"
                | "EXTERNAL"
                | "STREAMING_TABLE"
                | "FOREIGN"
                | "MANAGED_SHALLOW_CLONE"
                | "EXTERNAL_SHALLOW_CLONE",
            ) => Ok(Some(ObjectKind::Table)),
            Some("VIEW" | "MATERIALIZED_VIEW") => Ok(Some(ObjectKind::View)),
            Some(other) => Err(AdapterError::msg(format!(
                "unknown promotion destination kind: {other}"
            ))),
            None => Err(AdapterError::msg(
                "promotion destination kind is missing or malformed",
            )),
        },
        _ => Err(AdapterError::msg(
            "promotion destination kind returned multiple rows",
        )),
    }
}

/// The cap on the after-write version read. It is a single attempt; a slow
/// answer becomes `observe_failed`, never a delay to the run.
const OBSERVE_VERSION_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

/// `DESCRIBE HISTORY <table> LIMIT 1`, with the table name formatted by the
/// dialect, which validates every part. An invalid identifier is an error,
/// never SQL.
fn describe_history_sql(dialect: &dyn SqlDialect, table: &TableRef) -> AdapterResult<String> {
    let target = dialect.format_table_ref(&table.catalog, &table.schema, &table.table)?;
    Ok(format!("DESCRIBE HISTORY {target} LIMIT 1"))
}

/// The `version` of the newest row of a `DESCRIBE HISTORY` result.
///
/// The Statement Execution API returns cells as JSON strings (`"7"`); a
/// number is accepted too. `DESCRIBE HISTORY` lists the newest commit first,
/// so with `LIMIT 1` the answer is the one row. No row, no `version` column,
/// a null or a non-integer cell is an error.
fn latest_history_version(result: &QueryResult) -> AdapterResult<u64> {
    let idx = result
        .columns
        .iter()
        .position(|c| c.eq_ignore_ascii_case("version"))
        .ok_or_else(|| AdapterError::msg("DESCRIBE HISTORY returned no `version` column"))?;
    let row = result
        .rows
        .first()
        .ok_or_else(|| AdapterError::msg("DESCRIBE HISTORY returned no rows"))?;
    let cell = row
        .get(idx)
        .ok_or_else(|| AdapterError::msg("DESCRIBE HISTORY row has no `version` cell"))?;
    let parsed = match cell {
        serde_json::Value::String(s) => s.trim().parse::<u64>().ok(),
        serde_json::Value::Number(n) => n.as_u64(),
        _ => None,
    };
    parsed.ok_or_else(|| {
        AdapterError::msg(format!(
            "DESCRIBE HISTORY `version` is not a table version: {cell}"
        ))
    })
}

/// `Ok` when `zone` (from `current_timezone()`) names UTC, else an error that
/// tells the operator how to fix the SQL warehouse.
fn watermark_zone_is_utc(zone: &str) -> AdapterResult<()> {
    const UTC_NAMES: [&str; 14] = [
        "UTC",
        "Etc/UTC",
        "UCT",
        "Etc/UCT",
        "GMT",
        "Etc/GMT",
        "Etc/GMT+0",
        "Etc/GMT-0",
        "Etc/GMT0",
        "Universal",
        "Etc/Universal",
        "Zulu",
        "Etc/Zulu",
        "Z",
    ];
    // Java `ZoneId` spellings Spark accepts for a zero offset.
    const ZERO_OFFSETS: [&str; 10] = [
        "+00:00",
        "-00:00",
        "+0000",
        "UT",
        "GMT+0",
        "UTC+0",
        "GMT+00:00",
        "UTC+00:00",
        "UT+0",
        "UT+00:00",
    ];
    let zone = zone.trim();
    if UTC_NAMES.contains(&zone) || ZERO_OFFSETS.contains(&zone) {
        return Ok(());
    }
    Err(AdapterError::msg(format!(
        "the Databricks session time zone is {zone:?}, not UTC. Incremental \
         replication compares the stored UTC watermark as a bare TIMESTAMP literal, \
         which Databricks reads in the session zone, so rows could be skipped (#2395). \
         Set the SQL warehouse's `TIMEZONE` configuration parameter \
         (`spark.sql.session.timeZone` on a cluster) to `UTC`"
    )))
}

#[async_trait]
impl WarehouseAdapter for DatabricksWarehouseAdapter {
    fn dialect(&self) -> &dyn SqlDialect {
        &self.dialect
    }

    fn is_missing_object_error(&self, error: &AdapterError) -> bool {
        if let Some(CatalogError::TableNotFound(_) | CatalogError::NamespaceNotFound(_)) =
            error.inner().downcast_ref::<CatalogError>()
        {
            return true;
        }
        let Some(crate::catalog::CatalogManagerError::Connector(connector_err)) =
            error
                .inner()
                .downcast_ref::<crate::catalog::CatalogManagerError>()
        else {
            return false;
        };
        let crate::connector::ConnectorError::StatementFailed { message, .. } =
            connector_err.last_attempt()
        else {
            return false;
        };
        [
            "TABLE_OR_VIEW_NOT_FOUND",
            "SCHEMA_NOT_FOUND",
            "DELTA_TABLE_NOT_FOUND",
        ]
        .iter()
        .any(|code| message.contains(code))
    }

    /// Databricks folds identifier case, so this is a dialect constant and needs
    /// no round trip (#1281).
    ///
    /// Identifiers are case-insensitive, delimited ones included; Unity Catalog
    /// stores names lower-cased —
    /// docs.databricks.com/aws/en/sql/language-manual/sql-ref-identifiers
    async fn identifier_case_significance(
        &self,
    ) -> AdapterResult<rocky_core::traits::CaseSignificance> {
        Ok(rocky_core::traits::CaseSignificance::Insignificant)
    }

    async fn execute_statement(&self, sql: &str) -> AdapterResult<()> {
        self.connector
            .execute_statement(sql)
            .await
            .map(|_| ())
            .map_err(AdapterError::new)
    }

    /// Every statement past its submit response, from each connector that
    /// shares this adapter's list (see [`DatabricksConnector::with_in_flight`]).
    fn in_flight_statements(&self) -> Vec<StatementHandle> {
        self.connector.in_flight().snapshot()
    }

    /// `POST /api/2.0/sql/statements/{id}/cancel`. Databricks accepts the
    /// request for a statement that already finished, too.
    async fn cancel_statement(&self, handle: &StatementHandle) -> AdapterResult<CancelOutcome> {
        self.connector
            .cancel_statement(handle.as_str())
            .await
            .map_err(AdapterError::new)?;
        Ok(CancelOutcome::Requested)
    }

    fn classify_failure(&self, err: &AdapterError) -> rocky_core::failure_class::FailureClass {
        crate::connector::classify_connector_failure(err)
    }

    async fn execute_statement_with_stats(&self, sql: &str) -> AdapterResult<ExecutionStats> {
        // `total_byte_count` from the Databricks manifest is the
        // byte count Databricks natively reports for a statement —
        // surfaced here in the `bytes_scanned` slot to match the
        // BigQuery `totalBytesBilled` convention set in PR #219.
        // Databricks is DBU-priced (not bytes-priced), so this
        // figure isn't a cost driver today — it's still threaded
        // through so downstream observability has a real number.
        self.connector
            .execute_statement_with_stats(sql)
            .await
            .map_err(AdapterError::new)
    }

    async fn execute_query(&self, sql: &str) -> AdapterResult<QueryResult> {
        let result = self
            .connector
            .execute_sql(sql)
            .await
            .map_err(AdapterError::new)?;
        Ok(QueryResult {
            columns: result.columns.iter().map(|c| c.name.clone()).collect(),
            rows: result.rows,
        })
    }

    /// Each statement is its own API call with the SQL warehouse's default
    /// session, so Rocky cannot pin the zone. It reads `current_timezone()`
    /// once per adapter and refuses a zone that is not UTC (#2395).
    async fn check_watermark_time_zone(&self) -> AdapterResult<()> {
        self.watermark_zone_utc
            .get_or_try_init(|| async {
                let result = self.execute_query("SELECT current_timezone()").await?;
                let zone = result
                    .rows
                    .first()
                    .and_then(|row| row.first())
                    .and_then(serde_json::Value::as_str)
                    .ok_or_else(|| {
                        AdapterError::msg("SELECT current_timezone() returned no zone")
                    })?;
                watermark_zone_is_utc(zone)
            })
            .await
            .copied()
    }

    async fn promotion_destination_kind(
        &self,
        table: &TableRef,
    ) -> AdapterResult<Option<ObjectKind>> {
        let (namespace_sql, kind_sql) = promotion_queries(&self.dialect, table)?;
        let namespace = self.execute_query(&namespace_sql).await?;
        if namespace.rows.is_empty() {
            return Err(AdapterError::msg(
                "promotion destination namespace does not exist",
            ));
        }
        if namespace.rows.len() != 1 || namespace.rows[0].first().and_then(|v| v.as_str()).is_none()
        {
            return Err(AdapterError::msg(
                "promotion destination namespace response is ambiguous",
            ));
        }
        promotion_kind(&self.execute_query(&kind_sql).await?)
    }

    /// Override the default `Err(...)` impl from
    /// [`WarehouseAdapter::fetch_arrow_batch`] with the real
    /// `disposition=EXTERNAL_LINKS, format=ARROW_STREAM` path through
    /// [`DatabricksConnector::execute_sql_arrow`]. Databricks rejects
    /// `disposition=INLINE` paired with `format=ARROW_STREAM`, so
    /// EXTERNAL_LINKS is the only path — the connector handles the
    /// chunk-pagination + concurrent fetch + IPC decode internally.
    async fn fetch_arrow_batch(
        &self,
        sql: &str,
    ) -> AdapterResult<arrow::record_batch::RecordBatch> {
        self.connector
            .execute_sql_arrow(sql)
            .await
            .map_err(AdapterError::new)
    }

    async fn source_change_marker(&self, table: &TableRef) -> AdapterResult<Option<String>> {
        self.connector
            .describe_detail_marker(&table.catalog, &table.schema, &table.table)
            .await
            .map_err(AdapterError::new)
    }

    /// `DESCRIBE HISTORY <table> LIMIT 1` and its `version` column, read
    /// with one attempt, no retries, no draw from the run's retry budget and
    /// a 10 s cap (`OBSERVE_VERSION_TIMEOUT`). The
    /// table name goes through the dialect, which accepts only
    /// `[a-zA-Z0-9_]` in every part, the same rule as every other statement. A non-Delta table, an empty history or a missing column is
    /// an error, so the runner records `observe_failed` rather than a guess.
    async fn observed_table_version(&self, table: &TableRef) -> AdapterResult<Option<u64>> {
        let sql = describe_history_sql(&self.dialect, table)?;
        // One attempt, no retry budget, short timeout: an optional read must
        // never cost the run's real writes anything.
        let result = self
            .connector
            .execute_sql_single_attempt(&sql, OBSERVE_VERSION_TIMEOUT)
            .await
            .map_err(AdapterError::new)?;
        latest_history_version(&QueryResult {
            columns: result.columns.iter().map(|c| c.name.clone()).collect(),
            rows: result.rows,
        })
        .map(Some)
    }

    async fn describe_table(&self, table: &TableRef) -> AdapterResult<Vec<ColumnInfo>> {
        // Names, types and order always come from `DESCRIBE TABLE`. Drift
        // compares type text exactly, so a source and a target described
        // through different paths would show a type change that is not
        // there, and drop and rebuild the target (#2912). A SQL failure is
        // returned as before, with the SQL path's error classification.
        let catalog_mgr = crate::catalog::CatalogManager::new(&self.connector);
        let sql_cols = catalog_mgr
            .describe_table(table)
            .await
            .map_err(AdapterError::new)?;

        // Unity REST adds only the NOT NULL flag, which `DESCRIBE TABLE`
        // does not report. It keeps NOT NULL only for a managed Delta table
        // (`schema_from_table_info`). Any REST failure keeps the SQL answer:
        // every column nullable, as before this client was wired in.
        let Some(client) = &self.catalog_client else {
            return Ok(sql_cols);
        };
        if table.catalog.is_empty()
            || sql_cols.is_empty()
            || self.catalog_reads_disabled.load(Ordering::Relaxed)
        {
            return Ok(sql_cols);
        }
        let catalog_ref = ir_to_catalog_ref(table);
        let failure = match tokio::time::timeout(
            self.catalog_read_timeout,
            client.describe_table(&catalog_ref),
        )
        .await
        {
            Ok(Ok(rest)) => {
                debug!(
                    catalog = %table.catalog,
                    schema = %table.schema,
                    table = %table.table,
                    "describe_table nullability read from Unity REST"
                );
                return Ok(overlay_rest_nullability(sql_cols, &rest));
            }
            Ok(Err(e)) => {
                // Not table-specific: a rate limit (`429`), a `5xx`, a
                // connect failure or a rejected token (`401`). A `403` or
                // `404` concerns one table and keeps REST on.
                if matches!(e, CatalogError::Transport(_) | CatalogError::AuthFailed(_)) {
                    self.catalog_reads_disabled.store(true, Ordering::Relaxed);
                }
                e.to_string()
            }
            Err(_) => {
                self.catalog_reads_disabled.store(true, Ordering::Relaxed);
                format!("no answer within {} s", self.catalog_read_timeout.as_secs())
            }
        };
        if !self.catalog_failure_warned.swap(true, Ordering::Relaxed) {
            warn!(
                catalog = %table.catalog,
                schema = %table.schema,
                table = %table.table,
                error = %failure,
                "Unity REST nullability read failed; columns read nullable, \
                 so a `nullable = false` contract can fail (E012). Later \
                 failures in this run are logged at debug"
            );
        } else {
            debug!(
                catalog = %table.catalog,
                schema = %table.schema,
                table = %table.table,
                error = %failure,
                "Unity REST nullability read failed; keeping the SQL answer"
            );
        }
        Ok(sql_cols)
    }

    async fn list_tables(&self, catalog: &str, schema: &str) -> AdapterResult<Vec<String>> {
        // SQL only. Unity REST adds nothing to a table listing, and its
        // listing returns every table's full info, columns included.
        let catalog_mgr = crate::catalog::CatalogManager::new(&self.connector);
        catalog_mgr
            .list_tables(catalog, schema)
            .await
            .map(|tables| tables.into_iter().map(|t| t.to_lowercase()).collect())
            .map_err(AdapterError::new)
    }

    /// Databricks override of the checksum-bisection chunk-checksum
    /// query. The kernel default in `rocky-core` uses double-quoted
    /// identifiers (`"id"`), which Databricks treats as a STRING
    /// literal under `ANSI_MODE = off` (and even under ANSI mode the
    /// implicit cast can confuse the type-checker on numeric
    /// comparisons). This override quotes columns with backticks,
    /// emits Spark's `BIGINT` cast (matching the dialect's native
    /// integer type), and composes the per-row hash with
    /// `BIT_XOR(<dialect.row_hash_expr>)`.
    ///
    /// The `LEAST(K-1, FLOOR(...))` clamp matches the kernel default
    /// — `split_int_range` lets the last chunk absorb the integer-
    /// step truncation remainder, so the SQL bucketing has to pin the
    /// highest pk values back into chunk K-1 instead of overflowing
    /// to K.
    async fn checksum_chunks(
        &self,
        table: &TableRef,
        pk_column: &str,
        value_columns: &[String],
        pk_ranges: &[PkRange],
    ) -> AdapterResult<Vec<ChunkChecksum>> {
        if pk_ranges.is_empty() {
            return Ok(Vec::new());
        }
        let (lo_min, hi_max, k) = databricks_uniform_int_window(pk_ranges)?;
        let step = (hi_max - lo_min) / (k as i128);
        if step <= 0 {
            return Err(AdapterError::msg(
                "Databricks checksum_chunks requires a positive integer step \
                 across the chunk window (lo == hi or hi < lo)",
            ));
        }

        rocky_sql::validation::validate_identifier(pk_column).map_err(AdapterError::new)?;
        for col in value_columns {
            rocky_sql::validation::validate_identifier(col).map_err(AdapterError::new)?;
        }

        let table_ref =
            self.dialect
                .format_table_ref(&table.catalog, &table.schema, &table.table)?;
        // Hash the key with the values: a value-only hash cannot see
        // values that swap between keys, and lets equal value tuples at
        // different keys cancel under the XOR.
        let row_hash =
            self.dialect
                .row_hash_expr(&rocky_core::compare::bisection::checksum_hash_columns(
                    pk_column,
                    value_columns,
                ))?;
        let last_id = k - 1;

        let sql = format!(
            "SELECT chunk_id, COUNT(*) AS row_count, BIT_XOR({row_hash}) AS chk \
             FROM ( \
                 SELECT *, \
                        LEAST( \
                            CAST(FLOOR((CAST(`{pk_column}` AS DOUBLE) - {lo}) / {step}) AS BIGINT), \
                            {last_id} \
                        ) AS chunk_id \
                 FROM {table_ref} \
                 WHERE `{pk_column}` IS NOT NULL \
                   AND `{pk_column}` >= {lo} \
                   AND `{pk_column}` < {hi} \
             ) AS chunked \
             GROUP BY chunk_id \
             ORDER BY chunk_id",
            lo = lo_min,
            hi = hi_max,
        );

        let result = self.execute_query(&sql).await?;
        parse_databricks_chunk_checksums(&result, k)
    }

    /// Override: emit `SHALLOW CLONE` instead of CTAS. Branch table lands in
    /// `<source.catalog>.<branch_schema>.<source.table>` — same catalog as the
    /// source, since the trait surface scopes branches by schema only.
    async fn clone_table_for_branch(
        &self,
        source: &TableRef,
        branch_schema: &str,
    ) -> AdapterResult<()> {
        rocky_sql::validation::validate_identifier(&source.catalog).map_err(AdapterError::new)?;
        rocky_sql::validation::validate_identifier(&source.schema).map_err(AdapterError::new)?;
        rocky_sql::validation::validate_identifier(&source.table).map_err(AdapterError::new)?;
        rocky_sql::validation::validate_identifier(branch_schema).map_err(AdapterError::new)?;

        let catalog = &source.catalog;
        let src_schema = &source.schema;
        let table = &source.table;
        let sql = format!(
            "CREATE OR REPLACE TABLE {catalog}.{branch_schema}.{table} \
             SHALLOW CLONE {catalog}.{src_schema}.{table}"
        );
        self.execute_statement(&sql).await
    }
}

// ---------------------------------------------------------------------------
// Batch check adapter
// ---------------------------------------------------------------------------

/// Databricks batch check adapter using UNION ALL query batching.
pub struct DatabricksBatchCheckAdapter {
    connector: Arc<DatabricksConnector>,
}

impl DatabricksBatchCheckAdapter {
    pub fn new(connector: Arc<DatabricksConnector>) -> Self {
        Self { connector }
    }
}

fn table_refs_to_batch(tables: &[TableRef]) -> Vec<BatchTableRef> {
    tables
        .iter()
        .map(|t| BatchTableRef {
            catalog: t.catalog.clone(),
            schema: t.schema.clone(),
            table: t.table.clone(),
        })
        .collect()
}

#[async_trait]
impl BatchCheckAdapter for DatabricksBatchCheckAdapter {
    async fn batch_row_counts(&self, tables: &[TableRef]) -> AdapterResult<Vec<RowCountResult>> {
        let batch_refs = table_refs_to_batch(tables);
        let results = batch::execute_batch_row_counts(&self.connector, &batch_refs)
            .await
            .map_err(AdapterError::new)?;

        Ok(results
            .into_iter()
            .map(|r| RowCountResult {
                table: TableRef {
                    catalog: r.catalog,
                    schema: r.schema,
                    table: r.table,
                },
                reading: r.count,
            })
            .collect())
    }

    async fn batch_freshness(
        &self,
        tables: &[TableRef],
        timestamp_col: &str,
    ) -> AdapterResult<Vec<FreshnessResult>> {
        let batch_refs = table_refs_to_batch(tables);
        let results = batch::execute_batch_freshness(&self.connector, &batch_refs, timestamp_col)
            .await
            .map_err(AdapterError::new)?;

        Ok(results
            .into_iter()
            .map(|r| {
                let table = TableRef {
                    catalog: r.catalog,
                    schema: r.schema,
                    table: r.table,
                };
                let reading = match r.reading {
                    BatchReading::Unreadable(reason) => BatchReading::Unreadable(reason),
                    BatchReading::Readable(cells) => read_freshness(&table, cells),
                };
                FreshnessResult { table, reading }
            })
            .collect())
    }

    async fn batch_describe_schema(
        &self,
        catalog: &str,
        schema: &str,
    ) -> AdapterResult<std::collections::HashMap<String, Vec<ColumnInfo>>> {
        batch::execute_batch_describe(&self.connector, catalog, schema)
            .await
            .map_err(AdapterError::new)
    }
}

/// Parse a batched freshness row's timestamp string.
///
/// Databricks returns timestamps as strings via `CAST(... AS STRING)`.
/// Accept RFC 3339 first, then fall back to the Databricks default format
/// "YYYY-MM-DD HH:MM:SS[.fff]". A string that will not parse is UNREADABLE
/// with the value in the reason (#1929, #1928). `None` passes through: it is
/// a genuine SQL NULL, readable data.
fn read_freshness(table: &TableRef, cells: batch::FreshnessCells) -> BatchReading<Freshness> {
    let max_timestamp = match cells.max_timestamp {
        None => None,
        Some(ts) => {
            let parsed = ts.parse::<DateTime<Utc>>().ok().or_else(|| {
                chrono::NaiveDateTime::parse_from_str(&ts, "%Y-%m-%d %H:%M:%S%.f")
                    .or_else(|_| chrono::NaiveDateTime::parse_from_str(&ts, "%Y-%m-%d %H:%M:%S"))
                    .ok()
                    .map(|naive| naive.and_utc())
            });
            match parsed {
                Some(dt) => Some(dt),
                None => {
                    let reason = format!("the freshness timestamp {ts:?} would not parse");
                    tracing::warn!(
                        table = table.full_name(),
                        reason = reason.as_str(),
                        "reporting the table's freshness as not evaluated"
                    );
                    return BatchReading::Unreadable(reason);
                }
            }
        }
    };
    BatchReading::Readable(Freshness {
        max_timestamp,
        row_count: Some(cells.row_count),
    })
}

/// Verify the bisection runner passed K contiguous IntRange chunks and
/// return `(lo_min, hi_max, K)` for SQL interpolation. Mirrors the
/// kernel default's `uniform_int_range_window`; composite + hash-bucket
/// strategies are out of scope and surface as an explicit error.
fn databricks_uniform_int_window(pk_ranges: &[PkRange]) -> AdapterResult<(i128, i128, u32)> {
    let mut lo_min: Option<i128> = None;
    let mut hi_max: Option<i128> = None;
    for range in pk_ranges {
        match range {
            PkRange::IntRange { lo, hi } => {
                lo_min = Some(lo_min.map_or(*lo, |x| x.min(*lo)));
                hi_max = Some(hi_max.map_or(*hi, |x| x.max(*hi)));
            }
            PkRange::Composite { .. } | PkRange::HashBucket { .. } => {
                return Err(AdapterError::msg(
                    "Databricks checksum_chunks supports IntRange only; \
                     composite and hash-bucket strategies require follow-up changes",
                ));
            }
        }
    }
    let lo = lo_min.expect("non-empty pk_ranges checked by caller");
    let hi = hi_max.expect("non-empty pk_ranges checked by caller");
    let k = u32::try_from(pk_ranges.len())
        .map_err(|_| AdapterError::msg("checksum_chunks accepts up to u32::MAX chunks per call"))?;
    Ok((lo, hi, k))
}

/// Parse a Databricks `(chunk_id, row_count, chk)` result set into
/// [`ChunkChecksum`] rows. Databricks's connector returns every cell
/// as a `serde_json::Value` (string for BIGINT, number for smaller
/// ints); the parser handles both shapes.
fn parse_databricks_chunk_checksums(
    result: &QueryResult,
    k: u32,
) -> AdapterResult<Vec<ChunkChecksum>> {
    let mut out = Vec::with_capacity(result.rows.len());
    for row in &result.rows {
        if row.len() < 3 {
            return Err(AdapterError::msg(
                "checksum_chunks query returned a row with fewer than 3 columns",
            ));
        }
        let chunk_id_raw = parse_databricks_i128(&row[0])?;
        if chunk_id_raw < 0 || chunk_id_raw >= i128::from(k) {
            return Err(AdapterError::msg(format!(
                "checksum_chunks returned chunk_id={chunk_id_raw}, outside [0, {k})"
            )));
        }
        let row_count_raw = parse_databricks_i128(&row[1])?;
        let row_count = u64::try_from(row_count_raw).map_err(|_| {
            AdapterError::msg(format!(
                "checksum_chunks returned row_count={row_count_raw}, expected non-negative u64"
            ))
        })?;
        let checksum = parse_databricks_i128(&row[2])? as u128;
        out.push(ChunkChecksum {
            chunk_id: chunk_id_raw as u32,
            row_count,
            checksum,
        });
    }
    Ok(out)
}

fn parse_databricks_i128(v: &serde_json::Value) -> AdapterResult<i128> {
    if let Some(s) = v.as_str() {
        return s.parse::<i128>().map_err(|e| {
            AdapterError::msg(format!(
                "failed to parse {s:?} as i128 from Databricks result: {e}"
            ))
        });
    }
    if let Some(n) = v.as_i64() {
        return Ok(n.into());
    }
    if let Some(n) = v.as_u64() {
        return Ok(n.into());
    }
    Err(AdapterError::msg(format!(
        "Databricks checksum_chunks result column had unexpected JSON shape: {v:?}"
    )))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn watermark_zone_accepts_utc_names() {
        for zone in [
            "UTC",
            "Etc/UTC",
            "GMT",
            "Etc/GMT",
            "Z",
            "+00:00",
            " Etc/UTC ",
        ] {
            assert!(watermark_zone_is_utc(zone).is_ok(), "{zone}");
        }
    }

    #[test]
    fn watermark_zone_refuses_other_zones() {
        for zone in [
            "America/New_York",
            "Europe/London",
            "-05:00",
            "Etc/GMT+5",
            "",
        ] {
            let err = watermark_zone_is_utc(zone).expect_err(zone);
            assert!(err.to_string().contains("TIMEZONE"), "{err}");
        }
    }
    use rocky_catalog_core::{ColumnSchema as CatalogColumnSchema, TableSchema as CatalogSchema};

    #[test]
    fn describe_history_sql_validates_identifiers() {
        let table = TableRef {
            catalog: "main".into(),
            schema: "marts".into(),
            table: "fct_orders".into(),
        };
        assert_eq!(
            describe_history_sql(&DatabricksSqlDialect, &table).unwrap(),
            "DESCRIBE HISTORY main.marts.fct_orders LIMIT 1"
        );
        let hostile = TableRef {
            table: "t` ; DROP TABLE x; --".into(),
            ..table
        };
        assert!(describe_history_sql(&DatabricksSqlDialect, &hostile).is_err());
    }

    #[test]
    fn latest_history_version_parses_string_and_number_cells() {
        let result = |cols: Vec<&str>, rows: Vec<Vec<serde_json::Value>>| QueryResult {
            columns: cols.into_iter().map(String::from).collect(),
            rows,
        };
        let ok = result(
            vec!["version", "timestamp", "operation"],
            vec![vec![
                serde_json::json!("12"),
                serde_json::json!("2026-10-06T00:00:00Z"),
                serde_json::json!("WRITE"),
            ]],
        );
        assert_eq!(latest_history_version(&ok).unwrap(), 12);
        let numeric = result(vec!["VERSION"], vec![vec![serde_json::json!(3)]]);
        assert_eq!(latest_history_version(&numeric).unwrap(), 3);

        for bad in [
            result(vec!["version"], vec![]),
            result(vec!["operation"], vec![vec![serde_json::json!("WRITE")]]),
            result(vec!["version"], vec![vec![serde_json::Value::Null]]),
            result(vec!["version"], vec![vec![serde_json::json!("-1")]]),
            result(vec!["version"], vec![vec![serde_json::json!("abc")]]),
        ] {
            assert!(latest_history_version(&bad).is_err(), "{:?}", bad.rows);
        }
    }

    #[test]
    fn promotion_probe_sql_and_kinds() {
        let table = TableRef {
            catalog: "main".into(),
            schema: "Mixed'Case".into(),
            table: "Orders\\'24".into(),
        };
        let (namespace, kind) = promotion_queries(&DatabricksSqlDialect, &table).unwrap();
        assert_eq!(
            namespace,
            r"SELECT schema_name FROM `main`.information_schema.schemata WHERE lower(schema_name) = lower('Mixed\'Case')"
        );
        assert_eq!(
            kind,
            r"SELECT table_type FROM `main`.information_schema.tables WHERE lower(table_schema) = lower('Mixed\'Case') AND lower(table_name) = lower('Orders\\\'24')"
        );
        let quoted_catalog = TableRef {
            catalog: "main`archive".into(),
            ..table.clone()
        };
        assert!(
            promotion_queries(&DatabricksSqlDialect, &quoted_catalog)
                .unwrap()
                .0
                .contains("`main``archive`.information_schema.schemata")
        );
        let result = |value: &str| QueryResult {
            columns: vec!["table_type".into()],
            rows: vec![vec![serde_json::json!(value)]],
        };
        for value in [
            "MANAGED",
            "EXTERNAL",
            "STREAMING_TABLE",
            "FOREIGN",
            "MANAGED_SHALLOW_CLONE",
            "EXTERNAL_SHALLOW_CLONE",
        ] {
            assert_eq!(
                promotion_kind(&result(value)).unwrap(),
                Some(ObjectKind::Table)
            );
        }
        for value in ["VIEW", "MATERIALIZED_VIEW"] {
            assert_eq!(
                promotion_kind(&result(value)).unwrap(),
                Some(ObjectKind::View)
            );
        }
        assert_eq!(
            promotion_kind(&QueryResult {
                columns: vec![],
                rows: vec![]
            })
            .unwrap(),
            None
        );
        assert!(
            promotion_kind(&result("FUTURE_KIND"))
                .unwrap_err()
                .to_string()
                .contains("FUTURE_KIND")
        );
    }

    #[test]
    fn missing_sql_and_unity_errors_confirm_absence() {
        let auth = crate::auth::Auth::from_config(crate::auth::AuthConfig {
            host: "offline.databricks.test".into(),
            token: Some("test".into()),
            client_id: None,
            client_secret: None,
        })
        .unwrap();
        let connector = DatabricksConnector::new(
            crate::connector::ConnectorConfig {
                host: "offline.databricks.test".into(),
                warehouse_id: "noop".into(),
                timeout: std::time::Duration::from_secs(1),
                retry: Default::default(),
            },
            auth,
        );
        let adapter = DatabricksWarehouseAdapter::new(connector);
        for code in [
            "TABLE_OR_VIEW_NOT_FOUND",
            "SCHEMA_NOT_FOUND",
            "DELTA_TABLE_NOT_FOUND",
        ] {
            let error = AdapterError::new(crate::catalog::CatalogManagerError::Connector(
                crate::connector::ConnectorError::StatementFailed {
                    id: "stmt".into(),
                    message: format!("[{}] missing", code),
                },
            ));
            assert!(adapter.is_missing_object_error(&error), "{code}");
        }
        for error in [
            CatalogError::TableNotFound("missing".into()),
            CatalogError::NamespaceNotFound("missing".into()),
        ] {
            assert!(adapter.is_missing_object_error(&AdapterError::new(error)));
        }
        assert!(!adapter.is_missing_object_error(&AdapterError::new(
            CatalogError::PermissionDenied("missing".into())
        )));
    }

    #[test]
    fn ir_to_catalog_ref_projects_three_part_name() {
        let ir = TableRef {
            catalog: "hc_cat".into(),
            schema: "hc_sch".into(),
            table: "hc_tbl".into(),
        };
        let catalog_ref = ir_to_catalog_ref(&ir);
        assert_eq!(catalog_ref.catalog.as_deref(), Some("hc_cat"));
        assert_eq!(catalog_ref.namespace, vec!["hc_sch".to_string()]);
        assert_eq!(catalog_ref.name, "hc_tbl");
    }

    #[test]
    fn rest_nullability_overlay_keeps_sql_names_and_types() {
        let sql = vec![
            ColumnInfo {
                name: "ID".into(),
                data_type: "bigint".into(),
                nullable: true,
            },
            ColumnInfo {
                name: "info".into(),
                data_type: "struct<a:int>".into(),
                nullable: true,
            },
            ColumnInfo {
                name: "amount".into(),
                data_type: "decimal(10,2)".into(),
                nullable: true,
            },
        ];
        let rest = CatalogSchema {
            columns: vec![
                CatalogColumnSchema {
                    name: "id".into(),
                    type_str: "BIGINT".into(),
                    nullable: false,
                },
                CatalogColumnSchema {
                    name: "info".into(),
                    type_str: "struct<a: int>".into(),
                    nullable: false,
                },
                CatalogColumnSchema {
                    name: "amount".into(),
                    type_str: "decimal(10,2)".into(),
                    nullable: true,
                },
                CatalogColumnSchema {
                    name: "rest_only".into(),
                    type_str: "int".into(),
                    nullable: false,
                },
            ],
        };
        let cols = overlay_rest_nullability(sql, &rest);
        assert_eq!(cols.len(), 3, "REST never adds a column");
        assert_eq!(cols[0].name, "ID");
        assert_eq!(cols[0].data_type, "bigint");
        assert!(!cols[0].nullable, "names match ignoring case");
        assert_eq!(cols[1].data_type, "struct<a:int>", "type text stays SQL's");
        assert!(!cols[1].nullable);
        assert!(cols[2].nullable);
    }

    #[test]
    fn adapter_defaults_to_no_catalog_client() {
        // Constructor signature must stay backward-compatible: existing
        // `::new(connector)` call sites get SQL-only behaviour. Build a
        // real connector pointed at an unreachable host — `::new` doesn't
        // hit the network, so the test stays offline.
        let auth = crate::auth::Auth::from_config(crate::auth::AuthConfig {
            host: "offline.databricks.test".into(),
            token: Some("offline-token".into()),
            client_id: None,
            client_secret: None,
        })
        .expect("PAT auth is infallible");
        let config = crate::connector::ConnectorConfig {
            host: "offline.databricks.test".into(),
            warehouse_id: "noop".into(),
            timeout: std::time::Duration::from_secs(1),
            retry: Default::default(),
        };
        let connector = DatabricksConnector::new(config, auth);
        let adapter = DatabricksWarehouseAdapter::new(connector);
        assert!(
            adapter.catalog_client().is_none(),
            "default constructor must not wire a catalog client"
        );
    }

    #[test]
    fn with_catalog_client_attaches_the_client() {
        let auth = crate::auth::Auth::from_config(crate::auth::AuthConfig {
            host: "offline.databricks.test".into(),
            token: Some("offline-token".into()),
            client_id: None,
            client_secret: None,
        })
        .expect("PAT auth is infallible");
        let config = crate::connector::ConnectorConfig {
            host: "offline.databricks.test".into(),
            warehouse_id: "noop".into(),
            timeout: std::time::Duration::from_secs(1),
            retry: Default::default(),
        };
        let connector = DatabricksConnector::new(config, auth.clone());
        let client = UnityCatalogClient::new("offline.databricks.test".into(), auth);
        let adapter = DatabricksWarehouseAdapter::new(connector).with_catalog_client(client);
        assert!(
            adapter.catalog_client().is_some(),
            "with_catalog_client must populate the catalog_client slot"
        );
    }
}
