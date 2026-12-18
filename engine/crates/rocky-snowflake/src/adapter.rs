//! Snowflake warehouse adapter implementing [`WarehouseAdapter`].
//!
//! ## Arrow (`fetch_arrow_batch`) is intentionally not implemented
//!
//! Unlike the Databricks, BigQuery, and Trino adapters, `SnowflakeWarehouseAdapter`
//! does **not** override [`WarehouseAdapter::fetch_arrow_batch`]; it inherits the
//! default "not supported" `Err`, and that is permanent for this REST-based adapter.
//!
//! Snowflake's public SQL REST API v2 (`/api/v2/statements`, the API this adapter
//! speaks) only ever returns JSON. Requesting `resultSetMetaData.format = "arrowv1"`
//! on submit is silently downgraded to `"jsonv2"`, and fetching a partition of a
//! large result (`GET .../statements/{handle}?partition=N` with
//! `Accept: application/vnd.apache.arrow.stream`) still comes back as
//! gzip-compressed JSON with `Content-Type: application/json` — confirmed live
//! against a 14-partition result, where the Arrow `Accept` header was ignored
//! outright. Arrow over Snowflake exists only in the native driver protocol
//! (the Python / JDBC / Go / ADBC connectors), which this adapter does not use.
//!
//! Do not add a stub that decodes the JSON rows and rebuilds an Arrow `RecordBatch`
//! in-process: it would satisfy the trait signature while hiding a full JSON
//! round-trip behind a columnar API, defeating the point of `fetch_arrow_batch`.

use async_trait::async_trait;

use rocky_core::statement_cancel::{CancelOutcome, StatementHandle};
use rocky_core::traits::{
    AdapterError, AdapterResult, CaseSignificance, ChunkChecksum, ObjectKind, PkRange, QueryResult,
    SqlDialect, WarehouseAdapter,
};
use rocky_ir::{ColumnInfo, TableRef};
use rocky_sql::validation;

use crate::batch::kind_enforces_not_null;
use crate::connector::SnowflakeConnector;
use crate::dialect::SnowflakeSqlDialect;

/// Snowflake warehouse adapter wrapping [`SnowflakeConnector`] behind the
/// [`WarehouseAdapter`] trait.
pub struct SnowflakeWarehouseAdapter {
    connector: SnowflakeConnector,
    dialect: SnowflakeSqlDialect,
}

impl SnowflakeWarehouseAdapter {
    /// Whether `table` is a kind whose reported NOT NULL Snowflake enforces.
    ///
    /// Fails closed: a failed lookup, no row, or more than one row is `false`.
    /// It never fails the describe, because callers read a describe error as
    /// "the table is absent".
    async fn not_null_is_enforced(&self, table: &TableRef) -> bool {
        let sql = not_null_kind_sql(&self.dialect, table);
        match self.connector.execute_sql(&sql).await {
            Ok(result) => match result.rows.as_slice() {
                [row] => kind_enforces_not_null(row.first(), row.get(1), row.get(2)),
                _ => false,
            },
            Err(error) => {
                tracing::warn!(
                    table = %table.full_name(),
                    %error,
                    "could not read the table kind; treating its columns as nullable"
                );
                false
            }
        }
    }

    pub fn new(connector: SnowflakeConnector) -> Self {
        Self {
            connector,
            dialect: SnowflakeSqlDialect,
        }
    }

    /// Access the underlying connector (for adapter-specific operations).
    pub fn connector(&self) -> &SnowflakeConnector {
        &self.connector
    }
}

fn promotion_queries(
    dialect: &dyn SqlDialect,
    table: &TableRef,
    case: CaseSignificance,
) -> AdapterResult<(String, String)> {
    let database = dialect.quote_identifier(&table.catalog.replace('"', "\"\""));
    let schema = rocky_core::sql_gen::string_literal(dialect, &table.schema);
    let name = rocky_core::sql_gen::string_literal(dialect, &table.table);
    let predicate = |column: &str, value: &str| match case {
        CaseSignificance::Significant => format!("{column} = {value}"),
        CaseSignificance::Insignificant => format!("UPPER({column}) = UPPER({value})"),
    };
    Ok((
        format!(
            "SELECT schema_name FROM {database}.INFORMATION_SCHEMA.SCHEMATA WHERE {}",
            predicate("schema_name", &schema)
        ),
        format!(
            "SELECT table_type FROM {database}.INFORMATION_SCHEMA.TABLES WHERE {} AND {}",
            predicate("table_schema", &schema),
            predicate("table_name", &name)
        ),
    ))
}

/// The kind of one table, for [`kind_enforces_not_null`].
///
/// The names must already have passed `format_table_ref`. An empty catalog
/// reads the session database, as the two-part `DESCRIBE` does. The schema and
/// table match in any case, so both settings of
/// `QUOTED_IDENTIFIERS_IGNORE_CASE` find the table. Two tables that differ only
/// by case give two rows, which the caller reads as not enforced.
fn not_null_kind_sql(dialect: &dyn SqlDialect, table: &TableRef) -> String {
    let information_schema = if table.catalog.is_empty() {
        "INFORMATION_SCHEMA".to_string()
    } else {
        format!(
            "{}.INFORMATION_SCHEMA",
            dialect.quote_identifier(&table.catalog)
        )
    };
    let schema = rocky_core::sql_gen::string_literal(dialect, &table.schema);
    let name = rocky_core::sql_gen::string_literal(dialect, &table.table);
    format!(
        "SELECT table_type, is_iceberg, is_dynamic FROM {information_schema}.TABLES \
         WHERE UPPER(table_schema) = UPPER({schema}) AND UPPER(table_name) = UPPER({name})"
    )
}

fn promotion_kind(result: &QueryResult) -> AdapterResult<Option<ObjectKind>> {
    match result.rows.as_slice() {
        [] => Ok(None),
        [row] => match row.first().and_then(|v| v.as_str()) {
            Some("BASE TABLE" | "TEMPORARY TABLE" | "EXTERNAL TABLE" | "EVENT TABLE") => {
                Ok(Some(ObjectKind::Table))
            }
            Some("VIEW" | "MATERIALIZED VIEW") => Ok(Some(ObjectKind::View)),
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

/// The query behind [`WarehouseAdapter::skip_gate_change_marker`] (#2895).
///
/// The parts are stored names: the skip gate has already upper-cased the
/// unquoted ones. So the schema and table match exactly, and the database is
/// quoted. An empty catalog reads the session database, where a two-part read
/// resolves. Only a `BASE TABLE` matches, because a view's `LAST_ALTERED`
/// moves on its DDL, not on its data.
fn skip_gate_marker_sql(dialect: &dyn SqlDialect, table: &TableRef) -> AdapterResult<String> {
    for part in [&table.schema, &table.table] {
        validation::validate_identifier(part).map_err(AdapterError::new)?;
    }
    let information_schema = if table.catalog.is_empty() {
        "INFORMATION_SCHEMA".to_string()
    } else {
        validation::validate_identifier(&table.catalog).map_err(AdapterError::new)?;
        format!(
            "{}.INFORMATION_SCHEMA",
            dialect.quote_identifier(&table.catalog)
        )
    };
    let schema = rocky_core::sql_gen::string_literal(dialect, &table.schema);
    let name = rocky_core::sql_gen::string_literal(dialect, &table.table);
    Ok(format!(
        "SELECT last_altered, row_count, bytes FROM {information_schema}.TABLES \
         WHERE table_schema = {schema} AND table_name = {name} \
         AND table_type = 'BASE TABLE'"
    ))
}

/// `LAST_ALTERED|ROW_COUNT|BYTES` from exactly one row, or `None`.
///
/// No row means no base table by that name. A missing `LAST_ALTERED` gives
/// no marker, so the gate decides on its other signals.
fn skip_gate_marker_from(result: &QueryResult) -> Option<String> {
    let [row] = result.rows.as_slice() else {
        return None;
    };
    let cell = |i: usize| -> Option<String> {
        match row.get(i)? {
            serde_json::Value::Null => None,
            serde_json::Value::String(s) => Some(s.clone()),
            other => Some(other.to_string()),
        }
    };
    let last_altered = cell(0)?;
    Some(format!(
        "{last_altered}|{}|{}",
        cell(1).unwrap_or_default(),
        cell(2).unwrap_or_default()
    ))
}

#[async_trait]
impl WarehouseAdapter for SnowflakeWarehouseAdapter {
    fn dialect(&self) -> &dyn SqlDialect {
        &self.dialect
    }

    /// Snowflake code 002003 says "does not exist or not authorized" for
    /// objects and schemas. It does not distinguish absence from denial;
    /// shadow preflight treats both as missing, matching earlier behavior.
    fn is_missing_object_error(&self, error: &AdapterError) -> bool {
        match error
            .inner()
            .downcast_ref::<crate::connector::ConnectorError>()
            .map(crate::connector::ConnectorError::last_attempt)
        {
            Some(crate::connector::ConnectorError::StatementFailed { message, .. }) => {
                message.starts_with("002003: SQL compilation error:")
                    && message.contains("does not exist or not authorized")
            }
            Some(crate::connector::ConnectorError::ApiError {
                status: 400 | 422,
                body,
            }) => {
                let Ok(json) = serde_json::from_str::<serde_json::Value>(body) else {
                    return false;
                };
                json.get("code").and_then(serde_json::Value::as_str) == Some("002003")
                    && json
                        .get("message")
                        .and_then(serde_json::Value::as_str)
                        .is_some_and(|m| m.contains("does not exist or not authorized"))
            }
            _ => false,
        }
    }

    fn warehouse_name(&self) -> Option<&str> {
        Some(self.connector.warehouse())
    }

    /// Read `QUOTED_IDENTIFIERS_IGNORE_CASE` off the live session (#1281).
    ///
    /// Rocky renders Snowflake targets DOUBLE-QUOTED (see this crate's
    /// `dialect::format_table_ref`), so this parameter — and not the unquoted
    /// upper-casing rule — is what decides whether two of Rocky's targets
    /// differing only by case are one object or two. `TRUE` makes quoted
    /// identifiers case-insensitive, i.e. case is NOT part of identity.
    ///
    /// Fail-closed by construction: anything other than exactly one row
    /// carrying a parseable boolean returns `Err`, which every caller reads as
    /// "keep the conservative behaviour". A wrong definite answer here relaxes
    /// a safety decision, so an ambiguous response must never be rounded into
    /// one.
    async fn identifier_case_significance(
        &self,
    ) -> AdapterResult<rocky_core::traits::CaseSignificance> {
        let result = self
            .execute_query("SHOW PARAMETERS LIKE 'QUOTED_IDENTIFIERS_IGNORE_CASE'")
            .await?;

        case_significance_from_show_parameters(&result)
    }

    async fn execute_statement(&self, sql: &str) -> AdapterResult<()> {
        self.connector
            .execute_statement(sql)
            .await
            .map(|_| ())
            .map_err(AdapterError::new)
    }

    /// Every statement past its submit response, from each connector that
    /// shares this adapter's list (see [`SnowflakeConnector::with_in_flight`]).
    fn in_flight_statements(&self) -> Vec<StatementHandle> {
        self.connector.in_flight().snapshot()
    }

    /// `POST /api/v2/statements/{handle}/cancel`.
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

    // `execute_statement_with_stats` intentionally NOT overridden.
    //
    // Snowflake does not return `bytes_scanned` in the immediate SQL API
    // response; it only surfaces per-statement in QUERY_HISTORY (keyed
    // by `query_id`), so populating it would add a second round-trip per
    // statement — violating the implicit "cheap, piggybacked on the
    // existing response" contract that BigQuery and Databricks satisfy.
    //
    // More importantly, Snowflake cost is duration-based, not
    // bytes-based: `rocky_core::cost::compute_observed_cost_usd` routes
    // the Snowflake branch through `duration_hours × dbu_per_hour ×
    // cost_per_dbu` and never reads `bytes_scanned`. Adding a
    // QUERY_HISTORY lookup per statement would only affect display in
    // `rocky trace` / `rocky history`, not `rocky cost` accuracy.
    //
    // If bytes_scanned is wanted for display, revisit with a batched
    // QUERY_HISTORY lookup at run-finalise time (one query for all
    // statement IDs, not N queries). If Snowflake's pricing ever shifts
    // to bytes-based (e.g., serverless compute, query acceleration),
    // reconsider the trade-off — at that point the cost-correctness win
    // would justify the extra round-trip.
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

    async fn promotion_destination_kind(
        &self,
        table: &TableRef,
    ) -> AdapterResult<Option<ObjectKind>> {
        let case = self.identifier_case_significance().await?;
        let (namespace_sql, kind_sql) = promotion_queries(&self.dialect, table, case)?;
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

    async fn describe_table(&self, table: &TableRef) -> AdapterResult<Vec<ColumnInfo>> {
        let table_ref =
            self.dialect
                .format_table_ref(&table.catalog, &table.schema, &table.table)?;
        let describe_sql = self.dialect.describe_table_sql(&table_ref);
        let result = self
            .connector
            .execute_sql(&describe_sql)
            .await
            .map_err(AdapterError::new)?;

        let mut columns = parse_describe_columns(&result);
        // `DESCRIBE` does not say what kind of table it described, and
        // Snowflake does not enforce NOT NULL on every kind (#2635). Ask only
        // when a column claims NOT NULL.
        if columns.iter().any(|c| !c.nullable) && !self.not_null_is_enforced(table).await {
            for column in &mut columns {
                column.nullable = true;
            }
        }
        Ok(columns)
    }

    /// `LAST_ALTERED`, `ROW_COUNT` and `BYTES` of a base table, from
    /// `INFORMATION_SCHEMA.TABLES` (#2895). `LAST_ALTERED` moves on DML and
    /// DDL, and on background work such as reclustering; each of those only
    /// costs an extra build. This is a veto-only marker: replication
    /// `prune_unchanged` does not use it.
    async fn skip_gate_change_marker(&self, table: &TableRef) -> AdapterResult<Option<String>> {
        let sql = skip_gate_marker_sql(&self.dialect, table)?;
        Ok(skip_gate_marker_from(&self.execute_query(&sql).await?))
    }

    async fn ping(&self) -> AdapterResult<()> {
        // Cheaper than SELECT 1 — no compute warehouse query, just a session check
        self.connector
            .execute_statement("SELECT CURRENT_WAREHOUSE()")
            .await
            .map(|_| ())
            .map_err(AdapterError::new)
    }

    async fn list_tables(&self, catalog: &str, schema: &str) -> AdapterResult<Vec<String>> {
        validation::validate_identifier(catalog).map_err(AdapterError::new)?;
        validation::validate_identifier(schema).map_err(AdapterError::new)?;
        // The database is quoted as written, the same as the writes, so a
        // lowercase database Rocky created as `"acme"` is found (#2413). The
        // schema is matched exactly.
        let sql = format!(
            "SELECT table_name FROM {}.information_schema.tables \
             WHERE table_schema = '{schema}'",
            self.dialect().quote_identifier(catalog)
        );
        let result = self
            .connector
            .execute_sql(&sql)
            .await
            .map_err(AdapterError::new)?;
        let tables = result
            .rows
            .iter()
            .filter_map(|row| row.first().and_then(|v| v.as_str()).map(str::to_lowercase))
            .collect();
        Ok(tables)
    }

    /// Snowflake override of the checksum-bisection chunk-checksum
    /// query. The kernel default in `rocky-core` emits
    /// `BIT_XOR(<row_hash>)`, which Snowflake does not have — its
    /// aggregate equivalent is `BITXOR_AGG`. The override also pins
    /// the cast type to Snowflake-canonical `INTEGER` (alias for
    /// `NUMBER(38, 0)`) instead of the kernel's `BIGINT`, and routes
    /// per-row hashing through `SnowflakeSqlDialect::row_hash_expr`
    /// (which already wraps `HASH(...)` in a `COALESCE` so all-NULL
    /// rows do not get skipped by `BITXOR_AGG`'s NULL-skipping
    /// behavior).
    ///
    /// The `LEAST(K-1, FLOOR(...))` clamp matches the kernel default
    /// — `split_int_range` lets the last chunk absorb the integer-
    /// step truncation remainder, so the SQL bucketing has to pin
    /// the highest pk values back into chunk K-1 instead of
    /// overflowing to K. Identifier quoting routes through the
    /// dialect's `quote_identifier` (double quotes), so lowercase
    /// column names survive Snowflake's case-fold-on-unquoted rule.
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
        let (lo_min, hi_max, k) = snowflake_uniform_int_window(pk_ranges)?;
        let step = (hi_max - lo_min) / (k as i128);
        if step <= 0 {
            return Err(AdapterError::msg(
                "Snowflake checksum_chunks requires a positive integer step \
                 across the chunk window (lo == hi or hi < lo)",
            ));
        }

        validation::validate_identifier(pk_column).map_err(AdapterError::new)?;
        for col in value_columns {
            validation::validate_identifier(col).map_err(AdapterError::new)?;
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
        let pk_quoted = self.dialect.quote_identifier(pk_column);
        let last_id = k - 1;

        let sql = format!(
            "SELECT chunk_id, COUNT(*) AS row_count, BITXOR_AGG({row_hash}) AS chk \
             FROM ( \
                 SELECT *, \
                        LEAST( \
                            CAST(FLOOR((CAST({pk_quoted} AS DOUBLE) - {lo}) / {step}) AS INTEGER), \
                            {last_id} \
                        ) AS chunk_id \
                 FROM {table_ref} \
                 WHERE {pk_quoted} IS NOT NULL \
                   AND {pk_quoted} >= {lo} \
                   AND {pk_quoted} < {hi} \
             ) AS chunked \
             GROUP BY chunk_id \
             ORDER BY chunk_id",
            lo = lo_min,
            hi = hi_max,
        );

        let result = self.execute_query(&sql).await?;
        parse_snowflake_chunk_checksums(&result, k)
    }

    /// Override: emit Snowflake's native zero-copy
    /// `CREATE TABLE ... CLONE` instead of the portable CTAS default.
    ///
    /// At create time the clone is metadata-only — Snowflake shares the
    /// source table's micropartitions with the new table and only
    /// diverges them on subsequent writes (copy-on-write). This makes
    /// branch creation effectively free regardless of source size.
    ///
    /// Branch table lands in `<source.catalog>.<branch_schema>.<source.table>`,
    /// matching the trait surface (`branch_schema` scopes the branch by
    /// schema only, source database is preserved).
    ///
    /// Uses `CREATE TABLE` rather than `CREATE OR REPLACE TABLE`: if the
    /// target table already exists, that signals a caller bug (e.g. a
    /// branch was not torn down between runs), and silently overwriting
    /// it would mask the issue. The error surfaces as an `AdapterError`.
    ///
    /// All identifier components are validated through
    /// [`rocky_sql::validation::validate_identifier`] before
    /// interpolation, then wrapped in double quotes per Snowflake's
    /// quoting convention.
    ///
    /// Requires `SELECT` on the source table and `CREATE TABLE` on the
    /// target schema for the executing role.
    async fn clone_table_for_branch(
        &self,
        source: &TableRef,
        branch_schema: &str,
    ) -> AdapterResult<()> {
        validation::validate_identifier(&source.catalog).map_err(AdapterError::new)?;
        validation::validate_identifier(&source.schema).map_err(AdapterError::new)?;
        validation::validate_identifier(&source.table).map_err(AdapterError::new)?;
        validation::validate_identifier(branch_schema).map_err(AdapterError::new)?;

        let database = &source.catalog;
        let src_schema = &source.schema;
        let table = &source.table;
        let sql = format!(
            "CREATE TABLE \"{database}\".\"{branch_schema}\".\"{table}\" \
             CLONE \"{database}\".\"{src_schema}\".\"{table}\""
        );
        self.execute_statement(&sql).await
    }
}

/// Verify the bisection runner passed K contiguous IntRange chunks and
/// return `(lo_min, hi_max, K)` for SQL interpolation. Mirrors the
/// kernel default's `uniform_int_range_window`; composite +
/// hash-bucket strategies are out of scope for this override and
/// surface as an explicit error.
fn snowflake_uniform_int_window(pk_ranges: &[PkRange]) -> AdapterResult<(i128, i128, u32)> {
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
                    "Snowflake checksum_chunks supports IntRange only; \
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

/// Parse a Snowflake `(chunk_id, row_count, chk)` result set into
/// [`ChunkChecksum`] rows. Snowflake's REST API returns numerics as
/// JSON strings; we still accept the integer JSON shape as a
/// belt-and-braces guard for any future driver change.
fn parse_snowflake_chunk_checksums(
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
        let chunk_id_raw = parse_snowflake_i128(&row[0])?;
        if chunk_id_raw < 0 || chunk_id_raw >= i128::from(k) {
            return Err(AdapterError::msg(format!(
                "checksum_chunks returned chunk_id={chunk_id_raw}, outside [0, {k})"
            )));
        }
        let row_count_raw = parse_snowflake_i128(&row[1])?;
        let row_count = u64::try_from(row_count_raw).map_err(|_| {
            AdapterError::msg(format!(
                "checksum_chunks returned row_count={row_count_raw}, expected non-negative u64"
            ))
        })?;
        let checksum = parse_snowflake_i128(&row[2])? as u128;
        out.push(ChunkChecksum {
            chunk_id: chunk_id_raw as u32,
            row_count,
            checksum,
        });
    }
    Ok(out)
}

pub(crate) fn parse_describe_columns(result: &crate::connector::QueryResult) -> Vec<ColumnInfo> {
    // Snowflake DESCRIBE TABLE returns name, type, kind, null?, and other fields.
    let headers: Vec<_> = result
        .columns
        .iter()
        .map(|c| c.name.to_lowercase())
        .collect();
    let name_idx = headers.iter().position(|c| c == "name").unwrap_or(0);
    let type_idx = headers.iter().position(|c| c == "type").unwrap_or(1);
    let null_idx = headers.iter().position(|c| c == "null?").unwrap_or(3);
    result
        .rows
        .iter()
        .map(|row| ColumnInfo {
            name: row
                .get(name_idx)
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_string(),
            data_type: crate::types::canonical_type(
                row.get(type_idx)
                    .and_then(|v| v.as_str())
                    .unwrap_or("VARCHAR"),
            ),
            nullable: row
                .get(null_idx)
                .and_then(|v| v.as_str())
                // Only an explicit `N` is NOT NULL: a value Rocky does not
                // recognise must not clear a contract's nullability check
                // (#2614).
                .map(|s| !s.eq_ignore_ascii_case("N"))
                .unwrap_or(true),
        })
        .collect()
}

fn parse_snowflake_i128(v: &serde_json::Value) -> AdapterResult<i128> {
    if let Some(s) = v.as_str() {
        return s.parse::<i128>().map_err(|e| {
            AdapterError::msg(format!(
                "failed to parse {s:?} as i128 from Snowflake result: {e}"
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
        "Snowflake checksum_chunks result column had unexpected JSON shape: {v:?}"
    )))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::{Auth, AuthConfig};
    use crate::connector::ConnectorConfig;
    use rocky_core::config::RetryConfig;
    use std::time::Duration;

    #[test]
    fn describe_keeps_exact_quoted_column_spelling() {
        let result = crate::connector::QueryResult {
            statement_handle: String::new(),
            columns: ["name", "type", "kind", "null?"]
                .into_iter()
                .map(|name| crate::connector::ColumnMetaData {
                    name: name.into(),
                    type_name: None,
                    nullable: None,
                })
                .collect(),
            rows: vec![
                vec![
                    serde_json::json!("DisplayName"),
                    serde_json::json!("VARCHAR"),
                    serde_json::json!("COLUMN"),
                    serde_json::json!("Y"),
                ],
                vec![
                    serde_json::json!("Order Total"),
                    serde_json::json!("NUMBER"),
                    serde_json::json!("COLUMN"),
                    serde_json::json!("N"),
                ],
            ],
            total_row_count: None,
        };
        let names: Vec<_> = parse_describe_columns(&result)
            .into_iter()
            .map(|c| c.name)
            .collect();
        assert_eq!(names, ["DisplayName", "Order Total"]);
    }

    /// #2333: `DESCRIBE` reports every Snowflake float as `FLOAT`, which is
    /// 64-bit. The stored type must read as `Float64`, the width the
    /// compiler gives a Snowflake `CAST(x AS FLOAT)`.
    #[test]
    fn describe_reads_a_snowflake_float_as_64_bit() {
        let result = crate::connector::QueryResult {
            statement_handle: String::new(),
            columns: ["name", "type", "kind", "null?"]
                .into_iter()
                .map(|name| crate::connector::ColumnMetaData {
                    name: name.into(),
                    type_name: None,
                    nullable: None,
                })
                .collect(),
            rows: vec![vec![
                serde_json::json!("f"),
                serde_json::json!("FLOAT"),
                serde_json::json!("COLUMN"),
                serde_json::json!("Y"),
            ]],
            total_row_count: None,
        };
        let columns = parse_describe_columns(&result);
        assert_eq!(
            rocky_core::contracts::warehouse_type_to_rocky(&columns[0].data_type),
            rocky_ir::types::RockyType::Float64
        );
    }

    /// The kind cells are read by position, and both name predicates must
    /// hold: either one alone could vouch for another table.
    #[test]
    fn not_null_kind_sql_shape() {
        let table = |catalog: &str| TableRef {
            catalog: catalog.into(),
            schema: "raw".into(),
            table: "orders".into(),
        };
        let rest = ".TABLES WHERE UPPER(table_schema) = UPPER('raw') \
                    AND UPPER(table_name) = UPPER('orders')";
        for (catalog, information_schema) in [
            ("db", "\"db\".INFORMATION_SCHEMA"),
            ("", "INFORMATION_SCHEMA"),
        ] {
            assert_eq!(
                not_null_kind_sql(&SnowflakeSqlDialect, &table(catalog)),
                format!(
                    "SELECT table_type, is_iceberg, is_dynamic FROM {information_schema}{rest}"
                )
            );
        }
    }

    #[test]
    fn promotion_probe_sql_and_kinds() {
        let table = TableRef {
            catalog: "db".into(),
            schema: "Mixed'Case".into(),
            table: "Orders\\'24".into(),
        };
        let (namespace, kind) =
            promotion_queries(&SnowflakeSqlDialect, &table, CaseSignificance::Significant).unwrap();
        assert_eq!(
            namespace,
            r#"SELECT schema_name FROM "db".INFORMATION_SCHEMA.SCHEMATA WHERE schema_name = 'Mixed\'Case'"#
        );
        assert_eq!(
            kind,
            r#"SELECT table_type FROM "db".INFORMATION_SCHEMA.TABLES WHERE table_schema = 'Mixed\'Case' AND table_name = 'Orders\\\'24'"#
        );
        let (namespace_folded, kind_folded) = promotion_queries(
            &SnowflakeSqlDialect,
            &table,
            CaseSignificance::Insignificant,
        )
        .unwrap();
        assert!(namespace_folded.contains("UPPER(schema_name) = UPPER("));
        assert!(kind_folded.contains("UPPER(table_name) = UPPER("));
        let quoted_database = TableRef {
            catalog: "db\"archive".into(),
            ..table.clone()
        };
        assert!(
            promotion_queries(
                &SnowflakeSqlDialect,
                &quoted_database,
                CaseSignificance::Significant
            )
            .unwrap()
            .0
            .contains("\"db\"\"archive\".INFORMATION_SCHEMA.SCHEMATA")
        );
        let result = |value: &str| QueryResult {
            columns: vec!["table_type".into()],
            rows: vec![vec![serde_json::json!(value)]],
        };
        for value in [
            "BASE TABLE",
            "TEMPORARY TABLE",
            "EXTERNAL TABLE",
            "EVENT TABLE",
        ] {
            assert_eq!(
                promotion_kind(&result(value)).unwrap(),
                Some(ObjectKind::Table)
            );
        }
        for value in ["VIEW", "MATERIALIZED VIEW"] {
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
            promotion_kind(&result("FUTURE KIND"))
                .unwrap_err()
                .to_string()
                .contains("FUTURE KIND")
        );
    }

    #[test]
    fn compilation_code_002003_confirms_missing_object_or_schema() {
        let auth = Auth::from_config(AuthConfig {
            account: "test_account".into(),
            username: None,
            password: None,
            oauth_token: Some("test_token".into()),
            private_key_path: None,
            pat: None,
        })
        .unwrap();
        let connector = SnowflakeConnector::new(
            ConnectorConfig {
                account: "test_account".into(),
                warehouse: "COMPUTE_WH".into(),
                database: None,
                schema: None,
                role: None,
                timeout: Duration::from_secs(1),
                retry: RetryConfig::default(),
            },
            auth,
        );
        let adapter = SnowflakeWarehouseAdapter::new(connector);
        for object in ["Object 'DB.SCH.T'", "Schema 'DB.SCH'"] {
            let error = AdapterError::new(crate::connector::ConnectorError::StatementFailed {
                handle: "stmt".into(),
                message: format!(
                    "002003: SQL compilation error: {object} does not exist or not authorized."
                ),
            });
            assert!(adapter.is_missing_object_error(&error), "{object}");
        }
        let denied = AdapterError::new(crate::connector::ConnectorError::StatementFailed {
            handle: "stmt".into(),
            message: "003001: permission denied".into(),
        });
        assert!(!adapter.is_missing_object_error(&denied));
        let api_error = AdapterError::new(crate::connector::ConnectorError::ApiError {
            status: 422,
            body: r#"{"code":"002003","message":"SQL compilation error: Schema 'DB.SCH' does not exist or not authorized."}"#.into(),
        });
        assert!(adapter.is_missing_object_error(&api_error));
    }

    /// Verifies that the adapter can be constructed and used as a trait object.
    fn _assert_warehouse_adapter_trait_object(_: &dyn WarehouseAdapter) {}

    // ---------------------------------------------------------------- //
    // `SHOW PARAMETERS` response decoding (#1281)                       //
    // ---------------------------------------------------------------- //

    /// A `SHOW PARAMETERS` response in the shape the SQL API returns.
    fn show_parameters(rows: Vec<Vec<serde_json::Value>>) -> rocky_core::traits::QueryResult {
        rocky_core::traits::QueryResult {
            columns: ["key", "value", "default", "level", "description", "type"]
                .iter()
                .map(|c| (*c).to_string())
                .collect(),
            rows,
        }
    }

    fn param_row(key: &str, value: &str) -> Vec<serde_json::Value> {
        vec![
            serde_json::json!(key),
            serde_json::json!(value),
            serde_json::json!("false"),
            serde_json::json!("SESSION"),
            serde_json::json!("…"),
            serde_json::json!("BOOLEAN"),
        ]
    }

    #[test]
    fn decodes_both_states_from_a_well_formed_response() {
        use rocky_core::traits::CaseSignificance;

        assert_eq!(
            case_significance_from_show_parameters(&show_parameters(vec![param_row(
                "QUOTED_IDENTIFIERS_IGNORE_CASE",
                "false"
            )]))
            .expect("a well-formed response decodes"),
            CaseSignificance::Significant,
            "IGNORE_CASE=false means quoted case IS part of identity"
        );

        assert_eq!(
            case_significance_from_show_parameters(&show_parameters(vec![param_row(
                "QUOTED_IDENTIFIERS_IGNORE_CASE",
                "true"
            )]))
            .expect("a well-formed response decodes"),
            CaseSignificance::Insignificant
        );
    }

    /// `SHOW ... LIKE` takes a SQL `LIKE` pattern and `_` matches any single
    /// character, so the request is not the literal parameter name. A response
    /// for a *different* parameter must be an `Err`, never a definite answer —
    /// a wrong definite answer is the one outcome this probe must not produce.
    ///
    /// Mutation that must turn this red: dropping the `key` check.
    #[test]
    fn a_response_for_a_different_parameter_is_refused() {
        let err = case_significance_from_show_parameters(&show_parameters(vec![param_row(
            // Matches the wildcard pattern; is not the parameter asked for.
            "QUOTEDxIDENTIFIERSyIGNOREzCASE",
            "true",
        )]))
        .expect_err("a key that is not the parameter asked for must not answer");
        let msg = err.to_string();
        assert!(
            msg.contains("QUOTEDxIDENTIFIERSyIGNOREzCASE") && msg.contains("wildcard"),
            "the error must name the parameter that actually answered and say why: {msg}"
        );
    }

    #[test]
    fn a_malformed_response_never_yields_a_definite_answer() {
        // Zero rows, and more than one row: both leave "which is the session's
        // value?" unanswered.
        for rows in [
            vec![],
            vec![
                param_row("QUOTED_IDENTIFIERS_IGNORE_CASE", "true"),
                param_row("QUOTED_IDENTIFIERS_IGNORE_CASE", "false"),
            ],
        ] {
            assert!(
                case_significance_from_show_parameters(&show_parameters(rows)).is_err(),
                "a row count other than exactly 1 must be an error"
            );
        }

        // A row shorter than its column list.
        let mut short = show_parameters(vec![vec![serde_json::json!(
            "QUOTED_IDENTIFIERS_IGNORE_CASE"
        )]]);
        assert!(
            case_significance_from_show_parameters(&short).is_err(),
            "a short row must be an error, not a missing value read as false"
        );

        // The `key` column absent entirely.
        short = show_parameters(vec![param_row("QUOTED_IDENTIFIERS_IGNORE_CASE", "true")]);
        short.columns[0] = "not_key".into();
        assert!(
            case_significance_from_show_parameters(&short).is_err(),
            "without a `key` column the answer cannot be attributed to a parameter"
        );
    }

    /// Verifies construction compiles and the dialect is correct.
    #[test]
    fn test_adapter_construction() {
        let auth = Auth::from_config(AuthConfig {
            account: "test_account".into(),
            username: None,
            password: None,
            oauth_token: Some("test_token".into()),
            private_key_path: None,
            pat: None,
        })
        .unwrap();

        let config = ConnectorConfig {
            account: "test_account".into(),
            warehouse: "COMPUTE_WH".into(),
            database: Some("MY_DB".into()),
            schema: None,
            role: None,
            timeout: Duration::from_secs(120),
            retry: RetryConfig::default(),
        };

        let connector = SnowflakeConnector::new(config, auth);
        let adapter = SnowflakeWarehouseAdapter::new(connector);

        // Verify dialect produces Snowflake-specific SQL
        let sql = adapter
            .dialect()
            .create_catalog_sql("my_warehouse")
            .unwrap()
            .unwrap();
        assert!(sql.contains("DATABASE"));
        assert!(!sql.contains("CATALOG"));
    }

    #[test]
    fn test_adapter_dialect_format_table_ref() {
        let auth = Auth::from_config(AuthConfig {
            account: "test_account".into(),
            username: None,
            password: None,
            oauth_token: Some("token".into()),
            private_key_path: None,
            pat: None,
        })
        .unwrap();

        let config = ConnectorConfig {
            account: "test_account".into(),
            warehouse: "WH".into(),
            database: None,
            schema: None,
            role: None,
            timeout: Duration::from_secs(60),
            retry: RetryConfig::default(),
        };

        let connector = SnowflakeConnector::new(config, auth);
        let adapter = SnowflakeWarehouseAdapter::new(connector);

        let ref_str = adapter
            .dialect()
            .format_table_ref("mydb", "public", "users")
            .unwrap();
        assert_eq!(ref_str, "\"mydb\".\"public\".\"users\"");
    }

    #[test]
    fn test_adapter_connector_access() {
        let auth = Auth::from_config(AuthConfig {
            account: "test_account".into(),
            username: None,
            password: None,
            oauth_token: Some("token".into()),
            private_key_path: None,
            pat: None,
        })
        .unwrap();

        let config = ConnectorConfig {
            account: "test_account".into(),
            warehouse: "WH".into(),
            database: None,
            schema: None,
            role: None,
            timeout: Duration::from_secs(60),
            retry: RetryConfig::default(),
        };

        let connector = SnowflakeConnector::new(config, auth);
        let adapter = SnowflakeWarehouseAdapter::new(connector);

        // Just verify we can access the connector without panic
        let _connector_ref = adapter.connector();
    }
}

/// The parameter this probe reads. Also the value the response's `key` column
/// must carry back, which is what makes the wildcard below harmless.
const QUOTED_IDENTIFIERS_IGNORE_CASE: &str = "QUOTED_IDENTIFIERS_IGNORE_CASE";

/// Decode a whole `SHOW PARAMETERS` response into a [`CaseSignificance`] (#1281).
///
/// Separate from the cell decoder so the *response shape* is testable, not just
/// the value: a probe whose only job is to be trustworthy later has to reject a
/// wrong row as firmly as a wrong value.
///
/// **Why the `key` is checked.** `SHOW ... LIKE` takes a SQL `LIKE` pattern, in
/// which `_` matches any single character — so the pattern this sends is not the
/// literal parameter name, and a Snowflake parameter named
/// `QUOTEDxIDENTIFIERSyIGNOREzCASE` would match it. No such parameter exists
/// today, and none is likely to; but the cost of finding out the hard way is a
/// *wrong definite answer*, which is the one outcome this whole capability must
/// not produce. Validating the returned `key` closes that off without editing
/// the request. Escaping the underscores would too, but it would change the
/// exact string that was live-verified against a real account, and an assertion
/// on the response is cheaper to be sure of than a new pattern that cannot
/// currently be re-verified.
///
/// Everything here fails closed: a missing column, a row count other than one,
/// a short row, or a `key` that is not the parameter asked for all return `Err`.
fn case_significance_from_show_parameters(
    result: &rocky_core::traits::QueryResult,
) -> AdapterResult<rocky_core::traits::CaseSignificance> {
    // Locate columns BY NAME. `SHOW PARAMETERS` returns
    // key/value/default/level/description/type, and pinning the ordinal would
    // silently read `default` (the adjacent column, and frequently the same
    // text) if Snowflake ever reorders them.
    let column = |want: &str| {
        result
            .columns
            .iter()
            .position(|c| c.eq_ignore_ascii_case(want))
            .ok_or_else(|| {
                AdapterError::msg(format!(
                    "SHOW PARAMETERS returned no `{want}` column (got {:?}), so \
                     {QUOTED_IDENTIFIERS_IGNORE_CASE} could not be read",
                    result.columns
                ))
            })
    };
    let key_idx = column("key")?;
    let value_idx = column("value")?;

    let [row] = result.rows.as_slice() else {
        return Err(AdapterError::msg(format!(
            "SHOW PARAMETERS LIKE '{QUOTED_IDENTIFIERS_IGNORE_CASE}' returned {} rows, \
             expected exactly 1 — refusing to guess which one is the session's value",
            result.rows.len()
        )));
    };

    let short_row = || AdapterError::msg("SHOW PARAMETERS row is shorter than its column list");

    let key = row
        .get(key_idx)
        .ok_or_else(short_row)?
        .as_str()
        .ok_or_else(|| AdapterError::msg("SHOW PARAMETERS `key` is not a string"))?;
    if !key
        .trim()
        .eq_ignore_ascii_case(QUOTED_IDENTIFIERS_IGNORE_CASE)
    {
        return Err(AdapterError::msg(format!(
            "SHOW PARAMETERS LIKE '{QUOTED_IDENTIFIERS_IGNORE_CASE}' answered for \
             parameter {key:?} instead — `_` is a LIKE wildcard, so the pattern \
             matched something else and this value must not be read as the answer"
        )));
    }

    case_significance_from_parameter_cell(row.get(value_idx).ok_or_else(short_row)?)
}

/// Map a `SHOW PARAMETERS` `value` cell to a [`CaseSignificance`] (#1281).
///
/// Extracted from [`SnowflakeWarehouseAdapter::identifier_case_significance`]
/// so BOTH states are testable. The live sandbox reports `false`, and its
/// account is suspended, so `ALTER SESSION` (which needs compute) cannot flip
/// it — the `true` branch is reachable only here.
///
/// `QUOTED_IDENTIFIERS_IGNORE_CASE = TRUE` means quoted identifiers are
/// resolved case-INsensitively, so case is NOT part of object identity.
///
/// Anything unparseable is an `Err`, never a default. Rounding an unknown
/// value to either state would hand a caller a definite answer it can relax a
/// safety decision on.
fn case_significance_from_parameter_cell(
    cell: &serde_json::Value,
) -> AdapterResult<rocky_core::traits::CaseSignificance> {
    use rocky_core::traits::CaseSignificance;

    // The SQL API renders this as the STRING "true"/"false"; a driver that
    // types it natively would give a JSON bool. Accept both rather than assume
    // the wire shape (#1153 is the same lesson on query cells).
    let ignore_case = match cell {
        serde_json::Value::Bool(b) => *b,
        serde_json::Value::String(s) => match s.trim().to_ascii_lowercase().as_str() {
            "true" => true,
            "false" => false,
            other => {
                return Err(AdapterError::msg(format!(
                    "QUOTED_IDENTIFIERS_IGNORE_CASE has unparseable value {other:?}"
                )));
            }
        },
        other => {
            return Err(AdapterError::msg(format!(
                "QUOTED_IDENTIFIERS_IGNORE_CASE has unexpected JSON type: {other}"
            )));
        }
    };

    Ok(if ignore_case {
        CaseSignificance::Insignificant
    } else {
        CaseSignificance::Significant
    })
}

#[cfg(test)]
mod skip_gate_marker_tests {
    use super::*;

    fn table(c: &str, s: &str, t: &str) -> TableRef {
        TableRef {
            catalog: c.into(),
            schema: s.into(),
            table: t.into(),
        }
    }

    #[test]
    fn sql_matches_the_stored_names_exactly() {
        let sql =
            skip_gate_marker_sql(&SnowflakeSqlDialect, &table("ACME", "raw", "Orders")).unwrap();
        assert_eq!(
            sql,
            "SELECT last_altered, row_count, bytes FROM \"ACME\".INFORMATION_SCHEMA.TABLES \
             WHERE table_schema = 'raw' AND table_name = 'Orders' \
             AND table_type = 'BASE TABLE'"
        );
    }

    #[test]
    fn sql_reads_the_session_database_for_an_empty_catalog() {
        let sql = skip_gate_marker_sql(&SnowflakeSqlDialect, &table("", "RAW", "ORDERS")).unwrap();
        assert_eq!(
            sql,
            "SELECT last_altered, row_count, bytes FROM INFORMATION_SCHEMA.TABLES \
             WHERE table_schema = 'RAW' AND table_name = 'ORDERS' \
             AND table_type = 'BASE TABLE'"
        );
    }

    #[test]
    fn sql_refuses_a_part_that_is_not_a_plain_identifier() {
        for t in [
            table("acme", "", "orders"),
            table("acme", "raw'", "orders"),
            table("acme", "raw", "or ders"),
            table("ac\"me", "raw", "orders"),
        ] {
            assert!(
                skip_gate_marker_sql(&SnowflakeSqlDialect, &t).is_err(),
                "{t:?}"
            );
        }
    }

    fn result(rows: Vec<Vec<serde_json::Value>>) -> QueryResult {
        QueryResult {
            columns: vec!["last_altered".into(), "row_count".into(), "bytes".into()],
            rows,
        }
    }

    #[test]
    fn marker_joins_the_three_cells_of_one_row() {
        use serde_json::json;
        let r = result(vec![vec![
            json!("1733700000.123456789"),
            json!("10"),
            json!("2048"),
        ]]);
        assert_eq!(
            skip_gate_marker_from(&r).as_deref(),
            Some("1733700000.123456789|10|2048")
        );
        // A same-count write moves LAST_ALTERED, so the marker moves.
        let moved = result(vec![vec![
            json!("1733700009.5"),
            json!("10"),
            json!("2048"),
        ]]);
        assert_ne!(skip_gate_marker_from(&r), skip_gate_marker_from(&moved));
    }

    #[test]
    fn no_row_two_rows_or_no_last_altered_is_no_marker() {
        use serde_json::json;
        assert_eq!(skip_gate_marker_from(&result(vec![])), None);
        let row = vec![json!("1"), json!("1"), json!("1")];
        assert_eq!(skip_gate_marker_from(&result(vec![row.clone(), row])), None);
        let null = vec![serde_json::Value::Null, json!("1"), json!("1")];
        assert_eq!(skip_gate_marker_from(&result(vec![null])), None);
    }
}

#[cfg(test)]
mod case_significance_tests {
    use super::case_significance_from_parameter_cell as parse;
    use rocky_core::traits::CaseSignificance;
    use serde_json::json;

    /// #1281 acceptance: BOTH states, not just the account's default.
    ///
    /// `true` is unreachable on the live sandbox — flipping it needs
    /// `ALTER SESSION`, which needs compute, which the lapsed trial refuses —
    /// so this is the only place that branch is exercised. Stated plainly
    /// rather than implied, because a reader would otherwise assume the live
    /// test covers both.
    #[test]
    fn both_states_map_to_the_right_significance() {
        assert_eq!(
            parse(&json!("false")).unwrap(),
            CaseSignificance::Significant,
            "IGNORE_CASE=false: quoted identifiers are case-sensitive, so case IS identity"
        );
        assert_eq!(
            parse(&json!("true")).unwrap(),
            CaseSignificance::Insignificant,
            "IGNORE_CASE=true: quoted identifiers fold, so case is NOT identity"
        );
    }

    /// Snowflake's SQL API sends strings; a natively-typed driver would send a
    /// JSON bool. Neither shape may be the one that silently fails.
    #[test]
    fn accepts_both_wire_shapes_and_surrounding_whitespace() {
        assert_eq!(
            parse(&json!(true)).unwrap(),
            CaseSignificance::Insignificant
        );
        assert_eq!(parse(&json!(false)).unwrap(), CaseSignificance::Significant);
        assert_eq!(
            parse(&json!("  TRUE  ")).unwrap(),
            CaseSignificance::Insignificant,
            "case and padding are the API's formatting, not a different answer"
        );
    }

    /// Fail-closed: an unrecognized value is an error, NOT a default.
    ///
    /// Defaulting either way would be worse than erroring — the caller relaxes
    /// a safety decision on a definite answer, and an invented one is
    /// indistinguishable from an observed one at the call site.
    #[test]
    fn an_unparseable_value_errors_rather_than_defaulting() {
        for bad in [json!("yes"), json!("1"), json!(""), json!(1), json!(null)] {
            assert!(
                parse(&bad).is_err(),
                "{bad:?} must not be rounded into a definite answer"
            );
        }
    }
}
