//! SCD Type 2 snapshot SQL generation.
//!
//! This module provides the types and SQL generators for slowly-changing
//! dimension (SCD2) snapshots. A snapshot tracks historical changes to a
//! source table by maintaining `valid_from`, `valid_to`, `is_current`, and
//! `snapshot_id` columns in the target history table.
//!
//! Two change-detection strategies are supported:
//!
//! - **Timestamp** — detects changes by comparing a designated `updated_at`
//!   column between source and target. Efficient when the source reliably
//!   maintains a last-modified timestamp.
//!
//! - **Check** — detects changes by comparing all non-key columns between
//!   source and the current target row. Useful when there is no reliable
//!   `updated_at` column.
//!
//! # Foundation only
//!
//! This module provides types and SQL generators. The CLI command and run
//! integration are planned as a follow-up.

use chrono::Utc;
use rocky_sql::validation;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::config::SnapshotPipelineConfig;
use crate::sql_gen::SqlGenError;
use crate::traits::SqlDialect;
use rocky_ir::{SourceRef, TargetRef};

// ---------------------------------------------------------------------------
// Types
// ---------------------------------------------------------------------------

/// How the snapshot detects changed rows.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub enum SnapshotStrategy {
    /// Compare a designated timestamp column between source and target.
    Timestamp {
        /// Column name that holds the last-modified timestamp (e.g., `updated_at`).
        updated_at: String,
    },
    /// Compare all non-key columns to detect changes. Used when there is
    /// no reliable `updated_at` column on the source.
    Check {
        /// Columns to compare. When empty the generator compares all
        /// non-key columns (requires the caller to resolve the column
        /// list from schema introspection before calling SQL gen).
        check_columns: Vec<String>,
    },
}

/// Parsed snapshot configuration ready for SQL generation.
///
/// Bridges [`SnapshotPipelineConfig`] (TOML-level) to the SQL generators
/// in this module, carrying the additional metadata they need
/// (`unique_key`, change-detection strategy, hard-delete handling).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SnapshotConfig {
    /// Source table (three-part reference).
    pub source: SourceRef,
    /// Target history table (three-part reference).
    pub target: TargetRef,
    /// Column(s) that uniquely identify a row in the source table.
    pub unique_key: Vec<String>,
    /// Change-detection strategy.
    pub strategy: SnapshotStrategy,
    /// When true, rows deleted from the source get their `valid_to` set
    /// to `CURRENT_TIMESTAMP` and `is_current` set to `FALSE`.
    pub invalidate_hard_deletes: bool,
}

impl SnapshotConfig {
    /// Build a [`SnapshotConfig`] from the TOML-level pipeline config.
    ///
    /// The `updated_at` field on [`SnapshotPipelineConfig`] maps to the
    /// [`SnapshotStrategy::Timestamp`] strategy.
    pub fn from_pipeline_config(cfg: &SnapshotPipelineConfig) -> Self {
        Self {
            source: SourceRef {
                catalog: cfg.source.catalog.clone(),
                schema: cfg.source.schema.clone(),
                table: cfg.source.table.clone(),
            },
            target: TargetRef {
                catalog: cfg.target.catalog.clone(),
                schema: cfg.target.schema.clone(),
                table: cfg.target.table.clone(),
            },
            unique_key: cfg.unique_key.clone(),
            strategy: SnapshotStrategy::Timestamp {
                updated_at: cfg.updated_at.clone(),
            },
            invalidate_hard_deletes: cfg.invalidate_hard_deletes,
        }
    }
}

// ---------------------------------------------------------------------------
// SCD2 column names (constants)
// ---------------------------------------------------------------------------

/// Column that records when this version became active.
pub const COL_VALID_FROM: &str = "valid_from";
/// Column that records when this version was superseded (`NULL` = current).
pub const COL_VALID_TO: &str = "valid_to";
/// Boolean flag: `TRUE` for the currently-active version of each key.
pub const COL_IS_CURRENT: &str = "is_current";
/// UUID that groups all rows captured in a single snapshot run.
pub const COL_SNAPSHOT_ID: &str = "snapshot_id";

// ---------------------------------------------------------------------------
// SQL generation — initial load
// ---------------------------------------------------------------------------

/// Generate the DDL for first-run bootstrap when the target table does not
/// yet exist.
///
/// Creates the target with all source columns plus the four SCD2 columns
/// (`valid_from`, `valid_to`, `is_current`, `snapshot_id`). Uses `WHERE 1=0`
/// so no data rows are copied — the subsequent `generate_snapshot_sql` call
/// handles the actual data load. `snapshot_id` takes the dialect's text type
/// ([`SqlDialect::string_type_name`]): `STRING` is not a type on Trino or
/// PostgreSQL (#2929).
pub fn generate_initial_load_sql(
    config: &SnapshotConfig,
    dialect: &dyn SqlDialect,
) -> Result<String, SqlGenError> {
    let source = format_source(config, dialect)?;
    let target = format_target(config, dialect)?;

    // Validate SCD2 column names (they are constants, but defense in depth).
    for col in [
        COL_VALID_FROM,
        COL_VALID_TO,
        COL_IS_CURRENT,
        COL_SNAPSHOT_ID,
    ] {
        validation::validate_identifier(col)?;
    }

    Ok(format!(
        "CREATE TABLE IF NOT EXISTS {target} AS \
         SELECT *, \
         CAST(NULL AS TIMESTAMP) AS {vf}, \
         CAST(NULL AS TIMESTAMP) AS {vt}, \
         CAST(NULL AS BOOLEAN) AS {ic}, \
         CAST(NULL AS {text}) AS {sid} \
         FROM {source} WHERE 1=0",
        text = dialect.string_type_name(),
        vf = COL_VALID_FROM,
        vt = COL_VALID_TO,
        ic = COL_IS_CURRENT,
        sid = COL_SNAPSHOT_ID,
    ))
}

// ---------------------------------------------------------------------------
// SQL generation — snapshot MERGE
// ---------------------------------------------------------------------------

/// Generate the SCD2 MERGE statements for a snapshot run.
///
/// Returns a `Vec<String>` of SQL statements that must be executed in order:
///
/// 1. **Close changed rows** — sets `valid_to = CURRENT_TIMESTAMP` and
///    `is_current = FALSE` for rows whose tracked columns have changed.
/// 2. **Insert new versions** — inserts the updated rows from source with
///    `valid_from = CURRENT_TIMESTAMP`, `valid_to = NULL`, `is_current = TRUE`,
///    and a fresh `snapshot_id`.
/// 3. **Insert brand-new rows** — inserts rows that exist in source but
///    have no match in the target at all (same shape as step 2).
/// 4. *(optional)* **Invalidate hard deletes** — closes rows in the target
///    that no longer exist in the source.
///
/// The `snapshot_id` is a deterministic UUID generated once per call and
/// shared across all statements in the batch. `source_columns` is the
/// projected source column list in warehouse spelling.
pub fn generate_snapshot_sql(
    config: &SnapshotConfig,
    dialect: &dyn SqlDialect,
    source_columns: &[String],
) -> Result<Vec<String>, SqlGenError> {
    if config.unique_key.is_empty() {
        return Err(SqlGenError::MergeNoKey);
    }

    let source = format_source(config, dialect)?;
    let target = format_target(config, dialect)?;

    let keys = config
        .unique_key
        .iter()
        .map(|key| dialect.snapshot_source_reference(key, source_columns))
        .collect::<Result<Vec<_>, _>>()?;

    let tracked_columns = match &config.strategy {
        SnapshotStrategy::Timestamp { updated_at } => {
            vec![dialect.snapshot_source_reference(updated_at, source_columns)?]
        }
        SnapshotStrategy::Check { check_columns } => {
            if check_columns.is_empty() {
                return Err(SqlGenError::InvalidRequest(
                    "check strategy requires at least one check_column".to_string(),
                ));
            }
            check_columns
                .iter()
                .map(|column| dialect.snapshot_source_reference(column, source_columns))
                .collect::<Result<Vec<_>, _>>()?
        }
    };

    let snapshot_id = generate_snapshot_id(&config.target);

    let join_cond = build_join_condition(&keys, "target", "source");

    // Build the change-detection predicate for WHEN MATCHED.
    //
    // Both strategies must be NULL-safe: bare SQL `!=` returns NULL on
    // either side being NULL, which evaluates as false and silently drops
    // rows that transition NULL ↔ value on the tracked column(s). The
    // Check strategy already used `IS DISTINCT FROM` directly; the
    // Timestamp strategy used bare `!=` and was buggy. Routing both
    // through the dialect's `null_safe_neq` keeps the two branches
    // consistent and lets non-ANSI dialects (e.g. MySQL) override.
    let change_predicate = match &config.strategy {
        SnapshotStrategy::Timestamp { .. } => dialect.null_safe_neq(
            &format!("source.{}", tracked_columns[0]),
            &format!("target.{}", tracked_columns[0]),
        ),
        SnapshotStrategy::Check { .. } => tracked_columns
            .iter()
            .map(|c| dialect.null_safe_neq(&format!("source.{c}"), &format!("target.{c}")))
            .collect::<Vec<_>>()
            .join(" OR "),
    };

    let mut stmts = Vec::new();

    // Statement 1: MERGE — close changed rows and insert new keys.
    let snapshot_id_value = format!("'{snapshot_id}'");
    let insert_clause = dialect.snapshot_merge_insert(
        source_columns,
        &[
            (COL_VALID_FROM, "CURRENT_TIMESTAMP"),
            (COL_VALID_TO, "CAST(NULL AS TIMESTAMP)"),
            (COL_IS_CURRENT, "TRUE"),
            (COL_SNAPSHOT_ID, &snapshot_id_value),
        ],
    )?;
    let (insert_names, insert_values) = dialect.snapshot_insert_columns(
        source_columns,
        &[
            (COL_VALID_FROM, "CURRENT_TIMESTAMP"),
            (COL_VALID_TO, "CAST(NULL AS TIMESTAMP)"),
            (COL_IS_CURRENT, "TRUE"),
            (COL_SNAPSHOT_ID, &snapshot_id_value),
        ],
    )?;
    let merge = format!(
        "MERGE INTO {target} AS target \
         USING {source} AS source \
         ON {join_cond} AND target.{ic} = TRUE \
         WHEN MATCHED AND ({change_predicate}) THEN \
           UPDATE SET {vt} = CURRENT_TIMESTAMP, {ic} = FALSE \
         WHEN NOT MATCHED THEN \
           {insert_clause}",
        ic = COL_IS_CURRENT,
        vt = COL_VALID_TO,
    );
    stmts.push(merge);

    // Statement 2: Insert fresh versions for rows that were just closed.
    // These are rows where the MERGE set valid_to (changed rows) but we
    // still need the new version with is_current = TRUE.
    let self_join_cond = build_join_condition(&keys, "t2", "source");
    let existing_join_cond = build_join_condition(&keys, "existing", "source");

    let insert_updated = format!(
        "INSERT INTO {target} ({columns}) \
         SELECT {values} \
         FROM {source} AS source \
         INNER JOIN {target} AS target \
         ON {join_cond} \
         WHERE target.{vt} IS NOT NULL \
         AND target.{vt} = (\
           SELECT MAX(t2.{vt}) FROM {target} AS t2 \
           WHERE {self_join_cond}\
         ) \
         AND NOT EXISTS (\
           SELECT 1 FROM {target} AS existing \
           WHERE {existing_join_cond} AND existing.{ic} = TRUE\
         )",
        columns = insert_names.join(", "),
        values = insert_values.join(", "),
        vt = COL_VALID_TO,
        ic = COL_IS_CURRENT,
    );
    stmts.push(insert_updated);

    // Statement 3 (optional): Invalidate hard-deleted rows.
    if config.invalidate_hard_deletes {
        let (update_target, update_qualifier) = dialect.snapshot_update_target(&target);
        let update_join_cond = build_join_condition(&keys, &update_qualifier, "source");
        let set = format!("{COL_VALID_TO} = CURRENT_TIMESTAMP, {COL_IS_CURRENT} = FALSE");
        let invalidate = dialect
            .snapshot_close_absent_sql(
                &target,
                &source,
                &keys,
                &set,
                &format!("{update_qualifier}.{COL_IS_CURRENT} = TRUE"),
            )
            .unwrap_or_else(|| {
                format!(
                    "UPDATE {update_target} SET {set} \
                     WHERE {COL_IS_CURRENT} = TRUE \
                     AND NOT EXISTS (\
                       SELECT 1 FROM {source} AS source \
                       WHERE {update_join_cond}\
                     )"
                )
            });
        stmts.push(invalidate);
    }

    Ok(stmts)
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

/// Generate a unique snapshot ID from the current timestamp and target table.
///
/// Produces a 16-hex-char identifier (first 8 bytes of SHA-256) that is
/// unique per run and deterministic within a single `generate_snapshot_sql`
/// call. All statements in the batch share the same ID.
fn generate_snapshot_id(target: &TargetRef) -> String {
    let now = Utc::now();
    let input = format!(
        "{}|{}",
        target.full_name(),
        now.timestamp_nanos_opt().unwrap_or(0)
    );
    let hash = Sha256::digest(input.as_bytes());
    // First 8 bytes → 16 hex chars. Short enough for readability, collision
    // probability negligible for a run-scoped identifier.
    hash[..8]
        .iter()
        .fold(String::with_capacity(16), |mut acc, b| {
            use std::fmt::Write;
            write!(acc, "{b:02x}").expect("hex formatting");
            acc
        })
}

/// Format and validate the source table reference.
fn format_source(config: &SnapshotConfig, dialect: &dyn SqlDialect) -> Result<String, SqlGenError> {
    Ok(dialect.format_table_ref(
        &config.source.catalog,
        &config.source.schema,
        &config.source.table,
    )?)
}

/// Format and validate the target table reference.
fn format_target(config: &SnapshotConfig, dialect: &dyn SqlDialect) -> Result<String, SqlGenError> {
    Ok(dialect.format_table_ref(
        &config.target.catalog,
        &config.target.schema,
        &config.target.table,
    )?)
}

/// Build a `left.k1 = right.k1 AND left.k2 = right.k2` join condition.
///
/// Generic over the key slice element so both `Vec<String>`
/// (SnapshotConfig) and `Vec<Arc<str>>` (IR) call sites can share it
/// without per-call conversion (§P4.2).
fn build_join_condition<S: AsRef<str>>(keys: &[S], left: &str, right: &str) -> String {
    keys.iter()
        .map(|k| {
            let k = k.as_ref();
            format!("{left}.{k} = {right}.{k}")
        })
        .collect::<Vec<_>>()
        .join(" AND ")
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use std::fmt::Write;

    use super::*;
    use crate::traits::{AdapterError, AdapterResult};
    use rocky_ir::{ColumnSelection, MetadataColumn};

    /// Test dialect mirroring Databricks behavior (three-part table refs).
    struct TestDialect {
        name: &'static str,
    }

    impl SqlDialect for TestDialect {
        fn watermark_hold_back(
            &self,
            _timestamp_col: &str,
            _held_max: &chrono::DateTime<chrono::Utc>,
            _nulls: crate::traits::NullTimestamps,
        ) -> AdapterResult<String> {
            unimplemented!("not used by this test dialect")
        }

        fn name(&self) -> &'static str {
            self.name
        }

        fn literal_escape(&self) -> crate::traits::LiteralEscape {
            crate::traits::LiteralEscape::Standard
        }

        fn format_table_ref(
            &self,
            catalog: &str,
            schema: &str,
            table: &str,
        ) -> AdapterResult<String> {
            rocky_sql::validation::format_table_ref(catalog, schema, table)
                .map_err(AdapterError::new)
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
            keys: &[std::sync::Arc<str>],
            update_cols: &ColumnSelection,
        ) -> AdapterResult<String> {
            if keys.is_empty() {
                return Err(AdapterError::msg("merge requires at least one key"));
            }
            let on_clause = keys
                .iter()
                .map(|k| format!("t.{k} = s.{k}"))
                .collect::<Vec<_>>()
                .join(" AND ");
            let update_clause = match update_cols {
                ColumnSelection::All => "UPDATE SET *".to_string(),
                ColumnSelection::Explicit(cols) => {
                    let sets = cols
                        .iter()
                        .map(|c| format!("t.{c} = s.{c}"))
                        .collect::<Vec<_>>();
                    format!("UPDATE SET {}", sets.join(", "))
                }
            };
            Ok(format!(
                "MERGE INTO {target} AS t\n\
                 USING (\n{source_sql}\n) AS s\n\
                 ON {on_clause}\n\
                 WHEN MATCHED THEN {update_clause}\n\
                 WHEN NOT MATCHED THEN INSERT *"
            ))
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
                    sql.push_str(&cols.join(", "));
                }
            }
            for mc in metadata {
                write!(
                    sql,
                    ", CAST({} AS {}) AS {}",
                    mc.value(),
                    mc.data_type(),
                    mc.name()
                )
                .unwrap();
            }
            Ok(sql)
        }

        fn watermark_where(
            &self,
            timestamp_col: &str,
            last_watermark: Option<&chrono::DateTime<chrono::Utc>>,
        ) -> AdapterResult<String> {
            let literal = last_watermark
                .map(|t| t.format("%Y-%m-%d %H:%M:%S%.f").to_string())
                .unwrap_or_else(|| "1970-01-01 00:00:00".to_string());
            Ok(format!("WHERE {timestamp_col} > TIMESTAMP '{literal}'"))
        }

        fn describe_table_sql(&self, table_ref: &str) -> String {
            format!("DESCRIBE TABLE {table_ref}")
        }

        fn drop_table_sql(&self, table_ref: &str) -> String {
            format!("DROP TABLE IF EXISTS {table_ref}")
        }

        fn create_catalog_sql(&self, name: &str) -> Option<AdapterResult<String>> {
            Some(Ok(format!("CREATE CATALOG IF NOT EXISTS {name}")))
        }

        fn create_schema_sql(&self, catalog: &str, schema: &str) -> Option<AdapterResult<String>> {
            Some(Ok(format!(
                "CREATE SCHEMA IF NOT EXISTS {catalog}.{schema}"
            )))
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

    fn dialect() -> TestDialect {
        TestDialect { name: "test" }
    }

    fn source_columns() -> Vec<String> {
        vec!["customer_id".into(), "name".into(), "updated_at".into()]
    }

    fn timestamp_config() -> SnapshotConfig {
        SnapshotConfig {
            source: SourceRef {
                catalog: "raw_catalog".into(),
                schema: "raw__us_west__shopify".into(),
                table: "customers".into(),
            },
            target: TargetRef {
                catalog: "acme_warehouse".into(),
                schema: "silver__scd".into(),
                table: "customers_history".into(),
            },
            unique_key: vec!["customer_id".into()],
            strategy: SnapshotStrategy::Timestamp {
                updated_at: "updated_at".into(),
            },
            invalidate_hard_deletes: false,
        }
    }

    fn check_config() -> SnapshotConfig {
        SnapshotConfig {
            strategy: SnapshotStrategy::Check {
                check_columns: vec!["name".into(), "email".into(), "status".into()],
            },
            ..timestamp_config()
        }
    }

    // -----------------------------------------------------------------------
    // Initial load tests
    // -----------------------------------------------------------------------

    #[test]
    fn test_initial_load_creates_table_with_scd2_columns() {
        let config = timestamp_config();
        let sql = generate_initial_load_sql(&config, &dialect()).unwrap();

        assert!(
            sql.starts_with(
                "CREATE TABLE IF NOT EXISTS acme_warehouse.silver__scd.customers_history"
            ),
            "expected CREATE TABLE IF NOT EXISTS, got: {sql}"
        );
        assert!(sql.contains("valid_from"), "missing valid_from: {sql}");
        assert!(sql.contains("valid_to"), "missing valid_to: {sql}");
        assert!(sql.contains("is_current"), "missing is_current: {sql}");
        assert!(sql.contains("snapshot_id"), "missing snapshot_id: {sql}");
        assert!(
            sql.contains("WHERE 1=0"),
            "initial load should create empty table: {sql}"
        );
        assert!(
            sql.contains("FROM raw_catalog.raw__us_west__shopify.customers"),
            "should reference source: {sql}"
        );
    }

    #[test]
    fn test_initial_load_scd2_column_types() {
        let config = timestamp_config();
        let sql = generate_initial_load_sql(&config, &dialect()).unwrap();

        assert!(
            sql.contains("CAST(NULL AS TIMESTAMP) AS valid_from"),
            "valid_from should be TIMESTAMP: {sql}"
        );
        assert!(
            sql.contains("CAST(NULL AS TIMESTAMP) AS valid_to"),
            "valid_to should be TIMESTAMP: {sql}"
        );
        assert!(
            sql.contains("CAST(NULL AS BOOLEAN) AS is_current"),
            "is_current should be BOOLEAN: {sql}"
        );
        // The dialect's text type (the test dialect keeps the `VARCHAR`
        // default), not a hard-coded `STRING` that Trino refuses (#2929).
        assert!(
            sql.contains("CAST(NULL AS VARCHAR) AS snapshot_id"),
            "snapshot_id should be the dialect text type: {sql}"
        );
    }

    // -----------------------------------------------------------------------
    // Timestamp strategy tests
    // -----------------------------------------------------------------------

    #[test]
    fn test_timestamp_strategy_merge_statement() {
        let config = timestamp_config();
        let stmts = generate_snapshot_sql(&config, &dialect(), &source_columns()).unwrap();

        // Without hard deletes: MERGE + INSERT = 2 statements.
        assert_eq!(stmts.len(), 2, "expected 2 statements, got: {stmts:?}");

        let merge = &stmts[0];
        assert!(
            merge.contains("MERGE INTO acme_warehouse.silver__scd.customers_history AS target"),
            "MERGE should target history table: {merge}"
        );
        assert!(
            merge.contains("USING raw_catalog.raw__us_west__shopify.customers AS source"),
            "MERGE should use source table: {merge}"
        );
        assert!(
            merge.contains("target.\"customer_id\" = source.\"customer_id\""),
            "join should use unique_key: {merge}"
        );
        assert!(
            merge.contains("target.is_current = TRUE"),
            "should only match current rows: {merge}"
        );
        assert!(
            merge.contains("source.\"updated_at\" IS DISTINCT FROM target.\"updated_at\""),
            "timestamp strategy should compare updated_at via NULL-safe \
             IS DISTINCT FROM (bare `!=` silently drops NULL↔value \
             transitions): {merge}"
        );
        assert!(
            !merge.contains("source.updated_at != target.updated_at"),
            "bare SQL `!=` is NULL-unsafe and must not appear: {merge}"
        );
        assert!(
            merge.contains("valid_to = CURRENT_TIMESTAMP"),
            "MATCHED should close the row: {merge}"
        );
        assert!(
            merge.contains("is_current = FALSE"),
            "MATCHED should set is_current = FALSE: {merge}"
        );
    }

    #[test]
    fn test_snapshot_merge_uses_explicit_columns() {
        let config = timestamp_config();
        let duckdb = TestDialect { name: "duckdb" };
        let stmts = generate_snapshot_sql(&config, &duckdb, &source_columns()).unwrap();
        assert!(stmts[0].contains("USING raw_catalog.raw__us_west__shopify.customers AS source"));
        assert!(stmts[0].contains("INSERT (\"customer_id\", \"name\", \"updated_at\", \"valid_from\", \"valid_to\", \"is_current\", \"snapshot_id\") VALUES (source.\"customer_id\", source.\"name\", source.\"updated_at\", CURRENT_TIMESTAMP, CAST(NULL AS TIMESTAMP), TRUE, '"));
        let other = generate_snapshot_sql(&config, &dialect(), &source_columns()).unwrap();
        assert!(other[0].contains("USING raw_catalog.raw__us_west__shopify.customers AS source"));
        assert!(!other[0].contains("INSERT (*)"));
    }

    #[test]
    fn test_snapshot_merge_rejects_missing_or_reserved_source_columns() {
        let config = timestamp_config();
        let empty = generate_snapshot_sql(&config, &dialect(), &[]).unwrap_err();
        assert!(empty.to_string().contains("not found"), "{empty}");
        let reserved = generate_snapshot_sql(
            &config,
            &dialect(),
            &[
                "customer_id".into(),
                "updated_at".into(),
                "valid_from".into(),
            ],
        )
        .unwrap_err();
        assert!(reserved.to_string().contains("conflicts"), "{reserved}");
    }

    #[test]
    fn test_timestamp_strategy_insert_new_versions() {
        let config = timestamp_config();
        let stmts = generate_snapshot_sql(&config, &dialect(), &source_columns()).unwrap();
        let insert = &stmts[1];

        assert!(
            insert.starts_with("INSERT INTO acme_warehouse.silver__scd.customers_history"),
            "second statement should INSERT: {insert}"
        );
        assert!(
            insert.contains("\"valid_from\", \"valid_to\", \"is_current\", \"snapshot_id\")")
                && insert.contains("CURRENT_TIMESTAMP, CAST(NULL AS TIMESTAMP), TRUE, '"),
            "new version should have valid_from: {insert}"
        );
        assert!(
            insert.contains("CAST(NULL AS TIMESTAMP)"),
            "new version should have NULL valid_to: {insert}"
        );
        assert!(
            insert.contains(", TRUE, '"),
            "new version should be current: {insert}"
        );
        assert!(
            insert.contains("\"snapshot_id\") SELECT"),
            "new version should carry snapshot_id: {insert}"
        );
    }

    #[test]
    fn test_snapshot_id_is_hex() {
        let config = timestamp_config();
        let stmts = generate_snapshot_sql(&config, &dialect(), &source_columns()).unwrap();

        // The snapshot_id appears in the MERGE NOT MATCHED clause and in the
        // INSERT statement. Extract one instance and verify it's valid hex.
        let insert = &stmts[1];
        let marker = "CURRENT_TIMESTAMP, CAST(NULL AS TIMESTAMP), TRUE, '";
        let end_pos = insert
            .find(marker)
            .expect("should contain snapshot_id marker")
            + marker.len();
        let sid = insert[end_pos..].split('\'').next().unwrap();
        assert_eq!(
            sid.len(),
            16,
            "snapshot_id should be 16 hex chars, got: '{sid}'"
        );
        assert!(
            sid.chars().all(|c| c.is_ascii_hexdigit()),
            "snapshot_id should be hex, got: '{sid}'"
        );
    }

    #[test]
    fn test_consistent_snapshot_id_across_statements() {
        let config = timestamp_config();
        let stmts = generate_snapshot_sql(&config, &dialect(), &source_columns()).unwrap();

        // Extract snapshot_id from each statement that contains one.
        let marker = "CURRENT_TIMESTAMP, CAST(NULL AS TIMESTAMP), TRUE, '";
        let ids: Vec<&str> = stmts
            .iter()
            .filter_map(|s| {
                let start_pos = s.find(marker)? + marker.len();
                s[start_pos..].split('\'').next()
            })
            .collect();

        assert!(
            !ids.is_empty(),
            "at least the INSERT should carry a snapshot_id"
        );
        let first = ids[0];
        for id in &ids {
            assert_eq!(
                *id, first,
                "all statements should share the same snapshot_id"
            );
        }
    }

    // -----------------------------------------------------------------------
    // Check strategy tests
    // -----------------------------------------------------------------------

    #[test]
    fn test_check_strategy_change_detection() {
        let config = check_config();
        let columns = vec![
            "customer_id".into(),
            "name".into(),
            "email".into(),
            "status".into(),
        ];
        let stmts = generate_snapshot_sql(&config, &dialect(), &columns).unwrap();

        let merge = &stmts[0];
        assert!(
            merge.contains("source.\"name\" IS DISTINCT FROM target.\"name\""),
            "check strategy should use IS DISTINCT FROM for name: {merge}"
        );
        assert!(
            merge.contains("source.\"email\" IS DISTINCT FROM target.\"email\""),
            "check strategy should use IS DISTINCT FROM for email: {merge}"
        );
        assert!(
            merge.contains("source.\"status\" IS DISTINCT FROM target.\"status\""),
            "check strategy should use IS DISTINCT FROM for status: {merge}"
        );
        // Columns joined by OR.
        assert!(
            merge.contains(" OR "),
            "check columns should be ORed: {merge}"
        );
    }

    #[test]
    fn test_check_strategy_no_updated_at_reference() {
        let config = check_config();
        let columns = vec![
            "customer_id".into(),
            "name".into(),
            "email".into(),
            "status".into(),
        ];
        let stmts = generate_snapshot_sql(&config, &dialect(), &columns).unwrap();

        let merge = &stmts[0];
        assert!(
            !merge.contains("updated_at"),
            "check strategy should not reference updated_at: {merge}"
        );
    }

    #[test]
    fn test_check_strategy_empty_columns_errors() {
        let config = SnapshotConfig {
            strategy: SnapshotStrategy::Check {
                check_columns: vec![],
            },
            ..timestamp_config()
        };
        let result = generate_snapshot_sql(&config, &dialect(), &source_columns());
        assert!(result.is_err(), "empty check_columns should error");
    }

    // -----------------------------------------------------------------------
    // Multiple unique_key columns
    // -----------------------------------------------------------------------

    #[test]
    fn test_composite_unique_key() {
        let config = SnapshotConfig {
            unique_key: vec!["customer_id".into(), "region".into()],
            ..timestamp_config()
        };
        let columns = vec!["customer_id".into(), "region".into(), "updated_at".into()];
        let stmts = generate_snapshot_sql(&config, &dialect(), &columns).unwrap();
        let merge = &stmts[0];

        assert!(
            merge.contains(
                "target.\"customer_id\" = source.\"customer_id\" AND target.\"region\" = source.\"region\""
            ),
            "composite key should produce AND-joined condition: {merge}"
        );
    }

    #[test]
    fn test_composite_unique_key_in_insert() {
        let config = SnapshotConfig {
            unique_key: vec!["customer_id".into(), "region".into()],
            ..timestamp_config()
        };
        let columns = vec!["customer_id".into(), "region".into(), "updated_at".into()];
        let stmts = generate_snapshot_sql(&config, &dialect(), &columns).unwrap();
        let insert = &stmts[1];

        assert!(
            insert.contains("target.\"customer_id\" = source.\"customer_id\""),
            "INSERT join should use all key columns: {insert}"
        );
        assert!(
            insert.contains("target.\"region\" = source.\"region\""),
            "INSERT join should use all key columns: {insert}"
        );
    }

    // -----------------------------------------------------------------------
    // Hard deletes
    // -----------------------------------------------------------------------

    #[test]
    fn test_hard_deletes_enabled() {
        let config = SnapshotConfig {
            invalidate_hard_deletes: true,
            ..timestamp_config()
        };
        let stmts = generate_snapshot_sql(&config, &dialect(), &source_columns()).unwrap();

        // With hard deletes: MERGE + INSERT + UPDATE = 3 statements.
        assert_eq!(stmts.len(), 3, "expected 3 statements with hard deletes");

        let invalidate = &stmts[2];
        assert!(
            invalidate.starts_with("UPDATE acme_warehouse.silver__scd.customers_history"),
            "third statement should UPDATE: {invalidate}"
        );
        assert!(
            invalidate.contains("valid_to = CURRENT_TIMESTAMP"),
            "should close deleted rows: {invalidate}"
        );
        assert!(
            invalidate.contains("is_current = FALSE"),
            "should mark as not current: {invalidate}"
        );
        assert!(
            invalidate.contains("NOT EXISTS"),
            "should check source existence: {invalidate}"
        );
    }

    #[test]
    fn test_hard_deletes_disabled() {
        let config = SnapshotConfig {
            invalidate_hard_deletes: false,
            ..timestamp_config()
        };
        let stmts = generate_snapshot_sql(&config, &dialect(), &source_columns()).unwrap();

        // Without hard deletes: MERGE + INSERT = 2 statements.
        assert_eq!(stmts.len(), 2, "expected 2 statements without hard deletes");
    }

    // -----------------------------------------------------------------------
    // Error cases
    // -----------------------------------------------------------------------

    #[test]
    fn test_empty_unique_key_errors() {
        let config = SnapshotConfig {
            unique_key: vec![],
            ..timestamp_config()
        };
        let result = generate_snapshot_sql(&config, &dialect(), &source_columns());
        assert!(
            matches!(result, Err(SqlGenError::MergeNoKey)),
            "empty unique_key should error"
        );
    }

    #[test]
    fn test_unresolved_unique_key_rejected() {
        let config = SnapshotConfig {
            unique_key: vec!["id; DROP TABLE".into()],
            ..timestamp_config()
        };
        let result = generate_snapshot_sql(&config, &dialect(), &source_columns());
        assert!(result.unwrap_err().to_string().contains("not found"));
    }

    #[test]
    fn test_unresolved_updated_at_rejected() {
        let config = SnapshotConfig {
            strategy: SnapshotStrategy::Timestamp {
                updated_at: "col; DROP TABLE".into(),
            },
            ..timestamp_config()
        };
        let result = generate_snapshot_sql(&config, &dialect(), &source_columns());
        assert!(result.unwrap_err().to_string().contains("not found"));
    }

    #[test]
    fn test_unresolved_check_column_rejected() {
        let config = SnapshotConfig {
            strategy: SnapshotStrategy::Check {
                check_columns: vec!["ok_col".into(), "bad col".into()],
            },
            ..timestamp_config()
        };
        let result = generate_snapshot_sql(&config, &dialect(), &source_columns());
        assert!(result.unwrap_err().to_string().contains("not found"));
    }

    #[test]
    fn test_unsafe_source_table_rejected() {
        let config = SnapshotConfig {
            source: SourceRef {
                catalog: "cat; DROP TABLE".into(),
                schema: "sch".into(),
                table: "tbl".into(),
            },
            ..timestamp_config()
        };
        let result = generate_snapshot_sql(&config, &dialect(), &source_columns());
        assert!(result.is_err(), "unsafe source catalog should be rejected");
    }

    // -----------------------------------------------------------------------
    // from_pipeline_config
    // -----------------------------------------------------------------------

    #[test]
    fn test_from_pipeline_config() {
        use crate::config::{
            ChecksConfig, ExecutionConfig, SnapshotPipelineConfig, SnapshotSourceConfig,
            SnapshotTargetConfig,
        };

        let pipeline_cfg = SnapshotPipelineConfig {
            unique_key: vec!["order_id".into()],
            updated_at: "modified_at".into(),
            invalidate_hard_deletes: true,
            source: SnapshotSourceConfig {
                region: None,
                adapter: "default".into(),
                catalog: "src_cat".into(),
                schema: "src_sch".into(),
                table: "orders".into(),
            },
            target: SnapshotTargetConfig {
                region: None,
                adapter: "default".into(),
                catalog: "tgt_cat".into(),
                schema: "tgt_sch".into(),
                table: "orders_history".into(),
                governance: Default::default(),
            },
            checks: ChecksConfig::default(),
            execution: ExecutionConfig::default(),
            depends_on: vec![],
            schedule: None,
        };

        let config = SnapshotConfig::from_pipeline_config(&pipeline_cfg);

        assert_eq!(config.source.catalog, "src_cat");
        assert_eq!(config.source.schema, "src_sch");
        assert_eq!(config.source.table, "orders");
        assert_eq!(config.target.catalog, "tgt_cat");
        assert_eq!(config.target.schema, "tgt_sch");
        assert_eq!(config.target.table, "orders_history");
        assert_eq!(config.unique_key, vec!["order_id"]);
        assert!(config.invalidate_hard_deletes);
        assert_eq!(
            config.strategy,
            SnapshotStrategy::Timestamp {
                updated_at: "modified_at".into()
            }
        );
    }
}
