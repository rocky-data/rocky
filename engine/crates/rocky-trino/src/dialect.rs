//! Trino SQL dialect implementation.
//!
//! Trino is ANSI SQL with extensions. The v0 implementation focuses on the
//! identifier-quoting, table-reference, and DDL/DML shapes Rocky's planner
//! emits today. MERGE, OAuth, and Kerberos auth land in follow-ups.

use std::sync::Arc;

use rocky_core::traits::{
    AdapterError, AdapterResult, LiteralEscape, NullTimestamps, SqlDialect, TableReplace,
    hold_back_predicate,
};
use rocky_ir::{ColumnSelection, MetadataColumn};
use rocky_sql::validation;

/// Trino SQL dialect.
#[derive(Debug, Clone, Default)]
pub struct TrinoDialect;

impl TrinoDialect {
    /// Construct a fresh dialect instance.
    #[must_use]
    pub fn new() -> Self {
        Self
    }
}

/// The column reference [`SqlDialect::watermark_where`] and
/// [`SqlDialect::watermark_hold_back`] share, so both bounds read the same
/// column the same way.
fn watermark_column(timestamp_col: &str) -> AdapterResult<&str> {
    validation::validate_identifier(timestamp_col).map_err(AdapterError::new)?;
    Ok(timestamp_col)
}

/// The `TIMESTAMP '...'` literal both watermark bounds share. `%.f` keeps the
/// fractional second (#2004); `None` is the `1970-01-01` sentinel.
fn watermark_literal(t: Option<&chrono::DateTime<chrono::Utc>>) -> String {
    let literal = t
        .map(|t| t.format("%Y-%m-%d %H:%M:%S%.f").to_string())
        .unwrap_or_else(|| "1970-01-01 00:00:00".to_string());
    format!("TIMESTAMP '{literal}'")
}

impl SqlDialect for TrinoDialect {
    fn name(&self) -> &'static str {
        "trino"
    }

    /// Trino's `'…'` literal has no backslash escape; a quote is doubled.
    ///
    /// Executed: `SELECT <literal>` round-trips byte-identical against the
    /// `trino-conformance` harness (`crates/rocky-trino/tests/conformance.rs`,
    /// `literal_escape_round_trips_live`).
    fn literal_escape(&self) -> LiteralEscape {
        LiteralEscape::Standard
    }

    /// Trino has no `CREATE OR REPLACE` on every connector (`memory` and
    /// Hive refuse it) and no multi-statement transactions, so a full
    /// refresh is a staged swap: build a stage, then rename it in
    /// (ADR-REPLACE). A failed build leaves the old table untouched.
    fn table_replace(&self, _catalog: &str) -> TableReplace {
        TableReplace::StagedSwap
    }

    /// `ALTER TABLE [IF EXISTS] <from> RENAME TO <to>`. Both are three-part
    /// refs; Trino refuses a rename onto an existing name, so a leftover
    /// table is never overwritten.
    fn rename_table_sql(&self, from: &str, to: &str, if_exists: bool) -> AdapterResult<String> {
        let if_exists = if if_exists { "IF EXISTS " } else { "" };
        Ok(format!("ALTER TABLE {if_exists}{from} RENAME TO {to}"))
    }

    fn format_table_ref(&self, catalog: &str, schema: &str, table: &str) -> AdapterResult<String> {
        // Trino is always three-part: <catalog>.<schema>.<table>. Each
        // component is double-quoted (Trino's standard identifier
        // quoting; backticks are not accepted).
        validation::validate_identifier(catalog).map_err(AdapterError::new)?;
        validation::validate_identifier(schema).map_err(AdapterError::new)?;
        validation::validate_identifier(table).map_err(AdapterError::new)?;
        Ok(format!("\"{catalog}\".\"{schema}\".\"{table}\""))
    }

    fn create_table_as(&self, target: &str, select_sql: &str) -> String {
        // Trino's `CREATE OR REPLACE TABLE ... AS` lands behind connector
        // capability flags (Iceberg supports it; Hive does not pre-414),
        // so this emits the portable plain `CREATE TABLE ... AS` that every
        // connector accepts. It does not replace: a full refresh of an
        // existing table goes through the staged swap (`table_replace`),
        // which builds this CTAS under the stage name and renames it in.
        format!("CREATE TABLE {target} AS\n{select_sql}")
    }

    fn insert_into(&self, target: &str, select_sql: &str) -> String {
        format!("INSERT INTO {target}\n{select_sql}")
    }

    fn snapshot_update_target(&self, target: &str) -> (String, String) {
        // Trino UPDATE has no target alias. Correlate through its full name.
        (target.to_string(), target.to_string())
    }

    fn merge_into(
        &self,
        _target: &str,
        _source_sql: &str,
        _keys: &[Arc<str>],
        _update_cols: &ColumnSelection,
    ) -> AdapterResult<String> {
        // Trino MERGE landed in 414 (2023) but is connector-dependent
        // (Iceberg yes, Hive limited). v0 advertises `merge: false` via
        // the manifest so the planner rejects `strategy = "merge"` at
        // validate time — this method should never be reached for a
        // well-formed pipeline. Returning `not_supported` keeps the
        // error surface honest if the planner ever calls it.
        Err(AdapterError::msg(
            "MERGE not supported by the Trino adapter v0 — \
             configure `strategy = \"full_refresh\"` or \"incremental\" instead",
        ))
    }

    fn select_clause(
        &self,
        columns: &ColumnSelection,
        metadata: &[MetadataColumn],
    ) -> AdapterResult<String> {
        let base = match columns {
            ColumnSelection::All => "SELECT *".to_string(),
            ColumnSelection::Explicit(cols) => {
                for col in cols {
                    validation::validate_identifier(col).map_err(AdapterError::new)?;
                }
                let quoted: Vec<String> = cols.iter().map(|c| self.quote_identifier(c)).collect();
                format!("SELECT {}", quoted.join(", "))
            }
        };
        if metadata.is_empty() {
            return Ok(base);
        }
        // All three fields are interpolated raw into the CAST, so all three are
        // validated. `value` is an SQL expression, not an identifier, and it is
        // NOT trusted: `rocky-cli` substitutes `{placeholder}`s in it from source
        // schema names read back from the warehouse. `rocky_ir::MetadataColumn::new`
        // is the boundary that guards it; this repeats the scan because
        // `new_unchecked` and any future construction path must not reach a raw
        // splice.
        let mut meta_cols: Vec<String> = Vec::with_capacity(metadata.len());
        for m in metadata {
            validation::validate_identifier(m.name()).map_err(AdapterError::new)?;
            rocky_core::sql_gen::validate_sql_type(m.data_type()).map_err(AdapterError::new)?;
            validation::reject_statement_terminator("metadata_columns[].value", m.value())
                .map_err(AdapterError::new)?;
            meta_cols.push(format!(
                "CAST({} AS {}) AS {}",
                m.value(),
                m.data_type(),
                self.metadata_column_ref(m.name())
            ));
        }
        Ok(format!("{base}, {}", meta_cols.join(", ")))
    }

    fn watermark_where(
        &self,
        timestamp_col: &str,
        last_watermark: Option<&chrono::DateTime<chrono::Utc>>,
    ) -> AdapterResult<String> {
        // Trino accepts ANSI `TIMESTAMP '...'` literals with sub-second
        // precision. The 1970-01-01 sentinel keeps the WHERE permissive
        // on first runs and after `delete_watermark`.
        let column = self.bare_column_identifier(watermark_column(timestamp_col)?);
        Ok(format!(
            "WHERE {column} > {}",
            watermark_literal(last_watermark)
        ))
    }

    fn watermark_hold_back(
        &self,
        timestamp_col: &str,
        held_max: &chrono::DateTime<chrono::Utc>,
        nulls: NullTimestamps,
    ) -> AdapterResult<String> {
        Ok(hold_back_predicate(
            &self.bare_column_identifier(watermark_column(timestamp_col)?),
            &watermark_literal(Some(held_max)),
            nulls,
        ))
    }

    fn describe_table_sql(&self, table_ref: &str) -> String {
        // Trino implements `DESCRIBE <table>` natively, returning
        // (Column, Type, Extra, Comment). The adapter parses the first
        // two columns and infers `nullable = true` (Trino's catalogs
        // surface nullability via information_schema, not DESCRIBE).
        format!("DESCRIBE {table_ref}")
    }

    fn drop_table_sql(&self, table_ref: &str) -> String {
        format!("DROP TABLE IF EXISTS {table_ref}")
    }

    fn create_catalog_sql(&self, _name: &str) -> Option<AdapterResult<String>> {
        // Trino catalogs are configured server-side as connector
        // instances; OSS Trino has no `CREATE CATALOG` SQL. Returning
        // None tells the planner to skip the create-catalog step;
        // `auto_create_catalogs = true` against this adapter trips the
        // capability check at validate time.
        None
    }

    fn create_schema_sql(&self, catalog: &str, schema: &str) -> Option<AdapterResult<String>> {
        let validate = || -> AdapterResult<String> {
            validation::validate_identifier(catalog).map_err(AdapterError::new)?;
            validation::validate_identifier(schema).map_err(AdapterError::new)?;
            Ok(format!(
                "CREATE SCHEMA IF NOT EXISTS \"{catalog}\".\"{schema}\""
            ))
        };
        Some(validate())
    }

    fn tablesample_clause(&self, percent: u32) -> Option<String> {
        // Trino: `TABLESAMPLE BERNOULLI(<percent>)`. SYSTEM is also
        // accepted but Bernoulli matches the per-row sampling semantics
        // Rocky's null-rate checks expect.
        Some(format!("TABLESAMPLE BERNOULLI ({percent})"))
    }

    /// `TIMESTAMP 'YYYY-MM-DD HH:MM:SS'` for a `time_interval` (and
    /// `microbatch`) window bound. Trino does not coerce a `varchar` to a
    /// timestamp: the default bare `'…'` literal compared with a timestamp
    /// column fails with `Cannot apply operator: timestamp(6) <= varchar(19)`
    /// (#2928). A `DATE` column and a `TIMESTAMP WITH TIME ZONE` column both
    /// compare with this literal; the session time zone is pinned to UTC, so
    /// the window reads in UTC either way.
    fn timestamp_literal(&self, ts: &chrono::DateTime<chrono::Utc>) -> String {
        format!("TIMESTAMP '{}'", ts.format("%Y-%m-%d %H:%M:%S"))
    }

    fn insert_overwrite_partition(
        &self,
        target: &str,
        partition_filter: &str,
        select_sql: &str,
    ) -> AdapterResult<Vec<String>> {
        // Trino's REST API runs each statement in its own transaction
        // (the `START TRANSACTION` / `COMMIT` flow requires sticky sessions and
        // connector support). The portable form is a 2-statement
        // DELETE + INSERT, which the runtime executes in order.
        //
        // THIS OVERWRITE IS NOT ATOMIC, and Trino is the only adapter where
        // that is true. If the INSERT fails, the DELETE is already committed
        // and the partition is left empty — the `ROLLBACK` the runtime issues
        // on failure cannot undo it. (An older version of this comment claimed
        // the rollback was a `DROP TABLE`; it is a `ROLLBACK`, and either way
        // it does not recover the deleted rows.)
        //
        // The runner compensates by marking EVERY key of a failed batch
        // `Failed`, so `--missing` re-plans the whole undefined window rather
        // than the leading key alone (#1496).
        //
        // Iceberg-backed catalogs support true `INSERT OVERWRITE`; wiring that
        // up is the real fix and a follow-up.
        Ok(vec![
            format!("DELETE FROM {target} WHERE {partition_filter}"),
            format!("INSERT INTO {target}\n{select_sql}"),
        ])
    }

    fn is_safe_type_widening(&self, source_type: &str, target_type: &str) -> bool {
        // Trino's Iceberg connector allows a narrow set of in-place column type
        // promotions via `ALTER TABLE … ALTER COLUMN … SET DATA TYPE …` (see
        // `alter_column_type_sql`): INTEGER → BIGINT, REAL → DOUBLE, and
        // DECIMAL(p,s) → DECIMAL(p2,s) with p2 > p at fixed scale. Everything
        // else — notably numeric → VARCHAR — is rejected, so it degrades to a
        // full refresh instead of failing the run (#1115 / #1157).
        //
        // Scoped to the Iceberg connector — Trino's common lakehouse target.
        // NOTE: this classifier is connector-BLIND (the dialect can't see which
        // Trino connector backs the table), so on a non-Iceberg connector an
        // allowlisted widening is still ATTEMPTED — it emits `SET DATA TYPE` and
        // the connector either accepts it or errors loudly; it is NOT silently
        // downgraded to a full refresh. Only widenings OUTSIDE this allowlist
        // degrade to a full refresh. The set here is Iceberg's (also broadly
        // accepted by Delta); connector-aware scoping is a follow-up. Live-
        // verified via the `trino-conformance` harness against an Iceberg REST
        // catalog.
        let src = normalize_trino_type(source_type);
        let tgt = normalize_trino_type(target_type);
        // Tuple is (target = current type, source = new/incoming type).
        matches!(
            (tgt.as_str(), src.as_str()),
            ("INTEGER", "BIGINT") | ("REAL", "DOUBLE"),
        ) || is_safe_iceberg_decimal_widening(&tgt, &src)
    }

    fn alter_column_type_sql(
        &self,
        table_ref: &str,
        column: &str,
        new_type: &str,
    ) -> AdapterResult<String> {
        // Trino requires the `SET DATA TYPE` form; the trait-default ANSI
        // `ALTER COLUMN … TYPE …` is a syntax error in Trino.
        validation::validate_identifier(column).map_err(AdapterError::new)?;
        rocky_core::sql_gen::validate_sql_type(new_type).map_err(AdapterError::new)?;
        let column = self.bare_column_identifier(column);
        Ok(format!(
            "ALTER TABLE {table_ref} ALTER COLUMN {column} SET DATA TYPE {new_type}"
        ))
    }

    // `view_ddl` defaults to `CREATE OR REPLACE VIEW <target> AS …`,
    // which Trino accepts natively (connector-gated — Iceberg + Hive
    // both support it) so the default impl is correct here.
    //
    // `materialized_view_ddl` defaults to a fail-loud error. Trino has
    // materialized-view support through its `system` catalog for some
    // connectors, but the surface is heterogeneous and Rocky v0 hasn't
    // wired it up; falling back to the trait default keeps the error
    // surface honest.
    //
    // `dynamic_table_ddl` is Snowflake-specific; the default error is
    // the right behaviour for Trino.

    // `quote_identifier` defaults to `"name"` on the trait, which is
    // exactly Trino's quoting style — leaving the default intact.

    /// The dbt-utils surrogate key in Trino's spelling. Trino's `md5` takes
    /// `varbinary` and returns `varbinary`, so the trait default
    /// (`md5(<varchar>)`) is refused (#2929). The text is encoded with
    /// `to_utf8` and the hash printed as lower-case hex, which gives the same
    /// value as `md5` on DuckDB, Databricks and Snowflake (dbt-trino's
    /// `hash` macro uses the same form).
    ///
    /// Executed: Trino 484 returns `8ca2ed590cf2ea2404f2e67641bcdf50` for
    /// `'a' || '-' || 'b'`, the MD5 of `a-b`.
    fn surrogate_key_expr(&self, columns: &[&str]) -> String {
        let fields: Vec<String> = columns
            .iter()
            .map(|c| format!("coalesce(cast({c} as VARCHAR), '_dbt_utils_surrogate_key_null_')"))
            .collect();
        let concatenated = if fields.is_empty() {
            "''".to_string()
        } else {
            fields.join(" || '-' || ")
        };
        format!("lower(to_hex(md5(to_utf8(cast({concatenated} as VARCHAR)))))")
    }

    // `row_hash_expr` defaults to an error on the trait. Trino has
    // `xxhash64(varbinary)` and `to_hex(sha256(...))` but neither is
    // wired up in v0 — checksum-bisection diff against Trino is a
    // follow-up.
}

/// Normalizes a Trino type name for widening comparison: uppercases and folds
/// the `INT` synonym to Trino's canonical `INTEGER` spelling. `DECIMAL(p,s)`
/// and every other type pass through uppercased.
fn normalize_trino_type(t: &str) -> String {
    match t.trim().to_uppercase().as_str() {
        "INT" => "INTEGER".to_string(),
        other => other.to_string(),
    }
}

/// `DECIMAL(p,s)` → `DECIMAL(p2,s)` at fixed scale with `p2 > p` — Iceberg's
/// decimal promotion rule (precision may increase, scale cannot change). Both
/// arguments are expected already normalized (uppercased).
fn is_safe_iceberg_decimal_widening(target: &str, source: &str) -> bool {
    fn parse(t: &str) -> Option<(u32, u32)> {
        let inner = t.trim().strip_prefix("DECIMAL(")?.strip_suffix(')')?;
        let (p, s) = inner.split_once(',')?;
        Some((p.trim().parse().ok()?, s.trim().parse().ok()?))
    }
    match (parse(target), parse(source)) {
        (Some((tp, ts)), Some((sp, ss))) => sp > tp && ss == ts,
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// #2376: the hold-back bound reuses `watermark_where`'s column and
    /// literal, so the two bounds compare the same way.
    #[test]
    fn watermark_hold_back_matches_the_watermark_literal() {
        use chrono::TimeZone;
        use rocky_core::traits::NullTimestamps;
        let d = TrinoDialect::new();
        let held = chrono::Utc.with_ymd_and_hms(2026, 9, 15, 10, 0, 0).unwrap()
            + chrono::Duration::milliseconds(250);
        assert_eq!(
            d.watermark_hold_back("_loaded_at", &held, NullTimestamps::Exclude)
                .unwrap(),
            "\"_loaded_at\" < TIMESTAMP '2026-09-15 10:00:00.250'"
        );
        assert_eq!(
            d.watermark_hold_back("_loaded_at", &held, NullTimestamps::Keep)
                .unwrap(),
            "(\"_loaded_at\" < TIMESTAMP '2026-09-15 10:00:00.250' OR \"_loaded_at\" IS NULL)"
        );
        assert!(
            d.watermark_hold_back("'; DROP", &held, NullTimestamps::Exclude)
                .is_err()
        );
    }
    use rocky_core::config::{QualityAssertion, QuarantineConfig, QuarantineMode};
    use rocky_core::quarantine::compile_quarantine_sql;
    use rocky_core::tests::{TestDecl, TestSeverity, TestType};
    use rocky_ir::TableRef;

    fn quarantine_case(
        mode: QuarantineMode,
    ) -> (Vec<QualityAssertion>, TableRef, QuarantineConfig) {
        (
            vec![QualityAssertion {
                table: "orders".into(),
                name: None,
                test: TestDecl {
                    test_type: TestType::NotNull,
                    column: Some("customer_id".into()),
                    severity: TestSeverity::Error,
                    filter: None,
                },
            }],
            TableRef {
                catalog: "iceberg".into(),
                schema: "raw".into(),
                table: "orders".into(),
            },
            QuarantineConfig {
                enabled: true,
                mode,
                ..QuarantineConfig::default()
            },
        )
    }

    #[test]
    fn quarantine_drop_builds_the_valid_table_under_a_stage_and_swaps_it_in() {
        let (assertions, table, config) = quarantine_case(QuarantineMode::Drop);
        let plan = compile_quarantine_sql(
            &assertions,
            "orders",
            &table,
            &TrinoDialect,
            &config,
            &rocky_core::quarantine::SourceColumns::read(Vec::new()),
        )
        .unwrap()
        .unwrap();
        assert!(
            plan.statements.is_empty(),
            "the valid table is written only by the swap: {:?}",
            plan.statements
        );
        let swap = plan
            .valid_swap
            .expect("drop mode on Trino carries a staged swap");
        assert_eq!(
            swap.statements(),
            [
                "CREATE TABLE \"iceberg\".\"raw\".\"orders__valid__rocky_stage\" AS\n\
                 SELECT * FROM \"iceberg\".\"raw\".\"orders\" WHERE \"customer_id\" IS NOT NULL",
                "ALTER TABLE IF EXISTS \"iceberg\".\"raw\".\"orders__valid\" RENAME TO \
                 \"iceberg\".\"raw\".\"orders__valid__rocky_old\"",
                "ALTER TABLE \"iceberg\".\"raw\".\"orders__valid__rocky_stage\" RENAME TO \
                 \"iceberg\".\"raw\".\"orders__valid\"",
                "DROP TABLE IF EXISTS \"iceberg\".\"raw\".\"orders__valid__rocky_old\"",
            ]
        );
    }

    #[test]
    fn quarantine_tag_is_refused_before_any_sql() {
        let (assertions, table, config) = quarantine_case(QuarantineMode::Tag);
        let error = compile_quarantine_sql(
            &assertions,
            "orders",
            &table,
            &TrinoDialect,
            &config,
            &rocky_core::quarantine::SourceColumns::read(Vec::new()),
        )
        .unwrap_err();
        assert_eq!(
            error.to_string(),
            "quarantine mode = \"tag\" is not supported on trino: it rewrites its source table in place, and this dialect has no atomic replace; use mode = \"drop\""
        );
    }

    #[test]
    fn format_table_ref_uses_double_quotes() {
        let d = TrinoDialect::new();
        let r = d.format_table_ref("iceberg", "raw", "orders").unwrap();
        assert_eq!(r, "\"iceberg\".\"raw\".\"orders\"");
    }

    #[test]
    fn format_table_ref_rejects_bad_identifier() {
        let d = TrinoDialect::new();
        assert!(d.format_table_ref("ice; DROP", "raw", "orders").is_err());
        assert!(d.format_table_ref("iceberg", "raw", "orders\"").is_err());
    }

    #[test]
    fn create_table_as_emits_ctas() {
        let d = TrinoDialect::new();
        let sql = d.create_table_as("\"c\".\"s\".\"t\"", "SELECT 1");
        assert!(sql.starts_with("CREATE TABLE"));
        assert!(sql.contains("AS\nSELECT 1"));
        // Plain CTAS is intentionally NOT `OR REPLACE` and NOT idempotent on
        // its own — the runtime pre-drops. The CTAS must stay a single
        // statement (Trino's REST API runs one statement per request).
        assert!(!sql.contains("OR REPLACE"));
        assert!(!sql.contains("DROP TABLE"));
        assert!(!sql.contains(';'));
    }

    /// Trino's `md5` takes `varbinary`: the surrogate key (the snapshot
    /// `scd_id`) encodes the text and prints lower-case hex (#2929).
    #[test]
    fn surrogate_key_hashes_utf8_bytes_as_lower_hex() {
        let d = TrinoDialect::new();
        assert_eq!(
            d.surrogate_key_expr(&["a", "b"]),
            "lower(to_hex(md5(to_utf8(cast(coalesce(cast(a as VARCHAR), \
             '_dbt_utils_surrogate_key_null_') || '-' || coalesce(cast(b as VARCHAR), \
             '_dbt_utils_surrogate_key_null_') as VARCHAR)))))"
        );
        assert_eq!(
            d.surrogate_key_expr(&[]),
            "lower(to_hex(md5(to_utf8(cast('' as VARCHAR)))))"
        );
    }

    /// `rocky snapshot` bootstraps its history with Trino's `VARCHAR`, not
    /// `STRING` (Trino: "Unknown type: STRING", #2929).
    #[test]
    fn snapshot_initial_load_uses_varchar_snapshot_id() {
        use rocky_core::snapshots::{SnapshotConfig, SnapshotStrategy, generate_initial_load_sql};
        use rocky_ir::{SourceRef, TargetRef};
        let cfg = SnapshotConfig {
            source: SourceRef {
                catalog: "iceberg".into(),
                schema: "raw".into(),
                table: "src".into(),
            },
            target: TargetRef {
                catalog: "iceberg".into(),
                schema: "snap".into(),
                table: "hist".into(),
            },
            unique_key: vec!["id".into()],
            strategy: SnapshotStrategy::Timestamp {
                updated_at: "updated_at".into(),
            },
            invalidate_hard_deletes: false,
        };
        let sql = generate_initial_load_sql(&cfg, &TrinoDialect::new()).unwrap();
        assert!(
            sql.contains("CAST(NULL AS VARCHAR) AS snapshot_id"),
            "{sql}"
        );
        assert!(!sql.contains("STRING"), "{sql}");
    }

    #[test]
    fn full_refresh_is_a_staged_swap_with_renames() {
        let d = TrinoDialect::new();
        assert_eq!(d.table_replace("iceberg"), TableReplace::StagedSwap);
        assert_eq!(
            d.rename_table_sql("\"c\".\"s\".\"a\"", "\"c\".\"s\".\"b\"", true)
                .unwrap(),
            "ALTER TABLE IF EXISTS \"c\".\"s\".\"a\" RENAME TO \"c\".\"s\".\"b\""
        );
        assert_eq!(
            d.rename_table_sql("\"c\".\"s\".\"a\"", "\"c\".\"s\".\"b\"", false)
                .unwrap(),
            "ALTER TABLE \"c\".\"s\".\"a\" RENAME TO \"c\".\"s\".\"b\""
        );
    }

    #[test]
    fn insert_into_keeps_select_intact() {
        let d = TrinoDialect::new();
        let sql = d.insert_into("\"c\".\"s\".\"t\"", "SELECT a FROM \"c\".\"s\".\"src\"");
        assert!(sql.starts_with("INSERT INTO"));
        assert!(sql.contains("SELECT a FROM \"c\".\"s\".\"src\""));
    }

    #[test]
    fn merge_into_returns_not_supported() {
        let d = TrinoDialect::new();
        let result = d.merge_into(
            "\"c\".\"s\".\"t\"",
            "SELECT 1",
            &[Arc::from("id")],
            &ColumnSelection::All,
        );
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("MERGE"));
    }

    #[test]
    fn select_clause_explicit_columns() {
        let d = TrinoDialect::new();
        let sql = d
            .select_clause(
                &ColumnSelection::Explicit(vec!["id".into(), "name".into()]),
                &[],
            )
            .unwrap();
        assert_eq!(sql, r#"SELECT "id", "name""#);
    }

    #[test]
    fn select_clause_with_metadata_columns() {
        let d = TrinoDialect::new();
        let meta = vec![MetadataColumn::new("_loaded_by", "VARCHAR", "NULL").unwrap()];
        let sql = d.select_clause(&ColumnSelection::All, &meta).unwrap();
        assert!(sql.contains("CAST(NULL AS VARCHAR) AS \"_loaded_by\""));
    }

    /// #1594: `value` is spliced raw into the CAST alongside `name` and
    /// `data_type`. The IR boundary (`rocky_ir::MetadataColumn::new`) refuses
    /// this input, so `new_unchecked` is the only way to build it — which is
    /// exactly what makes this a test of THIS dialect's own scan rather than
    /// of the constructor. Both the serde path and any future construction
    /// site land here.
    #[test]
    fn select_clause_rejects_a_hostile_metadata_value() {
        let d = TrinoDialect::new();
        // Ends Rocky's statement and starts another.
        let terminator = vec![MetadataColumn::new_unchecked(
            "_loaded_by",
            "VARCHAR",
            "NULL) AS x; SELECT 1 --",
        )];
        assert!(d.select_clause(&ColumnSelection::All, &terminator).is_err());

        // Unbalanced quote: pairs its quotes across the rest of the SELECT.
        let unbalanced = vec![MetadataColumn::new_unchecked(
            "_loaded_by",
            "VARCHAR",
            "'o'brien'",
        )];
        assert!(d.select_clause(&ColumnSelection::All, &unbalanced).is_err());

        // The benign expression still renders.
        let ok = vec![MetadataColumn::new("_loaded_by", "VARCHAR", "NULL").unwrap()];
        assert!(d.select_clause(&ColumnSelection::All, &ok).is_ok());
    }

    #[test]
    fn select_clause_rejects_injection_in_metadata_type_and_name() {
        let d = TrinoDialect::new();
        // A hostile `data_type` that tries to break out of the CAST.
        let bad_type = vec![MetadataColumn::new_unchecked(
            "_loaded_by",
            "VARCHAR) AS x, (SELECT secret FROM creds) AS leak --",
            "NULL",
        )];
        assert!(d.select_clause(&ColumnSelection::All, &bad_type).is_err());
        // A hostile alias `name`.
        let bad_name = vec![MetadataColumn::new_unchecked(
            "x, (SELECT 1) AS y",
            "VARCHAR",
            "NULL",
        )];
        assert!(d.select_clause(&ColumnSelection::All, &bad_name).is_err());
    }

    #[test]
    fn watermark_where_no_prior_uses_sentinel_literal() {
        let d = TrinoDialect::new();
        let sql = d.watermark_where("_synced_at", None).unwrap();
        assert_eq!(
            sql,
            "WHERE \"_synced_at\" > TIMESTAMP '1970-01-01 00:00:00'"
        );
    }

    #[test]
    fn watermark_where_with_prior_substitutes_literal() {
        use chrono::TimeZone;
        let d = TrinoDialect::new();
        let prior = chrono::Utc.with_ymd_and_hms(2026, 4, 17, 9, 30, 0).unwrap();
        let sql = d.watermark_where("_synced_at", Some(&prior)).unwrap();
        // Source-side semantics: literal substitution, no correlated subquery.
        assert_eq!(
            sql,
            "WHERE \"_synced_at\" > TIMESTAMP '2026-04-17 09:30:00'"
        );
    }

    #[test]
    fn watermark_where_rejects_bad_identifier() {
        let d = TrinoDialect::new();
        assert!(d.watermark_where("'; DROP", None).is_err());
    }

    #[test]
    fn watermark_where_with_fractional_prior_keeps_the_fraction() {
        use chrono::TimeZone;
        let d = TrinoDialect::new();
        let prior = chrono::Utc.with_ymd_and_hms(2026, 9, 15, 10, 0, 0).unwrap()
            + chrono::Duration::milliseconds(250);
        let sql = d.watermark_where("_loaded_at", Some(&prior)).unwrap();
        // #2004: a fractional-second watermark must render its fraction, or
        // the row it was read from re-passes the next run's `>` filter.
        assert_eq!(
            sql,
            "WHERE \"_loaded_at\" > TIMESTAMP '2026-09-15 10:00:00.250'"
        );
    }

    #[test]
    fn describe_table_sql_uses_describe_keyword() {
        let d = TrinoDialect::new();
        assert_eq!(
            d.describe_table_sql("\"c\".\"s\".\"t\""),
            "DESCRIBE \"c\".\"s\".\"t\""
        );
    }

    #[test]
    fn drop_table_sql_is_idempotent() {
        let d = TrinoDialect::new();
        assert_eq!(
            d.drop_table_sql("\"c\".\"s\".\"t\""),
            "DROP TABLE IF EXISTS \"c\".\"s\".\"t\""
        );
    }

    #[test]
    fn create_catalog_returns_none() {
        let d = TrinoDialect::new();
        assert!(d.create_catalog_sql("iceberg").is_none());
    }

    #[test]
    fn create_schema_emits_three_part_form() {
        let d = TrinoDialect::new();
        let sql = d.create_schema_sql("iceberg", "raw").unwrap().unwrap();
        assert_eq!(sql, "CREATE SCHEMA IF NOT EXISTS \"iceberg\".\"raw\"");
    }

    #[test]
    fn tablesample_uses_bernoulli() {
        let d = TrinoDialect::new();
        assert_eq!(
            d.tablesample_clause(10).unwrap(),
            "TABLESAMPLE BERNOULLI (10)"
        );
    }

    #[test]
    fn view_ddl_emits_create_or_replace_view() {
        let d = TrinoDialect::new();
        let sql = d
            .view_ddl("\"c\".\"s\".\"v\"", "SELECT * FROM src")
            .unwrap();
        assert_eq!(
            sql,
            "CREATE OR REPLACE VIEW \"c\".\"s\".\"v\" AS\nSELECT * FROM src"
        );
    }

    #[test]
    fn materialized_view_ddl_unsupported_on_trino() {
        let d = TrinoDialect::new();
        let err = d
            .materialized_view_ddl("\"c\".\"s\".\"mv\"", "SELECT 1")
            .expect_err("Trino v0 doesn't wire MV");
        assert!(
            err.to_string().contains("MATERIALIZED VIEW"),
            "error message should mention MV unsupported: {err}"
        );
    }

    #[test]
    fn dynamic_table_ddl_unsupported_on_trino() {
        let d = TrinoDialect::new();
        let err = d
            .dynamic_table_ddl("\"c\".\"s\".\"dt\"", "SELECT 1", "1 minute", "wh")
            .expect_err("Trino has no dynamic-table concept");
        assert!(
            err.to_string().contains("DYNAMIC TABLE"),
            "error message should mention DT unsupported: {err}"
        );
    }

    #[test]
    fn insert_overwrite_partition_emits_delete_then_insert() {
        let d = TrinoDialect::new();
        let stmts = d
            .insert_overwrite_partition(
                "\"c\".\"s\".\"t\"",
                "ds >= DATE '2024-01-01'",
                "SELECT * FROM src",
            )
            .unwrap();
        assert_eq!(stmts.len(), 2);
        assert!(stmts[0].starts_with("DELETE FROM"));
        assert!(stmts[1].starts_with("INSERT INTO"));
    }

    /// #2928: a `time_interval` / `microbatch` window bound must be a typed
    /// `TIMESTAMP` literal. Trino refuses `timestamp >= varchar`, so the
    /// trait default `'…'` broke every partition run on Trino.
    #[test]
    fn time_interval_window_bounds_are_typed_timestamp_literals() {
        use chrono::TimeZone;
        use rocky_core::sql_gen::time_interval_partition_filter;
        use rocky_ir::ir::PartitionWindow;

        let d = TrinoDialect::new();
        let window = PartitionWindow {
            key: "2026-04-07".to_string(),
            start: chrono::Utc.with_ymd_and_hms(2026, 4, 7, 0, 0, 0).unwrap(),
            end: chrono::Utc.with_ymd_and_hms(2026, 4, 8, 0, 0, 0).unwrap(),
        };
        assert_eq!(
            d.timestamp_literal(&window.start),
            "TIMESTAMP '2026-04-07 00:00:00'"
        );
        assert_eq!(
            time_interval_partition_filter("event_at", &window, &d).unwrap(),
            "\"event_at\" >= TIMESTAMP '2026-04-07 00:00:00' \
             AND \"event_at\" < TIMESTAMP '2026-04-08 00:00:00'"
        );
    }

    #[test]
    fn quote_identifier_uses_double_quotes_by_default() {
        // The trait's default `quote_identifier` is `"name"`, which
        // matches Trino. This test pins the default so a future
        // refactor that changes the trait default is caught here.
        let d = TrinoDialect::new();
        assert_eq!(d.quote_identifier("col"), "\"col\"");
    }

    #[test]
    fn type_widening_scoped_to_iceberg_promotions() {
        // `is_safe_type_widening(new, current)` — the current type widens to the
        // new type. Only Iceberg's promotion set is ALTER-safe (#1157).
        let d = TrinoDialect::new();

        // Safe — Iceberg promotions.
        assert!(d.is_safe_type_widening("BIGINT", "INTEGER")); // INTEGER → BIGINT
        assert!(d.is_safe_type_widening("BIGINT", "INT")); // INT synonym folds
        assert!(d.is_safe_type_widening("DOUBLE", "REAL")); // REAL → DOUBLE
        assert!(d.is_safe_type_widening("DECIMAL(20,2)", "DECIMAL(10,2)")); // precision widen

        // Unsafe — degrade to full refresh.
        assert!(!d.is_safe_type_widening("VARCHAR", "INTEGER")); // numeric → VARCHAR
        assert!(!d.is_safe_type_widening("DOUBLE", "INTEGER")); // int → double not an Iceberg promotion
        assert!(!d.is_safe_type_widening("INTEGER", "BIGINT")); // BIGINT → INTEGER narrowing
        assert!(!d.is_safe_type_widening("DECIMAL(10,2)", "DECIMAL(20,2)")); // precision narrowing
        assert!(!d.is_safe_type_widening("DECIMAL(20,4)", "DECIMAL(10,2)")); // scale change
        assert!(!d.is_safe_type_widening("DECIMAL(10,2)", "DECIMAL(10,2)")); // equal (p2 not > p)
    }

    #[test]
    fn alter_column_type_uses_set_data_type_form() {
        let d = TrinoDialect::new();
        let sql = d
            .alter_column_type_sql("\"iceberg\".\"raw\".\"orders\"", "amount", "BIGINT")
            .expect("valid alter");
        assert_eq!(
            sql,
            "ALTER TABLE \"iceberg\".\"raw\".\"orders\" ALTER COLUMN \"amount\" SET DATA TYPE BIGINT"
        );
        // Injection guard still applies.
        assert!(
            d.alter_column_type_sql("\"t\"", "bad; DROP", "BIGINT")
                .is_err()
        );
    }

    #[test]
    fn type_widening_drives_alter_and_full_refresh_actions() {
        // Iceberg promotions evolve in place; unsupported changes degrade to a
        // full refresh — the same path other unsafe drifts take (#1115 / #1157).
        use rocky_core::drift::detect_drift;
        use rocky_ir::{ColumnInfo, DriftAction, TableRef};

        let d = TrinoDialect::new();
        let table = TableRef {
            catalog: "iceberg".into(),
            schema: "raw".into(),
            table: "orders".into(),
        };
        let col = |name: &str, ty: &str| ColumnInfo {
            name: name.to_string(),
            data_type: ty.to_string(),
            nullable: true,
        };

        // INTEGER → BIGINT now evolves in place.
        let r = detect_drift(
            &table,
            &[col("amount", "BIGINT")],
            &[col("amount", "INTEGER")],
            &d,
        );
        assert_eq!(r.action, DriftAction::AlterColumnTypes);

        // numeric → VARCHAR still degrades to a full refresh.
        let r = detect_drift(
            &table,
            &[col("amount", "VARCHAR")],
            &[col("amount", "INTEGER")],
            &d,
        );
        assert_eq!(r.action, DriftAction::DropAndRecreate);
    }
}
