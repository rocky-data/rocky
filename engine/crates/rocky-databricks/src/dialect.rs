//! Databricks SQL dialect implementation.
//!
//! Generates Databricks-specific SQL syntax: three-part table references,
//! `CREATE OR REPLACE TABLE`, `MERGE INTO ... UPDATE SET *`, `TABLESAMPLE`,
//! `ALTER ... SET TAGS`, etc.

use std::fmt::Write;

use rocky_core::traits::{
    AdapterError, AdapterResult, LiteralEscape, NullTimestamps, SqlDialect, hold_back_predicate,
};
use rocky_ir::{ColumnSelection, MetadataColumn, TableRef};
use rocky_sql::validation;

/// Builds the governance probe for [`SqlDialect::view_governance_probe_sql`].
///
/// The catalog goes through the same identifier validation as every target
/// reference. The schema and view names are string literals, matched
/// case-insensitively because Unity Catalog stores names lower-cased.
fn view_governance_probe_sql(
    dialect: &DatabricksSqlDialect,
    view: &TableRef,
) -> AdapterResult<String> {
    dialect.format_table_ref(&view.catalog, &view.schema, &view.table)?;
    let info = format!(
        "{}.information_schema",
        dialect.quote_identifier(&view.catalog)
    );
    let schema = rocky_core::sql_gen::string_literal(dialect, &view.schema);
    let name = rocky_core::sql_gen::string_literal(dialect, &view.table);
    let tag_filter =
        format!("lower(schema_name) = lower({schema}) AND lower(table_name) = lower({name})");
    let policy_filter =
        format!("lower(table_schema) = lower({schema}) AND lower(table_name) = lower({name})");
    Ok(format!(
        "SELECT 'table_tag' AS kind, CAST(NULL AS STRING) AS column_name, \
         tag_name AS name, tag_value AS value \
         FROM {info}.table_tags WHERE {tag_filter}\n\
         UNION ALL\n\
         SELECT 'column_tag', column_name, tag_name, tag_value \
         FROM {info}.column_tags WHERE {tag_filter}\n\
         UNION ALL\n\
         SELECT 'row_filter', CAST(NULL AS STRING), filter_name, CAST(NULL AS STRING) \
         FROM {info}.row_filters WHERE {policy_filter}\n\
         UNION ALL\n\
         SELECT 'column_mask', column_name, mask_name, CAST(NULL AS STRING) \
         FROM {info}.column_masks WHERE {policy_filter}"
    ))
}

/// Databricks SQL dialect for Unity Catalog.
///
/// Uses three-part table naming (`catalog.schema.table`),
/// Databricks-specific DDL syntax, and TABLESAMPLE for sampling.
#[derive(Debug, Clone, Default)]
pub struct DatabricksSqlDialect;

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

impl SqlDialect for DatabricksSqlDialect {
    fn name(&self) -> &'static str {
        "databricks"
    }

    /// Spark SQL's `'…'` literal processes backslash escapes; a quote is
    /// `\'` and a backslash is `\\`.
    ///
    /// Executed under the default parser
    /// (`tests/lakehouse_initial_ddl_live.rs::literal_escape_round_trips_live`).
    /// The legacy `spark.sql.parser.escapedStringLiterals=true` turns that
    /// off and is out of scope. It breaks both ways, so state both: `\'`
    /// becomes two literal characters, the quote closes the literal and the
    /// statement fails to parse (loud); `\\` stays two characters, so a value
    /// holding a backslash reads back doubled (silent corruption). Run under
    /// the default.
    fn literal_escape(&self) -> LiteralEscape {
        LiteralEscape::Backslash
    }

    // Databricks (Spark) is the only dialect that renders the lakehouse
    // `USING DELTA | ICEBERG … TBLPROPERTIES(…)` DDL and the Delta-Lake
    // maintenance grammar (`OPTIMIZE` / `VACUUM`).
    fn supports_lakehouse_format_ddl(&self) -> bool {
        true
    }

    fn supports_delta_maintenance(&self) -> bool {
        true
    }

    fn format_table_ref(&self, catalog: &str, schema: &str, table: &str) -> AdapterResult<String> {
        validation::format_table_ref(catalog, schema, table).map_err(AdapterError::new)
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
            return Err(AdapterError::msg(
                "merge strategy requires at least one unique_key column",
            ));
        }

        for key in keys {
            validation::validate_identifier(key).map_err(AdapterError::new)?;
        }

        let on_clause = keys
            .iter()
            .map(|k| {
                let q = self.quote_identifier(k);
                format!("t.{q} = s.{q}")
            })
            .collect::<Vec<_>>()
            .join(" AND ");

        let update_clause = match update_cols {
            ColumnSelection::All => "UPDATE SET *".to_string(),
            ColumnSelection::Explicit(cols) => {
                let sets = cols
                    .iter()
                    .map(|c| {
                        validation::validate_identifier(c).map_err(AdapterError::new)?;
                        let q = self.quote_identifier(c);
                        Ok(format!("t.{q} = s.{q}"))
                    })
                    .collect::<AdapterResult<Vec<_>>>()?;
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
                for (i, col) in cols.iter().enumerate() {
                    validation::validate_identifier(col).map_err(AdapterError::new)?;
                    if i > 0 {
                        sql.push_str(", ");
                    }
                    sql.push_str(&self.quote_identifier(col));
                }
            }
        }

        for mc in metadata {
            validation::validate_identifier(mc.name()).map_err(AdapterError::new)?;
            // `data_type` is interpolated raw into the CAST — validate it as a
            // SQL type (the same guard the drift path uses) so a hostile
            // `rocky.toml` metadata `type` can't break out of the cast.
            rocky_core::sql_gen::validate_sql_type(mc.data_type()).map_err(AdapterError::new)?;
            // `value` is an SQL expression, not an identifier, and it is NOT
            // trusted: `rocky-cli` substitutes `{placeholder}`s in it from source
            // schema names read back from the warehouse.
            // `rocky_ir::MetadataColumn::new` is the boundary that guards it;
            // this repeats the scan because `new_unchecked` and any future
            // construction path must not reach a raw splice.
            validation::reject_statement_terminator("metadata_columns[].value", mc.value())
                .map_err(AdapterError::new)?;
            write!(
                sql,
                ", CAST({} AS {}) AS {}",
                mc.value(),
                mc.data_type(),
                self.metadata_column_ref(mc.name())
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
        // Databricks accepts the ANSI `TIMESTAMP '...'` literal with
        // sub-second precision. The 1970-01-01 sentinel covers the
        // no-prior-watermark case so first runs still scan everything.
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
        format!("DESCRIBE TABLE {table_ref}")
    }

    fn drop_table_sql(&self, table_ref: &str) -> String {
        format!("DROP TABLE IF EXISTS {table_ref}")
    }

    fn create_catalog_sql(&self, name: &str) -> Option<AdapterResult<String>> {
        Some(
            validation::validate_identifier(name)
                .map(|_| format!("CREATE CATALOG IF NOT EXISTS {name}"))
                .map_err(AdapterError::new),
        )
    }

    fn create_schema_sql(&self, catalog: &str, schema: &str) -> Option<AdapterResult<String>> {
        let result = (|| {
            validation::validate_identifier(catalog).map_err(AdapterError::new)?;
            validation::validate_identifier(schema).map_err(AdapterError::new)?;
            Ok(format!("CREATE SCHEMA IF NOT EXISTS {catalog}.{schema}"))
        })();
        Some(result)
    }

    fn insert_overwrite_partition(
        &self,
        target: &str,
        partition_filter: &str,
        select_sql: &str,
    ) -> AdapterResult<Vec<String>> {
        // Delta Lake's `INSERT INTO ... REPLACE WHERE ...` is atomic in a
        // single statement and works on un-partitioned tables too. Preferred
        // over `INSERT OVERWRITE PARTITION` (which requires physical
        // partitioning) because Rocky's time_interval doesn't constrain
        // the underlying table layout.
        Ok(vec![format!(
            "INSERT INTO {target} REPLACE WHERE {partition_filter}\n{select_sql}"
        )])
    }

    fn tablesample_clause(&self, percent: u32) -> Option<String> {
        Some(format!("TABLESAMPLE ({percent} PERCENT)"))
    }

    fn regex_match_predicate(
        &self,
        column: &str,
        pattern: &str,
    ) -> rocky_core::traits::AdapterResult<String> {
        Ok(format!("{column} RLIKE '{pattern}'"))
    }

    fn branch_clone_uses_catalog(&self) -> bool {
        true
    }

    fn quote_identifier(&self, name: &str) -> String {
        // Backticks are the universally-safe Databricks identifier
        // quote — they work in both `ANSI_MODE = on` (the default since
        // DBR 14.x, where `"col"` is also a valid identifier) and
        // `ANSI_MODE = off` (where `"col"` is a STRING literal). Using
        // backticks keeps generated SQL stable across the workspace
        // SQL-config knob without requiring runtime introspection.
        format!("`{name}`")
    }

    /// `* EXCEPT (a, b)`.
    fn star_excluding(&self, columns: &[&str]) -> Option<String> {
        Some(format!("* EXCEPT ({})", columns.join(", ")))
    }

    fn string_type_name(&self) -> &'static str {
        // Spark SQL (Databricks) rejects a bare `VARCHAR` in `CAST(... AS
        // VARCHAR)` with `[DATATYPE_MISSING_SIZE] DataType "VARCHAR" requires
        // a length parameter`. The unbounded variable-length text type is
        // `STRING`, so the data-grounding cast must target that instead of the
        // trait default `"VARCHAR"`.
        "STRING"
    }

    fn materialized_view_ddl(&self, target: &str, select_sql: &str) -> AdapterResult<String> {
        // Unity Catalog managed materialized views — refresh schedule is
        // configured server-side via `ALTER MATERIALIZED VIEW … SET
        // SCHEDULE …`. Rocky emits the `CREATE OR REPLACE` form so the SQL
        // is idempotent across runs.
        Ok(format!(
            "CREATE OR REPLACE MATERIALIZED VIEW {target} AS\n{select_sql}"
        ))
    }

    /// Lists a view's table tags, column tags, row filters and column masks
    /// from the catalog's `information_schema` (#2234).
    ///
    /// Unity Catalog drops all four when `CREATE OR REPLACE VIEW` replaces
    /// the view. The rows follow the `kind, column_name, name, value` shape
    /// that [`rocky_core::view_governance::parse_probe_rows`] reads. A view
    /// that does not exist yet returns no rows.
    fn view_governance_probe_sql(&self, view: &TableRef) -> Option<AdapterResult<String>> {
        Some(view_governance_probe_sql(self, view))
    }

    fn row_hash_expr(&self, columns: &[String]) -> AdapterResult<String> {
        if columns.is_empty() {
            return Err(AdapterError::msg(
                "row_hash_expr requires at least one column to hash",
            ));
        }
        for col in columns {
            validation::validate_identifier(col).map_err(AdapterError::new)?;
        }
        // `xxhash64(a, isnull(a), b, isnull(b), ...)`. Spark's hash
        // functions SKIP a NULL argument: the running hash passes through
        // unchanged (`InterpretedHashFunction.hash` returns the seed for
        // `null`). So bare `xxhash64(NULL, 'x')` equals
        // `xxhash64('x', NULL)`, and a NULL that moves between columns is
        // invisible. The `isnull(...)` flag after each column is never
        // NULL, so it pins which positions held a NULL. The hash stays
        // type-aware: an INT-to-STRING change still shows up as a diff.
        //
        // `xxhash64` returns BIGINT; `BIT_XOR(BIGINT)` returns BIGINT,
        // which round-trips cleanly to the kernel's `i128` slot
        // (sign-extended; the parser bit-casts into `u128`).
        let arg_list = columns
            .iter()
            .map(|c| format!("`{c}`, isnull(`{c}`)"))
            .collect::<Vec<_>>()
            .join(", ");
        Ok(format!("xxhash64({arg_list})"))
    }

    fn is_safe_type_widening(&self, source_type: &str, target_type: &str) -> bool {
        // Delta's `delta.enableTypeWidening` table feature (DBR 15.4 LTS+)
        // accepts a fixed, lossless set of in-place `ALTER COLUMN … TYPE`
        // conversions. Rocky enables the feature on the ALTER path (see
        // `pre_alter_column_type_sql`) and classifies only that set as
        // ALTER-safe; everything else degrades to a full refresh.
        //
        // Scoped to the lossless subset live-verified against a real Delta
        // table (`tests/drift_widening_live.rs`): integer → wider integer, the
        // exactly-lossless integer → DOUBLE (tinyint/smallint/int — NOT
        // bigint, whose range exceeds a double's 53-bit mantissa), FLOAT →
        // DOUBLE, and DECIMAL precision widening at fixed scale. Deliberately
        // EXCLUDES numeric → STRING (Delta does not support it) and integer →
        // DECIMAL (safe only when the decimal is wide enough for the integer's
        // range — a flat rule would re-admit the #1115 loud failure). #1157.
        let src = normalize_delta_type(source_type);
        let tgt = normalize_delta_type(target_type);
        // Tuple is (target = current type, source = new/incoming type): the
        // current type widens to the new type.
        matches!(
            (tgt.as_str(), src.as_str()),
            // integer → wider integer
            ("TINYINT", "SMALLINT")
                | ("TINYINT", "INT")
                | ("TINYINT", "BIGINT")
                | ("SMALLINT", "INT")
                | ("SMALLINT", "BIGINT")
                | ("INT", "BIGINT")
                // exactly-lossless integer → DOUBLE (excludes BIGINT → DOUBLE)
                | ("TINYINT", "DOUBLE")
                | ("SMALLINT", "DOUBLE")
                | ("INT", "DOUBLE")
                // float → double
                | ("FLOAT", "DOUBLE"),
        ) || is_safe_delta_decimal_widening(&tgt, &src)
    }

    fn pre_alter_column_type_sql(&self, table_ref: &str) -> Option<AdapterResult<String>> {
        // Enable Delta type widening before the `ALTER COLUMN … TYPE` widenings
        // so they are accepted on both freshly-created and pre-existing tables
        // (a CREATE-time-only property can't cover tables that already exist).
        // Idempotent + metadata-only; `table_ref` is pre-validated by
        // `format_table_ref`.
        Some(Ok(format!(
            "ALTER TABLE {table_ref} SET TBLPROPERTIES ('delta.enableTypeWidening' = 'true')"
        )))
    }
}

/// Normalizes a Databricks/Spark type name for widening comparison: uppercases
/// and folds the common synonyms Spark accepts (`INTEGER`→`INT`, `LONG`→
/// `BIGINT`, `SHORT`→`SMALLINT`, `BYTE`→`TINYINT`, `REAL`→`FLOAT`) to the
/// canonical `DESCRIBE TABLE` spelling. `DECIMAL(p,s)` and every other type
/// pass through uppercased.
fn normalize_delta_type(t: &str) -> String {
    match t.trim().to_uppercase().as_str() {
        "INTEGER" => "INT".to_string(),
        "LONG" => "BIGINT".to_string(),
        "SHORT" => "SMALLINT".to_string(),
        "BYTE" => "TINYINT".to_string(),
        "REAL" => "FLOAT".to_string(),
        other => other.to_string(),
    }
}

/// `DECIMAL(p,s)` → `DECIMAL(p2,s)` at fixed scale with `p2 >= p` — the
/// lossless precision-widening subset of Delta's decimal type widening.
/// Scale changes are excluded (they can drop integer digits, i.e. lose range).
/// Both arguments are expected already normalized (uppercased).
fn is_safe_delta_decimal_widening(target: &str, source: &str) -> bool {
    fn parse(t: &str) -> Option<(u32, u32)> {
        let inner = t.trim().strip_prefix("DECIMAL(")?.strip_suffix(')')?;
        let (p, s) = inner.split_once(',')?;
        Some((p.trim().parse().ok()?, s.trim().parse().ok()?))
    }
    match (parse(target), parse(source)) {
        (Some((tp, ts)), Some((sp, ss))) => sp >= tp && ss == ts,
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
        let d = dialect();
        let held = chrono::Utc.with_ymd_and_hms(2026, 9, 15, 10, 0, 0).unwrap()
            + chrono::Duration::milliseconds(250);
        assert_eq!(
            d.watermark_hold_back("_loaded_at", &held, NullTimestamps::Exclude)
                .unwrap(),
            "`_loaded_at` < TIMESTAMP '2026-09-15 10:00:00.250'"
        );
        assert_eq!(
            d.watermark_hold_back("_loaded_at", &held, NullTimestamps::Keep)
                .unwrap(),
            "(`_loaded_at` < TIMESTAMP '2026-09-15 10:00:00.250' OR `_loaded_at` IS NULL)"
        );
        assert!(
            d.watermark_hold_back("'; DROP", &held, NullTimestamps::Exclude)
                .is_err()
        );
    }

    fn dialect() -> DatabricksSqlDialect {
        DatabricksSqlDialect
    }

    #[test]
    fn test_format_table_ref() {
        let d = dialect();
        assert_eq!(
            d.format_table_ref("cat", "sch", "tbl").unwrap(),
            "cat.sch.tbl"
        );
    }

    #[test]
    fn test_format_table_ref_rejects_bad_identifier() {
        let d = dialect();
        assert!(d.format_table_ref("bad; DROP", "sch", "tbl").is_err());
    }

    #[test]
    fn string_type_name_is_spark_string_not_varchar() {
        // Spark SQL rejects a bare `CAST(... AS VARCHAR)` (DATATYPE_MISSING_SIZE);
        // the unbounded text type is STRING. The data-grounding profile cast
        // depends on this override.
        let d = dialect();
        assert_eq!(d.string_type_name(), "STRING");
    }

    #[test]
    fn surrogate_key_uses_dbt_form_with_string_cast() {
        let d = dialect();
        assert_eq!(
            d.surrogate_key_expr(&["a", "b"]),
            "md5(cast(coalesce(cast(a as STRING), '_dbt_utils_surrogate_key_null_') || '-' || coalesce(cast(b as STRING), '_dbt_utils_surrogate_key_null_') as STRING))"
        );
        // Single column: no separator.
        assert_eq!(
            d.surrogate_key_expr(&["id"]),
            "md5(cast(coalesce(cast(id as STRING), '_dbt_utils_surrogate_key_null_') as STRING))"
        );
    }

    #[test]
    fn test_create_table_as() {
        let d = dialect();
        let sql = d.create_table_as("cat.sch.tbl", "SELECT * FROM src");
        assert_eq!(
            sql,
            "CREATE OR REPLACE TABLE cat.sch.tbl AS\nSELECT * FROM src"
        );
    }

    #[test]
    fn test_insert_into() {
        let d = dialect();
        let sql = d.insert_into("cat.sch.tbl", "SELECT * FROM src");
        assert_eq!(sql, "INSERT INTO cat.sch.tbl\nSELECT * FROM src");
    }

    #[test]
    fn test_merge_into() {
        let d = dialect();
        let sql = d
            .merge_into(
                "cat.sch.tbl",
                "SELECT * FROM src",
                &["id".into()],
                &ColumnSelection::All,
            )
            .unwrap();
        assert!(sql.contains("MERGE INTO cat.sch.tbl AS t"));
        assert!(sql.contains("ON t.`id` = s.`id`"));
        assert!(sql.contains("WHEN MATCHED THEN UPDATE SET *"));
        assert!(sql.contains("WHEN NOT MATCHED THEN INSERT *"));
    }

    #[test]
    fn test_merge_composite_key_explicit_cols() {
        let d = dialect();
        let sql = d
            .merge_into(
                "cat.sch.tbl",
                "SELECT * FROM src",
                &["id".into(), "date".into()],
                &ColumnSelection::Explicit(vec!["status".into(), "amount".into()]),
            )
            .unwrap();
        assert!(sql.contains("ON t.`id` = s.`id` AND t.`date` = s.`date`"));
        assert!(sql.contains("UPDATE SET t.`status` = s.`status`, t.`amount` = s.`amount`"));
    }

    /// #3202: a reserved word stays usable as a merge or select column.
    #[test]
    fn merge_and_select_quote_reserved_columns() {
        let d = dialect();
        let sql = d
            .merge_into(
                "cat.sch.tbl",
                "SELECT * FROM src",
                &["order".into()],
                &ColumnSelection::Explicit(vec!["select".into()]),
            )
            .unwrap();
        assert!(sql.contains("ON t.`order` = s.`order`"), "{sql}");
        assert!(sql.contains("SET t.`select` = s.`select`"), "{sql}");
        let cols = ColumnSelection::Explicit(vec!["order".into(), "select".into()]);
        assert_eq!(
            d.select_clause(&cols, &[]).unwrap(),
            "SELECT `order`, `select`"
        );
    }

    #[test]
    fn test_merge_no_key_fails() {
        let d = dialect();
        assert!(
            d.merge_into("tbl", "SELECT 1", &[], &ColumnSelection::All)
                .is_err()
        );
    }

    #[test]
    fn test_select_clause_all() {
        let d = dialect();
        let sql = d.select_clause(&ColumnSelection::All, &[]).unwrap();
        assert_eq!(sql, "SELECT *");
    }

    /// #1594: `value` is spliced raw into the CAST alongside `name` and
    /// `data_type`. The IR boundary (`rocky_ir::MetadataColumn::new`) refuses
    /// this input, so `new_unchecked` is the only way to build it — which is
    /// exactly what makes this a test of THIS dialect's own scan rather than
    /// of the constructor. Both the serde path and any future construction
    /// site land here.
    #[test]
    fn select_clause_rejects_a_hostile_metadata_value() {
        let d = dialect();
        // Ends Rocky's statement and starts another.
        let terminator = vec![MetadataColumn::new_unchecked(
            "_loaded_by",
            "STRING",
            "NULL) AS x; SELECT 1 --",
        )];
        assert!(d.select_clause(&ColumnSelection::All, &terminator).is_err());

        // Unbalanced quote: pairs its quotes across the rest of the SELECT.
        let unbalanced = vec![MetadataColumn::new_unchecked(
            "_loaded_by",
            "STRING",
            "'o'brien'",
        )];
        assert!(d.select_clause(&ColumnSelection::All, &unbalanced).is_err());

        // The benign expression still renders.
        let ok = vec![MetadataColumn::new("_loaded_by", "STRING", "NULL").unwrap()];
        assert!(d.select_clause(&ColumnSelection::All, &ok).is_ok());
    }

    #[test]
    fn test_select_clause_with_metadata() {
        let d = dialect();
        let sql = d
            .select_clause(
                &ColumnSelection::All,
                &[MetadataColumn::new("_loaded_by", "STRING", "NULL").unwrap()],
            )
            .unwrap();
        assert_eq!(sql, "SELECT *, CAST(NULL AS STRING) AS `_loaded_by`");
    }

    #[test]
    fn test_watermark_where_no_prior_uses_sentinel() {
        let d = dialect();
        let sql = d.watermark_where("_fivetran_synced", None).unwrap();
        assert_eq!(
            sql,
            "WHERE `_fivetran_synced` > TIMESTAMP '1970-01-01 00:00:00'"
        );
    }

    #[test]
    fn test_watermark_where_with_prior_substitutes_literal() {
        use chrono::TimeZone;
        let d = dialect();
        let prior = chrono::Utc.with_ymd_and_hms(2026, 4, 17, 9, 30, 0).unwrap();
        let sql = d.watermark_where("_fivetran_synced", Some(&prior)).unwrap();
        // Source-side semantics: no correlated subquery against target.
        assert_eq!(
            sql,
            "WHERE `_fivetran_synced` > TIMESTAMP '2026-04-17 09:30:00'"
        );
    }

    #[test]
    fn test_watermark_where_with_fractional_prior_keeps_the_fraction() {
        use chrono::TimeZone;
        let d = dialect();
        let prior = chrono::Utc.with_ymd_and_hms(2026, 9, 15, 10, 0, 0).unwrap()
            + chrono::Duration::milliseconds(250);
        let sql = d.watermark_where("_loaded_at", Some(&prior)).unwrap();
        // #2004: a fractional-second watermark must render its fraction, or
        // the row it was read from re-passes the next run's `>` filter.
        assert_eq!(
            sql,
            "WHERE `_loaded_at` > TIMESTAMP '2026-09-15 10:00:00.250'"
        );
    }

    #[test]
    fn test_watermark_where_rejects_bad_timestamp_column() {
        let d = dialect();
        assert!(d.watermark_where("'; DROP", None).is_err());
    }

    #[test]
    fn test_describe_table() {
        let d = dialect();
        assert_eq!(
            d.describe_table_sql("cat.sch.tbl"),
            "DESCRIBE TABLE cat.sch.tbl"
        );
    }

    #[test]
    fn test_drop_table() {
        let d = dialect();
        assert_eq!(
            d.drop_table_sql("cat.sch.tbl"),
            "DROP TABLE IF EXISTS cat.sch.tbl"
        );
    }

    #[test]
    fn test_create_catalog() {
        let d = dialect();
        assert_eq!(
            d.create_catalog_sql("my_catalog").unwrap().unwrap(),
            "CREATE CATALOG IF NOT EXISTS my_catalog"
        );
    }

    #[test]
    fn test_create_schema() {
        let d = dialect();
        assert_eq!(
            d.create_schema_sql("cat", "sch").unwrap().unwrap(),
            "CREATE SCHEMA IF NOT EXISTS cat.sch"
        );
    }

    #[test]
    fn test_tablesample() {
        let d = dialect();
        assert_eq!(
            d.tablesample_clause(10).unwrap(),
            "TABLESAMPLE (10 PERCENT)"
        );
    }

    #[test]
    fn test_list_tables_sql_uses_catalog_prefix() {
        let d = dialect();
        let sql = d.list_tables_sql("acme", "staging__orders").unwrap();
        // Databricks Unity Catalog exposes per-catalog information_schema.
        assert!(
            sql.contains("FROM acme.information_schema.tables"),
            "sql: {sql}"
        );
        assert!(
            sql.contains("table_schema = 'staging__orders'"),
            "sql: {sql}"
        );
    }

    #[test]
    fn test_view_ddl_emits_create_or_replace_view() {
        let d = dialect();
        let sql = d.view_ddl("cat.sch.tbl", "SELECT * FROM src").unwrap();
        assert_eq!(
            sql,
            "CREATE OR REPLACE VIEW cat.sch.tbl AS\nSELECT * FROM src"
        );
    }

    #[test]
    fn view_governance_probe_reads_tags_filters_and_masks() {
        let d = dialect();
        let view = TableRef {
            catalog: "cat".into(),
            schema: "Sch".into(),
            table: "v".into(),
        };
        let sql = d
            .view_governance_probe_sql(&view)
            .expect("databricks probes view governance")
            .unwrap();
        for source in [
            "FROM `cat`.information_schema.table_tags WHERE lower(schema_name) = lower('Sch') AND lower(table_name) = lower('v')",
            "FROM `cat`.information_schema.column_tags WHERE lower(schema_name) = lower('Sch') AND lower(table_name) = lower('v')",
            "FROM `cat`.information_schema.row_filters WHERE lower(table_schema) = lower('Sch') AND lower(table_name) = lower('v')",
            "FROM `cat`.information_schema.column_masks WHERE lower(table_schema) = lower('Sch') AND lower(table_name) = lower('v')",
        ] {
            assert!(sql.contains(source), "missing {source} in:\n{sql}");
        }
        assert_eq!(sql.matches("UNION ALL").count(), 3, "{sql}");
        for kind in [
            "'table_tag'",
            "'column_tag'",
            "'row_filter'",
            "'column_mask'",
        ] {
            assert!(sql.contains(kind), "missing {kind} in:\n{sql}");
        }
    }

    #[test]
    fn view_governance_probe_refuses_an_invalid_identifier() {
        let d = dialect();
        let view = TableRef {
            catalog: "cat`; DROP".into(),
            schema: "s".into(),
            table: "v".into(),
        };
        assert!(d.view_governance_probe_sql(&view).unwrap().is_err());
    }

    #[test]
    fn test_materialized_view_ddl_emits_create_or_replace_mv() {
        let d = dialect();
        let sql = d
            .materialized_view_ddl(
                "cat.sch.mv",
                "SELECT customer_id, SUM(total) FROM orders GROUP BY 1",
            )
            .unwrap();
        assert_eq!(
            sql,
            "CREATE OR REPLACE MATERIALIZED VIEW cat.sch.mv AS\n\
             SELECT customer_id, SUM(total) FROM orders GROUP BY 1"
        );
    }

    #[test]
    fn test_dynamic_table_ddl_unsupported_on_databricks() {
        let d = dialect();
        let err = d
            .dynamic_table_ddl("cat.sch.dt", "SELECT 1", "1 minute", "wh")
            .expect_err("Databricks has no dynamic-table concept");
        assert!(
            err.to_string().contains("DYNAMIC TABLE"),
            "error message should mention DT unsupported: {err}"
        );
    }

    #[test]
    fn test_insert_overwrite_partition_single_replace_where() {
        // Databricks Delta: single REPLACE WHERE statement, atomic.
        let d = dialect();
        let stmts = d
            .insert_overwrite_partition(
                "warehouse.marts.fct_daily_orders",
                "order_date >= '2026-04-07 00:00:00' AND order_date < '2026-04-08 00:00:00'",
                "SELECT order_date, customer_id, COUNT(*) FROM stg_orders GROUP BY 1, 2",
            )
            .unwrap();
        assert_eq!(stmts.len(), 1, "Databricks emits a single REPLACE WHERE");
        assert!(stmts[0].starts_with("INSERT INTO warehouse.marts.fct_daily_orders REPLACE WHERE"));
        assert!(stmts[0].contains("order_date >= '2026-04-07 00:00:00'"));
        assert!(stmts[0].contains("SELECT order_date"));
    }

    #[test]
    fn test_quote_identifier_uses_backticks() {
        let d = dialect();
        assert_eq!(d.quote_identifier("id"), "`id`");
        assert_eq!(d.quote_identifier("customer_id"), "`customer_id`");
    }

    #[test]
    fn test_row_hash_expr_emits_multi_arg_xxhash64() {
        let d = dialect();
        let sql = d.row_hash_expr(&["name".into(), "value".into()]).unwrap();
        assert_eq!(
            sql,
            "xxhash64(`name`, isnull(`name`), `value`, isnull(`value`))"
        );
    }

    #[test]
    fn test_row_hash_expr_single_column() {
        let d = dialect();
        let sql = d.row_hash_expr(&["only".into()]).unwrap();
        assert_eq!(sql, "xxhash64(`only`, isnull(`only`))");
    }

    #[test]
    fn test_row_hash_expr_rejects_empty_columns() {
        let d = dialect();
        assert!(d.row_hash_expr(&[]).is_err());
    }

    #[test]
    fn test_row_hash_expr_rejects_invalid_identifier() {
        let d = dialect();
        // SQL-injection attempt: column name carrying a quote.
        assert!(d.row_hash_expr(&["a`; DROP TABLE x; --".into()]).is_err());
    }

    #[test]
    fn type_widening_scoped_to_delta_lossless_set() {
        // `is_safe_type_widening(new, current)` — the current type widens to the
        // new type. Only Delta's live-verified lossless set is ALTER-safe (#1157).
        let d = dialect();

        // Safe — in Delta's lossless widening set.
        assert!(d.is_safe_type_widening("BIGINT", "INT")); // INT → BIGINT
        assert!(d.is_safe_type_widening("INT", "SMALLINT")); // SMALLINT → INT
        assert!(d.is_safe_type_widening("BIGINT", "TINYINT")); // TINYINT → BIGINT
        assert!(d.is_safe_type_widening("DOUBLE", "INT")); // INT → DOUBLE
        assert!(d.is_safe_type_widening("DOUBLE", "SMALLINT")); // SMALLINT → DOUBLE
        assert!(d.is_safe_type_widening("DOUBLE", "FLOAT")); // FLOAT → DOUBLE
        assert!(d.is_safe_type_widening("DECIMAL(20,2)", "DECIMAL(10,2)")); // precision widen
        // Spark synonyms fold to the canonical spelling.
        assert!(d.is_safe_type_widening("LONG", "INTEGER")); // INT → BIGINT
        assert!(d.is_safe_type_widening("DOUBLE", "REAL")); // FLOAT → DOUBLE

        // Unsafe — degrade to a full refresh.
        assert!(!d.is_safe_type_widening("STRING", "INT")); // numeric → STRING (Delta unsupported)
        assert!(!d.is_safe_type_widening("STRING", "BOOLEAN")); // → STRING
        assert!(!d.is_safe_type_widening("DOUBLE", "BIGINT")); // BIGINT → DOUBLE is lossy
        assert!(!d.is_safe_type_widening("DECIMAL(10,2)", "INT")); // integer → DECIMAL deferred
        assert!(!d.is_safe_type_widening("INT", "BIGINT")); // BIGINT → INT is narrowing
        assert!(!d.is_safe_type_widening("DECIMAL(20,4)", "DECIMAL(10,2)")); // scale change
        assert!(!d.is_safe_type_widening("DECIMAL(5,2)", "DECIMAL(10,2)")); // precision narrowing
    }

    #[test]
    fn pre_alter_enables_delta_type_widening() {
        let d = dialect();
        let prelude = d
            .pre_alter_column_type_sql("cat.sch.tbl")
            .expect("Databricks emits a prelude")
            .expect("valid prelude SQL");
        assert_eq!(
            prelude,
            "ALTER TABLE cat.sch.tbl SET TBLPROPERTIES ('delta.enableTypeWidening' = 'true')"
        );
    }

    #[test]
    fn generate_alter_prepends_enable_type_widening() {
        // The full ALTER batch enables the feature once, then widens each column.
        use rocky_core::drift::generate_alter_column_sql;
        use rocky_ir::{DriftedColumn, TableRef};

        let table = TableRef {
            catalog: "acme".into(),
            schema: "raw".into(),
            table: "orders".into(),
        };
        let drifted = vec![DriftedColumn {
            name: "amount".into(),
            source_type: "BIGINT".into(),
            target_type: "INT".into(),
        }];
        let stmts = generate_alter_column_sql(&table, &drifted, &dialect()).unwrap();
        assert_eq!(stmts.len(), 2, "prelude + one ALTER");
        assert_eq!(
            stmts[0],
            "ALTER TABLE acme.raw.orders SET TBLPROPERTIES ('delta.enableTypeWidening' = 'true')"
        );
        assert_eq!(
            stmts[1],
            "ALTER TABLE acme.raw.orders ALTER COLUMN `amount` TYPE BIGINT"
        );
    }

    #[test]
    fn type_widening_drives_alter_and_full_refresh_actions() {
        // Safe widenings evolve in place; unsupported ones degrade to a full
        // refresh — the same path other unsafe drifts take (#1115 / #1157).
        use rocky_core::drift::detect_drift;
        use rocky_ir::{ColumnInfo, DriftAction, TableRef};

        let d = dialect();
        let table = TableRef {
            catalog: "acme".into(),
            schema: "raw".into(),
            table: "orders".into(),
        };
        let col = |name: &str, ty: &str| ColumnInfo {
            name: name.to_string(),
            data_type: ty.to_string(),
            nullable: true,
        };

        // INT → BIGINT now evolves in place.
        let r = detect_drift(
            &table,
            &[col("amount", "BIGINT")],
            &[col("amount", "INT")],
            &d,
        );
        assert_eq!(r.action, DriftAction::AlterColumnTypes);

        // numeric → STRING still degrades to a full refresh.
        let r = detect_drift(
            &table,
            &[col("amount", "STRING")],
            &[col("amount", "INT")],
            &d,
        );
        assert_eq!(r.action, DriftAction::DropAndRecreate);
    }
}
