use std::fmt::Write;

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::column_map;

use crate::source_freshness::FreshnessThresholds;
use crate::sql_gen::SqlGenError;
use crate::tests::TestSeverity;
use crate::traits::SqlDialect;
use rocky_ir::{ColumnInfo, TableRef};

/// Result of a single data quality check.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct CheckResult {
    pub name: String,
    pub passed: bool,
    /// Severity reported when the check fails. `error` causes the quality
    /// pipeline to exit non-zero (subject to `fail_on_error`); `warning`
    /// is advisory and does not fail the run.
    #[serde(default)]
    pub severity: TestSeverity,
    /// Set when the engine could not run the check, carrying the reason.
    ///
    /// A check that never ran must not read as a measurement. Whenever this
    /// is set, the numeric fields of the flattened details (`source_count`,
    /// `target_count`, `lag_seconds`, `null_rate`, `failing_rows`,
    /// `result_value`, `overlap_count`) are placeholders, not readings. A
    /// query error, an unreadable result cell, a refused SQL fragment and a
    /// misconfigured key all land here, so the check stays in the tally
    /// instead of vanishing or passing on a default.
    ///
    /// `passed` is `false` for all of those — a check Rocky tried and could
    /// not complete is a failure. The single exception is a check the
    /// configuration does not apply to, which passes: a cross-source overlap
    /// group holding a sibling with no key column, a shape the FR accepts
    /// (#1654). Read `passed` to decide whether a check failed; it is what
    /// the run gate reads. Read this field to learn whether the numbers next
    /// to it were measured.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub not_evaluated: Option<String>,
    #[serde(flatten)]
    pub details: CheckDetails,
}

/// Details of a specific check type, serialized as a flat JSON object.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(untagged)]
pub enum CheckDetails {
    /// Row count comparison between source and target tables.
    RowCount {
        source_count: u64,
        target_count: u64,
    },
    /// Column presence comparison between source and target schemas.
    ColumnMatch {
        missing: Vec<String>,
        extra: Vec<String>,
    },
    /// Data freshness measured as lag from the max timestamp to now.
    Freshness {
        lag_seconds: u64,
        threshold_seconds: u64,
    },
    /// Null rate for a specific column, sampled via TABLESAMPLE.
    NullRate {
        column: String,
        null_rate: f64,
        threshold: f64,
    },
    /// Row-level assertion evaluated via the `TestDecl` surface
    /// (`not_null`, `unique`, `accepted_values`, `relationships`,
    /// `expression`, `row_count_range`).
    ///
    /// `failing_rows` is the count of rows that violated the assertion;
    /// `0` means the check passed. For `row_count_range`, `failing_rows`
    /// stores the observed row count (the caller asserts pass/fail via
    /// the configured bounds).
    Assertion {
        /// Assertion kind — the `TestType` discriminant serialized as
        /// snake_case (e.g., `"not_null"`, `"accepted_values"`).
        kind: String,
        /// Column under test, when the assertion has one.
        #[serde(skip_serializing_if = "Option::is_none")]
        column: Option<String>,
        /// Number of failing rows (0 when passed). For `row_count_range`,
        /// this stores the observed total row count.
        failing_rows: u64,
    },
    /// User-defined SQL check evaluated against a threshold.
    Custom {
        query: String,
        result_value: u64,
        threshold: u64,
    },
    /// Cross-source overlap: the same business key found in more than one
    /// sibling source feeding a shared consolidation target.
    CrossSourceOverlap {
        /// Count of distinct keys that appear in more than one sibling table.
        overlap_count: u64,
        /// Fully-qualified sibling tables that were compared.
        contributing_tables: Vec<String>,
        /// Bounded sample of overlapping key values (stringified) for triage.
        sample: Vec<String>,
    },
}

/// The kinds of data-quality check Rocky can emit a [`CheckResult`] for.
///
/// Used to reason about which checks a given pipeline type actually executes —
/// see [`crate::config::PipelineConfig::executed_check_kinds`], the single
/// source of truth shared by the `rocky validate` inert-config lint and the
/// `rocky discover` check-name projection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CheckKind {
    RowCount,
    ColumnMatch,
    Freshness,
    NullRate,
    Custom,
    CrossSourceOverlap,
    Assertions,
    Anomaly,
}

/// The `CheckResult.name` for a cross-source-overlap check on a
/// `(source_type, table)` sibling group. Shared by the replication runner
/// (emit time, `run.rs`) and `rocky discover` (declare time) so the declared
/// name byte-matches the emitted name.
pub fn cross_source_overlap_name(source_type: &str, table: &str) -> String {
    format!("cross_source_overlap:{source_type}.{table}")
}

/// The `(source_type, table)` keys with ≥2 sibling targets — the groups a
/// cross-source-overlap check actually runs against, sorted for determinism
/// (a single target cannot overlap with itself). Shared by the runner and
/// discover so the declared overlap-name SET is computed by one rule.
pub fn cross_source_overlap_groups<I>(pairs: I) -> Vec<(String, String)>
where
    I: IntoIterator<Item = (String, String)>,
{
    let mut counts: std::collections::BTreeMap<(String, String), usize> =
        std::collections::BTreeMap::new();
    for pair in pairs {
        *counts.entry(pair).or_default() += 1;
    }
    counts
        .into_iter()
        .filter(|(_, n)| *n >= 2)
        .map(|(key, _)| key)
        .collect()
}

/// The `CheckResult.name` for a null-rate check on `column` — per-column so
/// multiple configured columns produce distinct, individually-addressable
/// results (a single static name would collide across columns). Shared by the
/// replication runner and `rocky discover`.
pub fn null_rate_check_name(column: &str) -> String {
    format!("null_rate:{column}")
}

/// Parse a query-result cell as a `u64`. Tolerates the three shapes adapters
/// return integer aggregates in: a JSON integer, an integer encoded as a JSON
/// string (Databricks/Snowflake REST), and an integral JSON float (e.g. `5.0`).
/// Returns `None` when the cell is absent or not a non-negative integer — the
/// caller decides whether that is a skip, an error, or a default, rather than a
/// silent `0` masking a parse failure as a real count.
///
/// A float is accepted only when it is integral and in `[0, 2^64)` (#1923).
pub fn cell_as_u64(cell: Option<&serde_json::Value>) -> Option<u64> {
    cell.and_then(|v| {
        v.as_u64()
            .or_else(|| v.as_str().and_then(|s| s.parse().ok()))
            .or_else(|| {
                v.as_f64().filter(|f| f.is_finite()).and_then(|f| {
                    // 2^64 exclusive: `u64::MAX` has no exact `f64`. The cast
                    // is eager (clippy refuses `then` here) and saturating, so
                    // it runs on a rejected value and the result is dropped.
                    (f.fract() == 0.0 && (0.0..18_446_744_073_709_551_616.0).contains(&f))
                        .then_some(f as u64)
                })
            })
    })
}

/// Generates a batched null rate query using the given dialect's TABLESAMPLE syntax.
/// Falls back to a full table scan if the dialect does not support TABLESAMPLE.
pub fn generate_null_rate_sql(
    table: &TableRef,
    columns: &[String],
    sample_percent: u32,
    dialect: &dyn SqlDialect,
) -> Result<String, SqlGenError> {
    let ref_str = dialect.format_table_ref(&table.catalog, &table.schema, &table.table)?;

    let sample_clause = dialect
        .tablesample_clause(sample_percent)
        .unwrap_or_default();

    let mut sql = String::new();
    for (i, col) in columns.iter().enumerate() {
        rocky_sql::validation::validate_identifier(col)?;
        let quoted = dialect.bare_column_identifier(col);
        if i > 0 {
            let _ = write!(sql, "\nUNION ALL\n");
        }
        if sample_clause.is_empty() {
            // No TABLESAMPLE support — full table scan
            let _ = write!(
                sql,
                "SELECT '{col}' AS col, \
                 SUM(CASE WHEN {quoted} IS NULL THEN 1 ELSE 0 END) AS null_count, \
                 COUNT(*) AS sampled \
                 FROM {ref_str}"
            );
        } else {
            let _ = write!(
                sql,
                "SELECT '{col}' AS col, \
                 SUM(CASE WHEN {quoted} IS NULL THEN 1 ELSE 0 END) AS null_count, \
                 COUNT(*) AS sampled \
                 FROM (SELECT {quoted} FROM {ref_str} {sample_clause}) t"
            );
        }
    }

    Ok(sql)
}

/// Generates row count SQL using the given dialect.
pub fn generate_row_count_sql(
    table: &TableRef,
    dialect: &dyn SqlDialect,
) -> Result<String, SqlGenError> {
    let ref_str = dialect.format_table_ref(&table.catalog, &table.schema, &table.table)?;
    Ok(format!("SELECT COUNT(*) AS cnt FROM {ref_str}"))
}

/// Generates freshness SQL using the given dialect.
pub fn generate_freshness_sql(
    table: &TableRef,
    timestamp_column: &str,
    dialect: &dyn SqlDialect,
) -> Result<String, SqlGenError> {
    rocky_sql::validation::validate_identifier(timestamp_column)?;
    let ref_str = dialect.format_table_ref(&table.catalog, &table.schema, &table.table)?;
    Ok(format!(
        "SELECT {} AS max_ts FROM {ref_str}",
        dialect.max_aggregate(timestamp_column)
    ))
}

/// Generates SQL for a custom check using the given dialect.
/// `{target}` in the SQL template is replaced with the fully-qualified table reference.
pub fn generate_custom_check_sql(
    table: &TableRef,
    sql_template: &str,
    dialect: &dyn SqlDialect,
) -> Result<String, SqlGenError> {
    let ref_str = dialect.format_table_ref(&table.catalog, &table.schema, &table.table)?;
    Ok(sql_template.replace("{target}", &ref_str))
}

/// Generates the cross-source overlap query for a set of ≥2 sibling tables.
///
/// `key_exprs` is the business key — a list of column names (a composite tuple)
/// or a single derived expression. Columns are validated as identifiers by
/// `CrossSourceOverlapConfig::resolved_key_exprs`; a `key_expr` is free-text
/// SQL, so it is refused here if it could end the statement and start another
/// (it is spliced three times per query — the inner `SELECT`, the outer
/// `SELECT`, and the `GROUP BY`).
///
/// Each sibling is tagged with its fully-qualified ref and `UNION ALL`'d; the
/// outer query returns the key values appearing in more than one sibling, so
/// the result's row count is the overlap count and the rows are the sample.
///
/// # Errors
///
/// Returns [`SqlGenError::Validation`] when a key expression carries a
/// statement terminator or an unbalanced quote, and a dialect error when a
/// sibling's table reference cannot be formatted.
pub fn generate_cross_source_overlap_sql(
    siblings: &[TableRef],
    key_exprs: &[String],
    dialect: &dyn SqlDialect,
) -> Result<String, SqlGenError> {
    for k in key_exprs {
        let context = "cross_source_overlap `key_expr`";
        rocky_sql::validation::reject_statement_terminator(context, k)?;
        // The same boundary as every other user expression spliced into a
        // generated statement. Scalar rather than boolean, which this
        // validator does not care about.
        let sql_dialect = rocky_sql::check_expression::dialect_for(dialect.name());
        rocky_sql::check_expression::validate_check_expression(
            context,
            k,
            sql_dialect.as_ref(),
            rocky_sql::check_expression::ExpressionUse::GroupingKey,
        )?;
    }
    let key_list = key_exprs.join(", ");
    let not_null = key_exprs
        .iter()
        .map(|k| format!("{k} IS NOT NULL"))
        .collect::<Vec<_>>()
        .join(" AND ");
    let mut union = String::new();
    for (i, t) in siblings.iter().enumerate() {
        let ref_str = dialect.format_table_ref(&t.catalog, &t.schema, &t.table)?;
        if i > 0 {
            union.push_str("\n  UNION ALL\n  ");
        }
        // Tag each row with its source table as a string literal so the outer
        // query can count distinct contributing sources per key. The ref is
        // built from validated identifiers, so this encodes nothing today; it
        // goes through the dialect so that stays true if the ref format grows.
        let src_lit = crate::sql_gen::string_literal(dialect, &ref_str);
        let _ = write!(
            union,
            "SELECT {key_list}, {src_lit} AS _src FROM {ref_str} WHERE {not_null}"
        );
    }
    Ok(format!(
        "SELECT {key_list}, COUNT(DISTINCT _src) AS _n_src FROM (\n  {union}\n) _u GROUP BY {key_list} HAVING COUNT(DISTINCT _src) > 1"
    ))
}

/// Builds a `CheckResult` for a cross-source overlap check. Passes when the
/// distinct-overlap-key count is within `max_overlap_rows`.
pub fn check_cross_source_overlap(
    name: impl Into<String>,
    overlap_count: u64,
    max_overlap_rows: u64,
    contributing_tables: Vec<String>,
    sample: Vec<String>,
    severity: TestSeverity,
) -> CheckResult {
    CheckResult {
        name: name.into(),
        passed: overlap_count <= max_overlap_rows,
        severity,
        not_evaluated: None,
        details: CheckDetails::CrossSourceOverlap {
            overlap_count,
            contributing_tables,
            sample,
        },
    }
}

/// Builds a `CheckResult` for a cross-source overlap check that could NOT be
/// evaluated — a refused key expression, a `keys`/`key_expr`
/// misconfiguration, or a query that failed.
///
/// Always fails, and always at [`TestSeverity::Error`] (#1741). A check Rocky
/// declined to run must stay in the tally and must not report a zero overlap
/// count as if it had measured one. The configured severity grades a
/// *measurement* — how bad is this much overlap — so it has nothing to say
/// about a group that was never measured. Honouring it here meant a
/// `severity = "warning"` group whose key expression was refused never
/// reached the error bucket, so the run exited 0.
pub fn cross_source_overlap_not_evaluated(
    name: impl Into<String>,
    contributing_tables: Vec<String>,
    reason: impl Into<String>,
) -> CheckResult {
    CheckResult {
        name: name.into(),
        passed: false,
        severity: TestSeverity::Error,
        not_evaluated: Some(reason.into()),
        details: CheckDetails::CrossSourceOverlap {
            overlap_count: 0,
            contributing_tables,
            sample: Vec::new(),
        },
    }
}

/// Builds a `CheckResult` for a cross-source overlap group the configured key
/// does not apply to: a sibling in the group carries no such column, so there
/// is no key to share and nothing to measure.
///
/// **Passes**, and is the one `CheckResult` that sets `not_evaluated` while
/// `passed` is `true`. The FR accepts a keyless sibling, so this is not a
/// failure and must not gate the run — but the group was still never
/// measured, so `overlap_count` stays a placeholder and the reason is
/// carried rather than dropped. A group whose query *failed* is a different
/// thing and keeps [`cross_source_overlap_not_evaluated`] (#1654).
pub fn cross_source_overlap_not_applicable(
    name: impl Into<String>,
    contributing_tables: Vec<String>,
    reason: impl Into<String>,
    severity: TestSeverity,
) -> CheckResult {
    CheckResult {
        name: name.into(),
        passed: true,
        severity,
        not_evaluated: Some(reason.into()),
        details: CheckDetails::CrossSourceOverlap {
            overlap_count: 0,
            contributing_tables,
            sample: Vec::new(),
        },
    }
}

/// Builds a `CheckResult` for a quarantine plan the engine could not compile
/// (`quarantine:compile`) or could not finish executing (`quarantine:execute`).
///
/// **Fails, at error severity**, so the check gate trips and the run exits
/// non-zero. A refused quarantine predicate used to warn and skip, which meant
/// the rows quarantine existed to catch flowed on with nothing in `RunOutput`
/// saying the split had not happened. A failed statement did the same until
/// #2052. A quarantine that did not run is not a quarantine that found
/// nothing.
///
/// `not_evaluated` carries the reason: the validator's message, or the failed
/// statement's role and the warehouse error. The operator is told what to fix
/// rather than that something unnamed went wrong.
pub fn quarantine_not_evaluated(name: impl Into<String>, reason: impl Into<String>) -> CheckResult {
    CheckResult {
        name: name.into(),
        passed: false,
        severity: TestSeverity::Error,
        not_evaluated: Some(reason.into()),
        details: CheckDetails::Assertion {
            kind: "quarantine".to_string(),
            column: None,
            failing_rows: 0,
        },
    }
}

/// Compares source and target row counts.
pub fn check_row_count(source_count: u64, target_count: u64) -> CheckResult {
    CheckResult {
        name: "row_count".to_string(),
        passed: source_count == target_count,
        severity: TestSeverity::Error,
        not_evaluated: None,
        details: CheckDetails::RowCount {
            source_count,
            target_count,
        },
    }
}

/// A row-count check the engine could not evaluate: a side's query failed,
/// returned no readable count, or was missing from the batch result.
///
/// Always fails. Both counts are placeholders, never measurements — a side
/// that defaulted to zero used to match an empty or equally unreadable other
/// side and pass (#1602).
pub fn row_count_not_evaluated(reason: impl Into<String>) -> CheckResult {
    CheckResult {
        name: "row_count".to_string(),
        passed: false,
        severity: TestSeverity::Error,
        not_evaluated: Some(reason.into()),
        details: CheckDetails::RowCount {
            source_count: 0,
            target_count: 0,
        },
    }
}

/// Compares source and target column sets.
///
/// Columns in `exclude` are ignored in both source and target (case-insensitive).
/// This is used to skip metadata columns added by Rocky (e.g., `_rocky_loaded_at`)
/// that exist only in the target.
pub fn check_column_match(
    source_columns: &[ColumnInfo],
    target_columns: &[ColumnInfo],
    exclude: &[String],
) -> CheckResult {
    // §P4.1: build the lowercase exclude set once and reuse for both sides,
    // instead of rebuilding it inside each `build_column_name_set` call.
    let exclude_set = column_map::build_exclude_set(exclude);
    let source_names = column_map::build_column_name_set(source_columns, &exclude_set);
    let target_names = column_map::build_column_name_set(target_columns, &exclude_set);

    let missing: Vec<String> = source_names.difference(&target_names).cloned().collect();
    let extra: Vec<String> = target_names.difference(&source_names).cloned().collect();
    let passed = missing.is_empty() && extra.is_empty();

    CheckResult {
        name: "column_match".to_string(),
        passed,
        severity: TestSeverity::Error,
        not_evaluated: None,
        details: CheckDetails::ColumnMatch { missing, extra },
    }
}

/// A column-match check the engine could not evaluate: a column probe on
/// either side failed or returned no columns.
///
/// Always fails. `missing` and `extra` are empty because nothing was
/// compared — they are placeholders, never a reading of the two column sets.
pub fn column_match_not_evaluated(reason: impl Into<String>) -> CheckResult {
    CheckResult {
        name: "column_match".to_string(),
        passed: false,
        severity: TestSeverity::Error,
        not_evaluated: Some(reason.into()),
        details: CheckDetails::ColumnMatch {
            missing: Vec::new(),
            extra: Vec::new(),
        },
    }
}

/// Checks null rate for a column.
pub fn check_null_rate(column: &str, null_rate: f64, threshold: f64) -> CheckResult {
    CheckResult {
        name: null_rate_check_name(column),
        passed: null_rate <= threshold,
        severity: TestSeverity::Error,
        not_evaluated: None,
        details: CheckDetails::NullRate {
            column: column.to_string(),
            null_rate,
            threshold,
        },
    }
}

/// A null-rate check for `column` the engine could not evaluate: the SQL
/// could not be generated, the query failed, or it returned no readable row
/// for the column. Always fails; `null_rate` is a placeholder.
pub fn null_rate_not_evaluated(
    column: &str,
    threshold: f64,
    reason: impl Into<String>,
) -> CheckResult {
    CheckResult {
        name: null_rate_check_name(column),
        passed: false,
        severity: TestSeverity::Error,
        not_evaluated: Some(reason.into()),
        details: CheckDetails::NullRate {
            column: column.to_string(),
            null_rate: 0.0,
            threshold,
        },
    }
}

/// Checks a custom SQL check result against a threshold.
pub fn check_custom(name: &str, query: &str, result_value: u64, threshold: u64) -> CheckResult {
    CheckResult {
        name: name.to_string(),
        passed: result_value <= threshold,
        severity: TestSeverity::Error,
        not_evaluated: None,
        details: CheckDetails::Custom {
            query: query.to_string(),
            result_value,
            threshold,
        },
    }
}

/// A custom check the engine could not evaluate: the query failed, returned
/// no readable count, or its table could not be addressed. Always fails;
/// `result_value` is a placeholder.
pub fn custom_not_evaluated(
    name: &str,
    query: &str,
    threshold: u64,
    reason: impl Into<String>,
) -> CheckResult {
    CheckResult {
        name: name.to_string(),
        passed: false,
        severity: TestSeverity::Error,
        not_evaluated: Some(reason.into()),
        details: CheckDetails::Custom {
            query: query.to_string(),
            result_value: 0,
            threshold,
        },
    }
}

/// Builds a `CheckResult` for a row-level assertion.
///
/// `kind` is the `TestType` discriminant in snake_case (e.g. `"not_null"`).
/// `passed` is classified by the caller — the classification is
/// kind-dependent (count-based for `not_null`/`expression`,
/// empty-result-set for `unique`/`accepted_values`/`relationships`,
/// range-check for `row_count_range`).
pub fn check_assertion(
    name: impl Into<String>,
    kind: impl Into<String>,
    column: Option<String>,
    failing_rows: u64,
    passed: bool,
    severity: TestSeverity,
) -> CheckResult {
    CheckResult {
        name: name.into(),
        passed,
        severity,
        not_evaluated: None,
        details: CheckDetails::Assertion {
            kind: kind.into(),
            column,
            failing_rows,
        },
    }
}

/// A row-level assertion the engine could not evaluate: the SQL could not be
/// generated, the query failed, it returned no readable count, or the table
/// could not be addressed. Always fails; `failing_rows` is a placeholder.
///
/// Always [`TestSeverity::Error`] (#1741). The declared severity grades a
/// *measured* violation — how bad are N failing rows — and says nothing about
/// an assertion that never ran. Reading it here made a `severity = "warning"`
/// assertion silently non-gating whenever its query failed, which is the one
/// case where the run learned nothing at all.
pub fn assertion_not_evaluated(
    name: impl Into<String>,
    kind: impl Into<String>,
    column: Option<String>,
    reason: impl Into<String>,
) -> CheckResult {
    CheckResult {
        name: name.into(),
        passed: false,
        severity: TestSeverity::Error,
        not_evaluated: Some(reason.into()),
        details: CheckDetails::Assertion {
            kind: kind.into(),
            column,
            failing_rows: 0,
        },
    }
}

/// Checks data freshness based on the lag between now and the max timestamp.
pub fn check_freshness(lag_seconds: u64, threshold_seconds: u64) -> CheckResult {
    CheckResult {
        name: "freshness".to_string(),
        passed: lag_seconds <= threshold_seconds,
        severity: TestSeverity::Error,
        not_evaluated: None,
        details: CheckDetails::Freshness {
            lag_seconds,
            threshold_seconds,
        },
    }
}

/// Grade a measured lag against a `[checks.freshness]` block's levels.
///
/// ```text
///   lag > error_after -> failed, severity error,   threshold error_after
///   lag > warn_after  -> failed, severity warning, threshold warn_after
///   otherwise         -> passed, at the lowest level present
/// ```
///
/// A deprecated `threshold_seconds` + `severity` block has exactly one
/// level (see [`crate::config::FreshnessConfig::thresholds`]), so it grades
/// exactly as before: failed past the threshold, at the configured
/// severity, and the reported threshold is the configured one.
pub fn grade_freshness(lag_seconds: u64, levels: &FreshnessThresholds) -> CheckResult {
    let (passed, severity, threshold_seconds) =
        match (levels.warn_after_seconds, levels.error_after_seconds) {
            (_, Some(error)) if lag_seconds > error => (false, TestSeverity::Error, error),
            (Some(warn), _) if lag_seconds > warn => (false, TestSeverity::Warning, warn),
            (Some(warn), _) => (true, TestSeverity::Warning, warn),
            (None, Some(error)) => (true, TestSeverity::Error, error),
            (None, None) => (true, TestSeverity::Error, 0),
        };
    let mut check = check_freshness(lag_seconds, threshold_seconds);
    check.passed = passed;
    check.severity = severity;
    check
}

/// A freshness check the engine could not evaluate, with `reason` saying
/// why: for example, the `MAX(timestamp)` query failed, its cell did not
/// read as a timestamp, or the newest timestamp is in the future. Always
/// fails, at Error severity unless the caller lowers it; `lag_seconds` is a
/// placeholder.
pub fn freshness_not_evaluated(threshold_seconds: u64, reason: impl Into<String>) -> CheckResult {
    CheckResult {
        name: "freshness".to_string(),
        passed: false,
        severity: TestSeverity::Error,
        not_evaluated: Some(reason.into()),
        details: CheckDetails::Freshness {
            lag_seconds: 0,
            threshold_seconds,
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::traits::{AdapterError, AdapterResult, SqlDialect};
    use rocky_ir::ColumnSelection;
    use rocky_ir::MetadataColumn;

    #[test]
    fn cross_source_overlap_groups_keeps_only_siblings_sorted() {
        let pairs = vec![
            ("duckdb".to_string(), "orders".to_string()),
            ("duckdb".to_string(), "orders".to_string()),
            ("duckdb".to_string(), "lonely".to_string()),
            ("shopify".to_string(), "orders".to_string()),
            ("shopify".to_string(), "orders".to_string()),
        ];
        // Only (source_type, table) with ≥2 members survive, sorted.
        assert_eq!(
            cross_source_overlap_groups(pairs),
            vec![
                ("duckdb".to_string(), "orders".to_string()),
                ("shopify".to_string(), "orders".to_string()),
            ]
        );
    }

    #[test]
    fn shared_check_name_formats() {
        assert_eq!(
            cross_source_overlap_name("duckdb", "orders"),
            "cross_source_overlap:duckdb.orders"
        );
        assert_eq!(null_rate_check_name("amount"), "null_rate:amount");
    }

    #[test]
    fn cell_as_u64_parses_int_string_and_float_but_not_garbage() {
        use serde_json::json;
        // The three shapes adapters return integer aggregates in.
        assert_eq!(cell_as_u64(Some(&json!(5))), Some(5)); // JSON int
        assert_eq!(cell_as_u64(Some(&json!("5"))), Some(5)); // int-as-string
        assert_eq!(cell_as_u64(Some(&json!(5.0))), Some(5)); // integral float
        assert_eq!(cell_as_u64(Some(&json!(0))), Some(0)); // a real zero is Some(0), not None
        // A parse failure is None (so callers don't mistake it for a real 0).
        assert_eq!(cell_as_u64(None), None);
        assert_eq!(cell_as_u64(Some(&json!("abc"))), None);
        assert_eq!(cell_as_u64(Some(&json!(-1.0))), None);
        assert_eq!(cell_as_u64(Some(&serde_json::Value::Null)), None);

        // A float must be integral and in `[0, 2^64)` (#1923).
        assert_eq!(cell_as_u64(Some(&json!(5.5))), None);
        assert_eq!(cell_as_u64(Some(&json!(0.5))), None);
        assert_eq!(cell_as_u64(Some(&json!(1e30))), None);
        assert_eq!(cell_as_u64(Some(&json!(0.0))), Some(0));
        assert_eq!(cell_as_u64(Some(&json!(-0.0))), Some(0));
        assert_eq!(
            cell_as_u64(Some(&json!(9007199254740992.0))),
            Some(9007199254740992)
        );

        // The bound itself. 2^64 is the first REJECTED value and
        // 2^64 - 2048 the last accepted one. An inclusive bound would admit
        // 2^64 and cast it to `u64::MAX`, and no other assertion here would
        // notice.
        assert_eq!(
            cell_as_u64(Some(&json!(18_446_744_073_709_551_616.0_f64))),
            None
        );
        assert_eq!(
            cell_as_u64(Some(&json!(18_446_744_073_709_549_568.0_f64))),
            Some(18_446_744_073_709_549_568)
        );

        // `u64::MAX` is reachable only as an integer or a string.
        assert_eq!(cell_as_u64(Some(&json!(u64::MAX))), Some(u64::MAX));
        assert_eq!(
            cell_as_u64(Some(&json!("18446744073709551615"))),
            Some(u64::MAX)
        );
    }

    /// Test dialect that mirrors Databricks behavior for rocky-core tests.
    struct TestDialect;

    impl SqlDialect for TestDialect {
        fn watermark_hold_back(
            &self,
            _timestamp_col: &str,
            _held_max: &chrono::DateTime<chrono::Utc>,
            _nulls: crate::traits::NullTimestamps,
        ) -> AdapterResult<String> {
            unimplemented!("not used by this test dialect")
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
            _target: &str,
            _source_sql: &str,
            _keys: &[std::sync::Arc<str>],
            _update_cols: &ColumnSelection,
        ) -> AdapterResult<String> {
            unimplemented!()
        }

        fn select_clause(
            &self,
            _columns: &ColumnSelection,
            _metadata: &[MetadataColumn],
        ) -> AdapterResult<String> {
            unimplemented!()
        }

        fn watermark_where(
            &self,
            _timestamp_col: &str,
            _last_watermark: Option<&chrono::DateTime<chrono::Utc>>,
        ) -> AdapterResult<String> {
            unimplemented!()
        }

        fn describe_table_sql(&self, table_ref: &str) -> String {
            format!("DESCRIBE TABLE {table_ref}")
        }

        fn drop_table_sql(&self, table_ref: &str) -> String {
            format!("DROP TABLE IF EXISTS {table_ref}")
        }

        fn create_catalog_sql(&self, _name: &str) -> Option<AdapterResult<String>> {
            None
        }

        fn create_schema_sql(
            &self,
            _catalog: &str,
            _schema: &str,
        ) -> Option<AdapterResult<String>> {
            None
        }

        fn tablesample_clause(&self, percent: u32) -> Option<String> {
            Some(format!("TABLESAMPLE ({percent} PERCENT)"))
        }

        fn insert_overwrite_partition(
            &self,
            _target: &str,
            _partition_filter: &str,
            _select_sql: &str,
        ) -> AdapterResult<Vec<String>> {
            unimplemented!()
        }
    }

    fn dialect() -> TestDialect {
        TestDialect
    }

    fn col(name: &str) -> ColumnInfo {
        ColumnInfo {
            name: name.to_string(),
            data_type: "STRING".to_string(),
            nullable: true,
        }
    }

    fn table() -> TableRef {
        TableRef {
            catalog: "cat".into(),
            schema: "sch".into(),
            table: "tbl".into(),
        }
    }

    #[test]
    fn test_row_count_pass() {
        let r = check_row_count(100, 100);
        assert!(r.passed);
        assert_eq!(r.name, "row_count");
    }

    #[test]
    fn test_row_count_fail() {
        let r = check_row_count(100, 99);
        assert!(!r.passed);
    }

    #[test]
    fn test_column_match_pass() {
        let source = vec![col("id"), col("name")];
        let target = vec![col("id"), col("name")];
        let r = check_column_match(&source, &target, &[]);
        assert!(r.passed);
    }

    #[test]
    fn test_column_match_missing() {
        let source = vec![col("id"), col("name"), col("email")];
        let target = vec![col("id"), col("name")];
        let r = check_column_match(&source, &target, &[]);
        assert!(!r.passed);
        if let CheckDetails::ColumnMatch { missing, extra } = &r.details {
            assert_eq!(missing, &["email"]);
            assert!(extra.is_empty());
        }
    }

    #[test]
    fn test_column_match_extra() {
        let source = vec![col("id")];
        let target = vec![col("id"), col("old_col")];
        let r = check_column_match(&source, &target, &[]);
        assert!(!r.passed);
        if let CheckDetails::ColumnMatch { missing, extra } = &r.details {
            assert!(missing.is_empty());
            assert_eq!(extra, &["old_col"]);
        }
    }

    #[test]
    fn test_column_match_case_insensitive() {
        let source = vec![col("ID"), col("Name")];
        let target = vec![col("id"), col("name")];
        let r = check_column_match(&source, &target, &[]);
        assert!(r.passed);
    }

    #[test]
    fn test_column_match_exclude_metadata_columns() {
        let source = vec![col("id"), col("name")];
        let target = vec![col("id"), col("name"), col("_rocky_loaded_at")];
        // Without exclude: fails (_rocky_loaded_at is extra)
        let r = check_column_match(&source, &target, &[]);
        assert!(!r.passed);
        // With exclude: passes (_rocky_loaded_at is ignored)
        let r = check_column_match(&source, &target, &["_rocky_loaded_at".into()]);
        assert!(r.passed);
    }

    #[test]
    fn test_freshness_pass() {
        let r = check_freshness(300, 86400);
        assert!(r.passed);
    }

    #[test]
    fn test_freshness_fail() {
        let r = check_freshness(100000, 86400);
        assert!(!r.passed);
    }

    /// The `[checks.freshness]` outcome table, for both spellings. A
    /// deprecated block must grade exactly as `check_freshness` +
    /// "configured severity" did before the levels existed.
    #[test]
    fn grade_freshness_outcome_table() {
        use crate::config::FreshnessConfig;
        let parse = |toml_text: &str| -> FreshnessConfig {
            toml::from_str(toml_text).expect("freshness block parses")
        };
        let grade = |cfg: &FreshnessConfig, lag: u64| {
            let r = grade_freshness(lag, &cfg.thresholds());
            let CheckDetails::Freshness {
                threshold_seconds, ..
            } = r.details
            else {
                panic!("freshness details");
            };
            (r.passed, r.severity, threshold_seconds)
        };
        use TestSeverity::{Error, Warning};

        let both = parse("warn_after = \"1h\"\nerror_after = \"2h\"");
        assert_eq!(grade(&both, 60), (true, Warning, 3_600));
        assert_eq!(grade(&both, 3_600), (true, Warning, 3_600));
        assert_eq!(grade(&both, 3_601), (false, Warning, 3_600));
        assert_eq!(grade(&both, 7_200), (false, Warning, 3_600));
        assert_eq!(grade(&both, 7_201), (false, Error, 7_200));
        let error_only = parse("error_after = \"1h\"");
        assert_eq!(grade(&error_only, 3_600), (true, Error, 3_600));
        assert_eq!(grade(&error_only, 3_601), (false, Error, 3_600));
        let warn_only = parse("warn_after = \"1h\"");
        assert_eq!(grade(&warn_only, 3_601), (false, Warning, 3_600));

        // Every deprecated block grades as before: passed iff lag <=
        // threshold, at the configured severity (default error), with the
        // configured threshold reported.
        for (text, severity) in [
            ("threshold_seconds = 3600", Error),
            ("threshold_seconds = 3600\nseverity = \"error\"", Error),
            ("threshold_seconds = 3600\nseverity = \"warning\"", Warning),
        ] {
            let old = parse(text);
            for lag in [0, 3_599, 3_600, 3_601, 1_000_000] {
                let before = check_freshness(lag, 3_600);
                assert_eq!(
                    grade(&old, lag),
                    (before.passed, severity, 3_600),
                    "{text} at lag {lag}"
                );
            }
        }
    }

    #[test]
    fn test_row_count_sql() {
        let sql = generate_row_count_sql(&table(), &dialect()).unwrap();
        assert_eq!(sql, "SELECT COUNT(*) AS cnt FROM cat.sch.tbl");
    }

    #[test]
    fn test_freshness_sql() {
        let sql = generate_freshness_sql(&table(), "_fivetran_synced", &dialect()).unwrap();
        assert_eq!(
            sql,
            "SELECT MAX(\"_fivetran_synced\") AS max_ts FROM cat.sch.tbl"
        );
    }

    #[test]
    fn test_freshness_sql_rejects_bad_column() {
        assert!(generate_freshness_sql(&table(), "col; DROP TABLE", &dialect()).is_err());
    }

    #[test]
    fn test_check_result_serialization() {
        let r = check_row_count(100, 100);
        let json = serde_json::to_string(&r).unwrap();
        assert!(json.contains("row_count"));
        assert!(json.contains("source_count"));
    }

    #[test]
    fn test_null_rate_pass() {
        let r = check_null_rate("email", 0.02, 0.05);
        assert!(r.passed);
        assert_eq!(r.name, "null_rate:email");
    }

    #[test]
    fn test_null_rate_fail() {
        let r = check_null_rate("email", 0.10, 0.05);
        assert!(!r.passed);
    }

    #[test]
    fn test_null_rate_sql() {
        let sql = generate_null_rate_sql(
            &table(),
            &["email".into(), "customer_id".into()],
            10,
            &dialect(),
        )
        .unwrap();
        assert!(sql.contains("TABLESAMPLE (10 PERCENT)"));
        assert!(sql.contains("'email' AS col"));
        assert!(sql.contains("'customer_id' AS col"));
        assert!(sql.contains("UNION ALL"));
        // BigQuery reserves `nulls`, so the count takes another name.
        assert_eq!(sql.matches(" AS null_count").count(), 2);
        assert!(!sql.contains(" AS nulls"));
    }

    #[test]
    fn test_null_rate_sql_single_column() {
        let sql = generate_null_rate_sql(&table(), &["name".into()], 5, &dialect()).unwrap();
        assert!(sql.contains("TABLESAMPLE (5 PERCENT)"));
        assert!(!sql.contains("UNION ALL"));
    }

    #[test]
    fn test_null_rate_sql_rejects_bad_column() {
        assert!(generate_null_rate_sql(&table(), &["col; DROP".into()], 10, &dialect()).is_err());
    }

    #[test]
    fn test_custom_check_pass() {
        let r = check_custom("no_future_dates", "SELECT COUNT(*) ...", 0, 0);
        assert!(r.passed);
    }

    #[test]
    fn test_custom_check_fail() {
        let r = check_custom("no_future_dates", "SELECT COUNT(*) ...", 5, 0);
        assert!(!r.passed);
    }

    #[test]
    fn test_custom_check_sql_template() {
        let sql = generate_custom_check_sql(
            &table(),
            "SELECT COUNT(*) FROM {target} WHERE created_at > CURRENT_TIMESTAMP()",
            &dialect(),
        )
        .unwrap();
        assert_eq!(
            sql,
            "SELECT COUNT(*) FROM cat.sch.tbl WHERE created_at > CURRENT_TIMESTAMP()"
        );
    }

    #[test]
    fn test_custom_check_sql_multiple_placeholders() {
        let sql = generate_custom_check_sql(
            &table(),
            "SELECT COUNT(*) FROM {target} t1 JOIN {target} t2 ON t1.id = t2.parent_id",
            &dialect(),
        )
        .unwrap();
        assert!(sql.contains("FROM cat.sch.tbl t1 JOIN cat.sch.tbl t2"));
    }

    #[test]
    fn test_null_rate_serialization() {
        let r = check_null_rate("email", 0.03, 0.05);
        let json = serde_json::to_string(&r).unwrap();
        assert!(json.contains("null_rate"));
        assert!(json.contains("email"));
    }

    #[test]
    fn test_custom_check_serialization() {
        let r = check_custom("my_check", "SELECT 1", 0, 0);
        let json = serde_json::to_string(&r).unwrap();
        assert!(json.contains("my_check"));
    }

    fn sibling(schema: &str, table: &str) -> TableRef {
        TableRef {
            catalog: "cat".into(),
            schema: schema.into(),
            table: table.into(),
        }
    }

    #[test]
    fn test_cross_source_overlap_sql_single_key() {
        let siblings = vec![sibling("s1", "orders"), sibling("s2", "orders")];
        let sql =
            generate_cross_source_overlap_sql(&siblings, &["_fivetran_id".into()], &dialect())
                .unwrap();
        assert!(sql.contains("UNION ALL"), "must union the siblings: {sql}");
        assert!(sql.contains("COUNT(DISTINCT _src) > 1"));
        assert!(sql.contains("GROUP BY _fivetran_id"));
        assert!(sql.contains("'cat.s1.orders' AS _src FROM cat.s1.orders"));
        assert!(sql.contains("'cat.s2.orders' AS _src FROM cat.s2.orders"));
        assert!(sql.contains("_fivetran_id IS NOT NULL"));
    }

    #[test]
    fn test_cross_source_overlap_sql_composite_key() {
        let siblings = vec![sibling("s1", "t"), sibling("s2", "t")];
        let sql = generate_cross_source_overlap_sql(
            &siblings,
            &["clientid".into(), "databaseid".into()],
            &dialect(),
        )
        .unwrap();
        assert!(sql.contains("clientid, databaseid"));
        assert!(sql.contains("clientid IS NOT NULL AND databaseid IS NOT NULL"));
        assert!(sql.contains("GROUP BY clientid, databaseid"));
    }

    #[test]
    fn test_cross_source_overlap_key_expr_refuses_a_statement_terminator() {
        // `key_expr` is free-text SQL from `rocky.toml` and lands three times
        // in one query (inner SELECT, outer SELECT, GROUP BY) — issue #1524.
        let siblings = vec![sibling("s1", "t"), sibling("s2", "t")];
        let err = generate_cross_source_overlap_sql(
            &siblings,
            &["md5(a)); SELECT 1; --".into()],
            &dialect(),
        )
        .unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("statement terminator"), "{msg}");
        assert!(msg.contains("cross_source_overlap `key_expr`"), "{msg}");
    }

    struct SnowflakeNamed;
    impl SqlDialect for SnowflakeNamed {
        fn watermark_hold_back(
            &self,
            _timestamp_col: &str,
            _held_max: &chrono::DateTime<chrono::Utc>,
            _nulls: crate::traits::NullTimestamps,
        ) -> AdapterResult<String> {
            unimplemented!("not used by this test dialect")
        }

        fn name(&self) -> &'static str {
            "snowflake"
        }
        fn literal_escape(&self) -> crate::traits::LiteralEscape {
            TestDialect.literal_escape()
        }
        fn format_table_ref(
            &self,
            c: &str,
            s: &str,
            t: &str,
        ) -> crate::traits::AdapterResult<String> {
            TestDialect.format_table_ref(c, s, t)
        }
        fn create_table_as(&self, a: &str, b: &str) -> String {
            TestDialect.create_table_as(a, b)
        }
        fn insert_into(&self, a: &str, b: &str) -> String {
            TestDialect.insert_into(a, b)
        }
        fn merge_into(
            &self,
            a: &str,
            b: &str,
            c: &[std::sync::Arc<str>],
            d: &rocky_ir::ColumnSelection,
        ) -> crate::traits::AdapterResult<String> {
            TestDialect.merge_into(a, b, c, d)
        }
        fn select_clause(
            &self,
            a: &rocky_ir::ColumnSelection,
            b: &[rocky_ir::MetadataColumn],
        ) -> crate::traits::AdapterResult<String> {
            TestDialect.select_clause(a, b)
        }
        fn watermark_where(
            &self,
            a: &str,
            b: Option<&chrono::DateTime<chrono::Utc>>,
        ) -> crate::traits::AdapterResult<String> {
            TestDialect.watermark_where(a, b)
        }
        fn describe_table_sql(&self, t: &str) -> String {
            TestDialect.describe_table_sql(t)
        }
        fn drop_table_sql(&self, t: &str) -> String {
            TestDialect.drop_table_sql(t)
        }
        fn create_catalog_sql(&self, a: &str) -> Option<crate::traits::AdapterResult<String>> {
            TestDialect.create_catalog_sql(a)
        }
        fn create_schema_sql(
            &self,
            a: &str,
            b: &str,
        ) -> Option<crate::traits::AdapterResult<String>> {
            TestDialect.create_schema_sql(a, b)
        }
        fn tablesample_clause(&self, a: u32) -> Option<String> {
            TestDialect.tablesample_clause(a)
        }
        fn insert_overwrite_partition(
            &self,
            a: &str,
            b: &str,
            c: &str,
        ) -> crate::traits::AdapterResult<Vec<String>> {
            TestDialect.insert_overwrite_partition(a, b, c)
        }
    }

    /// The cross-source key route really threads ITS dialect.
    ///
    /// Every other test here passes `TestDialect`, whose `name()` takes the
    /// trait default `"unknown"` and therefore parses generically — so none
    /// of them could tell a correct call site from one that hardcoded
    /// generic. `a->'k'` separates the two: generic parses it as an operator,
    /// snowflake parses `->` as the lambda arrow and refuses it.
    #[test]
    fn the_cross_source_key_route_threads_its_own_dialect() {
        let siblings = vec![sibling("s1", "t"), sibling("s2", "t")];
        generate_cross_source_overlap_sql(&siblings, &["(a->'k')".into()], &dialect())
            .expect("generic accepts the operator");
        generate_cross_source_overlap_sql(&siblings, &["(a->'k')".into()], &SnowflakeNamed)
            .expect_err("snowflake must not accept it");
    }

    /// The same content boundary as every other user expression spliced into
    /// generated SQL. The terminator check above stops a key ENDING the
    /// statement; it does not stop one that stays inside the expression and
    /// still reads a file, a secret or session state.
    ///
    /// This site had NO test until the mutation check found it: removing the
    /// validator call left every cross-source test passing.
    #[test]
    fn test_cross_source_overlap_key_expr_refuses_a_disallowed_function() {
        let siblings = vec![sibling("s1", "t"), sibling("s2", "t")];
        let err = generate_cross_source_overlap_sql(&siblings, &["my_udf(a)".into()], &dialect())
            .unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("my_udf"), "must name the function: {msg}");
        assert!(
            msg.contains("cross_source_overlap `key_expr`"),
            "must name the field: {msg}"
        );
    }

    /// The CHANGELOG for #1971 names `cross_source_overlap`'s `key_expr`
    /// alongside `unique_expr`'s — both go through the same `GroupingKey`
    /// mode, so both need the fixed advice pinned at their own entry point,
    /// not only at `unique_expr`'s in `rocky-core/src/tests.rs`.
    #[test]
    fn test_cross_source_overlap_key_expr_refuses_a_volatile_function_with_its_own_advice() {
        let siblings = vec![sibling("s1", "t"), sibling("s2", "t")];
        let err = generate_cross_source_overlap_sql(&siblings, &["now()".into()], &dialect())
            .unwrap_err();
        let msg = err.to_string();
        assert!(
            msg.contains("A value that can change between evaluations cannot be a key"),
            "{msg}"
        );
        assert!(!msg.contains("CHECK_EXPRESSION_FUNCTIONS"), "{msg}");
    }

    #[test]
    fn test_cross_source_overlap_key_expr_accepts_quoted_literals() {
        // The shipped POC key: quoted `'|'` separator, balanced, no terminator.
        let siblings = vec![sibling("s1", "t"), sibling("s2", "t")];
        let sql = generate_cross_source_overlap_sql(
            &siblings,
            &["md5(CAST(customer_id AS VARCHAR) || '|' || CAST(order_date AS VARCHAR))".into()],
            &dialect(),
        )
        .unwrap();
        assert!(sql.contains("md5(CAST(customer_id AS VARCHAR)"), "{sql}");
    }

    #[test]
    fn test_cross_source_overlap_not_evaluated_is_distinct_from_zero_overlap() {
        // A genuine measurement of zero overlap PASSES.
        let measured = check_cross_source_overlap("x", 0, 0, vec![], vec![], TestSeverity::Error);
        assert!(measured.passed);
        assert!(
            measured.not_evaluated.is_none(),
            "a measurement carries no reason"
        );
        match &measured.details {
            CheckDetails::CrossSourceOverlap { overlap_count, .. } => {
                assert_eq!(*overlap_count, 0);
            }
            other => panic!("expected CrossSourceOverlap, got {other:?}"),
        }

        // A check that never ran FAILS and says so, so a consumer cannot read
        // its `overlap_count: 0` as "no overlap found".
        let skipped = cross_source_overlap_not_evaluated(
            "x",
            vec!["cat.s1.t".into()],
            "key expression refused",
        );
        assert!(!skipped.passed, "a check that did not run must not pass");
        assert_eq!(
            skipped.not_evaluated.as_deref(),
            Some("key expression refused")
        );
        assert!(matches!(
            skipped.details,
            CheckDetails::CrossSourceOverlap {
                overlap_count: 0,
                ..
            }
        ));
    }

    /// `not_evaluated` is one field for every check kind, and it is absent
    /// from the wire form of a check that ran (#1602). Every such constructor
    /// is also hard-coded to [`TestSeverity::Error`] (#1741) — none of them
    /// takes a severity, so a check that did not run cannot be advisory.
    ///
    /// All SEVEN are listed below. Keep them in step with
    /// `grep -c "^pub fn .*_not_evaluated" checks.rs`: this list said "every
    /// constructor" while covering six, and the missing one
    /// (`column_match_not_evaluated`) was found by review, not by the test.
    #[test]
    fn not_evaluated_constructors_fail_and_round_trip_through_json() {
        let cases: Vec<CheckResult> = vec![
            row_count_not_evaluated("source: the row count query failed: boom"),
            freshness_not_evaluated(3600, "could not read 'yesterday' as a timestamp"),
            null_rate_not_evaluated("email", 0.1, "the null-rate query failed: boom"),
            assertion_not_evaluated(
                "not_null:id",
                "not_null",
                Some("id".into()),
                "the assertion query returned no readable count",
            ),
            custom_not_evaluated("no_dupes", "SELECT 1", 0, "custom check query failed: boom"),
            // Omitted until the independent review of #1780 caught it: the
            // test's doc comment claimed to cover EVERY such constructor and
            // covered six of seven.
            column_match_not_evaluated("the column list could not be read"),
            cross_source_overlap_not_evaluated(
                "cross_source_overlap:shopify.orders",
                vec!["cat.s1.orders".into()],
                "key expression refused",
            ),
        ];
        for check in &cases {
            assert!(
                !check.passed,
                "{}: a check that did not run must not pass",
                check.name
            );
            assert_eq!(
                check.severity,
                TestSeverity::Error,
                "{}: a check that did not run is never advisory (#1741)",
                check.name
            );
            let reason = check
                .not_evaluated
                .as_deref()
                .unwrap_or_else(|| panic!("{}: carries the reason", check.name));
            let json = serde_json::to_value(check).unwrap();
            assert_eq!(json["passed"], false, "{json}");
            assert_eq!(json["not_evaluated"], reason, "{json}");
            let back: CheckResult = serde_json::from_value(json.clone()).unwrap();
            assert_eq!(back.not_evaluated.as_deref(), Some(reason), "{json}");
            assert_eq!(
                std::mem::discriminant(&back.details),
                std::mem::discriminant(&check.details),
                "the details variant survives the round trip: {json}"
            );
        }

        // A check that ran carries no reason and no key.
        let measured = check_row_count(3, 3);
        assert!(measured.passed);
        let json = serde_json::to_value(&measured).unwrap();
        assert!(json.get("not_evaluated").is_none(), "{json}");
        let back: CheckResult = serde_json::from_value(json).unwrap();
        assert!(back.not_evaluated.is_none());
        assert!(matches!(
            back.details,
            CheckDetails::RowCount {
                source_count: 3,
                target_count: 3
            }
        ));
    }

    #[test]
    fn test_cross_source_overlap_check_pass_fail() {
        let pass = check_cross_source_overlap("x", 0, 0, vec![], vec![], TestSeverity::Warning);
        assert!(pass.passed);
        let fail = check_cross_source_overlap(
            "x",
            3,
            0,
            vec!["cat.s1.t".into(), "cat.s2.t".into()],
            vec!["k1".into()],
            TestSeverity::Error,
        );
        assert!(!fail.passed);
        // max_overlap_rows tolerance.
        let within = check_cross_source_overlap("x", 2, 5, vec![], vec![], TestSeverity::Error);
        assert!(within.passed);
    }
}
