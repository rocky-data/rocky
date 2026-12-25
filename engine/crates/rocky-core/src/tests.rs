use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use thiserror::Error;

use rocky_sql::validation;

/// Errors from declarative test SQL generation.
#[derive(Debug, Error)]
pub enum TestGenError {
    #[error("validation error: {0}")]
    Validation(#[from] validation::ValidationError),

    #[error("test '{test_type}' requires a column but none was provided")]
    MissingColumn { test_type: String },

    #[error("accepted_values test requires at least one value")]
    EmptyAcceptedValues,

    #[error("relationships test requires 'to_table' and 'to_column'")]
    MissingRelationshipTarget,

    #[error("expression test requires an 'expression' field")]
    MissingExpression,

    #[error("unique_expr test requires a non-empty 'key_expr' field")]
    EmptyKeyExpr,

    #[error("row_count_range test requires at least one of 'min' or 'max'")]
    MissingRange,

    #[error("in_range test requires at least one of 'min' or 'max'")]
    MissingInRangeBound,

    #[error(
        "in_range bound '{value}' must parse as a number — `in_range` supports numeric ranges only; use `time_window` or `expression` for temporal bounds"
    )]
    InvalidInRangeBound { value: String },

    #[error("regex_match test requires a non-empty 'pattern'")]
    EmptyRegexPattern,

    #[error(
        "regex_match pattern contains unsafe character '{found}'; patterns may not contain single quotes, backticks, or semicolons"
    )]
    UnsafeRegexPattern { found: char },

    #[error("regex_match test is not supported by this adapter: {0}")]
    RegexNotSupported(String),

    #[error("aggregate test op '{op}' requires a 'column' (not needed only for 'count')")]
    AggregateMissingColumn { op: String },

    #[error("aggregate test 'value' '{value}' must parse as a number")]
    InvalidAggregateValue { value: String },

    #[error("composite test requires at least two columns in 'columns'")]
    CompositeTooFewColumns,

    #[error("time_window 'older_than_n_days' requires a 'days' field")]
    TimeWindowMissingDays,

    #[error("time_window test is not supported by this adapter: {0}")]
    TimeWindowNotSupported(String),
}

/// Severity of a test failure.
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum TestSeverity {
    /// Test failure is a hard error — pipeline fails.
    #[default]
    Error,
    /// Test failure is a warning — pipeline continues.
    Warning,
}

/// The kind of declarative test.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum TestType {
    /// Assert that a column contains no NULL values.
    NotNull,
    /// Assert that a column contains only unique values.
    Unique,
    /// Assert that a column contains only values from a fixed set.
    AcceptedValues {
        /// The allowed values. Compared as string literals.
        values: Vec<String>,
    },
    /// Assert that every non-NULL value in a column exists in a
    /// referenced table's column (referential integrity).
    Relationships {
        /// Fully-qualified target table (`catalog.schema.table`).
        to_table: String,
        /// Column in the target table to join against.
        to_column: String,
    },
    /// Assert that a custom SQL expression holds for every row.
    Expression {
        /// A SQL boolean expression. Rows where `NOT (expression)` are failures.
        expression: String,
    },
    /// Assert that the table's row count falls within an inclusive range.
    RowCountRange {
        /// Minimum row count (inclusive). `None` means no lower bound.
        #[serde(default)]
        min: Option<u64>,
        /// Maximum row count (inclusive). `None` means no upper bound.
        #[serde(default)]
        max: Option<u64>,
    },
    /// Assert that a column's values fall within a numeric range
    /// (inclusive, half-open either side). `in_range` supports
    /// numeric bounds only — use `time_window` or `expression` for
    /// temporal comparisons.
    ///
    /// NULL column values pass (consistent with existing `NOT IN` /
    /// `NOT (expr)` semantics).
    InRange {
        /// Minimum value (inclusive). `None` means no lower bound.
        #[serde(default)]
        min: Option<String>,
        /// Maximum value (inclusive). `None` means no upper bound.
        #[serde(default)]
        max: Option<String>,
    },
    /// Assert that a column's values match a regular expression.
    ///
    /// Dialect-specific operator (`REGEXP` / `RLIKE` / `REGEXP_LIKE` /
    /// `REGEXP_CONTAINS`) is produced by [`SqlDialect::regex_match_predicate`].
    /// Patterns are validated against a strict allowlist that rejects
    /// single quotes, backticks, and semicolons.
    ///
    /// NULL column values pass.
    RegexMatch {
        /// The regex pattern. Dialect-specific syntax — stick to the
        /// portable subset (character classes, anchors, quantifiers).
        pattern: String,
    },
    /// Assert that an aggregate (`sum`, `count`, `avg`, `min`, `max`) of
    /// a column satisfies a comparison against a numeric threshold. The
    /// comparison is what **passes** — e.g. `op = "sum", cmp = "gt",
    /// value = "0"` means "sum(col) > 0 passes; otherwise fails".
    ///
    /// Table-level; not quarantinable. Use `count` (no column) for the
    /// row-count-based variants that `row_count_range` can't express
    /// (equality, strict inequalities).
    Aggregate {
        /// Aggregate operator.
        op: AggregateOp,
        /// Comparison between `op(column)` and `value`. The check passes
        /// when the comparison is true.
        cmp: AggregateCmp,
        /// Threshold to compare against. Parsed as `f64`.
        value: String,
    },
    /// Assert that a combination of columns is unique across all rows.
    /// Extends [`TestType::Unique`] to composite keys.
    ///
    /// Set-based; not quarantinable.
    Composite {
        /// The kind of composite assertion. Currently `unique` only —
        /// kept as an enum to leave room for `not_null_any` /
        /// `not_null_all` in a later phase without another TestType.
        kind: CompositeKind,
        /// Columns that together form the key. Must have at least two
        /// entries (single-column uniqueness is covered by `Unique`).
        columns: Vec<String>,
    },
    /// Assert that a derived **key expression** is unique across all rows —
    /// the `GROUP BY <expr> HAVING COUNT(*) > 1` form that neither `Unique`
    /// (single column) nor `Composite` (column tuple) can express. The
    /// meaningful identity is a *computed* value (e.g. a surrogate built to
    /// be stable across a multi-tenant union), not any stored column.
    ///
    /// `key_expr` is a SQL scalar expression evaluated against the target
    /// (e.g. `md5(databasename || '-' || id)`). Rocky does not parse it — it is
    /// spliced into the generated query as written, minus one narrow check: SQL
    /// generation refuses a `;` outside a literal or comment, and refuses any
    /// construct the five target dialects lex differently (see
    /// `rocky_sql::validation::reject_statement_terminator`). That stops the
    /// fragment ending Rocky's statement. It does NOT make the fragment a
    /// single expression — parentheses are not tracked, so it can still close
    /// Rocky's parenthesis and add clauses — and nothing bounds what it may
    /// READ. It runs with the project's warehouse credentials.
    ///
    /// Set-based; not quarantinable. Mirrors `Unique`'s NULL handling (NULL
    /// keys are not excluded; use `filter` to scope them out).
    UniqueExpr {
        /// SQL scalar expression whose value must be unique across rows.
        key_expr: String,
    },
    /// First-class sugar for `col <= CURRENT_TIMESTAMP()` — no timestamp
    /// in the future. Row-level; quarantinable (NULL column values pass).
    NotInFuture,
    /// First-class sugar for `col <= CURRENT_DATE - N days` — every row's
    /// timestamp must be at least `days` days old. Row-level;
    /// quarantinable (NULL column values pass). Dialect-specific: uses
    /// [`SqlDialect::date_minus_days_expr`].
    OlderThanNDays {
        /// N — days in the past. Must be > 0.
        days: u32,
    },
}

/// Aggregate operator used by [`TestType::Aggregate`].
#[derive(Debug, Clone, Copy, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum AggregateOp {
    /// `SUM(column)` — column required.
    Sum,
    /// `COUNT(*)` — column ignored.
    Count,
    /// `AVG(column)` — column required.
    Avg,
    /// `MIN(column)` — column required.
    Min,
    /// `MAX(column)` — column required.
    Max,
}

impl AggregateOp {
    fn sql(
        &self,
        column: Option<&str>,
        dialect: Option<&dyn crate::traits::SqlDialect>,
    ) -> Result<String, TestGenError> {
        match self {
            AggregateOp::Count => Ok("COUNT(*)".to_string()),
            other => {
                let col = column.ok_or_else(|| TestGenError::AggregateMissingColumn {
                    op: format!("{other:?}").to_lowercase(),
                })?;
                validation::validate_identifier(col)?;
                let col = column_sql(dialect, col);
                let name = match other {
                    AggregateOp::Sum => "SUM",
                    AggregateOp::Avg => "AVG",
                    AggregateOp::Min => "MIN",
                    AggregateOp::Max => "MAX",
                    AggregateOp::Count => unreachable!(),
                };
                Ok(format!("{name}({col})"))
            }
        }
    }
}

/// Comparison operator used by [`TestType::Aggregate`].
///
/// Deserialized from the tokens `"lt"`, `"lte"`, `"gt"`, `"gte"`, `"eq"`,
/// `"ne"` (and their symbolic aliases `"<"`, `"<="`, `">"`, `">="`,
/// `"=="`, `"!="`).
// `JsonSchema` is hand-written below — schemars derives the schema enum
// from `rename` only, dropping the symbolic `alias` forms. The deserializer
// accepts both shapes (`"lt"` and `"<"`); the IDE schema must too.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub enum AggregateCmp {
    #[serde(rename = "lt", alias = "<")]
    Lt,
    #[serde(rename = "lte", alias = "<=")]
    Lte,
    #[serde(rename = "gt", alias = ">")]
    Gt,
    #[serde(rename = "gte", alias = ">=")]
    Gte,
    #[serde(rename = "eq", alias = "==")]
    Eq,
    #[serde(rename = "ne", alias = "!=")]
    Ne,
}

impl JsonSchema for AggregateCmp {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        "AggregateCmp".into()
    }

    fn json_schema(_: &mut schemars::SchemaGenerator) -> schemars::Schema {
        schemars::json_schema!({
            "description": "Comparison operator for `Aggregate` assertions. Each comparison has a long form (`lt`, `lte`, `gt`, `gte`, `eq`, `ne`) and an equivalent symbolic alias (`<`, `<=`, `>`, `>=`, `==`, `!=`).",
            "type": "string",
            "enum": ["lt", "<", "lte", "<=", "gt", ">", "gte", ">=", "eq", "==", "ne", "!="]
        })
    }
}

impl AggregateCmp {
    fn sql(&self) -> &'static str {
        match self {
            AggregateCmp::Lt => "<",
            AggregateCmp::Lte => "<=",
            AggregateCmp::Gt => ">",
            AggregateCmp::Gte => ">=",
            AggregateCmp::Eq => "=",
            AggregateCmp::Ne => "<>",
        }
    }
}

/// Kind of composite (multi-column) assertion.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum CompositeKind {
    /// `(col1, col2, ...)` is unique across all rows.
    Unique,
}

/// A single declarative test declared in a model sidecar TOML.
///
/// Sidecar format:
/// ```toml
/// [[tests]]
/// type = "not_null"
/// column = "order_id"
///
/// [[tests]]
/// type = "accepted_values"
/// column = "status"
/// values = ["pending", "shipped", "delivered"]
/// severity = "warning"
///
/// [[tests]]
/// type = "row_count_range"
/// min = 1
/// ```
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct TestDecl {
    /// The test type and its type-specific parameters.
    #[serde(flatten)]
    pub test_type: TestType,

    /// Column under test. Required for `not_null`, `unique`,
    /// `accepted_values`, `relationships`, `in_range`, `regex_match`.
    /// Ignored for `expression` and `row_count_range`.
    #[serde(default)]
    pub column: Option<String>,

    /// Severity of failure. Defaults to `error`.
    #[serde(default)]
    pub severity: TestSeverity,

    /// Optional SQL boolean predicate that scopes the assertion to a
    /// subset of rows. When set, only rows where `(filter)` evaluates
    /// to `TRUE` are subject to the assertion — rows where the filter
    /// is `FALSE` or `NULL` pass unconditionally.
    ///
    /// Filter is user-supplied SQL, spliced in as written (same contract as
    /// `expression`). SQL generation applies the same narrow refusal — see
    /// [`TestType::UniqueExpr`] for exactly what it does and does not bound.
    ///
    /// Example: `filter = "created_at > current_date - interval 30 day"`
    /// restricts a `not_null` check to rows created in the last 30 days.
    #[serde(default)]
    pub filter: Option<String>,
}

/// Short snake_case tag for each [`TestType`] variant — embedded in assertion
/// `CheckResult` details and used to synthesize an assertion's name when none
/// is set. Shared by the runners (`rocky-cli`) and the `rocky discover`
/// check-name projection so a synthesized name resolves identically on both.
pub fn test_type_kind(t: &TestType) -> &'static str {
    match t {
        TestType::NotNull => "not_null",
        TestType::Unique => "unique",
        TestType::UniqueExpr { .. } => "unique_expr",
        TestType::AcceptedValues { .. } => "accepted_values",
        TestType::Relationships { .. } => "relationships",
        TestType::Expression { .. } => "expression",
        TestType::RowCountRange { .. } => "row_count_range",
        TestType::InRange { .. } => "in_range",
        TestType::RegexMatch { .. } => "regex_match",
        TestType::Aggregate { .. } => "aggregate",
        TestType::Composite { .. } => "composite",
        TestType::NotInFuture => "not_in_future",
        TestType::OlderThanNDays { .. } => "older_than_n_days",
    }
}

// ---------------------------------------------------------------------------
// SQL generation
// ---------------------------------------------------------------------------

/// Generates the assertion SQL for a declarative test.
///
/// Dialect-agnostic subset — for `RegexMatch` use
/// [`generate_test_sql_with_dialect`] instead. This wrapper returns
/// [`TestGenError::RegexNotSupported`] if the test is a `RegexMatch`.
///
/// The returned SQL is designed to be evaluated against the model's target
/// table. The caller checks the result:
///
/// - **`not_null`**: returns the count of NULL rows. Pass if 0.
/// - **`unique`**: returns rows with duplicate values. Pass if empty.
/// - **`accepted_values`**: returns distinct unexpected values. Pass if empty.
/// - **`relationships`**: returns orphaned foreign-key values. Pass if empty.
/// - **`expression`**: returns the count of violating rows. Pass if 0.
/// - **`row_count_range`**: returns the total row count. Caller asserts
///   the value falls within `[min, max]`.
/// - **`in_range`**: returns the count of rows outside `[min, max]`. Pass if 0.
pub fn generate_test_sql(test: &TestDecl, table: &str) -> Result<String, TestGenError> {
    generate_test_sql_inner(test, table, None)
}

/// Dialect-aware variant of [`generate_test_sql`]. Required for
/// `RegexMatch` (which needs a dialect-specific operator) and accepted
/// for any other kind.
pub fn generate_test_sql_with_dialect(
    test: &TestDecl,
    table: &str,
    dialect: &dyn crate::traits::SqlDialect,
) -> Result<String, TestGenError> {
    generate_test_sql_inner(test, table, Some(dialect))
}

/// Like [`generate_test_sql_with_dialect`], for a table reference the dialect
/// already rendered with [`crate::traits::SqlDialect::format_table_ref`].
///
/// That reference is quoted and validated as the warehouse writes it, so it
/// is used verbatim and not split on `.`. Use this to test the exact table a
/// run wrote: on a dialect that quotes (Snowflake), an unquoted
/// `catalog.schema.table` names a different object.
pub fn generate_test_sql_for_table_ref(
    test: &TestDecl,
    table_ref: &str,
    dialect: &dyn crate::traits::SqlDialect,
) -> Result<String, TestGenError> {
    generate_test_sql_unchecked_table(test, table_ref, Some(dialect))
}

/// One query for several default-config `not_null` tests on the same table
/// (#2756).
///
/// Returns one row with one count per column, in `columns` order, aliased
/// `rocky_n0`, `rocky_n1`, ... Each count is the number of rows where that
/// column `IS NULL` — exactly what the single `not_null` query counts.
/// `COUNT(CASE ...)` is `0` on an empty table, never NULL, as the single
/// `COUNT(*)` is.
///
/// `table_ref` is trusted, as in [`generate_test_sql_for_table_ref`]: the
/// dialect rendered it. Every column is validated before it is spliced in.
pub fn generate_batched_not_null_sql(
    columns: &[&str],
    table_ref: &str,
    dialect: &dyn crate::traits::SqlDialect,
) -> Result<String, TestGenError> {
    let mut items = Vec::with_capacity(columns.len());
    for (i, col) in columns.iter().enumerate() {
        validation::validate_identifier(col)?;
        let col = dialect.bare_column_identifier(col);
        items.push(format!(
            "COUNT(CASE WHEN {col} IS NULL THEN 1 END) AS rocky_n{i}"
        ));
    }
    Ok(format!("SELECT {} FROM {table_ref}", items.join(", ")))
}

/// One query for several default-config `unique` tests on the same table
/// (#2756).
///
/// One `UNION ALL` arm per column. Arm `i` returns the row
/// `(i, number of duplicate groups)`, where a duplicate group is exactly a
/// row the single `unique` query returns (`GROUP BY col HAVING COUNT(*) > 1`).
/// So the NULL group counts when two or more rows are NULL, as it does in
/// the single query. Read the result by the index column, not by row order.
///
/// `table_ref` is trusted, as in [`generate_test_sql_for_table_ref`]: the
/// dialect rendered it. Every column is validated before it is spliced in.
pub fn generate_batched_unique_sql(
    columns: &[&str],
    table_ref: &str,
    dialect: &dyn crate::traits::SqlDialect,
) -> Result<String, TestGenError> {
    let mut arms = Vec::with_capacity(columns.len());
    for (i, col) in columns.iter().enumerate() {
        validation::validate_identifier(col)?;
        let col = dialect.bare_column_identifier(col);
        arms.push(format!(
            "SELECT {i} AS rocky_index, COUNT(*) AS rocky_failing FROM \
             (SELECT {col} FROM {table_ref} GROUP BY {col} HAVING COUNT(*) > 1) AS rocky_d{i}"
        ));
    }
    Ok(arms.join(" UNION ALL "))
}

fn generate_test_sql_inner(
    test: &TestDecl,
    table: &str,
    dialect: Option<&dyn crate::traits::SqlDialect>,
) -> Result<String, TestGenError> {
    // Table may be fully-qualified (catalog.schema.table), so validate each
    // dot-separated component individually — same approach as the
    // `Relationships` variant uses for `to_table`.
    for part in table.split('.') {
        validation::validate_identifier(part)?;
    }
    generate_test_sql_unchecked_table(test, table, dialect)
}

/// A validated column name as the statement writes it: quoted, so that a
/// reserved word (`order`) stays usable, and resolving as the bare name would.
/// Without a dialect (no warehouse to quote for) it stays bare.
fn column_sql(dialect: Option<&dyn crate::traits::SqlDialect>, column: &str) -> String {
    match dialect {
        Some(dialect) => dialect.bare_column_identifier(column),
        None => column.to_string(),
    }
}

/// The generator body. `table` is trusted: the caller validated it (see
/// [`generate_test_sql_inner`]) or a dialect rendered it.
fn generate_test_sql_unchecked_table(
    test: &TestDecl,
    table: &str,
    dialect: Option<&dyn crate::traits::SqlDialect>,
) -> Result<String, TestGenError> {
    // Optional per-check `filter` applies to every kind by prefixing the
    // row-level WHERE clause. Unique / Relationships / RowCountRange
    // weave it in differently (see each arm).
    let filter = test
        .filter
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());

    // `filter` is user-supplied SQL spliced into every arm below, so refuse a
    // statement terminator here — before the per-arm dispatch, so a `filter`
    // on a kind that later returns its own error (e.g. `regex_match` without a
    // dialect) still reports the injection rather than the other failure.
    if let Some(f) = filter {
        let context = format!(
            "{} test `filter` on {table}",
            test_type_kind(&test.test_type)
        );
        validation::reject_statement_terminator(&context, f)?;
        // Same boundary as `expression`. A filter is spliced into the same
        // generated statement and executed with the same credentials, so a
        // disallowed function or a subquery reaches just as far from here.
        // `Filter` shares `SinglePredicate`'s rules exactly; it is a
        // separate mode only so a refusal names the right field (#1971).
        let sql_dialect =
            rocky_sql::check_expression::dialect_for(dialect.map_or("generic", |d| d.name()));
        rocky_sql::check_expression::validate_check_expression(
            &context,
            f,
            sql_dialect.as_ref(),
            rocky_sql::check_expression::ExpressionUse::Filter,
        )?;
    }

    match &test.test_type {
        TestType::NotNull => {
            let col = require_column(test, "not_null")?;
            validation::validate_identifier(col)?;
            let col = &column_sql(dialect, col);
            Ok(format!(
                "SELECT COUNT(*) FROM {table} WHERE {}{col} IS NULL",
                filter_and(filter),
            ))
        }
        TestType::Unique => {
            let col = require_column(test, "unique")?;
            validation::validate_identifier(col)?;
            let col = &column_sql(dialect, col);
            let where_clause = filter.map(|f| format!(" WHERE ({f})")).unwrap_or_default();
            Ok(format!(
                "SELECT {col}, COUNT(*) FROM {table}{where_clause} GROUP BY {col} HAVING COUNT(*) > 1"
            ))
        }
        TestType::AcceptedValues { values } => {
            let col = require_column(test, "accepted_values")?;
            validation::validate_identifier(col)?;
            let col = &column_sql(dialect, col);
            validate_accepted_values(values)?;
            let in_list = values
                .iter()
                .map(|v| accepted_value_literal(v, dialect, table))
                .collect::<Result<Vec<_>, _>>()?
                .join(", ");
            Ok(format!(
                "SELECT DISTINCT {col} FROM {table} WHERE {}{col} NOT IN ({in_list})",
                filter_and(filter),
            ))
        }
        TestType::Relationships {
            to_table,
            to_column,
        } => {
            let col = require_column(test, "relationships")?;
            validation::validate_identifier(col)?;
            let col = &column_sql(dialect, col);
            // to_table may be fully-qualified (catalog.schema.table) so we
            // validate each dot-separated component individually.
            validate_relationship_target(to_table, to_column)?;
            let to_column = column_sql(dialect, to_column);
            let filter_clause = filter.map(|f| format!("({f}) AND ")).unwrap_or_default();
            Ok(format!(
                "SELECT t.{col} FROM {table} t \
                 LEFT JOIN {to_table} r ON t.{col} = r.{to_column} \
                 WHERE {filter_clause}r.{to_column} IS NULL AND t.{col} IS NOT NULL"
            ))
        }
        TestType::Expression { expression } => {
            if expression.trim().is_empty() {
                return Err(TestGenError::MissingExpression);
            }
            // Expression is user-supplied SQL — we cannot validate it as an
            // identifier. Two gates, in order:
            //
            // 1. `reject_statement_terminator` refuses anything that could END
            //    this statement and start another, without parsing.
            // 2. `validate_check_expression` parses the fragment under the
            //    target dialect and refuses anything that is not ONE boolean
            //    expression calling only allowlisted pure scalar functions:
            //    trailing tokens (so it cannot close the `NOT (` below and
            //    add clauses), any subquery, any qualified function, any
            //    function off the list. This is the content boundary #1524
            //    asked for — a DuckDB `read_text`, a Snowflake `GETVARIABLE`,
            //    a BigQuery remote function all sit in scalar position and
            //    are refused by name.
            //
            // Both run at generation time, which is before execution on every
            // path, so a refused check shows in the deferred/executed counts
            // rather than vanishing.
            let context = format!("expression test `expression` on {table}");
            validation::reject_statement_terminator(&context, expression)?;
            let sql_dialect =
                rocky_sql::check_expression::dialect_for(dialect.map_or("generic", |d| d.name()));
            rocky_sql::check_expression::validate_check_expression(
                &context,
                expression,
                sql_dialect.as_ref(),
                // Evaluated once, in one statement: a time function here is
                // a legitimate freshness-shaped check.
                rocky_sql::check_expression::ExpressionUse::SinglePredicate,
            )?;
            Ok(format!(
                "SELECT COUNT(*) FROM {table} WHERE {}NOT ({expression})",
                filter_and(filter),
            ))
        }
        TestType::RowCountRange { min, max } => {
            if min.is_none() && max.is_none() {
                return Err(TestGenError::MissingRange);
            }
            let where_clause = filter.map(|f| format!(" WHERE ({f})")).unwrap_or_default();
            Ok(format!("SELECT COUNT(*) FROM {table}{where_clause}"))
        }
        TestType::InRange { min, max } => {
            let col = require_column(test, "in_range")?;
            validation::validate_identifier(col)?;
            let col = &column_sql(dialect, col);
            let predicate = in_range_fail_predicate(col, min.as_deref(), max.as_deref())?;
            Ok(format!(
                "SELECT COUNT(*) FROM {table} WHERE {}({predicate})",
                filter_and(filter),
            ))
        }
        TestType::RegexMatch { pattern } => {
            let col = require_column(test, "regex_match")?;
            validation::validate_identifier(col)?;
            let col = &column_sql(dialect, col);
            validate_regex_pattern(pattern)?;
            let dialect = dialect.ok_or_else(|| {
                TestGenError::RegexNotSupported(
                    "use generate_test_sql_with_dialect for regex_match".into(),
                )
            })?;
            let match_pred = dialect
                .regex_match_predicate(col, pattern)
                .map_err(|e| TestGenError::RegexNotSupported(e.to_string()))?;
            Ok(format!(
                "SELECT COUNT(*) FROM {table} WHERE {}NOT ({match_pred})",
                filter_and(filter),
            ))
        }
        TestType::Aggregate { op, cmp, value } => {
            // Validate the threshold parses as a number; emit as SQL literal.
            let n = value
                .parse::<f64>()
                .map_err(|_| TestGenError::InvalidAggregateValue {
                    value: value.clone(),
                })?;
            let op_sql = op.sql(test.column.as_deref(), dialect)?;
            let cmp_sql = cmp.sql();
            let lit = format_numeric(n);
            let where_clause = filter.map(|f| format!(" WHERE ({f})")).unwrap_or_default();
            // Return a single cell: 0 when the aggregate *passes* (cmp
            // holds), 1 otherwise. The caller treats 0 as pass, >0 as fail.
            Ok(format!(
                "SELECT CASE WHEN {op_sql} {cmp_sql} {lit} THEN 0 ELSE 1 END FROM {table}{where_clause}"
            ))
        }
        TestType::Composite { kind, columns } => {
            validate_composite_columns(columns)?;
            let cols = columns
                .iter()
                .map(|c| column_sql(dialect, c))
                .collect::<Vec<_>>()
                .join(", ");
            let where_clause = filter.map(|f| format!(" WHERE ({f})")).unwrap_or_default();
            match kind {
                CompositeKind::Unique => Ok(format!(
                    "SELECT {cols}, COUNT(*) FROM {table}{where_clause} GROUP BY {cols} HAVING COUNT(*) > 1"
                )),
            }
        }
        TestType::UniqueExpr { key_expr } => {
            if key_expr.trim().is_empty() {
                return Err(TestGenError::EmptyKeyExpr);
            }
            // key_expr is user-supplied SQL (same contract as Expression) —
            // not an identifier, so it's spliced in as written, wrapped in
            // parens. NULL handling mirrors `Unique` (no auto-exclusion; use
            // `filter` to scope NULL keys out). The expression is repeated in
            // GROUP BY rather than referencing the `_k` alias because not all
            // dialects (Databricks, BigQuery) allow grouping by a select alias.
            //
            // The expression is spliced TWICE into one statement, so an
            // unbalanced quote could pair across the two copies — see
            // `reject_statement_terminator`, which refuses that too.
            let context = format!("unique_expr test `key_expr` on {table}");
            validation::reject_statement_terminator(&context, key_expr)?;
            // A key expression is a SCALAR, not a boolean, and this validator
            // does not require booleanness — it parses one expression and
            // judges the nodes. So the same boundary applies without refusing
            // legitimate keys like `lower(email)`; see
            // `a_legitimate_scalar_key_expression_passes`.
            let sql_dialect =
                rocky_sql::check_expression::dialect_for(dialect.map_or("generic", |d| d.name()));
            rocky_sql::check_expression::validate_check_expression(
                &context,
                key_expr,
                sql_dialect.as_ref(),
                // A grouping key: a value that changes between evaluations
                // is not a key.
                rocky_sql::check_expression::ExpressionUse::GroupingKey,
            )?;
            let where_clause = filter.map(|f| format!(" WHERE ({f})")).unwrap_or_default();
            Ok(format!(
                "SELECT ({key_expr}) AS _k, COUNT(*) FROM {table}{where_clause} GROUP BY ({key_expr}) HAVING COUNT(*) > 1"
            ))
        }
        TestType::NotInFuture => {
            let col = require_column(test, "not_in_future")?;
            validation::validate_identifier(col)?;
            let col = &column_sql(dialect, col);
            let dialect = dialect.ok_or_else(|| {
                TestGenError::TimeWindowNotSupported(
                    "use generate_test_sql_with_dialect for not_in_future".into(),
                )
            })?;
            let now = dialect.current_timestamp_expr();
            // Failing rows: timestamp strictly in the future.
            Ok(format!(
                "SELECT COUNT(*) FROM {table} WHERE {}{col} > {now}",
                filter_and(filter),
            ))
        }
        TestType::OlderThanNDays { days } => {
            if *days == 0 {
                return Err(TestGenError::TimeWindowMissingDays);
            }
            let col = require_column(test, "older_than_n_days")?;
            validation::validate_identifier(col)?;
            let col = &column_sql(dialect, col);
            let dialect = dialect.ok_or_else(|| {
                TestGenError::TimeWindowNotSupported(
                    "use generate_test_sql_with_dialect for older_than_n_days".into(),
                )
            })?;
            let bound = dialect
                .date_minus_days_expr(*days)
                .map_err(|e| TestGenError::TimeWindowNotSupported(e.to_string()))?;
            // Failing rows: timestamp more recent than the bound.
            Ok(format!(
                "SELECT COUNT(*) FROM {table} WHERE {}{col} > ({bound})",
                filter_and(filter),
            ))
        }
    }
}

/// Returns `"(filter) AND "` or `""` for embedding into a WHERE clause
/// that already has a trailing predicate.
fn filter_and(filter: Option<&str>) -> String {
    filter.map(|f| format!("({f}) AND ")).unwrap_or_default()
}

/// Public re-export of [`in_range_fail_predicate`] for
/// [`crate::quarantine`], which needs the same numeric-range lowering
/// when building the NULL-permissive valid predicate.
pub fn in_range_fail_predicate_public(
    col: &str,
    min: Option<&str>,
    max: Option<&str>,
) -> Result<String, TestGenError> {
    in_range_fail_predicate(col, min, max)
}

/// Build the "failing" predicate for `in_range`: `col < min OR col > max`,
/// collapsing to one side when only one bound is set. Bounds are
/// parsed as `f64` and re-emitted as SQL numeric literals — no string
/// interpolation of user-supplied SQL text.
fn in_range_fail_predicate(
    col: &str,
    min: Option<&str>,
    max: Option<&str>,
) -> Result<String, TestGenError> {
    if min.is_none() && max.is_none() {
        return Err(TestGenError::MissingInRangeBound);
    }
    let min_n = min.map(parse_numeric_bound).transpose()?;
    let max_n = max.map(parse_numeric_bound).transpose()?;
    let parts: Vec<String> = [
        min_n.map(|n| format!("{col} < {}", format_numeric(n))),
        max_n.map(|n| format!("{col} > {}", format_numeric(n))),
    ]
    .into_iter()
    .flatten()
    .collect();
    Ok(parts.join(" OR "))
}

fn parse_numeric_bound(s: &str) -> Result<f64, TestGenError> {
    s.parse::<f64>()
        .map_err(|_| TestGenError::InvalidInRangeBound {
            value: s.to_string(),
        })
}

/// Format a parsed numeric bound as SQL. Prefers integer form when the
/// value is integral to avoid `42.0` where `42` is natural.
fn format_numeric(n: f64) -> String {
    if n.fract() == 0.0 && n.is_finite() && n.abs() < 1e18 {
        format!("{}", n as i64)
    } else {
        format!("{n}")
    }
}

/// Strict allowlist for regex patterns. Rejects characters that could
/// escape the single-quoted SQL literal context. No other regex-syntax
/// validation is performed — the dialect's regex engine decides at query
/// time whether the pattern is well-formed.
pub fn validate_regex_pattern(pattern: &str) -> Result<(), TestGenError> {
    if pattern.is_empty() {
        return Err(TestGenError::EmptyRegexPattern);
    }
    for ch in pattern.chars() {
        if matches!(ch, '\'' | '`' | ';') {
            return Err(TestGenError::UnsafeRegexPattern { found: ch });
        }
    }
    Ok(())
}

/// Validate the accepted-values list before it is used in generated SQL.
pub fn validate_accepted_values(values: &[String]) -> Result<(), TestGenError> {
    if values.is_empty() {
        return Err(TestGenError::EmptyAcceptedValues);
    }
    Ok(())
}

/// Validate both identifiers of a relationship target.
pub fn validate_relationship_target(to_table: &str, to_column: &str) -> Result<(), TestGenError> {
    for part in to_table.split('.') {
        validation::validate_identifier(part)?;
    }
    validation::validate_identifier(to_column)?;
    Ok(())
}

/// Validate the column list used as a composite key.
pub fn validate_composite_columns(columns: &[String]) -> Result<(), TestGenError> {
    if columns.len() < 2 {
        return Err(TestGenError::CompositeTooFewColumns);
    }
    for col in columns {
        validation::validate_identifier(col)?;
    }
    Ok(())
}

/// Encodes one `accepted_values` entry as a complete `'…'` literal.
///
/// With a dialect in hand, that dialect's own lexer rule does the encoding
/// ([`crate::sql_gen::string_literal`]), and any value round-trips. Without
/// one — the dialect-less [`generate_test_sql`] — only quote-doubling is
/// available, and three of the five warehouses read a backslash differently
/// under it, so a backslash is refused there rather than guessed at. Every
/// production caller passes a dialect; the refusal is the only defence left
/// on the dialect-less path.
fn accepted_value_literal(
    value: &str,
    dialect: Option<&dyn crate::traits::SqlDialect>,
    table: &str,
) -> Result<String, TestGenError> {
    match dialect {
        Some(dialect) => Ok(crate::sql_gen::string_literal(dialect, value)),
        None => {
            validation::reject_unquotable_literal(
                &format!("accepted_values test value on {table}"),
                value,
            )?;
            Ok(rocky_sql::literal::encode_string_literal(
                rocky_sql::literal::LiteralEscape::Standard,
                value,
            ))
        }
    }
}

/// Extracts the required column from a test declaration, returning an error
/// if it's missing.
fn require_column<'a>(test: &'a TestDecl, test_type: &str) -> Result<&'a str, TestGenError> {
    test.column
        .as_deref()
        .ok_or_else(|| TestGenError::MissingColumn {
            test_type: test_type.to_string(),
        })
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod unit_tests {
    use super::*;
    use crate::drift::tests::TestDialect;

    // ----- batched SQL (#2756) -----

    #[test]
    fn batched_sql_has_one_count_per_column_in_order() {
        assert_eq!(
            generate_batched_not_null_sql(&["a", "b"], "main.t", &TestDialect).unwrap(),
            "SELECT COUNT(CASE WHEN \"a\" IS NULL THEN 1 END) AS rocky_n0, \
             COUNT(CASE WHEN \"b\" IS NULL THEN 1 END) AS rocky_n1 FROM main.t"
        );
        assert_eq!(
            generate_batched_unique_sql(&["a", "b"], "main.t", &TestDialect).unwrap(),
            "SELECT 0 AS rocky_index, COUNT(*) AS rocky_failing FROM \
             (SELECT \"a\" FROM main.t GROUP BY \"a\" HAVING COUNT(*) > 1) AS rocky_d0 UNION ALL \
             SELECT 1 AS rocky_index, COUNT(*) AS rocky_failing FROM \
             (SELECT \"b\" FROM main.t GROUP BY \"b\" HAVING COUNT(*) > 1) AS rocky_d1"
        );
    }

    #[test]
    fn batched_sql_refuses_an_unvalidated_column() {
        for bad in ["a; DROP TABLE t", "a b", "a)--"] {
            assert!(matches!(
                generate_batched_not_null_sql(&["ok", bad], "main.t", &TestDialect),
                Err(TestGenError::Validation(_))
            ));
            assert!(matches!(
                generate_batched_unique_sql(&["ok", bad], "main.t", &TestDialect),
                Err(TestGenError::Validation(_))
            ));
        }
    }

    // ----- TOML deserialization -----

    struct SnowflakeNamed;
    impl crate::traits::SqlDialect for SnowflakeNamed {
        fn watermark_hold_back(
            &self,
            _timestamp_col: &str,
            _held_max: &chrono::DateTime<chrono::Utc>,
            _nulls: crate::traits::NullTimestamps,
        ) -> crate::traits::AdapterResult<String> {
            unimplemented!("not used by this test dialect")
        }

        fn name(&self) -> &'static str {
            "snowflake"
        }
        fn literal_escape(&self) -> crate::traits::LiteralEscape {
            crate::traits::LiteralEscape::Standard
        }
        fn format_table_ref(
            &self,
            c: &str,
            s: &str,
            t: &str,
        ) -> crate::traits::AdapterResult<String> {
            rocky_sql::validation::format_table_ref(c, s, t)
                .map_err(crate::traits::AdapterError::new)
        }
        fn create_table_as(&self, target: &str, select_sql: &str) -> String {
            format!("CREATE OR REPLACE TABLE {target} AS\n{select_sql}")
        }
        fn insert_into(&self, _: &str, _: &str) -> String {
            unimplemented!()
        }
        fn merge_into(
            &self,
            _: &str,
            _: &str,
            _: &[std::sync::Arc<str>],
            _: &rocky_ir::ColumnSelection,
        ) -> crate::traits::AdapterResult<String> {
            unimplemented!()
        }
        fn select_clause(
            &self,
            _: &rocky_ir::ColumnSelection,
            _: &[rocky_ir::MetadataColumn],
        ) -> crate::traits::AdapterResult<String> {
            unimplemented!()
        }
        fn watermark_where(
            &self,
            _: &str,
            _: Option<&chrono::DateTime<chrono::Utc>>,
        ) -> crate::traits::AdapterResult<String> {
            unimplemented!()
        }
        fn describe_table_sql(&self, t: &str) -> String {
            format!("DESCRIBE TABLE {t}")
        }
        fn drop_table_sql(&self, t: &str) -> String {
            format!("DROP TABLE IF EXISTS {t}")
        }
        fn create_catalog_sql(&self, _: &str) -> Option<crate::traits::AdapterResult<String>> {
            None
        }
        fn create_schema_sql(
            &self,
            _: &str,
            _: &str,
        ) -> Option<crate::traits::AdapterResult<String>> {
            None
        }
        fn tablesample_clause(&self, _: u32) -> Option<String> {
            None
        }
        fn insert_overwrite_partition(
            &self,
            _: &str,
            _: &str,
            _: &str,
        ) -> crate::traits::AdapterResult<Vec<String>> {
            unimplemented!()
        }
    }

    /// Both tests.rs routes really thread THEIR dialect.
    ///
    /// These two hold an `Option<&dyn SqlDialect>` and fall back to
    /// `"generic"` when it is `None`, so a test that passes `None` — as every
    /// other test here does — cannot tell a correct call site from one that
    /// hardcoded generic. `a->'k'` separates them: generic parses it as an
    /// operator, snowflake parses `->` as the lambda arrow and refuses it.
    /// A dialect-rendered table reference is used verbatim: a quoted
    /// Snowflake ref and a hyphenated BigQuery project, both of which the
    /// dotted path refuses or misreads.
    #[test]
    fn a_dialect_rendered_table_ref_is_used_verbatim() {
        let decl = TestDecl {
            test_type: TestType::NotNull,
            column: Some("id".into()),
            severity: TestSeverity::Error,
            filter: None,
        };
        for table_ref in [
            "\"warehouse\".\"marts\".\"orders\"",
            "`my-project`.`marts`.`orders`",
        ] {
            let sql = generate_test_sql_for_table_ref(&decl, table_ref, &SnowflakeNamed)
                .expect("a rendered ref is accepted");
            assert!(
                sql.contains(&format!("FROM {table_ref} WHERE")),
                "{table_ref}: {sql}"
            );
        }
        // The dotted path still validates each part.
        generate_test_sql(&decl, "my-project.marts.orders")
            .expect_err("an unquoted hyphenated part is refused");
    }

    #[test]
    fn the_tests_rs_routes_thread_their_own_dialect() {
        // The checks `filter` route.
        let filtered = |f: &str| TestDecl {
            test_type: TestType::NotNull,
            column: Some("name".into()),
            severity: TestSeverity::Error,
            filter: Some(f.into()),
        };
        // No dialect -> the "generic" default, which parses the operator.
        generate_test_sql(&filtered("(a->'k') IS NOT NULL"), "wh.main.orders")
            .expect("generic accepts the operator");
        generate_test_sql_with_dialect(
            &filtered("(a->'k') IS NOT NULL"),
            "wh.main.orders",
            &SnowflakeNamed,
        )
        .expect_err("snowflake must not accept it");

        // The `unique_expr` `key_expr` route.
        let keyed = |k: &str| TestDecl {
            test_type: TestType::UniqueExpr { key_expr: k.into() },
            column: None,
            severity: TestSeverity::Error,
            filter: None,
        };
        generate_test_sql(&keyed("(a->'k')"), "wh.main.orders")
            .expect("generic accepts the operator");
        generate_test_sql_with_dialect(&keyed("(a->'k')"), "wh.main.orders", &SnowflakeNamed)
            .expect_err("snowflake must not accept it");
    }

    /// The checks `filter` reaches the same generated statement as the
    /// `expression` it filters, so it gets the same boundary. #1820 guarded
    /// the expression and left the filter on the terminator-only check.
    #[test]
    fn a_check_filter_refuses_a_disallowed_function() {
        let decl = TestDecl {
            test_type: TestType::NotNull,
            column: Some("name".into()),
            severity: TestSeverity::Error,
            filter: Some("my_udf(name) IS NOT NULL".into()),
        };
        let err = generate_test_sql(&decl, "wh.main.orders").unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("my_udf"), "must name the function: {msg}");
        assert!(msg.contains("`filter`"), "must name the field: {msg}");
    }

    /// A `key_expr` is a SCALAR and goes through the same validator. The
    /// control below proves a legitimate key still passes, so this is a
    /// boundary rather than a blanket refusal.
    #[test]
    fn a_unique_expr_key_refuses_a_disallowed_function() {
        let decl = TestDecl {
            test_type: TestType::UniqueExpr {
                key_expr: "my_udf(id)".into(),
            },
            column: None,
            severity: TestSeverity::Error,
            filter: None,
        };
        let err = generate_test_sql(&decl, "wh.main.orders").unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("my_udf"), "must name the function: {msg}");
        assert!(msg.contains("`key_expr`"), "must name the field: {msg}");
    }

    /// The control: a legitimate scalar key still generates SQL. Without it,
    /// the refusal above would also pass on a change that refused every key.
    #[test]
    fn a_unique_expr_key_still_accepts_a_legitimate_scalar() {
        let decl = TestDecl {
            test_type: TestType::UniqueExpr {
                key_expr: "lower(email)".into(),
            },
            column: None,
            severity: TestSeverity::Error,
            filter: None,
        };
        generate_test_sql(&decl, "wh.main.orders").expect("a legitimate key must still compile");
    }

    /// The control for the filter: an ordinary one still generates SQL.
    #[test]
    fn a_check_filter_still_accepts_an_ordinary_predicate() {
        let decl = TestDecl {
            test_type: TestType::NotNull,
            column: Some("name".into()),
            severity: TestSeverity::Error,
            filter: Some("status <> 'void'".into()),
        };
        generate_test_sql(&decl, "wh.main.orders").expect("an ordinary filter must still compile");
    }

    /// A refused `filter` is described as a filter, not "an expression
    /// check" — the noun used to come from the evaluation mode
    /// (`SinglePredicate`), which an assertion's `expression` shares, rather
    /// than the field kind (#1971).
    #[test]
    fn a_check_filter_is_described_as_a_filter() {
        let decl = TestDecl {
            test_type: TestType::NotNull,
            column: Some("name".into()),
            severity: TestSeverity::Error,
            filter: Some("amount >".into()),
        };
        let err = generate_test_sql(&decl, "wh.main.orders").unwrap_err();
        let msg = err.to_string();
        assert!(
            msg.contains("A filter is one boolean expression over the row's columns"),
            "{msg}"
        );
        assert!(!msg.contains("An expression check"), "{msg}");
    }

    /// `now()` is on the allowlist — it is refused as a `key_expr` for the
    /// POSITION, not the name, so the refusal must not send its author to
    /// `CHECK_EXPRESSION_FUNCTIONS` (#1971).
    #[test]
    fn a_unique_expr_key_refuses_a_volatile_function_with_its_own_advice() {
        let decl = TestDecl {
            test_type: TestType::UniqueExpr {
                key_expr: "now()".into(),
            },
            column: None,
            severity: TestSeverity::Error,
            filter: None,
        };
        let err = generate_test_sql(&decl, "wh.main.orders").unwrap_err();
        let msg = err.to_string();
        assert!(
            msg.contains("A value that can change between evaluations cannot be a key"),
            "{msg}"
        );
        assert!(!msg.contains("CHECK_EXPRESSION_FUNCTIONS"), "{msg}");
    }

    /// `COLLATE` is not a function, so telling its author to add it to
    /// `CHECK_EXPRESSION_FUNCTIONS` is not just wrong advice, it names a list
    /// COLLATE could never join (#1971).
    #[test]
    fn a_unique_expr_key_refuses_collate_with_its_own_advice() {
        let decl = TestDecl {
            test_type: TestType::UniqueExpr {
                key_expr: "email COLLATE NOCASE".into(),
            },
            column: None,
            severity: TestSeverity::Error,
            filter: None,
        };
        let err = generate_test_sql(&decl, "wh.main.orders").unwrap_err();
        let msg = err.to_string();
        assert!(
            msg.contains("COLLATE changes what equality means, so a key may not carry one"),
            "{msg}"
        );
        assert!(!msg.contains("CHECK_EXPRESSION_FUNCTIONS"), "{msg}");
    }

    #[test]
    fn test_not_null_deser() {
        let toml_str = r#"
type = "not_null"
column = "order_id"
"#;
        let decl: TestDecl = toml::from_str(toml_str).unwrap();
        assert_eq!(decl.column.as_deref(), Some("order_id"));
        assert_eq!(decl.severity, TestSeverity::Error);
        assert!(matches!(decl.test_type, TestType::NotNull));
    }

    #[test]
    fn test_unique_deser() {
        let toml_str = r#"
type = "unique"
column = "email"
severity = "warning"
"#;
        let decl: TestDecl = toml::from_str(toml_str).unwrap();
        assert_eq!(decl.column.as_deref(), Some("email"));
        assert_eq!(decl.severity, TestSeverity::Warning);
        assert!(matches!(decl.test_type, TestType::Unique));
    }

    #[test]
    fn test_accepted_values_deser() {
        let toml_str = r#"
type = "accepted_values"
column = "status"
values = ["pending", "shipped", "delivered"]
"#;
        let decl: TestDecl = toml::from_str(toml_str).unwrap();
        assert_eq!(decl.column.as_deref(), Some("status"));
        if let TestType::AcceptedValues { values } = &decl.test_type {
            assert_eq!(values, &["pending", "shipped", "delivered"]);
        } else {
            panic!("expected AcceptedValues");
        }
    }

    #[test]
    fn test_relationships_deser() {
        let toml_str = r#"
type = "relationships"
column = "customer_id"
to_table = "analytics.marts.dim_customers"
to_column = "id"
"#;
        let decl: TestDecl = toml::from_str(toml_str).unwrap();
        assert_eq!(decl.column.as_deref(), Some("customer_id"));
        if let TestType::Relationships {
            to_table,
            to_column,
        } = &decl.test_type
        {
            assert_eq!(to_table, "analytics.marts.dim_customers");
            assert_eq!(to_column, "id");
        } else {
            panic!("expected Relationships");
        }
    }

    #[test]
    fn test_expression_deser() {
        let toml_str = r#"
type = "expression"
expression = "amount > 0"
"#;
        let decl: TestDecl = toml::from_str(toml_str).unwrap();
        assert!(decl.column.is_none());
        if let TestType::Expression { expression } = &decl.test_type {
            assert_eq!(expression, "amount > 0");
        } else {
            panic!("expected Expression");
        }
    }

    #[test]
    fn test_row_count_range_deser() {
        let toml_str = r#"
type = "row_count_range"
min = 1
max = 1000000
"#;
        let decl: TestDecl = toml::from_str(toml_str).unwrap();
        assert!(decl.column.is_none());
        if let TestType::RowCountRange { min, max } = &decl.test_type {
            assert_eq!(*min, Some(1));
            assert_eq!(*max, Some(1_000_000));
        } else {
            panic!("expected RowCountRange");
        }
    }

    #[test]
    fn test_row_count_range_min_only() {
        let toml_str = r#"
type = "row_count_range"
min = 1
"#;
        let decl: TestDecl = toml::from_str(toml_str).unwrap();
        if let TestType::RowCountRange { min, max } = &decl.test_type {
            assert_eq!(*min, Some(1));
            assert!(max.is_none());
        } else {
            panic!("expected RowCountRange");
        }
    }

    #[test]
    fn test_severity_defaults_to_error() {
        let toml_str = r#"
type = "not_null"
column = "id"
"#;
        let decl: TestDecl = toml::from_str(toml_str).unwrap();
        assert_eq!(decl.severity, TestSeverity::Error);
    }

    // ----- Full sidecar model with tests -----

    #[test]
    fn test_model_config_with_tests_array() {
        let toml_str = r#"
name = "fct_orders"

[target]
catalog = "analytics"
schema = "marts"
table = "fct_orders"

[[tests]]
type = "not_null"
column = "order_id"

[[tests]]
type = "unique"
column = "order_id"

[[tests]]
type = "accepted_values"
column = "status"
values = ["pending", "shipped", "delivered"]
severity = "warning"

[[tests]]
type = "row_count_range"
min = 1
"#;
        let cfg: crate::models::ModelConfig = toml::from_str(toml_str).unwrap();
        assert_eq!(cfg.tests.len(), 4);
        assert!(matches!(cfg.tests[0].test_type, TestType::NotNull));
        assert!(matches!(cfg.tests[1].test_type, TestType::Unique));
        assert!(matches!(
            cfg.tests[2].test_type,
            TestType::AcceptedValues { .. }
        ));
        assert_eq!(cfg.tests[2].severity, TestSeverity::Warning);
        assert!(matches!(
            cfg.tests[3].test_type,
            TestType::RowCountRange { .. }
        ));
    }

    #[test]
    fn test_model_config_without_tests_deserializes() {
        // Existing sidecars with no [[tests]] must still parse
        let toml_str = r#"
name = "dim_customers"
target = { catalog = "c", schema = "s", table = "t" }
"#;
        let cfg: crate::models::ModelConfig = toml::from_str(toml_str).unwrap();
        assert!(cfg.tests.is_empty());
    }

    // ----- SQL generation -----

    #[test]
    fn test_sql_not_null() {
        let decl = TestDecl {
            test_type: TestType::NotNull,
            column: Some("order_id".into()),
            severity: TestSeverity::Error,
            filter: None,
        };
        let sql = generate_test_sql(&decl, "fct_orders").unwrap();
        assert_eq!(
            sql,
            "SELECT COUNT(*) FROM fct_orders WHERE order_id IS NULL"
        );
    }

    #[test]
    fn test_sql_unique() {
        let decl = TestDecl {
            test_type: TestType::Unique,
            column: Some("email".into()),
            severity: TestSeverity::Error,
            filter: None,
        };
        let sql = generate_test_sql(&decl, "fct_orders").unwrap();
        assert_eq!(
            sql,
            "SELECT email, COUNT(*) FROM fct_orders GROUP BY email HAVING COUNT(*) > 1"
        );
    }

    #[test]
    fn test_sql_accepted_values() {
        let decl = TestDecl {
            test_type: TestType::AcceptedValues {
                values: vec!["pending".into(), "shipped".into()],
            },
            column: Some("status".into()),
            severity: TestSeverity::Error,
            filter: None,
        };
        let sql = generate_test_sql(&decl, "orders").unwrap();
        assert_eq!(
            sql,
            "SELECT DISTINCT status FROM orders WHERE status NOT IN ('pending', 'shipped')"
        );
    }

    #[test]
    fn test_sql_accepted_values_escapes_quotes() {
        let decl = TestDecl {
            test_type: TestType::AcceptedValues {
                values: vec!["it's".into()],
            },
            column: Some("name".into()),
            severity: TestSeverity::Error,
            filter: None,
        };
        let sql = generate_test_sql(&decl, "t").unwrap();
        assert!(sql.contains("'it''s'"), "single quotes should be escaped");
    }

    #[test]
    fn test_sql_relationships() {
        let decl = TestDecl {
            test_type: TestType::Relationships {
                to_table: "analytics.marts.dim_customers".into(),
                to_column: "id".into(),
            },
            column: Some("customer_id".into()),
            severity: TestSeverity::Error,
            filter: None,
        };
        let sql = generate_test_sql(&decl, "fct_orders").unwrap();
        assert_eq!(
            sql,
            "SELECT t.customer_id FROM fct_orders t \
             LEFT JOIN analytics.marts.dim_customers r ON t.customer_id = r.id \
             WHERE r.id IS NULL AND t.customer_id IS NOT NULL"
        );
    }

    #[test]
    fn test_sql_expression() {
        let decl = TestDecl {
            test_type: TestType::Expression {
                expression: "amount > 0".into(),
            },
            column: None,
            severity: TestSeverity::Error,
            filter: None,
        };
        let sql = generate_test_sql(&decl, "orders").unwrap();
        assert_eq!(sql, "SELECT COUNT(*) FROM orders WHERE NOT (amount > 0)");
    }

    #[test]
    fn test_sql_row_count_range() {
        let decl = TestDecl {
            test_type: TestType::RowCountRange {
                min: Some(1),
                max: Some(1_000_000),
            },
            column: None,
            severity: TestSeverity::Error,
            filter: None,
        };
        let sql = generate_test_sql(&decl, "orders").unwrap();
        assert_eq!(sql, "SELECT COUNT(*) FROM orders");
    }

    // ----- Error cases -----

    #[test]
    fn test_not_null_missing_column() {
        let decl = TestDecl {
            test_type: TestType::NotNull,
            column: None,
            severity: TestSeverity::Error,
            filter: None,
        };
        let result = generate_test_sql(&decl, "t");
        assert!(result.is_err());
        let err = result.unwrap_err();
        assert!(err.to_string().contains("requires a column"));
    }

    #[test]
    fn test_unique_missing_column() {
        let decl = TestDecl {
            test_type: TestType::Unique,
            column: None,
            severity: TestSeverity::Error,
            filter: None,
        };
        let result = generate_test_sql(&decl, "t");
        assert!(result.is_err());
    }

    #[test]
    fn test_accepted_values_empty_values() {
        let decl = TestDecl {
            test_type: TestType::AcceptedValues { values: vec![] },
            column: Some("status".into()),
            severity: TestSeverity::Error,
            filter: None,
        };
        let result = generate_test_sql(&decl, "t");
        assert!(result.is_err());
        let err = result.unwrap_err();
        assert!(err.to_string().contains("at least one value"));
    }

    #[test]
    fn test_accepted_values_missing_column() {
        let decl = TestDecl {
            test_type: TestType::AcceptedValues {
                values: vec!["a".into()],
            },
            column: None,
            severity: TestSeverity::Error,
            filter: None,
        };
        let result = generate_test_sql(&decl, "t");
        assert!(result.is_err());
    }

    #[test]
    fn test_relationships_missing_column() {
        let decl = TestDecl {
            test_type: TestType::Relationships {
                to_table: "ref_table".into(),
                to_column: "id".into(),
            },
            column: None,
            severity: TestSeverity::Error,
            filter: None,
        };
        let result = generate_test_sql(&decl, "t");
        assert!(result.is_err());
    }

    #[test]
    fn test_expression_empty() {
        let decl = TestDecl {
            test_type: TestType::Expression {
                expression: "  ".into(),
            },
            column: None,
            severity: TestSeverity::Error,
            filter: None,
        };
        let result = generate_test_sql(&decl, "t");
        assert!(result.is_err());
        let err = result.unwrap_err();
        assert!(err.to_string().contains("expression"));
    }

    /// The content boundary (#1524) is WIRED into the generator, not only
    /// defined in `rocky_sql::check_expression`. Each case is one refusal
    /// class; the generator must surface it as a `TestGenError`, which is
    /// what makes a refused check visible in the executed/deferred counts
    /// instead of running. The last case proves an ordinary predicate
    /// still generates — a boundary that refuses the ordinary case is a
    /// bug, not a control.
    #[test]
    fn test_expression_content_boundary_is_wired() {
        let decl = |expression: &str| TestDecl {
            test_type: TestType::Expression {
                expression: expression.into(),
            },
            column: None,
            severity: TestSeverity::Error,
            filter: None,
        };
        for (expression, must_mention) in [
            ("read_text('/etc/passwd') IS NULL", "read_text"),
            ("amount > (SELECT max(amount) FROM other)", "subquery"),
            ("project.dataset.remote_fn(amount) IS NULL", "qualified"),
            ("amount > 0) OR 1=1 --", "past the end"),
        ] {
            let err = generate_test_sql(&decl(expression), "orders")
                .expect_err(&format!("{expression} must be refused at generation"));
            assert!(
                err.to_string().contains(must_mention),
                "{expression}: the refusal must say why — got: {err}"
            );
        }
        // Dialect is threaded: the same DuckDB read primitive is refused
        // under the DuckDB parser, not only the generic one.
        let duck = rocky_sql::check_expression::dialect_for("duckdb");
        assert!(
            rocky_sql::check_expression::validate_check_expression(
                "ctx",
                "read_text('/etc/passwd') IS NULL",
                duck.as_ref(),
                rocky_sql::check_expression::ExpressionUse::SinglePredicate,
            )
            .is_err()
        );
        assert_eq!(
            generate_test_sql(&decl("coalesce(amount, 0) >= 0"), "orders").unwrap(),
            "SELECT COUNT(*) FROM orders WHERE NOT (coalesce(amount, 0) >= 0)"
        );
    }

    #[test]
    fn test_row_count_range_no_bounds() {
        let decl = TestDecl {
            test_type: TestType::RowCountRange {
                min: None,
                max: None,
            },
            column: None,
            severity: TestSeverity::Error,
            filter: None,
        };
        let result = generate_test_sql(&decl, "t");
        assert!(result.is_err());
        let err = result.unwrap_err();
        assert!(err.to_string().contains("min"));
    }

    #[test]
    fn test_invalid_table_name_rejected() {
        let decl = TestDecl {
            test_type: TestType::NotNull,
            column: Some("col".into()),
            severity: TestSeverity::Error,
            filter: None,
        };
        let result = generate_test_sql(&decl, "drop table; --");
        assert!(result.is_err());
    }

    #[test]
    fn test_invalid_column_name_rejected() {
        let decl = TestDecl {
            test_type: TestType::NotNull,
            column: Some("col; DROP TABLE".into()),
            severity: TestSeverity::Error,
            filter: None,
        };
        let result = generate_test_sql(&decl, "t");
        assert!(result.is_err());
    }

    // ----- Phase 4a: InRange -----

    #[test]
    fn test_in_range_deser_both_bounds() {
        let toml_str = r#"
type = "in_range"
column = "amount"
min = "0"
max = "1000"
"#;
        let decl: TestDecl = toml::from_str(toml_str).unwrap();
        if let TestType::InRange { min, max } = &decl.test_type {
            assert_eq!(min.as_deref(), Some("0"));
            assert_eq!(max.as_deref(), Some("1000"));
        } else {
            panic!("expected InRange");
        }
    }

    #[test]
    fn test_sql_in_range_numeric_both() {
        let decl = TestDecl {
            test_type: TestType::InRange {
                min: Some("0".into()),
                max: Some("1000".into()),
            },
            column: Some("amount".into()),
            severity: TestSeverity::Error,
            filter: None,
        };
        let sql = generate_test_sql(&decl, "orders").unwrap();
        assert_eq!(
            sql,
            "SELECT COUNT(*) FROM orders WHERE (amount < 0 OR amount > 1000)"
        );
    }

    #[test]
    fn test_sql_in_range_min_only() {
        let decl = TestDecl {
            test_type: TestType::InRange {
                min: Some("1".into()),
                max: None,
            },
            column: Some("amount".into()),
            severity: TestSeverity::Error,
            filter: None,
        };
        let sql = generate_test_sql(&decl, "orders").unwrap();
        assert_eq!(sql, "SELECT COUNT(*) FROM orders WHERE (amount < 1)");
    }

    #[test]
    fn test_sql_in_range_formats_decimal_bounds() {
        let decl = TestDecl {
            test_type: TestType::InRange {
                min: Some("0.5".into()),
                max: Some("99.95".into()),
            },
            column: Some("ratio".into()),
            severity: TestSeverity::Error,
            filter: None,
        };
        let sql = generate_test_sql(&decl, "t").unwrap();
        assert!(sql.contains("ratio < 0.5"));
        assert!(sql.contains("ratio > 99.95"));
    }

    #[test]
    fn test_in_range_rejects_non_numeric() {
        let decl = TestDecl {
            test_type: TestType::InRange {
                min: Some("2026-01-01".into()),
                max: None,
            },
            column: Some("created_at".into()),
            severity: TestSeverity::Error,
            filter: None,
        };
        let result = generate_test_sql(&decl, "t");
        assert!(result.is_err());
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("numeric ranges only")
        );
    }

    #[test]
    fn test_in_range_requires_at_least_one_bound() {
        let decl = TestDecl {
            test_type: TestType::InRange {
                min: None,
                max: None,
            },
            column: Some("amount".into()),
            severity: TestSeverity::Error,
            filter: None,
        };
        let result = generate_test_sql(&decl, "t");
        assert!(result.is_err());
    }

    // ----- Phase 4a: RegexMatch -----

    #[test]
    fn test_regex_match_deser() {
        let toml_str = r#"
type = "regex_match"
column = "email"
pattern = "^[a-z]+@example\\.com$"
"#;
        let decl: TestDecl = toml::from_str(toml_str).unwrap();
        if let TestType::RegexMatch { pattern } = &decl.test_type {
            assert_eq!(pattern, r"^[a-z]+@example\.com$");
        } else {
            panic!("expected RegexMatch");
        }
    }

    #[test]
    fn test_regex_match_needs_dialect() {
        // Non-dialect helper errors on RegexMatch (matches SQL needs dialect).
        let decl = TestDecl {
            test_type: TestType::RegexMatch {
                pattern: "^[a-z]+$".into(),
            },
            column: Some("email".into()),
            severity: TestSeverity::Error,
            filter: None,
        };
        let result = generate_test_sql(&decl, "t");
        assert!(result.is_err());
    }

    #[test]
    fn test_validate_regex_pattern_allowlist() {
        assert!(validate_regex_pattern("^[a-z]+@example\\.com$").is_ok());
        assert!(validate_regex_pattern("").is_err());
        assert!(validate_regex_pattern("foo'bar").is_err()); // single quote
        assert!(validate_regex_pattern("foo;bar").is_err()); // semicolon
        assert!(validate_regex_pattern("foo`bar").is_err()); // backtick
    }

    // ----- Phase 4a: filter -----

    #[test]
    fn test_filter_wraps_not_null() {
        let decl = TestDecl {
            test_type: TestType::NotNull,
            column: Some("customer_id".into()),
            severity: TestSeverity::Error,
            filter: Some("created_at > '2026-01-01'".into()),
        };
        let sql = generate_test_sql(&decl, "orders").unwrap();
        assert_eq!(
            sql,
            "SELECT COUNT(*) FROM orders WHERE (created_at > '2026-01-01') AND customer_id IS NULL"
        );
    }

    #[test]
    fn test_filter_wraps_unique() {
        let decl = TestDecl {
            test_type: TestType::Unique,
            column: Some("email".into()),
            severity: TestSeverity::Error,
            filter: Some("active = true".into()),
        };
        let sql = generate_test_sql(&decl, "customers").unwrap();
        assert_eq!(
            sql,
            "SELECT email, COUNT(*) FROM customers WHERE (active = true) GROUP BY email HAVING COUNT(*) > 1"
        );
    }

    #[test]
    fn test_filter_wraps_accepted_values() {
        let decl = TestDecl {
            test_type: TestType::AcceptedValues {
                values: vec!["pending".into(), "shipped".into()],
            },
            column: Some("status".into()),
            severity: TestSeverity::Error,
            filter: Some("region = 'US'".into()),
        };
        let sql = generate_test_sql(&decl, "orders").unwrap();
        assert!(sql.contains("WHERE (region = 'US') AND status NOT IN"));
    }

    #[test]
    fn test_filter_blank_is_ignored() {
        let decl = TestDecl {
            test_type: TestType::NotNull,
            column: Some("id".into()),
            severity: TestSeverity::Error,
            filter: Some("   ".into()),
        };
        let sql = generate_test_sql(&decl, "t").unwrap();
        assert_eq!(sql, "SELECT COUNT(*) FROM t WHERE id IS NULL");
    }

    // ----- Phase 4b: Aggregate -----

    #[test]
    fn test_aggregate_sum_gt() {
        let decl = TestDecl {
            test_type: TestType::Aggregate {
                op: AggregateOp::Sum,
                cmp: AggregateCmp::Gt,
                value: "0".into(),
            },
            column: Some("amount".into()),
            severity: TestSeverity::Error,
            filter: None,
        };
        let sql = generate_test_sql(&decl, "orders").unwrap();
        assert_eq!(
            sql,
            "SELECT CASE WHEN SUM(amount) > 0 THEN 0 ELSE 1 END FROM orders"
        );
    }

    #[test]
    fn test_aggregate_count_no_column() {
        let decl = TestDecl {
            test_type: TestType::Aggregate {
                op: AggregateOp::Count,
                cmp: AggregateCmp::Gte,
                value: "10".into(),
            },
            column: None,
            severity: TestSeverity::Error,
            filter: None,
        };
        let sql = generate_test_sql(&decl, "orders").unwrap();
        assert_eq!(
            sql,
            "SELECT CASE WHEN COUNT(*) >= 10 THEN 0 ELSE 1 END FROM orders"
        );
    }

    #[test]
    fn test_aggregate_avg_with_filter() {
        let decl = TestDecl {
            test_type: TestType::Aggregate {
                op: AggregateOp::Avg,
                cmp: AggregateCmp::Lte,
                value: "100".into(),
            },
            column: Some("amount".into()),
            severity: TestSeverity::Warning,
            filter: Some("status = 'shipped'".into()),
        };
        let sql = generate_test_sql(&decl, "orders").unwrap();
        assert_eq!(
            sql,
            "SELECT CASE WHEN AVG(amount) <= 100 THEN 0 ELSE 1 END FROM orders WHERE (status = 'shipped')"
        );
    }

    #[test]
    fn test_aggregate_rejects_non_numeric_value() {
        let decl = TestDecl {
            test_type: TestType::Aggregate {
                op: AggregateOp::Sum,
                cmp: AggregateCmp::Gt,
                value: "hello".into(),
            },
            column: Some("amount".into()),
            severity: TestSeverity::Error,
            filter: None,
        };
        let err = generate_test_sql(&decl, "t").unwrap_err();
        assert!(err.to_string().contains("must parse as a number"));
    }

    #[test]
    fn test_aggregate_sum_requires_column() {
        let decl = TestDecl {
            test_type: TestType::Aggregate {
                op: AggregateOp::Sum,
                cmp: AggregateCmp::Gt,
                value: "0".into(),
            },
            column: None,
            severity: TestSeverity::Error,
            filter: None,
        };
        let err = generate_test_sql(&decl, "t").unwrap_err();
        assert!(err.to_string().contains("requires a 'column'"));
    }

    #[test]
    fn test_aggregate_cmp_symbolic_aliases() {
        let toml_str = r#"
type = "aggregate"
op = "sum"
column = "amount"
cmp = ">="
value = "0"
"#;
        let decl: TestDecl = toml::from_str(toml_str).unwrap();
        if let TestType::Aggregate { cmp, .. } = &decl.test_type {
            assert_eq!(*cmp, AggregateCmp::Gte);
        } else {
            panic!("expected Aggregate");
        }
    }

    // ----- Phase 4b: Composite -----

    #[test]
    fn test_composite_unique_two_columns() {
        let decl = TestDecl {
            test_type: TestType::Composite {
                kind: CompositeKind::Unique,
                columns: vec!["order_id".into(), "line_item_id".into()],
            },
            column: None,
            severity: TestSeverity::Error,
            filter: None,
        };
        let sql = generate_test_sql(&decl, "order_lines").unwrap();
        assert_eq!(
            sql,
            "SELECT order_id, line_item_id, COUNT(*) FROM order_lines GROUP BY order_id, line_item_id HAVING COUNT(*) > 1"
        );
    }

    #[test]
    fn test_unique_expr_sql() {
        let decl = TestDecl {
            test_type: TestType::UniqueExpr {
                key_expr: "md5(databasename || '-' || id)".into(),
            },
            column: None,
            severity: TestSeverity::Error,
            filter: None,
        };
        let sql = generate_test_sql(&decl, "dims").unwrap();
        assert_eq!(
            sql,
            "SELECT (md5(databasename || '-' || id)) AS _k, COUNT(*) FROM dims GROUP BY (md5(databasename || '-' || id)) HAVING COUNT(*) > 1"
        );
    }

    #[test]
    fn test_unique_expr_empty_rejected() {
        let decl = TestDecl {
            test_type: TestType::UniqueExpr {
                key_expr: "   ".into(),
            },
            column: None,
            severity: TestSeverity::Error,
            filter: None,
        };
        assert!(matches!(
            generate_test_sql(&decl, "dims"),
            Err(TestGenError::EmptyKeyExpr)
        ));
    }

    #[test]
    fn test_unique_expr_with_filter() {
        let decl = TestDecl {
            test_type: TestType::UniqueExpr {
                key_expr: "lower(email)".into(),
            },
            column: None,
            severity: TestSeverity::Error,
            filter: Some("is_active".into()),
        };
        let sql = generate_test_sql(&decl, "users").unwrap();
        assert_eq!(
            sql,
            "SELECT (lower(email)) AS _k, COUNT(*) FROM users WHERE (is_active) GROUP BY (lower(email)) HAVING COUNT(*) > 1"
        );
    }

    #[test]
    fn test_composite_rejects_single_column() {
        let decl = TestDecl {
            test_type: TestType::Composite {
                kind: CompositeKind::Unique,
                columns: vec!["order_id".into()],
            },
            column: None,
            severity: TestSeverity::Error,
            filter: None,
        };
        let err = generate_test_sql(&decl, "t").unwrap_err();
        assert!(err.to_string().contains("at least two columns"));
    }

    // ----- Phase 4b: TimeWindow -----

    #[test]
    fn test_not_in_future_needs_dialect() {
        // Plain `generate_test_sql` errors on NotInFuture — it needs a
        // dialect to emit the correct CURRENT_TIMESTAMP form.
        let decl = TestDecl {
            test_type: TestType::NotInFuture,
            column: Some("created_at".into()),
            severity: TestSeverity::Error,
            filter: None,
        };
        let err = generate_test_sql(&decl, "t").unwrap_err();
        assert!(err.to_string().contains("not supported"));
    }

    #[test]
    fn test_older_than_n_days_needs_dialect() {
        let decl = TestDecl {
            test_type: TestType::OlderThanNDays { days: 30 },
            column: Some("created_at".into()),
            severity: TestSeverity::Error,
            filter: None,
        };
        let err = generate_test_sql(&decl, "t").unwrap_err();
        assert!(err.to_string().contains("not supported"));
    }

    #[test]
    fn test_older_than_n_days_rejects_zero() {
        let decl = TestDecl {
            test_type: TestType::OlderThanNDays { days: 0 },
            column: Some("created_at".into()),
            severity: TestSeverity::Error,
            filter: None,
        };
        let err = generate_test_sql(&decl, "t").unwrap_err();
        assert!(err.to_string().contains("requires a 'days' field"));
    }

    // ----- Statement-terminator refusal (issue #1524) -----
    //
    // Each user-supplied SQL fragment (`expression`, `filter`, `key_expr`) is
    // spliced inside parentheses into a statement Rocky builds. A `;` in the
    // fragment would let the author's text end that statement and start
    // another. `generate_test_sql*` refuses it at generation time.

    /// The dialect-less `generate_test_sql` has no lexer rule to ask, so it
    /// keeps the interim refusal: quote-doubling is all it can do, and a
    /// trailing backslash would let three of the five warehouses read the
    /// closing quote differently. With a dialect the value is encoded
    /// instead — see `accepted_values_encodes_a_backslash_and_a_quote_per_dialect`.
    #[test]
    fn accepted_values_refuses_a_backslash_in_a_value() {
        let decl = TestDecl {
            test_type: TestType::AcceptedValues {
                values: vec!["pending".into(), "trailing_backslash\\".into()],
            },
            column: Some("status".into()),
            severity: TestSeverity::Error,
            filter: None,
        };
        let err = generate_test_sql(&decl, "db.sc.orders").unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("backslash"), "{msg}");
        assert!(
            msg.contains("accepted_values test value on db.sc.orders"),
            "{msg}"
        );
    }

    // ----- Dialect-owned literal encoding (issue #1596) -----

    fn accepted(values: &[&str]) -> TestDecl {
        TestDecl {
            test_type: TestType::AcceptedValues {
                values: values.iter().map(|v| (*v).to_string()).collect(),
            },
            column: Some("status".into()),
            severity: TestSeverity::Error,
            filter: None,
        }
    }

    /// With a dialect in hand, each value is encoded by that dialect's own
    /// lexer rule. Under `Standard` (DuckDB, Trino) a backslash
    /// stands for itself and a quote is doubled. Under `Backslash` the
    /// backslash is doubled and the quote is `\'` — a doubled quote there
    /// would let a trailing `\` escape the first quote of the pair and free
    /// the second one to close the literal.
    #[test]
    fn accepted_values_encodes_a_backslash_and_a_quote_per_dialect() {
        use crate::traits::LiteralEscape;
        use crate::traits::test_dialects::StubDialect;

        let decl = accepted(&["pending", r"trailing\", "it's"]);

        let standard =
            generate_test_sql_with_dialect(&decl, "orders", &StubDialect(LiteralEscape::Standard))
                .unwrap();
        assert_eq!(
            standard,
            r#"SELECT DISTINCT "status" FROM orders WHERE "status" NOT IN ('pending', 'trailing\', 'it''s')"#
        );

        let backslash =
            generate_test_sql_with_dialect(&decl, "orders", &StubDialect(LiteralEscape::Backslash))
                .unwrap();
        assert_eq!(
            backslash,
            r#"SELECT DISTINCT "status" FROM orders WHERE "status" NOT IN ('pending', 'trailing\\', 'it\'s')"#
        );
    }

    /// A value without a quote or a backslash encodes to the same bytes under
    /// both rules, and to the same bytes the dialect-less path emits.
    #[test]
    fn accepted_values_plain_values_are_byte_identical_under_both_rules() {
        use crate::traits::LiteralEscape;
        use crate::traits::test_dialects::StubDialect;

        let decl = accepted(&["pending", "shipped"]);
        let expected =
            "SELECT DISTINCT \"status\" FROM orders WHERE \"status\" NOT IN ('pending', 'shipped')";
        // Without a dialect there is no warehouse to quote for.
        assert_eq!(
            generate_test_sql(&decl, "orders").unwrap(),
            "SELECT DISTINCT status FROM orders WHERE status NOT IN ('pending', 'shipped')"
        );
        assert_eq!(
            generate_test_sql_with_dialect(&decl, "orders", &StubDialect(LiteralEscape::Standard))
                .unwrap(),
            expected
        );
        assert_eq!(
            generate_test_sql_with_dialect(&decl, "orders", &StubDialect(LiteralEscape::Backslash))
                .unwrap(),
            expected
        );
    }

    #[test]
    fn accepted_values_still_accepts_a_quote_and_a_semicolon() {
        // Quote doubling still handles the ordinary cases — this must not
        // become a blanket refusal of punctuation.
        let decl = TestDecl {
            test_type: TestType::AcceptedValues {
                values: vec!["O'Brien".into(), "a;b".into()],
            },
            column: Some("name".into()),
            severity: TestSeverity::Error,
            filter: None,
        };
        let sql = generate_test_sql(&decl, "t").unwrap();
        assert!(sql.contains("('O''Brien', 'a;b')"), "{sql}");
    }

    #[test]
    fn expression_refuses_a_statement_terminator() {
        let decl = TestDecl {
            test_type: TestType::Expression {
                expression: "1=1) OR (1=1); SELECT 1; --".into(),
            },
            column: None,
            severity: TestSeverity::Error,
            filter: None,
        };
        let err = generate_test_sql(&decl, "db.sc.orders").unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("statement terminator"), "{msg}");
        assert!(
            msg.contains("expression test `expression` on db.sc.orders"),
            "{msg}"
        );
    }

    #[test]
    fn filter_refuses_a_statement_terminator() {
        let decl = TestDecl {
            test_type: TestType::NotNull,
            column: Some("customer_id".into()),
            severity: TestSeverity::Error,
            filter: Some("1=1); SELECT 1; --".into()),
        };
        let err = generate_test_sql(&decl, "db.sc.orders").unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("statement terminator"), "{msg}");
        assert!(
            msg.contains("not_null test `filter` on db.sc.orders"),
            "{msg}"
        );
    }

    #[test]
    fn filter_is_refused_before_a_kind_specific_error() {
        // `regex_match` without a dialect returns `RegexNotSupported`. The
        // filter gate runs BEFORE the per-kind dispatch, so an injected filter
        // reports the injection, not the missing dialect.
        let decl = TestDecl {
            test_type: TestType::RegexMatch {
                pattern: "^a".into(),
            },
            column: Some("code".into()),
            severity: TestSeverity::Error,
            filter: Some("1=1); SELECT 1; --".into()),
        };
        let err = generate_test_sql(&decl, "db.sc.orders").unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("statement terminator"), "{msg}");
        assert!(!msg.contains("not supported"), "{msg}");
    }

    #[test]
    fn key_expr_refuses_a_statement_terminator() {
        let decl = TestDecl {
            test_type: TestType::UniqueExpr {
                key_expr: "md5(a)); SELECT 1; --".into(),
            },
            column: None,
            severity: TestSeverity::Error,
            filter: None,
        };
        let err = generate_test_sql(&decl, "db.sc.orders").unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("statement terminator"), "{msg}");
        assert!(
            msg.contains("unique_expr test `key_expr` on db.sc.orders"),
            "{msg}"
        );
    }

    #[test]
    fn key_expr_refuses_an_unbalanced_quote() {
        // `key_expr` is spliced TWICE (SELECT + GROUP BY), so an odd quote
        // count pairs across the two copies and can expose the tail of the
        // second copy as live SQL. Refuse the imbalance itself.
        let decl = TestDecl {
            test_type: TestType::UniqueExpr {
                key_expr: "a' ; SELECT 1; --".into(),
            },
            column: None,
            severity: TestSeverity::Error,
            filter: None,
        };
        let err = generate_test_sql(&decl, "db.sc.orders").unwrap_err();
        assert!(err.to_string().contains("unterminated"), "{err}");
    }

    #[test]
    fn expression_refuses_a_single_trailing_terminator() {
        // Strictness call: a trailing `;` is refused, not trimmed. The
        // fragment is spliced as `NOT (…)`, so `NOT (amount > 0;)` is already
        // a syntax error at execute time — refusing breaks no working config
        // and never silently rewrites the author's SQL.
        let decl = TestDecl {
            test_type: TestType::Expression {
                expression: "amount > 0;".into(),
            },
            column: None,
            severity: TestSeverity::Error,
            filter: None,
        };
        let err = generate_test_sql(&decl, "t").unwrap_err();
        assert!(err.to_string().contains("statement terminator"), "{err}");
    }

    #[test]
    fn fragments_still_accept_quoted_semicolons_and_comments() {
        // The false-positive set: a `;` inside a string literal, a quoted
        // identifier, a line comment or a block comment is not a terminator.
        let decl = TestDecl {
            test_type: TestType::Expression {
                expression: "note <> 'a;b' /* ; */ AND \"odd;col\" > 0 -- ;\n".into(),
            },
            column: None,
            severity: TestSeverity::Error,
            filter: Some("region = 'US;CA'".into()),
        };
        let sql = generate_test_sql(&decl, "orders").unwrap();
        assert!(sql.contains("(region = 'US;CA') AND NOT ("), "{sql}");
    }
}
