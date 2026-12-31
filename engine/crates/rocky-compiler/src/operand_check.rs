//! Dialect-aware operand checks for aggregates and comparisons (E042 / W042,
//! E043 / W043).
//!
//! Type inference in [`crate::typecheck`] answers "what type does this
//! expression produce?" and never asks whether the warehouse accepts the
//! operands. Two consequences used to compile clean and fail at run time:
//!
//! - `SUM(customer_name)` over a `VARCHAR` column. DuckDB has no `sum(VARCHAR)`
//!   overload and refuses the query at bind time.
//! - `ON o.customer_id = c.customer_name` (`BIGINT` = `VARCHAR`). DuckDB casts
//!   the text side to a number for every row and fails on the first name that
//!   does not parse.
//!
//! This pass walks every `SELECT` in a model with the same relation scope the
//! type checker builds and judges two things against a small per-dialect
//! table:
//!
//! - **Aggregate arguments** ([`E042`] / [`W042`]): numeric aggregates
//!   (`SUM`, `AVG`, the `STDDEV` / `VARIANCE` family), boolean aggregates
//!   (`BOOL_AND` / `BOOL_OR` and their dialect spellings) over text, and
//!   string aggregates (`STRING_AGG` / `LISTAGG`) over numbers.
//! - **Comparison operands** ([`E043`] / [`W043`]): `=`, `<>`, `<`, `>`,
//!   `<=`, `>=`, `<=>`, `IN (...)`, `BETWEEN`, and simple `CASE x WHEN ...`,
//!   wherever they appear (projection, `WHERE`, `HAVING`, `QUALIFY`, join
//!   `ON`).
//!
//! # Severity rule
//!
//! - **Error** when the dialect has no overload / no comparison for the type
//!   pair, so the statement can never run.
//! - **Warning** when the dialect casts implicitly at run time and success
//!   depends on the data. The warning names the risk and the fix. It escalates
//!   to an error with `rocky compile --deny-warnings W042,W043`.
//! - **Clean** otherwise. Every operand whose type Rocky does not know is
//!   clean: `Unknown` is never evidence of a defect.
//!
//! With no resolvable dialect the verdict is the *least* severe across all
//! supported dialects, so an unconfigured project only ever gets warnings.
//!
//! # Deliberately clean (no false refusals)
//!
//! - A string literal that parses as a number, compared with a number
//!   (`10::BIGINT = '10'::VARCHAR`), and any string literal compared with a
//!   date or timestamp (`order_date >= '2024-01-01'`).
//! - `DATE` vs `TIMESTAMP`, numeric vs numeric, and every pair this table
//!   does not name (for example boolean vs anything).
//! - Date arithmetic: `order_date >= CURRENT_DATE - 5` and `last - first > 5`
//!   type their arithmetic side `Unknown`, never a date or a number.
//! - `MIN` / `MAX` / `COUNT` / `ARRAY_AGG` over any type, `COUNT(*)`,
//!   `COUNT(DISTINCT x)`, and an aggregate whose argument is a literal.
//!
//! # Dialect sources
//!
//! Implicit-cast rules per dialect, as documented:
//!
//! - DuckDB — <https://duckdb.org/docs/stable/sql/data_types/typecasting>
//!   (`VARCHAR` is implicitly cast only from literals; functions bind by
//!   overload). Comparison of `BIGINT` with a `VARCHAR` column casts the text
//!   side per row (verified against DuckDB 1.5: `Conversion Error: Could not
//!   convert string 'bob' to INT64`). `sum(VARCHAR)`, `stddev(VARCHAR)`,
//!   `bool_and(VARCHAR)` fail with `Binder Error: No function matches`.
//!   A `DATE` or `TIMESTAMP` against a number has no comparison (verified
//!   against DuckDB 1.5: `order_date > 5` fails with `Binder Error: Cannot
//!   compare values of type DATE and type INTEGER_LITERAL`; `order_date = 5`
//!   binds but fails on the first row with `Conversion Error: Unimplemented
//!   type for cast (INTEGER -> DATE)`).
//! - Snowflake — <https://docs.snowflake.com/en/sql-reference/data-type-conversion>
//!   (`VARCHAR` is implicitly coerced to `NUMBER`, `DATE`, `TIMESTAMP` and
//!   `BOOLEAN`; failure is a run-time conversion error).
//! - Databricks / Spark SQL —
//!   <https://docs.databricks.com/en/sql/language-manual/sql-ref-datatype-rules.html>
//!   (implicit crosscasting of `STRING` to the expected type in function
//!   invocation and comparison; ANSI mode raises on a malformed value).
//! - BigQuery —
//!   <https://cloud.google.com/bigquery/docs/reference/standard-sql/conversion_rules>
//!   (no implicit `STRING` → `INT64` / `FLOAT64` / `NUMERIC` coercion outside
//!   literals and parameters; `SUM(STRING)` and `INT64 = STRING` are
//!   signature errors; `DATE` vs `INT64` has no comparison signature).
//! - Trino — <https://trino.io/docs/current/functions/conversion.html>
//!   ("Trino will not convert between character and numeric types"; there
//!   is no implicit cast between a number and `DATE` / `TIMESTAMP` either).
//! - SQL Server —
//!   <https://learn.microsoft.com/sql/t-sql/data-types/data-type-conversion-database-engine>
//!   (character types convert implicitly to the numeric and date/time types;
//!   by data type precedence the character side is converted, per row, and a
//!   malformed value fails with "Conversion failed") and
//!   <https://learn.microsoft.com/sql/t-sql/functions/sum-transact-sql>
//!   (`SUM` / `AVG` take "the exact numeric or approximate numeric data type
//!   category" only: `SUM(varchar)` is "Operand data type varchar is invalid
//!   for sum operator"). `STRING_AGG` converts non-string input to
//!   `NVARCHAR`, so numbers are clean.
//! - PostgreSQL — <https://www.postgresql.org/docs/current/typeconv-overview.html>
//!   (no implicit cast from `text` to a numeric or date/time type; only an
//!   untyped literal is resolved to the other side's type) and
//!   <https://www.postgresql.org/docs/current/functions-aggregate.html>
//!   (`sum` / `avg` / `stddev` / `variance` take numeric and interval inputs,
//!   `bool_and` / `bool_or` take `boolean`, `string_agg` takes `text` or
//!   `bytea`). Verified against PostgreSQL 16: `sum(text)`, `bool_and(text)`
//!   and `string_agg(integer, unknown)` fail with "function … does not
//!   exist"; `integer = text`, `date = text` and `date > integer` fail with
//!   "operator does not exist".
//! - Amazon Redshift —
//!   <https://docs.aws.amazon.com/redshift/latest/dg/r_SUM.html>,
//!   <https://docs.aws.amazon.com/redshift/latest/dg/r_AVG.html>,
//!   <https://docs.aws.amazon.com/redshift/latest/dg/r_STDDEV_functions.html>,
//!   <https://docs.aws.amazon.com/redshift/latest/dg/r_VARIANCE_functions.html>
//!   (numeric argument types only) and
//!   <https://docs.aws.amazon.com/redshift/latest/dg/r_BOOL_AND.html> (Boolean or
//!   integer only), so text into these aggregates is refused. Comparisons
//!   follow <https://docs.aws.amazon.com/redshift/latest/dg/c_Supported_data_types.html>
//!   ("Type compatibility and conversion"): a character string is converted
//!   implicitly to a numeric or date/time value when it is a valid literal,
//!   so a text column compared with a number or a date is value-dependent,
//!   not refused. Redshift has no `STRING_AGG`; its `LISTAGG` rule is not
//!   modelled.
//! - ClickHouse has no table here yet. A model that targets only ClickHouse
//!   gets the least severe verdict across the dialects above, and the
//!   message says ClickHouse has no rules, not that no dialect is configured.

use rocky_sql::dialect::{ParseDialect, UnicodeEscapes};
use std::collections::HashSet;

use indexmap::IndexMap;
use sqlparser::ast::{self, Expr, InTarget, SetExpr, Spanned, Statement, TableFactor};

use crate::diagnostic::{Diagnostic, E042, E043, SourceSpan, W042, W043};
use crate::semantic::SemanticGraph;
use crate::typecheck::{
    InferEnv, RelationRef, Relations, TypeScope, infer_expr_type, infer_query_types,
    rename_relation_columns, select_type_scope,
};
use crate::types::{RockyType, TypedColumn};
use rocky_sql::with_names::{NameRules, WithNames};

/// The warehouse dialects this pass has an implicit-cast table for.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum OperandDialect {
    DuckDb,
    Snowflake,
    Databricks,
    BigQuery,
    Trino,
    SqlServer,
    Postgres,
    Redshift,
}

impl OperandDialect {
    pub(crate) const ALL: [OperandDialect; 8] = [
        OperandDialect::DuckDb,
        OperandDialect::Snowflake,
        OperandDialect::Databricks,
        OperandDialect::BigQuery,
        OperandDialect::Trino,
        OperandDialect::SqlServer,
        OperandDialect::Postgres,
        OperandDialect::Redshift,
    ];

    /// Map a `rocky.toml` adapter `type` to a dialect. Returns `None` for
    /// source-only adapters (`fivetran`, `airbyte`, …) and unknown types.
    pub fn from_adapter_type(adapter_type: &str) -> Option<Self> {
        match adapter_type.to_ascii_lowercase().as_str() {
            "duckdb" => Some(Self::DuckDb),
            "snowflake" => Some(Self::Snowflake),
            "databricks" => Some(Self::Databricks),
            "bigquery" => Some(Self::BigQuery),
            "trino" => Some(Self::Trino),
            "sqlserver" => Some(Self::SqlServer),
            "postgres" | "postgresql" => Some(Self::Postgres),
            "redshift" => Some(Self::Redshift),
            _ => None,
        }
    }

    /// [`Self::parse_dialect`] of the warehouse named by an adapter `type` or
    /// by a SQL dialect's name. For a warehouse this crate has no rules for,
    /// [`ParseDialect::UNTARGETED`] with that warehouse's `WITH` name rules.
    pub fn parse_dialect_of(warehouse: &str) -> ParseDialect {
        Self::from_adapter_type(warehouse).map_or_else(
            || ParseDialect {
                with_names: crate::with_names::rules_of_unruled(warehouse),
                dot_calls: unruled_may_have_dot_calls(warehouse),
                ..ParseDialect::UNTARGETED
            },
            Self::parse_dialect,
        )
    }

    /// The display name used in diagnostics.
    pub fn name(self) -> &'static str {
        match self {
            Self::DuckDb => "DuckDB",
            Self::Snowflake => "Snowflake",
            Self::Databricks => "Databricks",
            Self::BigQuery => "BigQuery",
            Self::Trino => "Trino",
            Self::SqlServer => "SQL Server",
            Self::Postgres => "PostgreSQL",
            Self::Redshift => "Redshift",
        }
    }

    /// How this warehouse reads comments and string literals (#2693).
    ///
    /// | Warehouse | Nested comments | `\'` in `'…'` | `E'…'` | Source |
    /// |---|---|---|---|---|
    /// | DuckDB | yes | no | yes | run on DuckDB 2.0; the string literal docs |
    /// | Snowflake | no | yes | no | run on Snowflake (`count_statements`); the string docs |
    /// | Databricks | yes | yes | no | the comments and `STRING` docs |
    /// | BigQuery | no | yes | no | the lexical structure docs |
    /// | Trino | no | no | no | the `SqlBase.g4` lexer rules |
    /// | SQL Server | yes | no | no | the block comment and constants docs |
    /// | PostgreSQL | yes | no | yes | the lexical structure docs |
    /// | Redshift | not known: no | yes | yes | see below |
    ///
    /// PostgreSQL reads `\` as an ordinary character only with
    /// `standard_conforming_strings = on`, which the adapter sets per session.
    ///
    /// The Redshift docs say nothing on any of the three. Its adapter writes
    /// literals with backslash escapes, the PostgreSQL 8.0 rule Redshift kept.
    /// `sqlparser`'s Redshift dialect reads `E'…'`, and no other reading of it
    /// is valid SQL there. No source was found for nested comments, so they
    /// keep the flat reading.
    ///
    /// DuckDB alone keeps the `u` of `\u` and `\U` in `E'…'` as a plain
    /// letter; the others decode it ([`UnicodeEscapes`], #3009).
    pub fn parse_dialect(self) -> ParseDialect {
        let (nested_comments, backslash_escapes, escape_string_constants) = match self {
            Self::DuckDb | Self::Postgres => (true, false, true),
            Self::Databricks => (true, true, false),
            Self::Snowflake | Self::BigQuery => (false, true, false),
            Self::Trino => (false, false, false),
            Self::SqlServer => (true, false, false),
            Self::Redshift => (false, true, true),
        };
        ParseDialect {
            nested_comments,
            backslash_escapes,
            escape_string_constants,
            // Run on DuckDB 2.0: `E'\U0001F600'` is `U0001F600`. PostgreSQL
            // documents `\UXXXXXXXX` as one character.
            unicode_escapes: if matches!(self, Self::DuckDb) {
                UnicodeEscapes::Letters
            } else {
                UnicodeEscapes::Decode
            },
            with_names: crate::with_names::rules_of(self),
            // Run on DuckDB 2.0: `email.upper()` is `upper(email)` (#3372).
            dot_calls: matches!(self, Self::DuckDb),
        }
    }
}

/// Whether an adapter `type` with no [`OperandDialect`] may read
/// `email.upper()` as `upper(email)`. ClickHouse and Spark do not have the
/// form. Any other adapter may load into DuckDB.
fn unruled_may_have_dot_calls(adapter_type: &str) -> bool {
    !["clickhouse", "spark"]
        .iter()
        .any(|known| adapter_type.eq_ignore_ascii_case(known))
}

impl From<rocky_sql::transpile::Dialect> for OperandDialect {
    fn from(value: rocky_sql::transpile::Dialect) -> Self {
        match value {
            rocky_sql::transpile::Dialect::Databricks => Self::Databricks,
            rocky_sql::transpile::Dialect::Snowflake => Self::Snowflake,
            rocky_sql::transpile::Dialect::BigQuery => Self::BigQuery,
            rocky_sql::transpile::Dialect::DuckDB => Self::DuckDb,
        }
    }
}

/// How a dialect treats one operand combination. Ordered by severity so the
/// dialect-agnostic verdict is the minimum across dialects.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Verdict {
    /// Valid as written.
    Clean,
    /// Implicitly cast at run time; fails only on some values.
    ValueDependent,
    /// No overload / comparison exists; the statement never runs.
    Refused,
}

/// Coarse type families the coercion table is written over.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Family {
    Numeric,
    Text,
    Temporal,
    Other,
}

fn family(ty: &RockyType) -> Option<Family> {
    if *ty == RockyType::Unknown {
        None
    } else if ty.is_numeric() {
        Some(Family::Numeric)
    } else if *ty == RockyType::String {
        Some(Family::Text)
    } else if ty.is_temporal() {
        Some(Family::Temporal)
    } else {
        Some(Family::Other)
    }
}

/// Aggregate families with an argument-type rule.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AggregateKind {
    /// `SUM`, `AVG`, `STDDEV*`, `VAR*`: numeric argument expected.
    Numeric,
    /// `BOOL_AND` / `BOOL_OR` and spellings: boolean argument expected.
    Boolean,
    /// `STRING_AGG` (BigQuery spelling).
    StringAgg,
    /// `LISTAGG` (Trino / Snowflake spelling).
    ListAgg,
}

/// Whether E042 judges the argument of the aggregate `name` (upper case).
pub(crate) fn judges_aggregate(name: &str) -> bool {
    aggregate_kind(name).is_some()
}

fn aggregate_kind(name: &str) -> Option<AggregateKind> {
    match name {
        "SUM" | "AVG" | "STDDEV" | "STDDEV_POP" | "STDDEV_SAMP" | "VARIANCE" | "VAR_POP"
        | "VAR_SAMP" => Some(AggregateKind::Numeric),
        "BOOL_AND" | "BOOL_OR" | "LOGICAL_AND" | "LOGICAL_OR" | "BOOLAND_AGG" | "BOOLOR_AGG"
        | "EVERY" => Some(AggregateKind::Boolean),
        "STRING_AGG" => Some(AggregateKind::StringAgg),
        "LISTAGG" => Some(AggregateKind::ListAgg),
        _ => None,
    }
}

/// The aggregate signature table.
fn aggregate_verdict(dialect: OperandDialect, kind: AggregateKind, arg: Family) -> Verdict {
    use OperandDialect::*;
    match (kind, arg) {
        // Text into a numeric or boolean aggregate: DuckDB, BigQuery and
        // Trino have no overload; Snowflake and Databricks cast the text at
        // run time. SQL Server's SUM / AVG refuse a character operand at bind
        // time (its boolean-aggregate names do not exist at all, so a call is
        // refused either way).
        (AggregateKind::Numeric | AggregateKind::Boolean, Family::Text) => match dialect {
            DuckDb | BigQuery | Trino | SqlServer | Postgres | Redshift => Verdict::Refused,
            Snowflake | Databricks => Verdict::ValueDependent,
        },
        // BigQuery `STRING_AGG` takes STRING or BYTES only.
        // PostgreSQL `string_agg` takes `text` or `bytea` and does not cast
        // a number to text implicitly.
        (AggregateKind::StringAgg, Family::Numeric) => match dialect {
            BigQuery | Postgres => Verdict::Refused,
            DuckDb | Snowflake | Databricks | Trino | SqlServer | Redshift => Verdict::Clean,
        },
        // Trino `LISTAGG` takes VARCHAR only, and Trino never converts
        // numbers to text implicitly.
        (AggregateKind::ListAgg, Family::Numeric) => match dialect {
            Trino => Verdict::Refused,
            DuckDb | Snowflake | Databricks | BigQuery | SqlServer | Postgres | Redshift => {
                Verdict::Clean
            }
        },
        _ => Verdict::Clean,
    }
}

/// One side of a comparison, as the table needs to see it.
struct Operand<'e> {
    family: Option<Family>,
    /// The text of a string literal, seen through parentheses and casts to a
    /// text type (`'10'::VARCHAR`).
    literal: Option<&'e str>,
}

/// The comparison table. Symmetric; the caller tries both orders.
fn comparison_verdict(dialect: OperandDialect, a: &Operand<'_>, b: &Operand<'_>) -> Verdict {
    use OperandDialect::*;
    match (a.family, b.family) {
        (Some(Family::Numeric), Some(Family::Text)) => match b.literal {
            // `id = '10'`: every dialect that accepts the pair converts the
            // literal once. Kept clean everywhere (the conservative choice).
            Some(text) if text.trim().parse::<f64>().is_ok() => Verdict::Clean,
            // `id = 'abc'`: the value is known not to convert. Reported, but
            // only as a warning, because literal coercion rules vary.
            Some(_) => Verdict::ValueDependent,
            None => match dialect {
                DuckDb | Snowflake | Databricks | SqlServer | Redshift => Verdict::ValueDependent,
                BigQuery | Trino | Postgres => Verdict::Refused,
            },
        },
        (Some(Family::Temporal), Some(Family::Text)) => match b.literal {
            Some(_) => Verdict::Clean,
            None => match dialect {
                // Trino's rule for date-vs-varchar columns is not stated in
                // its conversion docs; warn rather than refuse.
                DuckDb | Snowflake | Databricks | Trino | SqlServer | Redshift => {
                    Verdict::ValueDependent
                }
                BigQuery | Postgres => Verdict::Refused,
            },
        },
        // `order_date > 5`: a date or timestamp against a number, column or
        // literal. DuckDB, PostgreSQL, BigQuery and Trino have no such
        // comparison. The other dialects are not verified here, so the pair
        // is only a warning there; it is never clean, because no dialect is
        // known to accept it.
        (Some(Family::Temporal), Some(Family::Numeric)) => match dialect {
            DuckDb | Postgres | BigQuery | Trino => Verdict::Refused,
            Snowflake | Databricks | SqlServer | Redshift => Verdict::ValueDependent,
        },
        _ => Verdict::Clean,
    }
}

/// What one model's operands are judged against.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub enum OperandTarget {
    /// No target is known. The verdict is the least severe one across every
    /// dialect, so an unconfigured project only ever gets warnings.
    #[default]
    Unconfigured,
    /// The model can run on each of `dialects`. The verdict is the most
    /// severe one across them (fail closed): a model that one target refuses
    /// is refused. `unruled` names target adapter types this pass has no
    /// table for (ClickHouse); with no ruled dialect left, the verdict falls
    /// back to the unconfigured one and the message names them.
    Targets {
        dialects: Vec<OperandDialect>,
        unruled: Vec<String>,
    },
}

impl From<Option<OperandDialect>> for OperandTarget {
    fn from(value: Option<OperandDialect>) -> Self {
        match value {
            Some(d) => Self::Targets {
                dialects: vec![d],
                unruled: Vec::new(),
            },
            None => Self::Unconfigured,
        }
    }
}

impl OperandTarget {
    /// The dialects a model runs on, when every one of them is known. Empty
    /// when no target is configured, or when one target is a warehouse this
    /// crate has no rules for (ClickHouse, Spark): a type that depends on the
    /// warehouse is then not known.
    pub fn known_dialects(&self) -> &[OperandDialect] {
        match self {
            Self::Targets { dialects, unruled } if unruled.is_empty() => dialects,
            Self::Targets { .. } | Self::Unconfigured => &[],
        }
    }

    /// The target adapter types Rocky has no rules for, when they are the only
    /// targets (a project that loads into ClickHouse or Spark alone). Empty
    /// otherwise: with a ruled target beside them, the targets may read the SQL
    /// differently, and that is the wording to use.
    pub fn only_unruled(&self) -> &[String] {
        match self {
            Self::Targets { dialects, unruled } if dialects.is_empty() => unruled,
            Self::Targets { .. } | Self::Unconfigured => &[],
        }
    }

    /// True when the target warehouses may read `sql` differently from the
    /// way Rocky checks it (#3028).
    ///
    /// With one or more targets that have no rules (ClickHouse, Spark) the
    /// readings are not known, so the check fails closed: the SQL must read
    /// alike under every rule set ([`ParseDialect::reads_alike_everywhere`],
    /// #3030). Otherwise each target's reading is compared with the reading
    /// Rocky checks with ([`OperandTarget::parse_dialect`]). Targets that
    /// agree with each other but not with that reading count too. A
    /// difference in what `\u` means alone does not (#3019). SQL that prints
    /// alike under every reading ([`ParseDialect::read_alike_under`]) is not
    /// ambiguous.
    pub fn reads_sql_ambiguously(&self, sql: &str) -> bool {
        let (dialects, unruled) = match self {
            Self::Targets { dialects, unruled } => (dialects, unruled),
            Self::Unconfigured => return false,
        };
        if !unruled.is_empty() {
            return !ParseDialect::reads_alike_everywhere(sql);
        }
        // The `WITH` name rules (#2696) and dot calls (#3372) do not change how
        // the SQL parses, so they are set to one value here, as in `agreed_reading`.
        let decode = |d: ParseDialect| ParseDialect {
            unicode_escapes: UnicodeEscapes::Decode,
            with_names: NameRules::IGNORE_CASE,
            dot_calls: false,
            ..d
        };
        let checked = decode(self.parse_dialect());
        let readings: Vec<ParseDialect> =
            dialects.iter().map(|d| decode(d.parse_dialect())).collect();
        !(readings.iter().all(|r| *r == checked)
            || ParseDialect::read_alike_under(sql, checked, &readings))
    }

    /// The reading every warehouse this model runs on agrees on.
    ///
    /// [`ParseDialect::UNTARGETED`] when no target is known, when one target
    /// is a warehouse this crate has no rules for, or when two targets read
    /// comments or strings differently: no single parse is then right for
    /// every target.
    ///
    /// Targets that differ only in what `\u` means still read every comment
    /// and string alike, so they keep that reading, and a literal they read
    /// differently stays as written ([`UnicodeEscapes::AsWritten`], #3019).
    ///
    /// The `WITH` name rules are those of every target together, whatever the
    /// rest does: they do not change how the SQL parses (#2696). Dot calls are
    /// on when any target has them, for the same reason (#3372).
    pub fn parse_dialect(&self) -> ParseDialect {
        ParseDialect {
            with_names: self.with_name_rules(),
            dot_calls: self.may_have_dot_calls(),
            ..self.agreed_reading()
        }
    }

    fn may_have_dot_calls(&self) -> bool {
        match self {
            Self::Unconfigured => true,
            Self::Targets { dialects, unruled } => {
                dialects.iter().any(|d| d.parse_dialect().dot_calls)
                    || unruled.iter().any(|a| unruled_may_have_dot_calls(a))
                    // A target list that names no warehouse says nothing.
                    || (dialects.is_empty() && unruled.is_empty())
            }
        }
    }

    fn with_name_rules(&self) -> NameRules {
        let Self::Targets { dialects, unruled } = self else {
            return NameRules::IGNORE_CASE;
        };
        dialects
            .iter()
            .map(|d| crate::with_names::rules_of(*d))
            .chain(
                unruled
                    .iter()
                    .map(|a| crate::with_names::rules_of_unruled(a)),
            )
            .reduce(NameRules::union)
            // A target list that names no warehouse says nothing.
            .unwrap_or(NameRules::ANY)
    }

    /// How every target reads comments and strings.
    fn agreed_reading(&self) -> ParseDialect {
        let mut dialects = self.known_dialects().iter().map(|d| d.parse_dialect());
        let Some(first) = dialects.next() else {
            return ParseDialect::UNTARGETED;
        };
        let mut agreed = first;
        for dialect in dialects {
            let same_u = ParseDialect {
                unicode_escapes: first.unicode_escapes,
                with_names: first.with_names,
                dot_calls: first.dot_calls,
                ..dialect
            };
            if same_u != first {
                return ParseDialect::UNTARGETED;
            }
            if dialect.unicode_escapes != first.unicode_escapes {
                agreed.unicode_escapes = UnicodeEscapes::AsWritten;
            }
        }
        agreed
    }
}

/// The warehouse each model runs on, for the passes that need it inside the
/// compile: today the type of a `CAST` target whose width differs between
/// warehouses (#2333). The default knows no target for any model.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TargetDialects {
    by_model: std::collections::HashMap<String, OperandTarget>,
    otherwise: OperandTarget,
    /// The schema a bare table name is read from on every warehouse of the
    /// project, when Rocky can know it (#3059).
    default_schema: Option<String>,
    /// Whether that warehouse matches schema and table names by exact
    /// spelling.
    default_schema_is_exact: bool,
}

impl TargetDialects {
    /// Every model runs on `target`.
    pub fn uniform(target: OperandTarget) -> Self {
        Self {
            by_model: std::collections::HashMap::new(),
            otherwise: target,
            default_schema: None,
            default_schema_is_exact: false,
        }
    }

    /// `model` runs on `target`, whatever the default says.
    pub fn set(&mut self, model: impl Into<String>, target: OperandTarget) {
        self.by_model.insert(model.into(), target);
    }

    /// Every model reads a bare table name from `schema`.
    pub fn set_default_schema(&mut self, schema: impl Into<String>) {
        self.default_schema = Some(schema.into());
    }

    /// [`Self::set_default_schema`] for a warehouse that matches names by
    /// exact spelling: `Orders` and `orders` are two tables.
    pub fn set_exact_default_schema(&mut self, schema: impl Into<String>) {
        self.set_default_schema(schema);
        self.default_schema_is_exact = true;
    }

    /// Whether names in [`Self::default_schema`] match by exact spelling.
    #[must_use]
    pub fn default_schema_is_exact(&self) -> bool {
        self.default_schema_is_exact
    }

    /// Whether the SQL of `model` runs only on a warehouse that matches names
    /// by exact spelling (ClickHouse), so a read reaches a model only when it
    /// is spelled as the model's target (#3230). A model that can also run on
    /// a warehouse that ignores case keeps the folded match.
    #[must_use]
    pub fn matches_names_exactly(&self, model: &str) -> bool {
        self.default_schema_is_exact
            || matches!(
                self.for_model(model),
                OperandTarget::Targets { dialects, unruled }
                    if dialects.is_empty()
                        && !unruled.is_empty()
                        && unruled.iter().all(|t| t.eq_ignore_ascii_case("clickhouse"))
            )
    }

    /// The schema a bare table name is read from, or `None` when Rocky cannot
    /// know it.
    pub fn default_schema(&self) -> Option<&str> {
        self.default_schema.as_deref()
    }

    /// The target of `model`.
    pub fn for_model(&self, model: &str) -> &OperandTarget {
        self.by_model.get(model).unwrap_or(&self.otherwise)
    }

    /// How to parse the SQL of `model`.
    pub fn parse_dialect(&self, model: &str) -> ParseDialect {
        self.for_model(model).parse_dialect()
    }
}

/// Resolve the verdict, and the dialect that gives it when the target is
/// known: the most severe verdict across the target dialects, or the least
/// severe one across every dialect when no ruled target is known.
fn resolve(
    target: &OperandTarget,
    f: impl Fn(OperandDialect) -> Verdict,
) -> (Verdict, Option<OperandDialect>) {
    match target {
        OperandTarget::Targets { dialects, .. } if !dialects.is_empty() => dialects
            .iter()
            .map(|d| (f(*d), Some(*d)))
            // `max_by_key` keeps the last maximum; reverse so the first
            // configured dialect with the worst verdict names the message.
            .rev()
            .max_by_key(|(v, _)| *v)
            .unwrap_or((Verdict::Clean, None)),
        _ => (
            OperandDialect::ALL
                .iter()
                .map(|d| f(*d))
                .min()
                .unwrap_or(Verdict::Clean),
            None,
        ),
    }
}

/// The opening of the message when no ruled target dialect is known.
fn no_dialect_clause(target: &OperandTarget) -> String {
    match target {
        OperandTarget::Targets { unruled, .. } if !unruled.is_empty() => format!(
            "Rocky has no operand rules for the target warehouse ({}) yet; across the dialects \
             it does know",
            unruled.join(", ")
        ),
        _ => "With no target dialect configured".to_string(),
    }
}

/// Dialects (from all of them) that give `verdict`, for the unknown-dialect
/// message.
fn dialects_with(f: impl Fn(OperandDialect) -> Verdict, verdict: Verdict) -> String {
    OperandDialect::ALL
        .iter()
        .filter(|d| f(**d) == verdict)
        .map(|d| d.name())
        .collect::<Vec<_>>()
        .join(", ")
}

/// Check aggregate arguments and comparison operands in every model.
///
/// `typed_models` is the type checker's output (it also carries the source
/// schemas, keyed by their qualified name). `graph` is used only to avoid
/// re-reporting a same-named join key that [`check_join_keys`]'s E001/W001
/// already covers.
///
/// [`check_join_keys`]: crate::typecheck
///
/// `shadowed_sources` is [`TypeCheckResult::shadowed_sources`]: a read of a
/// model's name that does not bind to the model reaches the source table
/// (#2674).
///
/// [`TypeCheckResult::shadowed_sources`]: crate::typecheck::TypeCheckResult::shadowed_sources
pub fn check_operand_types(
    models: &[rocky_core::models::Model],
    graph: &SemanticGraph,
    typed_models: &IndexMap<String, Vec<TypedColumn>>,
    shadowed_sources: &std::collections::HashMap<String, Vec<TypedColumn>>,
    dialect: Option<OperandDialect>,
) -> Vec<Diagnostic> {
    let target = OperandTarget::from(dialect);
    check_operand_types_per_model(
        models,
        graph,
        typed_models,
        shadowed_sources,
        &|_| target.clone(),
        &TargetDialects::uniform(target.clone()),
    )
}

/// [`check_operand_types`] with a target per model: `target_for` maps a model
/// name to the dialects that model runs on.
///
/// `dialects` says how to parse each model, as the compile did. `target_for`
/// can name another warehouse (`[portability] target_dialect`).
pub fn check_operand_types_per_model(
    models: &[rocky_core::models::Model],
    graph: &SemanticGraph,
    typed_models: &IndexMap<String, Vec<TypedColumn>>,
    shadowed_sources: &std::collections::HashMap<String, Vec<TypedColumn>>,
    target_for: &dyn Fn(&str) -> OperandTarget,
    dialects: &TargetDialects,
) -> Vec<Diagnostic> {
    // A qualified read is looked up as spelled here, so no model map.
    let relations = Relations::new(graph, typed_models, None, shadowed_sources, None);
    let mut diagnostics = Vec::new();
    for model in models {
        let target = target_for(&model.config.name);
        diagnostics.extend(check_model(
            model,
            graph,
            relations,
            target,
            dialects.parse_dialect(&model.config.name),
        ));
    }
    diagnostics
}

fn check_model(
    model: &rocky_core::models::Model,
    graph: &SemanticGraph,
    relations: Relations<'_>,
    target: OperandTarget,
    dialect: ParseDialect,
) -> Vec<Diagnostic> {
    let Ok(statements) = dialect.parse(&model.sql) else {
        return Vec::new();
    };
    let Some(Statement::Query(query)) = statements.first() else {
        return Vec::new();
    };
    let file = model.file_path.display().to_string();
    // Line numbers are only meaningful when the SQL is the file's own text;
    // a `.rocky` model reaches here as lowered SQL.
    let precise_spans = model
        .file_path
        .extension()
        .is_some_and(|ext| ext.eq_ignore_ascii_case("sql"));
    let mut ctx = Ctx {
        model: &model.config.name,
        file,
        precise_spans,
        target,
        join_key_columns: join_key_checked_columns(&model.config.name, graph, relations),
        seen: HashSet::new(),
        out: Vec::new(),
    };
    let reader = model.config.name.as_str();
    let lookup = |name: &str| relations.get(reader, name);
    walk_query(query, &lookup, &mut ctx);
    ctx.out
}

/// Column names the existing E001/W001 join-key check already reports for
/// this model: names exposed by two or more upstream relations with different
/// known types. A same-named comparison over one of them is left to that
/// check, so one predicate never yields two diagnostics.
fn join_key_checked_columns(
    model: &str,
    graph: &SemanticGraph,
    relations: Relations<'_>,
) -> HashSet<String> {
    let mut covered = HashSet::new();
    let Some(schema) = graph.model_schema(model) else {
        return covered;
    };
    if schema.upstream.len() < 2 {
        return covered;
    }
    let mut types: std::collections::HashMap<&str, Vec<&RockyType>> =
        std::collections::HashMap::new();
    for upstream in &schema.upstream {
        for col in relations.upstream(model, upstream).into_iter().flatten() {
            if col.data_type != RockyType::Unknown {
                types
                    .entry(col.name.as_str())
                    .or_default()
                    .push(&col.data_type);
            }
        }
    }
    for (name, tys) in types {
        if tys.len() >= 2 && tys.iter().any(|t| *t != tys[0]) {
            covered.insert(name.to_ascii_lowercase());
        }
    }
    covered
}

struct Ctx<'m> {
    model: &'m str,
    file: String,
    precise_spans: bool,
    target: OperandTarget,
    join_key_columns: HashSet<String>,
    /// `(code, line, col, message)` already emitted — CTE bodies are typed
    /// twice by construction, never reported twice.
    seen: HashSet<(String, usize, usize, String)>,
    out: Vec<Diagnostic>,
}

impl Ctx<'_> {
    fn emit(
        &mut self,
        refused: bool,
        warn_code: &str,
        err_code: &str,
        at: &Expr,
        message: String,
        suggestion: String,
    ) {
        let span = at.span();
        let (line, col) = if self.precise_spans && span.start.line > 0 {
            (span.start.line as usize, span.start.column as usize)
        } else {
            (1, 1)
        };
        let code = if refused { err_code } else { warn_code };
        if !self
            .seen
            .insert((code.to_string(), line, col, message.clone()))
        {
            return;
        }
        let diag = if refused {
            Diagnostic::error(code, self.model, message)
        } else {
            Diagnostic::warning(code, self.model, message)
        };
        self.out
            .push(diag.with_suggestion(suggestion).with_span(SourceSpan {
                file: self.file.clone(),
                line,
                col,
            }));
    }
}

fn walk_query<'a>(
    query: &ast::Query,
    lookup: &dyn Fn(&str) -> Option<&'a [TypedColumn]>,
    ctx: &mut Ctx<'_>,
) {
    let mut ctes: WithNames<Vec<TypedColumn>> =
        WithNames::new(ctx.target.parse_dialect().with_names);
    if let Some(with) = &query.with {
        for cte in &with.cte_tables {
            let cte_lookup = |name: &str| ctes.resolve(name, Vec::as_slice, || lookup(name));
            walk_query(&cte.query, &cte_lookup, ctx);
            let relation = |name: &str| cte_lookup(name).map(RelationRef::from);
            let env = InferEnv {
                lookup: &relation,
                target: &ctx.target,
                notes: None,
            };
            let mut columns = infer_query_types(&cte.query, env)
                .unwrap_or_default()
                .columns;
            rename_relation_columns(&mut columns, &cte.alias);
            ctes.insert(&cte.alias.name, columns);
        }
    }
    let lookup = |name: &str| ctes.resolve(name, Vec::as_slice, || lookup(name));
    walk_set_expr(&query.body, &lookup, ctx);
}

fn walk_set_expr<'a>(
    body: &SetExpr,
    lookup: &dyn Fn(&str) -> Option<&'a [TypedColumn]>,
    ctx: &mut Ctx<'_>,
) {
    match body {
        SetExpr::Select(select) => walk_select(select, lookup, ctx),
        SetExpr::Query(query) => walk_query(query, lookup, ctx),
        SetExpr::SetOperation { left, right, .. } => {
            walk_set_expr(left, lookup, ctx);
            walk_set_expr(right, lookup, ctx);
        }
        _ => {}
    }
}

fn walk_table_factor<'a>(
    factor: &TableFactor,
    lookup: &dyn Fn(&str) -> Option<&'a [TypedColumn]>,
    ctx: &mut Ctx<'_>,
) {
    match factor {
        TableFactor::Derived { subquery, .. } => walk_query(subquery, lookup, ctx),
        TableFactor::NestedJoin {
            table_with_joins, ..
        } => {
            walk_table_factor(&table_with_joins.relation, lookup, ctx);
            for join in &table_with_joins.joins {
                walk_table_factor(&join.relation, lookup, ctx);
            }
        }
        _ => {}
    }
}

fn join_on_constraints(from: &ast::TableWithJoins, out: &mut Vec<Expr>) {
    use ast::{JoinConstraint, JoinOperator};
    if let TableFactor::NestedJoin {
        table_with_joins, ..
    } = &from.relation
    {
        join_on_constraints(table_with_joins, out);
    }
    for join in &from.joins {
        if let TableFactor::NestedJoin {
            table_with_joins, ..
        } = &join.relation
        {
            join_on_constraints(table_with_joins, out);
        }
        let constraint = match &join.join_operator {
            JoinOperator::Join(c)
            | JoinOperator::Inner(c)
            | JoinOperator::Left(c)
            | JoinOperator::LeftOuter(c)
            | JoinOperator::Right(c)
            | JoinOperator::RightOuter(c)
            | JoinOperator::FullOuter(c)
            | JoinOperator::Semi(c)
            | JoinOperator::LeftSemi(c)
            | JoinOperator::RightSemi(c)
            | JoinOperator::Anti(c)
            | JoinOperator::LeftAnti(c)
            | JoinOperator::RightAnti(c) => c,
            _ => continue,
        };
        if let JoinConstraint::On(expr) = constraint {
            out.push(expr.clone());
        }
    }
}

fn walk_select<'a>(
    select: &ast::Select,
    lookup: &dyn Fn(&str) -> Option<&'a [TypedColumn]>,
    ctx: &mut Ctx<'_>,
) {
    let mut on_exprs = Vec::new();
    for from in &select.from {
        walk_table_factor(&from.relation, lookup, ctx);
        for join in &from.joins {
            walk_table_factor(&join.relation, lookup, ctx);
        }
        join_on_constraints(from, &mut on_exprs);
    }
    let relation = |name: &str| lookup(name).map(RelationRef::from);
    let env = InferEnv {
        lookup: &relation,
        target: &ctx.target,
        notes: None,
    };
    let (_, scope) = select_type_scope(select, env);

    for item in &select.projection {
        match item {
            ast::SelectItem::UnnamedExpr(expr)
            | ast::SelectItem::ExprWithAlias { expr, .. }
            | ast::SelectItem::ExprWithAliases { expr, .. } => {
                check_expr(expr, &scope, lookup, ctx);
            }
            _ => {}
        }
    }
    for expr in on_exprs
        .iter()
        .chain(select.selection.as_ref())
        .chain(select.having.as_ref())
        .chain(select.qualify.as_ref())
    {
        check_expr(expr, &scope, lookup, ctx);
    }
}

/// Recurse through the expression forms that can carry an aggregate or a
/// comparison. A subquery is walked as its own query with its own scope (an
/// outer column it references resolves `Unknown` there, which is clean).
/// Every other form is left alone — a miss, never a false report.
fn check_expr<'a>(
    expr: &Expr,
    scope: &TypeScope,
    lookup: &dyn Fn(&str) -> Option<&'a [TypedColumn]>,
    ctx: &mut Ctx<'_>,
) {
    match expr {
        Expr::BinaryOp { left, op, right } => {
            if is_comparison(op) {
                check_comparison(expr, left, right, scope, ctx);
            }
            check_expr(left, scope, lookup, ctx);
            check_expr(right, scope, lookup, ctx);
        }
        Expr::Between {
            expr: inner,
            low,
            high,
            ..
        } => {
            check_comparison(expr, inner, low, scope, ctx);
            check_comparison(expr, inner, high, scope, ctx);
            for e in [inner, low, high] {
                check_expr(e, scope, lookup, ctx);
            }
        }
        Expr::In {
            expr: inner,
            target: InTarget::List(list),
            ..
        } => {
            for item in list {
                check_comparison(expr, inner, item, scope, ctx);
            }
            check_expr(inner, scope, lookup, ctx);
            for item in list {
                check_expr(item, scope, lookup, ctx);
            }
        }
        Expr::Case {
            operand,
            conditions,
            else_result,
            ..
        } => {
            for case_when in conditions {
                if let Some(operand) = operand {
                    check_comparison(expr, operand, &case_when.condition, scope, ctx);
                }
                check_expr(&case_when.condition, scope, lookup, ctx);
                check_expr(&case_when.result, scope, lookup, ctx);
            }
            if let Some(operand) = operand {
                check_expr(operand, scope, lookup, ctx);
            }
            if let Some(else_result) = else_result {
                check_expr(else_result, scope, lookup, ctx);
            }
        }
        Expr::Nested(inner)
        | Expr::UnaryOp { expr: inner, .. }
        | Expr::IsNull(inner)
        | Expr::IsNotNull(inner)
        | Expr::IsTrue(inner)
        | Expr::IsFalse(inner)
        | Expr::IsNotTrue(inner)
        | Expr::IsNotFalse(inner)
        | Expr::Cast { expr: inner, .. } => check_expr(inner, scope, lookup, ctx),
        Expr::Function(func) => {
            check_aggregate(expr, func, scope, ctx);
            if let ast::FunctionArguments::List(list) = &func.args {
                for arg in &list.args {
                    if let ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(e))
                    | ast::FunctionArg::Named {
                        arg: ast::FunctionArgExpr::Expr(e),
                        ..
                    } = arg
                    {
                        check_expr(e, scope, lookup, ctx);
                    }
                }
            }
        }
        Expr::In {
            expr: inner,
            target: InTarget::Subquery(subquery),
            ..
        } => {
            check_expr(inner, scope, lookup, ctx);
            walk_query(subquery, lookup, ctx);
        }
        Expr::Subquery(query)
        | Expr::Exists {
            subquery: query, ..
        } => walk_query(query, lookup, ctx),
        _ => {}
    }
}

fn is_comparison(op: &ast::BinaryOperator) -> bool {
    matches!(
        op,
        ast::BinaryOperator::Eq
            | ast::BinaryOperator::NotEq
            | ast::BinaryOperator::Lt
            | ast::BinaryOperator::LtEq
            | ast::BinaryOperator::Gt
            | ast::BinaryOperator::GtEq
            | ast::BinaryOperator::Spaceship
    )
}

/// The text of a string literal, seen through parentheses and through
/// infallible casts to a text type.
fn string_literal(expr: &Expr) -> Option<&str> {
    match expr {
        Expr::Value(v) => match &v.value {
            ast::Value::SingleQuotedString(s) | ast::Value::DoubleQuotedString(s) => Some(s),
            _ => None,
        },
        Expr::Nested(inner) => string_literal(inner),
        Expr::Cast {
            expr: inner,
            data_type:
                ast::DataType::Varchar(_)
                | ast::DataType::Char(_)
                | ast::DataType::Text
                | ast::DataType::String(_),
            kind: ast::CastKind::Cast | ast::CastKind::DoubleColon,
            ..
        } => string_literal(inner),
        _ => None,
    }
}

/// The final name of a bare or qualified column reference.
fn column_name(expr: &Expr) -> Option<&str> {
    match expr {
        Expr::Identifier(ident) => Some(&ident.value),
        Expr::CompoundIdentifier(parts) => parts.last().map(|p| p.value.as_str()),
        Expr::Nested(inner) => column_name(inner),
        _ => None,
    }
}

fn check_comparison(at: &Expr, left: &Expr, right: &Expr, scope: &TypeScope, ctx: &mut Ctx<'_>) {
    let (left_ty, _) = infer_expr_type(left, scope);
    let (right_ty, _) = infer_expr_type(right, scope);
    let l = Operand {
        family: family(&left_ty),
        literal: string_literal(left),
    };
    let r = Operand {
        family: family(&right_ty),
        literal: string_literal(right),
    };
    let judge =
        |d: OperandDialect| comparison_verdict(d, &l, &r).max(comparison_verdict(d, &r, &l));
    let (verdict, dialect) = resolve(&ctx.target, judge);
    if verdict == Verdict::Clean {
        return;
    }
    // `a.k = b.k` with differing types across upstreams is E001/W001's.
    if let (Some(a), Some(b)) = (column_name(left), column_name(right))
        && a.eq_ignore_ascii_case(b)
        && ctx.join_key_columns.contains(&a.to_ascii_lowercase())
    {
        return;
    }

    let pair = format!("`{left}` ({left_ty}) vs `{right}` ({right_ty})");
    let refused = verdict == Verdict::Refused;
    if l.family != Some(Family::Text) && r.family != Some(Family::Text) {
        // A date or timestamp against a number (the only other ruled pair).
        let message = match (dialect, refused) {
            (Some(d), true) => format!(
                "comparison of incompatible types: {pair}. {} cannot compare a date or \
                 timestamp with a number and does not cast either side, so the query never runs",
                d.name()
            ),
            (Some(d), false) => format!(
                "comparison of a date or timestamp with a number: {pair}. Rocky has no rule \
                 for this pair on {}; DuckDB, PostgreSQL, BigQuery and Trino refuse it",
                d.name()
            ),
            (None, _) => format!(
                "comparison of a date or timestamp with a number: {pair}. {}: {} refuse this \
                 outright",
                no_dialect_clause(&ctx.target),
                dialects_with(judge, Verdict::Refused),
            ),
        };
        let suggestion = "compare with a date or timestamp value (e.g. `DATE '2024-01-01'` or \
                          `CURRENT_DATE - INTERVAL 5 DAY`), or check that the intended column \
                          is used"
            .to_string();
        ctx.emit(refused, W043, E043, at, message, suggestion);
        return;
    }

    let (text_side, other_ty) = if l.family == Some(Family::Text) {
        (left, &right_ty)
    } else {
        (right, &left_ty)
    };
    let target = if other_ty.is_temporal() {
        "a date/timestamp"
    } else {
        "a number"
    };
    let message = match (dialect, refused) {
        (Some(d), true) => format!(
            "comparison of incompatible types: {pair}. {} has no comparison between these types \
             and does not cast implicitly, so the query fails before reading any rows",
            d.name()
        ),
        (Some(d), false) => format!(
            "value-dependent implicit cast in comparison: {pair}. {} casts `{text_side}` to \
             {target} for every row, and the query fails at run time on the first value that \
             does not convert",
            d.name()
        ),
        (None, _) => format!(
            "value-dependent implicit cast in comparison: {pair}. {}: {} refuse this \
             outright; {} cast `{text_side}` to {target} at run time and fail on the first value \
             that does not convert",
            no_dialect_clause(&ctx.target),
            dialects_with(judge, Verdict::Refused),
            dialects_with(judge, Verdict::ValueDependent),
        ),
    };
    let suggestion = format!(
        "check the join or filter uses the intended column; if it does, cast explicitly \
         (e.g. `TRY_CAST({text_side} AS {other_ty})`) so the conversion is visible and \
         NULL-safe"
    );
    ctx.emit(refused, W043, E043, at, message, suggestion);
}

fn check_aggregate(at: &Expr, func: &ast::Function, scope: &TypeScope, ctx: &mut Ctx<'_>) {
    let Some(name) = func
        .name
        .0
        .last()
        .and_then(ast::ObjectNamePart::as_ident)
        .map(|i| i.value.to_ascii_uppercase())
    else {
        return;
    };
    let Some(kind) = aggregate_kind(&name) else {
        return;
    };
    let ast::FunctionArguments::List(list) = &func.args else {
        return;
    };
    let Some(ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(arg))) = list.args.first() else {
        return;
    };
    // A literal argument is coerced once by every dialect; leave it.
    if string_literal(arg).is_some() || matches!(arg, Expr::Value(_)) {
        return;
    }
    let (arg_ty, _) = infer_expr_type(arg, scope);
    let Some(arg_family) = family(&arg_ty) else {
        return;
    };
    let judge = |d: OperandDialect| aggregate_verdict(d, kind, arg_family);
    let (verdict, dialect) = resolve(&ctx.target, judge);
    if verdict == Verdict::Clean {
        return;
    }
    let call = format!("{name}({arg_ty})");
    let refused = verdict == Verdict::Refused;
    let expected = match kind {
        AggregateKind::Numeric => "a number",
        AggregateKind::Boolean => "a boolean",
        AggregateKind::StringAgg | AggregateKind::ListAgg => "text",
    };
    let message = match (dialect, refused) {
        (Some(d), true) => format!(
            "{call} has no overload on {}: argument `{arg}` is {arg_ty}, and {} does not cast \
             it to {expected} implicitly",
            d.name(),
            d.name()
        ),
        (Some(d), false) => format!(
            "{call}: {} implicitly casts argument `{arg}` ({arg_ty}) to {expected} at run time, \
             so the query fails on the first value that does not convert",
            d.name()
        ),
        (None, _) => format!(
            "{call}: argument `{arg}` is {arg_ty}. {}: {} have no such overload; {} cast it \
             to {expected} at run time and fail on the first value that does not convert",
            no_dialect_clause(&ctx.target),
            dialects_with(judge, Verdict::Refused),
            dialects_with(judge, Verdict::ValueDependent),
        ),
    };
    let suggestion = match kind {
        AggregateKind::Numeric | AggregateKind::Boolean => format!(
            "aggregate the intended column, or cast explicitly (e.g. `{name}(TRY_CAST({arg} AS \
             {}))`)",
            if kind == AggregateKind::Numeric {
                "DOUBLE"
            } else {
                "BOOLEAN"
            }
        ),
        AggregateKind::StringAgg | AggregateKind::ListAgg => {
            format!("cast the argument to text (e.g. `{name}(CAST({arg} AS STRING), ...)`)")
        }
    };
    ctx.emit(refused, W042, E042, at, message, suggestion);
}

#[cfg(test)]
mod tests {
    use super::*;
    use rocky_core::models::{Model, ModelConfig, StrategyConfig, TargetConfig};
    use std::collections::HashMap;
    use std::path::PathBuf;

    /// #3372: `email.upper()` can be `upper(email)` when any warehouse of the
    /// model may be DuckDB. The rule changes no lexer rule, so DuckDB and
    /// PostgreSQL still agree on one reading.
    #[test]
    fn dot_calls_are_on_when_a_target_may_be_duckdb() {
        use OperandDialect::{Databricks, DuckDb, Postgres, SqlServer};
        let read = |dialects: &[OperandDialect], unruled: &[&str]| {
            OperandTarget::Targets {
                dialects: dialects.to_vec(),
                unruled: unruled.iter().map(|a| (*a).to_string()).collect(),
            }
            .parse_dialect()
        };
        assert!(OperandTarget::Unconfigured.parse_dialect().dot_calls);
        assert!(read(&[DuckDb], &[]).dot_calls);
        assert!(read(&[Databricks, DuckDb], &[]).dot_calls);
        assert!(read(&[Databricks], &["my_adapter"]).dot_calls);
        assert!(!read(&[Databricks], &[]).dot_calls);
        assert!(!read(&[SqlServer], &["ClickHouse", "spark"]).dot_calls);
        let both = read(&[DuckDb, Postgres], &[]);
        assert!(both.dot_calls && both.nested_comments && both.escape_string_constants);
        assert!(
            !OperandTarget::Targets {
                dialects: vec![DuckDb, Postgres],
                unruled: Vec::new(),
            }
            .reads_sql_ambiguously("SELECT 1 /* a /* b */ c */")
        );
    }

    fn model(name: &str, sql: &str) -> Model {
        Model {
            drop_existing_kind: None,
            config: ModelConfig {
                name: name.to_string(),
                depends_on: vec![],
                strategy: StrategyConfig::default(),
                target: TargetConfig {
                    catalog: "warehouse".to_string(),
                    schema: "silver".to_string(),
                    table: name.to_string(),
                },
                sources: vec![],
                adapter: None,
                intent: None,
                freshness: None,
                tests: vec![],
                format: None,
                format_options: None,
                classification: Default::default(),
                tags: Default::default(),
                governance: Default::default(),
                retention: None,
                budget: None,
                skip: None,
                name_declared: String::new(),
                target_table_declared: String::new(),
            },
            sql: sql.to_string(),
            file_path: PathBuf::from(format!("models/{name}.sql")),
            contract_path: None,
        }
    }

    fn col(name: &str, ty: RockyType) -> TypedColumn {
        TypedColumn {
            name: name.to_string(),
            data_type: ty,
            nullable: true,
        }
    }

    fn sources() -> HashMap<String, Vec<TypedColumn>> {
        HashMap::from([
            (
                "raw.orders".to_string(),
                vec![
                    col("order_id", RockyType::Int64),
                    col("customer_id", RockyType::Int64),
                    col("amount", RockyType::Float64),
                    col("status", RockyType::String),
                    col("order_date", RockyType::Date),
                    col(
                        "price",
                        RockyType::Decimal {
                            precision: 10,
                            scale: 2,
                        },
                    ),
                    col("qty", RockyType::Int32),
                    col("is_paid", RockyType::Boolean),
                ],
            ),
            (
                "raw.customers".to_string(),
                vec![
                    col("customer_id", RockyType::Int64),
                    col("customer_name", RockyType::String),
                    col("email", RockyType::String),
                    col("signed_up_at", RockyType::Timestamp),
                ],
            ),
        ])
    }

    /// Compile the project the normal way, then run this pass.
    fn run(models: &[(&str, &str)], dialect: Option<OperandDialect>) -> Vec<Diagnostic> {
        let models: Vec<Model> = models.iter().map(|(n, s)| model(n, s)).collect();
        let config = crate::compile::CompilerConfig {
            source_schemas: sources(),
            ..Default::default()
        };
        let result = crate::compile::compile_preloaded_models(models, &config).expect("compile");
        check_operand_types(
            &result.project.models,
            &result.semantic_graph,
            &result.type_check.typed_models,
            &result.type_check.shadowed_sources,
            dialect,
        )
    }

    fn codes(diags: &[Diagnostic]) -> Vec<&str> {
        diags.iter().map(|d| &*d.code).collect()
    }

    const D2: &str =
        "SELECT customer_id, SUM(customer_name) AS s FROM raw.customers GROUP BY customer_id";
    const D5: &str = "SELECT o.order_id, c.customer_name FROM raw.orders o \
                      JOIN raw.customers c ON o.customer_id = c.customer_name";

    #[test]
    /// #2674: an unquoted `WITH` name hides a table of the same name in any
    /// case, in the query's scope, as on DuckDB 2.0 (a CTE defined before it
    /// still reads the table). `o` is the CTE's VARCHAR `status`, so DuckDB
    /// refuses `SUM(o.status)`; the table's BIGINT `status` would pass.
    fn a_with_name_in_another_case_hides_the_table_in_its_scope() {
        let reader = model(
            "reader",
            "WITH a AS (SELECT status AS s FROM orders), Orders AS (SELECT 'x' AS status) \
             SELECT SUM(o.status) AS t FROM a CROSS JOIN orders o",
        );
        let mut source_schemas = sources();
        source_schemas.insert("orders".to_string(), vec![col("status", RockyType::Int64)]);
        let config = crate::compile::CompilerConfig {
            source_schemas,
            ..Default::default()
        };
        let result =
            crate::compile::compile_preloaded_models(vec![reader], &config).expect("compile");
        let diags = check_operand_types(
            &result.project.models,
            &result.semantic_graph,
            &result.type_check.typed_models,
            &result.type_check.shadowed_sources,
            Some(OperandDialect::DuckDb),
        );
        assert_eq!(codes(&diags), vec!["E042"], "{diags:?}");
    }

    #[test]
    /// #2674: which relation a `WITH` name hides, case by case, as DuckDB
    /// binds it. The CTE's `status` is VARCHAR and the table's is BIGINT, so
    /// DuckDB refuses `SUM(status)` exactly when the read reaches the CTE.
    /// Rocky refuses (`E042`) in the same cases, quoted names included (#2696).
    fn a_with_name_hides_the_table_exactly_where_duckdb_says() {
        const CTE: &str = "SELECT 'x' AS status";
        let cases = [
            // In scope, unquoted, any case: the CTE.
            format!("WITH Orders AS ({CTE}) SELECT SUM(status) AS t FROM orders"),
            format!(
                "WITH a AS (SELECT status AS s FROM orders), Orders AS ({CTE}) \
                 SELECT SUM(o.status) AS t FROM a CROSS JOIN orders o"
            ),
            // Quoted on one side or both, any case: the CTE on DuckDB.
            format!("WITH \"Orders\" AS ({CTE}) SELECT SUM(status) AS t FROM orders"),
            format!("WITH Orders AS ({CTE}) SELECT SUM(status) AS t FROM \"orders\""),
            format!("WITH \"Orders\" AS ({CTE}) SELECT SUM(status) AS t FROM \"oRDERS\""),
            // A CTE defined before it reads the table.
            format!(
                "WITH a AS (SELECT SUM(status) AS t FROM orders), Orders AS ({CTE}) \
                 SELECT t FROM a"
            ),
            // Its own body reads the table.
            "WITH Orders AS (SELECT SUM(status) AS status FROM orders) \
             SELECT status FROM orders"
                .to_string(),
            // Outside the WITH, the table.
            format!(
                "SELECT (SELECT SUM(status) FROM orders) AS t, y.status \
                 FROM (WITH Orders AS ({CTE}) SELECT status FROM orders) AS y"
            ),
        ];
        let conn = duckdb::Connection::open_in_memory().unwrap();
        conn.execute_batch("CREATE TABLE orders AS SELECT 1::BIGINT AS status")
            .unwrap();
        let mut refused = 0;
        for sql in &cases {
            let duckdb_refuses = conn.prepare(sql).is_err();
            let mut source_schemas = sources();
            source_schemas.insert("orders".to_string(), vec![col("status", RockyType::Int64)]);
            let config = crate::compile::CompilerConfig {
                source_schemas,
                ..Default::default()
            };
            let result =
                crate::compile::compile_preloaded_models(vec![model("reader", sql)], &config)
                    .expect("compile");
            let diags = check_operand_types(
                &result.project.models,
                &result.semantic_graph,
                &result.type_check.typed_models,
                &result.type_check.shadowed_sources,
                Some(OperandDialect::DuckDb),
            );
            let rocky_refuses = codes(&diags).contains(&"E042");
            assert_eq!(rocky_refuses, duckdb_refuses, "{sql}: {diags:?}");
            refused += usize::from(duckdb_refuses);
        }
        // Both outcomes are exercised.
        assert_eq!(refused, 5);
    }

    /// The codes this pass gives `models` when every one of them runs on
    /// `target`, over a source table `table` with a STRING `status`.
    fn codes_on(models: Vec<Model>, table: &str, target: &OperandTarget) -> Vec<String> {
        let targets = TargetDialects::uniform(target.clone());
        let mut source_schemas = sources();
        source_schemas.insert(table.to_string(), vec![col("status", RockyType::String)]);
        let config = crate::compile::CompilerConfig {
            source_schemas,
            target_dialects: targets.clone(),
            ..Default::default()
        };
        let result = crate::compile::compile_preloaded_models(models, &config).expect("compile");
        let diags = check_operand_types_per_model(
            &result.project.models,
            &result.semantic_graph,
            &result.type_check.typed_models,
            &result.type_check.shadowed_sources,
            &|_| target.clone(),
            &targets,
        );
        diags.iter().map(|d| d.code.to_string()).collect()
    }

    /// #2696: model `Orders` has a STRING `status`, and the reader's CTE
    /// `"ORDERS"` hides it on DuckDB, which runs the `SUM`. Rocky used to take
    /// the model's type and refuse the reader.
    #[test]
    fn a_quoted_with_name_over_a_mixed_case_model_is_not_refused() {
        const READER: &str =
            "WITH \"ORDERS\" AS (SELECT 2.5 AS status) SELECT SUM(status) AS s FROM Orders";
        let conn = duckdb::Connection::open_in_memory().unwrap();
        conn.execute_batch("CREATE TABLE orders AS SELECT 'x' AS status")
            .unwrap();
        assert!(conn.prepare(READER).is_ok(), "DuckDB reads the CTE");
        for target in [
            OperandTarget::Unconfigured,
            Some(OperandDialect::DuckDb).into(),
            Some(OperandDialect::Snowflake).into(),
        ] {
            let mut orders = model("Orders", "SELECT CAST('x' AS VARCHAR) AS status");
            orders.config.target.table = "orders_v2".to_string();
            let codes = codes_on(vec![orders, model("reader", READER)], "orders", &target);
            assert!(codes.is_empty(), "{target:?}: {codes:?}");
        }
    }

    /// #2696: ClickHouse compares names as spelled, so `orders` is not the
    /// `WITH` name `Orders`, also when a model has that name. The read
    /// reaches the table `orders` (model `orders` writes `orders_v2`), whose
    /// `status` is STRING. Rocky has no cast table for ClickHouse, so `SUM`
    /// over it is a warning. Before, the read bindings called it the `WITH`
    /// name, and the read had no type.
    #[test]
    fn a_with_name_in_another_case_is_a_miss_on_clickhouse() {
        let clickhouse = OperandTarget::Targets {
            dialects: Vec::new(),
            unruled: vec!["clickhouse".to_string()],
        };
        let mut orders = model("orders", "SELECT CAST('x' AS VARCHAR) AS status");
        orders.config.target.table = "orders_v2".to_string();
        let reader = "WITH Orders AS (SELECT 1 AS status) SELECT SUM(status) AS s FROM orders";
        let models = || vec![orders.clone(), model("reader", reader)];
        let codes = codes_on(models(), "orders", &clickhouse);
        assert_eq!(codes, vec!["W042".to_string()]);
        // On DuckDB the read is the CTE, whose `status` is a number.
        let codes = codes_on(models(), "orders", &Some(OperandDialect::DuckDb).into());
        assert!(codes.is_empty(), "{codes:?}");
    }

    /// #2696: on Snowflake `"orders"` past `WITH orders` is the CTE or model
    /// `orders`, by a session setting. The model's `status` is STRING and
    /// the CTE's a number: neither type is claimed, so `SUM` is not refused.
    /// The read bindings list the read as the `WITH` name, so every walker
    /// that asks about it gets an answer.
    #[test]
    fn an_unsure_read_of_a_model_name_is_not_refused() {
        let orders = model("orders", "SELECT CAST('x' AS VARCHAR) AS status");
        let reader = "WITH orders AS (SELECT 1 AS status) \
                      SELECT SUM(status) AS s FROM \"orders\"";
        let models = || vec![orders.clone(), model("reader", reader)];
        let codes = codes_on(models(), "raw", &Some(OperandDialect::Snowflake).into());
        assert!(codes.is_empty(), "{codes:?}");
        // DuckDB: the CTE, also with no diagnostic.
        let codes = codes_on(models(), "raw", &Some(OperandDialect::DuckDb).into());
        assert!(codes.is_empty(), "{codes:?}");
    }

    /// #2696: the same read on three warehouses. The table's `status` is
    /// STRING and the CTE's is a number, so `SUM` is refused only where the
    /// read is the table. PostgreSQL reads the table. On Snowflake a setting
    /// decides, so nothing is refused.
    #[test]
    fn a_quoted_with_name_hides_the_table_as_the_target_says() {
        let refused = |dialect: OperandDialect| {
            let reader = "WITH \"Raw_Orders\" AS (SELECT 1 AS status) \
                          SELECT SUM(status) AS s FROM raw_orders";
            codes_on(
                vec![model("reader", reader)],
                "raw_orders",
                &Some(dialect).into(),
            )
            .contains(&"E042".to_string())
        };
        assert!(!refused(OperandDialect::DuckDb));
        assert!(!refused(OperandDialect::Snowflake));
        assert!(refused(OperandDialect::Postgres));
    }

    #[test]
    /// #2674: a reader that declares model `orders`, which writes
    /// `orders_v2`, still reads the table called `orders` when it runs, so
    /// its operands take that table's types. Before, the reader ran a layer
    /// after the model and took the model's `status INTEGER`.
    fn an_operand_read_of_a_shadowed_source_takes_the_sources_type() {
        let mut orders = model("orders", "SELECT CAST(1 AS INTEGER) AS status");
        orders.config.target.table = "orders_v2".to_string();
        let mut reader = model("reader", "SELECT SUM(status) AS s FROM orders");
        reader.config.depends_on = vec!["orders".to_string()];
        let mut source_schemas = sources();
        source_schemas.insert("orders".to_string(), vec![col("status", RockyType::String)]);
        let config = crate::compile::CompilerConfig {
            source_schemas,
            ..Default::default()
        };
        let result = crate::compile::compile_preloaded_models(vec![orders, reader], &config)
            .expect("compile");
        let diags = check_operand_types(
            &result.project.models,
            &result.semantic_graph,
            &result.type_check.typed_models,
            &result.type_check.shadowed_sources,
            Some(OperandDialect::DuckDb),
        );
        assert_eq!(codes(&diags), vec!["E042"], "{diags:?}");
    }

    #[test]
    fn d2_sum_over_varchar_is_refused_on_duckdb() {
        let diags = run(&[("bad_agg", D2)], Some(OperandDialect::DuckDb));
        assert_eq!(codes(&diags), vec!["E042"], "{diags:?}");
        assert!(diags[0].message.contains("SUM(STRING)"), "{diags:?}");
        assert!(diags[0].message.contains("customer_name"), "{diags:?}");
        let span = diags[0].span.as_ref().expect("span");
        assert_eq!((span.line, span.col), (1, 21), "points at the SUM call");
    }

    #[test]
    fn d2_per_dialect_verdicts() {
        for (dialect, code) in [
            (OperandDialect::BigQuery, "E042"),
            (OperandDialect::Trino, "E042"),
            (OperandDialect::SqlServer, "E042"),
            (OperandDialect::Snowflake, "W042"),
            (OperandDialect::Databricks, "W042"),
        ] {
            let diags = run(&[("bad_agg", D2)], Some(dialect));
            assert_eq!(codes(&diags), vec![code], "{dialect:?}: {diags:?}");
        }
        // Unknown dialect: the least severe verdict across dialects.
        let diags = run(&[("bad_agg", D2)], None);
        assert_eq!(codes(&diags), vec!["W042"], "{diags:?}");
        assert!(
            diags[0]
                .message
                .contains("DuckDB, BigQuery, Trino, SQL Server")
        );
    }

    #[test]
    fn d5_varchar_join_key_warns_on_duckdb_and_refuses_on_bigquery() {
        let diags = run(&[("bad_join", D5)], Some(OperandDialect::DuckDb));
        assert_eq!(codes(&diags), vec!["W043"], "{diags:?}");
        assert!(diags[0].message.contains("o.customer_id"), "{diags:?}");
        assert!(diags[0].message.contains("fails at run time"), "{diags:?}");
        assert!(diags[0].suggestion.as_deref().unwrap().contains("TRY_CAST"));

        let diags = run(&[("bad_join", D5)], Some(OperandDialect::BigQuery));
        assert_eq!(codes(&diags), vec!["E043"], "{diags:?}");
        let diags = run(&[("bad_join", D5)], Some(OperandDialect::Trino));
        assert_eq!(codes(&diags), vec!["E043"], "{diags:?}");
        // SQL Server converts the VARCHAR side per row (data type
        // precedence): value-dependent, like Snowflake and Databricks.
        for d in [
            OperandDialect::Snowflake,
            OperandDialect::Databricks,
            OperandDialect::SqlServer,
        ] {
            assert_eq!(codes(&run(&[("bad_join", D5)], Some(d))), vec!["W043"]);
        }
        assert_eq!(codes(&run(&[("bad_join", D5)], None)), vec!["W043"]);
    }

    #[test]
    fn comparisons_are_found_in_every_clause() {
        for sql in [
            "SELECT order_id FROM raw.orders o JOIN raw.customers c ON c.customer_name <> o.customer_id",
            "SELECT order_id FROM raw.orders WHERE customer_id = status",
            "SELECT status, COUNT(*) FROM raw.orders GROUP BY status HAVING MAX(order_id) > MAX(status)",
            "SELECT customer_id IN (status, 'x') AS f FROM raw.orders",
            "SELECT order_id BETWEEN status AND 10 AS f FROM raw.orders",
            "SELECT CASE customer_id WHEN status THEN 1 END AS f FROM raw.orders",
            "SELECT order_id FROM raw.orders WHERE order_id IN (SELECT customer_name FROM raw.customers WHERE customer_id = email)",
            "WITH x AS (SELECT * FROM raw.orders) SELECT order_id FROM x WHERE x.customer_id = x.status",
            "SELECT * FROM (SELECT order_id FROM raw.orders WHERE amount >= status) d",
        ] {
            let diags = run(&[("m", sql)], Some(OperandDialect::BigQuery));
            assert!(
                codes(&diags).contains(&"E043"),
                "missed comparison in `{sql}`: {diags:?}"
            );
        }
    }

    #[test]
    fn date_vs_text_column_follows_the_dialect() {
        let sql =
            "SELECT o.order_id FROM raw.orders o JOIN raw.customers c ON o.order_date = c.email";
        assert_eq!(
            codes(&run(&[("m", sql)], Some(OperandDialect::DuckDb))),
            vec!["W043"]
        );
        assert_eq!(
            codes(&run(&[("m", sql)], Some(OperandDialect::BigQuery))),
            vec!["E043"]
        );
    }

    #[test]
    fn date_vs_number_is_refused_where_no_comparison_exists() {
        for sql in [
            "SELECT order_id FROM raw.orders WHERE order_date > 5",
            "SELECT order_id FROM raw.orders WHERE 5 <= order_date",
            "SELECT order_id FROM raw.orders WHERE order_date = customer_id",
            "SELECT order_id FROM raw.orders WHERE order_date BETWEEN 1 AND 5",
            "SELECT c.customer_id FROM raw.customers c WHERE c.signed_up_at >= 20240101",
        ] {
            for (dialect, code) in [
                (Some(OperandDialect::DuckDb), "E043"),
                (Some(OperandDialect::Postgres), "E043"),
                (Some(OperandDialect::BigQuery), "E043"),
                (Some(OperandDialect::Trino), "E043"),
                (Some(OperandDialect::Snowflake), "W043"),
                (Some(OperandDialect::Databricks), "W043"),
                (Some(OperandDialect::SqlServer), "W043"),
                (Some(OperandDialect::Redshift), "W043"),
                (None, "W043"),
            ] {
                let diags = run(&[("m", sql)], dialect);
                assert!(
                    !diags.is_empty() && codes(&diags).iter().all(|c| *c == code),
                    "{dialect:?} `{sql}`: {diags:?}"
                );
            }
        }
        let diags = run(
            &[("m", "SELECT order_id FROM raw.orders WHERE order_date > 5")],
            Some(OperandDialect::DuckDb),
        );
        assert!(diags[0].message.contains("order_date"), "{diags:?}");
        assert!(diags[0].message.contains("DuckDB"), "{diags:?}");
        assert!(
            !diags[0].suggestion.as_deref().unwrap().contains("TRY_CAST"),
            "a number does not cast to a date: {diags:?}"
        );
    }

    #[test]
    fn text_vs_number_join_through_upstream_models_warns_on_duckdb() {
        // Types flow through two upstream models; the join compares text with
        // a number.
        let project = [
            (
                "stg_customers",
                "SELECT customer_id, email FROM raw.customers",
            ),
            (
                "customer_ltv",
                "SELECT customer_id, COUNT(*) AS order_count FROM raw.orders GROUP BY customer_id",
            ),
            (
                "dim_customers",
                "SELECT c.customer_id, COALESCE(l.order_count, 0) AS order_count \
                 FROM stg_customers AS c LEFT JOIN customer_ltv AS l ON c.email = l.customer_id",
            ),
        ];
        let diags = run(&project, Some(OperandDialect::DuckDb));
        assert_eq!(codes(&diags), vec!["W043"], "{diags:?}");
        assert_eq!(diags[0].model, "dim_customers");
        let fixed = [
            project[0],
            project[1],
            (
                "dim_customers",
                "SELECT c.customer_id FROM stg_customers AS c \
                 LEFT JOIN customer_ltv AS l ON c.customer_id = l.customer_id",
            ),
        ];
        assert!(run(&fixed, Some(OperandDialect::DuckDb)).is_empty());
    }

    #[test]
    fn date_arithmetic_and_date_literals_stay_clean() {
        for sql in [
            "SELECT order_id FROM raw.orders WHERE order_date >= CURRENT_DATE - 5",
            "SELECT order_id FROM raw.orders WHERE order_date - order_date > 5",
            "SELECT order_id FROM raw.orders WHERE order_date + 1 > order_date",
            "SELECT order_id FROM raw.orders WHERE order_date >= DATE '2024-01-01'",
            "SELECT order_id FROM raw.orders WHERE order_date >= '2024-01-01'",
            "SELECT order_id FROM raw.orders WHERE YEAR(order_date) = 2024",
            "SELECT order_id FROM raw.orders WHERE missing_col + 1 > order_date",
            "SELECT order_id FROM raw.orders WHERE order_date IS NOT NULL AND order_id >= '1'",
        ] {
            for dialect in OperandDialect::ALL.map(Some).into_iter().chain([None]) {
                let diags = run(&[("m", sql)], dialect);
                assert!(diags.is_empty(), "{dialect:?} `{sql}`: {diags:?}");
            }
        }
    }

    #[test]
    fn non_numeric_string_literal_against_a_number_warns() {
        let sql = "SELECT order_id FROM raw.orders WHERE customer_id = 'abc'";
        for d in OperandDialect::ALL {
            assert_eq!(codes(&run(&[("m", sql)], Some(d))), vec!["W043"], "{d:?}");
        }
    }

    #[test]
    fn valid_controls_stay_clean_on_every_dialect() {
        let controls: &[&[(&str, &str)]] = &[
            // V2: DuckDB coerces a numeric string literal.
            &[("v2", "SELECT 10::BIGINT = '10'::VARCHAR AS equal_value")],
            &[(
                "v2b",
                "SELECT order_id FROM raw.orders WHERE customer_id = '10' OR amount IN ('1.5', ' 2 ')",
            )],
            // C2
            &[
                (
                    "stg_orders",
                    "SELECT order_id, customer_id, amount FROM raw.orders",
                ),
                (
                    "fct_revenue",
                    "SELECT c.customer_name, SUM(o.amount) AS total FROM stg_orders o \
                     JOIN raw.customers c ON o.customer_id = c.customer_id GROUP BY c.customer_name",
                ),
            ],
            // V1: lateral alias stays Unknown.
            &[(
                "v1",
                "SELECT order_id AS id2, id2 + 1 AS next_id FROM raw.orders",
            )],
            // V3
            &[(
                "v3",
                "SELECT scoped.order_id FROM (SELECT order_id FROM raw.orders) AS scoped",
            )],
            // V4: unknown function result.
            &[(
                "v4",
                "SELECT sha256(customer_name) AS h FROM raw.customers WHERE sha256(customer_name) = customer_id",
            )],
            // Aggregate overload controls.
            &[(
                "aggs",
                "SELECT SUM(price) AS a, AVG(qty) AS b, MAX(status) AS c, MIN(order_date) AS d, \
                 COUNT(*) AS e, COUNT(DISTINCT status) AS f, SUM(DISTINCT amount) AS g, \
                 STDDEV(amount) AS h, BOOL_AND(is_paid) AS i, STRING_AGG(status, ',') AS j, \
                 ARRAY_AGG(status) AS k, SUM(1) AS l, SUM(amount) OVER (PARTITION BY status) AS m \
                 FROM raw.orders",
            )],
            // Temporal comparisons.
            &[(
                "dates",
                "SELECT o.order_id FROM raw.orders o JOIN raw.customers c \
                 ON o.order_date = c.signed_up_at WHERE o.order_date >= '2024-01-01' \
                 AND c.signed_up_at < '2024-01-01 00:00:00'",
            )],
            // Numeric widening and unknown columns.
            &[(
                "nums",
                "SELECT order_id FROM raw.orders WHERE qty = order_id AND price > amount \
                 AND missing_col = status AND is_paid = TRUE",
            )],
            // Ambiguous bare name resolves Unknown.
            &[(
                "ambiguous",
                "SELECT o.order_id FROM raw.orders o JOIN raw.customers c \
                 ON o.customer_id = c.customer_id WHERE customer_id = 'abc'",
            )],
            // Outer column inside a correlated subquery resolves Unknown.
            &[(
                "correlated",
                "SELECT order_id FROM raw.orders o WHERE EXISTS \
                 (SELECT 1 FROM raw.customers c WHERE c.customer_id = o.status)",
            )],
        ];
        for project in controls {
            for dialect in OperandDialect::ALL.map(Some).into_iter().chain([None]) {
                let diags = run(project, dialect);
                assert!(diags.is_empty(), "{dialect:?} {project:?}: {diags:?}");
            }
        }
    }

    fn run_target(models: &[(&str, &str)], target: &OperandTarget) -> Vec<Diagnostic> {
        let models: Vec<Model> = models.iter().map(|(n, s)| model(n, s)).collect();
        let config = crate::compile::CompilerConfig {
            source_schemas: sources(),
            ..Default::default()
        };
        let result = crate::compile::compile_preloaded_models(models, &config).expect("compile");
        check_operand_types_per_model(
            &result.project.models,
            &result.semantic_graph,
            &result.type_check.typed_models,
            &result.type_check.shadowed_sources,
            &|_| target.clone(),
            &TargetDialects::default(),
        )
    }

    const DATE_VS_TEXT: &str =
        "SELECT o.order_id FROM raw.orders o JOIN raw.customers c ON o.order_date = c.email";
    const STRING_AGG_NUM: &str = "SELECT STRING_AGG(order_id, ',') AS s FROM raw.orders";

    /// PostgreSQL has no implicit cast from `text` (verified on PostgreSQL
    /// 16): `sum(text)`, `bool_and(text)`, `string_agg(integer, …)`,
    /// `integer = text` and `date = text` all fail before reading a row.
    #[test]
    fn postgres_refuses_text_aggregates_and_text_comparisons() {
        let pg = Some(OperandDialect::Postgres);
        for (sql, code) in [
            (D2, "E042"),
            ("SELECT BOOL_AND(status) AS b FROM raw.orders", "E042"),
            ("SELECT AVG(status) AS b FROM raw.orders", "E042"),
            (STRING_AGG_NUM, "E042"),
            (D5, "E043"),
            (DATE_VS_TEXT, "E043"),
        ] {
            let diags = run(&[("m", sql)], pg);
            assert_eq!(codes(&diags), vec![code], "{sql}: {diags:?}");
            assert!(diags[0].message.contains("PostgreSQL"), "{diags:?}");
        }
        // Valid controls: a numeric literal, a numeric aggregate, text into
        // STRING_AGG.
        for sql in [
            "SELECT order_id FROM raw.orders WHERE customer_id = '10'",
            "SELECT SUM(amount) AS s, STRING_AGG(status, ',') AS t FROM raw.orders",
            "SELECT order_id FROM raw.orders WHERE order_date >= '2024-01-01'",
        ] {
            assert!(run(&[("m", sql)], pg).is_empty(), "{sql}");
        }
    }

    /// Redshift's numeric aggregates take numeric arguments only, but it
    /// converts a character string implicitly in a comparison, so a text
    /// column against a number or a date is value-dependent.
    #[test]
    fn redshift_refuses_text_aggregates_and_warns_on_text_comparisons() {
        let rs = Some(OperandDialect::Redshift);
        for (sql, code) in [
            (D2, "E042"),
            ("SELECT STDDEV(status) AS b FROM raw.orders", "E042"),
            (D5, "W043"),
            (DATE_VS_TEXT, "W043"),
        ] {
            let diags = run(&[("m", sql)], rs);
            assert_eq!(codes(&diags), vec![code], "{sql}: {diags:?}");
            assert!(diags[0].message.contains("Redshift"), "{diags:?}");
        }
        assert!(run(&[("m", STRING_AGG_NUM)], rs).is_empty());
        assert!(run(&[("m", "SELECT SUM(amount) AS s FROM raw.orders")], rs).is_empty());
    }

    /// A model that runs on several warehouses is judged against the
    /// strictest one: DuckDB refuses `SUM(VARCHAR)` even though Snowflake
    /// only warns.
    #[test]
    fn several_targets_take_the_most_severe_verdict() {
        let target = OperandTarget::Targets {
            dialects: vec![OperandDialect::Snowflake, OperandDialect::DuckDb],
            unruled: Vec::new(),
        };
        let diags = run_target(&[("m", D2)], &target);
        assert_eq!(codes(&diags), vec!["E042"], "{diags:?}");
        assert!(diags[0].message.contains("DuckDB"), "{diags:?}");
    }

    /// A ClickHouse target has no table yet. The verdict stays the
    /// unconfigured one, and the message says so instead of claiming no
    /// dialect is configured.
    #[test]
    fn unruled_target_says_it_has_no_rules() {
        let target = OperandTarget::Targets {
            dialects: Vec::new(),
            unruled: vec!["clickhouse".to_string()],
        };
        let diags = run_target(&[("m", D2)], &target);
        assert_eq!(codes(&diags), vec!["W042"], "{diags:?}");
        assert!(
            diags[0]
                .message
                .contains("no operand rules for the target warehouse (clickhouse)"),
            "{diags:?}"
        );
        assert!(!diags[0].message.contains("no target dialect configured"));
    }

    #[test]
    fn string_agg_over_numbers_is_refused_only_where_documented() {
        let sql = "SELECT STRING_AGG(order_id, ',') AS s FROM raw.orders";
        assert_eq!(
            codes(&run(&[("m", sql)], Some(OperandDialect::BigQuery))),
            vec!["E042"]
        );
        assert!(run(&[("m", sql)], Some(OperandDialect::DuckDb)).is_empty());
        assert!(run(&[("m", sql)], None).is_empty());
        let sql = "SELECT LISTAGG(order_id, ',') AS s FROM raw.orders";
        assert_eq!(
            codes(&run(&[("m", sql)], Some(OperandDialect::Trino))),
            vec!["E042"]
        );
        assert!(run(&[("m", sql)], Some(OperandDialect::Snowflake)).is_empty());
    }

    #[test]
    fn boolean_and_stddev_aggregates_over_text() {
        for sql in [
            "SELECT BOOL_AND(status) AS b FROM raw.orders",
            "SELECT STDDEV(status) AS b FROM raw.orders",
            "SELECT AVG(status) AS b FROM raw.orders",
        ] {
            assert_eq!(
                codes(&run(&[("m", sql)], Some(OperandDialect::DuckDb))),
                vec!["E042"],
                "{sql}"
            );
            assert_eq!(
                codes(&run(&[("m", sql)], Some(OperandDialect::Snowflake))),
                vec!["W042"],
                "{sql}"
            );
        }
    }

    /// `a.k = b.k` with mismatched types across two upstream models is the
    /// existing join-key check's (E001/W001); this pass must not re-report it.
    #[test]
    fn same_named_join_key_is_left_to_the_join_key_check() {
        let models = [
            (
                "a",
                "SELECT CAST(customer_id AS STRING) AS k FROM raw.orders",
            ),
            ("b", "SELECT customer_id AS k FROM raw.customers"),
            ("j", "SELECT a.k FROM a JOIN b ON a.k = b.k"),
        ];
        let diags = run(&models, Some(OperandDialect::BigQuery));
        assert!(diags.is_empty(), "{diags:?}");
        let compiled = crate::compile::compile_preloaded_models(
            models.iter().map(|(n, s)| model(n, s)).collect(),
            &crate::compile::CompilerConfig {
                source_schemas: sources(),
                ..Default::default()
            },
        )
        .expect("compile");
        assert!(
            compiled
                .diagnostics
                .iter()
                .any(|d| matches!(&*d.code, "E001" | "W001") && d.model == "j"),
            "the join-key check must own this predicate: {:?}",
            compiled.diagnostics
        );
        // A differently named pair over the same models is still ours.
        let models = [
            (
                "a",
                "SELECT CAST(customer_id AS STRING) AS k FROM raw.orders",
            ),
            ("b", "SELECT customer_id AS id FROM raw.customers"),
            ("j", "SELECT a.k FROM a JOIN b ON a.k = b.id"),
        ];
        assert_eq!(
            codes(&run(&models, Some(OperandDialect::BigQuery))),
            vec!["E043"]
        );
    }

    #[test]
    fn adapter_type_maps_to_dialect() {
        assert_eq!(
            OperandDialect::from_adapter_type("DuckDB"),
            Some(OperandDialect::DuckDb)
        );
        assert_eq!(
            OperandDialect::from_adapter_type("trino"),
            Some(OperandDialect::Trino)
        );
        assert_eq!(OperandDialect::from_adapter_type("fivetran"), None);
    }
}
