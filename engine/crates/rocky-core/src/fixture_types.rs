//! Typed unit-test fixtures (ADR-LOCAL-EQUIVALENCE §3, Phase 0).
//!
//! A `[[test.given]]` block may declare the column types the upstream has on
//! the target warehouse, in that warehouse's type names:
//!
//! ```toml
//! [[test.given]]
//! ref = "orders"
//! types = { amount = "NUMBER(10,2)", placed_on = "DATE" }
//! rows = [ { amount = "12.50", placed_on = "2026-01-31" } ]
//! ```
//!
//! The fixture table is then built with the matching DuckDB types, and every
//! value must round-trip exactly. A plain `CAST` is not enough: DuckDB reads
//! `CAST(1.5 AS INTEGER)` as `2`, which would turn a wrong test into a pass.
//!
//! The tables here are an allowlist. A type name that is not listed is
//! refused: the list holds only types that DuckDB can hold with every value
//! round-tripping. It is not the full per-adapter write table of ADR-TYPES §5.

use std::collections::BTreeSet;

use chrono::{NaiveDate, NaiveDateTime};
use serde_json::Value as JsonValue;

use crate::traits::{SqlDialect, quote_if_plain};
use crate::unit_test::{TestFixture, fixture_to_sql, json_to_sql_literal};

/// A target warehouse that has a fixture type table.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FixtureDialect {
    Databricks,
    Snowflake,
    BigQuery,
}

/// The DuckDB type a fixture or `expect` column is built with.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LocalType {
    TinyInt,
    SmallInt,
    Integer,
    BigInt,
    HugeInt,
    Decimal { precision: u8, scale: u8 },
    Boolean,
    String,
    Date,
    Timestamp,
}

impl LocalType {
    /// The DuckDB type name.
    pub fn duckdb_sql(self) -> String {
        match self {
            Self::TinyInt => "TINYINT".into(),
            Self::SmallInt => "SMALLINT".into(),
            Self::Integer => "INTEGER".into(),
            Self::BigInt => "BIGINT".into(),
            Self::HugeInt => "HUGEINT".into(),
            Self::Decimal { precision, scale } => format!("DECIMAL({precision},{scale})"),
            Self::Boolean => "BOOLEAN".into(),
            Self::String => "VARCHAR".into(),
            Self::Date => "DATE".into(),
            Self::Timestamp => "TIMESTAMP".into(),
        }
    }

    /// The type of a DuckDB result column, as `DESCRIBE` names it. `None`
    /// for a type Phase 0 does not check (floating point, time zone aware
    /// timestamps, nested types).
    pub fn from_duckdb(name: &str) -> Option<Self> {
        let (base, args) = split_type(name)?;
        Some(match (base.as_str(), args.as_slice()) {
            ("TINYINT", []) => Self::TinyInt,
            ("SMALLINT", []) => Self::SmallInt,
            ("INTEGER", []) => Self::Integer,
            ("BIGINT", []) => Self::BigInt,
            ("HUGEINT", []) => Self::HugeInt,
            ("DECIMAL", &[p, s]) => decimal(p, s)?,
            ("BOOLEAN", []) => Self::Boolean,
            ("VARCHAR", []) => Self::String,
            ("DATE", []) => Self::Date,
            ("TIMESTAMP", []) => Self::Timestamp,
            _ => return None,
        })
    }

    /// The SQL literal that holds `value` in this type, or why the value does
    /// not round-trip. JSON `null` is SQL `NULL`.
    pub fn literal(self, value: &JsonValue, dialect: &dyn SqlDialect) -> Result<String, String> {
        let inner = match (self, value) {
            (_, JsonValue::Null) => "NULL".to_string(),
            (Self::TinyInt, v) => integer(v, i8::MIN.into(), i8::MAX.into())?,
            (Self::SmallInt, v) => integer(v, i16::MIN.into(), i16::MAX.into())?,
            (Self::Integer, v) => integer(v, i32::MIN.into(), i32::MAX.into())?,
            (Self::BigInt, v) => integer(v, i64::MIN.into(), i64::MAX.into())?,
            (Self::HugeInt, v) => integer(v, i128::MIN, i128::MAX)?,
            (Self::Decimal { precision, scale }, v) => {
                format!("'{}'", decimal_text(v, precision, scale)?)
            }
            (Self::Boolean, JsonValue::Bool(b)) => b.to_string(),
            (Self::String, JsonValue::String(s)) => crate::sql_gen::string_literal(dialect, s),
            (Self::Date, JsonValue::String(s)) if is_date(s) => format!("'{s}'"),
            (Self::Timestamp, JsonValue::String(s)) if is_timestamp(s) => format!("'{s}'"),
            (Self::Date, _) => {
                return Err(format!(
                    "{value} is not a date: write it as a quoted 'YYYY-MM-DD' string"
                ));
            }
            (Self::Timestamp, _) => {
                return Err(format!(
                    "{value} is not a timestamp without time zone: write it as a quoted \
                     'YYYY-MM-DD HH:MM:SS[.ffffff]' string"
                ));
            }
            (Self::Boolean, _) => return Err(format!("{value} is not a boolean")),
            (Self::String, _) => return Err(format!("{value} is not a string")),
        };
        Ok(format!("CAST({inner} AS {})", self.duckdb_sql()))
    }
}

/// Read a type name declared on a fixture, in `dialect`'s own names.
pub fn parse_declared_type(dialect: FixtureDialect, declared: &str) -> Result<LocalType, String> {
    let name = match dialect {
        FixtureDialect::Databricks => "Databricks",
        FixtureDialect::Snowflake => "Snowflake",
        FixtureDialect::BigQuery => "BigQuery",
    };
    split_type(declared)
        .and_then(|(base, args)| match dialect {
            FixtureDialect::Databricks => databricks_type(&base, &args),
            FixtureDialect::Snowflake => snowflake_type(&base, &args),
            FixtureDialect::BigQuery => bigquery_type(&base, &args),
        })
        .ok_or_else(|| {
            format!(
                "type '{declared}' is not supported for typed fixtures on {name}. Supported: {}",
                supported(dialect)
            )
        })
}

fn supported(dialect: FixtureDialect) -> &'static str {
    match dialect {
        FixtureDialect::Databricks => {
            "TINYINT, SMALLINT, INT, BIGINT, DECIMAL(p[,s]), BOOLEAN, STRING, DATE, TIMESTAMP_NTZ"
        }
        FixtureDialect::Snowflake => {
            "NUMBER(p[,s]), INTEGER and its aliases, BOOLEAN, VARCHAR, STRING, TEXT, DATE, \
             TIMESTAMP_NTZ, DATETIME"
        }
        FixtureDialect::BigQuery => {
            "INT64 and its aliases, NUMERIC[(p[,s])], BOOL, STRING, DATE, DATETIME"
        }
    }
}

fn databricks_type(base: &str, args: &[u32]) -> Option<LocalType> {
    Some(match (base, args) {
        ("TINYINT" | "BYTE", []) => LocalType::TinyInt,
        ("SMALLINT" | "SHORT", []) => LocalType::SmallInt,
        ("INT" | "INTEGER", []) => LocalType::Integer,
        ("BIGINT" | "LONG", []) => LocalType::BigInt,
        // A bare DECIMAL is refused: its digits are not written down.
        ("DECIMAL" | "DEC" | "NUMERIC", &[p]) => decimal(p, 0)?,
        ("DECIMAL" | "DEC" | "NUMERIC", &[p, s]) => decimal(p, s)?,
        ("BOOLEAN", []) => LocalType::Boolean,
        ("STRING", []) => LocalType::String,
        ("DATE", []) => LocalType::Date,
        // Bare TIMESTAMP is time zone aware on Databricks.
        ("TIMESTAMP_NTZ", []) => LocalType::Timestamp,
        _ => return None,
    })
}

fn snowflake_type(base: &str, args: &[u32]) -> Option<LocalType> {
    Some(match (base, args) {
        // Every Snowflake integer name is NUMBER(38,0).
        ("INT" | "INTEGER" | "BIGINT" | "SMALLINT" | "TINYINT" | "BYTEINT", []) => {
            LocalType::Decimal {
                precision: 38,
                scale: 0,
            }
        }
        ("NUMBER" | "DECIMAL" | "NUMERIC", &[p]) => decimal(p, 0)?,
        ("NUMBER" | "DECIMAL" | "NUMERIC", &[p, s]) => decimal(p, s)?,
        ("BOOLEAN", []) => LocalType::Boolean,
        ("VARCHAR" | "STRING" | "TEXT", []) => LocalType::String,
        ("DATE", []) => LocalType::Date,
        // Bare TIMESTAMP follows a session setting, so it is refused.
        ("TIMESTAMP_NTZ" | "DATETIME", []) => LocalType::Timestamp,
        _ => return None,
    })
}

fn bigquery_type(base: &str, args: &[u32]) -> Option<LocalType> {
    // NUMERIC holds 29 integer digits and 9 decimals.
    let numeric = |p: u32, s: u32| {
        (s <= 9 && p.checked_sub(s).is_some_and(|int| int <= 29))
            .then(|| decimal(p, s))
            .flatten()
    };
    Some(match (base, args) {
        ("INT64" | "INT" | "INTEGER" | "BIGINT" | "SMALLINT" | "TINYINT" | "BYTEINT", []) => {
            LocalType::BigInt
        }
        ("NUMERIC" | "DECIMAL", []) => LocalType::Decimal {
            precision: 38,
            scale: 9,
        },
        ("NUMERIC" | "DECIMAL", &[p]) => numeric(p, 0)?,
        ("NUMERIC" | "DECIMAL", &[p, s]) => numeric(p, s)?,
        ("BOOL" | "BOOLEAN", []) => LocalType::Boolean,
        ("STRING", []) => LocalType::String,
        ("DATE", []) => LocalType::Date,
        // TIMESTAMP is a point in time (time zone aware); DATETIME is not.
        ("DATETIME", []) => LocalType::Timestamp,
        _ => return None,
    })
}

fn decimal(precision: u32, scale: u32) -> Option<LocalType> {
    if precision == 0 || precision > 38 || scale > precision {
        return None;
    }
    Some(LocalType::Decimal {
        precision: u8::try_from(precision).ok()?,
        scale: u8::try_from(scale).ok()?,
    })
}

/// Split `NAME` or `NAME(a[,b])` into an upper-case name and its numbers.
/// Anything else is `None`.
fn split_type(text: &str) -> Option<(String, Vec<u32>)> {
    let text = text.trim();
    let (base, args) = match text.split_once('(') {
        None => (text, Vec::new()),
        Some((base, rest)) => {
            let args = rest
                .strip_suffix(')')?
                .split(',')
                .map(|a| a.trim().parse::<u32>().ok())
                .collect::<Option<Vec<_>>>()?;
            (base.trim_end(), args)
        }
    };
    let word = !base.is_empty() && base.chars().all(|c| c.is_ascii_alphanumeric() || c == '_');
    word.then(|| (base.to_ascii_uppercase(), args))
}

fn integer(value: &JsonValue, min: i128, max: i128) -> Result<String, String> {
    let number = match value {
        JsonValue::Number(n) => n,
        _ => return Err(format!("{value} is not a number")),
    };
    // A float is accepted when it holds a whole number exactly.
    const EXACT: f64 = 9_007_199_254_740_992.0;
    let n: i128 = if let Some(i) = number.as_i64() {
        i.into()
    } else if let Some(u) = number.as_u64() {
        u.into()
    } else {
        match number.as_f64() {
            Some(f) if f.fract() == 0.0 && f.abs() < EXACT => f as i128,
            _ => return Err(format!("{value} does not round-trip through an integer")),
        }
    };
    if n < min || n > max {
        return Err(format!("{value} is out of range for the integer type"));
    }
    Ok(n.to_string())
}

/// The canonical text of `value` as `DECIMAL(precision, scale)`.
fn decimal_text(value: &JsonValue, precision: u8, scale: u8) -> Result<String, String> {
    let refuse = || format!("{value} does not round-trip through DECIMAL({precision},{scale})");
    let (text, from_float) = match value {
        JsonValue::String(s) if !s.contains(['e', 'E']) => (s.clone(), false),
        JsonValue::Number(n) => (n.to_string(), n.is_f64()),
        _ => return Err(refuse()),
    };
    let (negative, mut int, mut frac) = decimal_digits(&text).ok_or_else(refuse)?;
    // A TOML float arrives as 64 bits: past 15 significant digits it may not
    // be the number the author wrote.
    if from_float && format!("{int}{frac}").trim_matches('0').len() > 15 {
        return Err(format!(
            "{value} has too many digits for a TOML float: write it as a quoted string"
        ));
    }
    int = int.trim_start_matches('0').to_string();
    frac = frac.trim_end_matches('0').to_string();
    if int.len() > usize::from(precision - scale) || frac.len() > usize::from(scale) {
        return Err(refuse());
    }
    let sign = if negative && !(int.is_empty() && frac.is_empty()) {
        "-"
    } else {
        ""
    };
    let int = if int.is_empty() { "0" } else { &int };
    Ok(if frac.is_empty() {
        format!("{sign}{int}")
    } else {
        format!("{sign}{int}.{frac}")
    })
}

/// Read `[+-]digits[.digits][e[+-]n]` into sign, integer and fraction digits.
fn decimal_digits(text: &str) -> Option<(bool, String, String)> {
    let (negative, body) = match text.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, text.strip_prefix('+').unwrap_or(text)),
    };
    let (mantissa, exponent) = match body.split_once(['e', 'E']) {
        Some((m, e)) => (m, e.parse::<i32>().ok().filter(|e| e.abs() <= 400)?),
        None => (body, 0),
    };
    let (int, frac) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    if (int.is_empty() && frac.is_empty())
        || !int.chars().chain(frac.chars()).all(|c| c.is_ascii_digit())
    {
        return None;
    }
    let digits = format!("{int}{frac}");
    let point = i32::try_from(int.len()).ok()? + exponent;
    let (int, frac) = match usize::try_from(point) {
        Err(_) => (
            String::new(),
            "0".repeat(point.unsigned_abs() as usize) + &digits,
        ),
        Ok(p) if p >= digits.len() => (
            digits.clone() + &"0".repeat(p - digits.len()),
            String::new(),
        ),
        Ok(p) => (digits[..p].to_string(), digits[p..].to_string()),
    };
    Some((negative, int, frac))
}

/// `true` when `s` has exactly the shape `pattern`, where `0` stands for any
/// ASCII digit.
fn has_shape(s: &str, pattern: &str) -> bool {
    s.len() == pattern.len()
        && s.bytes().zip(pattern.bytes()).all(|(c, p)| {
            if p == b'0' {
                c.is_ascii_digit()
            } else {
                c == p
            }
        })
}

fn is_date(s: &str) -> bool {
    has_shape(s, "0000-00-00")
        && !s.starts_with("0000")
        && NaiveDate::parse_from_str(s, "%Y-%m-%d").is_ok()
}

fn is_timestamp(s: &str) -> bool {
    let (whole, fraction) = match s.split_once('.') {
        Some((whole, fraction)) => (whole, Some(fraction)),
        None => (s, None),
    };
    // DuckDB and the warehouses without nanoseconds keep six digits.
    let fraction_ok = fraction
        .is_none_or(|f| (1..=6).contains(&f.len()) && f.chars().all(|c| c.is_ascii_digit()));
    fraction_ok
        && has_shape(whole, "0000-00-00 00:00:00")
        && !whole.starts_with("0000")
        && NaiveDateTime::parse_from_str(whole, "%Y-%m-%d %H:%M:%S")
            // chrono reads second 60 as a leap second; DuckDB does not.
            .is_ok_and(|_| !whole.ends_with(":60"))
}

/// [`fixture_to_sql`] for a fixture that declares `types`: the declared
/// columns are built with those types and every value must round-trip. A
/// column with no declared type keeps its inferred literal. An empty fixture
/// creates an empty table whose columns are the declared ones.
///
/// A fixture without `types` renders exactly as [`fixture_to_sql`] does.
pub fn typed_fixture_to_sql(
    fixture: &TestFixture,
    dialect: &dyn SqlDialect,
    target: FixtureDialect,
) -> Result<Option<String>, String> {
    if fixture.types.is_empty() {
        return Ok(fixture_to_sql(fixture, dialect));
    }

    let mut types = std::collections::BTreeMap::new();
    for (column, declared) in &fixture.types {
        rocky_sql::validation::validate_identifier(column)
            .map_err(|_| format!("invalid column name in types: '{column}'"))?;
        types.insert(column.as_str(), parse_declared_type(target, declared)?);
    }

    let mut rows = Vec::with_capacity(fixture.rows.len());
    let mut columns: BTreeSet<&str> = BTreeSet::new();
    for row in &fixture.rows {
        let row = row
            .as_object()
            .ok_or("fixture rows must be tables (key = value)")?;
        columns.extend(row.keys().map(String::as_str));
        rows.push(row);
    }

    let has_cells = !columns.is_empty();
    if has_cells {
        if let Some(missing) = types.keys().find(|c| !columns.contains(*c)) {
            return Err(format!(
                "types declares column '{missing}', which no row has"
            ));
        }
    } else {
        columns.extend(types.keys());
    }

    let ref_name = &fixture.model_ref;
    if rows.is_empty() || !has_cells {
        // `rows = [{}]` still means "rows with no values": refuse rather
        // than guess how many NULL rows the author wanted.
        if !rows.is_empty() {
            return Err("a typed fixture row must set at least one column".into());
        }
        let defs: Vec<String> = types
            .iter()
            .map(|(c, t)| format!("{} {}", quote_if_plain(dialect, c), t.duckdb_sql()))
            .collect();
        return Ok(Some(format!(
            "CREATE OR REPLACE TABLE {ref_name} ({})",
            defs.join(", ")
        )));
    }

    let mut selects = Vec::with_capacity(rows.len());
    for (i, row) in rows.iter().enumerate() {
        let mut exprs = Vec::with_capacity(columns.len());
        for column in &columns {
            let value = row.get(*column).unwrap_or(&JsonValue::Null);
            let literal = match types.get(column) {
                Some(ty) => ty
                    .literal(value, dialect)
                    .map_err(|e| format!("row {i}, column '{column}': {e}"))?,
                None => json_to_sql_literal(value, dialect),
            };
            exprs.push(format!("{literal} AS {}", quote_if_plain(dialect, column)));
        }
        selects.push(format!("SELECT {}", exprs.join(", ")));
    }

    Ok(Some(format!(
        "CREATE OR REPLACE TABLE {ref_name} AS\n{}",
        selects.join("\nUNION ALL\n")
    )))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::traits::LiteralEscape;
    use crate::traits::test_dialects::StubDialect;
    use serde_json::json;

    #[allow(clippy::needless_pass_by_value)] // keeps the test tables short
    fn lit(ty: LocalType, value: JsonValue) -> Result<String, String> {
        ty.literal(&value, &StubDialect(LiteralEscape::Standard))
    }

    fn fixture(rows: Vec<JsonValue>, types: &[(&str, &str)]) -> TestFixture {
        TestFixture {
            model_ref: "t".into(),
            rows,
            types: types
                .iter()
                .map(|(c, t)| ((*c).to_string(), (*t).to_string()))
                .collect(),
        }
    }

    fn build(f: &TestFixture) -> Result<Option<String>, String> {
        typed_fixture_to_sql(
            f,
            &StubDialect(LiteralEscape::Standard),
            FixtureDialect::Snowflake,
        )
    }

    /// One row per (dialect, type name): the DuckDB type, or refused.
    #[test]
    fn declared_types_are_an_allowlist_per_dialect() {
        use FixtureDialect::{BigQuery, Databricks, Snowflake};
        let ok = [
            (Databricks, "int", "INTEGER"),
            (Databricks, "BIGINT", "BIGINT"),
            (Databricks, "DECIMAL(10, 2)", "DECIMAL(10,2)"),
            (Databricks, "TIMESTAMP_NTZ", "TIMESTAMP"),
            (Snowflake, "INT", "DECIMAL(38,0)"),
            (Snowflake, "NUMBER(10,2)", "DECIMAL(10,2)"),
            (Snowflake, "VARCHAR", "VARCHAR"),
            (Snowflake, "DATETIME", "TIMESTAMP"),
            (BigQuery, "INT64", "BIGINT"),
            (BigQuery, "NUMERIC", "DECIMAL(38,9)"),
            (BigQuery, "DATETIME", "TIMESTAMP"),
        ];
        for (dialect, declared, expected) in ok {
            let got = parse_declared_type(dialect, declared).map(LocalType::duckdb_sql);
            assert_eq!(got.as_deref(), Ok(expected), "{dialect:?} {declared}");
        }
        for dialect in [Databricks, Snowflake, BigQuery] {
            for refused in [
                "FLOAT",
                "FLOAT64",
                "DOUBLE",
                "TIMESTAMP",
                "TIMESTAMP_TZ",
                "CHAR(3)",
                "VARCHAR(10)",
                "STRING(10)",
                "BIGNUMERIC",
                "DECIMAL(39,0)",
                "DECIMAL(5,6)",
                "ARRAY<INT>",
                "whatever",
                "",
            ] {
                assert!(
                    parse_declared_type(dialect, refused).is_err(),
                    "{dialect:?} {refused}"
                );
            }
        }
        // Bare decimals are refused where the digits are not pinned.
        assert!(parse_declared_type(Databricks, "DECIMAL").is_err());
        assert!(parse_declared_type(Snowflake, "NUMBER").is_err());
        assert!(parse_declared_type(BigQuery, "NUMERIC(38,10)").is_err());
        assert!(parse_declared_type(BigQuery, "NUMERIC(38,0)").is_err());
    }

    #[test]
    fn a_value_that_a_cast_would_change_is_refused() {
        let dec = LocalType::Decimal {
            precision: 5,
            scale: 2,
        };
        for (ty, value) in [
            (LocalType::Integer, json!(1.5)),
            (LocalType::Integer, json!("1")),
            (LocalType::TinyInt, json!(200)),
            (dec, json!(1.005)),
            (dec, json!("1000")),
            (dec, json!("1e2")),
            (dec, json!(true)),
            (LocalType::Boolean, json!(1)),
            (LocalType::String, json!(1)),
            (LocalType::Date, json!("2026-02-30")),
            (LocalType::Date, json!("2026-2-3")),
            // What a bare TOML date deserializes into.
            (
                LocalType::Date,
                json!({"$__toml_private_datetime": "2026-01-01"}),
            ),
            (LocalType::Timestamp, json!("2026-01-01 00:00:00Z")),
            (LocalType::Timestamp, json!("2026-01-01 00:00:60")),
            (LocalType::Timestamp, json!("2026-01-01 00:00:00.1234567")),
        ] {
            assert!(lit(ty, value.clone()).is_err(), "{ty:?} {value}");
        }
    }

    #[test]
    fn values_that_round_trip_are_cast_to_the_type() {
        let dec = LocalType::Decimal {
            precision: 5,
            scale: 2,
        };
        assert_eq!(
            lit(LocalType::Integer, json!(2.0)).unwrap(),
            "CAST(2 AS INTEGER)"
        );
        assert_eq!(lit(dec, json!(1.5)).unwrap(), "CAST('1.5' AS DECIMAL(5,2))");
        assert_eq!(
            lit(dec, json!("-001.50")).unwrap(),
            "CAST('-1.5' AS DECIMAL(5,2))"
        );
        assert_eq!(lit(dec, json!(-0.0)).unwrap(), "CAST('0' AS DECIMAL(5,2))");
        assert_eq!(
            lit(dec, JsonValue::Null).unwrap(),
            "CAST(NULL AS DECIMAL(5,2))"
        );
        let wide = LocalType::Decimal {
            precision: 38,
            scale: 18,
        };
        assert_eq!(
            lit(wide, json!(1e-7)).unwrap(),
            "CAST('0.0000001' AS DECIMAL(38,18))"
        );
        assert!(lit(wide, json!(0.123_456_789_012_345_67)).is_err());
        assert!(lit(wide, json!("0.123456789012345678")).is_ok());
        assert!(lit(LocalType::Timestamp, json!("2026-01-01 23:59:59.123456")).is_ok());
    }

    #[test]
    fn an_empty_typed_fixture_creates_an_empty_table() {
        let f = fixture(Vec::new(), &[("id", "INT"), ("name", "STRING")]);
        assert_eq!(
            build(&f).unwrap().unwrap(),
            "CREATE OR REPLACE TABLE t (\"id\" DECIMAL(38,0), \"name\" VARCHAR)"
        );
    }

    #[test]
    fn a_types_key_no_row_has_is_refused() {
        for key in ["amont", "Amount"] {
            let f = fixture(vec![json!({"amount": 1})], &[(key, "INT")]);
            assert!(build(&f).unwrap_err().contains("no row has"), "{key}");
        }
    }

    #[test]
    fn undeclared_columns_keep_their_inferred_literal() {
        let f = fixture(vec![json!({"a": 1, "b": 2})], &[("a", "INT")]);
        assert_eq!(
            build(&f).unwrap().unwrap(),
            "CREATE OR REPLACE TABLE t AS\nSELECT CAST('1' AS DECIMAL(38,0)) AS \"a\", 2 AS \"b\""
        );
    }

    #[test]
    fn a_fixture_without_types_renders_as_before() {
        let f = fixture(vec![json!({"a": 1.5, "b": "x"})], &[]);
        let plain = fixture_to_sql(&f, &StubDialect(LiteralEscape::Standard));
        assert_eq!(build(&f).unwrap(), plain);
    }
}
