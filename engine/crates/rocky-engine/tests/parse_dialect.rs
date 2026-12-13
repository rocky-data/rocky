//! #2693: a model's comments and strings are read as its warehouse reads them.
//!
//! The DuckDB cases also run on a live in-process DuckDB, and the compiled
//! column list must be the one DuckDB returns.

use std::path::Path;

use rocky_compiler::compile::{CompileResult, CompilerConfig, compile};
use rocky_compiler::operand_check::{OperandDialect, OperandTarget, TargetDialects};

/// Both queries of the issue.
const NESTED: &str = "select a /* /* */, b -- */\n from t union all select a from u";
const ESCAPE_CONSTANT: &str = "select e'\\'' as q, a from t -- '\nunion all select a, b from u";
const BACKSLASH: &str = r"select 'it\'s' as q, a from raw.t";

fn targets(dialects: &[OperandDialect]) -> TargetDialects {
    TargetDialects::uniform(OperandTarget::Targets {
        dialects: dialects.to_vec(),
        unruled: Vec::new(),
    })
}

fn write_model(dir: &Path, name: &str, sql: &str) {
    std::fs::write(dir.join(format!("{name}.sql")), sql).unwrap();
    std::fs::write(
        dir.join(format!("{name}.toml")),
        format!(
            "name = \"{name}\"\n[target]\ncatalog = \"c\"\nschema = \"s\"\ntable = \"{name}\"\n"
        ),
    )
    .unwrap();
}

/// Compile `sql` as model `m`, or the error text of a refusal.
fn compile_model(sql: &str, target_dialects: TargetDialects) -> Result<CompileResult, String> {
    let dir = tempfile::tempdir().unwrap();
    write_model(dir.path(), "m", sql);
    write_model(dir.path(), "t", "select 1 as a, 2 as b");
    write_model(dir.path(), "u", "select 1 as a, 2 as b");
    compile(&CompilerConfig {
        models_dir: dir.path().to_path_buf(),
        target_dialects,
        ..Default::default()
    })
    .map_err(|e| format!("{e:#}"))
}

fn columns(sql: &str, target_dialects: TargetDialects) -> Vec<String> {
    let result = compile_model(sql, target_dialects).unwrap_or_else(|e| panic!("{sql:?}: {e}"));
    result.type_check.typed_models["m"]
        .iter()
        .map(|c| c.name.clone())
        .collect()
}

#[cfg(feature = "duckdb")]
fn duckdb_columns(sql: &str) -> Vec<String> {
    let db = rocky_duckdb::DuckDbConnector::in_memory().unwrap();
    for table in ["t", "u"] {
        db.execute_sql(&format!("create table {table} as select 1 as a, 2 as b"))
            .unwrap();
    }
    db.execute_sql(sql).unwrap().columns
}

/// Mutation that must turn this red: give DuckDB no rule in
/// `OperandDialect::parse_dialect`.
#[cfg(feature = "duckdb")]
#[test]
fn the_compiled_columns_are_the_ones_duckdb_returns() {
    for (sql, expected) in [
        (NESTED, &["a"][..]),
        // The `'` in the line comment does not open a string.
        ("select e'\\'' as q, a from t -- '", &["q", "a"]),
        // DuckDB reads a plain `'a\'` as the two characters `a\`.
        (r"select 'a\' as p, b from t", &["p", "b"]),
    ] {
        assert_eq!(duckdb_columns(sql), expected, "DuckDB: {sql:?}");
        assert_eq!(
            columns(sql, targets(&[OperandDialect::DuckDb])),
            expected,
            "compiled: {sql:?}"
        );
    }
}

/// The second query of the issue: two columns in each branch on DuckDB.
#[cfg(feature = "duckdb")]
#[test]
fn an_escape_string_before_a_union_reads_as_duckdb_reads_it() {
    let sql = ESCAPE_CONSTANT;
    assert_eq!(duckdb_columns(sql), ["q", "a"]);
    let result = compile_model(sql, targets(&[OperandDialect::DuckDb])).unwrap();
    assert!(
        result
            .semantic_graph
            .models
            .get("m")
            .is_some_and(|m| m.columns.len() == 2),
        "both columns are seen"
    );
    let reads = &result
        .project
        .dag_nodes
        .iter()
        .find(|n| n.name == "m")
        .unwrap()
        .depends_on;
    assert!(reads.contains(&"u".to_string()), "reads `u`: {reads:?}");
}

/// Controls: the same text on a warehouse that does not nest comments, with no
/// target, and with two targets that disagree.
#[test]
fn a_nested_comment_is_flat_elsewhere() {
    let sql = "select a /* /* */, b -- */\n from t";
    for nests in [
        OperandDialect::DuckDb,
        OperandDialect::Databricks,
        OperandDialect::SqlServer,
        OperandDialect::Postgres,
    ] {
        assert_eq!(columns(sql, targets(&[nests])), ["a"], "{nests:?}");
    }
    for flat in [
        OperandDialect::Snowflake,
        OperandDialect::BigQuery,
        OperandDialect::Trino,
        OperandDialect::Redshift,
    ] {
        assert_eq!(columns(sql, targets(&[flat])), ["a", "b"], "{flat:?}");
    }
    assert_eq!(columns(sql, TargetDialects::default()), ["a", "b"]);
    let disagree = targets(&[OperandDialect::DuckDb, OperandDialect::Snowflake]);
    assert_eq!(columns(sql, disagree), ["a", "b"]);
    let agree = targets(&[OperandDialect::DuckDb, OperandDialect::Postgres]);
    assert_eq!(columns(sql, agree), ["a"]);
}

#[test]
fn an_escaped_quote_compiles_only_where_the_warehouse_escapes_it() {
    for escapes in [
        OperandDialect::Databricks,
        OperandDialect::Snowflake,
        OperandDialect::BigQuery,
        OperandDialect::Redshift,
    ] {
        assert_eq!(
            columns(BACKSLASH, targets(&[escapes])),
            ["q", "a"],
            "{escapes:?}"
        );
    }
    for plain in [
        targets(&[OperandDialect::DuckDb]),
        targets(&[OperandDialect::Trino]),
        targets(&[OperandDialect::SqlServer]),
        targets(&[OperandDialect::Postgres]),
        targets(&[OperandDialect::DuckDb, OperandDialect::Snowflake]),
        TargetDialects::default(),
    ] {
        assert!(
            compile_model(BACKSLASH, plain.clone()).is_err(),
            "{plain:?}"
        );
    }
}

/// #3009: a literal Rocky prints again keeps the value DuckDB gives it.
/// Mutation that must turn this red: clear
/// `UnicodeEscapes::Letters` for DuckDB.
#[cfg(feature = "duckdb")]
#[test]
fn a_reprinted_escape_literal_keeps_its_value_on_duckdb() {
    let db = rocky_duckdb::DuckDbConnector::in_memory().unwrap();
    let dialect = OperandDialect::DuckDb.parse_dialect();
    for literal in [
        r"E'\U0001F600'",
        r"E'a\U00000041b'",
        r"E'\\U0041'",
        r"E'\u0041'",
        r"E'\uD6A9'",
        // Not the form of one character.
        r"E'\user'",
        r"E'C:\Users\me'",
        r"E'\uD83D'",
        r"E'\u'",
        r"E'\x41\101\n\t\\\'q'",
    ] {
        let sql = format!("SELECT {literal} AS v");
        let statements = dialect.parse(&sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
        let reprinted = statements[0].to_string();
        let value = |sql: &str| {
            db.execute_sql(sql)
                .unwrap_or_else(|e| panic!("{sql}: {e}"))
                .rows
        };
        assert_eq!(
            value(&reprinted),
            value(&sql),
            "{sql} printed as {reprinted}"
        );
    }
}

/// #3009: DuckDB accepts a `\U` that names no character. Mutation that must
/// turn this red: the same as for the test above.
#[cfg(feature = "duckdb")]
#[test]
fn a_windows_path_in_an_escape_literal_compiles_on_duckdb() {
    let sql = r"select E'C:\Users\me' as p, a from t";
    assert_eq!(duckdb_columns(sql), ["p", "a"]);
    assert_eq!(columns(sql, targets(&[OperandDialect::DuckDb])), ["p", "a"]);
}

/// #3019: a model on DuckDB and PostgreSQL, which read `\u` differently.
/// Each literal Rocky prints again is the literal that was written, so DuckDB
/// gives it the value it gave before. Mutation that must turn this red: in
/// `OperandTarget::parse_dialect`, do not set `AsWritten`.
#[test]
fn a_literal_two_targets_read_differently_prints_as_written() {
    use OperandDialect::{DuckDb, Postgres};
    for order in [[DuckDb, Postgres], [Postgres, DuckDb]] {
        let dialect = targets(&order).parse_dialect("m");
        for literal in [
            r"E'\u0041'",
            r"e'a\U0001F600b'",
            r"E'\'\u0041\n'",
            // No `\u` escape, so both targets read the printed text alike.
            r"E'\\u0041'",
            r"E'\n'",
        ] {
            let sql = format!("SELECT {literal} AS v");
            let statements = dialect.parse(&sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
            let printed = statements[0].to_string();
            assert_eq!(printed, sql, "{order:?}");
            #[cfg(feature = "duckdb")]
            {
                let db = rocky_duckdb::DuckDbConnector::in_memory().unwrap();
                let value = |sql: &str| {
                    db.execute_sql(sql)
                        .unwrap_or_else(|e| panic!("{sql}: {e}"))
                        .rows
                };
                assert_eq!(value(&printed), value(&sql), "{sql} printed as {printed}");
            }
        }
        // PostgreSQL refuses a `\u` that names no character, so this target
        // set still does.
        assert!(dialect.parse(r"SELECT E'C:\Users'").is_err(), "{order:?}");
    }
}

/// #3019: the literal kept as written is still a string constant to the
/// compile, not a value bound at run time that may be NULL.
/// Mutation that must turn this red: type every placeholder as nullable.
#[test]
fn a_literal_kept_as_written_is_not_nullable() {
    // Both spellings of the prefix.
    for literal in [r"E'\u0041'", r"e'\u0041'"] {
        let nullable = |dialects: &[OperandDialect]| {
            let sql = format!("select coalesce({literal}, {literal}) as v");
            let result = compile_model(&sql, targets(dialects)).unwrap();
            result.type_check.typed_models["m"][0].nullable
        };
        assert_eq!(
            nullable(&[OperandDialect::DuckDb, OperandDialect::Postgres]),
            nullable(&[OperandDialect::DuckDb]),
            "{literal}"
        );
    }
}

/// #3019: the SQL of an inlined ephemeral model is printed again, on the
/// consumer's two targets. Mutation that must turn this red: in
/// `ParseDialect::parse_verbatim`, skip `keep_as_written`.
#[test]
fn an_inlined_ephemeral_keeps_the_literal_two_targets_read_differently() {
    let dir = tempfile::tempdir().unwrap();
    write_model(dir.path(), "e", r"select E'\u0041' as v");
    let sidecar = dir.path().join("e.toml");
    let config = std::fs::read_to_string(&sidecar).unwrap();
    std::fs::write(
        &sidecar,
        format!("{config}\n[strategy]\ntype = \"ephemeral\"\n"),
    )
    .unwrap();
    write_model(dir.path(), "m", "select v from e");
    let result = compile(&CompilerConfig {
        models_dir: dir.path().to_path_buf(),
        target_dialects: targets(&[OperandDialect::DuckDb, OperandDialect::Postgres]),
        ..Default::default()
    })
    .unwrap();
    let consumer = result
        .project
        .models
        .iter()
        .find(|m| m.config.name == "m")
        .unwrap();
    assert!(consumer.sql.contains(r"E'\u0041'"), "{}", consumer.sql);
}

/// #3031: a literal kept as written does not make `t.E'\u0041'` parse. Each
/// warehouse refuses it alone. Mutation that must turn this red: in
/// `keep_as_written`, drop the `Token::Period` arm.
#[test]
fn a_kept_literal_after_a_dot_is_refused() {
    use OperandDialect::{DuckDb, Postgres};
    for sql in [
        r"SELECT t.E'\u0041' FROM t",
        r"SELECT t . /* c */ E'\u0041' FROM t",
        r"SELECT a.b.E'\u0041' FROM t",
    ] {
        for dialects in [&[DuckDb][..], &[Postgres], &[DuckDb, Postgres]] {
            let dialect = targets(dialects).parse_dialect("m");
            assert!(dialect.parse(sql).is_err(), "{dialects:?}: {sql}");
        }
    }
}

/// #3031: the filler of `LISTAGG … ON OVERFLOW TRUNCATE` takes a kept literal
/// and prints it as written. Mutation that must turn this red: in
/// `keep_as_written`, drop the `OVERFLOW TRUNCATE` arm.
#[test]
fn a_listagg_filler_two_targets_read_differently_prints_as_written() {
    use OperandDialect::{DuckDb, Postgres};
    for literal in [r"E'\u0041'", r"e'\u0041'"] {
        let sql = format!(
            "SELECT LISTAGG(a, ',' ON OVERFLOW /* c */ TRUNCATE {literal} WITH COUNT) FROM t"
        );
        let dialect = targets(&[DuckDb, Postgres]).parse_dialect("m");
        let statements = dialect.parse(&sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
        assert_eq!(statements[0].to_string(), sql.replace("/* c */ ", ""));
    }
}

/// #3031: a kept literal is a string constant in a time window bound too.
/// Mutation that must turn this red: in `typecheck::is_constant`, make every
/// placeholder not constant.
#[test]
fn a_kept_literal_is_a_constant_in_a_window_bound() {
    use OperandDialect::{DuckDb, Postgres};
    let codes = |dialects: &[OperandDialect]| {
        let dir = tempfile::tempdir().unwrap();
        write_model(dir.path(), "t", "select cast('2026-01-01' as date) as day");
        write_model(
            dir.path(),
            "m",
            r"select day from t where coalesce(day, E'\u0041') >= @start_date and day < @end_date",
        );
        let sidecar = dir.path().join("m.toml");
        let config = std::fs::read_to_string(&sidecar).unwrap();
        std::fs::write(
            &sidecar,
            format!(
                "{config}\n[strategy]\ntype = \"time_interval\"\ntime_column = \"day\"\ngranularity = \"day\"\n"
            ),
        )
        .unwrap();
        let result = compile(&CompilerConfig {
            models_dir: dir.path().to_path_buf(),
            target_dialects: targets(dialects),
            ..Default::default()
        })
        .unwrap();
        let mut codes: Vec<String> = result
            .diagnostics
            .iter()
            .filter(|d| &*d.model == "m")
            .map(|d| d.code.to_string())
            .collect();
        codes.sort();
        codes
    };
    assert_eq!(codes(&[DuckDb, Postgres]), codes(&[DuckDb]));
}
