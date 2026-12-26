//! #3183: two relations of one `FROM` whose names differ only in case or
//! quotes, and the checks that rest on a proven nullable bit (`E022`,
//! `W075`).
//!
//! Type inference and lineage must read such a column from the one relation
//! the warehouse names (#3196). Where they disagree, a guess becomes a proof
//! and a valid model is refused, or a real one is missed.

use std::collections::HashMap;
use std::path::Path;

use rocky_compiler::compile::{CompileResult, CompilerConfig, compile};
use rocky_compiler::operand_check::{OperandDialect, TargetDialects};
use rocky_compiler::types::{RockyType, TypedColumn};

const TIME_INTERVAL: &str = "type = \"time_interval\"\ntime_column = \"d\"\ngranularity = \"day\"";
const MERGE: &str = "type = \"merge\"\nunique_key = [\"d\"]";

/// Whether a model over `sql` gets `code`.
///
/// `required.d` is a `DATE NOT NULL`, `nullable.d` a `DATE` that can be NULL,
/// `unknown.d` has no known type, and `noschema` has no known columns.
/// `guess` is a model whose `d` has a type but only a guessed nullable bit.
fn has(code: &str, strategy: &str, sql: &str) -> bool {
    build(strategy, sql, OperandDialect::Postgres)
        .diagnostics
        .iter()
        .any(|d| &*d.model == "m" && &*d.code == code)
}

/// The output columns of model `m` over `sql` on `dialect`, as name, type and
/// nullable bit.
fn columns(sql: &str, dialect: OperandDialect) -> Vec<(String, RockyType, bool)> {
    build("type = \"full_refresh\"", sql, dialect)
        .type_check
        .typed_models["m"]
        .iter()
        .map(|c| (c.name.clone(), c.data_type.clone(), c.nullable))
        .collect()
}

fn build(strategy: &str, sql: &str, dialect: OperandDialect) -> CompileResult {
    let dir = tempfile::tempdir().unwrap();
    let write = |name: &str, sql: &str, extra: &str| {
        write_model(dir.path(), name, sql, extra);
    };
    write("guess", "SELECT CAST(x AS DATE) AS d, e FROM noschema", "");
    write("m", sql, &format!("[strategy]\n{strategy}\n"));
    let table = |name: &str, d: RockyType, nullable: bool| {
        let column = |name: &str, data_type, nullable| TypedColumn {
            name: name.to_string(),
            data_type,
            nullable,
        };
        (
            name.to_string(),
            vec![
                column("d", d, nullable),
                column("e", RockyType::Date, false),
            ],
        )
    };
    compile(&CompilerConfig {
        models_dir: dir.path().to_path_buf(),
        source_schemas: HashMap::from([
            table("raw.required", RockyType::Date, false),
            table("raw.nullable", RockyType::Date, true),
            table("raw.unknown", RockyType::Unknown, true),
            table("raw.\"O\"", RockyType::Date, false),
            table("raw.o", RockyType::String, true),
            table("raw.text", RockyType::String, true),
        ]),
        target_dialects: TargetDialects::uniform(Some(dialect).into()),
        ..Default::default()
    })
    .expect("compile")
}

fn write_model(dir: &Path, name: &str, sql: &str, extra: &str) {
    std::fs::write(
        dir.join(format!("{name}.toml")),
        format!(
            "name = \"{name}\"\n{extra}\n[target]\ncatalog = \"warehouse\"\n\
             schema = \"main\"\ntable = \"{name}\"\n"
        ),
    )
    .unwrap();
    std::fs::write(dir.join(format!("{name}.sql")), sql).unwrap();
}

/// `SELECT <read>.d` over `from`, as `E022` and as `W075`.
fn e022_and_w075(with: &str, read: &str, from: &str) -> (bool, bool) {
    let interval = format!(
        "{with}SELECT {read}.d AS d, 1 AS n FROM {from} \
         WHERE {read}.e >= @start_date AND {read}.e < @end_date"
    );
    let merge = format!("{with}SELECT {read}.d AS d, 1 AS n FROM {from}");
    (
        has("E022", TIME_INTERVAL, &interval),
        has("W075", MERGE, &merge),
    )
}

const WITH: &str = "WITH literal AS (SELECT CAST('2024-01-01' AS DATE) AS d, e FROM raw.required), \
                    body AS (SELECT d, e FROM raw.required) ";

/// The column is never NULL, and the other relation of the name only looks
/// nullable: Rocky knows nothing of its bit. The model compiles, as it does
/// under two distinct aliases.
#[test]
fn a_guess_from_the_other_relation_is_no_proof() {
    for named in ["raw.required", "body"] {
        for other in [
            "raw.unknown",
            "noschema",
            "guess",
            "literal",
            "(SELECT CAST('2024-01-01' AS DATE) AS d, e FROM raw.required)",
        ] {
            for (o, other_name) in [("o", "\"O\""), ("\"O\"", "o"), ("p", "q")] {
                for from in [
                    format!("{named} AS {o} CROSS JOIN {other} AS {other_name}"),
                    format!("{other} AS {other_name} CROSS JOIN {named} AS {o}"),
                ] {
                    assert_eq!(e022_and_w075(WITH, o, &from), (false, false), "{from}");
                }
            }
        }
    }
    // A quoted table name with no alias.
    for from in [
        "raw.unknown AS o CROSS JOIN raw.\"O\"",
        "raw.\"O\" CROSS JOIN raw.unknown AS o",
    ] {
        assert_eq!(e022_and_w075(WITH, "\"O\"", from), (false, false), "{from}");
    }
}

/// A column that can be NULL is refused when it is read from the named
/// relation, also through a `WITH` name.
#[test]
fn a_nullable_column_of_the_named_relation_is_refused() {
    let with = "WITH body AS (SELECT d, e FROM raw.nullable) ";
    for named in ["raw.nullable", "body"] {
        for other in ["raw.required", "raw.unknown", "noschema", "guess"] {
            for (o, other_name) in [("o", "\"O\""), ("\"O\"", "o"), ("p", "q")] {
                let from = format!("{other} AS {other_name} CROSS JOIN {named} AS {o}");
                assert_eq!(e022_and_w075(with, o, &from), (true, true), "{from}");
            }
        }
    }
}

/// #3196: a column qualified by one of two names that differ only in case is
/// typed from the relation the warehouse reads, and a star expands only that
/// one, in either join order. The control is the same model under two
/// distinct aliases.
#[test]
fn a_qualifier_and_a_star_read_the_relation_the_warehouse_names() {
    for (dialect, quoted) in [
        (OperandDialect::Postgres, "\"O\""),
        (OperandDialect::Snowflake, "\"o\""),
    ] {
        for flipped in [false, true] {
            let model = |dated: &str, worded: &str, select: &str| {
                let mut from = [
                    format!("raw.required AS {dated}"),
                    format!("raw.text AS {worded}"),
                ];
                if flipped {
                    from.reverse();
                }
                let [first, second] = from;
                let sql = format!("SELECT {select} FROM {first} CROSS JOIN {second}");
                columns(&sql, dialect)
            };
            for (shared, distinct) in [
                (format!("{quoted}.*"), "p.*"),
                ("o.*".to_string(), "q.*"),
                (format!("o.d AS a, {quoted}.d AS b"), "q.d AS a, p.d AS b"),
            ] {
                assert_eq!(
                    model(quoted, "o", &shared),
                    model("p", "q", distinct),
                    "{shared} on {dialect:?}, flipped {flipped}"
                );
            }
        }
    }
}

/// #3196: the same for two table names with no alias, where PostgreSQL keeps
/// `raw."O"` and `raw.o` apart.
#[test]
fn a_quoted_table_name_is_its_own_relation() {
    let column = |name: &str, data_type, nullable| (name.to_string(), data_type, nullable);
    for from in ["raw.\"O\" CROSS JOIN raw.o", "raw.o CROSS JOIN raw.\"O\""] {
        let sql = format!("SELECT \"O\".d AS a, o.d AS b FROM {from}");
        assert_eq!(
            columns(&sql, OperandDialect::Postgres),
            [
                column("a", RockyType::Date, false),
                column("b", RockyType::String, true),
            ],
            "{sql}"
        );
    }
}
