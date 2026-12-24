//! E039 on a target that keeps the case of a name (ClickHouse, #3221).

use std::path::Path;

use rocky_compiler::compile::{CompilerConfig, compile};
use rocky_compiler::operand_check::{OperandTarget, TargetDialects};

fn write_model(dir: &Path, name: &str, table: &str, sql: &str, extra: &str) {
    std::fs::write(
        dir.join(format!("{name}.toml")),
        format!(
            "name = \"{name}\"\n{extra}\n[target]\ncatalog = \"\"\nschema = \"main\"\n\
             table = \"{table}\"\n"
        ),
    )
    .unwrap();
    std::fs::write(dir.join(format!("{name}.sql")), sql).unwrap();
}

/// The number of E039 on a reader of `upstream`, on ClickHouse.
fn e039(upstream: (&str, &str, &str), sql: &str) -> usize {
    let (name, table, extra) = upstream;
    let dir = tempfile::tempdir().unwrap();
    write_model(dir.path(), name, table, "SELECT 1 AS order_id", extra);
    write_model(
        dir.path(),
        "reader",
        "reader",
        sql,
        &format!("depends_on = [\"{name}\"]"),
    );
    let result = compile(&CompilerConfig {
        models_dir: dir.path().to_path_buf(),
        target_dialects: TargetDialects::uniform(OperandTarget::Targets {
            dialects: Vec::new(),
            unruled: vec!["clickhouse".to_string()],
        }),
        ..Default::default()
    })
    .expect("compile");
    result
        .diagnostics
        .iter()
        .filter(|d| &*d.code == "E039")
        .count()
}

#[test]
fn a_read_of_a_mixed_case_model_name_is_checked() {
    let orders = ("Orders", "Orders", "");
    assert_eq!(e039(orders, "SELECT nope FROM Orders"), 1);
    assert_eq!(e039(orders, "SELECT o.nope FROM Orders AS o"), 1);
    assert_eq!(e039(orders, "SELECT order_id FROM Orders"), 0);
    // Not this table on ClickHouse.
    assert_eq!(e039(orders, "SELECT nope FROM orders"), 0);
}

/// A bare read reaches the table a model writes, so the table's spelling
/// decides, not the model name's.
#[test]
fn the_target_table_spelling_decides() {
    let orders = ("Orders", "orders", "");
    assert_eq!(e039(orders, "SELECT nope FROM orders"), 1);
    assert_eq!(e039(orders, "SELECT nope FROM Orders"), 0);
}

/// An ephemeral model has no table: it is inlined by its exact name.
#[test]
fn an_ephemeral_model_is_matched_by_its_name() {
    let orders = ("Orders", "orders", "[strategy]\ntype = \"ephemeral\"\n");
    assert_eq!(e039(orders, "SELECT nope FROM Orders"), 1);
    assert_eq!(e039(orders, "SELECT nope FROM orders"), 0);
}
