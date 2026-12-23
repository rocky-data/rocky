//! A failed model execution keeps why it failed in the state store (#3214).
//!
//! End-to-end through the real binary, one test per way a model can fail:
//! at compile time, in the warehouse, on an enforced test, and in a snapshot
//! pipeline. The volume-range cause is covered by the `run_volume` tests, and
//! the second failure of a parallel layer by the `run` tests, because each
//! needs a harness that lives there.
#![cfg(feature = "duckdb")]

use std::fs;
use std::path::Path;
use std::process::{Command, Output};

use rocky_core::state::{FailureRecord, ModelExecution, RunRecord, StateStore};

/// `${FM_DB}` is a resolved environment value, so its text is a registered
/// secret: any error that carries it must be stored as `${FM_DB}`.
const CONFIG: &str = r#"
[adapter]
type = "duckdb"
path = "${FM_DB}"

[pipeline.shop]
type = "transformation"
models = "models/**"

[pipeline.shop.target]

[pipeline.shop.target.governance]
auto_create_schemas = true
"#;

const DB: &str = "warehouse.duckdb";

const FAIL_FAST: &str = "\n[resilience]\ncontain_failures = false\n";

/// DuckDB raises on the one row whose status is not a number, and quotes it.
const CAST: &str = "select id, cast(status as integer) as n from main.raw_orders";

fn write_model(dir: &Path, name: &str, sql: &str, extra: &str) {
    let models = dir.join("models");
    fs::create_dir_all(&models).unwrap();
    fs::write(
        models.join(format!("{name}.toml")),
        format!(
            "name = \"{name}\"\n\n[strategy]\ntype = \"full_refresh\"\n\n[target]\n\
             catalog = \"warehouse\"\nschema = \"main\"\ntable = \"{name}\"\n{extra}"
        ),
    )
    .unwrap();
    fs::write(models.join(format!("{name}.sql")), sql).unwrap();
}

fn sql(dir: &Path, statements: &str) {
    duckdb::Connection::open(dir.join(DB))
        .expect("open duckdb")
        .execute_batch(statements)
        .expect("execute");
}

/// `raw_orders` holds one row whose status is the database path, which is the
/// registered value of `${FM_DB}`.
fn project(dir: &Path, extra_config: &str) {
    sql(
        dir,
        "CREATE TABLE raw_orders (id INTEGER, status VARCHAR);
         INSERT INTO raw_orders VALUES (1, '1'), (1, 'warehouse.duckdb');",
    );
    fs::write(dir.join("rocky.toml"), format!("{CONFIG}{extra_config}")).unwrap();
}

fn rocky(dir: &Path, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_rocky"))
        .arg("--config")
        .arg(dir.join("rocky.toml"))
        .args(["--state-path", "state.redb", "--output", "json"])
        .args(args)
        .current_dir(dir)
        .env("RUST_LOG", "error")
        .env("FM_DB", DB)
        .env_remove("ROCKY_PRINCIPAL")
        .output()
        .expect("spawn rocky")
}

fn describe(out: &Output) -> String {
    format!(
        "exit {:?}\nstdout:\n{}\nstderr:\n{}",
        out.status.code(),
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    )
}

/// The newest run record.
fn last_run(dir: &Path, out: &Output) -> RunRecord {
    StateStore::open(&dir.join("state.redb"))
        .expect("open state")
        .list_runs(1)
        .expect("list runs")
        .into_iter()
        .next()
        .unwrap_or_else(|| panic!("no run recorded\n{}", describe(out)))
}

fn execution<'a>(run: &'a RunRecord, model: &str) -> &'a ModelExecution {
    run.models_executed
        .iter()
        .find(|e| e.model_name == model)
        .unwrap_or_else(|| panic!("no execution of {model}: {:#?}", run.models_executed))
}

fn failure<'a>(run: &'a RunRecord, model: &str) -> &'a FailureRecord {
    let exec = execution(run, model);
    assert_eq!(exec.status, "failed", "{exec:#?}");
    exec.failure
        .as_ref()
        .unwrap_or_else(|| panic!("no failure stored: {exec:#?}"))
}

/// The first attempt fails with no retry. Contained and fail-fast runs store
/// the same reason, under the model's own name, with the resolved value
/// replaced. The stored recipe hash is the one the model's next success
/// records, and that success stores no reason.
#[test]
fn a_model_the_warehouse_rejects_keeps_its_error() {
    for config in ["", FAIL_FAST] {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        project(dir, config);
        write_model(dir, "numbers", CAST, "");
        let out = rocky(dir, &["run"]);
        assert!(!out.status.success(), "{}", describe(&out));
        let run = last_run(dir, &out);
        assert!(execution(&run, "numbers").attempts.is_empty());
        assert_eq!(execution(&run, "numbers").recipe_hash, None);
        let failed = failure(&run, "numbers").clone();
        assert_eq!(failed.cause, "error");
        assert!(failed.failure_kind.is_some(), "{failed:?}");
        assert!(failed.failure_class.is_some(), "{failed:?}");
        assert!(failed.error.contains("${FM_DB}"), "{failed:?}");
        assert!(!failed.error.contains(DB), "{failed:?}");

        sql(
            dir,
            "DELETE FROM raw_orders WHERE status = 'warehouse.duckdb'",
        );
        let out = rocky(dir, &["run"]);
        assert!(out.status.success(), "{}", describe(&out));
        let run = last_run(dir, &out);
        let built = execution(&run, "numbers");
        assert_eq!(built.status, "success");
        assert_eq!(built.failure, None);
        assert!(built.recipe_hash.is_some());
        assert_eq!(built.recipe_hash, failed.recipe_hash);
    }
}

/// No SQL is sent for either model: one has an aggregate in `WHERE` (E065),
/// the other does not parse. Each is stored under its own name.
#[test]
fn a_model_that_does_not_compile_keeps_its_error() {
    for (name, text) in [
        (
            "aggregate",
            "select id from main.raw_orders where count(*) > 1",
        ),
        ("unparsable", "select from where (("),
    ] {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        project(dir, "");
        write_model(dir, name, text, "");
        let out = rocky(dir, &["run"]);
        assert!(!out.status.success(), "{}", describe(&out));
        let run = last_run(dir, &out);
        let failed = failure(&run, name);
        assert_eq!(failed.cause, "error");
        assert_eq!(failed.failure_kind.as_deref(), Some("compile-error"));
        assert!(!failed.error.is_empty());
        assert_eq!(failed.recipe_hash, None);
    }
}

/// The table is written, then its enforced test fails it: one execution, with
/// the test named and no `failure_kind`.
#[test]
fn a_model_its_test_fails_keeps_the_test() {
    for config in ["", FAIL_FAST] {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        project(dir, config);
        write_model(
            dir,
            "ids",
            "select id from main.raw_orders",
            "\n[[tests]]\ntype = \"unique\"\ncolumn = \"id\"\nseverity = \"error\"\n",
        );
        let out = rocky(dir, &["run", "--tests", "enforce"]);
        assert!(!out.status.success(), "{}", describe(&out));
        let run = last_run(dir, &out);
        assert_eq!(run.models_executed.len(), 1, "{:#?}", run.models_executed);
        let failed = failure(&run, "ids");
        assert_eq!(failed.cause, "test");
        assert_eq!(failed.failure_kind, None);
        assert!(failed.error.contains("unique.id"), "{failed:?}");
        assert!(execution(&run, "ids").recipe_hash.is_some());
        assert_eq!(failed.recipe_hash, None);
    }
}

/// A snapshot statement the warehouse rejects used to fail the run with no
/// `errors[]` entry and no stored execution.
#[test]
fn a_failed_snapshot_statement_is_reported_and_stored() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    // The target exists with other columns, so the statements are rejected.
    sql(
        dir,
        "CREATE SCHEMA raw; CREATE SCHEMA history;
         CREATE TABLE raw.customers AS SELECT 1 AS customer_id, TIMESTAMP '2026-01-01' AS updated_at;
         CREATE TABLE history.customers_history (unrelated INTEGER);",
    );
    fs::write(
        dir.join("rocky.toml"),
        r#"[adapter.local]
type = "duckdb"
path = "${FM_DB}"

[pipeline.history]
type = "snapshot"
unique_key = ["customer_id"]
updated_at = "updated_at"

[pipeline.history.source]
adapter = "local"
catalog = "warehouse"
schema = "raw"
table = "customers"

[pipeline.history.target]
adapter = "local"
catalog = "warehouse"
schema = "history"
table = "customers_history"
"#,
    )
    .unwrap();
    let out = rocky(dir, &["run"]);
    assert!(!out.status.success(), "{}", describe(&out));
    let v: serde_json::Value = serde_json::from_slice(&out.stdout)
        .unwrap_or_else(|e| panic!("stdout is not JSON ({e})\n{}", describe(&out)));
    assert_eq!(v["tables_failed"], 1, "{v}");
    assert_eq!(v["errors"].as_array().map(Vec::len), Some(1), "{v}");
    let run = last_run(dir, &out);
    let failed = failure(&run, "customers_history");
    assert_eq!(failed.cause, "error");
    assert!(
        failed.error.starts_with("snapshot statement failed: "),
        "{failed:?}"
    );
}
