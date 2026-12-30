//! A `merge` that updates every column updates the columns the compiler could
//! not type, too (#3191). The column list is read from the warehouse.
//!
//! ```text
//!   run 1   raw.c (id, status)   -> target bootstrapped
//!   change  status of row 1, new row 2
//!   run 2   MERGE on id          -> row 1 updated, row 2 inserted
//! ```

use std::fs;
use std::path::Path;
use std::process::{Command, Output};

const CONFIG: &str = r#"
[adapter]
type = "duckdb"
path = "fixture.duckdb"

[pipeline.transform]
type = "transformation"

[pipeline.transform.target.governance]
auto_create_schemas = true
"#;

const MERGE: &str = "type = \"merge\"\nunique_key = [\"id\"]";

fn exec(dir: &Path, sql: &str) {
    let conn = duckdb::Connection::open(dir.join("fixture.duckdb")).expect("open duckdb");
    conn.execute_batch(sql).expect("execute fixture SQL");
}

fn write_model(dir: &Path, name: &str, schema: &str, strategy: &str, extra: &str, sql: &str) {
    let models = dir.join("models");
    fs::create_dir_all(&models).expect("models dir");
    fs::write(models.join(format!("{name}.sql")), sql).expect("write sql");
    fs::write(
        models.join(format!("{name}.toml")),
        format!(
            "{extra}[strategy]\n{strategy}\n\n[target]\ncatalog = \"fixture\"\nschema = \"{schema}\"\n"
        ),
    )
    .expect("write sidecar");
}

fn project() -> tempfile::TempDir {
    let dir = tempfile::tempdir().expect("tempdir");
    fs::write(dir.path().join("rocky.toml"), CONFIG).expect("write config");
    exec(
        dir.path(),
        "CREATE SCHEMA raw;
         CREATE TABLE raw.c (id BIGINT, status VARCHAR, updated_at TIMESTAMP);
         INSERT INTO raw.c VALUES (1, 'new', TIMESTAMP '2026-01-01');",
    );
    dir
}

fn change_source(dir: &Path) {
    exec(
        dir,
        "UPDATE raw.c SET status = 'shipped', updated_at = TIMESTAMP '2026-01-02' WHERE id = 1;
         INSERT INTO raw.c VALUES (2, 'new', TIMESTAMP '2026-01-03');",
    );
}

fn run(dir: &Path) {
    let out = try_run(dir);
    assert!(
        out.status.success(),
        "rocky run failed: {}\nstdout: {}",
        String::from_utf8_lossy(&out.stderr),
        String::from_utf8_lossy(&out.stdout)
    );
}

fn try_run(dir: &Path) -> Output {
    Command::new(env!("CARGO_BIN_EXE_rocky"))
        .args(["--output", "json"])
        .arg("--config")
        .arg(dir.join("rocky.toml"))
        .arg("--state-path")
        .arg(dir.join("state.redb"))
        .args(["run", "--pipeline", "transform"])
        .current_dir(dir)
        .env("RUST_LOG", "error")
        .output()
        .expect("spawn rocky")
}

fn statuses(dir: &Path, table: &str) -> Vec<(i64, String)> {
    let conn = duckdb::Connection::open(dir.join("fixture.duckdb")).expect("open duckdb");
    let mut stmt = conn
        .prepare(&format!("SELECT id, status FROM {table} ORDER BY id"))
        .expect("prepare");
    stmt.query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
        .expect("query")
        .map(|r| r.expect("row"))
        .collect()
}

fn assert_updated(dir: &Path, table: &str) {
    assert_eq!(
        statuses(dir, table),
        vec![(1, "shipped".to_string()), (2, "new".to_string())]
    );
}

/// The compiler types only `flag`; `status` comes from the undescribed star.
#[test]
fn star_over_an_undescribed_source_updates_every_column() {
    let dir = project();
    write_model(
        dir.path(),
        "m",
        "marts",
        MERGE,
        "",
        "SELECT *, 1 AS flag FROM raw.c\n",
    );
    run(dir.path());
    change_source(dir.path());
    run(dir.path());
    assert_updated(dir.path(), "fixture.marts.m");
}

/// A star over a model whose own columns come from an undescribed star.
#[test]
fn star_over_a_model_updates_every_column() {
    let dir = project();
    write_model(
        dir.path(),
        "cust",
        "main",
        "type = \"full_refresh\"",
        "",
        "SELECT *, 1 AS flag FROM raw.c\n",
    );
    write_model(
        dir.path(),
        "m",
        "marts",
        MERGE,
        "depends_on = [\"cust\"]\n\n",
        "SELECT * FROM cust\n",
    );
    run(dir.path());
    change_source(dir.path());
    run(dir.path());
    assert_updated(dir.path(), "fixture.marts.m");
}

/// A column list names an output that has no name of its own (#3187), and the
/// star next to an undescribed table drops the other listed column. `n` is then
/// the only column the compiler knows. The MERGE still updates `status`.
#[test]
fn a_column_list_beside_an_undescribed_star_updates_every_column() {
    const DAILY: &str = "SELECT COUNT(*), day FROM raw.up GROUP BY day";
    for sql in [
        format!(
            "WITH daily(n, day) AS ({DAILY}) \
             SELECT r.*, daily.* EXCLUDE (day) FROM raw.c r JOIN daily ON r.id >= daily.day\n"
        ),
        format!(
            "WITH daily(n, day) AS ({DAILY}) \
             SELECT * EXCLUDE (day) FROM daily JOIN raw.c r ON r.id >= daily.day\n"
        ),
        format!(
            "SELECT * EXCLUDE (day) FROM ({DAILY}) AS d(n, day) \
             JOIN raw.c r ON r.id >= d.day\n"
        ),
    ] {
        let dir = project();
        exec(
            dir.path(),
            "CREATE TABLE raw.up (day BIGINT); INSERT INTO raw.up VALUES (0);",
        );
        write_model(dir.path(), "m", "marts", MERGE, "", &sql);
        run(dir.path());
        change_source(dir.path());
        run(dir.path());
        assert_updated(dir.path(), "fixture.marts.m");
    }
}

/// `incremental` with a `unique_key` merges through the same column list.
#[test]
fn keyed_incremental_over_an_undescribed_star_updates_every_column() {
    let dir = project();
    write_model(
        dir.path(),
        "m",
        "marts",
        "type = \"incremental\"\ntimestamp_column = \"updated_at\"\nunique_key = [\"id\"]",
        "",
        "SELECT *, 1 AS flag FROM raw.c WHERE @incremental_filter\n",
    );
    run(dir.path());
    change_source(dir.path());
    run(dir.path());
    assert_updated(dir.path(), "fixture.marts.m");
}

/// A column name the MERGE cannot list refuses the run and names the column.
#[test]
fn a_column_name_that_cannot_be_listed_is_named_in_the_refusal() {
    let strategies = [
        (MERGE, "SELECT *, 1 AS flag FROM raw.c\n"),
        (
            "type = \"incremental\"\ntimestamp_column = \"updated_at\"\nunique_key = [\"id\"]",
            "SELECT *, 1 AS flag FROM raw.c WHERE @incremental_filter\n",
        ),
    ];
    for (strategy, sql) in strategies {
        let dir = project();
        exec(
            dir.path(),
            "ALTER TABLE raw.c ADD COLUMN \"order total\" INTEGER",
        );
        write_model(dir.path(), "m", "marts", strategy, "", sql);
        let out = try_run(dir.path());
        assert!(!out.status.success(), "{strategy}");
        let printed = format!(
            "{}{}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        assert!(
            printed.contains("output column 'order total' is not a plain identifier"),
            "{strategy}: {printed}"
        );
    }
}

/// #3356: the merge reads only the names of its output columns, so a column
/// type Rocky cannot read as a value does not refuse it.
#[test]
fn a_column_type_rocky_cannot_read_is_merged() {
    const KEYED: &str =
        "type = \"incremental\"\ntimestamp_column = \"updated_at\"\nunique_key = [\"id\"]";
    for (strategy, filter) in [(MERGE, ""), (KEYED, " WHERE @incremental_filter")] {
        // The column goes from one value to another between the two runs.
        for (column, before, after) in [
            ("[] AS extra", "[]", "[]"),
            ("t::TIME_NS AS extra", "01:00:00", "02:00:00"),
        ] {
            let dir = project();
            exec(
                dir.path(),
                "ALTER TABLE raw.c ADD COLUMN t VARCHAR DEFAULT '01:00:00'",
            );
            let sql = format!("SELECT id, status, updated_at, {column} FROM raw.c{filter}\n");
            write_model(dir.path(), "m", "marts", strategy, "", &sql);
            let extra = || -> String {
                duckdb::Connection::open(dir.path().join("fixture.duckdb"))
                    .expect("open duckdb")
                    .query_row(
                        "SELECT extra::VARCHAR FROM fixture.marts.m WHERE id = 1",
                        [],
                        |row| row.get(0),
                    )
                    .expect("query")
            };
            run(dir.path());
            assert_eq!(extra(), before, "{strategy}: {column}");
            exec(
                dir.path(),
                "UPDATE raw.c SET status = 'shipped', t = '02:00:00',
                     updated_at = TIMESTAMP '2026-01-02' WHERE id = 1;
                 INSERT INTO raw.c VALUES (2, 'new', TIMESTAMP '2026-01-03', '01:00:00');",
            );
            run(dir.path());
            assert_updated(dir.path(), "fixture.marts.m");
            assert_eq!(extra(), after, "{strategy}: {column}");
        }
    }
}
