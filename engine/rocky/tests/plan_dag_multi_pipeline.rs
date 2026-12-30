//! `rocky plan --dag` on a project with two pipelines (#3040 review).
//!
//! `--pipeline` conflicts with `--dag`, so the plan must not need one
//! pipeline. It previews every replication pipeline, stores a DAG run plan,
//! and `rocky apply` of that plan runs both pipelines.
//!
//! Spawns the real `rocky` binary against a DuckDB fixture with a replication
//! pipeline (`ingest`) and a transformation pipeline (`transform`).

use std::fs;
use std::path::Path;
use std::process::{Command, Output};

const ROCKY_TOML: &str = r#"
[adapter]
type = "duckdb"
path = "fixture.duckdb"

[pipeline.ingest]
strategy = "full_refresh"
timestamp_column = "_updated_at"

[pipeline.ingest.source.discovery]
adapter = "default"

[pipeline.ingest.source.schema_pattern]
prefix = "raw__"
separator = "__"
components = ["source"]

[pipeline.ingest.target]
catalog_template = "fixture"
schema_template = "staging__{source}"

[pipeline.ingest.target.governance]
auto_create_schemas = true

[pipeline.ingest.execution]
concurrency = 1

[pipeline.transform]
type = "transformation"
depends_on = ["ingest"]

[pipeline.transform.target]
adapter = "default"
"#;

const MODEL_SQL: &str = "SELECT order_id, customer_id, amount FROM raw__orders.orders\n";

const MODEL_TOML: &str = r#"
[target]
catalog = "fixture"
schema = "staging"
"#;

const SEED_SQL: &str = r#"
CREATE SCHEMA IF NOT EXISTS raw__orders;
CREATE SCHEMA IF NOT EXISTS staging;
CREATE OR REPLACE TABLE raw__orders.orders AS
SELECT
    i AS order_id,
    1 + (i % 5) AS customer_id,
    CAST(i AS DOUBLE) AS amount,
    TIMESTAMP '2026-01-01' + INTERVAL (i) SECOND AS _updated_at
FROM generate_series(1, 10) AS t(i);
"#;

fn rocky(dir: &Path, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_rocky"))
        .arg("-c")
        .arg(dir.join("rocky.toml"))
        .args(args)
        .current_dir(dir)
        .env("RUST_LOG", "error")
        .env_remove("ROCKY_IDEMPOTENCY_KEY")
        .output()
        .expect("spawn rocky")
}

fn describe(out: &Output) -> String {
    format!(
        "exit {:?}\n--- stdout ---\n{}\n--- stderr ---\n{}",
        out.status.code(),
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    )
}

fn table_count(db: &Path, schema: &str, table: &str) -> i64 {
    let conn = duckdb::Connection::open(db).expect("open duckdb");
    conn.query_row(
        "SELECT count(*) FROM information_schema.tables \
         WHERE table_schema = ? AND table_name = ?",
        duckdb::params![schema, table],
        |row| row.get(0),
    )
    .expect("query information_schema")
}

#[test]
fn plan_dag_on_two_pipelines_plans_and_applies_the_whole_dag() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let dir = tmp.path();
    let db = dir.join("fixture.duckdb");
    {
        let conn = duckdb::Connection::open(&db).expect("open duckdb");
        conn.execute_batch(SEED_SQL).expect("seed sql");
    }
    fs::write(dir.join("rocky.toml"), ROCKY_TOML).expect("write rocky.toml");
    let models_dir = dir.join("models");
    fs::create_dir(&models_dir).expect("mkdir models");
    fs::write(models_dir.join("stg_orders.sql"), MODEL_SQL).expect("write model sql");
    fs::write(models_dir.join("stg_orders.toml"), MODEL_TOML).expect("write model toml");

    // Before the fix this exited 1: "multiple pipelines defined (ingest,
    // transform). Use --pipeline <name> to select one."
    let plan = rocky(dir, &["plan", "--dag", "--output", "json"]);
    assert!(plan.status.success(), "plan --dag: {}", describe(&plan));
    let output: serde_json::Value = serde_json::from_slice(&plan.stdout)
        .unwrap_or_else(|e| panic!("plan stdout is not JSON: {e}\n{}", describe(&plan)));
    assert_eq!(
        output["plan_kind"],
        serde_json::json!("run"),
        "{}",
        describe(&plan)
    );
    // The replication pipeline is previewed, though the plan names none.
    let statements = output["statements"].as_array().expect("statements");
    assert!(
        statements
            .iter()
            .any(|s| s["target"].as_str() == Some("staging__orders.orders")),
        "the ingest copy is previewed: {}",
        describe(&plan)
    );
    // The transformation model is in the plan.
    assert_eq!(
        output["models"],
        serde_json::json!(["stg_orders"]),
        "{}",
        describe(&plan)
    );
    let plan_id = output["plan_id"].as_str().expect("plan_id").to_string();

    // Nothing ran yet.
    assert_eq!(table_count(&db, "staging__orders", "orders"), 0);
    assert_eq!(table_count(&db, "staging", "stg_orders"), 0);

    let apply = rocky(dir, &["apply", &plan_id, "--output", "json"]);
    assert!(apply.status.success(), "apply: {}", describe(&apply));

    // Both pipelines ran: the replication copy and the transformation model.
    assert_eq!(
        table_count(&db, "staging__orders", "orders"),
        1,
        "ingest ran: {}",
        describe(&apply)
    );
    assert_eq!(
        table_count(&db, "staging", "stg_orders"),
        1,
        "transform ran: {}",
        describe(&apply)
    );
}

/// Control: without `--dag`, a two-pipeline project still needs `--pipeline`.
#[test]
fn plan_without_dag_on_two_pipelines_still_needs_a_pipeline() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let dir = tmp.path();
    {
        let conn = duckdb::Connection::open(dir.join("fixture.duckdb")).expect("open duckdb");
        conn.execute_batch(SEED_SQL).expect("seed sql");
    }
    fs::write(dir.join("rocky.toml"), ROCKY_TOML).expect("write rocky.toml");

    let plan = rocky(dir, &["plan", "--output", "json"]);
    assert!(!plan.status.success(), "{}", describe(&plan));
    assert!(
        String::from_utf8_lossy(&plan.stderr).contains("multiple pipelines defined"),
        "{}",
        describe(&plan)
    );
}

/// A `--dag` plan with no compiled models cannot be stored as a replication
/// plan on a project with two pipelines: that plan would run one pipeline.
/// The project has a transformation pipeline, so a run plan with no models
/// is not the whole DAG either.
#[test]
fn plan_dag_without_models_on_two_pipelines_stores_no_plan() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let dir = tmp.path();
    {
        let conn = duckdb::Connection::open(dir.join("fixture.duckdb")).expect("open duckdb");
        conn.execute_batch(SEED_SQL).expect("seed sql");
    }
    fs::write(dir.join("rocky.toml"), ROCKY_TOML).expect("write rocky.toml");

    let plan = rocky(dir, &["plan", "--dag", "--output", "json"]);
    assert!(!plan.status.success(), "{}", describe(&plan));
    assert!(
        String::from_utf8_lossy(&plan.stderr).contains("rocky plan --dag stores a run plan"),
        "{}",
        describe(&plan)
    );
    assert!(
        !dir.join(".rocky").join("plans").exists()
            || fs::read_dir(dir.join(".rocky").join("plans"))
                .expect("plans dir")
                .next()
                .is_none(),
        "no plan is stored"
    );
}

/// Two replication pipelines and no transformation pipeline.
const TWO_REPLICATIONS_TOML: &str = r#"
[adapter]
type = "duckdb"
path = "fixture.duckdb"

[pipeline.ingest]
strategy = "full_refresh"
timestamp_column = "_updated_at"

[pipeline.ingest.source.discovery]
adapter = "default"

[pipeline.ingest.source.schema_pattern]
prefix = "raw__"
separator = "__"
components = ["source"]

[pipeline.ingest.target]
catalog_template = "fixture"
schema_template = "staging__{source}"

[pipeline.ingest.target.governance]
auto_create_schemas = true

[pipeline.ingest.execution]
concurrency = 1

[pipeline.land]
strategy = "full_refresh"
timestamp_column = "_updated_at"

[pipeline.land.source.discovery]
adapter = "default"

[pipeline.land.source.schema_pattern]
prefix = "land__"
separator = "__"
components = ["source"]

[pipeline.land.target]
catalog_template = "fixture"
schema_template = "landed__{source}"

[pipeline.land.target.governance]
auto_create_schemas = true

[pipeline.land.execution]
concurrency = 1
"#;

const LAND_SEED_SQL: &str = r#"
CREATE SCHEMA IF NOT EXISTS land__payments;
CREATE OR REPLACE TABLE land__payments.payments AS
SELECT
    i AS payment_id,
    CAST(i AS DOUBLE) AS amount,
    TIMESTAMP '2026-01-01' + INTERVAL (i) SECOND AS _updated_at
FROM generate_series(1, 5) AS t(i);
"#;

/// A `[policy]` block whose rules never match these pipelines. Its presence
/// alone turns the apply-time policy gate on.
const POLICY_TOML: &str = r#"
[policy]
version = 1

[[policy.rules]]
principal = "human"
capability = "apply"
scope = { models = ["no_such_model"] }
effect = "deny"
"#;

/// #3058: a project of two replication pipelines and no models stores a
/// `--dag` run plan with no models, and `rocky apply` of it runs both
/// pipelines. Before the fix the plan exited 1 and stored nothing.
#[test]
fn plan_dag_on_two_replication_pipelines_stores_a_plan_that_runs_both() {
    plan_and_apply_two_replications(TWO_REPLICATIONS_TOML, |_| {});
}

/// #3058 review: with a `[policy]` block, the apply gate must not read the
/// plan's empty model set as lost subjects. The DAG runs no compiled model,
/// so a person's apply goes through, as `rocky run --dag` does.
#[test]
fn plan_dag_on_two_replication_pipelines_applies_under_a_policy_block() {
    let toml = format!("{TWO_REPLICATIONS_TOML}{POLICY_TOML}");
    plan_and_apply_two_replications(&toml, |_| {});
}

/// #3058 review: an empty `models/` directory (only `.gitkeep`) beside a
/// config with no transformation pipeline is not part of the DAG. The plan is
/// stored, and the apply runs both pipelines.
#[test]
fn plan_dag_on_two_replication_pipelines_ignores_an_empty_models_dir() {
    plan_and_apply_two_replications(TWO_REPLICATIONS_TOML, |dir| {
        let models = dir.join("models");
        fs::create_dir(&models).expect("mkdir models");
        fs::write(models.join(".gitkeep"), "").expect("write .gitkeep");
    });
}

fn plan_and_apply_two_replications(rocky_toml: &str, setup: impl Fn(&Path)) {
    let tmp = tempfile::tempdir().expect("tempdir");
    let dir = tmp.path();
    let db = dir.join("fixture.duckdb");
    {
        let conn = duckdb::Connection::open(&db).expect("open duckdb");
        conn.execute_batch(SEED_SQL).expect("seed sql");
        conn.execute_batch(LAND_SEED_SQL).expect("land seed sql");
    }
    fs::write(dir.join("rocky.toml"), rocky_toml).expect("write rocky.toml");
    setup(dir);

    let plan = rocky(dir, &["plan", "--dag", "--output", "json"]);
    assert!(plan.status.success(), "plan --dag: {}", describe(&plan));
    let output: serde_json::Value = serde_json::from_slice(&plan.stdout)
        .unwrap_or_else(|e| panic!("plan stdout is not JSON: {e}\n{}", describe(&plan)));
    assert_eq!(
        output["plan_kind"],
        serde_json::json!("run"),
        "{}",
        describe(&plan)
    );
    // Both replication pipelines are previewed.
    let statements = output["statements"].as_array().expect("statements");
    for target in ["staging__orders.orders", "landed__payments.payments"] {
        assert!(
            statements
                .iter()
                .any(|s| s["target"].as_str() == Some(target)),
            "{target} is previewed: {}",
            describe(&plan)
        );
    }
    let plan_id = output["plan_id"].as_str().expect("plan_id").to_string();
    let stored: serde_json::Value = serde_json::from_slice(
        &fs::read(
            dir.join(".rocky")
                .join("plans")
                .join(format!("{plan_id}.json")),
        )
        .expect("read stored plan"),
    )
    .expect("stored plan is JSON");
    assert_eq!(
        stored["payload"]["dag"],
        serde_json::json!(true),
        "the stored plan runs the DAG: {stored}"
    );

    // Nothing ran yet.
    assert_eq!(table_count(&db, "staging__orders", "orders"), 0);
    assert_eq!(table_count(&db, "landed__payments", "payments"), 0);

    let apply = rocky(dir, &["apply", &plan_id, "--output", "json"]);
    assert!(apply.status.success(), "apply: {}", describe(&apply));

    assert_eq!(
        table_count(&db, "staging__orders", "orders"),
        1,
        "ingest ran: {}",
        describe(&apply)
    );
    assert_eq!(
        table_count(&db, "landed__payments", "payments"),
        1,
        "land ran: {}",
        describe(&apply)
    );
}

/// A project of one replication pipeline, and a seed file beside it.
fn one_replication_with_a_seed(dir: &Path) {
    {
        let conn = duckdb::Connection::open(dir.join("fixture.duckdb")).expect("open duckdb");
        conn.execute_batch(SEED_SQL).expect("seed sql");
    }
    let one = TWO_REPLICATIONS_TOML
        .split("[pipeline.land]")
        .next()
        .expect("the ingest pipeline");
    fs::write(dir.join("rocky.toml"), one).expect("write rocky.toml");
    fs::create_dir(dir.join("seeds")).expect("mkdir seeds");
    fs::write(dir.join("seeds/countries.csv"), "id,name\n1,PT\n").expect("write seed csv");
    fs::write(
        dir.join("seeds/countries.toml"),
        "[target]\ncatalog = \"fixture\"\nschema = \"seeds\"\n",
    )
    .expect("write seed toml");
}

/// `rocky plan --dag` must store a run plan; returns its id.
fn plan_dag_run_plan(dir: &Path) -> String {
    let plan = rocky(dir, &["plan", "--dag", "--output", "json"]);
    assert!(plan.status.success(), "plan --dag: {}", describe(&plan));
    let output: serde_json::Value = serde_json::from_slice(&plan.stdout)
        .unwrap_or_else(|e| panic!("plan stdout is not JSON: {e}\n{}", describe(&plan)));
    assert_eq!(
        output["plan_kind"],
        serde_json::json!("run"),
        "{}",
        describe(&plan)
    );
    output["plan_id"].as_str().expect("plan_id").to_string()
}

/// #3138 review: a project of one replication pipeline also has a DAG, its
/// seeds included. A replication plan loads no seed, so `--dag` stores a run
/// plan, with or without a `models/` directory the DAG never reads.
#[test]
fn plan_dag_on_one_replication_pipeline_applies_its_seeds() {
    for with_models in [false, true] {
        let tmp = tempfile::tempdir().expect("tempdir");
        let dir = tmp.path();
        let db = dir.join("fixture.duckdb");
        one_replication_with_a_seed(dir);
        if with_models {
            fs::create_dir(dir.join("models")).expect("mkdir models");
            fs::write(dir.join("models/stg_orders.sql"), MODEL_SQL).expect("write model sql");
            fs::write(dir.join("models/stg_orders.toml"), MODEL_TOML).expect("write model toml");
        }

        let plan_id = plan_dag_run_plan(dir);
        let apply = rocky(dir, &["apply", &plan_id, "--output", "json"]);
        assert!(apply.status.success(), "apply: {}", describe(&apply));

        for (schema, table, count) in [
            ("staging__orders", "orders", 1),
            ("seeds", "countries", 1),
            ("staging", "stg_orders", 0),
        ] {
            assert_eq!(
                table_count(&db, schema, table),
                count,
                "{schema}.{table}, models/ present: {with_models}: {}",
                describe(&apply)
            );
        }
    }
}

/// The apply of such a plan loads the seeds the plan was made with. A seed
/// edited, or added, after the plan refuses it before any write.
#[test]
fn apply_refuses_a_one_pipeline_dag_plan_whose_seeds_changed() {
    for file in ["seeds/countries.csv", "seeds/cities.csv"] {
        let tmp = tempfile::tempdir().expect("tempdir");
        let dir = tmp.path();
        let db = dir.join("fixture.duckdb");
        one_replication_with_a_seed(dir);

        let plan_id = plan_dag_run_plan(dir);
        fs::write(dir.join(file), "id,name\n2,ES\n").expect("change the seeds");

        let apply = rocky(dir, &["apply", &plan_id, "--output", "json"]);
        assert!(!apply.status.success(), "{file}: {}", describe(&apply));
        assert!(
            String::from_utf8_lossy(&apply.stderr).contains("plan_models_changed"),
            "{file}: {}",
            describe(&apply)
        );
        assert_eq!(table_count(&db, "staging__orders", "orders"), 0, "{file}");
        assert_eq!(table_count(&db, "seeds", "countries"), 0, "{file}");
    }
}

/// #3138 review: with no transformation pipeline the DAG reads no model, so a
/// file in `models/` that does not parse fails neither the plan nor its apply,
/// as it does not fail `rocky run --dag`.
#[test]
fn plan_dag_on_two_replication_pipelines_ignores_a_broken_models_dir() {
    plan_and_apply_two_replications(TWO_REPLICATIONS_TOML, |dir| {
        let models = dir.join("models");
        fs::create_dir(&models).expect("mkdir models");
        fs::write(models.join("bad.sql"), MODEL_SQL).expect("write model sql");
        fs::write(models.join("bad.toml"), "[target\n").expect("write broken toml");
    });
}

/// A `[pipeline.land]` with a new target schema.
fn move_land_target(dir: &Path) {
    let path = dir.join("rocky.toml");
    let toml = fs::read_to_string(&path).expect("read rocky.toml");
    let edited = toml.replace("landed__{source}", "elsewhere__{source}");
    assert_ne!(toml, edited, "the edit must change the config");
    fs::write(&path, edited).expect("write rocky.toml");
}

fn git(dir: &Path, args: &[&str]) {
    let out = Command::new("git")
        .args(["-c", "user.name=test", "-c", "user.email=test@example.com"])
        .args(["-c", "commit.gpgsign=false"])
        .args(args)
        .current_dir(dir)
        .output()
        .expect("spawn git");
    assert!(out.status.success(), "git {args:?}: {}", describe(&out));
}

/// #3355: an approved `--dag` plan covers the config it was made with. An edit
/// to `rocky.toml` after the approval refuses the apply before any write, also
/// when the project has no transformation pipeline. The unedited config
/// applies.
#[test]
fn apply_refuses_an_approved_dag_plan_whose_config_changed() {
    let transform = "\n[pipeline.transform]\ntype = \"transformation\"\n\n\
                     [pipeline.transform.target]\nadapter = \"default\"\n";
    for (case, extra_toml, models) in [
        ("replication only", "", false),
        ("model files no pipeline runs", "", true),
        ("a transformation pipeline with a model", transform, true),
    ] {
        let tmp = tempfile::tempdir().expect("tempdir");
        let dir = tmp.path();
        let db = dir.join("fixture.duckdb");
        {
            let conn = duckdb::Connection::open(&db).expect("open duckdb");
            conn.execute_batch(SEED_SQL).expect("seed sql");
            conn.execute_batch(LAND_SEED_SQL).expect("land seed sql");
        }
        let config = format!("{TWO_REPLICATIONS_TOML}{extra_toml}");
        fs::write(dir.join("rocky.toml"), &config).expect("write rocky.toml");
        fs::create_dir(dir.join("models")).expect("mkdir models");
        if models {
            fs::write(dir.join("models/stg_orders.sql"), MODEL_SQL).expect("write model sql");
            fs::write(dir.join("models/stg_orders.toml"), MODEL_TOML).expect("write model toml");
        }
        git(dir, &["init", "-q"]);
        git(dir, &["add", "rocky.toml"]);
        git(dir, &["commit", "-qm", "project"]);

        let plan = rocky(
            dir,
            &["plan", "--dag", "--principal", "agent", "--output", "json"],
        );
        assert!(plan.status.success(), "{case}: {}", describe(&plan));
        let output: serde_json::Value = serde_json::from_slice(&plan.stdout).expect("plan JSON");
        let plan_id = output["plan_id"].as_str().expect("plan_id");
        let review = rocky(dir, &["review", plan_id, "--approve", "--output", "json"]);
        assert!(review.status.success(), "{case}: {}", describe(&review));

        move_land_target(dir);
        let apply = rocky(dir, &["apply", plan_id, "--output", "json"]);
        assert!(!apply.status.success(), "{case}: {}", describe(&apply));
        assert!(
            String::from_utf8_lossy(&apply.stderr).contains("plan_config_changed"),
            "{case}: {}",
            describe(&apply)
        );
        for schema in ["elsewhere__payments", "landed__payments"] {
            assert_eq!(table_count(&db, schema, "payments"), 0, "{case}: {schema}");
        }

        fs::write(dir.join("rocky.toml"), &config).expect("restore rocky.toml");
        let apply = rocky(dir, &["apply", plan_id, "--output", "json"]);
        assert!(apply.status.success(), "{case}: {}", describe(&apply));
        assert_eq!(
            table_count(&db, "landed__payments", "payments"),
            1,
            "{case}"
        );
    }
}
