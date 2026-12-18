//! #2933: a `rocky plan --dag` plan checks a contract on an external source as
//! `rocky run --dag` does. Each transformation pipeline describes the sources
//! its contracts need on its own target warehouse.
//!
//! The project has two warehouses, `wh` and `other`. Each holds a table
//! `ext.customers (customer_id BIGINT)`; one declares the column NOT NULL and
//! the other does not. Pipeline `silver` runs `models/silver_*.sql` on `wh`,
//! and pipeline `gold` runs `models/gold_*.sql` on `other`. Both models read
//! `SELECT customer_id FROM ext.customers`. No source has a schema-cache
//! entry, so only a describe can show NOT NULL.

#![cfg(feature = "duckdb")]

use std::path::{Path, PathBuf};

use rocky_cli::commands::plan::PlanRunOptions;
use rocky_cli::commands::plan_cost::CostEstimateMode;
use rocky_core::traits::WarehouseAdapter;
use rocky_duckdb::adapter::DuckDbWarehouseAdapter;

/// Create `db` with `ext.customers.customer_id` declared `null` (`"NOT NULL"`
/// or `""`). `orders` also creates the replication source the plan discovers.
async fn seed(db: &Path, null: &str, orders: bool) {
    let a = DuckDbWarehouseAdapter::open(db).expect("open db");
    let customers = format!("CREATE TABLE ext.customers (customer_id BIGINT {null})");
    let mut sql = vec![
        "CREATE SCHEMA ext",
        customers.as_str(),
        "INSERT INTO ext.customers VALUES (10)",
    ];
    if orders {
        sql.extend([
            "CREATE SCHEMA raw__orders",
            "CREATE TABLE raw__orders.orders (order_id INTEGER NOT NULL)",
            "INSERT INTO raw__orders.orders VALUES (1)",
        ]);
    }
    for statement in sql {
        a.execute_statement(statement).await.expect(statement);
    }
}

/// Write the project under `root`. `wh_null` and `other_null` declare the
/// column on each warehouse; `contracts` lists the models that carry a
/// `nullable = false` contract on `customer_id`.
async fn project(root: &Path, wh_null: &str, other_null: &str, contracts: &[&str]) -> PathBuf {
    let wh = root.join("wh.duckdb");
    let other = root.join("other.duckdb");
    seed(&wh, wh_null, true).await;
    seed(&other, other_null, false).await;
    let config = root.join("rocky.toml");
    std::fs::write(
        &config,
        format!(
            r#"
[adapter.wh]
type = "duckdb"
path = "{wh}"

[adapter.other]
type = "duckdb"
path = "{other}"

[pipeline.rep]
strategy = "full_refresh"

[pipeline.rep.source.discovery]
adapter = "wh"

[pipeline.rep.source.schema_pattern]
prefix = "raw__"
separator = "__"
components = ["source"]

[pipeline.rep.target]
adapter = "wh"
catalog_template = "wh"
schema_template = "staging__{{source}}"

[pipeline.rep.target.governance]
auto_create_schemas = true

[pipeline.rep.checks]
row_count = false
column_match = false

[pipeline.silver]
type = "transformation"
models = "models/silver_*.sql"

[pipeline.silver.target]
adapter = "wh"

[pipeline.gold]
type = "transformation"
models = "models/gold_*.sql"

[pipeline.gold.target]
adapter = "other"
"#,
            wh = wh.display(),
            other = other.display(),
        ),
    )
    .expect("config");
    let models = root.join("models");
    std::fs::create_dir_all(&models).expect("models dir");
    for (name, catalog) in [("silver_fct", "wh"), ("gold_fct", "other")] {
        std::fs::write(
            models.join(format!("{name}.sql")),
            "SELECT customer_id FROM ext.customers\n",
        )
        .expect("model sql");
        std::fs::write(
            models.join(format!("{name}.toml")),
            format!(
                "name = \"{name}\"\n\n[strategy]\ntype = \"full_refresh\"\n\n\
                 [target]\ncatalog = \"{catalog}\"\nschema = \"main\"\ntable = \"{name}\"\n"
            ),
        )
        .expect("model toml");
    }
    let contracts_dir = root.join("contracts");
    std::fs::create_dir_all(&contracts_dir).expect("contracts dir");
    for name in contracts {
        std::fs::write(
            contracts_dir.join(format!("{name}.contract.toml")),
            "[[columns]]\nname = \"customer_id\"\nnullable = false\n",
        )
        .expect("contract");
    }
    config
}

/// Run `rocky plan --dag`, the shape the CLI accepts (`--pipeline`,
/// `--filter` and `--models` conflict with `--dag`), and return the saved
/// plan, or the refusal. The project has three pipelines; the plan names none.
async fn dag_plan(root: &Path, config: &Path) -> Result<serde_json::Value, String> {
    let options = PlanRunOptions {
        dag: true,
        ..Default::default()
    };
    rocky_cli::commands::plan::plan(
        config,
        None,
        None,
        None,
        &options,
        false,
        "main",
        &root.join("state.redb"),
        CostEstimateMode::Heuristic,
        true,
    )
    .await
    .map_err(|e| format!("{e:#}"))?;
    let plans = root.join(".rocky").join("plans");
    let files: Vec<PathBuf> = std::fs::read_dir(&plans)
        .expect("plans dir")
        .map(|entry| entry.expect("entry").path())
        .filter(|path| path.extension().is_some_and(|ext| ext == "json"))
        .collect();
    assert_eq!(files.len(), 1, "expected one saved plan, found {files:?}");
    Ok(
        serde_json::from_str(&std::fs::read_to_string(&files[0]).expect("read plan"))
            .expect("json"),
    )
}

/// One test, because the plan is written under the current directory and
/// `cargo test` runs the tests of a file as threads of one process.
#[tokio::test]
async fn a_dag_plan_describes_each_pipelines_sources_on_its_own_warehouse() {
    // `silver` runs on `wh`, where the column is NOT NULL. `rocky run --dag`
    // describes it there and accepts the contract, so the plan must too.
    // Before #2933 the plan described nothing and refused with `E012`.
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().canonicalize().expect("canonical root");
    std::env::set_current_dir(&root).expect("cwd");
    let config = project(&root, "NOT NULL", "", &["silver_fct"]).await;
    let plan = dag_plan(&root, &config)
        .await
        .unwrap_or_else(|e| panic!("a NOT NULL source on silver's warehouse is planned: {e}"));
    // The saved plan is one `rocky apply` accepts: a DAG plan with no
    // pipeline, filter or models selector.
    assert_eq!(plan["payload"]["dag"], serde_json::json!(true), "{plan}");
    for field in ["pipeline", "filter", "models_dir"] {
        assert!(
            plan["payload"][field].is_null(),
            "a --dag plan stores no {field}: {plan}"
        );
    }
    let capabilities = &plan["payload"]["policy_capabilities"];
    assert_eq!(
        capabilities["described_source_schemas"]["ext.customers"][0]["nullable"],
        serde_json::json!(false),
        "the plan stores the source as `wh` describes it: {capabilities}"
    );

    // `gold` runs on `other`, which is not the warehouse of the plan's
    // replication pipeline. Its column is NOT NULL there and nullable on `wh`.
    // The plan must describe it on `other`.
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().canonicalize().expect("canonical root");
    std::env::set_current_dir(&root).expect("cwd");
    let config = project(&root, "", "NOT NULL", &["gold_fct"]).await;
    dag_plan(&root, &config)
        .await
        .unwrap_or_else(|e| panic!("a NOT NULL source on gold's warehouse is planned: {e}"));

    // Both models carry the contract. The column is NOT NULL on `wh` only, so
    // `gold` keeps its `E012` and `silver` does not. A describe on one
    // pipeline's warehouse never settles another pipeline's model.
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().canonicalize().expect("canonical root");
    std::env::set_current_dir(&root).expect("cwd");
    let config = project(&root, "NOT NULL", "", &["silver_fct", "gold_fct"]).await;
    let refusal = match dag_plan(&root, &config).await {
        Ok(plan) => panic!("gold's nullable source must keep its E012; saved {plan}"),
        Err(e) => e,
    };
    assert!(
        refusal.contains("gold_fct: [E012]"),
        "gold is refused with E012: {refusal}"
    );
    assert!(
        !refusal.contains("silver_fct"),
        "silver is not refused: {refusal}"
    );

    // A silver model that reads gold's model (#2948 review). `gold_fct` reads
    // `ext.customers` on `other`, where it is nullable. `rocky run --dag`
    // compiles silver's glob only, so `gold_fct` is an unknown upstream there
    // and `silver_b` keeps its `E012`. The plan must not type `gold_fct` from
    // silver's describe on `wh`, where the column is NOT NULL.
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().canonicalize().expect("canonical root");
    std::env::set_current_dir(&root).expect("cwd");
    let config = project(&root, "NOT NULL", "", &["silver_fct", "silver_b"]).await;
    let models = root.join("models");
    std::fs::write(
        models.join("silver_b.sql"),
        "SELECT customer_id FROM gold_fct\n",
    )
    .expect("model sql");
    std::fs::write(
        models.join("silver_b.toml"),
        "name = \"silver_b\"\n\n[strategy]\ntype = \"full_refresh\"\n\n\
         [target]\ncatalog = \"wh\"\nschema = \"main\"\ntable = \"silver_b\"\n",
    )
    .expect("model toml");
    let refusal = match dag_plan(&root, &config).await {
        Ok(plan) => {
            panic!("silver_b reads gold's nullable column and must keep its E012; saved {plan}")
        }
        Err(e) => e,
    };
    assert!(
        refusal.contains("silver_b: [E012]"),
        "silver_b is refused with E012: {refusal}"
    );
    assert!(
        !refusal.contains("silver_fct"),
        "silver_fct is still settled by wh's describe: {refusal}"
    );

    // Control: a nullable source on both warehouses keeps silver's `E012`.
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().canonicalize().expect("canonical root");
    std::env::set_current_dir(&root).expect("cwd");
    let config = project(&root, "", "", &["silver_fct"]).await;
    let refusal = match dag_plan(&root, &config).await {
        Ok(plan) => panic!("a nullable source must keep the E012; saved {plan}"),
        Err(e) => e,
    };
    assert!(
        refusal.contains("silver_fct: [E012]"),
        "silver is refused with E012: {refusal}"
    );
}
