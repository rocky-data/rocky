//! #2896: `rocky fulfill` propose (the MCP `propose` tool shares it) and
//! `rocky backfill` write governed plans. Their apply never describes live:
//! it replays the sources the plan described (#2635). Before this fix neither
//! described any source, so a `nullable = false` contract on a NOT NULL
//! external source was refused with `E012`, where `rocky run` and `rocky plan`
//! accept it.
//!
//! The project: one replication pipeline, plus a model
//! `SELECT customer_id FROM ext.customers`. The table `ext.customers` exists
//! in the warehouse and has no schema-cache entry.

#![cfg(feature = "duckdb")]

use std::path::{Path, PathBuf};

use rocky_cli::commands::fulfill_api::{
    ProposeError, ProposeOutcome, ProposeRequest, propose_governed_run_plan,
};
use rocky_core::config::{PolicyPrincipal, PrincipalRef};
use rocky_core::traits::WarehouseAdapter;
use rocky_duckdb::adapter::DuckDbWarehouseAdapter;

const NOT_NULL_CONTRACT: &str = "[[columns]]\nname = \"customer_id\"\nnullable = false\n";

/// Write the project under `root`. When `source_null` is `Some`, seed the
/// warehouse with `ext.customers.customer_id` declared that way; when `None`,
/// leave the warehouse file absent.
async fn project(root: &Path, source_null: Option<&str>) -> (PathBuf, PathBuf) {
    let db = root.join("wh.duckdb");
    if let Some(source_null) = source_null {
        let a = DuckDbWarehouseAdapter::open(&db).expect("open db");
        let customers = format!("CREATE TABLE ext.customers (customer_id BIGINT {source_null})");
        for sql in [
            "CREATE SCHEMA ext",
            customers.as_str(),
            "INSERT INTO ext.customers VALUES (10)",
        ] {
            a.execute_statement(sql).await.expect(sql);
        }
    }
    let config = root.join("rocky.toml");
    std::fs::write(
        &config,
        format!(
            r#"
[adapter]
type = "duckdb"
path = "{db}"

[pipeline.rep]
strategy = "full_refresh"

[pipeline.rep.source.discovery]
adapter = "default"

[pipeline.rep.source.schema_pattern]
prefix = "raw__"
separator = "__"
components = ["source"]

[pipeline.rep.target]
catalog_template = "wh"
schema_template = "staging__{{source}}"

[pipeline.rep.checks]
row_count = false
column_match = false
"#,
            db = db.display()
        ),
    )
    .expect("config");
    let models = root.join("models");
    std::fs::create_dir_all(&models).expect("models dir");
    std::fs::write(
        models.join("fct.sql"),
        "SELECT customer_id FROM ext.customers\n",
    )
    .expect("model sql");
    std::fs::write(
        models.join("fct.toml"),
        "name = \"fct\"\n\n[strategy]\ntype = \"full_refresh\"\n\n\
         [target]\ncatalog = \"wh\"\nschema = \"main\"\ntable = \"fct\"\n",
    )
    .expect("model toml");
    let contracts = root.join("contracts");
    std::fs::create_dir_all(&contracts).expect("contracts dir");
    std::fs::write(contracts.join("fct.contract.toml"), NOT_NULL_CONTRACT).expect("contract");
    (config, models)
}

/// A contract that names a type the `BIGINT` source column does not have.
/// The cache cannot check it (`I003`); the describe can, and must refuse it
/// with `E011`. It has no `nullable = false`, so it raises no `E012`: without
/// the describe it compiles clean and the plan is saved (#2934).
const WRONG_TYPE_CONTRACT: &str = "[[columns]]\nname = \"customer_id\"\ntype = \"STRING\"\n";

/// Seed the schema cache in `state` with `ext.customers.customer_id` as
/// `data_type`, NOT NULL, as `rocky discover --with-schemas` would.
fn warm_cache(state: &Path, data_type: &str) {
    use rocky_core::schema_cache::{SchemaCacheEntry, StoredColumn, schema_cache_key};
    let store = rocky_core::state::StateStore::open(state).expect("open state");
    store
        .write_schema_cache_entry(
            &schema_cache_key("wh", "ext", "customers"),
            &SchemaCacheEntry {
                columns: vec![StoredColumn {
                    name: "customer_id".into(),
                    data_type: data_type.into(),
                    nullable: false,
                }],
                cached_at: chrono::Utc::now(),
            },
        )
        .expect("write cache entry");
}

/// No plan is saved under `root`.
fn no_plan_saved(root: &Path) -> bool {
    let plans = root.join(".rocky").join("plans");
    !plans.exists()
        || std::fs::read_dir(&plans)
            .expect("plans dir")
            .next()
            .is_none()
}

/// The id of the one plan saved under `root`.
fn saved_plan_id(root: &Path) -> String {
    let plans = root.join(".rocky").join("plans");
    let ids: Vec<String> = std::fs::read_dir(&plans)
        .expect("plans dir")
        .filter_map(|e| {
            let name = e.ok()?.file_name().into_string().ok()?;
            name.strip_suffix(".json").map(str::to_string)
        })
        .collect();
    assert_eq!(ids.len(), 1, "expected one saved plan: {ids:?}");
    ids[0].clone()
}

/// Whether `main.fct` exists in the project's warehouse.
async fn fct_exists(root: &Path) -> bool {
    let a = DuckDbWarehouseAdapter::open(&root.join("wh.duckdb")).expect("reopen db");
    let rows = a
        .execute_query(
            "SELECT count(*) FROM information_schema.tables \
             WHERE table_schema = 'main' AND table_name = 'fct'",
        )
        .await
        .expect("query");
    rows.rows[0][0].as_i64() == Some(1) || rows.rows[0][0].as_str() == Some("1")
}

/// Replace the contract that `project` wrote.
fn write_contract(root: &Path, contract: &str) {
    std::fs::write(root.join("contracts").join("fct.contract.toml"), contract).expect("contract");
}

async fn propose(
    root: &Path,
    config: &Path,
    models: &Path,
    model: Option<&str>,
) -> Result<ProposeOutcome, ProposeError> {
    propose_governed_run_plan(ProposeRequest {
        root,
        config_path: config,
        models_dir: models,
        state_path: &root.join("state.redb"),
        model: model.map(str::to_string),
        product: None,
        idempotency_key: None,
        actor: &PrincipalRef::unnamed(),
    })
    .await
}

/// The `policy_capabilities` of the one plan saved under `root`.
fn saved_capabilities(root: &Path) -> serde_json::Value {
    let plans = root.join(".rocky").join("plans");
    let files: Vec<PathBuf> = std::fs::read_dir(&plans)
        .expect("plans dir")
        .map(|e| e.expect("entry").path())
        .filter(|p| p.extension().is_some_and(|x| x == "json"))
        .collect();
    assert_eq!(files.len(), 1, "expected one saved plan: {files:?}");
    let plan: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&files[0]).expect("read plan"))
            .expect("plan json");
    plan["payload"]["policy_capabilities"].clone()
}

/// A NOT NULL source satisfies the contract: the propose describes it on the
/// warehouse its apply runs on, saves the plan, and stores the described
/// source for the apply to replay. Both a whole-project and a `--model`
/// propose, which resolve the adapter by different paths.
#[tokio::test]
async fn propose_describes_a_not_null_source() {
    for model in [None, Some("fct")] {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().canonicalize().expect("root");
        let (config, models) = project(&root, Some("NOT NULL")).await;
        let outcome = propose(&root, &config, &models, model)
            .await
            .unwrap_or_else(|e| panic!("{model:?}: the propose must accept the contract: {e:?}"));
        assert!(
            matches!(outcome, ProposeOutcome::Written { .. }),
            "{model:?}: the plan is written"
        );
        let capabilities = saved_capabilities(&root);
        assert_eq!(
            capabilities["described_source_schemas"]["ext.customers"][0]["nullable"],
            serde_json::json!(false),
            "{model:?}: the plan stores the described source: {capabilities}"
        );
    }
}

/// Control: a nullable source keeps the `E012`, so the propose refuses.
#[tokio::test]
async fn propose_keeps_e012_on_a_nullable_source() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().canonicalize().expect("root");
    let (config, models) = project(&root, Some("")).await;
    match propose(&root, &config, &models, None).await {
        Err(ProposeError::Compile(message)) => {
            assert!(message.contains("E012"), "refused with E012: {message}");
        }
        other => panic!("a nullable source must keep the E012: {other:?}"),
    }
}

/// A described source whose type differs from the contract type is refused
/// with `E011`, and no plan is saved. Before #2896 the cache left the type
/// unchecked (`I003`) and only the `E012` refused.
#[tokio::test]
async fn propose_refuses_a_contract_type_the_described_source_lacks() {
    for model in [None, Some("fct")] {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().canonicalize().expect("root");
        let (config, models) = project(&root, Some("NOT NULL")).await;
        write_contract(&root, WRONG_TYPE_CONTRACT);
        match propose(&root, &config, &models, model).await {
            Err(ProposeError::Compile(message)) => {
                assert!(
                    message.contains("E011"),
                    "{model:?}: refused with E011: {message}"
                );
                assert!(
                    !message.contains("E012"),
                    "{model:?}: the NOT NULL source clears the E012: {message}"
                );
            }
            other => panic!("{model:?}: a wrong contract type must refuse with E011: {other:?}"),
        }
        assert!(
            !root.join(".rocky").join("plans").exists()
                || std::fs::read_dir(root.join(".rocky").join("plans"))
                    .expect("plans dir")
                    .next()
                    .is_none(),
            "{model:?}: no plan is saved"
        );
    }
}

/// A warehouse that cannot be opened read-only describes nothing: the propose
/// keeps its cache-only `E012`, as before #2896, and never creates the
/// warehouse file.
#[tokio::test]
async fn propose_without_a_warehouse_keeps_e012_and_creates_nothing() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().canonicalize().expect("root");
    let (config, models) = project(&root, None).await;
    match propose(&root, &config, &models, None).await {
        Err(ProposeError::Compile(message)) => {
            assert!(message.contains("E012"), "refused with E012: {message}");
        }
        other => panic!("no warehouse must keep the E012: {other:?}"),
    }
    assert!(
        !root.join("wh.duckdb").exists(),
        "the describe must not create the warehouse"
    );
}

/// The steps that write under the current directory, in one test because
/// `cargo test` runs the tests of a file as threads of one process:
/// `run_backfill` writes its plan there, and `run_apply` and `run_review`
/// resolve the project root from it. Each step is boxed: the apply futures
/// are large, and five of them inline overflow the test thread's stack.
#[tokio::test]
async fn current_directory_round_trips() {
    Box::pin(backfill_describes_a_not_null_source()).await;
    Box::pin(backfill_refuses_a_contract_type_the_described_source_lacks()).await;
    Box::pin(backfill_reads_a_warm_schema_cache()).await;
    Box::pin(propose_then_apply_writes_the_model()).await;
    Box::pin(backfill_then_apply_writes_the_model()).await;
}

/// Run `rocky backfill fct` on the project under `root`.
async fn backfill(config: &Path, models: &Path, root: &Path) -> anyhow::Result<()> {
    std::env::set_current_dir(root).expect("cd");
    rocky_cli::commands::run_backfill(
        config,
        &root.join("state.redb"),
        models,
        &["fct".to_string()],
        false,
        None,
        None,
        false,
        &PrincipalRef::unnamed(),
        true,
    )
    .await
}

/// Run `rocky review <plan_id> --approve` as a human on the project under
/// `root`.
async fn approve(config: &Path, root: &Path, plan_id: &str) {
    std::env::set_current_dir(root).expect("cd");
    rocky_cli::commands::run_review(
        config,
        &root.join("state.redb"),
        plan_id,
        "main",
        Some(rocky_cli::commands::ApprovalContext {
            actor: PrincipalRef::unnamed(),
            principal: PolicyPrincipal::Human,
        }),
        true,
    )
    .await
    .unwrap_or_else(|e| panic!("the review approves {plan_id}: {e:#}"));
}

/// Run `rocky apply <plan_id>` as an agent on the project under `root`.
async fn apply(config: &Path, root: &Path, plan_id: &str) -> anyhow::Result<()> {
    std::env::set_current_dir(root).expect("cd");
    rocky_cli::commands::apply::run_apply(
        config,
        plan_id,
        &root.join("state.redb"),
        PolicyPrincipal::Agent,
        &PrincipalRef::unnamed(),
        None,
        true,
    )
    .await
    .map(|_| ())
}

/// `rocky backfill` describes the source on the warehouse its apply runs on,
/// saves the plan, and stores the described source. A nullable source keeps
/// the `E012` refusal.
async fn backfill_describes_a_not_null_source() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().canonicalize().expect("root");
    let (config, models) = project(&root, Some("NOT NULL")).await;
    backfill(&config, &models, &root)
        .await
        .expect("the backfill must accept the contract");
    let capabilities = saved_capabilities(&root);
    assert_eq!(
        capabilities["described_source_schemas"]["ext.customers"][0]["nullable"],
        serde_json::json!(false),
        "the backfill plan stores the described source: {capabilities}"
    );

    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().canonicalize().expect("root");
    let (config, models) = project(&root, Some("")).await;
    let error = backfill(&config, &models, &root)
        .await
        .expect_err("a nullable source must keep the E012");
    assert!(
        format!("{error:#}").contains("E012 (fct)"),
        "refused on the E012: {error:#}"
    );
    assert!(no_plan_saved(&root), "no plan is saved on the E012");
}

/// A contract type the described source lacks is refused with `E011` and no
/// plan is saved. The contract has no `nullable = false`, so without the
/// describe the type stays unchecked (`I003`) and the plan is saved.
async fn backfill_refuses_a_contract_type_the_described_source_lacks() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().canonicalize().expect("root");
    let (config, models) = project(&root, Some("NOT NULL")).await;
    write_contract(&root, WRONG_TYPE_CONTRACT);
    let error = backfill(&config, &models, &root)
        .await
        .expect_err("a contract type the source lacks must refuse with E011");
    let error = format!("{error:#}");
    assert!(
        error.contains("1 compile error(s) in its model scope: E011 (fct)"),
        "refused on the one E011: {error}"
    );
    assert!(no_plan_saved(&root), "no plan is saved on the E011");
}

/// `rocky backfill` reads the schema cache. With no warehouse to describe, a
/// warm cache entry alone settles the contract: a NOT NULL entry clears the
/// `E012`, and a cached type the contract does not name is an `E011` that
/// refuses the backfill. Before #2914 the backfill held the state store open,
/// its own cache load failed with `Busy`, and the source looked unknown.
async fn backfill_reads_a_warm_schema_cache() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().canonicalize().expect("root");
    let (config, models) = project(&root, None).await;
    warm_cache(&root.join("state.redb"), "BIGINT");
    backfill(&config, &models, &root)
        .await
        .expect("a NOT NULL cache entry must clear the E012");
    assert!(
        !root.join("wh.duckdb").exists(),
        "the cache settles the contract without opening the warehouse"
    );

    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().canonicalize().expect("root");
    let (config, models) = project(&root, None).await;
    warm_cache(&root.join("state.redb"), "BIGINT");
    write_contract(&root, WRONG_TYPE_CONTRACT);
    let error = backfill(&config, &models, &root)
        .await
        .expect_err("a cached type the contract does not name must refuse with E011");
    assert!(
        format!("{error:#}").contains("E011 (fct)"),
        "refused on the E011 from the cache: {error:#}"
    );
    assert!(no_plan_saved(&root), "no plan is saved on the E011");
}

/// Propose to apply: an AI-authored `--model fct` plan on a NOT NULL source
/// is saved, and
/// once reviewed the agent's apply replays the described source and writes
/// the model.
async fn propose_then_apply_writes_the_model() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().canonicalize().expect("root");
    let (config, models) = project(&root, Some("NOT NULL")).await;
    let outcome = propose(&root, &config, &models, Some("fct"))
        .await
        .expect("the propose must accept the contract");
    let ProposeOutcome::Written { plan_id, .. } = outcome else {
        panic!("the plan is written: {outcome:?}");
    };
    approve(&config, &root, &plan_id).await;
    apply(&config, &root, &plan_id)
        .await
        .unwrap_or_else(|e| panic!("the agent's apply must replay the described source: {e:#}"));
    assert!(fct_exists(&root).await, "the apply writes the model");
}

/// Backfill to apply: a reviewed backfill plan on a NOT NULL source replays
/// the described source and writes the model.
async fn backfill_then_apply_writes_the_model() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().canonicalize().expect("root");
    let (config, models) = project(&root, Some("NOT NULL")).await;
    backfill(&config, &models, &root)
        .await
        .expect("the backfill must accept the contract");
    let plan_id = saved_plan_id(&root);
    approve(&config, &root, &plan_id).await;
    apply(&config, &root, &plan_id)
        .await
        .unwrap_or_else(|e| panic!("the apply must replay the described source: {e:#}"));
    assert!(fct_exists(&root).await, "the apply writes the model");
}
