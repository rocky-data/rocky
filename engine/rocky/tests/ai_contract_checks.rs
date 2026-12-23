//! `rocky ai-contract` drafts a contract and its data checks from one profile.
//!
//! Runs the real binary on a DuckDB project against a stub LLM endpoint, so
//! no key and no network are needed.

use std::path::Path;
use std::process::Output;

use wiremock::matchers::method;
use wiremock::{Mock, MockServer, ResponseTemplate};

const CONTRACT: &str = "[[columns]]\nname = \"order_id\"\nnullable = true\n\n\
    [[columns]]\nname = \"status\"\nnullable = true\n\n\
    [rules]\nrequired = [\"order_id\"]\nprotected = [\"order_id\"]\n";

const SIDECAR: &str = "# kept\nname = \"orders_out\"\n\n[target]\ncatalog = \"wh\"\nschema = \"main\"\n\
    table = \"orders\"\n\n[strategy]\ntype = \"merge\"\nunique_key = [\"order_id\"]\n";

async fn llm() -> MockServer {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "content": [{"type": "text", "text": CONTRACT}],
            "model": "test-model",
            "usage": {"input_tokens": 3, "output_tokens": 5},
        })))
        .mount(&server)
        .await;
    server
}

/// A project whose warehouse already holds the model's source and target.
fn project(root: &Path) {
    let db = root.join("wh.duckdb");
    duckdb::Connection::open(&db)
        .unwrap()
        .execute_batch(
            "CREATE TABLE raw_orders AS SELECT i::BIGINT AS order_id, \
             CASE WHEN i % 2 = 0 THEN 'paid' ELSE 'open' END AS status FROM range(40) t(i); \
             CREATE TABLE orders AS SELECT * FROM raw_orders;",
        )
        .unwrap();
    std::fs::write(
        root.join("rocky.toml"),
        "[adapter.wh]\ntype = \"duckdb\"\npath = \"wh.duckdb\"\n\n\
         [pipeline.main]\ntype = \"transformation\"\nmodels = \"models/**\"\n\n\
         [pipeline.main.target]\nadapter = \"wh\"\n",
    )
    .unwrap();
    std::fs::create_dir_all(root.join("models")).unwrap();
}

fn rocky(root: &Path, server: &MockServer, args: &[&str]) -> Output {
    std::process::Command::new(env!("CARGO_BIN_EXE_rocky"))
        .current_dir(root)
        .env("ANTHROPIC_API_KEY", "test-key")
        .env("ROCKY_AI_BASE_URL", server.uri())
        .args(["--config", "rocky.toml"])
        .args(args)
        .output()
        .expect("spawn rocky")
}

fn draft(root: &Path, server: &MockServer, flags: &[&str]) -> serde_json::Value {
    let mut args = vec!["--output", "json", "ai-contract", "orders_out"];
    args.extend(flags);
    let out = rocky(root, server, &args);
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    serde_json::from_slice(&out.stdout).unwrap()
}

/// Every file under `models/`, with its bytes.
fn model_files(root: &Path) -> Vec<(std::path::PathBuf, Vec<u8>)> {
    let mut files = Vec::new();
    let mut dirs = vec![root.join("models")];
    while let Some(dir) = dirs.pop() {
        for entry in std::fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                dirs.push(path);
            } else if path.extension().is_some_and(|e| e == "sql" || e == "toml") {
                files.push((path.clone(), std::fs::read(&path).unwrap()));
            }
        }
    }
    files.sort();
    files
}

/// The model sits in a subdirectory and its name is not its file name, so a
/// file saved at `models/orders_out.contract.toml` would never be read.
#[tokio::test(flavor = "multi_thread")]
async fn save_writes_both_drafts_where_the_loaders_read_them() {
    let server = llm().await;
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    project(root);
    let marts = root.join("models/marts");
    std::fs::create_dir_all(&marts).unwrap();
    std::fs::write(
        marts.join("fct.sql"),
        "SELECT order_id, status FROM main.raw_orders",
    )
    .unwrap();
    std::fs::write(marts.join("fct.toml"), SIDECAR).unwrap();

    // Without `--save`, both drafts are returned and nothing is written.
    let before = model_files(root);
    let printed = draft(root, &server, &["--with-data"]);
    assert_eq!(model_files(root), before);
    let checks = printed["checks_toml"].as_str().unwrap();
    for kind in ["not_null", "unique", "accepted_values"] {
        assert!(checks.contains(&format!("type = \"{kind}\"")), "{checks}");
    }
    assert!(printed.get("saved_checks_path").is_none());
    assert_eq!(server.received_requests().await.unwrap().len(), 1);

    let saved = draft(root, &server, &["--with-data", "--save"]);
    assert_eq!(saved["checks_toml"], printed["checks_toml"]);
    assert!(marts.join("fct.contract.toml").exists());
    let sidecar = std::fs::read_to_string(marts.join("fct.toml")).unwrap();
    assert_eq!(sidecar, format!("{}\n\n{checks}", SIDECAR.trim_end()));

    // The project compiles, and compile reads the saved contract.
    let compile = |root: &Path| rocky(root, &server, &["compile"]).status.success();
    assert!(compile(root));
    let contract = std::fs::read_to_string(marts.join("fct.contract.toml")).unwrap();
    std::fs::write(
        marts.join("fct.contract.toml"),
        "[rules]\nrequired = [\"absent\"]\n",
    )
    .unwrap();
    assert!(!compile(root), "compile must read the file at this path");
    std::fs::write(marts.join("fct.contract.toml"), contract).unwrap();

    // The saved checks run against the table they were drafted from.
    let tested = rocky(
        root,
        &server,
        &["--output", "json", "test", "--declarative"],
    );
    assert!(
        tested.status.success(),
        "{}{}",
        String::from_utf8_lossy(&tested.stdout),
        String::from_utf8_lossy(&tested.stderr)
    );
    let report = String::from_utf8_lossy(&tested.stdout).to_string();
    let report: serde_json::Value = serde_json::from_str(&report).unwrap();
    assert_eq!(report["declarative"]["passed"], 3, "{report:#}");

    // A second save adds nothing.
    let again = draft(root, &server, &["--with-data", "--save"]);
    assert!(again.get("checks_toml").is_none(), "{again:#}");
    assert_eq!(
        std::fs::read_to_string(marts.join("fct.toml")).unwrap(),
        sidecar
    );
}

/// A sidecar would replace the frontmatter, and with it the model's target.
#[tokio::test(flavor = "multi_thread")]
async fn save_creates_no_sidecar_for_a_frontmatter_model() {
    let server = llm().await;
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    project(root);
    std::fs::write(
        root.join("models/orders_out.sql"),
        format!("---toml\n{SIDECAR}---\nSELECT order_id, status FROM main.raw_orders"),
    )
    .unwrap();

    let saved = draft(root, &server, &["--save"]);
    assert!(root.join("models/orders_out.contract.toml").exists());
    assert!(!root.join("models/orders_out.toml").exists());
    assert!(saved["checks_toml"].is_string());
    assert!(saved.get("saved_checks_path").is_none());
    let notes = saved["check_notes"].to_string();
    assert!(notes.contains("the model has no sidecar"), "{notes}");
}

/// A sidecar that cannot take the blocks stops the save before any write. The
/// profile and the AI request are spent by then, so both drafts are printed.
#[tokio::test(flavor = "multi_thread")]
async fn a_sidecar_that_cannot_take_the_checks_saves_nothing() {
    let server = llm().await;
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    project(root);
    std::fs::write(
        root.join("models/orders_out.sql"),
        "SELECT order_id, status FROM main.raw_orders",
    )
    .unwrap();
    std::fs::write(
        root.join("models/orders_out.toml"),
        format!("tests = []\n{SIDECAR}"),
    )
    .unwrap();
    let before = model_files(root);
    let out = rocky(root, &server, &["ai-contract", "orders_out", "--save"]);
    assert!(!out.status.success());
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("nothing was saved"), "{stderr}");
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(stdout.contains("[rules]"), "{stdout}");
    assert!(stdout.contains("[[tests]]"), "{stdout}");
    assert!(!stdout.contains("Wrote:"), "{stdout}");

    let json = ["--output", "json", "ai-contract", "orders_out", "--save"];
    let out = rocky(root, &server, &json);
    assert!(!out.status.success());
    let printed: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert!(printed["contract_toml"].is_string(), "{printed:#}");
    assert!(printed["checks_toml"].is_string(), "{printed:#}");
    assert!(printed.get("saved_path").is_none(), "{printed:#}");
    assert!(printed.get("saved_checks_path").is_none(), "{printed:#}");

    assert_eq!(model_files(root), before);
    assert!(!root.join("models/orders_out.contract.toml").exists());
}

/// The sidecar write runs out of room after the contract is written. A shell
/// file-size limit stands in for a full disk: the sidecar is over it, and
/// every other file is under it.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn a_sidecar_write_that_fails_part_way_changes_no_file() {
    let server = llm().await;
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    project(root);
    std::fs::write(
        root.join("models/orders_out.sql"),
        "SELECT order_id, status FROM main.raw_orders",
    )
    .unwrap();
    let padding = format!("# {}\n", "x".repeat(1022)).repeat(12 * 1024);
    std::fs::write(
        root.join("models/orders_out.toml"),
        format!("{padding}{SIDECAR}"),
    )
    .unwrap();
    std::fs::write(
        root.join("models/orders_out.contract.toml"),
        "[rules]\nrequired = [\"status\"]\n",
    )
    .unwrap();
    let before = model_files(root);

    // 8192 blocks are 4 MiB or 8 MiB: the block size of `ulimit -f` differs
    // between shells. The sidecar is 12 MiB. Ignoring the signal makes the
    // write return an error, as a full disk does.
    let out = std::process::Command::new("sh")
        .args(["-c", "trap '' XFSZ; ulimit -f 8192; exec \"$0\" \"$@\""])
        .arg(env!("CARGO_BIN_EXE_rocky"))
        .args(["--config", "rocky.toml", "ai-contract", "orders_out"])
        .arg("--save")
        .current_dir(root)
        .env("ANTHROPIC_API_KEY", "test-key")
        .env("ROCKY_AI_BASE_URL", server.uri())
        .output()
        .expect("spawn rocky");
    assert!(!out.status.success());
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("nothing was saved: writing"), "{stderr}");
    assert!(stderr.contains("orders_out.toml"), "{stderr}");
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(stdout.contains("[[tests]]"), "{stdout}");
    assert!(model_files(root) == before, "a model file changed");
    let left: Vec<_> = std::fs::read_dir(root.join("models"))
        .unwrap()
        .map(|e| e.unwrap().file_name())
        .filter(|n| n.to_string_lossy().ends_with(".tmp"))
        .collect();
    assert!(left.is_empty(), "{left:?}");
}

/// The bare name of a versioned model is a view whose `file_path` is the
/// version declaration. That file refuses `[[tests]]`, so writing the checks
/// there would stop every later compile.
#[tokio::test(flavor = "multi_thread")]
async fn save_refuses_the_alias_of_a_versioned_model() {
    let server = llm().await;
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    project(root);
    std::fs::write(
        root.join("models/orders_out_v1.sql"),
        "SELECT order_id, status FROM main.raw_orders",
    )
    .unwrap();
    std::fs::write(
        root.join("models/orders_out_v1.toml"),
        "name = \"orders_out_v1\"\n\n[target]\ncatalog = \"wh\"\nschema = \"main\"\n",
    )
    .unwrap();
    std::fs::write(
        root.join("models/orders_out.toml"),
        "# kept\n[[versions]]\nv = 1\n",
    )
    .unwrap();
    duckdb::Connection::open(root.join("wh.duckdb"))
        .unwrap()
        .execute_batch("CREATE VIEW orders_out AS SELECT * FROM raw_orders")
        .unwrap();
    let before = model_files(root);

    // The drafts are readable for the alias, and say where they belong.
    let printed = draft(root, &server, &[]);
    let notes = printed["contract_notes"].to_string();
    assert!(notes.contains("'orders_out_v1'"), "{notes}");
    assert_eq!(server.received_requests().await.unwrap().len(), 1);

    let out = rocky(root, &server, &["ai-contract", "orders_out", "--save"]);
    assert!(!out.status.success());
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("'orders_out_v1'"), "{stderr}");
    // Refused before the AI request.
    assert_eq!(server.received_requests().await.unwrap().len(), 1);
    assert_eq!(model_files(root), before);
    assert!(!root.join("models/orders_out.contract.toml").exists());
    assert!(rocky(root, &server, &["compile"]).status.success());
}

/// The table is left over from an earlier strategy, so its rows are not the
/// model's, and an ephemeral model refuses `[[tests]]` (`E038`). The strategy
/// comes from the directory defaults, which the model's own file does not show.
#[tokio::test(flavor = "multi_thread")]
async fn an_ephemeral_model_with_an_old_table_gets_no_drafts() {
    let server = llm().await;
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    project(root);
    std::fs::write(
        root.join("models/orders_out.sql"),
        "SELECT order_id, status FROM main.raw_orders",
    )
    .unwrap();
    std::fs::write(
        root.join("models/orders_out.toml"),
        "name = \"orders_out\"\n\n[target]\ncatalog = \"wh\"\nschema = \"main\"\n\
         table = \"orders\"\n",
    )
    .unwrap();
    std::fs::write(
        root.join("models/_defaults.toml"),
        "[strategy]\ntype = \"ephemeral\"\n",
    )
    .unwrap();
    let before = model_files(root);

    for args in [
        vec!["ai-contract", "orders_out"],
        vec!["ai-contract", "orders_out", "--save"],
    ] {
        let out = rocky(root, &server, &args);
        assert!(!out.status.success());
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(stderr.contains("is ephemeral"), "{stderr}");
    }
    assert!(server.received_requests().await.unwrap().is_empty());
    assert_eq!(model_files(root), before);
    assert!(!root.join("models/orders_out.contract.toml").exists());
    assert!(rocky(root, &server, &["compile"]).status.success());
}

/// A model may already hold a filtered test on a column that gets a drafted
/// one. The saved sidecar must still give a graph `rocky dag` can order.
#[tokio::test(flavor = "multi_thread")]
async fn a_check_beside_a_filtered_test_keeps_the_dag_readable() {
    let server = llm().await;
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    project(root);
    std::fs::write(
        root.join("models/orders_out.sql"),
        "SELECT order_id, status FROM main.raw_orders",
    )
    .unwrap();
    std::fs::write(
        root.join("models/orders_out.toml"),
        format!(
            "{SIDECAR}\n[[tests]]\ntype = \"not_null\"\ncolumn = \"order_id\"\n\
             filter = \"order_id > 5\"\n"
        ),
    )
    .unwrap();

    let saved = draft(root, &server, &["--save"]);
    let checks = saved["checks_toml"].as_str().unwrap();
    assert!(checks.contains("type = \"not_null\""), "{checks}");
    let out = rocky(root, &server, &["dag"]);
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
}

/// A contract in the project's `contracts/` directory wins. That is a note
/// about the contract, not about the checks.
#[tokio::test(flavor = "multi_thread")]
async fn a_project_contract_that_wins_is_a_contract_note() {
    let server = llm().await;
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    project(root);
    std::fs::write(
        root.join("models/orders_out.sql"),
        "SELECT order_id, status FROM main.raw_orders",
    )
    .unwrap();
    std::fs::write(root.join("models/orders_out.toml"), SIDECAR).unwrap();
    std::fs::create_dir(root.join("contracts")).unwrap();
    std::fs::write(
        root.join("contracts/orders_out.contract.toml"),
        "[rules]\nrequired = [\"order_id\"]\n",
    )
    .unwrap();

    let printed = draft(root, &server, &[]);
    let notes = printed["contract_notes"].to_string();
    assert!(notes.contains("orders_out.contract.toml"), "{notes}");
    let check_notes = printed["check_notes"].to_string();
    assert!(!check_notes.contains("contract.toml"), "{check_notes}");
}
