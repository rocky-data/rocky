//! A promote that cannot read its base suggests a flag. The flag must be one
//! that the command accepts (#3374).
//!
//! `rocky plan promote` and `rocky branch promote` share the breaking-change
//! gate, but the first takes `--base` and the second `--base-ref`. Each test
//! takes the flag from the error itself and runs the command with it.

use std::fs;
use std::path::Path;
use std::process::{Command, Output};

const ROCKY_TOML: &str = r#"
[adapter]
type = "duckdb"
path = "warehouse.duckdb"

[pipeline.t]
type = "transformation"
models = "models/**"

[pipeline.t.target]
adapter = "default"

[pipeline.t.target.governance]
auto_create_schemas = true
"#;

const MODEL_TOML: &str = r#"name = "fct"

[strategy]
type = "full_refresh"

[target]
catalog = "warehouse"
schema = "marts"
table = "fct"
"#;

fn git(dir: &Path, args: &[&str]) {
    let status = Command::new("git")
        .args(args)
        .current_dir(dir)
        .status()
        .expect("run git");
    assert!(status.success(), "git {args:?} failed");
}

fn rocky(dir: &Path, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_rocky"))
        .arg("-c")
        .arg(dir.join("rocky.toml"))
        .args(args)
        .current_dir(dir)
        .env("RUST_LOG", "error")
        .output()
        .expect("spawn rocky")
}

fn assert_ok(out: &Output, what: &str) {
    assert!(
        out.status.success(),
        "{what} failed.\n--- stdout ---\n{}\n--- stderr ---\n{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
}

/// A project in a git repository whose only branch is `trunk`, with a Rocky
/// branch `b` that has run. The default base, `main`, names no commit.
fn project_without_main(dir: &Path) {
    duckdb::Connection::open(dir.join("warehouse.duckdb"))
        .expect("open duckdb")
        .execute_batch("CREATE SCHEMA marts")
        .expect("create the production schema");
    fs::write(dir.join("rocky.toml"), ROCKY_TOML).expect("write rocky.toml");
    let models = dir.join("models");
    fs::create_dir(&models).expect("mkdir models");
    fs::write(models.join("fct.sql"), "SELECT 1 AS id\n").expect("write model sql");
    fs::write(models.join("fct.toml"), MODEL_TOML).expect("write model toml");

    git(dir, &["init", "-q", "."]);
    git(dir, &["symbolic-ref", "HEAD", "refs/heads/trunk"]);
    git(dir, &["config", "user.email", "test@rocky.invalid"]);
    git(dir, &["config", "user.name", "Rocky Test"]);
    git(dir, &["add", "rocky.toml", "models"]);
    git(dir, &["commit", "-q", "-m", "base"]);

    assert_ok(&rocky(dir, &["branch", "create", "b"]), "branch create");
    assert_ok(&rocky(dir, &["run", "--branch", "b"]), "run --branch");
}

/// The flag in "pass a `<flag>` that names a commit".
fn suggested_flag(stderr: &str) -> String {
    // The error may wrap over several lines.
    let text = stderr.split_whitespace().collect::<Vec<_>>().join(" ");
    let (_, rest) = text
        .split_once("pass a `")
        .unwrap_or_else(|| panic!("the error suggests no flag: {stderr}"));
    let (flag, _) = rest.split_once('`').expect("a closing backtick");
    flag.to_string()
}

/// Run `command` with the missing default base, then again with the flag that
/// its error suggests.
fn follow_the_suggestion(command: &[&str], expected_flag: &str) {
    let tmp = tempfile::tempdir().expect("tempdir");
    let dir = tmp.path();
    project_without_main(dir);

    let refused = rocky(dir, command);
    let stderr = String::from_utf8_lossy(&refused.stderr);
    assert!(!refused.status.success(), "a missing base must refuse");
    assert!(
        stderr.contains("base ref 'main' does not name a commit"),
        "refused for another reason: {stderr}"
    );
    let flag = suggested_flag(&stderr);
    assert_eq!(flag, expected_flag, "{stderr}");

    let mut again = command.to_vec();
    again.extend([flag.as_str(), "trunk"]);
    assert_ok(&rocky(dir, &again), &format!("{again:?}"));

    // The help names the same flag, both as an option and in its text.
    let mut help = command[..2].to_vec();
    help.push("--help");
    let out = rocky(dir, &help);
    assert_ok(&out, "--help");
    let text = String::from_utf8_lossy(&out.stdout);
    assert!(text.contains(&format!("`{flag}`")), "{text}");
    assert!(text.contains(&format!("{flag} <")), "{text}");
}

#[test]
fn plan_promote_suggests_a_flag_it_accepts() {
    follow_the_suggestion(&["plan", "promote", "b"], "--base");
}

#[test]
fn branch_promote_suggests_a_flag_it_accepts() {
    follow_the_suggestion(&["branch", "promote", "b"], "--base-ref");
}
