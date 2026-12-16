//! The shipped `multi-layer` and `docs-demo` examples compile with no error
//! and no warning, through the real `rocky` binary (#2625).
//!
//! `examples_models_load.rs` only parses every example's models, so it did
//! not catch these two: both parsed, and both failed `rocky compile`. Their
//! fact models joined a second model and then grouped, which left a bare
//! group key ambiguous (`E029`), kept join columns beside the aggregates
//! (`E044`) and repeated output names (`W002`). The `multi-layer` contract
//! also declared three columns NOT NULL that Rocky cannot prove (`E012`).
//!
//! Each example is copied to a temporary directory first, so a compile can
//! never leave a file in the source tree.

use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

fn example_dir(name: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("..")
        .join("examples")
        .join(name)
}

fn copy_dir(from: &Path, to: &Path) {
    fs::create_dir_all(to).unwrap();
    for entry in fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let target = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_dir(&entry.path(), &target);
        } else {
            fs::copy(entry.path(), &target).unwrap();
        }
    }
}

/// Compile a copy of the example with `args` and assert a clean result:
/// exit 0, `has_errors` false, and no diagnostic above info severity.
fn assert_compiles_clean(example: &str, args: &[&str]) {
    let src = example_dir(example);
    assert!(
        src.join("rocky.toml").is_file(),
        "{} has no rocky.toml",
        src.display()
    );
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().join(example);
    copy_dir(&src, &root);

    let output = Command::new(env!("CARGO_BIN_EXE_rocky"))
        .current_dir(&root)
        .env("RUST_LOG", "error")
        .args(["--output", "json", "compile"])
        .args(args)
        .output()
        .expect("spawn rocky");
    let report: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap_or_else(|e| {
        panic!(
            "{example}: stdout is not JSON: {e}\nstdout: {}\nstderr: {}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        )
    });

    let loud: Vec<String> = report["diagnostics"]
        .as_array()
        .expect("diagnostics array")
        .iter()
        .filter(|d| d["severity"] != "Info")
        .map(|d| format!("{} {}: {}", d["severity"], d["code"], d["message"]))
        .collect();
    assert!(
        loud.is_empty(),
        "{example} {args:?}: expected no error or warning, got:\n{}",
        loud.join("\n")
    );
    assert_eq!(
        report["has_errors"], false,
        "{example} {args:?}: has_errors"
    );
    assert!(
        output.status.success(),
        "{example} {args:?}: exit {:?}\nstderr: {}",
        output.status.code(),
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn multi_layer_compiles_clean() {
    assert_compiles_clean("multi-layer", &[]);
}

#[test]
fn multi_layer_compiles_clean_with_its_contracts() {
    assert_compiles_clean("multi-layer", &["--contracts", "contracts/"]);
}

#[test]
fn docs_demo_compiles_clean() {
    assert_compiles_clean("docs-demo", &[]);
}
