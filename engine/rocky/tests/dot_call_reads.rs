//! DuckDB's `email.upper()` reads the column `email` (#3372), through the real
//! `rocky` binary: a consumer of a dropped producer column fails `rocky
//! compile` with E030 and `rocky lineage` shows the source, while a function
//! in a schema stays clean.

#![cfg(feature = "duckdb")]

use std::path::Path;
use std::process::{Command, Output};

fn write(root: &Path, rel: &str, body: &str) {
    let path = root.join(rel);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(path, body).unwrap();
}

fn rocky(root: &Path, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_rocky"))
        .current_dir(root)
        .args(["--config", "rocky.toml", "--output", "json"])
        .args(args)
        .output()
        .unwrap()
}

fn project(root: &Path, extra: &str) {
    write(
        root,
        "rocky.toml",
        &format!(
            "[adapter]\ntype = \"duckdb\"\npath = \"wh.duckdb\"\n\n[pipeline.p]\n\
             type = \"transformation\"\nmodels = \"models/**\"\n\n\
             [pipeline.p.target.governance]\nauto_create_schemas = true\n{extra}"
        ),
    );
    write(
        root,
        "models/_defaults.toml",
        "[target]\ncatalog = \"wh\"\nschema = \"marts\"\n",
    );
}

#[test]
fn a_dot_call_on_a_dropped_import_column_is_e030() {
    let tmp = tempfile::tempdir().unwrap();
    let producer = tmp.path().join("producer");
    let consumer = tmp.path().join("consumer");
    project(&producer, "");
    write(&producer, "data/seed.sql", "SELECT 1;\n");
    write(&producer, "models/customers.toml", "");
    project(
        &consumer,
        "\n[imports.shop]\npath = \"vendor\"\nsnapshot = \"current.json\"\n\
         baseline = \"baseline.json\"\n",
    );
    std::fs::create_dir_all(consumer.join("vendor")).unwrap();
    for (file, sql) in [
        (
            "baseline.json",
            "SELECT 1 AS id, 'a' AS phone, 'b' AS email",
        ),
        ("current.json", "SELECT 1 AS id, 'a' AS phone"),
    ] {
        write(&producer, "models/customers.sql", sql);
        let path = consumer.join("vendor").join(file);
        let out = rocky(
            &producer,
            &["publish-ir", "--with-seed", "--out", path.to_str().unwrap()],
        );
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
    }
    write(
        &consumer,
        "models/m.toml",
        "[[sources]]\ncatalog = \"wh\"\nschema = \"marts\"\ntable = \"customers\"\n",
    );

    for (sql, reads_email) in [
        (
            "SELECT id, email.upper() AS e FROM wh.marts.customers",
            true,
        ),
        (
            "SELECT c.id FROM wh.marts.customers c WHERE c.email.length() > 3",
            true,
        ),
        (
            "SELECT id, my_schema.my_function(phone) AS e FROM wh.marts.customers",
            false,
        ),
        (
            "SELECT id, db.my_schema.left(phone, 3) AS e FROM wh.marts.customers",
            false,
        ),
        (
            "SELECT id, customers.my_fn(phone) AS e FROM wh.marts.customers",
            false,
        ),
    ] {
        write(&consumer, "models/m.sql", sql);
        let out = rocky(&consumer, &["compile"]);
        let text = String::from_utf8_lossy(&out.stdout);
        assert_eq!(text.contains("\"E030\""), reads_email, "{sql}\n{text}");
        assert_eq!(out.status.success(), !reads_email, "{sql}\n{text}");
    }

    write(
        &consumer,
        "models/m.sql",
        "SELECT id, email.upper() AS e FROM wh.marts.customers",
    );
    let out = rocky(&consumer, &["lineage", "m"]);
    let json: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert!(
        json["edges"]
            .as_array()
            .unwrap()
            .iter()
            .any(|e| { e["source"]["column"] == "email" && e["target"]["column"] == "e" }),
        "{json}"
    );
}
