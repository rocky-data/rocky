//! A project where a source table is spelled like a model (#3061).
//!
//! Model `orders` writes the table `orders_v2`, and the warehouse also has a
//! table `orders`. `src_reader` reads that table. `model_reader` reads
//! `orders_v2`, so it reads model `orders`. Each output that joins edges to
//! nodes by name keeps the second edge and leaves the first one out.
//!
//! Model `counter` reads the table it writes. That table is its own, so its
//! edge onto itself stays.

use std::path::PathBuf;

pub(crate) struct Fixture {
    pub _dir: tempfile::TempDir,
    pub config: PathBuf,
    pub models: PathBuf,
    pub state: PathBuf,
}

pub(crate) fn fixture() -> Fixture {
    let dir = tempfile::tempdir().unwrap();
    let config = dir.path().join("rocky.toml");
    std::fs::write(
        &config,
        "[adapter]\ntype = \"duckdb\"\npath = \"w.duckdb\"\n\n\
         [pipeline.main]\ntype = \"transformation\"\n\n\
         [pipeline.main.target]\nadapter = \"default\"\n",
    )
    .unwrap();
    let models = dir.path().join("models");
    std::fs::create_dir(&models).unwrap();
    for (name, table, sql) in [
        ("orders", "orders_v2", "SELECT id FROM source.raw.ord"),
        (
            "src_reader",
            "src_reader",
            "SELECT id FROM orders WHERE id > 0",
        ),
        ("model_reader", "model_reader", "SELECT id FROM orders_v2"),
        (
            "counter",
            "counter",
            "SELECT n + 1 AS n FROM counter WHERE n > 0",
        ),
    ] {
        std::fs::write(models.join(format!("{name}.sql")), sql).unwrap();
        std::fs::write(
            models.join(format!("{name}.toml")),
            format!(
                "name = \"{name}\"\n[strategy]\ntype = \"full_refresh\"\n\
                 [target]\ncatalog = \"c\"\nschema = \"s\"\ntable = \"{table}\"\n"
            ),
        )
        .unwrap();
    }
    let state = dir.path().join("state.redb");
    Fixture {
        _dir: dir,
        config,
        models,
        state,
    }
}

/// `(source model, target model)` of every edge, sorted, without duplicates.
pub(crate) fn pairs<'a>(edges: impl Iterator<Item = (&'a str, &'a str)>) -> Vec<(String, String)> {
    let set: std::collections::BTreeSet<_> =
        edges.map(|(s, t)| (s.to_string(), t.to_string())).collect();
    set.into_iter().collect()
}

/// What [`pairs`] must give for the whole project: no edge into `src_reader`.
pub(crate) fn expected() -> Vec<(String, String)> {
    [
        ("counter", "counter"),
        ("orders", "model_reader"),
        ("source.raw.ord", "orders"),
    ]
    .map(|(s, t)| (s.to_string(), t.to_string()))
    .to_vec()
}
