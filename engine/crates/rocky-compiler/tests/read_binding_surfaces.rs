//! #2695: every surface that names what a model reads asks the read
//! bindings, never the read's spelling.
//!
//! Model `orders` writes the table `orders_v2`. The warehouse also has a
//! source table `orders`. A bare read reaches the table a model WRITES
//! (#1354), so `FROM orders` reaches the source table and `FROM orders_v2`
//! reaches model `orders`:
//!
//! ```text
//! src_reader    SELECT id FROM orders     ──▶ source table `orders`  (id BIGINT)
//! model_reader  SELECT id FROM orders_v2  ──▶ model `orders`
//! ```
//!
//! `src_reader` declares `depends_on = ["orders"]`. That orders the run and
//! rewrites no read.

use std::collections::HashMap;
use std::path::Path;

use rocky_compiler::compile::{CompileResult, CompilerConfig, compile};
use rocky_compiler::operand_check::{
    OperandDialect, OperandTarget, TargetDialects, check_operand_types_per_model,
};
use rocky_compiler::types::{RockyType, TypedColumn};
use rocky_sql::lineage::LineageGap;

fn write_model(dir: &Path, name: &str, table: &str, sql: &str, extra: &str) {
    std::fs::write(
        dir.join(format!("{name}.toml")),
        format!(
            "name = \"{name}\"\n{extra}\n[target]\ncatalog = \"warehouse\"\n\
             schema = \"main\"\ntable = \"{table}\"\n"
        ),
    )
    .unwrap();
    std::fs::write(dir.join(format!("{name}.sql")), sql).unwrap();
}

fn column(name: &str, data_type: RockyType) -> TypedColumn {
    TypedColumn {
        name: name.to_string(),
        data_type,
        nullable: false,
    }
}

/// Compile the project in the module docs. With `cached_source`, the schema
/// cache describes the source table `orders` as `id BIGINT`.
fn compile_orders(dir: &Path, cached_source: bool, strict_contracts: bool) -> CompileResult {
    write_model(
        dir,
        "orders",
        "orders_v2",
        "SELECT CAST(id AS VARCHAR) AS id FROM raw.ord_src",
        "",
    );
    write_model(
        dir,
        "src_reader",
        "src_reader",
        "SELECT id FROM orders",
        "depends_on = [\"orders\"]",
    );
    write_model(
        dir,
        "model_reader",
        "model_reader",
        "SELECT id FROM orders_v2",
        "",
    );
    let source_schemas = if cached_source {
        HashMap::from([("orders".to_string(), vec![column("id", RockyType::Int64)])])
    } else {
        HashMap::new()
    };
    compile(&CompilerConfig {
        models_dir: dir.to_path_buf(),
        source_schemas,
        target_dialects: TargetDialects::uniform(Some(OperandDialect::DuckDb).into()),
        strict_contracts,
        ..Default::default()
    })
    .expect("compile")
}

#[test]
fn a_read_resolves_to_what_it_reaches_not_to_the_model_its_spelling_names() {
    let dir = tempfile::tempdir().unwrap();
    let result = compile_orders(dir.path(), true, false);
    let graph = &result.semantic_graph;

    assert_eq!(graph.read_model("src_reader", "orders"), None);
    assert_eq!(
        graph.read_model("model_reader", "orders_v2"),
        Some("orders")
    );

    // The type checker types the source read from the source's BIGINT. The
    // read of `orders_v2` is unknown: the binding ignores the schema, and
    // which table the run reads needs the run's default schema (left out of
    // #2695).
    let typed = &result.type_check.typed_models;
    assert_eq!(typed["src_reader"][0].data_type, RockyType::Int64);
    assert_eq!(typed["model_reader"][0].data_type, RockyType::Unknown);

    // `depends_on` lists `orders`, but the SQL never reads its output.
    assert!(!graph.may_read_model("src_reader", "orders"));
    assert!(graph.read_upstream("src_reader").is_empty());
    assert!(graph.may_read_model("model_reader", "orders"));
    assert_eq!(graph.read_upstream("model_reader"), vec!["orders"]);
}

/// `rocky lineage --column`, the LSP hover and go-to-definition, blast
/// radius and the lineage diff all walk these.
#[test]
fn a_column_trace_walks_into_the_model_the_read_reaches() {
    let dir = tempfile::tempdir().unwrap();
    let result = compile_orders(dir.path(), true, false);
    let graph = &result.semantic_graph;

    // Upstream: the source read ends the trace. Before, it walked on into
    // model `orders`, whose `id` it does not read.
    let trace = graph.trace_column("src_reader", "id");
    assert!(!trace.is_empty());
    assert!(
        trace.iter().all(|e| &*e.target.model == "src_reader"),
        "{trace:?}"
    );
    assert!(trace.iter().all(|e| graph.edge_source_model(e).is_none()));

    // The read of `orders_v2` walks into model `orders`. Before, it stopped:
    // no model is called `orders_v2`.
    let trace = graph.trace_column("model_reader", "id");
    assert!(
        trace.iter().any(|e| &*e.target.model == "orders"),
        "{trace:?}"
    );
    let first = trace
        .iter()
        .find(|e| &*e.target.model == "model_reader")
        .expect("the reader's own edge");
    assert_eq!(
        &*first.source.model, "orders_v2",
        "the edge keeps the spelling"
    );
    assert_eq!(graph.edge_source_name(first), "orders");

    // Downstream: only the reader whose read reaches the model consumes it.
    let consumers: Vec<&str> = graph
        .column_consumers("orders", "id")
        .iter()
        .map(|e| &*e.target.model)
        .collect();
    assert_eq!(consumers, vec!["model_reader"]);
    let downstream: Vec<&str> = graph
        .trace_column_downstream("orders", "id")
        .iter()
        .map(|e| &*e.target.model)
        .collect();
    assert_eq!(downstream, vec!["model_reader"]);
}

/// The `E059` reason names the schema the read reaches. With no cached
/// schema for the source table `orders`, `src_reader.id` is unknown. Before,
/// the reason looked `orders` up by name, found the model's `id VARCHAR`, and
/// said the type depended on the warehouse.
#[test]
fn the_e059_reason_reads_the_schema_the_read_reaches() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("src_reader.contract.toml"),
        "[[columns]]\nname = \"id\"\ntype = \"Int64\"\n",
    )
    .unwrap();
    let result = compile_orders(dir.path(), false, true);
    let e059: Vec<&str> = result
        .contract_diagnostics
        .iter()
        .filter(|d| d.code.as_ref() == "E059" && d.model == "src_reader")
        .map(|d| d.message.as_ref())
        .collect();
    assert_eq!(e059.len(), 1, "{:?}", result.contract_diagnostics);
    assert!(
        e059[0].contains("Rocky has no schema for `orders`"),
        "{}",
        e059[0]
    );
}

/// The self-read rule (#2695): a model's read of its own name reads the
/// table as it is before the run writes it. Both the type checker and the
/// operand check type it from the schema cache of that table, never from
/// the model's own output, and it is unknown when the cache has no entry.
///
/// Model `orders` writes `orders` and sums its own `status`. The cache says
/// `status` is a string; the model's output says it is an integer. `SUM`
/// over a string is refused on DuckDB (`E042`), so the refusal shows which
/// type the self-read took. A cache entry keyed by the bare name types it
/// (the DuckDB seed path of `rocky test` and `rocky ci` writes those), and so
/// does a `<default schema>.<name>` entry when the default schema is known.
#[test]
fn a_self_read_is_typed_from_the_schema_cache_in_every_check() {
    let run = |cache_key: Option<&str>, default_schema: Option<&str>| {
        let dir = tempfile::tempdir().unwrap();
        write_model(
            dir.path(),
            "orders",
            "orders",
            "SELECT CAST(SUM(status) AS INTEGER) AS status FROM orders",
            "",
        );
        let source_schemas = cache_key.map_or_else(HashMap::new, |key| {
            HashMap::from([(key.to_string(), vec![column("status", RockyType::String)])])
        });
        let result = compile(&CompilerConfig {
            models_dir: dir.path().to_path_buf(),
            source_schemas,
            target_dialects: duckdb(default_schema),
            ..Default::default()
        })
        .expect("compile");
        assert_eq!(
            result.type_check.typed_models["orders"][0].data_type,
            RockyType::Int32,
            "the CAST types the output"
        );
        let operands = check_operand_types_per_model(
            &result.project.models,
            &result.semantic_graph,
            &result.type_check.typed_models,
            &result.type_check.shadowed_sources,
            &|_| Some(OperandDialect::DuckDb).into(),
            &duckdb(default_schema),
        );
        operands
            .iter()
            .map(|d| d.code.to_string())
            .collect::<Vec<_>>()
    };
    // Cached as a string: refused. Before, the operand check took the
    // model's own `status INTEGER` and passed it.
    assert_eq!(run(Some("orders"), None), vec!["E042"]);
    // No cache entry: unknown, not refused.
    assert!(run(None, None).is_empty(), "{:?}", run(None, None));
    // A warehouse schema cache is keyed `<schema>.<table>`. A bare read
    // names no schema, so the entry types it only when Rocky knows the
    // default schema (#3059).
    assert!(run(Some("main.orders"), None).is_empty());
    assert_eq!(run(Some("main.orders"), Some("main")), vec!["E042"]);
    assert!(run(Some("staging.orders"), Some("main")).is_empty());
}

/// A model that reads its target table, spelled unlike the model, gets the
/// type the `<default schema>.<table>` cache entry gives (#3059). The read is
/// listed as the model's own table (#3061), which is still a table no model is
/// bound to.
#[test]
fn a_read_of_the_own_target_table_is_typed_from_the_default_schema_cache() {
    let dir = tempfile::tempdir().unwrap();
    write_model(
        dir.path(),
        "orders",
        "orders_v2",
        "SELECT status FROM orders_v2",
        "",
    );
    let result = compile(&CompilerConfig {
        models_dir: dir.path().to_path_buf(),
        source_schemas: HashMap::from([(
            "main.orders_v2".to_string(),
            vec![column("status", RockyType::String)],
        )]),
        target_dialects: duckdb(Some("main")),
        ..Default::default()
    })
    .expect("compile");
    assert_eq!(
        result.type_check.typed_models["orders"][0].data_type,
        RockyType::String
    );
}

/// A `SELECT *` expands what the read reaches (#3059): the model a bare read
/// is bound to when it writes the default schema, and the `main.<name>` cache
/// entry of a source table. With no default schema, neither is expanded. A
/// qualified read of an upstream model's target takes that model's columns.
#[test]
fn a_star_expands_the_table_the_read_reaches_in_the_default_schema() {
    let dir = tempfile::tempdir().unwrap();
    write_model(
        dir.path(),
        "dim_customers",
        "customers",
        "SELECT CAST(1 AS BIGINT) AS id",
        "",
    );
    write_model(dir.path(), "bound", "bound", "SELECT * FROM customers", "");
    write_model(
        dir.path(),
        "in_cte",
        "in_cte",
        "WITH c AS (SELECT * FROM orders) SELECT * FROM c",
        "",
    );
    write_model(dir.path(), "src", "src", "SELECT * FROM orders", "");
    write_model(
        dir.path(),
        "by_schema",
        "by_schema",
        "SELECT * FROM main.customers",
        "depends_on = [\"dim_customers\"]",
    );
    write_model(
        dir.path(),
        "by_catalog",
        "by_catalog",
        "SELECT * FROM warehouse.main.customers",
        "depends_on = [\"dim_customers\"]",
    );
    let columns = |default_schema: Option<&str>, reader: &str| {
        let result = compile(&CompilerConfig {
            models_dir: dir.path().to_path_buf(),
            source_schemas: HashMap::from([(
                "main.orders".to_string(),
                vec![column("status", RockyType::String)],
            )]),
            target_dialects: duckdb(default_schema),
            ..Default::default()
        })
        .expect("compile");
        result.type_check.typed_models[reader]
            .iter()
            .map(|c| (c.name.clone(), c.data_type.clone()))
            .collect::<Vec<_>>()
    };
    let id = vec![("id".to_string(), RockyType::Int64)];
    let status = vec![("status".to_string(), RockyType::String)];
    assert_eq!(columns(Some("main"), "bound"), id);
    assert_eq!(columns(Some("main"), "src"), status);
    assert_eq!(columns(Some("main"), "in_cte"), status);
    assert_eq!(columns(Some("main"), "by_schema"), id);
    assert_eq!(columns(Some("main"), "by_catalog"), id);
    for reader in ["bound", "src", "in_cte"] {
        assert!(columns(None, reader).is_empty(), "{reader}");
    }
}

/// A star over a mixed-case model name takes the columns of the table the
/// read reaches, as for any other name (#3059). Model `Customers` writes
/// `customers_v2` and model `dim_customers` writes `customers`, so
/// `FROM Customers` reads the latter. Model `Orders` writes `orders_v2`, so
/// `FROM Orders` reads the source table `main.orders`. A spelling that names no
/// model behaves the same way.
#[test]
fn a_star_over_a_mixed_case_model_name_expands_the_table_the_read_reaches() {
    let dir = tempfile::tempdir().unwrap();
    let models = [
        (
            "Customers",
            "customers_v2",
            "SELECT CAST(1 AS VARCHAR) AS id",
        ),
        (
            "dim_customers",
            "customers",
            "SELECT CAST(1 AS BIGINT) AS id, 2 AS x",
        ),
        ("Orders", "orders_v2", "SELECT CAST(1 AS VARCHAR) AS id"),
        ("k", "k", "SELECT 1 AS n"),
        ("k2", "k2", "SELECT n FROM k"),
        ("star", "star", "SELECT * FROM Customers"),
        (
            "in_cte",
            "in_cte",
            "WITH c AS (SELECT * FROM Customers) SELECT * FROM c",
        ),
        ("src", "src", "SELECT * FROM Orders CROSS JOIN k2"),
        (
            "other_spelling",
            "other_spelling",
            "SELECT * FROM CUSTOMERS",
        ),
    ];
    for (name, table, sql) in models {
        write_model(dir.path(), name, table, sql, "");
    }
    let result = compile(&CompilerConfig {
        models_dir: dir.path().to_path_buf(),
        source_schemas: HashMap::from([(
            "main.orders".to_string(),
            vec![column("id", RockyType::Int64)],
        )]),
        target_dialects: duckdb(Some("main")),
        ..Default::default()
    })
    .expect("compile");
    let columns = |reader: &str| {
        result.type_check.typed_models[reader]
            .iter()
            .map(|c| c.name.as_str())
            .collect::<Vec<_>>()
    };
    for reader in ["star", "in_cte", "other_spelling"] {
        assert_eq!(columns(reader), ["id", "x"], "{reader}");
        assert_eq!(
            result.type_check.typed_models[reader][0].data_type,
            RockyType::Int64,
            "{reader}"
        );
    }
    // The source table `orders`, then `k2`'s column.
    assert_eq!(columns("src"), ["id", "n"]);
    assert_eq!(
        result.type_check.typed_models["src"][0].data_type,
        RockyType::Int64
    );
}

/// #3183: the schema cache lower-cases ASCII letters only, so a bare read of a
/// table outside ASCII is looked up that way too.
#[test]
fn a_bare_read_outside_ascii_is_typed_from_the_default_schema_cache() {
    let key = rocky_core::schema_cache::schema_cache_key("c", "main", "CAF\u{c9}");
    let dir = tempfile::tempdir().unwrap();
    write_model(
        dir.path(),
        "menu",
        "menu",
        "SELECT status FROM \"CAF\u{c9}\"",
        "",
    );
    write_model(
        dir.path(),
        "star",
        "star",
        "SELECT * FROM \"CAF\u{c9}\"",
        "",
    );
    let result = compile(&CompilerConfig {
        models_dir: dir.path().to_path_buf(),
        source_schemas: HashMap::from([(
            key.strip_prefix("c.").unwrap().to_string(),
            vec![column("status", RockyType::String)],
        )]),
        target_dialects: duckdb(Some("main")),
        ..Default::default()
    })
    .expect("compile");
    for reader in ["menu", "star"] {
        let columns: Vec<_> = result.type_check.typed_models[reader]
            .iter()
            .map(|c| (c.name.as_str(), &c.data_type))
            .collect();
        assert_eq!(columns, [("status", &RockyType::String)], "{reader}");
    }
}

/// DuckDB, reading bare names from `default_schema` when one is given.
fn duckdb(default_schema: Option<&str>) -> TargetDialects {
    let mut dialects = TargetDialects::uniform(Some(OperandDialect::DuckDb).into());
    if let Some(schema) = default_schema {
        dialects.set_default_schema(schema);
    }
    dialects
}

/// `E022` asks whether a `time_interval` model's time column is proven
/// not null, by walking `trace_column` (#2695). Model `ti` reads the source
/// table `orders`, whose `d` is nullable. Model `orders` writes `orders_v2`
/// from a table Rocky has no schema for.
///
/// The walk stops at the source table, whose `d` is nullable, so `E022`
/// fires. Before, the walk went on into model `orders`, met an unknown
/// input and gave up the proof, so `E022` stayed silent though the run reads
/// a nullable column.
#[test]
fn e022_follows_the_table_a_read_reaches() {
    let dir = tempfile::tempdir().unwrap();
    write_model(
        dir.path(),
        "orders",
        "orders_v2",
        "SELECT d FROM raw.nosuch",
        "",
    );
    write_model(
        dir.path(),
        "ti",
        "ti",
        "SELECT d, 1 AS n FROM orders WHERE e >= @start_date AND e < @end_date",
        "[strategy]\ntype = \"time_interval\"\ntime_column = \"d\"\ngranularity = \"day\"\n",
    );
    let nullable = |name: &str, nullable: bool| TypedColumn {
        name: name.to_string(),
        data_type: RockyType::Date,
        nullable,
    };
    let result = compile(&CompilerConfig {
        models_dir: dir.path().to_path_buf(),
        source_schemas: HashMap::from([(
            "orders".to_string(),
            vec![nullable("d", true), nullable("e", false)],
        )]),
        target_dialects: TargetDialects::uniform(Some(OperandDialect::DuckDb).into()),
        ..Default::default()
    })
    .expect("compile");
    let ti: Vec<&str> = result
        .diagnostics
        .iter()
        .filter(|d| &*d.model == "ti")
        .map(|d| &*d.code)
        .collect();
    assert!(ti.contains(&"E022"), "{:?}", result.diagnostics);
}

/// A qualified read of an upstream model's target reaches that model, so
/// the surfaces that list what a model reads keep it (#2695), even when a
/// bare read of the model's name reaches the source table.
#[test]
fn a_qualified_read_of_a_model_target_keeps_the_model_in_the_read_list() {
    let dir = tempfile::tempdir().unwrap();
    compile_orders(dir.path(), true, false);
    write_model(
        dir.path(),
        "mixed",
        "mixed",
        "SELECT a.id FROM warehouse.main.orders_v2 AS a JOIN orders AS b ON a.id = b.id",
        "depends_on = [\"orders\"]",
    );
    let result = compile(&CompilerConfig {
        models_dir: dir.path().to_path_buf(),
        source_schemas: HashMap::from([(
            "orders".to_string(),
            vec![column("id", RockyType::Int64)],
        )]),
        target_dialects: TargetDialects::uniform(Some(OperandDialect::DuckDb).into()),
        ..Default::default()
    })
    .expect("compile");
    let graph = &result.semantic_graph;
    assert_eq!(graph.read_model("mixed", "orders"), None);
    assert!(graph.may_read_model("mixed", "orders"));
    assert_eq!(graph.read_upstream("mixed"), vec!["orders"]);
}

/// The typed column names of `time_interval` model `ti` over `up (id, ts, s)`,
/// and whether `E020` (time column missing) fires for it (#3187).
fn column_list_model(sql: &str) -> (Vec<String>, bool) {
    let dir = tempfile::tempdir().unwrap();
    write_model(
        dir.path(),
        "up",
        "up",
        "SELECT id, ts, s FROM raw.events",
        "",
    );
    write_model(
        dir.path(),
        "ti",
        "ti",
        &format!("{sql} WHERE ts >= @start_date AND ts < @end_date"),
        "[strategy]\ntype = \"time_interval\"\ntime_column = \"ts\"\ngranularity = \"day\"\n",
    );
    let result = compile(&CompilerConfig {
        models_dir: dir.path().to_path_buf(),
        source_schemas: HashMap::from([(
            "raw.events".to_string(),
            vec![
                column("id", RockyType::Int64),
                column("ts", RockyType::Date),
                column("s", RockyType::String),
            ],
        )]),
        target_dialects: TargetDialects::uniform(Some(OperandDialect::DuckDb).into()),
        ..Default::default()
    })
    .expect("compile");
    let columns = result.semantic_graph.model_schema("ti").map(|schema| {
        schema
            .columns
            .iter()
            .map(|column| column.name.clone())
            .collect()
    });
    let missing = result
        .diagnostics
        .iter()
        .any(|d| &*d.model == "ti" && &*d.code == "E020");
    (columns.unwrap_or_default(), missing)
}

/// A column list over items with no name of their own keeps every listed name
/// and the names it does not reach, so a valid model is not refused (#3187).
#[test]
fn a_column_list_keeps_the_time_column_of_a_time_interval_model() {
    for (sql, expected) in [
        (
            "SELECT * FROM (SELECT COUNT(*), ts FROM up GROUP BY ts) AS d(n, ts)",
            ["n", "ts"],
        ),
        (
            "SELECT * FROM (SELECT id + 1, ts FROM up) AS d(id2, ts)",
            ["id2", "ts"],
        ),
        (
            "SELECT * FROM (SELECT id + 1, ts FROM up) AS d(id2)",
            ["id2", "ts"],
        ),
        (
            "WITH i(id2) AS (SELECT id + 1, ts FROM up) SELECT * FROM i",
            ["id2", "ts"],
        ),
        (
            "WITH i(n, ts) AS (SELECT COUNT(*), ts FROM up GROUP BY ts) SELECT * FROM i",
            ["n", "ts"],
        ),
    ] {
        assert_eq!(
            column_list_model(sql),
            (expected.map(String::from).to_vec(), false),
            "{sql}"
        );
    }
}

/// A list over a star renames by position (#3197): the time column it does
/// not reach stays.
#[test]
fn a_column_list_over_a_star_loses_no_column() {
    for sql in [
        "SELECT * FROM (SELECT * FROM up) AS d(id, ts)",
        "SELECT * FROM (SELECT * FROM up) AS d(id)",
        "WITH i(id) AS (SELECT * FROM up) SELECT * FROM i",
        "WITH i AS (SELECT * FROM up) SELECT * FROM i AS k(id)",
    ] {
        assert_eq!(
            column_list_model(sql),
            (["id", "ts", "s"].map(String::from).to_vec(), false),
            "{sql}"
        );
    }
}

/// A star in a derived table gives the columns of a `WITH` name it reads
/// (#3208). No `time_interval` model is refused for a column the query returns.
#[test]
fn a_derived_star_over_a_with_name_lists_its_columns() {
    for (sql, expected) in [
        (
            "WITH i AS (SELECT id, ts FROM up) SELECT * FROM (SELECT * FROM i) d",
            &["id", "ts"][..],
        ),
        (
            "WITH i AS (SELECT * FROM up) SELECT * FROM (SELECT *, id * 2 AS total FROM i) d",
            &["id", "ts", "s", "total"],
        ),
        // A `WITH` name over the table of the same name: its body's columns,
        // not the table's.
        (
            "WITH up AS (SELECT id, ts FROM up) SELECT * FROM (SELECT * FROM up) d",
            &["id", "ts"],
        ),
        // Next to a table Rocky has not described, only a part is known.
        (
            "WITH i AS (SELECT id, ts FROM up) \
             SELECT * FROM (SELECT * FROM i) d JOIN raw.unknown r ON r.k = d.id",
            &["id", "ts"],
        ),
        // The outer star's `EXCEPT` and a qualified one inside.
        (
            "WITH i AS (SELECT id, ts, s FROM up) \
             SELECT * FROM (SELECT i.* EXCLUDE (s) FROM i) d",
            &["id", "ts"],
        ),
    ] {
        assert_eq!(
            column_list_model(sql),
            (expected.iter().map(ToString::to_string).collect(), false),
            "{sql}"
        );
    }
}

/// Qualified stars over two relations: which columns they return is not told
/// apart, so none is claimed (#3208).
#[test]
fn a_derived_qualified_star_over_two_with_names_claims_no_column() {
    let sql = "WITH i AS (SELECT id FROM up), j AS (SELECT ts FROM up) \
               SELECT * FROM (SELECT i.* FROM i JOIN j ON true) d";
    assert_eq!(column_list_model(sql), (Vec::new(), true), "{sql}");
}

/// Behind a `WITH` body that passes a table through its `*`, a join that
/// returns one side only must not list the other side's columns: a contract
/// would then pass for a column the query does not return (#3208).
#[test]
fn a_derived_star_that_returns_one_side_keeps_the_contract_errors() {
    const WITH: &str = "WITH i AS (SELECT id FROM up), j AS (SELECT * FROM up)";
    let mut readers = Vec::new();
    for inner in [
        "SELECT i.* FROM i JOIN j ON i.id = j.id",
        "SELECT * FROM i SEMI JOIN j ON i.id = j.id",
        "SELECT * FROM i ANTI JOIN j ON i.id = j.id",
        "SELECT i.*, 1 AS b FROM i JOIN j ON i.id = j.id",
        "SELECT m.* FROM (SELECT id FROM up) m JOIN j ON m.id = j.id",
    ] {
        readers.push(format!("{WITH} SELECT * FROM ({inner}) d"));
        readers.push(format!(
            "{WITH}, x AS (SELECT * FROM ({inner}) d) SELECT * FROM x"
        ));
        // The same join in a `WITH` body, read through a derived table.
        readers.push(format!(
            "{WITH}, x AS ({inner}) SELECT * FROM (SELECT * FROM x) d"
        ));
        readers.push(format!(
            "{WITH}, x AS ({inner}), y AS (SELECT * FROM x) SELECT * FROM (SELECT * FROM y) d"
        ));
    }
    // The same join over plain tables, under two derived tables.
    for inner in [
        "SELECT * FROM t SEMI JOIN up ON t.id = up.id",
        "SELECT * FROM t ANTI JOIN up ON t.id = up.id",
        "SELECT t.* FROM t JOIN up ON t.id = up.id",
    ] {
        for reader in [
            format!("SELECT * FROM (SELECT * FROM ({inner}) x) d"),
            format!("SELECT * FROM (SELECT x.* FROM ({inner}) x) d"),
            format!("SELECT * FROM (SELECT * FROM (SELECT * FROM ({inner}) x) y) d"),
            format!("WITH x AS (SELECT * FROM ({inner}) a) SELECT * FROM (SELECT * FROM x) d"),
        ] {
            readers.push(reader);
        }
    }
    // The star that does not return the relation is the model's own, or that
    // of a `WITH` body the model reads.
    const BODIES: &str = "WITH i AS (SELECT * FROM up), y AS (SELECT * FROM (SELECT * FROM i) q), \
                          n AS (SELECT * FROM (SELECT * FROM (SELECT * FROM up) p) q)";
    for hidden in [
        "(SELECT * FROM i)",
        "(SELECT * FROM (SELECT * FROM up) p)",
        "(SELECT *, 1 AS ts, 'x' AS s FROM t)",
        "y",
        "n",
    ] {
        for star in [
            format!("SELECT t.* FROM t JOIN {hidden} d ON d.id = t.id"),
            format!("SELECT t.* FROM {hidden} d JOIN t ON d.id = t.id"),
            format!("SELECT * FROM t SEMI JOIN {hidden} d ON t.id = d.id"),
            format!("SELECT * FROM t ANTI JOIN {hidden} d ON t.id = d.id"),
        ] {
            readers.push(format!("{BODIES} {star}"));
            readers.push(format!("{BODIES}, x AS ({star}) SELECT * FROM x"));
            readers.push(format!("{BODIES} SELECT * FROM ({star}) z"));
        }
    }
    // Names only a column list gives.
    readers
        .push("SELECT t.* FROM t JOIN (SELECT id + 1, id + 2 FROM up) AS d(ts, s) ON true".into());
    readers.push(
        "WITH i(ts, s) AS (SELECT id + 1, id + 2 FROM up) SELECT t.* FROM t JOIN i ON true".into(),
    );
    readers.push(
        "WITH i AS (SELECT id + 1, id + 2 FROM up) SELECT t.* FROM t JOIN i AS k(ts, s) ON true"
            .into(),
    );
    // An unnamed item, whose output the warehouse names.
    readers.push(
        "SELECT * FROM (SELECT * EXCLUDE (ts, s), max(ts) OVER (), CAST(s AS VARCHAR) FROM up) d"
            .into(),
    );
    readers.push(
        "WITH i AS (SELECT max(ts), min(s) FROM up) SELECT * FROM (SELECT * FROM i) d".into(),
    );
    // A struct star returns the fields, not the columns next to it.
    readers.push("WITH i AS (SELECT id, ts, s FROM up) SELECT * FROM (SELECT s.* FROM i) d".into());
    readers.push("WITH i AS (SELECT * FROM up) SELECT s.* FROM (SELECT * FROM i) d".into());
    // A column list replaced the names.
    readers.push(
        "WITH i(a, b, c) AS (SELECT q.* FROM (SELECT * FROM (SELECT * FROM up) p) q \
         JOIN (SELECT 1 AS k) o ON true) SELECT * FROM i"
            .into(),
    );
    readers.push(
        "WITH w AS (SELECT * FROM up), i(a, b, c) AS (SELECT * FROM (SELECT * FROM w) q \
         JOIN t ON true) SELECT * FROM i"
            .into(),
    );
    readers.push(
        "WITH i(id, ts, s) AS (SELECT COLUMNS(*) FROM t) SELECT * FROM i AS k(a, b, c)".into(),
    );
    readers.push(
        "WITH i AS (SELECT * FROM up), y AS (SELECT * FROM (SELECT * FROM i) q JOIN t ON true) \
         SELECT * FROM y AS k(a, b, c)"
            .into(),
    );
    readers.push(
        "SELECT * FROM (SELECT * FROM (SELECT * FROM up AS k(a, b, c) JOIN t ON k.a = t.id) x) d"
            .into(),
    );
    readers.push("SELECT * FROM (SELECT *, 1 AS ts, 'x' AS s FROM t) d(a, b, c, e)".into());
    readers.push(
        "WITH i(a, b, c, e) AS (SELECT *, 1 AS ts, 'x' AS s FROM t) \
         SELECT * FROM (SELECT * FROM i) d"
            .into(),
    );
    for reader in readers {
        let dir = tempfile::tempdir().unwrap();
        write_model(
            dir.path(),
            "up",
            "up",
            "SELECT id, ts, s FROM raw.events",
            "",
        );
        write_model(dir.path(), "t", "t", "SELECT id, z FROM raw.tt", "");
        write_model(dir.path(), "reader", "reader", &reader, "");
        std::fs::write(
            dir.path().join("reader.contract.toml"),
            "[rules]\nrequired = [\"ts\"]\nprotected = [\"s\"]\n",
        )
        .unwrap();
        let result = compile(&CompilerConfig {
            models_dir: dir.path().to_path_buf(),
            source_schemas: HashMap::from([(
                "raw.events".to_string(),
                vec![
                    column("id", RockyType::Int64),
                    column("ts", RockyType::Date),
                    column("s", RockyType::String),
                ],
            )]),
            target_dialects: TargetDialects::uniform(Some(OperandDialect::DuckDb).into()),
            ..Default::default()
        })
        .expect("compile");
        for code in ["E010", "E013"] {
            assert!(
                result
                    .diagnostics
                    .iter()
                    .any(|d| &*d.model == "reader" && &*d.code == code),
                "{code}: {reader}"
            );
        }
        let edges: Vec<&str> = result
            .semantic_graph
            .edges
            .iter()
            .filter(|e| &*e.target.model == "reader")
            .map(|e| &*e.target.column)
            .filter(|c| *c == "ts" || *c == "s")
            .collect();
        assert!(edges.is_empty(), "{edges:?}: {reader}");
    }
}

/// The columns a derived table does return stay listed next to the guard above
/// (#3208).
#[test]
fn a_derived_star_keeps_the_time_column_it_returns() {
    for sql in [
        // The output is not fixed by the SQL, so any column may be there.
        "SELECT * FROM (SELECT COLUMNS(*) FROM up) d",
        "SELECT * FROM (SELECT (ts) FROM up) d",
        // A derived table the outer star names, with its columns listed.
        "SELECT d.* FROM up JOIN (SELECT id, ts FROM up) d ON d.id = up.id",
        // A list that names every output leaves no guessed name.
        "WITH i(id, ts) AS (SELECT id, max(ts) FROM up GROUP BY id) \
         SELECT * FROM (SELECT * FROM i) d",
        // The relation under a qualified star, by alias and by name.
        "WITH i AS (SELECT * FROM up) SELECT * FROM (SELECT k.* FROM i AS k) d",
        "WITH \"I\" AS (SELECT * FROM up) SELECT * FROM (SELECT i.* FROM \"I\") d",
        "WITH i AS (SELECT * FROM up) SELECT d.* FROM (SELECT * FROM (SELECT * FROM i) x) d",
        // Every relation is returned.
        "WITH i AS (SELECT * FROM up) SELECT * FROM (SELECT * FROM i) d JOIN (SELECT 1 AS k) j ON true",
    ] {
        let (columns, refused) = column_list_model(sql);
        assert!(
            columns.iter().any(|c| c == "ts") && !refused,
            "{columns:?}: {sql}"
        );
    }
}

/// A read of a column a left-out derived table may give is not traced to the
/// table next to it (#3208).
#[test]
fn a_column_of_a_left_out_derived_table_is_not_traced_to_another_table() {
    for sql in [
        "WITH x AS (SELECT d.* FROM t JOIN (SELECT * FROM (SELECT * FROM up) y) d ON d.id = t.id) \
         SELECT ts FROM x",
        "WITH i AS (SELECT * FROM up), \
         x AS (SELECT d.* FROM t JOIN (SELECT * FROM i) d ON d.id = t.id) SELECT ts FROM x",
    ] {
        let sources = rocky_sql::lineage::extract_lineage(sql).unwrap();
        assert_eq!(sources.columns[0].source_table, None, "{sql}");
    }
}

/// A schema built from a derived star over a `WITH` name is never complete,
/// so a `MERGE` reads the warehouse instead of listing a part (#3192).
#[test]
fn a_derived_star_over_a_with_name_is_never_a_complete_schema() {
    for sql in [
        "WITH i AS (SELECT id FROM up) SELECT * FROM (SELECT * FROM i) d",
        "WITH i AS (SELECT id FROM up) SELECT * FROM (SELECT * FROM i JOIN raw.unknown ON true) d",
        "WITH i(n) AS (SELECT id + 1 FROM up) SELECT * FROM i",
    ] {
        let dir = tempfile::tempdir().unwrap();
        write_model(dir.path(), "up", "up", "SELECT id FROM raw.events", "");
        write_model(dir.path(), "reader", "reader", sql, "");
        let result = compile(&CompilerConfig {
            models_dir: dir.path().to_path_buf(),
            target_dialects: TargetDialects::uniform(Some(OperandDialect::DuckDb).into()),
            ..Default::default()
        })
        .expect("compile");
        let schema = result.semantic_graph.model_schema("reader").unwrap();
        assert!(!schema.columns.is_empty(), "{sql}");
        assert!(!schema.schema_is_complete(), "{sql}");
    }
}

/// A column list names the columns of a body with no known column (#3208).
#[test]
fn a_column_list_over_a_body_with_no_known_column_names_it() {
    for sql in [
        "WITH i(ts) AS (SELECT ts + 0 FROM up) SELECT * FROM i",
        "WITH i AS (SELECT ts + 0 FROM up) SELECT * FROM i AS k(ts)",
        "SELECT * FROM (SELECT ts + 0 FROM up) AS d(ts)",
    ] {
        assert_eq!(
            column_list_model(sql),
            (vec!["ts".to_string()], false),
            "{sql}"
        );
    }
}

/// The columns that reach the model without the `WITH` name stay, so a valid
/// `time_interval` model is not refused (#3187).
#[test]
fn a_with_name_in_a_derived_table_hides_no_time_column() {
    for (sql, expected) in [
        // A `WITH` name over the table of the same name.
        (
            "WITH up AS (SELECT *, id * 2 AS total FROM up) SELECT * FROM (SELECT * FROM up) d",
            &["id", "ts", "s", "total"][..],
        ),
        // A join with a table.
        (
            "WITH i AS (SELECT 1 AS k) SELECT * FROM (SELECT * FROM i JOIN up ON true) d",
            &["id", "ts", "s", "k"],
        ),
        // A list over items read from a body with no lineage.
        (
            "WITH i AS (VALUES (1, DATE '2026-01-01')) \
             SELECT * FROM (SELECT col0, col1 FROM i) AS d(n, ts)",
            &["n", "ts"],
        ),
    ] {
        let expected: Vec<String> = expected.iter().map(|name| (*name).to_string()).collect();
        assert_eq!(column_list_model(sql), (expected, false), "{sql}");
    }
}

/// A `WITH` body whose derived star leaves a `WITH` name out keeps the
/// model's lineage gap (#3187).
#[test]
fn a_left_out_with_name_keeps_the_lineage_gap() {
    let dir = tempfile::tempdir().unwrap();
    write_model(dir.path(), "up", "up", "SELECT id FROM raw.events", "");
    write_model(
        dir.path(),
        "reader",
        "reader",
        "WITH i AS (SELECT id FROM up), \
         x AS (SELECT * FROM (SELECT * FROM i JOIN up ON true) d) SELECT * FROM x",
        "",
    );
    let result = compile(&CompilerConfig {
        models_dir: dir.path().to_path_buf(),
        target_dialects: TargetDialects::uniform(Some(OperandDialect::DuckDb).into()),
        ..Default::default()
    })
    .expect("compile");
    let schema = result.semantic_graph.model_schema("reader").unwrap();
    let gaps = schema.lineage_gaps.as_deref().unwrap_or_default();
    assert!(
        gaps.contains(&rocky_sql::lineage::LineageGap::UnresolvedStar),
        "{gaps:?}"
    );
}

/// #3059: ClickHouse matches names by exact spelling, and Rocky sends the
/// default database with every request. A bare read reaches a model only
/// when it is spelled as the model's table and the model writes that
/// database. Any other read is unknown, never typed from a model.
#[test]
fn an_exact_spelling_warehouse_types_a_bare_read_only_from_the_table_it_names() {
    let dir = tempfile::tempdir().unwrap();
    write_model(
        dir.path(),
        "w",
        "orders",
        "SELECT CAST(1 AS BIGINT) AS id",
        "",
    );
    std::fs::write(
        dir.path().join("o.toml"),
        "name = \"o\"\n[target]\ncatalog = \"warehouse\"\nschema = \"analytics\"\n\
         table = \"stats\"\n",
    )
    .unwrap();
    std::fs::write(dir.path().join("o.sql"), "SELECT CAST(1 AS BIGINT) AS n").unwrap();
    write_model(dir.path(), "exact", "exact", "SELECT id FROM orders", "");
    write_model(dir.path(), "folded", "folded", "SELECT id FROM Orders", "");
    write_model(dir.path(), "outside", "outside", "SELECT n FROM stats", "");
    write_model(dir.path(), "star", "star", "SELECT * FROM stats", "");
    let mut dialects = TargetDialects::uniform(Some(OperandDialect::DuckDb).into());
    dialects.set_exact_default_schema("main");
    let result = compile(&CompilerConfig {
        models_dir: dir.path().to_path_buf(),
        target_dialects: dialects,
        ..Default::default()
    })
    .expect("compile");

    let typed = &result.type_check.typed_models;
    assert_eq!(typed["exact"][0].data_type, RockyType::Int64);
    assert_eq!(typed["folded"][0].data_type, RockyType::Unknown);
    assert_eq!(typed["outside"][0].data_type, RockyType::Unknown);
    assert!(typed["star"].is_empty(), "{:?}", typed["star"]);
    assert!(
        result
            .diagnostics
            .iter()
            .any(|d| d.model == "star" && &*d.code == "W002"),
        "{:?}",
        result.diagnostics
    );
    // The binding stays for lineage and run order. The model is not listed as
    // read: no read can reach its table.
    let graph = &result.semantic_graph;
    assert_eq!(graph.read_model("outside", "stats"), Some("o"));
    assert!(!graph.may_read_model("outside", "o"));
    assert!(!graph.may_read_model("folded", "w"));
    assert!(graph.may_read_model("exact", "w"));
}

/// Compile the models under `dir` for an exact-spelling warehouse whose
/// default database is `main`.
fn compile_exact(dir: &std::path::Path) -> CompileResult {
    let mut dialects = TargetDialects::uniform(Some(OperandDialect::DuckDb).into());
    dialects.set_exact_default_schema("main");
    compile(&CompilerConfig {
        models_dir: dir.to_path_buf(),
        source_schemas: HashMap::from([(
            "main.ext".to_string(),
            vec![column("id", RockyType::Int64)],
        )]),
        target_dialects: dialects,
        ..Default::default()
    })
    .expect("compile")
}

fn codes<'a>(result: &'a CompileResult, model: &str) -> Vec<&'a str> {
    result
        .diagnostics
        .iter()
        .filter(|d| &*d.model == model)
        .map(|d| &*d.code)
        .collect()
}

/// #3059: `E039` needs a read spelled as the model's table. A reader of both
/// spellings is not judged: the check cannot tell its two reads apart.
#[test]
fn an_exact_spelling_warehouse_reports_a_missing_column_only_over_an_exact_read() {
    let dir = tempfile::tempdir().unwrap();
    let w = "SELECT CAST(1 AS BIGINT) AS id";
    write_model(dir.path(), "orders", "orders", w, "");
    let dep = "depends_on = [\"orders\"]";
    write_model(dir.path(), "exact", "exact", "SELECT nope FROM orders", "");
    write_model(
        dir.path(),
        "folded",
        "folded",
        "SELECT nope FROM Orders",
        dep,
    );
    write_model(
        dir.path(),
        "both",
        "both",
        "SELECT a.id, b.nope FROM orders AS a CROSS JOIN Orders AS b",
        "",
    );
    write_model(
        dir.path(),
        "both_star",
        "both_star",
        "SELECT * FROM Orders WHERE 1 IN (SELECT id FROM orders)",
        "",
    );
    let result = compile_exact(dir.path());

    assert!(codes(&result, "exact").contains(&"E039"));
    assert!(!codes(&result, "folded").contains(&"E039"));
    assert!(!codes(&result, "both").contains(&"E039"));
    assert!(codes(&result, "both_star").contains(&"W002"));
}

/// #3230: a reader of both `orders` and `Orders` has a lineage edge from the
/// model for the first read only, with or without a known default database.
#[test]
fn an_exact_spelling_warehouse_keeps_two_spellings_apart_in_lineage() {
    let dir = tempfile::tempdir().unwrap();
    write_model(dir.path(), "orders", "orders", "SELECT 1 AS id", "");
    write_model(
        dir.path(),
        "both",
        "both",
        "SELECT a.id AS lower_id, b.id AS upper_id FROM orders AS a CROSS JOIN Orders AS b",
        "",
    );
    // A qualifier in another case than the table it names.
    write_model(
        dir.path(),
        "upper",
        "upper",
        "SELECT orders.id AS upper_id FROM Orders",
        "",
    );
    let clickhouse = compile(&CompilerConfig {
        models_dir: dir.path().to_path_buf(),
        target_dialects: TargetDialects::uniform(OperandTarget::Targets {
            dialects: Vec::new(),
            unruled: vec!["clickhouse".to_string()],
        }),
        ..Default::default()
    })
    .expect("compile");
    for result in [compile_exact(dir.path()), clickhouse] {
        let graph = &result.semantic_graph;
        assert_eq!(graph.read_model("both", "orders"), Some("orders"));
        assert_eq!(graph.read_model("both", "Orders"), None);
        let source = |model: &str, column: &str| {
            let edge = graph.producing_edge(model, column).expect("edge");
            graph.edge_source_model(edge).map(str::to_string)
        };
        assert_eq!(source("both", "lower_id").as_deref(), Some("orders"));
        assert_eq!(source("both", "upper_id"), None);
        assert_eq!(source("upper", "upper_id"), None);
        assert!(!graph.may_read_model("upper", "orders"));
    }
}

/// #3059: a star takes a model's columns only from a bare read spelled as its
/// table. A qualified read, and a schema cache entry, add none.
#[test]
fn an_exact_spelling_warehouse_expands_a_star_only_over_an_exact_read() {
    let dir = tempfile::tempdir().unwrap();
    write_model(dir.path(), "w", "orders", "SELECT 1 AS id", "");
    let dep = "depends_on = [\"w\"]";
    write_model(dir.path(), "exact", "exact", "SELECT * FROM orders", "");
    write_model(dir.path(), "folded", "folded", "SELECT * FROM Orders", dep);
    write_model(
        dir.path(),
        "qualified",
        "qualified",
        "SELECT * FROM main.Orders",
        dep,
    );
    write_model(dir.path(), "cached", "cached", "SELECT * FROM ext", "");
    let result = compile_exact(dir.path());

    let typed = &result.type_check.typed_models;
    assert_eq!(typed["exact"].len(), 1);
    for model in ["folded", "qualified", "cached"] {
        assert!(typed[model].is_empty(), "{model}: {:?}", typed[model]);
    }
}

/// #3059: the database of a model matches the default one by exact spelling.
#[test]
fn an_exact_spelling_warehouse_matches_the_database_by_spelling() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("w.toml"),
        "name = \"w\"\n[target]\ncatalog = \"warehouse\"\nschema = \"Main\"\n\
         table = \"orders\"\n",
    )
    .unwrap();
    std::fs::write(dir.path().join("w.sql"), "SELECT CAST(1 AS BIGINT) AS id").unwrap();
    write_model(dir.path(), "r", "r", "SELECT id FROM orders", "");
    let result = compile_exact(dir.path());

    assert_eq!(
        result.type_check.typed_models["r"][0].data_type,
        RockyType::Unknown
    );
    assert!(!result.semantic_graph.may_read_model("r", "w"));
}

/// #3059: quotes are not part of a name, so a quoted read reaches the table it
/// spells.
#[test]
fn an_exact_spelling_warehouse_reads_through_quotes() {
    let dir = tempfile::tempdir().unwrap();
    let w = "SELECT CAST(1 AS BIGINT) AS id";
    write_model(dir.path(), "w", "orders", w, "");
    write_model(
        dir.path(),
        "exact",
        "exact",
        "SELECT id FROM \"orders\"",
        "",
    );
    write_model(
        dir.path(),
        "folded",
        "folded",
        "SELECT id FROM `Orders`",
        "",
    );
    let result = compile_exact(dir.path());

    let typed = &result.type_check.typed_models;
    assert_eq!(typed["exact"][0].data_type, RockyType::Int64);
    assert_eq!(typed["folded"][0].data_type, RockyType::Unknown);
}

/// #3059: a `depends_on` entry no read names orders the run and no more. An
/// ambiguous read may reach any of the models that write its table.
#[test]
fn a_model_no_read_names_is_not_listed_as_read() {
    let dir = tempfile::tempdir().unwrap();
    write_model(dir.path(), "a", "shared", "SELECT 1 AS id", "");
    write_model(dir.path(), "b", "shared", "SELECT 2 AS id", "");
    write_model(dir.path(), "c", "c", "SELECT 3 AS id", "");
    write_model(
        dir.path(),
        "r",
        "r",
        "SELECT id FROM shared",
        "depends_on = [\"c\"]",
    );
    let result = compile(&CompilerConfig {
        models_dir: dir.path().to_path_buf(),
        ..Default::default()
    })
    .expect("compile");
    let graph = &result.semantic_graph;
    assert!(graph.may_read_model("r", "a"));
    assert!(graph.may_read_model("r", "b"));
    assert!(!graph.may_read_model("r", "c"));
    assert!(graph.read_upstream("r").is_empty());
}

/// A column list on a plain table's alias renames its first columns by
/// position, and the star claims no renamed name (#3197).
#[test]
fn a_column_list_on_a_table_alias_renames_by_position() {
    for (sql, expected, missing) in [
        // A model upstream and a source table, both with known columns.
        ("SELECT * FROM up AS k(a)", &["a", "ts", "s"][..], false),
        ("SELECT * FROM raw.events AS k(a)", &["a", "ts", "s"], false),
        ("SELECT * FROM up AS k(a, day)", &["a", "day", "s"], true),
        (
            "SELECT * FROM raw.events AS k(a, day)",
            &["a", "day", "s"],
            true,
        ),
        // Columns not known: none is claimed.
        ("SELECT * FROM raw.unknown AS k(a)", &[], true),
    ] {
        let expected: Vec<String> = expected.iter().map(|name| (*name).to_string()).collect();
        assert_eq!(column_list_model(sql), (expected, missing), "{sql}");
    }
}

/// `x AS (SELECT * FROM i)` has `i`'s positions, so a second column list
/// renames them too (#3197).
#[test]
fn a_column_list_applies_over_a_bare_star_of_a_renamed_with_name() {
    for (sql, expected) in [
        (
            "WITH i(a) AS (SELECT ts, id FROM up UNION ALL SELECT ts, id + 5 FROM up), \
             x AS (SELECT * FROM i) SELECT * FROM x AS k(ts)",
            ["ts", "id"],
        ),
        (
            "WITH i(z) AS (SELECT id, ts FROM up), x(y) AS (SELECT * FROM i) SELECT * FROM x",
            ["y", "ts"],
        ),
    ] {
        assert_eq!(
            column_list_model(sql),
            (expected.map(String::from).to_vec(), false),
            "{sql}"
        );
    }
}

/// A star over a renamed column of a model traces it to the column at that
/// position, and keeps its type (#3197).
#[test]
fn a_renamed_column_traces_to_the_column_at_its_position() {
    let dir = tempfile::tempdir().unwrap();
    write_model(dir.path(), "up", "up", "SELECT id, ts FROM raw.events", "");
    write_model(
        dir.path(),
        "reader",
        "reader",
        "SELECT * FROM up AS k(a)",
        "",
    );
    let result = compile(&CompilerConfig {
        models_dir: dir.path().to_path_buf(),
        source_schemas: HashMap::from([(
            "raw.events".to_string(),
            vec![
                column("id", RockyType::Int64),
                column("ts", RockyType::Date),
            ],
        )]),
        target_dialects: TargetDialects::uniform(Some(OperandDialect::DuckDb).into()),
        ..Default::default()
    })
    .expect("compile");
    let traced: Vec<(&str, &str)> = result
        .semantic_graph
        .edges
        .iter()
        .filter(|edge| &*edge.target.model == "reader")
        .map(|edge| (&*edge.source.column, &*edge.target.column))
        .collect();
    assert_eq!(traced, vec![("id", "a"), ("ts", "ts")]);
    let types: Vec<(&str, &RockyType)> = result.type_check.typed_models["reader"]
        .iter()
        .map(|column| (column.name.as_str(), &column.data_type))
        .collect();
    assert_eq!(
        types,
        vec![("a", &RockyType::Int64), ("ts", &RockyType::Date)]
    );
}

/// Compile `up` and `reader`, with `raw.events` and `raw.other` known.
fn compile_reader(up: &str, reader: &str, extra: &str) -> CompileResult {
    compile_reader_on(up, reader, extra, OperandDialect::DuckDb)
}

fn compile_reader_on(
    up: &str,
    reader: &str,
    extra: &str,
    dialect: OperandDialect,
) -> CompileResult {
    let dir = tempfile::tempdir().unwrap();
    write_model(dir.path(), "up", "up", up, "");
    write_model(dir.path(), "reader", "reader", reader, extra);
    let columns = || {
        vec![
            column("id", RockyType::Int64),
            column("ts", RockyType::Date),
        ]
    };
    compile(&CompilerConfig {
        models_dir: dir.path().to_path_buf(),
        source_schemas: HashMap::from([
            ("raw.events".to_string(), columns()),
            ("raw.other".to_string(), columns()),
        ]),
        target_dialects: TargetDialects::uniform(Some(dialect).into()),
        ..Default::default()
    })
    .expect("compile")
}

/// A listed name that repeats a name in the body keeps no old source, and a
/// read of it sets the gap: `a` is the second column here, not `ts` (#3197).
#[test]
fn a_listed_name_that_repeats_a_body_name_keeps_no_old_source() {
    for reader in [
        "WITH i(b, a) AS (SELECT ts AS a, * FROM up) SELECT a FROM i",
        "WITH i(b, a) AS (SELECT ts AS a, * FROM up) SELECT * FROM i",
    ] {
        let (edges, _, gaps) = reader_lineage(KNOWN_UP, reader);
        assert_eq!(edges, [], "{reader}");
        assert!(!gaps.is_empty(), "{reader}");
    }
}

/// A list longer than a known output renames what there is. The extra names
/// are no columns, and the replaced names are not listed (#3197).
#[test]
fn a_column_list_longer_than_a_known_output_names_only_the_output() {
    let pair = |a: &str, b: &str| (a.to_string(), b.to_string());
    let reader = "WITH i(a, b, c) AS (SELECT ts, id FROM up) SELECT * FROM i";
    let (edges, names, gaps) = reader_lineage(KNOWN_UP, reader);
    assert_eq!(names, ["a", "b"]);
    assert_eq!(edges, [pair("a", "ts"), pair("b", "id")]);
    assert_eq!(gaps, []);
}

/// Neither rule above refuses a valid `time_interval` model on `ts` (#3197).
#[test]
fn a_repeated_or_extra_listed_name_keeps_the_time_column() {
    for sql in [
        "WITH i(b, ts) AS (SELECT id AS ts, * FROM up) SELECT * FROM i",
        "WITH i(ts, b, c, d, e) AS (SELECT ts, id, s FROM up) SELECT * FROM i",
    ] {
        assert!(!column_list_model(sql).1, "{sql}");
    }
}

/// A `*` over two relations is not the `WITH` name's positions, also when
/// only one of them is a table (#3197).
#[test]
fn a_star_over_a_join_with_a_derived_table_has_no_known_positions() {
    for from in [
        "(SELECT 1 AS v) CROSS JOIN i",
        "(SELECT 1 AS v), i",
        "i CROSS JOIN (SELECT 1 AS v)",
    ] {
        let sql = format!(
            "WITH i(ts) AS (SELECT ts FROM up), x AS (SELECT * FROM {from}) \
             SELECT * FROM x AS k(d)"
        );
        assert!(!column_list_model(&sql).1, "{sql}");
    }
}

/// A watermark renamed by an alias column list is still a column passed
/// straight through from one table (#3197).
#[test]
fn a_watermark_named_by_a_column_list_passes_through_a_join() {
    let result = compile_reader(
        "SELECT id, ts FROM raw.events",
        "SELECT k.wm, o.id FROM raw.events AS k(key, wm) JOIN raw.other AS o ON o.id = k.key",
        "[strategy]\ntype = \"incremental\"\ntimestamp_column = \"wm\"\n",
    );
    let errors: Vec<&str> = result
        .diagnostics
        .iter()
        .filter(|d| &*d.model == "reader" && &*d.code == "E046")
        .map(|d| &*d.message)
        .collect();
    assert!(errors.is_empty(), "{errors:?}");
}

/// A listed name is never claimed non-null when the upstream's positions are
/// not known: the column there may be another one (#3197).
#[test]
fn a_listed_name_over_unknown_positions_stays_nullable() {
    let up = "SELECT x.*, e.id AS one FROM raw.unknown AS x CROSS JOIN raw.events AS e";
    for reader in [
        "SELECT k.a FROM up AS k(a)",
        "WITH x AS (SELECT * FROM up) SELECT k.a FROM x AS k(a)",
        "SELECT k.a FROM (SELECT * FROM up) AS k(a)",
    ] {
        let result = compile_reader(up, reader, "");
        let columns = &result.type_check.typed_models["reader"];
        assert!(columns.iter().all(|c| c.nullable), "{reader}: {columns:?}");
    }
}

/// Over a table of known positions a listed name keeps its non-null answer
/// (#3197).
#[test]
fn a_listed_name_over_known_positions_keeps_its_nullability() {
    for reader in [
        "SELECT k.a FROM up AS k(a)",
        "SELECT k.a FROM raw.events AS k(a)",
    ] {
        let result = compile_reader("SELECT id, ts FROM raw.events", reader, "");
        let columns = &result.type_check.typed_models["reader"];
        assert_eq!(
            (&columns[0].data_type, columns[0].nullable),
            (&RockyType::Int64, false),
            "{reader}"
        );
    }
}

/// A listed name that repeats a column the list leaves alone has no one
/// type, qualified or not: DuckDB gives it the listed position (#3229).
#[test]
fn a_listed_name_that_repeats_a_later_column_is_unknown() {
    for reader in [
        "SELECT k.ts FROM up AS k(ts)",
        "SELECT ts FROM up AS k(ts) CROSS JOIN raw.other AS o",
        "WITH x AS (SELECT * FROM up AS k(ts)) SELECT x.ts FROM x",
        "WITH k(ts) AS (SELECT id, ts FROM up) SELECT k.ts FROM k",
    ] {
        let result = compile_reader(
            "SELECT id, CAST(ts AS DATE) AS ts FROM raw.events",
            reader,
            "",
        );
        let columns = &result.type_check.typed_models["reader"];
        assert_eq!(
            (&columns[0].data_type, columns[0].nullable),
            (&RockyType::Unknown, true),
            "{reader}"
        );
    }
}

/// A `USING` or `NATURAL` key that one side exposes twice has no one type
/// either: DuckDB joins on the first column, not the later one (#3229).
#[test]
fn a_repeated_name_under_a_merged_join_is_unknown() {
    for reader in [
        "SELECT ts FROM raw.other AS o RIGHT JOIN up AS k(ts) USING (ts)",
        "SELECT ts FROM raw.other AS o FULL JOIN up AS k(ts) USING (ts)",
        "SELECT ts FROM raw.other AS o NATURAL RIGHT JOIN up AS k(ts)",
        "SELECT * FROM raw.other AS o RIGHT JOIN up AS k(ts) USING (ts)",
        "SELECT ts FROM up AS k(ts) JOIN raw.other AS o USING (ts)",
        "SELECT * FROM up AS k(ts) LEFT JOIN raw.other AS o USING (ts)",
    ] {
        let result = compile_reader(
            "SELECT id, CAST(ts AS DATE) AS ts FROM raw.events",
            reader,
            "",
        );
        let columns = &result.type_check.typed_models["reader"];
        let ts = columns.iter().find(|c| c.name == "ts").expect("ts column");
        assert_eq!(
            (&ts.data_type, ts.nullable),
            (&RockyType::Unknown, true),
            "{reader}: {columns:?}"
        );
    }
}

/// A star over a model whose positions are not known keeps every listed and
/// known name, and traces none (#3197).
#[test]
fn a_column_list_over_unknown_positions_traces_nothing() {
    let result = compile_reader(
        "SELECT *, 1 AS one FROM raw.unknown",
        "SELECT * FROM up AS k(a)",
        "",
    );
    let names: Vec<&str> = result
        .semantic_graph
        .model_schema("reader")
        .expect("schema")
        .columns
        .iter()
        .map(|c| c.name.as_str())
        .collect();
    assert_eq!(names, ["a", "one"]);
    assert!(
        result
            .semantic_graph
            .edges
            .iter()
            .all(|edge| &*edge.target.model != "reader"),
        "{:?}",
        result.semantic_graph.edges
    );
}

/// A star over a derived table or `WITH` name that stars a table, renamed by
/// a column list at any level, claims no renamed name (#3197).
#[test]
fn a_star_over_a_renamed_star_claims_no_replaced_name() {
    for (sql, expected, missing) in [
        (
            "SELECT * FROM (SELECT * FROM up AS k(a)) AS d",
            &["a", "ts", "s"][..],
            false,
        ),
        (
            "WITH i AS (SELECT * FROM up AS k(a, day)) SELECT * FROM i",
            &["a", "day", "s"],
            true,
        ),
        (
            "WITH i(a, day) AS (SELECT * FROM raw.events) SELECT * FROM i",
            &["a", "day", "s"],
            true,
        ),
        (
            "SELECT * FROM (SELECT * FROM up) AS d(a, day)",
            &["a", "day", "s"],
            true,
        ),
        (
            "WITH i AS (SELECT * FROM up) SELECT * FROM i AS k(a, day)",
            &["a", "day", "s"],
            true,
        ),
        // Lists compose by position.
        (
            "WITH i AS (SELECT * FROM up AS k(a, b)), x(c) AS (SELECT * FROM i) SELECT * FROM x",
            &["c", "b", "s"],
            true,
        ),
        // The outer star's modifiers name the new names, the inner star's
        // the table's own.
        (
            "SELECT * EXCLUDE (a) FROM (SELECT * FROM up) AS d(a)",
            &["ts", "s"],
            false,
        ),
        (
            "SELECT * FROM (SELECT * EXCLUDE (id) FROM up) AS d(a)",
            &["a", "s"],
            true,
        ),
    ] {
        let expected: Vec<String> = expected.iter().map(|name| (*name).to_string()).collect();
        assert_eq!(column_list_model(sql), (expected, missing), "{sql}");
    }
}

/// Where the positions are unknown, every listed and known name stays, so a
/// valid model is not refused (#3197).
#[test]
fn a_column_list_over_unknown_positions_of_a_star_drops_no_name() {
    for sql in [
        "WITH i AS (SELECT *, 1 AS v FROM up AS k(a)) SELECT * FROM i",
        "SELECT * FROM (SELECT * FROM up AS k(a) JOIN raw.other AS o ON o.id = k.ts) AS d",
        "SELECT * FROM (SELECT * FROM up, (SELECT 1 AS w)) AS d(a)",
        // The `*` under the plain `*` is not plain itself.
        "WITH x AS (SELECT ROW_NUMBER() OVER (ORDER BY s), * FROM up), \
         y(rn, a) AS (SELECT * FROM x) SELECT * FROM y",
        "WITH x AS (SELECT ROW_NUMBER() OVER (ORDER BY s), * FROM up), \
         y AS (SELECT * FROM x) SELECT * FROM y AS k(rn, a)",
        "WITH y(rn, a) AS (SELECT * FROM \
         (SELECT ROW_NUMBER() OVER (ORDER BY s), * FROM up) AS q) SELECT * FROM y",
        "WITH x AS (SELECT * FROM (SELECT 1 AS w), up), \
         y(w, a) AS (SELECT * FROM x) SELECT * FROM y",
    ] {
        let (names, missing) = column_list_model(sql);
        for name in ["a", "id", "ts"] {
            assert!(names.iter().any(|n| n == name), "{sql}: {names:?}");
        }
        assert!(!missing, "{sql}");
    }
}

/// A renamed column of a star traces to the column at its position, and a
/// name of unknown position traces to none (#3197).
#[test]
fn a_renamed_star_column_traces_by_position_or_not_at_all() {
    let traced = |reader: &str| -> Vec<(String, String)> {
        let result = compile_reader("SELECT id, ts FROM raw.events", reader, "");
        let mut edges: Vec<(String, String)> = result
            .semantic_graph
            .edges
            .iter()
            .filter(|e| &*e.target.model == "reader")
            .map(|e| (e.target.column.to_string(), e.source.column.to_string()))
            .collect();
        edges.sort();
        edges
    };
    let pair = |a: &str, b: &str| (a.to_string(), b.to_string());
    let renamed = vec![pair("a", "id"), pair("ts", "ts")];
    assert_eq!(
        traced("WITH i(a) AS (SELECT * FROM up) SELECT * FROM i"),
        renamed
    );
    assert_eq!(
        traced("WITH i AS (SELECT * FROM up AS k(a)) SELECT * FROM i"),
        renamed
    );
    assert_eq!(
        traced("WITH i AS (SELECT *, 1 AS v FROM up AS k(a)) SELECT * FROM i"),
        Vec::new()
    );
    // Two plain `*` keep the positions. An item before the inner `*` loses
    // them.
    assert_eq!(
        traced("WITH x AS (SELECT * FROM up), y(a) AS (SELECT * FROM x) SELECT * FROM y"),
        renamed
    );
    assert_eq!(
        traced(
            "WITH x AS (SELECT ROW_NUMBER() OVER (ORDER BY ts), * FROM up), \
             y(rn, a) AS (SELECT * FROM x) SELECT * FROM y"
        ),
        Vec::new()
    );
}

/// A star's `EXCLUDE` also drops a name that a list under it gave (#3197).
#[test]
fn an_excluded_name_of_a_column_list_is_not_listed() {
    let (names, missing) =
        column_list_model("SELECT * FROM (SELECT * EXCLUDE (a) FROM up AS k(a)) AS d");
    assert!(!names.iter().any(|n| n == "a"), "{names:?}");
    assert!(!missing);
}

/// The edges into `reader` as `(output, source column)`, its columns and its
/// lineage gaps.
#[allow(clippy::type_complexity)]
fn reader_lineage(up: &str, reader: &str) -> (Vec<(String, String)>, Vec<String>, Vec<LineageGap>) {
    let result = compile_reader(up, reader, "");
    let graph = &result.semantic_graph;
    let mut edges: Vec<(String, String)> = graph
        .edges
        .iter()
        .filter(|e| &*e.target.model == "reader")
        .map(|e| (e.target.column.to_string(), e.source.column.to_string()))
        .collect();
    edges.sort();
    let schema = graph.model_schema("reader").expect("schema");
    let names = schema.columns.iter().map(|c| c.name.clone()).collect();
    (edges, names, schema.lineage_gaps.clone().expect("gaps"))
}

/// An upstream whose columns are listed but not proven complete.
const UNPROVEN_UP: &str = "SELECT * FROM raw.events";
/// An upstream whose columns and positions are known.
const KNOWN_UP: &str = "SELECT id, ts FROM raw.events";

/// A list over a `*` that traces no column says so in the lineage gaps: the
/// upstream's positions are unknown, or the list has no place (#3197).
#[test]
fn a_column_list_that_traces_no_star_column_sets_the_gap() {
    for (up, reader) in [
        (
            UNPROVEN_UP,
            "WITH i(a) AS (SELECT * FROM up) SELECT * FROM i",
        ),
        (
            UNPROVEN_UP,
            "WITH i AS (SELECT * FROM up AS k(a)) SELECT * FROM i",
        ),
        (
            UNPROVEN_UP,
            "WITH i AS (SELECT * FROM up) SELECT * FROM i AS k(a)",
        ),
        // A list that changes nothing.
        (
            UNPROVEN_UP,
            "WITH i(id) AS (SELECT * FROM up) SELECT * FROM i",
        ),
        (UNPROVEN_UP, "SELECT * FROM up AS k(a)"),
        (
            KNOWN_UP,
            "WITH i AS (SELECT *, 1 AS v FROM up AS k(a)) SELECT * FROM i",
        ),
        // No column of the upstream is known.
        (
            "SELECT * FROM raw.unknown",
            "WITH i(a) AS (SELECT * FROM up) SELECT * FROM i",
        ),
        (
            "SELECT * FROM raw.unknown",
            "WITH d AS (SELECT * EXCLUDE (a) FROM up AS k(a)) SELECT * FROM d",
        ),
        // The star excludes every listed name.
        (
            KNOWN_UP,
            "WITH d AS (SELECT * EXCLUDE (a) FROM up AS k(a)) SELECT * FROM d",
        ),
    ] {
        let (edges, _, gaps) = reader_lineage(up, reader);
        assert_eq!(edges, [], "{reader}");
        assert_eq!(gaps, [LineageGap::UnresolvedStar], "{reader}");
    }
}

/// A listed name past the last known column of a source has no source column,
/// so the gap is set and the names before it still trace (#3197).
#[test]
fn a_column_list_longer_than_the_source_schema_sets_the_gap() {
    let pair = |a: &str, b: &str| (a.to_string(), b.to_string());
    for reader in [
        "SELECT * FROM raw.events AS k(a, b, c)",
        "WITH i(a, b, c) AS (SELECT * FROM raw.events) SELECT * FROM i",
    ] {
        let (edges, names, gaps) = reader_lineage(KNOWN_UP, reader);
        assert_eq!(names, ["a", "b", "c"], "{reader}");
        assert_eq!(edges, [pair("a", "id"), pair("b", "ts")], "{reader}");
        assert_eq!(gaps, [LineageGap::UnresolvedStar], "{reader}");
    }
}

/// A list whose every column traces sets no gap, and neither does a star with
/// no list over the same upstream (#3197).
#[test]
fn a_column_list_that_traces_every_column_sets_no_gap() {
    let pair = |a: &str, b: &str| (a.to_string(), b.to_string());
    for reader in [
        "WITH i(a) AS (SELECT * FROM up) SELECT * FROM i",
        "WITH i AS (SELECT * FROM up AS k(a)) SELECT * FROM i",
        "WITH i AS (SELECT * FROM up) SELECT * FROM i AS k(a)",
    ] {
        let (edges, _, gaps) = reader_lineage(KNOWN_UP, reader);
        assert_eq!(edges, [pair("a", "id"), pair("ts", "ts")], "{reader}");
        assert_eq!(gaps, [], "{reader}");
    }
    let (edges, _, gaps) =
        reader_lineage(UNPROVEN_UP, "WITH i AS (SELECT * FROM up) SELECT * FROM i");
    assert_eq!(edges, [pair("id", "id"), pair("ts", "ts")]);
    assert_eq!(gaps, []);
}

/// A listed name read by name inside a `WITH` body traces to no source, and
/// the gap reaches the query that reads the body (#3197).
#[test]
fn a_listed_name_read_inside_a_with_body_sets_the_gap() {
    for reader in [
        "WITH i(id) AS (SELECT * FROM up), x AS (SELECT id FROM i) SELECT * FROM x",
        "WITH i(id) AS (SELECT * FROM up), x AS (SELECT id FROM i), y AS (SELECT * FROM x) \
         SELECT id FROM y",
        "WITH i(a) AS (SELECT * FROM up), x AS (SELECT COALESCE(a, ts) AS c FROM i) \
         SELECT c FROM x",
        "WITH i AS (SELECT *, 1 AS v FROM up AS k(a)), x AS (SELECT a FROM i) SELECT * FROM x",
        "WITH x AS (SELECT k.a FROM up AS k(a)) SELECT * FROM x",
    ] {
        let (_, _, gaps) = reader_lineage(KNOWN_UP, reader);
        assert_eq!(gaps, [LineageGap::UnattributedColumn], "{reader}");
    }
    // A name the list does not give still traces, with no gap.
    for reader in [
        "WITH i(a) AS (SELECT * FROM up), x AS (SELECT ts FROM i) SELECT * FROM x",
        "WITH x AS (SELECT k.ts FROM up AS k(a)) SELECT * FROM x",
        "WITH i(a) AS (SELECT * FROM up), x AS (SELECT a FROM i) SELECT ts FROM up",
    ] {
        let (edges, _, gaps) = reader_lineage(KNOWN_UP, reader);
        assert_eq!(edges, [("ts".to_string(), "ts".to_string())], "{reader}");
        assert_eq!(gaps, [], "{reader}");
    }
}

/// A name one relation's star excludes is not listed, when another relation
/// has a star of its own (#3197).
#[test]
fn a_name_excluded_for_one_relation_is_not_listed() {
    let (edges, names, gaps) = reader_lineage(
        KNOWN_UP,
        "WITH d AS (SELECT k.* EXCLUDE (a), o.* FROM up AS k(a), raw.other AS o) SELECT * FROM d",
    );
    assert_eq!(names, ["id", "ts"]);
    assert_eq!(edges, []);
    assert_eq!(gaps, [LineageGap::UnresolvedStar]);
}

/// `up`, read as `up AS k(n)`, has two columns named `n`: `id` and `id AS n`.
const UP_WITH_TWO_N: &str = "SELECT id, id AS n, CAST(id AS VARCHAR) AS x FROM raw.events";

/// The types of the columns of `reader`, over [`UP_WITH_TWO_N`].
fn types_over_two_n(reader: &str) -> Vec<(String, RockyType)> {
    let result = compile_reader(UP_WITH_TWO_N, reader, "");
    result.type_check.typed_models["reader"]
        .iter()
        .map(|c| (c.name.clone(), c.data_type.clone()))
        .collect()
}

fn types(columns: &[(&str, RockyType)]) -> Vec<(String, RockyType)> {
    columns
        .iter()
        .map(|(name, data_type)| (name.to_string(), data_type.clone()))
        .collect()
}

/// A `USING` or `NATURAL` join drops only the first right column of a key's
/// name, so a later one keeps its place and type, as in DuckDB (#3244).
#[test]
fn a_merged_join_keeps_the_later_right_column_of_the_key_name() {
    for join in [
        "o JOIN up AS k(n) USING (n)",
        "o NATURAL JOIN up AS k(n)",
        "o FULL JOIN up AS k(n) USING (n)",
    ] {
        let reader = format!(
            "WITH o AS (SELECT id AS n, ts FROM raw.other) \
             SELECT d.b, d.c FROM (SELECT * FROM {join}) AS d(a, b, c)"
        );
        assert_eq!(
            types_over_two_n(&reader),
            types(&[("b", RockyType::Date), ("c", RockyType::Int64)]),
            "{join}"
        );
    }
}

/// A later left column of a key's name is not the key either (#3244).
#[test]
fn a_merged_join_keeps_the_later_left_column_of_the_key_name() {
    let reader = "WITH o AS (SELECT id AS n, ts FROM raw.other) \
                  SELECT d.b, d.c FROM (SELECT * FROM up AS k(n) JOIN o USING (n)) AS d(a, b, c)";
    assert_eq!(
        types_over_two_n(reader),
        types(&[("b", RockyType::Int64), ("c", RockyType::String)])
    );
}

/// `EXCLUDE` and `REPLACE` act on the first column of a name in each
/// relation, as in DuckDB (#3244).
#[test]
fn a_star_option_acts_on_the_first_column_of_a_repeated_name() {
    for (reader, expected) in [
        (
            "SELECT d.a FROM (SELECT * EXCLUDE (n) FROM up AS k(n)) AS d(a)",
            &[("a", RockyType::Int64)][..],
        ),
        (
            "SELECT d.a FROM (SELECT k.* EXCLUDE (N) FROM up AS k(n)) AS d(a)",
            &[("a", RockyType::Int64)],
        ),
        (
            "SELECT d.a, d.b FROM (SELECT * REPLACE (ts AS n) \
             FROM up AS k(n) CROSS JOIN raw.other) AS d(a, b)",
            &[("a", RockyType::Date), ("b", RockyType::Int64)],
        ),
        // Each relation's first `n` is excluded.
        (
            "WITH o AS (SELECT id AS n, ts FROM raw.other) \
             SELECT d.a, d.b FROM (SELECT * EXCLUDE (n) FROM o, up AS k(n)) AS d(a, b)",
            &[("a", RockyType::Date), ("b", RockyType::Int64)],
        ),
        // `REPLACE` keeps one new column and drops the other relation's.
        (
            "WITH o AS (SELECT id AS n, ts FROM raw.other) \
             SELECT d.b, d.c FROM (SELECT * REPLACE (ts AS n) FROM o, up AS k(n)) AS d(a, b, c)",
            &[("b", RockyType::Date), ("c", RockyType::Int64)],
        ),
    ] {
        assert_eq!(types_over_two_n(reader), types(expected), "{reader}");
    }
}

/// Another warehouse may act on a repeated name in another way, so nothing is
/// claimed about the columns there (#3244).
#[test]
fn a_star_option_on_a_repeated_name_is_unknown_off_duckdb() {
    let dir = tempfile::tempdir().unwrap();
    write_model(dir.path(), "up", "up", UP_WITH_TWO_N, "");
    write_model(
        dir.path(),
        "reader",
        "reader",
        "SELECT d.a FROM (SELECT * EXCLUDE (n) FROM up AS k(n)) AS d(a)",
        "",
    );
    let result = compile(&CompilerConfig {
        models_dir: dir.path().to_path_buf(),
        source_schemas: HashMap::from([(
            "raw.events".to_string(),
            vec![column("id", RockyType::Int64)],
        )]),
        target_dialects: TargetDialects::uniform(Some(OperandDialect::Snowflake).into()),
        ..Default::default()
    })
    .expect("compile");
    let columns = &result.type_check.typed_models["reader"];
    assert_eq!(columns[0].data_type, RockyType::Unknown, "{columns:?}");
}

/// `NATURAL` pairs the k-th column of a name on each side and drops every
/// paired right column, as in DuckDB (#3244).
#[test]
fn a_natural_join_drops_every_paired_right_column() {
    // `n`, `n`, `x`, then `raw.other`.
    let reader = "SELECT d.c, d.e FROM (SELECT * FROM up AS k(n) \
                  NATURAL JOIN up AS k2(n), raw.other) AS d(a, b, c, f, e)";
    assert_eq!(
        types_over_two_n(reader),
        types(&[("c", RockyType::String), ("e", RockyType::Date)]),
        "{reader}"
    );
}

/// A right column with no left partner stays, and so does the type of a left
/// one (#3244).
#[test]
fn a_natural_join_keeps_an_unpaired_column_of_either_side() {
    let extra_left = "WITH o AS (SELECT id AS n FROM raw.other) \
                      SELECT d.b, d.c FROM (SELECT * FROM up AS k(n) NATURAL JOIN o) AS d(a, b, c)";
    assert_eq!(
        types_over_two_n(extra_left),
        types(&[("b", RockyType::Int64), ("c", RockyType::String)])
    );
    let extra_right = "WITH o AS (SELECT id AS n, id AS n, ts AS n FROM raw.other) \
                       SELECT d.d FROM (SELECT * FROM up AS k(n) NATURAL JOIN o) AS d(a, b, c, d)";
    assert_eq!(
        types_over_two_n(extra_right),
        types(&[("d", RockyType::Date)])
    );
}

/// A later left column that `NATURAL` pairs is a merged key, so an outer join
/// can read it from the right side (#3244).
#[test]
fn a_paired_later_left_column_has_no_known_type() {
    for join in ["NATURAL RIGHT JOIN", "NATURAL FULL JOIN", "NATURAL JOIN"] {
        let reader = format!(
            "WITH o AS (SELECT id AS n, ts AS n FROM raw.other) \
             SELECT d.b FROM (SELECT * FROM up AS k(n) {join} o) AS d(a, b, c)"
        );
        assert_eq!(
            types_over_two_n(&reader),
            types(&[("b", RockyType::Unknown)]),
            "{join}"
        );
    }
}

/// The types of the columns of `reader` on a warehouse that is not DuckDB.
fn types_off_duckdb(reader: &str) -> Vec<(String, RockyType)> {
    let result = compile_reader_on(UP_WITH_TWO_N, reader, "", OperandDialect::Snowflake);
    result.type_check.typed_models["reader"]
        .iter()
        .map(|c| (c.name.clone(), c.data_type.clone()))
        .collect()
}

/// A query Rocky cannot read has an unknown number of columns, so a `*` over
/// it and another relation claims no position (#3244).
#[test]
fn a_star_over_an_unread_derived_table_claims_no_position() {
    for from in [
        "(SELECT * EXCLUDE (n) FROM up AS k(n)) AS e, raw.other",
        "(SELECT * REPLACE (x AS n) FROM raw.other, up AS k(n)) AS e, raw.other",
        "(SELECT id FROM up UNION ALL SELECT id, ts FROM raw.other) AS e, raw.other",
        "(raw.other CROSS JOIN (SELECT * EXCLUDE (n) FROM up AS k(n)) AS e) AS j, raw.events",
    ] {
        for star in ["*", "e.*, raw.other.*"] {
            // `e` is not a qualifier outside the parentheses.
            if from.starts_with("(raw") && star != "*" {
                continue;
            }
            let reader = format!("SELECT d.a, d.b FROM (SELECT {star} FROM {from}) AS d(a, b)");
            assert_eq!(
                types_off_duckdb(&reader),
                types(&[("a", RockyType::Unknown), ("b", RockyType::Unknown)]),
                "{reader}"
            );
        }
    }
}

/// Another warehouse may merge a repeated key in another way (#3244).
#[test]
fn a_merged_join_over_a_repeated_key_claims_no_position_off_duckdb() {
    for join in ["NATURAL JOIN o", "JOIN o USING (n)"] {
        let reader = format!(
            "WITH o AS (SELECT id AS n, ts FROM raw.other) \
             SELECT d.c FROM (SELECT * FROM up AS k(n) {join}) AS d(a, b, c)"
        );
        assert_eq!(
            types_off_duckdb(&reader),
            types(&[("c", RockyType::Unknown)]),
            "{join}"
        );
    }
}

/// Every column of `reader` has no known type, over `up`, on DuckDB and on
/// another warehouse.
fn assert_claims_nothing(up: &str, reader: &str) {
    for dialect in [OperandDialect::DuckDb, OperandDialect::Snowflake] {
        let result = compile_reader_on(up, reader, "", dialect);
        let columns = &result.type_check.typed_models["reader"];
        assert!(!columns.is_empty(), "{reader}");
        for col in columns {
            assert_eq!(
                col.data_type,
                RockyType::Unknown,
                "{dialect:?}: {reader}: {columns:?}"
            );
            assert!(col.nullable, "{dialect:?}: {reader}: {columns:?}");
        }
    }
}

/// DuckDB names the second `n` of `up AS k(n)` as `n_1`, and `NATURAL` pairs
/// it with a real `n_1` on the other side. Nothing is claimed there (#3244).
#[test]
fn a_natural_join_with_a_real_column_named_like_a_rename_claims_nothing() {
    for join in [
        "NATURAL JOIN",
        "NATURAL LEFT JOIN",
        "NATURAL RIGHT JOIN",
        "NATURAL FULL JOIN",
    ] {
        for o in [
            "SELECT id AS n, CAST(id AS VARCHAR) AS n_1 FROM raw.other",
            "SELECT id AS n, CAST(id AS VARCHAR) AS N_1 FROM raw.other",
            // The only common name is the one DuckDB gives.
            "SELECT CAST(id AS VARCHAR) AS n_1, ts FROM raw.other",
        ] {
            assert_claims_nothing(
                UP_WITH_TWO_N,
                &format!(
                    "WITH o AS ({o}) SELECT d.a, d.b, d.c \
                     FROM (SELECT * FROM up AS k(n) {join} o) AS d(a, b, c)"
                ),
            );
            // The same, with the repeated name on the right.
            assert_claims_nothing(
                UP_WITH_TWO_N,
                &format!(
                    "WITH o AS ({o}) SELECT d.a, d.b, d.c \
                     FROM (SELECT * FROM o {join} up AS k(n)) AS d(a, b, c)"
                ),
            );
            // An alias on the parenthesised join renames by position too.
            assert_claims_nothing(
                UP_WITH_TWO_N,
                &format!(
                    "WITH o AS ({o}) SELECT j.a, j.b, j.c \
                     FROM (up AS k(n) {join} o) AS j(a, b, c)"
                ),
            );
            assert_claims_nothing(
                UP_WITH_TWO_N,
                &format!("WITH o AS ({o}) SELECT n_1 AS a FROM up AS k(n) {join} o"),
            );
        }
    }
}

/// Here the real `n_2` is beside the repeated `n`, and DuckDB pairs it with
/// the third `n` of `o` (#3244).
#[test]
fn a_star_after_a_natural_join_on_a_renamed_column_claims_no_position() {
    assert_claims_nothing(
        "SELECT id, id AS n, ts AS n_2 FROM raw.events",
        "WITH o AS (SELECT id AS n, id AS n, ts AS n FROM raw.other) \
         SELECT d.a, d.b, d.c, d.d \
         FROM (SELECT * FROM up AS k(n) NATURAL JOIN o, raw.other) AS d(a, b, c, d)",
    );
}

/// `up` with a real `n_1`: DuckDB names `up AS k(n)` as `n`, `n_1`, `n_1_1`.
const UP_WITH_A_REAL_N_1: &str = "SELECT id, id AS n, ts AS n_1 FROM raw.events";

/// A read by a name that DuckDB may give to a later repeated column claims
/// nothing, with or without a real column of that name (#3247).
#[test]
fn a_name_duckdb_may_give_a_repeated_column_claims_nothing() {
    for up in [UP_WITH_A_REAL_N_1, UP_WITH_TWO_N] {
        for reader in [
            "SELECT d.a FROM (SELECT k.n_1 FROM up AS k(n)) AS d(a)",
            "SELECT d.a FROM (SELECT k.N_1 FROM up AS k(n)) AS d(a)",
            "SELECT d.a FROM (SELECT n_1 FROM up AS k(n)) AS d(a)",
            "SELECT d.a, d.b FROM (SELECT * EXCLUDE (n_1) FROM up AS k(n)) AS d(a, b)",
            "SELECT d.a, d.b FROM (SELECT k.* EXCLUDE (n_1) FROM up AS k(n)) AS d(a, b)",
            "SELECT d.a, d.b FROM (SELECT * REPLACE (TRUE AS n_1) FROM up AS k(n)) AS d(a, b)",
            "WITH o AS (SELECT id AS n_1, ts FROM raw.other) SELECT d.a, d.b, d.c, d.d \
             FROM (SELECT * FROM up AS k(n) JOIN o USING (n_1)) AS d(a, b, c, d)",
        ] {
            assert_claims_nothing(up, reader);
        }
    }
}

/// The real `n_1` can come first, and can be in a CTE or a model whose alias
/// hides the first `n` (#3247).
#[test]
fn a_real_column_named_like_a_rename_leaves_a_star_unknown() {
    for reader in [
        "WITH o AS (SELECT ts AS n_1, id AS n, ts AS n FROM raw.other) \
         SELECT d.a, d.b, d.c FROM (SELECT * FROM o) AS d(a, b, c)",
        "WITH o AS (SELECT id AS n, id AS n, ts AS n_1 FROM raw.other) \
         SELECT z.n_1 AS a, z.n AS b FROM o AS z(q)",
        "SELECT d.a, d.b, d.c FROM (SELECT * FROM raw.other AS k(n_1, n) \
         NATURAL JOIN up AS k2(n)) AS d(a, b, c)",
    ] {
        assert_claims_nothing(UP_WITH_TWO_N, reader);
    }
}

/// On DuckDB the column that `EXCLUDE (n)` leaves is `n_1`, not `n`, so a
/// later join does not merge it with a real `n` (#3244).
#[test]
fn a_later_repeated_column_keeps_its_duckdb_name() {
    for (reader, expected) in [
        (
            "WITH o AS (SELECT CAST(id AS VARCHAR) AS n, ts, id AS x FROM raw.other) \
             SELECT e.b, e.d FROM (SELECT * FROM (SELECT * EXCLUDE (n) FROM up AS k(n)) AS d \
             NATURAL JOIN o) AS e(a, b, c, d)",
            &[("b", RockyType::Unknown), ("d", RockyType::Date)][..],
        ),
        (
            "SELECT d.n_1 AS a FROM (SELECT * EXCLUDE (n) FROM up AS k(n)) AS d",
            &[("a", RockyType::Int64)],
        ),
    ] {
        assert_eq!(types_over_two_n(reader), types(expected), "{reader}");
    }
}

/// A `*` over a relation that only repeats a name keeps its types, and so
/// does a real `n_1` where no `n` repeats (#3247).
#[test]
fn a_name_like_a_rename_is_typed_where_nothing_repeats() {
    for (reader, expected) in [
        (
            "WITH o AS (SELECT id AS n, ts AS n_1 FROM raw.other) SELECT o.n_1 AS a FROM o",
            &[("a", RockyType::Date)][..],
        ),
        (
            "WITH o AS (SELECT id AS n, ts AS n_1 FROM raw.other) \
             SELECT d.a, d.b FROM (SELECT * FROM o JOIN raw.events AS e(n, u) USING (n)) \
             AS d(a, b, c)",
            &[("a", RockyType::Int64), ("b", RockyType::Date)],
        ),
        (
            "WITH o AS (SELECT id AS n, ts AS n FROM raw.other) \
             SELECT d.a, d.b FROM (SELECT * FROM o) AS d(a, b)",
            &[("a", RockyType::Int64), ("b", RockyType::Date)],
        ),
        ("SELECT k.x FROM up AS k(n)", &[("x", RockyType::String)]),
    ] {
        assert_eq!(types_over_two_n(reader), types(expected), "{reader}");
    }
}

/// Lineage finds a real `n_1` by name too, so its type does not stand where
/// inference says it is not known, with no column list in the SQL (#3247).
#[test]
fn a_real_column_named_like_a_rename_takes_no_type_from_lineage() {
    for reader in [
        "WITH o AS (SELECT id AS n, id AS n, ts AS n_1 FROM raw.other) SELECT r.n_1 FROM o AS r",
        "SELECT d.n_1 AS a FROM (SELECT id AS n, id AS n, ts AS n_1 FROM raw.other) AS d",
        "SELECT MAX(d.n_1) AS a FROM (SELECT id AS n, id AS n, ts AS n_1 FROM raw.other) AS d",
        "WITH o AS (SELECT id AS n, ts AS n_1 FROM raw.other), p AS (SELECT id AS n FROM raw.other) \
         SELECT d.n_1 AS a FROM (SELECT p.n, o.* FROM p CROSS JOIN o) AS d",
    ] {
        assert_claims_nothing(UP_WITH_TWO_N, reader);
    }
    // The model's own output: DuckDB creates the table with `n`, `n_1`, `n_1_1`.
    for expr in ["ts", "CAST(id AS VARCHAR)", "MAX(id)"] {
        for reader in [
            format!("SELECT id AS n, id AS n, {expr} AS n_1 FROM raw.other GROUP BY ALL"),
            format!(
                "WITH o AS (SELECT {expr} AS n_1 FROM raw.other GROUP BY ALL) \
                 SELECT a.id AS n, a.id AS n, o.* FROM raw.events AS a CROSS JOIN o"
            ),
        ] {
            let result = compile_reader(UP_WITH_TWO_N, &reader, "");
            let columns = &result.type_check.typed_models["reader"];
            let n_1 = columns.iter().find(|c| c.name == "n_1").expect("n_1");
            assert_eq!(n_1.data_type, RockyType::Unknown, "{reader}: {columns:?}");
        }
    }
}

/// Inference that fails before it reads the repeated name cannot rule the
/// rename out, so a real `n_1` takes no type from lineage (#3277).
#[test]
fn a_failed_inference_leaves_a_real_column_named_like_a_rename_unknown() {
    const BAD: &str = "bad AS (SELECT * EXCLUDE (n_1) \
                       FROM (SELECT id AS n, id AS n FROM raw.events) AS q)";
    const O: &str = "o AS (SELECT id AS n, id AS n, ts AS n_1 FROM raw.other)";
    for reader in [
        format!("WITH {BAD}, {O} SELECT MAX(r.n_1) AS a FROM o AS r"),
        format!("WITH {BAD}, {O} SELECT r.n_1 AS a FROM o AS r"),
        format!(
            "WITH {O} SELECT r.n_1 AS a FROM o AS r UNION BY NAME SELECT ts AS a FROM raw.other"
        ),
        format!("WITH {BAD} SELECT id AS n, id AS n, ts AS n_1 FROM raw.other"),
        format!("SELECT MAX(r.n_1) AS a FROM (WITH {BAD}, {O} SELECT * FROM o) AS r"),
        format!("SELECT MAX(r.n_1) AS a FROM (WITH {BAD}, {O} SELECT n_1 FROM o) AS r"),
        format!("SELECT r.n_1 AS a FROM (WITH {BAD}, {O} SELECT n_1 FROM o) AS r"),
        format!("SELECT r.n_1 AS a FROM (WITH {BAD}, {O} SELECT * FROM o) AS r"),
        format!(
            "WITH w AS (SELECT * FROM (WITH {BAD}, {O} SELECT * FROM o) AS q) SELECT MAX(r.n_1) AS a FROM w AS r"
        ),
    ] {
        let result = compile_reader(UP_WITH_TWO_N, &reader, "");
        let columns = &result.type_check.typed_models["reader"];
        let column = columns
            .iter()
            .find(|c| c.name == "a" || c.name == "n_1")
            .expect("output");
        assert_eq!(
            column.data_type,
            RockyType::Unknown,
            "{reader}: {columns:?}"
        );
    }
}

/// A bare name after a `NATURAL` or `USING` join can read a side Rocky cannot
/// read, so it does not take the type of the other side (#3247).
#[test]
fn a_bare_name_merged_with_an_unread_side_is_unknown() {
    let nested = "(up AS k(n) NATURAL JOIN (SELECT ts AS n_1 FROM raw.other) AS p) AS e(n)";
    let unread = "(SELECT * EXCLUDE (n_1) FROM up AS k(n)) AS e";
    for reader in [
        format!("SELECT n AS a FROM {nested} NATURAL JOIN up AS r(q)"),
        format!("SELECT n AS a FROM {nested} JOIN up AS r(q) USING (n)"),
        format!("SELECT n AS a FROM up AS r(q) NATURAL JOIN {nested}"),
        format!("SELECT n AS a FROM up AS r(q) JOIN {nested} USING (n)"),
        format!("SELECT d.a FROM (SELECT n FROM {unread} NATURAL JOIN up AS r) AS d(a)"),
        format!("SELECT d.a FROM (SELECT n FROM {unread} JOIN up AS r USING (n)) AS d(a)"),
    ] {
        assert_claims_nothing(UP_WITH_TWO_N, &reader);
    }
}

/// The columns of `reader` over `up` (`id`, `n`, `x`), with the traced
/// `(source column, output column)` pairs, on the warehouse `dialect`.
fn repeated_name_model(
    sql: &str,
    dialect: OperandDialect,
) -> (Vec<String>, Vec<(String, String)>, bool) {
    let dir = tempfile::tempdir().unwrap();
    write_model(
        dir.path(),
        "up",
        "up",
        "SELECT id, n, x FROM raw.events",
        "",
    );
    write_model(dir.path(), "reader", "reader", sql, "");
    let result = compile(&CompilerConfig {
        models_dir: dir.path().to_path_buf(),
        source_schemas: HashMap::from([(
            "raw.events".to_string(),
            vec![
                column("id", RockyType::Int64),
                column("n", RockyType::String),
                column("x", RockyType::Int64),
            ],
        )]),
        target_dialects: TargetDialects::uniform(Some(dialect).into()),
        ..Default::default()
    })
    .expect("compile");
    let graph = &result.semantic_graph;
    let schema = graph.model_schema("reader").expect("reader");
    let columns = schema.columns.iter().map(|c| c.name.clone()).collect();
    let mut traced: Vec<(String, String)> = graph
        .edges
        .iter()
        .filter(|edge| &*edge.target.model == "reader")
        .map(|edge| {
            (
                edge.source.column.to_string(),
                edge.target.column.to_string(),
            )
        })
        .collect();
    traced.sort();
    let unresolved = schema
        .lineage_gaps
        .as_ref()
        .is_some_and(|gaps| gaps.contains(&LineageGap::UnresolvedStar));
    (columns, traced, unresolved)
}

/// DuckDB applies a star option to the first column of a repeated name and
/// calls the later one `n_1` (#3246). Checked on DuckDB 2.0.1.
#[test]
fn a_star_option_on_a_repeated_name_keeps_the_later_column_on_duckdb() {
    for (sql, columns, traced) in [
        (
            "SELECT * EXCLUDE (n) FROM up AS k(n)",
            &["n_1", "x"][..],
            &[("n", "n_1"), ("x", "x")][..],
        ),
        (
            "SELECT k.* EXCLUDE (n) FROM up AS k(n)",
            &["n_1", "x"],
            &[("n", "n_1"), ("x", "x")],
        ),
        (
            "SELECT * EXCLUDE (n_1) FROM up AS k(n)",
            &["n", "x"],
            &[("id", "n"), ("x", "x")],
        ),
        (
            "SELECT * REPLACE (1 AS n) FROM up AS k(n)",
            &["n", "n_1", "x"],
            &[("n", "n_1"), ("x", "x")],
        ),
        (
            "SELECT * EXCLUDE (n) FROM raw.events AS k(n)",
            &["n_1", "x"],
            &[("n", "n_1"), ("x", "x")],
        ),
    ] {
        let (got_columns, got_traced, _) = repeated_name_model(sql, OperandDialect::DuckDb);
        assert_eq!(got_columns, columns, "{sql}");
        let traced: Vec<(String, String)> = traced
            .iter()
            .map(|(from, to)| (from.to_string(), to.to_string()))
            .collect();
        assert_eq!(got_traced, traced, "{sql}");
    }

    // A derived table's column list.
    let (columns, _, _) = repeated_name_model(
        "SELECT * EXCLUDE (n) FROM (SELECT * FROM up) AS d(n)",
        OperandDialect::DuckDb,
    );
    assert_eq!(columns, ["n_1", "x"]);
}

/// No rule is known for another warehouse, so the star is unresolved there
/// (#3246).
#[test]
fn a_star_option_on_a_repeated_name_is_unresolved_off_duckdb() {
    for sql in [
        "SELECT * EXCLUDE (n) FROM up AS k(n)",
        "SELECT * EXCLUDE (n) FROM raw.events AS k(n)",
        "SELECT * EXCLUDE (n) FROM (SELECT * FROM up) AS d(n)",
    ] {
        let (_, _, unresolved) = repeated_name_model(sql, OperandDialect::Snowflake);
        assert!(unresolved, "{sql}");
    }
}

/// The typed columns of model `reader` over model `up`, which outputs `N`
/// (BIGINT) and `n` (VARCHAR), and the source tables `raw.a (n BIGINT)` and
/// `raw.b (n VARCHAR)`.
fn twin_and_key_types(sql: &str, target: OperandTarget) -> Vec<(String, RockyType)> {
    let dir = tempfile::tempdir().unwrap();
    write_model(
        dir.path(),
        "up",
        "up",
        "SELECT CAST(x AS BIGINT) AS N, CAST(x AS VARCHAR) AS n FROM raw.e",
        "",
    );
    write_model(dir.path(), "reader", "reader", sql, "");
    let result = compile(&CompilerConfig {
        models_dir: dir.path().to_path_buf(),
        source_schemas: HashMap::from([
            ("raw.e".to_string(), vec![column("x", RockyType::Int64)]),
            ("raw.a".to_string(), vec![column("n", RockyType::Int64)]),
            ("raw.b".to_string(), vec![column("n", RockyType::String)]),
        ]),
        target_dialects: TargetDialects::uniform(target),
        ..Default::default()
    })
    .expect("compile");
    result.type_check.typed_models["reader"]
        .iter()
        .map(|c| (c.name.clone(), c.data_type.clone()))
        .collect()
}

/// DuckDB reads the first of `N` and `n` by either spelling, so no read of
/// them takes the type of the one that is spelled alike (#3278). Checked on
/// DuckDB 2.0.1.
#[test]
fn a_read_of_case_twins_takes_no_type_from_the_spelling() {
    for sql in [
        "SELECT up.n FROM up",
        "SELECT n FROM up",
        "SELECT n AS m FROM up",
        "SELECT MAX(n) AS m FROM up",
        "WITH w AS (SELECT n FROM up) SELECT n FROM w",
        "SELECT * FROM up",
    ] {
        for (name, ty) in twin_and_key_types(sql, Some(OperandDialect::DuckDb).into()) {
            assert_eq!(ty, RockyType::Unknown, "{sql}: {name}");
        }
    }
    // A cast states its type whatever it reads.
    assert_eq!(
        twin_and_key_types(
            "SELECT CAST(n AS VARCHAR) AS m FROM up",
            Some(OperandDialect::DuckDb).into()
        ),
        [("m".to_string(), RockyType::String)]
    );
}

/// ClickHouse matches column names as spelled, so `n` is one column there.
#[test]
fn a_read_of_case_twins_keeps_its_type_on_clickhouse() {
    assert_eq!(
        twin_and_key_types(
            "SELECT up.n FROM up",
            OperandTarget::Targets {
                dialects: Vec::new(),
                unruled: vec!["clickhouse".to_string()],
            }
        ),
        [("n".to_string(), RockyType::String)]
    );
}

/// A `USING` key whose sides differ in type has the type of the side the
/// warehouse takes it from, which is the right one after a `RIGHT JOIN`. A
/// `*` over such a join claims neither (#3278).
#[test]
fn a_star_over_a_using_key_of_two_types_claims_none() {
    for sql in [
        "SELECT * FROM raw.a AS a JOIN raw.b AS b USING (n)",
        "SELECT * FROM raw.a AS a RIGHT JOIN raw.b AS b USING (n)",
        "SELECT * FROM raw.a AS a NATURAL RIGHT JOIN raw.b AS b",
        "WITH w AS (SELECT * FROM raw.a AS a RIGHT JOIN raw.b AS b USING (n)) SELECT * FROM w",
    ] {
        for dialect in [OperandDialect::DuckDb, OperandDialect::Snowflake] {
            assert_eq!(
                twin_and_key_types(sql, Some(dialect).into()),
                [("n".to_string(), RockyType::Unknown)],
                "{sql}"
            );
        }
    }
    // A qualified read names one side.
    assert_eq!(
        twin_and_key_types(
            "SELECT a.n FROM raw.a AS a RIGHT JOIN raw.b AS b USING (n)",
            Some(OperandDialect::DuckDb).into()
        ),
        [("n".to_string(), RockyType::Int64)]
    );
    // Sides that agree keep the type.
    assert_eq!(
        twin_and_key_types(
            "SELECT * FROM raw.a AS a JOIN raw.a AS b USING (n)",
            Some(OperandDialect::DuckDb).into()
        ),
        [("n".to_string(), RockyType::Int64)]
    );
}

/// The `(type, nullable)` of `reader`'s one column over `raw.a (n BIGINT NOT
/// NULL)` and `raw.b (n INTEGER NOT NULL)`.
fn two_type_key_column(sql: &str, dialect: OperandDialect) -> (RockyType, bool) {
    let dir = tempfile::tempdir().unwrap();
    write_model(dir.path(), "reader", "reader", sql, "");
    let not_null = |data_type| TypedColumn {
        name: "n".to_string(),
        data_type,
        nullable: false,
    };
    let result = compile(&CompilerConfig {
        models_dir: dir.path().to_path_buf(),
        source_schemas: HashMap::from([
            ("raw.a".to_string(), vec![not_null(RockyType::Int64)]),
            ("raw.b".to_string(), vec![not_null(RockyType::Int32)]),
        ]),
        target_dialects: TargetDialects::uniform(Some(dialect).into()),
        ..Default::default()
    })
    .expect("compile");
    let columns = &result.type_check.typed_models["reader"];
    assert_eq!(columns.len(), 1, "{sql}: {columns:?}");
    (columns[0].data_type.clone(), columns[0].nullable)
}

/// A `COALESCE` over a `USING` key of two types is still non-null, though
/// the key has no one type. A `*` claims no type (#3335).
#[test]
fn a_coalesce_over_a_using_key_of_two_types_is_not_null() {
    let from = "FROM raw.a AS a FULL OUTER JOIN raw.b AS b USING (n)";
    for dialect in [OperandDialect::DuckDb, OperandDialect::Snowflake] {
        for select in ["COALESCE(n, 0) AS n", "IFNULL(n, 0) AS n"] {
            let (_, nullable) = two_type_key_column(&format!("SELECT {select} {from}"), dialect);
            assert!(!nullable, "{select}");
        }
        assert_eq!(
            two_type_key_column(&format!("SELECT * {from}"), dialect).0,
            RockyType::Unknown
        );
    }
}
