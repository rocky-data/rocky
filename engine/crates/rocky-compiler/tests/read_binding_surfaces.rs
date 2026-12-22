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
    OperandDialect, TargetDialects, check_operand_types_per_model,
};
use rocky_compiler::types::{RockyType, TypedColumn};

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

/// A star spelled exactly like a mixed-case model name is typed by that name
/// (`binding_decides`), so it must not take columns from the table the read
/// reaches: names and types would come from two tables. Model `Customers`
/// writes `customers_v2` and model `dim_customers` writes `customers`. Model
/// `Orders` writes `orders_v2` and `main.orders` is a source table. A spelling
/// that names no model still expands.
#[test]
fn a_star_over_a_mixed_case_model_name_is_not_expanded_from_another_table() {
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
    assert!(columns("star").is_empty(), "{:?}", columns("star"));
    assert!(columns("in_cte").is_empty(), "{:?}", columns("in_cte"));
    // Only `k2`'s column: nothing from the source table `orders`.
    assert_eq!(columns("src"), ["n"]);
    assert_eq!(columns("other_spelling"), ["id", "x"]);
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
