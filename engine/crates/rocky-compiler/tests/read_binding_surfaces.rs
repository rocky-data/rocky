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
use rocky_compiler::operand_check::{OperandDialect, TargetDialects, check_operand_types};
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
/// type the self-read took.
#[test]
fn a_self_read_is_typed_from_the_schema_cache_in_every_check() {
    let run = |cached: bool| {
        let dir = tempfile::tempdir().unwrap();
        write_model(
            dir.path(),
            "orders",
            "orders",
            "SELECT CAST(SUM(status) AS INTEGER) AS status FROM orders",
            "",
        );
        let source_schemas = if cached {
            HashMap::from([(
                "orders".to_string(),
                vec![column("status", RockyType::String)],
            )])
        } else {
            HashMap::new()
        };
        let result = compile(&CompilerConfig {
            models_dir: dir.path().to_path_buf(),
            source_schemas,
            target_dialects: TargetDialects::uniform(Some(OperandDialect::DuckDb).into()),
            ..Default::default()
        })
        .expect("compile");
        assert_eq!(
            result.type_check.typed_models["orders"][0].data_type,
            RockyType::Int32,
            "the CAST types the output"
        );
        let operands = check_operand_types(
            &result.project.models,
            &result.semantic_graph,
            &result.type_check.typed_models,
            &result.type_check.shadowed_sources,
            Some(OperandDialect::DuckDb),
        );
        operands
            .iter()
            .map(|d| d.code.to_string())
            .collect::<Vec<_>>()
    };
    // Cached as a string: refused. Before, the operand check took the
    // model's own `status INTEGER` and passed it.
    assert_eq!(run(true), vec!["E042"]);
    // No cache entry: unknown, not refused.
    assert!(run(false).is_empty(), "{:?}", run(false));
}
