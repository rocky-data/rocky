//! Integration tests using fixture projects.
//!
//! These tests exercise the full compile() pipeline end-to-end
//! with real model files on disk.

use std::collections::HashMap;
use std::path::PathBuf;

use rocky_compiler::compile::{CompilerConfig, compile, compile_with_db};
use rocky_compiler::project::Project;
use rocky_compiler::salsa_compile::{RockyDatabase, file_typecheck, read_source};
use rocky_compiler::semantic::build_semantic_graph;

fn fixture_path(name: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests")
        .join("fixtures")
        .join(name)
}

// ---- Simple SQL project ----

#[test]
fn test_simple_project_loads() {
    let models_dir = fixture_path("simple_project/models");
    let project = Project::load(&models_dir, None).unwrap();

    assert_eq!(project.model_count(), 3);
    assert!(project.model("raw_orders").is_some());
    assert!(project.model("customer_orders").is_some());
    assert!(project.model("revenue_summary").is_some());
}

#[test]
fn test_simple_project_dag_order() {
    let models_dir = fixture_path("simple_project/models");
    let project = Project::load(&models_dir, None).unwrap();

    // raw_orders → customer_orders → revenue_summary
    let raw_pos = project
        .execution_order
        .iter()
        .position(|n| n == "raw_orders")
        .unwrap();
    let co_pos = project
        .execution_order
        .iter()
        .position(|n| n == "customer_orders")
        .unwrap();
    let rs_pos = project
        .execution_order
        .iter()
        .position(|n| n == "revenue_summary")
        .unwrap();

    assert!(
        raw_pos < co_pos,
        "raw_orders must execute before customer_orders"
    );
    assert!(
        co_pos < rs_pos,
        "customer_orders must execute before revenue_summary"
    );
}

#[test]
fn test_simple_project_execution_layers() {
    let models_dir = fixture_path("simple_project/models");
    let project = Project::load(&models_dir, None).unwrap();

    // Should have 3 layers (linear chain)
    assert_eq!(project.layers.len(), 3);
    assert_eq!(project.layers[0], vec!["raw_orders"]);
    assert_eq!(project.layers[1], vec!["customer_orders"]);
    assert_eq!(project.layers[2], vec!["revenue_summary"]);
}

#[test]
fn test_simple_project_semantic_graph() {
    let models_dir = fixture_path("simple_project/models");
    let project = Project::load(&models_dir, None).unwrap();
    let graph = build_semantic_graph(&project, &HashMap::new()).unwrap();

    assert_eq!(graph.models.len(), 3);

    // customer_orders should have raw_orders as upstream
    let co = graph.model_schema("customer_orders").unwrap();
    assert_eq!(co.upstream, vec!["raw_orders"]);

    // revenue_summary should have customer_orders as upstream
    let rs = graph.model_schema("revenue_summary").unwrap();
    assert_eq!(rs.upstream, vec!["customer_orders"]);

    // raw_orders has no model upstream (external source)
    let ro = graph.model_schema("raw_orders").unwrap();
    assert!(ro.upstream.is_empty());
}

#[test]
fn test_simple_project_full_compile() {
    let config = CompilerConfig {
        models_dir: fixture_path("simple_project/models"),
        contracts_dir: None,
        source_schemas: HashMap::new(),
        ..Default::default()
    };

    let result = compile(&config).unwrap();

    assert_eq!(result.project.model_count(), 3);
    assert!(!result.has_errors, "simple project should have no errors");
    assert_eq!(result.semantic_graph.models.len(), 3);
}

#[test]
fn test_simple_project_lineage_edges() {
    let config = CompilerConfig {
        models_dir: fixture_path("simple_project/models"),
        contracts_dir: None,
        source_schemas: HashMap::new(),
        ..Default::default()
    };

    let result = compile(&config).unwrap();

    // There should be lineage edges from raw_orders → customer_orders
    let co_edges: Vec<_> = result
        .semantic_graph
        .edges
        .iter()
        .filter(|e| &*e.target.model == "customer_orders")
        .collect();
    assert!(
        !co_edges.is_empty(),
        "customer_orders should have lineage edges from raw_orders"
    );

    // And from customer_orders → revenue_summary
    let rs_edges: Vec<_> = result
        .semantic_graph
        .edges
        .iter()
        .filter(|e| &*e.target.model == "revenue_summary")
        .collect();
    assert!(
        !rs_edges.is_empty(),
        "revenue_summary should have lineage edges from customer_orders"
    );
}

// ---- Mixed .sql/.rocky project ----

#[test]
fn test_mixed_project_loads() {
    let models_dir = fixture_path("mixed_project/models");
    let project = Project::load(&models_dir, None).unwrap();

    assert_eq!(project.model_count(), 2);
    assert!(project.model("orders").is_some());
    assert!(project.model("order_summary").is_some());
}

#[test]
fn test_mixed_project_dag_order() {
    let models_dir = fixture_path("mixed_project/models");
    let project = Project::load(&models_dir, None).unwrap();

    // orders (.sql) → order_summary (.rocky)
    let orders_pos = project
        .execution_order
        .iter()
        .position(|n| n == "orders")
        .unwrap();
    let summary_pos = project
        .execution_order
        .iter()
        .position(|n| n == "order_summary")
        .unwrap();

    assert!(
        orders_pos < summary_pos,
        "orders must execute before order_summary"
    );
}

#[test]
fn test_mixed_project_rocky_model_has_sql() {
    let models_dir = fixture_path("mixed_project/models");
    let project = Project::load(&models_dir, None).unwrap();

    // The .rocky model should have been lowered to SQL
    let order_summary = project.model("order_summary").unwrap();
    assert!(
        order_summary.sql.contains("SELECT"),
        "rocky model should have been lowered to SQL: {}",
        order_summary.sql
    );
    // The != in rocky should compile to IS DISTINCT FROM
    assert!(
        order_summary.sql.contains("IS DISTINCT FROM"),
        "!= should compile to IS DISTINCT FROM: {}",
        order_summary.sql
    );
}

#[test]
fn test_mixed_project_full_compile() {
    let config = CompilerConfig {
        models_dir: fixture_path("mixed_project/models"),
        contracts_dir: None,
        source_schemas: HashMap::new(),
        ..Default::default()
    };

    let result = compile(&config).unwrap();

    assert_eq!(result.project.model_count(), 2);
    assert!(!result.has_errors, "mixed project should have no errors");
}

// ---- Contract project ----

#[test]
fn test_contract_project_loads_contracts() {
    let config = CompilerConfig {
        models_dir: fixture_path("contract_project/models"),
        contracts_dir: Some(fixture_path("contract_project/contracts")),
        source_schemas: HashMap::new(),
        ..Default::default()
    };

    let result = compile(&config).unwrap();

    // Contract validation should have run (even if columns are Unknown type)
    assert_eq!(result.project.model_count(), 1);

    // No source schemas, so every column infers `Unknown` and the E011 type
    // check cannot run. That must not raise E011 — and must not be silent
    // either: one I003 per contract column that declares a type (#1240).
    // (The fixture's own `nullable = false` columns still raise E012; that is
    // a separate check and unrelated to the type gate.)
    assert!(
        result
            .contract_diagnostics
            .iter()
            .all(|d| &*d.code != "E011"),
        "an unresolved type must not raise E011: {:?}",
        result.contract_diagnostics
    );
    let i003: Vec<_> = result
        .contract_diagnostics
        .iter()
        .filter(|d| &*d.code == "I003")
        .collect();
    assert_eq!(
        i003.len(),
        2,
        "one I003 per typed contract column (customer_id, total_revenue): {:?}",
        result.contract_diagnostics
    );
    assert!(
        i003.iter()
            .all(|d| d.severity == rocky_compiler::diagnostic::Severity::Info),
        "I003 must be info severity: {i003:?}"
    );
}

#[test]
fn test_contract_project_reads_its_contracts_dir_without_a_flag() {
    let discovered = CompilerConfig {
        models_dir: fixture_path("contract_project/models"),
        contracts_dir: None,
        source_schemas: HashMap::new(),
        ..Default::default()
    };
    let explicit = CompilerConfig {
        contracts_dir: Some(fixture_path("contract_project/contracts")),
        ..discovered.clone()
    };

    let codes = |config: &CompilerConfig| {
        let mut codes: Vec<(String, String)> = compile(config)
            .unwrap()
            .contract_diagnostics
            .iter()
            .map(|d| (d.model.clone(), d.code.to_string()))
            .collect();
        codes.sort();
        codes
    };
    // The project `contracts/` beside `models/` is read with no flag, and
    // gives the same contract diagnostics as passing it explicitly.
    let found = codes(&discovered);
    assert!(!found.is_empty(), "the project contracts dir must be read");
    assert_eq!(found, codes(&explicit));
}

// ---- Incremental compile (§P3.1) ----

/// Generate a synthetic 20-model linear-chain project into `dir`.
/// Layout: `m00` → `m01` → … → `m19`. Big enough to exceed the
/// `total < 10` guardrail in `compile_incremental` so the incremental
/// path actually runs.
fn generate_linear_project(dir: &std::path::Path) {
    use std::fs;
    let models_dir = dir.join("models");
    fs::create_dir_all(&models_dir).unwrap();
    for i in 0..20 {
        let name = format!("m{i:02}");
        let sql = if i == 0 {
            "SELECT 1 AS id, 'a' AS label".to_string()
        } else {
            let upstream = format!("m{:02}", i - 1);
            format!("SELECT id, label FROM {upstream}")
        };
        let toml = if i == 0 {
            format!(
                r#"name = "{name}"

[strategy]
type = "full_refresh"

[target]
catalog = "warehouse"
schema = "s"
table = "{name}"
"#
            )
        } else {
            let upstream = format!("m{:02}", i - 1);
            format!(
                r#"name = "{name}"
depends_on = ["{upstream}"]

[strategy]
type = "full_refresh"

[target]
catalog = "warehouse"
schema = "s"
table = "{name}"
"#
            )
        };
        fs::write(models_dir.join(format!("{name}.sql")), &sql).unwrap();
        fs::write(models_dir.join(format!("{name}.toml")), &toml).unwrap();
    }
}

/// Equivalence test: editing one leaf and running incremental produces a
/// typecheck result observationally identical to a fresh full compile on
/// the same post-edit state. Guards the "affected set completeness" claim
/// — if we ever miss a case (new model, upstream shift), typed_models or
/// diagnostics will diverge between the two runs and this test fails.
#[test]
fn incremental_matches_full_after_leaf_edit() {
    use rocky_compiler::compile::compile_incremental;
    use std::fs;

    let dir = tempfile::tempdir().unwrap();
    generate_linear_project(dir.path());

    let config = CompilerConfig {
        models_dir: dir.path().join("models"),
        contracts_dir: None,
        source_schemas: HashMap::new(),
        ..Default::default()
    };

    let seed = compile(&config).unwrap();
    assert_eq!(seed.project.model_count(), 20);
    assert!(!seed.has_errors);

    // Edit a leaf — m19 has no dependents, so affected = {m19} only.
    let target_sql = dir.path().join("models/m19.sql");
    let edited = fs::read_to_string(&target_sql).unwrap() + " -- edited\n";
    fs::write(&target_sql, edited).unwrap();

    let incr = compile_incremental(&config, std::slice::from_ref(&target_sql), &seed).unwrap();
    let full = compile(&config).unwrap();

    assert_eq!(incr.project.model_count(), full.project.model_count());
    assert_eq!(
        incr.type_check.typed_models.len(),
        full.type_check.typed_models.len(),
        "typed_models count must match full compile"
    );
    for (name, cols) in &full.type_check.typed_models {
        let incr_cols = incr
            .type_check
            .typed_models
            .get(name)
            .unwrap_or_else(|| panic!("missing typed_models entry for {name}"));
        let incr_names: Vec<&str> = incr_cols.iter().map(|c| c.name.as_str()).collect();
        let full_names: Vec<&str> = cols.iter().map(|c| c.name.as_str()).collect();
        assert_eq!(incr_names, full_names, "columns differ for {name}");
    }

    let sort_diags = |ds: Vec<rocky_compiler::diagnostic::Diagnostic>| {
        let mut v: Vec<(String, String, String)> = ds
            .into_iter()
            .map(|d| (d.model, d.code.to_string(), d.message.to_string()))
            .collect();
        v.sort();
        v
    };
    assert_eq!(
        sort_diags(incr.diagnostics.clone()),
        sort_diags(full.diagnostics.clone()),
        "diagnostics must match full compile"
    );
    assert_eq!(incr.has_errors, full.has_errors);
}

/// Old `compile_incremental` in `lsp.rs` returned `ReferenceMap::default()`
/// after any incremental compile, which broke Find References / Rename
/// between edits. This test guards the new path: after a leaf edit, the
/// incremental result must carry a non-empty `reference_map`.
#[test]
fn incremental_preserves_reference_map() {
    use rocky_compiler::compile::compile_incremental;
    use std::fs;

    let dir = tempfile::tempdir().unwrap();
    generate_linear_project(dir.path());

    let config = CompilerConfig {
        models_dir: dir.path().join("models"),
        contracts_dir: None,
        source_schemas: HashMap::new(),
        ..Default::default()
    };

    let seed = compile(&config).unwrap();
    assert!(
        !seed.type_check.reference_map.model_defs.is_empty(),
        "seed compile should have populated model_defs"
    );

    let target_sql = dir.path().join("models/m19.sql");
    let edited = fs::read_to_string(&target_sql).unwrap() + " -- edited\n";
    fs::write(&target_sql, edited).unwrap();

    let incr = compile_incremental(&config, &[target_sql], &seed).unwrap();
    assert!(
        !incr.type_check.reference_map.model_defs.is_empty(),
        "incremental compile must not zero out reference_map"
    );
    assert!(
        !incr.type_check.reference_map.model_refs.is_empty(),
        "incremental compile must preserve model_refs entries"
    );
}

/// Adding a brand-new model file must land in the affected set even
/// though it's not in `previous.project.models`. Without this, the
/// incremental path would silently skip typechecking the new model.
#[test]
fn incremental_handles_new_model_file() {
    use rocky_compiler::compile::compile_incremental;
    use std::fs;

    let dir = tempfile::tempdir().unwrap();
    generate_linear_project(dir.path());

    let config = CompilerConfig {
        models_dir: dir.path().join("models"),
        contracts_dir: None,
        source_schemas: HashMap::new(),
        ..Default::default()
    };

    let seed = compile(&config).unwrap();

    // Add a new leaf model that reads from m19.
    let new_sql = dir.path().join("models/m20.sql");
    fs::write(&new_sql, "SELECT id, label FROM m19").unwrap();
    fs::write(
        dir.path().join("models/m20.toml"),
        r#"name = "m20"
depends_on = ["m19"]

[strategy]
type = "full_refresh"

[target]
catalog = "warehouse"
schema = "s"
table = "m20"
"#,
    )
    .unwrap();

    let incr = compile_incremental(&config, &[new_sql], &seed).unwrap();
    let full = compile(&config).unwrap();

    assert_eq!(
        incr.type_check.typed_models.len(),
        full.type_check.typed_models.len()
    );
    assert!(
        incr.type_check.typed_models.contains_key("m20"),
        "new model m20 must be typechecked by incremental path"
    );
}

// ---- Salsa-tracked compile pipeline ----

/// Driving `compile_with_db` twice against the same database returns
/// the same `Arc<FileTypecheck>` for every `.rocky` file in the
/// project — pointer equality is the external receipt that the salsa
/// per-file cache was hit on the second compile.
#[test]
fn salsa_compile_with_db_reuses_per_file_cache_across_repeated_compiles() {
    use std::sync::Arc;

    let models_dir = fixture_path("mixed_project/models");
    let config = CompilerConfig {
        models_dir: models_dir.clone(),
        ..Default::default()
    };
    let mut db = RockyDatabase::default();

    // First compile: cold cache. Resolve a known `.rocky` file in the
    // fixture and capture its FileTypecheck Arc.
    let first = compile_with_db(&mut db, &config).expect("first compile must succeed");
    let rocky_path = models_dir
        .join("order_summary.rocky")
        .canonicalize()
        .expect("fixture .rocky file must exist");
    let src = read_source(&mut db, rocky_path.clone()).expect("read_source must succeed");
    let ft_first = file_typecheck(&db, src);

    // Second compile against the same database — no inputs touched.
    let second = compile_with_db(&mut db, &config).expect("second compile must succeed");
    let ft_second = file_typecheck(&db, src);

    assert!(
        Arc::ptr_eq(&ft_first, &ft_second),
        "second compile must reuse the per-file FileTypecheck Arc (cache hit)",
    );
    // Sanity: outputs are observationally equivalent.
    assert_eq!(
        first.type_check.typed_models.len(),
        second.type_check.typed_models.len(),
        "compile output shape must be stable across repeated compiles",
    );
}

/// Mutating one `.rocky` file's `SourceFile` via `set_text` to a
/// genuinely different AST invalidates **only** that file's
/// `file_typecheck` cache entry — independent files in the same
/// project keep their cached `Arc<FileTypecheck>`.
#[test]
fn salsa_compile_with_db_invalidates_only_changed_file() {
    use std::sync::Arc;

    use rocky_compiler::salsa_compile::lookup_source;
    use salsa::Setter;

    // Use a tempdir copy of the mixed_project fixture so we can mutate
    // the `.rocky` file via set_text without touching the source tree.
    let src_models_dir = fixture_path("mixed_project/models");
    let tmp = tempfile::tempdir().expect("tempdir");
    let dest_models = tmp.path().join("models");
    std::fs::create_dir_all(&dest_models).unwrap();
    for entry in std::fs::read_dir(&src_models_dir).unwrap() {
        let entry = entry.unwrap();
        let dst = dest_models.join(entry.file_name());
        std::fs::copy(entry.path(), dst).unwrap();
    }
    // Add a second independent .rocky file we can pin "unchanged".
    let independent = dest_models.join("independent.rocky");
    std::fs::write(
        &independent,
        "from raw_data\nwhere active == true\nselect { id }\n",
    )
    .unwrap();
    // Sidecar so the loader treats it as a real model.
    std::fs::write(
        dest_models.join("independent.toml"),
        "name = \"independent\"\n[target]\ncatalog = \"w\"\nschema = \"s\"\ntable = \"independent\"\n",
    )
    .unwrap();

    let config = CompilerConfig {
        models_dir: dest_models.clone(),
        ..Default::default()
    };
    let mut db = RockyDatabase::default();

    // First compile.
    let _ = compile_with_db(&mut db, &config).expect("first compile");

    let target_path = dest_models
        .join("order_summary.rocky")
        .canonicalize()
        .unwrap();
    let indep_path = independent.canonicalize().unwrap();

    let target_src = lookup_source(&db, &target_path)
        .expect("target SourceFile must be in the dedup map after first compile");
    let indep_src = lookup_source(&db, &indep_path)
        .expect("independent SourceFile must be in the dedup map after first compile");

    let ft_target_before = file_typecheck(&db, target_src);
    let ft_indep_before = file_typecheck(&db, indep_src);

    // Edit the target file to a genuinely different AST.
    target_src
        .set_text(&mut db)
        .to("from orders\nwhere status != \"refunded\"\nselect { customer_id }\n".to_string());

    // Re-run the full compile against the same db — internally it
    // will reload from disk via read_source (which dedups by path),
    // but the in-memory set_text override stays in place for this
    // SourceFile because the dedup map returns the same handle.
    //
    // Actually wait — Project::load_with_db re-reads from disk for
    // any new files, but it canonicalizes existing paths through
    // read_source, which checks the dedup map BEFORE reading disk.
    // So our set_text-mutated input is what file_typecheck sees on
    // the second compile.
    let _ = compile_with_db(&mut db, &config).expect("second compile");

    let ft_target_after = file_typecheck(&db, target_src);
    let ft_indep_after = file_typecheck(&db, indep_src);

    assert!(
        !Arc::ptr_eq(&ft_target_before, &ft_target_after),
        "target file's FileTypecheck Arc must change after a genuine AST edit",
    );
    assert!(
        Arc::ptr_eq(&ft_indep_before, &ft_indep_after),
        "independent file's FileTypecheck Arc must NOT change when an \
         unrelated file is edited (per-file invalidation receipt)",
    );
}

// ---- Per-run variables (`@var()` substitution at compile time) ----

/// Write a single `.sql` model (plus a minimal `.toml` sidecar) into a fresh
/// temp models dir and return the dir handle so it stays alive for the test.
fn temp_model_project(sql: &str) -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    let models = dir.path().join("models");
    std::fs::create_dir_all(&models).unwrap();
    std::fs::write(models.join("m.sql"), sql).unwrap();
    std::fs::write(
        models.join("m.toml"),
        "name = \"m\"\n\n[target]\ncatalog = \"cat\"\nschema = \"sch\"\ntable = \"m\"\n",
    )
    .unwrap();
    dir
}

#[test]
fn run_var_substituted_into_model_sql_at_compile_time() {
    let dir = temp_model_project("SELECT * FROM raw.base WHERE region = '@var(region)'");
    let config = CompilerConfig {
        models_dir: dir.path().join("models"),
        run_vars: rocky_core::run_vars::RunVars::parse_pairs(["region=us"]).unwrap(),
        ..Default::default()
    };

    let result = compile(&config).unwrap();

    let model = result.project.model("m").unwrap();
    assert_eq!(
        model.sql, "SELECT * FROM raw.base WHERE region = 'us'",
        "the @var(region) marker must resolve to the supplied value"
    );
    assert!(
        !result.diagnostics.iter().any(|d| &*d.code == "E028"),
        "no missing-var diagnostic when the value is supplied"
    );
}

#[test]
fn missing_required_run_var_is_a_named_compile_error() {
    let dir = temp_model_project("SELECT * FROM raw.base WHERE region = '@var(region)'");
    let config = CompilerConfig {
        models_dir: dir.path().join("models"),
        // No `region` supplied and no inline default.
        ..Default::default()
    };

    let result = compile(&config).unwrap();

    assert!(
        result.has_errors,
        "a missing required var must fail compile"
    );
    let e028: Vec<_> = result
        .diagnostics
        .iter()
        .filter(|d| &*d.code == "E028")
        .collect();
    assert_eq!(e028.len(), 1, "exactly one E028 for the one missing var");
    assert!(
        e028[0].message.contains("region"),
        "the error must name the missing variable: {}",
        e028[0].message
    );
}

#[test]
fn run_var_inline_default_used_when_unset() {
    let dir = temp_model_project("SELECT * FROM raw.base WHERE d = '@var(drop_date, 2024-01-01)'");
    let config = CompilerConfig {
        models_dir: dir.path().join("models"),
        // `drop_date` not supplied → falls back to the inline default.
        ..Default::default()
    };

    let result = compile(&config).unwrap();

    let model = result.project.model("m").unwrap();
    assert_eq!(model.sql, "SELECT * FROM raw.base WHERE d = '2024-01-01'");
    assert!(
        !result.has_errors,
        "an inline default satisfies the reference; no E028"
    );
}

/// Write a two-model project: a clean root `up` and a downstream `down` whose
/// SQL the caller supplies (it should reference `up`). Neither sidecar sets
/// `depends_on`, so the `up → down` edge can only come from lineage extraction
/// over `down`'s SQL — which is exactly what we want to prove survives `@var`
/// substitution.
fn temp_linear_two_model_project(down_sql: &str) -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    let models = dir.path().join("models");
    std::fs::create_dir_all(&models).unwrap();
    std::fs::write(models.join("up.sql"), "SELECT 1 AS id, 100 AS amount").unwrap();
    std::fs::write(
        models.join("up.toml"),
        "name = \"up\"\n\n[target]\ncatalog = \"cat\"\nschema = \"sch\"\ntable = \"up\"\n",
    )
    .unwrap();
    std::fs::write(models.join("down.sql"), down_sql).unwrap();
    std::fs::write(
        models.join("down.toml"),
        "name = \"down\"\n\n[target]\ncatalog = \"cat\"\nschema = \"sch\"\ntable = \"down\"\n",
    )
    .unwrap();
    dir
}

/// Regression: a BARE `@var(...)` marker outside any string literal
/// (`WHERE amount >= @var(threshold)`) must compile clean. Before run-var
/// substitution was moved ahead of lineage extraction, this crashed compile
/// with a sqlparser `Expected: end of statement, found: (` error during
/// dependency resolution — the raw `@var(` text reached the parser. The
/// existing `run_vars` unit test never caught it because it exercised
/// `substitute_run_vars` in isolation, not the lineage → compile path.
#[test]
fn bare_run_var_outside_string_literal_compiles_and_keeps_dependency() {
    let dir =
        temp_linear_two_model_project("SELECT id, amount FROM up WHERE amount >= @var(threshold)");
    let config = CompilerConfig {
        models_dir: dir.path().join("models"),
        run_vars: rocky_core::run_vars::RunVars::parse_pairs(["threshold=100"]).unwrap(),
        ..Default::default()
    };

    // The crux: this used to return `Err(CompileError::Project(..))`.
    let result = compile(&config).unwrap();

    assert!(
        !result.has_errors,
        "a bare @var must compile clean: {:?}",
        result.diagnostics
    );

    let down = result.project.model("down").unwrap();
    assert_eq!(
        down.sql, "SELECT id, amount FROM up WHERE amount >= 100",
        "the bare @var(threshold) marker must resolve to the supplied value"
    );
    assert!(
        !down.sql.contains("@var("),
        "no @var() marker may remain in the executable SQL"
    );

    // The `up → down` dependency must still be auto-resolved from the
    // substituted SQL: a bare @var sitting next to a real table ref doesn't
    // drop the edge.
    let up_pos = result
        .project
        .execution_order
        .iter()
        .position(|n| n == "up")
        .expect("up must be in the execution order");
    let down_pos = result
        .project
        .execution_order
        .iter()
        .position(|n| n == "down")
        .expect("down must be in the execution order");
    assert!(
        up_pos < down_pos,
        "up must resolve as a dependency of down and execute first"
    );
}

/// A missing required BARE `@var` renders to the parseable `NULL` sentinel, so
/// compile returns `Ok` with an E028 diagnostic naming the variable rather
/// than crashing in lineage extraction.
#[test]
fn missing_bare_run_var_yields_e028_not_a_parser_crash() {
    let dir =
        temp_linear_two_model_project("SELECT id, amount FROM up WHERE amount >= @var(threshold)");
    let config = CompilerConfig {
        models_dir: dir.path().join("models"),
        // No `threshold` supplied and no inline default.
        ..Default::default()
    };

    let result = compile(&config).unwrap();

    assert!(
        result.has_errors,
        "a missing required bare var must fail compile"
    );
    let e028: Vec<_> = result
        .diagnostics
        .iter()
        .filter(|d| &*d.code == "E028")
        .collect();
    assert_eq!(e028.len(), 1, "exactly one E028 for the one missing var");
    assert!(
        e028[0].message.contains("threshold"),
        "the error must name the missing variable: {}",
        e028[0].message
    );
}

/// A leaf `SELECT *` over an EXTERNAL source must expand to that source's
/// columns once its schema is known.
///
/// `semantic.rs`'s external-source star-expansion arm read a map that no
/// production caller ever filled, so the arm was dead code and such a model
/// reported ZERO columns in `rocky catalog` and `rocky docs` (#1484). The map
/// is now derived from `source_schemas`, which the compile path does populate.
#[test]
fn leaf_star_over_a_known_external_source_expands_to_its_columns() {
    use rocky_compiler::types::TypedColumn;
    use rocky_ir::RockyType;

    // A model whose whole body is a star over a table no model produces.
    let dir = tempfile::tempdir().expect("tempdir");
    let models = dir.path().join("models");
    std::fs::create_dir(&models).expect("models dir");
    std::fs::write(
        models.join("leaf.sql"),
        "SELECT * FROM warehouse.main.raw_orders\n",
    )
    .expect("sql");
    std::fs::write(
        models.join("leaf.toml"),
        "name = \"leaf\"\n\n[strategy]\ntype = \"full_refresh\"\n\n\
         [target]\ncatalog = \"c\"\nschema = \"s\"\ntable = \"leaf\"\n",
    )
    .expect("sidecar");

    let source_cols = vec![
        TypedColumn {
            name: "id".to_string(),
            data_type: RockyType::Int64,
            nullable: false,
        },
        TypedColumn {
            name: "amount".to_string(),
            data_type: RockyType::Float64,
            nullable: true,
        },
    ];

    // Baseline: with NO source schema the star cannot expand, and the model
    // reports nothing. This is what every production caller used to get.
    let bare = CompilerConfig {
        models_dir: models.clone(),
        contracts_dir: None,
        source_schemas: HashMap::new(),
        ..Default::default()
    };
    let without = compile(&bare).unwrap();
    let cols_without = without
        .semantic_graph
        .model_schema("leaf")
        .map(|m| m.columns.len())
        .unwrap_or(0);

    // With the source schema known, the columns must appear.
    let mut source_schemas = HashMap::new();
    source_schemas.insert("warehouse.main.raw_orders".to_string(), source_cols);
    let config = CompilerConfig {
        models_dir: models,
        contracts_dir: None,
        source_schemas,
        ..Default::default()
    };
    let with = compile(&config).unwrap();
    let schema = with
        .semantic_graph
        .model_schema("leaf")
        .expect("the leaf model must be in the graph");
    let names: Vec<String> = schema.columns.iter().map(|c| c.name.clone()).collect();

    assert!(
        names.contains(&"id".to_string()) && names.contains(&"amount".to_string()),
        "a known external source's columns must expand the star; got {names:?} \
         (without a source schema it reported {cols_without})"
    );
    assert!(
        cols_without < names.len(),
        "the source schema must be what makes the difference — bare compile \
         reported {cols_without}, schema-aware reported {}",
        names.len()
    );
}

// ---- #1990: `incremental` is refused on transformation models ----

/// Write a two-model project whose leaf declares `leaf_strategy`.
fn write_strategy_project(dir: &std::path::Path, leaf_strategy: &str) {
    write_strategy_project_with_sql(dir, leaf_strategy, "SELECT id, updated_at FROM src");
}

/// [`write_strategy_project`] with the leaf's SQL given.
fn write_strategy_project_with_sql(dir: &std::path::Path, leaf_strategy: &str, leaf_sql: &str) {
    use std::fs;
    let models_dir = dir.join("models");
    fs::create_dir_all(&models_dir).unwrap();
    fs::write(
        models_dir.join("src.sql"),
        "SELECT 1 AS id, CAST('2026-01-01' AS DATE) AS updated_at",
    )
    .unwrap();
    fs::write(
        models_dir.join("src.toml"),
        "name = \"src\"\n\n[strategy]\ntype = \"full_refresh\"\n\n[target]\ncatalog = \"warehouse\"\nschema = \"s\"\ntable = \"src\"\n",
    )
    .unwrap();
    fs::write(models_dir.join("leaf.sql"), leaf_sql).unwrap();
    fs::write(
        models_dir.join("leaf.toml"),
        format!(
            "name = \"leaf\"\ndepends_on = [\"src\"]\n\n[strategy]\n{leaf_strategy}\n\n[target]\ncatalog = \"warehouse\"\nschema = \"s\"\ntable = \"leaf\"\n"
        ),
    )
    .unwrap();
}

fn compile_strategy_project(leaf_strategy: &str) -> rocky_compiler::compile::CompileResult {
    let dir = tempfile::tempdir().unwrap();
    write_strategy_project(dir.path(), leaf_strategy);
    let config = CompilerConfig {
        models_dir: dir.path().join("models"),
        contracts_dir: None,
        source_schemas: HashMap::new(),
        ..Default::default()
    };
    compile(&config).unwrap()
}

/// The refusal must be an ERROR on the model that declares the strategy:
/// `rocky run` excludes a model from execution only for error-severity
/// diagnostics keyed on its name, and `rocky test` / `emit-sql` refuse on
/// `has_errors`. A warning would leave the duplicating INSERT running.
fn compile_leaf(leaf_strategy: &str, leaf_sql: &str) -> rocky_compiler::compile::CompileResult {
    let dir = tempfile::tempdir().unwrap();
    write_strategy_project_with_sql(dir.path(), leaf_strategy, leaf_sql);
    let config = CompilerConfig {
        models_dir: dir.path().join("models"),
        contracts_dir: None,
        source_schemas: HashMap::new(),
        ..Default::default()
    };
    compile(&config).unwrap()
}

fn codes_on_leaf(result: &rocky_compiler::compile::CompileResult) -> Vec<String> {
    result
        .diagnostics
        .iter()
        .filter(|d| d.model == "leaf")
        .map(|d| d.code.to_string())
        .collect()
}

#[test]
fn an_incremental_transformation_model_is_refused_with_e037() {
    // No watermark: the only SQL left would be an unfiltered INSERT.
    let result = compile_strategy_project("type = \"incremental\"");

    let e037: Vec<_> = result
        .diagnostics
        .iter()
        .filter(|d| &*d.code == "E037")
        .collect();
    assert_eq!(
        e037.len(),
        1,
        "exactly one E037, got: {:?}",
        result.diagnostics
    );
    let d = e037[0];
    assert!(
        d.is_error(),
        "E037 must be an error so the model is excluded from execution"
    );
    assert_eq!(
        d.model, "leaf",
        "the diagnostic names the model that declares the strategy"
    );
    let suggestion = d.suggestion.as_deref().unwrap_or_default();
    for working in ["merge", "delete_insert", "time_interval", "full_refresh"] {
        assert!(
            suggestion.contains(working),
            "suggestion names `{working}`: {suggestion}"
        );
    }
    assert!(
        !suggestion.contains("microbatch"),
        "the suggestion uses the canonical time_interval spelling"
    );
    assert!(
        suggestion.contains("timestamp_column") && suggestion.contains("@incremental_filter"),
        "the suggestion points at the watermark config: {suggestion}"
    );
    assert!(result.has_errors, "an E037 must make the compile fail");
}

// ---- WP6: incremental transformation models with a watermark ----

const INCREMENTAL_WM: &str = "type = \"incremental\"\ntimestamp_column = \"updated_at\"";

/// Valid controls: a placeholder, a passthrough watermark without one, the
/// `watermark` alias, and a keyed lookback all compile with no E037/E046/W046.
#[test]
fn incremental_models_with_a_safe_watermark_compile_clean() {
    let cases = [
        (
            INCREMENTAL_WM,
            "SELECT id, updated_at FROM src WHERE @incremental_filter",
        ),
        (INCREMENTAL_WM, "SELECT id, updated_at FROM src"),
        (
            "type = \"incremental\"\nwatermark = \"updated_at\"",
            "SELECT s.id, s.updated_at FROM src AS s",
        ),
        (
            "type = \"incremental\"\ntimestamp_column = \"updated_at\"\nunique_key = [\"id\"]\n\
             lookback = \"3 days\"\nfilter_column = \"s.updated_at\"",
            "SELECT s.id, s.updated_at FROM src AS s WHERE @incremental_filter AND s.id > 0",
        ),
    ];
    for (strategy, sql) in cases {
        let result = compile_leaf(strategy, sql);
        let codes = codes_on_leaf(&result);
        assert!(
            !codes
                .iter()
                .any(|c| matches!(c.as_str(), "E037" | "E046" | "W046")),
            "{sql}: unexpected {codes:?} in {:?}",
            result.diagnostics
        );
        assert!(!result.has_errors, "{sql}: {:?}", result.diagnostics);
    }
}

/// Without a placeholder, filtering the output is only sound when the
/// watermark is copied unchanged from one physical input table. An aggregate,
/// a cast, a column read through a CTE or derived table, or a top-level LIMIT
/// is refused with E046, also when a placeholder sits only in a comment.
#[test]
fn incremental_without_a_provable_filter_place_is_refused_with_e046() {
    for sql in [
        "SELECT id, MAX(updated_at) AS updated_at FROM src GROUP BY id",
        "SELECT id, CAST(updated_at AS TIMESTAMP) AS updated_at FROM src",
        "SELECT id, updated_at + INTERVAL 1 DAY AS updated_at FROM src -- WHERE @incremental_filter",
        // Direct at the top, but the CTE body aggregates.
        "WITH s AS (SELECT id, MAX(updated_at) AS updated_at FROM src GROUP BY id) \
         SELECT id, updated_at FROM s",
        // Same through a derived table.
        "SELECT d.id, d.updated_at FROM (SELECT id, MAX(updated_at) AS updated_at FROM src \
         GROUP BY id) AS d",
        // LIMIT picks rows before the output filter would.
        "SELECT id, updated_at FROM src ORDER BY updated_at LIMIT 10",
    ] {
        let result = compile_leaf(INCREMENTAL_WM, sql);
        let e046: Vec<_> = result
            .diagnostics
            .iter()
            .filter(|d| &*d.code == "E046" && d.model == "leaf")
            .collect();
        assert_eq!(e046.len(), 1, "{sql}: {:?}", result.diagnostics);
        assert!(
            e046[0].is_error(),
            "{sql}: E046 must exclude the model from runs"
        );
        assert!(
            e046[0]
                .suggestion
                .as_deref()
                .unwrap_or_default()
                .contains("@incremental_filter"),
            "{sql}: the suggestion says where the placeholder goes"
        );
        assert!(result.has_errors);
    }
}

#[test]
fn incremental_watermark_must_be_an_output_column() {
    let result = compile_leaf(
        INCREMENTAL_WM,
        "SELECT id FROM src WHERE @incremental_filter",
    );
    let e046: Vec<_> = result
        .diagnostics
        .iter()
        .filter(|d| &*d.code == "E046" && d.model == "leaf")
        .collect();
    assert_eq!(e046.len(), 1, "{:?}", result.diagnostics);
    assert!(
        e046[0].message.contains("not an output column"),
        "{}",
        e046[0].message
    );
}

#[test]
fn placeholder_under_another_strategy_is_refused_with_e046() {
    let result = compile_leaf(
        "type = \"full_refresh\"",
        "SELECT id, updated_at FROM src WHERE @incremental_filter",
    );
    assert!(
        codes_on_leaf(&result).contains(&"E046".to_string()),
        "{:?}",
        result.diagnostics
    );
    // A literal or commented placeholder is not a placeholder.
    let result = compile_leaf(
        "type = \"full_refresh\"",
        "SELECT id, '@incremental_filter' AS note FROM src -- @incremental_filter",
    );
    assert!(
        !codes_on_leaf(&result).contains(&"E046".to_string()),
        "{:?}",
        result.diagnostics
    );
}

#[test]
fn incremental_filter_column_must_be_a_column_reference() {
    let result = compile_leaf(
        "type = \"incremental\"\ntimestamp_column = \"updated_at\"\nfilter_column = \"a.b.c\"",
        "SELECT id, updated_at FROM src WHERE @incremental_filter",
    );
    assert!(
        codes_on_leaf(&result).contains(&"E046".to_string()),
        "{:?}",
        result.diagnostics
    );
}

/// A lookback re-reads rows already in the target; without a key to merge
/// on, they are appended again. Warning, not error.
#[test]
fn lookback_without_unique_key_warns_w046() {
    let result = compile_leaf(
        "type = \"incremental\"\ntimestamp_column = \"updated_at\"\nlookback = \"1 day\"",
        "SELECT id, updated_at FROM src WHERE @incremental_filter",
    );
    let w046: Vec<_> = result
        .diagnostics
        .iter()
        .filter(|d| &*d.code == "W046" && d.model == "leaf")
        .collect();
    assert_eq!(w046.len(), 1, "{:?}", result.diagnostics);
    assert!(!w046[0].is_error());
    assert!(!result.has_errors, "{:?}", result.diagnostics);
}

/// The strict `>` watermark skips a late row whose timestamp equals the
/// target's `MAX`. With no `lookback` the compiler warns (W056), with or
/// without `unique_key`: a key only merges rows the filter reads, and the
/// filter never reads that row. A lookback silences it. Warning, not error.
#[test]
fn append_only_incremental_without_lookback_warns_w056() {
    let sql = "SELECT id, updated_at FROM src WHERE @incremental_filter";
    let w056 = |strategy: &str| {
        compile_leaf(strategy, sql)
            .diagnostics
            .iter()
            .filter(|d| &*d.code == "W056" && d.model == "leaf")
            .count()
    };
    assert_eq!(w056(INCREMENTAL_WM), 1);
    assert_eq!(
        w056("type = \"incremental\"\ntimestamp_column = \"updated_at\"\nlookback = \"0 days\""),
        1,
        "a zero lookback is no lookback"
    );
    assert_eq!(
        w056("type = \"incremental\"\ntimestamp_column = \"updated_at\"\nlookback = \"1 day\""),
        0
    );
    assert_eq!(
        w056("type = \"incremental\"\ntimestamp_column = \"updated_at\"\nunique_key = [\"id\"]"),
        1,
        "unique_key without lookback still loses the late row"
    );
    assert_eq!(
        w056(
            "type = \"incremental\"\ntimestamp_column = \"updated_at\"\nunique_key = [\"id\"]\n\
             lookback = \"1 day\""
        ),
        0
    );
    assert!(!compile_leaf(INCREMENTAL_WM, sql).has_errors);
}

/// #1996: `type = "ephemeral"` used to be refused outright with E038, because
/// nothing inlined it. Consumers now inline it as a CTE, so a plain ephemeral
/// model compiles clean; E038 only marks the uses inlining cannot serve
/// (`ephemeral.rs`).
#[test]
fn an_ephemeral_model_compiles_clean() {
    let result = compile_strategy_project("type = \"ephemeral\"");
    assert!(
        !result.diagnostics.iter().any(|d| &*d.code == "E038"),
        "a plain ephemeral model is not an invalid use: {:?}",
        result.diagnostics
    );
    assert!(!result.has_errors, "{:?}", result.diagnostics);
}

/// Boundary: no other strategy a model can declare produces E038.
#[test]
fn e038_does_not_fire_for_other_strategies() {
    for strategy in [
        "type = \"full_refresh\"",
        "type = \"view\"",
        "type = \"merge\"\nunique_key = [\"id\"]",
    ] {
        let result = compile_strategy_project(strategy);
        assert!(
            !result.diagnostics.iter().any(|d| &*d.code == "E038"),
            "{strategy}: unexpected E038 in {:?}",
            result.diagnostics
        );
    }
}

/// E037 is scoped to `incremental`. A `microbatch` model is checked as
/// `time_interval` and gets E024 if it omits its window placeholders.
#[test]
fn e037_does_not_fire_for_other_strategies() {
    for strategy in [
        "type = \"full_refresh\"",
        "type = \"microbatch\"\ntimestamp_column = \"updated_at\"\ngranularity = \"day\"",
    ] {
        let result = compile_strategy_project(strategy);
        assert!(
            !result.diagnostics.iter().any(|d| &*d.code == "E037"),
            "{strategy}: unexpected E037 in {:?}",
            result.diagnostics
        );
    }
}

/// #2233: placeholders that sit only in a comment bound nothing. `rocky run`
/// would copy every source row on each partition run, so compile refuses
/// the model with E024 before anything runs.
#[test]
fn time_interval_with_comment_only_placeholders_is_refused_with_e024() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("fct_events.toml"),
        "[strategy]\ntype = \"time_interval\"\ntime_column = \"event_at\"\n\
         granularity = \"day\"\n\n[target]\ncatalog = \"\"\nschema = \"main\"\n",
    )
    .unwrap();
    std::fs::write(
        dir.path().join("fct_events.sql"),
        "SELECT id, event_at FROM raw.events /* @start_date @end_date */",
    )
    .unwrap();
    let result = compile(&CompilerConfig {
        models_dir: dir.path().to_path_buf(),
        ..Default::default()
    })
    .unwrap();
    assert!(result.has_errors, "{:?}", result.diagnostics);
    assert!(
        result
            .diagnostics
            .iter()
            .any(|d| &*d.code == "E024" && d.model == "fct_events" && d.is_error()),
        "comment-only placeholders must fail with E024: {:?}",
        result.diagnostics
    );
}

#[test]
fn microbatch_without_window_is_refused_with_e024() {
    let result = compile_strategy_project(
        "type = \"microbatch\"\ntimestamp_column = \"updated_at\"\ngranularity = \"day\"",
    );
    let e024: Vec<_> = result
        .diagnostics
        .iter()
        .filter(|d| &*d.code == "E024" && d.model == "leaf")
        .collect();
    assert_eq!(e024.len(), 1, "expected E024: {:?}", result.diagnostics);
    assert!(e024[0].is_error());
    assert!(result.has_errors);
}

#[test]
fn microbatch_with_window_compiles_as_time_interval() {
    use rocky_core::models::StrategyConfig;
    use rocky_ir::{MaterializationStrategy, TimeGrain};

    let dir = tempfile::tempdir().unwrap();
    write_strategy_project(
        dir.path(),
        "type = \"microbatch\"\ntimestamp_column = \"updated_at\"\ngranularity = \"day\"",
    );
    std::fs::write(
        dir.path().join("models/leaf.sql"),
        "SELECT id, updated_at FROM src WHERE updated_at >= @start_date AND updated_at < @end_date",
    )
    .unwrap();
    let result = compile(&CompilerConfig {
        models_dir: dir.path().join("models"),
        contracts_dir: None,
        source_schemas: HashMap::new(),
        ..Default::default()
    })
    .unwrap();
    assert!(!result.has_errors, "{:?}", result.diagnostics);
    let model = result.project.model("leaf").unwrap();
    assert!(matches!(
        &model.config.strategy,
        StrategyConfig::TimeInterval { time_column, granularity: TimeGrain::Day, .. }
            if time_column == "updated_at"
    ));
    assert!(matches!(
        model.to_model_ir().materialization,
        MaterializationStrategy::TimeInterval { time_column, granularity: TimeGrain::Day, window: None }
            if time_column == "updated_at"
    ));
}

#[test]
fn defaulted_dsl_microbatch_is_refused_and_defaulted_sql_window_compiles() {
    use rocky_core::models::StrategyConfig;
    use rocky_ir::{MaterializationStrategy, TimeGrain};

    let dir = tempfile::tempdir().unwrap();
    let models_dir = dir.path().join("models");
    std::fs::create_dir(&models_dir).unwrap();
    std::fs::write(
        models_dir.join("_defaults.toml"),
        "[target]\ncatalog = \"warehouse\"\nschema = \"s\"\n\
         [strategy]\ntype = \"microbatch\"\ntimestamp_column = \"updated_at\"\n\
         granularity = \"day\"\n",
    )
    .unwrap();
    std::fs::write(
        models_dir.join("unbounded.rocky"),
        "from src\nselect { id, updated_at }\n",
    )
    .unwrap();
    std::fs::write(
        models_dir.join("bounded.sql"),
        "SELECT id, updated_at FROM src WHERE updated_at >= @start_date AND updated_at < @end_date",
    )
    .unwrap();
    std::fs::write(models_dir.join("bounded.toml"), "name = \"bounded\"\n").unwrap();

    let loaded = rocky_compiler::project::load_dir_models(&models_dir, None).unwrap();
    for name in ["unbounded", "bounded"] {
        let model = loaded
            .iter()
            .find(|model| model.config.name == name)
            .unwrap();
        assert!(
            matches!(
                &model.config.strategy,
                StrategyConfig::TimeInterval { time_column, granularity: TimeGrain::Day, .. }
                    if time_column == "updated_at"
            ),
            "{name} must normalize during loading"
        );
    }

    let result = compile(&CompilerConfig {
        models_dir: models_dir.clone(),
        contracts_dir: None,
        source_schemas: HashMap::new(),
        ..Default::default()
    })
    .unwrap();
    let e024: Vec<_> = result
        .diagnostics
        .iter()
        .filter(|d| &*d.code == "E024" && d.model == "unbounded")
        .collect();
    assert_eq!(e024.len(), 1, "expected DSL E024: {:?}", result.diagnostics);
    assert!(e024[0].is_error());

    let bounded = result.project.model("bounded").unwrap();
    assert!(matches!(
        &bounded.config.strategy,
        StrategyConfig::TimeInterval { time_column, granularity: TimeGrain::Day, .. }
            if time_column == "updated_at"
    ));
    assert!(matches!(
        bounded.to_model_ir().materialization,
        MaterializationStrategy::TimeInterval { time_column, granularity: TimeGrain::Day, window: None }
            if time_column == "updated_at"
    ));
    assert!(
        !result
            .diagnostics
            .iter()
            .any(|d| d.model == "bounded" && d.is_error()),
        "bounded inherited SQL must compile: {:?}",
        result.diagnostics
    );

    std::fs::remove_file(models_dir.join("unbounded.rocky")).unwrap();
    let bounded_only = compile(&CompilerConfig {
        models_dir,
        contracts_dir: None,
        source_schemas: HashMap::new(),
        ..Default::default()
    })
    .unwrap();
    assert!(
        !bounded_only.has_errors,
        "bounded inherited SQL must compile cleanly: {:?}",
        bounded_only.diagnostics
    );
}

// ---- E041 / W041: missing external source columns ----

mod source_column_refs {
    use std::collections::HashMap;
    use std::path::Path;

    use rocky_compiler::compile::{CompilerConfig, compile};
    use rocky_compiler::diagnostic::Severity;
    use rocky_compiler::source_refs::{SourceProvenance, SourceSchemaOrigin};
    use rocky_compiler::types::{RockyType, TypedColumn};

    fn write_model(dir: &Path, name: &str, sql: &str) {
        std::fs::write(dir.join(format!("{name}.sql")), sql).unwrap();
        std::fs::write(
            dir.join(format!("{name}.toml")),
            format!(
                "name = \"{name}\"\n\n[strategy]\ntype = \"full_refresh\"\n\n[target]\n\
                 catalog = \"c\"\nschema = \"s\"\ntable = \"{name}\"\n"
            ),
        )
        .unwrap();
    }

    fn cols(names: &[&str]) -> Vec<TypedColumn> {
        names
            .iter()
            .map(|name| TypedColumn {
                name: (*name).to_string(),
                data_type: RockyType::Unknown,
                nullable: true,
            })
            .collect()
    }

    /// The brief's seed: `raw.orders` and `raw.customers`.
    fn sources() -> HashMap<String, Vec<TypedColumn>> {
        HashMap::from([
            (
                "raw.orders".to_string(),
                cols(&["order_id", "customer_id", "amount", "status", "order_date"]),
            ),
            (
                "raw.customers".to_string(),
                cols(&["customer_id", "customer_name", "email"]),
            ),
        ])
    }

    fn compile_with(
        models: &[(&str, &str)],
        origin: Option<SourceSchemaOrigin>,
    ) -> rocky_compiler::compile::CompileResult {
        let dir = tempfile::TempDir::new().unwrap();
        for (name, sql) in models {
            write_model(dir.path(), name, sql);
        }
        let source_schemas = sources();
        let source_provenance = origin
            .map(|origin| SourceProvenance::uniform(source_schemas.keys(), &origin))
            .unwrap_or_default();
        compile(&CompilerConfig {
            models_dir: dir.path().to_path_buf(),
            source_schemas,
            source_provenance,
            ..Default::default()
        })
        .unwrap()
    }

    fn codes(result: &rocky_compiler::compile::CompileResult, code: &str) -> usize {
        result
            .diagnostics
            .iter()
            .filter(|d| d.code.as_ref() == code)
            .count()
    }

    const D1: &str = "SELECT order_id, customer_id, order_total FROM raw.orders";

    #[test]
    fn d1_against_live_schema_fails_compile_with_e041() {
        let result = compile_with(&[("stg_orders", D1)], Some(SourceSchemaOrigin::Live));
        assert!(result.has_errors);
        let e041: Vec<_> = result
            .diagnostics
            .iter()
            .filter(|d| d.code.as_ref() == "E041")
            .collect();
        assert_eq!(e041.len(), 1, "{:?}", result.diagnostics);
        assert_eq!(e041[0].severity, Severity::Error);
        assert_eq!(e041[0].model, "stg_orders");
        assert!(e041[0].message.contains("order_total"));
        assert!(e041[0].message.contains("raw.orders"));
    }

    #[test]
    fn d1_against_seed_schema_warns_and_compiles() {
        let result = compile_with(&[("stg_orders", D1)], Some(SourceSchemaOrigin::Seed));
        assert!(!result.has_errors, "{:?}", result.diagnostics);
        assert_eq!(codes(&result, "W041"), 1);
    }

    #[test]
    fn d1_without_provenance_is_unchanged() {
        let result = compile_with(&[("stg_orders", D1)], None);
        assert!(!result.has_errors, "{:?}", result.diagnostics);
        assert_eq!(codes(&result, "E041") + codes(&result, "W041"), 0);
    }

    #[test]
    fn valid_controls_stay_clean_against_live_schema() {
        let result = compile_with(
            &[
                (
                    "stg_orders",
                    "SELECT order_id, customer_id, amount FROM raw.orders",
                ),
                (
                    "fct_revenue",
                    "SELECT c.customer_name, SUM(o.amount) AS total FROM stg_orders o \
                     JOIN raw.customers c ON o.customer_id = c.customer_id \
                     GROUP BY c.customer_name",
                ),
                (
                    "v1",
                    "SELECT order_id AS id2, id2 + 1 AS next_id FROM raw.orders",
                ),
                ("v2", "SELECT 10::BIGINT = '10'::VARCHAR AS equal_value"),
                (
                    "v3",
                    "SELECT scoped.order_id FROM (SELECT order_id FROM raw.orders) AS scoped",
                ),
                (
                    "v4",
                    "SELECT sha256(customer_name) AS customer_hash FROM raw.customers",
                ),
                (
                    "g1_s2",
                    "WITH stg_orders AS (SELECT order_id, amount FROM raw.orders) \
                     SELECT stg_orders.amount FROM stg_orders",
                ),
                ("stg_star", "SELECT * FROM raw.orders"),
                ("g1_s3", "SELECT s.amount FROM stg_star AS s"),
            ],
            Some(SourceSchemaOrigin::Live),
        );
        assert_eq!(
            codes(&result, "E041") + codes(&result, "W041"),
            0,
            "{:?}",
            result.diagnostics
        );
    }
}

// ---- DSL `in [...]` / `not in [...]` (plan-15) ----

/// A `.rocky` model using `in` / `not in` parses, lowers, and type-checks to
/// a Boolean whose nullability follows SQL 3VL: non-null operand and items
/// give a non-nullable result; a NULL in the list makes it nullable.
#[test]
fn dsl_in_list_compiles_to_boolean_with_3vl_nullability() {
    use rocky_compiler::types::TypedColumn;
    use rocky_ir::RockyType;

    let dir = tempfile::tempdir().expect("tempdir");
    let models = dir.path().join("models");
    std::fs::create_dir(&models).expect("models dir");
    std::fs::write(
        models.join("flags.rocky"),
        "from warehouse.main.raw_orders\n\
         derive {\n    hot: status in [\"a\", \"b\"],\n    cold: status not in [\"x\", null]\n}\n",
    )
    .expect("rocky");
    std::fs::write(
        models.join("flags.toml"),
        "name = \"flags\"\n\n[strategy]\ntype = \"full_refresh\"\n\n\
         [target]\ncatalog = \"c\"\nschema = \"s\"\ntable = \"flags\"\n",
    )
    .expect("sidecar");

    let mut source_schemas = HashMap::new();
    source_schemas.insert(
        "warehouse.main.raw_orders".to_string(),
        vec![TypedColumn {
            name: "status".to_string(),
            data_type: RockyType::String,
            nullable: false,
        }],
    );
    let result = compile(&CompilerConfig {
        models_dir: models,
        contracts_dir: None,
        source_schemas,
        ..Default::default()
    })
    .unwrap();
    assert!(
        !result.has_errors,
        "in/not in must compile cleanly: {:?}",
        result.diagnostics
    );
    let sql = &result.project.model("flags").expect("model").sql;
    assert!(
        sql.contains("status IN ('a', 'b') AS hot")
            && sql.contains("status NOT IN ('x', NULL) AS cold"),
        "got: {sql}"
    );
    // Expression-level inference over the lowered SQL: the project pass
    // leaves expression columns `Unknown`, so assert through the same
    // inference entry point `rocky compile` exposes for model SQL.
    let mut scope = HashMap::new();
    scope.insert(
        "warehouse.main.raw_orders".to_string(),
        result.type_check.typed_models["warehouse.main.raw_orders"].clone(),
    );
    let cols = rocky_compiler::typecheck::infer_select_types(sql, &scope, "flags")
        .unwrap_or_else(|e| panic!("inference failed: {e}"));
    let col = |n: &str| cols.iter().find(|c| c.name == n).expect(n).clone();
    assert_eq!(col("hot").data_type, RockyType::Boolean);
    assert!(!col("hot").nullable, "non-null operand and items");
    assert_eq!(col("cold").data_type, RockyType::Boolean);
    assert!(
        col("cold").nullable,
        "a NULL in the list makes NOT IN nullable"
    );
}

/// Dependency and name-resolution checks across the whole compile: a cycle
/// through a `WHERE` sub-query, a missing source table (E045 / W045), and an
/// ambiguous bare column (E029).
mod dependency_and_name_checks {
    use std::collections::HashMap;
    use std::path::Path;

    use rocky_compiler::compile::{CompilerConfig, compile};
    use rocky_compiler::source_refs::{SourceProvenance, SourceSchemaOrigin};
    use rocky_compiler::types::{RockyType, TypedColumn};

    fn write_model(dir: &Path, name: &str, sql: &str, depends_on: &[&str]) {
        std::fs::write(dir.join(format!("{name}.sql")), sql).unwrap();
        let deps = depends_on
            .iter()
            .map(|d| format!("\"{d}\""))
            .collect::<Vec<_>>()
            .join(", ");
        std::fs::write(
            dir.join(format!("{name}.toml")),
            format!(
                "name = \"{name}\"\ndepends_on = [{deps}]\n\n[strategy]\ntype = \"full_refresh\"\n\n\
                 [target]\ncatalog = \"c\"\nschema = \"main\"\ntable = \"{name}\"\n"
            ),
        )
        .unwrap();
    }

    fn cols(names: &[&str]) -> Vec<TypedColumn> {
        names
            .iter()
            .map(|name| TypedColumn {
                name: (*name).to_string(),
                data_type: RockyType::Unknown,
                nullable: true,
            })
            .collect()
    }

    fn sources() -> HashMap<String, Vec<TypedColumn>> {
        HashMap::from([
            (
                "shop.orders".to_string(),
                cols(&["order_id", "customer_id", "amount", "status"]),
            ),
            (
                "shop.customers".to_string(),
                cols(&["customer_id", "name", "email"]),
            ),
        ])
    }

    fn compile_models(
        models: &[(&str, &str, &[&str])],
        origin: SourceSchemaOrigin,
        strict: bool,
    ) -> Result<rocky_compiler::compile::CompileResult, String> {
        let dir = tempfile::TempDir::new().unwrap();
        for (name, sql, deps) in models {
            write_model(dir.path(), name, sql, deps);
        }
        let source_schemas = sources();
        let source_provenance =
            SourceProvenance::uniform(source_schemas.keys(), &origin).with_strict(strict);
        compile(&CompilerConfig {
            models_dir: dir.path().to_path_buf(),
            source_schemas,
            source_provenance,
            ..Default::default()
        })
        .map_err(|e| e.to_string())
    }

    fn codes(result: &rocky_compiler::compile::CompileResult) -> Vec<&str> {
        let mut codes: Vec<&str> = result
            .diagnostics
            .iter()
            .filter(|d| d.severity != rocky_compiler::diagnostic::Severity::Info)
            .map(|d| d.code.as_ref())
            .collect();
        codes.sort_unstable();
        codes
    }

    const STG_ORDERS: &str = "SELECT order_id, customer_id, amount, status FROM shop.orders";
    const STG_CUSTOMERS: &str = "SELECT customer_id, name, email FROM shop.customers";
    const LTV: &str = "SELECT customer_id, SUM(amount) AS lifetime_value FROM fct_orders \
                       GROUP BY customer_id";
    const FCT: &str = "SELECT order_id, customer_id, amount FROM stg_orders \
                       WHERE status = 'completed'";

    #[test]
    fn a_cycle_through_a_where_subquery_is_refused_naming_both_models() {
        let fct_reads_ltv = "SELECT order_id, customer_id, amount FROM stg_orders \
                             WHERE status = 'completed' \
                             AND customer_id IN (SELECT customer_id FROM customer_ltv)";
        let err = compile_models(
            &[
                ("stg_orders", STG_ORDERS, &[]),
                ("fct_orders", fct_reads_ltv, &["stg_orders"]),
                ("customer_ltv", LTV, &["fct_orders"]),
                ("top_customers", "SELECT customer_id FROM customer_ltv", &[]),
            ],
            SourceSchemaOrigin::Seed,
            false,
        )
        .err()
        .expect("fct_orders and customer_ltv read each other");
        assert!(err.starts_with("circular dependency"), "{err}");
        assert!(
            err.contains("\"fct_orders\"") && err.contains("\"customer_ltv\""),
            "{err}"
        );
        assert!(
            !err.contains("top_customers"),
            "a model that only reads the cycle is not named: {err}"
        );

        let ok = compile_models(
            &[
                ("stg_orders", STG_ORDERS, &[]),
                ("fct_orders", FCT, &["stg_orders"]),
                ("customer_ltv", LTV, &["fct_orders"]),
            ],
            SourceSchemaOrigin::Seed,
            false,
        )
        .expect("without the sub-query read there is no cycle");
        assert!(!ok.has_errors, "{:?}", ok.diagnostics);
    }

    #[test]
    fn a_missing_source_table_warns_and_strict_refuses() {
        let models: &[(&str, &str, &[&str])] = &[(
            "stg_orders",
            "SELECT order_id, customer_id FROM shop.orderz",
            &[],
        )];
        let seed = compile_models(models, SourceSchemaOrigin::Seed, false).unwrap();
        assert_eq!(codes(&seed), ["W045"], "{:?}", seed.diagnostics);
        assert!(!seed.has_errors);

        let strict = compile_models(models, SourceSchemaOrigin::Seed, true).unwrap();
        assert_eq!(codes(&strict), ["E045"], "{:?}", strict.diagnostics);
        assert!(strict.has_errors);

        let live = compile_models(models, SourceSchemaOrigin::Live, false).unwrap();
        assert_eq!(codes(&live), ["E045"], "{:?}", live.diagnostics);
    }

    const DIM: &str = "SELECT c.customer_id, c.name, COALESCE(l.lifetime_value, 0) AS ltv \
                       FROM stg_customers AS c LEFT JOIN customer_ltv AS l \
                       ON c.customer_id = l.customer_id";

    fn project_with_dim(dim: &str) -> rocky_compiler::compile::CompileResult {
        compile_models(
            &[
                ("stg_orders", STG_ORDERS, &[]),
                ("stg_customers", STG_CUSTOMERS, &[]),
                ("fct_orders", FCT, &[]),
                ("customer_ltv", LTV, &[]),
                ("dim_customers", dim, &[]),
            ],
            SourceSchemaOrigin::Seed,
            true,
        )
        .unwrap()
    }

    #[test]
    fn an_ambiguous_bare_column_over_two_upstream_models_is_refused() {
        let dim = DIM.replacen("c.customer_id, c.name", "customer_id, c.name", 1);
        let result = project_with_dim(&dim);
        assert_eq!(codes(&result), ["E029"], "{:?}", result.diagnostics);
        let e029 = &result
            .diagnostics
            .iter()
            .find(|d| &*d.code == "E029")
            .unwrap();
        assert_eq!(e029.model, "dim_customers");
        assert!(e029.message.contains("customer_id"));
    }

    #[test]
    fn valid_joins_over_upstream_models_stay_clean() {
        for dim in [
            DIM.to_string(),
            // USING merges the key.
            "SELECT customer_id, c.name FROM stg_customers AS c \
             LEFT JOIN customer_ltv AS l USING (customer_id)"
                .to_string(),
            // A correlated sub-query reading a third model.
            DIM.replacen(
                "COALESCE(l.lifetime_value, 0) AS ltv",
                "COALESCE(l.lifetime_value, 0) AS ltv, (SELECT COUNT(*) FROM stg_orders AS so \
                 WHERE so.customer_id = c.customer_id) AS all_orders",
                1,
            ),
            // One side unknown: an external table Rocky has no schema for.
            "SELECT customer_id, c.name FROM stg_customers AS c \
             LEFT JOIN ext.unknown_table AS u ON c.customer_id = u.customer_id"
                .to_string(),
        ] {
            let result = project_with_dim(&dim);
            assert!(codes(&result).is_empty(), "{dim}: {:?}", result.diagnostics);
        }
    }
}

// ---- downstream consumers (`consumers/`, E060) ----

fn write_consumer(dir: &std::path::Path, file: &str, body: &str) {
    let consumers = dir.join("consumers");
    std::fs::create_dir_all(&consumers).unwrap();
    std::fs::write(consumers.join(file), body).unwrap();
}

fn e060_messages(result: &rocky_compiler::compile::CompileResult) -> Vec<String> {
    result
        .diagnostics
        .iter()
        .filter(|d| &*d.code == "E060")
        .map(|d| d.message.to_string())
        .collect()
}

/// A consumer over real models compiles clean and appears on the result; one
/// over a missing model is an E060 error that sets `has_errors`, and the full
/// and incremental paths agree.
#[test]
fn consumer_depends_on_must_name_a_model() {
    let dir = tempfile::tempdir().unwrap();
    write_strategy_project(dir.path(), "type = \"full_refresh\"");
    write_consumer(
        dir.path(),
        "board.toml",
        "kind = \"dashboard\"\nowner = \"finance\"\ndepends_on = [\"leaf\", \"src\"]\n",
    );
    let config = CompilerConfig {
        models_dir: dir.path().join("models"),
        contracts_dir: None,
        source_schemas: HashMap::new(),
        ..Default::default()
    };
    let clean = compile(&config).unwrap();
    assert!(e060_messages(&clean).is_empty(), "{:?}", clean.diagnostics);
    assert!(!clean.has_errors, "{:?}", clean.diagnostics);
    assert_eq!(clean.consumers.len(), 1);
    assert_eq!(clean.consumers[0].name, "board");
    assert_eq!(clean.consumers[0].depends_on, vec!["leaf", "src"]);

    // Point it at a model that does not exist.
    write_consumer(
        dir.path(),
        "board.toml",
        "kind = \"dashboard\"\ndepends_on = [\"lef\", \"src\"]\n",
    );
    let broken = compile(&config).unwrap();
    let messages = e060_messages(&broken);
    assert_eq!(messages.len(), 1, "{messages:?}");
    assert!(messages[0].contains("`lef`"), "{}", messages[0]);
    assert!(broken.has_errors);
    // The valid edge stays visible.
    assert_eq!(broken.consumers[0].depends_on, vec!["src"]);

    // The incremental path reports the same thing.
    let incremental = rocky_compiler::compile::compile_incremental(&config, &[], &broken).unwrap();
    assert_eq!(e060_messages(&incremental), messages);
    assert!(incremental.has_errors);
    assert_eq!(incremental.consumers, broken.consumers);
}

/// A compile that covers part of a project must judge `consumers/` against the
/// whole project: the directory is the project root's, and a `depends_on`
/// entry is valid when it names a model anywhere in the project. Only a name
/// that is a model nowhere is an E060.
#[test]
fn a_scoped_compile_judges_consumers_against_the_whole_project() {
    use rocky_compiler::compile::{ProjectContext, compile_preloaded_models};
    let dir = tempfile::tempdir().unwrap();
    write_strategy_project(dir.path(), "type = \"full_refresh\"");
    // The compile covers `src` only, and its models directory is a
    // subdirectory, so the sibling `../consumers` is not the project's.
    let scoped_dir = dir.path().join("models").join("marts");
    std::fs::create_dir_all(&scoped_dir).unwrap();
    let only_src = || {
        let all = rocky_compiler::project::Project::load_models(&dir.path().join("models"), None)
            .unwrap();
        all.into_iter()
            .filter(|m| m.config.name == "src")
            .collect::<Vec<_>>()
    };
    let project = ProjectContext {
        root: dir.path().to_path_buf(),
        model_names: ["src", "leaf"].into_iter().map(String::from).collect(),
    };
    let config = CompilerConfig {
        models_dir: scoped_dir,
        project: Some(project),
        ..Default::default()
    };

    // `leaf` is outside this compile and inside the project: clean.
    write_consumer(
        dir.path(),
        "board.toml",
        "depends_on = [\"leaf\", \"src\"]\n",
    );
    let clean = compile_preloaded_models(only_src(), &config).unwrap();
    assert!(e060_messages(&clean).is_empty(), "{:?}", clean.diagnostics);
    assert!(!clean.has_errors, "{:?}", clean.diagnostics);
    // Read from the project root, not from `models/marts/../consumers`.
    assert_eq!(clean.consumers.len(), 1);
    assert_eq!(clean.consumers[0].depends_on, vec!["leaf", "src"]);

    // A name that is a model nowhere is still refused.
    write_consumer(dir.path(), "board.toml", "depends_on = [\"nowhere\"]\n");
    let broken = compile_preloaded_models(only_src(), &config).unwrap();
    let messages = e060_messages(&broken);
    assert_eq!(messages.len(), 1, "{messages:?}");
    assert!(messages[0].contains("`nowhere`"), "{}", messages[0]);
}

/// #2674: a read is typed from what it reaches when the SQL runs, the
/// binding `resolve.rs` derives the DAG edge from (#1354), never by name and
/// never by DAG layer.
///
/// Model `orders` writes `orders_v2` and outputs `id` as a string. A source
/// table `orders` has `id BIGINT NOT NULL` and `extra VARCHAR`. A bare
/// `orders` reads that source table in every layer, even for a reader that
/// declares `depends_on = ["orders"]`: `depends_on` orders the run, it does
/// not rewrite the read. A bare `orders_v2` reads the model, but no model is
/// named `orders_v2`, so that read stays Unknown.
#[test]
fn a_read_is_typed_from_what_it_reaches_at_run_time() {
    use rocky_compiler::types::TypedColumn;
    use rocky_ir::RockyType;

    let dir = tempfile::tempdir().unwrap();
    let models = dir.path().join("models");
    std::fs::create_dir_all(&models).unwrap();
    let write = |name: &str, sql: &str, extra: &str| {
        let table = match name {
            "orders" => "orders_v2",
            "x" => "x_v2",
            _ => name,
        };
        std::fs::write(models.join(format!("{name}.sql")), sql).unwrap();
        std::fs::write(
            models.join(format!("{name}.toml")),
            format!(
                "name = \"{name}\"\n{extra}\n[target]\ncatalog = \"cat\"\n\
                 schema = \"sch\"\ntable = \"{table}\"\n"
            ),
        )
        .unwrap();
    };
    write("orders", "SELECT CAST('x' AS VARCHAR) AS id", "");
    write("x", "SELECT CAST(1 AS INTEGER) AS id", "");
    write("a", "SELECT 1 AS k", "");
    write("b", "SELECT k FROM a", "");
    write(
        "eph",
        "SELECT CAST('2024-01-01' AS DATE) AS id",
        "[strategy]\ntype = \"ephemeral\"\n",
    );
    // A reader in the model's layer, one in a later layer, and one that
    // declares the model.
    write("same_layer", "SELECT id FROM orders", "");
    write(
        "later_layer",
        "SELECT o.id, b.k FROM orders o CROSS JOIN b",
        "",
    );
    write(
        "reader",
        "SELECT id FROM orders",
        "depends_on = [\"orders\"]\n",
    );
    write("later_star", "SELECT * FROM orders CROSS JOIN b", "");
    write(
        "declared_star",
        "SELECT * FROM orders",
        "depends_on = [\"orders\"]\n",
    );
    // The model's own table, spelled as written and in another case.
    write("reads_target", "SELECT id FROM orders_v2 CROSS JOIN b", "");
    write(
        "reads_target_upper",
        "SELECT id FROM ORDERS_V2 CROSS JOIN b",
        "",
    );
    // A model-only name whose target is spelled differently: external.
    write("reads_x", "SELECT id FROM x CROSS JOIN b", "");
    // A CTE, a derived table and an ephemeral model.
    write(
        "cte_shadow",
        "WITH orders AS (SELECT CAST(1.5 AS DOUBLE) AS id) SELECT id FROM orders",
        "",
    );
    write(
        "cte_through",
        "WITH c AS (SELECT id FROM orders) SELECT c.id FROM c CROSS JOIN b",
        "",
    );
    write(
        "derived",
        "SELECT d.id FROM (SELECT id FROM orders) d CROSS JOIN b",
        "",
    );
    write("reads_eph", "SELECT id FROM eph", "");
    // A `WITH` name in another case still hides the table: unquoted names
    // fold. The type checker's inference matches `WITH` names exactly, so it
    // asks about `orders`; that read is the CTE, not the model.
    // DuckDB 2.0: a CTE defined before `Orders` reads the TABLE `orders`;
    // the outer `orders` is the CTE `Orders`.
    write(
        "cte_mixed",
        "WITH a AS (SELECT id AS a_id FROM orders), \
         Orders AS (SELECT CAST(1.5 AS DOUBLE) AS id) \
         SELECT a.a_id, o.id, o.id * 2 AS n FROM a CROSS JOIN orders o",
        "depends_on = [\"orders\"]\n",
    );
    write(
        "cte_case",
        "WITH Orders AS (SELECT CAST(1.5 AS DOUBLE) AS id) SELECT id FROM orders",
        "depends_on = [\"orders\"]\n",
    );
    let config = CompilerConfig {
        models_dir: models,
        source_schemas: HashMap::from([(
            "orders".to_string(),
            vec![
                TypedColumn {
                    name: "id".to_string(),
                    data_type: RockyType::Int64,
                    nullable: false,
                },
                TypedColumn {
                    name: "extra".to_string(),
                    data_type: RockyType::String,
                    nullable: true,
                },
            ],
        )]),
        ..Default::default()
    };
    let result = compile(&config).expect("compile");
    let deps = |m: &str| {
        result
            .project
            .dag_nodes
            .iter()
            .find(|n| n.name == m)
            .map(|n| n.depends_on.clone())
            .unwrap()
    };
    // The DAG the test relies on: only a declaration or the target table
    // makes an edge to `orders`.
    assert_eq!(deps("same_layer"), Vec::<String>::new());
    assert_eq!(deps("later_layer"), vec!["b".to_string()]);
    assert_eq!(deps("reader"), vec!["orders".to_string()]);
    assert!(deps("reads_target").contains(&"orders".to_string()));
    assert!(deps("reads_target_upper").contains(&"orders".to_string()));
    assert!(!deps("reads_x").contains(&"x".to_string()));
    assert!(deps("reads_eph").contains(&"eph".to_string()));

    let columns = |model: &str| -> Vec<(String, RockyType, bool)> {
        result.type_check.typed_models[model]
            .iter()
            .map(|c| (c.name.clone(), c.data_type.clone(), c.nullable))
            .collect()
    };
    let id = |model: &str| {
        columns(model)
            .into_iter()
            .find(|(name, ..)| name == "id")
            .map(|(_, ty, nullable)| (ty, nullable))
            .unwrap_or_else(|| panic!("{model} has no id column"))
    };
    let source_id = (RockyType::Int64, false);
    let model_id = id("orders");
    assert_eq!(model_id.0, RockyType::String);
    for reader in ["same_layer", "later_layer", "reader", "cte_through"] {
        assert_eq!(id(reader), source_id, "{reader} reads the source table");
    }
    for star in ["later_star", "declared_star"] {
        let cols = columns(star);
        assert_eq!(
            cols[..2],
            [
                ("id".to_string(), RockyType::Int64, false),
                ("extra".to_string(), RockyType::String, true),
            ],
            "{star} expands the source table"
        );
    }
    // A read of the model's table under another spelling reaches the model,
    // but is still typed by name, so it stays Unknown. Typing it from the
    // binding adds precision, not soundness, and is a separate change.
    assert_eq!(id("reads_target").0, RockyType::Unknown);
    assert_eq!(id("reads_target_upper").0, RockyType::Unknown);
    // A derived table's column carries no edge to the table, so it is
    // Unknown, but never the model's type.
    assert_eq!(id("derived").0, RockyType::Unknown);
    assert_eq!(id("reads_x").0, RockyType::Unknown, "no model writes `x`");
    // A CTE named `orders` hides both the model and the source table.
    for reader in ["cte_shadow", "cte_case", "cte_mixed"] {
        let cte = id(reader).0;
        assert!(
            cte != model_id.0 && cte != source_id.0,
            "{reader}: the CTE's column, not `orders`: {cte:?}"
        );
    }
    assert_eq!(id("reads_eph").0, RockyType::Date, "the inlined model");

    // The incremental path reaches the same answer: re-typechecking only the
    // readers, seeded with the full result, reproduces it.
    let readers: std::collections::HashSet<String> = [
        "same_layer",
        "later_layer",
        "reader",
        "later_star",
        "declared_star",
        "cte_through",
    ]
    .into_iter()
    .map(str::to_string)
    .collect();
    let incremental = rocky_compiler::typecheck::typecheck_project_incremental(
        &result.semantic_graph,
        &config.source_schemas,
        &result.project.models,
        &readers,
        &result.type_check,
        None,
        &Default::default(),
    );
    for reader in &readers {
        assert_eq!(
            incremental.typed_models[reader.as_str()],
            result.type_check.typed_models[reader.as_str()],
            "{reader}"
        );
    }
}

/// #2674: the nullable bit of a column read from a shadowed source rests on
/// that source's type, not on the same-named model's edges. Model `events`
/// writes `events_v2` with an edgeless `d`; the source table `events` has a
/// nullable `d DATE`. A time-interval reader that declares the model reads
/// the source, so its time column is provably nullable: `E022`. Before, the
/// read reached the model's edgeless `d`, so the bit was not proven and
/// `E022` was dropped.
#[test]
fn a_time_column_read_from_a_shadowed_source_is_checked_against_the_source() {
    use rocky_compiler::types::TypedColumn;
    use rocky_ir::RockyType;

    let dir = tempfile::tempdir().unwrap();
    let models = dir.path().join("models");
    std::fs::create_dir_all(&models).unwrap();
    std::fs::write(
        models.join("events.sql"),
        "SELECT CAST('2024-01-01' AS DATE) AS d",
    )
    .unwrap();
    std::fs::write(
        models.join("events.toml"),
        "name = \"events\"\n\n[target]\ncatalog = \"cat\"\nschema = \"sch\"\ntable = \"events_v2\"\n",
    )
    .unwrap();
    std::fs::write(
        models.join("fct.sql"),
        "SELECT d FROM events WHERE ts >= @start_date AND ts < @end_date",
    )
    .unwrap();
    std::fs::write(
        models.join("fct.toml"),
        "name = \"fct\"\ndepends_on = [\"events\"]\n\n[strategy]\ntype = \"time_interval\"\n\
         time_column = \"d\"\ngranularity = \"day\"\n\n[target]\ncatalog = \"cat\"\n\
         schema = \"sch\"\ntable = \"fct\"\n",
    )
    .unwrap();
    let config = CompilerConfig {
        models_dir: models,
        source_schemas: HashMap::from([(
            "events".to_string(),
            vec![
                TypedColumn {
                    name: "d".to_string(),
                    data_type: RockyType::Date,
                    nullable: true,
                },
                TypedColumn {
                    name: "ts".to_string(),
                    data_type: RockyType::Date,
                    nullable: false,
                },
            ],
        )]),
        ..Default::default()
    };
    let result = compile(&config).expect("compile");
    let fct: Vec<&str> = result
        .diagnostics
        .iter()
        .filter(|d| &*d.model == "fct")
        .map(|d| &*d.code)
        .collect();
    assert!(fct.contains(&"E022"), "{:?}", result.diagnostics);
}

/// #2674: a star through a derived table or a CTE over a shadowed name
/// expands the source table the read reaches. Model `orders` writes
/// `orders_v2` with one column `id`; the source table `orders` has `k DATE`
/// and `extra`. Every reader declares `orders`.
///
/// The checks that walk a reader's upstream models (ambiguous columns
/// `E029`, join keys `E001`) walk each read (#3059): a bare `orders` is the
/// source table, so its `k` collides with `b`'s.
#[test]
fn a_star_over_a_shadowed_name_expands_the_source_table() {
    use rocky_compiler::types::TypedColumn;
    use rocky_ir::RockyType;

    let dir = tempfile::tempdir().unwrap();
    let models = dir.path().join("models");
    std::fs::create_dir_all(&models).unwrap();
    let write = |name: &str, sql: &str| {
        let (table, deps) = match name {
            "orders" => ("orders_v2", ""),
            "a" | "b" => (name, ""),
            _ => (name, "depends_on = [\"orders\"]\n"),
        };
        std::fs::write(models.join(format!("{name}.sql")), sql).unwrap();
        std::fs::write(
            models.join(format!("{name}.toml")),
            format!(
                "name = \"{name}\"\n{deps}\n[target]\ncatalog = \"cat\"\n\
                 schema = \"sch\"\ntable = \"{table}\"\n"
            ),
        )
        .unwrap();
    };
    write("orders", "SELECT CAST(1 AS INTEGER) AS id");
    write("a", "SELECT 1 AS z");
    write("b", "SELECT k FROM raw.bsrc");
    write("ambiguous", "SELECT k FROM orders CROSS JOIN b");
    write("joined", "SELECT o.extra FROM orders o JOIN b ON o.k = b.k");
    write("derived_star", "SELECT * FROM (SELECT * FROM orders) x");
    write(
        "cte_star",
        "WITH c AS (SELECT * FROM orders) SELECT * FROM c",
    );
    let config = CompilerConfig {
        models_dir: models,
        source_schemas: HashMap::from([
            (
                "raw.bsrc".to_string(),
                vec![TypedColumn {
                    name: "k".to_string(),
                    data_type: RockyType::Boolean,
                    nullable: true,
                }],
            ),
            (
                "orders".to_string(),
                vec![
                    TypedColumn {
                        name: "k".to_string(),
                        data_type: RockyType::Date,
                        nullable: true,
                    },
                    TypedColumn {
                        name: "extra".to_string(),
                        data_type: RockyType::String,
                        nullable: true,
                    },
                ],
            ),
        ]),
        ..Default::default()
    };
    let result = compile(&config).expect("compile");
    let codes = |model: &str| -> Vec<String> {
        result
            .diagnostics
            .iter()
            .filter(|d| &*d.model == model)
            .map(|d| d.code.to_string())
            .collect()
    };
    // `orders.k` is the source table's, so `k` is ambiguous, as DuckDB says.
    assert!(codes("ambiguous").contains(&"E029".to_string()));
    assert!(!codes("joined").contains(&"E001".to_string()));
    for model in ["derived_star", "cte_star"] {
        let star: Vec<String> = result
            .semantic_graph
            .model_schema(model)
            .unwrap()
            .columns
            .iter()
            .map(|c| c.name.clone())
            .collect();
        assert_eq!(star, ["k", "extra"], "{model}: the source table's columns");
    }
}

/// A source table's `(name, columns)`, each column `(name, type, nullable)`.
type Source2674<'a> = (&'a str, &'a [(&'a str, rocky_ir::RockyType, bool)]);

/// Compile a model directory of `(name, sql, sidecar extra, target table)`
/// files with `sources` as the source schemas, for the #2674 red-team cases.
fn compile_2674(
    files: &[(&str, &str, &str, &str)],
    sources: &[Source2674<'_>],
) -> rocky_compiler::compile::CompileResult {
    compile_2674_with_contracts(files, sources, &[])
}

/// [`compile_2674`], plus `(model, contract TOML)` pairs written beside the
/// models.
fn compile_2674_with_contracts(
    files: &[(&str, &str, &str, &str)],
    sources: &[Source2674<'_>],
    contracts: &[(&str, &str)],
) -> rocky_compiler::compile::CompileResult {
    use rocky_compiler::types::TypedColumn;
    let dir = tempfile::tempdir().unwrap();
    let models = dir.path().join("models");
    std::fs::create_dir_all(&models).unwrap();
    for (name, sql, extra, table) in files {
        std::fs::write(models.join(format!("{name}.sql")), sql).unwrap();
        std::fs::write(
            models.join(format!("{name}.toml")),
            format!(
                "name = \"{name}\"\n{extra}\n[target]\ncatalog = \"cat\"\n\
                 schema = \"sch\"\ntable = \"{table}\"\n"
            ),
        )
        .unwrap();
    }
    for (name, contract) in contracts {
        std::fs::write(models.join(format!("{name}.contract.toml")), contract).unwrap();
    }
    let config = CompilerConfig {
        models_dir: models,
        source_schemas: sources
            .iter()
            .map(|(name, cols)| {
                (
                    (*name).to_string(),
                    cols.iter()
                        .map(|(c, ty, nullable)| TypedColumn {
                            name: (*c).to_string(),
                            data_type: ty.clone(),
                            nullable: *nullable,
                        })
                        .collect(),
                )
            })
            .collect(),
        ..Default::default()
    };
    compile(&config).expect("compile")
}

fn columns_2674(
    result: &rocky_compiler::compile::CompileResult,
    model: &str,
) -> Vec<(String, rocky_ir::RockyType)> {
    result.type_check.typed_models[model]
        .iter()
        .map(|c| (c.name.clone(), c.data_type.clone()))
        .collect()
}

/// #2674 red team: an ephemeral model named in mixed case, read at the top
/// level and in a subquery. Both reads are the model (they are one name on
/// DuckDB); the subquery's spelling must not unbind the top-level read.
#[test]
fn a_mixed_case_model_read_twice_stays_bound_to_the_model() {
    use rocky_ir::RockyType;
    const EPH: &str = "[strategy]\ntype = \"ephemeral\"\n";
    let result = compile_2674(
        &[
            ("Eph", "SELECT id, status FROM raw_orders", EPH, "Eph"),
            (
                "e_both",
                "SELECT a.* FROM Eph a WHERE a.id IN (SELECT id FROM Eph)",
                "",
                "e_both",
            ),
            (
                "e_both2",
                "SELECT a.id, a.status FROM Eph a WHERE a.id IN (SELECT id FROM Eph)",
                "",
                "e_both2",
            ),
        ],
        &[(
            "raw_orders",
            &[
                ("id", RockyType::Int64, false),
                ("status", RockyType::String, true),
            ],
        )],
    );
    let expected = vec![
        ("id".to_string(), RockyType::Int64),
        ("status".to_string(), RockyType::String),
    ];
    assert_eq!(columns_2674(&result, "e_both"), expected);
    assert_eq!(columns_2674(&result, "e_both2"), expected);
}

/// #2695: a model's read of its own name reads the table as its last build
/// left it, so it is typed from the schema cache of that table, not from the
/// model's output. A run does not change a column's type before an
/// incremental insert reads the table: `on_schema_change` fails the run or
/// only adds columns (`run_incremental.rs`). Here the cache says `amt` is a
/// string, so `SUM(amt)` warns with no target dialect (`W042`). Before, the
/// operand check took the model's `amt INTEGER` and said nothing.
#[test]
fn a_self_read_is_typed_from_the_schema_cache() {
    use rocky_ir::RockyType;
    let result = compile_2674(
        &[(
            "inc4",
            "SELECT r.id, CAST(1 AS INTEGER) AS amt FROM raw_b r \
             WHERE r.id > (SELECT COALESCE(SUM(amt), 0) FROM inc4)",
            "",
            "inc4",
        )],
        &[
            ("raw_b", &[("id", RockyType::Int64, false)]),
            (
                "inc4",
                &[
                    ("id", RockyType::Int64, false),
                    ("amt", RockyType::String, true),
                ],
            ),
        ],
    );
    let diags = rocky_compiler::operand_check::check_operand_types(
        &result.project.models,
        &result.semantic_graph,
        &result.type_check.typed_models,
        &result.type_check.shadowed_sources,
        None,
    );
    let codes: Vec<(&str, &str)> = diags
        .iter()
        .map(|d| (d.code.as_ref(), d.model.as_str()))
        .collect();
    assert_eq!(codes, vec![("W042", "inc4")], "{diags:?}");
    assert!(diags[0].message.contains("`amt` is STRING"), "{diags:?}");
}

/// #2674 red team: model `customers` writes `customers_v2`, and model
/// `dim_customers` writes the table `customers`. A bare `customers` binds to
/// `dim_customers`, which replaces the source table of that name. Its type
/// is neither model `customers`'s nor the stale source's: Unknown, until
/// reads are typed through the model they bind to.
#[test]
fn a_read_bound_to_another_model_takes_neither_name() {
    use rocky_ir::RockyType;
    let result = compile_2674(
        &[
            (
                "customers",
                "SELECT CAST('x' AS VARCHAR) AS id",
                "",
                "customers_v2",
            ),
            (
                "dim_customers",
                "SELECT CAST(1.5 AS DOUBLE) AS id",
                "",
                "customers",
            ),
            ("late", "SELECT id FROM customers", "", "late"),
        ],
        &[("customers", &[("id", RockyType::Int64, false)])],
    );
    let deps = &result
        .project
        .dag_nodes
        .iter()
        .find(|n| n.name == "late")
        .unwrap()
        .depends_on;
    assert_eq!(deps, &vec!["dim_customers".to_string()]);
    assert_eq!(
        columns_2674(&result, "late"),
        vec![("id".to_string(), RockyType::Unknown)]
    );
}

/// #2674 red team: recursive `WITH` names that shadow model `orders`. The
/// type checker asks about them; each is the CTE, never the model or table.
#[test]
fn a_recursive_with_name_is_the_cte() {
    use rocky_ir::RockyType;
    let readers = [
        "WITH Orders AS (SELECT 1.5 AS id) SELECT id FROM orders",
        "WITH RECURSIVE orders AS (SELECT CAST(1.5 AS DOUBLE) AS id \
         UNION ALL SELECT id + 1 FROM orders WHERE id < 3) SELECT id FROM orders",
        "WITH RECURSIVE orders(id) AS (SELECT CAST(1.5 AS DOUBLE) \
         UNION ALL SELECT id + 1 FROM orders WHERE id < 3) SELECT id FROM orders",
    ];
    let mut files = vec![(
        "orders",
        "SELECT CAST('x' AS VARCHAR) AS id",
        "",
        "orders_v2",
    )];
    let names: Vec<String> = (0..readers.len()).map(|i| format!("r{i}")).collect();
    for (name, sql) in names.iter().zip(readers) {
        files.push((name, sql, "depends_on = [\"orders\"]\n", name));
    }
    let result = compile_2674(&files, &[("orders", &[("id", RockyType::Int64, false)])]);
    for name in &names {
        let ty = &columns_2674(&result, name)[0].1;
        assert!(
            *ty != RockyType::String && *ty != RockyType::Int64,
            "{name}: {ty:?}"
        );
    }
}

/// #2674: model `dim_customers` writes the table `customers`, and model
/// `customers` writes `customers_v2`. `resolve.rs` binds a bare `customers`
/// to `dim_customers` by table name only; the run reads the connection's
/// default schema, so the read reaches `dim_customers`'s table if it writes
/// that schema, and the source table `customers` otherwise (checked on
/// DuckDB). Rocky cannot tell which, so the column is Unknown and a star over
/// it is unexpanded: neither model's columns nor the source's. A contract
/// error that rests on that says so and points at `D012`.
#[test]
fn a_read_bound_to_another_model_is_unknown_and_contract_errors_say_why() {
    use rocky_ir::RockyType;
    let result = compile_2674_with_contracts(
        &[
            (
                "customers",
                "SELECT CAST('x' AS VARCHAR) AS id",
                "",
                "customers_v2",
            ),
            (
                "dim_customers",
                "SELECT CAST(1.5 AS DOUBLE) AS id",
                "",
                "customers",
            ),
            ("late", "SELECT id FROM customers", "", "late"),
            ("late_star", "SELECT * FROM customers", "", "late_star"),
            (
                "derived_star",
                "SELECT * FROM (SELECT * FROM customers) d",
                "",
                "derived_star",
            ),
            (
                "cte_star",
                "WITH c AS (SELECT * FROM customers) SELECT * FROM c",
                "",
                "cte_star",
            ),
        ],
        &[(
            "customers",
            &[
                ("id", RockyType::Int64, false),
                ("stale", RockyType::String, true),
            ],
        )],
        &[
            (
                "late",
                "[[columns]]\nname = \"id\"\ntype = \"Int64\"\nnullable = false\n",
            ),
            ("late_star", "[rules]\nrequired = [\"id\"]\n"),
        ],
    );
    assert_eq!(
        columns_2674(&result, "late"),
        vec![("id".to_string(), RockyType::Unknown)]
    );
    for star in ["late_star", "derived_star", "cte_star"] {
        let names: Vec<String> = columns_2674(&result, star)
            .into_iter()
            .map(|(name, _)| name)
            .collect();
        assert!(
            !names.iter().any(|n| n == "stale"),
            "{star} claims the source's columns: {names:?}"
        );
    }
    assert!(columns_2674(&result, "late_star").is_empty());
    let note = "type unknown: `customers` may read model `dim_customers`'s table or the \
                source table `customers`; see D012";
    for (code, model) in [("E012", "late"), ("E010", "late_star")] {
        let diag = result
            .diagnostics
            .iter()
            .find(|d| &*d.code == code && d.model == model)
            .unwrap_or_else(|| panic!("{code} on {model}: {:?}", result.diagnostics));
        assert!(diag.message.contains(note), "{diag:?}");
    }
}

/// #2674: the class-1 read (model `orders` writes `orders_v2`, a source
/// table `orders` exists, and a reader reads bare `orders`) is typed from
/// the source table by a full compile, an incremental compile after an edit,
/// and a compile scoped to the readers' directory, as `rocky run` scopes one
/// to a pipeline's `models` glob.
#[test]
fn full_incremental_and_scoped_compiles_agree_on_a_shadowed_source_read() {
    use rocky_compiler::compile::{compile_incremental, compile_matching};
    use rocky_compiler::types::TypedColumn;
    use rocky_ir::RockyType;

    let dir = tempfile::tempdir().unwrap();
    let models = dir.path().join("models");
    let write = |sub: &str, name: &str, sql: &str, extra: &str, table: &str| {
        let d = models.join(sub);
        std::fs::create_dir_all(&d).unwrap();
        std::fs::write(d.join(format!("{name}.sql")), sql).unwrap();
        std::fs::write(
            d.join(format!("{name}.toml")),
            format!(
                "name = \"{name}\"\n{extra}\n[target]\ncatalog = \"cat\"\n\
                 schema = \"sch\"\ntable = \"{table}\"\n"
            ),
        )
        .unwrap();
    };
    write(
        "a",
        "orders",
        "SELECT CAST('x' AS VARCHAR) AS id",
        "",
        "orders_v2",
    );
    write("b", "rc", "SELECT id FROM orders", "", "rc");
    write("b", "rs", "SELECT * FROM orders", "", "rs");
    let config = CompilerConfig {
        models_dir: models.clone(),
        source_schemas: HashMap::from([(
            "orders".to_string(),
            vec![
                TypedColumn {
                    name: "id".to_string(),
                    data_type: RockyType::Int64,
                    nullable: false,
                },
                TypedColumn {
                    name: "extra".to_string(),
                    data_type: RockyType::String,
                    nullable: true,
                },
            ],
        )]),
        ..Default::default()
    };
    let columns = |result: &rocky_compiler::compile::CompileResult, model: &str| {
        result.type_check.typed_models[model]
            .iter()
            .map(|c| (c.name.clone(), c.data_type.clone(), c.nullable))
            .collect::<Vec<_>>()
    };
    let rc = vec![("id".to_string(), RockyType::Int64, false)];
    let rs = vec![
        ("id".to_string(), RockyType::Int64, false),
        ("extra".to_string(), RockyType::String, true),
    ];

    let full = compile(&config).unwrap();
    assert_eq!(columns(&full, "rc"), rc, "full");
    assert_eq!(columns(&full, "rs"), rs, "full");

    // The glob is matched against model paths under the models directory,
    // as `rocky run` resolves a pipeline's `models` glob.
    let glob = format!("{}/b/**", models.display());
    let scoped = compile_matching(&config, &glob).unwrap();
    assert!(scoped.project.model("orders").is_none(), "scoped to b/");
    assert_eq!(columns(&scoped, "rc"), rc, "scoped");
    assert_eq!(columns(&scoped, "rs"), rs, "scoped");

    // Edit the model the readers do not reach, then a reader.
    for (path, extra) in [
        (models.join("a/orders.sql"), " -- edited"),
        (models.join("b/rc.sql"), " -- edited"),
    ] {
        let previous = compile(&config).unwrap();
        let text = std::fs::read_to_string(&path).unwrap() + extra;
        std::fs::write(&path, text).unwrap();
        let incremental =
            compile_incremental(&config, std::slice::from_ref(&path), &previous).unwrap();
        assert_eq!(columns(&incremental, "rc"), rc, "incremental: {path:?}");
        assert_eq!(columns(&incremental, "rs"), rs, "incremental: {path:?}");
    }
}

/// #2674 red team: a reader that joins model `orders` through its target
/// table `orders_v2`, and also reads the bare name `orders` (the source
/// table), joins the model's VARCHAR `id`. DuckDB runs it. The join-key
/// check must not take the source's BIGINT for the model's columns.
#[test]
fn a_join_through_the_target_table_keeps_the_models_columns() {
    use rocky_ir::RockyType;
    let result = compile_2674(
        &[
            (
                "orders",
                "SELECT CAST('x' AS VARCHAR) AS id",
                "",
                "orders_v2",
            ),
            ("c", "SELECT CAST('x' AS VARCHAR) AS id, 1 AS n", "", "c"),
            (
                "r",
                "SELECT b.id, c.n FROM orders_v2 b JOIN c ON b.id = c.id \
                 WHERE EXISTS (SELECT 1 FROM orders)",
                "",
                "r",
            ),
        ],
        &[(
            "orders",
            &[
                ("id", RockyType::Int64, false),
                ("extra", RockyType::String, true),
            ],
        )],
    );
    let errors: Vec<_> = result
        .diagnostics
        .iter()
        .filter(|d| d.model == "r" && d.severity == rocky_compiler::diagnostic::Severity::Error)
        .collect();
    assert!(errors.is_empty(), "{errors:?}");
}

/// #2674 red team: lineage lowercases a nested read, so a nested read of the
/// mixed-case ephemeral model `Eph` does not bind to it. A mixed-case model
/// name keeps the typing it had before #2674: the run inlines the ephemeral
/// model (BIGINT), not the source table `Eph` (VARCHAR), so `SUM` is fine.
#[test]
fn a_nested_read_of_a_mixed_case_model_is_typed_as_before() {
    use rocky_ir::RockyType;
    let result = compile_2674(
        &[
            (
                "Eph",
                "SELECT CAST(1.5 AS DOUBLE) AS status",
                "[strategy]\ntype = \"ephemeral\"\n",
                "Eph",
            ),
            (
                "rd_sum",
                "SELECT SUM(x.status) AS s FROM (SELECT status FROM Eph) x",
                "",
                "rd_sum",
            ),
            (
                "rd_cte",
                "WITH c AS (SELECT status FROM Eph) SELECT SUM(status) AS s FROM c",
                "",
                "rd_cte",
            ),
            ("rd_top", "SELECT status FROM Eph", "", "rd_top"),
        ],
        &[("Eph", &[("status", RockyType::String, false)])],
    );
    let operands = rocky_compiler::operand_check::check_operand_types(
        &result.project.models,
        &result.semantic_graph,
        &result.type_check.typed_models,
        &result.type_check.shadowed_sources,
        Some(rocky_compiler::operand_check::OperandDialect::DuckDb),
    );
    let e042: Vec<_> = result
        .diagnostics
        .iter()
        .chain(&operands)
        .filter(|d| &*d.code == "E042")
        .collect();
    assert!(e042.is_empty(), "{e042:?}");

    assert_eq!(
        columns_2674(&result, "rd_top"),
        vec![("status".to_string(), RockyType::Float64)]
    );
}

/// #2674: one model reads the ephemeral model `orders` both as `Orders` (top
/// level) and as `orders` (nested). The inliner matches the exact name, so
/// on DuckDB the nested `orders` is the ephemeral model (`m DOUBLE`) and the
/// top-level `Orders` is the source table (`status VARCHAR`). (A derived
/// table's columns are not inferred yet, so the nested read is a CTE body.) Both fold to
/// one binding key; the model binding wins over the top-level miss.
#[test]
fn a_nested_exact_read_of_an_ephemeral_model_keeps_its_binding() {
    use rocky_ir::RockyType;
    let result = compile_2674(
        &[
            (
                "orders",
                "SELECT CAST(1.5 AS DOUBLE) AS status",
                "[strategy]\ntype = \"ephemeral\"\n",
                "orders_t",
            ),
            (
                "r3",
                "WITH c AS (SELECT status FROM orders) SELECT c.status AS m, o.status FROM c CROSS JOIN Orders o",
                "",
                "r3",
            ),
        ],
        &[("orders", &[("status", RockyType::String, false)])],
    );
    let columns = columns_2674(&result, "r3");
    assert_eq!(
        columns[0],
        ("m".to_string(), RockyType::Float64),
        "{columns:?}"
    );
    // A claim about `o.status` must be the source's VARCHAR.
    assert!(
        matches!(columns[1].1, RockyType::String | RockyType::Unknown),
        "{columns:?}"
    );
}

/// #2674: the D012 note goes only on an `E012` whose column is `Unknown`. A
/// typed nullable column in the same model gets the plain message.
#[test]
fn the_d012_note_is_only_on_an_unknown_column() {
    use rocky_ir::RockyType;
    let result = compile_2674_with_contracts(
        &[
            (
                "customers",
                "SELECT CAST('x' AS VARCHAR) AS id",
                "",
                "customers_v2",
            ),
            (
                "dim_customers",
                "SELECT CAST(1.5 AS DOUBLE) AS id",
                "",
                "customers",
            ),
            (
                "late",
                "SELECT c.id, b.v FROM customers c CROSS JOIN b",
                "",
                "late",
            ),
            ("b", "SELECT v FROM raw.bsrc", "", "b"),
        ],
        &[
            ("customers", &[("id", RockyType::Int64, false)]),
            ("raw.bsrc", &[("v", RockyType::String, true)]),
        ],
        &[(
            "late",
            "[[columns]]\nname = \"id\"\nnullable = false\n\
             [[columns]]\nname = \"v\"\ntype = \"String\"\nnullable = false\n",
        )],
    );
    let e012 = |column: &str| {
        result
            .diagnostics
            .iter()
            .find(|d| {
                &*d.code == "E012"
                    && d.model == "late"
                    && d.message.contains(&format!("'{column}'"))
            })
            .unwrap_or_else(|| panic!("E012 on {column}: {:?}", result.diagnostics))
    };
    assert!(e012("id").message.contains("see D012"), "{:?}", e012("id"));
    assert!(!e012("v").message.contains("see D012"), "{:?}", e012("v"));
}

/// DuckDB's top-n `max(x, n)` / `min(x, n)` returns a list, not a value of
/// `x`'s type, so the model's column is `Unknown`: a contract type on it is
/// reported not checked rather than checked against the wrong type. A plain
/// `max(x)` keeps `x`'s type.
#[test]
fn a_top_n_min_max_model_column_is_unknown() {
    use rocky_compiler::types::TypedColumn;
    use rocky_ir::RockyType;

    let dir = temp_model_project(
        "SELECT max(qty, 2) AS m, min(qty, 3) AS n, max(qty) AS k FROM raw.orders",
    );
    let config = CompilerConfig {
        models_dir: dir.path().join("models"),
        source_schemas: std::collections::HashMap::from([(
            "raw.orders".to_string(),
            vec![TypedColumn {
                name: "qty".to_string(),
                data_type: RockyType::Int32,
                nullable: true,
            }],
        )]),
        ..Default::default()
    };
    let result = rocky_compiler::compile::compile(&config).expect("compile");
    let typed = &result.type_check.typed_models["m"];
    let type_of = |name: &str| {
        typed
            .iter()
            .find(|c| c.name == name)
            .map(|c| c.data_type.clone())
            .unwrap_or_else(|| panic!("no column {name}: {typed:?}"))
    };
    assert_eq!(type_of("m"), RockyType::Unknown);
    assert_eq!(type_of("n"), RockyType::Unknown);
    assert_eq!(type_of("k"), RockyType::Int32);

    // A contract type on the list column is reported not checked (I003),
    // not checked against `qty`'s type.
    std::fs::write(
        dir.path().join("models").join("m.contract.toml"),
        "[[columns]]\nname = \"m\"\ntype = \"Int32\"\n",
    )
    .unwrap();
    let result = rocky_compiler::compile::compile(&config).expect("compile");
    let i003: Vec<_> = result
        .diagnostics
        .iter()
        .filter(|d| &*d.code == "I003")
        .collect();
    assert_eq!(i003.len(), 1, "{:?}", result.diagnostics);
    assert!(!result.has_errors, "{:?}", result.diagnostics);
}

// ---- #2769: a nullable unique_key (W075) ----

const MERGE_ID: &str = "type = \"merge\"\nunique_key = [\"id\"]";
const INCREMENTAL_ID: &str =
    "type = \"incremental\"\ntimestamp_column = \"updated_at\"\nunique_key = [\"id\"]";

/// What the compiler knows about the source `src` in [`compile_keyed`].
#[derive(Clone, Copy)]
enum Source {
    /// Every column typed.
    Typed,
    /// No schema at all.
    Missing,
}

/// Compile model `leaf` over a source `src` with a nullable `id`, a NOT NULL
/// `pk` and a NOT NULL `updated_at`.
fn compile_keyed(
    strategy: &str,
    sql: &str,
    source: Source,
) -> rocky_compiler::compile::CompileResult {
    use rocky_compiler::types::TypedColumn;
    use rocky_ir::RockyType;

    let dir = tempfile::tempdir().unwrap();
    // `src` is an external source here, not a model, so its schema is given.
    let models = dir.path().join("models");
    std::fs::create_dir_all(&models).unwrap();
    std::fs::write(models.join("leaf.sql"), sql).unwrap();
    std::fs::write(
        models.join("leaf.toml"),
        format!(
            "name = \"leaf\"\n\n[strategy]\n{strategy}\n\n[target]\ncatalog = \"warehouse\"\n\
             schema = \"s\"\ntable = \"leaf\"\n"
        ),
    )
    .unwrap();
    let column = |name: &str, data_type: RockyType, nullable: bool| TypedColumn {
        name: name.to_string(),
        data_type,
        nullable,
    };
    let id_type = match source {
        Source::Typed => Some(RockyType::Int64),
        Source::Missing => None,
    };
    let source_schemas = if let Some(id_type) = id_type {
        HashMap::from([(
            "src".to_string(),
            vec![
                column("id", id_type, true),
                column("pk", RockyType::Int64, false),
                column("updated_at", RockyType::Date, false),
            ],
        )])
    } else {
        HashMap::new()
    };
    compile(&CompilerConfig {
        models_dir: models,
        source_schemas,
        ..Default::default()
    })
    .unwrap()
}

fn w075_count(result: &rocky_compiler::compile::CompileResult) -> usize {
    result
        .diagnostics
        .iter()
        .filter(|d| &*d.code == "W075" && d.model == "leaf")
        .count()
}

/// `MERGE ... ON t.k = s.k` never matches NULL, so a nullable key duplicates
/// its NULL rows on every run. A warning, not an error.
#[test]
fn a_nullable_unique_key_warns_w075() {
    for strategy in [MERGE_ID, INCREMENTAL_ID] {
        let result = compile_keyed(strategy, "SELECT id, updated_at FROM src", Source::Typed);
        assert_eq!(w075_count(&result), 1, "{:?}", result.diagnostics);
        assert!(!result.has_errors, "{:?}", result.diagnostics);
    }
    // Only the nullable part of a composite key is named.
    let result = compile_keyed(
        "type = \"merge\"\nunique_key = [\"pk\", \"id\"]",
        "SELECT pk, id FROM src",
        Source::Typed,
    );
    assert_eq!(w075_count(&result), 1, "{:?}", result.diagnostics);
    // A filter that is not about the key, or does not require it, does not count.
    for sql in [
        "SELECT id FROM src WHERE pk > 0",
        "SELECT id FROM src WHERE id IS NOT NULL OR pk > 0",
        "SELECT id FROM src WHERE id IS NULL",
    ] {
        let result = compile_keyed(MERGE_ID, sql, Source::Typed);
        assert_eq!(w075_count(&result), 1, "{sql}: {:?}", result.diagnostics);
    }
}

/// Every remedy the W075 suggestion names clears it.
#[test]
fn the_w075_remedies_clear_it() {
    let cases = [
        (MERGE_ID, "SELECT id FROM src WHERE id IS NOT NULL"),
        (
            MERGE_ID,
            "SELECT id FROM src WHERE pk > 0 AND id IS NOT NULL",
        ),
        (MERGE_ID, "SELECT id FROM src WHERE id > 0"),
        (MERGE_ID, "SELECT COALESCE(id, pk) AS id FROM src"),
        // A NOT NULL source column.
        (
            "type = \"merge\"\nunique_key = [\"pk\"]",
            "SELECT pk FROM src",
        ),
        (
            INCREMENTAL_ID,
            "SELECT id, updated_at FROM src WHERE @incremental_filter AND id IS NOT NULL",
        ),
    ];
    for (strategy, sql) in cases {
        let result = compile_keyed(strategy, sql, Source::Typed);
        assert_eq!(w075_count(&result), 0, "{sql}: {:?}", result.diagnostics);
    }
}

/// A cast over an unknown input has a concrete type and a nullable bit that is
/// only a guess. The type check lets it through, so the proof check alone keeps
/// W075 quiet.
#[test]
fn w075_ignores_a_guessed_nullable_bit_on_a_typed_key() {
    let result = compile_keyed(
        MERGE_ID,
        "SELECT CAST(id AS DATE) AS id FROM raw.src",
        Source::Missing,
    );
    let key = result.type_check.typed_models["leaf"]
        .iter()
        .find(|c| c.name == "id")
        .expect("leaf.id");
    assert_eq!(key.data_type, rocky_ir::RockyType::Date);
    assert!(key.nullable);
    assert_eq!(w075_count(&result), 0, "{:?}", result.diagnostics);
}

/// An unknown source gives an unknown type, which never warns. Nor does a
/// strategy that does not merge.
#[test]
fn w075_stays_quiet_without_a_proven_nullable_key() {
    let result = compile_keyed(MERGE_ID, "SELECT id FROM src", Source::Missing);
    assert_eq!(w075_count(&result), 0, "{:?}", result.diagnostics);
    for strategy in [
        "type = \"full_refresh\"",
        "type = \"incremental\"\ntimestamp_column = \"updated_at\"",
    ] {
        let result = compile_keyed(strategy, "SELECT id, updated_at FROM src", Source::Typed);
        assert_eq!(w075_count(&result), 0, "{:?}", result.diagnostics);
    }
}

/// A key built by a function Rocky does not type is nullable only by default,
/// even over typed, NOT NULL inputs. Hashed keys are common, and a warning
/// here would refuse a correct model under `--deny-warnings`.
#[test]
fn w075_ignores_a_key_of_unknown_type() {
    for sql in [
        "SELECT MD5(CAST(pk AS VARCHAR)) AS id FROM src",
        "SELECT CONCAT(pk, '-', pk) AS id FROM src",
    ] {
        let result = compile_keyed(MERGE_ID, sql, Source::Typed);
        let key = result.type_check.typed_models["leaf"]
            .iter()
            .find(|c| c.name == "id")
            .expect("leaf.id");
        assert_eq!(key.data_type, rocky_ir::RockyType::Unknown, "{sql}");
        assert!(key.nullable, "{sql}");
        assert_eq!(w075_count(&result), 0, "{sql}: {:?}", result.diagnostics);
    }
}

/// #3059: `SELECT *` over the source table `orders`, by a model that only
/// declares `depends_on = ["orders"]`, warns `W002` when the source has no
/// schema. The check took model `orders`' columns and said `I001`.
#[test]
fn a_star_over_a_shadowed_source_with_no_schema_warns_w002() {
    let dir = tempfile::tempdir().unwrap();
    let models = dir.path().join("models");
    std::fs::create_dir_all(&models).unwrap();
    let write = |name: &str, table: &str, sql: &str, deps: &str| {
        std::fs::write(models.join(format!("{name}.sql")), sql).unwrap();
        std::fs::write(
            models.join(format!("{name}.toml")),
            format!(
                "name = \"{name}\"\n{deps}\n[target]\ncatalog = \"cat\"\n\
                 schema = \"sch\"\ntable = \"{table}\"\n"
            ),
        )
        .unwrap();
    };
    write("orders", "orders_v2", "SELECT 1 AS id", "");
    write(
        "star",
        "star",
        "SELECT * FROM orders",
        "depends_on = [\"orders\"]",
    );
    let result = compile(&CompilerConfig {
        models_dir: models,
        ..Default::default()
    })
    .expect("compile");
    let codes: Vec<&str> = result
        .diagnostics
        .iter()
        .filter(|d| &*d.model == "star")
        .map(|d| &*d.code)
        .collect();
    assert!(codes.contains(&"W002"), "{codes:?}");
    assert!(!codes.contains(&"I001"), "{codes:?}");
}
