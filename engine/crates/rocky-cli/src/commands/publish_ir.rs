//! `rocky publish-ir` — compile a producer project and write a snapshot of
//! its typed [`rocky_ir::ProjectIr`] for consumers to vendor.
//!
//! This is the producer half of the cross-team-contracts flow. A producer
//! runs `rocky publish-ir` to emit a JSON snapshot of its compiled project;
//! consumers vendor that file and reference it via an `[imports.<name>]`
//! block in their own `rocky.toml`. The consumer's `rocky compile` then
//! diffs the snapshot to catch columns the producer dropped that the
//! consumer still reads (diagnostic E030).
//!
//! The snapshot is the serialized `ProjectIr` — Rocky's existing typed wire
//! format. We deliberately reuse [`project_ir_from_compile`] (the same
//! lowering `rocky ci-diff` uses) rather than inventing a new artifact shape.
//!
//! ## Why `--with-seed` matters
//!
//! Snapshots are only useful if they carry `typed_columns`. Those are
//! resolved by the type checker from the project's source schemas. For a
//! self-contained DuckDB producer, those schemas come from `data/seed.sql`
//! via `--with-seed`. Without it, leaf models resolve to `Unknown` columns,
//! the snapshot's `typed_columns` are empty, and the consumer-side diff can
//! never detect a dropped column. The flag is therefore opt-in but
//! load-bearing for the contract to mean anything.

use std::collections::HashMap;
use std::path::Path;

use anyhow::{Context, Result};

use rocky_compiler::compile::{self, CompilerConfig};
use rocky_compiler::model_targets::ModelTargets;
use rocky_ir::ProjectIr;

use rocky_core::imports::{ExportedModelGovernance, SnapshotGovernance, WithheldModel};
use rocky_core::model_governance::ModelAccess;

use super::ci_diff::project_ir_from_compile;
use super::compile::load_source_schemas_from_seed;
use super::intent_check::{SurrogateKeys, add_surrogate_keys};
use super::plan::{dialect_for_adapter, preview_dialect};

/// Names of models in `ir` whose `typed_columns` are empty.
///
/// A published snapshot is only enforceable if its models carry resolved
/// column types: the consumer-side contract diff in
/// [`crate::commands::imports_check`] matches a producer's dropped/narrowed
/// columns against what a consumer reads, and a model with no `typed_columns`
/// contributes nothing to that diff. A snapshot that is *entirely* degenerate
/// looks enforced to a consumer but can never fire E030/E031/E032 — the
/// "silent no-op" footgun this guard exists to surface.
///
/// Gated on IR shape (empty `typed_columns`), not on whether `--with-seed`
/// was passed: an intermediate-only project can resolve types without a seed,
/// and an *incomplete* seed leaves some leaves degenerate even when the flag
/// is set. The shape is the thing that actually matters.
fn degenerate_models(ir: &ProjectIr) -> Vec<String> {
    ir.models
        .iter()
        .filter(|m| m.typed_columns.is_empty())
        .map(|m| m.target.full_name())
        .collect()
}

/// Keep only the models a consumer may read, and describe the rest.
///
/// A model is exported when its access is `public`. A project in which no
/// model declares `access` at all predates access levels: every model is
/// exported, as before, with a notice on stderr. Once any model declares
/// `access`, only `public` models are exported; the others are listed as
/// withheld so a consumer that reads one gets E047 rather than a silent miss.
fn governed_export(
    result: &rocky_compiler::compile::CompileResult,
    mut ir: ProjectIr,
) -> Result<(ProjectIr, SnapshotGovernance)> {
    let models = &result.project.models;
    let legacy = models.iter().all(|m| m.config.governance.access.is_none());
    let mut governance = SnapshotGovernance::default();
    let mut exported = std::collections::HashSet::new();
    for m in models {
        let gov = &m.config.governance;
        let t = &m.config.target;
        let target = format!("{}.{}.{}", t.catalog, t.schema, t.table);
        let access = gov.effective_access();
        if legacy || access == ModelAccess::Public {
            exported.insert(m.config.name.clone());
            governance.models.insert(
                target,
                ExportedModelGovernance {
                    name: m.config.name.clone(),
                    access: gov.access,
                    access_group: gov.access_group.clone(),
                    owner: gov.owner.clone(),
                    version: gov.version.clone(),
                },
            );
        } else {
            governance.withheld.insert(
                target,
                WithheldModel {
                    name: m.config.name.clone(),
                    access,
                },
            );
        }
    }
    if legacy {
        if !models.is_empty() {
            eprintln!(
                "notice: no model declares `access`, so all {} model(s) are published. Set \
                 `access = \"public\"` on the models other projects may read; once any model \
                 declares `access`, only public models are published.",
                models.len()
            );
        }
        return Ok((ir, governance));
    }
    if exported.is_empty() {
        anyhow::bail!(
            "refusing to publish an IR snapshot with no models: models declare `access`, but \
             none is `access = \"public\"`, and only public models are published"
        );
    }
    ir.models.retain(|m| exported.contains(m.name.as_ref()));
    Ok((ir, governance))
}

/// Add each model's `[[surrogate_key]]` columns to its exported SQL, as
/// `rocky run` does (#3260). Without them a change to the inputs of a key left
/// the snapshot's recipe hash, and so a consumer's `pin`, unchanged.
///
/// A model is rendered for the warehouse its pipeline targets. A model that
/// several warehouses load is rendered for the first, by pipeline name.
fn add_exported_surrogate_keys(
    ir: &mut ProjectIr,
    keys: &SurrogateKeys,
    config: Option<&rocky_core::config::RockyConfig>,
    config_path: &Path,
) -> Result<()> {
    if keys.is_empty() {
        return Ok(());
    }
    let targets = config.map(|c| ModelTargets::resolve(c, config_path));
    for model in &mut ir.models {
        if !keys.contains_key(model.name.as_ref()) {
            continue;
        }
        let dialect = match targets
            .as_ref()
            .and_then(|t| t.for_model(&model.name).first().copied())
        {
            Some(adapter) => dialect_for_adapter(adapter),
            None => preview_dialect(Some(config_path))?,
        };
        add_surrogate_keys(model, keys, dialect.as_ref()).map_err(|e| {
            anyhow::anyhow!("cannot publish IR: surrogate key of '{}': {e}", model.name)
        })?;
    }
    Ok(())
}

/// Execute `rocky publish-ir`.
///
/// Compiles the producer project at `models_dir` (optionally seeding source
/// schemas from `data/seed.sql` when `with_seed` is set), lowers the result
/// into a [`rocky_ir::ProjectIr`], and writes it as JSON to `out_path`.
///
/// # Errors
///
/// Returns an error if `rocky.toml` exists but cannot be read, compilation
/// fails, the seed loader fails, or the snapshot cannot be written.
pub fn run_publish_ir(
    config_path: &Path,
    models_dir: &Path,
    contracts_dir: Option<&Path>,
    out_path: &Path,
    with_seed: bool,
) -> Result<()> {
    let project_config = rocky_core::config::load_optional_project_config(Some(config_path))
        .with_context(|| format!("failed to load config from {}", config_path.display()))?;
    let source_schemas = if with_seed {
        load_source_schemas_from_seed(models_dir, project_config.as_ref())?
    } else {
        HashMap::new()
    };

    // Each model's warehouse, as `rocky compile` and `rocky run` resolve it.
    // A `CAST` whose width differs between warehouses is then typed as the
    // run types it, so the snapshot's typed columns, and its recipe hash,
    // match the run's (#2342). As in `rocky compile`, only a missing
    // `rocky.toml` is tolerated.
    let config = CompilerConfig {
        target_dialects: super::compile::target_dialects(project_config.as_ref(), config_path),
        strict_contracts: false,
        models_dir: models_dir.to_path_buf(),
        contracts_dir: contracts_dir.map(Path::to_path_buf),
        required_explicit_contract_model: None,
        source_schemas,
        mask: std::collections::BTreeMap::new(),
        allow_unmasked: Vec::new(),
        project_freshness: Default::default(),
        run_vars: rocky_core::run_vars::RunVars::new(),
        source_provenance: Default::default(),
        preserve_authored_sql: false,
        external_dependencies: Default::default(),
        project: None,
    };

    let result = compile::compile(&config)?;
    if rocky_compiler::consumers::has_model_errors(&result) {
        anyhow::bail!(
            "cannot publish IR: producer project failed to compile ({} diagnostic(s))",
            result.diagnostics.len()
        );
    }

    // Errors bail above, so anything left is a warning, a lint or an info
    // code. `rocky compile` renders these; this command used to drop them
    // and print only its success line, so a project could publish a snapshot
    // with three `I003` reports and be told nothing (#1617). stderr, so the
    // command's own output stays parseable.
    if !result.diagnostics.is_empty() {
        let source_map = std::collections::HashMap::new();
        eprint!(
            "{}",
            rocky_compiler::diagnostic::render_diagnostics(&result.diagnostics, &source_map)
        );
    }

    let (mut project_ir, governance) = governed_export(&result, project_ir_from_compile(&result))?;
    let surrogate_keys: SurrogateKeys = result.surrogate_keys.clone().into_iter().collect();
    add_exported_surrogate_keys(
        &mut project_ir,
        &surrogate_keys,
        project_config.as_ref(),
        config_path,
    )?;

    // Guard the silent-no-op footgun. A snapshot whose models carry no
    // `typed_columns` looks enforced to a consumer but can never detect a
    // dropped/narrowed column. If *every* model is degenerate the snapshot is
    // worthless and almost certainly a mistake (typically a missing
    // `--with-seed` on a self-contained DuckDB producer), so we refuse to
    // write it. If only some models are degenerate we publish but warn loudly,
    // naming the unenforceable targets.
    let degenerate = degenerate_models(&project_ir);
    if !project_ir.models.is_empty() && degenerate.len() == project_ir.models.len() {
        anyhow::bail!(
            "refusing to publish a degenerate IR snapshot: all {} model(s) have empty \
             typed_columns, so a consumer importing this snapshot can never detect a dropped \
             or narrowed column (the contract would look enforced but check nothing). For a \
             self-contained DuckDB producer, pass --with-seed so leaf models resolve concrete \
             column types.",
            project_ir.models.len(),
        );
    }
    if !degenerate.is_empty() {
        eprintln!(
            "warning: {} of {} model(s) have empty typed_columns and will not be enforceable \
             by a consumer's import contract: {}. Pass --with-seed (or supply source schemas) \
             so these models resolve concrete column types.",
            degenerate.len(),
            project_ir.models.len(),
            degenerate.join(", "),
        );
    }

    let recipe_hash = project_ir.recipe_hash().to_hex().to_string();

    if let Some(parent) = out_path.parent()
        && !parent.as_os_str().is_empty()
    {
        std::fs::create_dir_all(parent)
            .with_context(|| format!("failed to create output directory {}", parent.display()))?;
    }

    // Write through the versioned envelope ({snapshot_version, ir}) so a
    // future format bump is detectable by older consumers (which fail closed).
    rocky_core::imports::write_snapshot_with_governance(&project_ir, Some(&governance), out_path)
        .with_context(|| format!("failed to write snapshot to {}", out_path.display()))?;

    let withheld = if governance.withheld.is_empty() {
        String::new()
    } else {
        format!(
            ", {} non-public model(s) withheld",
            governance.withheld.len()
        )
    };
    println!(
        "published IR snapshot: {} model(s) -> {} (recipe_hash {}{withheld})",
        project_ir.models.len(),
        out_path.display(),
        recipe_hash,
    );

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use rocky_ir::{
        GovernanceConfig, MaterializationStrategy, ModelIr, RockyType, TargetRef, TypedColumn,
    };

    fn model(catalog: &str, table: &str, columns: &[&str]) -> ModelIr {
        let mut m = ModelIr::transformation(
            TargetRef {
                catalog: catalog.to_string(),
                schema: "core".to_string(),
                table: table.to_string(),
            },
            MaterializationStrategy::FullRefresh,
            Vec::new(),
            format!("SELECT * FROM raw.{table}"),
            GovernanceConfig {
                permissions_file: None,
                auto_create_catalogs: false,
                auto_create_schemas: false,
            },
            None,
            None,
        );
        m.typed_columns = columns
            .iter()
            .map(|c| TypedColumn {
                name: (*c).to_string(),
                data_type: RockyType::Int64,
                nullable: false,
            })
            .collect();
        m
    }

    fn project(models: Vec<ModelIr>) -> ProjectIr {
        ProjectIr {
            models,
            dag: Vec::new(),
            lineage_edges: Vec::new(),
        }
    }

    #[test]
    fn degenerate_models_flags_only_empty_column_models() {
        let ir = project(vec![
            model("shop", "orders", &["id", "amount"]),
            model("shop", "customers", &[]), // degenerate
            model("shop", "items", &["id"]),
        ]);
        let degenerate = degenerate_models(&ir);
        assert_eq!(degenerate, vec!["shop.core.customers".to_string()]);
    }

    #[test]
    fn degenerate_models_empty_when_all_typed() {
        let ir = project(vec![
            model("shop", "orders", &["id"]),
            model("shop", "items", &["sku"]),
        ]);
        assert!(degenerate_models(&ir).is_empty());
    }

    #[test]
    fn degenerate_models_flags_every_model_when_all_empty() {
        // The dangerous "looks enforced but checks nothing" snapshot — the
        // case run_publish_ir hard-errors on.
        let ir = project(vec![
            model("shop", "orders", &[]),
            model("shop", "items", &[]),
        ]);
        let degenerate = degenerate_models(&ir);
        assert_eq!(degenerate.len(), 2);
        assert_eq!(degenerate.len(), ir.models.len());
    }

    /// Publish a one-model project whose sidecar declares a surrogate key over
    /// `columns`, and load the snapshot back.
    fn publish_keyed(columns: &str, adapter: Option<&str>) -> ProjectIr {
        let dir = tempfile::tempdir().unwrap();
        let models = dir.path().join("models");
        std::fs::create_dir(&models).unwrap();
        std::fs::write(models.join("orders.sql"), "SELECT a, b FROM raw.orders").unwrap();
        std::fs::write(
            models.join("orders.toml"),
            format!(
                "[target]\ncatalog = \"c\"\nschema = \"s\"\n\n\
                 [[surrogate_key]]\nname = \"row_key\"\ncolumns = {columns}\n"
            ),
        )
        .unwrap();
        let config = dir.path().join("rocky.toml");
        if let Some(adapter) = adapter {
            std::fs::write(
                &config,
                format!(
                    "[adapter]\ntype = \"{adapter}\"\n\n\
                     [pipeline.t]\ntype = \"transformation\"\nmodels = \"models/**\"\n\
                     [pipeline.t.target]\n"
                ),
            )
            .unwrap();
        }
        let out = dir.path().join("ir.json");
        run_publish_ir(&config, &models, None, &out, false).unwrap();
        rocky_core::imports::load_snapshot(dir.path(), "ir.json").unwrap()
    }

    #[test]
    fn surrogate_key_inputs_change_the_published_recipe_hash() {
        let one = publish_keyed("[\"a\"]", None);
        let two = publish_keyed("[\"a\", \"b\"]", None);
        let again = publish_keyed("[\"a\"]", None);

        assert_ne!(one.recipe_hash(), two.recipe_hash());
        assert_eq!(one.recipe_hash(), again.recipe_hash());
        assert!(
            one.models[0].sql.contains("AS \"row_key\""),
            "{}",
            one.models[0].sql
        );
    }

    /// The exported SQL is what `rocky run` builds on the model's warehouse.
    #[test]
    fn published_surrogate_key_uses_the_model_warehouse_dialect() {
        for adapter in ["duckdb", "bigquery"] {
            let ir = publish_keyed("[\"a\", \"b\"]", Some(adapter));
            let mut expected = model("c", "orders", &[]);
            expected.name = "orders".into();
            expected.sql = "SELECT a, b FROM raw.orders".to_string();
            rocky_core::models::apply_surrogate_keys(
                &mut expected,
                &[rocky_core::models::SurrogateKeySpec {
                    name: "row_key".to_string(),
                    columns: vec!["a".to_string(), "b".to_string()],
                }],
                super::super::plan::dialect_for_adapter_type(adapter).as_ref(),
            )
            .unwrap();
            assert_eq!(ir.models[0].sql, expected.sql, "{adapter}");
        }
    }
}
