use std::path::Path;

use anyhow::Result;
use rocky_core::secret_registry::render_placeholders;

use crate::output::*;

/// Side-effect-free core of `rocky list pipelines`: load the config and
/// assemble the typed [`ListPipelinesOutput`] without printing.
// Reusable typed-output core for the in-process MCP server (`rocky-mcp`),
// alongside `list_pipelines`' JSON branch.
pub fn list_pipelines_output(config_path: &Path) -> Result<ListPipelinesOutput> {
    let cfg = rocky_core::config::load_rocky_config(config_path)?;
    Ok(ListPipelinesOutput::new(build_pipeline_entries(&cfg)))
}

/// Build the pipeline-entry rows from a loaded config. Shared between the
/// typed-output core and the text-rendering path.
fn build_pipeline_entries(cfg: &rocky_core::config::RockyConfig) -> Vec<ListPipelineEntry> {
    cfg.pipelines
        .iter()
        .map(|(name, pc)| {
            let source_adapter = match pc {
                rocky_core::config::PipelineConfig::Replication(r) => {
                    Some(r.source.adapter.clone())
                }
                _ => None,
            };
            ListPipelineEntry {
                name: name.clone(),
                pipeline_type: pc.pipeline_type_str().to_string(),
                target_adapter: pc.target_adapter().to_string(),
                source_adapter,
                depends_on: pc.depends_on().to_vec(),
                concurrency: pc.execution().concurrency.to_string(),
            }
        })
        .collect()
}

/// Execute `rocky list pipelines`.
pub fn list_pipelines(config_path: &Path, json: bool) -> Result<()> {
    let cfg = rocky_core::config::load_rocky_config(config_path)?;

    let entries = build_pipeline_entries(&cfg);

    if json {
        print_json(&ListPipelinesOutput::new(entries))?;
    } else {
        if entries.is_empty() {
            println!("No pipelines defined.");
        } else {
            println!(
                "{:<25} {:<16} {:<20} {:<20} DEPENDS ON",
                "NAME", "TYPE", "TARGET", "SOURCE"
            );
            for e in &entries {
                println!(
                    "{:<25} {:<16} {:<20} {:<20} {}",
                    e.name,
                    e.pipeline_type,
                    e.target_adapter,
                    e.source_adapter.as_deref().unwrap_or("-"),
                    if e.depends_on.is_empty() {
                        "-".to_string()
                    } else {
                        e.depends_on.join(", ")
                    },
                );
            }
        }
    }
    Ok(())
}

/// Side-effect-free core of `rocky list adapters`: load the config and
/// assemble the typed [`ListAdaptersOutput`] without printing.
// Reusable typed-output core for the in-process MCP server (`rocky-mcp`).
pub fn list_adapters_output(config_path: &Path) -> Result<ListAdaptersOutput> {
    let cfg = rocky_core::config::load_rocky_config(config_path)?;
    Ok(ListAdaptersOutput::new(build_adapter_entries(&cfg)))
}

/// Build the adapter-entry rows from a loaded config.
fn build_adapter_entries(cfg: &rocky_core::config::RockyConfig) -> Vec<ListAdapterEntry> {
    cfg.adapters
        .iter()
        .map(|(name, ac)| ListAdapterEntry {
            name: name.clone(),
            adapter_type: ac.adapter_type.clone(),
            // A resolved `${VAR}` value prints as `${NAME}` (#1919).
            host: ac.host.as_ref().map(|h| h.rendered().to_owned()),
        })
        .collect()
}

/// Execute `rocky list adapters`.
pub fn list_adapters(config_path: &Path, json: bool) -> Result<()> {
    let cfg = rocky_core::config::load_rocky_config(config_path)?;

    let entries = build_adapter_entries(&cfg);

    if json {
        print_json(&ListAdaptersOutput::new(entries))?;
    } else {
        if entries.is_empty() {
            println!("No adapters defined.");
        } else {
            println!("{:<25} {:<16} HOST", "NAME", "TYPE");
            for e in &entries {
                println!(
                    "{:<25} {:<16} {}",
                    e.name,
                    e.adapter_type,
                    e.host.as_deref().unwrap_or("-"),
                );
            }
        }
    }
    Ok(())
}

/// Side-effect-free core of `rocky list models`: load the models directory
/// and assemble the typed [`ListModelsOutput`] without printing.
// Reusable typed-output core for the in-process MCP server (`rocky-mcp`).
pub fn list_models_output(models_dir: &Path) -> Result<ListModelsOutput> {
    Ok(ListModelsOutput::new(build_model_entries(models_dir)?))
}

/// Build the model-entry rows by loading the models directory (with the
/// one-level subdirectory scan).
fn build_model_entries(models_dir: &Path) -> Result<Vec<ListModelEntry>> {
    build_model_entries_in(&load_all_models(models_dir)?)
}

/// Build the model-entry rows from already-loaded models.
fn build_model_entries_in(models: &[rocky_core::models::Model]) -> Result<Vec<ListModelEntry>> {
    let entries: Vec<ListModelEntry> = models
        .iter()
        .map(|m| {
            // The target prints resolved, as `rocky run`'s `asset_key` does
            // (#1919): target coordinates are not rendered as `${NAME}`.
            let target = format!(
                "{}.{}.{}",
                m.config.target.catalog, m.config.target.schema, m.config.target.table
            );
            let strategy = rocky_core::selector::strategy_kind(&m.config.strategy).to_string();
            ListModelEntry {
                name: m.config.name.clone(),
                target,
                strategy,
                // Model names print resolved, as `rocky run` prints them:
                // consumers match `depends_on` against other models' names.
                depends_on: m.config.depends_on.clone(),
                has_contract: m.contract_path.is_some(),
            }
        })
        .collect();
    Ok(entries)
}

/// Execute `rocky list models`.
///
/// Loads models from the given directory and all immediate subdirectories
/// (handles the common `models/{layer}/*.sql` layout). Each subdirectory
/// is scanned independently so per-directory `_defaults.toml` files work.
pub fn list_models(models_dir: &Path, json: bool) -> Result<()> {
    let entries = build_model_entries(models_dir)?;
    render_model_entries(models_dir, entries, json)
}

/// Execute `rocky list models --select ... --exclude ...`: list only the
/// models the selection resolves to (dbt `ls --select`). With no selection
/// flags this is exactly [`list_models`].
pub fn list_models_selected(
    models_dir: &Path,
    json: bool,
    selection: &crate::selection::SelectionArgs,
    ctx: &crate::selection::StateContext<'_>,
) -> Result<()> {
    if !selection.is_active() {
        return list_models(models_dir, json);
    }
    let models = load_all_models(models_dir)?;
    let project = crate::selection::project_from_models(
        models.clone(),
        &selection.run_vars,
        &super::compile::checked_target_dialects_at(ctx.config_path)?,
    )?;
    let selected = crate::selection::resolve(selection, &project, models_dir, ctx)?;
    let models: Vec<_> = models
        .into_iter()
        .filter(|m| selected.contains(&m.config.name))
        .collect();
    render_model_entries(models_dir, build_model_entries_in(&models)?, json)
}

fn render_model_entries(models_dir: &Path, entries: Vec<ListModelEntry>, json: bool) -> Result<()> {
    if json {
        print_json(&ListModelsOutput::new(entries))?;
    } else {
        if entries.is_empty() {
            println!("No models found in {}", models_dir.display());
        } else {
            println!(
                "{:<30} {:<40} {:<16} {:<12} DEPENDS ON",
                "NAME", "TARGET", "STRATEGY", "CONTRACT"
            );
            for e in &entries {
                println!(
                    "{:<30} {:<40} {:<16} {:<12} {}",
                    e.name,
                    e.target,
                    e.strategy,
                    if e.has_contract { "yes" } else { "-" },
                    if e.depends_on.is_empty() {
                        "-".to_string()
                    } else {
                        e.depends_on.join(", ")
                    },
                );
            }
        }
    }
    Ok(())
}

/// Side-effect-free core of `rocky list sources`: load the config and
/// assemble the typed [`ListSourcesOutput`] without printing.
// Reusable typed-output core for the in-process MCP server (`rocky-mcp`).
pub fn list_sources_output(config_path: &Path) -> Result<ListSourcesOutput> {
    let cfg = rocky_core::config::load_rocky_config(config_path)?;
    Ok(ListSourcesOutput::new(build_source_entries(&cfg)))
}

/// Build the source-entry rows from a loaded config (replication pipelines only).
fn build_source_entries(cfg: &rocky_core::config::RockyConfig) -> Vec<ListSourceEntry> {
    cfg.pipelines
        .iter()
        .filter_map(|(name, pc)| {
            let repl = pc.as_replication()?;
            let pattern = &repl.source.schema_pattern;

            Some(ListSourceEntry {
                pipeline: name.clone(),
                adapter: repl.source.adapter.clone(),
                // Resolved `${VAR}` values print as `${NAME}` (#1919).
                catalog: repl.source.catalog.as_deref().map(render_placeholders),
                schema_prefix: Some(render_placeholders(&pattern.prefix)),
                discovery_adapter: repl.source.discovery.as_ref().map(|d| d.adapter.clone()),
                components: pattern
                    .components
                    .iter()
                    .map(|c| render_placeholders(c))
                    .collect(),
            })
        })
        .collect()
}

/// Execute `rocky list sources`.
pub fn list_sources(config_path: &Path, json: bool) -> Result<()> {
    let cfg = rocky_core::config::load_rocky_config(config_path)?;

    let entries = build_source_entries(&cfg);

    if json {
        print_json(&ListSourcesOutput::new(entries))?;
    } else {
        if entries.is_empty() {
            println!("No replication sources defined.");
        } else {
            println!(
                "{:<25} {:<16} {:<20} {:<12} COMPONENTS",
                "PIPELINE", "ADAPTER", "CATALOG", "DISCOVERY"
            );
            for e in &entries {
                println!(
                    "{:<25} {:<16} {:<20} {:<12} [{}]",
                    e.pipeline,
                    e.adapter,
                    e.catalog.as_deref().unwrap_or("-"),
                    e.discovery_adapter.as_deref().unwrap_or("-"),
                    e.components.join(", "),
                );
            }
        }
    }
    Ok(())
}

/// Load all models from a directory (with subdirectory scan, incl. `.rocky`).
///
/// No project `[freshness]` is threaded in: `rocky list` takes a models
/// directory and never loads a `RockyConfig`, and no `ListModelEntry` field
/// carries freshness.
fn load_all_models(models_dir: &Path) -> Result<Vec<rocky_core::models::Model>> {
    let mut all = crate::models_loader::load_project_models(models_dir, None)?;
    all.sort_unstable_by(|a, b| a.config.name.cmp(&b.config.name));
    Ok(all)
}

/// Execute `rocky list deps <model>`.
pub fn list_deps(model_name: &str, models_dir: &Path, json: bool) -> Result<()> {
    let models = load_all_models(models_dir)?;

    let model = models
        .iter()
        .find(|m| m.config.name == model_name)
        .ok_or_else(|| {
            anyhow::anyhow!("model '{model_name}' not found in {}", models_dir.display())
        })?;

    let deps = &model.config.depends_on;

    if json {
        print_json(&serde_json::json!({
            "version": env!("CARGO_PKG_VERSION"),
            "command": "list_deps",
            "model": model_name,
            "depends_on": deps,
        }))?;
    } else {
        if deps.is_empty() {
            println!("{model_name}: no dependencies declared");
        } else {
            println!("{model_name} depends on:");
            for dep in deps {
                println!("  -> {dep}");
            }
        }
    }
    Ok(())
}

/// Execute `rocky list consumers <model>`.
pub fn list_consumers(model_name: &str, models_dir: &Path, json: bool) -> Result<()> {
    let models = load_all_models(models_dir)?;

    // Verify the target model exists
    if !models.iter().any(|m| m.config.name == model_name) {
        anyhow::bail!("model '{model_name}' not found in {}", models_dir.display());
    }

    let consumers: Vec<String> = models
        .iter()
        .filter(|m| m.config.depends_on.iter().any(|d| d == model_name))
        .map(|m| m.config.name.clone())
        .collect();

    if json {
        print_json(&serde_json::json!({
            "version": env!("CARGO_PKG_VERSION"),
            "command": "list_consumers",
            "model": model_name,
            "consumers": consumers,
        }))?;
    } else {
        if consumers.is_empty() {
            println!("{model_name}: no consumers found");
        } else {
            println!("Models that depend on {model_name}:");
            for c in &consumers {
                println!("  <- {c}");
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// #2315: `rocky list -s 'm+'` failed with a SQL parse error when a model
    /// used `@var(k, 2)`, because the graph was built from unsubstituted SQL.
    #[test]
    fn list_with_selection_survives_a_model_that_uses_var() {
        let dir = tempfile::TempDir::new().unwrap();
        let models = dir.path();
        std::fs::write(models.join("base.sql"), "SELECT 1 AS id, 10 AS x\n").unwrap();
        std::fs::write(
            models.join("m.sql"),
            "SELECT id, x * @var(k, 2) AS v FROM base\n",
        )
        .unwrap();
        for name in ["base", "m"] {
            std::fs::write(
                models.join(format!("{name}.toml")),
                format!(
                    "name = \"{name}\"\n[strategy]\ntype = \"full_refresh\"\n\
                     [target]\ncatalog = \"c\"\nschema = \"s\"\ntable = \"{name}\"\n"
                ),
            )
            .unwrap();
        }
        let selection = crate::selection::SelectionArgs {
            select: vec!["m+".into()],
            ..Default::default()
        };
        let ctx = crate::selection::StateContext {
            config_path: &models.join("rocky.toml"),
            state_path: models,
            cache_ttl_override: None,
        };
        list_models_selected(models, true, &selection, &ctx)
            .expect("@var(k, 2) must not break `list --select`");
    }

    /// #3021: `list --select` parses each model, so it needs the project's
    /// warehouses. It refuses a `rocky.toml` that does not load rather than
    /// read the models with none.
    #[test]
    fn list_with_selection_refuses_a_config_that_does_not_load() {
        let dir = tempfile::TempDir::new().unwrap();
        let models = dir.path().join("models");
        std::fs::create_dir(&models).unwrap();
        std::fs::write(models.join("base.sql"), "SELECT 1 AS id\n").unwrap();
        std::fs::write(
            models.join("base.toml"),
            "name = \"base\"\n[target]\ncatalog = \"c\"\nschema = \"s\"\ntable = \"base\"\n",
        )
        .unwrap();
        let config = dir.path().join("rocky.toml");
        std::fs::write(&config, "not toml ===\n").unwrap();
        let selection = crate::selection::SelectionArgs {
            select: vec!["base".into()],
            ..Default::default()
        };
        let ctx = crate::selection::StateContext {
            config_path: &config,
            state_path: &dir.path().join("state.redb"),
            cache_ttl_override: None,
        };
        let err =
            list_models_selected(&models, true, &selection, &ctx).expect_err("a broken rocky.toml");
        assert!(
            format!("{err:#}").contains("failed to load config"),
            "{err:#}"
        );
    }

    /// #1919: `rocky list adapters | sources | models --output json` print a
    /// resolved `${VAR}` value as `${NAME}`, never the value. A model's
    /// `target` and `depends_on` are the exceptions: they print resolved, as
    /// `rocky run` prints them, because consumers match on them.
    #[test]
    fn list_outputs_print_a_resolved_value_as_its_placeholder() {
        const SECRET: &str = "rocky1919listvalue77";
        const CATALOG: &str = "rocky1919listcatalog";
        let dir = tempfile::TempDir::new().unwrap();
        let cfg_path = dir.path().join("rocky.toml");
        std::fs::write(
            &cfg_path,
            r#"
[adapter.wh]
type = "databricks"
host = "${ROCKY_T1919_LIST}.cloud.databricks.com"
http_path = "/sql/1.0/warehouses/abc"
token = "dapi-not-a-real-token"

[adapter.src]
type = "duckdb"
path = ":memory:"

[pipeline.p]
type = "replication"
strategy = "full_refresh"

[pipeline.p.source]
adapter = "src"
catalog = "${ROCKY_T1919_LIST}"

[pipeline.p.source.schema_pattern]
prefix = "${ROCKY_T1919_LIST}__"
separator = "__"
components = ["source"]

[pipeline.p.target]
adapter = "src"
catalog_template = "c"
schema_template = "s__{source}"
"#,
        )
        .unwrap();
        let models_dir = dir.path().join("models");
        std::fs::create_dir_all(&models_dir).unwrap();
        std::fs::write(models_dir.join("m1.sql"), "SELECT 1 AS id").unwrap();
        std::fs::write(
            models_dir.join("m1.toml"),
            "name = \"m1\"\ndepends_on = [\"${ROCKY_T1919_LIST}\"]\n\n\
             [strategy]\ntype = \"full_refresh\"\n\n\
             [target]\ncatalog = \"${ROCKY_T1919_LIST_CATALOG}\"\nschema = \"s\"\ntable = \"m1\"\n",
        )
        .unwrap();

        // SAFETY: test-only; the variable name is unique to this test.
        unsafe {
            std::env::set_var("ROCKY_T1919_LIST", SECRET);
            std::env::set_var("ROCKY_T1919_LIST_CATALOG", CATALOG);
        }
        let cfg = rocky_core::config::load_rocky_config(&cfg_path);
        let models = build_model_entries(&models_dir);
        // SAFETY: as above.
        unsafe {
            std::env::remove_var("ROCKY_T1919_LIST");
            std::env::remove_var("ROCKY_T1919_LIST_CATALOG");
        }
        let cfg = cfg.expect("config loads");

        let adapters = serde_json::to_string(&build_adapter_entries(&cfg)).unwrap();
        let sources = serde_json::to_string(&build_source_entries(&cfg)).unwrap();
        let models = models.expect("models load");
        assert_eq!(models[0].target, format!("{CATALOG}.s.m1"));
        // A model name prints as `rocky run` prints it, so `depends_on`
        // stays resolved for consumers that match it against model names.
        assert_eq!(models[0].depends_on, vec![SECRET.to_string()]);
        for printed in [&adapters, &sources] {
            assert!(!printed.contains(SECRET), "leaked: {printed}");
            assert!(printed.contains("${ROCKY_T1919_LIST}"), "{printed}");
        }
    }
}
