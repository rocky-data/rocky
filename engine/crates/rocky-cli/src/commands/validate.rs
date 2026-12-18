use rocky_core::env_string::ExposeOpt;
use std::path::{Path, PathBuf};

use anyhow::Result;

use crate::output::{
    ValidateAdapterStatus, ValidateMessage, ValidateModelsStatus, ValidateOutput,
    ValidatePipelineStatus, print_json,
};

/// Execute `rocky validate` — check config without APIs.
///
/// Returns a structured `ValidateOutput` that can be rendered as text
/// (default) or JSON (`--output json`).
pub fn validate(config_path: &Path, json: bool) -> Result<()> {
    let output = validate_inner(config_path)?;

    if json {
        print_json(&output)?;
    } else {
        render_text(&output);
    }

    if !output.valid {
        std::process::exit(1);
    }

    Ok(())
}

fn validate_inner(config_path: &Path) -> Result<ValidateOutput> {
    let mut out = ValidateOutput::new();

    // Parse config (with env var substitution) — use the lenient parser
    // so every `kind`-field issue surfaces as its own V032 / V033
    // diagnostic instead of the V001 catch-all bailing on the first one.
    // parse_rocky_config returns ConfigError::FileNotFound for missing
    // files, which the CLI error reporter upgrades to a rich miette
    // diagnostic with `rocky init` / `rocky playground` hints.
    let cfg = match rocky_core::config::parse_rocky_config(config_path) {
        Ok(cfg) => {
            out.push(ValidateMessage {
                severity: "ok".into(),
                code: "V001".into(),
                message: "Config syntax valid (v2 format)".into(),
                file: Some(config_path.display().to_string()),
                field: None,
            });
            cfg
        }
        Err(e) => {
            out.push(ValidateMessage {
                severity: "error".into(),
                code: "V001".into(),
                message: format!("Failed to parse config: {e}"),
                file: Some(config_path.display().to_string()),
                field: None,
            });
            return Ok(out);
        }
    };

    // Emit a structured diagnostic for every issue the shared post-parse
    // validation chain finds — the same chain `load_rocky_config` runs, so
    // `rocky validate` and the executing paths agree on what is loadable.
    // Validating only adapter kinds here let a config that every `rocky run`
    // rejects (e.g. `[state] freeze_marker_writes` on a backend with no
    // durable object tier) report "valid" with exit 0.
    //
    // V032 covers `[adapter.*]` `kind` invariants, V033 the
    // `source.adapter` / `source.discovery.adapter` role mismatches, and
    // V046 the rest of the chain.
    for err in rocky_core::config::collect_loaded_config_errors(&cfg) {
        out.push(config_error_diagnostic(&err, config_path));
    }

    // V062: a pipeline region label that an AI request could not carry to
    // the `[ai]` endpoint. A hint, not an error. It says only that an AI
    // request carrying data with that label would be refused. It does not
    // check that any AI feature carries that data (a source label reaches
    // one only through `ai-contract` or a replicated table), and the project
    // may never make an AI request; `rocky run` never does. The refusal
    // itself happens when the AI client is built, before any request.
    for err in rocky_core::config::ai_cross_region_labels(&cfg) {
        out.push(ai_residency_warning(&err, config_path));
    }

    // V002: a document with no `[adapter*]` and no `[pipeline.*]` at all has
    // nothing for `rocky run`/`plan`/`discover` to act on — every one of
    // them would exit having done nothing, silently. V010/V020 below already
    // warn about each half separately (useful when only one is missing);
    // this is the stronger, additional signal for the fully-empty case, and
    // an error rather than a warning because there is no config here to run
    // at all, not just a suboptimal one. Numbered right after V001 (the
    // parse-success/failure code) since this is the next top-level check
    // before any per-adapter or per-pipeline validation begins.
    if cfg.adapters.is_empty() && cfg.pipelines.is_empty() {
        out.push(ValidateMessage {
            severity: "error".into(),
            code: "V002".into(),
            message: "rocky.toml defines no [adapter] and no [pipeline] — nothing to validate. \
                      Add at least one [adapter.<name>] and [pipeline.<name>], or point --config \
                      at a project that has them."
                .into(),
            file: Some(config_path.display().to_string()),
            field: None,
        });
    }

    // Validate adapters
    if cfg.adapters.is_empty() {
        out.push(ValidateMessage {
            severity: "warn".into(),
            code: "V010".into(),
            message: "No adapters defined".into(),
            file: None,
            field: Some("adapter".into()),
        });
    } else {
        for (name, adapter) in &cfg.adapters {
            let (ok, msgs) = validate_adapter(name, adapter);
            out.adapters.push(ValidateAdapterStatus {
                name: name.clone(),
                adapter_type: adapter.adapter_type.clone(),
                ok,
            });
            for msg in msgs {
                out.push(msg);
            }
        }
    }

    // V067 / V068: each `[connector.<name>]` manifest, read offline.
    validate_connectors(&cfg, config_path, &mut out);

    // Validate pipelines. A project whose only work is child connectors
    // (`rocky load --connector`) needs no pipeline, so V020 does not warn.
    if cfg.pipelines.is_empty() && cfg.connectors.is_empty() {
        out.push(ValidateMessage {
            severity: "warn".into(),
            code: "V020".into(),
            message: "No pipelines defined".into(),
            file: None,
            field: Some("pipeline".into()),
        });
    } else {
        for (name, pc) in &cfg.pipelines {
            let pipeline_type = pc.pipeline_type_str().to_string();
            let (ok, msgs, strategy, catalog_template, schema_template) = match pc {
                rocky_core::config::PipelineConfig::Replication(pipeline) => {
                    let (ok, msgs) = validate_replication_pipeline(name, pipeline, &cfg);
                    (
                        ok,
                        msgs,
                        pipeline.strategy.clone(),
                        pipeline.target.catalog_template.clone(),
                        pipeline.target.schema_template.clone(),
                    )
                }
                rocky_core::config::PipelineConfig::Transformation(pipeline) => {
                    let (ok, msgs) =
                        validate_transformation_pipeline(name, pipeline, &cfg, config_path);
                    (ok, msgs, String::new(), String::new(), String::new())
                }
                rocky_core::config::PipelineConfig::Quality(pipeline) => {
                    let (ok, msgs) = validate_quality_pipeline(name, pipeline, &cfg);
                    (ok, msgs, String::new(), String::new(), String::new())
                }
                rocky_core::config::PipelineConfig::Snapshot(pipeline) => {
                    let (ok, msgs) = validate_snapshot_pipeline(name, pipeline, &cfg);
                    (ok, msgs, String::new(), String::new(), String::new())
                }
                rocky_core::config::PipelineConfig::Load(pipeline) => {
                    let (ok, msgs) = validate_load_pipeline(name, pipeline, &cfg);
                    (ok, msgs, String::new(), String::new(), String::new())
                }
            };
            // Resolved `${VAR}` values print as `${NAME}` (#1919).
            let render = rocky_core::secret_registry::render_placeholders;
            out.pipelines.push(ValidatePipelineStatus {
                name: name.clone(),
                pipeline_type,
                strategy: render(&strategy),
                catalog_template: render(&catalog_template),
                schema_template: render(&schema_template),
                ok,
            });
            for msg in msgs {
                out.push(msg);
            }

            // Warn on check/strategy config a pipeline type won't act on, so
            // silently-dead config is caught at validate time rather than after
            // a clean run that never executed the guard.
            for msg in inert_config_messages(name, pc) {
                out.push(msg);
            }

            // Validate the optional `[schedule]` block (native demand
            // reconciliation) — invalid cron/tz/catchup/freshness, unknown
            // after targets, inert blocks, and the run-record persistence gap.
            for msg in schedule_messages(name, pc, &cfg) {
                out.push(msg);
            }

            // V069: whether the scheduler may run this pipeline a second time.
            if let Some(msg) = rerun_safety_message(name, pc, &cfg, config_path) {
                out.push(msg);
            }
        }

        // Validate pipeline dependency graph (depends_on)
        validate_pipeline_dag(&cfg, &mut out);

        // Validate the schedule `after` graph is acyclic (mutual `after` hangs).
        validate_schedule_dag(&cfg, &mut out);

        // V064: two pipelines that start syncs on the same connectors.
        validate_shared_sync_triggers(&cfg, &mut out);
    }

    // Validate the models the transformation pipelines actually declare.
    //
    // This was hardcoded to `<project>/models`, so a project whose models live
    // anywhere else — `models = "transforms/**"`, a glob `run` honours — was
    // reported as having **no models at all**: `found: false`, no DAG check, no
    // lint input, and no diagnostic saying why. The per-pipeline check above
    // stayed quiet too, because `transforms` does exist, so `validate` passed a
    // project whose entire model set it had never looked at.
    let model_selections = transformation_model_selections(&cfg, config_path);
    let loaded_models = if !model_selections.is_empty() {
        match model_selections
            .iter()
            .try_fold(Vec::new(), |mut acc, (dir, glob)| {
                let loaded = match glob {
                    Some(glob) => crate::models_loader::load_project_models_matching(
                        dir,
                        glob,
                        Some(&cfg.freshness),
                    ),
                    None => crate::models_loader::load_project_models(dir, Some(&cfg.freshness)),
                };
                loaded.map(|models| {
                    acc.extend(models);
                    acc
                })
            }) {
            Ok(mut models) => {
                // Overlapping pipeline globs may select the same source. Count
                // and validate each physical model once while preserving two
                // genuinely distinct files that declare the same logical name
                // (the DAG validator must still report that collision).
                let mut seen_paths = std::collections::HashSet::new();
                models.retain(|model| seen_paths.insert(model.file_path.clone()));
                let count = models.len();
                if count > 0 {
                    out.push(ValidateMessage {
                        severity: "ok".into(),
                        code: "V030".into(),
                        message: format!("{count} transformation models loaded"),
                        file: None,
                        field: None,
                    });

                    // Validate DAG
                    let dag_nodes: Vec<_> = models
                        .iter()
                        .map(rocky_core::models::Model::to_dag_node)
                        .collect();
                    match rocky_ir::dag::topological_sort(&dag_nodes) {
                        Ok(order) => {
                            out.models = ValidateModelsStatus {
                                found: true,
                                count,
                                dag_valid: true,
                            };
                            out.push(ValidateMessage {
                                severity: "ok".into(),
                                code: "V031".into(),
                                message: format!("DAG valid ({} nodes, no cycles)", order.len()),
                                file: None,
                                field: None,
                            });
                        }
                        Err(e) => {
                            out.models = ValidateModelsStatus {
                                found: true,
                                count,
                                dag_valid: false,
                            };
                            out.push(ValidateMessage {
                                severity: "error".into(),
                                code: "V031".into(),
                                message: format!("DAG error: {e}"),
                                file: None,
                                field: None,
                            });
                        }
                    }
                } else {
                    out.models = ValidateModelsStatus {
                        found: true,
                        count: 0,
                        dag_valid: true,
                    };
                }
                models
            }
            Err(e) => {
                out.models = ValidateModelsStatus {
                    found: true,
                    count: 0,
                    dag_valid: false,
                };
                out.push(ValidateMessage {
                    severity: "error".into(),
                    code: "V030".into(),
                    message: format!("Model loading error: {e}"),
                    file: None,
                    field: None,
                });
                vec![]
            }
        }
    } else {
        vec![]
    };

    // --- Deprecated freshness spellings (W058) ---
    freshness_deprecations(&cfg, config_path, &loaded_models, &mut out);

    // --- Lint rules ---
    // Re-parses the file into the raw (normalized-shorthand, un-defaulted)
    // document so L004/L006 can tell "the file sets this key" from "the
    // struct defaulted it" — see `parse_rocky_config_raw`. `.ok()`: if this
    // second parse somehow fails when the first one (above) just succeeded,
    // the presence-gated lints simply stay silent rather than error the
    // whole validate run over a lint.
    let raw_doc = rocky_core::config::parse_rocky_config_raw(config_path).ok();
    lint_config(&cfg, raw_doc.as_ref(), &loaded_models, &mut out);

    // --- Product specs (V050–V053) ---
    validate_products(config_path, &mut out);

    // V065 / V066: `[product_budget.<name>]` keys and the history they need.
    validate_product_budgets(&cfg, config_path, &mut out);

    Ok(out)
}

/// **V067** — one message per `[connector.<name>]`: `ok` when its manifest
/// reads and its program exists, and `error` when the manifest is missing
/// or invalid, or when the first entry of its `command` is a path that
/// does not exist. Later arguments and secrets are not checked. Offline: nothing is
/// started. The block's own fields are checked when the config loads.
///
/// **V068** — a `warn` when a valid manifest, whose program exists, declares
/// no `license`.
fn validate_connectors(
    cfg: &rocky_core::config::RockyConfig,
    config_path: &Path,
    out: &mut ValidateOutput,
) {
    let config_dir = match config_path.parent() {
        Some(dir) if !dir.as_os_str().is_empty() => dir,
        _ => Path::new("."),
    };
    for (name, connector) in &cfg.connectors {
        let manifest_path = config_dir.join(&connector.manifest);
        let field = Some(format!("connector.{name}.manifest"));
        let file = Some(config_path.display().to_string());
        let manifest = match rocky_core::connector::ConnectorManifest::load(&manifest_path) {
            Ok(manifest) => manifest,
            Err(e) => {
                out.push(ValidateMessage {
                    severity: "error".into(),
                    code: "V067".into(),
                    message: format!(
                        "connector.{name}: {e}. `rocky load --connector {name}` would fail"
                    ),
                    file,
                    field,
                });
                continue;
            }
        };
        let manifest_dir = manifest_path.parent().unwrap_or(Path::new("."));
        let program = manifest
            .resolved_command(manifest_dir)
            .into_iter()
            .next()
            .map(std::path::PathBuf::from);
        // A bare name is looked up on PATH at run time, so only a program
        // written as a path (relative ones are anchored to the manifest's
        // directory) is checked.
        if let Some(program) = program.filter(|p| p.components().count() > 1 && !p.exists()) {
            out.push(ValidateMessage {
                severity: "error".into(),
                code: "V067".into(),
                message: format!(
                    "connector.{name}: the manifest's command names {}, which does not exist. \
                     `rocky load --connector {name}` would fail",
                    program.display()
                ),
                file,
                field,
            });
            continue;
        }
        if manifest.license.is_none() {
            out.push(ValidateMessage {
                severity: "warn".into(),
                code: "V068".into(),
                message: format!(
                    "connector.{name}: the manifest `{}` declares no `license`. \
                     `rocky load --connector {name}` reports the license as `unknown`",
                    connector.manifest
                ),
                file: Some(config_path.display().to_string()),
                field: field.clone(),
            });
        }
        out.push(ValidateMessage {
            severity: "ok".into(),
            code: "V067".into(),
            message: format!(
                "connector.{name}: manifest `{}` ({}, protocol {})",
                connector.manifest, manifest.name, manifest.protocol_version
            ),
            file: None,
            field,
        });
    }
}

/// What W058 tells the user to do about a deprecated freshness block.
#[derive(Clone, Copy)]
enum FreshnessRemedy<'a> {
    /// Write this text; it grades exactly as the old block did.
    Same(&'a str),
    /// Product `max_lag` with `severity = "error"`. The old lowering
    /// dropped the severity, so this text grades differently.
    ErrorNowFails(&'a str),
    /// A zero threshold at this level key: the duration grammar takes
    /// only positive values.
    Zero(&'static str),
}

impl<'a> FreshnessRemedy<'a> {
    /// The remedy for thresholds written in a deprecated block.
    fn of(
        thresholds: &rocky_core::source_freshness::FreshnessThresholds,
        replacement: &'a str,
    ) -> Self {
        if let Some(level) = thresholds.zero_level() {
            Self::Zero(level)
        } else {
            Self::Same(replacement)
        }
    }
}

/// One W058: a freshness block written in a deprecated spelling.
///
/// The old keys keep working, so this is a warning. It names the file, the
/// block, the deprecated keys and the `warn_after` / `error_after` text
/// that replaces them.
fn freshness_deprecation_message(
    file: String,
    field: String,
    keys: &[&str],
    remedy: FreshnessRemedy<'_>,
) -> ValidateMessage {
    let keys_text = keys
        .iter()
        .map(|k| format!("`{k}`"))
        .collect::<Vec<_>>()
        .join(" and ");
    let remedy = match remedy {
        FreshnessRemedy::Same("") => "Delete them: with no lag value they set nothing.".to_string(),
        FreshnessRemedy::Same(replacement) => {
            format!(
                "Write `{replacement}` instead; it grades the same. Plan ids change once, because the block serializes differently."
            )
        }
        FreshnessRemedy::ErrorNowFails(replacement) => format!(
            "Write `{replacement}` instead. It does not behave the same: the old form graded this as a warning, and `error_after` makes it fail at error, as `severity = \"error\"` asked."
        ),
        FreshnessRemedy::Zero(level) => format!(
            "A zero threshold has no spelling in the new form: `warn_after` and `error_after` take a positive duration. Keep the old key, or write `{level} = \"1s\"`, the smallest duration, which is not the same check."
        ),
    };
    ValidateMessage {
        severity: "warn".into(),
        code: rocky_compiler::diagnostic::W058.into(),
        message: format!(
            "`{field}` uses the deprecated freshness spelling {keys_text}. It still works. {remedy}"
        ),
        file: Some(file),
        field: Some(field),
    }
}

/// W058 for every deprecated freshness spelling `rocky validate` can see:
/// `rocky.toml` (project `[freshness]`, each `checks.freshness`), each
/// model's own `[freshness]` and each `_defaults.toml`. Product specs are
/// reported by [`validate_products`].
///
/// A sidecar that a product spec generated is skipped: its `[freshness]`
/// is lowered from the spec, so the spec carries the warning and the fix.
fn freshness_deprecations(
    cfg: &rocky_core::config::RockyConfig,
    config_path: &Path,
    models: &[rocky_core::models::Model],
    out: &mut ValidateOutput,
) {
    let config_file = config_path.display().to_string();
    for deprecated in rocky_core::config::deprecated_freshness_spellings(cfg) {
        out.push(freshness_deprecation_message(
            config_file.clone(),
            deprecated.field,
            &deprecated.keys,
            if let Some(level) = deprecated.zero_level {
                FreshnessRemedy::Zero(level)
            } else {
                FreshnessRemedy::Same(&deprecated.replacement)
            },
        ));
    }

    let mut defaults_files = std::collections::BTreeSet::new();
    for model in models {
        if let Some(dir) = model.file_path.parent() {
            defaults_files.insert(dir.join("_defaults.toml"));
        }
        let Some(freshness) = &model.config.freshness else {
            continue;
        };
        if !freshness.declared_in_sidecar {
            continue;
        }
        let keys = freshness.legacy_keys();
        if keys.is_empty() {
            continue;
        }
        // The sidecar, or the model file itself for inline frontmatter.
        let sidecar = model.file_path.with_extension("toml");
        let file = match std::fs::read_to_string(&sidecar) {
            Ok(text) => {
                if text.starts_with("# GENERATED from products/") {
                    continue;
                }
                sidecar
            }
            Err(_) => model.file_path.clone(),
        };
        out.push(freshness_deprecation_message(
            file.display().to_string(),
            "freshness".to_string(),
            &keys,
            FreshnessRemedy::of(
                &freshness.thresholds(),
                &rocky_core::source_freshness::replacement_for(&freshness.thresholds()),
            ),
        ));
    }

    for path in defaults_files {
        if !path.is_file() {
            continue;
        }
        // The model load above already read this file; a failure here was
        // reported there.
        let Ok(defaults) = rocky_core::models::load_dir_defaults(&path) else {
            continue;
        };
        let Some(freshness) = &defaults.freshness else {
            continue;
        };
        let keys = freshness.legacy_keys();
        if keys.is_empty() {
            continue;
        }
        out.push(freshness_deprecation_message(
            path.display().to_string(),
            "freshness".to_string(),
            &keys,
            FreshnessRemedy::of(
                &freshness.thresholds(),
                &rocky_core::source_freshness::replacement_for(&freshness.thresholds()),
            ),
        ));
    }
}

/// Validate every `products/<name>.toml` spec, offline (no APIs, no
/// state store — the deeper posture/approval checks belong to
/// `rocky product verify`).
///
/// Codes (the products band):
/// - **V050** (ok) — every spec in `products/` parsed.
/// - **V051** (error) — a spec fails the strict parser; the message
///   carries the parser's stable reject code.
/// - **V052** (error) — a spec's `product.name` disagrees with its file
///   name; every identity surface (state dir, approvals, generated
///   headers) keys on the file name.
/// - **V053** (error) — two specs claim the same output model; one model
///   has one owning product.
///
/// A project without a `products/` directory emits nothing — the block
/// is silent rather than noisy for the majority that don't use specs.
fn validate_products(config_path: &Path, out: &mut ValidateOutput) {
    let root = crate::commands::product::product_command_root(config_path);
    let products_dir = root.join("products");
    let Ok(entries) = std::fs::read_dir(&products_dir) else {
        return;
    };
    let mut spec_files: Vec<std::path::PathBuf> = entries
        .flatten()
        .map(|entry| entry.path())
        .filter(|path| path.extension().is_some_and(|ext| ext == "toml"))
        .collect();
    spec_files.sort();

    let mut parsed_ok = 0usize;
    let mut claimed_models: std::collections::BTreeMap<String, String> =
        std::collections::BTreeMap::new();
    for path in &spec_files {
        let file_label = format!(
            "products/{}",
            path.file_name().unwrap_or_default().display()
        );
        let stem = path
            .file_stem()
            .map(|stem| stem.to_string_lossy().into_owned())
            .unwrap_or_default();
        let parsed = match rocky_core::product::spec::parse_spec_file(path) {
            Ok(parsed) => parsed,
            Err(reject) => {
                out.push(ValidateMessage {
                    severity: "error".into(),
                    code: "V051".into(),
                    message: format!("product spec does not parse: {reject}"),
                    file: Some(file_label),
                    field: None,
                });
                continue;
            }
        };
        if let Some(freshness) = &parsed.product().output.freshness {
            let keys = freshness.legacy_keys();
            if !keys.is_empty() {
                let replacement = freshness
                    .thresholds()
                    .map(|levels| rocky_core::source_freshness::replacement_for(&levels))
                    .unwrap_or_default();
                // The old lowering dropped `severity`, so a `max_lag` with
                // `severity = "error"` graded as a warning. (`max_lag` is
                // positive by grammar, so a zero level cannot occur here.)
                let remedy = if freshness.max_lag.is_some()
                    && freshness.severity
                        == Some(rocky_core::product::spec::FreshnessSeverity::Error)
                {
                    FreshnessRemedy::ErrorNowFails(&replacement)
                } else {
                    FreshnessRemedy::Same(&replacement)
                };
                out.push(freshness_deprecation_message(
                    file_label.clone(),
                    "product.output.freshness".to_string(),
                    &keys,
                    remedy,
                ));
            }
        }
        if parsed.product().name != stem {
            out.push(ValidateMessage {
                severity: "error".into(),
                code: "V052".into(),
                message: format!(
                    "product.name = '{}' disagrees with the file name — the spec must live \
                     at products/{}.toml (state dir, approvals, and generated headers key \
                     on the name)",
                    parsed.product().name,
                    parsed.product().name
                ),
                file: Some(file_label),
                field: Some("product.name".into()),
            });
            continue;
        }
        let model = parsed.output_model().to_string();
        if let Some(owner) = claimed_models.get(&model) {
            out.push(ValidateMessage {
                severity: "error".into(),
                code: "V053".into(),
                message: format!(
                    "output model '{model}' is already claimed by product '{owner}' — one \
                     model has one owning product"
                ),
                file: Some(file_label),
                field: Some("product.output.model".into()),
            });
            continue;
        }
        claimed_models.insert(model, parsed.product().name.clone());
        parsed_ok += 1;
    }
    if parsed_ok > 0 && parsed_ok == spec_files.len() {
        out.push(ValidateMessage {
            severity: "ok".into(),
            code: "V050".into(),
            message: format!(
                "{parsed_ok} product spec{} parsed",
                if parsed_ok == 1 { "" } else { "s" }
            ),
            file: None,
            field: Some("products".into()),
        });
    }
}

/// Every distinct models directory this config's transformation pipelines
/// declare, in `[pipeline.*]` declaration order (`IndexMap`, so deterministic),
/// derived through the same [`crate::models_loader::locate_models_dir`] that
/// `run` uses.
///
/// De-duplicated by resolved path, so two pipelines sharing one directory — or
/// spelling it `models/**` and `models` — do not load it twice and double the
/// reported model count.
///
/// Falls back to `<project>/models` only when the config declares **no**
/// transformation pipeline at all, so a replication-only project that happens to
/// hold a models directory keeps reporting exactly what it reported before. The
/// fallback deliberately does not fire for a project whose declared directory is
/// merely missing: reporting a model count from a directory no pipeline names
/// would contradict the V025 error raised for the one that is absent.
///
/// A glob escaping the project root is skipped rather than propagated: the
/// per-pipeline check already reports that same glob as a V047 error in this
/// run's output, so the failure is named once rather than swallowed.
fn transformation_model_selections(
    cfg: &rocky_core::config::RockyConfig,
    config_path: &Path,
) -> Vec<(PathBuf, Option<String>)> {
    let mut selections: Vec<(PathBuf, Option<String>)> = Vec::new();
    let mut saw_transformation = false;
    for pc in cfg.pipelines.values() {
        let rocky_core::config::PipelineConfig::Transformation(t) = pc else {
            continue;
        };
        saw_transformation = true;
        if let Ok(crate::models_loader::ModelsDir::Present(dir)) =
            crate::models_loader::locate_models_dir(&t.models, config_path)
        {
            let selection = (
                dir,
                Some(crate::models_loader::resolved_models_glob(
                    &t.models,
                    config_path,
                )),
            );
            if !selections.contains(&selection) {
                selections.push(selection);
            }
        }
    }
    if !saw_transformation {
        let default = config_path
            .parent()
            .unwrap_or(Path::new("."))
            .join("models");
        if default.exists() {
            selections.push((default, None));
        }
    }
    selections
}

/// Converts one error from the shared post-parse validation chain into a
/// `ValidateMessage` with a structured V-code and a `field` path that points
/// an IDE at the offending key in `rocky.toml`.
///
/// Codes are a public contract, so the two pre-existing ones keep their exact
/// meaning — V032 for `[adapter.*]` `kind` invariants, V033 for pipeline
/// adapter-role mismatches — V057 covers a `manual` adapter's `schemas` list
/// (#1994), V060 a `region` label missing under `[residency] enforce` or not
/// well-formed, V061 a pipeline whose source and target regions differ, and
/// everything else the chain rejects lands on
/// V046 rather than the V001 parse code, which already carries both the "Config
/// syntax valid" ok message and the "Failed to parse config" error.
fn config_error_diagnostic(
    err: &rocky_core::config::ConfigError,
    config_path: &Path,
) -> ValidateMessage {
    use rocky_core::config::ConfigError;

    // `ConfigError` carries every read/parse/env variant too; only the ones
    // the validation chain can actually produce are worth a `field` path.
    let (code, field) = match err {
        ConfigError::AdapterMissingDiscoveryKind { name, .. }
        | ConfigError::AdapterKindUnsupported { name, .. } => {
            ("V032", Some(format!("adapter.{name}.kind")))
        }
        ConfigError::ManualAdapterNoSchemas { name }
        | ConfigError::ManualAdapterInvalidSchema { name, .. }
        | ConfigError::AdapterSchemasNotManual { name, .. } => {
            ("V057", Some(format!("adapter.{name}.schemas")))
        }
        ConfigError::PipelineSourceAdapterNotData { pipeline, .. } => {
            ("V033", Some(format!("pipeline.{pipeline}.source.adapter")))
        }
        ConfigError::PipelineDiscoveryAdapterNotDiscovery { pipeline, .. } => (
            "V033",
            Some(format!("pipeline.{pipeline}.source.discovery.adapter")),
        ),
        ConfigError::ReplicationMergeMissingKeys { pipeline } => {
            ("V046", Some(format!("pipeline.{pipeline}.merge_keys")))
        }
        ConfigError::TableOverrideEmptyMatch { pipeline, .. }
        | ConfigError::TableOverrideDuplicate { pipeline, .. }
        | ConfigError::TableOverrideInvalidGlob { pipeline, .. }
        | ConfigError::TableOverrideMergeMissingKeys { pipeline, .. } => {
            ("V046", Some(format!("pipeline.{pipeline}.table_overrides")))
        }
        ConfigError::SchemaPatternReservedComponent { pipeline, .. } => (
            "V046",
            Some(format!(
                "pipeline.{pipeline}.source.schema_pattern.components"
            )),
        ),
        ConfigError::FivetranCacheMissingField { adapter, .. } => {
            ("V046", Some(format!("adapter.{adapter}.cache")))
        }
        ConfigError::FivetranRatelimitMissingField { adapter, .. } => {
            ("V046", Some(format!("adapter.{adapter}.ratelimit")))
        }
        ConfigError::FivetranStampedeMissingField { adapter, .. } => {
            ("V046", Some(format!("adapter.{adapter}.stampede")))
        }
        ConfigError::FivetranCircuitBreakerMissingField { adapter, .. } => {
            ("V046", Some(format!("adapter.{adapter}.circuit_breaker")))
        }
        ConfigError::PolicyUnsupportedVersion { .. } => ("V046", Some("policy.version".into())),
        ConfigError::PolicyScopeAnyConflict { rule_index }
        | ConfigError::PolicyScopeEmpty { rule_index } => {
            ("V046", Some(format!("policy.rules[{rule_index}].scope")))
        }
        ConfigError::PolicyRunVerifyAfter { rule_index } => (
            "V046",
            Some(format!("policy.rules[{rule_index}].verify_after")),
        ),
        ConfigError::PolicyBudgetInvalidWindow { rule_index, .. }
        | ConfigError::PolicyBudgetZeroFailures { rule_index, .. } => (
            "V046",
            Some(format!("policy.rules[{rule_index}].autonomy_budget")),
        ),
        ConfigError::StateFreezeMarkerWritesUnsupportedBackend { .. } => {
            ("V046", Some("state.freeze_marker_writes".into()))
        }
        ConfigError::ChecksAnomalyThresholdNotFinite { pipeline, .. } => (
            "V046",
            Some(format!("pipeline.{pipeline}.checks.anomaly_threshold_pct")),
        ),
        ConfigError::DuplicateCheckName { pipeline, .. } => {
            ("V046", Some(format!("pipeline.{pipeline}.checks")))
        }
        ConfigError::ResidencyRegionMissing { field }
        | ConfigError::ResidencyRegionMalformed { field, .. } => ("V060", Some(field.clone())),
        ConfigError::ResidencyCrossRegion { pipeline, .. } => {
            ("V061", Some(format!("pipeline.{pipeline}.target.region")))
        }
        ConfigError::CostPriceInvalid { key, .. } => ("V046", Some(format!("cost.{key}"))),
        ConfigError::ProductBudgetLimitInvalid { product, key, .. } => {
            ("V046", Some(format!("product_budget.{product}.{key}")))
        }
        ConfigError::SourceSyncInvalid { pipeline, .. } => (
            "V046",
            Some(format!("pipeline.{pipeline}.source.discovery.sync")),
        ),
        _ => ("V046", None),
    };

    ValidateMessage {
        severity: "error".into(),
        code: code.into(),
        message: err.to_string(),
        file: Some(config_path.display().to_string()),
        field,
    }
}

/// A V062 warning for one pipeline region that an AI request could not
/// carry to the `[ai]` endpoint, pointing at `ai.region`.
fn ai_residency_warning(
    err: &rocky_core::config::ConfigError,
    config_path: &Path,
) -> ValidateMessage {
    ValidateMessage {
        severity: "warn".into(),
        code: "V062".into(),
        message: err.to_string(),
        file: Some(config_path.display().to_string()),
        field: Some("ai.region".into()),
    }
}

fn validate_adapter(
    name: &str,
    adapter: &rocky_core::config::AdapterConfig,
) -> (bool, Vec<ValidateMessage>) {
    let mut msgs = Vec::new();
    let mut ok = true;

    match adapter.adapter_type.as_str() {
        "databricks" => {
            if adapter.host.is_none() || adapter.host.expose_opt() == Some("") {
                ok = false;
                msgs.push(ValidateMessage {
                    severity: "warn".into(),
                    code: "V011".into(),
                    message: format!("adapter.{name}: host not set"),
                    file: None,
                    field: Some(format!("adapter.{name}.host")),
                });
            }
            if adapter.http_path.is_none() || adapter.http_path.expose_opt() == Some("") {
                ok = false;
                msgs.push(ValidateMessage {
                    severity: "warn".into(),
                    code: "V012".into(),
                    message: format!("adapter.{name}: http_path not set"),
                    file: None,
                    field: Some(format!("adapter.{name}.http_path")),
                });
            }
            if adapter.token.is_none() && adapter.client_id.is_none() {
                ok = false;
                msgs.push(ValidateMessage {
                    severity: "warn".into(),
                    code: "V013".into(),
                    message: format!(
                        "adapter.{name}: no auth configured (token or client_id/secret)"
                    ),
                    file: None,
                    field: Some(format!("adapter.{name}")),
                });
            }
            if ok {
                msgs.push(ValidateMessage {
                    severity: "ok".into(),
                    code: "V010".into(),
                    message: format!("adapter.{name}: databricks (auth configured)"),
                    file: None,
                    field: None,
                });
            }
        }
        "fivetran" => {
            if adapter.api_key.is_none() {
                ok = false;
                msgs.push(ValidateMessage {
                    severity: "warn".into(),
                    code: "V014".into(),
                    message: format!("adapter.{name}: api_key not set"),
                    file: None,
                    field: Some(format!("adapter.{name}.api_key")),
                });
            }
            if adapter.api_secret.is_none() {
                ok = false;
                msgs.push(ValidateMessage {
                    severity: "warn".into(),
                    code: "V015".into(),
                    message: format!("adapter.{name}: api_secret not set"),
                    file: None,
                    field: Some(format!("adapter.{name}.api_secret")),
                });
            }
            if adapter.destination_id.is_none() {
                ok = false;
                msgs.push(ValidateMessage {
                    severity: "warn".into(),
                    code: "V016".into(),
                    message: format!("adapter.{name}: destination_id not set"),
                    file: None,
                    field: Some(format!("adapter.{name}.destination_id")),
                });
            }
            msgs.push(ValidateMessage {
                severity: "ok".into(),
                code: "V010".into(),
                message: format!("adapter.{name}: fivetran"),
                file: None,
                field: None,
            });
        }
        "manual" => {
            // An empty `schemas` list is a V057 error from the shared chain;
            // this arm only reports the adapter's status.
            if adapter.schemas.is_empty() {
                ok = false;
            } else {
                msgs.push(ValidateMessage {
                    severity: "ok".into(),
                    code: "V010".into(),
                    message: format!(
                        "adapter.{name}: manual ({} schema(s) listed)",
                        adapter.schemas.len()
                    ),
                    file: None,
                    field: None,
                });
            }
        }
        "duckdb" => {
            msgs.push(ValidateMessage {
                severity: "ok".into(),
                code: "V010".into(),
                message: format!("adapter.{name}: duckdb (local)"),
                file: None,
                field: None,
            });
        }
        "snowflake" => {
            msgs.push(ValidateMessage {
                severity: "ok".into(),
                code: "V010".into(),
                message: format!("adapter.{name}: snowflake"),
                file: None,
                field: None,
            });
        }
        "bigquery" => {
            msgs.push(ValidateMessage {
                severity: "ok".into(),
                code: "V010".into(),
                message: format!("adapter.{name}: bigquery"),
                file: None,
                field: None,
            });
        }
        "trino" => {
            msgs.push(ValidateMessage {
                severity: "ok".into(),
                code: "V010".into(),
                message: format!("adapter.{name}: trino"),
                file: None,
                field: None,
            });
        }
        "postgres" | "redshift" => {
            // Same parse the registry runs before connecting, so a missing
            // host / database / username or an unknown `extra` key is
            // reported here rather than at `rocky run`.
            let parsed = crate::registry::redshift_late_binding_views(name, adapter)
                .and_then(|_| crate::registry::postgres_config(name, adapter));
            match parsed {
                Ok(_) => msgs.push(ValidateMessage {
                    severity: "ok".into(),
                    code: "V010".into(),
                    message: format!("adapter.{name}: {}", adapter.adapter_type),
                    file: None,
                    field: None,
                }),
                Err(e) => {
                    ok = false;
                    // `warn`, like the Databricks missing-host check: the
                    // same problem fails `rocky run` with this message.
                    msgs.push(ValidateMessage {
                        severity: "warn".into(),
                        code: "V011".into(),
                        message: format!("{e:#}"),
                        file: None,
                        field: Some(format!("adapter.{name}")),
                    });
                }
            }
        }
        "clickhouse" => {
            // Same parse the registry runs before connecting.
            match crate::registry::clickhouse_config(name, adapter) {
                Ok(_) => msgs.push(ValidateMessage {
                    severity: "ok".into(),
                    code: "V010".into(),
                    message: format!("adapter.{name}: clickhouse (beta)"),
                    file: None,
                    field: None,
                }),
                Err(e) => {
                    ok = false;
                    msgs.push(ValidateMessage {
                        severity: "warn".into(),
                        code: "V011".into(),
                        message: format!("{e:#}"),
                        file: None,
                        field: Some(format!("adapter.{name}")),
                    });
                }
            }
        }
        "spark" => {
            // Same parse the registry runs before connecting: a missing or
            // malformed host, an unknown `extra` key, a bad `table_format`,
            // or `use_ssl = false` with a token is reported here rather than
            // at `rocky run`.
            let parsed = crate::registry::spark_table_format(name, adapter)
                .and_then(|_| crate::registry::spark_config(name, adapter));
            match parsed {
                Ok(_) => msgs.push(ValidateMessage {
                    severity: "ok".into(),
                    code: "V010".into(),
                    message: format!("adapter.{name}: spark (beta)"),
                    file: None,
                    field: None,
                }),
                Err(e) => {
                    ok = false;
                    msgs.push(ValidateMessage {
                        severity: "warn".into(),
                        code: "V011".into(),
                        message: format!("{e:#}"),
                        file: None,
                        field: Some(format!("adapter.{name}")),
                    });
                }
            }
        }
        "sqlserver" => {
            // Same parse the registry runs before connecting: a missing
            // host / database, no or several auth methods, or an unknown
            // `extra` key is reported here rather than at `rocky run`.
            match crate::registry::sqlserver_config(name, adapter) {
                Ok(_) => msgs.push(ValidateMessage {
                    severity: "ok".into(),
                    code: "V010".into(),
                    message: format!("adapter.{name}: sqlserver"),
                    file: None,
                    field: None,
                }),
                Err(e) => {
                    ok = false;
                    msgs.push(ValidateMessage {
                        severity: "warn".into(),
                        code: "V011".into(),
                        message: format!("{e:#}"),
                        file: None,
                        field: Some(format!("adapter.{name}")),
                    });
                }
            }
        }
        "airbyte" => {
            msgs.push(ValidateMessage {
                severity: "ok".into(),
                code: "V010".into(),
                message: format!("adapter.{name}: airbyte"),
                file: None,
                field: None,
            });
        }
        "iceberg" => {
            msgs.push(ValidateMessage {
                severity: "ok".into(),
                code: "V010".into(),
                message: format!("adapter.{name}: iceberg"),
                file: None,
                field: None,
            });
        }
        other => {
            // Catchall: types the registry knows how to construct but
            // for which `validate_adapter` has no per-type credential
            // checks (V011-V016) emit a generic V010 ok rather than a
            // cosmetic V017. Genuinely unrecognised types still warn.
            // Driving this off `AdapterRegistry::is_known` keeps V017
            // drift-proof against future adapter additions — adding a
            // new dispatch arm in `registry.rs` is enough.
            if crate::registry::AdapterRegistry::is_known(other) {
                msgs.push(ValidateMessage {
                    severity: "ok".into(),
                    code: "V010".into(),
                    message: format!("adapter.{name}: {other}"),
                    file: None,
                    field: None,
                });
            } else {
                // Unknown adapter types are a hard error, not a cosmetic
                // warning: `rocky run` rejects them outright (registry.rs
                // `from_config` bails), so `rocky validate` must agree and
                // set `valid = false`. Reuse the same supported-types list
                // and `did_you_mean` suggestion the runtime error uses.
                use crate::error_reporter::{self, KNOWN_ADAPTER_TYPES};
                let mut message = format!(
                    "adapter.{name}: unknown type '{other}'. Supported: {}",
                    KNOWN_ADAPTER_TYPES.join(", "),
                );
                if let Some(suggestion) = error_reporter::did_you_mean(other, KNOWN_ADAPTER_TYPES) {
                    message.push_str(&format!(". Did you mean '{suggestion}'?"));
                }
                ok = false;
                msgs.push(ValidateMessage {
                    severity: "error".into(),
                    code: "V017".into(),
                    message,
                    file: None,
                    field: Some(format!("adapter.{name}.type")),
                });
            }
        }
    }

    // V059: `extension_directory` and `offline` are DuckDB settings. On any
    // other adapter type nothing reads them, so a project that relies on
    // `offline = true` to keep a run off the network is not protected.
    if adapter.adapter_type != "duckdb" {
        for (key, set) in [
            ("extension_directory", adapter.extension_directory.is_some()),
            ("offline", adapter.offline),
        ] {
            if set {
                msgs.push(ValidateMessage {
                    severity: "warn".into(),
                    code: "V059".into(),
                    message: format!(
                        "adapter.{name}: `{key}` is set on a '{}' adapter. Only `type = \"duckdb\"` adapters read it, so it has no effect here. Remove it, or move it to the DuckDB adapter.",
                        adapter.adapter_type
                    ),
                    file: None,
                    field: Some(format!("adapter.{name}.{key}")),
                });
            }
        }
    }

    (ok, msgs)
}

/// Warnings for check/strategy config a pipeline's runner will not act on.
/// Driven by [`PipelineConfig::executed_check_kinds`] (the shared source of
/// truth) so the lint can never claim a check runs that the runner skips.
fn inert_config_messages(
    name: &str,
    pc: &rocky_core::config::PipelineConfig,
) -> Vec<ValidateMessage> {
    let mut msgs = Vec::new();

    // Configured checks the runner for this pipeline type never executes.
    let executed = pc.executed_check_kinds();
    for kind in pc.checks().configured_explicit_kinds() {
        if !executed.contains(&kind) {
            let field = check_kind_field(kind);
            msgs.push(ValidateMessage {
                severity: "warn".into(),
                code: "V034".into(),
                message: format!(
                    "pipeline.{name}: checks.{field} is configured but a {} pipeline does not execute it — the check never runs (no-op). Move it to a pipeline type that runs it, or remove it.",
                    pc.pipeline_type_str()
                ),
                file: None,
                field: Some(format!("pipeline.{name}.checks.{field}")),
            });
        }
    }

    // A replication strategy typo parses cleanly and silently falls back to
    // full_refresh at run time — surface it at both the pipeline level and in
    // each `[[table_overrides]]` (the override flows through the same fallback).
    if let Some(repl) = pc.as_replication() {
        let recognized =
            |s: &str| rocky_core::config::RECOGNIZED_REPLICATION_STRATEGIES.contains(&s);
        let unrecognized = |strategy: &str, field: String| ValidateMessage {
            severity: "warn".into(),
            code: "V035".into(),
            message: format!(
                "pipeline.{name}: strategy \"{strategy}\" is not a recognized replication strategy and will silently fall back to full_refresh at run time. Recognized: {}.",
                rocky_core::config::RECOGNIZED_REPLICATION_STRATEGIES.join(", ")
            ),
            file: None,
            field: Some(field),
        };
        if !recognized(&repl.strategy) {
            msgs.push(unrecognized(
                &repl.strategy,
                format!("pipeline.{name}.strategy"),
            ));
        }
        for (i, ov) in repl.table_overrides.iter().enumerate() {
            if let Some(s) = ov.strategy.as_deref()
                && !recognized(s)
            {
                msgs.push(unrecognized(
                    s,
                    format!("pipeline.{name}.table_overrides[{i}].strategy"),
                ));
            }
        }
    }

    msgs
}

/// **V069** — the rerun-safety class of a scheduled pipeline: `rerun_safe`, or
/// `not_rerun_safe` with the reason. Informational (`ok`): it never fails
/// validation. Pipelines without a `[schedule]` block get no message.
fn rerun_safety_message(
    name: &str,
    pc: &rocky_core::config::PipelineConfig,
    cfg: &rocky_core::config::RockyConfig,
    config_path: &Path,
) -> Option<ValidateMessage> {
    use rocky_core::hooks::HookRegistry;
    use rocky_core::rerun_safety::{RerunSafety, TargetWarehouse, classify_pipeline, with_hooks};

    pc.schedule()?;
    let target = TargetWarehouse::from_adapter(cfg.adapters.get(pc.target_adapter()));
    let writes = resolve_rerun_writes(pc, cfg, config_path);
    let class = with_hooks(
        classify_pipeline(pc, &target, &writes),
        HookRegistry::from_config(&cfg.hooks).total_hook_count(),
    );
    let message = match &class {
        RerunSafety::Safe => format!("pipeline.{name}: {}", class.class_name()),
        RerunSafety::NotSafe { reason } => {
            format!("pipeline.{name}: {} ({reason})", class.class_name())
        }
    };
    Some(ValidateMessage {
        severity: "ok".into(),
        code: "V069".into(),
        message,
        file: None,
        field: Some(format!("pipeline.{name}.schedule")),
    })
}

/// What a transformation pipeline builds, for [`rerun_safety_message`]: the
/// models of this pipeline's own `models` glob, with the project functions
/// each calls and whether it sets `[governance.tags]`. Every other pipeline
/// type resolves nothing: the classifier needs no more than its config.
///
/// This loads the models a second time. `validate_inner` loads them once more
/// after the pipeline loop, but it flattens and deduplicates every pipeline's
/// selection into one list, so it cannot tell which models belong to which
/// pipeline. Reusing it would need a per-pipeline load there first.
fn resolve_rerun_writes(
    pc: &rocky_core::config::PipelineConfig,
    cfg: &rocky_core::config::RockyConfig,
    config_path: &Path,
) -> rocky_core::rerun_safety::ResolvedWrites {
    use rocky_core::config::PipelineConfig;
    use rocky_core::rerun_safety::{ResolvedModel, ResolvedWrites};

    match pc {
        PipelineConfig::Transformation(pipeline) => {
            let dir = match crate::models_loader::locate_models_dir(&pipeline.models, config_path) {
                Ok(crate::models_loader::ModelsDir::Present(dir)) => dir,
                Ok(crate::models_loader::ModelsDir::Absent(_)) => {
                    return ResolvedWrites::Unresolved {
                        reason: "the models directory is missing".to_string(),
                    };
                }
                Err(e) => {
                    return ResolvedWrites::Unresolved {
                        reason: format!("the models directory cannot be read: {e:#}"),
                    };
                }
            };
            let glob = crate::models_loader::resolved_models_glob(&pipeline.models, config_path);
            match crate::models_loader::load_project_models_matching(
                &dir,
                &glob,
                Some(&cfg.freshness),
            ) {
                Ok(mut models) => {
                    // A run substitutes `@var()` into each model's SQL before
                    // it finds the functions the model calls, so a call written
                    // as `@var(f, name)(x)` is hidden from the raw text. Apply
                    // the substitution of a run with no `--var` (the inline
                    // defaults), which is what the scheduler starts. A variable it cannot resolve means the scan
                    // cannot see the SQL a run executes, so fail closed.
                    let diagnostics = rocky_compiler::compile::substitute_run_vars_into_models(
                        &mut models,
                        &rocky_core::run_vars::RunVars::new(),
                    );
                    if let Some(model) = models.iter().find(|m| {
                        m.sql.contains("@var(")
                            || diagnostics.iter().any(|d| d.model == m.config.name)
                    }) {
                        return ResolvedWrites::Unresolved {
                            reason: format!(
                                "model '{}' leaves an `@var(` in its SQL that the run does not substitute (a required var with no default, or one inside a comment); V069 cannot see what it hides",
                                model.config.name
                            ),
                        };
                    }
                    let (functions, _) = rocky_compiler::udf::load_for_models_dir(&dir);
                    let target_dialects = super::compile::target_dialects(Some(cfg), config_path);
                    ResolvedWrites::Models(
                        models
                            .iter()
                            .map(|model| ResolvedModel {
                                name: model.config.name.clone(),
                                strategy: model.to_model_ir().materialization,
                                calls_functions: rocky_compiler::udf::model_calls(
                                    &model.sql,
                                    &functions,
                                    target_dialects.parse_dialect(&model.config.name),
                                )
                                .into_iter()
                                .collect(),
                                has_governance_tags: !model.config.governance.tags.is_empty(),
                            })
                            .collect(),
                    )
                }
                Err(e) => ResolvedWrites::Unresolved {
                    reason: format!("the models cannot be loaded: {e:#}"),
                },
            }
        }
        PipelineConfig::Replication(_)
        | PipelineConfig::Quality(_)
        | PipelineConfig::Snapshot(_)
        | PipelineConfig::Load(_) => ResolvedWrites::NotNeeded,
    }
}

/// Validation for a pipeline's optional `[schedule]` block (native demand
/// reconciliation). Core validity is driven by the reconciler's own
/// [`resolve_schedule`](rocky_core::schedule::resolve_schedule) so `rocky
/// validate` and `rocky tick` never disagree on what is invalid; the remaining
/// checks catch unknown `after` targets and inert blocks. (Every pipeline type
/// now persists a `RunRecord`, so the former run-record persistence-gap warning
/// no longer applies.)
fn schedule_messages(
    name: &str,
    pc: &rocky_core::config::PipelineConfig,
    cfg: &rocky_core::config::RockyConfig,
) -> Vec<ValidateMessage> {
    use rocky_core::schedule::{ScheduleConfigError, resolve_schedule};

    let Some(sched) = pc.schedule() else {
        return Vec::new();
    };
    let field = format!("pipeline.{name}.schedule");

    // Load pipelines are not yet schedulable: a load re-ingests every discovered
    // file on each run (it is not incremental — the loaded-file ledger is written
    // but never consulted to skip), so scheduling it would duplicate data on
    // every occurrence. Gate it here; the reconciler also skips load pipelines
    // defensively. (Native scheduling of load is a deliberate follow-up.)
    if pc.as_load().is_some() {
        return vec![ValidateMessage {
            severity: "error".into(),
            code: "V044".into(),
            message: format!(
                "pipeline.{name}: [schedule] is not yet supported on load pipelines — a load \
                 re-ingests every discovered file on each run (it is not incremental), so \
                 scheduling it would duplicate data. Supported pipeline types: replication, \
                 transformation, quality, snapshot."
            ),
            file: None,
            field: Some(field),
        }];
    }

    let mut msgs = Vec::new();

    // Core validity — the same resolution the reconciler runs. Reports the first
    // blocking error found.
    if let Err(e) = resolve_schedule(
        name,
        sched,
        &cfg.schedule.timezone,
        &[],
        cfg.freshness.budget_seconds(),
    ) {
        let (code, message) = match e {
            ScheduleConfigError::BadCron(expr) => (
                "V036",
                format!(
                    "pipeline.{name}: schedule.cron \"{expr}\" is not a valid cron expression."
                ),
            ),
            ScheduleConfigError::BadTimezone(tz) => (
                "V036",
                format!(
                    "pipeline.{name}: schedule.timezone \"{tz}\" is not a known IANA timezone name."
                ),
            ),
            ScheduleConfigError::BadCatchup(v) if v == "all" => (
                "V037",
                format!(
                    "pipeline.{name}: schedule.catchup = \"all\" is not supported — Rocky runs are watermark-driven, not windowed, so replaying every missed occurrence is pure cost. Use \"latest\" (default: one run at the most recent missed occurrence) or \"skip\"."
                ),
            ),
            ScheduleConfigError::BadCatchup(v) => (
                "V037",
                format!(
                    "pipeline.{name}: schedule.catchup \"{v}\" is invalid — expected \"latest\" or \"skip\"."
                ),
            ),
            ScheduleConfigError::FreshnessNoBudget => (
                "V038",
                format!(
                    "pipeline.{name}: schedule.freshness = true but no freshness budget resolves — set warn_after or error_after in the project [freshness] block or in a model [freshness] block."
                ),
            ),
        };
        msgs.push(ValidateMessage {
            severity: "error".into(),
            code: code.into(),
            message,
            file: None,
            field: Some(field.clone()),
        });
    }

    // Unknown `after` targets (V039), and load `after` targets (V045). A load
    // records no run the scheduler can observe (it is gated out of scheduling —
    // V044), so an `after` on a load would evaluate its upstream success as
    // "never ran" and the demand would silently never fire. Reject it here
    // rather than let a downstream pipeline strand.
    for up in &sched.after {
        match cfg.pipelines.get(up) {
            None => msgs.push(ValidateMessage {
                severity: "error".into(),
                code: "V039".into(),
                message: format!(
                    "pipeline.{name}: schedule.after references unknown pipeline \"{up}\"."
                ),
                file: None,
                field: Some(format!("{field}.after")),
            }),
            Some(up_pc) if up_pc.as_load().is_some() => msgs.push(ValidateMessage {
                severity: "error".into(),
                code: "V045".into(),
                message: format!(
                    "pipeline.{name}: schedule.after references load pipeline \"{up}\", but a load \
                     records no run the scheduler can observe, so this demand would never fire. \
                     Load pipelines cannot yet participate in the schedule graph."
                ),
                file: None,
                field: Some(format!("{field}.after")),
            }),
            Some(_) => {}
        }
    }

    // An enabled schedule with no demand source is inert (never scheduled).
    if sched.enabled && sched.cron.is_none() && sched.after.is_empty() && !sched.freshness {
        msgs.push(ValidateMessage {
            severity: "warn".into(),
            code: "V040".into(),
            message: format!(
                "pipeline.{name}: [schedule] declares no cron, after, or freshness — the block is inert and the pipeline is never scheduled. Add a demand source or remove the block."
            ),
            file: None,
            field: Some(field.clone()),
        });
    }

    // (Former V041 run-record persistence-gap and V043 per-model-freshness
    // warnings removed: every pipeline type now persists a `RunRecord`, and the
    // `rocky tick` reconciler now resolves per-model `max_lag_seconds` budgets —
    // both limitations they warned about are closed.)

    msgs
}

/// Validates the schedule `after` graph is acyclic — a mutual `after` would make
/// the reconciler refuse to run rather than pick an ambiguous order. Only edges
/// to existing pipelines are considered (unknown targets are the V039 error).
fn validate_schedule_dag(cfg: &rocky_core::config::RockyConfig, out: &mut ValidateOutput) {
    let names: std::collections::HashSet<&str> = cfg.pipelines.keys().map(String::as_str).collect();
    let mut has_after = false;
    let dag_nodes: Vec<rocky_ir::dag::DagNode> = cfg
        .pipelines
        .iter()
        .map(|(name, pc)| {
            let after: Vec<String> = pc
                .schedule()
                .map(|s| {
                    s.after
                        .iter()
                        .filter(|u| names.contains(u.as_str()))
                        .cloned()
                        .collect()
                })
                .unwrap_or_default();
            if !after.is_empty() {
                has_after = true;
            }
            rocky_ir::dag::DagNode {
                name: name.clone(),
                depends_on: after,
            }
        })
        .collect();
    if !has_after {
        return;
    }
    if let Err(e) = rocky_ir::dag::topological_sort(&dag_nodes) {
        out.push(ValidateMessage {
            severity: "error".into(),
            code: "V042".into(),
            message: format!(
                "schedule.after graph has a cycle — a pipeline cannot run after itself, transitively ({e})."
            ),
            file: None,
            field: None,
        });
    }
}

/// The retention below which `rocky validate` warns about product budgets.
/// The current month needs up to 32 days of history (31 days and the day
/// before the month that the scan reaches back to); 62 also keeps most of
/// the month before it.
const PRODUCT_BUDGET_MIN_HISTORY_DAYS: u32 = 62;

/// Warnings for `[product_budget.<name>]`:
///
/// - **V065** (warn) — the key names no product: there is no
///   `products/<name>.toml`, so the budget is never checked. A spec that
///   exists but does not parse is reported by V051 instead.
/// - **V066** (warn) — state retention sweeps run history younger than
///   [`PRODUCT_BUDGET_MIN_HISTORY_DAYS`] days, so part of the month can be
///   gone and every budget reads `not_evaluated`.
fn validate_product_budgets(
    cfg: &rocky_core::config::RockyConfig,
    config_path: &Path,
    out: &mut ValidateOutput,
) {
    if cfg.product_budget.is_empty() {
        return;
    }
    let products_dir = crate::commands::product::product_command_root(config_path).join("products");
    let names: std::collections::BTreeSet<String> = std::fs::read_dir(&products_dir)
        .map(|entries| {
            entries
                .flatten()
                .map(|entry| entry.path())
                .filter(|path| path.extension().is_some_and(|ext| ext == "toml"))
                .filter_map(|path| {
                    path.file_stem()
                        .map(|stem| stem.to_string_lossy().into_owned())
                })
                .collect()
        })
        .unwrap_or_default();
    for product in cfg.product_budget.keys() {
        if names.contains(product) {
            continue;
        }
        out.push(ValidateMessage {
            severity: "warn".into(),
            code: "V065".into(),
            message: format!(
                "[product_budget.{product}] names no product: there is no \
                 products/{product}.toml, so this budget is never checked"
            ),
            file: Some(config_path.display().to_string()),
            field: Some(format!("product_budget.{product}")),
        });
    }
    let retention = &cfg.state.retention;
    if retention.applies_to_domain(rocky_core::retention::StateRetentionDomain::History)
        && retention.max_age_days < PRODUCT_BUDGET_MIN_HISTORY_DAYS
    {
        out.push(ValidateMessage {
            severity: "warn".into(),
            code: "V066".into(),
            message: format!(
                "[product_budget] is set, but [state.retention] max_age_days = {} sweeps run \
                 history a monthly budget needs; budgets will read not_evaluated for part of \
                 each month. Set max_age_days to {PRODUCT_BUDGET_MIN_HISTORY_DAYS} or more.",
                retention.max_age_days
            ),
            file: Some(config_path.display().to_string()),
            field: Some("state.retention.max_age_days".into()),
        });
    }
}

/// V064: two replication pipelines with `sync.trigger = true` on the same
/// discovery adapter, with `schema_pattern` prefixes where one starts with the
/// other, can select the same connector. `rocky run --dag` runs each pipeline
/// as its own sub-run, so each one sends its own request for that connector.
/// Rocky keeps no per-DAG record of the requests, so the second request finds
/// the first sync running, waits it out, and then starts one more. A warning:
/// the owner may want both, but it costs vendor compute twice.
fn validate_shared_sync_triggers(cfg: &rocky_core::config::RockyConfig, out: &mut ValidateOutput) {
    let triggering: Vec<(&String, &str, &str)> = cfg
        .pipelines
        .iter()
        .filter_map(|(name, pc)| {
            let rocky_core::config::PipelineConfig::Replication(p) = pc else {
                return None;
            };
            let disc = p.source.discovery.as_ref()?;
            disc.sync.as_ref().is_some_and(|s| s.trigger).then_some((
                name,
                disc.adapter.as_str(),
                p.source.schema_pattern.prefix.as_str(),
            ))
        })
        .collect();
    for (i, (first, adapter, first_prefix)) in triggering.iter().enumerate() {
        for (second, other_adapter, second_prefix) in &triggering[i + 1..] {
            if adapter != other_adapter
                || !(first_prefix.starts_with(second_prefix)
                    || second_prefix.starts_with(first_prefix))
            {
                continue;
            }
            out.push(ValidateMessage {
                severity: "warn".into(),
                code: "V064".into(),
                message: format!(
                    "pipeline.{first} and pipeline.{second} both set sync.trigger = true on \
                     discovery adapter '{adapter}' with overlapping schema_pattern prefixes \
                     ('{first_prefix}', '{second_prefix}'). A connector both select gets one \
                     sync request from each pipeline in `rocky run --dag`, and pays the vendor \
                     for two syncs. Set trigger = true on one of them, or keep the prefixes \
                     apart."
                ),
                file: None,
                field: Some(format!("pipeline.{second}.source.discovery.sync.trigger")),
            });
        }
    }
}

/// The `[checks]` sub-field name for a [`CheckKind`], used to point the
/// inert-config warning at the offending key.
fn check_kind_field(kind: rocky_core::checks::CheckKind) -> &'static str {
    use rocky_core::checks::CheckKind;
    match kind {
        CheckKind::RowCount => "row_count",
        CheckKind::ColumnMatch => "column_match",
        CheckKind::Freshness => "freshness",
        CheckKind::NullRate => "null_rate",
        CheckKind::Custom => "custom",
        CheckKind::CrossSourceOverlap => "cross_source_overlap",
        CheckKind::Assertions => "assertions",
        CheckKind::Anomaly => "anomaly_threshold_pct",
    }
}

fn validate_replication_pipeline(
    name: &str,
    pipeline: &rocky_core::config::ReplicationPipelineConfig,
    cfg: &rocky_core::config::RockyConfig,
) -> (bool, Vec<ValidateMessage>) {
    let mut msgs = Vec::new();
    let mut ok = true;

    // Validate schema pattern
    let pattern_result = pipeline.schema_pattern();
    match &pattern_result {
        Ok(_) => msgs.push(ValidateMessage {
            severity: "ok".into(),
            code: "V021".into(),
            message: format!("pipeline.{name}: schema pattern parseable"),
            file: None,
            field: None,
        }),
        Err(e) => {
            ok = false;
            msgs.push(ValidateMessage {
                severity: "error".into(),
                code: "V021".into(),
                message: format!("pipeline.{name}: schema pattern error: {e}"),
                file: None,
                field: Some(format!("pipeline.{name}.source.schema_pattern")),
            });
        }
    }

    // V049: every `{placeholder}` in catalog_template / schema_template must
    // name a component `schema_pattern.components` actually binds.
    // `render_placeholders` (what `resolve_template` uses at run time) passes
    // an unknown placeholder through UNCHANGED rather than rejecting it, so
    // without this check `catalog_template = "{nope}"` reports `valid: true`
    // and the run fails with an invalid-identifier error on the literal,
    // unresolved text "{nope}" — `validate_identifier` rejects `{`/`}`, so
    // the catalog is never created or written to (#2005).
    if let Ok(pattern) = &pattern_result {
        let known: Vec<&str> = pattern
            .components
            .iter()
            .filter_map(|c| match c {
                rocky_core::schema::PatternComponent::Fixed(_) => None,
                rocky_core::schema::PatternComponent::Variable { name }
                | rocky_core::schema::PatternComponent::VariableLength { name }
                | rocky_core::schema::PatternComponent::Terminal { name } => Some(name.as_str()),
            })
            .collect();

        for (field, template) in [
            (
                "catalog_template",
                pipeline.target.catalog_template.as_str(),
            ),
            ("schema_template", pipeline.target.schema_template.as_str()),
        ] {
            let mut reported = std::collections::HashSet::new();
            for placeholder in rocky_core::schema::template_placeholder_names(template) {
                if !known.contains(&placeholder.as_str()) && reported.insert(placeholder.clone()) {
                    ok = false;
                    msgs.push(ValidateMessage {
                        severity: "error".into(),
                        code: "V049".into(),
                        message: format!(
                            "pipeline.{name}: target.{field} references unknown placeholder \
                             '{{{placeholder}}}' — known components from \
                             source.schema_pattern.components: {}",
                            if known.is_empty() {
                                "(none)".to_string()
                            } else {
                                known.join(", ")
                            }
                        ),
                        file: None,
                        field: Some(format!("pipeline.{name}.target.{field}")),
                    });
                }
            }
        }
    }

    // V056 (#2152 review): a `{placeholder}` with no closing `}` — e.g.
    // `catalog_template = "{source"` — is silently copied through as
    // literal text by the same scanner V049 relies on
    // (`template_placeholder_names` reports NO name for it), so a typo'd
    // brace otherwise reads as "no placeholder at all" rather than the
    // malformed template it is. Runs regardless of whether the schema
    // pattern itself parsed, since this is a purely textual check on the
    // template strings.
    for (field, template) in [
        (
            "catalog_template",
            pipeline.target.catalog_template.as_str(),
        ),
        ("schema_template", pipeline.target.schema_template.as_str()),
    ] {
        if rocky_core::schema::has_unclosed_placeholder_brace(template) {
            msgs.push(ValidateMessage {
                severity: "warn".into(),
                code: "V056".into(),
                message: format!(
                    "pipeline.{name}: target.{field} = '{template}' has an unmatched '{{' — a \
                     placeholder must be closed with '}}', e.g. '{{name}}'. The stray brace is \
                     treated as literal text at run time."
                ),
                file: None,
                field: Some(format!("pipeline.{name}.target.{field}")),
            });
        }
    }

    // Check adapter references
    if !cfg.adapters.contains_key(&pipeline.source.adapter) {
        ok = false;
        msgs.push(ValidateMessage {
            severity: "error".into(),
            code: "V022".into(),
            message: format!(
                "pipeline.{name}: source adapter '{}' not found in [adapter]",
                pipeline.source.adapter
            ),
            file: None,
            field: Some(format!("pipeline.{name}.source.adapter")),
        });
    }
    if !cfg.adapters.contains_key(&pipeline.target.adapter) {
        ok = false;
        msgs.push(ValidateMessage {
            severity: "error".into(),
            code: "V023".into(),
            message: format!(
                "pipeline.{name}: target adapter '{}' not found in [adapter]",
                pipeline.target.adapter
            ),
            file: None,
            field: Some(format!("pipeline.{name}.target.adapter")),
        });
    }
    if let Some(ref disc) = pipeline.source.discovery
        && !cfg.adapters.contains_key(&disc.adapter)
    {
        ok = false;
        msgs.push(ValidateMessage {
            severity: "error".into(),
            code: "V024".into(),
            message: format!(
                "pipeline.{name}: discovery adapter '{}' not found in [adapter]",
                disc.adapter
            ),
            file: None,
            field: Some(format!("pipeline.{name}.source.discovery.adapter")),
        });
    }

    // V054: a DuckDB discovery adapter with no `path` runs discovery against
    // an in-memory database — it finds nothing, silently (the discover step
    // just returns empty). `AdapterConfig::path`'s own doc comment already
    // says a persistent path is required when the adapter also serves as a
    // discovery source; nothing enforced it (#2005). A warning, not an
    // error: a compile-only project (a POC whose `run.sh` calls `validate`
    // but never `run`, so discovery never actually executes) legitimately
    // has no reason to set `path`, and an error here would break every such
    // project's script and CI for a discovery that never happens. Only
    // checked when the discovery adapter resolved (V024 above already
    // reports an unknown one — no need to double-report).
    //
    // An absent `path` key AND an explicit `path = ":memory:"` (or `""`)
    // are the same case: `catalog_name_for_path` treats both as DuckDB's
    // own in-memory special case, so this check must too — otherwise an
    // adapter that spells out `:memory:` explicitly would silently escape
    // the warning that an equivalent unset `path` correctly triggers.
    if let Some(ref disc) = pipeline.source.discovery
        && let Some(disc_adapter) = cfg.adapters.get(&disc.adapter)
        && disc_adapter.adapter_type == "duckdb"
        && disc_adapter
            .path
            .expose_opt()
            .is_none_or(|p| p.is_empty() || p == ":memory:")
    {
        msgs.push(ValidateMessage {
            severity: "warn".into(),
            code: "V054".into(),
            message: format!(
                "pipeline.{name}: discovery adapter '{}' is a DuckDB adapter with no `path` — \
                 discovery runs against an in-memory database and silently finds nothing. Set \
                 `path` on [adapter.{}] to a persistent file.",
                disc.adapter, disc.adapter
            ),
            file: None,
            field: Some(format!("adapter.{}.path", disc.adapter)),
        });
    }

    // V063: a pipeline that starts a vendor sync (`trigger = true`) and also
    // runs on a cron starts one sync, and pays the vendor for it, at every
    // tick. A warning, not an error: it can be what the owner wants.
    if let Some(ref disc) = pipeline.source.discovery
        && disc.sync.as_ref().is_some_and(|s| s.trigger)
        && pipeline
            .schedule
            .as_ref()
            .is_some_and(|sched| sched.enabled && sched.cron.is_some())
    {
        msgs.push(ValidateMessage {
            severity: "warn".into(),
            code: "V063".into(),
            message: format!(
                "pipeline.{name}: sync.trigger = true with a [schedule] cron starts a vendor \
                 sync, and spends vendor compute, at every cron tick. Check that the cron \
                 interval is what you want to pay for, or use wait = true alone."
            ),
            file: None,
            field: Some(format!("pipeline.{name}.source.discovery.sync.trigger")),
        });
    }

    // V058: a manual discovery adapter discovers only the schemas it lists,
    // and `plan` / `run` then keep only the ones `schema_pattern` parses:
    // the prefix must match (case-sensitively) and the rest must split into
    // the declared components. A schema that fails either is skipped
    // silently, so when none parses, plan and run find no table (#1994).
    // Uses the same `SchemaPattern::parse` the executing paths use, so the
    // warning and the plan cannot disagree. A warning, like V054: the config
    // is loadable, it just plans nothing. An empty list is already the V057
    // error, so it is not re-reported.
    if let Ok(pattern) = &pattern_result
        && let Some(ref disc) = pipeline.source.discovery
        && let Some(disc_adapter) = cfg.adapters.get(&disc.adapter)
        && disc_adapter.adapter_type == "manual"
        && !disc_adapter.schemas.is_empty()
        && !disc_adapter
            .schemas
            .iter()
            .any(|schema| pattern.parse(&schema.name).is_ok())
    {
        msgs.push(ValidateMessage {
            severity: "warn".into(),
            code: "V058".into(),
            message: format!(
                "pipeline.{name}: no schema listed on manual discovery adapter '{}' matches the \
                 schema_pattern (prefix '{}', components {:?}; the prefix match is \
                 case-sensitive), so plan and run find no table. Rename a schema in \
                 [[adapter.{}.schemas]] or change the pattern.",
                disc.adapter,
                pattern.prefix,
                pipeline.source.schema_pattern.components,
                disc.adapter
            ),
            file: None,
            field: Some(format!("adapter.{}.schemas", disc.adapter)),
        });
    }

    // V055: for a DuckDB target WITH a `path`, a literal (no placeholder)
    // catalog_template that disagrees with the catalog name DuckDB actually
    // assigns the file is a warning — `rocky run` fails with "Catalog Error:
    // Catalog with name '<template>' does not exist!" (#2005). A warning,
    // not an error: DuckDB itself doesn't reject the config, only the run.
    if let Some(msg) = duckdb_catalog_template_mismatch(name, pipeline, cfg) {
        msgs.push(msg);
    }

    msgs.push(ValidateMessage {
        severity: "ok".into(),
        code: "V020".into(),
        message: format!(
            "pipeline.{name}: replication / {} -> {} / {}",
            pipeline.strategy, pipeline.target.catalog_template, pipeline.target.schema_template,
        ),
        file: None,
        field: None,
    });

    (ok, msgs)
}

/// Warns when a DuckDB target adapter has a persistent `path` AND
/// `target.catalog_template` is a literal (no `{placeholder}`) that
/// disagrees with the catalog name DuckDB will actually assign that file.
///
/// Only checked for a literal template — one containing a `{placeholder}`
/// resolves to something this function can't predict without the runtime
/// schema-pattern values, and V049 above already validates the placeholder
/// itself.
///
/// Gated on the `duckdb` Cargo feature (default-on) because the derivation
/// this compares against lives in `rocky-duckdb`, itself an optional
/// dependency of this crate — see `#[cfg(feature = "duckdb")]` elsewhere in
/// this file (e.g. `archive.rs`, `compile.rs`) for the same convention.
#[cfg(feature = "duckdb")]
fn duckdb_catalog_template_mismatch(
    name: &str,
    pipeline: &rocky_core::config::ReplicationPipelineConfig,
    cfg: &rocky_core::config::RockyConfig,
) -> Option<ValidateMessage> {
    let target_adapter = cfg.adapters.get(&pipeline.target.adapter)?;
    if target_adapter.adapter_type != "duckdb" {
        return None;
    }
    let shown_path = target_adapter.path.as_ref()?;
    let path = shown_path.expose();
    if !rocky_core::schema::template_placeholder_names(&pipeline.target.catalog_template).is_empty()
    {
        return None;
    }
    let expected = rocky_duckdb::dialect::catalog_name_for_path(path);
    if pipeline.target.catalog_template == expected {
        return None;
    }
    Some(ValidateMessage {
        severity: "warn".into(),
        code: "V055".into(),
        message: format!(
            "pipeline.{name}: target.catalog_template = '{}' but DuckDB names the catalog \
             '{expected}' for adapter.{}'s path '{shown_path}' (the file's base name, or \
             '<name>_db' when that name collides with a reserved catalog) — `rocky run` will \
             fail with a catalog-not-found error unless target.catalog_template matches.",
            pipeline.target.catalog_template, pipeline.target.adapter
        ),
        file: None,
        field: Some(format!("pipeline.{name}.target.catalog_template")),
    })
}

#[cfg(not(feature = "duckdb"))]
fn duckdb_catalog_template_mismatch(
    _name: &str,
    _pipeline: &rocky_core::config::ReplicationPipelineConfig,
    _cfg: &rocky_core::config::RockyConfig,
) -> Option<ValidateMessage> {
    None
}

fn validate_transformation_pipeline(
    name: &str,
    pipeline: &rocky_core::config::TransformationPipelineConfig,
    cfg: &rocky_core::config::RockyConfig,
    config_path: &Path,
) -> (bool, Vec<ValidateMessage>) {
    let mut msgs = Vec::new();
    let mut ok = true;

    // Check target adapter exists
    if !cfg.adapters.contains_key(&pipeline.target.adapter) {
        ok = false;
        msgs.push(ValidateMessage {
            severity: "error".into(),
            code: "V023".into(),
            message: format!(
                "pipeline.{name}: target adapter '{}' not found in [adapter]",
                pipeline.target.adapter
            ),
            file: None,
            field: Some(format!("pipeline.{name}.target.adapter")),
        });
    }

    // Check that the models base directory exists, through the ONE shared
    // derivation. Splitting the glob on `**` alone left `models/*.sql` intact and
    // then probed it as a literal directory, so `validate` warned "does not
    // exist" about a directory that does, and its model-count and DAG checks saw
    // an empty project (#1268).
    match crate::models_loader::locate_models_dir(&pipeline.models, config_path) {
        Ok(crate::models_loader::ModelsDir::Present(_)) => {}
        // `rocky run` fails on a missing models directory unless the pipeline
        // sets `allow_empty_models = true`, so validate reports the same
        // verdict: an error without the key, and nothing with it.
        Ok(crate::models_loader::ModelsDir::Absent(path)) if !pipeline.allow_empty_models => {
            ok = false;
            msgs.push(ValidateMessage {
                severity: "error".into(),
                code: "V025".into(),
                message: format!(
                    "pipeline.{name}: models directory '{}' does not exist. Fix the `models` \
                     glob, or set `allow_empty_models = true` under `[pipeline.{name}]` if \
                     this pipeline has no models on purpose",
                    path.display()
                ),
                file: None,
                field: Some(format!("pipeline.{name}.models")),
            });
        }
        Ok(crate::models_loader::ModelsDir::Absent(_)) => {}
        // A glob resolving outside the project root is a config error, not a
        // missing directory. `run` refuses to execute it and `scope` refuses to
        // resolve managed tables from it; before this, `validate` reported the
        // project healthy and left the operator to discover the refusal at run
        // time.
        Err(e) => {
            ok = false;
            msgs.push(ValidateMessage {
                severity: "error".into(),
                code: "V047".into(),
                message: format!("pipeline.{name}: {e:#}"),
                file: None,
                field: Some(format!("pipeline.{name}.models")),
            });
        }
    }

    msgs.push(ValidateMessage {
        severity: "ok".into(),
        code: "V020".into(),
        message: format!(
            "pipeline.{name}: transformation / models='{}'",
            pipeline.models
        ),
        file: None,
        field: None,
    });

    (ok, msgs)
}

fn validate_quality_pipeline(
    name: &str,
    pipeline: &rocky_core::config::QualityPipelineConfig,
    cfg: &rocky_core::config::RockyConfig,
) -> (bool, Vec<ValidateMessage>) {
    let mut msgs = Vec::new();
    let mut ok = true;

    // Check target adapter exists
    if !cfg.adapters.contains_key(&pipeline.target.adapter) {
        ok = false;
        msgs.push(ValidateMessage {
            severity: "error".into(),
            code: "V023".into(),
            message: format!(
                "pipeline.{name}: target adapter '{}' not found in [adapter]",
                pipeline.target.adapter
            ),
            file: None,
            field: Some(format!("pipeline.{name}.target.adapter")),
        });
    }

    if pipeline.tables.is_empty() {
        msgs.push(ValidateMessage {
            severity: "warn".into(),
            code: "V026".into(),
            message: format!("pipeline.{name}: no tables defined — nothing to check"),
            file: None,
            field: Some(format!("pipeline.{name}.tables")),
        });
    }

    if !pipeline.checks.enabled {
        msgs.push(ValidateMessage {
            severity: "warn".into(),
            code: "V027".into(),
            message: format!(
                "pipeline.{name}: checks.enabled is false — quality pipeline has no effect"
            ),
            file: None,
            field: Some(format!("pipeline.{name}.checks.enabled")),
        });
    }

    msgs.push(ValidateMessage {
        severity: "ok".into(),
        code: "V020".into(),
        message: format!(
            "pipeline.{name}: quality / {} table ref(s)",
            pipeline.tables.len()
        ),
        file: None,
        field: None,
    });

    (ok, msgs)
}

fn validate_snapshot_pipeline(
    name: &str,
    pipeline: &rocky_core::config::SnapshotPipelineConfig,
    cfg: &rocky_core::config::RockyConfig,
) -> (bool, Vec<ValidateMessage>) {
    let mut msgs = Vec::new();
    let mut ok = true;

    // Check source adapter exists
    if !cfg.adapters.contains_key(&pipeline.source.adapter) {
        ok = false;
        msgs.push(ValidateMessage {
            severity: "error".into(),
            code: "V022".into(),
            message: format!(
                "pipeline.{name}: source adapter '{}' not found in [adapter]",
                pipeline.source.adapter
            ),
            file: None,
            field: Some(format!("pipeline.{name}.source.adapter")),
        });
    }

    // Check target adapter exists
    if !cfg.adapters.contains_key(&pipeline.target.adapter) {
        ok = false;
        msgs.push(ValidateMessage {
            severity: "error".into(),
            code: "V023".into(),
            message: format!(
                "pipeline.{name}: target adapter '{}' not found in [adapter]",
                pipeline.target.adapter
            ),
            file: None,
            field: Some(format!("pipeline.{name}.target.adapter")),
        });
    }

    if pipeline.unique_key.is_empty() {
        ok = false;
        msgs.push(ValidateMessage {
            severity: "error".into(),
            code: "V028".into(),
            message: format!("pipeline.{name}: unique_key must not be empty"),
            file: None,
            field: Some(format!("pipeline.{name}.unique_key")),
        });
    }

    msgs.push(ValidateMessage {
        severity: "ok".into(),
        code: "V020".into(),
        message: format!(
            "pipeline.{name}: snapshot / {}.{}.{} -> {}.{}.{}",
            pipeline.source.catalog,
            pipeline.source.schema,
            pipeline.source.table,
            pipeline.target.catalog,
            pipeline.target.schema,
            pipeline.target.table,
        ),
        file: None,
        field: None,
    });

    (ok, msgs)
}

fn validate_load_pipeline(
    name: &str,
    pipeline: &rocky_core::config::LoadPipelineConfig,
    cfg: &rocky_core::config::RockyConfig,
) -> (bool, Vec<ValidateMessage>) {
    let mut msgs = Vec::new();
    let mut ok = true;

    // Check target adapter exists
    if !cfg.adapters.contains_key(&pipeline.target.adapter) {
        ok = false;
        msgs.push(ValidateMessage {
            severity: "error".into(),
            code: "V023".into(),
            message: format!(
                "pipeline.{name}: target adapter '{}' not found in [adapter]",
                pipeline.target.adapter
            ),
            file: None,
            field: Some(format!("pipeline.{name}.target.adapter")),
        });
    }

    if pipeline.source_dir.trim().is_empty() {
        ok = false;
        msgs.push(ValidateMessage {
            severity: "error".into(),
            code: "V048".into(),
            message: format!("pipeline.{name}: source_dir must not be empty"),
            file: None,
            field: Some(format!("pipeline.{name}.source_dir")),
        });
    }

    msgs.push(ValidateMessage {
        severity: "ok".into(),
        code: "V020".into(),
        message: format!(
            "pipeline.{name}: load / {} -> {}.{}.{}",
            pipeline.source_dir,
            pipeline.target.catalog,
            pipeline.target.schema,
            pipeline
                .target
                .table
                .as_deref()
                .unwrap_or("<from file name>"),
        ),
        file: None,
        field: None,
    });

    (ok, msgs)
}

/// Validates the pipeline dependency graph (depends_on references).
///
/// Checks that all referenced pipeline names exist and that the graph is acyclic.
fn validate_pipeline_dag(cfg: &rocky_core::config::RockyConfig, out: &mut ValidateOutput) {
    let pipeline_names: std::collections::HashSet<&str> = cfg
        .pipelines
        .keys()
        .map(std::string::String::as_str)
        .collect();

    let mut has_deps = false;

    // Check all depends_on references exist
    for (name, pc) in &cfg.pipelines {
        for dep in pc.depends_on() {
            has_deps = true;
            if !pipeline_names.contains(dep.as_str()) {
                out.push(ValidateMessage {
                    severity: "error".into(),
                    code: "V029".into(),
                    message: format!(
                        "pipeline.{name}: depends_on references unknown pipeline '{dep}'"
                    ),
                    file: None,
                    field: Some(format!("pipeline.{name}.depends_on")),
                });
                out.valid = false;
            }
        }
    }

    // Check for cycles using the existing DAG module
    if has_deps {
        let dag_nodes: Vec<rocky_ir::dag::DagNode> = cfg
            .pipelines
            .iter()
            .map(|(name, pc)| rocky_ir::dag::DagNode {
                name: name.clone(),
                depends_on: pc.depends_on().to_vec(),
            })
            .collect();

        match rocky_ir::dag::topological_sort(&dag_nodes) {
            Ok(order) => {
                out.push(ValidateMessage {
                    severity: "ok".into(),
                    code: "V030".into(),
                    message: format!(
                        "pipeline dependency graph is acyclic (execution order: {})",
                        order.join(" -> ")
                    ),
                    file: None,
                    field: None,
                });
            }
            Err(rocky_ir::dag::DagError::CyclicDependency { cycle: nodes, .. }) => {
                out.push(ValidateMessage {
                    severity: "error".into(),
                    code: "V030".into(),
                    message: format!(
                        "pipeline dependency cycle detected involving: {}",
                        nodes.join(", ")
                    ),
                    file: None,
                    field: Some("pipeline.*.depends_on".into()),
                });
                out.valid = false;
            }
            Err(e) => {
                out.push(ValidateMessage {
                    severity: "error".into(),
                    code: "V030".into(),
                    message: format!("pipeline dependency graph error: {e}"),
                    file: None,
                    field: Some("pipeline.*.depends_on".into()),
                });
                out.valid = false;
            }
        }
    }
}

/// Lint rules: warn about redundant fields, no-op defaults, and opportunities
/// to simplify the configuration.
fn lint_config(
    cfg: &rocky_core::config::RockyConfig,
    raw: Option<&toml::Value>,
    models: &[rocky_core::models::Model],
    out: &mut ValidateOutput,
) {
    use std::collections::HashMap;

    // L004: [state] backend="local" is the default. Only fires when the KEY
    // is actually present in the document — a config that never writes
    // [state] at all defaults to the exact same value, and telling the
    // author to omit a key they already omitted is not a lint, it's noise
    // (#2005). `raw` is `None` only if re-parsing the raw document failed,
    // which should not happen given the structured parse already succeeded;
    // treated as "can't tell", so the lint stays silent rather than guess.
    let state_backend_present = raw
        .and_then(|v| v.get("state"))
        .and_then(|v| v.get("backend"))
        .is_some();
    if cfg.state.backend == rocky_core::config::StateBackend::Local && state_backend_present {
        out.push(ValidateMessage {
            severity: "lint".into(),
            code: "L004".into(),
            message: "[state] backend='local' is the default — you can omit it".into(),
            file: None,
            field: Some("state.backend".into()),
        });
    }

    // Per-pipeline lint rules (dispatch by pipeline type)
    for (name, pc) in &cfg.pipelines {
        if let Some(pipeline) = pc.as_replication() {
            // Both `[pipeline.<name>]` and `[pipelines.<name>]` spellings are
            // accepted (RockyConfig's `alias`); the bare `[pipeline]`
            // shorthand is already normalized to `pipeline.default` by
            // `parse_rocky_config_raw`, so a plain name lookup covers all
            // three shapes with cfg.pipelines' own keys.
            let raw_governance = raw
                .and_then(|v| v.get("pipeline").or_else(|| v.get("pipelines")))
                .and_then(|v| v.get(name))
                .and_then(|v| v.get("target"))
                .and_then(|v| v.get("governance"));
            let key_present = |key: &str| raw_governance.and_then(|g| g.get(key)).is_some();

            // L006: auto_create_catalogs/schemas = false is the default —
            // only when the document actually sets the key.
            if !pipeline.target.governance.auto_create_catalogs
                && key_present("auto_create_catalogs")
            {
                out.push(ValidateMessage {
                    severity: "lint".into(),
                    code: "L006".into(),
                    message: format!("pipeline.{name}: auto_create_catalogs=false is the default — you can omit it"),
                    file: None,
                    field: Some(format!("pipeline.{name}.target.governance.auto_create_catalogs")),
                });
            }
            if !pipeline.target.governance.auto_create_schemas && key_present("auto_create_schemas")
            {
                out.push(ValidateMessage {
                    severity: "lint".into(),
                    code: "L006".into(),
                    message: format!("pipeline.{name}: auto_create_schemas=false is the default — you can omit it"),
                    file: None,
                    field: Some(format!("pipeline.{name}.target.governance.auto_create_schemas")),
                });
            }
        }
    }

    // L007: single-adapter project repeats adapter name
    if cfg.adapters.len() == 1 {
        let adapter_name = cfg
            .adapters
            .keys()
            .next()
            .expect("len == 1 guarantees one key");
        let mut ref_count = 0usize;
        for pc in cfg.pipelines.values() {
            // Count adapter references across all pipeline types
            if pc.target_adapter() == adapter_name {
                ref_count += 1;
            }
            if let Some(pipeline) = pc.as_replication() {
                if pipeline.source.adapter == *adapter_name {
                    ref_count += 1;
                }
                if let Some(ref disc) = pipeline.source.discovery
                    && disc.adapter == *adapter_name
                {
                    ref_count += 1;
                }
            }
        }
        if ref_count > 1 && adapter_name != "default" {
            out.push(ValidateMessage {
                severity: "lint".into(),
                code: "L007".into(),
                message: format!(
                    "single-adapter project repeats adapter='{adapter_name}' {ref_count} times — consider unnamed [adapter]"
                ),
                file: None,
                field: None,
            });
        }
    }

    // Model-level lint rules
    if models.is_empty() {
        return;
    }

    // L001: name matches filename stem.
    //
    // Both the post-substitution `name` and the raw author-declared
    // `name_declared` must match — otherwise an env-resolved value that
    // happens to coincide with the filename stem (e.g.
    // `name = "${ROCKY_MODEL_NAME:-fct_orders}"` in `fct_orders.toml`)
    // would noisily fire the "you can omit it" lint on an intentional
    // template.
    for model in models {
        let file_stem = std::path::Path::new(&model.file_path)
            .file_stem()
            .and_then(|s| s.to_str())
            .unwrap_or("");
        // `name_declared` is empty when the sidecar omits `name`: then there
        // is nothing to omit.
        if model.config.name == file_stem && model.config.name_declared == file_stem {
            out.push(ValidateMessage {
                severity: "lint".into(),
                code: "L001".into(),
                message: format!(
                    "model '{}' declares name='{}' which matches its filename — you can omit it",
                    model.config.name, model.config.name
                ),
                file: Some(model.file_path.display().to_string()),
                field: Some("name".into()),
            });
        }

        // L002: target.table matches name.
        //
        // Same raw-vs-resolved reasoning as L001 — only fire when the
        // author's declared template also matches, so
        // `table = "${ROCKY_TABLE_OVERRIDE:-customer_facts}"` with
        // `name = "customer_facts"` no longer trips the lint.
        // `target_table_declared` is empty when the sidecar omits
        // `target.table`. A declared table is compared with the declared
        // name, or with the filename stem the omitted name defaults to.
        let name_written = if model.config.name_declared.is_empty() {
            file_stem
        } else {
            model.config.name_declared.as_str()
        };
        if model.config.target.table == model.config.name
            && !model.config.target_table_declared.is_empty()
            && model.config.target_table_declared == name_written
        {
            out.push(ValidateMessage {
                severity: "lint".into(),
                code: "L002".into(),
                message: format!(
                    "model '{}' declares target.table='{}' which matches name — you can omit it",
                    model.config.name, model.config.target.table
                ),
                file: Some(model.file_path.display().to_string()),
                field: Some("target.table".into()),
            });
        }

        // L008: auto-discovered contract (informational)
        if model.contract_path.is_some() {
            out.push(ValidateMessage {
                severity: "lint".into(),
                code: "L008".into(),
                message: format!(
                    "model '{}' has auto-discovered contract from sibling .contract.toml",
                    model.config.name
                ),
                file: model
                    .contract_path
                    .as_ref()
                    .map(|p| p.display().to_string()),
                field: None,
            });
        }
    }

    // L003: models share identical target.catalog and target.schema
    let mut catalog_schema_counts: HashMap<(String, String), Vec<String>> = HashMap::new();
    for model in models {
        let key = (
            model.config.target.catalog.clone(),
            model.config.target.schema.clone(),
        );
        catalog_schema_counts
            .entry(key)
            .or_default()
            .push(model.config.name.clone());
    }
    for ((catalog, schema), model_names) in &catalog_schema_counts {
        if model_names.len() >= 3 {
            out.push(ValidateMessage {
                severity: "lint".into(),
                code: "L003".into(),
                message: format!(
                    "models {} all declare target.catalog='{}' and target.schema='{}' — consider models/_defaults.toml",
                    model_names.join(", "), catalog, schema
                ),
                file: None,
                field: None,
            });
        }
    }
}

/// Line prefix for a message severity in human-readable validate output.
///
/// Errors render with a distinct ` ERR ` prefix (matching `rocky doctor`)
/// so a failed validation is visually distinguishable from a warning —
/// both previously shared the `  !! ` prefix, hiding the difference
/// between a hard failure and an advisory.
fn severity_prefix(severity: &str) -> &'static str {
    match severity {
        "ok" => "  ok ",
        "warn" => "  !! ",
        "error" => " ERR ",
        "lint" => " note",
        _ => "     ",
    }
}

/// Render the structured output as human-readable text (matching today's
/// format for backward compatibility).
fn render_text(output: &ValidateOutput) {
    for msg in &output.messages {
        println!("{} {}", severity_prefix(&msg.severity), msg.message);
    }
    println!();
    println!("Validation complete.");
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;
    use tempfile::NamedTempFile;

    fn validate_toml(toml_str: &str) -> ValidateOutput {
        let mut f = NamedTempFile::new().unwrap();
        f.write_all(toml_str.as_bytes()).unwrap();
        validate_inner(f.path()).unwrap()
    }

    /// A replication pipeline on Fivetran with a sync table and an optional
    /// `[schedule]`. The adapter opts in unless `opt_in` is empty.
    fn trigger_toml(opt_in: &str, sync: &str, schedule: &str) -> String {
        format!(
            r#"
[adapter.wh]
type = "duckdb"
path = "x.db"

[adapter.ft]
type = "fivetran"
kind = "discovery"
destination_id = "d"
api_key = "k"
api_secret = "s"
{opt_in}

[pipeline.raw]
type = "replication"

[pipeline.raw.source]
adapter = "wh"

[pipeline.raw.source.discovery]
adapter = "ft"

{sync}

[pipeline.raw.source.schema_pattern]
prefix = "src__"
separator = "__"
components = ["source"]

[pipeline.raw.target]
adapter = "wh"
catalog_template = "wh"
schema_template = "raw__{{source}}"

{schedule}
"#
        )
    }

    #[test]
    fn trigger_with_a_cron_is_a_v063_warning_not_an_error() {
        let out = validate_toml(&trigger_toml(
            "allow_sync_trigger = true",
            "[pipeline.raw.source.discovery.sync]\nwait = true\ntrigger = true",
            "[pipeline.raw.schedule]\ncron = \"0 * * * *\"",
        ));
        assert!(out.valid, "{:?}", out.messages);
        let hits: Vec<_> = out
            .messages
            .iter()
            .filter(|m| m.code == "V063" && m.severity == "warn")
            .collect();
        assert_eq!(hits.len(), 1, "{:?}", out.messages);
    }

    /// A second replication pipeline on the same `ft` adapter.
    fn second_pipeline(name: &str, prefix: &str, trigger: bool) -> String {
        format!(
            r#"
[pipeline.{name}]
type = "replication"

[pipeline.{name}.source]
adapter = "wh"

[pipeline.{name}.source.discovery]
adapter = "ft"

[pipeline.{name}.source.discovery.sync]
wait = true
trigger = {trigger}

[pipeline.{name}.source.schema_pattern]
prefix = "{prefix}"
separator = "__"
components = ["source"]

[pipeline.{name}.target]
adapter = "wh"
catalog_template = "wh"
schema_template = "{name}__{{source}}"
"#
        )
    }

    #[test]
    fn two_triggering_pipelines_on_overlapping_prefixes_are_a_v064_warning() {
        let base = trigger_toml(
            "allow_sync_trigger = true",
            "[pipeline.raw.source.discovery.sync]\nwait = true\ntrigger = true",
            "",
        );
        let shared = validate_toml(&format!("{base}{}", second_pipeline("more", "src__", true)));
        assert!(shared.valid, "{:?}", shared.messages);
        let hits = shared.messages.iter().filter(|m| m.code == "V064").count();
        assert_eq!(hits, 1, "{:?}", shared.messages);

        let apart = validate_toml(&format!(
            "{base}{}",
            second_pipeline("more", "other__", true)
        ));
        assert!(!apart.messages.iter().any(|m| m.code == "V064"));
        let one_waits = validate_toml(&format!(
            "{base}{}",
            second_pipeline("more", "src__", false)
        ));
        assert!(!one_waits.messages.iter().any(|m| m.code == "V064"));
    }

    #[test]
    fn trigger_without_a_cron_or_a_cron_without_trigger_has_no_v063() {
        let no_cron = validate_toml(&trigger_toml(
            "allow_sync_trigger = true",
            "[pipeline.raw.source.discovery.sync]\nwait = true\ntrigger = true",
            "",
        ));
        assert!(no_cron.valid, "{:?}", no_cron.messages);
        assert!(!no_cron.messages.iter().any(|m| m.code == "V063"));
        let no_trigger = validate_toml(&trigger_toml(
            "allow_sync_trigger = true",
            "[pipeline.raw.source.discovery.sync]\nwait = true",
            "[pipeline.raw.schedule]\ncron = \"0 * * * *\"",
        ));
        assert!(!no_trigger.messages.iter().any(|m| m.code == "V063"));
    }

    #[test]
    fn trigger_without_the_adapter_opt_in_or_without_wait_is_invalid() {
        let no_opt_in = validate_toml(&trigger_toml(
            "",
            "[pipeline.raw.source.discovery.sync]\nwait = true\ntrigger = true",
            "",
        ));
        assert!(!no_opt_in.valid, "{:?}", no_opt_in.messages);
        assert!(
            no_opt_in.messages.iter().any(|m| m
                .message
                .contains("allow_sync_trigger = true on [adapter.ft]")),
            "{:?}",
            no_opt_in.messages
        );
        let no_wait = validate_toml(&trigger_toml(
            "allow_sync_trigger = true",
            "[pipeline.raw.source.discovery.sync]\ntrigger = true",
            "",
        ));
        assert!(!no_wait.valid, "{:?}", no_wait.messages);
        assert!(
            no_wait
                .messages
                .iter()
                .any(|m| m.message.contains("needs wait = true")),
            "{:?}",
            no_wait.messages
        );
    }

    /// The same pipeline on an Airbyte discovery adapter named `ab`.
    fn airbyte_trigger_toml(opt_in: &str, sync: &str) -> String {
        trigger_toml("", sync, "")
            .replace(
                "[adapter.ft]\ntype = \"fivetran\"\nkind = \"discovery\"\ndestination_id = \"d\"\n\
                 api_key = \"k\"\napi_secret = \"s\"\n",
                &format!(
                    "[adapter.ab]\ntype = \"airbyte\"\nkind = \"discovery\"\n\
                     host = \"https://api.airbyte.com\"\ntoken = \"t\"\n{opt_in}\n"
                ),
            )
            .replace("adapter = \"ft\"", "adapter = \"ab\"")
    }

    #[test]
    fn airbyte_wait_and_trigger_with_the_opt_in_are_valid() {
        let toml = airbyte_trigger_toml(
            "allow_sync_trigger = true",
            "[pipeline.raw.source.discovery.sync]\nwait = true\ntrigger = true",
        );
        assert!(toml.contains("type = \"airbyte\"") && !toml.contains("fivetran"));
        let out = validate_toml(&toml);
        assert!(out.valid, "{:?}", out.messages);
        let wait_only = validate_toml(&airbyte_trigger_toml(
            "",
            "[pipeline.raw.source.discovery.sync]\nwait = true",
        ));
        assert!(wait_only.valid, "{:?}", wait_only.messages);
    }

    #[test]
    fn an_airbyte_trigger_without_the_adapter_opt_in_is_invalid() {
        let out = validate_toml(&airbyte_trigger_toml(
            "",
            "[pipeline.raw.source.discovery.sync]\nwait = true\ntrigger = true",
        ));
        assert!(!out.valid, "{:?}", out.messages);
        assert!(
            out.messages.iter().any(|m| m
                .message
                .contains("allow_sync_trigger = true on [adapter.ab]")),
            "{:?}",
            out.messages
        );
    }

    /// #1919: `rocky validate --output json` prints a resolved pipeline
    /// template as `${NAME}`: in the pipeline status and in the V020 message.
    #[test]
    fn validate_prints_a_resolved_template_as_its_placeholder() {
        const SECRET: &str = "rocky1919validatecat";
        // SAFETY: test-only; the variable name is unique to this test.
        unsafe { std::env::set_var("ROCKY_T1919_VALIDATE", SECRET) };
        let out = validate_toml(
            r#"
[adapter]
type = "duckdb"
path = ":memory:"

[pipeline.p]
type = "replication"
strategy = "full_refresh"

[pipeline.p.source.schema_pattern]
prefix = "raw__"
separator = "__"
components = ["source"]

[pipeline.p.target]
adapter = "default"
catalog_template = "${ROCKY_T1919_VALIDATE}"
schema_template = "s__{source}"
"#,
        );
        // SAFETY: as above.
        unsafe { std::env::remove_var("ROCKY_T1919_VALIDATE") };
        assert_eq!(out.pipelines.len(), 1, "PRECONDITION: {:?}", out.messages);
        assert_eq!(out.pipelines[0].catalog_template, "${ROCKY_T1919_VALIDATE}");
        let json = serde_json::to_string(&out).unwrap();
        assert!(!json.contains(SECRET), "leaked: {json}");
        assert!(codes(&out, "V020") == 1, "{:?}", out.messages);
    }

    // ----- the products band (V050–V053) -----

    const MINIMAL_CONFIG: &str = r#"
[adapter.db]
type = "duckdb"
[pipeline.raw]
type = "transformation"
allow_empty_models = true
[pipeline.raw.target]
adapter = "db"
"#;

    const MINIMAL_SPEC: &str = r#"
[product]
name = "NAME"
intent = "x"

[product.source]
tables = ["c.s.t"]

[product.output]
grain = ["id"]
columns = [{ name = "id", type = "Int64", nullable = false }]

[product.trust]
agent = "propose_only"
"#;

    fn project_with_products(specs: &[(&str, &str)]) -> (tempfile::TempDir, ValidateOutput) {
        let dir = tempfile::tempdir().unwrap();
        let config = dir.path().join("rocky.toml");
        std::fs::write(&config, MINIMAL_CONFIG).unwrap();
        std::fs::create_dir_all(dir.path().join("products")).unwrap();
        for (file, contents) in specs {
            std::fs::write(dir.path().join("products").join(file), contents).unwrap();
        }
        let out = validate_inner(&config).unwrap();
        (dir, out)
    }

    fn codes(out: &ValidateOutput, code: &str) -> usize {
        out.messages.iter().filter(|m| m.code == code).count()
    }

    // ----- deprecated freshness spellings (W058) -----

    /// Write a project whose every freshness block uses `old` or `new`
    /// spelling, and validate it.
    fn freshness_project(old: bool) -> (tempfile::TempDir, ValidateOutput) {
        let blocks = if old {
            (
                "expected_lag_seconds = 3600",
                "threshold_seconds = 86400\nseverity = \"warning\"",
                "max_lag_seconds = 7200\nseverity = \"error\"",
                "expected_lag_seconds = 600",
                r#"freshness = { max_lag = "24h", time_column = "id" }"#,
            )
        } else {
            (
                "warn_after = \"1h\"",
                "warn_after = \"1d\"",
                "error_after = \"2h\"",
                "warn_after = \"600s\"",
                r#"freshness = { warn_after = "24h", time_column = "id" }"#,
            )
        };
        freshness_project_with(blocks)
    }

    /// Write a project with these freshness blocks, in order: the project
    /// `[freshness]`, the pipeline check, a model sidecar (also an inline
    /// frontmatter model and a product-generated sidecar), a
    /// `_defaults.toml` and a product spec line. Then validate it.
    fn freshness_project_with(
        (project, check, sidecar, defaults, spec): (&str, &str, &str, &str, &str),
    ) -> (tempfile::TempDir, ValidateOutput) {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        std::fs::write(
            root.join("rocky.toml"),
            format!(
                "[adapter.db]\ntype = \"duckdb\"\n\n[freshness]\n{project}\n\n\
                 [pipeline.raw]\ntype = \"transformation\"\nmodels = \"models/**\"\n\
                 [pipeline.raw.target]\nadapter = \"db\"\n\
                 [pipeline.raw.checks]\nenabled = true\n\
                 [pipeline.raw.checks.freshness]\n{check}\n"
            ),
        )
        .unwrap();
        let models = root.join("models");
        std::fs::create_dir_all(models.join("sub")).unwrap();
        let target = |name: &str| {
            format!(
                "name = \"{name}\"\ntarget = {{ catalog = \"c\", schema = \"s\", table = \"{name}\" }}\n"
            )
        };
        std::fs::write(models.join("own.sql"), "SELECT 1 AS id").unwrap();
        std::fs::write(
            models.join("own.toml"),
            format!("{}\n[freshness]\n{sidecar}\n", target("own")),
        )
        .unwrap();
        // A product-generated sidecar: the spec carries the warning.
        std::fs::write(models.join("gen.sql"), "SELECT 1 AS id").unwrap();
        std::fs::write(
            models.join("gen.toml"),
            format!(
                "# GENERATED from products/alpha.toml (spec x) — edit the spec, not this file.\n{}\n[freshness]\n{sidecar}\n",
                target("gen")
            ),
        )
        .unwrap();
        // An inline `---toml` frontmatter model: no sidecar, the SQL file
        // carries the block.
        std::fs::write(
            models.join("inline.sql"),
            format!(
                "---toml\n{}\n[freshness]\n{sidecar}\n---\nSELECT 1 AS id\n",
                target("inline")
            ),
        )
        .unwrap();
        std::fs::write(models.join("sub").join("child.sql"), "SELECT 1 AS id").unwrap();
        std::fs::write(models.join("sub").join("child.toml"), target("child")).unwrap();
        std::fs::write(
            models.join("sub").join("_defaults.toml"),
            format!("[freshness]\n{defaults}\n"),
        )
        .unwrap();
        std::fs::create_dir_all(root.join("products")).unwrap();
        std::fs::write(
            root.join("products").join("alpha.toml"),
            MINIMAL_SPEC
                .replace("NAME", "alpha")
                .replace("grain = [\"id\"]", &format!("grain = [\"id\"]\n{spec}")),
        )
        .unwrap();
        let out = validate_inner(&root.join("rocky.toml")).unwrap();
        (dir, out)
    }

    #[test]
    fn every_old_freshness_spelling_reports_w058_with_its_replacement() {
        let (_dir, out) = freshness_project(true);
        let w058: Vec<&ValidateMessage> =
            out.messages.iter().filter(|m| m.code == "W058").collect();
        let found = |file_suffix: &str, field: &str, replacement: &str| {
            w058.iter().any(|m| {
                m.severity == "warn"
                    && m.file.as_deref().is_some_and(|f| f.ends_with(file_suffix))
                    && m.field.as_deref() == Some(field)
                    && m.message.contains(replacement)
            })
        };
        assert!(
            found("rocky.toml", "freshness", "warn_after = \"1h\""),
            "{w058:#?}"
        );
        assert!(
            found(
                "rocky.toml",
                "pipeline.raw.checks.freshness",
                "warn_after = \"1d\""
            ),
            "{w058:#?}"
        );
        assert!(
            found("own.toml", "freshness", "error_after = \"2h\""),
            "{w058:#?}"
        );
        assert!(
            found("inline.sql", "freshness", "error_after = \"2h\""),
            "an inline frontmatter model is reported on its SQL file: {w058:#?}"
        );
        assert!(
            found("_defaults.toml", "freshness", "warn_after = \"600s\""),
            "{w058:#?}"
        );
        // The key is named as the file spelled it.
        assert!(
            found("_defaults.toml", "freshness", "`expected_lag_seconds`"),
            "{w058:#?}"
        );
        assert!(
            found("own.toml", "freshness", "`max_lag_seconds` and `severity`"),
            "{w058:#?}"
        );
        assert!(
            found(
                "products/alpha.toml",
                "product.output.freshness",
                "warn_after = \"1d\""
            ),
            "{w058:#?}"
        );
        assert_eq!(w058.len(), 6, "the generated sidecar is skipped: {w058:#?}");
        assert!(
            w058.iter().all(|m| m.message.contains("It still works")),
            "{w058:#?}"
        );
        assert!(
            out.valid,
            "a deprecation never fails validate: {:?}",
            out.messages
        );
    }

    #[test]
    fn the_new_freshness_spelling_reports_no_w058() {
        let (_dir, out) = freshness_project(false);
        assert_eq!(codes(&out, "W058"), 0, "{:?}", out.messages);
        assert!(out.valid, "{:?}", out.messages);
    }

    fn w058_messages(out: &ValidateOutput) -> Vec<&ValidateMessage> {
        out.messages.iter().filter(|m| m.code == "W058").collect()
    }

    #[test]
    fn product_max_lag_with_error_severity_says_the_replacement_grades_differently() {
        let spec = MINIMAL_SPEC.replace("NAME", "alpha").replace(
            "grain = [\"id\"]",
            "grain = [\"id\"]\nfreshness = { max_lag = \"24h\", time_column = \"id\", severity = \"error\" }",
        );
        let (_dir, out) = project_with_products(&[("alpha.toml", &spec)]);
        let w058 = w058_messages(&out);
        assert_eq!(w058.len(), 1, "{w058:#?}");
        let message = &w058[0].message;
        assert!(message.contains("error_after = \"1d\""), "{message}");
        assert!(message.contains("does not behave the same"), "{message}");
        assert!(message.contains("graded this as a warning"), "{message}");
        assert!(!message.contains("it grades the same"), "{message}");

        // Without `severity = "error"` the move is a pure rename.
        let plain = MINIMAL_SPEC.replace("NAME", "alpha").replace(
            "grain = [\"id\"]",
            "grain = [\"id\"]\nfreshness = { max_lag = \"24h\", time_column = \"id\" }",
        );
        let (_dir, out) = project_with_products(&[("alpha.toml", &plain)]);
        let w058 = w058_messages(&out);
        assert_eq!(w058.len(), 1, "{w058:#?}");
        assert!(w058[0].message.contains("it grades the same"), "{w058:#?}");
    }

    #[test]
    fn a_zero_threshold_is_never_offered_an_invalid_replacement() {
        for block in [
            "[freshness]\nexpected_lag_seconds = 0",
            "[freshness]\nexpected_lag_seconds = 0\nseverity = \"error\"",
        ] {
            let dir = tempfile::tempdir().unwrap();
            let config = dir.path().join("rocky.toml");
            std::fs::write(&config, format!("{MINIMAL_CONFIG}\n{block}\n")).unwrap();
            let out = validate_inner(&config).unwrap();
            let w058 = w058_messages(&out);
            assert_eq!(w058.len(), 1, "{block}: {w058:#?}");
            let message = &w058[0].message;
            assert!(!message.contains("0s"), "{block}: {message}");
            assert!(!message.contains("grades the same"), "{block}: {message}");
            assert!(message.contains("zero threshold"), "{block}: {message}");
        }
    }

    #[test]
    fn a_zero_threshold_names_its_level_on_every_path() {
        let (_dir, out) = freshness_project_with((
            "warn_after = \"1h\"",
            // `severity` defaults to `error` on the pipeline check.
            "threshold_seconds = 0",
            "max_lag_seconds = 0",
            "expected_lag_seconds = 0\nseverity = \"error\"",
            r#"freshness = { warn_after = "24h", time_column = "id" }"#,
        ));
        let w058 = w058_messages(&out);
        let message_for = |file_suffix: &str, field: &str| {
            let found: Vec<&str> = w058
                .iter()
                .filter(|m| {
                    m.file.as_deref().is_some_and(|f| f.ends_with(file_suffix))
                        && m.field.as_deref() == Some(field)
                })
                .map(|m| m.message.as_str())
                .collect();
            assert_eq!(found.len(), 1, "{file_suffix} {field}: {w058:#?}");
            found[0]
        };
        for (file, field, level) in [
            ("rocky.toml", "pipeline.raw.checks.freshness", "error_after"),
            ("own.toml", "freshness", "warn_after"),
            ("inline.sql", "freshness", "warn_after"),
            ("_defaults.toml", "freshness", "error_after"),
        ] {
            let message = message_for(file, field);
            assert!(message.contains("zero threshold"), "{file}: {message}");
            assert!(
                message.contains(&format!("`{level} = \"1s\"`")),
                "{file}: {message}"
            );
            assert!(!message.contains("0s"), "{file}: {message}");
            assert!(!message.contains("grades the same"), "{file}: {message}");
        }
        assert_eq!(w058.len(), 4, "{w058:#?}");
    }

    #[test]
    fn products_absent_emits_nothing_from_the_band() {
        let dir = tempfile::tempdir().unwrap();
        let config = dir.path().join("rocky.toml");
        std::fs::write(&config, MINIMAL_CONFIG).unwrap();
        let out = validate_inner(&config).unwrap();
        for code in ["V050", "V051", "V052", "V053"] {
            assert_eq!(codes(&out, code), 0, "{code}");
        }
    }

    #[test]
    fn parsed_products_report_v050_ok() {
        let (_dir, out) = project_with_products(&[
            ("alpha.toml", &MINIMAL_SPEC.replace("NAME", "alpha")),
            ("beta.toml", &MINIMAL_SPEC.replace("NAME", "beta")),
        ]);
        assert_eq!(codes(&out, "V050"), 1);
        assert!(out.valid, "a clean products dir does not fail validate");
    }

    #[test]
    fn an_unparseable_spec_reports_v051_with_the_reject_code() {
        let (_dir, out) = project_with_products(&[(
            "alpha.toml",
            &MINIMAL_SPEC.replace("agent = \"propose_only\"", "agent = \"auto_apply\""),
        )]);
        assert_eq!(codes(&out, "V051"), 1);
        let message = &out
            .messages
            .iter()
            .find(|m| m.code == "V051")
            .expect("V051")
            .message;
        assert!(
            message.contains("trust-not-propose-only"),
            "the parser's stable reject code rides in the message: {message}"
        );
        assert_eq!(
            codes(&out, "V050"),
            0,
            "a failing spec forfeits the ok line"
        );
        assert!(!out.valid);
    }

    #[test]
    fn a_misnamed_spec_reports_v052() {
        let (_dir, out) =
            project_with_products(&[("misnamed.toml", &MINIMAL_SPEC.replace("NAME", "alpha"))]);
        assert_eq!(codes(&out, "V052"), 1);
        assert!(!out.valid);
    }

    #[test]
    fn a_duplicate_output_model_reports_v053() {
        let (_dir, out) = project_with_products(&[
            ("alpha.toml", &MINIMAL_SPEC.replace("NAME", "alpha")),
            (
                "beta.toml",
                &MINIMAL_SPEC
                    .replace("NAME", "beta")
                    .replace("grain = [", "model = \"alpha\"\ngrain = ["),
            ),
        ]);
        assert_eq!(codes(&out, "V053"), 1);
        assert!(!out.valid);
    }

    /// Write a config, then return both what `rocky validate` reports and
    /// whether the executing paths (`load_rocky_config`) accept it.
    ///
    /// The pair is the point: `validate` must not green-light a config that
    /// cannot run, and must not reject one that can.
    fn validate_and_load(toml_str: &str) -> (ValidateOutput, bool) {
        let mut f = NamedTempFile::new().unwrap();
        f.write_all(toml_str.as_bytes()).unwrap();
        let out = validate_inner(f.path()).unwrap();
        let loadable = rocky_core::config::load_rocky_config(f.path()).is_ok();
        (out, loadable)
    }

    /// `rocky validate` ran only the adapter-kind validator, so a config the
    /// shared validation chain rejects — here `[state] freeze_marker_writes`
    /// on a backend with no durable object tier — reported "Config syntax
    /// valid" and exit 0 while every `rocky run` hard-errored on it.
    #[test]
    fn freeze_marker_writes_on_local_backend_is_rejected_v046() {
        let (out, loadable) = validate_and_load(
            r#"
[adapter.db]
type = "duckdb"
[pipeline.raw]
type = "transformation"
[pipeline.raw.target]
adapter = "db"
[state]
backend = "local"
freeze_marker_writes = true
"#,
        );

        assert!(
            !out.valid,
            "a config no run can load must not validate: {:?}",
            out.messages
        );
        let v046: Vec<_> = out
            .messages
            .iter()
            .filter(|m| m.code == "V046" && m.severity == "error")
            .collect();
        assert_eq!(v046.len(), 1, "expected one V046: {:?}", out.messages);
        assert_eq!(
            v046[0].field.as_deref(),
            Some("state.freeze_marker_writes"),
            "the diagnostic must point at the offending key",
        );
        assert!(
            !loadable,
            "the config validate now rejects must be one load_rocky_config already rejected — \
             otherwise this is a new rule, not a bug fix",
        );
    }

    /// #1816. `anomaly_threshold_pct = nan` is refused by the shared chain;
    /// `rocky validate` must report it as an error AND point at the key, not
    /// fall into the field-less wildcard arm of `config_error_diagnostic`.
    #[test]
    fn a_non_finite_anomaly_threshold_is_rejected_v046_at_its_key() {
        let (out, loadable) = validate_and_load(
            r#"
[adapter.db]
type = "duckdb"
[pipeline.dq]
type = "quality"
[pipeline.dq.target]
adapter = "db"
[[pipeline.dq.tables]]
catalog = "main"
schema = "raw"
table = "orders"
[pipeline.dq.checks]
anomaly_threshold_pct = nan
"#,
        );

        assert!(
            !out.valid,
            "a config no run can load must not validate: {:?}",
            out.messages
        );
        let v046: Vec<_> = out
            .messages
            .iter()
            .filter(|m| m.code == "V046" && m.severity == "error")
            .collect();
        assert_eq!(v046.len(), 1, "expected one V046: {:?}", out.messages);
        assert_eq!(
            v046[0].field.as_deref(),
            Some("pipeline.dq.checks.anomaly_threshold_pct"),
            "the diagnostic must point at the offending key",
        );
        assert!(
            v046[0].message.contains("finite") && v046[0].message.contains("set it to 0"),
            "the message names the rule and the off switch: {}",
            v046[0].message
        );
        assert!(
            !loadable,
            "the config validate rejects must be one load_rocky_config already rejected"
        );
    }

    /// A config carrying both an adapter-kind issue and a later-chain issue
    /// surfaces both. The kind diagnostic keeps its V032 code and is emitted
    /// exactly once — the chain now includes the kind validator, so a
    /// leftover separate pass over it would double-report.
    #[test]
    fn kind_and_state_errors_both_surface_exactly_once() {
        let out = validate_toml(
            r#"
[adapter.db]
type = "duckdb"
[adapter.ft]
type = "fivetran"
[pipeline.raw]
type = "transformation"
[pipeline.raw.target]
adapter = "db"
[state]
backend = "local"
freeze_marker_writes = true
"#,
        );

        let v032: Vec<_> = out.messages.iter().filter(|m| m.code == "V032").collect();
        assert_eq!(
            v032.len(),
            1,
            "the kind diagnostic must be emitted exactly once: {:?}",
            out.messages
        );
        assert_eq!(v032[0].field.as_deref(), Some("adapter.ft.kind"));
        assert!(
            out.messages.iter().any(|m| m.code == "V046"),
            "the later-chain error must surface alongside the kind error: {:?}",
            out.messages
        );
        assert!(!out.valid);
    }

    /// The chain must not fire on a config the executing paths accept.
    #[test]
    fn a_loadable_config_emits_no_chain_errors() {
        let (out, loadable) = validate_and_load(
            r#"
[adapter.db]
type = "duckdb"
[pipeline.raw]
type = "transformation"
[pipeline.raw.target]
adapter = "db"
[state]
backend = "s3"
freeze_marker_writes = true
"#,
        );

        assert!(
            loadable,
            "fixture must be loadable for this test to mean anything"
        );
        assert!(
            !out.messages
                .iter()
                .any(|m| ["V032", "V033", "V046"].contains(&m.code.as_str())),
            "no chain diagnostic may fire on a loadable config: {:?}",
            out.messages
        );
    }

    #[test]
    fn schedule_catchup_all_is_rejected_v037() {
        let out = validate_toml(
            r#"
[adapter.db]
type = "duckdb"
[pipeline.raw]
type = "transformation"
[pipeline.raw.target]
adapter = "db"
[pipeline.raw.schedule]
cron = "0 3 * * *"
catchup = "all"
"#,
        );
        let v037: Vec<_> = out
            .messages
            .iter()
            .filter(|m| m.code == "V037" && m.severity == "error")
            .collect();
        assert_eq!(v037.len(), 1, "expected one V037: {:?}", out.messages);
        assert!(v037[0].message.contains("watermark-driven"));
        assert!(!out.valid);
    }

    #[test]
    fn schedule_unknown_after_target_is_v039() {
        let out = validate_toml(
            r#"
[adapter.db]
type = "duckdb"
[pipeline.staging]
type = "transformation"
[pipeline.staging.target]
adapter = "db"
[pipeline.staging.schedule]
after = ["ghost"]
"#,
        );
        assert!(
            out.messages
                .iter()
                .any(|m| m.code == "V039" && m.severity == "error"),
            "{:?}",
            out.messages
        );
        assert!(!out.valid);
    }

    #[test]
    fn schedule_after_cycle_is_v042() {
        let out = validate_toml(
            r#"
[adapter.db]
type = "duckdb"
[pipeline.a]
type = "transformation"
[pipeline.a.target]
adapter = "db"
[pipeline.a.schedule]
after = ["b"]
[pipeline.b]
type = "transformation"
[pipeline.b.target]
adapter = "db"
[pipeline.b.schedule]
after = ["a"]
"#,
        );
        assert!(
            out.messages
                .iter()
                .any(|m| m.code == "V042" && m.severity == "error"),
            "{:?}",
            out.messages
        );
        assert!(!out.valid);
    }

    #[test]
    fn schedule_freshness_without_budget_is_v038() {
        let out = validate_toml(
            r#"
[adapter.db]
type = "duckdb"
[pipeline.raw]
type = "transformation"
[pipeline.raw.target]
adapter = "db"
[pipeline.raw.schedule]
freshness = true
"#,
        );
        assert!(
            out.messages
                .iter()
                .any(|m| m.code == "V038" && m.severity == "error"),
            "{:?}",
            out.messages
        );
        assert!(!out.valid);
    }

    #[test]
    fn schedule_on_load_pipeline_is_rejected_v044() {
        let out = validate_toml(
            r#"
[adapter.db]
type = "duckdb"
[pipeline.ingest]
type = "load"
source_dir = "data/"
[pipeline.ingest.target]
adapter = "db"
catalog = ""
schema = "main"
table = "orders"
[pipeline.ingest.schedule]
cron = "0 3 * * *"
"#,
        );
        assert!(
            out.messages
                .iter()
                .any(|m| m.code == "V044" && m.severity == "error"),
            "a scheduled load pipeline must be rejected with V044: {:?}",
            out.messages
        );
        assert!(!out.valid);
    }

    #[test]
    fn schedule_after_a_load_pipeline_is_rejected_v045() {
        let out = validate_toml(
            r#"
[adapter.db]
type = "duckdb"
[pipeline.ingest]
type = "load"
source_dir = "data/"
[pipeline.ingest.target]
adapter = "db"
catalog = ""
schema = "main"
table = "orders"
[pipeline.stage]
type = "transformation"
[pipeline.stage.target]
adapter = "db"
[pipeline.stage.schedule]
after = ["ingest"]
"#,
        );
        assert!(
            out.messages
                .iter()
                .any(|m| m.code == "V045" && m.severity == "error"),
            "an `after` on a load pipeline must be rejected with V045: {:?}",
            out.messages
        );
        assert!(!out.valid);
    }

    #[test]
    fn load_pipeline_with_unknown_target_adapter_is_rejected_v023() {
        let out = validate_toml(
            r#"
[adapter.db]
type = "duckdb"
[pipeline.ingest]
type = "load"
source_dir = "data/"
[pipeline.ingest.target]
adapter = "typo_not_an_adapter"
catalog = ""
schema = "main"
table = "orders"
"#,
        );
        assert!(
            out.messages
                .iter()
                .any(|m| m.code == "V023" && m.severity == "error"),
            "a load pipeline whose target adapter does not exist must be rejected with V023: {:?}",
            out.messages
        );
        assert!(!out.valid);
    }

    #[test]
    fn load_pipeline_with_known_target_adapter_gets_v020_ok_summary() {
        let out = validate_toml(
            r#"
[adapter.db]
type = "duckdb"
[pipeline.ingest]
type = "load"
source_dir = "data/"
[pipeline.ingest.target]
adapter = "db"
catalog = ""
schema = "main"
table = "orders"
"#,
        );
        assert!(
            out.messages
                .iter()
                .any(|m| m.code == "V020" && m.severity == "ok"),
            "a valid load pipeline must get a V020 ok summary, like every other pipeline type: {:?}",
            out.messages
        );
        assert!(
            !out.messages.iter().any(|m| m.code == "V023"),
            "a load pipeline with a known target adapter must not raise V023: {:?}",
            out.messages
        );
        assert!(out.valid);
    }

    #[test]
    fn load_pipeline_with_empty_source_dir_is_rejected_v048() {
        let out = validate_toml(
            r#"
[adapter.db]
type = "duckdb"
[pipeline.ingest]
type = "load"
source_dir = ""
[pipeline.ingest.target]
adapter = "db"
catalog = ""
schema = "main"
table = "orders"
"#,
        );
        assert!(
            out.messages
                .iter()
                .any(|m| m.code == "V048" && m.severity == "error"),
            "a load pipeline with an empty source_dir must be rejected with V048: {:?}",
            out.messages
        );
        assert!(!out.valid);
    }

    /// A missing models directory is a V025 error, matching `rocky run`,
    /// which now fails on it. The message names the opt-in key.
    #[test]
    fn missing_models_dir_is_a_v025_error() {
        let out = validate_toml(
            r#"
[adapter.db]
type = "duckdb"
[pipeline.raw]
type = "transformation"
[pipeline.raw.target]
adapter = "db"
"#,
        );
        let v025: Vec<_> = out.messages.iter().filter(|m| m.code == "V025").collect();
        assert_eq!(v025.len(), 1, "{:?}", out.messages);
        assert_eq!(v025[0].severity, "error");
        assert!(
            v025[0].message.contains("allow_empty_models = true")
                && v025[0].message.contains("[pipeline.raw]"),
            "the message names the opt-in key: {}",
            v025[0].message
        );
        assert!(!out.valid, "a missing models directory fails validate");
    }

    /// With `allow_empty_models = true` a missing models directory is not
    /// reported, and validate passes.
    #[test]
    fn missing_models_dir_with_the_opt_in_is_valid() {
        let out = validate_toml(
            r#"
[adapter.db]
type = "duckdb"
[pipeline.raw]
type = "transformation"
allow_empty_models = true
[pipeline.raw.target]
adapter = "db"
"#,
        );
        assert!(
            !out.messages.iter().any(|m| m.code == "V025"),
            "{:?}",
            out.messages
        );
        assert!(out.valid, "{:?}", out.messages);
    }

    #[test]
    fn schedule_inert_block_is_v040_warning() {
        let out = validate_toml(
            r#"
[adapter.db]
type = "duckdb"
[pipeline.raw]
type = "transformation"
allow_empty_models = true
[pipeline.raw.target]
adapter = "db"
[pipeline.raw.schedule]
enabled = true
"#,
        );
        assert!(
            out.messages
                .iter()
                .any(|m| m.code == "V040" && m.severity == "warn"),
            "{:?}",
            out.messages
        );
        assert!(out.valid, "inert schedule is a warning, not an error");
    }

    #[test]
    fn schedule_after_quality_type_emits_no_v041() {
        // Quality pipelines now persist a `RunRecord`, so an `after` on one is a
        // real, observable demand — the former persistence-gap (V041) warning no
        // longer applies.
        let out = validate_toml(
            r#"
[adapter.db]
type = "duckdb"
[pipeline.dq]
type = "quality"
[pipeline.dq.target]
adapter = "db"
[pipeline.dq.checks]
enabled = true
[pipeline.staging]
type = "transformation"
allow_empty_models = true
[pipeline.staging.target]
adapter = "db"
[pipeline.staging.schedule]
after = ["dq"]
"#,
        );
        assert!(
            out.messages.iter().all(|m| m.code != "V041"),
            "quality now persists a RunRecord — no V041 gap warning expected: {:?}",
            out.messages
        );
        assert!(out.valid);
    }

    #[test]
    fn schedule_freshness_emits_no_v043_but_still_v038_without_budget() {
        // freshness = true with a project budget: the `rocky tick` reconciler now
        // resolves per-model `max_lag_seconds` budgets, so the former per-model
        // under-fire (V043) warning no longer fires.
        let out = validate_toml(
            r#"
[freshness]
expected_lag_seconds = 3600
[adapter.db]
type = "duckdb"
[pipeline.raw]
type = "transformation"
allow_empty_models = true
[pipeline.raw.target]
adapter = "db"
[pipeline.raw.schedule]
freshness = true
"#,
        );
        assert!(
            out.messages.iter().all(|m| m.code != "V043"),
            "per-model budgets are now wired — no V043 warning expected: {:?}",
            out.messages
        );
        assert!(out.valid);
        // No project budget AND no per-model budget still resolves to nothing →
        // the V038 error (freshness with no budget) is unchanged.
        let out2 = validate_toml(
            r#"
[adapter.db]
type = "duckdb"
[pipeline.raw]
type = "transformation"
allow_empty_models = true
[pipeline.raw.target]
adapter = "db"
[pipeline.raw.schedule]
freshness = true
"#,
        );
        assert!(
            out2.messages
                .iter()
                .any(|m| m.code == "V038" && m.severity == "error"),
            "no budget at all → V038 error: {:?}",
            out2.messages
        );
    }

    #[test]
    fn schedule_valid_config_has_no_schedule_errors() {
        let out = validate_toml(
            r#"
[adapter.db]
type = "duckdb"
[pipeline.raw]
type = "transformation"
[pipeline.raw.target]
adapter = "db"
[pipeline.raw.schedule]
cron = "0 3 * * *"
timezone = "Europe/Lisbon"
[pipeline.staging]
type = "transformation"
[pipeline.staging.target]
adapter = "db"
[pipeline.staging.schedule]
after = ["raw"]
"#,
        );
        let sched_errs: Vec<_> = out
            .messages
            .iter()
            .filter(|m| {
                ["V036", "V037", "V038", "V039", "V040", "V041", "V042"].contains(&m.code.as_str())
                    && m.severity == "error"
            })
            .collect();
        assert!(
            sched_errs.is_empty(),
            "valid schedule should have no errors: {sched_errs:?}"
        );
    }

    #[test]
    fn test_missing_discovery_kind_emits_v032() {
        let out = validate_toml(
            r#"
[adapter.fivetran_main]
type = "fivetran"
destination_id = "d"
api_key = "k"
api_secret = "s"
"#,
        );
        let errors: Vec<_> = out
            .messages
            .iter()
            .filter(|m| m.severity == "error" && m.code == "V032")
            .collect();
        assert_eq!(
            errors.len(),
            1,
            "expected one V032 diagnostic: {:?}",
            out.messages
        );
        assert!(errors[0].message.contains("discovery-only"));
        assert_eq!(
            errors[0].field.as_deref(),
            Some("adapter.fivetran_main.kind")
        );
    }

    #[test]
    fn test_adapter_kind_mismatch_emits_v032() {
        let out = validate_toml(
            r#"
[adapter.db]
type = "databricks"
kind = "discovery"
host = "h"
http_path = "p"
token = "t"
"#,
        );
        let errors: Vec<_> = out
            .messages
            .iter()
            .filter(|m| m.severity == "error" && m.code == "V032")
            .collect();
        assert_eq!(errors.len(), 1);
        assert!(errors[0].message.contains("only supports data"));
    }

    #[test]
    fn test_pipeline_discovery_to_data_only_emits_v033() {
        let out = validate_toml(
            r#"
[adapter.db]
type = "databricks"
host = "h"
http_path = "p"
token = "t"

[pipeline.poc]
type = "replication"
strategy = "full_refresh"

[pipeline.poc.source]
adapter = "db"

[pipeline.poc.source.schema_pattern]
prefix = "raw__"
separator = "__"
components = ["source"]

[pipeline.poc.source.discovery]
adapter = "db"

[pipeline.poc.target]
adapter = "db"
catalog_template = "poc"
schema_template = "demo"
"#,
        );
        let errors: Vec<_> = out
            .messages
            .iter()
            .filter(|m| m.severity == "error" && m.code == "V033")
            .collect();
        assert_eq!(
            errors.len(),
            1,
            "expected one V033 diagnostic: {:?}",
            out.messages
        );
        assert_eq!(
            errors[0].field.as_deref(),
            Some("pipeline.poc.source.discovery.adapter")
        );
    }

    #[test]
    fn duckdb_settings_on_another_adapter_type_warn_v059() {
        let out = validate_toml(
            "[adapter.default]\ntype = \"duckdb\"\noffline = true\n\n\
             [adapter.wh]\ntype = \"databricks\"\nhost = \"h\"\nhttp_path = \"/p\"\n\
             token = \"t\"\nextension_directory = \"/x\"\noffline = true\n\n\
             [pipeline.p]\ntype = \"replication\"\nstrategy = \"full_refresh\"\n\
             [pipeline.p.source]\nadapter = \"default\"\n\
             [pipeline.p.source.schema_pattern]\nprefix = \"raw__\"\nseparator = \"__\"\ncomponents = [\"s\"]\n\
             [pipeline.p.target]\nadapter = \"wh\"\ncatalog_template = \"c\"\nschema_template = \"s\"\n",
        );
        let hits: Vec<_> = out.messages.iter().filter(|m| m.code == "V059").collect();
        let fields: Vec<_> = hits.iter().filter_map(|m| m.field.as_deref()).collect();
        assert_eq!(
            fields,
            ["adapter.wh.extension_directory", "adapter.wh.offline"],
            "{:?}",
            out.messages
        );
        assert!(hits.iter().all(|m| m.severity == "warn"));
    }

    /// #2005 case 5: a DuckDB adapter with no `path` used as a pipeline's
    /// discovery adapter runs discovery against an in-memory database and
    /// silently finds nothing. A single-adapter project auto-wires
    /// discovery to that one adapter even when `[source.discovery]` is
    /// never written, so this is the common case, not an edge case.
    ///
    /// A warning, not an error (decided after the example sweep found 26
    /// POCs whose `run.sh` calls `validate` but never `run` — a
    /// compile-only project's discovery never actually executes, so it has
    /// no reason to set `path`, and refusing would break all 26 scripts and
    /// their CI for a discovery that never happens).
    #[test]
    fn test_duckdb_discovery_adapter_without_path_is_v054_warning() {
        let out = validate_toml(
            r#"
[adapter.local]
type = "duckdb"

[pipeline.poc]
type = "replication"

[pipeline.poc.source]
adapter = "local"

[pipeline.poc.source.schema_pattern]
prefix = "raw__"
separator = "__"
components = ["source"]

[pipeline.poc.target]
adapter = "local"
catalog_template = "poc"
schema_template = "demo"
"#,
        );
        assert!(
            out.valid,
            "a pathless DuckDB discovery adapter is a warning, not an error: {:?}",
            out.messages
        );
        let v054: Vec<_> = out
            .messages
            .iter()
            .filter(|m| m.code == "V054" && m.severity == "warn")
            .collect();
        assert_eq!(v054.len(), 1, "expected one V054: {:?}", out.messages);
        assert_eq!(v054[0].field.as_deref(), Some("adapter.local.path"));
    }

    /// Counter-check: the same shape with `path` set must not fire V054.
    #[test]
    fn test_duckdb_discovery_adapter_with_path_is_not_v054() {
        let out = validate_toml(
            r#"
[adapter.local]
type = "duckdb"
path = "warehouse.duckdb"

[pipeline.poc]
type = "replication"

[pipeline.poc.source]
adapter = "local"

[pipeline.poc.source.schema_pattern]
prefix = "raw__"
separator = "__"
components = ["source"]

[pipeline.poc.target]
adapter = "local"
catalog_template = "warehouse"
schema_template = "demo"
"#,
        );
        assert!(
            !out.messages.iter().any(|m| m.code == "V054"),
            "a DuckDB discovery adapter with path must not trigger V054: {:?}",
            out.messages
        );
    }

    /// #2152 review: `path = ":memory:"` is DuckDB's own explicit spelling
    /// of the in-memory case — the same thing an absent `path` means. V054
    /// must fire for it exactly as it does for a fully absent `path`,
    /// rather than being read as "a path is set" and escaping the warning.
    #[test]
    fn test_duckdb_discovery_adapter_with_explicit_memory_path_is_v054() {
        let out = validate_toml(
            r#"
[adapter.local]
type = "duckdb"
path = ":memory:"

[pipeline.poc]
type = "replication"

[pipeline.poc.source]
adapter = "local"

[pipeline.poc.source.schema_pattern]
prefix = "raw__"
separator = "__"
components = ["source"]

[pipeline.poc.target]
adapter = "local"
catalog_template = "memory"
schema_template = "demo"
"#,
        );
        let v054: Vec<_> = out
            .messages
            .iter()
            .filter(|m| m.code == "V054" && m.severity == "warn")
            .collect();
        assert_eq!(
            v054.len(),
            1,
            "explicit path = ':memory:' must trigger V054 like an absent path: {:?}",
            out.messages
        );
    }

    /// #2152 review: `path = ":memory:"` with the CORRECT `catalog_template
    /// = "memory"` must NOT trigger V055 — before the `catalog_name_for_path`
    /// fix, the file-stem derivation treated `:memory:`'s base name as a
    /// literal `":memory:"` catalog, so this exact correct config produced a
    /// false mismatch warning naming `':memory:'` as the expected catalog.
    #[test]
    fn test_duckdb_target_memory_path_with_matching_template_is_not_v055() {
        let out = validate_toml(
            r#"
[adapter.local]
type = "duckdb"
path = ":memory:"

[pipeline.poc]
type = "replication"

[pipeline.poc.source]
adapter = "local"

[pipeline.poc.source.schema_pattern]
prefix = "raw__"
separator = "__"
components = ["source"]

[pipeline.poc.target]
adapter = "local"
catalog_template = "memory"
schema_template = "demo"
"#,
        );
        assert!(
            !out.messages.iter().any(|m| m.code == "V055"),
            "catalog_template = 'memory' must match path = ':memory:', no V055: {:?}",
            out.messages
        );
    }

    #[test]
    fn test_multiple_kind_issues_all_surface() {
        // Two unrelated kind issues in the same file — both should
        // surface as separate diagnostics instead of bailing on the
        // first one at parse time.
        let out = validate_toml(
            r#"
[adapter.fivetran_main]
type = "fivetran"
destination_id = "d"
api_key = "k"
api_secret = "s"

[adapter.db]
type = "databricks"
kind = "discovery"
host = "h"
http_path = "p"
token = "t"
"#,
        );
        let v032: Vec<_> = out
            .messages
            .iter()
            .filter(|m| m.code == "V032" && m.severity == "error")
            .collect();
        assert_eq!(
            v032.len(),
            2,
            "both V032 issues should surface: {:?}",
            out.messages
        );
    }

    #[test]
    fn test_valid_duckdb_config() {
        let out = validate_toml(
            r#"
[adapter.local]
type = "duckdb"
path = "poc.duckdb"

[pipeline.poc]
type = "replication"
strategy = "full_refresh"

[pipeline.poc.source]
adapter = "local"

[pipeline.poc.source.schema_pattern]
prefix = "raw__"
separator = "__"
components = ["source"]

[pipeline.poc.target]
adapter = "local"
catalog_template = "poc"
schema_template = "demo"

[state]
backend = "local"
"#,
        );
        assert!(out.valid);
        assert_eq!(out.adapters.len(), 1);
        assert!(out.adapters[0].ok);
        assert_eq!(out.pipelines.len(), 1);
        assert!(out.pipelines[0].ok);
    }

    #[test]
    fn inert_check_on_quality_pipeline_emits_v034() {
        // A quality pipeline runs only row_count / custom / assertions, so a
        // configured `freshness` check never executes — V034 must surface it.
        let out = validate_toml(
            r#"
[adapter.local]
type = "duckdb"

[pipeline.q]
type = "quality"

[pipeline.q.target]
adapter = "local"

[[pipeline.q.tables]]
catalog = "poc"
schema  = "s"
table   = "t"

[pipeline.q.checks]
enabled = true
freshness = { threshold_seconds = 3600 }
"#,
        );
        assert!(out.valid, "inert config is a warning, not an error");
        let v034: Vec<_> = out
            .messages
            .iter()
            .filter(|m| m.code == "V034" && m.severity == "warn")
            .collect();
        assert_eq!(v034.len(), 1, "expected one V034: {:?}", out.messages);
        assert_eq!(
            v034[0].field.as_deref(),
            Some("pipeline.q.checks.freshness")
        );
    }

    #[test]
    fn configured_checks_on_replication_do_not_warn() {
        // Replication executes custom + null_rate (and the rest), so none of
        // these is inert — guards the runner/lint coupling: if a future change
        // stops the replication runner executing one of these, this test and
        // `executed_check_kinds` must move together.
        let out = validate_toml(
            r#"
[adapter.local]
type = "duckdb"

[pipeline.poc]
type = "replication"
strategy = "full_refresh"

[pipeline.poc.source]
adapter = "local"

[pipeline.poc.source.schema_pattern]
prefix = "raw__"
separator = "__"
components = ["source"]

[pipeline.poc.target]
adapter = "local"
catalog_template = "poc"
schema_template = "demo"

[pipeline.poc.checks]
enabled = true
null_rate = { columns = ["a"], threshold = 0.1 }

[[pipeline.poc.checks.custom]]
name = "has_rows"
sql = "SELECT COUNT(*) FROM {table}"
threshold = 1
"#,
        );
        let inert: Vec<_> = out.messages.iter().filter(|m| m.code == "V034").collect();
        assert!(
            inert.is_empty(),
            "replication runs custom + null_rate — expected no V034: {inert:?}"
        );
    }

    #[test]
    fn unrecognized_replication_strategy_emits_v035() {
        // `time_interval` is not a replication strategy — it parses clean and
        // silently becomes full_refresh at run time. The lint must catch it.
        let out = validate_toml(
            r#"
[adapter.local]
type = "duckdb"
path = "poc.duckdb"

[pipeline.poc]
type = "replication"
strategy = "time_interval"

[pipeline.poc.source]
adapter = "local"

[pipeline.poc.source.schema_pattern]
prefix = "raw__"
separator = "__"
components = ["source"]

[pipeline.poc.target]
adapter = "local"
catalog_template = "poc"
schema_template = "demo"
"#,
        );
        assert!(out.valid, "a strategy typo is a warning, not an error");
        let v035: Vec<_> = out
            .messages
            .iter()
            .filter(|m| m.code == "V035" && m.severity == "warn")
            .collect();
        assert_eq!(v035.len(), 1, "expected one V035: {:?}", out.messages);
        assert_eq!(v035[0].field.as_deref(), Some("pipeline.poc.strategy"));
        assert!(v035[0].message.contains("full_refresh"));
    }

    /// An empty document is refused with V002 (#2005) — it used to report
    /// `valid: true` with nothing but the two "no adapters"/"no pipelines"
    /// warnings, which `rocky run`/`plan`/`discover` would all also accept
    /// and then silently do nothing.
    #[test]
    fn test_empty_config() {
        let out = validate_toml("");
        assert!(
            !out.valid,
            "an empty document must refuse: {:?}",
            out.messages
        );
        let v002: Vec<_> = out
            .messages
            .iter()
            .filter(|m| m.code == "V002" && m.severity == "error")
            .collect();
        assert_eq!(
            v002.len(),
            1,
            "expected exactly one V002 error: {:?}",
            out.messages
        );
        assert!(v002[0].message.contains("[adapter]"));
        assert!(v002[0].message.contains("[pipeline]"));
        // V010/V020 still fire too — V002 is additive, not a replacement for
        // the per-section warnings (useful when only one half is missing).
        let warns: Vec<_> = out
            .messages
            .iter()
            .filter(|m| m.severity == "warn")
            .collect();
        assert!(
            warns.len() >= 2,
            "expected V010/V020 warnings alongside V002: {:?}",
            out.messages
        );
    }

    /// Counter-check: V002 must NOT fire once the document has both an
    /// adapter and a pipeline — it is specifically the fully-empty case.
    #[test]
    fn test_v002_absent_on_populated_config() {
        let out = validate_toml(MINIMAL_CONFIG);
        assert!(
            !out.messages.iter().any(|m| m.code == "V002"),
            "V002 must not fire on a populated config: {:?}",
            out.messages
        );
    }

    /// Counter-check: a document with an adapter but no pipeline (or vice
    /// versa) is the existing V010/V020-only case, not V002 — only the
    /// fully-empty document is the new error.
    #[test]
    fn test_v002_absent_when_only_one_half_is_empty() {
        let out = validate_toml(
            r#"
[adapter.local]
type = "duckdb"
"#,
        );
        assert!(
            !out.messages.iter().any(|m| m.code == "V002"),
            "V002 must not fire when adapters are present: {:?}",
            out.messages
        );
        assert!(
            out.messages
                .iter()
                .any(|m| m.code == "V020" && m.severity == "warn"),
            "V020 must still fire for the missing pipelines: {:?}",
            out.messages
        );
    }

    #[test]
    fn test_missing_adapter_ref() {
        let out = validate_toml(
            r#"
[adapter.local]
type = "duckdb"

[pipeline.poc]
type = "replication"

[pipeline.poc.source]
adapter = "nonexistent"

[pipeline.poc.source.schema_pattern]
prefix = "raw__"
separator = "__"
components = ["source"]

[pipeline.poc.target]
adapter = "local"
catalog_template = "poc"
schema_template = "demo"
"#,
        );
        assert!(!out.valid);
        let errors: Vec<_> = out
            .messages
            .iter()
            .filter(|m| m.severity == "error" && m.code == "V022")
            .collect();
        assert_eq!(errors.len(), 1);
        assert!(errors[0].message.contains("nonexistent"));
    }

    #[test]
    fn test_missing_databricks_auth() {
        let out = validate_toml(
            r#"
[adapter.db]
type = "databricks"
host = "foo.databricks.com"
http_path = "/sql/1.0/warehouses/abc"

[pipeline.poc]
type = "replication"

[pipeline.poc.source]
adapter = "db"

[pipeline.poc.source.schema_pattern]
prefix = "raw__"
separator = "__"
components = ["source"]

[pipeline.poc.target]
adapter = "db"
catalog_template = "poc"
schema_template = "demo"
"#,
        );
        // Should have a warning about missing auth
        let auth_warns: Vec<_> = out.messages.iter().filter(|m| m.code == "V013").collect();
        assert_eq!(auth_warns.len(), 1);
        assert!(!out.adapters[0].ok);
    }

    #[test]
    fn test_invalid_schema_pattern() {
        // An empty-name component ("") is rejected by SchemaPattern::parse_components
        let out = validate_toml(
            r#"
[adapter.local]
type = "duckdb"

[pipeline.poc]
type = "replication"

[pipeline.poc.source]
adapter = "local"

[pipeline.poc.source.schema_pattern]
prefix = "raw__"
separator = "__"
components = [""]

[pipeline.poc.target]
adapter = "local"
catalog_template = "poc"
schema_template = "demo"
"#,
        );
        let schema_errors: Vec<_> = out
            .messages
            .iter()
            .filter(|m| m.code == "V021" && m.severity == "error")
            .collect();
        assert_eq!(schema_errors.len(), 1);
    }

    /// #2005 case 2: `catalog_template = "{nope}"` names a placeholder the
    /// pipeline's `schema_pattern.components` never binds. Previously
    /// `valid: true` — the run then fails with an invalid-identifier error
    /// on the literal, unresolved `{nope}` (`validate_identifier` rejects
    /// `{`/`}`, so it is refused before any write).
    #[test]
    fn test_unknown_catalog_template_placeholder_is_v049() {
        let out = validate_toml(
            r#"
[adapter.local]
type = "duckdb"
path = "warehouse.duckdb"

[pipeline.poc]
type = "replication"

[pipeline.poc.source]
adapter = "local"

[pipeline.poc.source.schema_pattern]
prefix = "raw__"
separator = "__"
components = ["source"]

[pipeline.poc.target]
adapter = "local"
catalog_template = "{nope}"
schema_template = "demo"
"#,
        );
        assert!(
            !out.valid,
            "unknown placeholder must refuse: {:?}",
            out.messages
        );
        let v049: Vec<_> = out
            .messages
            .iter()
            .filter(|m| m.code == "V049" && m.severity == "error")
            .collect();
        assert_eq!(v049.len(), 1, "expected one V049: {:?}", out.messages);
        assert!(v049[0].message.contains("{nope}"));
        assert!(v049[0].message.contains("source"));
        assert_eq!(
            v049[0].field.as_deref(),
            Some("pipeline.poc.target.catalog_template")
        );
    }

    /// Counter-check: a placeholder that names a real component (including
    /// one used in BOTH templates) is not an error.
    #[test]
    fn test_known_template_placeholder_is_not_v049() {
        let out = validate_toml(
            r#"
[adapter.local]
type = "duckdb"
path = "warehouse.duckdb"

[pipeline.poc]
type = "replication"

[pipeline.poc.source]
adapter = "local"

[pipeline.poc.source.schema_pattern]
prefix = "raw__"
separator = "__"
components = ["tenant", "source"]

[pipeline.poc.target]
adapter = "local"
catalog_template = "{tenant}_warehouse"
schema_template = "staging__{source}"
"#,
        );
        assert!(
            !out.messages.iter().any(|m| m.code == "V049"),
            "known placeholders must not trigger V049: {:?}",
            out.messages
        );
    }

    /// A replication pipeline over DuckDB with a manual discovery adapter;
    /// `{manual}` is the body of `[adapter.local_discovery]` after its
    /// `type` / `kind` lines, `{prefix}` the schema-pattern prefix.
    fn manual_pipeline_toml(manual: &str, prefix: &str) -> String {
        format!(
            r#"
[adapter.warehouse]
type = "duckdb"
kind = "data"
path = "warehouse.duckdb"

[adapter.local_discovery]
type = "manual"
kind = "discovery"
{manual}

[pipeline.poc]
type = "replication"

[pipeline.poc.source]
adapter = "warehouse"

[pipeline.poc.source.discovery]
adapter = "local_discovery"

[pipeline.poc.source.schema_pattern]
prefix = "{prefix}"
separator = "__"
components = ["source"]

[pipeline.poc.target]
adapter = "warehouse"
catalog_template = "warehouse"
schema_template = "staging__{{source}}"
"#
        )
    }

    fn messages_with(out: &ValidateOutput, code: &str, severity: &str) -> Vec<String> {
        out.messages
            .iter()
            .filter(|m| m.code == code && m.severity == severity)
            .map(|m| m.message.clone())
            .collect()
    }

    /// `[residency] enforce = true` with an unlabelled target and `[ai]` is
    /// one V060 error per missing label, each pointing at its key. A labelled
    /// source raises nothing.
    #[test]
    fn residency_missing_region_is_v060_error_per_field() {
        let out = validate_toml(
            r#"
[adapter]
type = "duckdb"
path = ":memory:"

[residency]
enforce = true

[pipeline.p]
type = "replication"

[pipeline.p.source]
region = "eu"

[pipeline.p.source.schema_pattern]
prefix = "src__"
separator = "__"
components = ["source"]

[pipeline.p.target]
catalog_template = "wh"
schema_template = "raw__{source}"
"#,
        );
        assert!(!out.valid);
        let mut fields: Vec<_> = out
            .messages
            .iter()
            .filter(|m| m.code == "V060" && m.severity == "error")
            .map(|m| m.field.clone().unwrap_or_default())
            .collect();
        fields.sort();
        assert_eq!(
            fields,
            vec!["ai.region", "pipeline.p.target.region"],
            "{:?}",
            out.messages
        );
    }

    /// A malformed `region` is a V060 error at its key even with no
    /// `[residency]` block, and is never folded into the V046 catch-all.
    #[test]
    fn residency_malformed_region_is_v060_error() {
        let out = validate_toml(
            r#"
[adapter]
type = "duckdb"
path = ":memory:"

[pipeline.p]
type = "replication"

[pipeline.p.source]
region = "EU"

[pipeline.p.source.schema_pattern]
prefix = "src__"
separator = "__"
components = ["source"]

[pipeline.p.target]
catalog_template = "wh"
schema_template = "raw__{source}"
"#,
        );
        assert!(!out.valid);
        let v060: Vec<_> = out
            .messages
            .iter()
            .filter(|m| m.code == "V060" && m.severity == "error")
            .collect();
        assert_eq!(v060.len(), 1, "{:?}", out.messages);
        assert_eq!(v060[0].field.as_deref(), Some("pipeline.p.source.region"));
        assert!(v060[0].message.contains("\"EU\""), "{}", v060[0].message);
    }

    /// An EU source with a US target is a V061 error at the target's region
    /// key, found offline. `[residency] allow` for that direction clears it.
    #[test]
    fn residency_cross_region_is_v061_error() {
        let toml = r#"
[adapter]
type = "duckdb"
path = ":memory:"

[pipeline.p]
type = "replication"

[pipeline.p.source]
region = "eu"

[pipeline.p.source.schema_pattern]
prefix = "src__"
separator = "__"
components = ["source"]

[pipeline.p.target]
catalog_template = "wh"
schema_template = "raw__{source}"
region = "us"
"#;
        let out = validate_toml(toml);
        assert!(!out.valid);
        let v061: Vec<_> = out
            .messages
            .iter()
            .filter(|m| m.code == "V061" && m.severity == "error")
            .collect();
        assert_eq!(v061.len(), 1, "{:?}", out.messages);
        assert_eq!(v061[0].field.as_deref(), Some("pipeline.p.target.region"));

        let allowed = format!("{toml}\n[residency]\nallow = [{{ from = \"eu\", to = \"us\" }}]\n");
        let out = validate_toml(&allowed);
        assert!(
            !out.messages.iter().any(|m| m.code == "V061"),
            "{:?}",
            out.messages
        );
    }

    /// A labelled pipeline target in another region than `[ai]` is a V062
    /// warning at `ai.region`; the config stays valid. `[residency] allow`
    /// for that direction clears it, and so does a matching region.
    #[test]
    fn ai_cross_region_label_is_v062_warning() {
        let toml = |target: &str, extra: &str| {
            format!(
                r#"
[adapter]
type = "duckdb"
path = ":memory:"

[pipeline.xf]
type = "transformation"
allow_empty_models = true

[pipeline.xf.target]
adapter = "default"
region = "{target}"

[ai]
region = "us"
{extra}"#
            )
        };
        let v062 = |out: &ValidateOutput| -> Vec<ValidateMessage> {
            out.messages
                .iter()
                .filter(|m| m.code == "V062")
                .cloned()
                .collect()
        };

        let out = validate_toml(&toml("eu", ""));
        assert!(out.valid, "{:?}", out.messages);
        let warnings = v062(&out);
        assert_eq!(warnings.len(), 1, "{:?}", out.messages);
        assert_eq!(warnings[0].severity, "warn");
        assert_eq!(warnings[0].field.as_deref(), Some("ai.region"));
        assert!(
            warnings[0].message.contains("pipeline.xf.target"),
            "{}",
            warnings[0].message
        );

        let allowed = toml(
            "eu",
            "\n[residency]\nallow = [{ from = \"eu\", to = \"us\" }]\n",
        );
        assert!(v062(&validate_toml(&allowed)).is_empty());
        assert!(v062(&validate_toml(&toml("us", ""))).is_empty());
    }

    /// #1994: a manual adapter that lists schemas is valid, with no V057
    /// and no V058.
    #[test]
    fn manual_adapter_with_schemas_is_valid() {
        let out = validate_toml(&manual_pipeline_toml(
            r#"
[[adapter.local_discovery.schemas]]
name = "raw__orders"
tables = ["orders"]
"#,
            "raw__",
        ));
        assert!(out.valid, "{:?}", out.messages);
        assert!(messages_with(&out, "V057", "error").is_empty());
        assert!(messages_with(&out, "V058", "warn").is_empty());
    }

    /// #1994: a manual adapter with no schemas used to report valid while
    /// `plan` failed. It is now a V057 error on `adapter.<name>.schemas`.
    #[test]
    fn manual_adapter_without_schemas_is_v057_error() {
        let out = validate_toml(&manual_pipeline_toml("", "raw__"));
        assert!(!out.valid);
        let v057: Vec<_> = out
            .messages
            .iter()
            .filter(|m| m.code == "V057" && m.severity == "error")
            .collect();
        assert_eq!(v057.len(), 1, "{:?}", out.messages);
        assert_eq!(
            v057[0].field.as_deref(),
            Some("adapter.local_discovery.schemas")
        );
        assert!(v057[0].message.contains("lists no schemas"));
        assert!(
            !out.adapters
                .iter()
                .find(|a| a.name == "local_discovery")
                .unwrap()
                .ok
        );
    }

    /// Each malformed list is its own V057 error.
    #[test]
    fn manual_adapter_malformed_schemas_are_v057_errors() {
        for (body, needle) in [
            (
                "[[adapter.local_discovery.schemas]]\nname = \"raw__orders\"\ntables = []\n",
                "lists no tables",
            ),
            (
                "[[adapter.local_discovery.schemas]]\nname = \"raw__o; DROP\"\ntables = [\"t\"]\n",
                "invalid SQL identifier",
            ),
            (
                "[[adapter.local_discovery.schemas]]\nname = \"raw__orders\"\ntables = [\"t-1\"]\n",
                "invalid SQL identifier",
            ),
            (
                "[[adapter.local_discovery.schemas]]\nname = \"raw__orders\"\ntables = [\"t\"]\n\
                 [[adapter.local_discovery.schemas]]\nname = \"RAW__ORDERS\"\ntables = [\"t\"]\n",
                "listed more than once",
            ),
            (
                "[[adapter.local_discovery.schemas]]\nname = \"raw__orders\"\ntables = [\"t\", \"T\"]\n",
                "more than once",
            ),
        ] {
            let out = validate_toml(&manual_pipeline_toml(body, "raw__"));
            let v057 = messages_with(&out, "V057", "error");
            assert!(!out.valid, "{body}: {:?}", out.messages);
            assert_eq!(v057.len(), 1, "{body}: {:?}", out.messages);
            assert!(v057[0].contains(needle), "{body}: {}", v057[0]);
        }
    }

    /// `schemas` on a non-manual adapter would be silently ignored, so it is
    /// a V057 error too.
    #[test]
    fn schemas_on_a_non_manual_adapter_is_v057_error() {
        let out = validate_toml(
            r#"
[adapter.local]
type = "duckdb"
path = "warehouse.duckdb"

[[adapter.local.schemas]]
name = "raw__orders"
tables = ["orders"]
"#,
        );
        let v057 = messages_with(&out, "V057", "error");
        assert!(!out.valid);
        assert_eq!(v057.len(), 1, "{:?}", out.messages);
        assert!(v057[0].contains("only a type = \"manual\""), "{}", v057[0]);
    }

    /// No listed schema matches the prefix: plan would find nothing. V058
    /// warns, naming the adapter's `schemas` field.
    #[test]
    fn manual_schemas_that_miss_the_prefix_are_v058_warning() {
        let out = validate_toml(&manual_pipeline_toml(
            r#"
[[adapter.local_discovery.schemas]]
name = "orders"
tables = ["orders"]
"#,
            "raw__",
        ));
        let v058: Vec<_> = out
            .messages
            .iter()
            .filter(|m| m.code == "V058" && m.severity == "warn")
            .collect();
        assert_eq!(v058.len(), 1, "{:?}", out.messages);
        assert_eq!(
            v058[0].field.as_deref(),
            Some("adapter.local_discovery.schemas")
        );
        assert!(v058[0].message.contains("'raw__'"));
    }

    /// The review's case: the name starts with the prefix but has fewer
    /// segments than `components` binds, so `plan` skips it. V058 must agree.
    #[test]
    fn manual_schemas_with_too_few_segments_are_v058_warning() {
        let toml = manual_pipeline_toml(
            r#"
[[adapter.local_discovery.schemas]]
name = "raw__orders"
tables = ["orders"]
"#,
            "raw__",
        )
        .replace(
            r#"components = ["source"]"#,
            r#"components = ["tenant", "source"]"#,
        )
        .replace("staging__{source}", "staging__{tenant}__{source}");
        let out = validate_toml(&toml);
        assert_eq!(
            messages_with(&out, "V058", "warn").len(),
            1,
            "{:?}",
            out.messages
        );
    }

    /// #2152 review: an unclosed `{` (`"{source"`, no closing `}`) is
    /// invisible to V049 — `render_placeholders` never recognizes it as a
    /// placeholder at all, so `template_placeholder_names` reports no name
    /// for it. V056 catches the stray brace directly.
    #[test]
    fn test_unclosed_placeholder_brace_is_v056_warning() {
        let out = validate_toml(
            r#"
[adapter.local]
type = "duckdb"
path = "warehouse.duckdb"

[pipeline.poc]
type = "replication"

[pipeline.poc.source]
adapter = "local"

[pipeline.poc.source.schema_pattern]
prefix = "raw__"
separator = "__"
components = ["source"]

[pipeline.poc.target]
adapter = "local"
catalog_template = "{source"
schema_template = "demo"
"#,
        );
        assert!(
            out.valid,
            "an unclosed brace is a warning, not an error: {:?}",
            out.messages
        );
        let v056: Vec<_> = out
            .messages
            .iter()
            .filter(|m| m.code == "V056" && m.severity == "warn")
            .collect();
        assert_eq!(v056.len(), 1, "expected one V056: {:?}", out.messages);
        assert_eq!(
            v056[0].field.as_deref(),
            Some("pipeline.poc.target.catalog_template")
        );
    }

    /// Counter-check: a well-formed placeholder (closed brace) must not
    /// trigger V056, whether or not its name is a known component.
    #[test]
    fn test_closed_placeholder_brace_is_not_v056() {
        let out = validate_toml(
            r#"
[adapter.local]
type = "duckdb"
path = "warehouse.duckdb"

[pipeline.poc]
type = "replication"

[pipeline.poc.source]
adapter = "local"

[pipeline.poc.source.schema_pattern]
prefix = "raw__"
separator = "__"
components = ["source"]

[pipeline.poc.target]
adapter = "local"
catalog_template = "{source}"
schema_template = "demo"
"#,
        );
        assert!(
            !out.messages.iter().any(|m| m.code == "V056"),
            "a closed brace must not trigger V056: {:?}",
            out.messages
        );
    }

    /// #2005 case 4: a literal `catalog_template` that disagrees with the
    /// catalog name DuckDB actually assigns the target file is a warning —
    /// `rocky run` fails with "Catalog with name '<template>' does not
    /// exist!" once it tries to write there.
    #[test]
    #[cfg(feature = "duckdb")]
    fn test_duckdb_catalog_template_mismatch_is_v055_warning() {
        let out = validate_toml(
            r#"
[adapter.local]
type = "duckdb"
path = "warehouse.duckdb"

[pipeline.poc]
type = "replication"

[pipeline.poc.source]
adapter = "local"

[pipeline.poc.source.schema_pattern]
prefix = "raw__"
separator = "__"
components = ["source"]

[pipeline.poc.target]
adapter = "local"
catalog_template = "other"
schema_template = "demo"
"#,
        );
        assert!(
            out.valid,
            "a catalog_template mismatch is a warning, not an error"
        );
        let v055: Vec<_> = out
            .messages
            .iter()
            .filter(|m| m.code == "V055" && m.severity == "warn")
            .collect();
        assert_eq!(v055.len(), 1, "expected one V055: {:?}", out.messages);
        assert!(v055[0].message.contains("'other'"));
        assert!(v055[0].message.contains("'warehouse'"));
        assert_eq!(
            v055[0].field.as_deref(),
            Some("pipeline.poc.target.catalog_template")
        );
    }

    /// Pins the DuckDB-specific "main" -> "main_db" reserved-catalog
    /// derivation (the exact example in #2005) — not just "some" mismatch.
    #[test]
    #[cfg(feature = "duckdb")]
    fn test_duckdb_catalog_template_main_reserved_name_is_v055() {
        let out = validate_toml(
            r#"
[adapter.local]
type = "duckdb"
path = "main.duckdb"

[pipeline.poc]
type = "replication"

[pipeline.poc.source]
adapter = "local"

[pipeline.poc.source.schema_pattern]
prefix = "raw__"
separator = "__"
components = ["source"]

[pipeline.poc.target]
adapter = "local"
catalog_template = "main"
schema_template = "demo"
"#,
        );
        let v055: Vec<_> = out
            .messages
            .iter()
            .filter(|m| m.code == "V055" && m.severity == "warn")
            .collect();
        assert_eq!(v055.len(), 1, "expected one V055: {:?}", out.messages);
        assert!(
            v055[0].message.contains("'main_db'"),
            "must name the actual DuckDB catalog name, main_db: {}",
            v055[0].message
        );
    }

    /// Counter-check: a `catalog_template` that already matches the
    /// DuckDB-derived name must not warn.
    #[test]
    #[cfg(feature = "duckdb")]
    fn test_duckdb_catalog_template_match_is_not_v055() {
        let out = validate_toml(
            r#"
[adapter.local]
type = "duckdb"
path = "warehouse.duckdb"

[pipeline.poc]
type = "replication"

[pipeline.poc.source]
adapter = "local"

[pipeline.poc.source.schema_pattern]
prefix = "raw__"
separator = "__"
components = ["source"]

[pipeline.poc.target]
adapter = "local"
catalog_template = "warehouse"
schema_template = "demo"
"#,
        );
        assert!(
            !out.messages.iter().any(|m| m.code == "V055"),
            "a matching catalog_template must not warn: {:?}",
            out.messages
        );
    }

    /// Counter-check: a `catalog_template` with a placeholder is never
    /// literal, so it must never trigger V055 regardless of what it would
    /// resolve to — V049 above validates the placeholder itself.
    #[test]
    #[cfg(feature = "duckdb")]
    fn test_duckdb_catalog_template_with_placeholder_is_not_v055() {
        let out = validate_toml(
            r#"
[adapter.local]
type = "duckdb"
path = "warehouse.duckdb"

[pipeline.poc]
type = "replication"

[pipeline.poc.source]
adapter = "local"

[pipeline.poc.source.schema_pattern]
prefix = "raw__"
separator = "__"
components = ["source"]

[pipeline.poc.target]
adapter = "local"
catalog_template = "{source}"
schema_template = "demo"
"#,
        );
        assert!(
            !out.messages.iter().any(|m| m.code == "V055"),
            "a templated catalog_template must not warn: {:?}",
            out.messages
        );
    }

    #[test]
    fn test_dag_cycle_detected() {
        // Create a temp dir with models that have a cycle
        let dir = tempfile::TempDir::new().unwrap();

        // Write rocky.toml
        let config_path = dir.path().join("rocky.toml");
        std::fs::write(
            &config_path,
            r#"
[adapter.local]
type = "duckdb"

[pipeline.poc]
type = "replication"

[pipeline.poc.source]
adapter = "local"

[pipeline.poc.source.schema_pattern]
prefix = "raw__"
separator = "__"
components = ["source"]

[pipeline.poc.target]
adapter = "local"
catalog_template = "poc"
schema_template = "demo"
"#,
        )
        .unwrap();

        // Create models directory with a cycle: a -> b -> a
        let models_dir = dir.path().join("models");
        std::fs::create_dir(&models_dir).unwrap();

        std::fs::write(
            models_dir.join("a.toml"),
            r#"
name = "a"
depends_on = ["b"]
[target]
catalog = "c"
schema = "s"
table = "a"
"#,
        )
        .unwrap();
        std::fs::write(models_dir.join("a.sql"), "SELECT 1").unwrap();

        std::fs::write(
            models_dir.join("b.toml"),
            r#"
name = "b"
depends_on = ["a"]
[target]
catalog = "c"
schema = "s"
table = "b"
"#,
        )
        .unwrap();
        std::fs::write(models_dir.join("b.sql"), "SELECT 1").unwrap();

        let out = validate_inner(&config_path).unwrap();
        assert!(!out.valid);
        let dag_errors: Vec<_> = out
            .messages
            .iter()
            .filter(|m| m.code == "V031" && m.severity == "error")
            .collect();
        assert_eq!(dag_errors.len(), 1);
        assert!(dag_errors[0].message.contains("circular"));
    }

    /// Write a transformation project whose models live in `models_subdir`,
    /// declared through `models_glob`. Returns the config path.
    fn write_transformation_project(
        root: &Path,
        models_glob: &str,
        models_subdir: &str,
        extra_pipeline: &str,
    ) -> PathBuf {
        let config_path = root.join("rocky.toml");
        std::fs::write(
            &config_path,
            format!(
                r#"
[adapter]
type = "duckdb"
path = "wh.duckdb"

[pipeline.silver]
type = "transformation"
models = "{models_glob}"

[pipeline.silver.target]
{extra_pipeline}
"#
            ),
        )
        .unwrap();
        let models_dir = root.join(models_subdir);
        std::fs::create_dir_all(&models_dir).unwrap();
        std::fs::write(
            models_dir.join("orders.toml"),
            "name = \"orders\"\n[target]\ncatalog = \"c\"\nschema = \"s\"\ntable = \"orders\"\n",
        )
        .unwrap();
        std::fs::write(models_dir.join("orders.sql"), "SELECT 1 AS id").unwrap();
        config_path
    }

    /// The models directory came from a hardcoded `<project>/models`, so a
    /// project declaring `models = "transforms/**"` — which `run` honours — was
    /// reported as having no models at all, with no diagnostic saying so.
    ///
    /// Mutation that must turn this red: derive the directory as
    /// `config_path.parent().join("models")` again.
    #[test]
    fn models_are_loaded_from_the_declared_glob_not_a_hardcoded_directory() {
        let dir = tempfile::tempdir().unwrap();
        let config_path =
            write_transformation_project(dir.path(), "transforms/**", "transforms", "");

        let out = validate_inner(&config_path).unwrap();

        assert!(
            out.models.found,
            "the declared models directory must be found; messages: {:?}",
            out.messages
        );
        assert_eq!(out.models.count, 1, "the declared model must be loaded");
        assert!(out.models.dag_valid, "the DAG must be validated");
    }

    /// Two pipelines pointing at one directory must not load it twice — the
    /// count is the project's model count, not a per-pipeline sum.
    ///
    /// Mutation that must turn this red: remove the post-load `seen_paths`
    /// de-duplication.
    #[test]
    fn two_pipelines_sharing_a_models_directory_do_not_double_the_count() {
        let dir = tempfile::tempdir().unwrap();
        // The second pipeline overlaps the first but carries a distinct glob,
        // so selection-level de-duplication alone is insufficient.
        let config_path = write_transformation_project(
            dir.path(),
            "models/**",
            "models",
            "\n[pipeline.gold]\ntype = \"transformation\"\nmodels = \"models/order*.sql\"\n\n[pipeline.gold.target]\n",
        );

        let out = validate_inner(&config_path).unwrap();

        assert_eq!(
            out.models.count, 1,
            "one model in one shared directory must be counted once"
        );
    }

    /// A `models` glob escaping the project root is reported as a V047 error and
    /// fails the validation, rather than passing the project as healthy — `run`
    /// refuses to execute it, so `validate` must say so.
    ///
    /// Mutation that must turn this red: map the `Err` arm to a warning, or drop
    /// the `ok = false`.
    #[test]
    fn an_escaping_models_glob_is_a_v047_error() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().join("project");
        std::fs::create_dir_all(&root).unwrap();
        // The escape target must exist, or the glob is merely absent (V025).
        let config_path = write_transformation_project(&root, "../outside/**", "../outside", "");

        let out = validate_inner(&config_path).unwrap();

        assert!(!out.valid, "an escaping glob must fail validation");
        let v047: Vec<_> = out.messages.iter().filter(|m| m.code == "V047").collect();
        assert_eq!(v047.len(), 1, "messages: {:?}", out.messages);
        assert_eq!(v047[0].severity, "error");
        assert!(
            v047[0].message.contains("outside the project root"),
            "the message must name the breach, got: {}",
            v047[0].message
        );
        assert_eq!(
            v047[0].field.as_deref(),
            Some("pipeline.silver.models"),
            "the field path must point an IDE at the offending key"
        );
    }

    /// #1941: `rocky validate` refuses a config whose custom-check name
    /// sanitizes onto the same Dagster check name as an assertion on the
    /// same table, naming both sources. This is the STATIC half of the
    /// guard — `validate_checks` (`rocky-core/src/config.rs`) catches it at
    /// config load, before discovery runs. The run-time half (the complete
    /// per-table check once discovery has found the actual materialized
    /// tables) is covered by a separate test in `commands/run.rs`.
    ///
    /// Mutation that must turn this red: drop the per-table
    /// `resolved_check_name_collisions` loop from `validate_checks`.
    #[test]
    fn a_static_check_name_collision_is_refused_naming_both_sources() {
        let dir = tempfile::tempdir().unwrap();
        let config_path = dir.path().join("rocky.toml");
        std::fs::write(
            &config_path,
            r#"
[adapter]
type = "duckdb"
path = "wh.duckdb"

[pipeline.dq]
type = "quality"

[pipeline.dq.target]
adapter = "default"

[[pipeline.dq.checks.custom]]
name = "orders check"
sql = "SELECT 0"
threshold = 0

[[pipeline.dq.checks.assertions]]
table = "orders"
name = "orders_check"
type = "not_null"
column = "id"
"#,
        )
        .unwrap();

        let out = validate_inner(&config_path).unwrap();

        assert!(
            !out.valid,
            "a static check-name collision must fail validation; messages: {:?}",
            out.messages
        );
        let msg = out
            .messages
            .iter()
            .find(|m| m.message.contains("orders check") && m.message.contains("orders_check"))
            .unwrap_or_else(|| panic!("must name both colliding sources: {:?}", out.messages));
        assert!(
            msg.message.contains("sanitize"),
            "the message must explain why the two names collide: {}",
            msg.message
        );
    }

    /// A replication-only project that happens to hold a `models/` directory
    /// keeps reporting what it reported before the derivation changed — no
    /// transformation pipeline declares a directory, so the fallback applies.
    #[test]
    fn a_project_with_no_transformation_pipeline_falls_back_to_the_default_dir() {
        let dir = tempfile::tempdir().unwrap();
        let config_path = dir.path().join("rocky.toml");
        std::fs::write(
            &config_path,
            r#"
[adapter]
type = "duckdb"
path = "wh.duckdb"

[pipeline.raw]
type = "replication"

[pipeline.raw.source]
adapter = "default"

[pipeline.raw.source.schema_pattern]
prefix = "raw__"
separator = "__"
components = ["source"]

[pipeline.raw.target]
adapter = "default"
catalog_template = "c"
schema_template = "s"
"#,
        )
        .unwrap();
        let models_dir = dir.path().join("models");
        std::fs::create_dir_all(&models_dir).unwrap();
        std::fs::write(
            models_dir.join("orders.toml"),
            "name = \"orders\"\n[target]\ncatalog = \"c\"\nschema = \"s\"\ntable = \"orders\"\n",
        )
        .unwrap();
        std::fs::write(models_dir.join("orders.sql"), "SELECT 1 AS id").unwrap();

        let out = validate_inner(&config_path).unwrap();

        assert!(out.models.found, "the default directory must still be read");
        assert_eq!(out.models.count, 1);
    }

    #[test]
    fn test_known_adapter_types_do_not_warn() {
        // Every adapter type recognised by `AdapterRegistry` must also
        // be recognised by `validate_adapter`, otherwise a perfectly
        // valid `rocky.toml` emits a cosmetic V017 warning. Driving the
        // loop directly off `AdapterRegistry::known_types()` keeps this
        // test drift-proof — adding a new adapter to the registry
        // automatically adds it to this regression set.
        for adapter_type in crate::registry::AdapterRegistry::known_types() {
            let toml = format!(
                r#"
[adapter.x]
type = "{adapter_type}"

[pipeline.poc]
type = "replication"

[pipeline.poc.source]
adapter = "x"

[pipeline.poc.source.schema_pattern]
prefix = "raw__"
separator = "__"
components = ["source"]

[pipeline.poc.target]
adapter = "x"
catalog_template = "poc"
schema_template = "demo"
"#
            );
            let out = validate_toml(&toml);
            let v017: Vec<_> = out.messages.iter().filter(|m| m.code == "V017").collect();
            assert!(
                v017.is_empty(),
                "type '{adapter_type}' unexpectedly emitted V017: {v017:?}"
            );
        }
    }

    /// `rocky validate` parses a ClickHouse block the way the registry does:
    /// a good one is V010, a typo'd `extra` key is V011 naming the key.
    #[test]
    fn clickhouse_adapter_block_is_parsed() {
        let config = |extra: &str| {
            format!(
                "[adapter.ch]\ntype = \"clickhouse\"\nhost = \"ch.example.com\"\n{extra}\n\
                 [pipeline.p]\ntype = \"transformation\"\nmodels = \"models/**\"\n\
                 target = {{ adapter = \"ch\" }}\n"
            )
        };
        let ok = validate_toml(&config("[adapter.ch.extra]\nsecure = true\n"));
        assert!(
            ok.messages
                .iter()
                .any(|m| m.code == "V010" && m.message.contains("clickhouse")),
            "{:?}",
            ok.messages
        );
        let bad = validate_toml(&config("[adapter.ch.extra]\ntls = true\n"));
        let v011: Vec<_> = bad.messages.iter().filter(|m| m.code == "V011").collect();
        assert_eq!(v011.len(), 1, "{:?}", bad.messages);
        assert!(
            v011[0].message.contains("unknown extra key 'tls'"),
            "{v011:?}"
        );
    }

    #[test]
    fn test_unknown_adapter_type() {
        let out = validate_toml(
            r#"
[adapter.mystery]
type = "singlestore"

[pipeline.poc]
type = "replication"

[pipeline.poc.source]
adapter = "mystery"

[pipeline.poc.source.schema_pattern]
prefix = "raw__"
separator = "__"
components = ["source"]

[pipeline.poc.target]
adapter = "mystery"
catalog_template = "poc"
schema_template = "demo"
"#,
        );
        let unknown: Vec<_> = out.messages.iter().filter(|m| m.code == "V017").collect();
        assert_eq!(unknown.len(), 1);
        assert!(unknown[0].message.contains("singlestore"));
        // An unknown adapter type is a hard error: `rocky run` rejects it,
        // so `rocky validate` must report `valid = false` (non-zero exit),
        // not a cosmetic warning.
        assert_eq!(unknown[0].severity, "error");
        assert!(!out.valid, "unknown adapter type must invalidate config");
        // No close match for "clickhouse" — message lists supported types
        // but offers no suggestion.
        assert!(unknown[0].message.contains("Supported:"));
        assert!(!unknown[0].message.contains("Did you mean"));
    }

    #[test]
    fn test_unknown_adapter_type_suggests_near_miss() {
        let out = validate_toml(
            r#"
[adapter.wh]
type = "databrick"

[pipeline.poc]
type = "replication"

[pipeline.poc.source]
adapter = "wh"

[pipeline.poc.source.schema_pattern]
prefix = "raw__"
separator = "__"
components = ["source"]

[pipeline.poc.target]
adapter = "wh"
catalog_template = "poc"
schema_template = "demo"
"#,
        );
        let v017: Vec<_> = out.messages.iter().filter(|m| m.code == "V017").collect();
        assert_eq!(v017.len(), 1);
        assert_eq!(v017[0].severity, "error");
        assert!(!out.valid);
        assert!(
            v017[0].message.contains("Did you mean 'databricks'?"),
            "expected a near-miss suggestion, got: {}",
            v017[0].message
        );
    }

    /// L002 must NOT fire when `target.table` is declared as a
    /// `${VAR:-default}` template that happens to collapse to the
    /// model's `name` after env substitution. Compares raw declared
    /// templates against each other, not env-resolved literals.
    #[test]
    fn test_l002_skips_env_template_default() {
        use rocky_core::models::{Model, ModelConfig, SourceConfig, StrategyConfig, TargetConfig};
        let model = Model {
            drop_existing_kind: None,
            config: ModelConfig {
                name: "customer_facts".into(),
                depends_on: Vec::new(),
                strategy: StrategyConfig::FullRefresh,
                target: TargetConfig {
                    catalog: "analytics".into(),
                    schema: "marts".into(),
                    // Post-substitution literal (env unset, default applied).
                    table: "customer_facts".into(),
                },
                sources: Vec::<SourceConfig>::new(),
                adapter: None,
                intent: None,
                freshness: None,
                tests: Vec::new(),
                format: None,
                format_options: None,
                classification: Default::default(),
                tags: Default::default(),
                governance: Default::default(),
                retention: None,
                budget: None,
                skip: None,
                name_declared: "customer_facts".into(),
                target_table_declared: "${ROCKY_TABLE_OVERRIDE:-customer_facts}".into(),
            },
            sql: "SELECT 1".into(),
            file_path: "/tmp/customer_facts.sql".into(),
            contract_path: None,
        };

        let toml_str = r#"
[adapter]
type = "duckdb"

[pipeline.t]
type = "transformation"
models = "models/**"
target.adapter = "default"
"#;
        let mut f = NamedTempFile::new().unwrap();
        f.write_all(toml_str.as_bytes()).unwrap();
        let cfg = rocky_core::config::load_rocky_config(f.path()).unwrap();

        let mut out = ValidateOutput::default();
        lint_config(&cfg, None, std::slice::from_ref(&model), &mut out);

        let l002: Vec<_> = out.messages.iter().filter(|m| m.code == "L002").collect();
        assert!(
            l002.is_empty(),
            "L002 must not fire on env-template default that resolves to name: {l002:?}"
        );
    }

    /// Counter-check: when the author actually wrote a literal
    /// `target.table = "<name>"` that matches `name`, L002 still fires.
    /// This locks in the original lint signal so the raw-vs-resolved fix
    /// doesn't silently disable the lint for the literal case.
    #[test]
    fn test_l002_still_fires_on_literal_redundant_table() {
        use rocky_core::models::{Model, ModelConfig, SourceConfig, StrategyConfig, TargetConfig};
        let model = Model {
            drop_existing_kind: None,
            config: ModelConfig {
                name: "customer_facts".into(),
                depends_on: Vec::new(),
                strategy: StrategyConfig::FullRefresh,
                target: TargetConfig {
                    catalog: "analytics".into(),
                    schema: "marts".into(),
                    table: "customer_facts".into(),
                },
                sources: Vec::<SourceConfig>::new(),
                adapter: None,
                intent: None,
                freshness: None,
                tests: Vec::new(),
                format: None,
                format_options: None,
                classification: Default::default(),
                tags: Default::default(),
                governance: Default::default(),
                retention: None,
                budget: None,
                // Declared literally — same value as `name_declared`.
                skip: None,
                name_declared: "customer_facts".into(),
                target_table_declared: "customer_facts".into(),
            },
            sql: "SELECT 1".into(),
            file_path: "/tmp/customer_facts.sql".into(),
            contract_path: None,
        };

        let toml_str = r#"
[adapter]
type = "duckdb"

[pipeline.t]
type = "transformation"
models = "models/**"
target.adapter = "default"
"#;
        let mut f = NamedTempFile::new().unwrap();
        f.write_all(toml_str.as_bytes()).unwrap();
        let cfg = rocky_core::config::load_rocky_config(f.path()).unwrap();

        let mut out = ValidateOutput::default();
        lint_config(&cfg, None, std::slice::from_ref(&model), &mut out);

        let l002: Vec<_> = out.messages.iter().filter(|m| m.code == "L002").collect();
        assert_eq!(
            l002.len(),
            1,
            "L002 must still fire on literal redundant target.table: {:?}",
            out.messages
        );
    }

    /// A connector-only project: `rocky.toml` with one `[connector.ev]`
    /// whose manifest is `connector/connector.toml`. `manifest` is that
    /// file's text (`None` writes none); `program` creates
    /// `connector/main.py` when true.
    fn connector_project(manifest: Option<&str>, program: bool) -> ValidateOutput {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("rocky.toml"),
            r#"
[adapter]
type = "duckdb"
path = "poc.duckdb"

[connector.ev]
manifest   = "connector/connector.toml"
output_uri = "file://./landing"
target     = { catalog = "poc", schema = "main", table = "events" }
"#,
        )
        .unwrap();
        std::fs::create_dir(dir.path().join("connector")).unwrap();
        if let Some(text) = manifest {
            std::fs::write(dir.path().join("connector/connector.toml"), text).unwrap();
        }
        if program {
            std::fs::write(dir.path().join("connector/main.py"), "").unwrap();
        }
        validate_inner(&dir.path().join("rocky.toml")).unwrap()
    }

    const GOOD_MANIFEST: &str = r#"
protocol_version     = 0
name                 = "events"
command              = ["./main.py"]
state_schema_version = 1
egress_hosts         = []
"#;

    fn v067(out: &ValidateOutput) -> Vec<(&str, &str)> {
        out.messages
            .iter()
            .filter(|m| m.code == "V067")
            .map(|m| (m.severity.as_str(), m.message.as_str()))
            .collect()
    }

    /// A good manifest and program: V067 is `ok`, the project is valid, and
    /// V020 does not warn, since a connector-only project needs no pipeline.
    #[test]
    fn v067_ok_and_no_v020_for_a_connector_only_project() {
        let out = connector_project(Some(GOOD_MANIFEST), true);
        assert!(out.valid, "{:?}", out.messages);
        let msgs = v067(&out);
        assert_eq!(msgs.len(), 1, "{msgs:?}");
        assert_eq!(msgs[0].0, "ok");
        assert!(
            !out.messages.iter().any(|m| m.code == "V020"),
            "V020 must not warn when connectors are declared: {:?}",
            out.messages
        );
    }

    /// A manifest that is not there fails `rocky load`, so validate errors.
    #[test]
    fn v067_errors_on_a_missing_manifest() {
        let out = connector_project(None, true);
        assert!(!out.valid);
        let msgs = v067(&out);
        assert_eq!(msgs.len(), 1, "{msgs:?}");
        assert_eq!(msgs[0].0, "error");
        assert!(
            msgs[0].1.contains("cannot read the connector manifest"),
            "{msgs:?}"
        );
    }

    /// A manifest `rocky load` would refuse (an unknown key) is an error.
    #[test]
    fn v067_errors_on_an_invalid_manifest() {
        let bad = format!("{GOOD_MANIFEST}\nsurprise = true\n");
        let out = connector_project(Some(&bad), true);
        assert!(!out.valid);
        assert_eq!(v067(&out)[0].0, "error");
    }

    /// A relative program path that does not exist is an error; it names
    /// the path.
    #[test]
    fn v067_errors_on_a_missing_program() {
        let out = connector_project(Some(GOOD_MANIFEST), false);
        assert!(!out.valid);
        let msgs = v067(&out);
        assert_eq!(msgs[0].0, "error");
        assert!(msgs[0].1.contains("main.py"), "{msgs:?}");
    }

    /// A manifest with no `license` warns with V068 and stays valid; one
    /// with a license does not warn.
    #[test]
    fn v068_warns_when_the_manifest_declares_no_license() {
        let out = connector_project(Some(GOOD_MANIFEST), true);
        assert!(out.valid, "{:?}", out.messages);
        let v068: Vec<_> = out.messages.iter().filter(|m| m.code == "V068").collect();
        assert_eq!(v068.len(), 1, "{:?}", out.messages);
        assert_eq!(v068[0].severity, "warn");
        assert!(v068[0].message.contains("unknown"), "{:?}", v068[0]);

        let licensed = format!("{GOOD_MANIFEST}license = \"MIT\"\n");
        let out = connector_project(Some(&licensed), true);
        assert!(
            !out.messages.iter().any(|m| m.code == "V068"),
            "{:?}",
            out.messages
        );
    }

    /// A fresh `rocky connector init` scaffold, with the block it prints,
    /// validates: V067 passes, and the missing license is only a V068 warning.
    #[test]
    fn a_fresh_connector_scaffold_validates_with_only_a_v068_warning() {
        let dir = tempfile::tempdir().unwrap();
        let rel = std::path::Path::new("connectors/demo");
        crate::commands::scaffold_connector(
            "demo",
            Some(&dir.path().join(rel)),
            crate::commands::ConnectorLang::Python,
        )
        .unwrap();
        let block = crate::commands::connector_init::config_block("demo", rel)
            .replace("<catalog>", "poc")
            .replace("<schema>", "main");
        std::fs::write(
            dir.path().join("rocky.toml"),
            format!("[adapter]\ntype = \"duckdb\"\npath = \"poc.duckdb\"\n\n{block}"),
        )
        .unwrap();
        let out = validate_inner(&dir.path().join("rocky.toml")).unwrap();
        assert!(out.valid, "{:?}", out.messages);
        assert!(
            !out.messages.iter().any(|m| m.severity == "error"),
            "{:?}",
            out.messages
        );
        assert_eq!(v067(&out)[0].0, "ok", "{:?}", out.messages);
        let v068: Vec<_> = out.messages.iter().filter(|m| m.code == "V068").collect();
        assert_eq!(v068.len(), 1, "{:?}", out.messages);
        assert_eq!(v068[0].severity, "warn");
    }

    /// A bare program name is looked up on PATH at run time, so validate
    /// does not judge it.
    #[test]
    fn v067_does_not_judge_a_bare_program_name() {
        let manifest = GOOD_MANIFEST.replace("[\"./main.py\"]", "[\"some-connector\"]");
        let out = connector_project(Some(&manifest), false);
        assert!(out.valid, "{:?}", out.messages);
        assert_eq!(v067(&out)[0].0, "ok");
    }

    /// Without connectors, an empty project still warns V020.
    #[test]
    fn v020_still_warns_with_no_pipeline_and_no_connector() {
        let out = validate_toml("[adapter]\ntype = \"duckdb\"\n");
        assert!(
            out.messages
                .iter()
                .any(|m| m.code == "V020" && m.severity == "warn")
        );
    }

    /// Lints one `customer_facts` model (file `customer_facts.sql`) whose
    /// sidecar declared `name_declared` and `target_table_declared` (empty =
    /// omitted). Returns the L001 and L002 codes that fired.
    fn l001_l002_for(name_declared: &str, target_table_declared: &str) -> Vec<String> {
        use rocky_core::models::{Model, ModelConfig, SourceConfig, StrategyConfig, TargetConfig};
        let model = Model {
            drop_existing_kind: None,
            config: ModelConfig {
                name: "customer_facts".into(),
                depends_on: Vec::new(),
                strategy: StrategyConfig::FullRefresh,
                target: TargetConfig {
                    catalog: "analytics".into(),
                    schema: "marts".into(),
                    table: "customer_facts".into(),
                },
                sources: Vec::<SourceConfig>::new(),
                adapter: None,
                intent: None,
                freshness: None,
                tests: Vec::new(),
                format: None,
                format_options: None,
                classification: Default::default(),
                tags: Default::default(),
                governance: Default::default(),
                retention: None,
                budget: None,
                skip: None,
                name_declared: name_declared.into(),
                target_table_declared: target_table_declared.into(),
            },
            sql: "SELECT 1".into(),
            file_path: "/tmp/customer_facts.sql".into(),
            contract_path: None,
        };
        let toml_str = r#"
[adapter]
type = "duckdb"

[pipeline.t]
type = "transformation"
models = "models/**"
target.adapter = "default"
"#;
        let mut f = NamedTempFile::new().unwrap();
        f.write_all(toml_str.as_bytes()).unwrap();
        let cfg = rocky_core::config::load_rocky_config(f.path()).unwrap();
        let mut out = ValidateOutput::default();
        lint_config(&cfg, None, std::slice::from_ref(&model), &mut out);
        out.messages
            .into_iter()
            .map(|m| m.code)
            .filter(|c| c == "L001" || c == "L002")
            .collect()
    }

    /// A sidecar that omits both `name` and `target.table` gets neither
    /// "you can omit it" lint: there is nothing to omit.
    #[test]
    fn test_l001_l002_skip_keys_the_sidecar_omits() {
        assert!(l001_l002_for("", "").is_empty());
    }

    /// `name` omitted, `target.table` written as the filename stem: the
    /// table is redundant (it defaults to the name, which defaults to the
    /// stem), so L002 fires and L001 does not.
    #[test]
    fn test_l002_fires_on_a_written_table_when_name_is_omitted() {
        assert_eq!(l001_l002_for("", "customer_facts"), vec!["L002"]);
    }

    /// `name` written as the stem, `target.table` omitted: only L001 fires.
    /// Before, the omitted table read as the defaulted value and L002 fired.
    #[test]
    fn test_l001_fires_alone_when_only_the_name_is_written() {
        assert_eq!(l001_l002_for("customer_facts", ""), vec!["L001"]);
    }

    /// Both written literally and redundant: both lints fire.
    #[test]
    fn test_l001_l002_fire_when_both_keys_are_written() {
        assert_eq!(
            l001_l002_for("customer_facts", "customer_facts"),
            vec!["L001", "L002"]
        );
    }

    #[test]
    fn test_lint_fires_on_typical_poc() {
        let out = validate_toml(
            r#"
[adapter.local]
type = "duckdb"
path = "poc.duckdb"

[pipeline.poc]
type = "replication"
strategy = "full_refresh"

[pipeline.poc.source]
adapter = "local"

[pipeline.poc.source.schema_pattern]
prefix = "raw__"
separator = "__"
components = ["source"]

[pipeline.poc.target]
adapter = "local"
catalog_template = "poc"
schema_template = "demo"

[pipeline.poc.target.governance]
auto_create_catalogs = false
auto_create_schemas = false

[state]
backend = "local"
"#,
        );
        assert!(out.valid);
        let lint_codes: Vec<&str> = out
            .messages
            .iter()
            .filter(|m| m.severity == "lint")
            .map(|m| m.code.as_str())
            .collect();
        // Should fire: L004 (state backend), L006 x2 (governance), L007 (adapter)
        // Note: L005 (pipeline type) was removed — the `type` field is now the
        // enum discriminator and not a lintable config value.
        assert!(
            lint_codes.contains(&"L004"),
            "expected L004 (state backend)"
        );
        assert!(
            lint_codes.contains(&"L006"),
            "expected L006 (governance defaults)"
        );
        assert!(
            lint_codes.contains(&"L007"),
            "expected L007 (adapter repetition)"
        );
    }

    /// #2005: L004 and L006 must fire only when the document actually
    /// WRITES the key they're about — this config sets neither `[state]`
    /// nor `auto_create_catalogs`/`auto_create_schemas`, so both are
    /// silently defaulted, not something the author wrote and could omit.
    /// Before the fix, both lints fired here anyway (reading the
    /// post-default struct, which can't tell "written" from "defaulted").
    #[test]
    fn test_l004_l006_do_not_fire_when_the_keys_are_absent() {
        let out = validate_toml(
            r#"
[adapter.local]
type = "duckdb"
path = "poc.duckdb"

[pipeline.poc]
type = "replication"

[pipeline.poc.source]
adapter = "local"

[pipeline.poc.source.schema_pattern]
prefix = "raw__"
separator = "__"
components = ["source"]

[pipeline.poc.target]
adapter = "local"
catalog_template = "poc"
schema_template = "demo"
"#,
        );
        let lint_codes: Vec<&str> = out
            .messages
            .iter()
            .filter(|m| m.severity == "lint")
            .map(|m| m.code.as_str())
            .collect();
        assert!(
            !lint_codes.contains(&"L004"),
            "L004 must not fire when [state] is absent: {:?}",
            out.messages
        );
        assert!(
            !lint_codes.contains(&"L006"),
            "L006 must not fire when auto_create_catalogs/schemas are absent: {:?}",
            out.messages
        );
    }

    /// Counter-check pinned separately from `test_lint_fires_on_typical_poc`:
    /// a config using the `[pipelines.<name>]` PLURAL spelling (a supported
    /// alias) must resolve the raw-presence lookup the same way as the
    /// singular `[pipeline.<name>]` spelling.
    #[test]
    fn test_l006_still_fires_with_plural_pipelines_spelling() {
        let out = validate_toml(
            r#"
[adapter.local]
type = "duckdb"
path = "poc.duckdb"

[pipelines.poc]
type = "replication"

[pipelines.poc.source]
adapter = "local"

[pipelines.poc.source.schema_pattern]
prefix = "raw__"
separator = "__"
components = ["source"]

[pipelines.poc.target]
adapter = "local"
catalog_template = "poc"
schema_template = "demo"

[pipelines.poc.target.governance]
auto_create_catalogs = false
"#,
        );
        let l006: Vec<_> = out.messages.iter().filter(|m| m.code == "L006").collect();
        assert_eq!(
            l006.len(),
            1,
            "expected exactly one L006 (auto_create_catalogs only): {:?}",
            out.messages
        );
    }

    #[test]
    fn test_error_and_warning_render_with_distinct_prefixes() {
        // Errors must be visually distinguishable from warnings in the
        // human-readable output — they previously shared `  !! `.
        assert_eq!(severity_prefix("error"), " ERR ");
        assert_eq!(severity_prefix("warn"), "  !! ");
        assert_ne!(severity_prefix("error"), severity_prefix("warn"));
        assert_eq!(severity_prefix("ok"), "  ok ");
        assert_eq!(severity_prefix("lint"), " note");
    }

    /// A project in a temp dir with `products/revenue_daily.toml` and the
    /// given `rocky.toml` body after a DuckDB adapter.
    fn validate_with_product(extra: &str) -> ValidateOutput {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(dir.path().join("products")).unwrap();
        std::fs::write(
            dir.path().join("products/revenue_daily.toml"),
            include_str!("../../../rocky-core/src/product/testdata/revenue_daily.spec.toml"),
        )
        .unwrap();
        let config = dir.path().join("rocky.toml");
        std::fs::write(
            &config,
            format!("[adapter]\ntype = \"duckdb\"\npath = \"x.db\"\n\n{extra}"),
        )
        .unwrap();
        validate_inner(&config).unwrap()
    }

    #[test]
    fn a_product_budget_naming_no_product_is_a_v065_warning() {
        let out = validate_with_product(
            "[product_budget.revenue_daily]\nmax_usd = 1\n\n[product_budget.nope]\nmax_usd = 1\n",
        );
        let hits: Vec<_> = out.messages.iter().filter(|m| m.code == "V065").collect();
        assert_eq!(hits.len(), 1, "{:?}", out.messages);
        assert_eq!(hits[0].severity, "warn");
        assert_eq!(hits[0].field.as_deref(), Some("product_budget.nope"));
        // The default retention keeps a year: no V066.
        assert_eq!(codes(&out, "V066"), 0, "{:?}", out.messages);
    }

    #[test]
    fn short_history_retention_with_a_product_budget_is_a_v066_warning() {
        let budget = "[product_budget.revenue_daily]\nmax_usd = 1\n";
        let short =
            validate_with_product(&format!("{budget}\n[state.retention]\nmax_age_days = 61\n"));
        assert_eq!(codes(&short, "V066"), 1, "{:?}", short.messages);
        let enough =
            validate_with_product(&format!("{budget}\n[state.retention]\nmax_age_days = 62\n"));
        assert_eq!(codes(&enough, "V066"), 0, "{:?}", enough.messages);
        // Without a budget, short retention is not this warning's business.
        let no_budget = validate_with_product("[state.retention]\nmax_age_days = 10\n");
        assert_eq!(codes(&no_budget, "V066"), 0, "{:?}", no_budget.messages);
    }

    #[test]
    fn an_invalid_product_budget_limit_is_a_v046_error_on_its_field() {
        let out = validate_with_product("[product_budget.revenue_daily]\nmax_usd = -1\n");
        assert!(!out.valid);
        assert!(
            out.messages.iter().any(|m| m.code == "V046"
                && m.field.as_deref() == Some("product_budget.revenue_daily.max_usd")),
            "{:?}",
            out.messages
        );
    }

    /// A transformation project on `adapter_type` with one scheduled pipeline
    /// whose single model uses `strategy` (a sidecar `[strategy]` body, or
    /// empty for the full-refresh default) and the default SQL.
    fn scheduled_transformation(adapter_type: &str, strategy: &str) -> tempfile::TempDir {
        // A time_interval or microbatch model must bound its rows with
        // `@start_date` / `@end_date` (E024); other models read a source
        // column straight through, so the incremental watermark filter has a
        // column to land on (E046).
        let sql = if strategy.contains("time_interval") || strategy.contains("microbatch") {
            "SELECT id, ts FROM raw.orders WHERE ts >= @start_date AND ts < @end_date"
        } else {
            "SELECT id, ts FROM raw.orders"
        };
        scheduled_transformation_sql(adapter_type, strategy, sql)
    }

    /// [`scheduled_transformation`] with the model's SQL given. The model
    /// writes `c.s.orders`.
    fn scheduled_transformation_sql(
        adapter_type: &str,
        strategy: &str,
        sql: &str,
    ) -> tempfile::TempDir {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("rocky.toml"),
            format!(
                "[adapter]\ntype = \"{adapter_type}\"\npath = \"wh.duckdb\"\n\n\
                 [pipeline.silver]\ntype = \"transformation\"\n\n\
                 [pipeline.silver.target]\n\n\
                 [pipeline.silver.schedule]\ncron = \"0 * * * *\"\n"
            ),
        )
        .unwrap();
        let models = dir.path().join("models");
        std::fs::create_dir_all(&models).unwrap();
        std::fs::write(
            models.join("orders.toml"),
            format!(
                "name = \"orders\"\n[target]\ncatalog = \"c\"\nschema = \"s\"\n\
                 table = \"orders\"\n{strategy}"
            ),
        )
        .unwrap();
        std::fs::write(models.join("orders.sql"), sql).unwrap();
        // Every V069 assertion must sit on a model that compiles, so the
        // fixture fails here if it would not compile.
        let compiled = rocky_compiler::compile::compile(&rocky_compiler::compile::CompilerConfig {
            models_dir: models,
            ..Default::default()
        })
        .unwrap();
        assert!(
            !compiled.has_errors,
            "the fixture model must compile: {:?}",
            compiled.diagnostics
        );
        dir
    }

    fn v069(out: &ValidateOutput) -> Vec<&ValidateMessage> {
        out.messages.iter().filter(|m| m.code == "V069").collect()
    }

    fn v069_message(adapter_type: &str, strategy: &str) -> String {
        v069_message_for(&scheduled_transformation(adapter_type, strategy))
    }

    fn v069_message_for(dir: &tempfile::TempDir) -> String {
        let out = validate_inner(&dir.path().join("rocky.toml")).unwrap();
        let hits = v069(&out);
        assert_eq!(hits.len(), 1, "{:?}", out.messages);
        assert_eq!(hits[0].severity, "ok");
        hits[0].message.clone()
    }

    const EPHEMERAL: &str = "[strategy]\ntype = \"ephemeral\"\n";

    #[test]
    fn an_ephemeral_only_pipeline_is_rerun_safe() {
        let dir = scheduled_transformation("duckdb", EPHEMERAL);
        let out = validate_inner(&dir.path().join("rocky.toml")).unwrap();
        let hits = v069(&out);
        assert_eq!(hits.len(), 1, "{:?}", out.messages);
        assert_eq!(hits[0].severity, "ok");
        assert_eq!(hits[0].message, "pipeline.silver: rerun_safe");
        assert_eq!(hits[0].field.as_deref(), Some("pipeline.silver.schedule"));
    }

    /// A full refresh is a write, so it is not safe on any adapter: it can
    /// read another model of its pipeline and mix two runs' inputs.
    #[test]
    fn a_full_refresh_model_is_not_rerun_safe() {
        for adapter_type in ["duckdb", "databricks"] {
            let message = v069_message(adapter_type, "");
            assert!(
                message
                    .starts_with("pipeline.silver: not_rerun_safe (model 'orders': full_refresh")
                    && message.contains("lineage cannot prove no self-read"),
                "{adapter_type}: {message}"
            );
        }
    }

    #[test]
    fn a_delete_insert_model_on_databricks_is_not_rerun_safe() {
        let message = v069_message(
            "databricks",
            "[strategy]\ntype = \"delete_insert\"\npartition_by = [\"id\"]\n",
        );
        assert!(
            message.starts_with("pipeline.silver: not_rerun_safe (model 'orders': delete_insert"),
            "{message}"
        );
    }

    #[test]
    fn a_scheduled_replication_pipeline_is_not_rerun_safe() {
        let out = validate_toml(&trigger_toml(
            "",
            "",
            "[pipeline.raw.schedule]\ncron = \"0 * * * *\"",
        ));
        let hits = v069(&out);
        assert_eq!(hits.len(), 1, "{:?}", out.messages);
        assert!(
            hits[0]
                .message
                .starts_with("pipeline.raw: not_rerun_safe (a replication pipeline writes"),
            "{}",
            hits[0].message
        );
    }

    /// The loader lowers a declared `microbatch` to `time_interval`, so the
    /// class V069 prints for it is the time_interval class.
    #[test]
    fn time_interval_and_microbatch_models_are_not_rerun_safe() {
        let microbatch = "[strategy]\ntype = \"microbatch\"\ntimestamp_column = \"ts\"\ngranularity = \"hour\"\n";
        let interval =
            "[strategy]\ntype = \"time_interval\"\ntime_column = \"ts\"\ngranularity = \"hour\"\n";
        let message = v069_message("duckdb", interval);
        assert_eq!(v069_message("duckdb", microbatch), message);
        assert!(
            message.starts_with("pipeline.silver: not_rerun_safe (model 'orders': time_interval")
                && message.contains("a row outside the window"),
            "{message}"
        );
    }

    #[test]
    fn merge_and_incremental_models_are_not_rerun_safe() {
        let merge = v069_message(
            "duckdb",
            "[strategy]\ntype = \"merge\"\nunique_key = [\"id\"]\n",
        );
        assert!(
            merge.starts_with("pipeline.silver: not_rerun_safe (model 'orders': merge")
                && merge.contains("a NULL key re-inserts on every run"),
            "{merge}"
        );
        let base = "[strategy]\ntype = \"incremental\"\ntimestamp_column = \"ts\"\n";
        for extra in ["", "lookback = \"3 days\"\n", "unique_key = [\"id\"]\n"] {
            let message = v069_message("duckdb", &format!("{base}{extra}"));
            assert!(
                message.starts_with("pipeline.silver: not_rerun_safe (model 'orders': incremental")
                    && message.contains("a lookback or a filter on another column"),
                "{extra:?}: {message}"
            );
        }
    }

    /// A scheduled quality pipeline on DuckDB, with `checks` appended.
    fn scheduled_quality(checks: &str) -> String {
        format!(
            r#"
[adapter.wh]
type = "duckdb"
path = "x.db"

[pipeline.q]
type = "quality"

[pipeline.q.target]
adapter = "wh"

[pipeline.q.schedule]
cron = "0 * * * *"

[pipeline.q.checks]
enabled = true
{checks}
"#
        )
    }

    fn v069_toml(toml: &str) -> String {
        let out = validate_toml(toml);
        let hits = v069(&out);
        assert_eq!(hits.len(), 1, "{:?}", out.messages);
        hits[0].message.clone()
    }

    #[test]
    fn a_quality_pipeline_is_safe_unless_it_quarantines_or_runs_custom_sql() {
        assert_eq!(v069_toml(&scheduled_quality("")), "pipeline.q: rerun_safe");
        let quarantine = v069_toml(&scheduled_quality(
            "[pipeline.q.checks.quarantine]\nenabled = true\nmode = \"split\"\n",
        ));
        assert!(
            quarantine.starts_with("pipeline.q: not_rerun_safe (quarantine"),
            "{quarantine}"
        );
        let custom = v069_toml(&scheduled_quality(
            "[[pipeline.q.checks.custom]]\nname = \"c\"\nsql = \"SELECT 1\"\n",
        ));
        assert!(
            custom.starts_with("pipeline.q: not_rerun_safe (a [[checks.custom]] check"),
            "{custom}"
        );
    }

    /// A scheduled full-refresh replication pipeline on DuckDB, with
    /// `checks` appended to the pipeline.
    fn scheduled_full_refresh_replication(checks: &str) -> String {
        format!(
            r#"
[adapter.wh]
type = "duckdb"
path = "x.db"

[pipeline.raw]
type = "replication"
strategy = "full_refresh"

[pipeline.raw.source]
adapter = "wh"

[pipeline.raw.source.schema_pattern]
prefix = "src__"
separator = "__"
components = ["source"]

[pipeline.raw.target]
adapter = "wh"
catalog_template = "wh"
schema_template = "raw__{{source}}"

[pipeline.raw.schedule]
cron = "0 * * * *"

{checks}
"#
        )
    }

    /// The replication reason names the custom check SQL only when the
    /// pipeline has one, through the real `rocky validate` call site.
    #[test]
    fn a_replication_pipeline_with_a_custom_check_names_it_in_validate() {
        let plain = v069_toml(&scheduled_full_refresh_replication(""));
        assert!(
            plain.starts_with("pipeline.raw: not_rerun_safe (") && !plain.contains("checks.custom"),
            "{plain}"
        );
        let checked = v069_toml(&scheduled_full_refresh_replication(
            "[[pipeline.raw.checks.custom]]\nname = \"c\"\nsql = \"DELETE FROM t\"\n",
        ));
        assert!(
            checked.starts_with("pipeline.raw: not_rerun_safe (")
                && checked.contains("checks.custom"),
            "{checked}"
        );
    }

    /// A `[hook.*]` shell command can write anything, so it makes an
    /// otherwise safe pipeline not safe. So does a webhook: a `generic`
    /// one can POST to a warehouse SQL API.
    #[test]
    fn a_shell_hook_makes_a_safe_pipeline_not_rerun_safe() {
        let dir = scheduled_transformation("duckdb", EPHEMERAL);
        let path = dir.path().join("rocky.toml");
        let base = std::fs::read_to_string(&path).unwrap();
        assert_eq!(v069_message_for(&dir), "pipeline.silver: rerun_safe");

        std::fs::write(
            &path,
            format!("{base}\n[hook.on_pipeline_complete]\ncommand = \"./notify.sh\"\n"),
        )
        .unwrap();
        let message = v069_message_for(&dir);
        assert!(
            message.starts_with("pipeline.silver: not_rerun_safe (a [hook.*] shell command"),
            "{message}"
        );

        for webhook in [
            "[hook.webhooks.on_pipeline_complete]\nurl = \"https://example.com/h\"\n",
            "[hook.webhooks.on_pipeline_complete]\nurl = \"https://example.com/sql\"\npreset = \"generic\"\nbody_template = \"{}\"\n",
        ] {
            std::fs::write(&path, format!("{base}\n{webhook}")).unwrap();
            let message = v069_message_for(&dir);
            assert!(
                message.starts_with(
                    "pipeline.silver: not_rerun_safe (a [hook.*] shell command or webhook"
                ),
                "{message}"
            );
        }
    }

    /// A run creates the project functions an ephemeral model calls, and
    /// tags every model, so neither is a pipeline that writes nothing.
    #[test]
    fn an_ephemeral_model_with_a_function_or_tags_is_not_rerun_safe() {
        let tagged = scheduled_transformation(
            "duckdb",
            &format!("{EPHEMERAL}\n[governance.tags]\ndomain = \"finance\"\n"),
        );
        let message = v069_message_for(&tagged);
        assert!(
            message.starts_with(
                "pipeline.silver: not_rerun_safe (model 'orders' sets [governance.tags]"
            ),
            "{message}"
        );

        let dir = scheduled_transformation("duckdb", EPHEMERAL);
        assert_eq!(v069_message_for(&dir), "pipeline.silver: rerun_safe");
        std::fs::write(
            dir.path().join("models").join("orders.sql"),
            "SELECT id, cents_to_dollars(id) AS d FROM raw.orders",
        )
        .unwrap();
        let functions = dir.path().join("functions");
        std::fs::create_dir_all(&functions).unwrap();
        std::fs::write(
            functions.join("cents_to_dollars.toml"),
            "returns = \"DOUBLE\"\n[[arguments]]\nname = \"cents\"\ntype = \"BIGINT\"\n",
        )
        .unwrap();
        std::fs::write(functions.join("cents_to_dollars.sql"), "cents / 100.0").unwrap();
        let message = v069_message_for(&dir);
        assert!(
            message.contains("calls the project function 'cents_to_dollars'"),
            "{message}"
        );
    }

    /// A run substitutes `@var()` before it finds the functions a model calls,
    /// so a call written through an inline-default `@var` is still a call. A
    /// variable with no default hides the SQL, so it fails closed.
    #[test]
    fn a_function_call_behind_a_var_is_not_rerun_safe() {
        let dir = scheduled_transformation("duckdb", EPHEMERAL);
        let functions = dir.path().join("functions");
        std::fs::create_dir_all(&functions).unwrap();
        std::fs::write(
            functions.join("cents_to_dollars.toml"),
            "returns = \"DOUBLE\"\n[[arguments]]\nname = \"cents\"\ntype = \"BIGINT\"\n",
        )
        .unwrap();
        std::fs::write(functions.join("cents_to_dollars.sql"), "cents / 100.0").unwrap();
        let model = dir.path().join("models").join("orders.sql");

        std::fs::write(
            &model,
            "SELECT @var(f, cents_to_dollars)(id) AS d FROM raw.orders",
        )
        .unwrap();
        let message = v069_message_for(&dir);
        assert!(
            message.contains("calls the project function 'cents_to_dollars'"),
            "{message}"
        );

        std::fs::write(&model, "SELECT @var(f)(id) AS d FROM raw.orders").unwrap();
        let message = v069_message_for(&dir);
        assert!(
            message.starts_with("pipeline.silver: not_rerun_safe (")
                && message.contains("leaves an `@var(` in its SQL"),
            "{message}"
        );
    }

    /// A run skips `@var(` inside a SQL comment, so the text stays in the SQL.
    /// The leftover check must class that model not safe, with a reason that
    /// is true for a comment too.
    #[test]
    fn a_var_left_in_a_sql_comment_is_not_rerun_safe() {
        let dir = scheduled_transformation("duckdb", EPHEMERAL);
        let model = dir.path().join("models").join("orders.sql");
        std::fs::write(
            &model,
            "-- @var(f, cents_to_dollars)(id)\nSELECT id FROM raw.orders",
        )
        .unwrap();
        let message = v069_message_for(&dir);
        assert!(
            message.starts_with("pipeline.silver: not_rerun_safe (")
                && message.contains("leaves an `@var(` in its SQL")
                && message.contains("or one inside a comment"),
            "{message}"
        );
    }

    /// The V069 call site, like the classifier, must name every variant: a
    /// catch-all arm would class a new pipeline type or write without a
    /// compile error.
    #[test]
    fn the_rerun_safety_call_site_has_no_catch_all_arm() {
        const SOURCE: &str = include_str!("validate.rs");
        let start = SOURCE
            .find("fn rerun_safety_message(")
            .expect("the V069 builder is present");
        let len = SOURCE[start..]
            .find("/// Validation for a pipeline's optional `[schedule]` block")
            .expect("the V069 builders end before the schedule validation");
        let arms = rocky_core::rerun_safety::catch_all_match_arms(&SOURCE[start..start + len]);
        assert!(arms.is_empty(), "a catch-all match arm crept in: {arms:#?}");
    }

    #[test]
    fn an_unscheduled_pipeline_gets_no_rerun_safety_message() {
        let out = validate_toml(&trigger_toml("", "", ""));
        assert!(v069(&out).is_empty(), "{:?}", out.messages);
    }
}
