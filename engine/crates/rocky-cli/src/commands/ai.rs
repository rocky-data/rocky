//! `rocky ai` — AI intent layer: generate, explain, sync, test.

use std::path::{Path, PathBuf};

use anyhow::{Context, Result};

use rocky_ai::client::{AiConfig, DEFAULT_MAX_TOKENS, LlmClient};
use rocky_ai::generate;
use rocky_ai::residency::AiResidency;
use rocky_ai::sidecar::{SidecarMaterialization, SidecarTarget, write_model_files};
use rocky_ai::usage::UsageRecorder;
use rocky_compiler::compile::{CompileResult, CompilerConfig, compile};
use rocky_compiler::operand_check::TargetDialects;
use rocky_compiler::types::TypedColumn;
use rocky_core::redacted::RedactedString;

use crate::output::{
    AiExplainOutput, AiExplanation, AiGenerateOutput, AiSyncOutput, AiSyncProposal,
    AiTestAssertion, AiTestModelResult, AiTestOutput, print_json,
};

const VERSION: &str = env!("CARGO_PKG_VERSION");
const ANTHROPIC_API_KEY_VAR: &str = "ANTHROPIC_API_KEY";

/// Pick the validation format for a model from its source file path: `.rocky`
/// files are Rocky DSL, everything else (notably `.sql`) is raw SQL.
fn proposed_source_format(file_path: &std::path::Path) -> &'static str {
    if file_path
        .extension()
        .is_some_and(|ext| ext.eq_ignore_ascii_case("rocky"))
    {
        "rocky"
    } else {
        "sql"
    }
}

/// The refusal for a command asked, by name, to write the files of a model
/// that has none of its own ([`rocky_core::models::Model::has_own_file`]).
/// `None` when the model has its own file.
fn no_own_file_refusal(model: &rocky_core::models::Model, flag: &str) -> Option<String> {
    if model.has_own_file() {
        return None;
    }
    let name = &model.config.name;
    let use_instead = model
        .config
        .governance
        .version
        .as_ref()
        .filter(|v| v.is_latest_alias())
        .map(|v| {
            format!(
                " '{name}' is the view over the latest version of a versioned model. Run the \
                 command for '{}' instead.",
                rocky_core::model_governance::versioned_name(&v.model, v.latest_version)
            )
        })
        .unwrap_or_default();
    Some(format!(
        "`{flag}` cannot write '{name}': it has no `.sql` or `.rocky` file of its own ({} \
         declares it).{use_instead}",
        model.file_path.display()
    ))
}

/// Read the AI settings from environment + project config. The client is
/// built later by [`AiSetup::client`], once the caller knows which data its
/// requests carry (V062).
///
/// Reads `[ai] max_tokens` from `rocky.toml`. A project with NO `rocky.toml`
/// falls back to [`DEFAULT_MAX_TOKENS`], so `rocky ai` keeps working in a
/// greenfield project. A `rocky.toml` that is PRESENT and does not load
/// REFUSES (#1680) rather than silently using the default — the configured
/// ceiling is the one the operator chose, and a truncated completion is not a
/// visible failure.
///
/// This matters most for `rocky ai generate`, whose own compile is
/// `compile_project(..).ok()` — a deliberate degrade to unschema'd generation.
/// That `.ok()` swallows the compile-side config refusal, so this is the only
/// place `rocky ai generate` can see a broken config at all.
///
/// Credential-TOLERANT: `rocky ai` talks to the Anthropic API, never to the
/// warehouse, so an unset `${DATABRICKS_HOST}` must not block it (#1536).
/// Under the strict loader this site used before, that unset variable silently
/// discarded a configured `max_tokens`.
///
/// `api_key` is wrapped in [`RedactedString`] so any future `?config` /
/// `{:?}` formatting in trace output prints `***` instead of the secret.
fn ai_setup(config_path: &Path) -> Result<AiSetup> {
    // The config is read BEFORE the API key, deliberately. A broken
    // `rocky.toml` is a project-level fault the operator must fix either way,
    // and reading it first is what makes this refusal reachable from a unit
    // test without setting a process-wide environment variable (`set_var` is
    // `unsafe` on edition 2024 and racy across test threads). The only
    // behaviour this reorders is the message a user with NEITHER a key NOR a
    // loadable config sees: the config error rather than the key error.
    let project = rocky_core::config::load_optional_project_config(Some(config_path))
        .with_context(|| format!("failed to load config from {}", config_path.display()))?;
    let ai_section = project.as_ref().map(|cfg| &cfg.ai);
    let max_tokens = ai_section.map_or(DEFAULT_MAX_TOKENS, |ai| ai.max_tokens);
    let base_url =
        rocky_ai::client::resolve_base_url(ai_section.and_then(|ai| ai.base_url.clone()));

    let api_key = std::env::var(ANTHROPIC_API_KEY_VAR)
        .context("ANTHROPIC_API_KEY not set. Set it to use `rocky ai`.")?;

    let config = AiConfig {
        provider: "anthropic".to_string(),
        model: "claude-sonnet-4-6".to_string(),
        api_key: RedactedString::new(api_key),
        default_format: "rocky".to_string(),
        max_attempts: 3,
        max_tokens,
        base_url,
    };

    Ok(AiSetup {
        project,
        config_path: config_path.to_path_buf(),
        ai: config,
    })
}

/// The AI settings of one `rocky ai*` command, read before its compile.
struct AiSetup {
    project: Option<rocky_core::config::RockyConfig>,
    config_path: PathBuf,
    ai: AiConfig,
}

impl AiSetup {
    /// Build the client for requests that carry the schemas of `models`
    /// (project models) and `tables` (other tables). Refuses with V062,
    /// before any request is sent, when that data may not go to the `[ai]`
    /// endpoint's region. Each command builds one client for all its
    /// requests, so one refused item refuses every request of the command.
    fn client(&self, models: &[&str], tables: &[&str]) -> Result<LlmClient> {
        let data = rocky_ai::residency::data_regions(
            self.project.as_ref(),
            &self.config_path,
            models,
            tables,
        );
        let residency = AiResidency::for_data(self.project.as_ref(), &data);
        LlmClient::new(self.ai.clone(), residency).map_err(|e| anyhow::anyhow!("{e}"))
    }

    /// [`Self::client`] for requests about `models`: each model's own schema
    /// and the schemas of its direct upstreams (`with_upstreams`).
    fn client_for_models(
        &self,
        result: &CompileResult,
        models: &[&rocky_core::models::Model],
        with_upstreams: bool,
    ) -> Result<LlmClient> {
        let mut model_names: Vec<String> = Vec::new();
        let mut tables: Vec<String> = Vec::new();
        for model in models {
            model_names.push(model.config.name.clone());
            if with_upstreams {
                let (up_models, up_tables) =
                    rocky_ai::residency::upstream_schemas(result, &model.config.name);
                model_names.extend(up_models);
                tables.extend(up_tables);
            }
        }
        model_names.sort();
        model_names.dedup();
        tables.sort();
        tables.dedup();
        let model_refs: Vec<&str> = model_names.iter().map(String::as_str).collect();
        let table_refs: Vec<&str> = tables.iter().map(String::as_str).collect();
        self.client(&model_refs, &table_refs)
    }
}

/// Compile the project from a models directory.
///
/// Source schemas flow from the persisted cache (populated by
/// `rocky run` / `rocky discover --with-schemas`) so the AI prompt is
/// grounded in real warehouse types when the cache is warm. Cold cache
/// degrades to empty.
///
/// `cache_ttl_override` is the CLI `--cache-ttl` flag from PR 4.
fn compile_project(
    config_path: &Path,
    state_path: &Path,
    models_dir: &str,
    cache_ttl_override: Option<u64>,
) -> Result<CompileResult> {
    // A `rocky.toml` that is present and does not load refuses (#1625) — the
    // AI commands ground their prompts in these types, so a silently cold map
    // is a silently worse answer.
    let source_schemas = crate::source_schemas::load_project_source_schemas(
        config_path,
        state_path,
        cache_ttl_override,
    )?;

    let config = CompilerConfig {
        models_dir: PathBuf::from(models_dir),
        contracts_dir: None,
        source_schemas,
        // Each model's warehouse, so a cast's column type matches
        // `rocky compile` (#2342).
        target_dialects: super::compile::target_dialects_at(config_path),
        ..Default::default()
    };
    compile(&config).map_err(|e| anyhow::anyhow!("{e}"))
}

/// Typed schemas bucketed by origin for prompt rendering.
///
/// `(existing-models, source-tables)`. Public so the in-process MCP server
/// (`rocky-mcp`) can consume the same bucketing via [`build_schema_context`].
pub type SchemaBuckets = (
    Vec<(String, Vec<TypedColumn>)>,
    Vec<(String, Vec<TypedColumn>)>,
);

/// Split `CompileResult.type_check.typed_models` into (existing-models,
/// source-tables) for the AI prompt. Source tables are distinguished by the
/// dotted schema.table naming convention used in Rocky sources; anything
/// else is treated as an existing model. This is best-effort classification
/// — the prompt tolerates either bucket without losing correctness.
///
/// Exposed for the in-process MCP server (`rocky-mcp`), whose `inspect_schema`
/// tool reuses the same (models, sources) bucketing the `rocky ai` prompt uses.
pub fn build_schema_context(result: &CompileResult) -> SchemaBuckets {
    let mut model_schemas = Vec::new();
    let mut source_tables = Vec::new();

    for (name, cols) in &result.type_check.typed_models {
        if name.contains('.') {
            source_tables.push((name.clone(), cols.clone()));
        } else {
            model_schemas.push((name.clone(), cols.clone()));
        }
    }

    (model_schemas, source_tables)
}

/// Execute `rocky ai "intent"` — generate a model from natural language.
///
/// Grounds the LLM prompt in the project's typed schemas (existing models
/// and, once warehouse discovery is plumbed through, source tables) so
/// generated code references real columns with correct types. The generated
/// model is then typechecked inside the full project graph rather than in
/// isolation — upstream typed schemas propagate into its output type, which
/// matters for downstream models and contract validation. Rocky's
/// typechecker is lenient on unresolved columns today, so schema grounding
/// in the prompt is the primary mechanism preventing hallucinated columns.
#[allow(clippy::too_many_arguments)]
pub async fn run_ai(
    config_path: &Path,
    state_path: &Path,
    intent: &str,
    format: Option<&str>,
    models_dir: &str,
    output_json: bool,
    cache_ttl_override: Option<u64>,
    materialization: &str,
    unique_key: Option<Vec<String>>,
    target: Option<&str>,
    overwrite: bool,
) -> Result<()> {
    let setup = ai_setup(config_path)?;
    let fmt = format.unwrap_or("rocky");

    // Validate sidecar inputs up-front — failing here costs no LLM tokens.
    // Materialization parsing also refuses `incremental` (#1990) before we
    // make the API call.
    let parsed_materialization = SidecarMaterialization::parse(materialization, unique_key)
        .map_err(|e| anyhow::anyhow!("{e}"))?;
    let parsed_target_override = match target {
        Some(value) => Some(SidecarTarget::parse(value).map_err(|e| anyhow::anyhow!("{e}"))?),
        None => None,
    };

    // Sanity check: `--materialization merge` without `--unique-key` emits
    // a sidecar that `rocky run` rejects at load time (`StrategyConfig::Merge`
    // requires `unique_key`). Warn rather than fail so the legacy
    // "fill it in later" workflow still works.
    if let SidecarMaterialization::Merge { unique_key: None } = &parsed_materialization {
        tracing::warn!(
            "--materialization merge was passed without --unique-key; the emitted sidecar is incomplete and `rocky run` will reject it until you fill in [strategy] unique_key"
        );
    }

    // Best-effort compile of the project to ground the prompt.
    // If it fails (missing dir, parse errors, etc.) we degrade to unschema'd
    // generation rather than refusing.
    let compile_result =
        compile_project(config_path, state_path, models_dir, cache_ttl_override).ok();

    let (model_schemas, source_tables) = match &compile_result {
        Some(r) => build_schema_context(r),
        None => (Vec::new(), Vec::new()),
    };

    // The prompt carries every schema above: the client refuses (V062)
    // before any request when one of them may not go to the AI endpoint.
    let client = {
        let models: Vec<&str> = model_schemas.iter().map(|(n, _)| n.as_str()).collect();
        let tables: Vec<&str> = source_tables.iter().map(|(n, _)| n.as_str()).collect();
        setup.client(&models, &tables)?
    };
    // Every call is recorded for `rocky cost`, even when generation fails.
    // The model is named once generation knows it.
    let recorder = UsageRecorder::collect("ai");
    let _persist = recorder.persist_on_drop(state_path);
    let client = client.with_usage_sink(recorder.sink());

    // Missing (not implemented): validation gets empty `source_schemas`
    // until `rocky-ai`'s generate callpath is audited. The
    // `ValidationContext`-bound `source_schemas` differs from
    // the `CompilerConfig.source_schemas` wired above. Empty maps here keep
    // AI validation's behaviour unchanged; swapping them for the cache
    // loader would change prompt grounding in ways that want a dedicated
    // review against `rocky-ai::generate::ValidationContext` semantics.
    let empty_source_schemas = std::collections::HashMap::new();
    let validation_context = compile_result
        .as_ref()
        .map(|r| generate::ValidationContext {
            project_models: &r.project.models,
            source_schemas: &empty_source_schemas,
        });

    // `--target` goes IN to generation, not on after it.
    //
    // It used to be applied only when writing the sidecar, so verification
    // typechecked the model against the default `generated.ai.<name>` and
    // then something else was written to disk. `rocky ai "<intent>" --target
    // c.s.shared` could therefore report a clean compile-verify while writing
    // a model that duplicates an existing model's physical target (#1302).
    // `generate_model` falls back to the same default when this is `None`.
    let target_dialects = super::compile::target_dialects_at(config_path);
    let result = generate::generate_model(
        intent,
        &model_schemas,
        &source_tables,
        fmt,
        &client,
        3,
        generate::Verification {
            target_dialects: Some(&target_dialects),
            context: validation_context.as_ref(),
            target: parsed_target_override.as_ref(),
            materialization: Some(&parsed_materialization),
        },
    )
    .await
    .map_err(|e| anyhow::anyhow!("{e}"))?;
    recorder.label_unlabelled(&result.name);

    // Literally the value verification used, not a second derivation of it.
    let resolved_target = result.target.clone();

    let dir = std::path::Path::new(models_dir);
    let written = write_model_files(
        dir,
        &result.name,
        &result.format,
        &result.source,
        &parsed_materialization,
        &resolved_target,
        overwrite,
    )
    .map_err(|e| anyhow::anyhow!("{e}"))?;

    let body_path = written.body_path.display().to_string();
    let sidecar_path = written.sidecar_path.display().to_string();

    if output_json {
        let output = AiGenerateOutput {
            version: VERSION.to_string(),
            command: "ai".to_string(),
            intent: intent.to_string(),
            format: result.format.clone(),
            name: result.name.clone(),
            source: result.source.clone(),
            attempts: result.attempts,
            body_path: Some(body_path),
            sidecar_path: Some(sidecar_path),
        };
        print_json(&output)?;
    } else {
        println!("Generated model: {} ({})", result.name, result.format);
        println!("Attempts: {}", result.attempts);
        println!("Wrote: {body_path}");
        println!("Wrote: {sidecar_path}");
        println!();
        println!("{}", result.source);
    }

    Ok(())
}

/// Execute `rocky ai-sync` — detect schema changes and propose intent-guided updates.
#[allow(clippy::too_many_arguments)]
pub async fn run_ai_sync(
    config_path: &Path,
    state_path: &Path,
    models_dir: &str,
    apply: bool,
    model_filter: Option<&str>,
    with_intent: bool,
    output_json: bool,
    cache_ttl_override: Option<u64>,
) -> Result<()> {
    let setup = ai_setup(config_path)?;
    run_ai_sync_with(
        &setup,
        state_path,
        models_dir,
        apply,
        model_filter,
        with_intent,
        output_json,
        cache_ttl_override,
    )
    .await
}

/// [`run_ai_sync`] with the AI settings already read, so a test can supply
/// them without `ANTHROPIC_API_KEY`.
#[allow(clippy::too_many_arguments)]
async fn run_ai_sync_with(
    setup: &AiSetup,
    state_path: &Path,
    models_dir: &str,
    apply: bool,
    model_filter: Option<&str>,
    with_intent: bool,
    output_json: bool,
    cache_ttl_override: Option<u64>,
) -> Result<()> {
    let config_path = setup.config_path.as_path();
    let result = compile_project(config_path, state_path, models_dir, cache_ttl_override)?;

    // Refuse before any token is spent and before the baseline is written.
    if apply
        && let Some(model) = model_filter.and_then(|name| result.project.model(name))
        && let Some(reason) = no_own_file_refusal(model, "--apply")
    {
        anyhow::bail!(reason);
    }

    let models_with_intent: Vec<&rocky_core::models::Model> = result
        .project
        .models
        .iter()
        .filter(|m| {
            if with_intent && m.config.intent.is_none() {
                return false;
            }
            if let Some(filter) = model_filter {
                return m.config.name == filter;
            }
            // The view over a versioned model's latest version copies its
            // intent, but has no file to update (#3231).
            m.has_own_file() && m.config.intent.is_some()
        })
        .collect();

    if models_with_intent.is_empty() {
        if output_json {
            let output = AiSyncOutput {
                version: VERSION.to_string(),
                command: "ai_sync".to_string(),
                proposals: vec![],
            };
            print_json(&output)?;
        } else {
            println!(
                "No models with intent found. Use `rocky ai-explain --save` to add intent to models."
            );
        }
        return Ok(());
    }

    // Each prompt carries the model's upstream schemas. Built before the
    // baseline below is written, so a V062 refusal leaves nothing on disk.
    let client = setup.client_for_models(&result, &models_with_intent, true)?;
    let recorder = UsageRecorder::collect("ai_sync");
    let _persist = recorder.persist_on_drop(state_path);
    let client = client.with_usage_sink(recorder.sink());

    // Diff each model's upstream schemas against the baseline stored next to
    // the state store. A model with no baseline (first sync) proceeds on
    // intent alone, and its current upstream schemas become the baseline.
    let snapshot_path = ai_sync_snapshot_path(state_path);
    let mut snapshot = load_ai_sync_snapshot(&snapshot_path)?.unwrap_or_default();
    let mut diffs = Vec::with_capacity(models_with_intent.len());
    let mut first_seen = 0usize;
    for model in &models_with_intent {
        let diff = upstream_diff(&snapshot, &result, &model.config.name);
        if !diff.baseline_found {
            snapshot
                .models
                .insert(model.config.name.clone(), diff.current.clone());
            first_seen += 1;
        }
        diffs.push(diff);
    }
    if first_seen > 0 {
        save_ai_sync_snapshot(&snapshot_path, &snapshot)?;
    }

    let mut proposals = Vec::new();

    for (model, diff) in models_with_intent.iter().zip(&diffs) {
        recorder.set_model(Some(&model.config.name));
        let proposal = rocky_ai::sync::sync_model(model, &diff.changes, &client, &result)
            .await
            .map_err(|e| anyhow::anyhow!("{e}"))?;

        proposals.push(proposal);
    }

    if output_json {
        let applied = if apply {
            apply_ai_sync_proposals(
                &proposals,
                &result,
                &diffs,
                &mut snapshot,
                &snapshot_path,
                false,
            )?
        } else {
            Vec::new()
        };
        let typed_proposals: Vec<AiSyncProposal> = proposals
            .iter()
            .zip(&diffs)
            .map(|(p, d)| AiSyncProposal {
                model: p.model.clone(),
                intent: p.intent.clone(),
                diff: p.diff.clone(),
                proposed_source: p.proposed_source.clone(),
                upstream_baseline_found: d.baseline_found,
                upstream_changes: p
                    .upstream_changes
                    .iter()
                    .map(|c| c.details.clone())
                    .collect(),
                applied: applied.contains(&p.model),
            })
            .collect();
        let output = AiSyncOutput {
            version: VERSION.to_string(),
            command: "ai_sync".to_string(),
            proposals: typed_proposals,
        };
        print_json(&output)?;
    } else {
        if first_seen > 0 {
            println!(
                "Note: no upstream schema snapshot existed for {first_seen} model(s) (first sync). \
                 Their proposals follow declared intent only. Saved a baseline to {}.",
                snapshot_path.display()
            );
            println!();
        }
        for (proposal, diff) in proposals.iter().zip(&diffs) {
            println!(
                "Model: {} (intent: \"{}\")",
                proposal.model, proposal.intent
            );
            if diff.baseline_found {
                if diff.changes.is_empty() {
                    println!("Upstream changes: none since the baseline");
                } else {
                    println!("Upstream changes since the baseline:");
                    for change in &diff.changes {
                        println!("  - {}", change.details);
                    }
                }
            }
            println!("{}", proposal.diff);
            println!();
        }

        if apply {
            apply_ai_sync_proposals(
                &proposals,
                &result,
                &diffs,
                &mut snapshot,
                &snapshot_path,
                true,
            )?;
        } else if !proposals.is_empty() {
            println!(
                "Run with --apply to update models. A model's upstream baseline advances \
                 only when --apply writes its proposal."
            );
        }
    }

    Ok(())
}

/// Write each validated proposal to its model file and advance that model's
/// upstream baseline. Returns the names of the models written, in order.
///
/// Runs the same in text and JSON mode (#2881). `print` controls only the
/// `Updated: <path>` lines, which would corrupt JSON on stdout.
fn apply_ai_sync_proposals(
    proposals: &[rocky_ai::sync::SyncProposal],
    result: &CompileResult,
    diffs: &[UpstreamDiff],
    snapshot: &mut AiSyncSnapshot,
    snapshot_path: &Path,
    print: bool,
) -> Result<Vec<String>> {
    let mut applied = Vec::new();
    for proposal in proposals {
        if let Some(model) = result.project.model(&proposal.model) {
            // Validate the LLM-proposed source through the same
            // parse + typecheck path used to compile-verify generated
            // models BEFORE writing it. An unvalidated proposal that
            // does not parse or typecheck must never land on disk.
            let format = proposed_source_format(&model.file_path);
            // `None` everywhere: this validates the proposed SQL in
            // isolation, under a synthetic name, target and
            // `full_refresh` strategy — NOT under the existing
            // model's own config. That is weaker than it looks: a
            // proposal that drops the partition column of a
            // `time_interval` model passes here and fails the next
            // real compile. Pre-existing, and out of scope for #1302,
            // which is about `rocky ai`; tracked separately.
            if let Err(diagnostics) = rocky_ai::generate::validate_proposed_source(
                &proposal.proposed_source,
                format,
                None,
                None,
                None,
                // Read as this model's warehouse reads it (#3009).
                &TargetDialects::uniform(
                    result
                        .project
                        .target_dialects
                        .for_model(&proposal.model)
                        .clone(),
                ),
            ) {
                anyhow::bail!(
                    "refusing to apply proposal for model '{}': the proposed source \
                     does not compile.\n{}",
                    proposal.model,
                    diagnostics
                );
            }
            // The proposal is built from the SQL body alone, so it goes
            // back under the frontmatter that holds the model's settings
            // (#3270).
            let source = if rocky_core::models::settings_are_inline(&model.file_path)? {
                let original = std::fs::read_to_string(&model.file_path)?;
                rocky_core::models::replace_inline_body(&original, &proposal.proposed_source)
                    .with_context(|| {
                        format!(
                            "refusing to apply proposal for model '{}': cannot read the \
                             frontmatter of {}",
                            proposal.model,
                            model.file_path.display()
                        )
                    })?
            } else {
                proposal.proposed_source.clone()
            };
            rocky_core::staged_file::replace_file(&model.file_path, source.as_bytes())
                .with_context(|| format!("failed to write {}", model.file_path.display()))?;
            if print {
                println!("Updated: {}", model.file_path.display());
            }
            applied.push(proposal.model.clone());
            // The model is now synced against today's upstreams:
            // advance its baseline. Saved per model so a later
            // refusal in this loop keeps the ones already written.
            if let Some(diff) = diffs.iter().find(|d| d.model == proposal.model) {
                snapshot
                    .models
                    .insert(proposal.model.clone(), diff.current.clone());
                save_ai_sync_snapshot(snapshot_path, snapshot)?;
            }
        }
    }
    Ok(applied)
}

/// Stored upstream schemas `rocky ai-sync` diffs against, per synced model.
///
/// Lives in a JSON file next to the state store (see
/// [`ai_sync_snapshot_path`]): `model -> upstream name -> typed columns`, as
/// of the model's first sync or its last applied proposal. Keyed per model,
/// not globally, so applying one model's proposal cannot hide an upstream
/// change from another model that has not synced yet.
#[derive(Debug, Default, serde::Serialize, serde::Deserialize)]
struct AiSyncSnapshot {
    version: u32,
    models:
        std::collections::BTreeMap<String, std::collections::BTreeMap<String, Vec<TypedColumn>>>,
}

const AI_SYNC_SNAPSHOT_VERSION: u32 = 1;

/// `<state file>.ai-sync.json`, e.g. `models/.rocky-state.ai-sync.json`.
fn ai_sync_snapshot_path(state_path: &Path) -> PathBuf {
    state_path.with_extension("ai-sync.json")
}

/// Read the snapshot. `Ok(None)` only when the file does not exist; an
/// unreadable or malformed file is an error, never an empty baseline.
fn load_ai_sync_snapshot(path: &Path) -> Result<Option<AiSyncSnapshot>> {
    let bytes = match std::fs::read(path) {
        Ok(bytes) => bytes,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => {
            return Err(e).with_context(|| {
                format!("failed to read ai-sync schema snapshot {}", path.display())
            });
        }
    };
    let snapshot: AiSyncSnapshot = serde_json::from_slice(&bytes).with_context(|| {
        format!(
            "ai-sync schema snapshot {} is malformed; delete it to re-baseline",
            path.display()
        )
    })?;
    if snapshot.version != AI_SYNC_SNAPSHOT_VERSION {
        anyhow::bail!(
            "ai-sync schema snapshot {} has version {}, expected {}; delete it to re-baseline",
            path.display(),
            snapshot.version,
            AI_SYNC_SNAPSHOT_VERSION
        );
    }
    Ok(Some(snapshot))
}

/// Write the snapshot atomically (temp file + rename).
fn save_ai_sync_snapshot(path: &Path, snapshot: &AiSyncSnapshot) -> Result<()> {
    let snapshot = AiSyncSnapshot {
        version: AI_SYNC_SNAPSHOT_VERSION,
        models: snapshot.models.clone(),
    };
    if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
        std::fs::create_dir_all(parent)
            .with_context(|| format!("failed to create {}", parent.display()))?;
    }
    let tmp = path.with_extension("json.tmp");
    std::fs::write(&tmp, serde_json::to_vec_pretty(&snapshot)?)
        .with_context(|| format!("failed to write {}", tmp.display()))?;
    std::fs::rename(&tmp, path)
        .with_context(|| format!("failed to write ai-sync schema snapshot {}", path.display()))?;
    Ok(())
}

/// One model's upstream diff for `rocky ai-sync`.
#[derive(Debug)]
struct UpstreamDiff {
    model: String,
    /// A baseline existed for this model.
    baseline_found: bool,
    /// Column changes on upstreams present in both the baseline and the
    /// current compile. Empty without a baseline.
    changes: Vec<rocky_ai::sync::SchemaChange>,
    /// The model's current upstream schemas (the next baseline).
    current: std::collections::BTreeMap<String, Vec<TypedColumn>>,
}

/// The typed schemas of `model`'s direct upstreams in this compile. An
/// upstream with no known schema (e.g. a cold source-schema cache) is left
/// out rather than recorded as empty, and so is a declared upstream whose
/// name the model's SQL reads as another table (#2695).
fn current_upstream_schemas(
    result: &CompileResult,
    model: &str,
) -> std::collections::BTreeMap<String, Vec<TypedColumn>> {
    result
        .semantic_graph
        .read_upstream(model)
        .into_iter()
        .filter_map(|up| {
            result
                .type_check
                .typed_models
                .get(up)
                .map(|cols| (up.to_string(), cols.clone()))
        })
        .collect()
}

/// Diff `model`'s current upstream schemas against its stored baseline.
///
/// Only upstreams known on both sides are compared, so a newly added
/// dependency or a schema that is merely unknown this run is not reported
/// as an upstream change.
fn upstream_diff(snapshot: &AiSyncSnapshot, result: &CompileResult, model: &str) -> UpstreamDiff {
    let current = current_upstream_schemas(result, model);
    let Some(baseline) = snapshot.models.get(model) else {
        return UpstreamDiff {
            model: model.to_string(),
            baseline_found: false,
            changes: Vec::new(),
            current,
        };
    };
    let previous: indexmap::IndexMap<String, Vec<TypedColumn>> = baseline
        .iter()
        .filter(|(name, _)| current.contains_key(*name))
        .map(|(name, cols)| (name.clone(), cols.clone()))
        .collect();
    let now: indexmap::IndexMap<String, Vec<TypedColumn>> = current
        .iter()
        .filter(|(name, _)| baseline.contains_key(*name))
        .map(|(name, cols)| (name.clone(), cols.clone()))
        .collect();
    UpstreamDiff {
        model: model.to_string(),
        baseline_found: true,
        changes: rocky_ai::sync::detect_schema_changes_between(&previous, &now),
        current,
    }
}

/// Execute `rocky ai-explain` — generate intent descriptions from code.
#[allow(clippy::too_many_arguments)]
pub async fn run_ai_explain(
    config_path: &Path,
    state_path: &Path,
    models_dir: &str,
    model_name: Option<&str>,
    all: bool,
    save: bool,
    output_json: bool,
    cache_ttl_override: Option<u64>,
) -> Result<()> {
    let setup = ai_setup(config_path)?;
    run_ai_explain_with(
        &setup,
        state_path,
        models_dir,
        model_name,
        all,
        save,
        output_json,
        cache_ttl_override,
    )
    .await
}

/// [`run_ai_explain`] with the AI settings already read, so a test can supply
/// them without `ANTHROPIC_API_KEY`.
#[allow(clippy::too_many_arguments)]
async fn run_ai_explain_with(
    setup: &AiSetup,
    state_path: &Path,
    models_dir: &str,
    model_name: Option<&str>,
    all: bool,
    save: bool,
    output_json: bool,
    cache_ttl_override: Option<u64>,
) -> Result<()> {
    let config_path = setup.config_path.as_path();
    let result = compile_project(config_path, state_path, models_dir, cache_ttl_override)?;

    // Refuse before any token is spent.
    if save
        && let Some(model) = model_name.and_then(|name| result.project.model(name))
        && let Some(reason) = no_own_file_refusal(model, "--save")
    {
        anyhow::bail!(reason);
    }

    let models_to_explain: Vec<&rocky_core::models::Model> = result
        .project
        .models
        .iter()
        .filter(|m| {
            if let Some(name) = model_name {
                return m.config.name == name;
            }
            if all {
                // The view over a versioned model's latest version has no
                // sidecar to save to (#3231).
                return m.has_own_file() && m.config.intent.is_none();
            }
            false
        })
        .collect();

    if models_to_explain.is_empty() && model_name.is_none() {
        println!("No models to explain. Specify a model name or use --all.");
        return Ok(());
    }

    // Each prompt carries the model's schema and its upstream schemas.
    let client = setup.client_for_models(&result, &models_to_explain, true)?;
    let recorder = UsageRecorder::collect("ai_explain");
    let _persist = recorder.persist_on_drop(state_path);
    let client = client.with_usage_sink(recorder.sink());
    let mut explanations: Vec<AiExplanation> = Vec::new();

    for model in &models_to_explain {
        recorder.set_model(Some(&model.config.name));
        let intent = rocky_ai::explain::explain_model(model, &result, &client)
            .await
            .map_err(|e| anyhow::anyhow!("{e}"))?;

        // A new sidecar would replace the model's `---toml` frontmatter.
        let saved = save && !rocky_core::models::settings_are_inline(&model.file_path)?;
        if save && !saved {
            eprintln!(
                "warning: the intent for {} was not saved: {} keeps its settings in `---toml` \
                 frontmatter. Add `intent` to that block by hand",
                model.config.name,
                model.file_path.display()
            );
        }

        if saved {
            rocky_ai::explain::save_intent_to_config(model, &intent)?;
            if !output_json {
                println!("Saved intent for {}: {}", model.config.name, intent);
            }
        } else if !output_json {
            println!("{}: {}", model.config.name, intent);
        }

        explanations.push(AiExplanation {
            model: model.config.name.clone(),
            intent,
            saved,
        });
    }

    if output_json {
        let output = AiExplainOutput {
            version: VERSION.to_string(),
            command: "ai_explain".to_string(),
            explanations,
        };
        print_json(&output)?;
    }

    Ok(())
}

/// Execute `rocky ai-test` — generate test assertions from intent.
#[allow(clippy::too_many_arguments)]
pub async fn run_ai_test(
    config_path: &Path,
    state_path: &Path,
    models_dir: &str,
    model_name: Option<&str>,
    all: bool,
    save: bool,
    output_json: bool,
    cache_ttl_override: Option<u64>,
) -> Result<()> {
    let setup = ai_setup(config_path)?;
    let result = compile_project(config_path, state_path, models_dir, cache_ttl_override)?;

    let models_to_test: Vec<&rocky_core::models::Model> = result
        .project
        .models
        .iter()
        .filter(|m| {
            if let Some(name) = model_name {
                return m.config.name == name;
            }
            if all {
                return true; // Test all models (with or without intent)
            }
            false
        })
        .collect();

    if models_to_test.is_empty() && model_name.is_none() {
        println!("Specify a model name or use --all.");
        return Ok(());
    }

    // Each prompt carries the model's own schema.
    let client = setup.client_for_models(&result, &models_to_test, false)?;
    let recorder = UsageRecorder::collect("ai_test");
    let _persist = recorder.persist_on_drop(state_path);
    let client = client.with_usage_sink(recorder.sink());
    let mut all_results: Vec<AiTestModelResult> = Vec::new();

    for model in &models_to_test {
        recorder.set_model(Some(&model.config.name));
        let assertions = rocky_ai::testgen::generate_tests(model, &result, &client)
            .await
            .map_err(|e| anyhow::anyhow!("{e}"))?;

        if save {
            let tests_dir = PathBuf::from(models_dir)
                .parent()
                .unwrap_or_else(|| std::path::Path::new("."))
                .join("tests");
            rocky_ai::testgen::save_tests(&model.config.name, &assertions, &tests_dir)?;
            if !output_json {
                println!("Saved {} tests for {}", assertions.len(), model.config.name);
            }
        } else if !output_json {
            println!("Tests for {}:", model.config.name);
            for a in &assertions {
                println!("  - {}: {}", a.name, a.description);
            }
        }

        let typed_tests: Vec<AiTestAssertion> = assertions
            .iter()
            .map(|a| AiTestAssertion {
                name: a.name.clone(),
                description: a.description.clone(),
                sql: Some(a.sql.clone()),
            })
            .collect();
        all_results.push(AiTestModelResult {
            model: model.config.name.clone(),
            tests: typed_tests,
            saved: save,
        });
    }

    if output_json {
        let output = AiTestOutput {
            version: VERSION.to_string(),
            command: "ai_test".to_string(),
            results: all_results,
        };
        print_json(&output)?;
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// An `AiSetup` for a project whose only pipeline writes to `target`, with
    /// `[ai] region = "us"`, pointed at a mock endpoint.
    fn residency_setup(dir: &Path, target: &str, extra: &str, base_url: String) -> AiSetup {
        let config_path = dir.join("rocky.toml");
        std::fs::write(
            &config_path,
            format!(
                "[adapter]\ntype = \"duckdb\"\npath = \"x.duckdb\"\n\n\
                 [pipeline.xf]\ntype = \"transformation\"\n\n\
                 [pipeline.xf.target]\nadapter = \"default\"\nregion = \"{target}\"\n\n\
                 [ai]\nregion = \"us\"\n{extra}"
            ),
        )
        .unwrap();
        let project = rocky_core::config::load_optional_project_config(Some(&config_path))
            .expect("loads")
            .expect("present");
        AiSetup {
            project: Some(project),
            config_path,
            ai: AiConfig {
                provider: "anthropic".to_string(),
                model: "test-model".to_string(),
                api_key: RedactedString::new("test-key".to_string()),
                default_format: "rocky".to_string(),
                max_attempts: 1,
                max_tokens: DEFAULT_MAX_TOKENS,
                base_url: Some(base_url),
            },
        }
    }

    /// V062 on the `rocky ai*` path: a request about an EU model to a US
    /// endpoint is refused when the client is built, and no request reaches
    /// the endpoint. A source table of unknown region passes without
    /// `enforce`, and `allow` lets the EU model through.
    #[tokio::test]
    async fn ai_client_refuses_an_eu_model_for_a_us_endpoint_before_any_request() {
        let server = wiremock::MockServer::start().await;
        wiremock::Mock::given(wiremock::matchers::method("POST"))
            .respond_with(wiremock::ResponseTemplate::new(200))
            .expect(0)
            .mount(&server)
            .await;
        let tmp = tempfile::tempdir().unwrap();

        let setup = residency_setup(tmp.path(), "eu", "", server.uri());
        let Err(err) = setup.client(&["orders"], &[]) else {
            panic!("an EU model to a US endpoint must be refused");
        };
        let rendered = format!("{err:#}");
        assert!(
            rendered.starts_with("V062") && rendered.contains("`orders`"),
            "{rendered}"
        );
        assert!(setup.client(&[], &["raw.orders"]).is_ok());

        let allowed = residency_setup(
            tmp.path(),
            "eu",
            "\n[residency]\nallow = [{ from = \"eu\", to = \"us\" }]\n",
            server.uri(),
        );
        assert!(allowed.client(&["orders"], &[]).is_ok());
        server.verify().await;
    }

    /// V062 for a SOURCE table from the schema cache. `discover
    /// --with-schemas` caches a replication's source tables under
    /// `schema_cache_key(source_catalog, schema, table)`, and `rocky ai`
    /// puts every cached table in its prompt. An EU source table must be
    /// refused for a US endpoint, without `enforce`. Before the fix it had no
    /// known region and went.
    ///
    /// Also pins the name form that reaches the residency check: the cache
    /// key lowercased, its catalog part dropped, and no quotes.
    #[test]
    fn ai_client_refuses_an_eu_replication_source_table_from_the_schema_cache() {
        let tmp = tempfile::tempdir().unwrap();
        ai_sync_project(tmp.path(), "SELECT 1 AS id");
        let setup = residency_setup(
            tmp.path(),
            "us",
            "\n[pipeline.bronze]\ntype = \"replication\"\n\n\
             [pipeline.bronze.source]\nregion = \"eu\"\n\n\
             [pipeline.bronze.source.schema_pattern]\nprefix = \"src__\"\n\
             separator = \"__\"\ncomponents = [\"tenant\", \"regions...\", \"source\"]\n\n\
             [pipeline.bronze.target]\ncatalog_template = \"wh\"\n\
             schema_template = \"raw__{source}\"\nregion = \"eu\"\n",
            "http://127.0.0.1:9".to_string(),
        );
        {
            let store =
                rocky_core::state::StateStore::open(&tmp.path().join("state.redb")).unwrap();
            let key = rocky_core::schema_cache::schema_cache_key(
                "Src_Cat",
                "Src__Acme__EU__Shopify",
                "Orders",
            );
            let entry = rocky_core::schema_cache::SchemaCacheEntry {
                columns: vec![rocky_core::schema_cache::StoredColumn {
                    name: "id".into(),
                    data_type: "BIGINT".into(),
                    nullable: false,
                }],
                cached_at: chrono::Utc::now(),
            };
            store.write_schema_cache_entry(&key, &entry).unwrap();
        }

        let result = ai_sync_compile(tmp.path());
        let (models, tables) = build_schema_context(&result);
        let tables: Vec<&str> = tables.iter().map(|(n, _)| n.as_str()).collect();
        assert_eq!(tables, vec!["src__acme__eu__shopify.orders"]);
        let models: Vec<&str> = models.iter().map(|(n, _)| n.as_str()).collect();

        let Err(err) = setup.client(&models, &tables) else {
            panic!("an EU source table to a US endpoint must be refused");
        };
        let rendered = format!("{err:#}");
        assert!(
            rendered.starts_with("V062") && rendered.contains("src__acme__eu__shopify.orders"),
            "{rendered}"
        );
    }

    #[test]
    fn proposed_source_format_detects_rocky_and_sql() {
        assert_eq!(
            proposed_source_format(std::path::Path::new("models/orders.rocky")),
            "rocky"
        );
        assert_eq!(
            proposed_source_format(std::path::Path::new("models/orders.ROCKY")),
            "rocky"
        );
        assert_eq!(
            proposed_source_format(std::path::Path::new("models/orders.sql")),
            "sql"
        );
        assert_eq!(
            proposed_source_format(std::path::Path::new("models/orders")),
            "sql"
        );
    }

    /// `ai-sync --apply` must validate a proposal before writing. An
    /// unparseable proposal is rejected and the on-disk file is left untouched.
    #[test]
    fn unvalidated_proposal_is_not_written_to_disk() {
        let dir = tempfile::tempdir().unwrap();
        let model_path = dir.path().join("orders.sql");
        let original = "SELECT id FROM orders";
        std::fs::write(&model_path, original).unwrap();

        let bad_proposal = "this is not sql at all ;;;";
        let format = proposed_source_format(&model_path);

        // Mirror the apply gate: validate first, only write on success.
        let validation = rocky_ai::generate::validate_proposed_source(
            bad_proposal,
            format,
            None,
            None,
            None,
            &Default::default(),
        );
        assert!(validation.is_err(), "bad proposal must fail validation");

        // The gate bails before writing — confirm the file is unchanged.
        let on_disk = std::fs::read_to_string(&model_path).unwrap();
        assert_eq!(
            on_disk, original,
            "an invalid proposal must not overwrite the model file"
        );
    }

    // ------------------------------------------------------------------
    // ai-sync upstream schema snapshot (defect 2). No API key needed: these
    // cover everything `run_ai_sync` does around the LLM call.
    // ------------------------------------------------------------------

    /// A two-model project: `stg` (SQL over literals) feeds `report`, which
    /// declares intent. `stg_sql` controls the upstream's columns.
    fn ai_sync_project(dir: &Path, stg_sql: &str) -> PathBuf {
        let models = dir.join("models");
        std::fs::create_dir_all(&models).unwrap();
        std::fs::write(models.join("stg.sql"), stg_sql).unwrap();
        std::fs::write(
            models.join("stg.toml"),
            "name = \"stg\"\n\n[strategy]\ntype = \"full_refresh\"\n\n\
             [target]\ncatalog = \"c\"\nschema = \"s\"\ntable = \"stg\"\n",
        )
        .unwrap();
        std::fs::write(models.join("report.sql"), "SELECT id FROM stg").unwrap();
        std::fs::write(
            models.join("report.toml"),
            "name = \"report\"\nintent = \"one row per id\"\ndepends_on = [\"stg\"]\n\n\
             [strategy]\ntype = \"full_refresh\"\n\n\
             [target]\ncatalog = \"c\"\nschema = \"s\"\ntable = \"report\"\n",
        )
        .unwrap();
        models
    }

    fn ai_sync_compile(dir: &Path) -> CompileResult {
        compile_project(
            &dir.join("rocky.toml"),
            &dir.join("state.redb"),
            dir.join("models").to_str().unwrap(),
            None,
        )
        .unwrap()
    }

    /// A V062 refusal in `ai-sync` writes nothing: the client is refused
    /// before the first-run baseline is saved, and no request is sent.
    #[tokio::test]
    async fn ai_sync_refusal_writes_no_baseline() {
        let server = wiremock::MockServer::start().await;
        wiremock::Mock::given(wiremock::matchers::method("POST"))
            .respond_with(wiremock::ResponseTemplate::new(200))
            .expect(0)
            .mount(&server)
            .await;
        let tmp = tempfile::tempdir().unwrap();
        let models = ai_sync_project(tmp.path(), "SELECT 1 AS id, 'a' AS name");
        let setup = residency_setup(tmp.path(), "eu", "", server.uri());
        let state_path = tmp.path().join("state.redb");

        let Err(err) = run_ai_sync_with(
            &setup,
            &state_path,
            models.to_str().unwrap(),
            false,
            None,
            false,
            true,
            None,
        )
        .await
        else {
            panic!("an EU model to a US endpoint must be refused");
        };
        assert!(format!("{err:#}").starts_with("V062"), "{err:#}");
        assert!(
            !ai_sync_snapshot_path(&state_path).exists(),
            "a refused ai-sync must not write its baseline"
        );
        server.verify().await;
    }

    /// Run `ai-sync` in JSON mode against a mocked LLM that proposes
    /// `SELECT id, name FROM stg` for `report`.
    async fn ai_sync_json(dir: &Path, apply: bool) {
        let server = wiremock::MockServer::start().await;
        wiremock::Mock::given(wiremock::matchers::method("POST"))
            .respond_with(
                wiremock::ResponseTemplate::new(200).set_body_json(serde_json::json!({
                    "content": [{"type": "text", "text": "```sql\nSELECT id, name FROM stg\n```"}],
                    "model": "test-model",
                    "usage": {"input_tokens": 3, "output_tokens": 5},
                })),
            )
            .expect(1)
            .mount(&server)
            .await;
        let models = ai_sync_project(dir, "SELECT 1 AS id, 'a' AS name");
        let setup = residency_setup(dir, "us", "", server.uri());
        run_ai_sync_with(
            &setup,
            &dir.join("state.redb"),
            models.to_str().unwrap(),
            apply,
            None,
            false,
            true,
            None,
        )
        .await
        .unwrap();
        server.verify().await;
    }

    /// #2881: `--apply` with `--output json` writes the proposal, as the
    /// text mode does. It used to print the proposals and write nothing.
    #[tokio::test]
    async fn ai_sync_apply_writes_in_json_mode() {
        let tmp = tempfile::tempdir().unwrap();
        ai_sync_json(tmp.path(), true).await;
        let written = std::fs::read_to_string(tmp.path().join("models/report.sql")).unwrap();
        assert_eq!(written.trim(), "SELECT id, name FROM stg");
    }

    /// Without `--apply`, JSON mode leaves the model file as it was.
    #[tokio::test]
    async fn ai_sync_json_without_apply_writes_no_model() {
        let tmp = tempfile::tempdir().unwrap();
        ai_sync_json(tmp.path(), false).await;
        let source = std::fs::read_to_string(tmp.path().join("models/report.sql")).unwrap();
        assert_eq!(source, "SELECT id FROM stg");
    }

    /// A versioned model `orders` (`orders_v1`) and the declaration that
    /// makes Rocky add the `orders` view, whose `file_path` is that
    /// declaration. `intent` goes in the version's sidecar, which the view
    /// copies.
    fn versioned_project(dir: &Path, intent: Option<&str>) -> (PathBuf, String) {
        let models = ai_sync_project(dir, "SELECT 1 AS id, 'a' AS name");
        std::fs::remove_file(models.join("report.sql")).unwrap();
        std::fs::remove_file(models.join("report.toml")).unwrap();
        std::fs::write(models.join("orders_v1.sql"), "SELECT id FROM stg").unwrap();
        let intent = intent.map_or(String::new(), |i| format!("intent = \"{i}\"\n"));
        std::fs::write(
            models.join("orders_v1.toml"),
            format!("{intent}[target]\ncatalog = \"c\"\nschema = \"s\"\n"),
        )
        .unwrap();
        let declaration = "[[versions]]\nv = 1\n".to_string();
        std::fs::write(models.join("orders.toml"), &declaration).unwrap();
        (models, declaration)
    }

    /// A mocked LLM that must answer exactly `calls` times.
    async fn llm_mock(text: &str, calls: u64) -> wiremock::MockServer {
        let server = wiremock::MockServer::start().await;
        wiremock::Mock::given(wiremock::matchers::method("POST"))
            .respond_with(
                wiremock::ResponseTemplate::new(200).set_body_json(serde_json::json!({
                    "content": [{"type": "text", "text": text}],
                    "model": "test-model",
                    "usage": {"input_tokens": 3, "output_tokens": 5},
                })),
            )
            .expect(calls)
            .mount(&server)
            .await;
        server
    }

    /// #3231: `ai-explain --all --save` explains the version and leaves the
    /// view out, so the version declaration keeps its bytes.
    #[tokio::test]
    async fn ai_explain_all_leaves_the_version_view_out() {
        let tmp = tempfile::tempdir().unwrap();
        let (models, declaration) = versioned_project(tmp.path(), None);
        // `orders_v1` and `stg`, not the view.
        let server = llm_mock("one row per id", 2).await;
        let setup = residency_setup(tmp.path(), "us", "", server.uri());
        run_ai_explain_with(
            &setup,
            &tmp.path().join("state.redb"),
            models.to_str().unwrap(),
            None,
            true,
            true,
            true,
            None,
        )
        .await
        .unwrap();
        server.verify().await;
        assert_eq!(
            std::fs::read_to_string(models.join("orders.toml")).unwrap(),
            declaration
        );
        ai_sync_compile(tmp.path());
    }

    /// #3231: asked for the view by name, `--save` refuses before any request
    /// and names the version.
    #[tokio::test]
    async fn ai_explain_save_refuses_the_version_view_by_name() {
        let tmp = tempfile::tempdir().unwrap();
        let (models, declaration) = versioned_project(tmp.path(), None);
        let server = llm_mock("one row per id", 0).await;
        let setup = residency_setup(tmp.path(), "us", "", server.uri());
        let err = run_ai_explain_with(
            &setup,
            &tmp.path().join("state.redb"),
            models.to_str().unwrap(),
            Some("orders"),
            false,
            true,
            true,
            None,
        )
        .await
        .unwrap_err();
        assert!(err.to_string().contains("'orders_v1'"), "{err:#}");
        server.verify().await;
        assert_eq!(
            std::fs::read_to_string(models.join("orders.toml")).unwrap(),
            declaration
        );
    }

    /// #3231: `ai-sync --apply` updates the version and leaves the view out,
    /// although the view copies the version's intent.
    #[tokio::test]
    async fn ai_sync_apply_leaves_the_version_view_out() {
        let tmp = tempfile::tempdir().unwrap();
        let (models, declaration) = versioned_project(tmp.path(), Some("one row per id"));
        let server = llm_mock("```sql\nSELECT id, name FROM stg\n```", 1).await;
        let setup = residency_setup(tmp.path(), "us", "", server.uri());
        run_ai_sync_with(
            &setup,
            &tmp.path().join("state.redb"),
            models.to_str().unwrap(),
            true,
            None,
            true,
            true,
            None,
        )
        .await
        .unwrap();
        server.verify().await;
        assert_eq!(
            std::fs::read_to_string(models.join("orders.toml")).unwrap(),
            declaration
        );
        assert_eq!(
            std::fs::read_to_string(models.join("orders_v1.sql"))
                .unwrap()
                .trim(),
            "SELECT id, name FROM stg"
        );
    }

    /// #3231: asked for the view by name, `--apply` refuses before any
    /// request and writes no baseline.
    #[tokio::test]
    async fn ai_sync_apply_refuses_the_version_view_by_name() {
        let tmp = tempfile::tempdir().unwrap();
        let (models, declaration) = versioned_project(tmp.path(), Some("one row per id"));
        let server = llm_mock("unused", 0).await;
        let setup = residency_setup(tmp.path(), "us", "", server.uri());
        let state_path = tmp.path().join("state.redb");
        let err = run_ai_sync_with(
            &setup,
            &state_path,
            models.to_str().unwrap(),
            true,
            Some("orders"),
            false,
            true,
            None,
        )
        .await
        .unwrap_err();
        assert!(err.to_string().contains("'orders_v1'"), "{err:#}");
        server.verify().await;
        assert!(!ai_sync_snapshot_path(&state_path).exists());
        assert_eq!(
            std::fs::read_to_string(models.join("orders.toml")).unwrap(),
            declaration
        );
    }

    /// The helper both modes share reports each written model, writes its
    /// file and advances its baseline past the first-run one.
    #[test]
    fn apply_ai_sync_proposals_writes_reports_and_advances_baseline() {
        let tmp = tempfile::tempdir().unwrap();
        let models = ai_sync_project(tmp.path(), "SELECT 1 AS id, 'a' AS name");
        let result = ai_sync_compile(tmp.path());
        let diff = upstream_diff(&AiSyncSnapshot::default(), &result, "report");
        let snapshot_path = ai_sync_snapshot_path(&tmp.path().join("state.redb"));
        let mut snapshot = AiSyncSnapshot::default();
        let proposal = rocky_ai::sync::SyncProposal {
            model: "report".into(),
            intent: "one row per id".into(),
            current_source: "SELECT id FROM stg".into(),
            proposed_source: "SELECT id, name FROM stg".into(),
            upstream_changes: vec![],
            diff: String::new(),
        };

        let applied = apply_ai_sync_proposals(
            &[proposal],
            &result,
            &[diff],
            &mut snapshot,
            &snapshot_path,
            false,
        )
        .unwrap();

        assert_eq!(applied, vec!["report".to_string()]);
        assert_eq!(
            std::fs::read_to_string(models.join("report.sql")).unwrap(),
            "SELECT id, name FROM stg"
        );
        let saved = load_ai_sync_snapshot(&snapshot_path)
            .unwrap()
            .expect("saved");
        assert!(
            saved.models["report"].contains_key("stg"),
            "{:?}",
            saved.models
        );
    }

    /// #3270: the proposal holds only the SQL body, so the write must keep
    /// the frontmatter of an inline model.
    #[test]
    fn apply_ai_sync_proposals_keeps_inline_frontmatter() {
        let tmp = tempfile::tempdir().unwrap();
        let models = ai_sync_project(tmp.path(), "SELECT 1 AS id, 'a' AS name");
        let frontmatter = "---toml\nname = \"report\"\nintent = \"one row per id\"\n\
                           depends_on = [\"stg\"]\n\n[strategy]\ntype = \"full_refresh\"\n\n\
                           [target]\ncatalog = \"c\"\nschema = \"s\"\ntable = \"report\"\n---\n\n";
        std::fs::remove_file(models.join("report.toml")).unwrap();
        std::fs::write(
            models.join("report.sql"),
            format!("{frontmatter}SELECT id FROM stg\n"),
        )
        .unwrap();
        let result = ai_sync_compile(tmp.path());
        let proposal = rocky_ai::sync::SyncProposal {
            model: "report".into(),
            intent: "one row per id".into(),
            current_source: "SELECT id FROM stg".into(),
            proposed_source: "SELECT id, name FROM stg".into(),
            upstream_changes: vec![],
            diff: String::new(),
        };

        let applied = apply_ai_sync_proposals(
            &[proposal],
            &result,
            &[],
            &mut AiSyncSnapshot::default(),
            &ai_sync_snapshot_path(&tmp.path().join("state.redb")),
            false,
        )
        .unwrap();

        assert_eq!(applied, vec!["report".to_string()]);
        assert_eq!(
            std::fs::read_to_string(models.join("report.sql")).unwrap(),
            format!("{frontmatter}SELECT id, name FROM stg\n")
        );
    }

    /// #3234: the model is replaced by a rename, never truncated in place. A
    /// second name for the old file still holds the old bytes.
    #[test]
    fn apply_ai_sync_proposals_replaces_the_model_file_whole() {
        let tmp = tempfile::tempdir().unwrap();
        let models = ai_sync_project(tmp.path(), "SELECT 1 AS id, 'a' AS name");
        let old = tmp.path().join("old.sql");
        std::fs::hard_link(models.join("report.sql"), &old).unwrap();
        let result = ai_sync_compile(tmp.path());
        let proposal = rocky_ai::sync::SyncProposal {
            model: "report".into(),
            intent: "one row per id".into(),
            current_source: "SELECT id FROM stg".into(),
            proposed_source: "SELECT id, name FROM stg".into(),
            upstream_changes: vec![],
            diff: String::new(),
        };

        apply_ai_sync_proposals(
            &[proposal],
            &result,
            &[],
            &mut AiSyncSnapshot::default(),
            &ai_sync_snapshot_path(&tmp.path().join("state.redb")),
            false,
        )
        .unwrap();

        assert_eq!(std::fs::read_to_string(&old).unwrap(), "SELECT id FROM stg");
        assert_eq!(
            std::fs::read_to_string(models.join("report.sql")).unwrap(),
            "SELECT id, name FROM stg"
        );
    }

    #[test]
    fn ai_sync_first_run_has_no_baseline_and_records_one() {
        let tmp = tempfile::tempdir().unwrap();
        ai_sync_project(tmp.path(), "SELECT 1 AS id, 'a' AS name");
        let result = ai_sync_compile(tmp.path());
        let path = ai_sync_snapshot_path(&tmp.path().join("state.redb"));
        assert_eq!(path, tmp.path().join("state.ai-sync.json"));

        assert!(load_ai_sync_snapshot(&path).unwrap().is_none());
        let diff = upstream_diff(&AiSyncSnapshot::default(), &result, "report");
        assert!(!diff.baseline_found, "first run: no baseline");
        assert!(diff.changes.is_empty(), "first run proceeds on intent only");
        assert!(
            diff.current.contains_key("stg"),
            "the baseline must capture the upstream: {:?}",
            diff.current
        );

        let mut snapshot = AiSyncSnapshot::default();
        snapshot.models.insert("report".into(), diff.current);
        save_ai_sync_snapshot(&path, &snapshot).unwrap();
        let reloaded = load_ai_sync_snapshot(&path).unwrap().expect("saved");
        assert_eq!(reloaded.version, AI_SYNC_SNAPSHOT_VERSION);
        assert_eq!(reloaded.models["report"], snapshot.models["report"]);
    }

    #[test]
    fn ai_sync_diffs_upstream_columns_against_the_stored_baseline() {
        let tmp = tempfile::tempdir().unwrap();
        let models = ai_sync_project(tmp.path(), "SELECT 1 AS id, 'a' AS name");
        let before = ai_sync_compile(tmp.path());
        let mut snapshot = AiSyncSnapshot::default();
        snapshot
            .models
            .insert("report".into(), current_upstream_schemas(&before, "report"));

        // The upstream gains `amount` (kept apart from a removal so the
        // rename heuristic cannot pair them).
        std::fs::write(
            models.join("stg.sql"),
            "SELECT 1 AS id, 'a' AS name, 2.5 AS amount",
        )
        .unwrap();
        let after = ai_sync_compile(tmp.path());
        let diff = upstream_diff(&snapshot, &after, "report");
        assert!(diff.baseline_found);
        let details: Vec<&str> = diff.changes.iter().map(|c| c.details.as_str()).collect();
        assert!(
            diff.changes.iter().any(|c| matches!(
                &c.change_type,
                rocky_ai::sync::SchemaChangeType::ColumnAdded { name, .. } if name == "amount"
            )),
            "added column must be reported: {details:?}"
        );
        assert!(diff.changes.iter().all(|c| c.model == "stg"), "{details:?}");

        // The upstream drops `name`.
        std::fs::write(models.join("stg.sql"), "SELECT 1 AS id").unwrap();
        let dropped = ai_sync_compile(tmp.path());
        let removed = upstream_diff(&snapshot, &dropped, "report");
        let removed_details: Vec<&str> =
            removed.changes.iter().map(|c| c.details.as_str()).collect();
        assert!(
            removed.changes.iter().any(|c| matches!(
                &c.change_type,
                rocky_ai::sync::SchemaChangeType::ColumnRemoved { name } if name == "name"
            )),
            "removed column must be reported: {removed_details:?}"
        );

        // The changes reach the LLM prompt that `sync_model` sends.
        let report = after.project.model("report").unwrap();
        let (system, _user) = rocky_ai::sync::sync_prompts(report, &diff.changes, &after);
        for change in &diff.changes {
            assert!(system.contains(&change.details), "prompt: {system}");
        }

        // No upstream change since the baseline: nothing reported.
        let same = upstream_diff(&snapshot, &before, "report");
        assert!(
            same.baseline_found && same.changes.is_empty(),
            "{:?}",
            same.changes
        );
    }

    #[test]
    fn ai_sync_malformed_snapshot_is_an_error_not_an_empty_baseline() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("state.ai-sync.json");
        std::fs::write(&path, "{ not json").unwrap();
        let err = load_ai_sync_snapshot(&path).unwrap_err();
        assert!(format!("{err:#}").contains("malformed"), "{err:#}");

        std::fs::write(&path, r#"{"version": 99, "models": {}}"#).unwrap();
        let err = load_ai_sync_snapshot(&path).unwrap_err();
        assert!(format!("{err:#}").contains("version 99"), "{err:#}");
    }

    // ------------------------------------------------------------------
    // #1680 — the two config reads `rocky ai` makes.
    //
    // `compile_project` is #1667's converted caller (its shared-loader test
    // stays green if `.ok()` comes back here). `ai_setup` is the `[ai]`
    // secondary read, and it matters most for `rocky ai generate`, whose own
    // compile is `compile_project(..).ok()` — so `ai_setup` is the ONLY
    // place that subcommand can see a broken config at all.
    // ------------------------------------------------------------------

    /// Parses as TOML, fails a validator: `fivetran` is discovery-only and
    /// needs `kind = "discovery"`. Present-and-broken, never absent.
    const BROKEN_CONFIG_1680: &str =
        "[adapter.ft]\ntype = \"fivetran\"\napi_key = \"k\"\napi_secret = \"s\"\n";

    /// Loads under the credential-TOLERANT loader (#1536), refuses under the
    /// strict one: `${...}` is unset and sits in an adapter connection field.
    const UNSET_CREDENTIAL_CONFIG_1680: &str = "[adapters.wh]\ntype = \"databricks\"\n\
         host = \"${ROCKY_T_1680_UNSET}\"\n";

    /// The converted caller: a present-but-unloadable `rocky.toml` refuses the
    /// grounding compile, naming the file.
    #[test]
    fn ai_compile_project_refuses_a_present_but_unloadable_config() {
        let tmp = tempfile::tempdir().unwrap();
        let models_dir = tmp.path().join("models");
        std::fs::create_dir_all(&models_dir).unwrap();
        std::fs::write(models_dir.join("m.sql"), "SELECT 1 AS id").unwrap();
        std::fs::write(
            models_dir.join("m.toml"),
            "name = \"m\"\n\n[strategy]\ntype = \"full_refresh\"\n\n\
             [target]\ncatalog = \"c\"\nschema = \"s\"\ntable = \"m\"\n",
        )
        .unwrap();
        let cfg = tmp.path().join("rocky.toml");
        std::fs::write(&cfg, BROKEN_CONFIG_1680).unwrap();

        // `let ... else` rather than `expect_err`: `CompileResult` is not `Debug`.
        let Err(err) = compile_project(
            &cfg,
            &tmp.path().join("state.redb"),
            models_dir.to_str().unwrap(),
            None,
        ) else {
            panic!("a present but unloadable rocky.toml must refuse the ai compile");
        };
        let rendered = format!("{err:#}");
        assert!(
            rendered.contains("failed to load config from") && rendered.contains("rocky.toml"),
            "the refusal must name the config file, got: {rendered}"
        );
    }

    /// Honest-failure guard for the converted caller: no `rocky.toml`, no
    /// refusal.
    #[test]
    fn ai_compile_project_still_runs_without_any_config() {
        let tmp = tempfile::tempdir().unwrap();
        let models_dir = tmp.path().join("models");
        std::fs::create_dir_all(&models_dir).unwrap();
        std::fs::write(models_dir.join("m.sql"), "SELECT 1 AS id").unwrap();
        std::fs::write(
            models_dir.join("m.toml"),
            "name = \"m\"\n\n[strategy]\ntype = \"full_refresh\"\n\n\
             [target]\ncatalog = \"c\"\nschema = \"s\"\ntable = \"m\"\n",
        )
        .unwrap();
        let cfg = tmp.path().join("rocky.toml");
        assert!(!cfg.exists());

        compile_project(
            &cfg,
            &tmp.path().join("state.redb"),
            models_dir.to_str().unwrap(),
            None,
        )
        .expect("a missing rocky.toml must not refuse the ai compile");
    }

    /// The `[ai]` secondary read: a present-but-unloadable `rocky.toml` refuses
    /// the client build instead of silently falling back to
    /// `DEFAULT_MAX_TOKENS`. Asserted without touching `ANTHROPIC_API_KEY`,
    /// which `ai_setup` reads only after the config.
    #[test]
    fn ai_setup_refuses_a_present_but_unloadable_config() {
        let tmp = tempfile::tempdir().unwrap();
        let cfg = tmp.path().join("rocky.toml");
        std::fs::write(&cfg, BROKEN_CONFIG_1680).unwrap();

        let Err(err) = ai_setup(&cfg) else {
            panic!("a present but unloadable rocky.toml must refuse the ai client");
        };
        let rendered = format!("{err:#}");
        assert!(
            rendered.contains("failed to load config from") && rendered.contains("rocky.toml"),
            "the refusal must name the config file, got: {rendered}"
        );
        assert!(
            !rendered.contains("ANTHROPIC_API_KEY"),
            "the config fault must be reported as itself, not as a missing key: {rendered}"
        );
    }

    /// Honest-failure, case (b): a VALID config whose adapter connection field
    /// holds an unset `${VAR}` must not refuse. Under the strict loader this
    /// site used before, that config silently discarded a configured
    /// `[ai] max_tokens`; the tolerant loader honours it.
    #[test]
    fn ai_setup_tolerates_an_unset_credential_var() {
        let tmp = tempfile::tempdir().unwrap();
        let cfg = tmp.path().join("rocky.toml");
        std::fs::write(&cfg, UNSET_CREDENTIAL_CONFIG_1680).unwrap();

        // The loader swap is what makes the difference — pin both directions.
        assert!(
            rocky_core::config::load_rocky_config(&cfg).is_err(),
            "fixture must fail the STRICT loader, or this proves nothing"
        );
        assert!(
            rocky_core::config::load_optional_project_config(Some(&cfg))
                .expect("the tolerant loader must accept an unset adapter credential")
                .is_some()
        );

        // `ai_setup` gets past the config and stops only at the API key.
        match ai_setup(&cfg) {
            Ok(_) => {}
            Err(e) => {
                let rendered = format!("{e:#}");
                assert!(
                    rendered.contains("ANTHROPIC_API_KEY"),
                    "an unset credential var must not refuse the ai client: {rendered}"
                );
            }
        }
    }
}
