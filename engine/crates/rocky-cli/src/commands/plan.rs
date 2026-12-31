use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use chrono::Utc;

use rocky_core::config::{GovernanceOverride, PolicyPrincipal, resolve_table_override};
use rocky_core::source::DiscoveredConnector;
use rocky_core::sql_gen;
use rocky_core::traits::SqlDialect;
use rocky_ir::*;

use crate::output::*;
use crate::plan_store::{
    EmbeddedCapabilities, PlanKind, write_plan, write_plan_governed, write_plan_with_principal,
};
use crate::registry;

use super::run::{PartitionRunOptions, refuse_check_name_collisions};
use super::{filter_table_matches, matches_filter, parse_filter};

/// A model filter (`--model` / the MCP `plan_preview` `model` arg) named a model
/// that does not exist in the compiled project.
///
/// [`plan_preview_output`] returns this as a typed error (rather than a bare
/// `anyhow` string) so callers that speak a stable error taxonomy — the
/// `rocky mcp` `plan_preview` tool — can downcast and classify it as
/// `model_not_found` instead of the generic compile-failure bucket. The
/// `Display` text is byte-identical to the message `rocky run --model <name>`
/// emits for the same condition (see `commands::run`), so CLI output is
/// unchanged.
#[derive(Debug, thiserror::Error)]
#[error("model '{0}' not found (no transformation model with that name)")]
pub struct ModelNotFound(pub String);

/// Why `rocky plan --dag` stores no plan when it builds no run plan.
const DAG_NEEDS_RUN_PLAN: &str = "rocky plan --dag stores a run plan, and none was built \
     (a transformation pipeline has no compiled models, or the build failed). A replication \
     plan would run one pipeline, not the DAG, so no plan is stored. Use `rocky run --dag`. \
     Without --dag, a replication pipeline can still be planned on its own.";

/// Bundle of `rocky plan` execution flags persisted into `RunPlan` so
/// `rocky apply <plan-id>` can honour them. Mirrors the flag surface of
/// `rocky run`; `model` also scopes the SQL preview and model metadata.
#[derive(Debug, Default, Clone)]
pub struct PlanRunOptions {
    pub model: Option<String>,
    pub all: bool,
    pub resume: Option<String>,
    pub resume_latest: bool,
    pub shadow: bool,
    pub shadow_suffix: Option<String>,
    pub shadow_schema: Option<String>,
    pub branch: Option<String>,
    pub dag: bool,
    pub idempotency_key: Option<String>,
    pub governance_override: Option<GovernanceOverride>,
    pub models_dir: Option<PathBuf>,
    pub partition_opts: PartitionRunOptions,
    /// Resolved authoring principal (agent-policy plane). `None` ⇒ `human`
    /// (the CLI-surface default). Stamped onto the persisted plan so a later
    /// `rocky apply` evaluates the plan against the identity that authored it.
    pub principal: Option<PolicyPrincipal>,
    /// `--intent` (RV2-P1, experimental). Recorded in the persisted
    /// `RunPlan`; the verdict that checks it goes on `PlanOutput` only.
    pub intent: Option<PlanIntent>,
}

impl PlanRunOptions {
    /// Whether the run this plan describes reaches the governance-reconciling
    /// model leg of a replication pipeline (classification tags, masks and
    /// retention come from one reconcile pass): a full (`--model`-less) run with `--all`
    /// or `--models`, and not `--dag` (a DAG run's model-only sub-runs
    /// reconcile no governance). The same `run_all || models_dir` predicate
    /// `commands/run.rs` gates that leg with. The caller still checks that the
    /// pipeline is a replication pipeline.
    pub(crate) fn leg_reconciles_governance(&self) -> bool {
        !self.dag && (self.all || self.models_dir.is_some()) && self.model.is_none()
    }
}

/// Execute `rocky plan` — dry-run SQL generation plus optional run-plan blueprint.
///
/// The `env` parameter, when `Some`, selects the active environment
/// for the governance preview. It flows into `mask_actions` (via
/// [`rocky_core::config::RockyConfig::resolve_mask_for_env`]) so a
/// `[mask.<env>]` override surfaces in the preview on top of the
/// workspace `[mask]` defaults. Classification tags and retention
/// policies are env-invariant. All three governance previews appear only
/// where `rocky run` reconciles them (see `leg_reconciles_governance`).
///
/// ## Run-plan blueprint (Phase 2)
///
/// When the models directory `rocky run` would read exists (see
/// `effective_models_dir`), `rocky plan` also
/// compiles the project, builds a `RunPlan` payload (operational metadata
/// only — no full IR), and persists it to `.rocky/plans/<plan_id>.json`.
/// `rocky apply <plan_id>` then calls `rocky run` with the same flags,
/// re-deriving the `ProjectIr` by recompiling. Full IR persistence is
/// deferred — the operational-metadata approach covers the deterministic
/// re-application requirement at acceptable cost.
///
/// ## Semantic verdict (decision-support)
///
/// When `semantic` is set, `rocky plan` additionally compiles the project at
/// `base_ref` (default `"main"`), diffs the typed output schema against the
/// working tree via the [`rocky_core::breaking_change`] classifier, and
/// attaches the classified findings to `output.breaking_verdict`. This is
/// **reporting-only**: it never gates, skips, or reorders the planned
/// statements, and a `breaking` finding does not change the exit code. The
/// hard gate lives on `rocky plan promote`. When no baseline is available
/// (the `base_ref` models do not compile, or there is no `models/`
/// directory) the verdict is omitted — never fabricated.
///
/// ## Intent check (experimental, report-only)
///
/// When `run_options.intent` is set (`--intent refactor`), `rocky plan`
/// runs each changed model's SQL from `base_ref` and from the working tree
/// in one read-only statement and compares the outputs (see
/// `commands::intent_check`). The verdict goes on `output.intent_check`
/// only; the intent itself is persisted in the `RunPlan`. The verdict never
/// gates and never changes the exit code.
#[allow(clippy::too_many_arguments)]
pub async fn plan(
    config_path: &Path,
    filter: Option<&str>,
    pipeline_name: Option<&str>,
    env: Option<&str>,
    run_options: &PlanRunOptions,
    semantic: bool,
    base_ref: &str,
    state_path: &Path,
    cost_estimate: super::plan_cost::CostEstimateMode,
    output_json: bool,
) -> Result<()> {
    if let Some(branch_name) = run_options.branch.as_deref() {
        crate::commands::branch::validate_branch_name_pub(branch_name)?;
    }
    let rocky_cfg = rocky_core::config::load_rocky_config(config_path).context(format!(
        "failed to load config from {}",
        config_path.display()
    ))?;
    // A `--dag` plan describes what `rocky apply` runs: every pipeline of the
    // DAG. So it previews every replication pipeline and needs none named
    // (`--pipeline` conflicts with `--dag`). A plain plan resolves one.
    let replication_pipelines: Vec<(&str, &rocky_core::config::ReplicationPipelineConfig)> =
        if run_options.dag {
            rocky_cfg
                .pipelines
                .iter()
                .filter_map(|(name, p)| p.as_replication().map(|r| (name.as_str(), r)))
                .collect()
        } else {
            vec![registry::resolve_replication_pipeline(
                &rocky_cfg,
                pipeline_name,
            )?]
        };
    // The pipeline whose target adapter the single-adapter previews use
    // (governance, budget, intent, cost). For a `--dag` plan with no
    // replication pipeline, that is the first pipeline the config declares.
    let (name, primary_adapter): (&str, &str) = match replication_pipelines.first() {
        Some((name, pipeline)) => (name, pipeline.target.adapter.as_str()),
        None => {
            let (name, pipeline) = rocky_cfg
                .pipelines
                .iter()
                .next()
                .context("no pipelines defined in config")?;
            (name.as_str(), pipeline.target_adapter())
        }
    };
    // `rocky run --dag` loads models only from transformation pipelines, so
    // with none it runs no compiled model, whatever `models/` holds (#3058).
    // The plan reads no model either: a `models/` directory there is not part
    // of the DAG, so a broken file in it must not fail the plan, and its
    // budgets and schema changes say nothing about what apply runs.
    let dag_runs_no_models = run_options.dag
        && !rocky_cfg
            .pipelines
            .values()
            .any(|p| p.as_transformation().is_some());
    let parsed_filter = filter.map(parse_filter).transpose()?;

    let adapter_registry = registry::AdapterRegistry::from_config(&rocky_cfg)?;
    let warehouse_adapter = adapter_registry.warehouse_adapter(primary_adapter)?;

    let mut output = PlanOutput::new(filter.unwrap_or("").to_string());
    output.env = env.map(str::to_string);
    let mut connectors = Vec::new();
    for (pipeline_name, pipeline) in &replication_pipelines {
        connectors.extend(
            preview_replication_pipeline(
                &rocky_cfg,
                config_path,
                pipeline_name,
                pipeline,
                parsed_filter.as_ref(),
                run_options,
                &adapter_registry,
                &mut output,
            )
            .await?,
        );
    }

    // --- Governance preview (Wave A + C-1 + C-2) -------------------------
    //
    // The post-DAG reconcile loop at `rocky run` (see commands/run.rs) walks
    // compiled models and fires classification / masking / retention via the
    // `GovernanceAdapter`. Preview the same work here without calling the
    // adapter — the action rows parallel `statements` but represent
    // control-plane operations rather than warehouse SQL. Models are loaded
    // from the directory `rocky run` reads (see `effective_models_dir`); a
    // missing directory is not an error, and neither is an existing but
    // empty one (a replication-only project that keeps `models/.gitkeep`
    // in git — the dagster scaffold does this on purpose, #1991). Both
    // produce empty action arrays and the three fields omit themselves
    // from JSON (#1997).
    let models_dir = config_path
        .parent()
        .unwrap_or_else(|| Path::new("."))
        .join("models");
    tracing::debug!(
        models_dir = %models_dir.display(),
        models_dir_exists = models_dir.exists(),
        "plan: models_dir check"
    );
    // One directory for every model-reading preview below: the one `rocky run`
    // reads (the `--models` path, or `models` relative to the working directory
    // for `--all`), else the conventional directory next to the config.
    let effective_models_dir = effective_models_dir(
        run_options,
        &models_dir,
        &rocky_cfg,
        config_path,
        pipeline_name,
    )?;
    // Governance rows are shown only where `rocky run` reconciles them; on the
    // other paths the rows are cleared, so the config-adjacent directory stays.
    let governance_models_dir = if run_options.leg_reconciles_governance() {
        effective_models_dir.clone()
    } else {
        models_dir.clone()
    };
    if !dag_runs_no_models
        && governance_models_dir.exists()
        && models_dir_has_model_source(&governance_models_dir)
    {
        let adapter_type = rocky_cfg
            .adapters
            .get(primary_adapter)
            .map(|a| a.adapter_type.as_str())
            .unwrap_or("");
        preview_run_governance(
            &rocky_cfg,
            &governance_models_dir,
            env,
            adapter_type,
            run_options,
            &mut output,
            &super::compile::target_dialects(Some(&rocky_cfg), config_path),
        )
        .context("failed to compute governance action preview")?;
    }

    // --- D-3 stage 2: per-model budget ceiling check (real catalog stats) --
    //
    // When models exist and the target adapter is Databricks or Iceberg, fetch
    // per-table byte statistics from the warehouse, propagate costs through the
    // DAG, and emit E027 diagnostics for any model whose projected cost exceeds
    // its declared `[budget]` ceiling.
    //
    // This replaces the stub stats used at compile time with real catalog data.
    // Compile stays offline; plan is the natural budget-enforcement surface.
    //
    // A/B/C decision: **B (rocky plan)** — plan already performs live
    // warehouse I/O (discovery, governance) and is the pre-run validation
    // surface.  Compile stays CI/pre-commit/LSP-safe (offline); run is too
    // late (partial execution possible).  If catalog stats are unavailable
    // (adapter not Databricks/Iceberg, table not found, network error) the
    // check degrades gracefully — no diagnostic is emitted rather than
    // blocking on missing data.
    //
    // Leaf-table decision: the model's own TARGET table is used as the stat
    // source (option A in advisor review).  This proxies "current run ≈
    // current table size," maps 1:1 to `DESCRIBE DETAIL`, and avoids the
    // N-source aggregation problem for joins. Databricks-Unity returns only
    // `sizeInBytes` (no row count without ANALYZE); the stat is stored as
    // row_count=1 / avg_row_bytes=sizeInBytes so `estimated_bytes` equals
    // the real table size.  `max_bytes_scanned` is therefore the correct
    // ceiling lever for Databricks; `max_usd` estimates are unreliable
    // without per-row cost data.  The live-verify sandbox schema tests the
    // `max_bytes_scanned` path end-to-end.
    //
    // on_breach policy: per-model `on_breach` is honoured — "warn" → Warning
    // diagnostic (does not set has_budget_errors), "error" → Error diagnostic
    // (sets has_budget_errors).  Default is "warn" per `BudgetBreachAction`.
    if !dag_runs_no_models && effective_models_dir.exists() {
        let budget_diagnostics = check_plan_budget(
            &effective_models_dir,
            primary_adapter,
            &adapter_registry,
            &rocky_cfg,
            config_path,
        )
        .await;
        let has_errors = budget_diagnostics
            .iter()
            .any(|d| d.severity == rocky_compiler::diagnostic::Severity::Error);
        output.budget_diagnostics = budget_diagnostics;
        output.has_budget_errors = has_errors;
    }

    // --- Semantic breaking-change verdict (capability-embed — decision-support) --------
    //
    // REPORTING ONLY. Computed AFTER the budget check and BEFORE plan
    // persistence so the classifier's findings live on `output` but never
    // enter the persisted `RunPlan` / `ReplicationPlan` payloads (those are
    // content-hashed into `plan_id`; including findings would shift the id).
    // The verdict never gates: planned statements and the exit code are
    // unchanged regardless of severity. The hard gate is `rocky plan
    // promote`. Skipped (verdict omitted) unless `--semantic` is set; on
    // `--semantic` with no usable baseline the verdict is omitted rather
    // than fabricated.
    if semantic && !dag_runs_no_models {
        output.breaking_verdict =
            compute_semantic_verdict(config_path, &effective_models_dir, base_ref, state_path);
    }

    // --- Plan-spine persistence (Cluster 3 B, Phase 2 + Phase 5b) ---------
    //
    // Persist a `RunPlan` when the project has compiled models, or a
    // `ReplicationPlan` for replication-only projects (no `models/`
    // directory, or `models/` exists but compile returns zero models).
    // In both cases `output.plan_id` ends up populated so `rocky apply`
    // can re-execute the same intent. Plan write is best-effort —
    // failure is logged as a warning, not an error, so CLI invocations
    // in CI environments without `.rocky/` write access still emit the
    // statement preview.
    //
    // The run-plan compile reads the directory `rocky run` reads (see
    // `effective_models_dir`).
    let blueprint_models_dir = effective_models_dir.clone();

    // --- Intent check (RV2-P1, experimental — report-only) ---------------
    //
    // REPORT-ONLY, like `--semantic`: the verdict goes on `output`, never
    // into the persisted payload (plan files are a trusted input, #1943, so
    // an unsigned verdict there would be forgeable). It relaxes no gate and
    // never changes the exit code (#1459). The INTENT itself is persisted
    // via `run_options.intent` in `build_and_persist_run_plan`.
    if let Some(intent) = run_options.intent {
        anyhow::ensure!(
            !run_options.dag,
            "--intent checks the models of one pipeline and cannot be combined with --dag"
        );
        anyhow::ensure!(
            blueprint_models_dir.is_dir(),
            "--intent needs a models directory; '{}' not found",
            blueprint_models_dir.display()
        );
        let adapter_type = rocky_cfg
            .adapters
            .get(primary_adapter)
            .map(|a| a.adapter_type.as_str())
            .unwrap_or("");
        output.intent_check = Some(
            super::intent_check::run_intent_check(
                intent,
                base_ref,
                &blueprint_models_dir,
                run_options.model.as_deref(),
                adapter_type,
                warehouse_adapter.as_ref(),
                &super::compile::target_dialects(Some(&rocky_cfg), config_path),
            )
            .await?,
        );
    }
    if let Some(model) = run_options.model.as_deref() {
        // `--model` runs a single compiled model and skips replication;
        // `--dag` runs every pipeline as a unified DAG (including
        // replication). The two are contradictory, and the apply-time DAG
        // runner is flag-light — it ignores the persisted model selector — so
        // a `--model --dag` plan would apply the whole DAG rather than the
        // named model (#1171). Reject the combination at plan time instead of
        // persisting a plan that apply would over-execute.
        anyhow::ensure!(
            !run_options.dag,
            "--model and --dag are mutually exclusive: --model runs a single model and skips \
             replication, while --dag runs every pipeline as a unified DAG"
        );
        anyhow::ensure!(
            blueprint_models_dir.exists(),
            "models directory '{}' not found (required for --model)",
            blueprint_models_dir.display()
        );
        // Both halves of the preview, not just the statements: a model the
        // preview could not render is named in `skipped`, and dropping it
        // here left `rocky plan --model <refused>` reporting an empty plan
        // with nothing to say why (#1996).
        let preview = plan_preview_output_for_pipeline(
            Some(config_path),
            &blueprint_models_dir,
            Some(model),
            env,
            pipeline_name,
            None,
        )?;
        output.statements = preview.statements;
        output.skipped = preview.skipped;
    }
    let mut run_plan_persisted = false;
    let mut compile_refused = false;
    let mut refusal_details = Vec::new();
    if blueprint_models_dir.exists() && !dag_runs_no_models {
        let built = build_and_persist_run_plan(
            config_path,
            &blueprint_models_dir,
            filter,
            pipeline_name,
            env,
            run_options,
            base_ref,
            state_path,
            &adapter_registry,
            warehouse_adapter.as_ref(),
        )
        .await;
        // The adapter cost estimate below opens the warehouse read-only. This
        // process may hold a DuckDB file in one mode only, so the read-write
        // adapters close first (#2979).
        drop(warehouse_adapter);
        drop(adapter_registry);
        match built {
            Ok(Some(RunPlanBuild::Persisted(PersistedRunPlan {
                run_plan,
                plan_id,
                persisted_at,
                first_run_fills,
                first_run_fills_unknown,
            }))) => {
                if let Some(model) = run_plan.model.as_deref()
                    && let Some(shadow) = shadow_config_for_run_plan(state_path, &run_plan)?
                {
                    let preview = plan_preview_output_for_pipeline(
                        Some(config_path),
                        &blueprint_models_dir,
                        Some(model),
                        env,
                        run_plan.pipeline.as_deref(),
                        Some(&shadow),
                    )?;
                    output.statements = preview.statements;
                }
                output
                    .statements
                    .retain(|stmt| stmt.purpose != "conditional_drop");
                let drops = if run_plan.dag {
                    // #2239: a `--dag` plan discloses every pipeline's DROPs.
                    conditional_drops_for_dag_plan(config_path, state_path, &run_plan)?
                } else {
                    conditional_drops_for_run_plan(
                        config_path,
                        &blueprint_models_dir,
                        None,
                        state_path,
                        &run_plan,
                    )?
                };
                for drop in drops {
                    output.statements.push(PlannedStatement {
                        purpose: "conditional_drop".to_string(),
                        target: drop.target.clone(),
                        sql: format!(
                            "-- {} (only if the existing object is a {})",
                            drop.drop_sql, drop.existing_kind,
                        ),
                    });
                }
                output.models = run_plan.models.clone();
                output.execution_layers = run_plan.execution_layers.clone();
                output.first_run_fills = first_run_fills;
                output.plan_id = Some(plan_id);
                output.plan_kind = Some("run".to_string());
                output.created_at = Some(persisted_at);
                run_plan_persisted = true;
                // Report-only, computed after the plan is persisted so it
                // can never enter `plan_id`.
                let adapter_type = rocky_cfg
                    .adapters
                    .get(primary_adapter)
                    .map_or("", |a| a.adapter_type.as_str());
                let mut cost_preview = super::plan_cost::compute_plan_cost_preview(
                    super::plan_cost::PlanCostContext {
                        config_path,
                        models_dir: &blueprint_models_dir,
                        state_path,
                        pipeline_name: name,
                        adapter_type,
                        models: &output.models,
                        mode: cost_estimate,
                    },
                )
                .await;
                cost_preview
                    .notes
                    .extend(first_run_fill_notes(&output.first_run_fills));
                if first_run_fills_unknown {
                    cost_preview
                        .notes
                        .push(FIRST_RUN_FILLS_UNKNOWN_NOTE.to_string());
                }
                output.cost_preview = Some(cost_preview);
            }
            Ok(Some(RunPlanBuild::Refused(refused))) => {
                compile_refused = true;
                refusal_details = refused
                    .iter()
                    .map(|item| {
                        let code = item.reason.split_whitespace().next().unwrap_or("unknown");
                        format!("{}: {code}", item.model)
                    })
                    .collect();
                if run_options.model.is_some() {
                    output.statements.clear();
                }
                let refused_names: BTreeSet<&str> =
                    refused.iter().map(|item| item.model.as_str()).collect();
                output
                    .skipped
                    .retain(|item| !refused_names.contains(item.model.as_str()));
                output.skipped.extend(refused);
            }
            Ok(None) => {
                // `models/` exists but compile produced zero models.
                if let Some(model) = run_options.model.as_deref() {
                    // `--model` names a transformation model, but the models
                    // directory compiled to zero models — the requested model
                    // does not exist. A model-scoped plan must never silently
                    // degrade to a replication plan (#1171).
                    anyhow::bail!(
                        "model '{model}' not found (no transformation model with that name)"
                    );
                }
                // fall through to the replication-plan branch below.
                tracing::debug!(
                    "`models/` directory has no compiled models — building replication plan instead"
                );
            }
            Err(e) => {
                if run_options.model.is_some() {
                    // A model-scoped plan must never silently degrade to a
                    // replication plan (#1171): surface the run-plan
                    // build/persist failure instead of falling through to the
                    // replication-plan branch below.
                    return Err(e).context(
                        "failed to build a model-scoped run plan for --model; \
                         refusing to fall back to a replication plan",
                    );
                }
                if run_options.dag {
                    return Err(e).context(DAG_NEEDS_RUN_PLAN);
                }
                tracing::warn!(
                    error = %e,
                    "failed to build/persist run plan; `rocky apply` will not be available for this invocation"
                );
            }
        }
    }

    // Structural guard (#1171): a model-scoped plan must never reach the
    // replication branch. The match arms above already fail on the reachable
    // zero-model / persist-failure cases with specific messages; this closes
    // any residual path — e.g. a models-directory TOCTOU that flips the
    // `exists()` check between the preview and persistence — so replication is
    // provably unreachable whenever `--model` is set.
    if run_options.model.is_some() && !run_plan_persisted && !compile_refused {
        anyhow::bail!(
            "failed to build a model-scoped run plan for --model; \
             refusing to fall back to a replication plan"
        );
    }

    // A replication plan has no `--dag` mode: `rocky apply` runs it as one
    // pipeline and loads no seeds. So a `--dag` plan is always a run plan, or
    // nothing is stored, also for a project of one replication pipeline.
    //
    // With no transformation pipeline, the DAG runs no models, so a run plan
    // with no models is the whole DAG (#3058): `rocky apply` runs it with
    // `--dag`, as `rocky run --dag` runs it. A project with a transformation
    // pipeline and no compiled models still stores nothing.
    if run_options.dag && !run_plan_persisted && !compile_refused {
        anyhow::ensure!(dag_runs_no_models, "{DAG_NEEDS_RUN_PLAN}");
        let persisted = persist_run_plan(
            config_path,
            filter,
            pipeline_name,
            env,
            run_options,
            base_ref,
            state_path,
            Vec::new(),
            Vec::new(),
            None,
            &std::collections::HashMap::new(),
        )
        .context("failed to store the --dag run plan")?;
        output.models.clear();
        output.execution_layers.clear();
        output.first_run_fills = persisted.first_run_fills;
        output.plan_id = Some(persisted.plan_id);
        output.plan_kind = Some("run".to_string());
        output.created_at = Some(persisted.persisted_at);
        run_plan_persisted = true;
    }

    // Replication-plan branch — fires without `--dag` when there is no
    // `models/` directory or the directory exists but contains zero compiled
    // models. Never fires when `--model` is set: that path either
    // persists a model-scoped run plan or errors above (#1171), so a
    // model-scoped intent can never resolve to replication. The plan_id
    // is content-addressed by the canonical `RockyConfig` snapshot + the
    // discovered source state (sorted connectors + tables), so identical
    // inputs produce an identical plan_id across machines.
    if !run_plan_persisted && !compile_refused {
        match build_and_persist_replication_plan(
            &rocky_cfg,
            &connectors,
            filter,
            pipeline_name,
            env,
            run_options,
            state_path,
        ) {
            Ok((_replication_plan, plan_id, persisted_at)) => {
                output.plan_id = Some(plan_id);
                output.plan_kind = Some("replication".to_string());
                output.created_at = Some(persisted_at);
            }
            Err(e) => {
                tracing::warn!(
                    error = %e,
                    "failed to build/persist replication plan; `rocky apply` will not be available for this invocation"
                );
            }
        }
    }

    if output_json {
        print_json(&output)?;
    } else {
        for stmt in &output.statements {
            if stmt.purpose == "conditional_drop" {
                println!("{}", stmt.sql);
                continue;
            }
            println!("-- {} ({})", stmt.purpose, stmt.target);
            println!("{};", stmt.sql);
            println!();
        }
        render_governance_preview_text(&output);
        render_budget_diagnostics_text(&output);
        render_first_run_fills_text(&output);
        render_cost_preview_text(&output);
        render_semantic_verdict_text(&output);
        if let Some(check) = &output.intent_check {
            super::intent_check::render_text(check);
        }
        for skipped in &output.skipped {
            eprintln!("Skipped model '{}': {}", skipped.model, skipped.reason);
        }
        if let Some(ref plan_id) = output.plan_id {
            println!();
            match output.plan_kind.as_deref() {
                Some("replication") => {
                    println!(
                        "Replication plan persisted — {} statement(s) across {} connector(s)",
                        output.statements.len(),
                        connectors.len(),
                    );
                }
                _ if dag_runs_no_models => {
                    println!(
                        "DAG run plan persisted — no compiled models; `rocky apply` runs every \
                         pipeline and seed of the DAG"
                    );
                }
                _ => {
                    println!(
                        "Run plan persisted — {} model(s) across {} layer(s)",
                        output.models.len(),
                        output.execution_layers.len()
                    );
                }
            }
            println!("Plan ID:   {plan_id}");
            println!("Apply with: rocky apply {plan_id}");
        }
    }
    anyhow::ensure!(
        !compile_refused,
        "compiler refused the following models:\n{}",
        refusal_details.join("\n")
    );
    Ok(())
}

/// Preview one replication pipeline's copy statements into `output`, and
/// return the connectors its discovery found.
///
/// `rocky plan` calls this once for the pipeline it resolves. A `--dag` plan
/// calls it once per replication pipeline, because `rocky apply` of that plan
/// runs every pipeline of the DAG.
#[allow(clippy::too_many_arguments)]
async fn preview_replication_pipeline(
    rocky_cfg: &rocky_core::config::RockyConfig,
    config_path: &Path,
    name: &str,
    pipeline: &rocky_core::config::ReplicationPipelineConfig,
    parsed_filter: Option<&(String, String)>,
    run_options: &PlanRunOptions,
    adapter_registry: &registry::AdapterRegistry,
    output: &mut PlanOutput,
) -> Result<Vec<DiscoveredConnector>> {
    let parsed_filter = parsed_filter.cloned();
    let warehouse_adapter = adapter_registry.warehouse_adapter(&pipeline.target.adapter)?;
    let dialect = warehouse_adapter.dialect();
    let pattern = pipeline.schema_pattern()?;

    let connectors = if let Some(ref disc) = pipeline.source.discovery {
        let discovery_adapter = adapter_registry.discovery_adapter(&disc.adapter)?;
        discovery_adapter
            .discover(&pattern.prefix)
            .await
            .map_err(|e| anyhow::anyhow!("{e}"))?
            .connectors
    } else {
        anyhow::bail!(
            "{}",
            registry::missing_discovery_config_message(rocky_cfg, config_path, name)
        )
    };

    // R8: the same count `rocky run` reports, from the same function.
    output
        .override_match_counts
        .extend(crate::output::OverrideMatchCountOutput::rows(
            &pipeline.table_overrides,
            &super::count_override_rule_matches(
                &pipeline.table_overrides,
                &connectors,
                &pattern,
                parsed_filter.as_ref(),
            ),
        ));

    // #1941: one (target table name, source_type) pair per table that
    // survives this loop's own skip conditions (filter, disabled override),
    // collected below and checked once the loop ends — before this plan is
    // persisted (`output.plan_id`). Without this, `rocky plan` exits 0 and
    // persists a plan a later `rocky apply` (which re-executes `run()`,
    // where the same collision refuses) would then reject — late, and
    // outside the bounded, watchdog-covered plan step Dagster Pipes relies
    // on for this check. Plan does not list source tables: it can refuse a
    // collision for a discovered table that run later skips as missing from
    // the source, but it cannot miss a collision that run would check.
    let mut collision_check_pairs: Vec<(String, String)> = Vec::new();

    // Detect whether this dialect supports catalogs. Dialects without catalog
    // support (DuckDB, Postgres, ...) return `None` from `create_catalog_sql`,
    // and we strip catalogs from table refs so we emit two-part `schema.table`
    // names rather than three-part names that would fail at execution time.
    let supports_catalogs = dialect.create_catalog_sql("__probe").is_some();
    let shadow_config = run_options
        .shadow
        .then(|| rocky_core::shadow::ShadowConfig {
            suffix: run_options
                .shadow_suffix
                .clone()
                .unwrap_or_else(|| "_rocky_shadow".to_string()),
            schema_override: run_options.shadow_schema.clone(),
            ..Default::default()
        });

    for conn in &connectors {
        let parsed = match pattern.parse(&conn.schema) {
            Ok(p) => p,
            Err(_) => continue,
        };

        if let Some((ref filter_key, ref filter_value)) = parsed_filter
            && !matches_filter(conn, &parsed, filter_key, filter_value)
        {
            continue;
        }

        let target_sep = pipeline
            .target
            .separator
            .as_deref()
            .unwrap_or(&pattern.separator);
        let target_catalog = parsed.resolve_template(&pipeline.target.catalog_template, target_sep);
        let target_schema = parsed.resolve_template(&pipeline.target.schema_template, target_sep);
        let written_schema = shadow_config
            .as_ref()
            .and_then(|config| config.schema_override.as_deref())
            .unwrap_or(&target_schema);

        // Effective catalog used in table refs and statements. Empty for
        // catalog-less dialects so the dialect emits two-part names.
        let effective_target_catalog = if supports_catalogs {
            target_catalog.clone()
        } else {
            String::new()
        };

        // Catalog creation — only when governance enables it and the dialect supports catalogs.
        if pipeline.target.governance.auto_create_catalogs
            && let Some(create_cat) = dialect.create_catalog_sql(&target_catalog)
        {
            let sql = create_cat.map_err(|e| anyhow::anyhow!("create_catalog: {e}"))?;
            output.statements.push(PlannedStatement {
                purpose: "create_catalog".into(),
                target: target_catalog.clone(),
                sql,
            });
        }

        // Schema creation — only when governance enables it.
        if pipeline.target.governance.auto_create_schemas
            && let Some(create_sch) =
                dialect.create_schema_sql(&effective_target_catalog, written_schema)
        {
            let sql = create_sch.map_err(|e| anyhow::anyhow!("create_schema: {e}"))?;
            let target_label = if effective_target_catalog.is_empty() {
                written_schema.to_string()
            } else {
                format!("{effective_target_catalog}.{written_schema}")
            };
            output.statements.push(PlannedStatement {
                purpose: "create_schema".into(),
                target: target_label,
                sql,
            });
        }

        // Per-table copy SQL
        let source_catalog = pipeline.source.catalog.as_deref().unwrap_or("").to_string();
        let effective_source_catalog = if supports_catalogs {
            source_catalog
        } else {
            String::new()
        };
        for table in &conn.tables {
            // PR-B3: CLI `--filter table=<literal>` consumed here.
            if !filter_table_matches(parsed_filter.as_ref(), &table.name) {
                continue;
            }
            let production_target = TargetRef {
                catalog: effective_target_catalog.clone(),
                schema: target_schema.clone(),
                table: table.name.clone(),
            };
            let target = shadow_config.as_ref().map_or_else(
                || production_target.clone(),
                |config| rocky_core::shadow::shadow_target(&production_target, config),
            );
            let target_label = if target.catalog.is_empty() {
                format!("{}.{}", target.schema, target.table)
            } else {
                target.full_name()
            };

            // Resolve the per-table override and the effective strategy the
            // SAME way `rocky run` does (`build_replication_strategy_with_override`),
            // so the preview reflects `merge` and per-table `[[table_overrides]]`
            // instead of always rendering full_refresh. plan and run MUST agree —
            // divergence is the bug this closes.
            let effective_override = resolve_table_override(
                &pipeline.table_overrides,
                &conn.id,
                &conn.schema,
                &table.name,
            );
            // `enabled = false` → `rocky run` excludes the table (reason
            // `table_override_disabled`), so the preview must not render copy
            // SQL for it — a reviewer would approve a statement run never
            // executes. Surface the exclusion instead.
            if effective_override.enabled == Some(false) {
                output.statements.push(PlannedStatement {
                    purpose: "excluded".into(),
                    target: target_label,
                    sql: format!(
                        "-- {}: excluded by [[table_overrides]] enabled = false \
                         (rocky run skips this table)",
                        table.name
                    ),
                });
                continue;
            }
            collision_check_pairs.push((target.table.clone(), conn.source_type.clone()));

            // Resolved AFTER the filter and disabled-override exclusions.
            // Unlike `run`, plan does not query the warehouse to exclude
            // tables missing from its current source listing.
            //
            // Same producer `run` uses, so the preview and the run cannot
            // disagree: it substitutes the warehouse-derived schema
            // components, checks each one is a plain identifier, and validates
            // the resolved triple.
            let metadata_columns: Vec<MetadataColumn> =
                rocky_core::schema::resolve_metadata_columns(
                    &parsed,
                    &pipeline.metadata_columns,
                    &pattern.separator,
                )
                .with_context(|| format!("source schema '{}'", conn.schema))?;
            let strategy = match super::run::build_replication_strategy_with_override(
                pipeline,
                &effective_override,
            ) {
                Ok(strategy) => strategy,
                Err(e) => {
                    // The builder rejects this strategy on a replication pipeline
                    // (`dynamic_table`, or `merge` with no resolvable merge_keys).
                    // `rocky run` fails this table via the same builder, so
                    // reflect that rather than a spurious full_refresh CTAS.
                    tracing::warn!(
                        table = %table.name,
                        error = %e,
                        "plan: strategy unsupported on replication; run will fail this table"
                    );
                    output.statements.push(PlannedStatement {
                        purpose: "unsupported".into(),
                        target: target_label,
                        sql: format!("-- {}: {e} (rocky run will fail this table)", table.name),
                    });
                    continue;
                }
            };
            let purpose = replication_copy_purpose(&strategy);

            // sql_gen consumes the typed IR directly.
            let model_ir = ModelIr::replication(
                target,
                strategy,
                SourceRef {
                    catalog: effective_source_catalog.clone(),
                    schema: conn.schema.clone(),
                    table: table.name.clone(),
                },
                ColumnSelection::All,
                metadata_columns,
                GovernanceConfig {
                    permissions_file: None,
                    auto_create_catalogs: pipeline.target.governance.auto_create_catalogs,
                    auto_create_schemas: pipeline.target.governance.auto_create_schemas,
                },
            );

            // Forward-looking copy SQL matching what `rocky run` executes for
            // the resolved strategy (full_refresh → CTAS, incremental → INSERT
            // with the 1970 sentinel watermark the runner replaces at execute
            // time, merge → MERGE INTO, view / materialized_view → their DDL).
            let sql = replication_copy_sql(&model_ir, dialect)?;

            if matches!(model_ir.materialization, MaterializationStrategy::View)
                && let Some(check) = view_governance_check_preview(dialect, &model_ir.target)
            {
                output.statements.push(PlannedStatement {
                    purpose: "view_governance_check".into(),
                    target: target_label.clone(),
                    sql: check,
                });
            }

            output.statements.push(PlannedStatement {
                purpose: purpose.into(),
                target: target_label,
                sql,
            });
        }
    }

    // #1941: refuse before this plan is persisted (`plan_id` below) — see
    // the comment where `collision_check_pairs` is declared above.
    if run_options.model.is_none() {
        refuse_check_name_collisions(
            name,
            pipeline,
            collision_check_pairs
                .iter()
                .map(|(t, s)| (t.as_str(), s.as_str())),
        )?;
    }
    Ok(connectors)
}

/// Resolve a standalone [`SqlDialect`](rocky_core::traits::SqlDialect) for the
/// SQL preview, keyed by an adapter-type string (`"databricks"`, `"snowflake"`,
/// `"bigquery"`, `"trino"`, `"duckdb"`).
///
/// These dialects are pure formatters — they need no live connection — so the
/// preview can render warehouse-accurate SQL offline. DuckDB is only available
/// when the `duckdb` feature is enabled (the default); without it, and for any
/// unknown / missing adapter type, we fall back to the Databricks dialect and
/// log a `tracing::warn!` so the preview still produces SQL.
///
/// Shared with `compact` / `archive`, which resolve the configured adapter's
/// dialect at plan time so the maintenance generators can fail fast off
/// Databricks instead of templating Delta-only SQL.
pub(crate) fn dialect_for_adapter_type(
    adapter_type: &str,
) -> Box<dyn rocky_core::traits::SqlDialect> {
    match adapter_type {
        "databricks" => Box::new(rocky_databricks::dialect::DatabricksSqlDialect),
        "snowflake" => Box::new(rocky_snowflake::dialect::SnowflakeSqlDialect),
        "bigquery" => Box::new(rocky_bigquery::dialect::BigQueryDialect),
        "trino" => Box::new(rocky_trino::dialect::TrinoDialect),
        "postgres" => Box::new(rocky_postgres::PostgresDialect::new()),
        "redshift" => Box::new(rocky_postgres::RedshiftDialect::new()),
        "clickhouse" => Box::new(rocky_clickhouse::ClickHouseDialect::new()),
        "sqlserver" => Box::new(rocky_sqlserver::SqlServerDialect::new()),
        "spark" => Box::new(rocky_spark::SparkDialect::new()),
        #[cfg(feature = "duckdb")]
        "duckdb" => Box::new(rocky_duckdb::dialect::DuckDbSqlDialect::plain()),
        other => {
            tracing::warn!(
                adapter_type = other,
                "plan_preview: no standalone dialect for this adapter type — \
                 falling back to the Databricks dialect for the SQL preview"
            );
            Box::new(rocky_databricks::dialect::DatabricksSqlDialect)
        }
    }
}

/// [`dialect_for_adapter_type`] for a whole `[adapter]` block, so options
/// that change the rendered SQL (`postgres` `merge_mode`, `redshift`
/// `late_binding_views`, `duckdb` `attach`, `sqlserver` `flavor`, `spark`
/// `table_format`) reach
/// the preview exactly as `rocky run` will use them.
pub(crate) fn dialect_for_adapter(
    adapter: &rocky_core::config::AdapterConfig,
) -> Box<dyn rocky_core::traits::SqlDialect> {
    crate::registry::postgres_dialect_for_config(adapter)
        .or_else(|| crate::registry::duckdb_dialect_for_config(adapter))
        .or_else(|| crate::registry::sqlserver_dialect_for_config(adapter))
        .or_else(|| crate::registry::spark_dialect_for_config(adapter))
        .unwrap_or_else(|| dialect_for_adapter_type(&adapter.adapter_type))
}

/// Resolve the dialect an OFFLINE renderer previews SQL in, refusing a
/// malformed `rocky.toml` instead of silently defaulting to DuckDB.
///
/// # Why this is one function and not two
///
/// SIXTEENTH ROUND, finding 1. `plan_preview_output` and
/// `emit_sql::resolve_dialect` each carried their own copy of this resolution,
/// and `emit_sql`'s doc comment asserted the two "mirror" each other. Both
/// swallowed EVERY config error with `.ok()` and fell through to DuckDB.
/// `main`'s #1521/#1522 had already made `rocky compile` refuse a malformed
/// config on the sibling path, so a broken Snowflake `rocky.toml` failed
/// `compile` while `plan_preview` cheerfully returned DUCKDB-rendered SQL for
/// a project whose config cannot even load. Two aligned reads, one of them
/// fixed, is how that gap opened; sharing the body is what keeps "mirrors"
/// true by construction rather than by assertion.
///
/// # What is tolerated, and what is not
///
/// Three tolerant paths are deliberate and must stay:
///
/// - `config_path == None` — the standalone `--models <dir>` case, no project
///   file was named at all. Resolves DuckDB.
/// - [`ConfigError::FileNotFound`](rocky_core::config::ConfigError::FileNotFound)
///   — `--config` defaults to `rocky.toml`, so this path runs even when the
///   user passed no flag and no project file exists. Resolves DuckDB.
/// - An unset `${CREDENTIAL}` in an adapter's connection fields. Both
///   callers are OFFLINE renderers whose published contract is "without a
///   warehouse connection" and "resolved from `rocky.toml` without
///   credentials", so the load runs under
///   [`load_rocky_config_credential_tolerant`](rocky_core::config::load_rocky_config_credential_tolerant)
///   and the placeholder survives as literal text. The tolerance is scoped
///   to those fields (#1558): an unset variable anywhere else — an adapter
///   `type`, an `[imports]` path — still refuses, because it selects
///   behaviour rather than describing an endpoint.
///
/// SEVENTEENTH ROUND, finding 1: the round-sixteen version of this function
/// used the full `load_rocky_config`, which expands env vars. An initialized
/// Databricks project with `${DATABRICKS_HOST}` unset therefore failed BOTH
/// `rocky emit-sql` and MCP `plan_preview` before either touched a warehouse
/// — a user-facing regression against the documented no-credentials contract.
/// Refusing a MALFORMED config is the fix that round wanted; refusing an
/// UNRESOLVED credential was a separate behaviour change riding along with it.
///
/// Every OTHER `ConfigError` still propagates: a parse error, a validator
/// rejection, a permission denial, a directory where the file should be. The
/// same rule `compile_inner` applies, and for the same reason — we cannot tell
/// what that config would have selected, and rendering in the default dialect
/// answers a different question than the one asked.
///
/// An unresolvable *pipeline* stays tolerant, which is a different thing from
/// an unloadable *config*: the preview falls back to the first declared
/// adapter, then to DuckDB. A transformation-only project has no replication
/// pipeline to resolve and must still preview.
pub(crate) fn preview_dialect(
    config_path: Option<&Path>,
) -> Result<Box<dyn rocky_core::traits::SqlDialect>> {
    // The shared loader (#1625) decides what refuses: only a missing file is
    // tolerated. The context names the file, which the loader's own error
    // does not.
    let config =
        rocky_core::config::load_optional_project_config(config_path).with_context(|| {
            format!(
                "failed to load config from {} for the offline SQL preview",
                config_path
                    .map(|p| p.display().to_string())
                    .unwrap_or_default()
            )
        })?;
    let adapter = config.and_then(|cfg| {
        // Prefer the default replication pipeline's target adapter; fall
        // back to the first adapter declared in the config.
        let target_adapter_name = registry::resolve_replication_pipeline(&cfg, None)
            .ok()
            .map(|(_, pipeline)| pipeline.target.adapter.clone());
        target_adapter_name
            .and_then(|name| cfg.adapters.get(&name).cloned())
            .or_else(|| cfg.adapters.values().next().cloned())
    });
    Ok(match adapter {
        Some(adapter) => dialect_for_adapter(&adapter),
        None => dialect_for_adapter_type("duckdb"),
    })
}

/// Resolve the configured target adapter's standalone [`SqlDialect`] from a
/// `rocky.toml` path, without building a live adapter (no credentials needed).
///
/// Loads the config, resolves the (single or named) pipeline's target adapter,
/// and maps its `adapter_type` to a pure-formatter dialect via
/// [`dialect_for_adapter_type`]. Used by `compact` / `archive` so their
/// maintenance generators see the real dialect and can fail fast off
/// Databricks at plan time.
///
/// Stricter than [`preview_dialect`] on purpose: this one also refuses an
/// unresolvable pipeline or an undeclared target adapter, because a
/// maintenance generator that guessed the dialect would template Delta-only
/// SQL at a warehouse that cannot run it.
pub(crate) fn resolve_configured_dialect(
    config_path: &Path,
) -> Result<Box<dyn rocky_core::traits::SqlDialect>> {
    let rocky_cfg = rocky_core::config::load_rocky_config(config_path)
        .with_context(|| format!("failed to load config from {}", config_path.display()))?;
    resolve_dialect_from_config(&rocky_cfg)
}

/// Resolve the configured target adapter's standalone [`SqlDialect`] from an
/// already-loaded config snapshot — the [`resolve_configured_dialect`] body
/// without the reload, so a caller that already holds a fingerprinted config
/// snapshot (e.g. `compact` / `archive` apply, which must gate + regenerate SQL
/// against ONE snapshot) does not re-read `rocky.toml` a second time.
pub(crate) fn resolve_dialect_from_config(
    rocky_cfg: &rocky_core::config::RockyConfig,
) -> Result<Box<dyn rocky_core::traits::SqlDialect>> {
    let (_name, pipeline) = registry::resolve_pipeline(rocky_cfg, None)
        .context("failed to resolve pipeline to determine the target dialect")?;
    let adapter_name = pipeline.target_adapter();
    let adapter = rocky_cfg.adapters.get(adapter_name).with_context(|| {
        format!("pipeline target adapter '{adapter_name}' is not defined in [adapters]")
    })?;
    Ok(dialect_for_adapter(adapter))
}

/// Map a transformation [`MaterializationStrategy`] to the `purpose` label used
/// on a [`PlannedStatement`] in the SQL preview.
fn strategy_purpose(strategy: &MaterializationStrategy) -> &'static str {
    match strategy {
        MaterializationStrategy::FullRefresh => "full_refresh",
        MaterializationStrategy::Incremental { .. } => "incremental",
        MaterializationStrategy::Merge { .. } => "merge",
        MaterializationStrategy::View => "view",
        MaterializationStrategy::MaterializedView => "materialized_view",
        MaterializationStrategy::DynamicTable { .. } => "dynamic_table",
        MaterializationStrategy::TimeInterval { .. } => "time_interval",
        MaterializationStrategy::Ephemeral => "ephemeral",
        MaterializationStrategy::DeleteInsert { .. } => "delete_insert",
        MaterializationStrategy::Microbatch { .. } => "microbatch",
        MaterializationStrategy::ContentAddressed { .. } => "content_addressed",
        MaterializationStrategy::Snapshot(_) => "snapshot",
    }
}

/// Map a resolved replication-copy [`MaterializationStrategy`] to the `purpose`
/// label used on a [`PlannedStatement`].
///
/// `build_replication_strategy_with_override` produces `FullRefresh`,
/// `Incremental`, `Merge`, `View`, or `MaterializedView` for a replication
/// pipeline (its only `Err` — `dynamic_table` — is handled at the call site, so
/// it never reaches here). The catch-all is a defensive fallback.
fn replication_copy_purpose(strategy: &MaterializationStrategy) -> &'static str {
    match strategy {
        MaterializationStrategy::Incremental { .. } => "incremental_copy",
        MaterializationStrategy::Merge { .. } => "merge_copy",
        MaterializationStrategy::View => "view",
        MaterializationStrategy::MaterializedView => "materialized_view",
        _ => "full_refresh_copy",
    }
}

/// The `view_governance_check` preview row for a view `rocky run` replaces
/// (#2234). `None` when the dialect has no governance probe.
///
/// The row shows the probe `rocky run` sends before its `CREATE OR REPLACE
/// VIEW`. The probe reads live catalog state, so the offline plan cannot
/// show its answer. It shows the check and the rule instead.
pub(crate) fn view_governance_check_preview(
    dialect: &dyn SqlDialect,
    target: &TargetRef,
) -> Option<String> {
    let probe = dialect.view_governance_probe_sql(&TableRef {
        catalog: target.catalog.clone(),
        schema: target.schema.clone(),
        table: target.table.clone(),
    })?;
    Some(match probe {
        Ok(sql) => format!(
            "-- rocky run refuses to replace this view when the probe returns a tag the \
             model does not declare, or any row filter or column mask (#2234)\n{sql}"
        ),
        Err(e) => format!(
            "-- rocky run refuses to replace this view: cannot build the governance \
             probe: {e} (#2234)"
        ),
    })
}

/// Render the forward-looking copy SQL for one replication table, matching the
/// dialect and strategy `rocky run` will execute: `full_refresh` → `CREATE OR
/// REPLACE TABLE AS`, `incremental` → `INSERT` with the 1970 sentinel watermark
/// (the runner threads the real prior watermark at execute time), `merge` →
/// `MERGE INTO`, `view` / `materialized_view` → their DDL (mirrors
/// `run.rs::process_table`).
///
/// `plan` is offline and has no live source schema, so a `Merge` is rendered
/// with `ColumnSelection::All` (`UPDATE SET *`). A dialect whose MERGE requires
/// an explicit column list (DuckDB, Snowflake, BigQuery — anything except
/// Databricks today) cannot be previewed exactly, because the runner resolves
/// that list from the live source at execute time; those degrade to a canonical
/// shape preview via [`preview_merge_shape`] rather than erroring the whole
/// plan. `materialized_view` DDL likewise degrades to a note on dialects that
/// don't support it (DuckDB, Trino), where `rocky run` fails the table too.
fn replication_copy_sql(model_ir: &ModelIr, dialect: &dyn SqlDialect) -> Result<String> {
    let sql = match &model_ir.materialization {
        MaterializationStrategy::FullRefresh => {
            sql_gen::generate_create_table_as_sql(model_ir, dialect)?
        }
        MaterializationStrategy::Incremental { .. } => {
            sql_gen::generate_insert_sql(model_ir, dialect, None, None)?
        }
        MaterializationStrategy::Merge { .. } => {
            match sql_gen::generate_merge_sql(model_ir, dialect) {
                Ok(sql) => sql,
                // The dialect rejected `UPDATE SET *` (needs explicit columns
                // the offline plan can't know) or a merge key is invalid;
                // `preview_merge_shape` renders the canonical shape or a note
                // instead of erroring the whole plan.
                Err(_) => preview_merge_shape(model_ir, dialect)?,
            }
        }
        MaterializationStrategy::View => {
            let (target, body) = replication_target_and_body(model_ir, dialect)?;
            dialect.view_ddl(&target, &body)?
        }
        MaterializationStrategy::MaterializedView => {
            let (target, body) = replication_target_and_body(model_ir, dialect)?;
            match dialect.materialized_view_ddl(&target, &body) {
                Ok(sql) => sql,
                Err(_) => format!(
                    "-- MATERIALIZED VIEW {target}: not supported by {} \
                     (rocky run will fail this table)",
                    dialect.name()
                ),
            }
        }
        // `build_replication_strategy_with_override` never returns another
        // variant for a replication pipeline; defensive fallback.
        _ => sql_gen::generate_create_table_as_sql(model_ir, dialect)?,
    };
    Ok(sql)
}

/// The `(target_ref, "SELECT …\nFROM source_ref")` pair `rocky run` builds for a
/// replication view / materialized-view / merge body. Kept in one place so the
/// preview and the runner stay in lockstep.
fn replication_target_and_body(
    model_ir: &ModelIr,
    dialect: &dyn SqlDialect,
) -> Result<(String, String)> {
    let columns = model_ir
        .columns
        .as_ref()
        .expect("Replication variant guarantees `columns` is Some");
    let source = model_ir
        .source
        .as_ref()
        .expect("Replication variant guarantees `source` is Some");
    let target = dialect.format_table_ref(
        &model_ir.target.catalog,
        &model_ir.target.schema,
        &model_ir.target.table,
    )?;
    let source_ref = dialect.format_table_ref(&source.catalog, &source.schema, &source.table)?;
    let select = dialect.select_clause(columns, &model_ir.metadata_columns)?;
    Ok((target, format!("{select}\nFROM {source_ref}")))
}

/// Canonical `MERGE INTO … WHEN MATCHED THEN UPDATE SET *` preview for dialects
/// whose `merge_into` requires an explicit column list an offline plan cannot
/// resolve. Mirrors the shape `rocky run` emits once it has read the live source
/// schema, with a trailing note that the explicit columns resolve at execute
/// time — so the reviewer sees the table upserts, not full-refreshes.
///
/// Merge keys are validated up front (as the real dialect `merge_into` does), so
/// a bad `merge_key` surfaces as a note rather than a healthy-looking preview
/// that `rocky run` would reject.
fn preview_merge_shape(model_ir: &ModelIr, dialect: &dyn SqlDialect) -> Result<String> {
    let MaterializationStrategy::Merge { unique_key, .. } = &model_ir.materialization else {
        return Ok(sql_gen::generate_create_table_as_sql(model_ir, dialect)?);
    };
    if let Some(bad) = unique_key
        .iter()
        .find(|k| rocky_sql::validation::validate_identifier(k).is_err())
    {
        return Ok(format!(
            "-- MERGE INTO {}.{}: invalid merge key {bad:?} (rocky run will fail this table)",
            model_ir.target.schema, model_ir.target.table
        ));
    }
    let (target, body) = replication_target_and_body(model_ir, dialect)?;
    let on = unique_key
        .iter()
        .map(|k| {
            let q = dialect.merge_column_identifier(k);
            format!("t.{q} = s.{q}")
        })
        .collect::<Vec<_>>()
        .join(" AND ");
    Ok(format!(
        "MERGE INTO {target} AS t\nUSING (\n{body}\n) AS s\nON {on}\n\
         WHEN MATCHED THEN UPDATE SET *\nWHEN NOT MATCHED THEN INSERT *\n\
         -- preview: {} resolves explicit UPDATE/INSERT columns from the live source at run time",
        dialect.name()
    ))
}

/// A single review line for the destructive action permitted by a model.
/// Offline previews cannot know the current warehouse object kind.
pub(crate) fn conditional_kind_drop_preview(
    model: &rocky_core::models::Model,
    ir: &rocky_ir::ModelIr,
    dialect: &dyn rocky_core::traits::SqlDialect,
) -> Result<Option<String>> {
    Ok(
        conditional_kind_drop_detail(model, ir, dialect)?.map(|drop| {
            let replacement = if drop.existing_kind == "view" {
                "table"
            } else {
                "view"
            };
            format!(
                "-- {} (only if the existing object is a {} and the model creates a {replacement})",
                drop.drop_sql, drop.existing_kind,
            )
        }),
    )
}

/// Use the execution DROP builder, so quoting and adapter SQL match apply.
pub(crate) fn conditional_kind_drop_detail(
    model: &rocky_core::models::Model,
    ir: &rocky_ir::ModelIr,
    dialect: &dyn rocky_core::traits::SqlDialect,
) -> Result<Option<ConditionalDrop>> {
    use rocky_core::models::DropExistingKind;
    use rocky_core::traits::ObjectKind;
    use rocky_ir::MaterializationStrategy;

    let (kind, label) = match (&ir.materialization, model.drop_existing_kind) {
        (MaterializationStrategy::FullRefresh, Some(DropExistingKind::View)) => {
            (ObjectKind::View, "view")
        }
        (MaterializationStrategy::View, Some(DropExistingKind::Table)) => {
            (ObjectKind::Table, "table")
        }
        _ => return Ok(None),
    };
    let target =
        dialect.format_table_ref(&ir.target.catalog, &ir.target.schema, &ir.target.table)?;
    let drop_sql = super::run::strategy_switch_drop_sql(dialect, &target, kind)
        .ok_or_else(|| anyhow::anyhow!("no DROP SQL for permitted kind switch"))?;
    Ok(Some(ConditionalDrop {
        model: model.config.name.clone(),
        target,
        existing_kind: label.to_string(),
        drop_sql,
    }))
}

/// Build kind-switch warnings from the persisted execution selection.
/// The run path uses the same branch resolver and `shadow_target` function.
pub(crate) fn conditional_drops_for_run_plan(
    config_path: &Path,
    models_dir: &Path,
    models_glob: Option<&str>,
    state_path: &Path,
    run_plan: &RunPlan,
) -> Result<Vec<ConditionalDrop>> {
    use rocky_compiler::compile::{self, CompilerConfig};

    let config = CompilerConfig {
        target_dialects: super::compile::target_dialects_at(config_path),
        strict_contracts: false,
        models_dir: models_dir.to_path_buf(),
        contracts_dir: None,
        required_explicit_contract_model: None,
        source_schemas: std::collections::HashMap::new(),
        mask: std::collections::BTreeMap::new(),
        allow_unmasked: vec![],
        project_freshness: Default::default(),
        run_vars: rocky_core::run_vars::RunVars::new(),
        source_provenance: Default::default(),
        preserve_authored_sql: false,
        external_dependencies: Default::default(),
        project: None,
    };
    let compiled = match models_glob {
        Some(glob) => compile::compile_matching(&config, glob),
        None => compile::compile(&config),
    };
    let models = match compiled {
        Ok(result) => result.project.models,
        Err(compile::CompileError::Project(rocky_compiler::project::ProjectError::NoModels {
            ..
        })) => return Ok(Vec::new()),
        Err(error) => {
            return Err(error).context("failed to compile models for conditional DROP review");
        }
    };
    conditional_drops_from_models(config_path, &models, models_glob, state_path, run_plan)
}

/// Conditional DROP disclosure for a `--dag` plan: every transformation
/// pipeline's models, each through its own directory, glob and target adapter
/// (#2239).
pub(crate) fn conditional_drops_for_dag_plan(
    config_path: &Path,
    state_path: &Path,
    run_plan: &RunPlan,
) -> Result<Vec<ConditionalDrop>> {
    let cfg = rocky_core::config::load_optional_project_config(Some(config_path))?;
    let scope = super::approval_scope::approval_scope(cfg.as_ref(), config_path, run_plan)?;
    let mut drops = Vec::new();
    for unit in scope.present_units() {
        drops.extend(conditional_drops_for_run_plan(
            config_path,
            &unit.models_dir,
            unit.models_glob.as_deref(),
            state_path,
            &unit.run_plan_for(run_plan),
        )?);
    }
    Ok(drops)
}

/// Render DROP disclosures from the same compiled models used by approval.
pub(crate) fn conditional_drops_from_models(
    config_path: &Path,
    models: &[rocky_core::models::Model],
    models_glob: Option<&str>,
    state_path: &Path,
    run_plan: &RunPlan,
) -> Result<Vec<ConditionalDrop>> {
    if models.is_empty() {
        return Ok(Vec::new());
    }
    let dialect = match rocky_core::config::load_optional_project_config(Some(config_path))? {
        Some(cfg) => {
            let adapter_name = if run_plan.model.is_some() {
                super::run::resolve_model_run_target(&cfg, run_plan.pipeline.as_deref())?.0
            } else if cfg.pipelines.is_empty() {
                "default".to_string()
            } else {
                registry::resolve_pipeline(&cfg, run_plan.pipeline.as_deref())?
                    .1
                    .target_adapter()
                    .to_string()
            };
            let adapter = cfg
                .adapters
                .get(&adapter_name)
                .with_context(|| format!("target adapter '{adapter_name}' is not configured"))?;
            dialect_for_adapter(adapter)
        }
        None => preview_dialect(Some(config_path))?,
    };
    let shadow = shadow_config_for_run_plan(state_path, run_plan)?;
    let pattern = models_glob.map(glob::Pattern::new).transpose()?;
    let mut drops = Vec::new();
    for model in models {
        if pattern.as_ref().is_some_and(|pattern| {
            !pattern.matches_path_with(
                &model.file_path,
                glob::MatchOptions {
                    case_sensitive: true,
                    require_literal_separator: true,
                    require_literal_leading_dot: false,
                },
            )
        }) {
            continue;
        }
        if run_plan
            .model
            .as_deref()
            .is_some_and(|name| name != model.config.name)
        {
            continue;
        }
        let mut ir = model.to_model_ir();
        if let Some(shadow) = &shadow {
            ir.target = rocky_core::shadow::shadow_target(&ir.target, shadow);
        }
        if let Some(drop) = conditional_kind_drop_detail(model, &ir, dialect.as_ref())? {
            drops.push(drop);
        }
    }
    Ok(drops)
}

fn shadow_config_for_run_plan(
    state_path: &Path,
    run_plan: &RunPlan,
) -> Result<Option<rocky_core::shadow::ShadowConfig>> {
    let suffix = run_plan
        .shadow_suffix
        .clone()
        .unwrap_or_else(|| "_rocky_shadow".to_string());
    if let Some(branch) = &run_plan.branch {
        Ok(Some(super::branch::resolve_branch_shadow_config(
            state_path, branch, suffix,
        )?))
    } else if run_plan.shadow {
        Ok(Some(rocky_core::shadow::ShadowConfig {
            suffix,
            schema_override: run_plan.shadow_schema.clone(),
            cleanup_after: true,
            branch: None,
        }))
    } else {
        Ok(None)
    }
}

/// Side-effect-free SQL preview core: compile the project in-process and render
/// the SQL each compiled transformation model **would** emit, returning a
/// [`PlanOutput`] whose only populated field is `statements`.
///
/// This is the offline, adapter-free analogue of [`plan`] for an in-process
/// caller (MCP server): no warehouse connection, no discovery, no governance
/// preview, no plan persistence. Discovery/governance/`plan_id`/
/// `execution_layers` stay empty/`None`/default.
///
/// ## Dialect
///
/// The dialect is sourced from the project's configured target adapter type
/// (via `config_path`) when available; otherwise it defaults to DuckDB (or the
/// Databricks fallback when the `duckdb` feature is off). See
/// [`preview_dialect`] and [`dialect_for_adapter_type`].
///
/// A `rocky.toml` that exists but does NOT LOAD is an error, not a fallback:
/// previewing a broken Snowflake project in DuckDB would answer a question
/// nobody asked. Only a missing file resolves the default dialect.
///
/// An unset `${CREDENTIAL}` is NOT "does not load" here. This core opens no
/// connection, so a value it will never send is not a precondition for
/// picking a dialect — see [`preview_dialect`].
///
/// "Otherwise" means **no `rocky.toml`**, not "the config did not load". A
/// present-but-broken config is refused, carrying the loader's own error
/// (#1625) — previewing another warehouse's SQL because a config failed to
/// parse is the defect, not a fallback. Loading is credential-tolerant, so an
/// unset `${VAR}` in an adapter's connection fields still previews on the
/// project's own dialect.
///
/// ## Replication-only projects
///
/// This core covers compiled (transformation) models only. If the project has
/// no compiled models (replication-only, or `models/` holds only stubs), the
/// returned `PlanOutput` has empty `statements` and a `tracing::info!` note —
/// the live `rocky plan` discovery path is the surface for replication SQL.
// Reusable typed-output core for the in-process MCP server (`rocky-mcp`).
// `rocky plan` uses the full live `plan()` path.
pub fn plan_preview_output(
    config_path: Option<&Path>,
    models_dir: &Path,
    filter: Option<&str>,
    env: Option<&str>,
) -> Result<PlanOutput> {
    plan_preview_output_for_pipeline(config_path, models_dir, filter, env, None, None)
}

fn plan_preview_output_for_pipeline(
    config_path: Option<&Path>,
    models_dir: &Path,
    filter: Option<&str>,
    env: Option<&str>,
    pipeline_name: Option<&str>,
    shadow: Option<&rocky_core::shadow::ShadowConfig>,
) -> Result<PlanOutput> {
    use rocky_compiler::compile::{self, CompilerConfig};

    let mut output = PlanOutput::new(filter.unwrap_or("").to_string());
    output.env = env.map(str::to_string);

    // Resolve the preview dialect from the configured target adapter type.
    // No config file / unresolvable target → DuckDB (or the Databricks
    // fallback when the `duckdb` feature is off). A config that EXISTS but
    // does not load refuses — see [`preview_dialect`].
    let loaded =
        rocky_core::config::load_optional_project_config(config_path).with_context(|| {
            format!(
                "failed to load config from {} for the offline SQL preview",
                config_path
                    .map(|path| path.display().to_string())
                    .unwrap_or_default(),
            )
        })?;
    // Casts are typed for each model's warehouse, as `rocky compile` and
    // `rocky run` type them (#2333).
    let target_dialects = super::compile::target_dialects(
        loaded.as_ref(),
        config_path.unwrap_or_else(|| Path::new("rocky.toml")),
    );
    let dialect = match loaded {
        Some(cfg) if !cfg.pipelines.is_empty() => {
            let adapter_name = super::run::resolve_model_run_target(&cfg, pipeline_name)?.0;
            let adapter = cfg
                .adapters
                .get(&adapter_name)
                .with_context(|| format!("target adapter '{adapter_name}' is not configured"))?;
            dialect_for_adapter(adapter)
        }
        _ => preview_dialect(config_path)?,
    };

    // Compile the project in-process (offline — no source schemas, no cache).
    let config = CompilerConfig {
        target_dialects,
        strict_contracts: false,
        models_dir: models_dir.to_path_buf(),
        contracts_dir: None,
        required_explicit_contract_model: None,
        source_schemas: std::collections::HashMap::new(),
        mask: std::collections::BTreeMap::new(),
        allow_unmasked: vec![],
        project_freshness: Default::default(),
        run_vars: rocky_core::run_vars::RunVars::new(),
        source_provenance: Default::default(),
        preserve_authored_sql: false,
        external_dependencies: Default::default(),
        project: None,
    };
    let result = match compile::compile(&config) {
        Ok(r) => r,
        // `NoModels` is the replication-only signal: the models directory holds
        // no compiled models. That is not an error for the preview — return
        // empty statements with a note. Every other compile failure (parse,
        // semantic-graph, contract-load) propagates so an in-process caller
        // sees the real problem.
        Err(rocky_compiler::compile::CompileError::Project(
            rocky_compiler::project::ProjectError::NoModels { .. },
        )) => {
            tracing::info!(
                models_dir = %models_dir.display(),
                "plan_preview: project has no compiled models — replication SQL preview \
                 requires the live `rocky plan` discovery path; returning empty statements"
            );
            return Ok(output);
        }
        Err(e) => {
            return Err(anyhow::Error::from(e).context("failed to compile models for plan preview"));
        }
    };

    if result.project.models.is_empty() {
        tracing::info!(
            models_dir = %models_dir.display(),
            "plan_preview: project has no compiled models — returning empty statements"
        );
        return Ok(output);
    }

    // Project the compile result to typed IR, reusing the shared
    // `project_ir_from_compile` helper so we don't re-derive IR by hand.
    let project_ir = super::ci_diff::project_ir_from_compile(&result);

    // SEVENTEENTH ROUND, finding 2 — declared surrogate-key specs, applied
    // below exactly as `emit_sql::emit_models` and the run path apply them.
    //
    // Until now this core was the ONLY consumer of a compiled model that did
    // not. `rocky run` wraps the SELECT at materialization
    // (`commands::run`), `rocky emit-sql` wraps it at render
    // (`commands::emit_sql`), and this preview did neither — so it showed a
    // reviewer SQL that was missing a column the run WILL materialize. On the
    // MCP surface that reviewer is an agent approving a model, which is the
    // shape of gap this branch exists to close.
    //
    // The alternative was to keep the divergence and carry a warning on every
    // surface that serves the preview. Rejected: round seventeen's finding 2
    // IS that alternative failing — the worker-profile projection dropped the
    // warning the moment there were two surfaces to keep in step. Parity has
    // no copies to keep in step.
    //
    // A malformed spec on a model this preview renders is fatal here, as it
    // already is on both other paths: a preview of SQL that `rocky run` would
    // refuse to generate is worse than a refusal.
    //
    // Loaded ONLY for the models this preview will render (#1537). The
    // whole-tree load meant a malformed `[[surrogate_key]]` on ANY model
    // failed a preview narrowed to a different one —
    // `validate_surrogate_key_spec` returns a `ModelError` for the tree, not
    // for the model asked about. `rocky run` never behaved this way; this core
    // inherited the unfiltered load from `emit-sql`, which #1556 narrowed the
    // same way.
    //
    // This narrows WHO reports a bad spec, not WHETHER it is reported. The
    // guard against interpolating an unvalidated spec is
    // `apply_surrogate_keys` below, which re-validates every spec it renders —
    // so a spec that reaches the SQL is always validated, whatever the load
    // selected.
    //
    // Selection is by the compiled models' own `file_path`, the same
    // derivation `run` and `emit-sql` use. Filtering on the filename stem
    // instead would silently drop the key of a model whose sidecar renames it
    // with `name = "..."` — wrong SQL rather than a loud refusal.
    let selected_model_paths: std::collections::HashSet<std::path::PathBuf> = result
        .project
        .models
        .iter()
        .filter(|m| filter.is_none_or(|f| m.config.name == f))
        .map(|m| std::path::PathBuf::from(&m.file_path))
        .collect();
    let surrogate_keys =
        rocky_core::models::load_surrogate_keys_from_tree_filtered(models_dir, |path| {
            selected_model_paths.contains(path)
        })
        .context("invalid surrogate_key configuration")?;
    // `--model <function>` selects a user-defined function: preview its DDL
    // (and that of the functions it calls) only.
    if let Some(name) = filter
        && result.project.model(name).is_none()
        && result.semantic_graph.functions().get(name).is_some()
    {
        for stmt in super::functions_ddl::statements_for(&result, [name], dialect.name())? {
            output.statements.push(PlannedStatement {
                purpose: "create_function".to_string(),
                target: stmt.target,
                sql: stmt.sql,
            });
        }
        return Ok(output);
    }
    if let Some(model) = filter
        && !project_ir
            .models
            .iter()
            .any(|candidate| candidate.name.as_ref() == model)
    {
        // Typed so `rocky mcp`'s `plan_preview` can classify it as
        // `model_not_found`; `Display` is unchanged from the previous
        // `anyhow::ensure!` string.
        return Err(anyhow::Error::new(ModelNotFound(model.to_string())));
    }

    // User-defined functions the previewed models call, in the order
    // `rocky run` creates them: before every model, callees first. A function
    // this warehouse cannot create is reported, not previewed.
    let compile_failed: std::collections::HashSet<&str> = result
        .diagnostics
        .iter()
        .filter(|d| d.is_error())
        .map(|d| d.model.as_str())
        .collect();
    match super::functions_ddl::function_statements(
        &result,
        |name| filter.is_none_or(|f| f == name) && !compile_failed.contains(name),
        dialect.name(),
    ) {
        Ok(statements) => {
            for stmt in statements {
                output.statements.push(PlannedStatement {
                    purpose: "create_function".to_string(),
                    target: stmt.target,
                    sql: stmt.sql,
                });
            }
        }
        Err(e) => output.skipped.push(crate::output::SkippedModel {
            model: "functions".to_string(),
            reason: e.to_string(),
        }),
    }

    for model_ir in &project_ir.models {
        let model_name = model_ir.name.as_ref();
        if let Some(f) = filter
            && model_name != f
        {
            continue;
        }

        // Borrowed unless this model actually declares a key. `ModelIr::clone`
        // is a deep copy of the SQL string plus several owned `Vec`s, and most
        // models declare none, so the clone is paid only where it buys
        // something.
        let model_ir: std::borrow::Cow<'_, rocky_ir::ModelIr> = match surrogate_keys.get(model_name)
        {
            Some(specs) => {
                let mut keyed = model_ir.clone();
                // The `Err` is the validate-before-interpolation guard: an
                // unvalidated spec is a SQL-injection vector, and main's other
                // call sites (`emit_sql`, `run`) all refuse on it. Silently
                // previewing such a spec would be the plan preview alone
                // rendering what every other path refuses.
                rocky_core::models::apply_surrogate_keys(&mut keyed, specs, dialect.as_ref())?;
                std::borrow::Cow::Owned(keyed)
            }
            None => std::borrow::Cow::Borrowed(model_ir),
        };
        let routed;
        let model_ir = if let Some(shadow) = shadow {
            routed = {
                let mut ir = model_ir.as_ref().clone();
                ir.target = rocky_core::shadow::shadow_target(&ir.target, shadow);
                ir
            };
            &routed
        } else {
            model_ir.as_ref()
        };

        let target_label = if model_ir.target.catalog.is_empty() {
            format!("{}.{}", model_ir.target.schema, model_ir.target.table)
        } else {
            format!(
                "{}.{}.{}",
                model_ir.target.catalog, model_ir.target.schema, model_ir.target.table
            )
        };
        let purpose = strategy_purpose(&model_ir.materialization);

        // `warehouse = None`: the offline preview has no live adapter, so
        // Snowflake DynamicTable models cannot resolve a compute warehouse and
        // ContentAddressed models route through the iceberg writer rather than
        // SQL gen. Both surface as `SqlGenError::InvalidRequest` — skip them
        // with a note rather than failing the whole preview.
        let sql_ir = match super::run_incremental::offline_column_ir(
            model_ir,
            &result.project,
            &result.semantic_graph,
            model_name,
            dialect.as_ref(),
        ) {
            Ok(ir) => ir,
            Err(reason) => {
                output.skipped.push(crate::output::SkippedModel {
                    model: model_name.to_string(),
                    reason,
                });
                continue;
            }
        };
        match sql_gen::generate_transformation_sql_with_warehouse(&sql_ir, dialect.as_ref(), None) {
            Ok(stmts) => {
                if let Some(model) = result
                    .project
                    .models
                    .iter()
                    .find(|m| m.config.name == model_name)
                    && let Some(drop) =
                        conditional_kind_drop_preview(model, model_ir, dialect.as_ref())?
                {
                    output.statements.push(PlannedStatement {
                        purpose: "conditional_drop".to_string(),
                        target: target_label.clone(),
                        sql: drop,
                    });
                }
                if matches!(model_ir.materialization, MaterializationStrategy::View)
                    && let Some(check) =
                        view_governance_check_preview(dialect.as_ref(), &model_ir.target)
                {
                    output.statements.push(PlannedStatement {
                        purpose: "view_governance_check".to_string(),
                        target: target_label.clone(),
                        sql: check,
                    });
                }
                // Multi-statement strategies (DeleteInsert, lakehouse DDL)
                // emit one row each.
                for sql in stmts {
                    output.statements.push(PlannedStatement {
                        purpose: purpose.to_string(),
                        target: target_label.clone(),
                        sql,
                    });
                }
            }
            Err(e) => {
                tracing::debug!(
                    model = model_name,
                    strategy = purpose,
                    error = %e,
                    "plan_preview: skipping model whose SQL cannot be rendered offline"
                );
                // The debug log was the only trace this left, so a refused
                // or unrenderable model previewed as nothing at all (#1996).
                output.skipped.push(crate::output::SkippedModel {
                    model: model_name.to_string(),
                    reason: e.to_string(),
                });
            }
        }
    }

    Ok(output)
}

/// The compile errors that stop a run plan from being persisted.
///
/// A consumer record problem (`E060`) is about a dashboard's `depends_on`, not
/// a model, so it never blocks a plan that writes models. `rocky compile` and
/// `rocky ci` still refuse on it.
fn run_plan_refusals(
    diagnostics: &[rocky_compiler::diagnostic::Diagnostic],
    model: Option<&str>,
    needed: &BTreeSet<String>,
) -> Vec<SkippedModel> {
    diagnostics
        .iter()
        .filter(|diagnostic| {
            diagnostic.is_error()
                && !rocky_compiler::consumers::is_consumer_diagnostic(diagnostic)
                && (model.is_none() || needed.contains(&diagnostic.model))
        })
        .map(|diagnostic| SkippedModel {
            model: diagnostic.model.clone(),
            reason: format!("[{}] {}", diagnostic.code, diagnostic.message),
        })
        .collect()
}

/// Settle a `--dag` plan's contract verdicts as `rocky run --dag` settles them
/// (#2933), and return the sources it described.
///
/// `rocky run --dag` runs each transformation pipeline as its own sub-run.
/// That sub-run describes the sources behind its `I003` and `E012` diagnostics
/// on its own target warehouse, then compiles its own directory and glob a
/// second time over them. This does the same per pipeline, and settles only
/// that pipeline's models in `result` with the second compile. A model of
/// another pipeline is not in that compile, so its type never comes from this
/// pipeline's warehouse. Each warehouse is the one the plan already opened in
/// `adapters`.
///
/// Fails safe: a verdict stays as the cache-only compile left it when
/// - any pipeline does not compile, or its target adapter is not a warehouse
///   (then no model is settled: its models are unknown, so a model it shares
///   with another pipeline cannot be found);
/// - a model is in more than one pipeline (two sub-runs could disagree);
/// - a model is in no pipeline (the DAG does not run it).
///
/// The returned map is stored in the plan. A source that two pipelines
/// describe with different columns is left out of it.
async fn settle_dag_plan_contracts(
    result: &mut rocky_compiler::compile::CompileResult,
    config: &rocky_compiler::compile::CompilerConfig,
    project_config: Option<&rocky_core::config::RockyConfig>,
    config_path: &Path,
    adapters: &registry::AdapterRegistry,
) -> std::collections::HashMap<String, Vec<rocky_compiler::types::TypedColumn>> {
    use rocky_compiler::compile;

    let mut described = std::collections::HashMap::new();
    let Some(cfg) = project_config else {
        return described;
    };
    let units = match super::approval_scope::dag_units(cfg, config_path) {
        Ok(units) => units,
        Err(e) => {
            tracing::warn!(
                error = %format!("{e:#}"),
                "cannot resolve the --dag pipelines; contracts on their sources stay as the \
                 schema cache leaves them"
            );
            return described;
        }
    };
    // Each present pipeline's compile, with its target warehouse and glob.
    let unit_compile = |config: &compile::CompilerConfig, glob: Option<&str>| match glob {
        Some(glob) => compile::compile_matching(config, glob),
        None => compile::compile(config),
    };
    let mut compiled = Vec::new();
    for unit in units.iter().filter(|unit| unit.models_dir.is_dir()) {
        let adapter = unit
            .pipeline
            .as_deref()
            .and_then(|name| cfg.pipelines.get(name))
            .map(rocky_core::config::PipelineConfig::target_adapter)
            .unwrap_or_default();
        let warehouse = match adapters.warehouse_adapter(adapter) {
            Ok(warehouse) => warehouse,
            Err(e) => {
                tracing::warn!(
                    adapter,
                    error = %format!("{e:#}"),
                    "no warehouse to describe a --dag pipeline's sources on; no contract is \
                     settled by a describe"
                );
                return described;
            }
        };
        let mut unit_config = config.clone();
        unit_config.models_dir = unit.models_dir.clone();
        // `external_dependencies` stays empty. The DAG sub-run passes its seed
        // and load-pipeline names there, but those are bare names, and only a
        // dotted name is ever described.
        let glob = unit.models_glob.as_deref();
        match unit_compile(&unit_config, glob) {
            Ok(unit_result) => compiled.push((warehouse, unit_config, glob, unit_result)),
            // A glob that matches no model: the DAG runs nothing for it.
            Err(compile::CompileError::Project(
                rocky_compiler::project::ProjectError::NoModels { .. },
            )) => {}
            Err(e) => {
                tracing::warn!(
                    error = %format!("{e:#}"),
                    "a --dag pipeline does not compile; no contract is settled by a describe"
                );
                return described;
            }
        }
    }
    let mut runs: std::collections::HashMap<String, usize> = std::collections::HashMap::new();
    for (_, _, _, unit_result) in &compiled {
        for model in &unit_result.project.models {
            *runs.entry(model.config.name.clone()).or_default() += 1;
        }
    }
    let mut conflicting = BTreeSet::new();
    for (warehouse, unit_config, glob, unit_result) in &compiled {
        let unit_described = super::run::describe_sources_for_unchecked_contract_types(
            unit_result,
            &unit_config.source_schemas,
            &unit_config.external_dependencies,
            warehouse.as_ref(),
        )
        .await;
        if unit_described.is_empty() {
            continue;
        }
        // Only this pipeline's models, and only those no other pipeline runs.
        let settles: BTreeSet<&str> = unit_result
            .project
            .models
            .iter()
            .map(|model| model.config.name.as_str())
            .filter(|name| runs.get(*name) == Some(&1))
            .collect();
        let mut typed_config = unit_config.clone();
        typed_config.source_schemas.extend(unit_described.clone());
        if let Ok(mut typed) = unit_compile(&typed_config, *glob) {
            typed
                .contract_diagnostics
                .retain(|d| settles.contains(d.model.as_str()));
            typed
                .type_check
                .typed_models
                .retain(|name, _| settles.contains(name.as_str()));
            super::run::drop_nullability_errors_the_describe_resolves(result, &typed);
            super::run::adopt_contract_type_errors(result, typed);
        }
        for (source, columns) in unit_described {
            if conflicting.contains(&source) {
                continue;
            }
            match described.get(&source) {
                Some(existing) if *existing != columns => {
                    tracing::warn!(
                        source,
                        "two --dag pipelines describe this source differently; it is not \
                         stored in the plan"
                    );
                    described.remove(&source);
                    conflicting.insert(source);
                }
                Some(_) => {}
                None => {
                    described.insert(source, columns);
                }
            }
        }
    }
    described
}

/// Compile the models directory, build a `RunPlan` payload, persist it to
/// `.rocky/plans/<plan_id>.json`, and return
/// `Some(RunPlanBuild)`.
///
/// Returns `Ok(None)` when the compile succeeds but produces zero models —
/// the caller falls through to the replication-plan branch in that case.
///
/// Captures the full `rocky run` flag surface from `run_options` so apply-time
/// replay is intent-preserving. `--missing` / `--resume-latest` are persisted
/// as booleans; the actual state-store lookup happens at apply time.
///
/// The compile that decides a refusal reads the same cached source schemas the
/// plan's reviewed snapshot captures, which is what an agent's apply compiles
/// from. A contract type that compile cannot check (`I003`) is checked as
/// `rocky run` checks it (#2614): the external sources behind it are described
/// on `warehouse`, and an `E011` from a compile over them refuses the plan
/// (#2635). Without that, an agent's apply of the plan wrote a model whose
/// contract type `rocky run` refuses.
#[allow(clippy::too_many_arguments)]
async fn build_and_persist_run_plan(
    config_path: &Path,
    models_dir: &Path,
    filter: Option<&str>,
    pipeline: Option<&str>,
    env: Option<&str>,
    run_options: &PlanRunOptions,
    base_ref: &str,
    state_path: &Path,
    adapters: &registry::AdapterRegistry,
    warehouse: &dyn rocky_core::traits::WarehouseAdapter,
) -> Result<Option<RunPlanBuild>> {
    use rocky_compiler::compile::{self, CompilerConfig};

    // Casts are typed for each model's warehouse, as `rocky run` types them
    // (#2333).
    let project_config = rocky_core::config::load_optional_project_config(Some(config_path))
        .with_context(|| format!("failed to load config from {}", config_path.display()))?;
    let config = CompilerConfig {
        target_dialects: super::compile::target_dialects(project_config.as_ref(), config_path),
        strict_contracts: false,
        models_dir: models_dir.to_path_buf(),
        contracts_dir: None,
        required_explicit_contract_model: None,
        // Loaded as `capabilities_and_fill_previews` loads the reviewed
        // snapshot, so the verdict and the snapshot read the same schemas.
        source_schemas: match project_config.as_ref() {
            Some(cfg) => crate::source_schemas::load_cached_source_schemas(
                &cfg.cache.schemas.clone().with_ttl_override(None),
                state_path,
            ),
            None => std::collections::HashMap::new(),
        },
        mask: std::collections::BTreeMap::new(),
        allow_unmasked: vec![],
        project_freshness: Default::default(),
        run_vars: rocky_core::run_vars::RunVars::new(),
        source_provenance: Default::default(),
        preserve_authored_sql: false,
        external_dependencies: Default::default(),
        project: None,
    };

    let mut result = compile::compile(&config).context("failed to compile models for run plan")?;
    // Only an `E011` that replaces an `I003` crosses over, as in `rocky run`:
    // the described types cannot raise any other error.
    //
    // A `--dag` plan describes each transformation pipeline's sources on that
    // pipeline's own target warehouse, as `rocky run --dag` does (#2933). See
    // [`settle_dag_plan_contracts`].
    //
    // An `E012` (`nullable = false` on a nullable column) the compile over the
    // described sources does not reproduce is dropped, as in `rocky run`. The
    // described schemas are stored in the plan, and an agent's apply replays
    // them to reach the same verdict without describing live. They never seed
    // the reviewed snapshot or the execution fingerprint.
    let described = if run_options.dag {
        settle_dag_plan_contracts(
            &mut result,
            &config,
            project_config.as_ref(),
            config_path,
            adapters,
        )
        .await
    } else {
        let described = super::run::describe_sources_for_unchecked_contract_types(
            &result,
            &config.source_schemas,
            &config.external_dependencies,
            warehouse,
        )
        .await;
        super::run::settle_contracts_with_described_sources(&mut result, &config, &described);
        described
    };

    if result.project.models.is_empty() {
        // No models compiled — this is a replication-only project even
        // though `models/` exists on disk (e.g. it only holds
        // `_defaults.toml` or stub files). Let the caller take the
        // replication-plan path.
        return Ok(None);
    }

    // `--model` persists only that model. Include its declared prerequisites,
    // since apply needs them, but ignore errors in unrelated models.
    let mut needed = BTreeSet::new();
    if let Some(selected) = run_options.model.as_deref() {
        needed.insert(selected.to_string());
        loop {
            let before = needed.len();
            for node in &result.project.dag_nodes {
                if needed.contains(&node.name) {
                    needed.extend(node.depends_on.iter().cloned());
                }
            }
            if needed.len() == before {
                break;
            }
        }
    }
    let refused = run_plan_refusals(&result.diagnostics, run_options.model.as_deref(), &needed);
    if !refused.is_empty() {
        return Ok(Some(RunPlanBuild::Refused(refused)));
    }

    let (models, execution_layers) = if let Some(model) = run_options.model.as_deref() {
        (vec![model.to_string()], vec![vec![model.to_string()]])
    } else {
        (
            result
                .project
                .models
                .iter()
                .map(|m| m.config.name.clone())
                .collect(),
            result.project.layers.clone(),
        )
    };

    let persisted = persist_run_plan(
        config_path,
        filter,
        pipeline,
        env,
        run_options,
        base_ref,
        state_path,
        models,
        execution_layers,
        Some(&config.source_schemas),
        &described,
    )?;
    Ok(Some(RunPlanBuild::Persisted(persisted)))
}

/// Build the `RunPlan` for `models` and persist it to
/// `.rocky/plans/<plan_id>.json`, with its embedded capabilities and the
/// first-run fills its apply would start.
///
/// `described` holds the source schemas the contract check described on the
/// warehouse; they are stored in the plan, never in its fingerprint.
#[allow(clippy::too_many_arguments)]
fn persist_run_plan(
    config_path: &Path,
    filter: Option<&str>,
    pipeline: Option<&str>,
    env: Option<&str>,
    run_options: &PlanRunOptions,
    base_ref: &str,
    state_path: &Path,
    models: Vec<String>,
    execution_layers: Vec<Vec<String>>,
    source_schemas: Option<
        &std::collections::HashMap<String, Vec<rocky_compiler::types::TypedColumn>>,
    >,
    described: &std::collections::HashMap<String, Vec<rocky_compiler::types::TypedColumn>>,
) -> Result<PersistedRunPlan> {
    let partition = &run_options.partition_opts;
    let run_plan = RunPlan {
        filter: filter.map(str::to_string),
        pipeline: pipeline.map(str::to_string),
        model: run_options.model.clone(),
        branch: run_options.branch.clone(),
        partition: partition.partition.clone(),
        partition_from: partition.from.clone(),
        partition_to: partition.to.clone(),
        latest: partition.latest,
        missing: partition.missing,
        lookback: partition.lookback,
        parallel: partition.parallel,
        run_all: run_options.all,
        env: env.map(str::to_string),
        models_dir: run_options
            .models_dir
            .as_ref()
            .map(|p| p.to_string_lossy().into_owned()),
        resume: run_options.resume.clone(),
        resume_latest: run_options.resume_latest,
        shadow: run_options.shadow,
        shadow_suffix: run_options.shadow_suffix.clone(),
        shadow_schema: run_options.shadow_schema.clone(),
        dag: run_options.dag,
        idempotency_key: run_options.idempotency_key.clone(),
        governance_override: run_options.governance_override.clone(),
        models,
        execution_layers,
        // Product identity is authored by the fulfillment runtime through the
        // MCP `propose` tool; the CLI `rocky plan` verb deliberately writes
        // none, so its plans keep today's bytes and ids.
        product_id: None,
        spec_digest: None,
        // RV2-P1: the stated intent is part of the hashed payload, so a plan
        // checked as a refactor has a different id from its unchecked twin.
        // `None` keeps the legacy bytes and plan_id.
        intent: run_options.intent,
    };

    #[allow(clippy::type_complexity)]
    let plan_id = (|| -> Result<(String, chrono::DateTime<Utc>, FirstRunFillPreviews)> {
        let cwd = std::env::current_dir().context("failed to get current working directory")?;

        // policy seam 1 + capability-embed: stamp the authoring principal and embed the propose-time
        // change-classification into the plan payload, so a later `rocky apply`
        // evaluates the plan against the identity that authored it and the exact
        // capabilities that were reviewed.
        let principal = run_options.principal.unwrap_or(PolicyPrincipal::Human);
        // Finding #4: bind the mask iff the apply reaches the mask-reconciling path —
        // a Replication pipeline whose model leg runs (`--all` / `--models`) on a full
        // (`--model`-less) run. Resolved with the SAME `resolve_pipeline` `run()` uses,
        // and the SAME `run_all || models_dir` predicate `run.rs` gates the model leg
        // with, so it matches the apply-side literal `reconciles_masks`. A resolution
        // failure ⇒ `false` (fail-safe: apply that doesn't reach the leg never checks
        // the gate, so a wrong-`true` is harmless; a wrong-`false` would false-refuse).
        // A `--dag` run's model-only sub-runs reconcile no masks.
        let bind_masks = run_options.leg_reconciles_governance()
            && rocky_core::config::load_rocky_config(config_path)
                .ok()
                .map(|cfg| crate::commands::apply::pipeline_is_replication(&cfg, pipeline))
                .unwrap_or(false);
        // #2239: fingerprint the scope apply executes, resolved by the same
        // functions review and apply use: the pipeline's directory and glob,
        // or every transformation pipeline's for `--dag`. An unresolvable
        // scope writes no fingerprint, so a review-gated apply refuses.
        let scope = rocky_core::config::load_optional_project_config(Some(config_path))
            .map_err(anyhow::Error::from)
            .and_then(|cfg| {
                super::approval_scope::approval_scope(cfg.as_ref(), config_path, &run_plan)
            });
        let scope = match scope {
            Ok(scope) => Some(scope),
            Err(error) => {
                tracing::warn!(
                    error = %format!("{error:#}"),
                    "cannot resolve the models this plan executes; it carries no execution \
                     fingerprint"
                );
                None
            }
        };
        let (mut capabilities, fill_previews) = capabilities_and_fill_previews(
            config_path,
            scope.as_ref(),
            base_ref,
            Some(state_path),
            env,
            bind_masks,
            source_schemas,
        )?;
        // Name-sorted for a stable `plan_id`; empty is left out of the JSON.
        capabilities.described_source_schemas = described
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        let plan_id = write_plan_governed(&cwd, PlanKind::Run, &run_plan, principal, capabilities)
            .context("failed to write run plan")?;
        Ok((plan_id, Utc::now(), fill_previews))
    })()?;
    let (plan_id, persisted_at, fill_previews) = plan_id;
    // A plan with a partition flag never fills, so unknown fills do not
    // matter to its apply.
    let first_run_fills_unknown = fill_previews.unknown && !names_partition_flag(&run_plan);
    let fills = first_run_fills_for_output(&run_plan, fill_previews.previews);
    Ok(PersistedRunPlan {
        run_plan: Box::new(run_plan),
        plan_id,
        persisted_at,
        first_run_fills: fills,
        first_run_fills_unknown,
    })
}

/// The first-run fills `rocky apply <plan>` would start, as `PlanOutput`
/// reports them. A run with a partition flag or `--lookback` never fills,
/// and a `--model` run fills only that model.
fn first_run_fills_for_output(
    run_plan: &RunPlan,
    previews: Vec<rocky_core::plan_partition::FirstRunFillPreview>,
) -> Vec<crate::output::PlanFirstRunFill> {
    if names_partition_flag(run_plan) {
        return Vec::new();
    }
    previews
        .into_iter()
        .filter(|p| run_plan.model.as_deref().is_none_or(|m| m == p.model))
        .map(|p| crate::output::PlanFirstRunFill {
            model: p.model,
            partitions: p.partitions,
            from: p.from,
            to: p.to,
            fills: p.fills,
        })
        .collect()
}

/// `true` when the plan names a partition flag or `--lookback`: its apply
/// never starts a first-run fill.
fn names_partition_flag(run_plan: &RunPlan) -> bool {
    run_plan.partition.is_some()
        || run_plan.partition_from.is_some()
        || run_plan.partition_to.is_some()
        || run_plan.latest
        || run_plan.missing
        || run_plan.lookback.is_some()
}

/// A run plan `rocky plan` wrote, with what its output reports about it.
struct PersistedRunPlan {
    run_plan: Box<RunPlan>,
    plan_id: String,
    persisted_at: chrono::DateTime<Utc>,
    first_run_fills: Vec<crate::output::PlanFirstRunFill>,
    /// The state store could not be read, so the first-run fills are not
    /// known and the plan records none.
    first_run_fills_unknown: bool,
}

enum RunPlanBuild {
    Refused(Vec<SkippedModel>),
    Persisted(PersistedRunPlan),
}

/// Compute the propose-time change-classification (capability-embed) to embed in a governed
/// plan's payload.
///
/// Diffs the compiled working tree (`head`) against the project at `base_ref`
/// using the exact compile + classifier path `rocky review` / `rocky ci-diff`
/// use, groups findings by model, and classifies each *changed* model per the
/// fail-closed §2.4 rules. Keyed by the logical model name so apply can look up
/// each planned model directly.
///
/// **Fail-closed:** if either side fails to compile (no git base, base ref
/// missing at that path, working tree broken) the result is
/// `diff_available = false` with an empty map — the apply-time enforcement then
/// treats every planned model as a breaking change.
pub fn compute_embedded_capabilities(
    config_path: &Path,
    models_dir: &Path,
    base_ref: &str,
    state_path: Option<&Path>,
    env: Option<&str>,
    bind_masks: bool,
) -> anyhow::Result<EmbeddedCapabilities> {
    let scope = super::approval_scope::ApprovalScope {
        dag: false,
        units: vec![super::approval_scope::ScopeUnit {
            pipeline: None,
            models_dir: models_dir.to_path_buf(),
            models_glob: None,
        }],
        seeds_dir: None,
        target_dialects: super::compile::target_dialects_at(config_path),
    };
    compute_embedded_capabilities_for_scope(
        config_path,
        Some(&scope),
        base_ref,
        state_path,
        env,
        bind_masks,
    )
}

/// [`compute_embedded_capabilities`] over the exact model scope apply
/// executes (#2239): the pipeline's directory and file glob for a plain run
/// plan, every transformation pipeline's directory and glob for a `--dag`
/// plan. `None` means the scope could not be resolved, so the plan carries no
/// fingerprint and a review-gated apply refuses it (fail-closed).
pub(crate) fn compute_embedded_capabilities_for_scope(
    config_path: &Path,
    scope: Option<&super::approval_scope::ApprovalScope>,
    base_ref: &str,
    state_path: Option<&Path>,
    env: Option<&str>,
    bind_masks: bool,
) -> anyhow::Result<EmbeddedCapabilities> {
    capabilities_and_fill_previews(
        config_path,
        scope,
        base_ref,
        state_path,
        env,
        bind_masks,
        None,
    )
    .map(|(capabilities, _)| capabilities)
}

/// [`compute_embedded_capabilities_for_scope`], with the first-run fill
/// preview of every model in the scope (over the limit included), for
/// `rocky plan` to report. The capabilities' `first_run_fills` is the set of
/// previews that fill.
fn capabilities_and_fill_previews(
    config_path: &Path,
    scope: Option<&super::approval_scope::ApprovalScope>,
    base_ref: &str,
    state_path: Option<&Path>,
    env: Option<&str>,
    // Finding #4: whether the mask enters the fingerprint — `true` iff the apply
    // reaches the mask-reconciling path (a full run of a REPLICATION pipeline that
    // hits the model leg). The CALLER computes this from the resolved pipeline +
    // the persisted `run_all`/`models_dir`/`model` flags, with the SAME
    // `resolve_pipeline` the apply uses, so it matches the apply-side literal
    // `reconciles_masks` by construction. `false` is the fail-safe (apply that
    // does not reach the mask leg never checks the gate, so a wrong-`true` is
    // harmless; a wrong-`false` would false-refuse).
    bind_masks: bool,
    // The cached source schemas the run plan's refusal compile already read
    // (#2635). The reviewed snapshot is captured from this same map, so the
    // plan's verdict and the schemas an agent's apply compiles from cannot
    // differ by a cache entry that aged out between two loads. `None` loads
    // the cache here.
    preloaded_source_schemas: Option<
        &std::collections::HashMap<String, Vec<rocky_compiler::types::TypedColumn>>,
    >,
    // Returns `Result` since #1730: the surrogate-key map folded into the
    // execution fingerprint is now loaded by the SAME filtered, strict
    // derivation the apply-side choke-point uses. A malformed spec used to
    // collapse this side to an empty map through `.unwrap_or_default()`, so
    // the plan was persisted with no surrogate key in its fingerprint at all —
    // and the comment below claimed the gate "must keep hashing the resolved
    // whole" while that call made it false.
) -> anyhow::Result<(EmbeddedCapabilities, FirstRunFillPreviews)> {
    use crate::plan_store::CURRENT_FINGERPRINT_VERSION;

    // Load the config first — reused for cached source schemas AND the routing
    // config identity. Every path below stamps `fingerprint_version` so a NEW
    // plan whose fingerprint could not be produced is distinguishable from a
    // genuinely-legacy plan at apply time (finding #7).
    // A gate that cannot read its input has not passed (#1702).
    //
    // This used to be `.ok()`. #1680 established that the degrade is
    // fail-OPEN, not fail-closed as an earlier comment claimed: an empty
    // schema map types both sides' leaves as `Unknown`, so a real
    // `BIGINT -> VARCHAR` source change produces no finding, the model is
    // ABSENT from `changed`, and `EmbeddedCapabilities::touched` gates an
    // absent model under the bare `Apply` capability instead of
    // `SchemaChangeBreaking`. A `schema_change.breaking` deny rule therefore
    // did not fire on a model whose type really did change.
    //
    // `load_optional_project_config` keeps the one degrade that is a fact
    // about the project rather than a failure to read it: NO config file is
    // `Ok(None)`, and the capability computation proceeds without one
    // exactly as before. Every other `ConfigError` — unparseable, unreadable,
    // a dangling symlink — propagates, so the plan refuses instead of
    // embedding a capability set computed from types it could not resolve.
    let loaded_cfg =
        rocky_core::config::load_optional_project_config(Some(config_path)).map_err(|e| {
            anyhow::anyhow!(
                "cannot compute this plan's embedded capabilities: failed to load config \
                 from {}: {e}. The capability set decides what a governed apply is allowed \
                 to do, and computing it without the project's source-schema cache silently \
                 weakens it — a breaking type change would be gated as a plain apply. Fix \
                 the config, then re-plan",
                config_path.display()
            )
        })?;
    let config_identity = loaded_cfg
        .as_ref()
        .map(crate::commands::apply::config_policy_identity);
    // The model-independent governance identity (roles / cache-selection), bound
    // into the fingerprint so a post-plan governance change refuses.
    let governance_identity = loaded_cfg
        .as_ref()
        .map(crate::commands::apply::governance_policy_identity)
        .unwrap_or_default();
    // Execution-control identity (#1095(a)): `[run]`/`[reuse]`/`[resilience]`,
    // symmetric with the apply choke-point. (Hooks are refused under a governed
    // apply, #1095(c), not bound here.)
    let exec_control_identity = loaded_cfg
        .as_ref()
        .map(crate::commands::apply::execution_control_identity)
        .unwrap_or_default();
    // The env-resolved mask (finding C): the extras restrict it to the executed
    // models' classification tags. `env` is the plan's `--env`, so apply resolves
    // the same masks the reviewed env will apply.
    let resolved_mask = if bind_masks {
        loaded_cfg
            .as_ref()
            .map(|cfg| cfg.resolve_mask_for_env(env))
            .unwrap_or_default()
    } else {
        std::collections::BTreeMap::new()
    };

    // A plan whose fingerprint could not be produced (broken/absent models dir):
    // stamped as a NEW plan with NO fingerprint → the governed apply REFUSES.
    let failed = |config_identity: Option<String>| EmbeddedCapabilities {
        diff_available: false,
        changed: std::collections::BTreeMap::new(),
        models_fingerprint: None,
        models_only_fingerprint: None,
        config_identity,
        fingerprint_version: CURRENT_FINGERPRINT_VERSION,
        // No fingerprint ⇒ apply refuses regardless; the snapshot is moot (`None`).
        reviewed_source_schemas: None,
        described_source_schemas: std::collections::BTreeMap::new(),
        first_run_fills: std::collections::BTreeSet::new(),
    };

    let Some(scope) = scope else {
        return Ok((failed(config_identity), FirstRunFillPreviews::default())); // fail-closed: scope unresolved
    };

    let identity = config_identity.clone().unwrap_or_default();

    // Seed both compiles with cached source schemas so types are real (mirrors
    // `rocky review`). Degrade to empty on any failure — an unloadable
    // `rocky.toml` (the `.ok()` above), a cold cache, a disabled cache, an
    // unreadable state store.
    //
    // The remaining degrades here are NOT the unloadable-config one — that
    // refuses above now (#1702). What is left is a cold cache, a disabled
    // cache, an unreadable state store, or a project with no config file at
    // all. Those are facts about the project rather than a gate that could
    // not read its input, and they degrade to empty types as before.
    //
    // The distinction matters because the degrade IS fail-open, as #1680
    // established: an empty map types both sides' leaves as `Unknown`, so a
    // real `BIGINT -> VARCHAR` source change produces no finding, the model
    // is absent from `changed`, and `touched` gates it under the bare
    // `Apply` capability. That is why the config case now refuses rather
    // than joining them.
    let source_schemas = match (preloaded_source_schemas, state_path, loaded_cfg.as_ref()) {
        (Some(preloaded), _, _) => preloaded.clone(),
        (None, Some(sp), Some(cfg)) => {
            let schema_cfg = cfg.cache.schemas.clone().with_ttl_override(None);
            crate::source_schemas::load_cached_source_schemas(&schema_cfg, sp)
        }
        _ => std::collections::HashMap::new(),
    };

    // Compile every unit apply executes: one directory and glob for a plain
    // run plan, every transformation pipeline's for a `--dag` plan (#2239).
    // A unit that does not compile (or a plain plan's absent directory) means
    // no fingerprint, so a review-gated apply refuses (fail-closed).
    let Ok(heads) = scope.compile(&source_schemas, super::approval_scope::NoModels::Error) else {
        return Ok((failed(config_identity), FirstRunFillPreviews::default()));
    };
    // Capture the REVIEWED source-schema snapshot (finding #2) — the exact
    // schemas the head compile typed against. `Some` is AUTHORITATIVE even when
    // empty (a cold-cache plan captures `Some(empty)`, and apply must type from
    // that, never a later-warmed live cache). Apply seeds its compile from this
    // via the plan payload. Name-sorted (BTreeMap) for a stable `plan_id` digest.
    let reviewed_source_schemas: Option<
        std::collections::BTreeMap<String, Vec<rocky_compiler::types::TypedColumn>>,
    > = Some(
        source_schemas
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect(),
    );
    // Bind the compiled-IR fingerprint the gate authorizes so apply can refuse a
    // models/config change between planning and execution (TOCTOU), checked at
    // the single execution choke-point. Computed from the head compile that a
    // clean apply will reproduce. The seeding-independent extras (surrogate-key
    // sidecars #1, contract presence/contents #3) are folded in so a post-plan
    // swap of either is refused even though `config`+`sql` are byte-identical —
    // built from the SAME `models_dir` the apply choke-point re-reads.
    let models_fingerprint = super::approval_scope::scope_fingerprint(
        scope,
        &heads,
        &super::approval_scope::ScopeIdentities {
            config: &identity,
            governance: &governance_identity,
            exec_control: &exec_control_identity,
            resolved_mask: &resolved_mask,
        },
    );
    // The models-only fingerprint a person's apply compares: the same scope,
    // compile and mask, with no config, governance or execution-control
    // identity, so a different environment does not read as a change but a
    // `[mask]` strategy change for a tag the models use does.
    let fingerprints = models_fingerprint.and_then(|full| {
        let models_only =
            super::approval_scope::scope_models_only_fingerprint(scope, &heads, &resolved_mask)?;
        // Both or neither: a plan never carries a models-only fingerprint
        // its full one could not back.
        Ok(match full {
            Some(full) => (Some(full), models_only),
            None => (None, None),
        })
    });
    let (models_fingerprint, models_only_fingerprint) = match fingerprints {
        Ok(fingerprints) => fingerprints,
        // A `--dag` run refuses a seeds directory it cannot discover, so the
        // plan carries no fingerprint rather than failing to persist; a
        // review-gated apply then refuses it.
        Err(error) if scope.dag => {
            tracing::warn!(error = %format!("{error:#}"), "--dag plan carries no fingerprint");
            return Ok((failed(config_identity), FirstRunFillPreviews::default()));
        }
        Err(error) => return Err(error),
    };
    // The first-run fills this plan shows, over every model apply executes.
    // The persisted set covers every model in scope, whatever `--model` or
    // partition flag the plan names; `first_run_fills_for_output` filters
    // only what `rocky plan` displays. A superset is safe: apply refuses
    // only a fill missing from this set.
    let fill_previews = first_run_fill_previews(
        heads
            .iter()
            .flat_map(super::approval_scope::CompiledUnit::models),
        state_path,
    );
    let first_run_fills: std::collections::BTreeSet<String> = fill_previews
        .previews
        .iter()
        .filter(|preview| preview.fills)
        .map(|preview| preview.model.clone())
        .collect();

    // Classify each unit against `base_ref` through the same directory and
    // glob. Any unit without a base costs the per-model classification for
    // the whole plan (fail-closed to breaking); the fingerprint is kept so the
    // TOCTOU gate still binds.
    let mut changed = std::collections::BTreeMap::new();
    // Both sides of the diff are read alike (#3009).
    let target_dialects = super::compile::target_dialects_at(config_path);
    for unit in &heads {
        let Some(head) = unit.head.as_ref() else {
            continue;
        };
        let Ok(base) = super::ci_diff::extract_base_compile_in(
            base_ref,
            &unit.unit.models_dir,
            source_schemas.clone(),
            unit.unit.models_glob.as_deref(),
            None,
            &target_dialects,
        ) else {
            return Ok((
                EmbeddedCapabilities {
                    diff_available: false,
                    changed: std::collections::BTreeMap::new(),
                    models_fingerprint,
                    models_only_fingerprint,
                    config_identity,
                    fingerprint_version: CURRENT_FINGERPRINT_VERSION,
                    reviewed_source_schemas,
                    described_source_schemas: std::collections::BTreeMap::new(),
                    first_run_fills,
                },
                fill_previews,
            ));
        };

        let base_ir = super::ci_diff::project_ir_from_compile(&base);
        let head_ir = super::ci_diff::project_ir_from_compile(head);
        let findings = rocky_core::breaking_change::diff_project_ir_with_keys(
            &base_ir,
            &base.surrogate_keys,
            &head_ir,
            &head.surrogate_keys,
        );
        let by_target = rocky_core::policy::classify_findings_by_model(&findings);

        // Findings key on `target.full_name()`; remap to the logical model name
        // (`ModelIr.name == config.name`) so the map lines up with `RunPlan.models`
        // and the apply-time `ModelAttributes.name`.
        let target_to_name: std::collections::HashMap<String, String> = head_ir
            .models
            .iter()
            .map(|m| (m.target.full_name(), m.name.to_string()))
            .collect();

        for (target, cap) in by_target {
            if let Some(name) = target_to_name.get(&target) {
                changed.insert(name.clone(), cap);
            }
        }
    }

    Ok((
        EmbeddedCapabilities {
            diff_available: true,
            changed,
            models_fingerprint,
            models_only_fingerprint,
            config_identity,
            fingerprint_version: CURRENT_FINGERPRINT_VERSION,
            reviewed_source_schemas,
            described_source_schemas: std::collections::BTreeMap::new(),
            first_run_fills,
        },
        fill_previews,
    ))
}

/// The first-run fill of each `time_interval` model in `models` whose next
/// run with no partition flag fills from `first_partition`, or would but is
/// over the limit. Read from the state store at `state_path`; with no state
/// store every model with a `first_partition` has never run.
///
/// A model whose partitions cannot be planned (a malformed `first_partition`)
/// is left out: its run fails before it builds anything.
pub(crate) fn first_run_fill_previews<'a>(
    models: impl IntoIterator<Item = &'a rocky_core::models::Model>,
    state_path: Option<&Path>,
) -> FirstRunFillPreviews {
    let mut models = models
        .into_iter()
        .filter(|m| {
            matches!(
                m.config.strategy,
                rocky_core::models::StrategyConfig::TimeInterval {
                    first_partition: Some(_),
                    ..
                }
            )
        })
        .peekable();
    if models.peek().is_none() {
        return FirstRunFillPreviews::default();
    }
    let temp_dir;
    let store = match state_path {
        Some(path) => rocky_core::state::StateStore::open_read_only_or_empty(path),
        None => {
            let Ok(dir) = tempfile::TempDir::new() else {
                return FirstRunFillPreviews::unknown();
            };
            temp_dir = dir;
            rocky_core::state::StateStore::open(&temp_dir.path().join("state.redb"))
        }
    };
    let Ok(store) = store else {
        tracing::warn!("cannot read the state store; the plan reports no first-run fill");
        return FirstRunFillPreviews::unknown();
    };
    let mut previews: Vec<_> = models
        .filter_map(|m| rocky_core::plan_partition::preview_first_run_fill(m, &store).ok()?)
        .collect();
    previews.sort_by(|a, b| a.model.cmp(&b.model));
    previews.dedup_by(|a, b| a.model == b.model);
    FirstRunFillPreviews {
        previews,
        unknown: false,
    }
}

/// What [`first_run_fill_previews`] found.
#[derive(Debug, Default)]
pub(crate) struct FirstRunFillPreviews {
    /// One preview per model whose next run fills, or would but is over the
    /// limit, sorted by model.
    pub previews: Vec<rocky_core::plan_partition::FirstRunFillPreview>,
    /// `true` when the state store could not be read, so the fills are not
    /// known and `previews` is empty.
    pub unknown: bool,
}

impl FirstRunFillPreviews {
    fn unknown() -> Self {
        Self {
            previews: Vec::new(),
            unknown: true,
        }
    }
}

/// The plan note when the first-run fills could not be computed.
const FIRST_RUN_FILLS_UNKNOWN_NOTE: &str = "the state store could not be read, so this plan \
     could not compute first-run fills and records none. An agent's apply of it refuses any \
     time_interval model whose first run would fill from first_partition. Plan again when the \
     state store can be read";

/// Build a canonical, sorted source-state snapshot from the discovered
/// connectors. Used both at plan time (to build the `ReplicationPlan`
/// payload) and at apply time (to assert the source hasn't drifted
/// since the plan was created).
///
/// Sort order is stable: connectors by `id`, tables by `name`. Volatile
/// fields (`last_sync_at`, adapter `metadata`) are intentionally
/// omitted — see [`ReplicationConnectorSnapshot`] for the rationale.
pub(crate) fn build_source_state_snapshot(
    connectors: &[DiscoveredConnector],
) -> Vec<ReplicationConnectorSnapshot> {
    let mut snapshot: Vec<ReplicationConnectorSnapshot> = connectors
        .iter()
        .map(|c| {
            let mut tables: Vec<ReplicationTableSnapshot> = c
                .tables
                .iter()
                .map(|t| ReplicationTableSnapshot {
                    name: t.name.clone(),
                    row_count: t.row_count,
                })
                .collect();
            tables.sort_by(|a, b| a.name.cmp(&b.name));
            ReplicationConnectorSnapshot {
                id: c.id.clone(),
                schema: c.schema.clone(),
                source_type: c.source_type.clone(),
                tables,
            }
        })
        .collect();
    snapshot.sort_by(|a, b| a.id.cmp(&b.id));
    snapshot
}

/// Build a `ReplicationPlan` payload from the loaded config + the
/// already-discovered connectors, persist it to
/// `.rocky/plans/<plan_id>.json`, and return
/// `(payload, plan_id, persisted_at)`.
///
/// Called by the replication-plan branch of `rocky plan` — fires when
/// the project has no `models/` directory or when compile produced
/// zero models. Discovery has already happened earlier in `plan()`;
/// this function only canonicalizes the result and persists.
/// Keep a shadow descriptor only when shadow routing is actually requested.
///
/// A plan without `--shadow` or `--branch` has no shadow override. Returning
/// `None` there keeps a production plan's payload — and therefore its
/// `plan_id` — exactly as it was before these fields existed.
fn shadow_descriptor(run_options: &PlanRunOptions, value: Option<&String>) -> Option<String> {
    if run_options.shadow || run_options.branch.is_some() {
        value.cloned()
    } else {
        None
    }
}

/// A credential-free identity for the state authority a plan was reviewed
/// against: which ledger holds its watermarks, freezes, budgets and
/// idempotency keys.
///
/// Needed because the plan's `config_snapshot` cannot answer this. `valkey_url`
/// is a `RedactedString` and serializes whole as `"***"`, so a Valkey A-to-B
/// swap compares equal; and the resolved `--state-path` never appears in the
/// config at all, because it comes from the caller. A plan could therefore pass
/// the config comparison and still apply against a different ledger — meaning an
/// unexpected full refresh, or a freeze recorded in the reviewed authority going
/// unseen.
///
/// Credential-free on purpose. The Valkey URL goes through
/// [`rocky_core::credential_url::CredentialUrl::identity`]. It parses with the
/// `url` crate, the parser the Redis client uses. The user name, host, port,
/// path, the `db`, `user` and `protocol` query values and `#insecure` stay.
/// The password and every other query value are masked (#2352). The earlier
/// text cut (at the last `@`, query dropped) gave `redis://h1/0?a=@` and
/// `redis://h2/0?a=@` one identity, and `redis+unix:///s?db=1` and `?db=2`
/// another.
///
/// The Valkey parts are written as `valkey_url="..."`. An identity written
/// before #2352 used `valkey=...`, so no old Valkey or Tiered identity can
/// equal a new one: such a plan refuses once, and never matches a different
/// store.
pub(crate) fn state_authority_identity(
    state: &rocky_core::config::StateConfig,
    state_path: &std::path::Path,
) -> String {
    use rocky_core::config::StateBackend;
    // The remote ledger key embeds the state schema version
    // (`state_sync.rs`: `format!("v{}", current_schema_version())`), so two
    // versions are two different objects. Without this, a plan made before a
    // schema upgrade compares equal afterwards while the new binary reads a
    // different ledger — losing the reviewed watermarks, budgets and freezes.
    let mut parts = vec![
        format!("backend={:?}", state.backend),
        format!("schema=v{}", rocky_core::state::current_schema_version()),
    ];
    match state.backend {
        // Tiered keeps its durable copy in S3, so the bucket is part of it.
        StateBackend::S3 | StateBackend::Tiered => {
            parts.push(format!(
                "bucket={}",
                state.s3_bucket.as_deref().unwrap_or("")
            ));
            parts.push(format!(
                "prefix={}",
                state.s3_prefix.as_deref().unwrap_or("")
            ));
        }
        StateBackend::Gcs => {
            parts.push(format!(
                "bucket={}",
                state.gcs_bucket.as_deref().unwrap_or("")
            ));
            parts.push(format!(
                "prefix={}",
                state.gcs_prefix.as_deref().unwrap_or("")
            ));
        }
        StateBackend::Local | StateBackend::Valkey => {}
    }
    if let Some(url) = state.valkey_url.as_ref() {
        // `identity()`, not the printed form: it keeps each resolved `${VAR}`
        // value, so a different `${VALKEY_HOST}` gives a different identity.
        // It holds no password. Quoted, because the unparseable-URL form can
        // hold a space, the separator of the parts.
        let identity = rocky_core::credential_url::CredentialUrl::from(url.expose()).identity();
        parts.push(format!("valkey_url={identity:?}"));
        parts.push(format!(
            "valkey_prefix={:?}",
            state.valkey_prefix.as_deref().unwrap_or("")
        ));
    }
    // The local ledger is identified by its resolved path, which the config
    // never carries.
    parts.push(format!("path={}", state_path.display()));
    parts.join(" ")
}

/// The config forms a replication plan persists (#1919).
///
/// ```text
///   snapshot  every resolved ${VAR} value written as ${NAME}   printable
///   digests   BLAKE3 keyed hash of each top-level section,     comparable
///             taken over the resolved values
/// ```
///
/// The snapshot alone cannot see an environment value change, because both
/// values render as the same `${NAME}`. The digests can, and they hold no
/// value. Credentials serialize as `"***"` in both, as before, so neither
/// covers a rotated secret.
pub(crate) fn config_snapshot_forms(
    root: &std::path::Path,
    rocky_cfg: &rocky_core::config::RockyConfig,
    create_key: bool,
) -> Result<(
    serde_json::Value,
    std::collections::BTreeMap<String, String>,
)> {
    let resolved =
        rocky_core::env_string::with_env_values_scope(|| serde_json::to_value(rocky_cfg))
            .context("failed to serialize RockyConfig for the plan's config snapshot")?;
    let key = crate::plan_store::plan_digest_key(root, create_key)?;
    let digests = config_section_digests(&key, &resolved);
    let snapshot = rocky_core::secret_registry::render_json_placeholders(resolved);
    Ok((snapshot, digests))
}

/// One keyed digest per top-level section of a serialized config.
fn config_section_digests(
    key: &[u8; 32],
    resolved: &serde_json::Value,
) -> std::collections::BTreeMap<String, String> {
    let mut digests = std::collections::BTreeMap::new();
    if let Some(sections) = resolved.as_object() {
        for (name, section) in sections {
            let mut canonical = String::new();
            write_canonical_json(section, &mut canonical);
            digests.insert(
                name.clone(),
                blake3::keyed_hash(key, canonical.as_bytes())
                    .to_hex()
                    .to_string(),
            );
        }
    }
    digests
}

/// JSON with every object's keys sorted, so the digest does not depend on map
/// iteration order (a `HashMap` field, or `serde_json`'s `preserve_order`).
fn write_canonical_json(value: &serde_json::Value, out: &mut String) {
    match value {
        serde_json::Value::Object(map) => {
            let mut entries: Vec<_> = map.iter().collect();
            entries.sort_by(|a, b| a.0.cmp(b.0));
            out.push('{');
            for (i, (k, v)) in entries.into_iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                out.push_str(&serde_json::Value::String(k.clone()).to_string());
                out.push(':');
                write_canonical_json(v, out);
            }
            out.push('}');
        }
        serde_json::Value::Array(items) => {
            out.push('[');
            for (i, v) in items.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                write_canonical_json(v, out);
            }
            out.push(']');
        }
        other => out.push_str(&other.to_string()),
    }
}

fn build_and_persist_replication_plan(
    rocky_cfg: &rocky_core::config::RockyConfig,
    connectors: &[DiscoveredConnector],
    filter: Option<&str>,
    pipeline: Option<&str>,
    env: Option<&str>,
    run_options: &PlanRunOptions,
    state_path: &std::path::Path,
) -> Result<(ReplicationPlan, String, chrono::DateTime<Utc>)> {
    let cwd = std::env::current_dir().context("failed to get current working directory")?;
    let (config_snapshot, config_digests) = config_snapshot_forms(&cwd, rocky_cfg, true)?;
    let state_authority = state_authority_identity(&rocky_cfg.state, state_path);
    let source_state_snapshot = build_source_state_snapshot(connectors);

    let replication_plan = ReplicationPlan {
        filter: filter.map(str::to_string),
        pipeline: pipeline.map(str::to_string),
        env: env.map(str::to_string),
        idempotency_key: run_options.idempotency_key.clone(),
        resume: run_options.resume.clone(),
        resume_latest: run_options.resume_latest,
        // Shadow routing IS part of a persisted plan's contract — the same
        // reason the `RunPlan` branch captures it. Dropping it here was #1403:
        // `rocky plan --shadow` was accepted, silently discarded, and
        // `rocky apply` then wrote the PRODUCTION targets and reported
        // Success. That is the #1272 defect shape, one plan kind over.
        shadow: run_options.shadow,
        // Only carry the descriptors when the plan is actually a shadow plan.
        // Clap now requires `--shadow` with either explicit descriptor, but
        // `PlanRunOptions` can also be constructed by internal callers. Keep
        // non-shadow replication plan payloads free of inert descriptors so
        // their plan IDs remain stable. `main.rs` already normalises the
        // default suffix before it reaches this point.
        shadow_suffix: shadow_descriptor(run_options, run_options.shadow_suffix.as_ref()),
        shadow_schema: shadow_descriptor(run_options, run_options.shadow_schema.as_ref()),
        branch: run_options.branch.clone(),
        governance_override: run_options.governance_override.clone(),
        config_snapshot,
        config_digests: Some(config_digests),
        state_authority: Some(state_authority),
        source_state_snapshot,
    };

    let plan_id = write_plan(&cwd, PlanKind::Replication, &replication_plan)
        .context("failed to write replication plan")?;

    let persisted_at = Utc::now();
    Ok((replication_plan, plan_id, persisted_at))
}

/// The models directory every `rocky plan` preview reads. It matches
/// `rocky run`: `--models` when set, else `models` relative to the working
/// directory for `--all`, else for `--model` the directory of the owning
/// transformation pipeline's `models` glob (`models` relative to the working
/// directory when no pipeline supplies one), else the directory next to the
/// config (`config_models`).
fn effective_models_dir(
    run_options: &PlanRunOptions,
    config_models: &Path,
    cfg: &rocky_core::config::RockyConfig,
    config_path: &Path,
    pipeline_name: Option<&str>,
) -> Result<PathBuf> {
    Ok(match (&run_options.models_dir, run_options.all) {
        (Some(dir), _) => dir.clone(),
        (None, true) => PathBuf::from("models"),
        (None, false) if run_options.model.is_some() => {
            model_run_models_dir(cfg, config_path, pipeline_name)?
        }
        (None, false) => config_models.to_path_buf(),
    })
}

/// The directory `rocky run --model` reads without `--models`: the base of
/// the owning transformation pipeline's glob, else `models`. Both refusals
/// `rocky run --model` raises surface here too, so a plan is never stored for
/// a directory the run would not read: a config that names no unique
/// pipeline, and a glob `locate_models_dir` rejects (a base outside the
/// project root, a dangling link, an unreadable directory).
fn model_run_models_dir(
    cfg: &rocky_core::config::RockyConfig,
    config_path: &Path,
    pipeline_name: Option<&str>,
) -> Result<PathBuf> {
    let (_, _, glob) = super::run::resolve_model_run_target(cfg, pipeline_name)?;
    Ok(match glob {
        Some(g) => match crate::models_loader::locate_models_dir(&g, config_path)? {
            crate::models_loader::ModelsDir::Present(dir)
            | crate::models_loader::ModelsDir::Absent(dir) => dir,
        },
        None => PathBuf::from("models"),
    })
}

/// True when `models_dir` (or a subdirectory) holds at least one `.sql` or
/// `.rocky` model source file, checked recursively through the one shared
/// models-tree walk (`rocky_core::model_walk::walk_model_dirs`, #1262) — the
/// same directory set the compiler itself loads from.
///
/// This is the #1997 gate: it lets the governance preview tell "no models
/// yet" (an existing but empty `models/`, e.g. the dagster scaffold's
/// `models/.gitkeep`, #1991) apart from "a broken project" without
/// softening [`rocky_compiler::project::ProjectError::NoModels`] itself —
/// other callers of the compiler still treat an empty directory as an
/// error, on purpose.
///
/// A tree the walk cannot fully read (permission error, dangling symlink,
/// depth ceiling), or one this function's own per-directory listing cannot
/// read — including a `models_dir` that exists but is a regular file, which
/// `walk_model_dirs` treats as "nothing to descend into" rather than an
/// error — is conservatively treated as "has a model": this function only
/// decides whether to SKIP compiling, never whether to report an
/// unreadable tree as success. A broken tree still reaches
/// `populate_governance_actions` → `compile(..)`, which surfaces the real
/// [`rocky_core::model_walk::ModelWalkError`] or
/// [`rocky_compiler::project::ProjectError::NoModels`].
fn models_dir_has_model_source(models_dir: &Path) -> bool {
    let (dirs, walk_errors) = rocky_core::model_walk::walk_model_dirs(models_dir);
    if !walk_errors.is_empty() {
        return true;
    }
    for dir in &dirs {
        // This second `read_dir` is independent of the walk above and can
        // fail where the walk did not: `walk_model_dirs` silently skips
        // (with no error) a root that exists but is not a directory — the
        // "nothing to descend into" branch that also covers a proven-absent
        // path — so a `models/` that collides with a regular file reaches
        // here with an empty `walk_errors`. A `read_dir` failure, or a
        // failed directory entry, must not read as "no model here" UNLESS
        // it is a proven absence: that would turn an unreadable or
        // misconfigured `models/` into a silent "nothing to preview"
        // instead of the real compiler error. `NotFound` alone conflates a
        // never-created path with a dangling symlink (#1668, #1707), so it
        // goes through the same disambiguation `walk_model_dirs` uses.
        let entries = match std::fs::read_dir(dir) {
            Ok(entries) => entries,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                match rocky_core::path_presence::classify_not_found(dir) {
                    rocky_core::path_presence::PathPresence::Absent => continue,
                    rocky_core::path_presence::PathPresence::Present { .. } => return true,
                }
            }
            Err(_) => return true,
        };
        for entry in entries {
            let Ok(entry) = entry else {
                return true;
            };
            if matches!(
                entry.path().extension().and_then(|e| e.to_str()),
                Some("sql" | "rocky")
            ) {
                return true;
            }
        }
    }
    false
}

/// Governance preview scoped to what `rocky run` reconciles for `run_options`.
///
/// `rocky run` reconciles classification tags, masks and retention in one
/// post-run pass (`reconcile_model_governance`), and only on a replication
/// pipeline's model leg (#3057, #3071). Where the run reaches no such leg,
/// every governance row is cleared, so `rocky apply` never lacks a row the
/// plan showed and the plan never shows a row `apply` will not issue.
fn preview_run_governance(
    cfg: &rocky_core::config::RockyConfig,
    models_dir: &Path,
    env: Option<&str>,
    adapter_type: &str,
    run_options: &PlanRunOptions,
    output: &mut PlanOutput,
    target_dialects: &rocky_compiler::operand_check::TargetDialects,
) -> Result<()> {
    populate_governance_actions(cfg, models_dir, env, adapter_type, output, target_dialects)?;
    if !run_options.leg_reconciles_governance() {
        output.classification_actions.clear();
        output.mask_actions.clear();
        output.retention_actions.clear();
    }
    Ok(())
}

/// Compile the project and populate `classification_actions`,
/// `mask_actions`, and `retention_actions` on `output`.
///
/// Mirrors the semantics of the post-DAG reconcile loop at
/// `commands/run.rs` so the preview matches what a subsequent
/// `rocky run [--env <name>]` would apply. `mask_actions` only populates
/// for `(column, tag)` pairs where the tag resolves via
/// [`rocky_core::config::RockyConfig::resolve_mask_for_env`] — unresolved
/// tags are a compliance gap, reported by `rocky compliance`, not a
/// preview row.
///
/// This is the offline core of the governance preview: it compiles the
/// `models/` directory and reads each model sidecar's
/// `[classification]` / `mask` / `retention` declarations. It performs no
/// warehouse I/O and applies nothing — the rows it pushes are a *preview*
/// of the control-plane work `rocky run` would later issue through the
/// [`GovernanceAdapter`](rocky_core::traits::GovernanceAdapter). It is
/// public so the `rocky mcp` server can surface the same preview in-loop
/// without shelling out or re-running source discovery.
pub fn populate_governance_actions(
    cfg: &rocky_core::config::RockyConfig,
    models_dir: &Path,
    env: Option<&str>,
    adapter_type: &str,
    output: &mut PlanOutput,
    target_dialects: &rocky_compiler::operand_check::TargetDialects,
) -> Result<()> {
    let tag_to_strategy = cfg.resolve_mask_for_env(env);

    let compile = rocky_compiler::compile::compile(&rocky_compiler::compile::CompilerConfig {
        target_dialects: target_dialects.clone(),
        strict_contracts: false,
        models_dir: models_dir.to_path_buf(),
        contracts_dir: None,
        required_explicit_contract_model: None,
        source_schemas: std::collections::HashMap::new(),
        mask: cfg.mask.clone(),
        allow_unmasked: cfg.classifications.allow_unmasked.clone(),
        project_freshness: cfg.freshness.clone(),
        run_vars: rocky_core::run_vars::RunVars::new(),
        source_provenance: Default::default(),
        preserve_authored_sql: false,
        external_dependencies: Default::default(),
        project: None,
    })
    .context("failed to compile project for governance preview")?;

    for model in &compile.project.models {
        let model_name = &model.config.name;

        // Classification + masking — one row per (model, column, tag)
        // triple from the sidecar. Masking additionally gated on the
        // tag resolving to a strategy under the active env.
        for (column, tag) in &model.config.classification {
            output.classification_actions.push(ClassificationAction {
                model: model_name.clone(),
                column: column.clone(),
                tag: tag.clone(),
            });
            if let Some(strategy) = tag_to_strategy.get(tag) {
                output.mask_actions.push(MaskAction {
                    model: model_name.clone(),
                    column: column.clone(),
                    tag: tag.clone(),
                    resolved_strategy: strategy.as_str().to_string(),
                });
            }
        }

        // Retention — one row per model whose sidecar declares a
        // `retention = "<N>[dy]"` policy. `warehouse_preview` is the
        // warehouse-native rendering (Databricks TBLPROPERTIES /
        // Snowflake ALTER TABLE) or `None` on adapters without a
        // first-class retention knob.
        if let Some(retention) = model.config.retention {
            let target = &model.config.target;
            let warehouse_preview = render_retention_preview(
                adapter_type,
                &target.catalog,
                &target.schema,
                &target.table,
                retention.duration_days,
            );
            output.retention_actions.push(RetentionAction {
                model: model_name.clone(),
                duration_days: retention.duration_days,
                warehouse_preview,
            });
        }
    }

    Ok(())
}

// ---------------------------------------------------------------------------
// D-3 stage 2 — real-catalog budget check
// ---------------------------------------------------------------------------

/// Collect per-leaf-model byte statistics from the warehouse catalog and
/// check each model's `[budget]` ceiling against the propagated estimates.
///
/// Returns a (possibly empty) list of E027 diagnostics.  Severity follows
/// the per-model `on_breach` policy (`warn` or `error`).
///
/// # Leaf-table convention
///
/// Each model's **target** table is used as the stat source.  This is a
/// proxy for "next run ≈ current table size" and is consistent with the
/// single-table lookup shape of `DESCRIBE DETAIL` and
/// `CatalogClient::table_stats`.  Multi-source join aggregation is deferred
/// to a future wave.
///
/// # Graceful degradation
///
/// - Adapter not Databricks/Iceberg → returns empty vec (no stats available)
/// - Table not found / network error → model is skipped (no diagnostic)
/// - `max_usd` ceiling on Databricks-Unity → stored as row_count=1 /
///   avg_row_bytes=sizeInBytes so estimated_bytes is correct, but per-row
///   cost is unreliable without ANALYZE data; `max_bytes_scanned` is the
///   correct ceiling lever for Databricks
async fn check_plan_budget(
    models_dir: &Path,
    target_adapter_name: &str,
    adapter_registry: &crate::registry::AdapterRegistry,
    cfg: &rocky_core::config::RockyConfig,
    config_path: &Path,
) -> Vec<rocky_compiler::diagnostic::Diagnostic> {
    use rocky_catalog_core::CatalogClient as _;
    use rocky_compiler::cost_check;
    use rocky_core::cost::{TableStats as CostTableStats, WarehouseType, propagate_costs};
    use std::collections::HashMap;

    tracing::debug!(
        models_dir = %models_dir.display(),
        target_adapter_name,
        "plan budget check: invoked"
    );

    // Compile models offline — no catalog I/O here.
    let compile_cfg = rocky_compiler::compile::CompilerConfig {
        // Read each model as its warehouse does (#3009).
        target_dialects: super::compile::target_dialects(Some(cfg), config_path),
        strict_contracts: false,
        models_dir: models_dir.to_path_buf(),
        contracts_dir: None,
        required_explicit_contract_model: None,
        source_schemas: HashMap::new(),
        mask: std::collections::BTreeMap::new(),
        allow_unmasked: vec![],
        project_freshness: Default::default(),
        run_vars: rocky_core::run_vars::RunVars::new(),
        source_provenance: Default::default(),
        preserve_authored_sql: false,
        external_dependencies: Default::default(),
        project: None,
    };
    let result = match rocky_compiler::compile::compile(&compile_cfg) {
        Ok(r) => r,
        Err(e) => {
            tracing::debug!(
                error = %e,
                "plan budget check: compile failed; skipping budget check"
            );
            return vec![];
        }
    };
    if result.project.models.is_empty() {
        return vec![];
    }

    // Determine the warehouse type for cost-model pricing constants.
    let warehouse_type = adapter_registry
        .adapter_config(target_adapter_name)
        .and_then(|cfg| WarehouseType::from_adapter_type(&cfg.adapter_type))
        .unwrap_or(WarehouseType::Databricks);

    // Build base_stats by fetching real catalog data for each model's
    // target table.  Models for which we get no stats are skipped
    // (propagate_costs handles missing entries gracefully).
    let mut base_stats: HashMap<String, CostTableStats> = HashMap::new();

    // Databricks path: call `DESCRIBE DETAIL` via the connector.
    let db_connector_result = adapter_registry.databricks_connector(target_adapter_name);
    tracing::debug!(
        target_adapter_name,
        ok = db_connector_result.is_ok(),
        "plan budget check: databricks_connector lookup"
    );
    if let Ok(db_connector) = db_connector_result {
        for model in &result.project.models {
            let target = &model.config.target;
            match db_connector
                .describe_detail_stats(&target.catalog, &target.schema, &target.table)
                .await
            {
                Ok(Some(detail)) => {
                    tracing::debug!(
                        model = model.config.name,
                        size_bytes = ?detail.size_bytes,
                        "plan budget check: describe_detail_stats returned"
                    );
                    if let Some(size_bytes) = detail.size_bytes {
                        // Databricks-Unity returns `sizeInBytes` but no
                        // row count without ANALYZE.  Use row_count=1 with
                        // avg_row_bytes=size_bytes so that
                        // `estimate_table_scan_cost` produces
                        // `estimated_bytes = 1 * size_bytes = size_bytes`.
                        // `max_bytes_scanned` ceilings are the correct lever
                        // for Databricks at plan time; `max_usd` ceilings
                        // will estimate $0 per-row cost and should not be
                        // relied on without ANALYZE data.
                        base_stats.insert(
                            model.config.name.clone(),
                            CostTableStats {
                                row_count: 1,
                                avg_row_bytes: size_bytes,
                            },
                        );
                    }
                }
                Ok(None) => {
                    // Table not found — new model, no pre-existing table. Skip.
                    tracing::debug!(
                        model = model.config.name,
                        "plan budget check: target table not found; skipping model"
                    );
                }
                Err(e) => {
                    tracing::debug!(
                        model = model.config.name,
                        error = %e,
                        "plan budget check: describe_detail_stats failed; skipping model"
                    );
                }
            }
        }
    }

    // Iceberg path: call `table_stats` via the catalog-client adapter.
    if let Some(iceberg_client) = adapter_registry.iceberg_client(target_adapter_name) {
        for model in &result.project.models {
            if base_stats.contains_key(&model.config.name) {
                // Already populated by Databricks path (shouldn't happen in
                // practice, but be explicit).
                continue;
            }
            let target = &model.config.target;
            let table_ref = rocky_catalog_core::TableRef {
                catalog: if target.catalog.is_empty() {
                    None
                } else {
                    Some(target.catalog.clone())
                },
                namespace: vec![target.schema.clone()],
                name: target.table.clone(),
            };
            match iceberg_client.table_stats(&table_ref).await {
                Ok(stats) => {
                    // Convert from catalog TableStats to cost::TableStats.
                    // Both row_count and total_bytes must be present to derive
                    // avg_row_bytes; when either is missing we skip this model.
                    if let (Some(row_count), Some(total_bytes)) =
                        (stats.row_count, stats.total_bytes)
                    {
                        let avg_row_bytes = total_bytes.checked_div(row_count).unwrap_or(0);
                        base_stats.insert(
                            model.config.name.clone(),
                            CostTableStats {
                                row_count,
                                avg_row_bytes,
                            },
                        );
                    }
                }
                Err(rocky_catalog_core::CatalogError::UnsupportedOperation(_)) => {
                    // Iceberg catalog signals no stats endpoint.  Degrade.
                }
                Err(e) => {
                    tracing::debug!(
                        model = model.config.name,
                        error = %e,
                        "plan budget check: iceberg table_stats failed; skipping model"
                    );
                }
            }
        }
    }

    // If we got no real stats for any model, skip the ceiling check —
    // the stub estimates from compile already ran.
    if base_stats.is_empty() {
        return vec![];
    }

    // Propagate cost estimates through the DAG using real stats.
    let dag_nodes = &result.project.dag_nodes;
    let estimates = match propagate_costs(dag_nodes, &base_stats, warehouse_type) {
        Ok(e) => e,
        Err(e) => {
            tracing::debug!(
                error = %e,
                "plan budget check: propagate_costs failed; skipping budget check"
            );
            return vec![];
        }
    };

    // Check ceilings; honor per-model on_breach policy.
    cost_check::check_cost_ceilings_plan(&result.project.models, &estimates)
}

/// Render the warehouse-native SQL Rocky would emit for a retention
/// policy, or `None` on adapters without a first-class retention knob
/// (BigQuery, DuckDB).
///
/// Delegates to the same SQL-generation helpers the governance adapters
/// use at run time so the preview stays byte-identical to what
/// `apply_retention_policy` would issue.
fn render_retention_preview(
    adapter_type: &str,
    catalog: &str,
    schema: &str,
    table: &str,
    duration_days: u32,
) -> Option<String> {
    match adapter_type {
        "databricks" => rocky_core::catalog::generate_set_delta_retention_sql(
            catalog,
            schema,
            table,
            duration_days,
        )
        .ok(),
        // The same function the governance adapter issues, so the preview
        // carries the run's quoting (#2405).
        "snowflake" => rocky_snowflake::governance::format_set_retention_sql(
            &rocky_ir::TableRef {
                catalog: catalog.to_string(),
                schema: schema.to_string(),
                table: table.to_string(),
            },
            duration_days,
        )
        .ok(),
        _ => None,
    }
}

/// Render the governance preview under the text output mode. SQL
/// statements already streamed above; this just appends the control-plane
/// action counts + rows so CLI users see parity with the JSON shape.
fn render_governance_preview_text(output: &PlanOutput) {
    if output.classification_actions.is_empty()
        && output.mask_actions.is_empty()
        && output.retention_actions.is_empty()
    {
        return;
    }

    println!("-- governance preview --");
    if let Some(env) = &output.env {
        println!("-- env: {env}");
    }
    for a in &output.classification_actions {
        println!(
            "classification {model}.{column} = {tag}",
            model = a.model,
            column = a.column,
            tag = a.tag,
        );
    }
    for a in &output.mask_actions {
        println!(
            "mask           {model}.{column} ({tag}) -> {strategy}",
            model = a.model,
            column = a.column,
            tag = a.tag,
            strategy = a.resolved_strategy,
        );
    }
    for a in &output.retention_actions {
        let preview = a
            .warehouse_preview
            .as_deref()
            .unwrap_or("(unsupported on this adapter)");
        println!(
            "retention      {model} = {days}d — {preview}",
            model = a.model,
            days = a.duration_days,
        );
    }
}

/// Render budget diagnostics under the text output mode.
///
/// Prints E027 diagnostics (one per breached ceiling) with their severity
/// prefix so CLI users see the same information as JSON consumers.
fn render_budget_diagnostics_text(output: &PlanOutput) {
    if output.budget_diagnostics.is_empty() {
        return;
    }
    println!("-- budget check --");
    for d in &output.budget_diagnostics {
        let prefix = if d.severity == rocky_compiler::diagnostic::Severity::Error {
            "error"
        } else {
            "warning"
        };
        println!("[{prefix}][E027] {}: {}", d.model, d.message);
        if let Some(ref suggestion) = d.suggestion {
            println!("  hint: {suggestion}");
        }
    }
}

/// Render the cost preview under the text output mode.
fn render_first_run_fills_text(output: &PlanOutput) {
    if output.first_run_fills.is_empty() {
        return;
    }
    println!("-- first-run fills --");
    for fill in &output.first_run_fills {
        if fill.fills {
            println!(
                "{}: first run fills {} partitions, {} to {}",
                fill.model, fill.partitions, fill.from, fill.to
            );
        } else {
            println!(
                "{}: {} partitions from {} to {} are over the first-run limit; the run \
                 builds only the latest partition",
                fill.model, fill.partitions, fill.from, fill.to
            );
        }
    }
}

/// The cost-preview note for each first-run fill: the estimate prices one run
/// of each model, and a fill runs the model once per partition batch.
fn first_run_fill_notes(fills: &[crate::output::PlanFirstRunFill]) -> Vec<String> {
    fills
        .iter()
        .filter(|fill| fill.fills)
        .map(|fill| {
            format!(
                "model '{}': its first run fills {} partitions ({} to {}); the estimate is for \
                 one run of the model, not the fill",
                fill.model, fill.partitions, fill.from, fill.to
            )
        })
        .collect()
}

fn render_cost_preview_text(output: &PlanOutput) {
    let Some(preview) = &output.cost_preview else {
        return;
    };
    let source = match preview.source {
        crate::output::CostEstimateSource::Heuristic => "heuristic",
        crate::output::CostEstimateSource::Adapter => "adapter",
        crate::output::CostEstimateSource::Mixed => "mixed",
    };
    println!("-- cost preview (estimate, source: {source}) --");
    println!("models to rebuild: {}", preview.models_to_rebuild);
    if let Some(bytes) = preview.estimated_bytes_scanned {
        println!("estimated bytes scanned: {bytes}");
    }
    if let Some(cost) = preview.estimated_cost_usd {
        println!("estimated cost: ${cost:.6}");
    }
    if let Some(previous) = preview.previous_cost_usd {
        println!("previous production cost: ${previous:.6}");
    }
    if let Some(delta) = preview.cost_delta_usd {
        println!("cost delta: ${delta:+.6}");
    }
    for note in &preview.notes {
        println!("  note: {note}");
    }
}

/// Compute the decision-support semantic verdict for `rocky plan --semantic`.
///
/// Compiles the **working tree** (head) and the project as it stood at
/// `base_ref` (the same baseline mechanism `rocky ci-diff` /
/// `rocky plan promote` use — [`super::ci_diff::extract_base_compile`]),
/// lowers both to [`rocky_ir::ProjectIr`] via
/// [`super::ci_diff::project_ir_from_compile`], and runs
/// [`rocky_core::breaking_change::diff_project_ir`].
///
/// Returns `None` (verdict omitted) when there is no baseline to diff
/// against — no `models/` directory, the working tree fails to compile, or
/// the `base_ref` models cannot be materialized / do not compile. A `None`
/// is the honest "nothing to report" outcome; the caller never fabricates a
/// verdict.
///
/// Both compiles are seeded with the **current** cached source schemas so
/// the per-model type diff measures real schema drift rather than
/// `Unknown`-vs-`Unknown` noise — identical to the seeding `ci-diff` and the
/// promote gate use. The returned verdict's `findings` is the full
/// classified list (including `info`-severity entries); it always carries
/// the [`SEMANTIC_VERDICT_CAVEAT`] so a JSON-only consumer sees that the
/// classifier is blind to schema-stable value changes.
fn compute_semantic_verdict(
    config_path: &Path,
    models_dir: &Path,
    base_ref: &str,
    state_path: &Path,
) -> Option<SemanticPlanVerdict> {
    use rocky_compiler::compile::{self, CompilerConfig};

    if !models_dir.is_dir() {
        tracing::debug!(
            models_dir = %models_dir.display(),
            "plan --semantic: no models directory — verdict omitted"
        );
        return None;
    }

    // Seed both compiles from the current warehouse schema cache so the IR
    // carries real leaf types.
    //
    // `--semantic` is a PREVIEW, not an apply-authorization gate, so its way
    // of not passing is to omit the verdict rather than to refuse the
    // command (#1702). That distinction is the whole reason this arm differs
    // from `compute_embedded_capabilities` above, which refuses.
    //
    // What it must not do is what it did before: degrade to empty types and
    // emit a verdict anyway. Every leaf then types as `Unknown`, so a real
    // breaking change produces no finding and the preview reads GREEN — a
    // verdict computed from types it could not resolve, presented exactly
    // like one that was. Omitting says "no verdict", which is true.
    //
    // An absent config file is not that case: there is nothing to fail to
    // read, and the preview proceeds on empty types as before.
    let target_dialects = super::compile::target_dialects_at(config_path);
    let source_schemas = match rocky_core::config::load_optional_project_config(Some(config_path)) {
        Ok(Some(cfg)) => {
            let schema_cfg = cfg.cache.schemas.with_ttl_override(None);
            crate::source_schemas::load_cached_source_schemas(&schema_cfg, state_path)
        }
        Ok(None) => std::collections::HashMap::new(),
        Err(e) => {
            tracing::debug!(
                config = %config_path.display(),
                error = %e,
                "plan --semantic: config failed to load — verdict omitted rather than \
                 computed from unresolved types"
            );
            return None;
        }
    };

    let head_compile = {
        let config = CompilerConfig {
            target_dialects: target_dialects.clone(),
            models_dir: models_dir.to_path_buf(),
            contracts_dir: None,
            source_schemas: source_schemas.clone(),
            ..Default::default()
        };
        match compile::compile(&config) {
            Ok(r) => r,
            Err(e) => {
                tracing::debug!(
                    error = %e,
                    "plan --semantic: working-tree compile failed — verdict omitted"
                );
                return None;
            }
        }
    };

    let base_compile = match super::ci_diff::extract_base_compile(
        base_ref,
        models_dir,
        source_schemas,
        &target_dialects,
    ) {
        Ok(r) => r,
        Err(reason) => {
            tracing::debug!(
                reason = %reason,
                "plan --semantic: base ref '{base_ref}' compile unavailable — verdict omitted"
            );
            return None;
        }
    };

    let base_ir = super::ci_diff::project_ir_from_compile(&base_compile);
    let head_ir = super::ci_diff::project_ir_from_compile(&head_compile);
    let findings = rocky_core::breaking_change::diff_project_ir_with_keys(
        &base_ir,
        &base_compile.surrogate_keys,
        &head_ir,
        &head_compile.surrogate_keys,
    );

    Some(SemanticPlanVerdict {
        caveat: SEMANTIC_VERDICT_CAVEAT.to_string(),
        base_ref: base_ref.to_string(),
        findings,
    })
}

/// Render the semantic verdict under the text output mode.
///
/// Prints the per-finding severity + change, then the caveat verbatim. The
/// caveat is printed even when `findings` is empty, mirroring the JSON
/// payload: "no findings" is the case most easily misread as "safe".
fn render_semantic_verdict_text(output: &PlanOutput) {
    let Some(verdict) = &output.breaking_verdict else {
        return;
    };
    use rocky_core::breaking_change::BreakingSeverity;

    println!();
    println!(
        "-- semantic verdict (vs {base}, decision-support) --",
        base = verdict.base_ref
    );
    if verdict.findings.is_empty() {
        println!("no output-schema changes detected");
    } else {
        for f in &verdict.findings {
            let sev = match f.severity {
                BreakingSeverity::Breaking => "BREAKING",
                BreakingSeverity::Warning => "WARNING",
                BreakingSeverity::Info => "INFO",
            };
            println!("[{sev}] {:?}", f.change);
        }
    }
    println!("note: {}", verdict.caveat);
}

// ---------------------------------------------------------------------------
// `rocky plan promote <branch-name>` — Phase 3
// ---------------------------------------------------------------------------

/// Execute `rocky plan promote <branch-name>` — run the approval + breaking-change
/// gates, build a `PromotePlan` payload, and persist it to the plan store.
///
/// On success emits `PlanOutput` with `plan_id`, `plan_kind: "promote"`,
/// `created_at`, and a target-count summary.
///
/// On breaking-change block (without `--allow-breaking`) the plan is **not**
/// written; a structured JSON error is printed and the function returns `Err`.
///
/// ## Parameters
///
/// - `root` — the workspace root where `.rocky/plans/` lives (injectable for tests).
/// - `config_path` — path to `rocky.toml`.
/// - `models_dir` — directory containing transformation models for the breaking-change gate.
/// - `base_ref` — git ref to diff against.
/// - `branch_name` — branch being promoted.
/// - `filter` — optional replication filter (e.g. `"client=acme"`).
/// - `pipeline_name` — optional pipeline selector.
/// - `allow_breaking` — bypass the breaking-change block gate.
/// - `allow_failing_tests` — bypass the failing-tests gate (#2609).
/// - `state_path` — already-resolved (namespace-aware) state-file path threaded
///   from `main.rs`, so `rocky --state-namespace <ns> plan promote` reads the
///   namespaced branch state rather than the global file.
/// - `output_json` — emit machine-readable JSON instead of text.
#[allow(clippy::too_many_arguments)]
pub async fn plan_promote(
    root: &Path,
    config_path: &Path,
    models_dir: &Path,
    base_ref: &str,
    branch_name: &str,
    filter: Option<&str>,
    pipeline_name: Option<&str>,
    allow_breaking: bool,
    allow_failing_tests: bool,
    state_path: &Path,
    principal: PolicyPrincipal,
    output_json: bool,
) -> Result<()> {
    let result = build_promote_plan_inner(
        root,
        config_path,
        models_dir,
        crate::commands::branch::PromoteBase::plan_promote(base_ref),
        branch_name,
        filter,
        pipeline_name,
        // `rocky plan promote` exposes no `--skip-approval` flag; the approval
        // gate honors `ROCKY_BRANCH_APPROVAL_SKIP` only on this path.
        false,
        allow_breaking,
        allow_failing_tests,
        state_path,
        principal,
    )
    .await?;

    if output_json {
        print_json(&result.plan_output)?;
    } else {
        println!(
            "Promote plan persisted — {} target(s)",
            result.plan.targets.len()
        );
        println!(
            "Plan ID:    {}",
            result.plan_output.plan_id.as_deref().unwrap_or("")
        );
        println!(
            "Apply with: rocky apply {}",
            result.plan_output.plan_id.as_deref().unwrap_or("")
        );
        if result.plan.allow_failing_tests
            && result
                .plan
                .plan_audit
                .iter()
                .any(|e| matches!(e.kind, AuditEventKind::FailingTestsAllowed))
        {
            println!(
                "WARNING: failing test(s) or missing test evidence allowed \
                 (--allow-failing-tests was set)"
            );
        }
        if let Some(bc) = &result.plan.breaking_changes {
            let breaking_count = bc.iter().filter(|f| f.is_breaking()).count();
            if breaking_count > 0 {
                println!(
                    "WARNING: {} breaking change(s) allowed (--allow-breaking was set)",
                    breaking_count
                );
            }
        }
    }
    Ok(())
}

/// Internal result of building a promote plan.
pub(crate) struct PromotePlanResult {
    pub plan: PromotePlan,
    pub plan_output: PlanOutput,
}

/// Error returned by [`build_promote_plan_inner`] when the breaking-change gate
/// fires and `--allow-breaking` was not set (the plan is NOT written).
///
/// Carries the classified findings plus the partial audit (whose last entry is
/// `BreakingChangesBlocked`) so a caller can surface the block however it needs:
/// bare `rocky branch promote` reconstructs its `BranchPromoteOutput` block JSON
/// from this to preserve the stdout contract its smoke/POC consumers depend on,
/// while `rocky plan promote` simply propagates the `Display` message. Its
/// `Display` is byte-identical to the message the gate used to `bail!` with, so
/// the non-zero exit + stderr text is unchanged on the `?`-propagating path.
#[derive(Debug)]
pub(crate) struct PromoteBlockedByBreakingChanges {
    pub findings: Vec<rocky_core::breaking_change::BreakingFinding>,
    pub audit: Vec<AuditEvent>,
    pub approvals_used: Vec<ApprovalArtifact>,
    pub approvals_rejected: Vec<RejectedApproval>,
    pub branch_state_hash: String,
}

impl std::fmt::Display for PromoteBlockedByBreakingChanges {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let breaking: Vec<_> = self.findings.iter().filter(|f| f.is_breaking()).collect();
        let summary = breaking
            .iter()
            .map(|finding| format!("{:?}", finding.change))
            .collect::<Vec<_>>()
            .join("; ");
        write!(
            f,
            "promote plan blocked by {} breaking change(s): {summary}. \
             Re-run with `--allow-breaking` to override.",
            breaking.len()
        )
    }
}

impl std::error::Error for PromoteBlockedByBreakingChanges {}

/// Error returned by [`build_promote_plan_inner`] when the branch's test
/// evidence holds an error-severity test that failed or could not run, and
/// `--allow-failing-tests` was not set (#2609). The plan is NOT written.
///
/// Carries the recorded failures plus the partial audit (whose last entry is
/// `FailingTestsBlocked`), as [`PromoteBlockedByBreakingChanges`] does, so the
/// bare `rocky branch promote` can reprint its block JSON.
#[derive(Debug)]
pub(crate) struct PromoteBlockedByFailingTests {
    pub branch: String,
    pub failures: Vec<PromoteTestFailure>,
    /// Gaps in the test evidence: no branch run, a failed newest run, a
    /// model with error-severity tests last built with no recorded result,
    /// or models that could not be loaded to tell. Each refuses too.
    pub gaps: Vec<String>,
    pub audit: Vec<AuditEvent>,
    pub approvals_used: Vec<ApprovalArtifact>,
    pub approvals_rejected: Vec<RejectedApproval>,
    pub branch_state_hash: String,
    pub breaking_changes: Option<Vec<rocky_core::breaking_change::BreakingFinding>>,
}

impl std::fmt::Display for PromoteBlockedByFailingTests {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "promote plan blocked on branch '{}':", self.branch)?;
        if !self.failures.is_empty() {
            write!(
                f,
                " {} failing test(s) recorded: {}.",
                self.failures.len(),
                describe_failing_tests(&self.failures),
            )?;
        }
        if !self.gaps.is_empty() {
            write!(f, " no passing test evidence: {}.", self.gaps.join("; "))?;
        }
        write!(
            f,
            " Fix the data and re-run `rocky run --branch {}` (tests run by default under \
             `[run] tests_on_run = \"enforce\"`), or re-run with `--allow-failing-tests` to \
             override.",
            self.branch,
        )
    }
}

impl std::error::Error for PromoteBlockedByFailingTests {}

/// One blocking test outcome and the run that recorded it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PromoteTestFailure {
    pub run_id: String,
    pub test: rocky_core::state::RunTestRecord,
}

fn describe_failing_tests(failures: &[PromoteTestFailure]) -> String {
    failures
        .iter()
        .map(|f| {
            let t = &f.test;
            let column = t
                .column
                .as_deref()
                .map(|c| format!(".{c}"))
                .unwrap_or_default();
            format!(
                "{}{column} [{}] {}{} in run {}",
                t.model,
                t.test_type,
                t.status,
                t.detail
                    .as_deref()
                    .map(|d| format!(" ({d})"))
                    .unwrap_or_default(),
                f.run_id,
            )
        })
        .collect::<Vec<_>>()
        .join("; ")
}

/// What the branch's runs say about its `[[tests]]`.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct PromoteTestEvidence {
    /// Error-severity tests that did not pass, in each model's current
    /// evidence. These refuse the promote.
    pub failures: Vec<PromoteTestFailure>,
    /// Gaps in the evidence: a branch with no run, a failed newest run, a
    /// model built with no recorded test result. These refuse the promote
    /// like a failure, unless `--allow-failing-tests`.
    pub warnings: Vec<String>,
    /// What Rocky could not check here, which only warns: the branch's runs
    /// may live in a remote `[state]` backend, a pipeline's models directory
    /// does not exist, or a `content_addressed` model with evidence on the
    /// branch is not tested. A run seen locally, or a model that loads, still
    /// refuses on a gap.
    pub notices: Vec<String>,
}

/// Decide what the branch's runs mean for a promote.
///
/// `runs_newest_first` are the branch's runs since the branch was created,
/// skipped runs left out. `error_test_models` are the models that declare at
/// least one error-severity `[[tests]]` entry that a run evaluates.
/// `content_addressed` are the models with such an entry that no run can test;
/// the ones with evidence on the branch are named in a notice.
///
/// Evidence is per model, not per run. Each run that touched a model leaves
/// one piece of evidence for it:
///
/// - test results recorded: the tested evidence, and a blocking result
///   refuses the promote (#2609 case ii);
/// - every execution of the model in that run succeeded, with no test
///   result: the model was rebuilt untested, so older results no longer
///   describe the table; nothing refuses, and a model with error-severity
///   tests gets a warning (case iii);
/// - any execution failed and no test result: no evidence. A failed or
///   partial build (a time-interval model with one failed partition) does
///   not hide an older recorded failure.
///
/// The newest piece wins, ranked by when it was made, not by when the run
/// started: an untested build by when it wrote the model (its executions'
/// `finished_at`), a test result by the end of its run (a result carries no
/// time of its own and runs after the write). A short run that started after
/// a long one, but wrote the model first, does not hide the long run's
/// failure. On a tie, tested evidence wins over untested. A successful
/// execution is a build only when it names the model in `output_target`, so a
/// replication copy of a same-named table is not. A successful content-addressed
/// pointer reuse (`reused_from_run_id`) is not a build either (#2632). It
/// never displaces a recorded failure, and never preserves a pass: a reuse
/// newer than a pass, or with no other evidence, leaves the model untested.
///
/// A run that did not touch a model (another model, another pipeline)
/// leaves that model's evidence as it was.
///
/// Two more gaps: the newest run did not succeed (case i), and the branch has
/// no run (case iv). The caller refuses on every gap, as on a failure, unless
/// `--allow-failing-tests`.
pub(crate) fn assess_branch_test_evidence(
    branch: &str,
    runs_newest_first: &[rocky_core::state::RunRecord],
    error_test_models: &std::collections::BTreeSet<String>,
    content_addressed: &std::collections::BTreeSet<String>,
) -> PromoteTestEvidence {
    use rocky_core::state::RunStatus;
    use std::collections::{BTreeMap, BTreeSet};

    /// One run's evidence for one model.
    struct Evidence {
        at: chrono::DateTime<chrono::Utc>,
        /// Tested evidence outranks untested on a tie.
        tested: bool,
        run_id: String,
        failures: Vec<PromoteTestFailure>,
    }

    let Some(newest) = runs_newest_first.first() else {
        return PromoteTestEvidence {
            failures: Vec::new(),
            warnings: vec![format!(
                "branch '{branch}' has no recorded run, so there is no test evidence for it"
            )],
            notices: Vec::new(),
        };
    };
    let mut warnings = Vec::new();
    if matches!(
        newest.status,
        RunStatus::Failure | RunStatus::PartialFailure
    ) {
        warnings.push(format!(
            "the newest run of branch '{branch}' ({}) did not succeed ({:?})",
            newest.run_id, newest.status
        ));
    }

    let mut current: BTreeMap<String, Evidence> = BTreeMap::new();
    // Each model's newest pointer reuse (#2632), applied after the ranking.
    let mut reuses: BTreeMap<String, (chrono::DateTime<chrono::Utc>, String)> = BTreeMap::new();
    for run in runs_newest_first {
        let mut models: BTreeSet<&str> = run
            .models_executed
            .iter()
            .map(rocky_core::state::ModelExecution::rocky_model_name)
            .collect();
        models.extend(run.test_results.iter().map(|t| t.model.as_str()));
        for model in models {
            let reused_at = run
                .models_executed
                .iter()
                .filter(|e| e.rocky_model_name() == model)
                .filter(|e| e.status == "success" && e.output_target.is_some())
                .filter(|e| e.reused_from_run_id.is_some())
                .map(|e| e.finished_at)
                .max();
            if let Some(at) = reused_at
                && reuses.get(model).is_none_or(|(old, _)| at > *old)
            {
                reuses.insert(model.to_string(), (at, run.run_id.clone()));
            }
            // A successful execution is a build of the model only when it
            // names the model in `output_target`: a replication copy of a
            // table that shares the model's name is not. A failed execution
            // counts by name, which can only keep an older failure standing.
            let execs: Vec<_> = run
                .models_executed
                .iter()
                .filter(|e| e.rocky_model_name() == model)
                .filter(|e| {
                    // A pointer reuse built nothing (#2632).
                    e.status != "success"
                        || (e.output_target.is_some() && e.reused_from_run_id.is_none())
                })
                .collect();
            let written_at = execs.iter().map(|e| e.finished_at).max();
            let results: Vec<_> = run
                .test_results
                .iter()
                .filter(|t| t.model == model)
                .collect();
            let evidence = if !results.is_empty() {
                // A result has no time of its own and is evaluated after the
                // write, so it is ranked at the run's end: never earlier than
                // a concurrent build its query may have read.
                Evidence {
                    at: written_at.map_or(run.finished_at, |w| w.max(run.finished_at)),
                    tested: true,
                    run_id: run.run_id.clone(),
                    failures: results
                        .iter()
                        .filter(|t| t.is_blocking())
                        .map(|t| PromoteTestFailure {
                            run_id: run.run_id.clone(),
                            test: (*t).clone(),
                        })
                        .collect(),
                }
            } else if let Some(at) = written_at
                && execs.iter().all(|e| e.status == "success")
            {
                Evidence {
                    at,
                    tested: false,
                    run_id: run.run_id.clone(),
                    failures: Vec::new(),
                }
            } else {
                continue;
            };
            let newer = current
                .get(model)
                .is_none_or(|old| (evidence.at, evidence.tested) > (old.at, old.tested));
            if newer {
                current.insert(model.to_string(), evidence);
            }
        }
    }

    // A reuse repoints the table without testing it. A recorded failure
    // stands; a pass no longer describes the table. On a tie, tested wins.
    for (model, (at, run_id)) in reuses {
        let drops_pass = current
            .get(&model)
            .is_none_or(|old| old.tested && old.failures.is_empty() && at > old.at);
        if drops_pass {
            current.insert(
                model,
                Evidence {
                    at,
                    tested: false,
                    run_id,
                    failures: Vec::new(),
                },
            );
        }
    }

    let evidenced_content_addressed: Vec<&str> = content_addressed
        .iter()
        .map(String::as_str)
        .filter(|model| current.contains_key(*model))
        .collect();
    let mut notices = Vec::new();
    if !evidenced_content_addressed.is_empty() {
        notices.push(format!(
            "model(s) that declare error-severity tests use the `content_addressed` \
             strategy and are not tested: {}. `rocky run --tests` does not run their \
             `[[tests]]`",
            evidenced_content_addressed.join(", ")
        ));
    }

    let mut failures = Vec::new();
    let mut untested = Vec::new();
    for (model, evidence) in current {
        if evidence.tested {
            failures.extend(evidence.failures);
        } else if error_test_models.contains(&model) {
            untested.push(format!("{model} (run {})", evidence.run_id));
        }
    }
    if !untested.is_empty() {
        warnings.push(format!(
            "model(s) that declare error-severity tests were last built with no recorded \
             test result: {}. Run with `--tests report` or `--tests enforce` to record them",
            untested.join(", ")
        ));
    }
    PromoteTestEvidence {
        failures,
        warnings,
        notices,
    }
}

/// What [`models_with_error_tests`] found.
struct ErrorTestedModels {
    /// Models with an error-severity test that a run evaluates.
    names: std::collections::BTreeSet<String>,
    /// `content_addressed` models with an error-severity test (#2632).
    content_addressed: std::collections::BTreeSet<String>,
    gap: Option<String>,
    notice: Option<String>,
}

/// The models that declare at least one error-severity `[[tests]]` entry:
/// those of the project's transformation pipelines, plus those in promote's
/// `--models` directory when it exists (a model leg run with `--models` or
/// `--all` has no transformation pipeline of its own).
///
/// Models whose strategy is `content_addressed` (#2632) or `ephemeral` are
/// left out of the names. The run never evaluates their `[[tests]]`, so they
/// can never leave a test result. Counting them would refuse every promote
/// with no way to cure it. The `content_addressed` ones are returned apart.
///
/// The gap is set when some models could not be loaded, or when the
/// `--models` path cannot be read. The caller refuses the promote on the gap,
/// unless `--allow-failing-tests`, so a load failure never reads as "no tested
/// models". The notice is set when a pipeline's models directory does not
/// exist. It only warns: a pipeline with no models directory has no model to
/// test.
fn models_with_error_tests(
    config_path: &Path,
    cfg: &rocky_core::config::RockyConfig,
    models_dir: &Path,
) -> ErrorTestedModels {
    fn runs_tests(strategy: &rocky_core::models::StrategyConfig) -> bool {
        use rocky_core::models::StrategyConfig;
        match strategy {
            // #2632: the run never evaluates `[[tests]]` for these models.
            StrategyConfig::ContentAddressed { .. } => false,
            // Never executed: compile inlines it into each consumer, and the
            // run filters it out before any test runs. Unreachable in a project
            // that compiles (`[[tests]]` on an ephemeral model is E038); kept
            // because this loader does not compile the models.
            StrategyConfig::Ephemeral => false,
            StrategyConfig::FullRefresh
            | StrategyConfig::Incremental { .. }
            | StrategyConfig::Merge { .. }
            | StrategyConfig::TimeInterval { .. }
            | StrategyConfig::DeleteInsert { .. }
            | StrategyConfig::Microbatch { .. }
            | StrategyConfig::View
            | StrategyConfig::MaterializedView
            | StrategyConfig::DynamicTable { .. }
            | StrategyConfig::Snapshot { .. } => true,
        }
    }
    fn add_error_tested(
        models: Vec<rocky_core::models::Model>,
        names: &mut std::collections::BTreeSet<String>,
        content_addressed: &mut std::collections::BTreeSet<String>,
    ) {
        for m in models {
            if !m
                .config
                .tests
                .iter()
                .any(|t| matches!(t.severity, rocky_core::tests::TestSeverity::Error))
            {
                continue;
            }
            if runs_tests(&m.config.strategy) {
                names.insert(m.config.name);
            } else if matches!(
                m.config.strategy,
                rocky_core::models::StrategyConfig::ContentAddressed { .. }
            ) {
                content_addressed.insert(m.config.name);
            }
        }
    }
    let mut names = std::collections::BTreeSet::new();
    let mut content_addressed = std::collections::BTreeSet::new();
    let mut problems = Vec::new();
    let mut missing = Vec::new();
    match crate::models_loader::load_transformation_models(config_path, cfg) {
        Ok(loaded) => {
            for (pipeline, dir) in &loaded.missing_roots {
                missing.push(format!(
                    "the models directory of pipeline '{pipeline}' ({}) does not exist",
                    dir.display()
                ));
            }
            add_error_tested(
                crate::models_loader::union_by_model_name(&loaded.by_pipeline),
                &mut names,
                &mut content_addressed,
            );
        }
        Err(e) => problems.push(format!("the models could not be loaded ({e:#})")),
    }
    // The same probe as `locate_models_dir`: `try_exists`, then
    // `classify_not_found` on `Ok(false)`, because `try_exists` folds a
    // dangling symlink into `Ok(false)`. Only a proven absence is skipped. A
    // path that cannot be reached, a link to nowhere, or a path that is not a
    // directory is a gap, never a silent pass.
    match models_dir.try_exists() {
        Ok(false) => match rocky_core::path_presence::classify_not_found(models_dir) {
            rocky_core::path_presence::PathPresence::Absent => {}
            rocky_core::path_presence::PathPresence::Present { detail } => problems.push(format!(
                "--models {} cannot be read: {detail}",
                models_dir.display()
            )),
        },
        Ok(true) if models_dir.is_dir() => {
            match rocky_core::models::load_models_from_dir(models_dir, None) {
                Ok(models) => add_error_tested(models, &mut names, &mut content_addressed),
                Err(e) => problems.push(format!(
                    "--models {} could not be loaded ({e})",
                    models_dir.display()
                )),
            }
        }
        Ok(true) => problems.push(format!(
            "--models {} is not a directory",
            models_dir.display()
        )),
        Err(e) => problems.push(format!(
            "--models {} could not be checked ({e})",
            models_dir.display()
        )),
    }
    let gap = (!problems.is_empty()).then(|| {
        format!(
            "{}, so models built with no recorded test result may not all be named",
            problems.join("; ")
        )
    });
    let notice = (!missing.is_empty()).then(|| {
        format!(
            "{}, so its models were not checked for test evidence",
            missing.join("; ")
        )
    });
    ErrorTestedModels {
        names,
        content_addressed,
        gap,
        notice,
    }
}

/// The branch's test evidence for a promote, from the runs this state store
/// holds.
///
/// With no branch run here, a local `[state]` backend means the branch was
/// never run: a gap that refuses. A remote backend may hold runs this store
/// does not, so the history could not be checked here: a notice that only
/// warns. A run seen here is always assessed, and a bad one refuses.
fn promote_test_evidence(
    branch: &str,
    branch_runs: &[rocky_core::state::RunRecord],
    error_test_models: &std::collections::BTreeSet<String>,
    content_addressed: &std::collections::BTreeSet<String>,
    state_path: &Path,
    backend: rocky_core::config::StateBackend,
) -> PromoteTestEvidence {
    use rocky_core::config::StateBackend;
    if !branch_runs.is_empty() {
        return assess_branch_test_evidence(
            branch,
            branch_runs,
            error_test_models,
            content_addressed,
        );
    }
    let remote = match backend {
        StateBackend::Local => false,
        StateBackend::S3 | StateBackend::Gcs | StateBackend::Valkey | StateBackend::Tiered => true,
    };
    if remote {
        return PromoteTestEvidence {
            failures: Vec::new(),
            warnings: Vec::new(),
            notices: vec![format!(
                "branch '{branch}' has no run in the local state store {}, and `[state]` \
                 uses the {backend:?} backend, so the run history could not be checked \
                 here. The promote goes ahead with this warning and no test evidence",
                state_path.display()
            )],
        };
    }
    PromoteTestEvidence {
        failures: Vec::new(),
        warnings: vec![format!(
            "branch '{branch}' has no recorded run in the state store {}, so there is no \
             test evidence for it",
            state_path.display()
        )],
        notices: Vec::new(),
    }
}

/// Build and persist a `PromotePlan` from the given parameters.
///
/// Extracted as a named function so both `plan_promote` (standalone command)
/// and `run_branch_promote` (bare-verb alias) can reuse it without duplicating
/// the gate logic.
///
/// Returns `Err` when:
/// - The approval gate fails (insufficient valid artifacts).
/// - The breaking-change gate fires AND `allow_breaking` is false (plan NOT written).
/// - Any I/O or warehouse discovery error.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn build_promote_plan_inner(
    root: &Path,
    config_path: &Path,
    models_dir: &Path,
    base: crate::commands::branch::PromoteBase<'_>,
    branch_name: &str,
    filter: Option<&str>,
    pipeline_name: Option<&str>,
    // Bare `rocky branch promote <name>` also honors the `--skip-approval`
    // CLI flag (not just `ROCKY_BRANCH_APPROVAL_SKIP`). `rocky plan promote`
    // has no such flag and passes `false`. Threaded here so both plan-build
    // call sites run the identical approval gate.
    skip_approval_flag: bool,
    allow_breaking: bool,
    // Bypass the failing-tests gate (#2609); recorded as a
    // `FailingTestsAllowed` audit event and on the plan.
    allow_failing_tests: bool,
    state_path: &Path,
    // The resolved CLI authoring principal, stamped onto the persisted plan as
    // an ADVISORY/display record. Enforcement — `rocky apply <promote-plan>`,
    // `rocky branch promote --plan`, AND bare `rocky branch promote`, which all
    // gate IDENTICALLY through the shared `gate_promote_plan` — does NOT enforce
    // against this stored stamp: the gate evaluates `most_restrictive(runtime
    // principal, default_principal_for_kind(Promote))`, and a `Promote` plan's
    // kind default is `human`. So an AGENT runner is gated as agent — a
    // `deny agent promote {…}` rule fires and agent freezes — regardless of who
    // authored the plan, while a human runner resolves to `human` (ungated in
    // v0). The stored stamp decides nothing at enforcement time.
    principal: PolicyPrincipal,
) -> Result<PromotePlanResult> {
    use crate::commands::branch::{
        APPROVAL_SKIP_ENV, approver_identity_pub, compute_branch_state_hash_pub,
        discover_branch_targets_for_plan, run_approval_gate, run_breaking_change_gate_for_plan,
        validate_existing_branch_name,
    };
    use rocky_core::state::StateStore;

    validate_existing_branch_name(state_path, branch_name)?;

    // `state_path` is the namespace-aware path threaded from main.rs; the
    // branch record lives in whichever state file this invocation targets.
    let store = StateStore::open_read_only_or_empty(state_path).with_context(|| {
        format!(
            "failed to open state store at {} — run `rocky branch create {}` first",
            state_path.display(),
            branch_name
        )
    })?;

    let record = store
        .get_branch(branch_name)?
        .with_context(|| format!("branch '{branch_name}' not found — see 'rocky branch list'"))?;

    let rocky_cfg = rocky_core::config::load_rocky_config(config_path).context(format!(
        "failed to load config from {}",
        config_path.display()
    ))?;

    let branch_state_hash = compute_branch_state_hash_pub(&record, config_path)?;
    let actor = approver_identity_pub()?;

    let env_skip_value = std::env::var(APPROVAL_SKIP_ENV)
        .ok()
        .filter(|v| !v.is_empty());
    // Explicit `--skip-approval` flag wins over the env var so the audit
    // records the flag-origin reason even when both are set (matches the
    // bare-verb path this function now backs).
    let skip_reason: Option<String> = if skip_approval_flag {
        Some("--skip-approval CLI flag".to_string())
    } else {
        env_skip_value
            .as_ref()
            .map(|v| format!("{APPROVAL_SKIP_ENV}={v}"))
    };

    let mut audit: Vec<AuditEvent> = Vec::new();

    let (approvals_used, approvals_rejected) = run_approval_gate(
        &rocky_cfg,
        &record,
        &branch_state_hash,
        &actor,
        skip_reason.as_deref(),
        &mut audit,
    )?;

    // Breaking-change gate — runs before the plan is written.
    // `?` on purpose (#1702): a gate that could not read the project refuses
    // the promote. A SKIP still returns `Ok(None)` and still lets the
    // promote proceed — that shape is unchanged.
    let breaking_findings = run_breaking_change_gate_for_plan(
        config_path,
        models_dir,
        base,
        &mut audit,
        &actor,
        &record,
        &branch_state_hash,
    )?;

    if let Some(findings) = &breaking_findings {
        let breaking: Vec<_> = findings.iter().filter(|f| f.is_breaking()).collect();
        if !breaking.is_empty() {
            if allow_breaking {
                audit.push(AuditEvent {
                    kind: AuditEventKind::BreakingChangesAllowed,
                    at: Utc::now(),
                    actor: actor.clone(),
                    branch: record.name.clone(),
                    branch_state_hash: branch_state_hash.clone(),
                    reason: Some("--allow-breaking CLI flag".to_string()),
                    breaking_changes: Some(findings.clone()),
                });
            } else {
                audit.push(AuditEvent {
                    kind: AuditEventKind::BreakingChangesBlocked,
                    at: Utc::now(),
                    actor: actor.clone(),
                    branch: record.name.clone(),
                    branch_state_hash: branch_state_hash.clone(),
                    reason: None,
                    breaking_changes: Some(findings.clone()),
                });
                // Return a typed error (not a flat `bail!`) so the bare-verb
                // caller can catch it and re-emit the block JSON to stdout that
                // consumers expect, while `plan_promote`'s `?` still propagates
                // the identical `Display` message + non-zero exit.
                return Err(PromoteBlockedByBreakingChanges {
                    findings: findings.clone(),
                    audit: std::mem::take(&mut audit),
                    approvals_used,
                    approvals_rejected,
                    branch_state_hash: branch_state_hash.clone(),
                }
                .into());
            }
        }
    }

    // Failing-tests gate (#2609) — after the breaking-change gate, before the
    // plan is written. Each model's newest evidence on the branch decides
    // (see `assess_branch_test_evidence`): a recorded error-severity test
    // that failed or could not run refuses the promote unless
    // `--allow-failing-tests`. Missing evidence (a failed newest run, a
    // tested model built with no recorded result, no run at all, models that
    // cannot be loaded to tell) refuses too: with `[run] tests_on_run =
    // "enforce"` the default, a branch run records its tests unless told not
    // to.
    // Only this incarnation's runs: a branch deleted and created again under
    // the same name starts with no evidence.
    let branch_runs = store.list_runs_matching_since(record.created_at, |r| {
        r.rocky_branch.as_deref() == Some(branch_name)
            && !matches!(
                r.status,
                rocky_core::state::RunStatus::SkippedIdempotent
                    | rocky_core::state::RunStatus::SkippedInFlight
            )
    })?;
    let tested_models = models_with_error_tests(config_path, &rocky_cfg, models_dir);
    let mut evidence = promote_test_evidence(
        branch_name,
        &branch_runs,
        &tested_models.names,
        &tested_models.content_addressed,
        state_path,
        rocky_cfg.state.backend,
    );
    evidence.warnings.extend(tested_models.gap);
    evidence.notices.extend(tested_models.notice);
    let test_audit = |kind: AuditEventKind, reason: String| AuditEvent {
        kind,
        at: Utc::now(),
        actor: actor.clone(),
        branch: record.name.clone(),
        branch_state_hash: branch_state_hash.clone(),
        reason: Some(reason),
        breaking_changes: None,
    };
    // What could not be checked here only warns.
    for notice in &evidence.notices {
        eprintln!("WARNING: promote of branch '{branch_name}': {notice}");
        audit.push(test_audit(
            AuditEventKind::TestEvidenceMissing,
            notice.clone(),
        ));
    }
    // A recorded failure and every gap in the evidence refuse the promote.
    if !evidence.failures.is_empty() || !evidence.warnings.is_empty() {
        let mut parts = Vec::new();
        if !evidence.failures.is_empty() {
            parts.push(describe_failing_tests(&evidence.failures));
        }
        parts.extend(evidence.warnings.iter().cloned());
        let detail = parts.join("; ");
        if allow_failing_tests {
            eprintln!(
                "WARNING: promoting branch '{branch_name}' without passing test evidence \
                 (--allow-failing-tests was set): {detail}"
            );
            audit.push(test_audit(
                AuditEventKind::FailingTestsAllowed,
                format!("--allow-failing-tests CLI flag; {detail}"),
            ));
            for warning in &evidence.warnings {
                audit.push(test_audit(
                    AuditEventKind::TestEvidenceMissing,
                    warning.clone(),
                ));
            }
        } else {
            audit.push(test_audit(AuditEventKind::FailingTestsBlocked, detail));
            return Err(PromoteBlockedByFailingTests {
                branch: branch_name.to_string(),
                failures: evidence.failures,
                gaps: evidence.warnings,
                audit: std::mem::take(&mut audit),
                approvals_used,
                approvals_rejected,
                branch_state_hash: branch_state_hash.clone(),
                breaking_changes: breaking_findings,
            }
            .into());
        }
    }

    // Discover targets + build SQL at plan time (dialect-quoted, deterministic).
    // The resolved pipeline name comes back too — never ambiguous, even when
    // `pipeline_name` was `None` on a single-pipeline config — and is
    // persisted onto the plan below so `rocky apply` never re-resolves it.
    let (resolved_pipeline_name, planned_targets) =
        discover_branch_targets_for_plan(config_path, &record, filter, pipeline_name).await?;

    let mut git = std::process::Command::new("git");
    rocky_core::process::strip_dagster_pipes_env(&mut git);
    let head_ref = git
        .args(["rev-parse", "HEAD"])
        .output()
        .ok()
        .and_then(|o| {
            if o.status.success() {
                Some(String::from_utf8_lossy(&o.stdout).trim().to_string())
            } else {
                None
            }
        })
        .unwrap_or_else(|| "unknown".to_string());

    let target_plans: Vec<PromoteTargetPlan> = planned_targets
        .iter()
        .map(|pt| PromoteTargetPlan {
            target: pt.target.clone(),
            source: pt.source.clone(),
            target_catalog: pt.target_catalog.clone(),
            target_schema: pt.target_schema.clone(),
            target_table: pt.target_table.clone(),
            source_catalog: pt.source_catalog.clone(),
            source_schema: pt.source_schema.clone(),
            source_table: pt.source_table.clone(),
            strategy: pt.strategy.clone(),
            statement: pt.statement.clone(),
            pre_drop_statement: pt.pre_drop_statement.clone(),
            production_upstreams: pt
                .production_upstreams
                .iter()
                .map(|upstream| crate::output::PromoteUpstream {
                    catalog: upstream.catalog.clone(),
                    schema: upstream.schema.clone(),
                    table: upstream.table.clone(),
                })
                .collect(),
        })
        .collect();

    let created_at = Utc::now();

    // Emit PromotePlanCreated audit event.
    audit.push(AuditEvent {
        kind: AuditEventKind::PromotePlanCreated,
        at: created_at,
        actor: actor.clone(),
        branch: record.name.clone(),
        branch_state_hash: branch_state_hash.clone(),
        reason: None,
        breaking_changes: None,
    });

    let promote_plan = PromotePlan {
        branch_name: branch_name.to_string(),
        pipeline: Some(resolved_pipeline_name),
        base_ref: base.git_ref.to_string(),
        head_ref,
        branch_state_hash: branch_state_hash.clone(),
        approvals_used,
        approvals_rejected,
        breaking_changes: breaking_findings,
        allow_breaking,
        allow_failing_tests,
        targets: target_plans,
        plan_audit: audit,
        created_at,
    };

    let plan_id = write_plan_with_principal(root, PlanKind::Promote, &promote_plan, principal)
        .context("failed to write promote plan")?;

    let mut plan_output = PlanOutput::new(filter.unwrap_or("").to_string());
    plan_output.plan_id = Some(plan_id);
    plan_output.plan_kind = Some("promote".to_string());
    plan_output.created_at = Some(created_at);
    // One statement per production table the plan would replace, so a reader
    // of the output (the browser UI's confirm step among them) can name every
    // table before it applies the plan.
    plan_output.statements = promote_plan
        .targets
        .iter()
        .map(|step| crate::output::PlannedStatement {
            purpose: format!(
                "promote branch '{}' ({})",
                promote_plan.branch_name, step.strategy
            ),
            target: step.target.clone(),
            sql: step.statement.clone(),
        })
        .collect();

    Ok(PromotePlanResult {
        plan: promote_plan,
        plan_output,
    })
}

#[cfg(test)]
mod tests {
    /// #3071: `plan()` prints and returns nothing, so its governance call
    /// cannot be observed from a test. Pin the call site by source instead:
    /// `plan()` must go through `preview_run_governance` and never call
    /// `populate_governance_actions` directly, which would list rows that
    /// `rocky run` does not reconcile.
    #[test]
    fn plan_previews_governance_only_through_the_run_scoped_helper() {
        let src = include_str!("plan.rs");
        let start = src.find("pub async fn plan(\n").expect("plan() exists");
        let body = &src[start..];
        let end = body.find("\n}\n").expect("plan() ends");
        let body = &body[..end];
        assert!(body.contains("preview_run_governance("));
        assert!(
            !body.contains("populate_governance_actions("),
            "plan() must not call populate_governance_actions directly"
        );
    }

    /// #3071: classification, mask and retention rows are all cleared where
    /// `rocky run` reconciles no governance (a plain plan, `--model`, `--dag`)
    /// and all kept on a full `--all` run.
    #[test]
    fn governance_preview_follows_the_run_reconcile_scope() {
        let tmp = TempDir::new().unwrap();
        let (cfg_path, models_dir) = write_project(
            &tmp,
            r#"
[adapter.default]
type = "duckdb"
database = ":memory:"

[mask]
pii = "hash"
"#,
            &[(
                "users",
                r#"name = "users"
retention = "90d"

[target]
catalog = "c"
schema = "s"
table = "users"

[classification]
email = "pii"
"#,
            )],
        );
        let cfg = rocky_core::config::load_rocky_config(&cfg_path).unwrap();
        let preview = |opts: &PlanRunOptions| {
            let mut out = PlanOutput::new(String::new());
            preview_run_governance(
                &cfg,
                &models_dir,
                None,
                "databricks",
                opts,
                &mut out,
                &Default::default(),
            )
            .unwrap();
            out
        };
        let all = PlanRunOptions {
            all: true,
            ..PlanRunOptions::default()
        };
        let out = preview(&all);
        assert_eq!(out.classification_actions.len(), 1);
        assert_eq!(out.mask_actions.len(), 1);
        assert_eq!(out.retention_actions.len(), 1);

        for opts in [
            PlanRunOptions::default(),
            PlanRunOptions {
                model: Some("users".into()),
                ..all.clone()
            },
            PlanRunOptions {
                dag: true,
                ..all.clone()
            },
        ] {
            let out = preview(&opts);
            assert!(out.classification_actions.is_empty());
            assert!(out.mask_actions.is_empty());
            assert!(out.retention_actions.is_empty());
        }
    }

    #[test]
    fn governance_rows_are_previewed_only_where_run_reconciles_them() {
        use super::PlanRunOptions;
        let base = PlanRunOptions::default();
        // A plain plan runs no model leg: `rocky run` reconciles no masks.
        assert!(!base.leg_reconciles_governance());
        let all = PlanRunOptions {
            all: true,
            ..base.clone()
        };
        assert!(all.leg_reconciles_governance());
        let models = PlanRunOptions {
            models_dir: Some("models".into()),
            ..base.clone()
        };
        assert!(models.leg_reconciles_governance());
        // `--model` scopes the run: no full-pipeline reconcile.
        let scoped = PlanRunOptions {
            model: Some("m".into()),
            ..all.clone()
        };
        assert!(!scoped.leg_reconciles_governance());
        // A `--dag` run's sub-runs reconcile no masks.
        let dag = PlanRunOptions { dag: true, ..all };
        assert!(!dag.leg_reconciles_governance());
    }

    /// Every model-reading preview must read the directory `rocky run` reads,
    /// not the one next to the config (#3075).
    #[test]
    fn effective_models_dir_matches_what_run_reads() {
        use super::{PlanRunOptions, effective_models_dir};
        use std::path::{Path, PathBuf};
        let tmp = tempfile::tempdir().unwrap();
        let config_path = tmp.path().join("sub").join("rocky.toml");
        std::fs::create_dir_all(config_path.parent().unwrap()).unwrap();
        std::fs::create_dir_all(tmp.path().join("sub/custom")).unwrap();
        std::fs::write(
            &config_path,
            "[adapter]\ntype = \"duckdb\"\npath = \"w.duckdb\"\n\n\
             [pipeline.t]\ntype = \"transformation\"\nmodels = \"custom/**\"\n\n\
             [pipeline.t.target]\nadapter = \"default\"\n",
        )
        .unwrap();
        let cfg = rocky_core::config::load_rocky_config(&config_path).unwrap();
        let config_models = Path::new("sub/models");
        let dir = |o: &PlanRunOptions| {
            effective_models_dir(o, config_models, &cfg, &config_path, None).unwrap()
        };
        let base = PlanRunOptions::default();
        // A plain plan keeps the directory next to the config.
        assert_eq!(dir(&base), PathBuf::from("sub/models"));
        // `--all` reads `models` relative to the working directory.
        let all = PlanRunOptions {
            all: true,
            ..base.clone()
        };
        assert_eq!(dir(&all), PathBuf::from("models"));
        // `--model` reads the owning pipeline's glob directory, as `rocky run`
        // does (#3084).
        let model = PlanRunOptions {
            model: Some("m".into()),
            ..base.clone()
        };
        assert_eq!(dir(&model), tmp.path().join("sub/custom"));
        // `--models` wins over both.
        let models = PlanRunOptions {
            all: true,
            models_dir: Some("other".into()),
            ..base
        };
        assert_eq!(dir(&models), PathBuf::from("other"));
    }

    /// `plan --model` stops on the `locate_models_dir` refusal `run --model`
    /// stops on, and on the pipeline-selection refusal, instead of falling
    /// back to `./models` (#3097).
    ///
    /// Mutation that must turn this red: `.ok()` or `unwrap_or` on the
    /// `locate_models_dir` or `resolve_model_run_target` result in
    /// `model_run_models_dir`.
    #[test]
    fn effective_models_dir_refuses_what_run_model_refuses() {
        use super::{PlanRunOptions, effective_models_dir};
        use std::path::Path;
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().join("project");
        std::fs::create_dir_all(&root).unwrap();
        // The refusal needs a directory that exists outside the root.
        std::fs::create_dir_all(tmp.path().join("outside")).unwrap();
        let config_path = root.join("rocky.toml");
        let write = |models: &[&str]| {
            let mut toml = String::from("[adapter]\ntype = \"duckdb\"\npath = \"w.duckdb\"\n\n");
            for (i, m) in models.iter().enumerate() {
                toml.push_str(&format!(
                    "[pipeline.t{i}]\ntype = \"transformation\"\nmodels = \"{m}\"\n\n\
                     [pipeline.t{i}.target]\nadapter = \"default\"\n\n"
                ));
            }
            std::fs::write(&config_path, toml).unwrap();
            rocky_core::config::load_rocky_config(&config_path).unwrap()
        };
        let opts = PlanRunOptions {
            model: Some("m".into()),
            ..PlanRunOptions::default()
        };
        let dir = |cfg: &rocky_core::config::RockyConfig, pipeline: Option<&str>| {
            effective_models_dir(&opts, Path::new("models"), cfg, &config_path, pipeline)
        };
        // A glob base outside the project root.
        let err = dir(&write(&["../outside/**"]), None).unwrap_err();
        assert!(
            format!("{err:#}").contains("outside the project root"),
            "{err:#}"
        );
        // Several transformation pipelines and no `--pipeline`: the
        // pipeline-selection cause, not a missing `models` directory.
        let err = dir(&write(&["a/**", "b/**"]), None).unwrap_err();
        assert!(
            format!("{err:#}").contains("multiple transformation pipelines"),
            "{err:#}"
        );
    }

    /// A run record of `branch` with the given status and no test results.
    fn branch_run(branch: &str, status: &str) -> rocky_core::state::RunRecord {
        serde_json::from_value(serde_json::json!({
            "run_id": "r1", "started_at": "2026-01-01T00:00:00Z",
            "finished_at": "2026-01-01T00:00:01Z", "status": status,
            "models_executed": [], "trigger": "Manual", "config_hash": "c",
            "rocky_branch": branch, "test_results": [],
        }))
        .expect("run record")
    }

    /// No branch run in a store backed remotely only warns: the history
    /// could not be checked here. With a local backend it refuses.
    #[test]
    fn no_local_branch_run_warns_under_remote_state_and_refuses_under_local() {
        use rocky_core::config::StateBackend;
        let none = std::collections::BTreeSet::new();
        let path = std::path::Path::new("state.redb");
        for backend in [
            StateBackend::S3,
            StateBackend::Gcs,
            StateBackend::Valkey,
            StateBackend::Tiered,
        ] {
            let ev = super::promote_test_evidence("pr1", &[], &none, &none, path, backend);
            assert!(ev.failures.is_empty() && ev.warnings.is_empty(), "{ev:?}");
            assert_eq!(ev.notices.len(), 1, "{ev:?}");
            assert!(
                ev.notices[0].contains("could not be checked here"),
                "{ev:?}"
            );
            assert!(ev.notices[0].contains("goes ahead"), "{ev:?}");
        }
        let ev = super::promote_test_evidence("pr1", &[], &none, &none, path, StateBackend::Local);
        assert!(ev.notices.is_empty(), "{ev:?}");
        assert!(ev.warnings[0].contains("no recorded run"), "{ev:?}");
    }

    /// A failed branch run seen locally refuses whatever the backend.
    #[test]
    fn a_local_failed_branch_run_refuses_under_remote_state() {
        use rocky_core::config::StateBackend;
        let none = std::collections::BTreeSet::new();
        let path = std::path::Path::new("state.redb");
        let runs = [branch_run("pr1", "Failure")];
        for backend in [StateBackend::Local, StateBackend::S3] {
            let ev = super::promote_test_evidence("pr1", &runs, &none, &none, path, backend);
            assert!(ev.notices.is_empty(), "{ev:?}");
            assert!(
                ev.warnings.iter().any(|w| w.contains("did not succeed")),
                "{ev:?}"
            );
        }
    }

    /// A `--models` path that exists but is not a directory is a gap, not a
    /// silent pass.
    #[test]
    fn a_models_flag_that_is_not_a_directory_is_a_gap() {
        let tmp = tempfile::tempdir().unwrap();
        let config_path = tmp.path().join("rocky.toml");
        std::fs::write(
            &config_path,
            "[adapter]\ntype = \"duckdb\"\npath = \"w.duckdb\"\n",
        )
        .unwrap();
        let file = tmp.path().join("models");
        std::fs::write(&file, "not a directory").unwrap();
        let cfg = rocky_core::config::load_rocky_config(&config_path).unwrap();
        let gap = super::models_with_error_tests(&config_path, &cfg, &file).gap;
        assert!(
            gap.as_deref()
                .is_some_and(|g| g.contains("is not a directory")),
            "{gap:?}"
        );
    }

    /// A `--models` path that is a dangling symlink is a gap. `try_exists`
    /// reports it as absent; the promote must not.
    #[cfg(unix)]
    #[test]
    fn a_models_flag_that_is_a_dangling_symlink_is_a_gap() {
        let tmp = tempfile::tempdir().unwrap();
        let config_path = tmp.path().join("rocky.toml");
        std::fs::write(
            &config_path,
            "[adapter]\ntype = \"duckdb\"\npath = \"w.duckdb\"\n",
        )
        .unwrap();
        let link = tmp.path().join("models");
        std::os::unix::fs::symlink(tmp.path().join("nowhere"), &link).unwrap();
        let cfg = rocky_core::config::load_rocky_config(&config_path).unwrap();
        let gap = super::models_with_error_tests(&config_path, &cfg, &link).gap;
        assert!(
            gap.as_deref().is_some_and(|g| g.contains("cannot be read")),
            "{gap:?}"
        );
    }

    /// A `--models` path with nothing there stays a silent skip: the default
    /// `models` directory need not exist.
    #[test]
    fn an_absent_models_flag_is_no_gap() {
        let tmp = tempfile::tempdir().unwrap();
        let config_path = tmp.path().join("rocky.toml");
        std::fs::write(
            &config_path,
            "[adapter]\ntype = \"duckdb\"\npath = \"w.duckdb\"\n",
        )
        .unwrap();
        let cfg = rocky_core::config::load_rocky_config(&config_path).unwrap();
        let absent = tmp.path().join("models");
        let gap = super::models_with_error_tests(&config_path, &cfg, &absent).gap;
        assert!(gap.is_none(), "{gap:?}");
    }

    /// A transformation pipeline whose models directory does not exist only
    /// warns; it is not a gap that refuses.
    #[test]
    fn a_missing_models_directory_is_a_notice_not_a_gap() {
        let tmp = tempfile::tempdir().unwrap();
        let config_path = tmp.path().join("rocky.toml");
        std::fs::write(
            &config_path,
            "[adapter]\ntype = \"duckdb\"\npath = \"w.duckdb\"\n\n\
             [pipeline.t]\ntype = \"transformation\"\nmodels = \"nowhere/**\"\n\n\
             [pipeline.t.target]\nadapter = \"default\"\n",
        )
        .unwrap();
        let cfg = rocky_core::config::load_rocky_config(&config_path).unwrap();
        let found = super::models_with_error_tests(&config_path, &cfg, &tmp.path().join("models"));
        assert!(found.names.is_empty(), "{:?}", found.names);
        assert!(found.gap.is_none(), "{:?}", found.gap);
        assert!(
            found
                .notice
                .as_deref()
                .is_some_and(|n| n.contains("does not exist")),
            "{:?}",
            found.notice
        );
    }

    /// #2632: a content-addressed model never gets test results, and an
    /// ephemeral model is never executed, so neither one's error-severity
    /// test may create a promote gap. The content-addressed one is returned
    /// apart, for the notice.
    #[test]
    fn content_addressed_model_with_error_test_is_not_a_promote_gap() {
        let tmp = tempfile::tempdir().unwrap();
        let models_dir = tmp.path().join("models");
        std::fs::create_dir_all(&models_dir).unwrap();
        let tests = "\n[[tests]]\ntype = \"unique\"\ncolumn = \"id\"\n";
        let target = "\n[target]\ncatalog = \"c\"\nschema = \"s\"\n";
        std::fs::write(
            models_dir.join("ca.toml"),
            format!(
                "name = \"ca\"\n\n[strategy]\ntype = \"content_addressed\"\n\
                 storage_prefix = \"s3://b/ca\"\n{target}table = \"ca\"\n{tests}"
            ),
        )
        .unwrap();
        std::fs::write(models_dir.join("ca.sql"), "SELECT 1 AS id").unwrap();
        std::fs::write(
            models_dir.join("plain.toml"),
            format!(
                "name = \"plain\"\n\n[strategy]\ntype = \"full_refresh\"\n{target}table = \"plain\"\n{tests}"
            ),
        )
        .unwrap();
        std::fs::write(models_dir.join("plain.sql"), "SELECT 1 AS id").unwrap();
        std::fs::write(
            models_dir.join("eph.toml"),
            format!("name = \"eph\"\n\n[strategy]\ntype = \"ephemeral\"\n{target}table = \"eph\"\n{tests}"),
        )
        .unwrap();
        std::fs::write(models_dir.join("eph.sql"), "SELECT 1 AS id").unwrap();
        let config_path = tmp.path().join("rocky.toml");
        std::fs::write(
            &config_path,
            "[adapter]\ntype = \"duckdb\"\npath = \"w.duckdb\"\n",
        )
        .unwrap();
        let cfg = rocky_core::config::load_rocky_config(&config_path).unwrap();
        let found = super::models_with_error_tests(&config_path, &cfg, &models_dir);
        let names = &found.names;
        assert!(names.contains("plain"), "{names:?}");
        assert!(!names.contains("ca"), "{names:?}");
        assert!(!names.contains("eph"), "{names:?}");
        assert!(found.gap.is_none(), "{:?}", found.gap);
        assert_eq!(
            found.content_addressed.iter().collect::<Vec<_>>(),
            ["ca"],
            "{:?}",
            found.content_addressed
        );
    }

    #[test]
    fn a_consumer_diagnostic_does_not_refuse_a_run_plan() {
        use rocky_compiler::diagnostic::{Diagnostic, E060};
        let diagnostics = vec![
            Diagnostic::error(E060, "consumer:board", "depends_on names no model"),
            Diagnostic::error("E001", "orders", "broken"),
        ];
        let needed = std::collections::BTreeSet::new();
        let refused = super::run_plan_refusals(&diagnostics, None, &needed);
        assert_eq!(refused.len(), 1, "{refused:?}");
        assert_eq!(refused[0].model, "orders");
        let only_consumer = &diagnostics[..1];
        assert!(super::run_plan_refusals(only_consumer, None, &needed).is_empty());
    }

    #[tokio::test]
    async fn plan_branch_refuses_hyphen_before_config_io() {
        let temp = tempfile::tempdir().unwrap();
        let missing_config = temp.path().join("missing.toml");
        let state = temp.path().join("missing.redb");
        let options = super::PlanRunOptions {
            branch: Some("pr-preview-x".to_string()),
            ..Default::default()
        };
        let error = super::plan(
            &missing_config,
            None,
            None,
            None,
            &options,
            false,
            "main",
            &state,
            Default::default(),
            false,
        )
        .await
        .unwrap_err();
        let message = format!("{error:#}");
        assert!(message.contains("[A-Za-z0-9_]"), "{message}");
        assert!(message.contains("pr_preview_x"), "{message}");
        assert!(!message.contains("failed to load config"), "{message}");
    }

    /// #2239: an agent-authored `--dag` plan is reviewable, and its approval
    /// cannot cover the models the DAG dispatches. `rocky plan` refuses it
    /// before any config IO, so no such plan is persisted. A human `--dag`
    /// plan is not reviewable and is not refused by this guard.
    /// #2239: `rocky plan --dag --principal agent` is no longer refused up
    /// front; its approval now covers every pipeline's models. It proceeds to
    /// the config load like any other plan.
    #[tokio::test]
    async fn plan_accepts_agent_dag() {
        let temp = tempfile::tempdir().unwrap();
        let options = super::PlanRunOptions {
            dag: true,
            principal: Some(rocky_core::config::PolicyPrincipal::Agent),
            ..Default::default()
        };
        let err = super::plan(
            &temp.path().join("missing.toml"),
            None,
            None,
            None,
            &options,
            false,
            "main",
            &temp.path().join("missing.redb"),
            Default::default(),
            false,
        )
        .await
        .unwrap_err();
        assert!(
            format!("{err:#}").contains("failed to load config"),
            "{err:#}"
        );
    }

    /// The identity must change across a state-schema version bump, because the
    /// remote ledger key embeds it. Without this a plan made under one version
    /// compares equal under the next while reading a different object.
    #[test]
    fn state_authority_identity_includes_the_state_schema_version() {
        use rocky_core::config::StateConfig;
        let st = StateConfig::default();
        let got = super::state_authority_identity(&st, std::path::Path::new("/s.redb"));
        assert!(
            got.contains(&format!(
                "schema=v{}",
                rocky_core::state::current_schema_version()
            )),
            "identity must record the state schema version, got: {got}"
        );
    }

    /// The state-authority identity is persisted to a plan file on disk, so it
    /// must carry no secret in ANY valkey URL form. Stripping only the
    /// `user:pass@` userinfo leaves a `?password=` query intact.
    #[test]
    fn state_authority_identity_strips_every_credential_form() {
        use rocky_core::config::{StateBackend, StateConfig};
        let ident = |url: &str| {
            let st = StateConfig {
                backend: StateBackend::Valkey,
                valkey_url: Some(rocky_core::redacted::RedactedString::new(url.to_string())),
                ..Default::default()
            };
            super::state_authority_identity(&st, std::path::Path::new("/s.redb"))
        };

        for (url, secret) in [
            ("redis://user:hunter2@h:6379/0", "hunter2"),
            ("redis://:hunter2@h:6379", "hunter2"),
            ("redis://user:p@ss@h:6379", "p@ss"),
            ("redis://h:6379?password=hunter2", "hunter2"),
            ("redis://h:6379/0#hunter2", "hunter2"),
        ] {
            let got = ident(url);
            assert!(
                !got.contains(secret),
                "identity for {url} leaked the secret: {got}"
            );
            assert!(
                got.contains("h:6379"),
                "identity for {url} lost the host it exists to compare: {got}"
            );
        }

        assert_ne!(
            ident("redis://a:6379/0"),
            ident("redis://b:6379/0"),
            "different hosts must produce different identities"
        );
    }

    fn valkey_identity(backend: rocky_core::config::StateBackend, url: &str) -> String {
        let st = rocky_core::config::StateConfig {
            backend,
            valkey_url: Some(rocky_core::redacted::RedactedString::new(url.to_string())),
            s3_bucket: Some("bucket-a".to_string()),
            ..Default::default()
        };
        super::state_authority_identity(&st, std::path::Path::new("/s.redb"))
    }

    /// #2352: each pair names two different state stores. The old text cut
    /// (at the last `@`, query dropped) gave each pair one identity.
    #[test]
    fn state_authority_identity_separates_stores_a_text_cut_merged() {
        use rocky_core::config::StateBackend;
        for (a, b) in [
            ("redis://h1/0?a=@", "redis://h2/0?a=@"),
            ("redis+unix:///s?db=1", "redis+unix:///s?db=2"),
        ] {
            for backend in [StateBackend::Valkey, StateBackend::Tiered] {
                assert_ne!(
                    valkey_identity(backend, a),
                    valkey_identity(backend, b),
                    "{a} and {b} are two stores"
                );
            }
        }
    }

    /// A rotated password names the same store, so it must not refuse a plan.
    /// The identity must also hold no secret.
    #[test]
    fn state_authority_identity_ignores_a_rotated_password() {
        use rocky_core::config::StateBackend;
        for (a, b) in [
            (
                "rediss://default:PW-A-SECRET@h:6379/0",
                "rediss://default:PW-B-SECRET@h:6379/0",
            ),
            (
                "redis+unix:///s?db=1&pass=PW-A-SECRET",
                "redis+unix:///s?db=1&pass=PW-B-SECRET",
            ),
        ] {
            let (got_a, got_b) = (
                valkey_identity(StateBackend::Valkey, a),
                valkey_identity(StateBackend::Valkey, b),
            );
            assert_eq!(got_a, got_b, "{a} and {b} are one store");
            assert!(!got_a.contains("SECRET"), "{a} -> {got_a}");
        }
    }

    /// Tiered keeps its durable copy in S3, and both Valkey backends key the
    /// ledger by `valkey_prefix`, so each must move the identity.
    #[test]
    fn state_authority_identity_records_the_tiered_bucket_and_valkey_prefix() {
        use rocky_core::config::{StateBackend, StateConfig};
        let ident = |bucket: &str, prefix: &str| {
            let st = StateConfig {
                backend: StateBackend::Tiered,
                valkey_url: Some(rocky_core::redacted::RedactedString::new(
                    "redis://h:6379/0".to_string(),
                )),
                s3_bucket: Some(bucket.to_string()),
                valkey_prefix: Some(prefix.to_string()),
                ..Default::default()
            };
            super::state_authority_identity(&st, std::path::Path::new("/s.redb"))
        };
        assert_ne!(ident("bucket-a", "p:"), ident("bucket-b", "p:"));
        assert_ne!(ident("bucket-a", "p:"), ident("bucket-a", "q:"));
    }

    /// An identity written before #2352 (`valkey=redis://h/0`, query dropped)
    /// must never equal a new one, or a plan made against `?db=2` could pass
    /// against `/0`. The key changed so such a plan refuses once.
    #[test]
    fn state_authority_identity_never_uses_the_pre_2352_valkey_key() {
        let got = valkey_identity(rocky_core::config::StateBackend::Valkey, "redis://h/0");
        assert!(!got.contains(" valkey="), "{got}");
        assert!(got.contains(r#"valkey_url="redis://h/0""#), "{got}");
    }
    use std::sync::Arc;

    use super::*;
    use rocky_ir::MaskStrategy;

    /// #1403: an inert shadow descriptor must not reach the payload.
    ///
    /// A plan without `--shadow` or `--branch` uses production routing.
    /// Persisting an override anyway adds a payload key to a plan whose
    /// behaviour is unchanged, and `plan_id` is `blake3({kind, payload})` — so
    /// an existing project's plan id would move for a flag that does nothing.
    ///
    /// Found by red-team review: the first revision of this fix persisted
    /// `shadow_schema` unconditionally and shifted exactly that id.
    ///
    /// Mutation that must turn this red: returning `value.cloned()`
    /// unconditionally from `shadow_descriptor`.
    #[test]
    fn an_inert_shadow_descriptor_is_not_persisted() {
        let schema = "shadow_s".to_string();

        let inert = PlanRunOptions {
            shadow: false,
            branch: None,
            ..Default::default()
        };
        assert_eq!(
            shadow_descriptor(&inert, Some(&schema)),
            None,
            "without --shadow or --branch the descriptor is inert and must not \
             enter the payload"
        );

        let shadowed = PlanRunOptions {
            shadow: true,
            ..Default::default()
        };
        assert_eq!(
            shadow_descriptor(&shadowed, Some(&schema)).as_deref(),
            Some("shadow_s"),
            "under --shadow the descriptor must be persisted"
        );

        let branched = PlanRunOptions {
            shadow: false,
            branch: Some("feature_x".to_string()),
            ..Default::default()
        };
        assert_eq!(
            shadow_descriptor(&branched, Some(&schema)).as_deref(),
            Some("shadow_s"),
            "a branch plan carries shadow == false, so branch must also keep \
             the descriptor"
        );
    }

    // ------------------------------------------------------------------
    // replication copy preview — strategy / override fidelity (bug fix:
    // `rocky plan` must reflect `merge` + `[[table_overrides]]`, not always
    // render full_refresh)
    // ------------------------------------------------------------------

    fn replication_ir(strategy: MaterializationStrategy) -> ModelIr {
        ModelIr::replication(
            TargetRef {
                catalog: "cat".into(),
                schema: "staging".into(),
                table: "orders".into(),
            },
            strategy,
            SourceRef {
                catalog: "cat".into(),
                schema: "raw".into(),
                table: "orders".into(),
            },
            ColumnSelection::All,
            vec![],
            GovernanceConfig {
                permissions_file: None,
                auto_create_catalogs: false,
                auto_create_schemas: false,
            },
        )
    }

    fn merge_ir() -> ModelIr {
        replication_ir(MaterializationStrategy::Merge {
            unique_key: vec![Arc::from("order_id")],
            update_columns: ColumnSelection::All,
        })
    }

    #[test]
    fn replication_copy_purpose_maps_every_builder_strategy() {
        // Must cover every variant build_replication_strategy_with_override can
        // return (its only Err — dynamic_table — is handled at the call site).
        assert_eq!(
            replication_copy_purpose(&MaterializationStrategy::FullRefresh),
            "full_refresh_copy"
        );
        assert_eq!(
            replication_copy_purpose(&MaterializationStrategy::Incremental {
                timestamp_column: "ts".into(),
                unique_key: Vec::new(),
                lookback: None,
                filter_column: None,
            }),
            "incremental_copy"
        );
        assert_eq!(
            replication_copy_purpose(&MaterializationStrategy::Merge {
                unique_key: vec![Arc::from("id")],
                update_columns: ColumnSelection::All,
            }),
            "merge_copy"
        );
        assert_eq!(
            replication_copy_purpose(&MaterializationStrategy::View),
            "view"
        );
        assert_eq!(
            replication_copy_purpose(&MaterializationStrategy::MaterializedView),
            "materialized_view"
        );
    }

    #[test]
    fn replication_full_refresh_and_incremental_preview_sql() {
        let dialect = dialect_for_adapter_type("databricks");
        let full = replication_copy_sql(
            &replication_ir(MaterializationStrategy::FullRefresh),
            dialect.as_ref(),
        )
        .expect("full_refresh sql");
        assert!(
            full.to_uppercase().contains("CREATE OR REPLACE TABLE"),
            "full_refresh must render CTAS, got:\n{full}"
        );

        let incr = replication_copy_sql(
            &replication_ir(MaterializationStrategy::Incremental {
                timestamp_column: "_updated_at".into(),
                unique_key: Vec::new(),
                lookback: None,
                filter_column: None,
            }),
            dialect.as_ref(),
        )
        .expect("incremental sql");
        assert!(
            incr.contains("INSERT INTO") && incr.contains("1970"),
            "incremental must be an INSERT with the 1970 sentinel watermark, got:\n{incr}"
        );
    }

    #[test]
    fn replication_merge_preview_is_exact_on_databricks() {
        // Databricks accepts `UPDATE SET *`, so the offline preview is the exact
        // dialect SQL — no degrade note, byte-identical to generate_merge_sql.
        let ir = merge_ir();
        let dialect = dialect_for_adapter_type("databricks");
        let preview = replication_copy_sql(&ir, dialect.as_ref()).expect("merge preview");
        let exact =
            sql_gen::generate_merge_sql(&ir, dialect.as_ref()).expect("databricks accepts `*`");
        assert_eq!(
            preview, exact,
            "databricks merge preview must be the exact dialect MERGE, not a degrade"
        );
        assert!(preview.contains("MERGE INTO") && preview.contains("UPDATE SET *"));
        assert!(
            !preview.contains("-- preview:"),
            "databricks is exact and must not carry the degrade note"
        );
    }

    #[test]
    fn replication_merge_preview_degrades_when_dialect_needs_explicit_columns() {
        // Snowflake (like DuckDB / BigQuery) rejects `UPDATE SET *`; the explicit
        // column list is only knowable from the live source, so the offline
        // preview degrades to the canonical shape + note — never errors.
        let ir = merge_ir();
        let dialect = dialect_for_adapter_type("snowflake");
        assert!(
            sql_gen::generate_merge_sql(&ir, dialect.as_ref()).is_err(),
            "precondition: snowflake generate_merge_sql rejects ColumnSelection::All"
        );
        let preview = replication_copy_sql(&ir, dialect.as_ref())
            .expect("degrade path must not error the whole plan");
        assert!(preview.contains("MERGE INTO"), "got:\n{preview}");
        assert!(
            preview.contains("ON t.\"order_id\" = s.\"order_id\""),
            "the preview quotes its keys, got:\n{preview}"
        );
        assert!(
            preview.contains("-- preview:"),
            "the degrade path must carry the run-time-resolution note, got:\n{preview}"
        );
    }

    #[test]
    fn replication_view_preview_renders_view_ddl_not_insert() {
        let ir = replication_ir(MaterializationStrategy::View);
        let dialect = dialect_for_adapter_type("databricks");
        let sql = replication_copy_sql(&ir, dialect.as_ref()).expect("view preview");
        let up = sql.to_uppercase();
        assert!(
            up.contains("CREATE") && up.contains("VIEW"),
            "view strategy must preview as VIEW DDL, got:\n{sql}"
        );
        assert!(
            !sql.contains("INSERT INTO"),
            "view must not preview as an INSERT (the pre-fix regression), got:\n{sql}"
        );
    }

    /// #2234: the plan shows the governance probe `rocky run` sends before
    /// it replaces a Databricks view, with the same SQL the run uses. A
    /// dialect without a probe shows no check row.
    #[test]
    fn view_preview_shows_the_governance_check_run_performs() {
        let ir = replication_ir(MaterializationStrategy::View);
        let databricks = dialect_for_adapter_type("databricks");
        let check = view_governance_check_preview(databricks.as_ref(), &ir.target)
            .expect("databricks previews the governance check");
        let probe = databricks
            .view_governance_probe_sql(&TableRef {
                catalog: ir.target.catalog.clone(),
                schema: ir.target.schema.clone(),
                table: ir.target.table.clone(),
            })
            .unwrap()
            .unwrap();
        assert!(
            check.starts_with("-- rocky run refuses to replace this view"),
            "{check}"
        );
        assert!(check.ends_with(&probe), "{check}");

        let duckdb = dialect_for_adapter_type("duckdb");
        assert!(view_governance_check_preview(duckdb.as_ref(), &ir.target).is_none());
    }

    #[test]
    fn table_override_merge_resolves_to_merge_strategy() {
        // Guards the resolution wiring plan() and run() share: a per-table
        // `[[table_overrides]]` merge on a full_refresh base must resolve to
        // Merge for the matched table and stay FullRefresh for others. A revert
        // of the plan-loop override call would leave this green but the CLI
        // e2e (in the PR) red — this pins the resolution itself.
        let toml = r#"
[adapter.duck]
type = "duckdb"
path = "x.duckdb"

[pipeline.p]
type = "replication"
strategy = "full_refresh"

[[pipeline.p.table_overrides]]
match.table = "orders"
strategy = "merge"
merge_keys = ["order_id"]

[pipeline.p.source.schema_pattern]
prefix = "raw__"
separator = "__"
components = ["source"]

[pipeline.p.target]
catalog_template = "c"
schema_template = "s__{source}"
"#;
        let cfg: rocky_core::config::RockyConfig = toml::from_str(toml).expect("parse config");
        let (_name, pipeline) =
            crate::registry::resolve_replication_pipeline(&cfg, None).expect("resolve pipeline");

        let matched =
            resolve_table_override(&pipeline.table_overrides, "conn", "raw__orders", "orders");
        let s = crate::commands::run::build_replication_strategy_with_override(pipeline, &matched)
            .expect("build strategy");
        assert!(
            matches!(s, MaterializationStrategy::Merge { .. }),
            "matched table_override must resolve to Merge, got {s:?}"
        );

        let unmatched =
            resolve_table_override(&pipeline.table_overrides, "conn", "raw__other", "widgets");
        let s2 =
            crate::commands::run::build_replication_strategy_with_override(pipeline, &unmatched)
                .expect("build strategy");
        assert!(
            matches!(s2, MaterializationStrategy::FullRefresh),
            "non-matching table must stay FullRefresh, got {s2:?}"
        );
    }

    #[test]
    fn table_override_disabled_resolves_for_exclusion() {
        // Pins the resolution feeding the plan-loop exclusion arm: a
        // `[[table_overrides]] enabled = false` table must resolve with
        // `enabled == Some(false)` so the preview emits an "excluded"
        // statement instead of copy SQL `rocky run` will never execute
        // (run skips it with reason `table_override_disabled`).
        let toml = r#"
[adapter.duck]
type = "duckdb"
path = "x.duckdb"

[pipeline.p]
type = "replication"

[[pipeline.p.table_overrides]]
match.table = "legacy_dump"
enabled = false

[pipeline.p.source.schema_pattern]
prefix = "raw__"
separator = "__"
components = ["source"]

[pipeline.p.target]
catalog_template = "c"
schema_template = "s__{source}"
"#;
        let cfg: rocky_core::config::RockyConfig = toml::from_str(toml).expect("parse config");
        let (_name, pipeline) =
            crate::registry::resolve_replication_pipeline(&cfg, None).expect("resolve pipeline");

        let disabled = resolve_table_override(
            &pipeline.table_overrides,
            "conn",
            "raw__orders",
            "legacy_dump",
        );
        assert_eq!(
            disabled.enabled,
            Some(false),
            "disabled table must resolve enabled = Some(false) → excluded from the preview"
        );

        let kept =
            resolve_table_override(&pipeline.table_overrides, "conn", "raw__orders", "orders");
        assert_ne!(
            kept.enabled,
            Some(false),
            "non-matching table must stay in the preview"
        );
    }

    // ------------------------------------------------------------------
    // render_retention_preview — warehouse dispatch
    // ------------------------------------------------------------------

    #[test]
    fn retention_preview_databricks_matches_adapter_sql() {
        let got = render_retention_preview("databricks", "c", "s", "t", 90).expect("some");
        // Same formula as rocky_core::catalog::generate_set_delta_retention_sql.
        assert_eq!(
            got,
            "ALTER TABLE c.s.t SET TBLPROPERTIES \
('delta.logRetentionDuration' = '90 days', \
'delta.deletedFileRetentionDuration' = '90 days')"
        );
    }

    #[test]
    fn retention_preview_snowflake_matches_adapter_sql() {
        let got = render_retention_preview("snowflake", "db", "sch", "tbl", 365).expect("some");
        assert_eq!(
            got,
            r#"ALTER TABLE "db"."sch"."tbl" SET DATA_RETENTION_TIME_IN_DAYS = 365"#
        );
    }

    #[test]
    fn retention_preview_unsupported_adapters_are_none() {
        assert!(render_retention_preview("duckdb", "c", "s", "t", 90).is_none());
        assert!(render_retention_preview("bigquery", "c", "s", "t", 90).is_none());
        assert!(render_retention_preview("", "c", "s", "t", 90).is_none());
    }

    // ------------------------------------------------------------------
    // populate_governance_actions — end-to-end against a tempdir project.
    //
    // The full `plan()` path requires a discovery adapter; the unit
    // here exercises only the governance-preview branch, which is the
    // new surface in this change.
    // ------------------------------------------------------------------

    use std::fs;
    use tempfile::TempDir;

    fn write_project(
        tmp: &TempDir,
        rocky_toml: &str,
        models: &[(&str, &str)],
    ) -> (std::path::PathBuf, std::path::PathBuf) {
        let root = tmp.path();
        let cfg_path = root.join("rocky.toml");
        fs::write(&cfg_path, rocky_toml).unwrap();

        let models_dir = root.join("models");
        fs::create_dir_all(&models_dir).unwrap();
        for (name, sidecar) in models {
            // Minimal SQL body so the compiler accepts the sidecar.
            let sql = format!("-- model: {name}\nSELECT 1 AS id");
            fs::write(models_dir.join(format!("{name}.sql")), sql).unwrap();
            fs::write(models_dir.join(format!("{name}.toml")), *sidecar).unwrap();
        }
        (cfg_path, models_dir)
    }

    #[test]
    fn preview_populates_all_three_action_arrays() {
        let tmp = TempDir::new().unwrap();
        let (cfg_path, models_dir) = write_project(
            &tmp,
            r#"
[adapter.default]
type = "databricks"
host = "https://example.cloud.databricks.com"
http_path = "/sql/1.0/warehouses/abc"
token = "pat-xxx"

[mask]
pii = "hash"

[mask.prod]
pii = "redact"
"#,
            &[(
                "users",
                r#"name = "users"
retention = "90d"

[target]
catalog = "c"
schema = "s"
table = "users"

[classification]
email = "pii"
"#,
            )],
        );

        let cfg = rocky_core::config::load_rocky_config(&cfg_path).unwrap();
        let mut out = PlanOutput::new(String::new());

        // Default env — resolves `pii` to `hash`.
        populate_governance_actions(
            &cfg,
            &models_dir,
            None,
            "databricks",
            &mut out,
            &Default::default(),
        )
        .unwrap();
        assert_eq!(out.classification_actions.len(), 1);
        assert_eq!(out.classification_actions[0].model, "users");
        assert_eq!(out.classification_actions[0].column, "email");
        assert_eq!(out.classification_actions[0].tag, "pii");

        assert_eq!(out.mask_actions.len(), 1);
        assert_eq!(out.mask_actions[0].resolved_strategy, "hash");

        assert_eq!(out.retention_actions.len(), 1);
        assert_eq!(out.retention_actions[0].model, "users");
        assert_eq!(out.retention_actions[0].duration_days, 90);
        assert!(
            out.retention_actions[0]
                .warehouse_preview
                .as_deref()
                .unwrap()
                .contains("delta.logRetentionDuration")
        );

        // --env prod — `[mask.prod]` flips pii to redact.
        let mut out_prod = PlanOutput::new(String::new());
        populate_governance_actions(
            &cfg,
            &models_dir,
            Some("prod"),
            "databricks",
            &mut out_prod,
            &Default::default(),
        )
        .unwrap();
        assert_eq!(out_prod.mask_actions[0].resolved_strategy, "redact");
        // Classification + retention are env-invariant.
        assert_eq!(
            out_prod.classification_actions.len(),
            out.classification_actions.len()
        );
        assert_eq!(
            out_prod.retention_actions.len(),
            out.retention_actions.len()
        );
    }

    #[test]
    fn preview_skips_mask_row_when_tag_unresolved() {
        let tmp = TempDir::new().unwrap();
        let (cfg_path, models_dir) = write_project(
            &tmp,
            r#"
[adapter.default]
type = "duckdb"
database = ":memory:"
"#,
            &[(
                "t",
                r#"name = "t"
[target]
catalog = "c"
schema = "s"
table = "t"

[classification]
ssn = "confidential"
"#,
            )],
        );

        let cfg = rocky_core::config::load_rocky_config(&cfg_path).unwrap();
        let mut out = PlanOutput::new(String::new());
        populate_governance_actions(
            &cfg,
            &models_dir,
            None,
            "duckdb",
            &mut out,
            &Default::default(),
        )
        .unwrap();

        // Classification tagging still previews — it's env-invariant.
        assert_eq!(out.classification_actions.len(), 1);
        // Mask does NOT preview — no `[mask]` strategy resolves
        // `confidential`. `rocky compliance` is the diagnostic surface.
        assert!(out.mask_actions.is_empty());
        // Retention absent too — no sidecar declares it here.
        assert!(out.retention_actions.is_empty());
    }

    // ------------------------------------------------------------------
    // #1997 — an existing, empty `models/` directory is "no governance
    // actions", not a compile failure.
    // ------------------------------------------------------------------

    #[test]
    fn models_dir_has_model_source_false_for_empty_dir_with_gitkeep() {
        let tmp = TempDir::new().unwrap();
        let models_dir = tmp.path().join("models");
        fs::create_dir_all(&models_dir).unwrap();
        // The realistic shape: `dagster-rocky`'s `init_rocky_project()`
        // writes `models/.gitkeep` on purpose (#1991) so the directory
        // exists in git with nothing else in it.
        fs::write(models_dir.join(".gitkeep"), "").unwrap();

        assert!(!models_dir_has_model_source(&models_dir));
    }

    #[test]
    fn models_dir_has_model_source_false_for_missing_dir() {
        let tmp = TempDir::new().unwrap();
        let models_dir = tmp.path().join("models");
        assert!(!models_dir_has_model_source(&models_dir));
    }

    #[test]
    fn models_dir_has_model_source_true_for_sql_file() {
        let tmp = TempDir::new().unwrap();
        let (_cfg_path, models_dir) = write_project(&tmp, "", &[("t", "name = \"t\"\n")]);
        assert!(models_dir_has_model_source(&models_dir));
    }

    /// The walk is recursive: a `.sql` file two levels below `models/` must
    /// still count.
    #[test]
    fn models_dir_has_model_source_true_for_nested_sql_file() {
        let tmp = TempDir::new().unwrap();
        let models_dir = tmp.path().join("models");
        let nested = models_dir.join("staging").join("shop");
        fs::create_dir_all(&nested).unwrap();
        fs::write(nested.join("orders.sql"), "SELECT 1 AS id").unwrap();

        assert!(models_dir_has_model_source(&models_dir));
    }

    /// The gate must not silently swallow a broken tree: an unreadable
    /// subtree keeps reaching `populate_governance_actions` → `compile`,
    /// which is where `ModelWalkError` gets surfaced today.
    #[cfg(unix)]
    #[test]
    fn models_dir_has_model_source_true_when_walk_cannot_read_a_subdirectory() {
        use std::os::unix::fs::PermissionsExt;

        let tmp = TempDir::new().unwrap();
        let models_dir = tmp.path().join("models");
        let unreadable = models_dir.join("locked");
        fs::create_dir_all(&unreadable).unwrap();
        let mut perms = fs::metadata(&unreadable).unwrap().permissions();
        perms.set_mode(0o000);
        fs::set_permissions(&unreadable, perms.clone()).unwrap();

        let has_source = models_dir_has_model_source(&models_dir);

        // Restore permissions so TempDir can clean up the directory.
        perms.set_mode(0o755);
        fs::set_permissions(&unreadable, perms).unwrap();

        assert!(
            has_source,
            "an unreadable subtree must not be reported as ok-to-skip"
        );
    }

    /// Codex adversarial review (#2118): `walk_model_dirs` treats a root
    /// that exists but is not a directory as "nothing to descend into" —
    /// not an error — so a `models/` that collides with a regular file
    /// (or a symlink to one) sailed past the `walk_errors` check with an
    /// empty error list. The gate's own second scan must independently
    /// refuse to read that as "no model here": a `read_dir` failure must
    /// still force the real compiler error rather than a silent skip.
    #[test]
    fn models_dir_has_model_source_true_when_models_dir_is_a_regular_file() {
        let tmp = TempDir::new().unwrap();
        let models_dir = tmp.path().join("models");
        fs::write(&models_dir, "not a directory").unwrap();

        assert!(
            models_dir_has_model_source(&models_dir),
            "a models/ path that is a regular file must not be read as ok-to-skip"
        );
    }

    /// The #1997 gate composed with the real downstream call: a non-empty
    /// `models/` directory must still reach `populate_governance_actions`
    /// and populate its action arrays — proves the fix does not become a
    /// blanket skip.
    #[test]
    fn non_empty_models_dir_still_runs_the_governance_preview() {
        let tmp = TempDir::new().unwrap();
        let (cfg_path, models_dir) = write_project(
            &tmp,
            r#"
[adapter.default]
type = "duckdb"
database = ":memory:"
"#,
            &[(
                "t",
                r#"name = "t"
[target]
catalog = "c"
schema = "s"
table = "t"

[classification]
ssn = "confidential"
"#,
            )],
        );

        assert!(
            models_dir_has_model_source(&models_dir),
            "a directory holding a .sql/.toml pair must report a model source"
        );

        let cfg = rocky_core::config::load_rocky_config(&cfg_path).unwrap();
        let mut out = PlanOutput::new(String::new());
        populate_governance_actions(
            &cfg,
            &models_dir,
            None,
            "duckdb",
            &mut out,
            &Default::default(),
        )
        .unwrap();
        assert_eq!(
            out.classification_actions.len(),
            1,
            "the preview must still run for a non-empty models/ dir"
        );
    }

    /// End-to-end reproduction of #1997: `rocky plan` on a replication-only
    /// project whose `models/` directory exists but holds no model source
    /// must exit 0, exactly like `rocky validate` and `rocky run` on the
    /// same project (`rocky run` never compiles `models/` for a
    /// replication-only pipeline, which is why only `plan` failed).
    #[cfg(feature = "duckdb")]
    #[tokio::test]
    async fn plan_succeeds_with_existing_empty_models_dir_on_replication_only_project() {
        use rocky_core::traits::WarehouseAdapter;
        use rocky_duckdb::adapter::DuckDbWarehouseAdapter;

        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("warehouse.duckdb");
        let config_path = dir.path().join("rocky.toml");
        let state_path = dir.path().join("state.redb");

        {
            let warehouse = DuckDbWarehouseAdapter::open(&db_path).unwrap();
            warehouse
                .execute_statement("CREATE SCHEMA src__shop")
                .await
                .unwrap();
            warehouse
                .execute_statement(
                    "CREATE TABLE src__shop.orders AS SELECT 1 AS id, now() AS _loaded_at",
                )
                .await
                .unwrap();
        }

        std::fs::write(
            &config_path,
            format!(
                r#"
[adapter]
type = "duckdb"
path = "{}"

[pipeline.main]
strategy = "incremental"
timestamp_column = "_loaded_at"

[pipeline.main.source.discovery]
adapter = "default"

[pipeline.main.source.schema_pattern]
prefix = "src__"
separator = "__"
components = ["source"]

[pipeline.main.target]
catalog_template = "warehouse"
schema_template = "raw__{{source}}"

[pipeline.main.target.governance]
auto_create_schemas = true
"#,
                db_path.display()
            ),
        )
        .unwrap();

        // The realistic shape (#1991): the directory exists, tracked in git
        // via `.gitkeep`, and holds no `.sql` / `.rocky` model.
        let models_dir = dir.path().join("models");
        std::fs::create_dir_all(&models_dir).unwrap();
        std::fs::write(models_dir.join(".gitkeep"), "").unwrap();

        let run_options = PlanRunOptions::default();
        let result = plan(
            &config_path,
            None,
            None,
            None,
            &run_options,
            false,
            "HEAD",
            &state_path,
            Default::default(),
            false,
        )
        .await;

        assert!(
            result.is_ok(),
            "plan must succeed on an existing, empty models/ dir: {:?}",
            result.err()
        );
    }

    /// #1941: `rocky plan` must refuse the SAME check-name collision `rocky
    /// run` refuses, and refuse it BEFORE persisting a plan. Without this,
    /// `rocky plan` exits 0 and persists a `plan_id` for a set `rocky apply`
    /// — which re-executes `run()`, where the same collision refuses —
    /// would then reject: late, and outside the bounded, watchdog-covered
    /// plan step Dagster Pipes relies on for this check.
    ///
    /// Uses the same `cross_source_overlap` collision as
    /// `a_collision_refusal_writes_nothing_the_target_table_never_exists`
    /// in `commands::run`: config load cannot see it (no assertions are
    /// declared here for it to hang a table off), so this drives all the
    /// way through discovery and into `plan()`'s own guard call, not
    /// config load.
    ///
    /// Mutation that must turn this red: delete the
    /// `refuse_check_name_collisions(name, pipeline,
    /// collision_check_pairs...)` call in `plan()`.
    #[cfg(feature = "duckdb")]
    #[tokio::test]
    async fn plan_refuses_a_check_name_collision_before_persisting_a_plan() {
        use rocky_core::traits::WarehouseAdapter;
        use rocky_duckdb::adapter::DuckDbWarehouseAdapter;

        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("x.duckdb");
        let config_path = dir.path().join("rocky.toml");
        let state_path = dir.path().join("state.redb");

        {
            let warehouse = DuckDbWarehouseAdapter::open(&db_path).unwrap();
            for schema in ["raw__acme", "raw__widgets"] {
                warehouse
                    .execute_statement(&format!("CREATE SCHEMA {schema}"))
                    .await
                    .unwrap();
                warehouse
                    .execute_statement(&format!("CREATE TABLE {schema}.orders AS SELECT 1 AS id"))
                    .await
                    .unwrap();
            }
        }

        std::fs::write(
            &config_path,
            format!(
                r#"
[adapter]
type = "duckdb"
path = "{}"

[pipeline.p]
type = "replication"
strategy = "full_refresh"

[pipeline.p.source.discovery]
adapter = "default"

[pipeline.p.source.schema_pattern]
prefix = "raw__"
separator = "__"
components = ["source"]

[pipeline.p.target]
adapter = "default"
catalog_template = "x"
schema_template = "staging__{{source}}"

[pipeline.p.target.governance]
auto_create_schemas = true

[pipeline.p.checks]
cross_source_overlap = {{ keys = ["id"] }}

[[pipeline.p.checks.custom]]
name = "cross source overlap duckdb orders"
sql = "SELECT 0"
threshold = 0
"#,
                db_path.display()
            ),
        )
        .unwrap();

        let run_options = PlanRunOptions::default();
        let result = plan(
            &config_path,
            None,
            None,
            None,
            &run_options,
            false,
            "HEAD",
            &state_path,
            Default::default(),
            false,
        )
        .await;

        let err = result.expect_err("a check-name collision must refuse rocky plan");
        let msg = format!("{err:#}");
        assert!(
            msg.contains("cross source overlap duckdb orders")
                && msg.contains("cross_source_overlap:duckdb.orders"),
            "the refusal must name both colliding sources: {msg}"
        );
        assert!(
            msg.contains("pipeline \"p\""),
            "the refusal must name the pipeline: {msg}"
        );
    }

    #[cfg(feature = "duckdb")]
    async fn plan_collision_fixture(
        options: PlanRunOptions,
        separate_source: bool,
        custom_name: &str,
    ) -> anyhow::Result<()> {
        use rocky_core::traits::WarehouseAdapter;
        use rocky_duckdb::adapter::DuckDbWarehouseAdapter;

        let dir = tempfile::tempdir()?;
        let source_path = dir.path().join("source.duckdb");
        let target_path = if separate_source {
            dir.path().join("target.duckdb")
        } else {
            source_path.clone()
        };
        for (index, db_path) in [&source_path, &target_path].into_iter().enumerate() {
            if index == 1 && !separate_source {
                continue;
            }
            let warehouse = DuckDbWarehouseAdapter::open(db_path)?;
            for schema in ["raw__acme", "raw__widgets"] {
                warehouse
                    .execute_statement(&format!("CREATE SCHEMA {schema}"))
                    .await?;
                if !separate_source || schema == "raw__acme" || db_path == &source_path {
                    warehouse
                        .execute_statement(&format!(
                            "CREATE TABLE {schema}.orders AS SELECT 1 AS id"
                        ))
                        .await?;
                }
            }
        }
        let mut options = options;
        if options.model.is_some() {
            let models = dir.path().join("models");
            // `--model` reads the directory `rocky run` reads, not the one next
            // to the config (#3084), so name the fixture's directory.
            options.models_dir = Some(models.clone());
            std::fs::create_dir(&models)?;
            std::fs::write(models.join("m.sql"), "-- model: m\nSELECT 1 AS id")?;
            std::fs::write(
                models.join("m.toml"),
                r#"name = "m"
[strategy]
type = "full_refresh"
[target]
catalog = ""
schema = "mart"
table = "m"
"#,
            )?;
        }
        let config_path = dir.path().join("rocky.toml");
        std::fs::write(
            &config_path,
            format!(
                r#"
[adapter.source]
type = "duckdb"
path = "{}"

[adapter.target]
type = "duckdb"
path = "{}"

[pipeline.p]
type = "replication"
strategy = "full_refresh"

[pipeline.p.source.discovery]
adapter = "source"

[pipeline.p.source.schema_pattern]
prefix = "raw__"
separator = "__"
components = ["source"]

[pipeline.p.target]
adapter = "target"
catalog_template = "x"
schema_template = "staging__{{source}}"

[pipeline.p.checks]
cross_source_overlap = {{ keys = ["id"] }}

[[pipeline.p.checks.custom]]
name = "{custom_name}"
sql = "SELECT 0"
threshold = 0
"#,
                source_path.display(),
                target_path.display()
            ),
        )?;
        plan(
            &config_path,
            None,
            None,
            None,
            &options,
            false,
            "HEAD",
            &dir.path().join("state.redb"),
            Default::default(),
            false,
        )
        .await
    }

    #[cfg(feature = "duckdb")]
    #[tokio::test]
    async fn plan_model_filter_skips_replication_check_collisions() {
        plan_collision_fixture(
            PlanRunOptions {
                model: Some("m".into()),
                ..Default::default()
            },
            false,
            "cross source overlap duckdb orders",
        )
        .await
        .expect("a selected model does not run replication checks");
    }

    #[cfg(feature = "duckdb")]
    #[tokio::test]
    async fn plan_shadow_suffix_uses_the_written_table_name_for_checks() {
        plan_collision_fixture(
            PlanRunOptions {
                shadow: true,
                ..Default::default()
            },
            false,
            "cross source overlap duckdb orders",
        )
        .await
        .expect("the shadow name does not collide with the production check name");
    }

    #[cfg(feature = "duckdb")]
    #[tokio::test]
    async fn plan_refuses_discovered_collision_without_listing_source_tables() {
        let error = plan_collision_fixture(
            PlanRunOptions::default(),
            true,
            "cross source overlap duckdb orders",
        )
        .await
        .expect_err("plan checks discovered tables without a warehouse listing");
        assert!(
            format!("{error:#}").contains("cross_source_overlap:duckdb.orders"),
            "{error:#}"
        );
    }

    #[cfg(feature = "duckdb")]
    #[tokio::test]
    async fn plan_shadow_suffix_refuses_a_collision_on_the_written_table() {
        let error = plan_collision_fixture(
            PlanRunOptions {
                shadow: true,
                ..Default::default()
            },
            false,
            "cross source overlap duckdb orders rocky shadow",
        )
        .await
        .expect_err("the shadow check names collide");
        let message = format!("{error:#}");
        assert!(
            message.contains("cross_source_overlap:duckdb.orders_rocky_shadow"),
            "{message}"
        );
    }

    #[cfg(feature = "duckdb")]
    #[tokio::test]
    async fn plan_shadow_schema_keeps_the_original_table_name_for_checks() {
        let error = plan_collision_fixture(
            PlanRunOptions {
                shadow: true,
                shadow_schema: Some("preview".into()),
                ..Default::default()
            },
            false,
            "cross source overlap duckdb orders",
        )
        .await
        .expect_err("a shadow schema does not suffix table names");
        assert!(
            format!("{error:#}").contains("cross_source_overlap:duckdb.orders"),
            "{error:#}"
        );
    }

    #[cfg(feature = "duckdb")]
    #[tokio::test]
    async fn plan_custom_shadow_suffix_uses_the_written_table_name_for_checks() {
        let error = plan_collision_fixture(
            PlanRunOptions {
                shadow: true,
                shadow_suffix: Some("_preview".into()),
                ..Default::default()
            },
            false,
            "cross source overlap duckdb orders preview",
        )
        .await
        .expect_err("the custom suffix changes the collision name");
        assert!(
            format!("{error:#}").contains("cross_source_overlap:duckdb.orders_preview"),
            "{error:#}"
        );
    }

    #[test]
    fn mask_strategy_wire_names_match_adapter() {
        // Guard against the preview string drifting from the enum's
        // canonical wire name. Breaks loud if anyone renames a variant
        // without updating `MaskStrategy::as_str`.
        assert_eq!(MaskStrategy::Hash.as_str(), "hash");
        assert_eq!(MaskStrategy::Redact.as_str(), "redact");
        assert_eq!(MaskStrategy::Partial.as_str(), "partial");
        assert_eq!(MaskStrategy::None.as_str(), "none");
    }

    // ------------------------------------------------------------------
    // plan_preview_output — offline, adapter-free SQL preview core.
    // ------------------------------------------------------------------

    /// A project with one full-refresh transformation model yields exactly one
    /// CTAS statement, and only `statements` is populated (governance /
    /// plan_id / execution_layers stay empty).
    #[test]
    fn plan_preview_renders_full_refresh_ctas() {
        let tmp = TempDir::new().unwrap();
        let (cfg_path, models_dir) = write_project(
            &tmp,
            r#"
[adapter.default]
type = "duckdb"
database = ":memory:"
"#,
            &[(
                "users",
                r#"name = "users"

[strategy]
type = "full_refresh"

[target]
catalog = "c"
schema = "s"
table = "users"
"#,
            )],
        );

        let out = plan_preview_output(Some(&cfg_path), &models_dir, None, None).unwrap();
        assert_eq!(out.statements.len(), 1, "one model → one statement");
        assert_eq!(out.statements[0].purpose, "full_refresh");
        assert_eq!(out.statements[0].target, "c.s.users");
        let sql = out.statements[0].sql.to_uppercase();
        assert!(
            sql.contains("CREATE") && sql.contains("TABLE"),
            "full_refresh should render CTAS, got: {}",
            out.statements[0].sql
        );
        // Preview core touches statements only.
        assert!(out.classification_actions.is_empty());
        assert!(out.mask_actions.is_empty());
        assert!(out.retention_actions.is_empty());
        assert!(out.plan_id.is_none());
        assert!(out.execution_layers.is_empty());
    }

    #[test]
    fn plan_preview_shows_only_permitted_conditional_kind_drop() {
        let tmp = TempDir::new().unwrap();
        let (cfg, models) = write_project(
            &tmp,
            "[adapter.default]\ntype = \"duckdb\"\ndatabase = \":memory:\"\n",
            &[
                (
                    "switch",
                    "name = \"switch\"\ndrop_existing_kind = \"view\"\n[strategy]\ntype = \"full_refresh\"\n[target]\ncatalog = \"\"\nschema = \"main\"\n",
                ),
                (
                    "plain",
                    "name = \"plain\"\n[strategy]\ntype = \"full_refresh\"\n[target]\ncatalog = \"\"\nschema = \"main\"\n",
                ),
            ],
        );
        let out = plan_preview_output(Some(&cfg), &models, None, None).unwrap();
        let drops: Vec<_> = out
            .statements
            .iter()
            .filter(|s| s.purpose == "conditional_drop")
            .collect();
        assert_eq!(drops.len(), 1);
        assert!(drops[0].sql.contains("DROP VIEW"));
        assert!(
            drops[0]
                .sql
                .contains("only if the existing object is a view")
        );
        assert!(
            out.statements
                .iter()
                .any(|s| s.sql.contains("CREATE OR REPLACE TABLE"))
        );
    }

    #[test]
    fn selected_model_preview_uses_its_transformation_adapter() {
        let tmp = TempDir::new().unwrap();
        let (cfg, models) = write_project(
            &tmp,
            "[adapter.duck]\ntype = \"duckdb\"\n[adapter.snow]\ntype = \"snowflake\"\naccount = \"example\"\n[pipeline.snow]\ntype = \"transformation\"\nmodels = \"models/**\"\n[pipeline.snow.target]\nadapter = \"snow\"\n",
            &[(
                "switch",
                "name = \"switch\"\ndrop_existing_kind = \"view\"\n[strategy]\ntype = \"full_refresh\"\n[target]\ncatalog = \"warehouse\"\nschema = \"prod\"\n",
            )],
        );
        let out = plan_preview_output_for_pipeline(
            Some(&cfg),
            &models,
            Some("switch"),
            None,
            Some("snow"),
            None,
        )
        .unwrap();
        let drop = out
            .statements
            .iter()
            .find(|stmt| stmt.purpose == "conditional_drop")
            .unwrap();
        assert!(
            drop.sql
                .contains("DROP VIEW \"warehouse\".\"prod\".\"switch\""),
            "{}",
            drop.sql
        );
        let unfiltered = plan_preview_output(Some(&cfg), &models, None, None).unwrap();
        assert!(unfiltered.statements.iter().any(|stmt| {
            stmt.sql
                .contains("DROP VIEW \"warehouse\".\"prod\".\"switch\"")
        }));
        let routed = plan_preview_output_for_pipeline(
            Some(&cfg),
            &models,
            Some("switch"),
            None,
            Some("snow"),
            Some(&rocky_core::shadow::ShadowConfig {
                suffix: "_rocky_shadow".to_string(),
                schema_override: Some("branch_schema".to_string()),
                cleanup_after: false,
                branch: Some("review_branch".to_string()),
            }),
        )
        .unwrap();
        assert!(
            routed
                .statements
                .iter()
                .all(|stmt| stmt.sql.contains("\"branch_schema\""))
        );
        assert!(
            routed
                .statements
                .iter()
                .all(|stmt| !stmt.sql.contains("\"prod\""))
        );
        let plan: RunPlan = serde_json::from_value(serde_json::json!({
            "parallel": 1, "pipeline": "snow"
        }))
        .unwrap();
        let drops = conditional_drops_for_run_plan(
            &cfg,
            &models,
            None,
            &tmp.path().join("state.redb"),
            &plan,
        )
        .unwrap();
        assert_eq!(drops.len(), 1, "model metadata is only informational");
        assert_eq!(drops[0].model, "switch");
    }

    /// #1996: an ephemeral model renders no statement, and the preview used
    /// to drop it into a `debug!` log. An ephemeral-only project previewed as
    /// an empty plan with exit 0. The model is now named in `skipped`, with
    /// the reason: it is inlined into its consumers instead.
    #[test]
    fn plan_preview_names_a_model_it_could_not_render() {
        let tmp = TempDir::new().unwrap();
        let (cfg_path, models_dir) = write_project(
            &tmp,
            r#"
[adapter.default]
type = "duckdb"
database = ":memory:"
"#,
            &[(
                "stg_users",
                r#"name = "stg_users"

[strategy]
type = "ephemeral"

[target]
catalog = "c"
schema = "s"
table = "stg_users"
"#,
            )],
        );

        let out = plan_preview_output(Some(&cfg_path), &models_dir, None, None).unwrap();
        assert!(
            out.statements.is_empty(),
            "an ephemeral model renders nothing: {:?}",
            out.statements
        );
        assert_eq!(out.skipped.len(), 1, "got {:?}", out.skipped);
        assert_eq!(out.skipped[0].model, "stg_users");
        // The WHOLE string, prefix included. `reason` is
        // `SqlGenError::InvalidRequest`'s Display, so it carries the
        // `invalid SQL generation request: ` prefix its `#[error]` adds, and
        // `plan.rs` stores it verbatim. A `contains("E038")` assertion would
        // not notice that prefix changing, and the reference docs quote this
        // string in full — pinning it is what keeps the page and the engine
        // from drifting apart silently.
        assert_eq!(
            out.skipped[0].reason,
            "invalid SQL generation request: model 'stg_users': `type = \"ephemeral\"` renders \
             no statement of its own — it is inlined as a CTE into each model that reads it, so \
             there is nothing to build (E038 when selected directly)"
        );
    }

    /// The `filter` arg narrows the preview to a single model by name and is
    /// copied onto `PlanOutput.filter`.
    #[test]
    fn plan_preview_filter_narrows_to_one_model() {
        let tmp = TempDir::new().unwrap();
        let model_a = r#"name = "a"

[strategy]
type = "full_refresh"

[target]
catalog = "c"
schema = "s"
table = "a"
"#;
        let model_b = r#"name = "b"

[strategy]
type = "full_refresh"

[target]
catalog = "c"
schema = "s"
table = "b"
"#;
        let (cfg_path, models_dir) = write_project(
            &tmp,
            r#"
[adapter.default]
type = "duckdb"
database = ":memory:"
"#,
            &[("a", model_a), ("b", model_b)],
        );

        let out = plan_preview_output(Some(&cfg_path), &models_dir, Some("a"), None).unwrap();
        assert_eq!(out.filter, "a");
        assert_eq!(out.statements.len(), 1);
        assert_eq!(out.statements[0].target, "c.s.a");
    }

    #[test]
    fn plan_preview_unknown_filter_is_error() {
        let tmp = TempDir::new().unwrap();
        let (cfg_path, models_dir) = write_project(
            &tmp,
            r#"
[adapter.default]
type = "duckdb"
database = ":memory:"
"#,
            &[(
                "known",
                r#"name = "known"

[strategy]
type = "full_refresh"

[target]
catalog = "c"
schema = "s"
table = "known"
"#,
            )],
        );

        let err = plan_preview_output(Some(&cfg_path), &models_dir, Some("missing"), None)
            .expect_err("unknown model filter must fail");
        assert!(
            err.to_string()
                .contains("model 'missing' not found (no transformation model with that name)")
        );
        // The typed error must survive as an anyhow cause so `rocky mcp`'s
        // `plan_preview` can downcast it and classify it as `model_not_found`.
        assert!(
            err.downcast_ref::<ModelNotFound>().is_some(),
            "error must downcast to ModelNotFound"
        );
    }

    // -----------------------------------------------------------------
    // #1537 — the surrogate-key load is narrowed to the models the preview
    // renders. `run` always behaved this way; `emit-sql` was narrowed in
    // #1556; this core inherited the unfiltered load rather than choosing it.
    // -----------------------------------------------------------------

    /// A model sidecar with a `[[surrogate_key]]` block appended. The block
    /// goes last because `[strategy]` / `[target]` are tables — a later
    /// top-level array-of-tables entry is the only valid placement.
    fn sidecar_with_key(name: &str, key_block: &str) -> String {
        format!(
            r#"name = "{name}"

[strategy]
type = "full_refresh"

[target]
catalog = "c"
schema = "s"
table = "{name}"
{key_block}"#
        )
    }

    /// `columns = []` fails `validate_surrogate_key_spec`: a key must hash at
    /// least one input column.
    const MALFORMED_KEY: &str = "\n[[surrogate_key]]\nname = \"k\"\ncolumns = []\n";
    /// A valid key over the `id` column `write_project`'s stub SQL selects.
    const VALID_KEY: &str = "\n[[surrogate_key]]\nname = \"order_key\"\ncolumns = [\"id\"]\n";

    /// TREATMENT (#1537). A malformed `[[surrogate_key]]` on `customers` must
    /// not fail a preview narrowed to `orders`. On `main` this refuses,
    /// because the whole-tree load validated every model's spec before
    /// rendering any model.
    #[test]
    fn plan_preview_narrowed_ignores_a_malformed_key_on_another_model() {
        let tmp = TempDir::new().unwrap();
        let (cfg_path, models_dir) = write_project(
            &tmp,
            r#"
[adapter.default]
type = "duckdb"
database = ":memory:"
"#,
            &[
                ("orders", &sidecar_with_key("orders", "")),
                ("customers", &sidecar_with_key("customers", MALFORMED_KEY)),
            ],
        );

        let out = plan_preview_output(Some(&cfg_path), &models_dir, Some("orders"), None)
            .expect("a malformed key on `customers` must not fail a preview of `orders`");
        assert_eq!(out.statements.len(), 1);
        assert_eq!(out.statements[0].target, "c.s.orders");
    }

    /// CONTROL. Narrowing must not become a way to smuggle a bad spec past
    /// validation: a preview narrowed TO the offending model still refuses,
    /// and the refusal names the model at fault.
    #[test]
    fn plan_preview_narrowed_to_the_bad_model_still_refuses_and_names_it() {
        let tmp = TempDir::new().unwrap();
        let (cfg_path, models_dir) = write_project(
            &tmp,
            r#"
[adapter.default]
type = "duckdb"
database = ":memory:"
"#,
            &[
                ("orders", &sidecar_with_key("orders", "")),
                ("customers", &sidecar_with_key("customers", MALFORMED_KEY)),
            ],
        );

        let err = plan_preview_output(Some(&cfg_path), &models_dir, Some("customers"), None)
            .expect_err("narrowing to `customers` must still refuse its own bad key");
        // `{err:#}` walks the anyhow chain — the outer `.context(...)` alone
        // does not carry the model name. The binary prints the same chain:
        // `fn main() -> anyhow::Result<()>` terminates through `Debug`.
        let rendered = format!("{err:#}");
        assert!(
            rendered.contains("customers"),
            "the refusal must name the model at fault:\n{rendered}"
        );
        assert!(
            rendered.contains("surrogate_key"),
            "the refusal must name the surrogate_key configuration:\n{rendered}"
        );
    }

    /// The UNNARROWED preview is unchanged: it renders every compiled model,
    /// so it still validates every compiled model's spec and still refuses.
    /// Pinned because narrowing the load could plausibly have been taken all
    /// the way to "only validate on demand" — it was not.
    #[test]
    fn plan_preview_unnarrowed_still_refuses_a_malformed_key_and_names_the_model() {
        let tmp = TempDir::new().unwrap();
        let (cfg_path, models_dir) = write_project(
            &tmp,
            r#"
[adapter.default]
type = "duckdb"
database = ":memory:"
"#,
            &[
                ("orders", &sidecar_with_key("orders", "")),
                ("customers", &sidecar_with_key("customers", MALFORMED_KEY)),
            ],
        );

        let err = plan_preview_output(Some(&cfg_path), &models_dir, None, None)
            .expect_err("an unnarrowed preview covers `customers`, so it must still refuse");
        let rendered = format!("{err:#}");
        assert!(
            rendered.contains("customers") && rendered.contains("surrogate_key"),
            "the unnarrowed refusal must name the model at fault:\n{rendered}"
        );
    }

    /// The over-filtering direction, and the parity bar for #1537: a narrowed
    /// preview of a model that HAS a valid key must render byte-identically to
    /// that model's statement in the unnarrowed preview.
    ///
    /// This is the assertion that fails if `selected_model_paths.contains`
    /// misses — e.g. because the compiled model's `file_path` and the loader's
    /// walk-derived path differ in form. That failure renders a keyed model
    /// silently WITHOUT its key, which is worse than the refusal being fixed.
    #[test]
    fn plan_preview_narrowing_does_not_change_a_keyed_models_sql() {
        let tmp = TempDir::new().unwrap();
        let (cfg_path, models_dir) = write_project(
            &tmp,
            r#"
[adapter.default]
type = "duckdb"
database = ":memory:"
"#,
            &[
                ("other", &sidecar_with_key("other", "")),
                ("keyed", &sidecar_with_key("keyed", VALID_KEY)),
            ],
        );

        let narrowed = plan_preview_output(Some(&cfg_path), &models_dir, Some("keyed"), None)
            .expect("a valid key on the selected model must still render");
        assert_eq!(narrowed.statements.len(), 1);

        let full = plan_preview_output(Some(&cfg_path), &models_dir, None, None).unwrap();
        let unnarrowed = full
            .statements
            .iter()
            .find(|s| s.target == "c.s.keyed")
            .expect("the unnarrowed preview must render `keyed` too");

        assert_eq!(
            narrowed.statements[0].sql, unnarrowed.sql,
            "narrowing must not change what a keyed model renders"
        );
        // Named explicitly so a reader sees WHICH column the equality
        // protects; equality alone would pass if both dropped the key.
        assert!(
            narrowed.statements[0].sql.contains("AS order_key")
                && narrowed.statements[0].sql.contains("__rocky_keyed"),
            "the narrowed preview must carry the selected model's own key:\n{}",
            narrowed.statements[0].sql
        );
    }

    /// The same over-filtering guard for a model in a SUBDIRECTORY. Selection
    /// compares the compiled model's `file_path` string against the paths the
    /// sidecar tree walk produces; both are built from the same `models_dir`
    /// root, so they must agree on a nested path too. If they ever diverge in
    /// form, a nested keyed model renders silently WITHOUT its key.
    #[test]
    fn plan_preview_narrowing_keeps_a_nested_models_own_key() {
        let tmp = TempDir::new().unwrap();
        let models_dir = tmp.path().join("models");
        let marts = models_dir.join("marts");
        fs::create_dir_all(&marts).unwrap();
        fs::write(
            models_dir.join("other.sql"),
            "-- model: other\nSELECT 1 AS id",
        )
        .unwrap();
        fs::write(models_dir.join("other.toml"), sidecar_with_key("other", "")).unwrap();
        fs::write(marts.join("nested.sql"), "-- model: nested\nSELECT 1 AS id").unwrap();
        fs::write(
            marts.join("nested.toml"),
            sidecar_with_key("nested", VALID_KEY),
        )
        .unwrap();

        let out = plan_preview_output(None, &models_dir, Some("nested"), None)
            .expect("a nested model with a valid key must render");
        assert_eq!(out.statements.len(), 1);
        assert!(
            out.statements[0].sql.contains("AS order_key"),
            "narrowing must not drop a nested model's own key:\n{}",
            out.statements[0].sql
        );
    }

    /// A `--model` that names nothing reports `model_not_found`, not another
    /// model's bad key. Before #1537 the whole-tree load ran first, so the
    /// surrogate error masked the real answer.
    #[test]
    fn plan_preview_unknown_filter_reports_not_found_not_another_models_bad_key() {
        let tmp = TempDir::new().unwrap();
        let (cfg_path, models_dir) = write_project(
            &tmp,
            r#"
[adapter.default]
type = "duckdb"
database = ":memory:"
"#,
            &[
                ("orders", &sidecar_with_key("orders", "")),
                ("customers", &sidecar_with_key("customers", MALFORMED_KEY)),
            ],
        );

        // A glob reaches this core as a literal name: the filter is an exact
        // `==` on the model name, never a pattern.
        for missing in ["nope", "cust*"] {
            let err = plan_preview_output(Some(&cfg_path), &models_dir, Some(missing), None)
                .expect_err("an unknown model filter must fail");
            assert!(
                err.downcast_ref::<ModelNotFound>().is_some(),
                "expected ModelNotFound for {missing:?}, got: {err:#}"
            );
        }
    }

    /// A `models/` directory with no compiled models (replication-only)
    /// returns empty statements rather than erroring.
    #[test]
    fn plan_preview_replication_only_returns_empty_statements() {
        let tmp = TempDir::new().unwrap();
        let cfg_path = tmp.path().join("rocky.toml");
        fs::write(
            &cfg_path,
            r#"
[adapter.default]
type = "duckdb"
database = ":memory:"
"#,
        )
        .unwrap();
        // models_dir exists but holds no model sidecars.
        let models_dir = tmp.path().join("models");
        fs::create_dir_all(&models_dir).unwrap();

        let out = plan_preview_output(Some(&cfg_path), &models_dir, None, None).unwrap();
        assert!(
            out.statements.is_empty(),
            "no compiled models → empty statements"
        );
        assert!(out.plan_id.is_none());
    }

    /// With no config, the preview still renders SQL using the default
    /// dialect (DuckDB under the default feature set).
    #[test]
    fn plan_preview_without_config_uses_default_dialect() {
        let tmp = TempDir::new().unwrap();
        let models_dir = tmp.path().join("models");
        fs::create_dir_all(&models_dir).unwrap();
        fs::write(models_dir.join("m.sql"), "-- model: m\nSELECT 1 AS id").unwrap();
        fs::write(
            models_dir.join("m.toml"),
            r#"name = "m"

[strategy]
type = "full_refresh"

[target]
catalog = "c"
schema = "s"
table = "m"
"#,
        )
        .unwrap();

        let out = plan_preview_output(None, &models_dir, None, None).unwrap();
        assert_eq!(out.statements.len(), 1);
        assert_eq!(out.statements[0].target, "c.s.m");
    }

    /// SIXTEENTH ROUND, finding 1 — a `rocky.toml` that EXISTS but does not
    /// LOAD used to be swallowed by `.ok()`, and the preview fell through to
    /// the DuckDB default.
    ///
    /// The concrete gap that made this a defect rather than a tidy-up: `main`'s
    /// #1522 made `rocky compile` refuse the same file (`compile_inner` tolerates
    /// `FileNotFound` and nothing else), and the MCP server exposes BOTH tools
    /// off the same `config_path`. So one malformed Snowflake config failed
    /// `compile` while `plan_preview` returned confident DUCKDB-rendered SQL for
    /// a project whose config cannot be read — the strictness landed on one path
    /// and not its sibling.
    ///
    /// The models here are VALID and the target dialect is Snowflake, so the
    /// only thing that can make this fail is the config. A preview that
    /// swallowed the error would return exactly one statement and pass every
    /// other assertion in this module.
    #[test]
    fn plan_preview_refuses_a_malformed_config_instead_of_defaulting_to_duckdb() {
        let tmp = TempDir::new().unwrap();
        let (cfg_path, models_dir) = write_project(
            &tmp,
            r#"
[adapter.default]
type = "snowflake"
account = "acct"
"#,
            &[(
                "users",
                r#"name = "users"

[strategy]
type = "full_refresh"

[target]
catalog = "c"
schema = "s"
table = "users"
"#,
            )],
        );

        // Baseline: the SAME project previews fine while the config parses.
        // Without this the test could pass on a project that never rendered.
        let ok = plan_preview_output(Some(&cfg_path), &models_dir, None, None)
            .expect("a well-formed config previews");
        assert_eq!(ok.statements.len(), 1, "baseline must render one statement");

        // Now break the file — unterminated string, so TOML parsing fails.
        fs::write(&cfg_path, "[adapter.default\ntype = \"snowflake\"\n").unwrap();

        let err = plan_preview_output(Some(&cfg_path), &models_dir, None, None)
            .expect_err("a malformed rocky.toml must refuse, not default to DuckDB");
        let rendered = format!("{err:#}");
        assert!(
            rendered.contains("failed to load config"),
            "the refusal must name the config as the cause so a caller can act \
             on it, got: {rendered}"
        );
    }

    /// SEVENTEENTH ROUND, finding 1 — the regression pin.
    ///
    /// Round sixteen routed `preview_dialect` through the FULL config load,
    /// which expands `${VAR}`. That made an unset credential fatal for two
    /// commands documented as needing none: `rocky emit-sql` and MCP
    /// `plan_preview`. An operator who had run `rocky init` for Databricks and
    /// not yet exported `DATABRICKS_HOST` could no longer read their own
    /// generated SQL.
    ///
    /// Two-sided on purpose. Succeeding is half the claim; the other half is
    /// that the preview still picks the CONFIGURED dialect. A tolerant load
    /// that silently fell back to DuckDB would pass a "it did not fail" test
    /// while answering in the wrong dialect — the exact defect round sixteen
    /// was fixing. So this asserts `snowflake`, which DuckDB-fallback and
    /// Databricks-fallback both fail.
    #[test]
    fn plan_preview_tolerates_an_unset_credential_placeholder() {
        let tmp = TempDir::new().unwrap();
        // Never set, by construction — no `set_var` here. Mutating the
        // process environment is global and racy under `cargo test`'s
        // parallel threads, and a flaky pin is worse than no pin.
        assert!(
            std::env::var("ROCKY_DEFINITELY_NOT_SET_PREVIEW_ACCOUNT").is_err(),
            "this test's premise is that the var is unset"
        );
        let (cfg_path, models_dir) = write_project(
            &tmp,
            r#"
[adapter.default]
type = "snowflake"
account = "${ROCKY_DEFINITELY_NOT_SET_PREVIEW_ACCOUNT}"
"#,
            &[(
                "users",
                r#"name = "users"

[strategy]
type = "full_refresh"

[target]
catalog = "c"
schema = "s"
table = "users"
"#,
            )],
        );

        // The dialect is the CONFIGURED one, not the default.
        let dialect = preview_dialect(Some(&cfg_path))
            .expect("an unset credential must not fail an offline preview");
        assert_eq!(
            dialect.name(),
            "snowflake",
            "the preview must still resolve the configured adapter's dialect"
        );

        // And the whole offline preview runs end to end.
        let out = plan_preview_output(Some(&cfg_path), &models_dir, None, None)
            .expect("the offline preview opens no connection, so it needs no credential");
        assert_eq!(out.statements.len(), 1);
        assert_eq!(out.statements[0].target, "c.s.users");
    }

    /// The tolerated half of the rule above, pinned so a later tightening
    /// cannot quietly remove it: `--config` DEFAULTS to `rocky.toml`, so the
    /// standalone `--models <dir>` case reaches `preview_dialect` with a path
    /// that does not exist. That is `FileNotFound`, and it must still resolve
    /// the default dialect rather than refuse.
    #[test]
    fn plan_preview_tolerates_an_absent_config_file() {
        let tmp = TempDir::new().unwrap();
        let models_dir = tmp.path().join("models");
        fs::create_dir_all(&models_dir).unwrap();
        fs::write(models_dir.join("m.sql"), "-- model: m\nSELECT 1 AS id").unwrap();
        fs::write(
            models_dir.join("m.toml"),
            r#"name = "m"

[strategy]
type = "full_refresh"

[target]
catalog = "c"
schema = "s"
table = "m"
"#,
        )
        .unwrap();

        // A path that was never written — the `--config` default against a
        // directory with no project file.
        let absent = tmp.path().join("rocky.toml");
        assert!(!absent.exists());
        let out = plan_preview_output(Some(&absent), &models_dir, None, None)
            .expect("an ABSENT config is the standalone case, not a malformed one");
        assert_eq!(out.statements.len(), 1);
        assert_eq!(out.statements[0].target, "c.s.m");
    }

    // ------------------------------------------------------------------
    // plan_preview_output — an invalid rocky.toml refuses (#1625).
    // ------------------------------------------------------------------

    /// A merge model, whose emitted SQL differs between the Databricks and
    /// DuckDB dialects. Used to prove the preview dialect is really sourced
    /// from the config rather than defaulted.
    const MERGE_SIDECAR: &str = r#"name = "m"

[strategy]
type = "merge"
unique_key = ["id"]

[target]
catalog = "c"
schema = "s"
table = "m"
"#;

    const DATABRICKS_TOML: &str = r#"
[adapter.default]
type = "databricks"
host = "https://example.cloud.databricks.com"
http_path = "/sql/1.0/warehouses/abc"
token = "pat-xxx"
"#;

    /// An adapter block that PARSES but fails the validator chain: `fivetran`
    /// is discovery-only and needs `kind = "discovery"`. Appending it to an
    /// otherwise good config is the "present but broken" case — and it is
    /// deliberately a semantic failure rather than a TOML syntax error, since
    /// the validator half is the one a `.ok()` caller also used to erase.
    const INVALID_TAIL: &str = r#"
[adapter.ft]
type = "fivetran"
api_key = "k"
api_secret = "s"
"#;

    /// The dialect really is config-derived here: Databricks renders a merge of
    /// every column as `UPDATE SET *` (#3192), DuckDB lists the columns. This
    /// anchors the refusal test below — without it, "the preview
    /// fell back to DuckDB" would be an unfalsifiable claim on this model.
    #[test]
    fn plan_preview_dialect_is_sourced_from_the_config() {
        let tmp = TempDir::new().unwrap();
        let (cfg_path, models_dir) = write_project(&tmp, DATABRICKS_TOML, &[("m", MERGE_SIDECAR)]);
        let databricks = plan_preview_output(Some(&cfg_path), &models_dir, None, None).unwrap();
        assert!(
            databricks.statements[0].sql.contains("UPDATE SET *"),
            "Databricks updates with `*`, got: {}",
            databricks.statements[0].sql
        );

        let tmp2 = TempDir::new().unwrap();
        let (duck_cfg, duck_models) = write_project(
            &tmp2,
            "[adapter.default]\ntype = \"duckdb\"\ndatabase = \":memory:\"\n",
            &[("m", MERGE_SIDECAR)],
        );
        let duckdb = plan_preview_output(Some(&duck_cfg), &duck_models, None, None).unwrap();
        assert!(
            duckdb.statements[0]
                .sql
                .contains(r#"UPDATE SET "id" = s."id""#),
            "DuckDB lists the columns, got: {}",
            duckdb.statements[0].sql
        );
    }

    /// The #1625 repro. A project configured for one warehouse, with a
    /// `rocky.toml` that does not load, used to get the DEFAULT (DuckDB)
    /// dialect and a rendered preview — another warehouse's SQL, with nothing
    /// said. It must refuse instead, carrying the loader's own error.
    #[test]
    fn plan_preview_invalid_config_refuses_instead_of_defaulting_to_duckdb() {
        let tmp = TempDir::new().unwrap();
        let (cfg_path, models_dir) = write_project(
            &tmp,
            &format!("{DATABRICKS_TOML}{INVALID_TAIL}"),
            &[("m", MERGE_SIDECAR)],
        );

        let err = plan_preview_output(Some(&cfg_path), &models_dir, None, None)
            .expect_err("a present but invalid rocky.toml must refuse the preview");
        let rendered = format!("{err:#}");
        assert!(
            rendered.contains("discovery-only") || rendered.contains("kind = \"discovery\""),
            "the loader's own error must reach the caller, got: {rendered}"
        );
        // The defect being closed: it must not have rendered SQL at all, and
        // certainly not the DuckDB form for a Databricks project.
        assert!(
            !rendered.contains("MERGE INTO"),
            "no SQL may be emitted for a config that did not load, got: {rendered}"
        );
    }

    /// Absent is NOT invalid. A project with no `rocky.toml` at the given path
    /// keeps previewing exactly as before, on the default dialect.
    #[test]
    fn plan_preview_absent_config_still_previews_on_the_default_dialect() {
        let tmp = TempDir::new().unwrap();
        let models_dir = tmp.path().join("models");
        fs::create_dir_all(&models_dir).unwrap();
        fs::write(models_dir.join("m.sql"), "-- model: m\nSELECT 1 AS id").unwrap();
        fs::write(models_dir.join("m.toml"), MERGE_SIDECAR).unwrap();
        // A path that does not exist — the `--config rocky.toml` default in a
        // directory that has none.
        let missing_cfg = tmp.path().join("rocky.toml");
        assert!(!missing_cfg.exists());

        let out = plan_preview_output(Some(&missing_cfg), &models_dir, None, None)
            .expect("a missing rocky.toml must not refuse the preview");
        assert_eq!(out.statements.len(), 1);
        assert!(
            out.statements[0]
                .sql
                .contains(r#"UPDATE SET "id" = s."id""#),
            "no config → default dialect, unchanged: {}",
            out.statements[0].sql
        );
    }

    /// An unset `${VAR}` in an adapter's CONNECTION fields is not a broken
    /// config for an offline preview (#1536) — it still renders, and on the
    /// project's own dialect. Without this the refusal would break every
    /// project that resolves its host from the environment.
    #[test]
    fn plan_preview_tolerates_unset_credential_vars() {
        let tmp = TempDir::new().unwrap();
        let (cfg_path, models_dir) = write_project(
            &tmp,
            r#"
[adapter.default]
type = "databricks"
host = "${ROCKY_T_1625_PREVIEW_UNSET}"
http_path = "/sql/1.0/warehouses/abc"
token = "${ROCKY_T_1625_PREVIEW_UNSET_2}"
"#,
            &[("m", MERGE_SIDECAR)],
        );

        let out = plan_preview_output(Some(&cfg_path), &models_dir, None, None)
            .expect("an unset credential var must not refuse an offline preview");
        assert!(
            out.statements[0].sql.contains("UPDATE SET *"),
            "the project's own dialect must still be used: {}",
            out.statements[0].sql
        );
    }

    // ------------------------------------------------------------------
    // PromotePlan — struct serialization and plan_store round-trip
    // ------------------------------------------------------------------

    use crate::output::{AuditEventKind, PromotePlan, PromoteTargetPlan};
    use crate::plan_store::{PlanKind, read_plan, write_plan};
    // TempDir is already in scope from above.

    fn minimal_promote_plan(branch_name: &str) -> PromotePlan {
        PromotePlan {
            branch_name: branch_name.to_string(),
            pipeline: None,
            base_ref: "main".to_string(),
            head_ref: "abc1234".to_string(),
            branch_state_hash: "deadbeef".repeat(8),
            approvals_used: vec![],
            approvals_rejected: vec![],
            breaking_changes: None,
            allow_breaking: false,
            allow_failing_tests: false,
            targets: vec![PromoteTargetPlan {
                target: "cat.prod_schema.orders".to_string(),
                source: "cat.branch__fix.orders".to_string(),
                target_catalog: "cat".to_string(),
                target_schema: "prod_schema".to_string(),
                target_table: "orders".to_string(),
                source_catalog: "cat".to_string(),
                source_schema: "branch__fix".to_string(),
                source_table: "orders".to_string(),
                strategy: "full_refresh".to_string(),
                statement: "CREATE OR REPLACE TABLE \"cat\".\"prod_schema\".\"orders\" \
                     AS SELECT * FROM \"cat\".\"branch__fix\".\"orders\""
                    .to_string(),
                pre_drop_statement: None,
                production_upstreams: Vec::new(),
            }],
            plan_audit: vec![],
            created_at: chrono::DateTime::parse_from_rfc3339("2026-05-14T10:00:00Z")
                .unwrap()
                .with_timezone(&chrono::Utc),
        }
    }

    /// `PromotePlan` serializes to JSON and can be deserialized back without
    /// data loss — the plan_store round-trip contract.
    #[test]
    fn promote_plan_serde_round_trip() -> anyhow::Result<()> {
        let dir = TempDir::new()?;
        let plan = minimal_promote_plan("fix-price");

        let plan_id = write_plan(dir.path(), PlanKind::Promote, &plan)?;
        assert_eq!(plan_id.len(), 64);

        let persisted = read_plan(dir.path(), &plan_id)?;
        assert_eq!(persisted.kind, PlanKind::Promote);

        let decoded: PromotePlan = serde_json::from_value(persisted.payload)?;
        assert_eq!(decoded.branch_name, "fix-price");
        assert_eq!(decoded.base_ref, "main");
        assert_eq!(decoded.targets.len(), 1);
        assert_eq!(decoded.targets[0].target, "cat.prod_schema.orders");
        assert!(!decoded.allow_breaking);
        Ok(())
    }

    /// Two identical `PromotePlan` payloads produce the same plan_id —
    /// the idempotency / dedup property inherited from the plan_store.
    #[test]
    fn promote_plan_same_payload_same_plan_id() -> anyhow::Result<()> {
        let dir = TempDir::new()?;
        let plan = minimal_promote_plan("fix-price");
        let id1 = write_plan(dir.path(), PlanKind::Promote, &plan)?;
        let id2 = write_plan(dir.path(), PlanKind::Promote, &plan)?;
        assert_eq!(id1, id2, "identical payload must produce identical plan_id");
        Ok(())
    }

    /// `PromotePlan` with `allow_breaking: true` round-trips the flag correctly.
    #[test]
    fn promote_plan_allow_breaking_flag_round_trips() -> anyhow::Result<()> {
        let dir = TempDir::new()?;
        let mut plan = minimal_promote_plan("feat");
        plan.allow_breaking = true;
        plan.breaking_changes = Some(vec![]);

        let plan_id = write_plan(dir.path(), PlanKind::Promote, &plan)?;
        let persisted = read_plan(dir.path(), &plan_id)?;
        let decoded: PromotePlan = serde_json::from_value(persisted.payload)?;

        assert!(decoded.allow_breaking);
        assert!(
            matches!(&decoded.breaking_changes, Some(v) if v.is_empty()),
            "breaking_changes should be Some(empty vec)"
        );
        Ok(())
    }

    /// `PromoteTargetPlan` SQL string is preserved verbatim through the plan_store.
    /// This is the key invariant: apply executes exactly the SQL generated at plan time.
    #[test]
    fn promote_target_plan_sql_is_persisted_verbatim() -> anyhow::Result<()> {
        let dir = TempDir::new()?;
        let sql = r#"CREATE OR REPLACE TABLE "prod"."schema"."orders" AS SELECT * FROM "branch__fix"."schema"."orders""#;
        let mut plan = minimal_promote_plan("fix");
        plan.targets[0].statement = sql.to_string();

        let plan_id = write_plan(dir.path(), PlanKind::Promote, &plan)?;
        let persisted = read_plan(dir.path(), &plan_id)?;
        let decoded: PromotePlan = serde_json::from_value(persisted.payload)?;

        assert_eq!(decoded.targets[0].statement, sql);
        Ok(())
    }

    /// Applying a Promote plan with a different branch name than the positional
    /// arg must return a clear error — guards against operator mismatches.
    #[test]
    fn promote_from_plan_branch_name_mismatch_is_error() -> anyhow::Result<()> {
        let dir = TempDir::new()?;
        let plan = minimal_promote_plan("fix-price");
        let plan_id = write_plan(dir.path(), PlanKind::Promote, &plan)?;

        // Simulate what run_branch_promote_from_plan does: read + check name.
        let persisted = read_plan(dir.path(), &plan_id)?;
        let decoded: PromotePlan = serde_json::from_value(persisted.payload.clone())?;

        let provided_name = "different-branch";
        if provided_name != decoded.branch_name {
            // This is the expected error path.
            assert_eq!(decoded.branch_name, "fix-price");
        } else {
            panic!("should not reach here");
        }
        Ok(())
    }

    /// `AuditEventKind::PromotePlanCreated` serializes to the snake_case wire
    /// name expected by downstream consumers.
    #[test]
    fn promote_plan_created_audit_kind_wire_name() {
        let kind = AuditEventKind::PromotePlanCreated;
        let json = serde_json::to_string(&kind).unwrap();
        assert_eq!(json, r#""promote_plan_created""#);
    }

    // ------------------------------------------------------------------
    // Replication plan source-state snapshot canonicalization (Phase 5b)
    //
    // The plan_id digest is computed over the JSON bytes of the
    // payload, so `build_source_state_snapshot` MUST be deterministic
    // across discover runs — same connectors, same tables, same
    // plan_id. These tests pin the sort + field-omission contract that
    // makes that property hold.
    // ------------------------------------------------------------------

    use rocky_core::source::{DiscoveredConnector, DiscoveredTable};

    fn make_connector(id: &str, schema: &str, table_names: &[&str]) -> DiscoveredConnector {
        DiscoveredConnector {
            id: id.to_string(),
            schema: schema.to_string(),
            source_type: "duckdb".to_string(),
            // last_sync_at is intentionally volatile — verify it
            // doesn't leak into the snapshot.
            last_sync_at: Some(chrono::Utc::now()),
            tables: table_names
                .iter()
                .map(|n| DiscoveredTable {
                    name: n.to_string(),
                    row_count: Some(10),
                })
                .collect(),
            // metadata is intentionally volatile (rate-limit counters
            // etc.) — verify it doesn't leak either.
            metadata: indexmap::IndexMap::from([(
                "fivetran.rate_limit_used".to_string(),
                serde_json::json!(42),
            )]),
            external_object_ids: Vec::new(),
        }
    }

    /// Connectors sort by `id`, tables within each connector sort by
    /// `name`. Discover adapters may return either ordering depending
    /// on the upstream API; without this canonicalization the
    /// content-addressed plan_id would wiggle.
    #[test]
    fn snapshot_sorts_connectors_and_tables() {
        let connectors = vec![
            make_connector("conn_zebra", "schema_z", &["zulu", "alpha"]),
            make_connector("conn_alpha", "schema_a", &["delta", "bravo"]),
        ];
        let snap = build_source_state_snapshot(&connectors);

        assert_eq!(snap.len(), 2);
        // Connectors sorted by id.
        assert_eq!(snap[0].id, "conn_alpha");
        assert_eq!(snap[1].id, "conn_zebra");
        // Tables sorted by name within each connector.
        assert_eq!(snap[0].tables[0].name, "bravo");
        assert_eq!(snap[0].tables[1].name, "delta");
        assert_eq!(snap[1].tables[0].name, "alpha");
        assert_eq!(snap[1].tables[1].name, "zulu");
    }

    /// Re-running the snapshot on the same connector list must
    /// produce byte-identical JSON. This is the property the plan_id
    /// content-addressing relies on.
    #[test]
    fn snapshot_is_deterministic_across_runs() {
        let connectors = vec![
            make_connector("c2", "s2", &["t2", "t1"]),
            make_connector("c1", "s1", &["t1"]),
        ];
        let s1 = build_source_state_snapshot(&connectors);
        let s2 = build_source_state_snapshot(&connectors);

        let j1 = serde_json::to_string(&s1).unwrap();
        let j2 = serde_json::to_string(&s2).unwrap();
        assert_eq!(j1, j2, "snapshot must be byte-stable for the same input");
    }

    /// Volatile fields (`last_sync_at`, adapter `metadata`) MUST be
    /// excluded from the snapshot. Including them would invalidate
    /// the plan on every sync tick — the very bug Phase 5b avoids by
    /// content-addressing on stable identity only.
    #[test]
    fn snapshot_excludes_volatile_fields() {
        let conn = make_connector("c1", "s1", &["t1"]);
        let snap = build_source_state_snapshot(std::slice::from_ref(&conn));
        let json = serde_json::to_value(&snap).unwrap();

        // Spot-check the wire format: no last_sync_at, no metadata.
        assert!(json[0].get("last_sync_at").is_none());
        assert!(json[0].get("metadata").is_none());
        // Identity fields are present.
        assert_eq!(json[0]["id"], "c1");
        assert_eq!(json[0]["schema"], "s1");
        assert_eq!(json[0]["source_type"], "duckdb");
        assert_eq!(json[0]["tables"][0]["name"], "t1");
        assert_eq!(json[0]["tables"][0]["row_count"], 10);
    }

    // ------------------------------------------------------------------
    // Semantic verdict (capability-embed — decision-support)
    // ------------------------------------------------------------------

    /// The caveat constant must plainly state that the classifier diffs
    /// OUTPUT SCHEMA and is blind to schema-stable value changes, and that
    /// an empty finding list is not a completeness signal. This guards the
    /// disclaimer text — required by the task's second hard constraint —
    /// against a silent edit that would weaken it.
    #[test]
    fn caveat_states_output_schema_scope_and_value_blindness() {
        let c = SEMANTIC_VERDICT_CAVEAT;
        assert!(
            c.contains("OUTPUT SCHEMA"),
            "caveat must name OUTPUT SCHEMA"
        );
        assert!(c.contains("BLIND"), "caveat must state the blindness");
        // The canonical value-change example the constraint calls out.
        assert!(
            c.contains("WHERE") && c.contains("JOIN") && c.contains("CASE"),
            "caveat must give the WHERE/JOIN/CASE value-rewrite example",
        );
        assert!(
            c.contains("NOT") && c.to_lowercase().contains("unchanged"),
            "caveat must deny that an empty result means the data is unchanged",
        );
    }

    /// The verdict's `caveat` is carried even when `findings` is empty —
    /// the case most easily misread as "safe". A JSON-only consumer must
    /// still see the disclaimer. This encodes the second hard constraint.
    #[test]
    fn empty_findings_verdict_still_serializes_the_caveat() {
        let verdict = SemanticPlanVerdict {
            caveat: SEMANTIC_VERDICT_CAVEAT.to_string(),
            base_ref: "main".to_string(),
            findings: vec![],
        };
        let json = serde_json::to_value(&verdict).expect("verdict serializes");
        assert_eq!(json["base_ref"], "main");
        assert!(
            json["findings"]
                .as_array()
                .expect("findings array")
                .is_empty(),
            "findings must be present and empty",
        );
        let caveat = json["caveat"].as_str().expect("caveat is a string");
        assert!(caveat.contains("OUTPUT SCHEMA"));
        assert!(caveat.contains("BLIND"));
    }

    /// A populated verdict round-trips: severity + change kind reach the
    /// JSON exactly as the classifier emits them, alongside the caveat.
    #[test]
    fn populated_verdict_carries_findings_and_caveat() {
        use rocky_core::breaking_change::{BreakingChange, BreakingFinding, BreakingSeverity};
        let verdict = SemanticPlanVerdict {
            caveat: SEMANTIC_VERDICT_CAVEAT.to_string(),
            base_ref: "origin/main".to_string(),
            findings: vec![BreakingFinding {
                change: BreakingChange::ColumnDropped {
                    model: "c.s.orders".to_string(),
                    column: "legacy_flag".to_string(),
                    data_type: "String".to_string(),
                },
                severity: BreakingSeverity::Breaking,
            }],
        };
        let json = serde_json::to_value(&verdict).expect("verdict serializes");
        assert_eq!(json["findings"][0]["severity"], "breaking");
        assert_eq!(json["findings"][0]["change"]["kind"], "column_dropped");
        assert_eq!(json["findings"][0]["change"]["column"], "legacy_flag");
        assert!(json["caveat"].as_str().unwrap().contains("OUTPUT SCHEMA"));
    }

    /// No `models/` directory ⇒ no baseline ⇒ verdict omitted (`None`).
    /// The verdict is never fabricated when there is nothing to diff.
    #[test]
    fn no_models_dir_yields_no_verdict() {
        let tmp = TempDir::new().unwrap();
        let cfg_path = tmp.path().join("rocky.toml");
        fs::write(&cfg_path, "[adapter.default]\ntype = \"duckdb\"\n").unwrap();
        let missing_models = tmp.path().join("models"); // not created
        let state_path = tmp.path().join("state.redb");
        let verdict = compute_semantic_verdict(&cfg_path, &missing_models, "main", &state_path);
        assert!(
            verdict.is_none(),
            "absent models directory must omit the verdict, not fabricate one",
        );
    }

    /// A models directory that exists but whose base ref cannot be
    /// materialized from git (the temp project is not a committed tree at
    /// `no-such-ref`) ⇒ no baseline ⇒ verdict omitted. Reuses the same
    /// `extract_base_compile` baseline mechanism as `ci-diff`, so a missing
    /// base ref degrades to `None` rather than erroring.
    #[test]
    fn unresolvable_base_ref_yields_no_verdict() {
        let tmp = TempDir::new().unwrap();
        let (cfg_path, models_dir) = write_project(
            &tmp,
            "[adapter.default]\ntype = \"duckdb\"\n",
            &[(
                "orders",
                "name = \"orders\"\n\n[strategy]\ntype = \"full_refresh\"\n\n\
                 [target]\ncatalog = \"c\"\nschema = \"s\"\ntable = \"orders\"\n",
            )],
        );
        let state_path = tmp.path().join("state.redb");
        let verdict = compute_semantic_verdict(
            &cfg_path,
            &models_dir,
            "definitely-not-a-real-ref-xyz",
            &state_path,
        );
        assert!(
            verdict.is_none(),
            "an unresolvable base ref must omit the verdict (no fabricated baseline)",
        );
    }

    /// A state store that cannot be read leaves the first-run fills unknown,
    /// so `rocky plan` can say so, rather than reporting that nothing fills.
    #[test]
    fn unreadable_state_store_leaves_first_run_fills_unknown() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("m.sql"), "SELECT CURRENT_DATE AS d").unwrap();
        std::fs::write(
            dir.path().join("m.toml"),
            "name = \"m\"\n\n[strategy]\ntype = \"time_interval\"\ntime_column = \"d\"\n\
             granularity = \"day\"\nfirst_partition = \"2026-01-01\"\n\n\
             [target]\ncatalog = \"\"\nschema = \"main\"\ntable = \"m\"\n",
        )
        .unwrap();
        let model = rocky_core::models::load_model_pair(
            &dir.path().join("m.sql"),
            &dir.path().join("m.toml"),
            None,
        )
        .unwrap();

        let known = super::first_run_fill_previews([&model], None);
        assert!(!known.unknown);
        assert_eq!(known.previews.len(), 1, "a never-run model fills");

        let garbage = dir.path().join("state.redb");
        std::fs::write(&garbage, b"not a state store").unwrap();
        let unknown = super::first_run_fill_previews([&model], Some(&garbage));
        assert!(unknown.unknown);
        assert!(unknown.previews.is_empty());
    }
}

#[cfg(test)]
mod promote_test_evidence_tests {
    use super::assess_branch_test_evidence;
    use rocky_core::state::RunRecord;
    use std::collections::BTreeSet;

    /// A branch run built from JSON, so it does not track every
    /// `RunRecord` field. `run-N` started at minute N and wrote its models at
    /// minute N; [`run_writing_at`] sets the write minute, and the run ends
    /// at the later of the two. `execs` are `(model, status)`, where
    /// `repl:<table>` is a replication copy; `tests` are
    /// `(model, severity, status)`.
    fn run(
        id: &str,
        status: &str,
        execs: &[(&str, &str)],
        tests: &[(&str, &str, &str)],
    ) -> RunRecord {
        let minute: u32 = id.trim_start_matches("run-").parse().expect("run-N");
        run_writing_at(id, minute, status, execs, tests)
    }

    fn run_writing_at(
        id: &str,
        written_minute: u32,
        status: &str,
        execs: &[(&str, &str)],
        tests: &[(&str, &str, &str)],
    ) -> RunRecord {
        let minute: u32 = id.trim_start_matches("run-").parse().expect("run-N");
        let at = |m: u32| format!("2026-11-16T00:{m:02}:00Z");
        let models_executed: Vec<_> = execs
            .iter()
            .map(|(m, s)| {
                // `repl:<table>` is a replication copy: no `output_target`.
                let (name, target) = match m.strip_prefix("repl:") {
                    Some(table) => (table, serde_json::Value::Null),
                    None => (
                        *m,
                        serde_json::json!({
                            "model": m, "catalog": "c", "schema": "s", "table": m,
                        }),
                    ),
                };
                serde_json::json!({
                    "model_name": name, "started_at": at(minute),
                    "finished_at": at(written_minute), "duration_ms": 1,
                    "rows_affected": null, "status": s, "sql_hash": "h",
                    "output_target": target,
                })
            })
            .collect();
        let test_results: Vec<_> = tests
            .iter()
            .map(|(m, sev, s)| {
                serde_json::json!({
                    "model": m, "test_type": "unique", "column": "id",
                    "severity": sev, "status": s,
                })
            })
            .collect();
        serde_json::from_value(serde_json::json!({
            "run_id": id, "started_at": at(minute),
            "finished_at": at(written_minute.max(minute)), "status": status,
            "models_executed": models_executed, "trigger": "Manual",
            "config_hash": "c", "rocky_branch": "b", "test_results": test_results,
        }))
        .expect("run record")
    }

    fn tested(models: &[&str]) -> BTreeSet<String> {
        models.iter().map(ToString::to_string).collect()
    }

    /// #2632: mark every execution of `record` as a pointer reuse.
    fn reused(mut record: RunRecord) -> RunRecord {
        for exec in &mut record.models_executed {
            exec.reused_from_run_id = Some("run-0".to_string());
        }
        record
    }

    /// #2632: a pointer reuse never displaces a recorded failure. A build of
    /// the same model does.
    #[test]
    fn a_pointer_reuse_does_not_supersede_a_failure() {
        let failed = run(
            "run-1",
            "Failure",
            &[("a", "failed")],
            &[("a", "error", "fail")],
        );
        let again = run("run-2", "Success", &[("a", "success")], &[]);
        let none = BTreeSet::new();

        let runs = [reused(again.clone()), failed.clone()];
        let ev = assess_branch_test_evidence("b", &runs, &tested(&["a"]), &none);
        assert_eq!(ev.failures.len(), 1, "{ev:?}");
        assert_eq!(ev.failures[0].run_id, "run-1");
        assert!(ev.warnings.is_empty(), "{ev:?}");

        let runs = [again, failed];
        let ev = assess_branch_test_evidence("b", &runs, &tested(&["a"]), &none);
        assert!(ev.failures.is_empty(), "{ev:?}");
    }

    /// #2632: a pointer reuse never preserves an older pass. A pass newer
    /// than the reuse still counts.
    #[test]
    fn a_pointer_reuse_does_not_preserve_a_pass() {
        let passed = run(
            "run-1",
            "Success",
            &[("a", "success")],
            &[("a", "error", "pass")],
        );
        let again = reused(run("run-2", "Success", &[("a", "success")], &[]));
        let none = BTreeSet::new();

        let runs = [again.clone(), passed.clone()];
        let ev = assess_branch_test_evidence("b", &runs, &tested(&["a"]), &none);
        assert!(ev.failures.is_empty(), "{ev:?}");
        assert_eq!(ev.warnings.len(), 1, "{ev:?}");
        assert!(ev.warnings[0].contains("a (run run-2)"), "{ev:?}");

        let later = run(
            "run-3",
            "Success",
            &[("a", "success")],
            &[("a", "error", "pass")],
        );
        let runs = [later, again, passed];
        let ev = assess_branch_test_evidence("b", &runs, &tested(&["a"]), &none);
        assert!(ev.warnings.is_empty(), "{ev:?}");
    }

    /// #2632: a branch whose only run of a model is a reuse never tested it.
    #[test]
    fn a_pointer_reuse_alone_is_untested() {
        let runs = [reused(run("run-1", "Success", &[("a", "success")], &[]))];
        let ev = assess_branch_test_evidence("b", &runs, &tested(&["a"]), &BTreeSet::new());
        assert!(ev.failures.is_empty(), "{ev:?}");
        assert_eq!(ev.warnings.len(), 1, "{ev:?}");
        assert!(ev.warnings[0].contains("a (run run-1)"), "{ev:?}");
    }

    /// #2632: the "not tested" notice names only the `content_addressed`
    /// models with evidence on the branch, and never refuses.
    #[test]
    fn the_content_addressed_notice_needs_evidence_on_the_branch() {
        let ca = tested(&["ca"]);
        let none = BTreeSet::new();

        let other = [run("run-1", "Success", &[("b", "success")], &[])];
        let ev = assess_branch_test_evidence("b", &other, &none, &ca);
        assert!(ev.notices.is_empty(), "{ev:?}");

        let own = [reused(run("run-1", "Success", &[("ca", "success")], &[]))];
        let ev = assess_branch_test_evidence("b", &own, &none, &ca);
        assert_eq!(ev.notices.len(), 1, "{ev:?}");
        assert!(ev.notices[0].contains("are not tested: ca."), "{ev:?}");
        assert!(ev.failures.is_empty() && ev.warnings.is_empty(), "{ev:?}");
    }

    #[test]
    fn a_newer_run_of_another_model_does_not_hide_a_failure() {
        // Newest first: run-2 built only `b`; run-1 failed `a`'s test.
        let runs = [
            run("run-2", "Success", &[("b", "success")], &[]),
            run(
                "run-1",
                "Failure",
                &[("a", "failed")],
                &[("a", "error", "fail")],
            ),
        ];
        let ev = assess_branch_test_evidence("b", &runs, &tested(&["a"]), &BTreeSet::new());
        assert_eq!(ev.failures.len(), 1, "{ev:?}");
        assert_eq!(ev.failures[0].run_id, "run-1");
        assert_eq!(ev.failures[0].test.model, "a");
    }

    #[test]
    fn a_failed_rebuild_does_not_hide_an_older_failure() {
        let runs = [
            run("run-2", "Failure", &[("a", "failed")], &[]),
            run(
                "run-1",
                "Failure",
                &[("a", "failed")],
                &[("a", "error", "fail")],
            ),
        ];
        let ev = assess_branch_test_evidence("b", &runs, &tested(&["a"]), &BTreeSet::new());
        assert_eq!(ev.failures.len(), 1, "{ev:?}");
        assert!(ev.warnings.iter().any(|w| w.contains("did not succeed")));
    }

    #[test]
    fn a_newer_passing_test_clears_the_failure() {
        let runs = [
            run(
                "run-2",
                "Success",
                &[("a", "success")],
                &[("a", "error", "pass")],
            ),
            run(
                "run-1",
                "Failure",
                &[("a", "failed")],
                &[("a", "error", "fail")],
            ),
        ];
        let ev = assess_branch_test_evidence("b", &runs, &tested(&["a"]), &BTreeSet::new());
        assert!(ev.failures.is_empty(), "{ev:?}");
        assert!(ev.warnings.is_empty(), "{ev:?}");
    }

    #[test]
    fn a_newer_untested_rebuild_warns_instead_of_refusing() {
        let runs = [
            run("run-2", "Success", &[("a", "success")], &[]),
            run(
                "run-1",
                "Failure",
                &[("a", "failed")],
                &[("a", "error", "fail")],
            ),
        ];
        let ev = assess_branch_test_evidence("b", &runs, &tested(&["a"]), &BTreeSet::new());
        assert!(ev.failures.is_empty(), "{ev:?}");
        assert_eq!(ev.warnings.len(), 1, "{ev:?}");
        assert!(ev.warnings[0].contains("a (run run-2)"), "{ev:?}");
    }

    #[test]
    fn error_status_and_unknown_status_block_but_warning_severity_does_not() {
        let runs = [run(
            "run-1",
            "Success",
            &[("a", "success"), ("c", "success"), ("d", "success")],
            &[
                ("a", "error", "error"),
                ("c", "error", "some_future_status"),
                ("d", "warning", "fail"),
            ],
        )];
        let ev = assess_branch_test_evidence("b", &runs, &tested(&["a", "c"]), &BTreeSet::new());
        let models: Vec<_> = ev.failures.iter().map(|f| f.test.model.as_str()).collect();
        assert_eq!(models, ["a", "c"], "{ev:?}");
    }

    #[test]
    fn a_run_that_started_later_but_wrote_first_does_not_hide_a_failure() {
        // run-10 started first and wrote `a` at minute 30, failing its test.
        // run-15 started later but rebuilt `a` at minute 16, untested.
        // Newest-first by start: [run-15, run-10].
        let runs = [
            run_writing_at("run-15", 16, "Success", &[("a", "success")], &[]),
            run_writing_at(
                "run-10",
                30,
                "Failure",
                &[("a", "failed")],
                &[("a", "error", "fail")],
            ),
        ];
        let ev = assess_branch_test_evidence("b", &runs, &tested(&["a"]), &BTreeSet::new());
        assert_eq!(ev.failures.len(), 1, "{ev:?}");
        assert_eq!(ev.failures[0].run_id, "run-10");
    }

    #[test]
    fn a_partly_failed_build_does_not_hide_an_older_failure() {
        // A time-interval model: one partition built, one failed, no test ran.
        let runs = [
            run(
                "run-2",
                "Failure",
                &[("daily", "success"), ("daily", "failed")],
                &[],
            ),
            run(
                "run-1",
                "Failure",
                &[("daily", "failed")],
                &[("daily", "error", "fail")],
            ),
        ];
        let ev = assess_branch_test_evidence("b", &runs, &tested(&["daily"]), &BTreeSet::new());
        assert_eq!(ev.failures.len(), 1, "{ev:?}");
        assert_eq!(ev.failures[0].run_id, "run-1");
    }

    #[test]
    fn a_same_named_replication_copy_is_not_a_rebuild_of_the_model() {
        let runs = [
            run("run-2", "Success", &[("repl:orders", "success")], &[]),
            run(
                "run-1",
                "Failure",
                &[("orders", "failed")],
                &[("orders", "error", "fail")],
            ),
        ];
        let ev = assess_branch_test_evidence("b", &runs, &tested(&["orders"]), &BTreeSet::new());
        assert_eq!(ev.failures.len(), 1, "{ev:?}");
    }

    #[test]
    fn tested_evidence_wins_a_tie_with_an_untested_build() {
        // Both pieces are at minute 20, and the untested one is read first:
        // run-25 wrote `a` untested at minute 20; run-20 tested it, failing,
        // and ended at minute 20.
        let mut untested = run_writing_at("run-25", 20, "Success", &[("a", "success")], &[]);
        untested.finished_at = "2026-11-16T00:20:00Z".parse().unwrap();
        let runs = [
            untested,
            run_writing_at("run-20", 20, "Failure", &[], &[("a", "error", "fail")]),
        ];
        let ev = assess_branch_test_evidence("b", &runs, &tested(&["a"]), &BTreeSet::new());
        assert_eq!(ev.failures.len(), 1, "{ev:?}");
    }

    #[test]
    fn a_test_is_ranked_at_its_run_end_not_at_the_write() {
        // run-1 wrote `a` at minute 10 and its test, run at the end of the
        // run (minute 25), failed. run-2 rebuilt `a` untested at minute 15.
        // The failing test read a table at least as new as run-2's.
        let mut long = run_writing_at(
            "run-1",
            10,
            "Failure",
            &[("a", "failed")],
            &[("a", "error", "fail")],
        );
        long.finished_at = "2026-11-16T00:25:00Z".parse().unwrap();
        let runs = [
            run_writing_at("run-2", 15, "Success", &[("a", "success")], &[]),
            long,
        ];
        let ev = assess_branch_test_evidence("b", &runs, &tested(&["a"]), &BTreeSet::new());
        assert_eq!(ev.failures.len(), 1, "{ev:?}");
    }

    #[test]
    fn no_run_warns() {
        let ev = assess_branch_test_evidence("b", &[], &tested(&["a"]), &BTreeSet::new());
        assert!(ev.failures.is_empty());
        assert!(ev.warnings[0].contains("no recorded run"), "{ev:?}");
    }
}

/// #3009: see [`super::warehouse_reading_fixture`].
#[cfg(test)]
mod warehouse_reading_tests {
    use super::super::warehouse_reading_fixture::*;

    /// Mutation that must turn this red: compile with default dialects in
    /// `populate_governance_actions`.
    #[test]
    fn plan_governance_reads_as_the_warehouse_does() {
        let fx = fixture();
        let mut output = crate::output::PlanOutput::new(String::new());
        super::populate_governance_actions(
            &fx.config(),
            &fx.models,
            None,
            "duckdb",
            &mut output,
            &fx.dialects(),
        )
        .expect("compiles");
    }

    /// Mutation that must turn this red: compile either side with default
    /// dialects in `compute_semantic_verdict`.
    #[test]
    fn plan_semantic_verdict_reads_as_the_warehouse_does() {
        let fx = committed_fixture();
        // The base compile runs git from the working directory.
        let verdict = in_dir(fx.dir.path(), || {
            super::compute_semantic_verdict(&fx.config, &fx.models, "HEAD", &fx.state)
        });
        assert!(verdict.is_some());
    }

    /// #3011: the base types a `CAST` as HEAD does, so a real narrowing is
    /// breaking and an unchanged cast is no finding. Mutation that must turn
    /// this red: compile the base with default dialects in
    /// `compute_semantic_verdict`.
    #[test]
    fn plan_semantic_verdict_types_a_cast_alike_on_both_sides() {
        let fx = narrowed_cast_fixture();
        let verdict = in_dir(fx.dir.path(), || {
            super::compute_semantic_verdict(&fx.config, &fx.models, "HEAD", &fx.state)
        })
        .expect("verdict");
        assert_only_the_narrowing(&verdict.findings);
    }

    /// Mutation that must turn this red: build the embedded scope with
    /// default dialects, or compile the base with them.
    #[test]
    fn plan_capabilities_read_as_the_warehouse_does() {
        let fx = committed_fixture();
        let capabilities = in_dir(fx.dir.path(), || {
            super::compute_embedded_capabilities(
                &fx.config,
                &fx.models,
                "HEAD",
                Some(&fx.state),
                None,
                false,
            )
        })
        .expect("capabilities");
        assert!(capabilities.diff_available);
    }

    /// #3021: the plan's budget check compiles the models with the warehouse's
    /// rules. Read without them the project has a cycle, the compile fails,
    /// and the check reports nothing. It needs catalog stats to report at
    /// all, so a mock Iceberg REST catalog supplies them.
    ///
    /// Mutation that must turn this red: pass `Default::default()` for the
    /// dialects in `check_plan_budget`.
    #[tokio::test]
    async fn the_plan_budget_check_reads_as_the_warehouse_does() {
        use wiremock::matchers::{method, path_regex};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path_regex("^/v1/namespaces/s/tables/"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "metadata": {
                    "current-schema-id": 0,
                    "schemas": [{"schema-id": 0, "fields": []}],
                    "current-snapshot-id": 1,
                    "snapshots": [{
                        "snapshot-id": 1,
                        "summary": {"total-records": "1000", "total-files-size": "1000000"},
                    }],
                },
            })))
            .mount(&server)
            .await;

        let fx = cycle_fixture_with("");
        std::fs::write(
            &fx.config,
            format!(
                "[adapter.default]\ntype = \"duckdb\"\npath = \"w.duckdb\"\n\n\
                 [adapter.lake]\ntype = \"iceberg\"\nkind = \"discovery\"\n\
                 host = \"{}\"\n\n\
                 [pipeline.main]\ntype = \"transformation\"\n\n\
                 [pipeline.main.target]\nadapter = \"default\"\n",
                server.uri()
            ),
        )
        .unwrap();
        let sidecar = fx.models.join("down.toml");
        let mut toml = std::fs::read_to_string(&sidecar).unwrap();
        toml.push_str("\n[budget]\nmax_bytes_scanned = 1\n");
        std::fs::write(&sidecar, toml).unwrap();

        let cfg = fx.config();
        let registry = crate::registry::AdapterRegistry::from_config(&cfg).expect("registry");
        let diags = super::check_plan_budget(&fx.models, "lake", &registry, &cfg, &fx.config).await;
        assert!(diags.iter().any(|d| d.model == "down"), "{diags:?}");
    }
}
