//! Pipeline execution for non-replication pipeline types.
//!
//! Contains the execution paths for transformation, quality, and snapshot
//! pipelines. Replication pipelines are handled by [`super::run::run`], which
//! provides production-grade execution (parallel processing, drift detection,
//! batched checks, governance, checkpoint/resume) for ALL adapters.

use std::path::{Path, PathBuf};
use std::time::Instant;

use anyhow::{Context, Result};
use chrono::{DateTime, Utc};
use tracing::warn;

use rocky_core::sql_gen;
use rocky_core::state::StateStore;
use rocky_ir::*;

use crate::output::*;
use crate::registry::AdapterRegistry;

/// The transformation run's single models-directory decision.
///
/// Resolved ONCE by the dispatch site in `run::run` — the same decision that
/// governs whether the transformation arm carries a
/// [`RemoteStateSession`][rocky_core::state_sync::RemoteStateSession] — and
/// threaded into [`run_transformation`], which consumes it INSTEAD of
/// re-checking the filesystem. Before this type existed, the session decision
/// (run.rs) and the execution decision (here) were two separate `exists()`
/// checks: a directory created (or a symlink retargeted) between them made
/// `run_transformation` open a state store, execute models, and persist a
/// `RunRecord` with NO session — the RD-003 sessionless-mutation shape
/// re-opened through a filesystem race. With one threaded decision, `Absent`
/// guarantees a no-op regardless of what the filesystem holds at execution
/// time. Both variants carry the resolved path (config-dir-joined `models`
/// glob base) for execution and diagnostics.
pub enum ModelsDirDecision {
    /// The models directory existed at decision time — execute from it.
    Present(PathBuf),
    /// The models directory was absent at decision time — the run is a
    /// sessionless no-op (or the governed `expects_models` fail-closed
    /// bail), even if a directory exists on disk by execution time.
    Absent(PathBuf),
}

/// The error for a transformation pipeline whose models directory does not
/// exist and that does not set `allow_empty_models = true`. One text for the
/// single-pipeline run and the `--dag` run, so both name the path and the key.
pub(crate) fn missing_models_dir_error(models_dir: &Path, pipeline: &str) -> anyhow::Error {
    anyhow::anyhow!(
        "models directory '{}' does not exist, so pipeline '{pipeline}' has no models to run. \
         Fix the `models` glob, or set `allow_empty_models = true` under \
         `[pipeline.{pipeline}]` if this pipeline has no models on purpose.",
        models_dir.display(),
    )
}

/// Execute `rocky run` for a transformation pipeline.
///
/// Compiles and executes models from the caller-resolved
/// [`ModelsDirDecision`] using the target adapter. Reuses the existing
/// [`super::run::execute_models`] path.
#[allow(clippy::too_many_arguments)]
#[tracing::instrument(skip_all, name = "run_transformation")]
pub async fn run_transformation(
    // The single models-directory decision (see [`ModelsDirDecision`]),
    // resolved by the dispatch site in `run::run` at the SAME instant it
    // decided whether to create this run's `RemoteStateSession`. This
    // function must never re-check the filesystem for the models dir.
    models_dir: ModelsDirDecision,
    // Config-relative model-file glob resolved into the same path form as the
    // models directory. The compiler applies it before parsing.
    models_glob: &str,
    pipeline: &rocky_core::config::TransformationPipelineConfig,
    rocky_cfg: &rocky_core::config::RockyConfig,
    output_json: bool,
    partition_opts: &super::run::PartitionRunOptions,
    // Already-overridden schema cache config. Caller (`run::run`) has
    // folded the CLI `--cache-ttl` flag into this value via
    // `with_ttl_override` so the override propagates consistently
    // across replication and transformation paths.
    schema_cache_cfg: &rocky_core::config::SchemaCacheConfig,
    // Resolved `--shadow` / `--branch` physical-target routing.
    shadow_config: Option<&rocky_core::shadow::ShadowConfig>,
    // Fully-resolved model-skip gate (default-off unless `--skip-unchanged`
    // / `[run] skip_unchanged` is set). Passed straight through to
    // `execute_models`.
    skip_gate: super::run::SkipGateConfig,
    // Whether `--no-reuse` was passed. The documented escape hatch that
    // forces every content-addressed model to BUILD for this invocation:
    // it disables both the point-to reuse decision and the column-level
    // skip, even when `[reuse]` opts in via config.
    no_reuse: bool,
    // Canonical state path resolved once by `main.rs` (`--state-path` /
    // `--state-namespace` / the global `<models>/.rocky-state.redb`
    // default) — the SAME path the replication path opens. The
    // transformation run persists its `RunRecord` here so `rocky history`
    // / `rocky state` see it and `--skip-unchanged` has a prior-successful
    // baseline to compare against.
    state_path: &Path,
    // `run()`'s `run_id` + `started_at`, threaded so the persisted
    // `RunRecord::run_id` matches the idempotency stamp at the dispatch
    // site (invariant: `IdempotencyEntry::run_id == RunRecord::run_id`).
    // `run_id` is derived from `started_at`, so they always travel together.
    run_id: &str,
    started_at: DateTime<Utc>,
    // Config fingerprint computed once in `run()` (mirrors every other
    // `persist_run_record` call site).
    config_hash: &str,
    // The resolved `--pipeline` name, stamped onto the persisted `RunRecord`
    // so the schedule reconciler can answer `after`/`freshness` demands on this
    // transformation pipeline. `None` for a non-pipeline invocation.
    pipeline_name: Option<&str>,
    // Caller-supplied `--idempotency-key` (verbatim, as `run()` received
    // it). Threaded so the persisted audit records the claimed key — the
    // model-only (`run.rs`) and replication paths pass the same value into
    // `AuditContext::detect`. Without it the persisted `RunRecord`'s
    // `idempotency_key` is `None` even when the run finalized the
    // idempotency entry under `K`, so `rocky history --audit` shows
    // `idempotency_key=-` instead of `K`.
    idempotency_key: Option<&str>,
    // `--var` per-run variables threaded from `run()`. Substituted into
    // `@var()` markers in this pipeline's model SQL at compile time (both the
    // execution compile and the governance reconcile compile below).
    run_vars: &rocky_core::run_vars::RunVars,
    // Governed-apply TOCTOU gate (E) — `Some` for an agent transformation apply.
    exec_fp_gate: Option<&super::apply::ExecFingerprintGate>,
    // Mid-run freeze fence, built by the dispatch site beside this arm's
    // session — threaded like `exec_fp_gate` (see the `execute_models`
    // parameter docs for the withhold contract). `None` only for the no-op
    // (no-models-dir) dispatch, which executes nothing.
    freeze_fence: Option<&super::freeze_fence::FreezeFence>,
    // Finding #2 (missing-dir): the governed plan reviewed a non-empty model set,
    // so a missing models directory at execution is a fail-closed error rather than
    // the legitimate no-op silent-skip. `false` for a bare `rocky run` and for a
    // governed plan with an empty reviewed set — both keep the silent-skip.
    expects_models: bool,
    // Hook registry built once by `run()`. Threaded so the transformation
    // route fires `compile_complete` and the per-model events (#2317); `None`
    // for direct callers that run without hooks.
    hook_registry: Option<&rocky_core::hooks::HookRegistry>,
    // `rocky run --contracts <DIR>`: replaces the project `contracts/`
    // directory for this pipeline's compiles. `None` reads the project one.
    contracts_dir: Option<&Path>,
    // The whole project, so `consumers/` is judged against every model and
    // not against this pipeline's alone. `None` reads the sibling of the
    // models directory.
    project: Option<&rocky_compiler::compile::ProjectContext>,
    // The warehouse each project model runs on, resolved by the caller from
    // the project's pipelines (#2333). `None` only with no project context:
    // the compile then types casts for this pipeline's warehouse.
    target_dialects: Option<&rocky_compiler::operand_check::TargetDialects>,
    // The run's cancellation token (#1606), observed by `execute_models`.
    cancel: &tokio_util::sync::CancellationToken,
    // The config file this run loaded. The `products/` next to it declare the
    // delivery deadlines stamped onto the run record. `None` stamps none.
    config_path: Option<&Path>,
    // Ties the store this run opens to the dispatch site's remote-state
    // session for the volume breach markers (#2593). `None` with no session.
    breach_binding: Option<&super::run_volume::BreachBinding>,
) -> Result<()> {
    let start = Instant::now();

    let pipes = crate::pipes::PipesEmitter::detect()?;
    if let Some(p) = &pipes {
        p.log("INFO", "rocky run starting (transformation pipeline)");
    }

    let adapter_registry = AdapterRegistry::from_config(rocky_cfg)?;
    let warehouse_adapter = adapter_registry.warehouse_adapter(&pipeline.target.adapter)?;
    let concurrency = pipeline.execution.concurrency.max_concurrency();

    let mut output = RunOutput::new(String::new(), 0, concurrency);
    output.pipeline_type = Some("transformation".to_string());

    // Open the canonical state store up front so it stays in scope through
    // cost population + `persist_run_record` below. Only opened when the
    // dispatch site's single models-dir decision resolved `Present` — a
    // no-op run must not create a state file. The PASSED decision governs,
    // never a fresh `exists()` check: re-checking here would re-open the
    // two-check race [`ModelsDirDecision`] exists to close (a dir created
    // between the session decision and execution would mutate state with no
    // session). `persist_run_record` accepts `Option<&StateStore>`, so the
    // `Absent` arm flows through cleanly.
    let mut state_store: Option<StateStore> = None;
    match &models_dir {
        ModelsDirDecision::Present(models_dir) => {
            let store = StateStore::open(state_path).with_context(|| {
                format!("failed to open state store at {}", state_path.display())
            })?;
            if let Some(binding) = breach_binding {
                binding.bind(&store);
            }

            // #1884: ledger evidence that this run started, before it does any
            // work. A later run reads this pipeline's records
            // (`--skip-unchanged`'s baseline, the schedule reconciler's
            // `after`/`freshness`), so a lost one must not go unmarked.
            super::run::mark_run_started(&store, run_id, started_at, pipeline_name);

            // Finding #1: baseline failures so a soft model failure skips governance.
            let failures_before = output.tables_failed;
            let exec_result = super::run::execute_models_with_explicit_contracts(
                models_dir,
                Some(models_glob),
                warehouse_adapter.as_ref(),
                Some(&store),
                partition_opts,
                run_id,
                None, // no model filter in local execution path
                None, // no backfill model-set scope in local execution path
                &mut output,
                hook_registry,
                pipeline_name,
                schema_cache_cfg,
                pipeline.target.governance.auto_create_schemas,
                shadow_config,
                // run_local has no `--model` selection; defer is a no-op here.
                // Only the project rides along, for the consumer check.
                &super::run::DeferOptions {
                    project: project.cloned(),
                    target_dialects: target_dialects.cloned(),
                    ..super::run::DeferOptions::default()
                },
                skip_gate,
                // Reuse is active iff `[reuse]` is enabled AND `--no-reuse` was
                // not passed (clause 1 of the fail-closed decision) — same
                // resolution as the replication / model-only entry points.
                rocky_cfg.reuse.enabled && !no_reuse,
                // Content-addressed column-level skip (its own `[reuse]`
                // sub-key), likewise disabled by the `--no-reuse` escape hatch.
                rocky_cfg.reuse.column_level && !no_reuse,
                run_vars,
                rocky_cfg.resilience.clone(),
                rocky_cfg.run.strict_scheduling,
                super::resilience::retry_policy_allows(rocky_cfg),
                exec_fp_gate,
                freeze_fence,
                // Finding #4: the transformation route reconciles no masks.
                false,
                contracts_dir.map(super::run::RunContracts::Directory),
                rocky_cfg.contracts.strict,
                cancel,
            )
            .await;

            match exec_result {
                // Finding #1: only when the model phase is CLEAN (no new soft
                // failures) — a soft failure returns `Ok`.
                // An interrupted run (#1606) did not build its whole set, so it
                // must not reconcile governance either.
                Ok(snapshot) if output.tables_failed == failures_before && !output.interrupted => {
                    // Pre-reconcile freeze fence (fresh LIST): a freeze landing
                    // after the final layer must withhold the governance
                    // reconcile, recorded so the terminal persist below still
                    // covers the committed build.
                    let fence_withhold = match freeze_fence {
                        Some(fence) => {
                            fence
                                .check_withhold(snapshot.models.iter().map(|m| m.name.as_str()))
                                .await
                        }
                        None => None,
                    };
                    if let Some(withhold) = fence_withhold {
                        withhold.note_on(&mut output);
                        output.tables_failed += 1;
                        output.errors.push(crate::output::TableErrorOutput {
                            asset_key: vec!["<freeze>".to_string()],
                            error: withhold.message(),
                            failure_kind: crate::output::FailureKind::Unknown,
                            cooldown_seconds: None,
                        });
                    } else {
                        // --- Governance: per-model `[governance.tags]` ---
                        //
                        // After every model materializes, apply each model's
                        // `[governance.tags]` to its target securable. `None` filter:
                        // the full-DAG path builds every model, so every model is
                        // tagged. Best-effort; no-op on DuckDB's Noop adapter.
                        // #1093: reads the snapshot `execute_models` captured at the
                        // fingerprint gate, never a fresh disk compile.
                        let governance_adapter =
                            adapter_registry.governance_adapter(&pipeline.target.adapter);
                        super::run::apply_model_governance_tags(
                            &snapshot,
                            governance_adapter.as_ref(),
                            None,
                        )
                        .await;
                    }
                }
                // Soft model failure — skip governance, fall through.
                Ok(_) => {}
                Err(e) => {
                    // A runtime model failure (warehouse rejected the SQL, an
                    // unresolved upstream, ...) surfaces here as `Err`. Record it
                    // as a first-class run failure so the JSON `RunOutput` below
                    // still emits with `status` / `errors[]` / any sibling
                    // materializations BEFORE the non-zero exit, mirroring the
                    // compile-error path which records into `output` and returns
                    // `Ok`. Without this the `?` short-circuited before the JSON
                    // emit, leaving an orchestrator (Dagster) consuming
                    // `--output json` with empty stdout on a runtime failure. The
                    // terminal-status exit contract is honoured by
                    // `run_status_exit_result` below.
                    let (failure_kind, cooldown_seconds) =
                        crate::output::classify_anyhow_error_with_cooldown(&e);
                    output.tables_failed += 1;
                    output.push_fail_fast_error(crate::output::TableErrorOutput {
                        asset_key: vec!["<runtime>".to_string()],
                        error: format!("{e:#}"),
                        failure_kind,
                        cooldown_seconds,
                    });
                }
            }

            state_store = Some(store);
        }
        ModelsDirDecision::Absent(models_dir) if expects_models => {
            // ‼️ Finding #2 (missing-dir), transformation executor leg: this is
            // the PRIMARY guard for the transformation path — the apply seam
            // does not check here because the dispatch site resolves
            // `config_dir.join(models_base)` from the pipeline config (this
            // decision's path), which the seam's `run_plan.models_dir` does not
            // match. A governed apply whose plan reviewed a non-empty model set
            // but whose (config-resolved) models directory was absent at the
            // decision must FAIL CLOSED rather than silently succeed with
            // nothing built. Fires before the state store is opened — no
            // warehouse mutation. A bare `rocky run` / an empty reviewed set
            // has `expects_models == false` and keeps the silent no-op below.
            anyhow::bail!(
                "refusing to complete governed apply: the reviewed models directory '{}' does \
                 not exist at execution (deleted or renamed since the plan was authorized), so \
                 its planned models cannot run — refusing rather than reporting success for \
                 models that never executed. Re-plan with `rocky plan` before applying.",
                models_dir.display()
            );
        }
        // A missing models directory fails by default: a moved or mistyped
        // `models` glob must not pass as a clean run that built nothing. Only
        // a pipeline that sets `allow_empty_models = true` (for example one
        // that only loads seeds) keeps the no-op below. Fires before the
        // state store is opened, so nothing is mutated.
        ModelsDirDecision::Absent(models_dir) if !pipeline.allow_empty_models => {
            return Err(missing_models_dir_error(
                models_dir,
                pipeline_name.unwrap_or("<name>"),
            ));
        }
        ModelsDirDecision::Absent(models_dir) => {
            warn!(
                models_dir = %models_dir.display(),
                "models directory not found — nothing to execute (allow_empty_models = true)"
            );
        }
    }

    output.roll_up_model_statuses();
    output.duration_ms = start.elapsed().as_millis() as u64;

    // Compute per-model cost_usd from accumulated bytes / duration. The
    // replication path (run.rs:3030) and model-only path (run.rs:872)
    // already do this; without it transformation runs always emit
    // `cost_usd: null` even when adapters report bytes_scanned.
    let adapter_type = rocky_cfg
        .adapters
        .get(&pipeline.target.adapter)
        .map(|a| a.adapter_type.clone())
        .unwrap_or_default();
    output.populate_cost_summary(&adapter_type, &rocky_cfg.cost);

    // Enforce the global run-level `[budget]`. The replication (run.rs) and
    // model-only paths both run this after cost population; without it the
    // guardrail is a silent no-op on the transformation path — the highest-
    // compute pipeline type, exactly where a scan/cost/duration cap matters
    // most. `check_and_record_budget` records any breach into
    // `output.budget_breaches` (surfaced in the JSON) and returns `Err` when
    // `on_breach = "error"`; the error is propagated after the JSON is emitted
    // (below) so a consumer still sees the final payload.
    let budget_result = output.check_and_record_budget(&rocky_cfg.budget, Some(run_id));

    // Persist the RunRecord (after cost population, so the recorded
    // `ModelExecution` entries carry cost + `skip_hash` + upstream
    // freshness signatures). Mirrors the replication / model-only call
    // sites in `run.rs`. This is what makes `--skip-unchanged` work on the
    // full-DAG path — the next run's skip gate reads these per-model
    // executions as its prior-successful baseline — and what surfaces the
    // run in `rocky history` / `rocky state`. Failures are logged and
    // swallowed: bookkeeping must not flip a successful run's exit code.
    //
    // Transformation runs have no single target catalog (per-model targets
    // resolve from each model's sidecar), so `target_catalog = None` — the
    // same posture as the model-only path.
    let audit_ctx = super::run_audit::AuditContext::detect(
        idempotency_key.map(str::to_string),
        None,
        shadow_config,
    );
    let audit = super::run::audit_to_record(&audit_ctx);
    // The no-op run (no models dir) opens no store and writes no record by
    // design; only a run that had a store can have LOST its record (#1884).
    let record_expected = state_store.is_some();
    let custody = super::run::RecordCustody::from_persisted(super::run::persist_run_record(
        state_store.as_ref(),
        &output,
        run_id,
        started_at,
        config_hash,
        &audit,
        pipeline_name,
        config_path,
    ));

    // Monthly product budgets, now that this run's record is written. A breach
    // fires `on_budget_breach` and never changes the exit code.
    super::run::record_product_budgets(state_store.as_ref(), config_path, run_id, &mut output);
    if let Some(hooks) = hook_registry {
        super::run::fire_product_budget_breaches(
            hooks,
            run_id,
            pipeline_name.unwrap_or(""),
            &output.product_budgets,
        )
        .await;
    }

    // Stamp the terminal status onto the emitted payload so a JSON
    // consumer reads it directly instead of re-deriving from counts. A
    // model that failed to compile makes this `Failure` / `PartialFailure`
    // rather than the `Success` default.
    output.status = output.derive_run_status();

    if let Some(p) = &pipes {
        super::run::emit_pipes_events(p, &output);
        p.log(
            "INFO",
            &format!(
                "rocky run complete: {} models executed in {}ms",
                output.materializations.len(),
                output.duration_ms,
            ),
        );
        p.closed();
    }

    if output_json {
        // Through `print_json`, not the pretty serializer directly: the watch
        // loop sets `COMPACT_JSON` to promise one compact object per line,
        // and a serializer called here never sees that flag (#1604).
        crate::output::print_json(&output)?;
        super::run::capture_run_output_for_test(run_id, &output);
    } else {
        crate::status_line!(
            "transformation pipeline complete: {} model(s) executed in {}ms",
            output.materializations.len(),
            output.duration_ms
        );
        for m in &output.materializations {
            crate::status_line!("  {} ({})", m.asset_key.join("."), m.metadata.strategy);
        }
        output.print_model_status_lines();
    }

    // Propagate a hard `[budget]` breach (`on_breach = "error"`) now that the
    // JSON payload has been emitted, matching the replication / model-only
    // ordering.
    // An interrupted run (#1606) exits 130 even when it also breached a
    // hard `[budget]`: the cancel is what ended it.
    if output.interrupted {
        return Err(anyhow::Error::new(super::run::Interrupted { custody }));
    }
    budget_result?;

    // Honour the run-status exit-code contract. A model that failed to
    // compile (recorded in `output.errors` / `tables_failed` by
    // `execute_models`) makes the run a `Failure` (nothing built) or
    // `PartialFailure` (some models built). The JSON `RunOutput` was
    // already emitted above, so a consumer keying on `status` / `errors`
    // sees the failure; this just propagates the non-zero exit code.
    super::run::run_status_exit_result(&output, run_id, custody)?;
    // A successful run whose record did not land (#1884): hand the dispatcher
    // the typed sentinel. It still finalizes the session (the committed
    // models' state must travel) and then applies the exit rule.
    if record_expected && custody == super::run::RecordCustody::Lost {
        return Err(super::run::RunRecordNotPersisted {
            run_id: run_id.to_string(),
        }
        .into());
    }
    Ok(())
}

/// Builds the quality pipeline's `row_count` check from the count query's
/// outcome.
///
/// Extracted so the failure arm is reachable from a test: `run_quality` does
/// not return its `RunOutput`, and the persisted `CheckOutcome` carries no
/// severity, so the distinction this function exists to make was not
/// observable anywhere.
///
/// The rule (#1741, and #1719/#1735 before it): `severity` grades a
/// MEASUREMENT. A count the engine obtained is graded at the configured
/// severity; a query that FAILED measured nothing and takes the
/// `TestSeverity::Error` `row_count_not_evaluated` chose, so it still gates.
///
/// The failure arm used to be built by hand with `not_evaluated: None` and the
/// configured severity — so a `severity = "warning"` quality pipeline whose
/// count query failed stayed out of the error bucket and exited 0, while every
/// consumer read `not_evaluated: None` as "this check ran". It also described a
/// row-count check as `CheckDetails::Custom` with a fabricated
/// `result_value: 0, threshold: 1`.
fn quality_row_count_check(
    queried: rocky_core::traits::AdapterResult<rocky_core::traits::QueryResult>,
    configured: rocky_core::tests::TestSeverity,
) -> rocky_core::checks::CheckResult {
    use rocky_core::checks::{CheckDetails, CheckResult};

    match queried {
        // A query that ANSWERED still has to answer with a number. `unwrap_or(0)`
        // read an empty row set, a missing cell and a non-numeric cell as a
        // measured count of zero, so the check claimed `not_evaluated: None` at
        // the configured severity and a `warning` pipeline exited 0 having
        // counted nothing — the same shape as the failed-query arm below, which
        // this function already fixed for `Err`.
        //
        // `cell_as_u64` is the shared reader; it also accepts an integral JSON
        // float, which the hand-rolled chain here did not, so an adapter
        // returning `5.0` reported a populated table as EMPTY.
        Ok(result) => {
            match rocky_core::checks::cell_as_u64(result.rows.first().and_then(|r| r.first())) {
                Some(count) => CheckResult {
                    name: "row_count".into(),
                    passed: count > 0,
                    severity: configured,
                    not_evaluated: None,
                    details: CheckDetails::RowCount {
                        source_count: count,
                        target_count: count,
                    },
                },
                // A measured `0` is a different answer and keeps the configured
                // severity: the table really did report zero rows.
                None => rocky_core::checks::row_count_not_evaluated(
                    "the row count query returned no readable count",
                ),
            }
        }
        Err(e) => {
            rocky_core::checks::row_count_not_evaluated(format!("the row count query failed: {e}"))
        }
    }
}

/// Records that a schema-wide quality target could not be EXPANDED, as a
/// failing check the engine could not evaluate.
///
/// A `[[pipeline.x.tables]]` entry with no `table` names a whole schema, and
/// Rocky enumerates it with `list_tables_sql`. When that SQL cannot be built,
/// cannot be run, or runs and lists nothing (#1811), no table is known — so
/// every check for that target is unevaluated. The empty listing is the
/// shape a renamed or never-created schema produces: `information_schema`
/// answers it with zero rows, not an error.
///
/// Both arms used to `continue` after a `warn!`, emitting NO `CheckResult` at
/// all. Nothing reached either severity bucket, `error_failures` stayed 0, and
/// a run that had checked nothing persisted `Success` and exited 0. A dropped
/// permission or a renamed schema read as a clean bill of health.
///
/// `custom_not_evaluated` is the right constructor rather than a
/// convenience: the list-tables statement genuinely IS a query Rocky could not
/// evaluate, and the constructor is hard-coded to `TestSeverity::Error`, so
/// this lands in the error bucket and the existing
/// `error_failures > 0 && fail_on_error` path fails the run (#1741).
fn checks_for_unexpandable_target(
    output: &mut RunOutput,
    table_ref: &rocky_core::config::TableRef,
    list_sql: &str,
    reason: String,
) {
    output.check_results.push(TableCheckOutput {
        asset_key: vec![table_ref.catalog.clone(), table_ref.schema.clone()],
        checks: vec![rocky_core::checks::custom_not_evaluated(
            "schema_expansion",
            list_sql,
            0,
            reason,
        )],
    });
}

/// Brings a quality run's `check_gate_failed` and `status` into agreement
/// with the verdict its checks produced, before anything is emitted or
/// persisted.
///
/// `RunOutput::derive_run_status` keys on
/// `tables_copied`/`tables_failed`/`check_gate_failed`/`interrupted` and
/// IGNORES `check_results`, and nothing else in `run_quality` sets the gate.
/// So a quality run with FAILING error-severity checks derived `Success`, and
/// the schedule reconciler would treat a failed quality gate as a satisfied
/// `after`/`freshness` demand. This maps the SAME condition the exit code uses
/// (`error_failures > 0 && fail_on_error`) onto `check_gate_failed`, the field
/// built to carry it.
///
/// Onto the gate, not onto `tables_failed` (#1816). The first version of this
/// wrote the failed-CHECK count into `tables_failed`, whose contract is a
/// count of tables and models that "never counts checks": one table with three
/// failing checks reported `tables_failed: 3`, `check_gate_failed: false`, and
/// a `dagster-rocky` consumer that compares `tables_failed` with the itemised
/// `errors` read three unattributable failed tables. `status` came out right
/// by accident, through the count. Now the count stays what it is (a quality
/// run copies nothing and fails no table) and the gate says why the run
/// failed, which is what `RunRecord::check_gate_failed` persists and what the
/// resume gate inherits.
///
/// It also stamps `status`, which `run_quality` never derived at all — the
/// field kept the `RunStatus::Success` that `RunOutput::new` defaults it to,
/// whatever the checks found.
///
/// **Call this before the JSON emit** (#1788). Doing the correction afterwards
/// left the payload saying `"status": "success"` while the persisted record
/// said `Failure` and the process exited non-zero — three signals, two of them
/// right. `status`'s own doc comment promises consumers they "no longer need to
/// re-derive status from counts themselves", and `rocky-sdk` and
/// `dagster-rocky` are those consumers. `#1604` governs HOW the payload is
/// printed (through `print_json`, so `COMPACT_JSON` is honoured), not when it
/// is built, so nothing there depended on the stale value. The end-to-end test
/// in `rocky/tests/quality_check_gate.rs` reads the emitted payload through
/// the real binary, so moving this call below the emit fails it.
fn finalize_quality_status(output: &mut RunOutput, error_failures: usize, fail_on_error: bool) {
    output.check_gate_failed = error_failures > 0 && fail_on_error;
    output.status = output.derive_run_status();
}

/// Execute `rocky run` for a quality pipeline.
///
/// Runs data quality checks against the specified tables without any data movement.
#[allow(clippy::too_many_arguments)]
#[tracing::instrument(skip_all, name = "run_quality")]
pub async fn run_quality(
    config_path: &Path,
    pipeline: &rocky_core::config::QualityPipelineConfig,
    rocky_cfg: &rocky_core::config::RockyConfig,
    output_json: bool,
    // Canonical state path resolved once by `main.rs`/`run()` — the SAME path
    // every other pipeline type opens. The quality run persists its `RunRecord`
    // here so the schedule reconciler's `after`/`freshness` demands and `rocky
    // history` observe it. The dispatch site (`run::run`) owns the surrounding
    // `RemoteStateSession` so this record rides the terminal upload.
    state_path: &Path,
    // `run()`'s `run_id` + `started_at`, threaded so the persisted
    // `RunRecord::run_id` matches the idempotency stamp at the dispatch site.
    run_id: &str,
    started_at: DateTime<Utc>,
    // Config fingerprint computed once in `run()` (mirrors every other
    // `persist_run_record` call site).
    config_hash: &str,
    // The resolved `--pipeline` name, stamped onto the persisted `RunRecord` so
    // the reconciler can answer `after`/`freshness` demands on this pipeline.
    pipeline_name: &str,
    // The run's cancellation token (#1606). Checked before each table and
    // before each quarantine; never between a quarantine's statements.
    cancel: &tokio_util::sync::CancellationToken,
) -> Result<()> {
    let start = Instant::now();

    let pipes = crate::pipes::PipesEmitter::detect()?;
    if let Some(p) = &pipes {
        p.log("INFO", "rocky run starting (quality pipeline)");
    }

    let adapter_registry = AdapterRegistry::from_config(rocky_cfg)?;
    let warehouse_adapter = adapter_registry.warehouse_adapter(&pipeline.target.adapter)?;
    let dialect = warehouse_adapter.dialect();

    let mut output = RunOutput::new(
        String::new(),
        0,
        pipeline.execution.concurrency.max_concurrency(),
    );
    output.pipeline_type = Some("quality".to_string());

    let row_count_severity = pipeline.checks.row_count.severity();

    // For the text summary: `check_results` holds one entry per TABLE checked
    // plus one per schema-wide target that could not be expanded, so its
    // length is not a table count (#1811 round one). Counted here instead.
    let mut tables_checked = 0usize;
    let mut targets_unexpanded = 0usize;
    let mut quarantines_not_applied = 0usize;
    // Opened only when a quarantine needs it (a `tag` ownership record), then
    // reused for the run record below: the store takes a writer lock.
    let mut quarantine_store: Option<StateStore> = None;

    if !pipeline.checks.enabled {
        warn!("quality pipeline checks are disabled — nothing to do");
    } else {
        'targets: for table_ref in &pipeline.tables {
            // Cancel (#1606): check no further target. Checks are read-only,
            // so a skipped table loses nothing; it records no check result.
            if cancel.is_cancelled() {
                output.interrupted = true;
                break;
            }
            let tables_to_check: Vec<String> = if let Some(ref table) = table_ref.table {
                vec![table.clone()]
            } else {
                let list_sql = match dialect.list_tables_sql(&table_ref.catalog, &table_ref.schema)
                {
                    Ok(sql) => sql,
                    Err(e) => {
                        warn!(
                            catalog = table_ref.catalog.as_str(),
                            schema = table_ref.schema.as_str(),
                            error = %e,
                            "failed to build list-tables SQL"
                        );
                        checks_for_unexpandable_target(
                            &mut output,
                            table_ref,
                            "",
                            format!("could not build the list-tables SQL: {e}"),
                        );
                        targets_unexpanded += 1;
                        continue;
                    }
                };
                match warehouse_adapter.execute_query(&list_sql).await {
                    Ok(result) => {
                        let row_count = result.rows.len();
                        let listed: Vec<String> = result
                            .rows
                            .into_iter()
                            .filter_map(|r| r.first().and_then(|v| v.as_str().map(String::from)))
                            .collect();
                        // A row whose first cell is not a string is dropped
                        // by the collect above; say so rather than silently
                        // checking fewer tables than the schema listed.
                        if listed.len() < row_count {
                            warn!(
                                catalog = table_ref.catalog.as_str(),
                                schema = table_ref.schema.as_str(),
                                listed = row_count,
                                usable = listed.len(),
                                "some listed rows carried no table name and were skipped"
                            );
                        }
                        // A listing that succeeds with ZERO rows is the door
                        // #1786 left open (#1811). A schema that was renamed
                        // or never created is not an error to
                        // `information_schema`; it is an empty answer. The
                        // loop below then iterated nothing and emitted
                        // nothing, so a run that had checked no table at all
                        // reported `Success` and exited 0 — a scheduled
                        // quality pipeline pointed at a renamed schema stayed
                        // green forever. An empty expansion is a target the
                        // engine could not evaluate, recorded the same way as
                        // one it could not list, so "nothing matched" cannot
                        // read as "everything passed".
                        if listed.is_empty() {
                            warn!(
                                catalog = table_ref.catalog.as_str(),
                                schema = table_ref.schema.as_str(),
                                "the schema listed no tables — nothing was checked"
                            );
                            checks_for_unexpandable_target(
                                &mut output,
                                table_ref,
                                &list_sql,
                                format!(
                                    "the schema listed no tables, so nothing was checked: \
                                     `{}.{}` may be missing, renamed, or empty",
                                    table_ref.catalog, table_ref.schema
                                ),
                            );
                            targets_unexpanded += 1;
                            continue;
                        }
                        listed
                    }
                    Err(e) => {
                        warn!(
                            catalog = table_ref.catalog.as_str(),
                            schema = table_ref.schema.as_str(),
                            error = %e,
                            "failed to list tables in schema"
                        );
                        checks_for_unexpandable_target(
                            &mut output,
                            table_ref,
                            &list_sql,
                            format!("could not list the tables in this schema: {e}"),
                        );
                        targets_unexpanded += 1;
                        continue;
                    }
                }
            };

            for table_name in &tables_to_check {
                if cancel.is_cancelled() {
                    output.interrupted = true;
                    break 'targets;
                }
                tables_checked += 1;
                let full_table = dialect
                    .format_table_ref(&table_ref.catalog, &table_ref.schema, table_name)
                    .unwrap_or_else(|_| {
                        format!("{}.{}.{}", table_ref.catalog, table_ref.schema, table_name)
                    });

                let asset_key = vec![
                    table_ref.catalog.clone(),
                    table_ref.schema.clone(),
                    table_name.clone(),
                ];
                let mut checks = Vec::new();

                // Row count check
                if pipeline.checks.row_count.enabled() {
                    let queried = warehouse_adapter
                        .execute_query(&format!("SELECT COUNT(*) FROM {full_table}"))
                        .await;
                    if let Err(e) = &queried {
                        warn!(error = %e, table = %full_table, "row count query failed");
                    }
                    checks.push(quality_row_count_check(queried, row_count_severity));
                }

                // Custom checks — shared with the replication runner (run.rs)
                // via `run_custom_checks`.
                checks.extend(
                    run_custom_checks(
                        warehouse_adapter.as_ref(),
                        &full_table,
                        &pipeline.checks.custom,
                    )
                    .await,
                );

                // Row-level assertions — match by unqualified table name.
                // Shared with the replication runner (run.rs) via
                // `run_table_assertions` so uniqueness and the other assertions
                // fire identically on both surfaces.
                checks.extend(
                    run_table_assertions(
                        warehouse_adapter.as_ref(),
                        dialect,
                        &full_table,
                        table_name,
                        &pipeline.checks.assertions,
                    )
                    .await,
                );

                output.check_results.push(TableCheckOutput {
                    asset_key: asset_key.clone(),
                    checks,
                });

                // Row quarantine — split/tag/drop rows that violate
                // error-severity row-level assertions. Compiles from
                // config (not from assertion query results) so a failed
                // assertion query does not suppress quarantine.
                //
                // A compile failure does not suppress it silently either: see
                // the `Err` arm below, which records an error-severity check
                // rather than skipping. The two together are what the sentence
                // above claims — before that arm existed, this comment was
                // half true, because a refused predicate suppressed quarantine
                // completely.
                #[cfg(test)]
                if CANCEL_AFTER_QUALITY_CHECKS_FOR_TEST
                    .lock()
                    .ok()
                    .is_some_and(|mut ids| {
                        ids.remove(run_id) || ids.remove(&format!("{run_id}/{table_name}"))
                    })
                {
                    cancel.cancel();
                }
                // Cancel (#1606): start no quarantine after a signal. Its
                // statements are never cut once started. Only where a
                // quarantine would run: a signal after the last table's checks
                // skipped nothing, so it keeps the gate verdict.
                if pipeline
                    .checks
                    .quarantine
                    .as_ref()
                    .is_some_and(|q_cfg| q_cfg.enabled)
                    && cancel.is_cancelled()
                {
                    output.interrupted = true;
                    break 'targets;
                }
                if let Some(ref q_cfg) = pipeline.checks.quarantine
                    && q_cfg.enabled
                {
                    let ir_ref = rocky_ir::TableRef {
                        catalog: table_ref.catalog.clone(),
                        schema: table_ref.schema.clone(),
                        table: table_name.clone(),
                    };
                    // `split` and `tag` check their label names against the
                    // source's columns before any statement runs (#2065), so
                    // the columns (and, for `tag`, the ownership record) are
                    // read first. A read that fails refuses the quarantine
                    // like a compile error: nothing has been written yet.
                    let compiled = if rocky_core::quarantine::needs_source_columns(q_cfg)
                        && rocky_core::quarantine::has_quarantinable_assertions(
                            &pipeline.checks.assertions,
                            table_name,
                        ) {
                        read_quarantine_source(
                            warehouse_adapter.as_ref(),
                            &ir_ref,
                            q_cfg,
                            state_path,
                            &mut quarantine_store,
                        )
                        .await
                    } else {
                        Ok(rocky_core::quarantine::SourceColumns::default())
                    }
                    .and_then(|source| {
                        rocky_core::quarantine::compile_quarantine_sql(
                            &pipeline.checks.assertions,
                            table_name,
                            &ir_ref,
                            dialect,
                            q_cfg,
                            &source,
                        )
                        .map_err(|e| e.to_string())
                    });
                    match compiled {
                        Ok(Some(plan)) => {
                            let ownership = plan
                                .ownership_after
                                .clone()
                                .map(|record| (plan.source_table.clone(), record));
                            let (q_output, mut write_error) = execute_quarantine_plan(
                                warehouse_adapter.as_ref(),
                                asset_key.clone(),
                                plan,
                            )
                            .await;
                            // `tag` wrote its label columns: record that Rocky
                            // owns them, so the next run replaces them rather
                            // than refusing (#2065). Only after the statement
                            // succeeded, so a record never claims a column
                            // that was not written. A record that does not
                            // land fails the run: the data is right, but the
                            // next run would refuse these columns as a user's.
                            if write_error.is_none()
                                && let Some((table, record)) = ownership
                                && let Err(e) =
                                    open_quarantine_store(&mut quarantine_store, state_path)
                                        .and_then(|store| {
                                            store
                                                .set_quarantine_ownership(&table, &record)
                                                .map_err(|e| e.to_string())
                                        })
                            {
                                warn!(error = %e, table = %table, "quarantine label ownership not recorded");
                                write_error = Some(TableErrorOutput {
                                    asset_key: asset_key.clone(),
                                    error: format!(
                                        "quarantine write did not complete: the label columns \
                                         were written, but recording that Rocky owns them failed, \
                                         so the next `tag` run will refuse them: {e}"
                                    ),
                                    failure_kind: FailureKind::Unknown,
                                    cooldown_seconds: None,
                                });
                            }
                            // A statement that failed is a split that did not
                            // happen, or happened halfway (#2052). `ok: false`
                            // on its own reached the JSON and nothing that
                            // decides the exit code.
                            //
                            // Recorded three ways. The check carries the reason
                            // to the JSON and Dagster, as `quarantine:compile`
                            // does. The table is counted in `tables_failed` AND
                            // itemised in `errors`, which consumers expect to
                            // agree (Dagster's empty-output pass, the persisted
                            // run record). It fails the run whatever
                            // `fail_on_error` says: that knob lets a failed
                            // CHECK pass, and this is a write that did not
                            // complete, which may have left the quarantine
                            // table new and the valid table stale.
                            if let Some(write_error) = write_error {
                                output.tables_failed += 1;
                                quarantines_not_applied += 1;
                                let reason = q_output
                                    .error
                                    .clone()
                                    .unwrap_or_else(|| write_error.error.clone());
                                output.errors.push(write_error);
                                output.check_results.push(TableCheckOutput {
                                    asset_key: asset_key.clone(),
                                    checks: vec![rocky_core::checks::quarantine_not_evaluated(
                                        "quarantine:execute",
                                        reason,
                                    )],
                                });
                            }
                            output.quarantine.push(q_output);
                        }
                        Ok(None) => {} // no quarantinable assertions
                        // A quarantine that did not run is NOT a quarantine
                        // that found nothing. This used to warn and continue,
                        // so a refused predicate meant the rows quarantine
                        // existed to catch flowed on, with nothing in
                        // `RunOutput` saying the split never happened.
                        //
                        // Recorded as a failing error-severity check instead,
                        // the way #1820 records a refused assertion, so the
                        // reason reaches the JSON and Dagster rather than a
                        // log line. And as a failed table, the way a failed
                        // quarantine write is above, so the run fails whatever
                        // `fail_on_error` says: the valid table was not
                        // rewritten, so downstream reads the previous run's.
                        // `split` on a warehouse without star exclusion
                        // (Trino) lands here too.
                        //
                        // Not a hard abort: the compile runs BEFORE any
                        // quarantine statement executes, so nothing is
                        // half-written and there is no partial split to
                        // unwind. The other tables still run.
                        Err(e) => {
                            warn!(
                                error = %e,
                                table = %full_table,
                                "failed to compile quarantine SQL"
                            );
                            output.tables_failed += 1;
                            quarantines_not_applied += 1;
                            output.errors.push(TableErrorOutput {
                                asset_key: asset_key.clone(),
                                error: format!("quarantine did not run: {e}"),
                                failure_kind: FailureKind::CompileError,
                                cooldown_seconds: None,
                            });
                            output.check_results.push(TableCheckOutput {
                                asset_key: asset_key.clone(),
                                // Namespaced with a colon so it cannot
                                // collide with an assertion's name on this
                                // asset. Dagster's `emit_check_results` has
                                // no dedup, and a duplicate
                                // (asset_key, check_name) raises "returned an
                                // output multiple times".
                                checks: vec![rocky_core::checks::quarantine_not_evaluated(
                                    "quarantine:compile",
                                    e,
                                )],
                            });
                        }
                    }
                }
            }
        }
    }

    output.duration_ms = start.elapsed().as_millis() as u64;

    if let Some(p) = &pipes {
        super::run::emit_pipes_events(p, &output);
        p.closed();
    }

    let (error_failures, warning_failures) = count_failures_by_severity(&output);

    // Called BEFORE the JSON emit below, not after (#1788).
    finalize_quality_status(&mut output, error_failures, pipeline.checks.fail_on_error);

    if output_json {
        // Through `print_json`, not the pretty serializer directly: the watch
        // loop sets `COMPACT_JSON` to promise one compact object per line,
        // and a serializer called here never sees that flag (#1604).
        crate::output::print_json(&output)?;
        super::run::capture_run_output_for_test(run_id, &output);
    } else {
        let total_checks: usize = output.check_results.iter().map(|t| t.checks.len()).sum();
        let quarantine_summary = if output.quarantine.is_empty() {
            String::new()
        } else {
            let total_q: u64 = output
                .quarantine
                .iter()
                .filter_map(|q| q.quarantined_rows)
                .sum();
            format!(
                ", quarantined {total_q} row(s) across {} table(s)",
                output.quarantine.len()
            )
        };
        let unexpanded_summary = if targets_unexpanded == 0 {
            String::new()
        } else {
            format!(", {targets_unexpanded} schema target(s) could not be expanded")
        };
        crate::status_line!(
            "quality pipeline complete: {total_checks} check(s) across {tables_checked} table(s){unexpanded_summary}, {error_failures} error / {warning_failures} warning failed{quarantine_summary}, in {}ms",
            output.duration_ms
        );
    }

    // Persist the canonical `RunRecord` (before the failure bail, so a failed
    // gate is recorded as `Failure` for the reconciler). Opening the store is
    // fatal on failure — a run that cannot record its outcome is not a usable
    // success for the scheduler; the dispatch site abandons the session on the
    // resulting `Err`. Mirrors the transformation call site: submission_id +
    // trigger are read from the environment inside `persist_run_record`.
    let store = match quarantine_store.take() {
        Some(store) => store,
        None => StateStore::open(state_path)
            .with_context(|| format!("failed to open state store at {}", state_path.display()))?,
    };
    // `rocky run --branch` / `--shadow` on a quality pipeline is refused in
    // `run.rs` (`require_shadow_support`) before this function runs (#2161), so
    // there is no `ShadowConfig` here and no Rocky branch to record: a run that
    // reached this function was never given one.
    // #1884: the marker that survives only if the record write below fails.
    // This arm opens its store only now, so the marker shares the record's
    // moment rather than the run's start; it still marks a lost record.
    super::run::mark_run_started(&store, run_id, started_at, Some(pipeline_name));
    let audit_ctx = super::run_audit::AuditContext::detect(None, None, None);
    let audit = super::run::audit_to_record(&audit_ctx);
    let recorded = super::run::persist_run_record(
        Some(&store),
        &output,
        run_id,
        started_at,
        config_hash,
        &audit,
        Some(pipeline_name),
        Some(config_path),
    );

    // Cancel (#1606): an interrupted run exits 130 whatever its checks found,
    // as `rocky run` does. Checked before the gate so a partial run is never
    // reported as a gate verdict.
    if output.interrupted {
        return interrupted_result(recorded, run_id);
    }
    // Monthly product budgets, now that this run's record is written. Only
    // warns: the gate below decides the exit code. The JSON was printed above.
    super::run::check_product_budgets_and_fire(
        Some(&store),
        Some(config_path),
        &rocky_cfg.hooks,
        run_id,
        pipeline_name,
        &mut output,
    )
    .await;
    // A quarantine that was refused or did not complete fails the run with the
    // check gate off too. Its `quarantine:compile` or `quarantine:execute`
    // check is among `error_failures`.
    if error_failures > 0 && (pipeline.checks.fail_on_error || quarantines_not_applied > 0) {
        if !recorded {
            // The gate failed AND the record did not land. The typed error
            // below is the dispatcher's proof that the record is persisted and
            // may ride the terminal upload; returned here it would publish a
            // ledger that does not contain this run, and a fresh pod would
            // read an authoritative history with the failure missing (#1816).
            // Untyped, so the dispatcher abandons the session, and nothing
            // claims the record exists.
            anyhow::bail!(
                "quality pipeline failed: {error_failures} error-severity check(s) failed \
                 (run_id: {run_id}); the run record could not be written to the state store, \
                 so this failure is not in the run history"
            );
        }
        // Typed, not `bail!`: the dispatcher still holds this run's remote-state
        // session and must finalize (upload the record persisted just above)
        // rather than abandon on what it would otherwise read as a hard exit
        // (#1816).
        return Err(super::run::QualityGateFailure {
            count: error_failures,
            run_id: run_id.to_string(),
        }
        .into());
    }
    // A passing quality run whose record did not land (#1884): the
    // dispatcher finalizes, then applies the exit rule.
    if !recorded {
        return Err(super::run::RunRecordNotPersisted {
            run_id: run_id.to_string(),
        }
        .into());
    }

    Ok(())
}

/// Execute every assertion targeting `table_unqualified` against `full_table`,
/// returning one [`CheckResult`] per matching assertion.
///
/// Shared by the quality runner (this module) and the replication runner
/// (`run.rs`) so uniqueness and the other row-level assertions fire on both
/// surfaces with identical pass/fail classification. `full_table` must already
/// be dialect-formatted (quoted/qualified). Degradation is graceful: an
/// SQL-generation error skips that assertion; a query error records a failed
/// `CheckResult` — neither aborts the caller.
/// Execute every custom check against `full_table`, returning one
/// [`CheckResult`] per check. Shared by the quality runner (this module) and
/// the replication runner (`run.rs`) so `[[checks.custom]]` fires identically
/// on both surfaces. `full_table` must already be dialect-formatted
/// (quoted/qualified). A query error records a failed `CheckResult` rather than
/// aborting the caller.
pub(crate) async fn run_custom_checks(
    warehouse: &dyn rocky_core::traits::WarehouseAdapter,
    full_table: &str,
    customs: &[rocky_core::config::CustomCheckConfig],
) -> Vec<rocky_core::checks::CheckResult> {
    use rocky_core::checks::cell_as_u64;

    let mut results = Vec::new();
    for custom in customs {
        let sql = custom.sql.replace("{table}", full_table);
        let severity = custom.severity;
        match warehouse.execute_query(&sql).await {
            Ok(result) => {
                // `cell_as_u64` returns `None` on an absent/unparseable cell
                // *specifically* so a parse failure isn't read as a real 0.
                // With the default `threshold = 0` a violation-counting check
                // passes iff `result_value <= 0`, so defaulting `None` to 0
                // would report a never-evaluated check as green. Treat an
                // unparseable count as a check failure instead.
                match cell_as_u64(result.rows.first().and_then(|r| r.first())) {
                    Some(result_value) => {
                        // Delegate to the single canonical custom-check evaluator so
                        // the wired path and `checks::check_custom` can't drift on the
                        // pass condition again. `threshold` is the MAX allowed
                        // failing-row count, so the check passes iff
                        // `result_value <= threshold`. `check_custom` defaults
                        // severity to Error; restore the check's configured severity.
                        let mut check = rocky_core::checks::check_custom(
                            &custom.name,
                            &sql,
                            result_value,
                            custom.threshold,
                        );
                        check.severity = severity;
                        results.push(check);
                    }
                    None => {
                        warn!(
                            check = custom.name.as_str(),
                            "custom check returned no parseable count; failing the check"
                        );
                        // No `severity = severity` here: a check the engine
                        // could not evaluate keeps the `TestSeverity::Error`
                        // `custom_not_evaluated` chose, so it still gates
                        // (#1735). The configured severity is about a
                        // measured violation count.
                        results.push(rocky_core::checks::custom_not_evaluated(
                            &custom.name,
                            &sql,
                            custom.threshold,
                            "the custom check query returned no readable count",
                        ));
                    }
                }
            }
            Err(e) => {
                warn!(error = %e, check = custom.name.as_str(), "custom check query failed");
                // Same as the unparseable-count arm: a query Rocky could not
                // run keeps its constructor's Error severity (#1735).
                results.push(rocky_core::checks::custom_not_evaluated(
                    &custom.name,
                    &sql,
                    custom.threshold,
                    format!("the custom check query failed: {e}"),
                ));
            }
        }
    }
    results
}

/// The not-evaluated results for every `[[checks.custom]]` entry, for a
/// table the runner could not address at all (its reference failed to
/// format). One result per custom check, so the tally stays complete.
pub(crate) fn custom_checks_not_evaluated(
    customs: &[rocky_core::config::CustomCheckConfig],
    reason: &str,
) -> Vec<rocky_core::checks::CheckResult> {
    customs
        .iter()
        .map(|custom| {
            // Every result here is not-evaluated by construction, so none
            // takes `custom.severity` — each keeps its constructor's
            // `TestSeverity::Error` and still gates (#1735).
            rocky_core::checks::custom_not_evaluated(
                &custom.name,
                &custom.sql,
                custom.threshold,
                reason,
            )
        })
        .collect()
}

/// The not-evaluated results for every assertion declared on
/// `table_unqualified`, for a table the runner could not address at all
/// (its reference failed to format). Same selection as
/// [`run_table_assertions`], so the two agree on which assertions a table
/// owns.
pub(crate) fn table_assertions_not_evaluated(
    table_unqualified: &str,
    assertions: &[rocky_core::config::QualityAssertion],
    reason: &str,
) -> Vec<rocky_core::checks::CheckResult> {
    assertions
        .iter()
        .filter(|assertion| assertion.table.as_str() == table_unqualified)
        .map(|assertion| {
            rocky_core::checks::assertion_not_evaluated(
                assertion.resolved_name(),
                rocky_core::tests::test_type_kind(&assertion.test.test_type),
                assertion.test.column.clone(),
                reason,
            )
        })
        .collect()
}

pub(crate) async fn run_table_assertions(
    warehouse: &dyn rocky_core::traits::WarehouseAdapter,
    dialect: &dyn rocky_core::traits::SqlDialect,
    full_table: &str,
    table_unqualified: &str,
    assertions: &[rocky_core::config::QualityAssertion],
) -> Vec<rocky_core::checks::CheckResult> {
    use rocky_core::checks::{CheckDetails, CheckResult, assertion_not_evaluated};
    use rocky_core::tests::generate_test_sql_with_dialect;

    let mut results = Vec::new();
    for assertion in assertions {
        if assertion.table.as_str() != table_unqualified {
            continue;
        }
        let test = &assertion.test;
        let kind = rocky_core::tests::test_type_kind(&test.test_type);
        let name = assertion.resolved_name();
        let sql = match generate_test_sql_with_dialect(test, full_table, dialect) {
            Ok(s) => s,
            Err(e) => {
                // A check that will not run must NOT vanish from the tally —
                // a silent `continue` here made "N checks passed" overstate.
                // Report it as a failing check at the check's own severity,
                // the same shape the failed-query arm below uses.
                warn!(
                    error = %e,
                    table = %full_table,
                    assertion = %name,
                    "failed to generate assertion SQL — reporting the check as not evaluated"
                );
                results.push(assertion_not_evaluated(
                    name,
                    kind,
                    test.column.clone(),
                    format!("could not generate the assertion SQL: {e}"),
                ));
                continue;
            }
        };

        match warehouse.execute_query(&sql).await {
            Ok(result) => match classify_assertion(&test.test_type, &result.rows) {
                Some((passed, failing_rows)) => results.push(CheckResult {
                    name,
                    passed,
                    severity: test.severity,
                    not_evaluated: None,
                    details: CheckDetails::Assertion {
                        kind: kind.to_string(),
                        column: test.column.clone(),
                        failing_rows,
                    },
                }),
                None => {
                    // A count that does not parse is not a zero. Defaulting it
                    // passed every count-based assertion whose result cell the
                    // adapter rendered in a shape the parser did not read.
                    warn!(table = %full_table, assertion = %name, "assertion query returned no readable count — reporting the check as not evaluated");
                    results.push(assertion_not_evaluated(
                        name,
                        kind,
                        test.column.clone(),
                        "the assertion query returned no readable count",
                    ));
                }
            },
            Err(e) => {
                warn!(error = %e, table = %full_table, assertion = %name, "assertion query failed");
                results.push(assertion_not_evaluated(
                    name,
                    kind,
                    test.column.clone(),
                    format!("the assertion query failed: {e}"),
                ));
            }
        }
    }
    results
}

/// Classify an assertion query's result into `(passed, failing_rows)`.
///
/// The classification is kind-dependent:
/// - `NotNull` / `Expression`: first cell is a failure count; 0 passes.
/// - `Unique` / `AcceptedValues` / `Relationships`: every result row is a
///   violation; empty result passes. `failing_rows` is the row count.
/// - `RowCountRange`: first cell is the total row count; pass/fail decided
///   by the caller against `min`/`max` (handled below).
///
/// Returns `None` when a count-based kind's first cell is absent or does not
/// read as a non-negative integer. That is "could not evaluate", not zero
/// failing rows: a defaulted 0 passed the assertion (#1602).
fn classify_assertion(
    t: &rocky_core::tests::TestType,
    rows: &[Vec<serde_json::Value>],
) -> Option<(bool, u64)> {
    use rocky_core::tests::TestType;
    let first_cell_u64 =
        || -> Option<u64> { rocky_core::checks::cell_as_u64(rows.first().and_then(|r| r.first())) };
    match t {
        // Count-based: first cell is the count of failing rows.
        TestType::NotNull
        | TestType::Expression { .. }
        | TestType::InRange { .. }
        | TestType::RegexMatch { .. }
        | TestType::NotInFuture
        | TestType::OlderThanNDays { .. } => {
            let n = first_cell_u64()?;
            Some((n == 0, n))
        }
        // Row-set-based: every returned row is a violation.
        TestType::Unique
        | TestType::UniqueExpr { .. }
        | TestType::AcceptedValues { .. }
        | TestType::Relationships { .. }
        | TestType::Composite { .. } => {
            let n = rows.len() as u64;
            Some((n == 0, n))
        }
        TestType::RowCountRange { min, max } => {
            let n = first_cell_u64()?;
            let within_min = min.map(|m| n >= m).unwrap_or(true);
            let within_max = max.map(|m| n <= m).unwrap_or(true);
            Some((within_min && within_max, n))
        }
        // Aggregate: the test SQL returns a single 0/1 cell (0 = pass).
        TestType::Aggregate { .. } => {
            let n = first_cell_u64()?;
            Some((n == 0, n))
        }
    }
}

/// Open the state store for a quarantine, once per run.
fn open_quarantine_store<'a>(
    store: &'a mut Option<StateStore>,
    state_path: &Path,
) -> std::result::Result<&'a StateStore, String> {
    if store.is_none() {
        *store = Some(StateStore::open(state_path).map_err(|e| {
            format!(
                "could not open the state store at {}: {e}",
                state_path.display()
            )
        })?);
    }
    store
        .as_ref()
        .ok_or_else(|| "state store not open".to_string())
}

/// Read what [`rocky_core::quarantine::compile_quarantine_sql`] checks label
/// names against (#2065): the source's columns, and for `tag` the labels
/// Rocky recorded writing there. Keyed by the source's dialect-formatted name,
/// the same name the `tag` statement writes.
async fn read_quarantine_source(
    warehouse: &dyn rocky_core::traits::WarehouseAdapter,
    table_ref: &rocky_ir::TableRef,
    config: &rocky_core::config::QuarantineConfig,
    state_path: &Path,
    store: &mut Option<StateStore>,
) -> std::result::Result<rocky_core::quarantine::SourceColumns, String> {
    let columns = warehouse
        .describe_table(table_ref)
        .await
        .map_err(|e| {
            format!(
                "could not read the source table's columns to check the label names against: {e}"
            )
        })?
        .into_iter()
        .map(|c| c.name)
        .collect();
    let ownership = if matches!(config.mode, rocky_core::config::QuarantineMode::Tag) {
        let table = warehouse
            .dialect()
            .format_table_ref(&table_ref.catalog, &table_ref.schema, &table_ref.table)
            .map_err(|e| e.to_string())?;
        open_quarantine_store(store, state_path)?
            .get_quarantine_ownership(&table)
            .map_err(|e| format!("could not read the quarantine label ownership record: {e}"))?
    } else {
        None
    };
    Ok(rocky_core::quarantine::SourceColumns {
        columns: Some(columns),
        ownership,
    })
}

/// Execute a compiled [`rocky_core::quarantine::QuarantinePlan`] against
/// the warehouse and return a [`QuarantineOutput`] summarizing the result,
/// plus the run-level error entry when `ok` is false.
///
/// The error entry is built here, while the warehouse error is still typed,
/// so its `failure_kind` and `cooldown_seconds` come from the adapter (a
/// tripped circuit breaker, say) rather than from a string.
///
/// Statements execute in plan order — quarantine before valid for `split`
/// mode, so a partial failure leaves a stray quarantine table rather than a
/// stale valid table downstream pipelines might read. Row counts are
/// captured via `SELECT COUNT(*)` against the written tables; adapters
/// that cannot count leave the fields as `None`.
///
/// `split` drops its intermediate label table afterwards, whether the
/// statements succeeded or not. A drop that fails also sets `ok: false`: the
/// caller fails the run on it, because a table Rocky wrote would otherwise
/// stay in the schema with nothing saying so.
async fn execute_quarantine_plan(
    warehouse: &dyn rocky_core::traits::WarehouseAdapter,
    asset_key: Vec<String>,
    plan: rocky_core::quarantine::QuarantinePlan,
) -> (QuarantineOutput, Option<TableErrorOutput>) {
    let mode_str = match plan.mode {
        rocky_core::config::QuarantineMode::Split => "split",
        rocky_core::config::QuarantineMode::Tag => "tag",
        rocky_core::config::QuarantineMode::Drop => "drop",
    };
    let mut out = QuarantineOutput {
        asset_key,
        mode: mode_str.to_string(),
        valid_table: plan.valid_table.clone(),
        quarantine_table: plan.quarantine_table.clone(),
        valid_rows: None,
        quarantined_rows: None,
        ok: true,
        error: None,
    };

    let mut errors: Vec<String> = Vec::new();
    // The first failure's classification: it is the one that stopped the plan.
    let mut classified: Option<(FailureKind, Option<u64>)> = None;
    for stmt in &plan.statements {
        if let Err(e) = warehouse.execute_statement(&stmt.sql).await {
            classified.get_or_insert_with(|| classify_adapter_error_with_cooldown(&e));
            errors.push(format!("{}: {}", role_label(stmt.role), e));
            warn!(
                role = role_label(stmt.role),
                target = stmt.target.as_str(),
                error = %e,
                "quarantine statement failed"
            );
            break;
        }
    }

    // `drop` on a dialect with no atomic replace (Trino): the valid table is
    // written by a staged swap, run with its probes, rollback and recovery
    // rather than as a plain statement list (ADR-REPLACE).
    if errors.is_empty()
        && let Some(swap) = &plan.valid_swap
    {
        match swap.execute(warehouse).await {
            Ok(outcome) => {
                for note in outcome.recovered.iter().chain(outcome.warning.iter()) {
                    warn!(target = plan.valid_table.as_str(), "{note}");
                }
            }
            Err(e) => {
                classified.get_or_insert((FailureKind::Unknown, None));
                errors.push(format!(
                    "{}: {}",
                    role_label(rocky_core::quarantine::StatementRole::Valid),
                    e
                ));
                warn!(
                    target = plan.valid_table.as_str(),
                    error = %e,
                    "quarantine valid-table swap failed"
                );
            }
        }
    }

    // After the loop, not inside it: the drop has to run on the failure path
    // too, including when the label statement itself reported failure. A
    // CTAS can commit on the warehouse while the client sees a timeout, so
    // "reported failure" does not mean "created nothing". The table's name
    // carries this plan's random token, so whatever sits under it is this
    // run's to drop. `DROP TABLE IF EXISTS`, so a label statement that really
    // created nothing is not a second error.
    if let Some(stmt) = &plan.drop_intermediate
        && let Err(e) = warehouse.execute_statement(&stmt.sql).await
    {
        classified.get_or_insert_with(|| classify_adapter_error_with_cooldown(&e));
        errors.push(format!(
            "{}: could not drop {}: {}",
            role_label(stmt.role),
            stmt.target,
            e
        ));
        warn!(
            target = stmt.target.as_str(),
            error = %e,
            "quarantine intermediate table was not dropped"
        );
    }

    if !errors.is_empty() {
        let message = errors.join("; ");
        let (failure_kind, cooldown_seconds) = classified.unwrap_or((FailureKind::Unknown, None));
        let write_error = TableErrorOutput {
            asset_key: out.asset_key.clone(),
            error: format!("quarantine write did not complete: {message}"),
            failure_kind,
            cooldown_seconds,
        };
        out.ok = false;
        out.error = Some(message);
        return (out, Some(write_error));
    }

    if !plan.valid_table.is_empty() {
        out.valid_rows = count_rows(warehouse, &plan.valid_table).await;
    }
    if !plan.quarantine_table.is_empty() {
        out.quarantined_rows = count_rows(warehouse, &plan.quarantine_table).await;
    }

    (out, None)
}

fn role_label(role: rocky_core::quarantine::StatementRole) -> &'static str {
    use rocky_core::quarantine::StatementRole;
    match role {
        StatementRole::Label => "label",
        StatementRole::Quarantine => "quarantine",
        StatementRole::Valid => "valid",
        StatementRole::Tag => "tag",
        StatementRole::DropLabels => "drop_labels",
    }
}

async fn count_rows(
    warehouse: &dyn rocky_core::traits::WarehouseAdapter,
    full_table: &str,
) -> Option<u64> {
    let sql = format!("SELECT COUNT(*) FROM {full_table}");
    let result = warehouse.execute_query(&sql).await.ok()?;
    result.rows.first().and_then(|r| r.first()).and_then(|v| {
        v.as_u64()
            .or_else(|| v.as_str().and_then(|s| s.parse().ok()))
    })
}

/// Count failed checks bucketed by severity across every table result.
///
/// One implementation, shared with the replication check gate (#1598), so the
/// two runners can never disagree about which failures are error-severity.
fn count_failures_by_severity(output: &RunOutput) -> (usize, usize) {
    output.check_failures_by_severity()
}

/// Execute `rocky run` for a snapshot (SCD Type 2) pipeline.
///
/// Generates and executes SCD2 MERGE SQL against the target adapter.
#[allow(clippy::too_many_arguments)]
#[tracing::instrument(skip_all, name = "run_snapshot")]
pub async fn run_snapshot(
    config_path: &Path,
    pipeline: &rocky_core::config::SnapshotPipelineConfig,
    rocky_cfg: &rocky_core::config::RockyConfig,
    output_json: bool,
    // Canonical state path resolved once by `run()` — the SAME path every other
    // pipeline type opens. The snapshot run persists its `RunRecord` here so the
    // schedule reconciler's `after`/`freshness` demands and `rocky history`
    // observe it. The dispatch site owns the surrounding `RemoteStateSession`.
    state_path: &Path,
    // `run()`'s `run_id` + `started_at`, threaded so the persisted
    // `RunRecord::run_id` matches the idempotency stamp at the dispatch site
    // (replacing the previously-local `Utc::now()` for consistency).
    run_id: &str,
    started_at: DateTime<Utc>,
    // Config fingerprint computed once in `run()`.
    config_hash: &str,
    // The resolved `--pipeline` name, stamped onto the persisted `RunRecord`.
    pipeline_name: &str,
    // The run's cancellation token (#1606). Checked once, before any warehouse
    // work: the bootstrap, MERGE and INSERT are one logical write with no
    // transaction, so a check between them would let the cancel corrupt the
    // history. Once started, the snapshot runs to completion.
    cancel: &tokio_util::sync::CancellationToken,
) -> Result<()> {
    let start = Instant::now();

    let pipes = crate::pipes::PipesEmitter::detect()?;
    if let Some(p) = &pipes {
        p.log("INFO", "rocky run starting (snapshot pipeline)");
    }

    let adapter_registry = AdapterRegistry::from_config(rocky_cfg)?;
    let warehouse_adapter = adapter_registry.warehouse_adapter(&pipeline.target.adapter)?;

    let mut output = RunOutput::new(String::new(), 0, 1);
    output.pipeline_type = Some("snapshot".to_string());

    if cancel.is_cancelled() {
        output.interrupted = true;
        output.duration_ms = start.elapsed().as_millis() as u64;
        if output_json {
            crate::output::print_json(&output)?;
        }
        return persist_interrupted_record(
            state_path,
            &output,
            run_id,
            started_at,
            config_hash,
            pipeline_name,
        );
    }

    // sql_gen consumes the typed IR directly.
    let model_ir = ModelIr::snapshot(
        TargetRef {
            catalog: pipeline.target.catalog.clone(),
            schema: pipeline.target.schema.clone(),
            table: pipeline.target.table.clone(),
        },
        SourceRef {
            catalog: pipeline.source.catalog.clone(),
            schema: pipeline.source.schema.clone(),
            table: pipeline.source.table.clone(),
        },
        pipeline
            .unique_key
            .iter()
            .map(|s| std::sync::Arc::from(s.as_str()))
            .collect(),
        pipeline.updated_at.clone(),
        pipeline.invalidate_hard_deletes,
        rocky_ir::GovernanceConfig {
            permissions_file: None,
            auto_create_catalogs: pipeline.target.governance.auto_create_catalogs,
            auto_create_schemas: pipeline.target.governance.auto_create_schemas,
        },
    );

    let dialect = warehouse_adapter.dialect();
    let source_columns = warehouse_adapter
        .describe_table(&rocky_ir::TableRef {
            catalog: pipeline.source.catalog.clone(),
            schema: pipeline.source.schema.clone(),
            table: pipeline.source.table.clone(),
        })
        .await;
    let stmts = source_columns
        .context("failed to describe snapshot source")
        .and_then(|columns| {
            let names = columns
                .into_iter()
                .map(|column| column.name)
                .collect::<Vec<_>>();
            sql_gen::generate_snapshot_sql(&model_ir, dialect, &names).map_err(Into::into)
        });

    let mut tables_failed = 0usize;
    match stmts {
        Ok(stmts) => {
            for stmt in &stmts {
                if let Err(e) = warehouse_adapter.execute_query(stmt).await {
                    warn!(error = %e, "snapshot statement failed");
                    tables_failed += 1;
                    // One entry for the one table, with the first cause: a
                    // later statement often fails because of it.
                    if output.errors.is_empty() {
                        let e = anyhow::Error::from(e).context("snapshot statement failed");
                        let (failure_kind, cooldown_seconds) =
                            crate::output::classify_anyhow_error_with_cooldown(&e);
                        output.errors.push(TableErrorOutput {
                            asset_key: vec![
                                pipeline.target.catalog.clone(),
                                pipeline.target.schema.clone(),
                                pipeline.target.table.clone(),
                            ],
                            error: format!("{e:#}"),
                            failure_kind,
                            cooldown_seconds,
                        });
                    }
                }
            }
        }
        Err(e) => {
            warn!(error = %e, "snapshot preflight failed");
            tables_failed = 1;
            let (failure_kind, cooldown_seconds) =
                crate::output::classify_anyhow_error_with_cooldown(&e);
            output.errors.push(TableErrorOutput {
                asset_key: vec![
                    pipeline.target.catalog.clone(),
                    pipeline.target.schema.clone(),
                    pipeline.target.table.clone(),
                ],
                error: format!("{e:#}"),
                failure_kind,
                cooldown_seconds,
            });
        }
    }

    let target_name = format!(
        "{}.{}.{}",
        pipeline.target.catalog, pipeline.target.schema, pipeline.target.table
    );

    if tables_failed == 0 {
        output.tables_copied = 1;
        let duration_ms = start.elapsed().as_millis() as u64;
        // The snapshot table's version identity, read after the write
        // (RV1-P1b). This path records no job ids, so BigQuery reads as
        // `adapter_has_no_version` here. A failed read is recorded as
        // `observe_failed`; it never fails the run.
        let output_version = super::run_output_version::observe_table_version(
            warehouse_adapter.as_ref(),
            &rocky_ir::TableRef {
                catalog: pipeline.target.catalog.clone(),
                schema: pipeline.target.schema.clone(),
                table: pipeline.target.table.clone(),
            },
            &[],
            Utc::now(),
        )
        .await;
        // The snapshot table's stored bytes, read after its only write. A
        // failed read records unknown.
        let stored_bytes = super::run_stored_bytes::measure_single_table(
            warehouse_adapter.as_ref(),
            &rocky_ir::TableRef {
                catalog: pipeline.target.catalog.clone(),
                schema: pipeline.target.schema.clone(),
                table: pipeline.target.table.clone(),
            },
        )
        .await;
        output.materializations.push(MaterializationOutput {
            volume: None,
            write_evidence: None,
            upstream_reads: None,
            attempts: Vec::new(),
            notes: vec![],
            asset_key: vec![
                pipeline.target.catalog.clone(),
                pipeline.target.schema.clone(),
                pipeline.target.table.clone(),
            ],
            rows_copied: None,
            duration_ms,
            started_at,
            metadata: MaterializationMetadata {
                strategy: "snapshot_scd2".to_string(),
                watermark: None,
                target_table_full_name: Some(target_name),
                sql_hash: None,
                column_count: None,
                compile_time_ms: None,
            },
            partition: None,
            cost_usd: None,
            // snapshot_scd2 uses `execute_query` (multi-statement) and
            // doesn't thread stats through yet — BigQuery snapshot cost
            // attribution + job-id capture is a follow-up wave.
            bytes_scanned: None,
            bytes_written: None,
            egress_bytes: None,
            // snapshot models carry no tenant dimension.
            tenant: None,
            job_ids: Vec::new(),
            skip_internal: None,
            recipe_identity: Some(crate::output::recipe_identity_internal(
                &model_ir,
                dialect.name(),
            )),
            // Not the content-addressed write path — no in-process column bytes.
            output_column_hashes: None,
            // Consumer baseline is content-addressed-path only.
            consumed_column_baseline: None,
            output_version: Some(output_version),
            output_target: None,
            stored_bytes,
        });
    } else {
        output.tables_failed = 1;
    }

    output.duration_ms = start.elapsed().as_millis() as u64;

    // The same omission #1788 fixed in `run_quality`, at a third site. This
    // runner does set `tables_failed` before the emit, so the COUNTS in the
    // payload were right — but `status` was never derived, so it kept the
    // `RunStatus::Success` that `RunOutput::new` defaults it to. A failed
    // snapshot therefore emitted `"status": "success"` alongside
    // `"tables_failed": 1`: a payload that contradicts itself.
    output.status = output.derive_run_status();

    if let Some(p) = &pipes {
        super::run::emit_pipes_events(p, &output);
        p.closed();
    }

    if output_json {
        // Through `print_json`, not the pretty serializer directly: the watch
        // loop sets `COMPACT_JSON` to promise one compact object per line,
        // and a serializer called here never sees that flag (#1604).
        crate::output::print_json(&output)?;
    } else {
        crate::status_line!(
            "snapshot pipeline {}: {}.{}.{} -> {}.{}.{} in {}ms",
            if tables_failed == 0 {
                "complete"
            } else {
                "failed"
            },
            pipeline.source.catalog,
            pipeline.source.schema,
            pipeline.source.table,
            pipeline.target.catalog,
            pipeline.target.schema,
            pipeline.target.table,
            output.duration_ms
        );
        for error in &output.errors {
            crate::status_line!("  error: {}", error.error);
        }
    }

    // Persist the canonical `RunRecord` (before the failure bail, so a failed
    // snapshot is recorded as `Failure` for the reconciler). `output` already
    // carries the correct `tables_copied`/`tables_failed` counters set above, so
    // `derive_run_status` (inside `persist_run_record`) needs no status trap —
    // unlike quality. Opening the store is fatal on failure; the dispatch site
    // abandons the session on the resulting `Err`. submission_id + trigger are
    // read from the environment inside `persist_run_record`.
    let store = StateStore::open(state_path)
        .with_context(|| format!("failed to open state store at {}", state_path.display()))?;
    // `rocky run --branch` / `--shadow` on a snapshot pipeline is refused in
    // `run.rs` (`require_shadow_support`) before this function runs, as it is
    // for quality. There is no `ShadowConfig` here because a run that reached
    // this function was never given one.
    // #1884: the marker that survives only if the record write below fails.
    // This arm opens its store only now, so the marker shares the record's
    // moment rather than the run's start; it still marks a lost record.
    super::run::mark_run_started(&store, run_id, started_at, Some(pipeline_name));
    let audit_ctx = super::run_audit::AuditContext::detect(None, None, None);
    let audit = super::run::audit_to_record(&audit_ctx);
    let recorded = super::run::persist_run_record(
        Some(&store),
        &output,
        run_id,
        started_at,
        config_hash,
        &audit,
        Some(pipeline_name),
        Some(config_path),
    );

    // Monthly product budgets, now that this run's record is written. Only
    // warns: it never changes the exit code.
    super::run::check_product_budgets_and_fire(
        Some(&store),
        Some(config_path),
        &rocky_cfg.hooks,
        run_id,
        pipeline_name,
        &mut output,
    )
    .await;

    if tables_failed > 0 {
        anyhow::bail!("snapshot pipeline failed");
    }
    // A successful snapshot whose record did not land (#1884): the
    // dispatcher finalizes, then applies the exit rule.
    if !recorded {
        return Err(super::run::RunRecordNotPersisted {
            run_id: run_id.to_string(),
        }
        .into());
    }
    Ok(())
}

/// Run ids whose quality run cancels its token right after a table's checks
/// (#1606): a deterministic "signal between the checks and the quarantine".
/// A `run_id/table` key cancels after that table's checks only (#2442).
#[cfg(test)]
pub(crate) static CANCEL_AFTER_QUALITY_CHECKS_FOR_TEST: std::sync::LazyLock<
    std::sync::Mutex<std::collections::HashSet<String>>,
> = std::sync::LazyLock::new(|| std::sync::Mutex::new(std::collections::HashSet::new()));

/// The result of a run a signal cut short (#1606), once its record is written.
///
/// `Interrupted` (exit 130) only when the record landed, with `Persisted`
/// custody, so the dispatcher finalizes the remote-state session and the record
/// and any quarantine ownership rows are uploaded (#2442). A record that did not
/// land is an untyped error, so nothing claims it exists, and the session is
/// abandoned.
fn interrupted_result(recorded: bool, run_id: &str) -> Result<()> {
    if !recorded {
        anyhow::bail!(
            "run was interrupted by a shutdown signal (run_id: {run_id}); the run record \
             could not be written to the state store"
        );
    }
    Err(super::run::Interrupted {
        custody: super::run::RecordCustody::Persisted,
    }
    .into())
}

/// Persist the record of a run cancelled before it did any work (#1606).
fn persist_interrupted_record(
    state_path: &Path,
    output: &RunOutput,
    run_id: &str,
    started_at: DateTime<Utc>,
    config_hash: &str,
    pipeline_name: &str,
) -> Result<()> {
    let store = StateStore::open(state_path)
        .with_context(|| format!("failed to open state store at {}", state_path.display()))?;
    super::run::mark_run_started(&store, run_id, started_at, Some(pipeline_name));
    let audit_ctx = super::run_audit::AuditContext::detect(None, None, None);
    let audit = super::run::audit_to_record(&audit_ctx);
    let recorded = super::run::persist_run_record(
        Some(&store),
        output,
        run_id,
        started_at,
        config_hash,
        &audit,
        Some(pipeline_name),
        // Cancelled before any work: no successful build to stamp a deadline on.
        None,
    );
    interrupted_result(recorded, run_id)
}

#[cfg(all(test, feature = "duckdb"))]
mod tests {
    use std::path::Path;

    use rocky_core::state::StateStore;
    use rocky_core::traits::WarehouseAdapter;
    use rocky_duckdb::adapter::DuckDbWarehouseAdapter;

    use super::super::run::{DeferOptions, PartitionRunOptions, SkipRunOptions};

    /// Seed a raw `main.src` table with `n` integer rows in the persistent
    /// DuckDB file. Drops the connection before returning so `rocky run` can
    /// reopen the file.
    async fn seed_src(db: &Path, n: u32) {
        let a = DuckDbWarehouseAdapter::open(db).expect("seed open");
        a.execute_statement("CREATE SCHEMA IF NOT EXISTS main")
            .await
            .unwrap();
        a.execute_statement("DROP TABLE IF EXISTS main.src")
            .await
            .unwrap();
        let values: Vec<String> = (1..=n).map(|i| format!("({i})")).collect();
        a.execute_statement(&format!(
            "CREATE TABLE main.src AS SELECT * FROM (VALUES {}) AS t(id)",
            values.join(", ")
        ))
        .await
        .unwrap();
    }

    /// Insert a sentinel row into `main.<table>` so a later run can detect
    /// whether the target was rewritten: a full_refresh CTAS drops it, a skip
    /// leaves it.
    async fn insert_sentinel(db: &Path, table: &str, sentinel: i64) {
        let a = DuckDbWarehouseAdapter::open(db).expect("sentinel open");
        a.execute_statement(&format!("INSERT INTO main.{table} VALUES ({sentinel})"))
            .await
            .unwrap();
    }

    async fn count_rows_in_schema(db: &Path, schema: &str, table: &str) -> i64 {
        let a = DuckDbWarehouseAdapter::open(db).expect("count open");
        let r = a
            .execute_query(&format!("SELECT COUNT(*) FROM {schema}.{table}"))
            .await
            .unwrap();
        r.rows[0][0]
            .as_i64()
            .or_else(|| r.rows[0][0].as_str().and_then(|s| s.parse().ok()))
            .unwrap()
    }

    /// Count rows in `main.<table>`.
    async fn count_rows(db: &Path, table: &str) -> i64 {
        count_rows_in_schema(db, "main", table).await
    }

    async fn table_exists(db: &Path, schema: &str, table: &str) -> bool {
        let a = DuckDbWarehouseAdapter::open(db).expect("catalog open");
        let r = a
            .execute_query(&format!(
                "SELECT COUNT(*) FROM information_schema.tables \
                 WHERE table_schema = '{schema}' AND table_name = '{table}'"
            ))
            .await
            .unwrap();
        r.rows[0][0].as_i64() == Some(1)
    }

    /// Write a `full_refresh` SQL model (`name.sql` + `name.toml`) into the
    /// project's `main` schema, with an optional `depends_on` sidecar key.
    fn write_model(dir: &Path, name: &str, sql: &str, depends_on: &[&str]) {
        std::fs::write(dir.join(format!("{name}.sql")), format!("{sql}\n")).unwrap();
        let dep_line = if depends_on.is_empty() {
            String::new()
        } else {
            let list = depends_on
                .iter()
                .map(|d| format!("\"{d}\""))
                .collect::<Vec<_>>()
                .join(", ");
            format!("depends_on = [{list}]\n")
        };
        std::fs::write(
            dir.join(format!("{name}.toml")),
            format!(
                "{dep_line}[strategy]\ntype = \"full_refresh\"\n\n\
                 [target]\ncatalog = \"\"\nschema = \"main\"\ntable = \"{name}\"\n"
            ),
        )
        .unwrap();
    }

    /// Drive `super::super::run::run()` end-to-end against the given config +
    /// canonical `state_path`, exercising both the full transformation
    /// dispatch and its model-only entry point.
    async fn run_full_dag(
        config_path: &Path,
        state_path: &Path,
        skip_unchanged: bool,
        shadow_config: Option<&rocky_core::shadow::ShadowConfig>,
        model_name_filter: Option<&str>,
    ) {
        run_full_dag_result(
            config_path,
            state_path,
            skip_unchanged,
            shadow_config,
            model_name_filter,
        )
        .await
        .expect("full-DAG transformation run should succeed");
    }

    async fn run_full_dag_result(
        config_path: &Path,
        state_path: &Path,
        skip_unchanged: bool,
        shadow_config: Option<&rocky_core::shadow::ShadowConfig>,
        model_name_filter: Option<&str>,
    ) -> anyhow::Result<()> {
        let opts = PartitionRunOptions::default();
        let models_dir = config_path.parent().unwrap().join("models");
        let skip_opts = SkipRunOptions {
            skip_unchanged,
            force_rebuild: false,
            no_reuse: false,
            no_prune: false,
            full_refresh: false,
            no_sync_trigger: false,
            no_source_sync: false,
            tests_on_run: None,
            batch_tests: false,
        };
        super::super::run::run(
            config_path,
            std::sync::Arc::new(
                rocky_core::config::load_rocky_config_fingerprinted(config_path).unwrap(),
            ),
            None, // filter
            None, // pipeline_name_arg — single pipeline resolves
            state_path,
            None,  // governance_override
            false, // output_json
            model_name_filter.map(|_| models_dir.as_path()),
            false, // run_all
            None,  // resume_run_id
            false, // resume_latest
            shadow_config,
            &opts,
            model_name_filter,
            None, // cache_ttl_override
            None, // idempotency_key
            None, // env
            &DeferOptions::default(),
            &skip_opts,
            &rocky_core::run_vars::RunVars::new(),
            None,  // no run_id override — mint the usual timestamp id
            None,  // no governance ctx (test)
            false, // assume_fresh_state (test)
            None,  // #1460
            &rocky_core::config::PrincipalRef::unnamed(),
        )
        .await
        .map(|_| ())
    }

    fn assert_shadow_comparison_failed(result: anyhow::Result<()>, expected_count: usize) {
        let error = result.expect_err("divergent shadow comparison must fail the run");
        let failure = error
            .downcast_ref::<super::super::run::ShadowComparisonFailure>()
            .unwrap_or_else(|| panic!("failure must report the shadow comparison: {error:#}"));
        assert_eq!(failure.count, expected_count);
        assert!(!failure.run_id.is_empty());
    }

    /// Write the project `rocky.toml`. `skip_block` controls whether the
    /// `[run]` gate is enabled in config — passed empty for the default-off
    /// test so the CLI overlay is the only thing that could turn it on.
    fn write_config(dir: &Path, db: &Path, skip_block: &str) {
        std::fs::write(
            dir.join("rocky.toml"),
            format!(
                r#"
[adapter]
type = "duckdb"
path = '{db}'
{skip_block}
[pipeline.t]
type = "transformation"
models = "models/**"

[pipeline.t.target.governance]
auto_create_schemas = true
"#,
                db = db.display()
            ),
        )
        .unwrap();
    }

    /// #1292: `--model X --pipeline P` must load X from **P's** models
    /// directory, not the hardcoded `models`.
    ///
    /// The adapter side was already right — the model-only path resolves the
    /// target adapter from `--pipeline`. The directory side was not: it took
    /// `--models` or fell back to a literal `models`. So a project whose
    /// pipelines declare distinct model roots (the shape #1292 describes, and
    /// the shape `dagster_rocky` materializes asset-by-asset) picked the right
    /// warehouse and then looked for the model in the wrong place.
    ///
    /// Non-vacuous: `gold`'s model lives ONLY in `gold_models/`, and there is a
    /// same-named decoy in `models/` selecting a different value. Pre-fix the
    /// run either fails to find the model or builds the decoy's `99`; post-fix
    /// it builds `7` into gold's own warehouse.
    #[tokio::test]
    async fn model_only_run_loads_from_the_named_pipelines_models_dir() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        std::fs::create_dir_all(root.join("models")).unwrap();
        std::fs::create_dir_all(root.join("gold_models")).unwrap();
        let silver_db = root.join("silver.duckdb");
        let gold_db = root.join("gold.duckdb");

        std::fs::write(
            root.join("rocky.toml"),
            format!(
                r#"
[adapter.silver_wh]
type = "duckdb"
path = '{silver}'

[adapter.gold_wh]
type = "duckdb"
path = '{gold}'

[pipeline.silver]
type = "transformation"
models = "models/**"

[pipeline.silver.target]
adapter = "silver_wh"

[pipeline.silver.target.governance]
auto_create_schemas = true

[pipeline.gold]
type = "transformation"
models = "gold_models/**"

[pipeline.gold.target]
adapter = "gold_wh"

[pipeline.gold.target.governance]
auto_create_schemas = true
"#,
                silver = silver_db.display(),
                gold = gold_db.display()
            ),
        )
        .unwrap();

        // A DECOY of the same name in the other pipeline's root, selecting a
        // different value — so "found the model" and "found the RIGHT model"
        // are distinguishable.
        for (d, val) in [("models", 99), ("gold_models", 7)] {
            std::fs::write(
                root.join(d).join("mart.sql"),
                format!("SELECT {val} AS v\n"),
            )
            .unwrap();
            std::fs::write(
                root.join(d).join("mart.toml"),
                "[strategy]\ntype = \"full_refresh\"\n\n\
                 [target]\ncatalog = \"\"\nschema = \"main\"\ntable = \"mart\"\n",
            )
            .unwrap();
        }

        super::super::run::run(
            &root.join("rocky.toml"),
            std::sync::Arc::new(
                rocky_core::config::load_rocky_config_fingerprinted(&root.join("rocky.toml"))
                    .unwrap(),
            ),
            None,
            Some("gold"), // --pipeline gold
            &root.join("state.redb"),
            None,
            false,
            None, // NO --models: the pipeline must supply it
            false,
            None,
            false,
            None,
            &PartitionRunOptions::default(),
            Some("mart"), // --model mart
            None,
            None,
            None,
            &DeferOptions::default(),
            &SkipRunOptions::default(),
            &rocky_core::run_vars::RunVars::new(),
            None,
            None,
            false,
            None, // #1460
            &rocky_core::config::PrincipalRef::unnamed(),
        )
        .await
        .expect("--model with --pipeline must resolve that pipeline's models dir");

        let gold = DuckDbWarehouseAdapter::open(&gold_db).unwrap();
        let rows = gold.execute_query("SELECT v FROM main.mart").await.unwrap();
        assert_eq!(
            rows.rows[0][0]
                .as_i64()
                .or_else(|| rows.rows[0][0].as_str().and_then(|s| s.parse().ok())),
            Some(7),
            "gold's own model (7) must be the one built, not the decoy in models/ (99)"
        );
        // NOTE: no assertion that silver's DuckDB file is absent.
        // `AdapterRegistry::from_config` eagerly constructs every configured
        // adapter, so its file exists regardless of which pipeline runs — a
        // pre-existing behaviour, unrelated to this fix. Querying gold's
        // warehouse directly and finding `7` already proves BOTH halves: the
        // right models directory (7, not the decoy's 99) and the right
        // adapter (the table is in gold's file at all).
    }

    /// Write a `full_refresh` model with an explicit `[target] table`.
    fn write_model_targeting(dir: &Path, name: &str, sql: &str, table: &str) {
        std::fs::write(dir.join(format!("{name}.sql")), format!("{sql}\n")).unwrap();
        std::fs::write(
            dir.join(format!("{name}.toml")),
            format!(
                "[strategy]\ntype = \"full_refresh\"\n\n\
                 [target]\ncatalog = \"\"\nschema = \"main\"\ntable = \"{table}\"\n"
            ),
        )
        .unwrap();
    }

    /// Drive `run()` and hand back the `Result`, so a test can assert refusal.
    async fn try_run(
        config_path: &Path,
        state_path: &Path,
        pipeline: Option<&str>,
        model_name_filter: Option<&str>,
    ) -> anyhow::Result<()> {
        // `--models` is supplied ONLY when no pipeline is named. With a
        // pipeline, the engine derives the directory from that pipeline's own
        // glob (#1292) and passing an explicit override would bypass exactly
        // the behaviour under test. Without one, there is nothing to derive
        // from, so the caller must point at the project's `models` — the
        // bare fallback is process-CWD-relative and would not find it.
        let derived = config_path.parent().unwrap().join("models");
        let models_dir = match (pipeline, model_name_filter) {
            (None, Some(_)) => Some(derived.as_path()),
            _ => None,
        };
        super::super::run::run(
            config_path,
            std::sync::Arc::new(
                rocky_core::config::load_rocky_config_fingerprinted(config_path).unwrap(),
            ),
            None,
            pipeline,
            state_path,
            None,
            false,
            models_dir,
            false,
            None,
            false,
            None,
            &PartitionRunOptions::default(),
            model_name_filter,
            None,
            None,
            None,
            &DeferOptions::default(),
            &SkipRunOptions::default(),
            &rocky_core::run_vars::RunVars::new(),
            None,
            None,
            false,
            None, // #1460
            &rocky_core::config::PrincipalRef::unnamed(),
        )
        .await
        .map(|_| ())
    }

    /// A model that scans ~5M rows and fails on the last one.
    const SLOW_FAILING_SQL: &str = "SELECT CAST(s AS INTEGER) AS v FROM \
        (SELECT CASE WHEN range = 4999999 THEN 'x' ELSE '1' END AS s FROM range(5000000))";

    /// Run a project whose one model fails, through the real `run()` entry
    /// point, and return the stored run record's entry for that model.
    async fn stored_failed_model(
        pipeline: Option<&str>,
        model_filter: Option<&str>,
        select: bool,
    ) -> rocky_core::state::ModelExecution {
        let tmp = tempfile::TempDir::new().unwrap();
        let dir = tmp.path();
        let models_dir = dir.join("models");
        std::fs::create_dir(&models_dir).unwrap();
        let db = dir.join("t.duckdb");
        let state_path = dir.join(".rocky-state.redb");
        write_model(&models_dir, "bad", SLOW_FAILING_SQL, &[]);
        write_config(dir, &db, "");

        let config_path = dir.join("rocky.toml");
        let _ = if select {
            // `--select` (a multi-model selection) takes the model-only arm
            // with no single target model, so the error entry is keyed
            // `<selection>`: only the attribution can name the model.
            let defer = DeferOptions {
                selected_models: Some(std::collections::BTreeSet::from(["bad".to_string()])),
                ..DeferOptions::default()
            };
            super::super::run::run(
                &config_path,
                std::sync::Arc::new(
                    rocky_core::config::load_rocky_config_fingerprinted(&config_path).unwrap(),
                ),
                None,
                None,
                &state_path,
                None,
                false,
                Some(models_dir.as_path()),
                false,
                None,
                false,
                None,
                &PartitionRunOptions::default(),
                None,
                None,
                None,
                None,
                &defer,
                &SkipRunOptions::default(),
                &rocky_core::run_vars::RunVars::new(),
                None,
                None,
                false,
                None,
                &rocky_core::config::PrincipalRef::unnamed(),
            )
            .await
            .map(|_| ())
        } else {
            try_run(&config_path, &state_path, pipeline, model_filter).await
        };

        let store = StateStore::open_read_only(&state_path).expect("state store");
        let runs = store.list_runs(1).expect("list runs");
        let record = runs.first().expect("the failed run is stored");
        assert_eq!(
            record.models_executed.len(),
            1,
            "{:?}",
            record.models_executed
        );
        record.models_executed[0].clone()
    }

    /// #2470: a transformation pipeline that stops at its first failure
    /// (`<runtime>` entry) stores the record under the failed model's own
    /// name, not the placeholder, so its measurement lands on that model.
    #[tokio::test]
    async fn transformation_pipeline_failure_is_recorded_under_the_models_name() {
        let m = stored_failed_model(Some("t"), None, false).await;
        assert_eq!(m.status, "failed");
        assert_eq!(m.model_name, "bad");
    }

    /// #2470: the same through the model-only entry point with a selection
    /// (`--select`), whose error entry is keyed `<selection>`.
    #[tokio::test]
    async fn selection_failure_is_recorded_under_the_models_name() {
        let m = stored_failed_model(None, None, true).await;
        assert_eq!(m.status, "failed");
        assert_eq!(m.model_name, "bad");
    }

    /// #1292, red-team finding: a named pipeline whose configured models root
    /// is ABSENT must fail naming that root — never fall back to a
    /// `models` directory that happens to exist.
    ///
    /// `resolve_models_dir` collapses `Absent(path)` to `None`, which dropped
    /// straight through the `unwrap_or_else` to the CWD-relative `models`. So
    /// the exact mis-routing this change fixes survived whenever the
    /// pipeline's own root was missing: a same-named decoy elsewhere would be
    /// compiled and executed against the named pipeline's adapter. Using
    /// `locate_models_dir` and passing `Absent`'s path through to the
    /// existence check is what closes it.
    ///
    /// Non-vacuous: the error must name `gold_models`. With the previous
    /// `resolve_models_dir` call it named `models` instead — a different
    /// directory, and one whose decoy would have been built had it existed
    /// relative to the process CWD.
    #[tokio::test]
    async fn an_absent_pipeline_models_root_fails_by_name_not_by_fallback() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        std::fs::create_dir_all(root.join("models")).unwrap();
        // NOTE: `gold_models/` is deliberately NOT created.
        let silver_db = root.join("silver.duckdb");
        let gold_db = root.join("gold.duckdb");

        std::fs::write(
            root.join("rocky.toml"),
            format!(
                r#"
[adapter.silver_wh]
type = "duckdb"
path = '{silver}'

[adapter.gold_wh]
type = "duckdb"
path = '{gold}'

[pipeline.silver]
type = "transformation"
models = "models/**"

[pipeline.silver.target]
adapter = "silver_wh"

[pipeline.silver.target.governance]
auto_create_schemas = true

[pipeline.gold]
type = "transformation"
models = "gold_models/**"

[pipeline.gold.target]
adapter = "gold_wh"

[pipeline.gold.target.governance]
auto_create_schemas = true
"#,
                silver = silver_db.display(),
                gold = gold_db.display()
            ),
        )
        .unwrap();

        // The decoy that a `models` fallback would find.
        write_model_targeting(&root.join("models"), "mart", "SELECT 99 AS v", "mart");

        let err = try_run(
            &root.join("rocky.toml"),
            &root.join("state.redb"),
            Some("gold"),
            Some("mart"),
        )
        .await
        .expect_err("an absent pipeline models root must be refused");
        let msg = format!("{err:#}");
        assert!(
            msg.contains("gold_models"),
            "the error must name the PIPELINE's configured root, not a fallback: {msg}"
        );
    }

    /// #1291, red-team finding S2: a target collision must not poison a
    /// model-scoped run of an UNRELATED model.
    ///
    /// Reported compile failures are scoped to the models the invocation would
    /// actually run; the exclusion set still covers everything. Without that
    /// split, every `rocky run --dag` node — each of which is its own
    /// `--model X` sub-run compiling the whole pipeline root — inherited the
    /// colliding pair's E036 errors, returned failure despite materializing
    /// correctly, and `DagExecutor` then skipped its healthy descendants.
    ///
    /// Non-vacuous: pre-fix this returns `Err("2 model(s) failed")` even
    /// though `healthy` builds fine.
    #[tokio::test]
    async fn a_collision_does_not_fail_a_model_scoped_run_of_another_model() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let models = root.join("models");
        std::fs::create_dir_all(&models).unwrap();
        let db = root.join("wh.duckdb");
        write_config(root, &db, "");
        write_model_targeting(&models, "a", "SELECT 1 AS id", "shared");
        write_model_targeting(&models, "b", "SELECT 2 AS id", "shared");
        write_model_targeting(&models, "healthy", "SELECT 3 AS id", "healthy");

        try_run(
            &root.join("rocky.toml"),
            &root.join("state.redb"),
            None,
            Some("healthy"),
        )
        .await
        .expect("an unrelated model's collision must not fail this run");

        assert_eq!(count_rows(&db, "healthy").await, 1);

        // The colliding pair is still excluded from execution, not merely
        // unreported — the whole point of keeping the two sets separate.
        let adapter = DuckDbWarehouseAdapter::open(&db).unwrap();
        let existing = adapter
            .execute_query(
                "SELECT COUNT(*) FROM information_schema.tables \
                 WHERE table_schema = 'main' AND table_name = 'shared'",
            )
            .await
            .unwrap();
        assert_eq!(
            existing.rows[0][0]
                .as_i64()
                .or_else(|| existing.rows[0][0].as_str().and_then(|s| s.parse().ok())),
            Some(0),
            "the colliding target must still never be written"
        );
    }

    /// The `[run]` block that enables the skip gate + rowcount fallback (a
    /// full_refresh leaf over a raw source has no tracked timestamp column, so
    /// rowcount is the available B3 signal).
    const SKIP_ENABLED: &str = "\n[run]\nskip_unchanged = true\nskip_rowcount_fallback = true\n";

    /// #1291: two models resolving to one physical table never both execute.
    ///
    /// `rocky-compiler` rejects duplicate model *names* but not duplicate
    /// *targets*, so `a` and `b` here are independent DAG nodes with no edge
    /// between them — same execution layer, and under `--parallel > 1` or the
    /// uncapped `--dag` fan-out they write one table concurrently. Even
    /// serially the survivor is whichever sorts last.
    ///
    /// The E036 error diagnostic excludes both from execution and fails the
    /// run. Non-vacuous in two directions: the run must report failure, AND
    /// `main.shared` must not exist afterwards — so an enforcement that fired
    /// only after the first model materialized would still fail this.
    #[tokio::test]
    async fn two_models_targeting_one_table_never_both_execute() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let models = root.join("models");
        std::fs::create_dir_all(&models).unwrap();
        let db = root.join("wh.duckdb");
        write_config(root, &db, "");
        write_model_targeting(&models, "a", "SELECT 1 AS id", "shared");
        write_model_targeting(&models, "b", "SELECT 2 AS id", "shared");

        let err = try_run(
            &root.join("rocky.toml"),
            &root.join("state.redb"),
            None,
            None,
        )
        .await
        .expect_err("two models writing one table must not both build");
        assert!(
            format!("{err:#}").contains("2 model(s) failed"),
            "both colliding models are excluded, not just one: {err:#}"
        );

        let adapter = DuckDbWarehouseAdapter::open(&db).unwrap();
        let existing = adapter
            .execute_query(
                "SELECT COUNT(*) FROM information_schema.tables \
                 WHERE table_schema = 'main' AND table_name = 'shared'",
            )
            .await
            .unwrap();
        assert_eq!(
            existing.rows[0][0]
                .as_i64()
                .or_else(|| existing.rows[0][0].as_str().and_then(|s| s.parse().ok())),
            Some(0),
            "enforcement must land before any DDL — the shared table may not exist"
        );
    }

    /// The blast radius is contained: a collision fails ONLY the colliding
    /// models, and every other model in the project still builds.
    ///
    /// This is the property that made an error diagnostic the right shape over
    /// either a hard `ProjectError` at construction (which makes the whole
    /// project unloadable, and is silently swallowed by `ci-diff` and the LSP)
    /// or a whole-run refusal (which strands the healthy models too).
    #[tokio::test]
    async fn a_target_collision_does_not_stop_the_healthy_models() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let models = root.join("models");
        std::fs::create_dir_all(&models).unwrap();
        let db = root.join("wh.duckdb");
        write_config(root, &db, "");
        write_model_targeting(&models, "a", "SELECT 1 AS id", "shared");
        write_model_targeting(&models, "b", "SELECT 2 AS id", "shared");
        write_model_targeting(&models, "healthy", "SELECT 3 AS id", "healthy");

        try_run(
            &root.join("rocky.toml"),
            &root.join("state.redb"),
            None,
            None,
        )
        .await
        .expect_err("the run still reports failure for the colliding pair");

        assert_eq!(
            count_rows(&db, "healthy").await,
            1,
            "a model with its own target must still materialize"
        );
    }

    /// Regression test for the full-DAG `--skip-unchanged` bug.
    ///
    /// Before the fix, `run() → run_transformation` opened a non-canonical
    /// `.rocky_state` file and never persisted a `RunRecord`, so the skip
    /// gate had no prior-successful baseline and the full-DAG path NEVER
    /// skipped — and the run never showed in `rocky history`.
    ///
    /// This drives `run()` end-to-end (NO `--model`) over a 2-model
    /// transformation DAG and asserts the second byte-identical run SKIPS
    /// (sentinel rows survive), a later logic change rebuilds only the changed
    /// model, and the run is persisted to the CANONICAL `state_path`.
    #[tokio::test]
    async fn full_dag_skip_unchanged_skips_and_persists_history() {
        let tmp = tempfile::TempDir::new().unwrap();
        let dir = tmp.path();
        let models_dir = dir.join("models");
        std::fs::create_dir(&models_dir).unwrap();
        let db = dir.join("t.duckdb");
        // Canonical state path — the SAME location `main.rs` resolves and the
        // replication path opens. The bug persisted to `.rocky_state` instead.
        let state_path = dir.join(".rocky-state.redb");

        seed_src(&db, 3).await;
        write_model(&models_dir, "stg", "SELECT id FROM main.src", &[]);
        write_model(&models_dir, "mart", "SELECT id FROM main.stg", &["stg"]);
        write_config(dir, &db, SKIP_ENABLED);
        let config_path = dir.join("rocky.toml");

        // ---- Run 1: fresh state ⇒ both models build. -------------------
        run_full_dag(&config_path, &state_path, true, None, None).await;
        assert_eq!(count_rows(&db, "stg").await, 3, "run 1 builds stg");
        assert_eq!(count_rows(&db, "mart").await, 3, "run 1 builds mart");

        // The fix's history half: the canonical state store now carries this
        // run. Before the fix, `run_transformation` never persisted, so the
        // canonical store had nothing and `rocky history` was empty.
        //
        // redb permits a single writer per file, so this read handle MUST be
        // dropped before the next `run()` opens the same path — hence the
        // explicit scope.
        {
            let store = StateStore::open(&state_path).expect("open canonical state");
            let runs = store.list_runs(10).expect("list runs");
            assert!(
                !runs.is_empty(),
                "a full-DAG transformation run must appear in history at the \
                 canonical state path"
            );
            assert!(
                store
                    .get_model_history("stg", 1)
                    .expect("model history")
                    .into_iter()
                    .any(|m| m.status == "success"),
                "the prior successful ModelExecution baseline must be persisted"
            );
        }

        // Sentinels: a skip leaves these rows (4 each); a rebuild's CTAS drops
        // them (back to 3).
        insert_sentinel(&db, "stg", 999).await;
        insert_sentinel(&db, "mart", 999).await;
        assert_eq!(count_rows(&db, "stg").await, 4);
        assert_eq!(count_rows(&db, "mart").await, 4);

        // ---- Run 2: byte-identical ⇒ both SKIP (sentinels survive). ----
        run_full_dag(&config_path, &state_path, true, None, None).await;
        assert_eq!(
            count_rows(&db, "stg").await,
            4,
            "run 2 must SKIP stg — sentinel survives (this is the bug's \
             regression assertion)"
        );
        assert_eq!(
            count_rows(&db, "mart").await,
            4,
            "run 2 must SKIP mart — sentinel survives"
        );

        // ---- Run 3: change mart's logic ⇒ mart rebuilds, stg still skips.
        write_model(
            &models_dir,
            "mart",
            "SELECT id FROM main.stg WHERE id > 1",
            &["stg"],
        );
        run_full_dag(&config_path, &state_path, true, None, None).await;
        assert_eq!(
            count_rows(&db, "stg").await,
            4,
            "run 3 must still SKIP stg — its logic + upstream are unchanged"
        );
        // mart rebuilt: the CTAS dropped the sentinel and re-derived from stg
        // (4 rows in stg: ids 1,2,3,999 — WHERE id > 1 keeps 2,3,999 ⇒ 3 rows).
        assert_eq!(
            count_rows(&db, "mart").await,
            3,
            "run 3 must REBUILD mart — changed logic drops the sentinel"
        );
    }

    /// #3290: run history records the table name, so a model whose
    /// `[target] table` differs from its name must be looked up by model name,
    /// both as the gated model and as an upstream. Before the fix, `stg` never
    /// skipped.
    #[tokio::test]
    async fn skip_unchanged_finds_history_of_a_model_with_another_table_name() {
        let tmp = tempfile::TempDir::new().unwrap();
        let dir = tmp.path();
        let models_dir = dir.join("models");
        std::fs::create_dir(&models_dir).unwrap();
        let db = dir.join("t.duckdb");
        let state_path = dir.join(".rocky-state.redb");

        seed_src(&db, 3).await;
        write_model_targeting(&models_dir, "stg", "SELECT id FROM main.src", "stg_v2");
        write_model(&models_dir, "mart", "SELECT id FROM main.stg_v2", &["stg"]);
        write_config(dir, &db, SKIP_ENABLED);
        let config_path = dir.join("rocky.toml");

        run_full_dag(&config_path, &state_path, true, None, None).await;
        insert_sentinel(&db, "stg_v2", 999).await;
        insert_sentinel(&db, "mart", 999).await;

        run_full_dag(&config_path, &state_path, true, None, None).await;
        assert_eq!(count_rows(&db, "stg_v2").await, 4, "stg must be skipped");
        assert_eq!(count_rows(&db, "mart").await, 4, "mart must be skipped");

        // Rebuild only the upstream, then run everything: `stg` is skipped on
        // its new baseline, and `mart` must see that it was rebuilt.
        seed_src(&db, 5).await;
        run_full_dag(&config_path, &state_path, true, None, Some("stg")).await;
        assert_eq!(count_rows(&db, "stg_v2").await, 5, "--model rebuilds stg");
        assert_eq!(count_rows(&db, "mart").await, 4, "--model leaves mart");
        insert_sentinel(&db, "stg_v2", 999).await;

        run_full_dag(&config_path, &state_path, true, None, None).await;
        assert_eq!(count_rows(&db, "stg_v2").await, 6, "stg must be skipped");
        assert_eq!(count_rows(&db, "mart").await, 6, "mart must be rebuilt");
    }

    /// Drive `run()` end-to-end over the full-DAG transformation path WITH an
    /// `--idempotency-key`, then assert the persisted `RunRecord` carries that
    /// key in its audit.
    ///
    /// Before the fix, `run_transformation` built its audit with
    /// `AuditContext::detect(None, None, None)`, so the persisted `RunRecord`'s
    /// `idempotency_key` was `None` even though the run finalized the
    /// idempotency entry under `K` — `rocky history --audit` showed
    /// `idempotency_key=-` instead of `K`. The model-only / replication paths
    /// pass the claimed key through; this is the transformation path matching
    /// them.
    #[tokio::test]
    async fn full_dag_persists_idempotency_key_in_audit() {
        let tmp = tempfile::TempDir::new().unwrap();
        let dir = tmp.path();
        let models_dir = dir.join("models");
        std::fs::create_dir(&models_dir).unwrap();
        let db = dir.join("t.duckdb");
        // Canonical state path — the SAME location `main.rs` resolves and the
        // replication path opens.
        let state_path = dir.join(".rocky-state.redb");

        seed_src(&db, 3).await;
        write_model(&models_dir, "stg", "SELECT id FROM main.src", &[]);
        write_config(dir, &db, "");
        let config_path = dir.join("rocky.toml");

        let key = "ci-deadbeef-1234";
        let opts = PartitionRunOptions::default();
        super::super::run::run(
            &config_path,
            std::sync::Arc::new(
                rocky_core::config::load_rocky_config_fingerprinted(&config_path).unwrap(),
            ),
            None, // filter
            None, // pipeline_name_arg — single pipeline resolves
            &state_path,
            None,  // governance_override
            false, // output_json
            None,  // models_dir override — take from config
            false, // run_all
            None,  // resume_run_id
            false, // resume_latest
            None,  // shadow_config
            &opts,
            None,      // model_name_filter
            None,      // cache_ttl_override
            Some(key), // idempotency_key — the value under test
            None,      // env
            &DeferOptions::default(),
            &SkipRunOptions::default(),
            &rocky_core::run_vars::RunVars::new(),
            None,  // no run_id override — mint the usual timestamp id
            None,  // no governance ctx (test)
            false, // assume_fresh_state (test)
            None,  // #1460
            &rocky_core::config::PrincipalRef::unnamed(),
        )
        .await
        .expect("full-DAG transformation run with idempotency key should succeed");

        // The persisted audit must carry the claimed key, matching the
        // idempotency entry the dispatch site finalized under the same value.
        let store = StateStore::open(&state_path).expect("open canonical state");
        let runs = store.list_runs(10).expect("list runs");
        let record = runs
            .iter()
            .find(|r| r.idempotency_key.as_deref() == Some(key))
            .unwrap_or_else(|| {
                panic!(
                    "persisted RunRecord must carry idempotency_key={key:?}; got {:?}",
                    runs.iter().map(|r| &r.idempotency_key).collect::<Vec<_>>()
                )
            });
        assert_eq!(
            record.idempotency_key.as_deref(),
            Some(key),
            "the full-DAG transformation run's persisted audit must record the \
             claimed idempotency key (not None)"
        );
    }

    /// Default-off must stay byte-identical: with `--skip-unchanged` NOT set,
    /// every model rebuilds every run (sentinels are dropped), even when logic
    /// + inputs are unchanged.
    #[tokio::test]
    async fn full_dag_default_off_always_rebuilds() {
        let tmp = tempfile::TempDir::new().unwrap();
        let dir = tmp.path();
        let models_dir = dir.join("models");
        std::fs::create_dir(&models_dir).unwrap();
        let db = dir.join("t.duckdb");
        let state_path = dir.join(".rocky-state.redb");

        seed_src(&db, 3).await;
        write_model(&models_dir, "stg", "SELECT id FROM main.src", &[]);
        // Empty `[run]` block ⇒ the CLI overlay is the only thing that could
        // enable the gate; with `skip_unchanged = false` it stays fully inert.
        write_config(dir, &db, "");
        let config_path = dir.join("rocky.toml");

        run_full_dag(&config_path, &state_path, false, None, None).await;
        insert_sentinel(&db, "stg", 999).await;
        assert_eq!(count_rows(&db, "stg").await, 4);

        // Gate off ⇒ run 2 rebuilds unconditionally ⇒ sentinel dropped.
        run_full_dag(&config_path, &state_path, false, None, None).await;
        assert_eq!(
            count_rows(&db, "stg").await,
            3,
            "default-off must rebuild every run — sentinel dropped"
        );
    }

    /// Routing an undeclared physical upstream read to the producer's shadow
    /// target creates a real dependency, so execution must order the producer
    /// first even though the sidecar declares no `depends_on`. Without the
    /// derived edge the two models share an execution layer and the consumer
    /// reads a shadow table its producer has not written yet.
    #[tokio::test]
    async fn transformation_shadow_orders_undeclared_physical_upstream() {
        let tmp = tempfile::TempDir::new().unwrap();
        let dir = tmp.path();
        let models_dir = dir.join("models");
        std::fs::create_dir(&models_dir).unwrap();
        let db = dir.join("t.duckdb");
        let state_path = dir.join(".rocky-state.redb");

        write_model(
            &models_dir,
            "orders",
            "SELECT * FROM (VALUES (1)) AS t(id)",
            &[],
        );
        // Seed production with the dependency declared. A project whose
        // physical read is undeclared cannot build on a FRESH warehouse at all
        // — the producer and consumer share a layer and the consumer runs
        // first — which is the separate, pre-existing ordering gap. Declaring
        // it here establishes the steady state this test is about: production
        // tables already exist, so the shadow run is the only thing under test.
        write_model(
            &models_dir,
            "mart",
            "SELECT id FROM main.orders",
            &["orders"],
        );
        write_config(dir, &db, "");
        let config_path = dir.join("rocky.toml");

        run_full_dag(&config_path, &state_path, false, None, None).await;
        assert_eq!(count_rows(&db, "orders").await, 1);
        assert_eq!(count_rows(&db, "mart").await, 1);

        // Now drop the declaration: the read is physical and undeclared.
        write_model(&models_dir, "mart", "SELECT id FROM main.orders", &[]);
        write_model(
            &models_dir,
            "orders",
            "SELECT * FROM (VALUES (1), (2)) AS t(id)",
            &[],
        );
        let shadow = rocky_core::shadow::ShadowConfig::default();
        assert_shadow_comparison_failed(
            run_full_dag_result(&config_path, &state_path, false, Some(&shadow), None).await,
            2,
        );

        assert_eq!(
            count_rows(&db, "orders").await,
            1,
            "shadow must not overwrite production"
        );
        assert!(!table_exists(&db, "main", "orders_rocky_shadow").await);
        assert!(!table_exists(&db, "main", "mart_rocky_shadow").await);
    }

    /// A transformation shadow run must materialize the rewritten physical
    /// target and leave the production table untouched. Exercise both CLI
    /// routing modes: the default suffix and branch-style schema override.
    #[tokio::test]
    async fn transformation_shadow_routes_targets_without_overwriting_production() {
        let tmp = tempfile::TempDir::new().unwrap();
        let dir = tmp.path();
        let models_dir = dir.join("models");
        std::fs::create_dir(&models_dir).unwrap();
        let db = dir.join("t.duckdb");
        let state_path = dir.join(".rocky-state.redb");

        write_model(
            &models_dir,
            "orders",
            "SELECT * FROM (VALUES (1)) AS t(id)",
            &[],
        );
        write_model(
            &models_dir,
            "mart",
            "SELECT id FROM main.orders",
            &["orders"],
        );
        write_config(dir, &db, "");
        let config_path = dir.join("rocky.toml");

        run_full_dag(&config_path, &state_path, false, None, None).await;
        assert_eq!(count_rows(&db, "orders").await, 1);
        assert_eq!(count_rows(&db, "mart").await, 1);

        write_model(
            &models_dir,
            "orders",
            "SELECT * FROM (VALUES (1), (2)) AS t(id)",
            &[],
        );
        let suffix_shadow = rocky_core::shadow::ShadowConfig::default();
        assert_shadow_comparison_failed(
            run_full_dag_result(
                &config_path,
                &state_path,
                false,
                Some(&suffix_shadow),
                Some("orders"),
            )
            .await,
            1,
        );
        assert_eq!(
            count_rows(&db, "orders").await,
            1,
            "suffix shadow must not overwrite the production target"
        );
        assert!(!table_exists(&db, "main", "orders_rocky_shadow").await);

        // A failed verdict still drops the owned target. Reuse needs no
        // manual cleanup.
        assert_shadow_comparison_failed(
            run_full_dag_result(&config_path, &state_path, false, Some(&suffix_shadow), None).await,
            2,
        );
        assert!(!table_exists(&db, "main", "orders_rocky_shadow").await);
        assert!(!table_exists(&db, "main", "mart_rocky_shadow").await);

        write_model(
            &models_dir,
            "orders",
            "SELECT * FROM (VALUES (1), (2), (3)) AS t(id)",
            &[],
        );
        let branch_shadow = rocky_core::shadow::ShadowConfig {
            schema_override: Some("branch_fix_1269".to_string()),
            cleanup_after: false,
            ..Default::default()
        };
        assert_shadow_comparison_failed(
            run_full_dag_result(&config_path, &state_path, false, Some(&branch_shadow), None).await,
            2,
        );
        assert_eq!(
            count_rows(&db, "orders").await,
            1,
            "branch shadow must not overwrite the production target"
        );
        assert_eq!(
            count_rows_in_schema(&db, "branch_fix_1269", "orders").await,
            3,
            "branch shadow must materialize in its isolated schema"
        );
        assert_eq!(
            count_rows_in_schema(&db, "branch_fix_1269", "mart").await,
            3,
            "downstream branch model must read the branch upstream"
        );
        assert_eq!(count_rows(&db, "orders").await, 1);
        assert_eq!(count_rows(&db, "mart").await, 1);
    }

    /// Reached-ness guard for per-model `[governance.tags]` application.
    ///
    /// Drives `run() → run_transformation` over a transformation pipeline whose
    /// model is a **view** carrying a `[governance.tags]` block. The post-
    /// materialize governance step must execute without panicking and the run
    /// must succeed end-to-end. DuckDB's `GovernanceAdapter` is a no-op, so
    /// this proves only that the apply block is *reached* on the real run path
    /// (the recurring trap is a generator wired nowhere) — the actual
    /// `ALTER VIEW ... SET TAGS` DDL is proven by the live Databricks test.
    #[tokio::test]
    async fn full_dag_view_governance_tags_run_reaches_apply_path() {
        let tmp = tempfile::TempDir::new().unwrap();
        let dir = tmp.path();
        let models_dir = dir.join("models");
        std::fs::create_dir(&models_dir).unwrap();
        let db = dir.join("t.duckdb");
        let state_path = dir.join(".rocky-state.redb");

        seed_src(&db, 3).await;
        // A view-strategy model with a `[governance.tags]` block — the exact
        // shape that routes to `TagTarget::View` in the apply step.
        std::fs::write(models_dir.join("v_orders.sql"), "SELECT id FROM main.src\n").unwrap();
        std::fs::write(
            models_dir.join("v_orders.toml"),
            "[strategy]\ntype = \"view\"\n\n\
             [target]\ncatalog = \"\"\nschema = \"main\"\ntable = \"v_orders\"\n\n\
             [governance.tags]\ndomain = \"finance\"\ntier = \"gold\"\n",
        )
        .unwrap();
        write_config(dir, &db, "");
        let config_path = dir.join("rocky.toml");

        // The run must succeed: the governance.tags apply block runs (no-op on
        // DuckDB) without aborting the transformation.
        run_full_dag(&config_path, &state_path, false, None, None).await;

        // The view materialized and is queryable.
        let a = DuckDbWarehouseAdapter::open(&db).expect("open db");
        let r = a
            .execute_query("SELECT COUNT(*) FROM main.v_orders")
            .await
            .expect("view must be queryable after run");
        let n = r.rows[0][0]
            .as_i64()
            .or_else(|| r.rows[0][0].as_str().and_then(|s| s.parse().ok()))
            .unwrap();
        assert_eq!(n, 3, "view over the 3-row source must return 3 rows");
    }

    /// Reached-ness guard for the `rocky run --model <X>` path's per-model
    /// `[governance.tags]` application — the call site B4 fixed.
    ///
    /// Drives `run()` with `model_name_filter = Some("v_orders")` over a view
    /// model carrying a `[governance.tags]` block. The model-only path must
    /// reach the new `apply_model_governance_tags` step (no-op on DuckDB's Noop
    /// adapter) without aborting, and the model must materialize. Before B4
    /// this path never called the tag loop at all.
    #[tokio::test]
    async fn model_only_governance_tags_run_reaches_apply_path() {
        let tmp = tempfile::TempDir::new().unwrap();
        let dir = tmp.path();
        let models_dir = dir.join("models");
        std::fs::create_dir(&models_dir).unwrap();
        let db = dir.join("t.duckdb");
        let state_path = dir.join(".rocky-state.redb");

        seed_src(&db, 3).await;
        std::fs::write(models_dir.join("v_orders.sql"), "SELECT id FROM main.src\n").unwrap();
        std::fs::write(
            models_dir.join("v_orders.toml"),
            "[strategy]\ntype = \"view\"\n\n\
             [target]\ncatalog = \"\"\nschema = \"main\"\ntable = \"v_orders\"\n\n\
             [governance.tags]\ndomain = \"finance\"\ntier = \"gold\"\n",
        )
        .unwrap();
        write_config(dir, &db, "");
        let config_path = dir.join("rocky.toml");

        let opts = PartitionRunOptions::default();
        super::super::run::run(
            &config_path,
            std::sync::Arc::new(
                rocky_core::config::load_rocky_config_fingerprinted(&config_path).unwrap(),
            ),
            None,
            None,
            &state_path,
            None,
            false,             // output_json
            Some(&models_dir), // models_dir override — model-only path needs it
            false,             // run_all
            None,
            false,
            None,
            &opts,
            Some("v_orders"), // model_name_filter — the path under test
            None,
            None,
            None,
            &DeferOptions::default(),
            &SkipRunOptions::default(),
            &rocky_core::run_vars::RunVars::new(),
            None,  // no run_id override — mint the usual timestamp id
            None,  // no governance ctx (test)
            false, // assume_fresh_state (test)
            None,  // #1460
            &rocky_core::config::PrincipalRef::unnamed(),
        )
        .await
        .expect("model-only run must reach the governance.tags apply path and succeed");

        // The view materialized — proving the model-only path ran end-to-end
        // through the new apply step.
        let a = DuckDbWarehouseAdapter::open(&db).expect("open db");
        let r = a
            .execute_query("SELECT COUNT(*) FROM main.v_orders")
            .await
            .expect("view must be queryable after model-only run");
        let n = r.rows[0][0]
            .as_i64()
            .or_else(|| r.rows[0][0].as_str().and_then(|s| s.parse().ok()))
            .unwrap();
        assert_eq!(n, 3, "view over the 3-row source must return 3 rows");
    }

    /// A transformation model with valid SQL that fails at *execution* (it
    /// reads a table the warehouse can't resolve) is a first-class run
    /// failure, not a short-circuit that strands the orchestrator with empty
    /// stdout.
    ///
    /// The run must (a) exit non-zero — `run()` returns `Err` — and (b) reach
    /// the post-execute path: `persist_run_record` runs *before* the JSON emit
    /// on the fall-through, so a persisted `RunRecord` with status `Failure`
    /// proves the JSON `RunOutput` was emitted on the runtime-failure path.
    /// Before the fix the `?` on `execute_models` short-circuited before both,
    /// so no record was persisted and nothing was written to stdout.
    #[tokio::test]
    async fn runtime_failure_persists_failure_record_and_exits_nonzero() {
        let tmp = tempfile::TempDir::new().unwrap();
        let dir = tmp.path();
        let models_dir = dir.join("models");
        std::fs::create_dir(&models_dir).unwrap();
        let db = dir.join("t.duckdb");
        let state_path = dir.join(".rocky-state.redb");

        // Valid SQL, but `main.does_not_exist_xyz` is absent — DuckDB rejects
        // it at execute time, a runtime failure (not a compile error).
        std::fs::write(
            models_dir.join("bad.sql"),
            "SELECT * FROM main.does_not_exist_xyz\n",
        )
        .unwrap();
        std::fs::write(
            models_dir.join("bad.toml"),
            "[strategy]\ntype = \"full_refresh\"\n\n[target]\ncatalog = \"\"\nschema = \"main\"\ntable = \"bad\"\n",
        )
        .unwrap();
        write_config(dir, &db, "");
        let config_path = dir.join("rocky.toml");

        let opts = PartitionRunOptions::default();
        let result = super::super::run::run(
            &config_path,
            std::sync::Arc::new(
                rocky_core::config::load_rocky_config_fingerprinted(&config_path).unwrap(),
            ),
            None,
            None,
            &state_path,
            None,
            true, // output_json — the path an orchestrator drives
            None,
            false,
            None,
            false,
            None,
            &opts,
            None,
            None,
            None,
            None,
            &DeferOptions::default(),
            &SkipRunOptions::default(),
            &rocky_core::run_vars::RunVars::new(),
            None,  // no run_id override — mint the usual timestamp id
            None,  // no governance ctx (test)
            false, // assume_fresh_state (test)
            None,  // #1460
            &rocky_core::config::PrincipalRef::unnamed(),
        )
        .await;

        // (a) Non-zero exit: the run surfaces as Err.
        assert!(
            result.is_err(),
            "a runtime model failure must exit non-zero, not report success"
        );

        // (b) The post-execute path was reached (JSON emit + persist), so a
        // RunRecord exists and its derived status is Failure.
        let store = StateStore::open(&state_path).expect("open canonical state");
        let runs = store.list_runs(10).expect("list runs");
        assert_eq!(
            runs.len(),
            1,
            "the runtime-failing run must still persist a RunRecord \
             (proving it reached the post-execute JSON-emit path)"
        );
        assert!(
            matches!(runs[0].status, rocky_core::state::RunStatus::Failure),
            "the persisted run status must be Failure, got {:?}",
            runs[0].status
        );
    }

    #[tokio::test]
    async fn custom_check_with_unparseable_count_fails_closed() {
        // A custom check whose query succeeds but returns a non-numeric cell
        // must FAIL, not silently pass. Previously the count defaulted to 0
        // and `0 <= threshold(0)` reported the never-evaluated check green.
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("checks.duckdb");
        {
            let a = DuckDbWarehouseAdapter::open(&db).expect("open");
            a.execute_statement("CREATE SCHEMA IF NOT EXISTS main")
                .await
                .unwrap();
            a.execute_statement("CREATE TABLE main.t AS SELECT 1 AS id")
                .await
                .unwrap();
        }
        let warehouse = DuckDbWarehouseAdapter::open(&db).expect("reopen");

        let unparseable = rocky_core::config::CustomCheckConfig {
            name: "bad_count".to_string(),
            // Succeeds, but the single cell is a string cell_as_u64 can't parse.
            sql: "SELECT 'not-a-number'".to_string(),
            threshold: 0,
            severity: rocky_core::tests::TestSeverity::Error,
        };
        let good = rocky_core::config::CustomCheckConfig {
            name: "zero_violations".to_string(),
            sql: "SELECT 0".to_string(),
            threshold: 0,
            severity: rocky_core::tests::TestSeverity::Error,
        };

        let results = super::run_custom_checks(&warehouse, "main.t", &[unparseable, good]).await;

        assert_eq!(results.len(), 2);
        assert!(
            !results[0].passed,
            "an unparseable count must fail the check, not pass on a defaulted 0"
        );
        assert_eq!(
            results[0].not_evaluated.as_deref(),
            Some("the custom check query returned no readable count"),
            "{:?}",
            results[0]
        );
        assert!(results[1].passed, "a genuine 0 <= threshold still passes");
        assert!(results[1].not_evaluated.is_none());
    }

    /// FAILS ON `main` before #1741, the same shape a fourth time, in the
    /// QUALITY pipeline's `row_count`. Its failure arm was hand-built with
    /// `not_evaluated: None` and the configured severity, so a
    /// `severity = "warning"` quality pipeline whose `SELECT COUNT(*)` failed
    /// produced a warning-severity failure that never reached the error
    /// bucket, and the run exited 0. Consumers read `not_evaluated: None` as
    /// "this check ran", and the details said `CheckDetails::Custom` with a
    /// fabricated `result_value: 0, threshold: 1` for a row-count check.
    ///
    /// The query is failed the way it fails in production: the table named in
    /// the config is not in the database.
    #[tokio::test]
    async fn a_quality_row_count_query_that_failed_keeps_error_severity() {
        use rocky_core::checks::CheckDetails;
        use rocky_core::tests::TestSeverity;

        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("quality.duckdb");
        {
            let a = DuckDbWarehouseAdapter::open(&db).expect("open");
            a.execute_statement("CREATE SCHEMA IF NOT EXISTS main")
                .await
                .unwrap();
            a.execute_statement("CREATE TABLE main.present AS SELECT 1 AS id")
                .await
                .unwrap();
        }
        let warehouse = DuckDbWarehouseAdapter::open(&db).expect("reopen");

        // The table the config names does not exist, so the count query errors.
        let failed = warehouse
            .execute_query("SELECT COUNT(*) FROM main.absent")
            .await;
        assert!(failed.is_err(), "the fixture must actually fail the query");
        let check = super::quality_row_count_check(failed, TestSeverity::Warning);

        assert!(!check.passed, "{check:?}");
        assert_eq!(
            check.severity,
            TestSeverity::Error,
            "declared advisory, but nothing was counted: it gates (#1741): {check:?}"
        );
        assert!(
            check
                .not_evaluated
                .as_deref()
                .is_some_and(|r| r.starts_with("the row count query failed: ")),
            "carries the reason instead of claiming it ran: {check:?}"
        );
        assert!(
            matches!(check.details, CheckDetails::RowCount { .. }),
            "a row-count check reports row-count details, not a fabricated \
             Custom result: {check:?}"
        );

        // The other half, unchanged: a MEASURED count still reports at the
        // configured severity.
        let measured = warehouse
            .execute_query("SELECT COUNT(*) FROM main.present")
            .await;
        let check = super::quality_row_count_check(measured, TestSeverity::Warning);
        assert!(check.passed, "one row is a pass: {check:?}");
        assert!(check.not_evaluated.is_none(), "{check:?}");
        assert_eq!(
            check.severity,
            TestSeverity::Warning,
            "a measured result takes the configured severity: {check:?}"
        );
    }

    /// The OTHER unreadable shape, found by review of #1923. The query
    /// SUCCEEDS and the cell cannot be read — an empty row set, or a cell that
    /// is not a number. `unwrap_or(0)` turned both into a measured count of
    /// zero, so the check reported `not_evaluated: None` at the configured
    /// severity and a `warning` pipeline exited 0 having counted nothing.
    ///
    /// ```text
    ///   query OK, cell unreadable
    ///     before -> count 0, passed false, not_evaluated None, Warning
    ///               -> warning bucket -> gate clear -> exit 0
    ///     after  -> row_count_not_evaluated -> Error -> error bucket
    ///               -> gates, under the default `fail_on_error = true`
    /// ```
    ///
    /// This is the same class as #1871 but NOT reachable from it, and the gate
    /// guard in `output.rs` cannot catch it: this path sets
    /// `not_evaluated: None`, so the gate never sees an unevaluated check.
    /// The fix has to be here, at the producer.
    ///
    /// Reads the cell with `cell_as_u64`, so an integral float counts and a
    /// fraction or out-of-range float does not (#1923). The Databricks BATCH
    /// row-count path parses its own cell and is not covered by this (#1926).
    #[test]
    fn a_quality_row_count_that_cannot_be_read_is_not_a_measured_zero() {
        use rocky_core::checks::CheckDetails;
        use rocky_core::tests::TestSeverity;
        use rocky_core::traits::QueryResult;

        let ok = |rows: Vec<Vec<serde_json::Value>>| {
            Ok(QueryResult {
                columns: vec!["count".into()],
                rows,
            })
        };

        // Shapes of "the query answered, but not with a count". The last two
        // are the ones `cell_as_u64` itself used to accept: it truncated a
        // fraction and saturated an out-of-range float, so both arrived here
        // wearing `Some` as a fabricated row count (#1923).
        for (label, rows) in [
            ("no rows", vec![]),
            ("no cell in the row", vec![vec![]]),
            (
                "a cell that is not a number",
                vec![vec![serde_json::json!("n/a")]],
            ),
            ("a fraction", vec![vec![serde_json::json!(5.5)]]),
            ("an out-of-range float", vec![vec![serde_json::json!(1e30)]]),
        ] {
            let check = super::quality_row_count_check(ok(rows), TestSeverity::Warning);
            assert!(!check.passed, "{label}: {check:?}");
            assert_eq!(
                check.severity,
                TestSeverity::Error,
                "{label}: declared advisory, but nothing was counted, so it \
                 gates (#1741): {check:?}"
            );
            assert!(
                check.not_evaluated.is_some(),
                "{label}: an unreadable count must not claim it ran: {check:?}"
            );
            assert!(
                matches!(check.details, CheckDetails::RowCount { .. }),
                "{label}: {check:?}"
            );
        }

        // An integral JSON float IS a readable count. The chain this replaces
        // handled only integers and numeric strings, so `5.0` fell through to
        // `unwrap_or(0)` and a populated table reported as empty.
        let check = super::quality_row_count_check(
            ok(vec![vec![serde_json::json!(5.0)]]),
            TestSeverity::Warning,
        );
        assert!(check.passed, "5.0 is five rows, not zero: {check:?}");
        assert!(check.not_evaluated.is_none(), "{check:?}");
        assert_eq!(check.severity, TestSeverity::Warning, "{check:?}");
        assert!(
            matches!(
                check.details,
                CheckDetails::RowCount {
                    target_count: 5,
                    ..
                }
            ),
            "{check:?}"
        );

        // The measured-zero case is a DIFFERENT answer and must stay measured:
        // an empty table really did report 0, and the operator's `warning`
        // still applies to it.
        let check = super::quality_row_count_check(
            ok(vec![vec![serde_json::json!(0)]]),
            TestSeverity::Warning,
        );
        assert!(!check.passed, "zero rows is a failing row count: {check:?}");
        assert!(
            check.not_evaluated.is_none(),
            "a real zero was measured: {check:?}"
        );
        assert_eq!(
            check.severity,
            TestSeverity::Warning,
            "a MEASURED violation still takes the configured severity: {check:?}"
        );
    }

    /// #1788. A quality run that fails its check gate emitted
    /// `"status": "success"` in its JSON while the persisted record said
    /// `Failure` and the process exited non-zero.
    ///
    /// Two faults composed. `run_quality` never derived `status` at all, so the
    /// field kept the `RunStatus::Success` that `RunOutput::new` defaults it
    /// to; and the `tables_failed` correction ran AFTER the payload was
    /// already printed. `status`'s doc comment promises consumers they "no
    /// longer need to re-derive status from counts themselves" — and
    /// `rocky-sdk` and `dagster-rocky` are those consumers.
    #[test]
    fn a_failed_quality_gate_is_stamped_onto_the_payload_not_just_the_record() {
        use crate::output::{RunOutput, TableCheckOutput};
        use rocky_core::state::RunStatus;

        let mut output = RunOutput::new(String::new(), 0, 1);
        output.check_results.push(TableCheckOutput {
            asset_key: vec!["cat".into(), "raw".into(), "orders".into()],
            checks: vec![rocky_core::checks::row_count_not_evaluated(
                "the row count query failed",
            )],
        });

        // The default the payload used to ship, whatever the checks found.
        assert!(matches!(output.status, RunStatus::Success));
        let (error_failures, _) = super::count_failures_by_severity(&output);
        assert_eq!(error_failures, 1);

        super::finalize_quality_status(&mut output, error_failures, true);

        assert!(output.check_gate_failed, "the gate is the carrier (#1816)");
        assert_eq!(
            output.tables_failed, 0,
            "a failed check is not a failed table"
        );
        assert!(
            matches!(output.status, RunStatus::Failure),
            "the emitted payload agrees with the exit code: {:?}",
            output.status
        );
        assert!(
            matches!(output.derive_run_status(), RunStatus::Failure),
            "and with what the persisted record derives"
        );
    }

    /// #1816. The #1788 fix carried the failed gate in the wrong field: it
    /// wrote the failed-CHECK count into `tables_failed`, whose contract says
    /// it "never counts checks", and left `check_gate_failed` false. The test
    /// above used one table with one check, so the two numbers coincided at
    /// 1 and the wrong carrier passed. Three failing checks on one table pull
    /// them apart.
    #[test]
    fn a_failed_quality_gate_rides_check_gate_failed_not_the_table_count() {
        use crate::output::{RunOutput, TableCheckOutput};
        use rocky_core::checks::{CheckDetails, CheckResult};
        use rocky_core::state::RunStatus;
        use rocky_core::tests::TestSeverity;

        let failing = |name: &str, severity: TestSeverity| CheckResult {
            name: name.to_string(),
            passed: false,
            severity,
            not_evaluated: None,
            details: CheckDetails::RowCount {
                source_count: 0,
                target_count: 0,
            },
        };
        let one_table_three_checks = |severity: TestSeverity| {
            let mut output = RunOutput::new(String::new(), 0, 1);
            output.check_results.push(TableCheckOutput {
                asset_key: vec!["cat".into(), "raw".into(), "orders".into()],
                checks: vec![
                    failing("not_null:id", severity),
                    failing("unique:id", severity),
                    failing("row_count", severity),
                ],
            });
            output
        };

        // Three error-severity failures on one table, gate on.
        let mut output = one_table_three_checks(TestSeverity::Error);
        let (error_failures, _) = super::count_failures_by_severity(&output);
        assert_eq!(error_failures, 3, "precondition: three failed checks");
        super::finalize_quality_status(&mut output, error_failures, true);
        assert!(output.check_gate_failed, "the gate carries the verdict");
        assert_eq!(
            output.tables_failed, 0,
            "three failed checks on one table are not three failed tables, \
             and not one either: a quality run fails no table"
        );
        assert!(
            matches!(output.status, RunStatus::Failure),
            "{:?}",
            output.status
        );
        // The persisted record carries the same gate forward.
        let now = chrono::Utc::now();
        let record = output.to_run_record(
            "run",
            now,
            now,
            "cfg".to_string(),
            rocky_core::state::RunTrigger::Manual,
            output.derive_run_status(),
            crate::output::RunRecordAudit::test_sentinels(),
        );
        assert!(record.check_gate_failed, "the record inherits the gate");
        assert!(
            matches!(record.status, RunStatus::Failure),
            "{:?}",
            record.status
        );

        // The same failures with the gate off: no gate, no failure.
        let mut output = one_table_three_checks(TestSeverity::Error);
        super::finalize_quality_status(&mut output, 3, false);
        assert!(
            !output.check_gate_failed,
            "fail_on_error = false never trips the gate"
        );
        assert_eq!(output.tables_failed, 0);
        assert!(
            matches!(output.status, RunStatus::Success),
            "{:?}",
            output.status
        );

        // Warning-severity failures never reach the error bucket, so the gate
        // stays down with fail_on_error on.
        let mut output = one_table_three_checks(TestSeverity::Warning);
        let (error_failures, warning_failures) = super::count_failures_by_severity(&output);
        assert_eq!((error_failures, warning_failures), (0, 3));
        super::finalize_quality_status(&mut output, error_failures, true);
        assert!(!output.check_gate_failed, "warnings do not gate");
        assert!(
            matches!(output.status, RunStatus::Success),
            "{:?}",
            output.status
        );
    }

    /// The same defect at a third site, checked because #1795 said it had not
    /// been. `run_snapshot` DOES set `tables_failed` before it emits, so the
    /// counts in its payload were right — but it never derived `status`, so a
    /// failed snapshot emitted `"status": "success"` next to
    /// `"tables_failed": 1`. A payload that contradicts itself.
    #[test]
    fn a_failed_snapshot_payload_does_not_contradict_its_own_counts() {
        use crate::output::RunOutput;
        use rocky_core::state::RunStatus;

        let mut output = RunOutput::new(String::new(), 0, 1);
        output.tables_failed = 1;

        // What shipped: the constructor default, beside a non-zero failure count.
        assert!(matches!(output.status, RunStatus::Success));

        output.status = output.derive_run_status();

        assert!(
            matches!(output.status, RunStatus::Failure),
            "status agrees with tables_failed: {:?}",
            output.status
        );
    }

    /// The discriminator: `fail_on_error = false` is a documented escape hatch
    /// that deliberately exits 0, so the payload must keep saying `success`.
    /// Without this the fix could be "always report Failure when any check
    /// failed", which would be a different and wrong change.
    #[test]
    fn fail_on_error_false_keeps_the_payload_successful() {
        use crate::output::{RunOutput, TableCheckOutput};
        use rocky_core::state::RunStatus;

        let mut output = RunOutput::new(String::new(), 0, 1);
        output.check_results.push(TableCheckOutput {
            asset_key: vec!["cat".into(), "raw".into(), "orders".into()],
            checks: vec![rocky_core::checks::row_count_not_evaluated(
                "the row count query failed",
            )],
        });

        super::finalize_quality_status(&mut output, 1, false);

        assert_eq!(output.tables_failed, 0);
        assert!(
            matches!(output.status, RunStatus::Success),
            "{:?}",
            output.status
        );
    }

    /// A clean quality run is unchanged: no failures, `Success`, and the
    /// stamping does not invent a `tables_failed`.
    #[test]
    fn a_clean_quality_run_is_unchanged() {
        use crate::output::RunOutput;
        use rocky_core::state::RunStatus;

        let mut output = RunOutput::new(String::new(), 0, 1);
        super::finalize_quality_status(&mut output, 0, true);
        assert_eq!(output.tables_failed, 0);
        assert!(matches!(output.status, RunStatus::Success));
    }

    /// #1741 follow-up, found by the independent review of #1780. A
    /// schema-wide quality target — a `[[pipeline.x.tables]]` entry with no
    /// `table`, so Rocky enumerates the schema with `list_tables_sql` — used
    /// to `continue` after a `warn!` when that enumeration failed.
    ///
    /// No `CheckResult` was emitted at all, so nothing reached either severity
    /// bucket, `error_failures` stayed 0, and a run that had checked NOTHING
    /// persisted `Success` and exited 0. A dropped permission or a renamed
    /// schema read as a clean bill of health.
    ///
    /// Asserted through `check_failures_by_severity`, the same function
    /// `run_quality` calls to decide `error_failures`, so this pins the number
    /// that drives the exit code rather than the presence of a struct.
    #[test]
    fn a_schema_target_that_cannot_be_expanded_reaches_the_error_bucket() {
        use crate::output::RunOutput;
        use rocky_core::tests::TestSeverity;

        let table_ref = rocky_core::config::TableRef {
            catalog: "cat".into(),
            schema: "raw".into(),
            table: None,
        };

        let mut output = RunOutput::new(String::new(), 0, 0);
        assert_eq!(
            output.check_failures_by_severity(),
            (0, 0),
            "a run with no targets has nothing in either bucket"
        );

        super::checks_for_unexpandable_target(
            &mut output,
            &table_ref,
            "SHOW TABLES IN cat.raw",
            "could not list the tables in this schema: permission denied".to_string(),
        );

        assert_eq!(
            output.check_failures_by_severity(),
            (1, 0),
            "an unexpandable target is an ERROR-bucket failure, which is what \
             `error_failures > 0 && fail_on_error` reads to fail the run"
        );

        let bag = &output.check_results[0];
        assert_eq!(bag.asset_key, vec!["cat".to_string(), "raw".to_string()]);
        let check = &bag.checks[0];
        assert!(!check.passed);
        assert_eq!(check.severity, TestSeverity::Error);
        assert_eq!(
            check.not_evaluated.as_deref(),
            Some("could not list the tables in this schema: permission denied"),
            "carries the warehouse's own reason, not a summary"
        );
    }

    /// FAILS ON `main` before #1735: `severity = "warning"` on a
    /// `[[checks.custom]]` entry silenced a query the engine could not run.
    /// The result landed in the warning bucket, so the gate stayed clear and
    /// the run exited 0 with `status: "Success"`.
    ///
    /// The configured severity describes a MEASURED violation count. A query
    /// Rocky could not run is a different statement, and keeps the
    /// `TestSeverity::Error` `custom_not_evaluated` chose.
    #[tokio::test]
    async fn a_custom_check_the_engine_could_not_run_keeps_error_severity() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("severity.duckdb");
        {
            let a = DuckDbWarehouseAdapter::open(&db).expect("open");
            a.execute_statement("CREATE SCHEMA IF NOT EXISTS main")
                .await
                .unwrap();
            a.execute_statement("CREATE TABLE main.t AS SELECT 1 AS id")
                .await
                .unwrap();
        }
        let warehouse = DuckDbWarehouseAdapter::open(&db).expect("reopen");

        // (1) the query itself fails, (2) it answers with an unparseable
        // cell, (3) it answers with a real count over the threshold.
        let broken = rocky_core::config::CustomCheckConfig {
            name: "query_fails".to_string(),
            sql: "SELECT * FROM main.no_such_table".to_string(),
            threshold: 0,
            severity: rocky_core::tests::TestSeverity::Warning,
        };
        let unparseable = rocky_core::config::CustomCheckConfig {
            name: "bad_count".to_string(),
            sql: "SELECT 'not-a-number'".to_string(),
            threshold: 0,
            severity: rocky_core::tests::TestSeverity::Warning,
        };
        let measured = rocky_core::config::CustomCheckConfig {
            name: "real_violations".to_string(),
            sql: "SELECT 7".to_string(),
            threshold: 0,
            severity: rocky_core::tests::TestSeverity::Warning,
        };

        let results =
            super::run_custom_checks(&warehouse, "main.t", &[broken, unparseable, measured]).await;

        assert_eq!(results.len(), 3);
        for result in &results[..2] {
            assert!(result.not_evaluated.is_some(), "{result:?}");
            assert_eq!(
                result.severity,
                rocky_core::tests::TestSeverity::Error,
                "a check the engine could not evaluate keeps its own severity, \
                 not the configured `warning`: {result:?}"
            );
        }

        // The other half, unchanged: a MEASURED violation still reports at
        // the configured severity. The fix narrows the clobber; it does not
        // remove the key.
        assert!(!results[2].passed, "7 > 0: {:?}", results[2]);
        assert!(results[2].not_evaluated.is_none(), "{:?}", results[2]);
        assert_eq!(
            results[2].severity,
            rocky_core::tests::TestSeverity::Warning,
            "a measured result takes the configured severity: {:?}",
            results[2]
        );
    }

    /// The severity field is not the point — the exit code is. A custom check
    /// runs on BOTH surfaces, so this asserts the gate a QUALITY pipeline
    /// reads, through the same function `run_quality` reads it through.
    ///
    /// `run_quality` bails on `error_failures > 0 && fail_on_error`
    /// (`run_local.rs`), and `error_failures` is
    /// `count_failures_by_severity` -> `RunOutput::check_failures_by_severity`.
    /// Before #1735 a failed custom query at `severity = "warning"` landed in
    /// the warning bucket, so a quality run exited 0 and persisted `Success`.
    #[tokio::test]
    async fn a_failed_custom_query_trips_the_quality_gate_despite_severity_warning() {
        use crate::output::{RunOutput, TableCheckOutput};

        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("gate.duckdb");
        {
            let a = DuckDbWarehouseAdapter::open(&db).expect("open");
            a.execute_statement("CREATE SCHEMA IF NOT EXISTS main")
                .await
                .unwrap();
            a.execute_statement("CREATE TABLE main.t AS SELECT 1 AS id")
                .await
                .unwrap();
        }
        let warehouse = DuckDbWarehouseAdapter::open(&db).expect("reopen");

        let broken = rocky_core::config::CustomCheckConfig {
            name: "query_fails".to_string(),
            sql: "SELECT * FROM main.no_such_table".to_string(),
            threshold: 0,
            severity: rocky_core::tests::TestSeverity::Warning,
        };

        let checks = super::run_custom_checks(&warehouse, "main.t", &[broken]).await;

        let mut output = RunOutput::new(String::new(), 0, 1);
        output.check_results.push(TableCheckOutput {
            asset_key: vec!["main".to_string(), "t".to_string()],
            checks,
        });

        let (error_failures, warning_failures) = super::count_failures_by_severity(&output);
        assert_eq!(
            (error_failures, warning_failures),
            (1, 0),
            "a query the engine could not run belongs in the ERROR bucket, \
             which is the one the quality gate counts: {:?}",
            output.check_results
        );
    }

    /// The table-unaddressable path builds the same results, so it carries
    /// the same rule: not-evaluated keeps `Error`, whatever the config says.
    #[test]
    fn custom_checks_not_evaluated_keeps_error_severity() {
        let warning = rocky_core::config::CustomCheckConfig {
            name: "c".to_string(),
            sql: "SELECT 0".to_string(),
            threshold: 0,
            severity: rocky_core::tests::TestSeverity::Warning,
        };
        let results =
            super::custom_checks_not_evaluated(&[warning], "the table ref would not format");
        assert_eq!(results.len(), 1);
        assert!(results[0].not_evaluated.is_some(), "{:?}", results[0]);
        assert_eq!(
            results[0].severity,
            rocky_core::tests::TestSeverity::Error,
            "{:?}",
            results[0]
        );
    }

    #[test]
    fn a_not_evaluated_overlap_check_reaches_the_severity_tally() {
        // `after_checks` and the severity roll-up both walk
        // `output.check_results`. A cross-source check Rocky declined to run is
        // pushed there as a failed check, so it must be counted — the silent
        // skip it replaced left the run green with no record.
        use crate::output::{RunOutput, TableCheckOutput};
        let mut output = RunOutput::new("test".to_string(), 0, 1);
        output.check_results.push(TableCheckOutput {
            asset_key: vec!["duckdb".into(), "t".into()],
            checks: vec![rocky_core::checks::cross_source_overlap_not_evaluated(
                "cross_source_overlap_duckdb_t",
                vec!["cat.s1.t".into(), "cat.s2.t".into()],
                "key expression refused",
            )],
        });

        let (errors, warnings) = super::count_failures_by_severity(&output);
        assert_eq!(errors, 1, "a refused check must count as an error failure");
        assert_eq!(warnings, 0);

        // And the after_checks roll-up counts it as failed, not absent.
        let total: usize = output.check_results.iter().map(|t| t.checks.len()).sum();
        let failed: usize = output
            .check_results
            .iter()
            .flat_map(|t| &t.checks)
            .filter(|c| !c.passed)
            .count();
        assert_eq!((total, failed), (1, 1));
    }

    #[tokio::test]
    async fn refused_assertion_sql_still_appears_in_the_tally() {
        // A check whose SQL Rocky refuses to generate must be REPORTED as a
        // failed check, not dropped. A silent skip made "N checks passed"
        // overstate — the property #1495 protects, and the reason issue #1524
        // insists a refusal stays visible.
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("assertions.duckdb");
        {
            let a = DuckDbWarehouseAdapter::open(&db).expect("open");
            a.execute_statement("CREATE SCHEMA IF NOT EXISTS main")
                .await
                .unwrap();
            a.execute_statement("CREATE TABLE main.t AS SELECT 1 AS id")
                .await
                .unwrap();
        }
        let warehouse = DuckDbWarehouseAdapter::open(&db).expect("reopen");
        let dialect = warehouse.dialect();

        let refused = rocky_core::config::QualityAssertion {
            table: "t".into(),
            name: Some("injected".into()),
            test: rocky_core::tests::TestDecl {
                test_type: rocky_core::tests::TestType::Expression {
                    expression: "1=1); SELECT 1; --".into(),
                },
                column: None,
                severity: rocky_core::tests::TestSeverity::Error,
                filter: None,
            },
        };
        let ok = rocky_core::config::QualityAssertion {
            table: "t".into(),
            name: Some("id_not_null".into()),
            test: rocky_core::tests::TestDecl {
                test_type: rocky_core::tests::TestType::NotNull,
                column: Some("id".into()),
                severity: rocky_core::tests::TestSeverity::Error,
                filter: None,
            },
        };

        let results =
            super::run_table_assertions(&warehouse, dialect, "main.t", "t", &[refused, ok]).await;

        assert_eq!(
            results.len(),
            2,
            "the refused check must stay in the tally, not vanish: {results:?}"
        );
        assert_eq!(results[0].name, "injected");
        assert!(
            !results[0].passed,
            "a refused check must not report as passed"
        );
        assert!(
            results[0]
                .not_evaluated
                .as_deref()
                .is_some_and(|r| r.starts_with("could not generate the assertion SQL: ")),
            "a refused check says why it did not run: {:?}",
            results[0]
        );
        assert!(results[1].passed);
        assert!(results[1].not_evaluated.is_none());
    }

    /// A count-based assertion whose result cell does not parse used to read
    /// as zero failing rows and pass (#1602). It is reported as not evaluated.
    #[cfg(feature = "duckdb")]
    #[tokio::test]
    async fn an_assertion_count_that_does_not_parse_is_not_evaluated() {
        use async_trait::async_trait;
        use rocky_core::traits::{AdapterResult, QueryResult, SqlDialect, WarehouseAdapter};

        /// Answers every query with one unreadable cell.
        struct Unreadable<'a> {
            inner: &'a DuckDbWarehouseAdapter,
        }

        #[async_trait]
        impl WarehouseAdapter for Unreadable<'_> {
            fn dialect(&self) -> &dyn SqlDialect {
                self.inner.dialect()
            }

            async fn execute_statement(&self, sql: &str) -> AdapterResult<()> {
                self.inner.execute_statement(sql).await
            }

            async fn execute_query(&self, _sql: &str) -> AdapterResult<QueryResult> {
                Ok(QueryResult {
                    columns: Vec::new(),
                    rows: vec![vec![serde_json::json!("nope")]],
                })
            }

            async fn describe_table(
                &self,
                table: &rocky_ir::TableRef,
            ) -> AdapterResult<Vec<rocky_ir::ColumnInfo>> {
                self.inner.describe_table(table).await
            }
        }

        let inner = DuckDbWarehouseAdapter::in_memory().expect("open");
        let warehouse = Unreadable { inner: &inner };
        let not_null = rocky_core::config::QualityAssertion {
            table: "t".into(),
            name: None,
            test: rocky_core::tests::TestDecl {
                test_type: rocky_core::tests::TestType::NotNull,
                column: Some("id".into()),
                severity: rocky_core::tests::TestSeverity::Error,
                filter: None,
            },
        };

        let results =
            super::run_table_assertions(&warehouse, inner.dialect(), "main.t", "t", &[not_null])
                .await;

        assert_eq!(results.len(), 1, "{results:?}");
        assert!(
            !results[0].passed,
            "an unreadable count is not zero failing rows: {:?}",
            results[0]
        );
        assert_eq!(
            results[0].not_evaluated.as_deref(),
            Some("the assertion query returned no readable count"),
            "{:?}",
            results[0]
        );
    }

    /// Run `run_transformation` on an `Absent` decision for pipeline `t`.
    async fn run_absent(
        dir: &Path,
        allow_empty_models: bool,
    ) -> (anyhow::Result<()>, std::path::PathBuf) {
        let decision = super::ModelsDirDecision::Absent(dir.join("models"));
        run_decision(dir, decision, "models/**", allow_empty_models).await
    }

    /// Run `run_transformation` for pipeline `t` on `decision`, with the
    /// models glob `glob` (relative to `dir`).
    async fn run_decision(
        dir: &Path,
        decision: super::ModelsDirDecision,
        glob: &str,
        allow_empty_models: bool,
    ) -> (anyhow::Result<()>, std::path::PathBuf) {
        let db = dir.join("t.duckdb");
        let state_path = dir.join(".rocky-state.redb");
        write_config(dir, &db, "");
        let loaded =
            rocky_core::config::load_rocky_config_fingerprinted(&dir.join("rocky.toml")).unwrap();
        let rocky_cfg = &loaded.config;
        let (_, pipeline_config) =
            crate::registry::resolve_pipeline(rocky_cfg, None).expect("resolve pipeline");
        let rocky_core::config::PipelineConfig::Transformation(t) = pipeline_config else {
            panic!("test config must resolve to a transformation pipeline");
        };
        let mut t = t.as_ref().clone();
        t.allow_empty_models = allow_empty_models;
        let models_glob = dir.join(glob).to_string_lossy().into_owned();
        let result = super::run_transformation(
            decision,
            &models_glob,
            &t,
            rocky_cfg,
            false, // output_json
            &PartitionRunOptions::default(),
            &rocky_core::config::SchemaCacheConfig::default(),
            None, // shadow_config
            super::super::run::SkipGateConfig::off(),
            false, // no_reuse
            &state_path,
            "run-missing-models-dir",
            chrono::Utc::now(),
            "cfg-hash-test",
            Some("t"),
            None, // idempotency_key
            &rocky_core::run_vars::RunVars::new(),
            None,  // exec_fp_gate
            None,  // freeze_fence
            false, // expects_models
            None,  // hook_registry
            None,  // contracts_dir
            None,  // project
            None,  // target_dialects
            &tokio_util::sync::CancellationToken::new(),
            None, // config_path
            None, // breach_binding
        )
        .await;
        (result, state_path)
    }

    /// A missing models directory fails the run by default. Before, it was a
    /// silent no-op that exited 0, so a moved or mistyped directory looked
    /// like a clean run that built nothing. The error names the directory and
    /// the opt-in key, and fires before any state store is opened.
    #[tokio::test]
    async fn missing_models_dir_fails_and_names_the_opt_in() {
        let tmp = tempfile::TempDir::new().unwrap();
        let (result, state_path) = run_absent(tmp.path(), false).await;
        let err = result.expect_err("a missing models directory must fail the run");
        let msg = format!("{err:#}");
        let models_dir = tmp.path().join("models");
        assert!(
            msg.contains(&format!("'{}' does not exist", models_dir.display())),
            "the error names the missing directory: {msg}"
        );
        assert!(
            msg.contains("allow_empty_models = true") && msg.contains("[pipeline.t]"),
            "the error names the opt-in key and where it goes: {msg}"
        );
        assert!(!state_path.exists(), "a refused run opens no state store");
    }

    /// An EXISTING models directory that holds no models fails the run,
    /// with or without `allow_empty_models`: the compile finds no models and
    /// the run records it as a failed `<compile>` entry. The key covers only
    /// a missing directory. A glob that matches nothing under an existing
    /// directory fails the same way.
    #[tokio::test]
    async fn existing_dir_with_no_models_fails_whatever_the_key() {
        for allow_empty_models in [false, true] {
            for glob in ["models/**", "models/nothing_*.sql"] {
                let tmp = tempfile::TempDir::new().unwrap();
                let models_dir = tmp.path().join("models");
                std::fs::create_dir(&models_dir).unwrap();
                // A file the glob `models/nothing_*.sql` does not match.
                std::fs::write(models_dir.join("README.md"), "not a model").unwrap();
                let (result, _) = run_decision(
                    tmp.path(),
                    super::ModelsDirDecision::Present(models_dir.clone()),
                    glob,
                    allow_empty_models,
                )
                .await;
                let err = result.expect_err(&format!(
                    "an existing directory with no models must fail \
                     (glob={glob}, allow_empty_models={allow_empty_models})"
                ));
                let msg = format!("{err:#}");
                assert!(
                    !msg.contains("allow_empty_models"),
                    "this is not the missing-directory error: {msg}"
                );
            }
        }
    }

    /// With `allow_empty_models = true` a missing models directory is the
    /// no-op it was before: the run succeeds and opens no state store.
    #[tokio::test]
    async fn missing_models_dir_with_the_opt_in_is_a_no_op() {
        let tmp = tempfile::TempDir::new().unwrap();
        let (result, state_path) = run_absent(tmp.path(), true).await;
        result.expect("allow_empty_models = true keeps the no-op");
        assert!(!state_path.exists(), "the no-op opens no state store");
    }

    /// Single-decision lazy gate: the dispatch site's resolved
    /// [`super::ModelsDirDecision`] — not a fresh filesystem check — governs
    /// whether `run_transformation` executes. The models directory EXISTS on
    /// disk with a compilable model, but the passed decision says `Absent`
    /// (modeling a directory created between `run()`'s session decision and
    /// execution): the run must be a guaranteed no-op — no state store opened
    /// (no state file created), nothing built. Pre-fix RED:
    /// `run_transformation` re-checked `models_dir.exists()` itself, so the
    /// on-disk directory resurrected execution and persisted a `RunRecord`
    /// with NO session (the RD-003 sessionless-mutation shape via a race).
    #[tokio::test]
    async fn passed_absent_decision_governs_even_when_dir_exists() {
        let tmp = tempfile::TempDir::new().unwrap();
        let dir = tmp.path();
        let models_dir = dir.join("models");
        std::fs::create_dir(&models_dir).unwrap();
        let db = dir.join("t.duckdb");
        let state_path = dir.join(".rocky-state.redb");

        seed_src(&db, 3).await;
        write_model(&models_dir, "stg", "SELECT id FROM main.src", &[]);
        write_config(dir, &db, "");
        let loaded =
            rocky_core::config::load_rocky_config_fingerprinted(&dir.join("rocky.toml")).unwrap();
        let rocky_cfg = &loaded.config;
        let (_, pipeline_config) =
            crate::registry::resolve_pipeline(rocky_cfg, None).expect("resolve pipeline");
        let rocky_core::config::PipelineConfig::Transformation(t) = pipeline_config else {
            panic!("test config must resolve to a transformation pipeline");
        };
        // The no-op needs the opt-in; without it a missing directory fails.
        let mut t = t.as_ref().clone();
        t.allow_empty_models = true;
        let models_glob = dir.join("models/**").to_string_lossy().into_owned();

        super::run_transformation(
            super::ModelsDirDecision::Absent(models_dir.clone()),
            &models_glob,
            &t,
            rocky_cfg,
            false, // output_json
            &PartitionRunOptions::default(),
            &rocky_core::config::SchemaCacheConfig::default(),
            None, // shadow_config (test)
            super::super::run::SkipGateConfig::off(),
            false, // no_reuse
            &state_path,
            "run-decision-governs",
            chrono::Utc::now(),
            "cfg-hash-test",
            None, // pipeline_name — no schedule attribution in this no-op drill
            None, // idempotency_key
            &rocky_core::run_vars::RunVars::new(),
            None,  // exec_fp_gate
            None,  // freeze_fence
            false, // expects_models
            None,  // hook_registry
            None,  // contracts_dir
            None,  // project
            None,  // target_dialects
            &tokio_util::sync::CancellationToken::new(),
            None, // config_path
            None, // breach_binding
        )
        .await
        .expect("an Absent decision is the silent no-op, even with the dir on disk");

        assert!(
            !state_path.exists(),
            "the PASSED decision must govern: no state store may be opened (no state \
             file created) even though the models directory exists on disk"
        );
        let a = DuckDbWarehouseAdapter::open(&db).expect("open db");
        let r = a
            .execute_query(
                "SELECT COUNT(*) FROM information_schema.tables \
                 WHERE table_schema = 'main' AND table_name = 'stg'",
            )
            .await
            .unwrap();
        let built = r.rows[0][0]
            .as_i64()
            .or_else(|| r.rows[0][0].as_str().and_then(|s| s.parse().ok()))
            .unwrap();
        assert_eq!(
            built, 0,
            "nothing may materialize on an Absent decision, even with the dir on disk"
        );
    }

    /// A DuckDB adapter that records every statement and fails the one
    /// `fail` matches, with the error `error` builds. With `run_first`, it
    /// executes that statement for real and THEN reports failure: a CTAS that
    /// committed on the warehouse while the client saw a timeout.
    struct FailOneStatement {
        inner: DuckDbWarehouseAdapter,
        fail: fn(&str) -> bool,
        run_first: bool,
        error: fn() -> rocky_core::traits::AdapterError,
        executed: std::sync::Mutex<Vec<String>>,
    }

    #[async_trait::async_trait]
    impl WarehouseAdapter for FailOneStatement {
        fn dialect(&self) -> &dyn rocky_core::traits::SqlDialect {
            self.inner.dialect()
        }

        async fn execute_statement(&self, sql: &str) -> rocky_core::traits::AdapterResult<()> {
            self.executed.lock().unwrap().push(sql.to_string());
            if (self.fail)(sql) {
                if self.run_first {
                    self.inner.execute_statement(sql).await?;
                }
                return Err((self.error)());
            }
            self.inner.execute_statement(sql).await
        }

        async fn execute_query(
            &self,
            sql: &str,
        ) -> rocky_core::traits::AdapterResult<rocky_core::traits::QueryResult> {
            self.inner.execute_query(sql).await
        }

        async fn describe_table(
            &self,
            table: &rocky_ir::TableRef,
        ) -> rocky_core::traits::AdapterResult<Vec<rocky_ir::ColumnInfo>> {
            self.inner.describe_table(table).await
        }
    }

    /// Runs a one-assertion `split` of `main.orders` through
    /// `execute_quarantine_plan` on `adapter`, and returns the result, every
    /// statement sent, and the label tables left in `main` afterwards.
    async fn split_with(
        fail: fn(&str) -> bool,
        run_first: bool,
        error: fn() -> rocky_core::traits::AdapterError,
    ) -> (
        super::QuarantineOutput,
        Option<super::TableErrorOutput>,
        Vec<String>,
        Vec<String>,
    ) {
        let inner = DuckDbWarehouseAdapter::in_memory().unwrap();
        inner
            .execute_statement("CREATE TABLE main.orders AS SELECT 1 AS id, 'ada' AS name")
            .await
            .unwrap();
        let adapter = FailOneStatement {
            inner,
            fail,
            run_first,
            error,
            executed: std::sync::Mutex::new(Vec::new()),
        };
        let assertions = vec![rocky_core::config::QualityAssertion {
            table: "orders".into(),
            name: None,
            test: rocky_core::tests::TestDecl {
                test_type: rocky_core::tests::TestType::NotNull,
                column: Some("name".into()),
                severity: rocky_core::tests::TestSeverity::Error,
                filter: None,
            },
        }];
        let plan = rocky_core::quarantine::compile_quarantine_sql(
            &assertions,
            "orders",
            &rocky_ir::TableRef {
                catalog: String::new(),
                schema: "main".into(),
                table: "orders".into(),
            },
            adapter.dialect(),
            &rocky_core::config::QuarantineConfig {
                enabled: true,
                mode: rocky_core::config::QuarantineMode::Split,
                suffix_valid: "__valid".into(),
                suffix_quarantine: "__quarantine".into(),
            },
            &rocky_core::quarantine::SourceColumns::read(vec!["id".into(), "name".into()]),
        )
        .unwrap()
        .unwrap();
        let (out, write_error) =
            super::execute_quarantine_plan(&adapter, vec!["orders".into()], plan).await;
        let executed = adapter.executed.lock().unwrap().clone();
        let left = adapter
            .inner
            .execute_query(
                "SELECT table_name FROM information_schema.tables \
                 WHERE starts_with(table_name, '_quarantine_labels_')",
            )
            .await
            .unwrap()
            .rows
            .into_iter()
            .map(|r| r[0].as_str().unwrap_or_default().to_string())
            .collect();
        (out, write_error, executed, left)
    }

    fn injected() -> rocky_core::traits::AdapterError {
        rocky_core::traits::AdapterError::msg("injected failure")
    }

    fn is_label(sql: &str) -> bool {
        sql.starts_with("CREATE TABLE") && sql.contains("._quarantine_labels_")
    }

    /// A label statement that committed but reported failure still has its
    /// table dropped.
    ///
    /// A warehouse can commit a CTAS while the client sees a timeout. The
    /// first fix dropped the table only after a REPORTED success, so this
    /// case left it behind, against the ruling that a partial failure must
    /// drop the intermediate table (#1937).
    #[tokio::test]
    async fn a_label_table_that_committed_behind_a_reported_failure_is_dropped() {
        let (out, _, executed, left) = split_with(is_label, true, injected).await;
        assert!(!out.ok, "{out:?}");
        assert!(
            out.error
                .as_deref()
                .unwrap_or_default()
                .starts_with("label: "),
            "{out:?}"
        );
        assert!(
            executed.iter().any(|s| s.starts_with("DROP TABLE")),
            "the drop must run after a reported label failure: {executed:#?}"
        );
        assert!(
            left.is_empty(),
            "the committed label table must not be left behind: {left:?}"
        );
    }

    /// Control, and the ordinary partial failure: the label table exists, a
    /// later statement fails, and the table is still dropped.
    #[tokio::test]
    async fn a_label_table_is_dropped_after_a_later_statement_fails() {
        let (out, _, executed, left) =
            split_with(|sql| sql.contains("__valid AS"), false, injected).await;
        assert!(!out.ok, "{out:?}");
        assert!(
            out.error
                .as_deref()
                .unwrap_or_default()
                .starts_with("valid: "),
            "{out:?}"
        );
        assert!(
            executed.iter().any(|s| is_label(s)),
            "precondition: the label statement ran: {executed:#?}"
        );
        assert!(left.is_empty(), "{left:?}");
    }

    /// A quarantine write that failed on a tripped warehouse circuit breaker
    /// keeps the breaker's kind and cooldown on its `errors` entry.
    ///
    /// Dagster reads both to schedule a delayed retry. The first version of
    /// the entry was built from the stringified error, so it always said
    /// `unknown` with no cooldown.
    #[tokio::test]
    async fn a_failed_quarantine_write_keeps_the_adapter_failure_kind() {
        fn breaker() -> rocky_core::traits::AdapterError {
            rocky_core::traits::AdapterError::new(
                rocky_databricks::connector::ConnectorError::CircuitBreakerOpen {
                    consecutive_failures: 5,
                    cooldown_seconds: Some(180),
                },
            )
        }
        let (out, write_error, _, _) =
            split_with(|sql| sql.contains("__valid AS"), false, breaker).await;
        assert!(!out.ok, "{out:?}");
        let write_error = write_error.expect("a failed write returns its error entry");
        assert_eq!(write_error.asset_key, vec!["orders".to_string()]);
        assert!(
            write_error.error.contains("valid: "),
            "{}",
            write_error.error
        );
        assert_eq!(write_error.failure_kind, super::FailureKind::QuotaExceeded);
        assert_eq!(write_error.cooldown_seconds, Some(180));

        // Control: a plain error stays `unknown`, so the kind above is read
        // from the error rather than assumed.
        let (_, write_error, _, _) =
            split_with(|sql| sql.contains("__valid AS"), false, injected).await;
        let write_error = write_error.expect("a failed write returns its error entry");
        assert_eq!(write_error.failure_kind, super::FailureKind::Unknown);
        assert_eq!(write_error.cooldown_seconds, None);
    }

    /// A DuckDB quality pipeline running quarantine `tag` on `main.orders`
    /// with one `not_null(name)` assertion, whose label is
    /// `_error_not_null_name`.
    fn tag_fixture(dir: &Path) -> (std::path::PathBuf, std::path::PathBuf) {
        let db = dir.join("warehouse.duckdb");
        let config_path = dir.join("rocky.toml");
        std::fs::write(
            &config_path,
            format!(
                "[adapter]\ntype = \"duckdb\"\npath = '{}'\n\n\
                 [pipeline.dq]\ntype = \"quality\"\n\n\
                 [pipeline.dq.target]\nadapter = \"default\"\n\n\
                 [[pipeline.dq.tables]]\ncatalog = \"warehouse\"\nschema = \"main\"\n\
                 table = \"orders\"\n\n\
                 [pipeline.dq.checks]\nenabled = true\nfail_on_error = false\n\n\
                 [pipeline.dq.checks.quarantine]\nenabled = true\nmode = \"tag\"\n\n\
                 [[pipeline.dq.checks.assertions]]\ntable = \"orders\"\ntype = \"not_null\"\n\
                 column = \"name\"\nseverity = \"error\"\n",
                db.display()
            ),
        )
        .unwrap();
        (db, config_path)
    }

    async fn run_tag(config_path: &Path, state_path: &Path) -> anyhow::Result<()> {
        let cfg = rocky_core::config::load_rocky_config(config_path).unwrap();
        let rocky_core::config::PipelineConfig::Quality(pipeline) = &cfg.pipelines["dq"] else {
            panic!("quality fixture");
        };
        let pipeline = pipeline.clone();
        super::run_quality(
            config_path,
            &pipeline,
            &cfg,
            false,
            state_path,
            "test-run",
            chrono::Utc::now(),
            "test-hash",
            "dq",
            &tokio_util::sync::CancellationToken::new(),
        )
        .await
    }

    async fn orders_columns(db: &Path) -> Vec<String> {
        let adapter = DuckDbWarehouseAdapter::open(db).unwrap();
        adapter
            .execute_query(
                "SELECT column_name FROM information_schema.columns \
                 WHERE table_name = 'orders' ORDER BY ordinal_position",
            )
            .await
            .unwrap()
            .rows
            .into_iter()
            .map(|r| r[0].as_str().unwrap_or_default().to_string())
            .collect()
    }

    async fn run_tag_cancellable(
        config_path: &Path,
        state_path: &Path,
        run_id: &str,
        cancel: &tokio_util::sync::CancellationToken,
    ) -> anyhow::Result<()> {
        // JSON on, so the test capture holds the run's output.
        let cfg = rocky_core::config::load_rocky_config(config_path).unwrap();
        let rocky_core::config::PipelineConfig::Quality(pipeline) = &cfg.pipelines["dq"] else {
            panic!("quality fixture");
        };
        let pipeline = pipeline.clone();
        super::run_quality(
            config_path,
            &pipeline,
            &cfg,
            true,
            state_path,
            run_id,
            chrono::Utc::now(),
            "test-hash",
            "dq",
            cancel,
        )
        .await
    }

    async fn seed_orders(db: &Path) {
        let adapter = DuckDbWarehouseAdapter::open(db).unwrap();
        adapter
            .execute_statement(
                "CREATE TABLE main.orders AS SELECT * FROM (VALUES (1, 'ada'), (2, NULL)) t(id, name)",
            )
            .await
            .unwrap();
    }

    /// #1606: a quality run cancelled before it starts checks no table, runs
    /// no quarantine, records the run and returns `Interrupted` (exit 130).
    #[tokio::test]
    async fn a_cancelled_quality_run_checks_nothing_and_exits_interrupted() {
        let dir = tempfile::tempdir().unwrap();
        let (db, config_path) = tag_fixture(dir.path());
        let state_path = dir.path().join("state.redb");
        seed_orders(&db).await;
        let cancel = tokio_util::sync::CancellationToken::new();
        cancel.cancel();

        let error = run_tag_cancellable(&config_path, &state_path, "dq-cancel-before", &cancel)
            .await
            .expect_err("a cancelled quality run must not report success");
        assert!(error.is::<super::super::run::Interrupted>(), "{error:#}");
        assert_eq!(orders_columns(&db).await, vec!["id", "name"]);
        let captured = super::super::run::CAPTURED_RUN_OUTPUT_FOR_TEST
            .lock()
            .unwrap()
            .remove("dq-cancel-before")
            .expect("the interrupted run emits its JSON");
        assert_eq!(captured["interrupted"], true);
        assert!(
            captured["check_results"]
                .as_array()
                .is_none_or(Vec::is_empty),
            "no table may be checked after the cancel: {captured}"
        );
        let store = StateStore::open(&state_path).unwrap();
        let runs = store.list_runs(1).unwrap();
        assert_eq!(runs.len(), 1, "the interrupted run records itself");
        assert_eq!(runs[0].run_id, "dq-cancel-before");
        assert_eq!(runs[0].status, rocky_core::state::RunStatus::Failure);
    }

    /// #1606: a signal after a table's checks starts no quarantine on it. The
    /// check gate does not fire; the run exits `Interrupted`.
    #[tokio::test]
    async fn a_cancel_after_the_checks_starts_no_quarantine() {
        let dir = tempfile::tempdir().unwrap();
        let (db, config_path) = tag_fixture(dir.path());
        let state_path = dir.path().join("state.redb");
        seed_orders(&db).await;
        super::CANCEL_AFTER_QUALITY_CHECKS_FOR_TEST
            .lock()
            .unwrap()
            .insert("dq-cancel-between".to_string());
        let cancel = tokio_util::sync::CancellationToken::new();

        let error = run_tag_cancellable(&config_path, &state_path, "dq-cancel-between", &cancel)
            .await
            .expect_err("an interrupted quality run must not report success");
        assert!(cancel.is_cancelled());
        assert!(error.is::<super::super::run::Interrupted>(), "{error:#}");
        assert_eq!(
            orders_columns(&db).await,
            vec!["id", "name"],
            "no quarantine may start after the cancel"
        );
        let store = StateStore::open(&state_path).unwrap();
        assert_eq!(store.list_runs(1).unwrap().len(), 1);
    }

    /// #1606: a snapshot cancelled before it starts writes nothing to the
    /// warehouse, records the run and returns `Interrupted`.
    #[tokio::test]
    async fn a_cancelled_snapshot_writes_nothing_and_exits_interrupted() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("warehouse.duckdb");
        let config_path = dir.path().join("rocky.toml");
        std::fs::write(
            &config_path,
            format!(
                "[adapter]\ntype = \"duckdb\"\npath = '{}'\n\n\
                 [pipeline.snap]\ntype = \"snapshot\"\nunique_key = [\"id\"]\n\
                 updated_at = \"updated_at\"\n\n\
                 [pipeline.snap.source]\ncatalog = \"\"\nschema = \"main\"\ntable = \"src\"\n\n\
                 [pipeline.snap.target]\nadapter = \"default\"\ncatalog = \"\"\nschema = \"main\"\n\
                 table = \"history\"\n",
                db.display()
            ),
        )
        .unwrap();
        let adapter = DuckDbWarehouseAdapter::open(&db).unwrap();
        adapter
            .execute_statement(
                "CREATE TABLE main.src AS SELECT 1 AS id, TIMESTAMP '2026-01-01' AS updated_at",
            )
            .await
            .unwrap();
        drop(adapter);
        let cfg = rocky_core::config::load_rocky_config(&config_path).unwrap();
        let rocky_core::config::PipelineConfig::Snapshot(pipeline) = &cfg.pipelines["snap"] else {
            panic!("snapshot fixture");
        };
        let state_path = dir.path().join("state.redb");
        let cancel = tokio_util::sync::CancellationToken::new();
        cancel.cancel();

        let error = super::run_snapshot(
            &config_path,
            pipeline,
            &cfg,
            false,
            &state_path,
            "snap-cancel",
            chrono::Utc::now(),
            "test-hash",
            "snap",
            &cancel,
        )
        .await
        .expect_err("a cancelled snapshot must not report success");
        assert!(error.is::<super::super::run::Interrupted>(), "{error:#}");
        let adapter = DuckDbWarehouseAdapter::open(&db).unwrap();
        assert!(
            adapter
                .execute_query("SELECT * FROM main.history")
                .await
                .is_err(),
            "a cancelled snapshot must not bootstrap its target"
        );
        let store = StateStore::open(&state_path).unwrap();
        let runs = store.list_runs(1).unwrap();
        assert_eq!(runs.len(), 1);
        assert_eq!(runs[0].status, rocky_core::state::RunStatus::Failure);
    }

    /// #2065 part 1: `tag` rewrites its own source, so run two reads run
    /// one's label column. Rocky recorded writing it, so run two replaces it
    /// rather than leaving a stale label beside a fresh `_error_not_null_name_1`.
    /// With the state store gone nothing proves ownership, and the run
    /// refuses instead of guessing.
    #[tokio::test]
    async fn tag_twice_replaces_its_own_label_and_refuses_once_ownership_is_lost() {
        let dir = tempfile::tempdir().unwrap();
        let (db, config_path) = tag_fixture(dir.path());
        let state_path = dir.path().join("state.redb");
        let adapter = DuckDbWarehouseAdapter::open(&db).unwrap();
        adapter
            .execute_statement(
                "CREATE TABLE main.orders AS SELECT * FROM (VALUES (1, 'ada'), (2, NULL)) t(id, name)",
            )
            .await
            .unwrap();
        drop(adapter);

        run_tag(&config_path, &state_path).await.expect("run one");
        assert_eq!(
            orders_columns(&db).await,
            vec!["id", "name", "_error_not_null_name"]
        );
        let store = StateStore::open(&state_path).unwrap();
        assert_eq!(
            store
                .get_quarantine_ownership("warehouse.main.orders")
                .unwrap(),
            Some(rocky_core::quarantine::QuarantineOwnership {
                labels: vec!["_error_not_null_name".into()],
                columns: vec!["id".into(), "name".into(), "_error_not_null_name".into()],
            }),
            "run one records the label it wrote, bound to the table's columns"
        );
        drop(store);
        // Between runs the bad row is fixed, so a fresh label is all NULL and
        // a stale one would still say row 2 failed.
        let adapter = DuckDbWarehouseAdapter::open(&db).unwrap();
        adapter
            .execute_statement("UPDATE main.orders SET name = 'bob' WHERE id = 2")
            .await
            .unwrap();
        drop(adapter);

        run_tag(&config_path, &state_path).await.expect("run two");
        assert_eq!(
            orders_columns(&db).await,
            vec!["id", "name", "_error_not_null_name"],
            "run one's label is replaced, not carried beside a second one"
        );
        let adapter = DuckDbWarehouseAdapter::open(&db).unwrap();
        let flagged = adapter
            .execute_query(
                "SELECT COUNT(*) FROM main.orders WHERE _error_not_null_name IS NOT NULL",
            )
            .await
            .unwrap();
        assert_eq!(flagged.rows[0][0].as_str(), Some("0"), "the label is fresh");
        drop(adapter);

        std::fs::remove_file(&state_path).unwrap();
        let error = run_tag(&config_path, &state_path)
            .await
            .expect_err("no record proves the column is Rocky's");
        assert!(format!("{error:#}").contains("failed"), "{error:#}");
        assert_eq!(
            orders_columns(&db).await,
            vec!["id", "name", "_error_not_null_name"],
            "nothing was rewritten"
        );
    }

    /// #2065 part 1: a user's own `_error_<label>` column on a first run is
    /// never overwritten. The run fails before any statement, and the column
    /// keeps its value.
    #[tokio::test]
    async fn tag_refuses_a_users_column_named_like_its_label() {
        let dir = tempfile::tempdir().unwrap();
        let (db, config_path) = tag_fixture(dir.path());
        let state_path = dir.path().join("state.redb");
        let adapter = DuckDbWarehouseAdapter::open(&db).unwrap();
        adapter
            .execute_statement(
                "CREATE TABLE main.orders AS SELECT 2 AS id, NULL::VARCHAR AS name, \
                 'mine' AS _error_not_null_name",
            )
            .await
            .unwrap();
        drop(adapter);

        run_tag(&config_path, &state_path)
            .await
            .expect_err("a user's column is refused");
        assert_eq!(
            orders_columns(&db).await,
            vec!["id", "name", "_error_not_null_name"]
        );
        let adapter = DuckDbWarehouseAdapter::open(&db).unwrap();
        let value = adapter
            .execute_query("SELECT _error_not_null_name FROM main.orders")
            .await
            .unwrap();
        assert_eq!(value.rows[0][0].as_str(), Some("mine"));
        drop(adapter);
        // Refused before any write, so nothing claims the column either.
        let store = StateStore::open(&state_path).unwrap();
        assert_eq!(
            store
                .get_quarantine_ownership("warehouse.main.orders")
                .unwrap(),
            None
        );
    }
}
