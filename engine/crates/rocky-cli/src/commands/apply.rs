//! `rocky apply <plan-id>` — execute a previously-generated plan.
//!
//! Dispatches by `PlanKind`:
//! - `Compact` → `commands::compact::run_compact_apply_in`
//! - `Archive` → `commands::archive::run_archive_apply_in`
//! - `Run` → `commands::run::run` with the `RunPlan` operational metadata
//! - `Replication` → `commands::run::run` against a replication-only project,
//!   after re-discovering source state and asserting it matches the persisted snapshot
//! - `Promote` → `commands::branch::run_promote_apply` with the persisted
//!   per-target SQL statements
//!
//! The `--inline` flag skips plan persistence and executes immediately —
//! this is the path that `rocky run` aliases to so existing callers see no
//! behaviour change.
//!
//! ## Plan payload for Run kind
//!
//! `RunPlan` persists operational metadata (filter, pipeline, partition flags,
//! model list, execution layers) rather than a full `ProjectIr` snapshot.
//! `rocky apply` re-derives `ProjectIr` by calling `commands::run::run` with
//! the same flags — a fast, CPU-only recompile step. Full IR persistence is
//! deferred to a future phase if re-execution from the pinned record without
//! recompile becomes a hard requirement.
//!
//! ## Plan payload for Replication kind (Phase 5b)
//!
//! `ReplicationPlan` persists the canonical `RockyConfig` snapshot plus a
//! sorted source-state snapshot (connectors + tables). Apply re-runs
//! discovery, rebuilds the snapshot with the same canonicalization, and
//! asserts byte-equality against the persisted one — any drift surfaces
//! a clear "source state has drifted since plan was created" error before
//! any SQL is emitted. The successful path delegates to
//! `commands::run::run` with `models_dir = None`, `run_all = false`, and
//! no model filter so the engine's existing replication arm executes.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use anyhow::{Context, Result, bail};
use rocky_core::config::{
    PolicyCapability, PolicyEffect, PolicyPrincipal, PrincipalRef, StateBackend,
};
use rocky_core::policy::{self, ModelAttributes};
use rocky_core::schema::SchemaPattern;
use rocky_core::secret_registry::render_placeholders;
use rocky_core::state::{PolicyDecisionRecord, StateStore};
use tracing::warn;

use crate::commands::parse_filter;
use crate::output::{
    AuditEvent, AuditEventKind, BranchPromoteOutput, PromotePlan, ReplicationConnectorSnapshot,
    ReplicationPlan, RunPlan,
};
use crate::plan_store::{PersistedPlan, PlanKind, read_plan};

use super::archive::run_archive_apply_in;
use super::compact::run_compact_apply_in;

/// How an apply sets `[run] tests_on_run` for the run it executes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ApplyTests {
    /// Keep the project's `[run] tests_on_run`. Plain `rocky apply`.
    FromConfig,
    /// The apply step of `rocky fulfill`. The loop observes the applied model
    /// itself and routes a red to repair, so the apply must not fail on a
    /// declared-test red. A project that enforces tests gets `report`: the
    /// tests run and are recorded, and never fail the model. A project that
    /// sets `off` or `report` gets `off`, so the loop issues no test query
    /// the project did not ask to enforce.
    FulfillLoop,
}

impl ApplyTests {
    /// The `--tests` overlay for the applied run, from the project's
    /// configured mode. `None` keeps the config value.
    pub(crate) fn resolve(
        self,
        configured: rocky_core::config::TestsOnRun,
    ) -> Option<rocky_core::config::TestsOnRun> {
        use rocky_core::config::TestsOnRun;
        match self {
            Self::FromConfig => None,
            Self::FulfillLoop => Some(match configured {
                TestsOnRun::Enforce => TestsOnRun::Report,
                TestsOnRun::Off | TestsOnRun::Report => TestsOnRun::Off,
            }),
        }
    }
}

/// Execute `rocky apply <plan-id>`.
///
/// Reads the plan from `.rocky/plans/<plan_id>.json`, dispatches by kind,
/// and emits an `ApplyOutput` envelope wrapping the inner result.
///
/// `state_path` is the already-resolved state-file path threaded from
/// `main.rs` — it is namespace-aware (`resolve_state_path_ns`), so
/// `rocky --state-namespace <ns> apply <plan>` opens the namespaced state
/// file rather than re-resolving the global one. This keeps the canonical
/// `rocky plan` → `rocky apply` workflow consistent with `rocky run`, whose
/// inline apply already receives the same path.
pub async fn run_apply(
    config_path: &Path,
    plan_id: &str,
    state_path: &Path,
    runtime_principal: PolicyPrincipal,
    actor: &PrincipalRef,
    expect_spec_digest: Option<&str>,
    output_json: bool,
) -> Result<()> {
    let cwd = std::env::current_dir().context("failed to get current working directory")?;
    run_apply_in(
        &cwd,
        config_path,
        plan_id,
        state_path,
        runtime_principal,
        actor,
        expect_spec_digest,
        output_json,
    )
    .await
}

/// Inner implementation — takes an explicit `root` for the plans directory so
/// tests can pass a temp dir without touching the process-global cwd.
///
/// `runtime_principal` is the apply-time identity (`ROCKY_PRINCIPAL` resolved by
/// the CLI) — the enforcement source. Each per-kind seam combines it
/// most-restrictively with the plan's kind-forced principal (see
/// [`PersistedPlan::enforcement_principal`]); the plan's stored `principal`
/// field is never trusted for a gate decision.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn run_apply_in(
    root: &Path,
    config_path: &Path,
    plan_id: &str,
    state_path: &Path,
    runtime_principal: PolicyPrincipal,
    actor: &PrincipalRef,
    expect_spec_digest: Option<&str>,
    output_json: bool,
) -> Result<()> {
    run_apply_core_in(
        root,
        config_path,
        plan_id,
        state_path,
        runtime_principal,
        actor,
        expect_spec_digest,
        output_json,
        // Plain `rocky apply` keeps `[run] tests_on_run`.
        ApplyTests::FromConfig,
    )
    .await
    .map(|_| ())
}

/// The typed apply core behind [`run_apply_in`]: the same dispatch,
/// returning the [`ApplyOutcome`] instead of discarding it. The CLI
/// wrapper drops the value (byte-identical behavior); the fulfillment
/// façade consumes it, because a resumed apply deflected as
/// `skipped_in_flight` returns `Ok` here and would otherwise be
/// mis-journaled as `applied`.
///
/// `tests` says how the run that a run plan or an AI-authored plan executes
/// sets `[run] tests_on_run` (see [`ApplyTests`]). The other plan kinds
/// ignore it. It is a runtime overlay, not config, so it does not change the
/// plan's execution fingerprint.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn run_apply_core_in(
    root: &Path,
    config_path: &Path,
    plan_id: &str,
    state_path: &Path,
    runtime_principal: PolicyPrincipal,
    actor: &PrincipalRef,
    expect_spec_digest: Option<&str>,
    output_json: bool,
    tests: ApplyTests,
) -> Result<ApplyOutcome> {
    // One resolution of the config path for every gate and check below: the
    // policy gate and the models check read the same file. `Path::join`
    // keeps an absolute path, and the CLI passes the absolute cwd as `root`,
    // so a CLI apply resolves exactly as before.
    let config_path = &root.join(config_path);
    // A run plan can sync or write policy state before it delegates to run().
    // The binary checks this too; keep the direct apply API fail-fast.
    crate::pipes::PipesEmitter::validate_requested()?;
    let plan =
        read_plan(root, plan_id).with_context(|| format!("failed to read plan '{plan_id}'"))?;

    // The product-identity equality gate runs HERE — the one seam every
    // `rocky apply` dispatch crosses — before any per-kind gate arm (policy
    // `Allow` / `NotConfigured` included), so no gate outcome can bypass it.
    enforce_spec_digest_expectation(&plan, plan_id, expect_spec_digest)?;

    // Every arm is boxed. A debug build gives this future's poll a stack slot
    // for each inline child, which overflows a 2 MiB thread (#2996).
    match plan.kind {
        PlanKind::Compact => {
            // Delegate to the compact apply path. It emits its own output
            // directly; we don't need to re-wrap it for compat. The apply-time
            // principal + state path are threaded so the sink gates under
            // `PolicyCapability::Apply` exactly like the sibling kinds.
            Box::pin(run_compact_apply_in(
                root,
                config_path,
                plan_id,
                state_path,
                runtime_principal,
                actor,
                output_json,
            ))
            .await
            .map(|()| ApplyOutcome::Applied { run_id: None })
        }
        PlanKind::Archive => {
            // Archive deletes rows and then vacuums with no retention window,
            // which cannot be undone. A job the HTTP API started (it sets
            // `ROCKY_SESSION_SOURCE=http_api`) never runs it: the route refuses
            // an archive plan first, and this refuses it again in the child so
            // a plan that reached the child by another path still stops here.
            if super::run_audit::detect_session_source()
                == rocky_core::state::SessionSource::HttpApi
            {
                bail!(
                    "[archive-apply-terminal-only] archive plan '{plan_id}' is not applied over \
                     the HTTP API: it deletes rows and vacuums with no retention window. Apply \
                     it in a terminal with `rocky apply {plan_id}`."
                );
            }
            // Delegate to the archive apply path (destructive: DELETE + VACUUM),
            // gated at the sink under `PolicyCapability::Apply`.
            Box::pin(run_archive_apply_in(
                root,
                config_path,
                plan_id,
                state_path,
                runtime_principal,
                actor,
                output_json,
            ))
            .await
            .map(|()| ApplyOutcome::Applied { run_id: None })
        }
        PlanKind::Run => {
            Box::pin(run_apply_run_plan(
                root,
                config_path,
                plan_id,
                state_path,
                runtime_principal,
                actor,
                output_json,
                tests,
            ))
            .await
        }
        PlanKind::Replication => {
            Box::pin(run_apply_replication_plan(
                root,
                config_path,
                plan_id,
                state_path,
                runtime_principal,
                actor,
                output_json,
            ))
            .await
        }
        PlanKind::Promote => Box::pin(run_apply_promote_plan(
            root,
            config_path,
            plan_id,
            state_path,
            runtime_principal,
            actor,
            output_json,
        ))
        .await
        .map(|()| ApplyOutcome::Applied { run_id: None }),
        PlanKind::AiAuthored => {
            Box::pin(run_apply_ai_authored_plan(
                root,
                config_path,
                plan_id,
                state_path,
                runtime_principal,
                actor,
                output_json,
                tests,
            ))
            .await
        }
        PlanKind::Backfill => {
            Box::pin(run_apply_backfill_plan(
                root,
                config_path,
                plan_id,
                state_path,
                runtime_principal,
                actor,
                output_json,
            ))
            .await
        }
        PlanKind::Gc => Box::pin(super::gc::run_gc_apply_in(
            root,
            config_path,
            plan_id,
            state_path,
            runtime_principal,
            actor,
            output_json,
        ))
        .await
        .map(|()| ApplyOutcome::Applied { run_id: None }),
        PlanKind::Restore => Box::pin(super::restore::run_restore_apply_in(
            root,
            config_path,
            plan_id,
            state_path,
            runtime_principal,
            actor,
            output_json,
        ))
        .await
        .map(|()| ApplyOutcome::Applied { run_id: None }),
    }
}

/// How a persisted plan's raw payload binds (or fails to bind) to a product.
///
/// Produced by [`classify_product_binding`] from the raw payload JSON — never
/// from a typed deserialize, which would silently discard the keys.
enum ProductBinding<'a> {
    /// Neither `product_id` nor `spec_digest` appears in the payload.
    Unbound,
    /// Both keys are present as non-empty strings.
    Bound {
        product_id: &'a str,
        spec_digest: &'a str,
    },
}

/// Classify the product-identity keys on a raw plan payload, fail-closed.
///
/// The pair is valid in exactly two shapes: BOTH `product_id` and
/// `spec_digest` present as JSON strings that are non-empty after trimming,
/// or NEITHER key present. Every other shape — a lone key, an empty or
/// whitespace-only string, a non-string value (`null` and numbers included) —
/// is a malformed binding and refuses with an error, regardless of any
/// `--expect-spec-digest` flag: `propose` can never write those shapes (it
/// trims before its non-empty check), so they are hand-authored or tampered
/// by definition, and a gate that projects them through `as_str()` would
/// silently collapse them to "absent" and execute ungated.
fn classify_product_binding<'a>(
    payload: &'a serde_json::Value,
    plan_id: &str,
) -> Result<ProductBinding<'a>> {
    let malformed = |detail: &str| -> anyhow::Error {
        anyhow::anyhow!(
            "plan '{plan_id}' carries a malformed product binding: {detail}. A product-bound \
             plan must carry BOTH `product_id` and `spec_digest` as non-empty strings (or \
             neither). This shape cannot come from `propose` — re-propose the plan through \
             the governed chain instead of applying a hand-authored payload."
        )
    };
    let product = payload.get("product_id");
    let digest = payload.get("spec_digest");
    match (product, digest) {
        (None, None) => Ok(ProductBinding::Unbound),
        (Some(product), Some(digest)) => match (product.as_str(), digest.as_str()) {
            (Some(product_id), Some(spec_digest)) => {
                // Trimmed emptiness, mirroring `propose`'s validation: a
                // whitespace-only value is not an identity, and `propose`
                // refuses to write one — so a payload carrying it is
                // hand-authored by definition and refuses here even when a
                // matching whitespace `--expect-spec-digest` is passed
                // (FF-WP1 fix round 2, item 3).
                if product_id.trim().is_empty() {
                    return Err(malformed("`product_id` is empty or whitespace-only"));
                }
                if spec_digest.trim().is_empty() {
                    return Err(malformed("`spec_digest` is empty or whitespace-only"));
                }
                Ok(ProductBinding::Bound {
                    product_id,
                    spec_digest,
                })
            }
            (None, _) => Err(malformed("`product_id` is not a JSON string")),
            (_, None) => Err(malformed("`spec_digest` is not a JSON string")),
        },
        (Some(_), None) => Err(malformed("`product_id` is present without `spec_digest`")),
        (None, Some(_)) => Err(malformed("`spec_digest` is present without `product_id`")),
    }
}

/// FF-WP1 ⟦RTL-4⟧ — `rocky apply --expect-spec-digest`, fail-closed both ways.
///
/// Reads the product-identity keys straight off the raw payload JSON (never a
/// typed deserialize), so the gate covers every plan kind and hand-authored
/// payloads alike:
///
/// - Malformed binding (a lone key, an empty string, a non-string value) →
///   **refuse**, regardless of flags — see [`classify_product_binding`].
/// - Plan is product-bound + no flag → **refuse**: a product-bound plan
///   cannot be applied by a bare `rocky apply` — the runtime's expectation
///   must be stated.
/// - Flag given + payload carries no binding → **refuse**: the caller
///   expected a product binding this plan does not carry.
/// - Flag given + digests differ → **refuse**, naming both digests.
/// - No product keys + no flag → today's behavior, untouched.
///
/// The comparison is equality over opaque strings; the engine never parses
/// spec content. Honesty note: this proves *caller expectation == plan
/// payload* — it cannot prove the spec file on disk still holds those bytes
/// (that is the runtime's snapshot linearization).
///
/// Boundary: the standalone `rocky compact apply` / `rocky archive apply` /
/// `rocky branch promote --plan` verbs do not cross this seam; they refuse
/// ANY payload carrying product keys via
/// [`refuse_product_bound_alias_apply`] and direct callers here.
fn enforce_spec_digest_expectation(
    plan: &PersistedPlan,
    plan_id: &str,
    expect_spec_digest: Option<&str>,
) -> Result<()> {
    // Malformed half-bindings refuse FIRST, before the flag is even looked
    // at — a matching flag must never launder a payload `propose` could not
    // have written.
    let binding = classify_product_binding(&plan.payload, plan_id)?;
    match (expect_spec_digest, binding) {
        (
            None,
            ProductBinding::Bound {
                product_id,
                spec_digest,
            },
        ) => bail!(
            "plan '{plan_id}' is product-bound (product '{product_id}'): its payload carries \
             spec digest '{spec_digest}', so a bare `rocky apply` is refused. Pass \
             `rocky apply {plan_id} --expect-spec-digest <digest>` with the digest of the \
             approved spec you intend to fulfil.",
        ),
        (None, ProductBinding::Unbound) => Ok(()),
        (Some(_), ProductBinding::Unbound) => bail!(
            "--expect-spec-digest was given, but plan '{plan_id}' carries no spec_digest in \
             its payload. The caller expected a product-bound plan; this one is not. Verify \
             the plan id, or drop the flag only if applying a non-product plan is intended."
        ),
        (Some(expected), ProductBinding::Bound { spec_digest, .. }) if expected != spec_digest => {
            bail!(
                "spec digest mismatch for plan '{plan_id}': the plan was authored against \
                 '{spec_digest}' but the applier expected '{expected}'. The approved spec has \
                 moved since this plan was proposed — re-propose against the current approved \
                 spec instead of applying a stale plan."
            )
        }
        (Some(_), ProductBinding::Bound { .. }) => Ok(()),
    }
}

/// FF-WP1 alias gate — persisted-plan verbs that bypass [`run_apply_in`].
///
/// `rocky compact apply`, `rocky archive apply`, and `rocky branch promote
/// --plan` execute persisted plans WITHOUT crossing the
/// [`enforce_spec_digest_expectation`] seam above, and their typed payload
/// deserializations do not deny unknown fields — so a correctly rehashed
/// payload carrying `product_id` / `spec_digest` would pass integrity, have
/// the binding silently DROPPED by the typed deserialize, and execute under
/// an Allow / NotConfigured policy. This helper reads the keys off the RAW
/// persisted payload BEFORE any typed deserialization and refuses when either
/// is present — in any shape, well-formed or malformed. The aliases
/// deliberately grow no `--expect-spec-digest` of their own: canonical
/// `rocky apply` is the one seam that enforces the product expectation, so
/// product-bound plans are directed there.
pub(crate) fn refuse_product_bound_alias_apply(
    plan: &PersistedPlan,
    plan_id: &str,
    alias_verb: &str,
) -> Result<()> {
    let present: Vec<&str> = ["product_id", "spec_digest"]
        .into_iter()
        .filter(|key| plan.payload.get(key).is_some())
        .collect();
    if present.is_empty() {
        return Ok(());
    }
    bail!(
        "plan '{plan_id}' carries the product-identity field{plural} {fields} in its payload, \
         and `{alias_verb}` does not enforce the product-identity gate. Apply it through \
         canonical `rocky apply {plan_id} --expect-spec-digest <digest>` instead, with the \
         digest of the approved spec you intend to fulfil.",
        plural = if present.len() == 1 { "" } else { "s" },
        fields = present
            .iter()
            .map(|k| format!("`{k}`"))
            .collect::<Vec<_>>()
            .join(" + "),
    )
}

/// Apply a `PlanKind::Run` plan by re-executing `commands::run::run` with
/// the persisted operational metadata.
///
/// The full flag surface of `rocky run` is replayed from the persisted
/// `RunPlan` payload — partitioning, shadow / branch routing, governance
/// override, resume, idempotency key, and the `--dag` mode. Flags whose
/// semantics depend on state at apply time (`--missing`,
/// `--resume-latest`) are passed through as booleans; the actual state-store
/// lookup happens inside `commands::run::run`.
#[allow(clippy::too_many_arguments)]
async fn run_apply_run_plan(
    root: &Path,
    config_path: &Path,
    plan_id: &str,
    state_path: &Path,
    runtime_principal: PolicyPrincipal,
    actor: &rocky_core::config::PrincipalRef,
    output_json: bool,
    tests: ApplyTests,
) -> Result<ApplyOutcome> {
    let plan =
        read_plan(root, plan_id).with_context(|| format!("failed to read run plan '{plan_id}'"))?;

    if plan.kind != PlanKind::Run {
        bail!(
            "plan '{plan_id}' is a {} plan, not a run plan. \
             Use `rocky {} apply {plan_id}` instead.",
            plan.kind,
            plan.kind,
        );
    }

    let run_plan: RunPlan = serde_json::from_value(plan.payload.clone())
        .context("failed to deserialize run plan payload")?;

    if super::review::plan_is_reviewable(&plan) {
        require_reviewable_plan_fingerprint(&plan, plan_id)?;
    }

    validate_run_plan_execution_shape(plan_id, &run_plan)?;

    // policy seam 2: an agent running `rocky apply` (`ROCKY_PRINCIPAL=agent`) is
    // gated as agent; a human applier resolves to human (humans are ungated in
    // v0). Enforcement uses the apply-time runtime principal, not the plan's
    // stored (tamperable) field. Absent `[policy]` this is a no-op.
    // THE single fingerprinted config snapshot for this apply (#1120): the
    // replication-only check, the pre-gate sync decision, the policy gate,
    // `execute_run_plan`'s preflight/seam reads, AND `run()`'s execution all
    // read THIS instance, so a `rocky.toml` swap timed anywhere between the
    // gate and execution cannot redirect what runs.
    //
    // Deliberate behavior delta: this load is HARD (formerly a `.ok()`
    // soft-load) — an unloadable config now fails the apply at the gate
    // instead of failing later inside `run()`'s own load. A config that will
    // not load could never execute anyway; failing here keeps the gate and
    // the executor reading one snapshot.
    let loaded = std::sync::Arc::new(
        rocky_core::config::load_rocky_config_fingerprinted(config_path).with_context(|| {
            format!(
                "refusing to apply plan '{plan_id}': failed to load config from {}",
                config_path.display()
            )
        })?,
    );
    preflight_run_plan_shadow_support(&loaded.config, &run_plan)?;
    // #2239: before the ledger sync, the policy gate, or any decision row.
    refuse_governed_dag_apply(&plan, plan_id, &run_plan, runtime_principal)?;
    verify_reviewed_dag_scope(&plan, plan_id, &loaded.config, config_path, &run_plan)?;
    let target_dialects = &super::compile::target_dialects(Some(&loaded.config), config_path);
    let (models_dir, models_glob) =
        run_model_selection_at(&loaded.config, root, config_path, &run_plan)?;
    let principal = plan.enforcement_principal(runtime_principal);
    let groups = run_plan_gate_groups(
        &loaded.config,
        &plan,
        &run_plan,
        root,
        config_path,
        &models_dir,
        models_glob.as_deref(),
        target_dialects,
    )?;
    let RunPlanGate {
        gate,
        touched,
        modelless,
        groups,
    } = evaluate_run_plan_gate(
        &loaded.config,
        groups,
        plan_id,
        principal,
        actor,
        state_path,
        target_dialects,
    )
    .await?;
    apply_policy_gate(root, plan_id, gate)?;
    verify_plan_models_before_execution(
        &plan,
        plan_id,
        &loaded.config,
        config_path,
        root,
        &run_plan,
        modelless,
        principal,
    )?;

    // Resolve the post-apply verification checks *before* the run plan is moved
    // into execution (the run plan owns the models_dir the resolver reads).
    let verify_checks = run_plan_verify_after(
        loaded.config.policy.as_ref(),
        principal,
        &groups,
        target_dialects,
    );
    refuse_dag_verify_after(plan_id, &run_plan, &verify_checks)?;

    // Finding 3 (pre-run half): the plain rule decision the gate just recorded
    // must survive `run`'s start-download, which REPLACES the local ledger from
    // remote. Commit it to remote NOW so `run`'s download pulls it back —
    // otherwise the budget-burn PAIR (rule decision + verify-after custody)
    // never both reach remote and a failed apply doesn't burn the budget. Only
    // when a verify-after requirement exists (the budget-relevant case). The
    // seam re-evaluates the gate on the fresh winner (#1242).
    if !verify_checks.is_empty() {
        commit_governed_rule_decision(
            &loaded.config,
            root,
            plan_id,
            principal,
            actor,
            &touched,
            &models_dir,
            models_glob.as_deref(),
            target_dialects,
            state_path,
        )
        .await?;
    }

    // One unique id for this apply's run, threaded into execution and into the
    // post-apply gate so the gate reads exactly this run, not "latest".
    let apply_run_id = new_apply_run_id();
    // Governance context — only for an AGENT apply (humans are ungated in v0, so
    // their apply behaviour stays byte-identical). Carries the plan-authorized
    // models fingerprint for the in-run TOCTOU reject and the identity for the
    // post-discovery replication gate.
    let governed = governed_run_context(
        &plan,
        principal,
        actor,
        plan_id,
        root,
        config_path,
        !run_plan.models.is_empty(),
    );
    let run_models_dir = run_models_dir(root, &run_plan, &models_dir, models_glob.as_deref());
    let termination = Box::pin(execute_run_plan(
        config_path,
        std::sync::Arc::clone(&loaded),
        plan_id,
        run_plan,
        run_models_dir,
        state_path,
        output_json,
        &apply_run_id,
        governed.as_ref(),
        actor,
        tests,
    ))
    .await;
    let termination = match termination {
        Err(e) if is_lost_run_record(&e) => {
            return Err(verify_after_despite_lost_record(
                e,
                finish_apply_verify_after(
                    plan_id,
                    principal,
                    actor,
                    verify_checks,
                    &apply_run_id,
                    state_path,
                    &loaded.config,
                    governed.as_ref(),
                ),
            )
            .await);
        }
        other => other?,
    };
    finish_apply_verify_after(
        plan_id,
        principal,
        actor,
        verify_checks,
        &apply_run_id,
        state_path,
        &loaded.config,
        governed.as_ref(),
    )
    .await?;
    Ok(apply_outcome_for(termination, &apply_run_id))
}

/// Refuse a persisted shadow request against the current pipeline before
/// policy synchronization or decision rows touch the state store. Branch
/// lookup needs the store too, so this uses only the branch name here.
fn preflight_run_plan_shadow_support(
    config: &rocky_core::config::RockyConfig,
    run_plan: &RunPlan,
) -> Result<()> {
    if run_plan.branch.is_none() && !run_plan.shadow {
        return Ok(());
    }
    let shadow = rocky_core::shadow::ShadowConfig {
        suffix: run_plan
            .shadow_suffix
            .clone()
            .unwrap_or_else(|| "_rocky_shadow".to_string()),
        schema_override: run_plan.shadow_schema.clone(),
        cleanup_after: run_plan.branch.is_none(),
        branch: run_plan.branch.clone(),
    };
    crate::commands::run::require_shadow_support_for_config(
        config,
        run_plan.pipeline.as_deref(),
        run_plan.model.as_deref(),
        &shadow,
    )
}

/// Reject contradictory persisted run flags before an apply reads config or
/// state. Plan-time validation prevents newly-created plans from carrying this
/// shape, but plans written by an older binary still need an execution-time
/// defence (#1173).
fn validate_run_plan_execution_shape(plan_id: &str, run_plan: &RunPlan) -> Result<()> {
    // `--model` is a one-model, no-replication run; the flag-light DAG runner
    // executes every configured pipeline and does not consume that selector.
    // Letting DAG precedence win would silently widen the authorized scope.
    if run_plan.dag && run_plan.model.is_some() {
        bail!(
            "plan '{plan_id}' sets both a model selector and --dag; the DAG runner ignores \
             the model selector. Re-plan without --dag."
        );
    }
    // Same shape for resume (#1543 follow-up): the `run_plan.dag` arm below
    // does not replay `resume` / `resume_latest` into its sub-runs, so a plan
    // carrying both applied as a FRESH run of every pipeline and reported
    // success. `rocky plan` now rejects the combination at parse time; this
    // check is what covers a plan written by an older binary, which is on-disk
    // JSON the gc apply path already treats as possibly hand-authored.
    // Both resume selectors at once. `resolve_resume_progress` in `run.rs`
    // checks `resume_latest` FIRST, so a plan carrying both silently discards
    // the run id the operator named and recovers a different run. `rocky run`
    // and `rocky plan` now reject the pair at parse time; this covers the
    // persisted shape, same as the `--dag` pair below.
    if run_plan.resume.is_some() && run_plan.resume_latest {
        bail!(
            "plan '{plan_id}' sets both --resume and --resume-latest; only one run can be \
             resumed and --resume-latest would win, discarding the named run id. Re-plan with \
             exactly one of them."
        );
    }
    if run_plan.dag && (run_plan.resume.is_some() || run_plan.resume_latest) {
        bail!(
            "plan '{plan_id}' sets both a resume flag and --dag; the DAG runner ignores \
             the resume flag and would rebuild every pipeline from scratch. Re-plan without \
             --dag to resume a replication run."
        );
    }
    // Same shape for the flags the DAG runner does not apply (#3040). A plan
    // written by an older binary can still carry them; refusing here is what
    // stops apply from widening that plan to every pipeline.
    let dropped = [
        (
            run_plan.filter.is_some(),
            "--filter",
            "the DAG runner ignores the filter and would materialize every source",
        ),
        (
            run_plan.pipeline.is_some(),
            "--pipeline",
            "the DAG runner ignores the pipeline selector and would run every pipeline",
        ),
        (
            run_plan.idempotency_key.is_some(),
            "--idempotency-key",
            "the DAG runner ignores the key, so a retry would not dedup",
        ),
        (
            run_plan.governance_override.is_some(),
            "--governance-override",
            "the DAG runner ignores the override",
        ),
        (
            run_plan.models_dir.is_some(),
            "--models",
            "the DAG runner reads each pipeline's own models directory, not the one the plan names",
        ),
        (
            run_plan.env.is_some(),
            "--env",
            "a DAG sub-run reconciles no masks, so [mask.<env>] would not be applied",
        ),
        (
            run_plan.run_all,
            "--all",
            "every DAG sub-run sets run_all to false, so the model leg would not run",
        ),
    ];
    if run_plan.dag
        && let Some((_, flag, why)) = dropped.iter().find(|(set, _, _)| *set)
    {
        bail!(
            "plan '{plan_id}' sets both {flag} and --dag; {why}. To run the whole DAG, re-plan \
             with --dag and without {flag}. To keep {flag}, re-plan without --dag."
        );
    }
    Ok(())
}

/// Complete the post-run half of a governed apply for every plan shape that
/// delegates to `commands::run::run`.
///
/// Replication targets do not exist until discovery runs, so their winning
/// policy rules (including `verify_after`) are captured by the in-run gate and
/// joined here with any checks resolved before execution. Keeping that join,
/// custody decision, and remote upload in one helper prevents a plan-kind arm
/// from accepting replication requirements without actually enforcing them.
#[allow(clippy::too_many_arguments)]
async fn finish_apply_verify_after(
    plan_id: &str,
    principal: PolicyPrincipal,
    actor: &PrincipalRef,
    mut verify_checks: Vec<String>,
    apply_run_id: &str,
    state_path: &Path,
    cfg: &rocky_core::config::RockyConfig,
    governed: Option<&GovernedRunContext<'_>>,
) -> Result<()> {
    if let Some(ctx) = governed {
        verify_checks.extend(ctx.replication_verify_after()?);
        verify_checks.sort();
        verify_checks.dedup();
    }

    if remote_ledger_config(Some(cfg)).is_none() {
        // Local backend: the on-disk file IS the state.
        return run_verify_after(
            plan_id,
            principal,
            actor,
            &verify_checks,
            apply_run_id,
            state_path,
        );
    }
    if verify_checks.is_empty() {
        return Ok(());
    }
    // Finding 3 (post-verify half): the verify-after custody row lands AFTER
    // `run`'s end-upload. Commit it to remote fail-closed even when
    // verification failed, then propagate the verification result. The
    // verdict is computed ONCE from this apply's own run record; the seam
    // replays the constructed row verbatim on the winner (#1242).
    let verdict = {
        let store = open_ledger_with_retry(state_path)
            .with_context(|| format!("failed to open state store at {}", state_path.display()))?;
        evaluate_verify_after(
            &store,
            plan_id,
            principal,
            actor,
            &verify_checks,
            apply_run_id,
        )?
    };
    commit_verify_after_custody(Some(cfg), state_path, &verdict.record).await?;
    verdict.into_result(plan_id, &verify_checks)
}

/// Whether `e` is a run that succeeded but whose record did not land (#1884).
fn is_lost_run_record(e: &anyhow::Error) -> bool {
    e.downcast_ref::<crate::commands::run::RunRecordNotPersisted>()
        .is_some()
}

/// Run the `verify_after` custody step for a run that succeeded but lost its
/// record (#1884), then return the run's error.
///
/// The run fails non-zero, but its custody row must still land. With no run
/// record the gate fails closed and writes a `Deny` row, and that row is what
/// burns the agent's autonomy budget. Skipping it would let repeated
/// lost-record applies never use up the budget. The returned error stays a
/// [`crate::commands::run::RunRecordNotPersisted`] for `downcast_ref`.
async fn verify_after_despite_lost_record(
    e: anyhow::Error,
    finish: impl std::future::Future<Output = Result<()>>,
) -> anyhow::Error {
    match finish.await {
        Ok(()) => e,
        Err(verify) => e.context(format!("{verify:#}")),
    }
}

/// Build the [`GovernedRunContext`] for a two-step apply — `Some` only for an
/// AGENT principal (a human apply is ungated in v0 and stays byte-identical).
fn governed_run_context<'a>(
    plan: &PersistedPlan,
    principal: PolicyPrincipal,
    actor: &PrincipalRef,
    plan_id: &'a str,
    root: &'a Path,
    config_path: &'a Path,
    // `!run_plan.models.is_empty()` — the plan reviewed a non-empty model set
    // (finding #2, threaded to the executor fail-closed legs).
    expects_models: bool,
) -> Option<GovernedRunContext<'a>> {
    if principal != PolicyPrincipal::Agent {
        return None;
    }
    let embedded = plan.embedded_capabilities();
    Some(GovernedRunContext {
        principal,
        actor: actor.clone(),
        plan_id,
        root,
        config_path,
        expects_models,
        expected_ir_fingerprint: embedded.models_fingerprint,
        expected_config_identity: embedded.config_identity,
        // A `fingerprint_version >= 1` plan is a NEW plan this binary wrote and
        // MUST carry the exec fingerprint + routing identity; version 0 is
        // genuinely legacy (skip). This is DELIBERATELY `>= 1`, NOT
        // `>= CURRENT_FINGERPRINT_VERSION`: gating on CURRENT (now 2) would make
        // v1 plans stop requiring the fingerprint/routing identity — a regression
        // (finding #2). The v2-only source-snapshot requirement is a SEPARATE
        // preflight (`preflight_snapshot`), not folded into this flag.
        require_fingerprint: embedded.fingerprint_version >= 1,
        reviewed_source_schemas: embedded.reviewed_source_schemas,
        described_source_schemas: embedded.described_source_schemas,
        reviewed_first_run_fills: embedded.first_run_fills,
        replication_verify_after: Mutex::new(BTreeSet::new()),
    })
}

/// The resolved pipeline is a **Replication** pipeline. Any resolution failure ⇒
/// `false` — the fail-safe for both consumers: the mask omits (harmless, apply
/// never checks the gate on a non-reaching path), and the execution-shape
/// carve-outs below default to STRICT (a non-replication plan is never
/// replication-only, so it keeps full policy gating + the snapshot requirement).
/// Uses the SAME `registry::resolve_pipeline` `commands::run::run` uses at apply.
pub(crate) fn pipeline_is_replication(
    cfg: &rocky_core::config::RockyConfig,
    pipeline_name: Option<&str>,
) -> bool {
    crate::registry::resolve_pipeline(cfg, pipeline_name)
        .map(|(_, p)| matches!(p, rocky_core::config::PipelineConfig::Replication(_)))
        .unwrap_or(false)
}

/// The writes of a governed `Run` plan whose pipeline executes NO compiled
/// models but still mutates the warehouse (#2290): a snapshot (its history
/// table), a load (its target) and a quality pipeline with row quarantine on
/// (the tables the quarantine mode writes beside the checked tables).
///
/// Returns `None` for replication, transformation and any pipeline that does
/// not resolve: those keep the model path (and stay strict on a failure).
/// Otherwise returns the table names the gate must name, plus the meaning of
/// an empty set.
///
/// A name is the **bare table name**, the same form the in-run replication
/// gate (`gate_replication_targets`) uses for a replication target, so one
/// `models = [...]` rule form covers every pipeline's writes. Where the table
/// is known only at run time (a load that names no `table` loads one table per
/// file; a quality entry with no `table` checks the whole schema) the name is
/// `catalog.schema` instead. A quarantined quality table names what its mode
/// writes: `split` the `<table><suffix_valid>` and `<table><suffix_quarantine>`
/// tables plus its `_quarantine_labels_` working table, `drop` only the first, `tag` the table itself (rewritten in place).
/// Every listed table is named, even one with no quarantinable assertion that
/// the run would leave alone: that over-gates, which is the safe direction.
/// A quality pipeline with quarantine on but no listed tables has an unknown
/// write set, so it is [`EmptyTouched::Refuse`]. A quality pipeline without
/// quarantine only reads (its run record is state, not a warehouse write), so
/// its empty set is a genuine [`EmptyTouched::NoOp`].
pub(crate) fn modelless_pipeline_writes(
    cfg: &rocky_core::config::RockyConfig,
    pipeline_name: Option<&str>,
) -> Option<(BTreeSet<String>, EmptyTouched)> {
    use rocky_core::config::{PipelineConfig, QuarantineMode};
    let (_, pipeline) = crate::registry::resolve_pipeline(cfg, pipeline_name).ok()?;
    match pipeline {
        PipelineConfig::Snapshot(s) => Some((
            BTreeSet::from([s.target.table.clone()]),
            EmptyTouched::Refuse,
        )),
        PipelineConfig::Load(l) => {
            let mut tables = BTreeSet::new();
            match &l.target.table {
                Some(table) => {
                    tables.insert(table.clone());
                    // A contract-gated load stages into this table first
                    // (`load_with_contract_gate`), so it is a real write.
                    tables.insert(format!("{table}{}", crate::commands::load::STAGING_SUFFIX));
                }
                None => {
                    tables.insert(format!("{}.{}", l.target.catalog, l.target.schema));
                }
            }
            Some((tables, EmptyTouched::Refuse))
        }
        PipelineConfig::Quality(q) => {
            let Some(quarantine) = q.checks.quarantine.as_ref().filter(|c| c.enabled) else {
                return Some((BTreeSet::new(), EmptyTouched::NoOp));
            };
            let mut tables = BTreeSet::new();
            if matches!(quarantine.mode, QuarantineMode::Split) {
                // `split` creates a label table in the source's schema,
                // `_quarantine_labels_<random token>`. The token is drawn at
                // run time, so the prefix is the name a `models` glob can
                // match.
                tables.insert(rocky_core::quarantine::SPLIT_TABLE_PREFIX.to_string());
            }
            for t in &q.tables {
                let Some(table) = &t.table else {
                    tables.insert(format!("{}.{}", t.catalog, t.schema));
                    continue;
                };
                match quarantine.mode {
                    QuarantineMode::Split => {
                        tables.insert(format!("{table}{}", quarantine.suffix_valid));
                        tables.insert(format!("{table}{}", quarantine.suffix_quarantine));
                    }
                    QuarantineMode::Drop => {
                        tables.insert(format!("{table}{}", quarantine.suffix_valid));
                    }
                    QuarantineMode::Tag => {
                        tables.insert(table.clone());
                    }
                }
            }
            Some((tables, EmptyTouched::Refuse))
        }
        PipelineConfig::Replication(_) | PipelineConfig::Transformation(_) => None,
    }
}

/// Fold [`modelless_pipeline_writes`] into a gate's inputs. Returns the
/// `touched` set (each write named under the bare `apply` verb; no model
/// compile, since such a pipeline's run arm never executes a model) and the
/// meaning of an empty set.
fn modelless_gate_inputs(
    cfg: &rocky_core::config::RockyConfig,
    run_plan: &RunPlan,
    plan: &PersistedPlan,
) -> Option<(BTreeMap<String, PolicyCapability>, EmptyTouched)> {
    let (writes, empty_touched) = modelless_pipeline_writes(cfg, run_plan.pipeline.as_deref())?;
    let mut touched = touched_models_for_run(plan, &[]);
    for table in &writes {
        touched
            .entry(table.clone())
            .or_insert(PolicyCapability::Apply);
    }
    Some((touched, empty_touched))
}

/// A governed `Run` plan that, at apply, executes NO compiled models — a
/// Replication pipeline with no `--all`, no `--models`, and no `--model` (its
/// model leg at `run.rs`'s `run_all || models_dir.is_some()` is never entered,
/// and it is not the `--model` path). Finding #1 (regression): such a plan must
/// NOT preflight the snapshot and must NOT bind policy over models it never runs.
///
/// A **safe carve-out** (not a positive "executes models"): a resolution failure
/// or any non-Replication pipeline (Transformation runs models via `run_local`
/// unconditionally) is NOT replication-only ⇒ stays strict (snapshot required +
/// full policy gating). So a wrong answer can only ever OVER-gate (fail-closed),
/// never under-gate.
///
/// This carve-out **cannot become a policy bypass**, even against a config swapped
/// to replication-only between plan and apply. Skipping the *model* policy gate is
/// harmless because the models never execute on this path; and the replication
/// mutation the plan *does* run is independently fail-closed at `run.rs`'s governed
/// replication gate, which fires BEFORE any warehouse statement:
/// [`verify_routing_identity`] refuses when the fresh config's routing identity ≠
/// the plan's authorized `config_identity` (so a transformation→replication swap is
/// caught), and [`gate_replication_targets`] re-evaluates the policy plane over the
/// concrete discovered targets. Reading the pipeline type from a fresh
/// `load_rocky_config` at apply is therefore safe in BOTH directions: a won't-load
/// config → strict, and a swapped-to-replication config → caught by routing
/// identity. The only inert case is a genuinely-legacy v0 plan (no identity,
/// `!require_fingerprint`) — the pre-existing legacy exemption this carve-out does
/// not widen.
pub(crate) fn is_replication_only(
    cfg: &rocky_core::config::RockyConfig,
    run_plan: &RunPlan,
) -> bool {
    pipeline_is_replication(cfg, run_plan.pipeline.as_deref())
        && !run_plan.run_all
        && run_plan.models_dir.is_none()
        && run_plan.model.is_none()
}

/// One evaluation of a run plan's policy gate: the subjects that share one
/// model directory.
struct GateGroup {
    touched: BTreeMap<String, PolicyCapability>,
    empty_touched: EmptyTouched,
    /// `None`: the keys name tables that no compiled model describes.
    models_dir: Option<PathBuf>,
    models_glob: Option<String>,
    /// The keys are tables, not compiled models.
    tables: bool,
    /// Pipelines whose write set cannot be named. Any entry refuses the apply.
    unknown_writers: BTreeSet<String>,
    /// Names a `--dag` graph provides outside `models_dir`; empty otherwise.
    external_dependencies: BTreeSet<String>,
    /// Tables that can be named like a model: those of a `--dag` plan, and
    /// those of a model-less pipeline. See [`GateSubjects::DagTables`] (#3213).
    dag_tables: Option<TableLookup>,
}

/// How a gate group's tables find their attributes.
struct TableLookup {
    /// The names the graph's models have; empty without `--dag`.
    held: BTreeSet<String>,
    places: Vec<ModelPlace>,
    /// Judge by name alone also a table whose model a glob selects (a `--dag`
    /// apply).
    or_by_name: bool,
}

/// The gate verdict of a run plan and what it was taken over.
struct RunPlanGate {
    gate: PolicyGate,
    /// Every subject of every group, for the ledger sync and `verify_after`.
    touched: BTreeMap<String, PolicyCapability>,
    /// Every key is a table no compiled model describes.
    modelless: bool,
    groups: Vec<GateGroup>,
}

/// The subjects a `rocky apply` of a run plan is gated on.
///
/// A `--dag` plan under a `[policy]` block gets one group per transformation
/// pipeline, each evaluated against that pipeline's own models, and one group
/// for the seeds and the snapshot, load and quality writes, named as
/// [`super::run_policy_gate::dag_writes`] names them for `rocky run --dag`.
/// Every other plan gets one group.
#[allow(clippy::too_many_arguments)]
fn run_plan_gate_groups(
    cfg: &rocky_core::config::RockyConfig,
    plan: &PersistedPlan,
    run_plan: &RunPlan,
    root: &Path,
    config_path: &Path,
    models_dir: &Path,
    models_glob: Option<&str>,
    target_dialects: &rocky_compiler::operand_check::TargetDialects,
) -> Result<Vec<GateGroup>> {
    if run_plan.dag && cfg.policy.is_some() {
        return dag_gate_groups(cfg, plan, run_plan, root, config_path);
    }
    // #2290: a snapshot, load or quality pipeline runs no models but may still
    // write; its writes are named in `touched` and the compile is skipped.
    if let Some((touched, empty_touched)) = modelless_gate_inputs(cfg, run_plan, plan) {
        // A table takes the attributes of a same-named model of any
        // transformation pipeline, not of the `models` default (#3237).
        // Without a `[policy]` block nothing reads them, and a pipeline this
        // apply does not run must not be able to refuse it.
        let mut places = match cfg.policy {
            Some(_) => config_model_places(Some(cfg), config_path)?,
            None => Vec::new(),
        };
        if let Some(dir) = &run_plan.models_dir {
            places.push(ModelPlace {
                dir: root.join(dir),
                glob: None,
            });
        }
        return Ok(vec![GateGroup {
            touched,
            empty_touched,
            models_dir: Some(models_dir.to_path_buf()),
            models_glob: None,
            tables: true,
            unknown_writers: BTreeSet::new(),
            external_dependencies: BTreeSet::new(),
            dag_tables: Some(TableLookup {
                held: BTreeSet::new(),
                places,
                or_by_name: false,
            }),
        }]);
    }
    // Gate on the models this apply will ACTUALLY execute (fresh compile +
    // `--model` selection), not the plan's informational `models` list.
    // Finding #1: a replication-only plan runs NO models, so it gates none.
    let (executable, empty_touched) =
        if is_replication_only(cfg, run_plan) || dag_runs_no_models(cfg, run_plan) {
            (Vec::new(), EmptyTouched::NoOp)
        } else {
            match run_executable_models(models_dir, models_glob, run_plan, target_dialects) {
                Some(models) => (models, EmptyTouched::NoOp),
                // The compile failed, so the executed set is unknown: refuse.
                None => (Vec::new(), EmptyTouched::Refuse),
            }
        };
    Ok(vec![GateGroup {
        touched: touched_models_for_run(plan, &executable),
        empty_touched,
        models_dir: Some(models_dir.to_path_buf()),
        models_glob: models_glob.map(str::to_string),
        tables: false,
        unknown_writers: BTreeSet::new(),
        external_dependencies: BTreeSet::new(),
        dag_tables: None,
    }])
}

/// The groups of a `--dag` plan, read from the graph the apply executes.
fn dag_gate_groups(
    cfg: &rocky_core::config::RockyConfig,
    plan: &PersistedPlan,
    run_plan: &RunPlan,
    root: &Path,
    config_path: &Path,
) -> Result<Vec<GateGroup>> {
    // The apply runs the DAG with no `--var` values, so the graph is read the
    // same way.
    let nodes = super::run_dag_exec::dag_gate_nodes(
        config_path,
        cfg,
        &rocky_core::run_vars::RunVars::new(),
    )?;
    let external_dependencies = super::run_dag_exec::dag_external_names(
        nodes
            .iter()
            .map(|(kind, label, pipeline)| (*kind, label.as_str(), pipeline.as_deref())),
    );
    let mut writes = super::run_policy_gate::dag_writes(
        cfg,
        nodes
            .iter()
            .map(|(kind, label, pipeline)| (*kind, label.as_str(), pipeline.as_deref())),
    );
    let tables = writes.groups.remove(&None).unwrap_or_default();
    let mut groups = Vec::new();
    let mut held = BTreeSet::new();
    for (pipeline, models) in writes.groups {
        let mut selection = run_plan.clone();
        selection.pipeline = pipeline;
        let (models_dir, models_glob) = run_model_selection_at(cfg, root, config_path, &selection)?;
        let models: Vec<String> = models.into_iter().collect();
        held.extend(models.iter().cloned());
        groups.push(GateGroup {
            touched: touched_models_for_run(plan, &models),
            empty_touched: EmptyTouched::NoOp,
            models_dir: Some(models_dir),
            models_glob,
            tables: false,
            unknown_writers: BTreeSet::new(),
            external_dependencies: external_dependencies.clone(),
            dag_tables: None,
        });
    }
    // As in `gate_dag`, a table named like a model in the folder of any
    // transformation pipeline is a write of its own, gated with that model's
    // attributes (#3213, #3237), also when a transformation group holds the
    // name or no pipeline runs that model. So each whole folder is read. A
    // file there that does not compile refuses the apply only when a rule or
    // freeze reads attributes.
    let table_keys: BTreeMap<String, PolicyCapability> = tables
        .into_iter()
        .map(|name| (name, PolicyCapability::Apply))
        .collect();
    if !table_keys.is_empty() {
        groups.push(GateGroup {
            touched: table_keys,
            empty_touched: EmptyTouched::NoOp,
            models_dir: Some(resolve_confined_config_models_dir(config_path, Some(cfg))?),
            models_glob: None,
            tables: true,
            unknown_writers: BTreeSet::new(),
            external_dependencies: external_dependencies.clone(),
            dag_tables: Some(TableLookup {
                held,
                places: config_model_places(Some(cfg), config_path)?,
                or_by_name: true,
            }),
        });
    }
    // A write set nobody can name cannot be checked against any rule: refuse,
    // even where other pipelines name theirs.
    if !writes.unknown.is_empty() {
        groups.push(GateGroup {
            touched: BTreeMap::new(),
            empty_touched: EmptyTouched::Refuse,
            models_dir: None,
            models_glob: None,
            tables: true,
            unknown_writers: writes.unknown,
            external_dependencies: BTreeSet::new(),
            dag_tables: None,
        });
    }
    // Nothing to write still meets the `[policy]` block as a no-op.
    if groups.is_empty() {
        groups.push(GateGroup {
            touched: BTreeMap::new(),
            empty_touched: EmptyTouched::NoOp,
            models_dir: None,
            models_glob: None,
            tables: true,
            unknown_writers: BTreeSet::new(),
            external_dependencies: BTreeSet::new(),
            dag_tables: None,
        });
    }
    Ok(groups)
}

/// Evaluate every group and keep the most restrictive verdict. All groups are
/// evaluated before the caller enforces, so a `require_review` in one group
/// does not hide a `deny` in another.
async fn evaluate_run_plan_gate(
    cfg: &rocky_core::config::RockyConfig,
    groups: Vec<GateGroup>,
    plan_id: &str,
    principal: PolicyPrincipal,
    actor: &PrincipalRef,
    state_path: &Path,
    target_dialects: &rocky_compiler::operand_check::TargetDialects,
) -> Result<RunPlanGate> {
    let mut touched = BTreeMap::new();
    for group in &groups {
        for (name, capability) in &group.touched {
            touched.entry(name.clone()).or_insert(*capability);
        }
    }
    let modelless = groups.iter().all(|group| group.tables);
    // Finding 4-apply: pull the authoritative remote freeze/budget ledger before
    // the gate reads it, so a cross-pod freeze is enforced (fail-closed). Skipped
    // when the gate won't read the ledger (no policy / empty touched — finding 8).
    sync_remote_ledger_before_gate(cfg, state_path, &touched).await?;
    // The durable freeze-marker LIST, hoisted beside the ledger sync — a
    // marker-only freeze (its ledger row erased by a concurrent state upload)
    // must still deny at this gate. Same guard, fail-closed on transport error.
    let marker_freezes = marker_freezes_before_gate(cfg, &touched).await?;
    let no_compiled_models = BTreeSet::new();
    let mut worst = None;
    // Two groups can judge one name, so the rows wait for every verdict.
    let staged = std::cell::RefCell::new(Vec::new());
    for group in &groups {
        if let Some(gate) = unknown_writers_gate(&group.unknown_writers) {
            if worst
                .as_ref()
                .is_none_or(|current| gate_rank(&gate) > gate_rank(current))
            {
                worst = Some(gate);
            }
            continue;
        }
        // The write keys of a model-less pipeline are tables, not compiled
        // models.
        let subjects = match (&group.models_dir, group.tables, &group.dag_tables) {
            (None, ..) => GateSubjects::Unmodelled,
            (Some(_), _, Some(lookup)) => GateSubjects::DagTables {
                external: &group.external_dependencies,
                must_compile: false,
                or_by_name: lookup.or_by_name,
                held: &lookup.held,
                places: &lookup.places,
            },
            (Some(_), true, None) => GateSubjects::Resolved(&no_compiled_models),
            (Some(_), false, None) => GateSubjects::DagModels(&group.external_dependencies),
        };
        let gate = evaluate_apply_policy_with_policy_matching_dual(
            cfg.policy.as_ref(),
            plan_id,
            principal,
            actor,
            &group.touched,
            group.empty_touched,
            // Unread for `Unmodelled` subjects.
            group.models_dir.as_deref().unwrap_or(Path::new("")),
            group.models_glob.as_deref(),
            target_dialects,
            GateLedger::Staged(state_path, &staged),
            &marker_freezes,
            None,
            subjects,
        );
        if worst
            .as_ref()
            .is_none_or(|current| gate_rank(&gate) > gate_rank(current))
        {
            worst = Some(gate);
        }
    }
    let gate = record_staged_rows(
        worst.unwrap_or(PolicyGate::NotConfigured),
        staged.into_inner(),
        cfg.policy.as_ref(),
        principal,
        &touched,
        state_path,
    );
    Ok(RunPlanGate {
        gate,
        touched,
        modelless,
        groups,
    })
}

/// The refusal for pipelines whose write set cannot be named, or `None` when
/// there are none. It names the pipelines, so a person knows what to change.
fn unknown_writers_gate(unknown_writers: &BTreeSet<String>) -> Option<PolicyGate> {
    let first = unknown_writers.first()?;
    let pipelines: Vec<String> = unknown_writers.iter().map(|p| format!("'{p}'")).collect();
    Some(PolicyGate::Deny {
        model: first.clone(),
        rule_id: None,
        reason: format!(
            "fail-closed: the tables written by pipeline {} cannot be named from the config, so \
             no [policy] rule could be checked against them. List them under the pipeline's \
             `tables`, or turn its quarantine off",
            pipelines.join(", ")
        ),
    })
}

/// [`required_verify_after`] over each gate group, with the model directory
/// the gate matched that group's rules against.
fn run_plan_verify_after(
    policy: Option<&rocky_core::config::PolicyConfig>,
    principal: PolicyPrincipal,
    groups: &[GateGroup],
    target_dialects: &rocky_compiler::operand_check::TargetDialects,
) -> Vec<String> {
    let mut checks = BTreeSet::new();
    for group in groups {
        let (Some(policy), Some(lookup)) = (policy, &group.dag_tables) else {
            checks.extend(required_verify_after(
                policy,
                principal,
                &group.touched,
                group.models_dir.as_deref(),
                group.models_glob.as_deref(),
                target_dialects,
                &group.external_dependencies,
            ));
            continue;
        };
        // The same names and views the gate judges.
        let held = &lookup.held;
        let select = |keep: &dyn Fn(&str) -> bool| -> BTreeMap<String, PolicyCapability> {
            group
                .touched
                .iter()
                .filter(|(name, _)| keep(name))
                .map(|(name, capability)| (name.clone(), *capability))
                .collect()
        };
        match place_directory_attributes(
            &lookup.places,
            target_dialects,
            &group.external_dependencies,
        ) {
            Ok(views) => {
                let selected = glob_selected_names(
                    &lookup.places,
                    target_dialects,
                    &group.external_dependencies,
                );
                let unnamed = select(&|name| {
                    !held.contains(name) && (lookup.or_by_name || !selected.contains(name))
                });
                checks.extend(verify_after_over(
                    policy,
                    principal,
                    &unnamed,
                    &BTreeMap::new(),
                ));
                for attrs in &views {
                    let judged = select(&|name| attrs.contains_key(name));
                    checks.extend(verify_after_over(policy, principal, &judged, attrs));
                }
            }
            // A directory that does not compile counts only when a rule reads
            // attributes. Then every table is verified, as in
            // [`required_verify_after`].
            Err(_) => {
                let by_name = select(&|name| !held.contains(name));
                checks.extend(verify_after_over(
                    policy,
                    principal,
                    &by_name,
                    &BTreeMap::new(),
                ));
                let reads_attributes = group.touched.iter().any(|(name, capability)| {
                    policy::needs_model_attributes(policy, principal, *capability, name, &[], &[])
                });
                if reads_attributes {
                    checks.extend(group.touched.keys().cloned());
                }
            }
        }
    }
    checks.into_iter().collect()
}

/// A `--dag` apply records no run under the apply's id, so a `verify_after`
/// check can only fail after the warehouse writes. Refuse before them.
///
/// The message does not advise a plan without `--dag`: `rocky plan` stores one
/// for a replication pipeline only.
fn refuse_dag_verify_after(plan_id: &str, run_plan: &RunPlan, checks: &[String]) -> Result<()> {
    if run_plan.dag && !checks.is_empty() {
        bail!(
            "refusing to apply plan '{plan_id}': a [policy] rule requires `verify_after` checks \
             ({}), and a `--dag` apply cannot run them. Nothing was written to the warehouse. \
             Remove `verify_after` from the matching rule, then re-plan with `--dag`.",
            render_placeholders(&checks.join(", "))
        );
    }
    Ok(())
}

/// A `--dag` run plan in a config with no transformation pipeline executes
/// no compiled model (#3058): the DAG loads models only from transformation
/// pipelines, so a `models/` directory beside such a config is never run.
///
/// Read from the apply's fresh config, like [`is_replication_only`]. A config
/// swapped to add a transformation pipeline after the plan makes this `false`,
/// so the gate compiles and gates that pipeline's models as for any other
/// `--dag` plan. Seeds and the snapshot, load and quality writes are not
/// compiled models: [`dag_gate_groups`] names them for a person's `--dag`
/// apply under a `[policy]` block. Replication targets are known only after
/// discovery, so that gate does not name them. An agent's `--dag` apply is
/// refused before the gate ([`refuse_governed_dag_apply`]), and a person's
/// `rocky run --dag` of the same graph is not gated.
pub(crate) fn dag_runs_no_models(
    cfg: &rocky_core::config::RockyConfig,
    run_plan: &RunPlan,
) -> bool {
    run_plan.dag
        && run_plan.model.is_none()
        && !cfg
            .pipelines
            .values()
            .any(|p| p.as_transformation().is_some())
}

/// Fail-closed preflight (finding #2) for a MODEL-EXECUTING governed apply: it
/// must carry the v2 reviewed source-schema snapshot (`Some`, even empty), run
/// **before any warehouse mutation** (before replication discovery/DDL). A v1
/// model-executing plan's fingerprint hashes only config+SQL — not
/// `typed_columns` — so typing from the live cache at apply is a TOCTOU; force a
/// re-plan at v2 that captures the snapshot. A v2 plan whose snapshot could not
/// be captured (`None`) is a production failure → refuse. Genuinely-legacy v0
/// plans (`require_fingerprint == false`) and human applies (no context) are
/// exempt. `executes_models == false` (a replication-only plan) is exempt — it
/// runs no models, so there is no typed-columns TOCTOU to close (finding #1).
fn preflight_snapshot(
    governed_ctx: Option<&GovernedRunContext<'_>>,
    plan_id: &str,
    executes_models: bool,
) -> Result<()> {
    if executes_models
        && let Some(ctx) = governed_ctx
        && ctx.require_fingerprint
        && ctx.reviewed_source_schemas.is_none()
    {
        bail!(
            "refusing to apply governed plan '{plan_id}': it executes models but carries no \
             reviewed source-schema snapshot (a v1 plan, or a v2 plan whose snapshot could not be \
             captured), so `typed_columns` would be typed from the live cache at apply — a TOCTOU \
             the fingerprint does not cover. Re-plan with `rocky plan` (which captures the snapshot \
             at fingerprint v2) before applying."
        );
    }
    Ok(())
}

/// Execute a deserialized [`RunPlan`] against the warehouse.
///
/// Shared by [`run_apply_run_plan`] (plain `PlanKind::Run`) and
/// [`run_apply_ai_authored_plan`] (`PlanKind::AiAuthored`, post-review): the
/// payload shape is identical, so once the AI-authored gate has cleared, the
/// execution path is byte-for-byte the same as a plain run plan.
///
/// The full flag surface of `rocky run` is replayed from the `RunPlan` —
/// partitioning, shadow / branch routing, governance override, resume,
/// idempotency key, and the `--dag` mode.
// Mirrors `commands::run::run`'s own allow: the run-plan replay surface is
// wide by design, and the threaded snapshot is one more load-bearing arg.
#[allow(clippy::too_many_arguments)]
async fn execute_run_plan(
    config_path: &Path,
    // The caller's ONE fingerprinted config snapshot (#1120): the same
    // instance the apply gate read. The preflight/seam reads below and the
    // `run()` execution all use it — this function performs NO config load
    // of its own (its former `.ok()` re-load was a swap window between the
    // gate and execution).
    loaded: std::sync::Arc<rocky_core::config::LoadedConfig>,
    plan_id: &str,
    run_plan: RunPlan,
    // The models directory `run` reads, from [`run_models_dir`]: anchored at
    // the project root, so the run executes the models the gate checked.
    run_models_dir: Option<PathBuf>,
    state_path: &Path,
    output_json: bool,
    // The unique run_id this apply forces `run` to record under, so the
    // post-apply `verify_after` gate can resolve *this apply's own* run by id
    // (see [`run_verify_after`]). The `--dag` early-return below does not thread
    // it — a `dag` apply that also carries `verify_after` fails closed there
    // because no run is recorded under this id.
    apply_run_id: &str,
    // Governance context (agent apply): the in-run TOCTOU models-drift reject +
    // post-discovery replication gate. `None` for a human apply.
    governed_ctx: Option<&GovernedRunContext<'_>>,
    // Who is applying (RV4-P1), handed to `run()` for its custody rows.
    actor: &PrincipalRef,
    // How this apply sets `[run] tests_on_run` for the run.
    tests: ApplyTests,
) -> Result<crate::commands::run::RunTermination> {
    // Resolved against the gate's own snapshot, never a fresh config read.
    let tests_on_run = tests.resolve(loaded.config.run.tests_on_run);
    // ‼️ Finding #2/#1: preflight the reviewed source-schema snapshot BEFORE any
    // warehouse mutation — this path executes models (and, for a replication
    // pipeline, does replication discovery/DDL first), so a v1/missing-snapshot
    // plan must be refused here rather than after the first statement runs. A
    // replication-only plan (no `--all`/`--models`/`--model`) executes NO models
    // → exempt. Reads the caller's threaded snapshot — the config is always
    // loaded here (the caller hard-loaded it), so the former unloadable-config
    // "stay strict" fallback is unreachable by construction.
    let executes_models = !is_replication_only(&loaded.config, &run_plan);
    preflight_snapshot(governed_ctx, plan_id, executes_models)?;

    // Build partition options from the persisted flags.
    let partition_opts = crate::commands::run::PartitionRunOptions {
        partition: run_plan.partition.clone(),
        from: run_plan.partition_from.clone(),
        to: run_plan.partition_to.clone(),
        latest: run_plan.latest,
        missing: run_plan.missing,
        lookback: run_plan.lookback,
        parallel: run_plan.parallel,
    };

    // `state_path` is the namespace-aware path threaded from main.rs (mirrors
    // how `rocky run`'s inline apply receives it). Used both by branch→shadow
    // resolution below and by `run` itself, so `rocky --state-namespace <ns>
    // apply <plan>` writes to the namespaced state file rather than the global
    // one.

    // Shadow config. Mirrors the `Command::Run` dispatch in main.rs:
    // `--branch` is internally equivalent to `--shadow --shadow-schema
    // <branch.schema_prefix>`; otherwise `--shadow` activates the shadow
    // path with the persisted suffix / schema override. clap rejects
    // `--branch` combined with the shadow flags at plan time, so we only
    // see one of the two shapes here.
    let shadow_suffix = run_plan
        .shadow_suffix
        .clone()
        .unwrap_or_else(|| "_rocky_shadow".to_string());
    let shadow_config = if let Some(ref name) = run_plan.branch {
        Some(crate::commands::branch::resolve_branch_shadow_config(
            state_path,
            name,
            shadow_suffix,
        )?)
    } else if run_plan.shadow {
        Some(rocky_core::shadow::ShadowConfig {
            suffix: shadow_suffix,
            schema_override: run_plan.shadow_schema.clone(),
            // Disposable, matching `rocky run --shadow` (#1273): a plain
            // shadow object exists to be compared and then go away, and
            // that is what makes the ownership refusal sound. The branch
            // arm above stays persistent on purpose.
            cleanup_after: true,
            branch: None,
        })
    } else {
        None
    };

    let models_dir_path = run_models_dir;

    // `--dag` runs every pipeline as a unified DAG. The DAG runner is still
    // flag-light — it reads config + tooling defaults rather than walking the
    // same flag matrix as `commands::run::run`. A persisted `filter`,
    // `idempotency_key`, `resume` / `resume_latest`, `pipeline`, `model`,
    // `models_dir`, `governance_override` or `env`, plus the cache TTL, are
    // not applied: `validate_run_plan_execution_shape` refuses the
    // combinations that would silently widen the run (#3040), and
    // `run_with_dag` resolves each model set from the pipeline config. A DAG
    // sub-run reconciles no masks, so `env` has nothing to scope. Partition
    // *selection* is
    // the carve-out, because dropping it
    // is not a missing convenience but a wrong answer: the time-interval runner
    // reads an empty selection as `--latest`, so a reviewed historical
    // partition applied clean while rebuilding the current one (#1283). It is
    // replayed below, and so is `--parallel` where the stored value can be
    // trusted — see the `node_concurrency` argument at the DAG call (#1288).
    if run_plan.dag {
        // Fail-closed (D): the DAG runner dispatches sub-runs with NO governance
        // context, so a governed (agent) DAG apply would execute every pipeline
        // — including replication — UNGATED. Refuse loudly rather than run
        // ungated until DAG sub-runs thread the governance context.
        if governed_ctx.is_some() {
            bail!("{}", governed_dag_refusal(plan_id));
        }
        // A stored run plan predates the build-escape-hatch flags (they were
        // never captured into the plan), so the DAG replay uses defaults —
        // `--force-rebuild` / `--no-reuse` are not part of a persisted plan's
        // contract.
        return crate::commands::run_with_dag(
            config_path,
            // The gate's own snapshot — NOT a re-read (#1289). `execute_run_plan`
            // documents on its `loaded` parameter that it performs no config load
            // of its own; this branch used to violate that by handing `run_with_dag`
            // only a path, which then loaded the file again after the gate had
            // fingerprinted it.
            std::sync::Arc::clone(&loaded),
            state_path,
            output_json,
            &partition_opts,
            &crate::commands::run::SkipRunOptions::for_apply(tests_on_run),
            // Shadow routing IS part of a persisted plan's contract: the plan
            // captures `shadow` / `shadow_suffix` / `shadow_schema` / `branch`,
            // and `shadow_config` above is reconstructed from them for exactly
            // this reason. Dropping it here is the same defect as #1272 one
            // level up — `rocky plan --dag --shadow` followed by `rocky apply`
            // would write production while reporting success. The non-DAG path
            // below passes the same value.
            shadow_config.as_ref(),
            // Replay the planned bound where the stored value carries intent.
            //
            // `rocky plan`'s own `--parallel` is `default_value = "1"`, so a
            // stored **1** cannot be told apart from a flag the planner never
            // typed — and bounding on it would serialize every plan whose
            // author simply omitted the flag, which is most of them. A stored
            // value other than 1 can only have been typed, so discarding it
            // would ignore an intent the plan unambiguously records.
            //
            // Hence: replay anything but 1, and treat 1 as "unset". The
            // remaining gap is `--parallel 1` specifically, which cannot be
            // replayed until the stored field distinguishes omitted from
            // explicit — that changes the plan's contract and its `plan_id`
            // hash, so it is tracked separately rather than done here.
            crate::commands::run_dag_exec::replayed_node_concurrency(run_plan.parallel),
            actor,
        )
        .await
        .with_context(|| format!("rocky apply run plan '{plan_id}' failed (dag path)"))
        // The DAG replay path takes no idempotency key, so a completed
        // replay is the only non-error termination it can produce.
        .map(|()| crate::commands::run::RunTermination::Completed);
    }

    // ‼️ Finding #2 (missing-dir), REPLICATION seam: a governed non-dag apply whose
    // plan REVIEWED a non-empty silver-model set, but whose models directory no
    // longer compiles to any model (deleted / renamed / broken since the plan),
    // must FAIL CLOSED here — otherwise the replication path's model leg silently
    // skips (`if mdir.exists()` at run.rs), the execution fingerprint is never
    // recomputed, and apply reports SUCCESS without executing the planned models.
    // Recompile the exact dir at the seam, BEFORE the replication DDL runs (the
    // first warehouse mutation; the `partition_opts`/`shadow_config` setup above is
    // read-only). Placed AFTER the `--dag` guard so a governed dag apply keeps its
    // categorical refusal (that path never reaches here).
    //
    // SCOPED to a Replication pipeline: replication resolves its silver-model leg
    // cwd-relative (`run.rs`'s `models_dir.unwrap_or("models")`), which is exactly
    // what we recompile here, so seam and executor agree on the path. The
    // TRANSFORMATION path is NOT checked at this seam — `run_local` resolves
    // `config_dir.join(models_base)` from the pipeline config (ignoring
    // `run_plan.models_dir`), so a seam keyed on `run_plan.models_dir` would check a
    // DIFFERENT directory and could false-refuse a valid apply; transformation is
    // instead fail-closed at its OWN executor (`run_local`, which is its first
    // mutation anyway). Scoped to a non-empty reviewed set so a valid pure-
    // replication run with no silver `models/` is not failed; and the executor legs
    // (guarded by `expects_models`) close the residual seam→execute race.
    if governed_ctx.is_some()
        && executes_models
        && !run_plan.models.is_empty()
        && pipeline_is_replication(&loaded.config, run_plan.pipeline.as_deref())
    {
        let mdir = models_dir_path
            .clone()
            .unwrap_or_else(|| std::path::PathBuf::from("models"));
        let compiles_to_models =
            rocky_compiler::compile::compile(&rocky_compiler::compile::CompilerConfig {
                target_dialects: super::compile::target_dialects(Some(&loaded.config), config_path),
                models_dir: mdir.clone(),
                ..Default::default()
            })
            .map(|r| !r.project.models.is_empty())
            .unwrap_or(false);
        if !compiles_to_models {
            bail!(
                "refusing to apply governed plan '{plan_id}': its reviewed models directory '{}' no \
                 longer compiles to any model (deleted, renamed, or broken since the plan), so the \
                 {} planned model(s) cannot be executed or re-fingerprinted — apply would otherwise \
                 skip them and report success. Re-plan with `rocky plan` before applying.",
                mdir.display(),
                run_plan.models.len()
            );
        }
    }

    // Capture stdout from the run command — `run` writes JSON directly.
    // We execute it normally (it emits output) to preserve streaming
    // behaviour; the ApplyOutput envelope is emitted by `rocky apply`
    // itself only when `output_json` is true.
    //
    // For Phase 2, `run` emits its output directly and we emit the
    // ApplyOutput envelope *after* on a best-effort basis. A future phase
    // can capture run's output to embed it in `ApplyOutput.result`.
    Box::pin(crate::commands::run::run(
        config_path,
        // Execute-from-owned: `run` executes the SAME snapshot the apply gate
        // verified — no internal re-load a timed swap could redirect (#1120).
        loaded,
        run_plan.filter.as_deref(),
        run_plan.pipeline.as_deref(),
        state_path,
        run_plan.governance_override.as_ref(),
        output_json,
        models_dir_path.as_deref(),
        run_plan.run_all,
        run_plan.resume.as_deref(),
        run_plan.resume_latest,
        shadow_config.as_ref(),
        &partition_opts,
        run_plan.model.as_deref(),
        None, // cache_ttl_override — runtime-only, not part of the plan
        run_plan.idempotency_key.as_deref(),
        run_plan.env.as_deref(),
        // `--defer` is a runtime-only dev convenience, not persisted on the
        // plan; the two-step `rocky plan`/`apply` path always runs without it.
        &crate::commands::run::DeferOptions::default(),
        // The skip gate is a runtime-only `rocky run` overlay, not persisted
        // on the plan; the two-step path builds every planned model.
        &crate::commands::run::SkipRunOptions::for_apply(tests_on_run),
        // Per-run `--var` values are not persisted on the plan; an
        // `@var()` model would compile-error on a two-step apply.
        &rocky_core::run_vars::RunVars::new(),
        // Force `run` to record under this apply's unique id so the
        // post-apply `verify_after` gate resolves this run (not "latest").
        Some(apply_run_id),
        // Governance context: the in-run TOCTOU reject + replication gate.
        governed_ctx,
        // `--assume-fresh-state` is a `rocky run` runtime flag, never part of
        // a persisted plan — the two-step apply path always runs without it.
        false,
        None, // #1460: not a replication plan
        actor,
    ))
    .await
    .with_context(|| format!("rocky apply run plan '{plan_id}' failed"))

    // The `run` command has already emitted its own JSON (or text) output.
    // Nothing more to emit in the inline/non-envelope path; the typed
    // termination flows out to the governed apply core.
}

/// Path to the review marker for an AI-authored plan:
/// `<root>/.rocky/plans/<plan_id>.reviewed.json`.
///
/// The marker is written by `rocky review <plan-id> --approve` (staged
/// tmp-then-rename) and is the human sign-off that unblocks `rocky apply`
/// for an AI-authored plan. The gate checks its CONTENTS, not just its
/// presence — see [`ai_plan_is_reviewed`].
pub(crate) fn review_marker_path(root: &Path, plan_id: &str) -> std::path::PathBuf {
    root.join(".rocky")
        .join("plans")
        .join(format!("{plan_id}.reviewed.json"))
}

/// True when a WELL-FORMED review marker naming exactly `plan_id` exists
/// under `root` — parse-and-match, not existence: a truncated, malformed, or
/// mispasted marker (one approving a different plan) never counts as
/// reviewed. The apply gates additionally distinguish that invalid state
/// with its own refusal via [`super::review::review_marker_state`].
pub(crate) fn ai_plan_is_reviewed(root: &Path, plan_id: &str) -> bool {
    matches!(
        super::review::review_marker_state(root, plan_id),
        super::review::ReviewMarkerState::Approved(_)
    )
}

/// The distinct refusal for a marker that exists but does not approve —
/// malformed bytes, or a marker naming a different plan. Kept apart from the
/// "has not been reviewed" message so an operator whose approval was
/// truncated or mispasted is told the marker is broken, not that they never
/// approved.
fn invalid_review_marker_error(plan_id: &str, reason: &str) -> anyhow::Error {
    anyhow::anyhow!(
        "refusing to apply plan '{plan_id}': its review marker is INVALID — {reason}. A \
         truncated or mispasted marker never approves. Re-approve with \
         `rocky review {plan_id} --approve` to rewrite the marker atomically, then re-run \
         `rocky apply {plan_id}`."
    )
}

// ---------------------------------------------------------------------------
// agent-policy plane — apply/promote enforcement (seams 2 & 3)
// ---------------------------------------------------------------------------

/// Mint a unique run_id for a two-step `rocky apply` so the run it drives
/// records under an id no concurrent run can share. The post-apply
/// `verify_after` gate resolves *this* id (see [`run_verify_after`]), which is
/// what makes the gate immune to a sibling run finishing in between and being
/// mistaken for this apply's run.
fn new_apply_run_id() -> String {
    format!("run-apply-{}", uuid::Uuid::new_v4())
}

/// A resolved agent-policy decision, aggregated most-restrictive across every
/// model a plan touches.
///
/// Produced by [`evaluate_apply_policy`] at each mutating enforcement point —
/// `rocky apply`, promote, and the MCP `propose` gate — so all three share one
/// per-model evaluation and one aggregation rule.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ApplyOutcome {
    /// The plan executed. For a run-shaped plan (`Run` / `AiAuthored` /
    /// `Replication`) this carries the apply's own forced run id; the
    /// maintenance shapes (compact/archive/promote/gc/restore) and the
    /// backfill executor do not thread one — `None`, honestly, rather
    /// than a fabricated id.
    Applied {
        /// The run id this apply recorded under, when the path forces one.
        run_id: Option<String>,
    },
    /// The plan's idempotency key already holds a terminal `Succeeded`
    /// receipt — nothing executed.
    SkippedIdempotent {
        /// The run that already satisfied the key.
        prior_run_id: String,
    },
    /// The plan's idempotency key holds a live in-flight claim — nothing
    /// executed. A caller journaling this as `applied` would be lying;
    /// this variant exists so it cannot.
    SkippedInFlight {
        /// The run currently holding the claim.
        prior_run_id: String,
    },
}

/// Map a run-path termination onto the apply outcome, binding the forced
/// apply run id to the `Applied` arm.
fn apply_outcome_for(
    termination: crate::commands::run::RunTermination,
    apply_run_id: &str,
) -> ApplyOutcome {
    use crate::commands::run::RunTermination;
    match termination {
        RunTermination::Completed => ApplyOutcome::Applied {
            run_id: Some(apply_run_id.to_string()),
        },
        RunTermination::SkippedIdempotent { prior_run_id } => {
            ApplyOutcome::SkippedIdempotent { prior_run_id }
        }
        RunTermination::SkippedInFlight { prior_run_id } => {
            ApplyOutcome::SkippedInFlight { prior_run_id }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PolicyGate {
    /// No `[policy]` block in the config — the evaluator was never
    /// constructed. The caller falls back to its pre-policy-plane behaviour
    /// (AiAuthored → require a review marker; Run/Promote → ungated), so
    /// absent-`[policy]` behaviour is byte-identical to today.
    NotConfigured,
    /// The config could not be READ, so whether a `[policy]` block exists is
    /// unknown. Distinct from [`PolicyGate::NotConfigured`] on purpose: "there
    /// is no policy" and "we could not find out" are different answers, and
    /// only the first is permission.
    ///
    /// Every consumer must refuse on this. Collapsing it into the
    /// `NotConfigured | Allow` arm is what let a configured `deny` stop denying
    /// when an unrelated `${VAR}` was unset (#1559).
    Unloadable {
        /// Why the config could not be read, for the refusal message.
        reason: String,
    },
    /// Every touched model resolved to `allow`. Proceed without a marker.
    Allow,
    /// The most-restrictive effect is `require_review`. A human review marker
    /// (`rocky review <plan> --approve`) satisfies it.
    RequireReview {
        model: String,
        rule_id: Option<usize>,
        reason: String,
    },
    /// The most-restrictive effect is `deny` — a hard refusal that cannot be
    /// satisfied interactively (no marker unblocks it; that is the point).
    Deny {
        model: String,
        rule_id: Option<usize>,
        reason: String,
    },
}

/// What an empty `touched` set means to the caller of a policy gate.
///
/// An empty set skips every rule, so it must never be reached by accident: a
/// caller with no model set (a pipeline trigger, say) would otherwise pass an
/// empty map and bypass every `deny` rule. Each caller of the gate names its
/// meaning explicitly; there is deliberately no `Default`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EmptyTouched {
    /// The caller builds `touched` from exactly what it will mutate, so an
    /// empty set means nothing runs. The gate allows (a genuine no-op).
    NoOp,
    /// The caller always has something to gate. An empty set means the
    /// subjects were lost, so the gate denies (fail-closed).
    Refuse,
}

// Counts `model_attributes` calls on this thread, so a test can prove how
// often a gate loads the models directory (#2270). Thread-local because
// tests run in parallel; a `#[tokio::test]` runs on one thread.
#[cfg(test)]
thread_local! {
    pub(crate) static MODEL_ATTRIBUTE_LOADS: std::cell::Cell<usize> =
        const { std::cell::Cell::new(0) };
}

/// Build the apply-time [`ModelAttributes`] for every compiled model under
/// `models_dir`, mirroring `rocky policy check`: `classifications` is the
/// distinct column-classification set, `layer` is the `layer` tag, and
/// `contracted` is whether the compile read a contract for the model (a
/// sibling `.contract.toml` or a file in the project `contracts/` directory).
pub(crate) fn model_attributes(
    models_dir: &Path,
    models_glob: Option<&str>,
    target_dialects: &rocky_compiler::operand_check::TargetDialects,
    // Names a `--dag` graph provides outside the models directory (seeds,
    // load pipelines). Empty for every other caller.
    external_dependencies: &BTreeSet<String>,
) -> Result<BTreeMap<String, ModelAttributes>, String> {
    use rocky_compiler::compile::{self, CompilerConfig};

    #[cfg(test)]
    MODEL_ATTRIBUTE_LOADS.with(|n| n.set(n.get() + 1));

    let config = CompilerConfig {
        models_dir: models_dir.to_path_buf(),
        target_dialects: target_dialects.clone(),
        external_dependencies: external_dependencies.clone(),
        ..Default::default()
    };
    let result = match models_glob {
        Some(glob) => compile::compile_matching(&config, glob),
        None => compile::compile(&config),
    };
    // A compile failure must PROPAGATE, never degrade to an empty map: this
    // map is what attribute-scoped policy rules (`layer = "gold"`,
    // `classifications = ["pii"]`) match against, and an empty map silently
    // resolves every model to DEFAULT attributes — a deny that stops
    // matching, then `default_agent_effect` deciding a destructive apply.
    // The same class as the maintenance-apply refusal shipped earlier: a
    // gate that cannot establish what it is gating refuses, it does not
    // gate on nothing. (#1262 made this reachable on healthy-but-deep
    // projects: the walk's new failure modes — an unreadable subtree, the
    // 64-level ceiling — fail compiles that previously never saw those
    // directories at all.)
    let result = match result {
        Ok(r) => r,
        // A project with NO models is a TRUE empty — replication-only
        // estates legitimately gate maintenance applies with no model
        // sidecars at all, and refusing them would break every such
        // deployment. Only a failure over models that DO exist is a
        // degradation.
        Err(rocky_compiler::compile::CompileError::Project(
            rocky_compiler::project::ProjectError::NoModels { .. },
        )) => return Ok(BTreeMap::new()),
        Err(e) => {
            return Err(format!("model attributes could not be established: {e}"));
        }
    };

    let mut out = BTreeMap::new();
    for model in &result.project.models {
        let name = model.config.name.clone();
        let classifications = model.config.classification.values().cloned().collect();
        let layer = model.config.tags.get("layer").cloned();
        // The merged contract set the compile checked: a sidecar or a file
        // in the project `contracts/` directory.
        let contracted = result.contract_files.contains_key(&name);
        let downstreams = result
            .project
            .models
            .iter()
            .filter(|m| m.config.depends_on.iter().any(|d| d == &name))
            .count() as u64;
        // Transitive blast radius for the `max_downstreams` ceiling. `None`
        // when the model is absent from the compiled graph (fails closed).
        let reachable_downstreams = super::audit::blast_radius_of(&result, &name)
            .map(|(_direct, transitive)| transitive.len() as u64);
        out.insert(
            name.clone(),
            ModelAttributes {
                name,
                tags: model.config.tags.clone(),
                classifications,
                layer,
                contracted,
                downstreams,
                reachable_downstreams,
            },
        );
    }
    Ok(out)
}

/// Recount each model's downstreams over the whole of `models_dir`, so a
/// `max_downstreams` ceiling on a direct run also sees a reader that `glob`
/// does not select (another pipeline sharing the directory). Only the counts
/// change, and never downward. When the wider compile fails, or lacks a model,
/// its count is unknown and a ceiling degrades that model's `allow`.
fn widen_downstream_counts(
    attrs: &mut BTreeMap<String, ModelAttributes>,
    models_dir: &Path,
    glob: &str,
    target_dialects: &rocky_compiler::operand_check::TargetDialects,
    external_dependencies: &BTreeSet<String>,
) {
    let wide = model_attributes(models_dir, None, target_dialects, external_dependencies)
        .inspect_err(|reason| {
            tracing::warn!(
                glob,
                "downstream counts are unknown, so a max_downstreams ceiling requires review: \
                 {reason}"
            );
        })
        .unwrap_or_default();
    for (name, model) in attrs.iter_mut() {
        let Some(found) = wide.get(name) else {
            model.reachable_downstreams = None;
            continue;
        };
        model.downstreams = model.downstreams.max(found.downstreams);
        model.reachable_downstreams = model
            .reachable_downstreams
            .zip(found.reachable_downstreams)
            .map(|(own, all)| own.max(all));
    }
}

/// Resolve the `[state]` backend for a governed apply seam, returning the config
/// ONLY when the pre-gate remote sync is actually warranted — i.e. all of:
///
/// - `touched` is **non-empty** (an empty set short-circuits
///   [`evaluate_apply_policy`] to `Allow` with NO ledger read), AND
/// - a `[policy]` block is configured (`cfg.policy.is_some()`; without one the
///   gate returns `NotConfigured` and reads NO freeze ledger), AND
/// - the backend is REMOTE (Local needs no transfer).
///
/// When the gate will not consult the `policy_decisions` ledger, pulling remote
/// state buys nothing and its fail-closed abort would be a pure availability
/// regression for a valid human Run/Promote plan on a backend blip (finding 8) —
/// so this returns `None` and the caller skips the download entirely.
///
/// Takes an ALREADY-LOADED config snapshot (finding A: the guard and the gate
/// must see the SAME config, so the caller loads once and threads it into both).
fn remote_state_backend_for_gate(
    cfg: &rocky_core::config::RockyConfig,
    touched: &BTreeMap<String, PolicyCapability>,
) -> Option<rocky_core::config::StateConfig> {
    // Empty touched set ⇒ the gate is a no-op Allow, no ledger read.
    if touched.is_empty() {
        return None;
    }
    // No `[policy]` block ⇒ the gate returns NotConfigured, no ledger read.
    cfg.policy.as_ref()?;
    let state_cfg = cfg.state.clone();
    (!matches!(state_cfg.backend, StateBackend::Local)).then_some(state_cfg)
}

/// Download the authoritative remote `[state]` ledger before a governed policy
/// gate reads it (async caller sites).
///
/// The freeze/budget decisions [`evaluate_apply_policy`] consults live in the
/// `policy_decisions` ledger that `rocky run` downloads at start and uploads at
/// end. A governed apply gates BEFORE any such run-download, so without this a
/// freeze recorded by another pod would be invisible and the gate would clear
/// against a stale local snapshot (finding 4-apply). No-op unless the gate will
/// actually read the ledger (see [`remote_state_backend_for_gate`] — finding 8).
/// Fail-closed: when the sync IS warranted, a remote download failure aborts.
///
/// Takes the SAME `cfg` snapshot the caller passes to
/// [`evaluate_apply_policy_with_policy`], so the sync decision and the gate can
/// never disagree about `[policy]` presence (finding A). `pub(crate)` so the
/// `restore` seam reuses the exact same guarded, fail-closed pre-gate sync
/// (finding 1).
pub(crate) async fn sync_remote_ledger_before_gate(
    cfg: &rocky_core::config::RockyConfig,
    state_path: &Path,
    touched: &BTreeMap<String, PolicyCapability>,
) -> Result<()> {
    let Some(state_cfg) = remote_state_backend_for_gate(cfg, touched) else {
        return Ok(());
    };
    // WP-01 PR-B (2b): the session half-seam owns the download shape; a
    // successful download of either usable variant means the local ledger now
    // mirrors remote truth; failure still `?`-bails fail-closed (unchanged).
    let _authority = rocky_core::state_sync::RemoteStateSession::download_only(
        &state_cfg,
        state_path,
        cfg.cache.schemas.replicate,
    )
    .await
    .with_context(|| {
        "failed to download remote state before the agent-policy gate; a remote-backend \
             governed apply requires the state backend reachable so a cross-pod freeze/budget \
             decision is enforced"
    })?;
    Ok(())
}

/// Blocking sibling of [`sync_remote_ledger_before_gate`] for the SYNC promote
/// gate ([`gate_promote_plan`]), which is reached from two async entry points
/// (`rocky apply <promote>` and `rocky branch promote --plan`). Driving the
/// download on a dedicated runtime inside the shared gate closes BOTH entry
/// points without threading an async download through each caller. Same
/// finding-8 guard: skips the download unless the gate will read the ledger.
/// Takes the same `cfg` snapshot used for the gate (finding A).
fn sync_remote_ledger_before_gate_blocking(
    cfg: &rocky_core::config::RockyConfig,
    state_path: &Path,
    touched: &BTreeMap<String, PolicyCapability>,
) -> Result<()> {
    let Some(state_cfg) = remote_state_backend_for_gate(cfg, touched) else {
        return Ok(());
    };
    // WP-01 PR-B (2b): half-seam download — see `sync_remote_ledger_before_gate`.
    let _authority = crate::commands::policy::block_on_state_sync(
        rocky_core::state_sync::RemoteStateSession::download_only(
            &state_cfg,
            state_path,
            cfg.cache.schemas.replicate,
        ),
    )
    .with_context(|| {
        "failed to download remote state before the promote policy gate; a remote-backend \
         governed promote requires the state backend reachable so a cross-pod freeze/budget \
         decision is enforced"
    })?;
    Ok(())
}

/// Resolve the durable-tier object-store provider for a governed gate's
/// freeze-marker LIST, or `None` when the gate will not read markers.
///
/// Guarded exactly like [`remote_state_backend_for_gate`]: an empty `touched`
/// set or a missing `[policy]` block means the gate reads nothing, so no LIST
/// is performed. A backend with no durable object tier (Local, Valkey-only)
/// also yields `None` — a documented limitation; ledger-row enforcement is
/// unchanged there. FAIL-CLOSED: with a `[policy]` plane configured, a
/// provider-resolution failure (e.g. a missing bucket) is an `Err` — an
/// unresolvable durable tier means an active freeze marker cannot be seen.
fn marker_gate_provider(
    cfg: &rocky_core::config::RockyConfig,
    touched: &BTreeMap<String, PolicyCapability>,
) -> Result<Option<rocky_core::object_store::ObjectStoreProvider>> {
    if touched.is_empty() || cfg.policy.is_none() {
        return Ok(None);
    }
    rocky_core::state_sync::durable_tier_provider(&cfg.state).with_context(|| {
        "refusing a governed mutation: the durable `[state]` tier for freeze markers could not \
         be resolved, so an active freeze marker cannot be seen (fail-closed)"
    })
}

/// Async: durable-tier freeze-marker LIST + projection for a governed gate.
///
/// Returns the projected active marker set the caller threads into the
/// `evaluate_apply_policy*` stack (which is synchronous — the async LIST
/// hoists to each async command entry, beside the pre-gate ledger sync).
/// Guarded like [`sync_remote_ledger_before_gate`]: empty `touched` or no
/// `[policy]` ⇒ the gate reads nothing ⇒ `Ok(vec![])`; no durable tier
/// (Local / Valkey-only) ⇒ `Ok(vec![])` — documented limitation. FAIL-CLOSED:
/// with a `[policy]` plane configured and a durable tier present, a LIST/GET
/// transport failure is an `Err` — an error is never an empty active set.
///
/// `pub` (not `pub(crate)`) because the MCP `propose`/draft gates hoist the
/// same LIST out-of-crate, mirroring `evaluate_apply_policy`'s visibility.
pub async fn marker_freezes_before_gate(
    cfg: &rocky_core::config::RockyConfig,
    touched: &BTreeMap<String, PolicyCapability>,
) -> Result<Vec<rocky_core::freeze_marker::ActiveMarkerFreeze>> {
    let Some(provider) = marker_gate_provider(cfg, touched)? else {
        return Ok(Vec::new());
    };
    rocky_core::freeze_marker::load_active_marker_freezes(&provider)
        .await
        .with_context(marker_list_fail_closed_context)
}

/// Blocking sibling of [`marker_freezes_before_gate`] for the SYNC promote
/// gate ([`gate_promote_plan`]) — drives the same LIST on a dedicated
/// state-sync runtime (mirrors [`sync_remote_ledger_before_gate_blocking`]).
fn marker_freezes_before_gate_blocking(
    cfg: &rocky_core::config::RockyConfig,
    touched: &BTreeMap<String, PolicyCapability>,
) -> Result<Vec<rocky_core::freeze_marker::ActiveMarkerFreeze>> {
    let Some(provider) = marker_gate_provider(cfg, touched)? else {
        return Ok(Vec::new());
    };
    crate::commands::policy::block_on_state_sync(async {
        rocky_core::freeze_marker::load_active_marker_freezes(&provider)
            .await
            .map_err(rocky_core::state_sync::StateSyncError::ObjectStore)
    })
    .with_context(marker_list_fail_closed_context)
}

/// The shared fail-closed context for a marker LIST failure at a governed
/// gate. Mirrors the governed download-fail posture in `run`.
fn marker_list_fail_closed_context() -> &'static str {
    "refusing a governed mutation: durable freeze-marker listing failed, so an active freeze \
     marker cannot be seen (fail-closed). Retry once the `[state]` backend is reachable."
}

/// Download the remote `[state]` ledger UNCONDITIONALLY for a remote backend
/// (fail-closed), regardless of `[policy]` presence.
///
/// Used by seams that read a REPLICATED ledger the policy guard does not cover —
/// `restore` reads `TOMBSTONES`, `backfill` writes on top of the artifact/run
/// ledger (finding 2). Gating the download behind the policy guard would make a
/// no-`[policy]` restore read STALE local tombstones and falsely refuse. No-op
/// for the Local backend or an unloadable config.
pub(crate) async fn download_remote_ledger_unconditional(
    cfg: Option<&rocky_core::config::RockyConfig>,
    state_path: &Path,
    context_label: &str,
) -> Result<()> {
    let Some(cfg) = cfg else {
        return Ok(());
    };
    if matches!(cfg.state.backend, StateBackend::Local) {
        return Ok(());
    }
    // WP-01 PR-B (2b): half-seam download — see `sync_remote_ledger_before_gate`.
    let _authority = rocky_core::state_sync::RemoteStateSession::download_only(
        &cfg.state,
        state_path,
        cfg.cache.schemas.replicate,
    )
    .await
    .with_context(|| {
        format!(
            "failed to download remote state before {context_label}; a remote-backend \
                 {context_label} requires the state backend reachable to read the authoritative \
                 ledger"
        )
    })?;
    Ok(())
}

/// `cfg` when it names a REMOTE `[state]` backend — the only case in which a
/// ledger seam publishes anything. An absent config or the Local backend has
/// no remote: the on-disk file IS the state, so the caller mutates it
/// directly.
pub(crate) fn remote_ledger_config(
    cfg: Option<&rocky_core::config::RockyConfig>,
) -> Option<&rocky_core::config::RockyConfig> {
    cfg.filter(|c| !matches!(c.state.backend, StateBackend::Local))
}

/// Wrap a caller's domain failure inside a ledger-seam attempt. The session
/// aborts without publishing; the caller's message survives in the chain.
pub(crate) fn seam_transition_error(e: &anyhow::Error) -> rocky_core::state_sync::StateSyncError {
    rocky_core::state_sync::StateSyncError::SeamTransition(format!("{e:#}"))
}

/// Commit a governed ledger transition to the REMOTE `[state]` ledger through
/// a [`rocky_core::state_sync::LedgerSeamSession`] (#1242,
/// ADR-CONCURRENCY D1 seam class = RETRY).
///
/// This is the only way the apply-family seams (governed rule decision,
/// verify-after custody, restore) publish the shared ledger. Each attempt
/// downloads the remote winner, runs `attempt` against that fresh store, and
/// publishes with `on_upload_failure` forced to `fail` — a governed mutation
/// that commits locally but never reaches the remote would be reverted by the
/// next run's start-download while the command reported success. Under
/// effective CAS the publish is conditional on the attempt's own generation
/// and a conflict replays the whole transition on the new winner (three
/// attempts, then a typed `LedgerSeamConflict` that preserves the winner).
/// Without effective CAS it is the legacy one-download, one-upload half-seam.
///
/// `attempt` must therefore re-establish everything it needs from the fresh
/// store: any row written to the local file BEFORE this call is replaced by
/// the download.
pub(crate) async fn commit_remote_ledger_seam<T, F>(
    cfg: &rocky_core::config::RockyConfig,
    state_path: &Path,
    context_label: &str,
    attempt: F,
) -> Result<T>
where
    T: Send,
    F: for<'a> FnMut(
            &'a StateStore,
            Option<&'a rocky_core::object_store::Generation>,
        ) -> rocky_core::state_sync::LedgerSeamAttempt<'a, T>
        + Send,
{
    commit_ledger_seam(
        &cfg.state,
        cfg.cache.schemas.replicate,
        state_path,
        context_label,
        attempt,
    )
    .await
}

/// [`commit_remote_ledger_seam`] for a caller that holds only the `[state]`
/// settings, not the whole config.
async fn commit_ledger_seam<T, F>(
    state: &rocky_core::config::StateConfig,
    replicate_schema_cache: bool,
    state_path: &Path,
    context_label: &str,
    attempt: F,
) -> Result<T>
where
    T: Send,
    F: for<'a> FnMut(
            &'a StateStore,
            Option<&'a rocky_core::object_store::Generation>,
        ) -> rocky_core::state_sync::LedgerSeamAttempt<'a, T>
        + Send,
{
    rocky_core::state_sync::LedgerSeamSession::new(state, state_path, replicate_schema_cache)
        .execute(attempt)
        .await
        .with_context(|| {
            format!(
                "failed to commit {context_label} to the shared remote `[state]` ledger \
             (fail-closed)"
            )
        })
}

/// Finding 3 (pre-run half), migrated to the ledger seam (#1242): make this
/// apply's rule decision durable on the remote ledger BEFORE `run`'s
/// start-download replaces the local file, so the budget-burn PAIR (rule
/// decision + verify-after custody) can both reach remote.
///
/// The gate is RE-EVALUATED inside every attempt, over the freshly
/// downloaded ledger and a fresh freeze-marker LIST, and its rows are
/// recorded into that fresh store. A winner that landed after the pre-run
/// gate — a new freeze, or a verify-after failure that newly exhausts an
/// autonomy budget — therefore refuses this apply rather than publishing the
/// stale `Allow` over it. The decision rows keep the gate's own durability
/// split: an ordinary audit-row write failure only warns, a budget-relevant
/// one fails closed (both inside
/// [`evaluate_apply_policy_with_policy_matching_dual`]).
///
/// No-op for the Local backend: the gate already recorded its rows into the
/// on-disk file, which is the state.
#[allow(clippy::too_many_arguments)]
async fn commit_governed_rule_decision(
    cfg: &rocky_core::config::RockyConfig,
    root: &Path,
    plan_id: &str,
    principal: PolicyPrincipal,
    actor: &PrincipalRef,
    touched: &BTreeMap<String, PolicyCapability>,
    models_dir: &Path,
    models_glob: Option<&str>,
    target_dialects: &rocky_compiler::operand_check::TargetDialects,
    state_path: &Path,
) -> Result<()> {
    let Some(cfg) = remote_ledger_config(Some(cfg)) else {
        return Ok(());
    };
    // The attempt future must OWN everything it touches (the session's
    // `for<'a>` bound): master copies move into the closure, and each attempt
    // clones what its future needs.
    let seam_cfg = cfg.clone();
    let seam_root = root.to_path_buf();
    let seam_plan_id = plan_id.to_string();
    let seam_touched = touched.clone();
    let seam_models_dir = models_dir.to_path_buf();
    let seam_models_glob = models_glob.map(str::to_string);
    let seam_target_dialects = target_dialects.clone();
    let seam_actor = actor.clone();
    commit_remote_ledger_seam(
        cfg,
        state_path,
        "the governed rule decision",
        move |fresh_store, _fresh_base| {
            let cfg = seam_cfg.clone();
            let root = seam_root.clone();
            let plan_id = seam_plan_id.clone();
            let touched = seam_touched.clone();
            let models_dir = seam_models_dir.clone();
            let models_glob = seam_models_glob.clone();
            let target_dialects = seam_target_dialects.clone();
            let actor = seam_actor.clone();
            Box::pin(async move {
                let marker_freezes = marker_freezes_before_gate(&cfg, &touched)
                    .await
                    .map_err(|e| seam_transition_error(&e))?;
                let gate = evaluate_apply_policy_with_policy_matching_dual(
                    cfg.policy.as_ref(),
                    &plan_id,
                    principal,
                    &actor,
                    &touched,
                    EmptyTouched::NoOp,
                    &models_dir,
                    models_glob.as_deref(),
                    &target_dialects,
                    GateLedger::Store(fresh_store),
                    &marker_freezes,
                    None,
                    GateSubjects::CompiledModels,
                );
                apply_policy_gate(&root, &plan_id, gate).map_err(|e| seam_transition_error(&e))
            })
        },
    )
    .await
}

/// Evaluate the agent-policy gate and make its decision rows durable on the
/// remote `[state]` ledger in the same step (#2282).
///
/// A gate that records into the LOCAL file and returns leaves the row exposed:
/// the next `download_state` (the loop's propose, an apply's pre-gate sync, a
/// `rocky run` start) replaces the replicated `policy_decisions` table from
/// remote, and a row that was never uploaded is gone before review, custody or
/// the brief can read it. Under a remote backend with a `[policy]` block and a
/// non-empty `touched` set this therefore runs through a
/// [`rocky_core::state_sync::LedgerSeamSession`], like
/// [`commit_governed_rule_decision`]: each attempt downloads the remote winner,
/// evaluates the gate over that fresh ledger (and a fresh freeze-marker LIST),
/// records its rows into the fresh store, and publishes. A concurrent writer
/// that wins the compare-and-swap is never overwritten: the whole evaluation
/// is replayed on the winner (three attempts, then a typed
/// `LedgerSeamConflict`).
///
/// Unlike the apply seam, EVERY verdict is published, `Deny` and
/// `RequireReview` included: a refused draft or propose still owes the audit
/// ledger its row. Fail-closed: a download or publish failure is an `Err`.
///
/// Otherwise (Local backend, no `[policy]`, empty `touched`) the gate cannot
/// reach a remote ledger and runs once over the local file with the hoisted
/// `marker_freezes`, exactly as before.
///
/// # Carrying the worker's draft rows (`carry_drafts_for`)
///
/// The untrusted fulfill worker (`rocky mcp --profile worker`) never writes
/// the remote ledger: its `draft_model` gate records its row in the LOCAL
/// file only. The trusted `propose` that follows publishes those rows for
/// it. With `carry_drafts_for = Some(models)`, the local draft rows are read
/// BEFORE the seam's first download replaces the local file (see
/// [`local_draft_rows_to_carry`] for exactly which rows), and each attempt
/// writes them into the fresh store AFTER the gate has decided. So a worker
/// row is published, but it never feeds this verdict, and it never replaces
/// a row the remote ledger already holds. `None` carries nothing.
#[allow(clippy::too_many_arguments)]
pub async fn evaluate_apply_policy_durable(
    cfg: &rocky_core::config::RockyConfig,
    plan_id: &str,
    principal: PolicyPrincipal,
    actor: &PrincipalRef,
    touched: &BTreeMap<String, PolicyCapability>,
    empty_touched: EmptyTouched,
    models_dir: &Path,
    target_dialects: &rocky_compiler::operand_check::TargetDialects,
    state_path: &Path,
    marker_freezes: &[rocky_core::freeze_marker::ActiveMarkerFreeze],
    prior_classifications: Option<&BTreeMap<String, Vec<String>>>,
    carry_drafts_for: Option<&[String]>,
) -> Result<PolicyGate> {
    evaluate_apply_policy_durable_over(
        cfg,
        plan_id,
        principal,
        actor,
        touched,
        empty_touched,
        (models_dir, None),
        RunKeys::Models,
        &BTreeSet::new(),
        target_dialects,
        state_path,
        marker_freezes,
        prior_classifications,
        carry_drafts_for,
    )
    .await
}

/// [`evaluate_apply_policy_durable`] with the attribute source named.
///
/// `attributes` is the models directory and file glob to read, and `keys` says
/// what `touched` names. `external_dependencies` are the names a `--dag` graph
/// provides outside that directory.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn evaluate_apply_policy_durable_over(
    cfg: &rocky_core::config::RockyConfig,
    plan_id: &str,
    principal: PolicyPrincipal,
    actor: &PrincipalRef,
    touched: &BTreeMap<String, PolicyCapability>,
    empty_touched: EmptyTouched,
    (models_dir, models_glob): (&Path, Option<&str>),
    keys: RunKeys<'_>,
    external_dependencies: &BTreeSet<String>,
    target_dialects: &rocky_compiler::operand_check::TargetDialects,
    state_path: &Path,
    marker_freezes: &[rocky_core::freeze_marker::ActiveMarkerFreeze],
    prior_classifications: Option<&BTreeMap<String, Vec<String>>>,
    carry_drafts_for: Option<&[String]>,
) -> Result<PolicyGate> {
    if remote_state_backend_for_gate(cfg, touched).is_none() {
        return Ok(evaluate_apply_policy_with_policy_matching_dual(
            cfg.policy.as_ref(),
            plan_id,
            principal,
            actor,
            touched,
            empty_touched,
            models_dir,
            models_glob,
            target_dialects,
            GateLedger::Path(state_path),
            marker_freezes,
            prior_classifications,
            keys.subjects(external_dependencies),
        ));
    }
    // The attempt future must OWN everything it touches (the session's
    // `for<'a>` bound); each attempt clones what its future needs.
    let seam_cfg = cfg.clone();
    let seam_plan_id = plan_id.to_string();
    let seam_touched = touched.clone();
    let seam_models_dir = models_dir.to_path_buf();
    let seam_models_glob = models_glob.map(str::to_string);
    let seam_external = external_dependencies.clone();
    let seam_target_dialects = target_dialects.clone();
    let seam_actor = actor.clone();
    let seam_prior = prior_classifications.cloned();
    // `RunKeys::DagTables` borrows its names: keep an owned copy.
    let seam_dag_tables = match keys {
        RunKeys::Models => None,
        RunKeys::DagTables {
            must_compile,
            held,
            places,
        } => Some((must_compile, held.clone(), places.to_vec())),
    };
    // Read BEFORE the seam: its first download replaces the local file.
    let seam_carried = match carry_drafts_for {
        Some(models) => local_draft_rows_to_carry(state_path, models, chrono::Utc::now())?,
        None => Vec::new(),
    };
    // A failed seam restores the remote winner into the local file, which
    // drops the rows read above. Keep a copy to write back, so a retried
    // propose still carries them.
    let carried_for_restore = seam_carried.clone();
    // A crash between the first download and that write-back loses the rows
    // too, so they also go to a sidecar file the next propose reads (#2292).
    write_carried_sidecar(state_path, &seam_carried);
    let result = commit_remote_ledger_seam(
        cfg,
        state_path,
        "the policy gate decision",
        move |fresh_store, _fresh_base| {
            let cfg = seam_cfg.clone();
            let plan_id = seam_plan_id.clone();
            let touched = seam_touched.clone();
            let models_dir = seam_models_dir.clone();
            let models_glob = seam_models_glob.clone();
            let external = seam_external.clone();
            let target_dialects = seam_target_dialects.clone();
            let actor = seam_actor.clone();
            let prior = seam_prior.clone();
            let carried = seam_carried.clone();
            let dag_tables = seam_dag_tables.clone();
            Box::pin(async move {
                let marker_freezes = marker_freezes_before_gate(&cfg, &touched)
                    .await
                    .map_err(|e| seam_transition_error(&e))?;
                let gate = evaluate_apply_policy_with_policy_matching_dual(
                    cfg.policy.as_ref(),
                    &plan_id,
                    principal,
                    &actor,
                    &touched,
                    empty_touched,
                    &models_dir,
                    models_glob.as_deref(),
                    &target_dialects,
                    GateLedger::Store(fresh_store),
                    &marker_freezes,
                    prior.as_ref(),
                    match &dag_tables {
                        None => RunKeys::Models,
                        Some((must_compile, held, places)) => RunKeys::DagTables {
                            must_compile: *must_compile,
                            held,
                            places,
                        },
                    }
                    .subjects(&external),
                );
                // After the verdict, never before: a worker row is published
                // but cannot feed the decision it rides on.
                carry_decision_rows(fresh_store, &carried)
                    .map_err(|e| seam_transition_error(&e))?;
                Ok(gate)
            })
        },
    )
    .await;
    match result {
        Ok(gate) => {
            clear_carried_sidecar(state_path);
            Ok(gate)
        }
        Err(e) => match restore_carried_draft_rows(state_path, &carried_for_restore) {
            Ok(()) => {
                clear_carried_sidecar(state_path);
                Err(e)
            }
            Err(restore) => Err(e.context(format!(
                "and {} worker draft decision row(s) could not be written back to the local \
                 state file {}, so a retried propose cannot publish them: {restore:#}",
                carried_for_restore.len(),
                state_path.display()
            ))),
        },
    }
}

/// Publish the decision rows of an in-run replication gate to the remote
/// `[state]` ledger (#2622, #2833).
///
/// The in-run gate records into the ledger `run` holds, and a run that exits
/// early (a refusal, or a later error after an allow) abandons its state
/// session without an upload. The next download would then
/// drop the rows. This publishes ONLY those rows through the ledger seam, so
/// nothing else from the run's local file reaches the remote. The rows
/// are written verbatim: the gate is not re-evaluated, because the run was
/// already decided on these verdicts.
///
/// No-op for the Local backend or an empty `rows`. `suppressed` is the run
/// session's upload suppression; a suppressed session publishes nothing.
///
/// Best effort: the caller's error is the one that surfaces, so every
/// failure here is logged at `error`. Call it only after the run dropped its
/// state store and consumed its session: the seam replaces the local file.
pub(crate) async fn publish_gate_rows(
    cfg: &rocky_core::config::RockyConfig,
    state_path: &Path,
    rows: Vec<PolicyDecisionRecord>,
    suppressed: Option<&str>,
) {
    let Some(cfg) = remote_ledger_config(Some(cfg)) else {
        return;
    };
    publish_rows(
        &cfg.state,
        cfg.cache.schemas.replicate,
        state_path,
        rows,
        suppressed,
    )
    .await;
}

/// The body of [`publish_gate_rows`], for a remote `[state]` backend.
async fn publish_rows(
    state: &rocky_core::config::StateConfig,
    replicate_schema_cache: bool,
    state_path: &Path,
    rows: Vec<PolicyDecisionRecord>,
    suppressed: Option<&str>,
) {
    let Some(plan_id) = rows.first().map(|r| r.plan_id.clone()) else {
        return;
    };
    let count = rows.len();
    if let Some(reason) = suppressed {
        tracing::error!(
            target: "rocky::policy",
            plan_id,
            rows = count,
            reason,
            "policy decision rows of a run that exited without uploading them were not published to the remote state: this \
             run's state upload is suppressed. The next state download drops them"
        );
        return;
    }
    let seam_rows = rows.clone();
    let result = commit_ledger_seam(
        state,
        replicate_schema_cache,
        state_path,
        "the run's policy decision",
        move |fresh_store, _fresh_base| {
            let rows = seam_rows.clone();
            Box::pin(async move {
                carry_decision_rows(fresh_store, &rows).map_err(|e| seam_transition_error(&e))
            })
        },
    )
    .await;
    let Err(e) = result else {
        return;
    };
    tracing::error!(
        target: "rocky::policy",
        plan_id,
        rows = count,
        error = %format!("{e:#}"),
        "policy decision rows of a run that exited without uploading them were not published to the remote state. The next \
         state download drops them"
    );
    // A failed seam leaves the remote copy in the local file, without these
    // rows. Write them back so local reads still list the refusal. A missing
    // file is a quarantine (the restore failed too): do not create one, or the
    // next run could take an almost empty store for its state.
    if state_path.exists()
        && let Err(restore) = restore_carried_draft_rows(state_path, &rows)
    {
        tracing::error!(
            target: "rocky::policy",
            plan_id,
            error = %format!("{restore:#}"),
            "could not write the run's policy decision rows back to the local state file"
        );
    }
}

/// [`publish_gate_rows`] for a run that carries on: one whose terminal upload
/// failed and was swallowed by `on_upload_failure = "skip"` (#2942).
///
/// The seam replaces the file it works on with the remote copy. Here it works
/// on a scratch file, so the run's local state stays as the run left it.
pub(crate) async fn publish_gate_rows_from_scratch(
    cfg: &rocky_core::config::RockyConfig,
    state_path: &Path,
    rows: Vec<PolicyDecisionRecord>,
) {
    if remote_ledger_config(Some(cfg)).is_none() {
        return;
    }
    publish_rows_from_scratch(&cfg.state, cfg.cache.schemas.replicate, state_path, rows).await;
}

/// The body of [`publish_gate_rows_from_scratch`], for a remote `[state]`
/// backend. A `--watch` dropped-session settle calls it too (#2976).
pub(crate) async fn publish_rows_from_scratch(
    state: &rocky_core::config::StateConfig,
    replicate_schema_cache: bool,
    state_path: &Path,
    rows: Vec<PolicyDecisionRecord>,
) {
    if rows.is_empty() {
        return;
    }
    // The remote key comes from the file name and from whether the parent is
    // the namespace directory, so the scratch path keeps both.
    let scratch = tempfile::tempdir().and_then(|dir| {
        let namespace_dir = rocky_core::state::STATE_NAMESPACE_DIR;
        let mut parent = dir.path().to_path_buf();
        if state_path.parent().and_then(Path::file_name) == Some(namespace_dir.as_ref()) {
            parent.push(namespace_dir);
            std::fs::create_dir(&parent)?;
        }
        let name = state_path.file_name().unwrap_or("state.redb".as_ref());
        let path = parent.join(name);
        Ok((dir, path))
    });
    match scratch {
        Ok((_dir, path)) => publish_rows(state, replicate_schema_cache, &path, rows, None).await,
        Err(e) => tracing::error!(
            target: "rocky::policy",
            rows = rows.len(),
            error = %e,
            "policy decision rows were not published to the remote state: no scratch \
             directory. The next state download drops them"
        ),
    }
}

/// Write the carried draft rows back into the local state file after a
/// failed seam (#2282).
///
/// Every seam failure after the first download restores the remote winner
/// into the local file, which holds no worker row. Without this a retried
/// propose would read nothing to carry, and the worker's audit rows would be
/// lost. The write skips a row the file already holds (a failure before the
/// first download leaves the file as it was), so it is safe on every error
/// path. The rows stay local until a propose publishes them.
fn restore_carried_draft_rows(state_path: &Path, carried: &[PolicyDecisionRecord]) -> Result<()> {
    if carried.is_empty() {
        return Ok(());
    }
    let store = StateStore::open(state_path).with_context(|| {
        format!(
            "failed to open the local state file {} to restore the worker's draft decisions",
            state_path.display()
        )
    })?;
    carry_decision_rows(&store, carried)
}

/// The sidecar file beside the local state file that holds the carried draft
/// rows while a propose runs (#2292).
fn carried_sidecar_path(state_path: &Path) -> PathBuf {
    let mut name = state_path.as_os_str().to_owned();
    name.push(".carried-drafts.json");
    PathBuf::from(name)
}

/// Write the carried rows to the sidecar, replacing it atomically. Best
/// effort: the sidecar only covers a crash, so a failure is a warning.
fn write_carried_sidecar(state_path: &Path, carried: &[PolicyDecisionRecord]) {
    if carried.is_empty() {
        return;
    }
    let path = carried_sidecar_path(state_path);
    let tmp = path.with_extension("json.tmp");
    let written = serde_json::to_vec(carried)
        .map_err(anyhow::Error::from)
        .and_then(|bytes| std::fs::write(&tmp, bytes).map_err(anyhow::Error::from))
        .and_then(|()| std::fs::rename(&tmp, &path).map_err(anyhow::Error::from));
    if let Err(e) = written {
        tracing::warn!(error = %e, path = %path.display(), "could not write the carried draft rows sidecar");
    }
}

/// Remove the sidecar once its rows are published or back in the local file.
fn clear_carried_sidecar(state_path: &Path) {
    let path = carried_sidecar_path(state_path);
    if let Err(e) = std::fs::remove_file(&path)
        && e.kind() != std::io::ErrorKind::NotFound
    {
        tracing::warn!(error = %e, path = %path.display(), "could not remove the carried draft rows sidecar");
    }
}

/// The rows a crashed propose left in the sidecar. A missing or unreadable
/// sidecar carries nothing: it is a copy, and the same shape filter and caps
/// apply to it as to the local file.
fn read_carried_sidecar(state_path: &Path) -> Vec<PolicyDecisionRecord> {
    let path = carried_sidecar_path(state_path);
    let Ok(bytes) = std::fs::read(&path) else {
        return Vec::new();
    };
    serde_json::from_slice(&bytes).unwrap_or_else(|e| {
        tracing::warn!(error = %e, path = %path.display(), "ignoring an unreadable carried draft rows sidecar");
        Vec::new()
    })
}

/// The `plan_id` prefixes of the draft tools' decision rows (`draft_model`,
/// `draft_contract`, `draft_check`, `draft_metadata` in `rocky-mcp`).
const DRAFT_DECISION_PREFIXES: &[&str] = &[
    "draft:",
    "draft-contract:",
    "draft-check:",
    "draft-metadata:",
];

/// The most rows one propose carries for one draft `plan_id` (one draft tool
/// on one model). The newest are kept.
const MAX_CARRIED_PER_DRAFT: usize = 4;

/// The most draft rows one propose carries in all. The newest are kept.
const MAX_CARRIED_DRAFT_ROWS: usize = 64;

/// Whether `row` has the exact shape a draft tool's gate records: a
/// `plan_id` that is a draft prefix followed by the row's own `model`, an
/// `agent` `propose` evaluation (not a verify-after custody, freeze or
/// auto-apply row), about one of `models`.
///
/// A worker can write anything into its local file, so this is a shape
/// filter, not proof of origin. It keeps every row that could act as a
/// freeze, an unfreeze or a budget failure out of the carried set.
fn is_carriable_draft_row(row: &PolicyDecisionRecord, models: &[String]) -> bool {
    DRAFT_DECISION_PREFIXES
        .iter()
        .any(|p| row.plan_id.strip_prefix(p) == Some(row.model.as_str()))
        && row.kind() == rocky_core::state::DecisionKind::Evaluation
        && row.principal == PolicyPrincipal::Agent
        && row.capability == PolicyCapability::Propose
        && row.auto_apply.is_none()
        && models.contains(&row.model)
}

/// The draft decision rows in the LOCAL state file that `propose` carries to
/// the remote ledger for the worker (#2282).
///
/// Only rows [`is_carriable_draft_row`] accepts for one of `models` (the
/// compiled project's models). A draft-prefixed row of any other shape is
/// dropped with a warning. A missing local file carries nothing. A local file
/// that cannot be read is an error (fail-closed): the propose refuses rather
/// than silently losing the worker's audit rows.
///
/// The set is bounded, because the worker controls the file: a row dated
/// after `now` (the propose's clock) is carried with `now` as its timestamp,
/// so it cannot sort after the propose's own rows; then only the newest
/// [`MAX_CARRIED_PER_DRAFT`] rows per draft `plan_id` and the newest
/// [`MAX_CARRIED_DRAFT_ROWS`] in all are kept. The rest are dropped with a
/// warning that carries the count. An older row the remote ledger already
/// holds is dropped harmlessly: [`carry_draft_rows`] would skip it anyway.
pub(crate) fn local_draft_rows_to_carry(
    state_path: &Path,
    models: &[String],
    now: chrono::DateTime<chrono::Utc>,
) -> Result<Vec<PolicyDecisionRecord>> {
    let store = StateStore::open_read_only_or_empty(state_path).with_context(|| {
        format!(
            "failed to read the local state file {} for the worker's draft decisions",
            state_path.display()
        )
    })?;
    let rows = store
        .list_policy_decisions()
        .context("failed to list the worker's local draft decisions")?;
    drop(store);
    // Rows a crashed propose left in the sidecar, minus any the file holds.
    let mut rows = rows;
    let held: std::collections::HashSet<_> = rows
        .iter()
        .map(|d| (d.timestamp, d.plan_id.clone(), d.model.clone()))
        .collect();
    rows.extend(
        read_carried_sidecar(state_path)
            .into_iter()
            .filter(|d| !held.contains(&(d.timestamp, d.plan_id.clone(), d.model.clone()))),
    );
    let mut carried = Vec::new();
    for row in rows {
        if !DRAFT_DECISION_PREFIXES
            .iter()
            .any(|p| row.plan_id.starts_with(p))
        {
            continue;
        }
        if is_carriable_draft_row(&row, models) {
            carried.push(row);
        } else {
            tracing::warn!(
                plan_id = %row.plan_id,
                model = %row.model,
                "not publishing a local draft decision row of an unexpected shape"
            );
        }
    }
    let mut clamped = 0usize;
    for row in &mut carried {
        if row.timestamp > now {
            row.timestamp = now;
            clamped += 1;
        }
    }
    if clamped > 0 {
        tracing::warn!(
            rows = clamped,
            "local draft decision rows dated in the future are carried with the propose's time"
        );
    }
    // Newest first; the tie-breaks keep the order stable.
    carried.sort_by(|a, b| {
        b.timestamp
            .cmp(&a.timestamp)
            .then_with(|| a.plan_id.cmp(&b.plan_id))
            .then_with(|| a.reason.cmp(&b.reason))
    });
    let found = carried.len();
    let mut per_draft: BTreeMap<String, usize> = BTreeMap::new();
    carried.retain(|row| {
        let n = per_draft.entry(row.plan_id.clone()).or_insert(0);
        *n += 1;
        *n <= MAX_CARRIED_PER_DRAFT
    });
    carried.truncate(MAX_CARRIED_DRAFT_ROWS);
    if carried.len() < found {
        tracing::warn!(
            dropped = found - carried.len(),
            kept = carried.len(),
            "not publishing the oldest local draft decision rows: over the per-propose cap"
        );
    }
    Ok(carried)
}

/// Write `carried` decision rows into `store`, skipping any whose ledger key
/// (timestamp, plan id, model) the store already holds: a carried row never
/// replaces a row that is already there.
fn carry_decision_rows(store: &StateStore, carried: &[PolicyDecisionRecord]) -> Result<()> {
    if carried.is_empty() {
        return Ok(());
    }
    let existing: std::collections::HashSet<(chrono::DateTime<chrono::Utc>, String, String)> =
        store
            .list_policy_decisions()
            .context("failed to list the fresh ledger before carrying decision rows")?
            .into_iter()
            .map(|d| (d.timestamp, d.plan_id, d.model))
            .collect();
    for row in carried {
        if existing.contains(&(row.timestamp, row.plan_id.clone(), row.model.clone())) {
            continue;
        }
        store
            .record_policy_decision(row)
            .context("failed to carry a policy decision into the ledger")?;
    }
    Ok(())
}

/// Finding 3 (post-verify half), migrated to the ledger seam (#1242): make the
/// verify-after custody row durable on the remote ledger.
///
/// The row is REPLAYED VERBATIM into every attempt's fresh store — the exact
/// constructed record, timestamp included. Budget consumers key on the
/// record's event time, so a re-constructed record would forge a second audit
/// identity. A write failure is fail-closed (the custody row is the
/// budget-burning half of the pair).
///
/// On the Local backend the row is written straight to the on-disk file.
async fn commit_verify_after_custody(
    cfg: Option<&rocky_core::config::RockyConfig>,
    state_path: &Path,
    record: &PolicyDecisionRecord,
) -> Result<()> {
    let Some(cfg) = remote_ledger_config(cfg) else {
        let store = open_ledger_with_retry(state_path)
            .with_context(|| format!("failed to open state store at {}", state_path.display()))?;
        return record_verify_after_custody(&store, record);
    };
    let seam_record = record.clone();
    commit_remote_ledger_seam(
        cfg,
        state_path,
        "the verify-after custody row",
        move |fresh_store, _fresh_base| {
            let record = seam_record.clone();
            Box::pin(async move {
                record_verify_after_custody(fresh_store, &record)
                    .map_err(|e| seam_transition_error(&e))
            })
        },
    )
    .await
}

/// Evaluate the agent-policy plane over a plan's touched `(model, capability)`
/// set and aggregate the most-restrictive effect. Records one
/// [`PolicyDecisionRecord`] per evaluation to the ledger. Fail-closed on the
/// trail for an agent: a decision row that cannot be recorded turns an
/// `allow` or `require_review` verdict into a `deny`, so no governed mutation
/// proceeds without its audit row. A `deny` stays a `deny`. A human is never
/// gated in v0, so a lost human row only logs a warning.
///
/// Shared by the mutating enforcement points — `rocky apply`, promote, and the
/// MCP `propose` gate — so each evaluates the same per-model rules with the same
/// aggregation and records to the same ledger. `plan_id` is the id the decision
/// is recorded against (the propose gate passes a deterministic id it may not
/// persist).
///
/// `touched` maps each governed model to the capability that was reviewed at
/// propose time (the embedded classification, or `schema_change.breaking` when
/// the classification was unavailable / fail-closed). With
/// [`EmptyTouched::NoOp`] an empty map means the plan executes **no models** —
/// a genuine no-op → `Allow`; with [`EmptyTouched::Refuse`] it is a `Deny`
/// (the caller always has something to gate). A no-change plan
/// that still executes models is NOT empty: `EmbeddedCapabilities::touched`
/// synthesizes a bare-`apply` entry per planned model, so its execution stays
/// governed (do not pass an empty map for an executing plan or the gate is
/// bypassed).
#[allow(clippy::too_many_arguments)]
pub fn evaluate_apply_policy(
    config_path: &Path,
    plan_id: &str,
    principal: PolicyPrincipal,
    actor: &PrincipalRef,
    touched: &BTreeMap<String, PolicyCapability>,
    empty_touched: EmptyTouched,
    models_dir: &Path,
    state_path: &Path,
    marker_freezes: &[rocky_core::freeze_marker::ActiveMarkerFreeze],
) -> PolicyGate {
    // Load the config here for callers that don't already hold a snapshot (gc,
    // the MCP propose gate, tests). Governed apply/restore/promote paths call
    // [`evaluate_apply_policy_with_policy`] with the SAME snapshot they used for
    // the pre-gate sync decision, so the sync-guard and this gate can never
    // disagree about whether `[policy]` is configured (finding A — config-snapshot
    // TOCTOU).
    let policy = match load_policy_for_gate(config_path) {
        Ok(policy) => policy,
        Err(reason) => return PolicyGate::Unloadable { reason },
    };
    let target_dialects = &super::compile::target_dialects_at(config_path);
    evaluate_apply_policy_with_policy(
        policy.as_ref(),
        plan_id,
        principal,
        actor,
        touched,
        empty_touched,
        models_dir,
        target_dialects,
        state_path,
        marker_freezes,
    )
}

/// [`evaluate_apply_policy`] over an ALREADY-RESOLVED `[policy]` block, rather
/// than reloading the config from disk.
///
/// The governed paths (run-apply, ai-authored, backfill, promote, restore) load
/// ONE immutable config snapshot and thread its `policy` into both the pre-gate
/// remote-state sync decision AND this evaluation, so a config that gains a
/// `[policy]` block between the two can't make the guard skip the sync while this
/// gate then reads stale local decisions (finding A).
///
/// `marker_freezes` is the projected durable freeze-marker set the async entry
/// hoisted via [`marker_freezes_before_gate`] — OR-ed into the freeze breaker
/// beside the ledger projection so a marker-only freeze (its ledger row erased
/// by a concurrent state upload) still denies.
#[allow(clippy::too_many_arguments)]
pub fn evaluate_apply_policy_with_policy(
    policy: Option<&rocky_core::config::PolicyConfig>,
    plan_id: &str,
    principal: PolicyPrincipal,
    actor: &PrincipalRef,
    touched: &BTreeMap<String, PolicyCapability>,
    empty_touched: EmptyTouched,
    models_dir: &Path,
    target_dialects: &rocky_compiler::operand_check::TargetDialects,
    state_path: &Path,
    marker_freezes: &[rocky_core::freeze_marker::ActiveMarkerFreeze],
) -> PolicyGate {
    evaluate_apply_policy_with_policy_matching(
        policy,
        plan_id,
        principal,
        actor,
        touched,
        empty_touched,
        models_dir,
        None,
        target_dialects,
        state_path,
        marker_freezes,
        GateSubjects::CompiledModels,
    )
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn evaluate_apply_policy_with_policy_matching(
    policy: Option<&rocky_core::config::PolicyConfig>,
    plan_id: &str,
    principal: PolicyPrincipal,
    actor: &PrincipalRef,
    touched: &BTreeMap<String, PolicyCapability>,
    empty_touched: EmptyTouched,
    models_dir: &Path,
    models_glob: Option<&str>,
    target_dialects: &rocky_compiler::operand_check::TargetDialects,
    state_path: &Path,
    marker_freezes: &[rocky_core::freeze_marker::ActiveMarkerFreeze],
    subjects: GateSubjects<'_>,
) -> PolicyGate {
    evaluate_apply_policy_with_policy_matching_dual(
        policy,
        plan_id,
        principal,
        actor,
        touched,
        empty_touched,
        models_dir,
        models_glob,
        target_dialects,
        GateLedger::Path(state_path),
        marker_freezes,
        None,
        subjects,
    )
}

/// Load the `[policy]` block for a gate decision, distinguishing "no config
/// file" from "the config could not be read".
///
/// `Ok(None)` means there is genuinely no project config — the standalone case,
/// which keeps the pre-policy-plane posture. `Err` means the file exists and
/// did not load, so any `[policy]` block in it is unknown and unenforceable.
///
/// This is the shape `rocky gc` already uses at its own seam (`gc.rs:1661`),
/// with the comment that says why: a config-load error "would otherwise
/// silently unenforce a possibly-configured `[policy]` block". That reasoning
/// was never applied to the shared gate, which swallowed the error with `.ok()`
/// and reported `NotConfigured` — indistinguishable from permission (#1559).
pub(crate) fn load_config_for_gate(
    config_path: &Path,
) -> Result<Option<rocky_core::config::RockyConfig>, String> {
    match rocky_core::config::load_rocky_config(config_path) {
        Ok(cfg) => Ok(Some(cfg)),
        Err(rocky_core::config::ConfigError::FileNotFound { .. }) => Ok(None),
        Err(e) => Err(format!("{e}")),
    }
}

/// [`load_config_for_gate`], narrowed to the `[policy]` block.
fn load_policy_for_gate(
    config_path: &Path,
) -> Result<Option<rocky_core::config::PolicyConfig>, String> {
    Ok(load_config_for_gate(config_path)?.and_then(|cfg| cfg.policy))
}

/// [`evaluate_apply_policy`] evaluated over BOTH the pre-image and the
/// post-image classification state, returning the most restrictive verdict.
///
/// FF-WP1 fix round 2 (item 1): `draft_model` on an existing model passes the
/// classifications the PRIOR sidecar carried; the policy is evaluated once
/// with the on-disk (post-write) attributes and once with those
/// classifications substituted in (the pre-image), and the most restrictive
/// of the two verdicts governs (deny > require_review > allow). So an edit
/// through this seam can neither de-scope a `classifications`-matched rule
/// by ERASING a classification (the pre-image still matches it) nor escape
/// an `exclude_classifications`-matched rule by ADDING one (the pre-image
/// still matches that too). The earlier pre/post UNION got only the first
/// half right: unioned classifications could stop an `exclude_classifications`
/// rule from matching — fail-open in the exclusion direction. Models without
/// a prior entry are evaluated exactly as [`evaluate_apply_policy`] would.
#[allow(clippy::too_many_arguments)]
pub fn evaluate_apply_policy_with_extra_classifications(
    config_path: &Path,
    plan_id: &str,
    principal: PolicyPrincipal,
    actor: &PrincipalRef,
    touched: &BTreeMap<String, PolicyCapability>,
    empty_touched: EmptyTouched,
    models_dir: &Path,
    state_path: &Path,
    marker_freezes: &[rocky_core::freeze_marker::ActiveMarkerFreeze],
    prior_classifications: &BTreeMap<String, Vec<String>>,
) -> PolicyGate {
    let policy = match load_policy_for_gate(config_path) {
        Ok(policy) => policy,
        Err(reason) => return PolicyGate::Unloadable { reason },
    };
    let target_dialects = &super::compile::target_dialects_at(config_path);
    evaluate_apply_policy_with_policy_matching_dual(
        policy.as_ref(),
        plan_id,
        principal,
        actor,
        touched,
        empty_touched,
        models_dir,
        None,
        target_dialects,
        GateLedger::Path(state_path),
        marker_freezes,
        Some(prior_classifications),
        GateSubjects::CompiledModels,
    )
}

/// Where a policy gate reads its decision-ledger snapshot and records its
/// decision rows.
#[derive(Clone, Copy)]
enum GateLedger<'a> {
    /// Open the ledger file at this path (read-only snapshot, then a write
    /// handle with a bounded retry on advisory-lock contention).
    Path(&'a Path),
    /// Use an already-open store — the freshly downloaded store a
    /// [`rocky_core::state_sync::LedgerSeamSession`] attempt holds (#1242).
    /// redb forbids a second handle on the same file within a process.
    Store(&'a StateStore),
    /// Read the snapshot at this path and hand the rows to the caller, who
    /// records them with [`record_staged_rows`] once every group of the plan
    /// is evaluated.
    Staged(&'a Path, &'a std::cell::RefCell<Vec<PolicyDecisionRecord>>),
}

/// The rows of one plan's gate groups, reduced to one per name: the stricter
/// verdict, and on a tie the first. The review queue keeps the newest row per
/// `(plan, name)`, so a second row for a name would hide the first (#3213).
///
/// A row keeps the compiled models any group recorded for its name. An
/// operational deny (`fail_closed`) stays apart from the policy verdict: it
/// must not supersede a `require_review` (see
/// [`crate::commands::review::select_outstanding`]).
fn one_row_per_name(rows: Vec<PolicyDecisionRecord>) -> Vec<PolicyDecisionRecord> {
    let mut models: BTreeMap<String, Vec<String>> = BTreeMap::new();
    let mut kept: BTreeMap<(String, bool), PolicyDecisionRecord> = BTreeMap::new();
    // Recorded for their budget, and before the kept rows: the review queue
    // reads the row of a name that was recorded last, whatever its timestamp.
    let (second_views, rows): (Vec<_>, Vec<_>) = rows
        .into_iter()
        .partition(|row| row.reason.ends_with(SECOND_VIEW_REASON));
    for row in rows {
        if !row.models.is_empty() {
            models
                .entry(row.model.clone())
                .or_insert_with(|| row.models.clone());
        }
        match kept.entry((row.model.clone(), row.fail_closed)) {
            std::collections::btree_map::Entry::Vacant(slot) => {
                slot.insert(row);
            }
            std::collections::btree_map::Entry::Occupied(mut slot) => {
                if policy::effect_rank(row.effect) > policy::effect_rank(slot.get().effect) {
                    slot.insert(row);
                }
            }
        }
    }
    second_views
        .into_iter()
        .chain(kept.into_values().map(|mut row| {
            if let Some(models) = models.get(&row.model) {
                row.models.clone_from(models);
            }
            row
        }))
        .collect()
}

/// Record the rows a plan's gate groups staged, one per name, and refuse
/// `gate` when a row it needs is lost, as a gate that records its own rows
/// does.
fn record_staged_rows(
    gate: PolicyGate,
    rows: Vec<PolicyDecisionRecord>,
    policy: Option<&rocky_core::config::PolicyConfig>,
    principal: PolicyPrincipal,
    touched: &BTreeMap<String, PolicyCapability>,
    state_path: &Path,
) -> PolicyGate {
    let (Some(policy), false) = (policy, rows.is_empty()) else {
        return gate;
    };
    let ledger = open_ledger_for_gate(state_path, principal).ok();
    let failures = RowWriteFailures::default();
    for row in one_row_per_name(rows) {
        failures.record(ledger.as_ref(), policy, &row);
    }
    failures.refuse(gate, principal, touched)
}

/// The decision rows a gate could not record.
#[derive(Default)]
struct RowWriteFailures {
    /// Any row. A governed mutation must not proceed without its audit row.
    any: std::cell::Cell<bool>,
    /// A row whose winning rule has an autonomy budget or `verify_after`: it
    /// pairs with a later custody row to burn the budget.
    budget: std::cell::Cell<bool>,
}

impl RowWriteFailures {
    /// Write `record`. `ledger` is `None` when no write handle could be
    /// opened, so the row cannot be recorded at all.
    fn record(
        &self,
        ledger: Option<&StateStore>,
        policy: &rocky_core::config::PolicyConfig,
        record: &PolicyDecisionRecord,
    ) {
        // Durability is critical only when THIS record's WINNING rule uses an
        // autonomy budget or `verify_after`. A rule that did not win for any
        // touched target produces no record here, so an unrelated budget rule
        // never forces fail-closed handling (fixes the round-6 false-deny).
        let budget_relevant = record
            .rule_id
            .and_then(|idx| policy.rules.get(idx))
            .is_some_and(|r| r.autonomy_budget.is_some() || !r.verify_after.is_empty());
        let failed = match ledger {
            Some(store) => match store.record_policy_decision(record) {
                Ok(()) => false,
                Err(e) => {
                    warn!(
                        target: "rocky::policy",
                        error = %e,
                        budget_relevant,
                        "fail-closed: could not record a policy decision to the ledger"
                    );
                    true
                }
            },
            None => true,
        };
        if failed {
            self.any.set(true);
            if budget_relevant {
                self.budget.set(true);
            }
        }
    }

    /// `gate`, or the refusal the lost rows call for.
    fn refuse(
        &self,
        gate: PolicyGate,
        principal: PolicyPrincipal,
        touched: &BTreeMap<String, PolicyCapability>,
    ) -> PolicyGate {
        if self.budget.get() {
            return fail_closed_budget_gate(
                touched,
                "a budget-relevant decision row could not be persisted",
            );
        }
        refuse_unrecorded_gate(gate, self.any.get(), principal, touched)
    }
}

/// The shared body behind [`evaluate_apply_policy_with_policy_matching`] and
/// [`evaluate_apply_policy_with_extra_classifications`] — resolves attributes,
/// runs the optional pre-image/post-image dual evaluation, then the
/// ledger-aware core.
///
/// With `prior_classifications` set, the policy is evaluated over two
/// attribute sets: the resolved on-disk attributes (the post-image) and a
/// copy with each listed model's classifications REPLACED by its prior set
/// (the pre-image — an empty prior list is a real pre-image: the model
/// carried NO classifications). Both candidate evaluations are PURE probes
/// (no ledger rows); the more restrictive one picks the attribute set the
/// single RECORDING evaluation then runs over, so the decision rows in the
/// ledger always describe the verdict this function returns, exactly one row
/// per touched model — same as a plain evaluation. Ties keep the post-image
/// (today's exact behavior).
#[allow(clippy::too_many_arguments)]
fn evaluate_apply_policy_with_policy_matching_dual(
    policy: Option<&rocky_core::config::PolicyConfig>,
    plan_id: &str,
    principal: PolicyPrincipal,
    actor: &PrincipalRef,
    touched: &BTreeMap<String, PolicyCapability>,
    empty_touched: EmptyTouched,
    models_dir: &Path,
    models_glob: Option<&str>,
    target_dialects: &rocky_compiler::operand_check::TargetDialects,
    ledger: GateLedger<'_>,
    marker_freezes: &[rocky_core::freeze_marker::ActiveMarkerFreeze],
    prior_classifications: Option<&BTreeMap<String, Vec<String>>>,
    subjects: GateSubjects<'_>,
) -> PolicyGate {
    // Tables of a `--dag` run: a directory that does not compile refuses only
    // when an attribute could decide, which needs the freezes read below.
    let table_lookup = match subjects {
        GateSubjects::DagTables {
            external,
            must_compile: false,
            places,
            ..
        } => Some((external, places)),
        _ => None,
    };
    let (policy, mut attrs_map) = match resolve_policy_and_attrs(
        policy,
        touched,
        empty_touched,
        if table_lookup.is_some() {
            None
        } else {
            subjects.attribute_dir(models_dir)
        },
        models_glob,
        target_dialects,
        subjects.external_dependencies(),
    ) {
        Ok(pair) => pair,
        Err(gate) => return gate,
    };
    let mut attributes_unknown = None;
    let mut directory_views = Vec::new();
    let mut selected_names = BTreeSet::new();
    if let Some((external, places)) = table_lookup {
        match place_directory_attributes(places, target_dialects, external) {
            Ok(views) => {
                selected_names = glob_selected_names(places, target_dialects, external);
                directory_views = views;
                for view in &directory_views {
                    for (name, attrs) in view {
                        attrs_map
                            .entry(name.clone())
                            .or_insert_with(|| attrs.clone());
                    }
                }
            }
            Err(reason) => attributes_unknown = Some(reason),
        }
    }
    if let (GateSubjects::RunModels(external), Some(glob)) = (subjects, models_glob)
        && policy
            .rules
            .iter()
            .any(|rule| rule.scope.max_downstreams.is_some())
    {
        widen_downstream_counts(&mut attrs_map, models_dir, glob, target_dialects, external);
    }

    // The pre-image attribute set: the post-image attributes with each listed
    // model's classifications replaced by the set its prior sidecar carried.
    // A model the compile did not resolve still gets an entry, so a rule
    // scoped on classifications matches it rather than falling to bare
    // defaults.
    let pre_attrs_map: Option<BTreeMap<String, ModelAttributes>> =
        prior_classifications.map(|prior| {
            let mut pre = attrs_map.clone();
            for (model, classes) in prior {
                let attrs = pre.entry(model.clone()).or_insert_with(|| ModelAttributes {
                    name: model.clone(),
                    ..Default::default()
                });
                attrs.classifications = classes.iter().cloned().collect();
            }
            pre
        });

    // Snapshot the decision ledger *before* this apply writes any rows, so the
    // dynamic breakers (autonomy-budget burn, active freezes) reflect only
    // prior history. The snapshot is taken through `open_read_only` FIRST:
    // readers skip the advisory write lock (see rocky-core/tests/state_lock.rs),
    // so a concurrent run holding the writer lock cannot blind the
    // freeze/budget projection. The reader handle is dropped before the write
    // handle below is opened — redb forbids two live handles on one file
    // within a process.
    //
    // A [`GateLedger::Store`] caller (a ledger-seam attempt, #1242) already
    // holds the only handle this process may open on the file — the freshly
    // downloaded store — so the snapshot and the record sink both go through
    // it.
    let owned_ledger: Option<StateStore>;
    let staged = match ledger {
        GateLedger::Staged(_, rows) => Some(rows),
        GateLedger::Path(_) | GateLedger::Store(_) => None,
    };
    let (prior_snapshot, ledger): (Option<Vec<PolicyDecisionRecord>>, Option<&StateStore>) =
        match ledger {
            GateLedger::Path(state_path) => {
                let prior_snapshot: Option<Vec<PolicyDecisionRecord>> =
                    StateStore::open_read_only(state_path)
                        .ok()
                        .and_then(|reader| reader.list_policy_decisions().ok());

                // Ledger write handle, opened with a bounded retry on transient
                // advisory-lock contention. Finding 6 (scoped, red-team round 6):
                // budget / `verify_after` durability is enforced PER WINNING RULE
                // in the record sink below — a dropped decision row for a rule
                // that actually governs a touched target fails closed, while an
                // ordinary audit-row hiccup never blocks the apply. So an
                // UNRELATED budget rule for a different target no longer forces a
                // false-deny.
                owned_ledger = open_ledger_for_gate(state_path, principal).ok();

                // Rare fallback: the read-only open lost a transient redb open
                // race but a write handle succeeded — snapshot through it rather
                // than reading nothing.
                let prior_snapshot = prior_snapshot.or_else(|| {
                    owned_ledger
                        .as_ref()
                        .and_then(|s| s.list_policy_decisions().ok())
                });
                (prior_snapshot, owned_ledger.as_ref())
            }
            GateLedger::Store(store) => (store.list_policy_decisions().ok(), Some(store)),
            // As for `Path`, but the write handle is dropped again: the caller
            // opens its own to record the rows.
            GateLedger::Staged(state_path, _) => {
                let prior_snapshot = StateStore::open_read_only(state_path)
                    .ok()
                    .and_then(|reader| reader.list_policy_decisions().ok())
                    .or_else(|| {
                        open_ledger_for_gate(state_path, principal)
                            .ok()
                            .and_then(|store| store.list_policy_decisions().ok())
                    });
                (prior_snapshot, None)
            }
        };

    let snapshot_unreadable = prior_snapshot.is_none();
    let prior_decisions: Vec<PolicyDecisionRecord> = prior_snapshot.unwrap_or_default();

    // Fail closed: one of these tables may be named like a model whose
    // attributes a deny or a freeze is scoped by, and nothing can say.
    if let Some(reason) = attributes_unknown {
        let undecidable = touched.iter().find(|(name, capability)| {
            policy::needs_model_attributes(
                &policy,
                principal,
                **capability,
                name,
                &prior_decisions,
                marker_freezes,
            )
        });
        if let Some((name, _)) = undecidable {
            return PolicyGate::Deny {
                model: name.clone(),
                rule_id: None,
                reason: format!(
                    "fail-closed: a rule or freeze is scoped by model attributes, and {reason}"
                ),
            };
        }
        warn!(
            target: "rocky::policy",
            %reason,
            "no rule or freeze reads model attributes, so the tables are gated by name only"
        );
    }

    // A `--dag` table whose name a graph model holds, and no known model of
    // this directory does, is that model: its own group judged it, so its bare
    // name is not judged here. A directory that does not compile knows no
    // model; the refusal above has already met the names it could decide.
    let dag_judged: BTreeMap<String, PolicyCapability>;
    let touched = match subjects {
        GateSubjects::DagTables { held, .. } => {
            dag_judged = touched
                .iter()
                .filter(|(name, _)| !held.contains(*name) || attrs_map.contains_key(*name))
                .map(|(name, capability)| (name.clone(), *capability))
                .collect();
            &dag_judged
        }
        _ => touched,
    };

    // Dual evaluation (FF-WP1 fix round 2, item 1): probe BOTH candidate
    // attribute sets purely (no rows written) and let the more restrictive
    // verdict pick the set the recording evaluation below runs over. Ties —
    // including the common case where the redraft changed no classification —
    // keep the post-image, so behavior without a strictly-tighter pre-image
    // is byte-identical to a plain evaluation.
    let probe = |touched: &BTreeMap<String, PolicyCapability>,
                 attrs: &BTreeMap<String, ModelAttributes>| {
        evaluate_apply_policy_core(
            &policy,
            plan_id,
            principal,
            actor,
            touched,
            attrs,
            subjects,
            &prior_decisions,
            marker_freezes,
            snapshot_unreadable,
            |_| {},
        )
    };
    // A table named like a model in more than one directory is judged with
    // each model's attributes. It is also judged by name alone when no glob
    // selects its model, and by a `--dag` apply always. The
    // view is picked per name, so each row records that table's own stricter
    // verdict. A name a graph model holds is never judged by its bare name.
    let mut looser_views = Vec::new();
    if let GateSubjects::DagTables {
        or_by_name, held, ..
    } = subjects
    {
        let candidates: BTreeMap<String, Vec<Option<ModelAttributes>>> = touched
            .keys()
            .map(|name| {
                let mut views: Vec<Option<ModelAttributes>> = directory_views
                    .iter()
                    .filter_map(|view| view.get(name).cloned().map(Some))
                    .collect();
                if !held.contains(name) && (or_by_name || !selected_names.contains(name)) {
                    views.push(None);
                }
                (name.clone(), views)
            })
            .filter(|(_, views)| views.len() > 1)
            .collect();
        looser_views = keep_strictest_view(&candidates, &mut attrs_map, |name, view| {
            let one = BTreeMap::from([(name.to_string(), *touched.get(name)?)]);
            let attrs: BTreeMap<String, ModelAttributes> = view
                .map(|view| (name.to_string(), view.clone()))
                .into_iter()
                .collect();
            let mut row = None;
            evaluate_apply_policy_core(
                &policy,
                plan_id,
                principal,
                actor,
                &one,
                &attrs,
                subjects,
                &prior_decisions,
                marker_freezes,
                snapshot_unreadable,
                |record| row = Some(record.clone()),
            );
            row
        });
    }
    let (eval_attrs, pre_image_won) = match &pre_attrs_map {
        None => (&attrs_map, false),
        Some(pre_attrs) => {
            let post_gate = probe(touched, &attrs_map);
            let pre_gate = probe(touched, pre_attrs);
            if gate_rank(&pre_gate) > gate_rank(&post_gate) {
                (pre_attrs, true)
            } else {
                (&attrs_map, false)
            }
        }
    };

    let failures = RowWriteFailures::default();
    for row in &looser_views {
        match staged {
            Some(rows) => rows.borrow_mut().push(row.clone()),
            None => failures.record(ledger, &policy, row),
        }
    }
    let gate = evaluate_apply_policy_core(
        &policy,
        plan_id,
        principal,
        actor,
        touched,
        eval_attrs,
        subjects,
        &prior_decisions,
        marker_freezes,
        snapshot_unreadable,
        |record| match staged {
            Some(rows) => rows.borrow_mut().push(record.clone()),
            None => failures.record(ledger, &policy, record),
        },
    );
    let gate = failures.refuse(gate, principal, touched);
    if !pre_image_won {
        return gate;
    }
    // The pre-image evaluation was strictly more restrictive — say so, so the
    // surfaced reason explains why a rule matched classifications the on-disk
    // sidecar no longer (or does not yet) shows.
    let pre_image_suffix = "; pre-image evaluation: this verdict matched the classifications the \
                            model's PRIOR sidecar carried — an edit through this seam is governed \
                            by the most restrictive of its before and after states, so a redraft \
                            can neither erase its way out of a classification-matched rule nor \
                            add its way out of an exclusion-matched one";
    match gate {
        PolicyGate::RequireReview {
            model,
            rule_id,
            reason,
        } => PolicyGate::RequireReview {
            model,
            rule_id,
            reason: format!("{reason}{pre_image_suffix}"),
        },
        PolicyGate::Deny {
            model,
            rule_id,
            reason,
        } => PolicyGate::Deny {
            model,
            rule_id,
            reason: format!("{reason}{pre_image_suffix}"),
        },
        other => other,
    }
}

/// How long an agent's policy gate waits for the ledger writer lock before it
/// gives up and the gate denies. A `rocky run` holds that lock for seconds to
/// minutes, so the short default wait would deny almost every agent apply
/// made during a run.
#[cfg(not(test))]
const AGENT_LEDGER_LOCK_WAIT: std::time::Duration = std::time::Duration::from_secs(10);
/// Shorter under test, so the tests that hold the writer lock on purpose do
/// not each wait the full production bound.
#[cfg(test)]
const AGENT_LEDGER_LOCK_WAIT: std::time::Duration = std::time::Duration::from_millis(2500);

/// The longest single sleep between ledger open attempts under
/// [`AGENT_LEDGER_LOCK_WAIT`].
const AGENT_LEDGER_RETRY_MAX_SLEEP: std::time::Duration = std::time::Duration::from_secs(1);

/// Open the decision ledger for writing with a bounded retry on transient
/// advisory-lock contention (a concurrent run briefly holding the writer lock).
/// Mirrors the download-publish lock retry. Fail-closed: propagates the last
/// error after the retries are exhausted.
fn open_ledger_with_retry(state_path: &Path) -> Result<StateStore, rocky_core::state::StateError> {
    open_ledger_with_retry_schedule(state_path, |attempt, _elapsed| {
        // Five attempts, sleeping 20, 40, 60 and 80 ms between them.
        (attempt < 5).then(|| std::time::Duration::from_millis(20 * u64::from(attempt)))
    })
}

/// [`open_ledger_with_retry`] with the wait the policy gate gives
/// `principal`. An agent waits up to [`AGENT_LEDGER_LOCK_WAIT`], with
/// doubling sleeps, because a lost decision row denies its apply. A human
/// keeps the short wait: a lost human row only logs a warning.
fn open_ledger_for_gate(
    state_path: &Path,
    principal: PolicyPrincipal,
) -> Result<StateStore, rocky_core::state::StateError> {
    match principal {
        PolicyPrincipal::Human => open_ledger_with_retry(state_path),
        PolicyPrincipal::Agent => {
            open_ledger_with_retry_schedule(state_path, |attempt, elapsed| {
                let remaining = AGENT_LEDGER_LOCK_WAIT.checked_sub(elapsed)?;
                if remaining.is_zero() {
                    return None;
                }
                let backoff = std::time::Duration::from_millis(50)
                    .saturating_mul(1 << attempt.min(5))
                    .min(AGENT_LEDGER_RETRY_MAX_SLEEP);
                Some(backoff.min(remaining))
            })
        }
    }
}

/// The retry loop behind [`open_ledger_with_retry`] and
/// [`open_ledger_for_gate`]. `next_sleep(attempt, elapsed)` returns the sleep
/// before the next attempt, or `None` to stop. `attempt` counts from 1.
fn open_ledger_with_retry_schedule(
    state_path: &Path,
    next_sleep: impl Fn(u32, std::time::Duration) -> Option<std::time::Duration>,
) -> Result<StateStore, rocky_core::state::StateError> {
    use rocky_core::state::StateError;
    let started = std::time::Instant::now();
    let mut attempt: u32 = 1;
    loop {
        match StateStore::open(state_path) {
            Ok(store) => return Ok(store),
            Err(e) => {
                // Only retry TRANSIENT advisory-lock contention (a concurrent
                // writer briefly holding the lock). A permanent error (schema
                // mismatch, version parse, lock I/O, a corrupt file, …) is returned
                // immediately — retrying it merely delays the correct failure
                // (red-team round 6).
                let transient = matches!(
                    e,
                    StateError::LockHeldByOther { .. } | StateError::Busy { .. }
                );
                if !transient {
                    return Err(e);
                }
                let Some(sleep) = next_sleep(attempt, started.elapsed()) else {
                    return Err(e);
                };
                std::thread::sleep(sleep);
                attempt = attempt.saturating_add(1);
            }
        }
    }
}

/// A fail-closed `Deny` for a budget-relevant decision whose ledger row could
/// not be durably persisted — the autonomy-budget / verify_after pair must be
/// durable, so the mutation is refused rather than proceeding with an incomplete
/// budget trail (finding 6).
/// The fixed text the fail-closed floor in [`evaluate_apply_policy_core`]
/// writes at the end of its `deny` reason. Unchanged since the floor shipped
/// (#1084), so the review queue can recognise a floor deny on a ledger row
/// written before [`PolicyDecisionRecord::fail_closed`] existed, or by an
/// older binary on a shared ledger. Do not reword it.
pub(crate) const FAIL_CLOSED_FLOOR_MARKER: &str =
    "(fail-closed deny; a review marker cannot satisfy it)";

/// Fail closed when a governed (agent) decision row could not be recorded
/// (`write_failed`).
///
/// The ledger row is the audit trail for a governed mutation. An `allow` or a
/// `require_review` (which a review marker can satisfy) would let the mutation
/// proceed with no row, so either becomes a `deny`. A `deny` already refuses
/// and keeps its own reason. Gates that record no rows pass through.
fn refuse_unrecorded_gate(
    gate: PolicyGate,
    write_failed: bool,
    principal: PolicyPrincipal,
    touched: &BTreeMap<String, PolicyCapability>,
) -> PolicyGate {
    // A human is never gated in v0, so a human apply is not governed: its
    // verdict stands and the lost row is only the warning above.
    let governed = match principal {
        PolicyPrincipal::Agent => true,
        PolicyPrincipal::Human => false,
    };
    if !write_failed || !governed {
        return gate;
    }
    let (model, rule_id) = match gate {
        PolicyGate::Allow => (
            touched
                .keys()
                .next()
                .cloned()
                .unwrap_or_else(|| "*".to_string()),
            None,
        ),
        PolicyGate::RequireReview { model, rule_id, .. } => (model, rule_id),
        PolicyGate::NotConfigured | PolicyGate::Unloadable { .. } | PolicyGate::Deny { .. } => {
            return gate;
        }
    };
    PolicyGate::Deny {
        model,
        rule_id,
        reason: "fail-closed: the policy decision could not be recorded to the state store \
                 ledger, so this governed mutation is refused rather than run without its \
                 audit row. Retry when the state store is writable and not contended."
            .to_string(),
    }
}

fn fail_closed_budget_gate(touched: &BTreeMap<String, PolicyCapability>, why: &str) -> PolicyGate {
    PolicyGate::Deny {
        model: touched
            .keys()
            .next()
            .cloned()
            .unwrap_or_else(|| "*".to_string()),
        rule_id: None,
        reason: format!(
            "fail-closed: {why} — the autonomy-budget / verify_after decision pair must be \
             durable so a failed apply burns the budget, so this mutation is refused. Retry when \
             the state store is not contended."
        ),
    }
}

/// Ledger-through-a-held-handle variant of [`evaluate_apply_policy`].
///
/// The in-`run` replication gate (D) fires while `commands::run::run` already
/// holds an open write handle on the state store. Re-opening the same store
/// in-process would collide (`DatabaseAlreadyOpen` on the reader, advisory
/// `LockHeldByOther` on the writer) and spuriously mark the snapshot
/// unreadable — which the fail-closed D3 floor would then turn into a bogus
/// `deny` for *every* agent replication, even under `allow`. So the snapshot
/// and the decision-row writes both go through the caller's already-open
/// `ledger`, never a fresh open.
#[allow(clippy::too_many_arguments)]
pub(crate) fn evaluate_apply_policy_with_store(
    policy: Option<&rocky_core::config::PolicyConfig>,
    plan_id: &str,
    principal: PolicyPrincipal,
    actor: &PrincipalRef,
    touched: &BTreeMap<String, PolicyCapability>,
    empty_touched: EmptyTouched,
    models_dir: &Path,
    models_glob: Option<&str>,
    target_dialects: &rocky_compiler::operand_check::TargetDialects,
    ledger: &StateStore,
    marker_freezes: &[rocky_core::freeze_marker::ActiveMarkerFreeze],
    subjects: GateSubjects<'_>,
    recorded: &mut Vec<PolicyDecisionRecord>,
) -> PolicyGate {
    // Finding 1: takes the SAME `[policy]` snapshot `run` already holds (its L1212
    // `rocky_cfg`), not a reload — the in-run replication gate must evaluate the
    // config `run` executed against, not one a mid-run `rocky.toml` swap points at.
    //
    // A `models` glob is compiled below, with every other pipeline's, so that
    // one that does not compile refuses only where an attribute could decide.
    let reads_globs = matches!(
        subjects,
        GateSubjects::ReplicationTargets { places, .. }
            if places.iter().any(|place| place.glob.is_some())
    );
    let (policy, mut attrs_map) = match resolve_policy_and_attrs(
        policy,
        touched,
        empty_touched,
        if reads_globs {
            None
        } else {
            subjects.attribute_dir(models_dir)
        },
        models_glob,
        target_dialects,
        subjects.external_dependencies(),
    ) {
        Ok(pair) => pair,
        Err(gate) => return gate,
    };

    // Snapshot + record through the held handle. A genuine list error (real
    // corruption, not an in-process collision) still fails closed for agents.
    let prior = ledger.list_policy_decisions();
    let snapshot_unreadable = prior.is_err();
    let prior_decisions = prior.unwrap_or_default();

    // A replication target can be named like a model of any pipeline's models
    // directory, also one its glob does not select (#3237).
    let mut looser_views: Vec<PolicyDecisionRecord> = Vec::new();
    if let GateSubjects::ReplicationTargets { external, places } = subjects {
        let names: BTreeSet<&String> = touched.keys().collect();
        let max_downstreams = policy
            .rules
            .iter()
            .any(|rule| rule.scope.max_downstreams.is_some());
        let views = replication_target_views(
            places,
            &attrs_map,
            &names,
            max_downstreams,
            target_dialects,
            external,
        );
        // Fail closed only where an attribute could decide.
        for (name, reason) in &views.unknown {
            let Some(capability) = touched.get(name) else {
                continue;
            };
            if policy::needs_model_attributes(
                &policy,
                principal,
                *capability,
                name,
                &prior_decisions,
                marker_freezes,
            ) {
                return PolicyGate::Deny {
                    model: name.clone(),
                    rule_id: None,
                    reason: format!(
                        "fail-closed: a rule or freeze is scoped by model attributes, \
                         and {reason}"
                    ),
                };
            }
            warn!(
                target: "rocky::policy",
                %reason,
                table = %name,
                "no rule or freeze reads model attributes, so the table is gated without them"
            );
        }
        looser_views = keep_strictest_view(&views.candidates, &mut attrs_map, |name, view| {
            let capability = *touched.get(name)?;
            let one = BTreeMap::from([(name.to_string(), capability)]);
            let attrs: BTreeMap<String, ModelAttributes> = view
                .map(|view| (name.to_string(), view.clone()))
                .into_iter()
                .collect();
            let mut row = None;
            evaluate_apply_policy_core(
                &policy,
                plan_id,
                principal,
                actor,
                &one,
                &attrs,
                subjects,
                &prior_decisions,
                marker_freezes,
                snapshot_unreadable,
                |record| row = Some(record.clone()),
            );
            row
        });
    }

    let write_failed = std::cell::Cell::new(false);
    let mut record = |record: &PolicyDecisionRecord| match ledger.record_policy_decision(record) {
        Ok(()) => recorded.push(record.clone()),
        Err(e) => {
            write_failed.set(true);
            warn!(
                target: "rocky::policy",
                error = %e,
                "fail-closed: could not record a policy decision to the ledger"
            );
        }
    };
    for row in &looser_views {
        record(row);
    }
    let gate = evaluate_apply_policy_core(
        &policy,
        plan_id,
        principal,
        actor,
        touched,
        &attrs_map,
        subjects,
        &prior_decisions,
        marker_freezes,
        snapshot_unreadable,
        &mut record,
    );
    refuse_unrecorded_gate(gate, write_failed.get(), principal, touched)
}

/// Given an ALREADY-RESOLVED `[policy]` block, compile the per-model attributes,
/// or return an early [`PolicyGate`] — `NotConfigured` when there is no policy;
/// when `touched` is empty, `Allow` for [`EmptyTouched::NoOp`] (a genuine no-op
/// executes nothing) and `Deny` for [`EmptyTouched::Refuse`].
pub(crate) fn resolve_policy_and_attrs(
    policy: Option<&rocky_core::config::PolicyConfig>,
    touched: &BTreeMap<String, PolicyCapability>,
    empty_touched: EmptyTouched,
    // `None`: the keys name no compiled model, so no attributes are loaded.
    models_dir: Option<&Path>,
    models_glob: Option<&str>,
    target_dialects: &rocky_compiler::operand_check::TargetDialects,
    // See [`model_attributes`].
    external_dependencies: &BTreeSet<String>,
) -> std::result::Result<
    (
        rocky_core::config::PolicyConfig,
        BTreeMap<String, ModelAttributes>,
    ),
    PolicyGate,
> {
    let Some(policy) = policy else {
        return Err(PolicyGate::NotConfigured);
    };
    // An empty touched set allows only when the caller vouched that its set
    // lists exactly what it mutates (`NoOp`: the plan executes nothing). A
    // no-change-but-executing plan is never empty here — see the touched-set
    // synthesis in `EmbeddedCapabilities::touched`. Any other caller is refused,
    // so a caller with no model set cannot skip every `deny` rule by accident.
    if touched.is_empty() {
        return Err(match empty_touched {
            EmptyTouched::NoOp => PolicyGate::Allow,
            EmptyTouched::Refuse => PolicyGate::Deny {
                model: "*".to_string(),
                rule_id: None,
                reason: "fail-closed: the policy gate received an empty touched set from a \
                         caller that always has something to gate, so no rule could be \
                         evaluated; the mutation is refused"
                    .to_string(),
            },
        });
    }
    let Some(models_dir) = models_dir else {
        return Ok((policy.clone(), BTreeMap::new()));
    };
    let attrs = match model_attributes(
        models_dir,
        models_glob,
        target_dialects,
        external_dependencies,
    ) {
        Ok(attrs) => attrs,
        // Fail CLOSED: a gate that cannot establish model attributes refuses,
        // it does not evaluate attribute-scoped rules against defaults.
        Err(reason) => {
            return Err(PolicyGate::Deny {
                model: "*".to_string(),
                rule_id: None,
                reason,
            });
        }
    };
    Ok((policy.clone(), attrs))
}

/// What the keys of a gate's `touched` map name. The map holds strings; only
/// the caller knows whether they are the compiled project's models or a
/// replication's target tables, and the row the gate records must not call a
/// target a model. A target that happens to share a compiled model's name
/// still matches that model's policy attributes (the plane's standing rule),
/// but it is not that model, and a consumer that read the row's `models` as
/// a licence to sample would read the wrong thing (#1815).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum GateSubjects<'a> {
    /// Every key is a model of the compiled project (run/apply, backfill, gc,
    /// restore, the MCP propose gate).
    CompiledModels,
    /// Like `CompiledModels`, for a `--dag` graph: the models directory is
    /// compiled with these names, which the graph provides outside it.
    DagModels(&'a BTreeSet<String>),
    /// Like `DagModels`, for the gate of a direct `rocky run`: a model's
    /// downstream counts cover its whole models directory, not only the files
    /// the glob selects (see [`widen_downstream_counts`]).
    RunModels(&'a BTreeSet<String>),
    /// Keys are tables written outside the transformation models: the seeds
    /// and the snapshot, load and quality writes of a `--dag` graph, and the
    /// writes of a snapshot, load or quality run or apply. A table named like
    /// a model in the folder of any of the `places` takes that model's
    /// attributes. One that no place's glob selects is also judged by name
    /// alone, and the stricter verdict is kept. The gated command does not run
    /// those files for the table, so one that does not compile refuses only
    /// when a rule or freeze reads attributes, or always with `must_compile`.
    DagTables {
        external: &'a BTreeSet<String>,
        must_compile: bool,
        /// Judge by name alone also a table whose model a glob selects, so a
        /// model's attributes only add to the gate (the `--dag` apply).
        or_by_name: bool,
        /// The names the graph's models have. Such a table is judged here
        /// only with the attributes of a same-named model of the `places`,
        /// never by its bare name; without one, its model's own group judged
        /// it.
        held: &'a BTreeSet<String>,
        /// Where a table's attributes come from; see [`config_model_places`].
        places: &'a [ModelPlace],
    },
    /// Keys are replication target table names, gated under bare `apply`.
    /// The set holds the names a `--dag` graph provides outside the models
    /// directory, so the attribute compile matches the gate's up-front one
    /// (empty outside `--dag`).
    ReplicationTargets {
        external: &'a BTreeSet<String>,
        /// As for [`GateSubjects::DagTables`].
        places: &'a [ModelPlace],
    },
    /// No compiled model describes the keys and no models directory is read
    /// for them: the empty group of a `--dag` apply. Its tables are
    /// [`GateSubjects::DagTables`].
    Unmodelled,
    /// Only the keys in this set were resolved to compiled models; any other
    /// key is a target string the caller kept verbatim because it could not
    /// be mapped (promote: an FQN the current project no longer targets;
    /// maintenance: a table no model targets). A verbatim FQN can equal a
    /// dotted model's name — `corp.prod.orders` is a legal model name — and
    /// the attribute map would then hold it, so membership there is not
    /// enough (#1815, review rounds four and five).
    Resolved(&'a BTreeSet<String>),
}

/// What a direct run's gate keys name: [`GateSubjects`] without the borrowed
/// names, so the remote-ledger seam can own it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RunKeys<'h> {
    /// See [`GateSubjects::RunModels`].
    Models,
    /// See [`GateSubjects::DagTables`].
    DagTables {
        must_compile: bool,
        held: &'h BTreeSet<String>,
        places: &'h [ModelPlace],
    },
}

impl<'h> RunKeys<'h> {
    fn subjects<'a>(self, external: &'a BTreeSet<String>) -> GateSubjects<'a>
    where
        'h: 'a,
    {
        match self {
            RunKeys::Models => GateSubjects::RunModels(external),
            RunKeys::DagTables {
                must_compile,
                held,
                places,
            } => GateSubjects::DagTables {
                external,
                must_compile,
                or_by_name: false,
                held,
                places,
            },
        }
    }
}

impl<'a> GateSubjects<'a> {
    /// The names the models compile treats as provided from outside.
    fn external_dependencies(self) -> &'a BTreeSet<String> {
        static NONE: BTreeSet<String> = BTreeSet::new();
        match self {
            GateSubjects::DagModels(names)
            | GateSubjects::RunModels(names)
            | GateSubjects::ReplicationTargets {
                external: names, ..
            }
            | GateSubjects::DagTables {
                external: names, ..
            } => names,
            GateSubjects::CompiledModels | GateSubjects::Unmodelled | GateSubjects::Resolved(_) => {
                &NONE
            }
        }
    }

    /// The directory to load model attributes from, if the subjects have any.
    fn attribute_dir(self, models_dir: &Path) -> Option<&Path> {
        (!matches!(self, GateSubjects::Unmodelled)).then_some(models_dir)
    }
}

/// The per-model evaluation loop shared by [`evaluate_apply_policy`] and
/// [`evaluate_apply_policy_with_store`]. The snapshot and the record sink are
/// supplied by the caller so the two variants differ only in how they reach the
/// ledger (fresh open vs. a held handle).
#[allow(clippy::too_many_arguments)]
pub(crate) fn evaluate_apply_policy_core(
    policy: &rocky_core::config::PolicyConfig,
    plan_id: &str,
    principal: PolicyPrincipal,
    actor: &PrincipalRef,
    touched: &BTreeMap<String, PolicyCapability>,
    attrs_map: &BTreeMap<String, ModelAttributes>,
    subjects: GateSubjects<'_>,
    prior_decisions: &[PolicyDecisionRecord],
    // The projected durable freeze-marker set, hoisted at the async command
    // entry. OR-ed with the ledger freeze projection inside
    // `autonomy_degradation` — a marker-only freeze must deny even when the
    // ledger row was erased by a concurrent whole-blob state upload.
    marker_freezes: &[rocky_core::freeze_marker::ActiveMarkerFreeze],
    // Fail-closed floor: when the snapshot is genuinely unreadable (a corrupt /
    // forward-incompatible store, or a real cross-process run holding a live
    // redb handle so even the read-only open exhausts its retries), an AGENT
    // mutation cannot be trusted — an active freeze / exhausted budget would be
    // invisible. It is HARD-REFUSED (deny), not `require_review` (which a
    // pre-existing review marker could satisfy and so bypass the freeze).
    snapshot_unreadable: bool,
    mut record: impl FnMut(&PolicyDecisionRecord),
) -> PolicyGate {
    let now = chrono::Utc::now();
    let mut worst: Option<PolicyGate> = None;
    for (model, capability) in touched {
        let owned;
        // Whether the subject is a model of the compiled project. The same
        // field carries a replication target's table name and, on plan-level
        // rows, a label; only a compiled model is a graph key, and only the
        // producer knows that for certain, so it records it (#1815). Being
        // in the attribute map is not enough: a target named like a model
        // is in it too, which is why the caller says what its keys are.
        let compiled_model = match subjects {
            GateSubjects::CompiledModels
            | GateSubjects::DagModels(_)
            | GateSubjects::RunModels(_) => attrs_map.contains_key(model),
            GateSubjects::ReplicationTargets { .. }
            | GateSubjects::DagTables { .. }
            | GateSubjects::Unmodelled => false,
            GateSubjects::Resolved(resolved) => {
                resolved.contains(model) && attrs_map.contains_key(model)
            }
        };
        let attrs = match attrs_map.get(model) {
            Some(a) => a,
            None => {
                // Model not in the compiled project (e.g. removed on the head
                // side): evaluate against a bare-named model so it still meets
                // the default posture rather than silently escaping.
                owned = ModelAttributes {
                    name: model.clone(),
                    ..Default::default()
                };
                &owned
            }
        };

        // Static base decision, then the dynamic ledger-aware tightening
        // (freeze → deny; exhausted budget → require_review). The post-step
        // never widens the base and never changes the winning rule.
        let decision = policy::evaluate(policy, principal, *capability, attrs);
        let (mut effect, degradation) = policy::autonomy_degradation(
            decision.effect,
            decision.matched_rule,
            policy,
            principal,
            attrs,
            prior_decisions,
            marker_freezes,
            now,
        );
        let mut reason = decision.reason;
        if let Some(suffix) = degradation.reason_suffix() {
            reason.push_str("; ");
            reason.push_str(&suffix);
        }
        // Set only where an operational state, not the policy, turns a
        // non-deny into a deny: an active freeze (ledger row or marker), or
        // the floor below. Both are transient and say nothing about whether
        // the plan needs review, so such a deny must not supersede an older
        // `require_review` in the queue. A policy `deny` that happens to meet
        // a freeze or an unreadable ledger stays a policy verdict.
        let mut fail_closed = decision.effect != PolicyEffect::Deny
            && effect == PolicyEffect::Deny
            && matches!(degradation, policy::AutonomyDegradation::Frozen { .. });
        if snapshot_unreadable
            && principal == PolicyPrincipal::Agent
            && effect != PolicyEffect::Deny
        {
            effect = PolicyEffect::Deny;
            fail_closed = true;
            reason.push_str(
                "; policy ledger unreadable — freeze/budget state unverifiable, agent mutation \
                 refused ",
            );
            reason.push_str(FAIL_CLOSED_FLOOR_MARKER);
        }

        record(&PolicyDecisionRecord {
            approval: None,
            seq: 0,
            // The gate decided this set on purpose: an empty one says "no
            // compiled model here", and the queue must not re-resolve it.
            keys_recorded: true,
            fail_closed,
            models: if compiled_model {
                vec![model.clone()]
            } else {
                Vec::new()
            },
            timestamp: now,
            plan_id: plan_id.to_string(),
            principal,
            capability: *capability,
            model: model.clone(),
            effect,
            rule_id: decision.matched_rule,
            reason: reason.clone(),
            // A plain evaluation row carries no verify_after; the post-apply
            // verification writes its own custody row.
            verify_after: Vec::new(),
            // Ordinary apply/promote evaluation — no auto-apply custody.
            auto_apply: None,
            // Who acted (RV4-P1). A label, not an enforcement input.
            principal_ref: Some(actor.clone()),
        });

        let gate = match effect {
            PolicyEffect::Allow => PolicyGate::Allow,
            PolicyEffect::RequireReview => PolicyGate::RequireReview {
                model: model.clone(),
                rule_id: decision.matched_rule,
                reason,
            },
            PolicyEffect::Deny => PolicyGate::Deny {
                model: model.clone(),
                rule_id: decision.matched_rule,
                reason,
            },
        };
        // Keep the most-restrictive gate: deny > require_review > allow.
        if worst
            .as_ref()
            .map(|w| gate_rank(&gate) > gate_rank(w))
            .unwrap_or(true)
        {
            worst = Some(gate);
        }
    }

    worst.unwrap_or(PolicyGate::Allow)
}

/// Restrictiveness rank for aggregating per-model [`PolicyGate`]s.
fn gate_rank(gate: &PolicyGate) -> u8 {
    match gate {
        PolicyGate::NotConfigured => 0,
        PolicyGate::Allow => policy::effect_rank(PolicyEffect::Allow),
        PolicyGate::RequireReview { .. } => policy::effect_rank(PolicyEffect::RequireReview),
        PolicyGate::Deny { .. } => policy::effect_rank(PolicyEffect::Deny),
        // Above `Deny`: an unreadable config might have denied, and the
        // aggregate keeps the MOST restrictive outcome. Ranking it any lower
        // would let a readable `allow` on another model out-vote it.
        PolicyGate::Unloadable { .. } => u8::MAX,
    }
}

/// The `(model, capability)` set the policy plane evaluates for a run-shaped
/// plan (`Run` / `AiAuthored`).
///
/// `executable_models` is the set the apply will actually execute — for
/// `Run` / `AiAuthored` it is re-derived from a fresh compile narrowed by the
/// plan's `--model` selection (see [`run_executable_models`]); for a
/// `Backfill` it is the composed rebuild closure (`run_plan.models`, which is
/// authoritative there). It is **never** the plan's informational `models`
/// list, which serde-defaults to empty and can over-list — gating on that is a
/// fail-open in both directions (see [`EmbeddedCapabilities::touched`]).
fn touched_models_for_run(
    plan: &PersistedPlan,
    executable_models: &[String],
) -> BTreeMap<String, PolicyCapability> {
    plan.embedded_capabilities().touched(executable_models)
}

/// Resolve the model directory and file glob the run executor will use.
pub(crate) fn run_model_selection(
    config: &rocky_core::config::RockyConfig,
    config_path: &Path,
    run_plan: &RunPlan,
) -> Result<(PathBuf, Option<String>)> {
    // Model-only execution gives an explicit `--models` directory precedence
    // over the owning pipeline's configured glob. The apply-time gate must make
    // the same choice or it can evaluate one same-named model's attributes and
    // execute another.
    if run_plan.model.is_some()
        && let Some(models_dir) = run_plan.models_dir.as_deref()
    {
        return Ok((PathBuf::from(models_dir), None));
    }

    let pipeline = match run_plan.pipeline.as_deref() {
        Some(name) => config.pipelines.get(name),
        None => config.pipelines.values().find(|pipeline| {
            matches!(
                pipeline,
                rocky_core::config::PipelineConfig::Transformation(_)
            )
        }),
    };
    if let Some(rocky_core::config::PipelineConfig::Transformation(tx)) = pipeline {
        let models_dir = match crate::models_loader::locate_models_dir(&tx.models, config_path)? {
            crate::models_loader::ModelsDir::Present(dir)
            | crate::models_loader::ModelsDir::Absent(dir) => dir,
        };
        let models_glob = crate::models_loader::resolved_models_glob(&tx.models, config_path);
        return Ok((models_dir, Some(models_glob)));
    }

    Ok((
        PathBuf::from(run_plan.models_dir.as_deref().unwrap_or("models")),
        None,
    ))
}

/// [`run_model_selection`] for a project at `root`, anchoring a directory the
/// plan names itself (`--models`, or the `models` default) at `root` exactly
/// once, as [`super::approval_scope::approval_scope_at`] does for the
/// pre-execution check. A directory resolved from the config is already
/// anchored by `config_path`; an absolute directory is kept as is. The CLI
/// passes the absolute cwd as `root`, so its behaviour does not change.
pub(crate) fn run_model_selection_at(
    config: &rocky_core::config::RockyConfig,
    root: &Path,
    config_path: &Path,
    run_plan: &RunPlan,
) -> Result<(PathBuf, Option<String>)> {
    let (models_dir, models_glob) = run_model_selection(config, config_path, run_plan)?;
    // A glob comes back exactly when the directory was resolved from a
    // pipeline in the config.
    let models_dir = if models_glob.is_none() {
        root.join(models_dir)
    } else {
        models_dir
    };
    Ok((models_dir, models_glob))
}

/// The models directory an apply hands `run`, anchored at `root` the way
/// [`run_model_selection_at`] anchors the gate's (#2328).
///
/// `run` reads a plan-named directory (`--models`) as given, and falls back to
/// a bare `models` for `--model` and `--all` when no transformation pipeline
/// supplies a glob. Both are relative to the cwd, so a root that is not the
/// cwd would gate one directory and execute another. A plan-named directory
/// is joined to `root`; the bare fallback is replaced by the gate's own
/// `<root>/models`. `run` keys several checks on whether a directory was
/// passed at all, so the fallback is only filled in where `run` would read
/// `models` anyway, and a pipeline glob is never overridden. The CLI passes
/// the absolute cwd as `root`, so its behaviour does not change.
fn run_models_dir(
    root: &Path,
    run_plan: &RunPlan,
    selected_dir: &Path,
    selected_glob: Option<&str>,
) -> Option<PathBuf> {
    match run_plan.models_dir.as_deref() {
        Some(dir) => Some(root.join(dir)),
        None if selected_glob.is_none() && (run_plan.model.is_some() || run_plan.run_all) => {
            Some(selected_dir.to_path_buf())
        }
        None => None,
    }
}

/// The models directory a backfill plan executes: the plan's own directory,
/// or the `models` default, anchored at `root` exactly once (#2336).
///
/// A backfill reads no pipeline glob, so this is its whole selection. Review,
/// the apply-time models check, the policy gate and `execute_backfill_set`
/// all take the directory from here, so they read the same models. An
/// absolute directory is kept as is. The CLI passes the absolute cwd as
/// `root`, so its behaviour does not change.
pub(crate) fn backfill_models_dir(root: &Path, run_plan: &RunPlan) -> PathBuf {
    plan_models_dir(root, run_plan.models_dir.as_deref().map(Path::new))
}

/// A models directory a plan names itself (`dir`, or the `models` default),
/// anchored at the project `root` exactly once.
///
/// Making a backfill plan (#2340), applying it, and reviewing it all resolve
/// the plan's directory here, so they read the same models whatever the cwd
/// is. An absolute directory is kept as is. The plan persists `dir` as given,
/// not this anchored form, so a relative `root` is not joined twice.
pub(crate) fn plan_models_dir(root: &Path, dir: Option<&Path>) -> PathBuf {
    root.join(dir.unwrap_or(Path::new("models")))
}

/// Re-derive the set of models a `Run` / `AiAuthored` apply will actually
/// execute, using the same directory, file glob, and `--model` selection.
///
/// The plan's persisted `models` list is informational, so the gate recompiles
/// the real execution selection. A compile failure yields an empty set because
/// the apply's own recompile will fail identically and execute nothing.
pub(crate) fn run_executable_models(
    models_dir: &Path,
    models_glob: Option<&str>,
    run_plan: &RunPlan,
    target_dialects: &rocky_compiler::operand_check::TargetDialects,
) -> Option<Vec<String>> {
    use rocky_compiler::compile::{self, CompilerConfig};
    let config = CompilerConfig {
        models_dir: models_dir.to_path_buf(),
        target_dialects: target_dialects.clone(),
        ..Default::default()
    };
    let result = match models_glob {
        Some(glob) => compile::compile_matching(&config, glob),
        None => compile::compile(&config),
    };
    // A compile that fails cannot say what the apply will execute. `None`
    // makes the caller gate with `EmptyTouched::Refuse`: an unknown set is
    // not an empty one (R12).
    let result = result.ok()?;
    let models = result
        .project
        .models
        .iter()
        .map(|m| m.config.name.clone())
        .filter(|name| {
            run_plan
                .model
                .as_deref()
                .is_none_or(|target| target == name.as_str())
        })
        .collect();
    Some(models)
}

/// The `(model, capability)` set the policy plane evaluates for a `Promote`
/// plan, gated under the bare `promote` verb.
///
/// The `promote` verb — not a `schema_change.*` refinement — is used so a
/// `deny agent promote {…}` rule governs promotions while an `apply`-scoped
/// rule does not accidentally fire on a promote (the refinements are shared
/// between the two verbs).
///
/// The gated set is the **full executable target set** — every target the
/// promote will `CREATE OR REPLACE` (`promote.targets`) unioned with every
/// target the breaking-change findings named. Gating only finding-scoped
/// targets was a fail-open: a `deny agent promote { models = ["X"] }` rule
/// scoped to a target that executes but produced no finding (an unchanged or
/// additive-only target) would silently not fire while its SQL ran. Each FQN
/// is mapped to its logical model name (via a compile of `models_dir`) so a
/// name-scoped rule matches; an FQN that cannot be mapped (project doesn't
/// compile, or the target vanished from the project) stays under its FQN
/// (fail-closed) rather than being dropped.
///
/// Only a plan with no targets **and** no findings — a promote that executes
/// nothing — yields an empty set.
fn touched_models_for_promote(
    promote: &PromotePlan,
    models_dir: &Path,
    models_glob: Option<&str>,
    target_dialects: &rocky_compiler::operand_check::TargetDialects,
) -> (BTreeMap<String, PolicyCapability>, BTreeSet<String>) {
    // The full executable target set: every SQL target plus every target a
    // finding named (a finding target may, in principle, not appear in
    // `targets` — union both so nothing escapes).
    let mut target_fqns: BTreeSet<String> =
        promote.targets.iter().map(|t| t.target.clone()).collect();
    if let Some(findings) = promote.breaking_changes.as_ref() {
        for f in findings {
            target_fqns.insert(f.change.model().to_string());
        }
    }
    if target_fqns.is_empty() {
        return (BTreeMap::new(), BTreeSet::new());
    }
    let target_to_name = compile_target_to_name(models_dir, models_glob, target_dialects);
    // The keys this function RESOLVED to a model, as distinct from the FQNs
    // it kept verbatim. A verbatim FQN can spell a dotted model's name, and
    // the gate must not record it as that model's key (#1815, round four).
    let mut resolved = BTreeSet::new();
    let touched = target_fqns
        .into_iter()
        .map(|fqn| {
            // Map FQN → logical name so a name-scoped rule matches; fail-closed
            // to the FQN when unmappable rather than dropping the target.
            let name = match target_to_name.get(&fqn) {
                Some(name) => {
                    resolved.insert(name.clone());
                    name.clone()
                }
                None => fqn,
            };
            (name, PolicyCapability::Promote)
        })
        .collect();
    (touched, resolved)
}

/// Canonical, process-stable fingerprint of the **compiled-IR projection** that
/// authorization is computed over — the sound close for the gate/execute
/// TOCTOU.
///
/// For each model in the compiled set, hashes a canonical projection =
/// `serde_json::to_value(&ModelConfig)` (which normalises any nested map to
/// sorted-key order — serde_json's `Map` is a `BTreeMap` without the
/// `preserve_order` feature, so this is process-stable across two runs) plus the
/// compiled SQL, assembled **name-sorted** in a `BTreeMap`. Combined with the
/// env-resolved, secret-free config identity ([`config_policy_identity`]), which
/// catches an adapter/target swap with identical model bytes.
///
/// It hashes the **IR**, never file/dir bytes — so it EXCLUDES the state file,
/// locks, namespaced state, caches, and every runtime artifact. (The round-3
/// file-hash attempt hashed `models_dir`, which contains `.rocky-state.redb` —
/// self-invalidating, refuse-everything. This is the fix.)
///
/// `None` only when a model config fails to serialize (never expected in
/// practice); the governed check treats `None` as a refusal (fail-closed).
///
/// `extras` folds in the **seeding-independent** on-disk content the compiled IR
/// alone does not carry — surrogate-key sidecars (#1) and contract
/// presence/contents (#3) — so a `[[surrogate_key]]` or `.contract.toml` change
/// between plan and apply moves the fingerprint even though `config` + `sql` are
/// byte-identical. See [`ExecutionExtras`].
pub(crate) fn execution_ir_fingerprint(
    models: &[rocky_core::models::Model],
    config_identity: &str,
    governance_identity: &str,
    exec_control_identity: &str,
    extras: &ExecutionExtras,
) -> Option<String> {
    let mut projection: BTreeMap<String, serde_json::Value> = BTreeMap::new();
    for m in models {
        // `to_value` normalises any nested HashMap to sorted-key order.
        let config = serde_json::to_value(&m.config).ok()?;
        let mut entry = serde_json::json!({ "config": config, "sql": m.sql });
        if let Some(kind) = m.drop_existing_kind {
            entry["drop_existing_kind"] = serde_json::json!(match kind {
                rocky_core::models::DropExistingKind::Table => "table",
                rocky_core::models::DropExistingKind::View => "view",
            });
        }
        projection.insert(m.config.name.clone(), entry);
    }
    // Re-through `to_value` so the whole tree is canonical (sorted keys).
    let root = serde_json::to_value(&projection).ok()?;
    let bytes = serde_json::to_vec(&root).ok()?;
    // Canonical (sorted-key) serialization of the extras — `ExecutionExtras` is
    // built from `BTreeMap`s, so this is process-stable. Fail-closed: a
    // serialization failure returns `None` (→ refusal), never a partial hash.
    let extras_bytes = serde_json::to_vec(extras).ok()?;
    let mut hasher = blake3::Hasher::new();
    hasher.update(&bytes);
    hasher.update(b"\x00cfg\x00");
    hasher.update(config_identity.as_bytes());
    hasher.update(b"\x00gov\x00");
    hasher.update(governance_identity.as_bytes());
    // Execution-control identity (#1095): `[run]`/`[reuse]`/`[resilience]` and
    // the content-addressed `[hook]` set. Hashed in (never compared raw) so a
    // post-plan edit to what executes or which shell command fires refuses at
    // the choke-point.
    hasher.update(b"\x00exec\x00");
    hasher.update(exec_control_identity.as_bytes());
    hasher.update(b"\x00extras\x00");
    hasher.update(&extras_bytes);
    Some(hasher.finalize().to_hex().to_string())
}

/// The seeding-**independent** on-disk execution inputs the compiled `ModelIr`
/// does not carry, folded into the execution fingerprint so a post-plan swap of
/// either is refused at the choke-point. Both inputs are derived purely from
/// files under `models_dir` (never from the source-warehouse schema), so plan
/// and apply compute them identically for an unchanged project — which is why
/// they are safe to fingerprint without risking a false-refuse on a source
/// schema drift (that class is finding #2, deferred).
///
/// - **Surrogate keys (#1).** `[[surrogate_key]]` sidecar blocks are loaded by
///   [`load_surrogate_keys_from_tree`](rocky_core::models::load_surrogate_keys_from_tree),
///   NOT by the compiler, so they are absent from `ModelConfig` and invisible to
///   the config+SQL projection. A model that gains/changes a surrogate key wraps
///   its SELECT at materialization time — a different physical write.
/// - **Contracts (#3).** A contract lives outside `ModelConfig` (a sidecar
///   `.contract.toml`, or a file in the project `contracts/` directory, as the
///   compile's `contract_files` records), so contract presence and contents
///   are unfingerprinted by the projection — yet
///   contract PRESENCE is authorization-relevant (the `contracted` policy
///   attribute) and its contents constrain the model's output. Keyed by model
///   name; the value is a content hash. An absent key means "no contract", so
///   adding or removing a contract moves the fingerprint.
/// - **Effective masking plan (finding C).** The masking reconcile applies a
///   strategy to a column only when the column's classification tag (in
///   `ModelConfig`, already hashed) resolves under the active env. Binding the
///   WHOLE `[mask]` map over-binds: an *unused* mask entry would move the
///   fingerprint. Here we bind only the resolution for tags actually declared on
///   the executed models — so an unused mask entry does NOT refuse, a used one
///   does. Computed at the choke-point because it depends on the executed set.
#[derive(Debug, Default, Clone, serde::Serialize)]
pub(crate) struct ExecutionExtras {
    /// Per-model surrogate-key specs, name-sorted for stability.
    surrogate_keys: BTreeMap<String, Vec<rocky_core::models::SurrogateKeySpec>>,
    /// Per-model contract content hash (blake3 hex of the raw `.contract.toml`
    /// bytes). Absent key ⇒ no contract. Hashes CONTENTS, never the path (the
    /// path is machine/tempdir-specific and would cause cross-machine
    /// false-refuse).
    contracts: BTreeMap<String, String>,
    /// The EFFECTIVE masking resolution (finding C): `tag → strategy` restricted
    /// to classification tags actually declared on the executed models. Only the
    /// resolution is bound here — the model `(col → tag)` classification is
    /// already in the config projection.
    effective_masks: BTreeMap<String, rocky_ir::MaskStrategy>,
}

/// The surrogate-key map both sides of the execution fingerprint must hash.
///
/// Filtered to the COMPILED model set and strict on a malformed spec — the
/// derivation the apply-side choke-point already used. The plan side used
/// `load_surrogate_keys_from_tree(models_dir).unwrap_or_default()` instead:
/// unfiltered, and emptied on any `ModelError`. Two sides of one fingerprint,
/// built by different functions over different sets (#1730).
///
/// What that cost:
///
/// - A `.sql` under `models/` that is not a compiled model is in the plan's
///   map and not in the apply's, so the digests differ and `rocky apply`
///   refuses a legitimate plan. Constructible: `load_models_from_dir_filtered`
///   skips a file whose NAME is not valid UTF-8, while the surrogate-key load
///   checks only the extension.
/// - A malformed spec on such a file collapsed the plan side to an EMPTY map,
///   so the plan was persisted with no surrogate key in its fingerprint at all
///   — the fail-open direction, and the one the justifying comment claimed
///   could not happen because the gate "must keep hashing the resolved whole".
///   `.unwrap_or_default()` already made that false in the strongest way.
pub(crate) fn resolved_surrogate_keys(
    models_dir: &std::path::Path,
    models: &[rocky_core::models::Model],
) -> anyhow::Result<std::collections::HashMap<String, Vec<rocky_core::models::SurrogateKeySpec>>> {
    let selected: std::collections::HashSet<std::path::PathBuf> = models
        .iter()
        .map(|m| std::path::PathBuf::from(&m.file_path))
        .collect();
    rocky_core::models::load_surrogate_keys_from_tree_filtered(models_dir, |path| {
        selected.contains(path)
    })
    .context("invalid surrogate_key configuration")
}

impl ExecutionExtras {
    /// Assemble the extras from the already-loaded surrogate-key map, the
    /// compiled models (for classification tags), the contract file the
    /// compile read for each contracted model
    /// ([`CompileResult::contract_files`](rocky_compiler::compile::CompileResult::contract_files):
    /// a sidecar or a `contracts/` directory file), and the env-resolved mask
    /// map. Called identically at plan time and at the apply choke-point over
    /// the same `models_dir` / resolved mask.
    pub(crate) fn build(
        surrogate_keys: &std::collections::HashMap<
            String,
            Vec<rocky_core::models::SurrogateKeySpec>,
        >,
        models: &[rocky_core::models::Model],
        contract_files: &BTreeMap<String, std::path::PathBuf>,
        resolved_mask: &BTreeMap<String, rocky_ir::MaskStrategy>,
    ) -> Self {
        let surrogate_keys: BTreeMap<String, Vec<rocky_core::models::SurrogateKeySpec>> =
            surrogate_keys
                .iter()
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect();
        let mut contracts = BTreeMap::new();
        let mut effective_masks = BTreeMap::new();
        for m in models {
            if let Some(path) = contract_files.get(&m.config.name) {
                // Hash the CONTENTS. A read failure at apply that succeeded at
                // plan yields a distinct stable sentinel → the fingerprint moves
                // → refuse (fail-closed); it only silently matches when the
                // contract is unreadable at both sites (a degenerate case the
                // compile would already have rejected).
                let hash = match std::fs::read(path) {
                    Ok(bytes) => blake3::hash(&bytes).to_hex().to_string(),
                    Err(_) => "<unreadable-contract>".to_string(),
                };
                contracts.insert(m.config.name.clone(), hash);
            }
            // Only the resolution for tags this model actually classifies with.
            for tag in m.config.classification.values() {
                if let Some(strategy) = resolved_mask.get(tag) {
                    effective_masks.insert(tag.clone(), *strategy);
                }
            }
        }
        Self {
            surrogate_keys,
            contracts,
            effective_masks,
        }
    }
}

/// The env-resolved, **routing** config identity that authorization depends on —
/// the physical destination and adapter/target shape, with connection
/// **credentials excluded** (finding #4).
///
/// Each adapter and pipeline is serialized in full via `serde_json::to_value`
/// (sorted keys — serde_json has no `preserve_order`). Every credential field is
/// a [`RedactedString`](rocky_core::redacted::RedactedString), whose `Serialize`
/// writes `"***"`, so tokens / passwords / api-keys / secrets are excluded **by
/// construction** while every routing field — `host`, `account`, `database`,
/// `project_id`, `location`, `warehouse`, `path`, `http_path`, the target
/// `catalog_template` / `schema_template`, the target adapter, and per-pipeline
/// governance — is captured. So swapping `path = a.duckdb → b.duckdb` (a
/// different physical DB), swapping the adapter type, or changing a target
/// template CHANGES the identity (→ refuse), while rotating a credential does
/// NOT (→ no spurious refuse). New secret fields are auto-redacted; new routing
/// fields are auto-included.
///
/// This identity is **routing-only** and env-invariant, so it is safe to compare
/// in the pre-mutation [`GovernedRunContext::verify_routing_identity`] gate
/// (which runs with no `env`). Workspace *governance* policy (mask / roles /
/// cache-selection) is env-resolved and lives in a separate
/// [`governance_policy_identity`], hashed into the execution fingerprint only —
/// never here — so an env-var-templated advisory value cannot cause a
/// cross-process routing false-refuse (finding #5).
///
/// # Config-swap TOCTOU — closed by single-snapshot threading (#1120 / #1144)
///
/// `config_policy_identity` binds only **adapters + pipelines** (routing /
/// destination); it deliberately does **not** bind `[policy]` or `[state]`.
/// Those are env-`${VAR}`-templated, so binding them here would cause
/// cross-process routing false-refusals on a legitimately-resolved value
/// (finding #5, above). The config-swap they would otherwise expose — an
/// on-disk `[policy]`/`[state]` swap timed between the apply gate and execution
/// to bypass a freeze / deny or redirect the `[state]` backend — is closed by
/// *threading*, not identity-binding: every governed mutation now executes from
/// the caller's ONE fingerprinted `LoadedConfig`, threaded through
/// `execute_run_plan` → `run()` (which takes an `Arc<LoadedConfig>` and never
/// re-reads `rocky.toml`) and reused across
/// backfill / promote / the DAG. A swap timed after the gate can therefore
/// neither redirect execution nor stamp a `config_hash` that differs from what
/// executed. The residual still tracked under #1120 is state-object durability
/// (compare-and-swap on the remote `state.redb`), not config-swap.
pub(crate) fn config_policy_identity(cfg: &rocky_core::config::RockyConfig) -> String {
    // A `${VAR}` connection field must hash by its VALUE, so an env swap that
    // re-routes the apply changes the identity (#1919). Credentials still
    // serialize as "***" inside this scope.
    //
    // The result is a blake3 digest, never the JSON itself: plan files store
    // it, and the JSON holds the resolved `${VAR}` values.
    let json = rocky_core::env_string::with_env_values_scope(|| config_policy_identity_inner(cfg));
    blake3::hash(json.as_bytes()).to_hex().to_string()
}

fn config_policy_identity_inner(cfg: &rocky_core::config::RockyConfig) -> String {
    let adapters: BTreeMap<&str, serde_json::Value> = cfg
        .adapters
        .iter()
        .map(|(name, a)| {
            (
                name.as_str(),
                serde_json::to_value(a).unwrap_or(serde_json::Value::Null),
            )
        })
        .collect();
    let pipelines: BTreeMap<&str, serde_json::Value> = cfg
        .pipelines
        .iter()
        .map(|(name, p)| {
            (
                name.as_str(),
                serde_json::to_value(p).unwrap_or(serde_json::Value::Null),
            )
        })
        .collect();
    // Canonicalize (sorted keys) via `to_value`, then a stable string.
    serde_json::to_value(serde_json::json!({ "adapters": adapters, "pipelines": pipelines }))
        .map(|v| v.to_string())
        .unwrap_or_default()
}

/// The **model-independent governance** identity — the env-invariant,
/// mutation-driving workspace governance the reviewed plan authorized. Hashed
/// into the execution fingerprint **only** (never the routing gate), so a
/// post-plan change to what the governance reconcile would apply is refused,
/// while it cannot cause a routing false-refuse.
///
/// Binds exactly the fields that **drive a warehouse mutation** and are
/// model-independent:
/// - the role graph's **effective GRANT set** — each role's *sorted flattened
///   permissions* only (finding #2 + D). `inherits_from` is deliberately
///   dropped: the adapter derives GRANTs solely from `flattened_permissions`
///   (inherits is logging-only), so reordering semantically-equivalent
///   `inherits` must NOT refuse. `None`/empty when the graph is malformed
///   (deterministic on both sides).
/// - the `[cache.schemas]` **selection toggle** (`enabled`) — an agent-controlled
///   on-disk switch that changes whether apply resolves concrete `typed_columns`
///   vs `Unknown` (finding #4a). Only the boolean toggle is bound, NOT the whole
///   struct: `ttl` can be env-var-templated, which would re-introduce the #5
///   cross-process false-refuse; `enabled` is a closed boolean.
///
/// The **mask** is NOT bound here — it is model-DEPENDENT (only the resolution
/// for tags declared on the executed models drives a mutation), so it lives in
/// [`ExecutionExtras::effective_masks`], computed at the choke-point (finding C).
/// Advisory `[classifications]` is **excluded by design** (finding #5): it drives
/// no warehouse action (W004-only) and its env-var-templated `allow_unmasked`
/// values would differ across processes → a false-refuse.
pub(crate) fn governance_policy_identity(cfg: &rocky_core::config::RockyConfig) -> String {
    // Project each role to its SORTED flattened permissions only (D): the GRANT
    // set the adapter actually applies. `flattened_permissions` is Ord-sorted by
    // construction; `role_graph()` is name-keyed (BTreeMap) → deterministic. A
    // malformed graph → empty map on both sides (no false-refuse); an effective-
    // permission change (SELECT→MANAGE) moves the identity → refuse.
    let role_perms: BTreeMap<String, Vec<rocky_ir::Permission>> = cfg
        .role_graph()
        .map(|roles| {
            roles
                .into_iter()
                .map(|(name, r)| (name, r.flattened_permissions))
                .collect()
        })
        .unwrap_or_default();
    serde_json::to_value(serde_json::json!({
        "roles": role_perms,
        "cache_schemas_enabled": cfg.cache.schemas.enabled,
    }))
    .map(|v| v.to_string())
    .unwrap_or_default()
}

/// The env-resolved **execution-control** identity (#1095(a)): the on-disk
/// `[run]`, `[reuse]`, and `[resilience]` config that governs WHAT executes and
/// how it retries/reuses — none of which the compiled-IR projection or the
/// routing/governance identities capture. Folded into the execution fingerprint
/// (hashed, never compared raw), so a post-plan edit to a skip/reuse/retry toggle
/// refuses at the execution choke-point.
///
/// `[hook]`/`[hook.webhooks]` are deliberately NOT bound here (#1095(c)). Hooks
/// fire at pipeline-start — BEFORE the fingerprint choke-point — and a
/// replication-only apply never reaches the gate, so binding them could not
/// prevent a post-review hook from executing. A governed apply that configures
/// any hook or webhook is instead REFUSED outright before any hook fires; see
/// [`refuse_governed_side_effects`](crate::commands::run::refuse_governed_side_effects).
pub(crate) fn execution_control_identity(cfg: &rocky_core::config::RockyConfig) -> String {
    serde_json::to_value(serde_json::json!({
        "run": serde_json::to_value(&cfg.run).unwrap_or(serde_json::Value::Null),
        "reuse": serde_json::to_value(&cfg.reuse).unwrap_or(serde_json::Value::Null),
        "resilience": serde_json::to_value(&cfg.resilience).unwrap_or(serde_json::Value::Null),
    }))
    .map(|v| v.to_string())
    .unwrap_or_default()
}

/// The TOCTOU check threaded to the single execution choke-point
/// ([`commands::run::execute_models`]). Carries the plan-authorized IR
/// fingerprint plus the execute-time config identity so the choke-point can
/// recompute [`execution_ir_fingerprint`] over the exact compiled set about to
/// execute and REFUSE (fail-closed) on any mismatch — checked == executed.
#[derive(Clone)]
pub struct ExecFingerprintGate {
    /// The IR fingerprint the plan authorized (from `EmbeddedCapabilities`).
    /// `None` on a legacy plan (skip) OR a production fingerprint failure — the
    /// two are told apart by `require`.
    pub expected: Option<String>,
    /// The routing config identity computed from the execute-time config.
    pub config_identity: String,
    /// The model-independent governance identity computed from the execute-time
    /// config (roles / cache-selection).
    pub governance_identity: String,
    /// The execute-time execution-control identity (#1095): `[run]`/`[reuse]`/
    /// `[resilience]` + the content-addressed `[hook]` set. Carried here (like
    /// `resolved_mask`) because `execute_models` has no `cfg`/`config_dir`.
    pub exec_control_identity: String,
    /// The env-resolved mask map (`resolve_mask_for_env(plan-env)`). The
    /// choke-point restricts it to the executed models' classification tags when
    /// building [`ExecutionExtras`] (finding C — an unused mask entry must not
    /// refuse). Carried here because `execute_models` has no `env`/`cfg`.
    pub resolved_mask: BTreeMap<String, rocky_ir::MaskStrategy>,
    /// The plan-authorized REVIEWED source-schema snapshot (finding #2). `Some`
    /// (authoritative even if empty) ⇒ the choke-point seeds its compile's
    /// `source_schemas` from EXACTLY this, never the live cache, so `typed_columns`
    /// replay the reviewed schema. `None` on a genuinely-legacy plan; a required
    /// (v2 governed) plan with `None` REFUSES. Carried here because
    /// `execute_models` has no plan handle.
    pub reviewed_source_schemas: Option<BTreeMap<String, Vec<rocky_ir::types::TypedColumn>>>,
    /// The sources the plan described to settle its contract verdicts
    /// (`EmbeddedCapabilities::described_source_schemas`, #2635). The
    /// choke-point replays them in place of `rocky run`'s live describe: they
    /// settle `I003` / `E012` verdicts only and never seed the compile that
    /// executes. Empty on a plan that described nothing, or one written before
    /// the field existed; its `E012` then stays (fail closed).
    pub described_source_schemas: BTreeMap<String, Vec<rocky_ir::types::TypedColumn>>,
    /// The models the plan showed filling from `first_partition` on their
    /// first run (`EmbeddedCapabilities::first_run_fills`). A first-run fill
    /// of any other model refuses at execution. Carried here because
    /// `execute_models` has no plan handle.
    pub reviewed_first_run_fills: BTreeSet<String>,
    /// The plan id, for the refusal message.
    pub plan_id: String,
    /// `true` when the plan is a NEW (`fingerprint_version >= 1`) governed plan
    /// that MUST carry a fingerprint (finding #7): a `None` `expected` here is a
    /// production failure and REFUSES, not a legacy skip.
    pub require: bool,
}

impl ExecFingerprintGate {
    /// Fail-closed: recompute the IR fingerprint over the exact compiled set
    /// about to execute and bail on mismatch. A genuinely-legacy plan (no bound
    /// fingerprint AND `!require`) is allowed through; a NEW plan whose
    /// fingerprint is missing (`require && expected.is_none()`) is REFUSED
    /// (production failure, #7); and a live mismatch is refused.
    pub(crate) fn verify(
        &self,
        models: &[rocky_core::models::Model],
        extras: &ExecutionExtras,
    ) -> Result<()> {
        let Some(expected) = self.expected.as_deref() else {
            if self.require {
                bail!(
                    "refusing to execute plan '{}': it is a governed plan whose execution \
                     fingerprint could not be produced at plan time (the project did not \
                     compile), so its execution cannot be authorized. Re-plan with `rocky plan` \
                     (and fix any compile error) before applying.",
                    self.plan_id
                );
            }
            return Ok(()); // genuinely-legacy plan — no bound fingerprint
        };
        let actual = execution_ir_fingerprint(
            models,
            &self.config_identity,
            &self.governance_identity,
            &self.exec_control_identity,
            extras,
        );
        if actual.as_deref() != Some(expected) {
            bail!(
                "refusing to execute plan '{}': the models/config changed since the plan was \
                 authorized and reviewed (compiled-IR fingerprint mismatch). A model's logic or \
                 config, or the resolved target/adapter, differs from what was gated — so the \
                 recorded authorization no longer covers what would execute. Re-plan with \
                 `rocky plan` and (if AI-authored) re-review before applying.",
                self.plan_id
            );
        }
        Ok(())
    }
}

/// Governance context threaded into `commands::run::run` for a two-step agent
/// apply. When present (`Some`), `run` performs the fail-closed **replication
/// gate** at the point of execution: it evaluates the agent-policy plane over
/// the concrete post-discovery replication target set (which the
/// transformation-only apply gate never sees) and refuses a denied / unreviewed
/// agent replication before any table is materialized.
///
/// `None` for bare `rocky run`, the DAG runner, inline execution, and every
/// human apply (ungated in v0) → the gate does not run and behaviour is
/// byte-identical. A bare `rocky run` by an agent is gated instead by the
/// direct-run gate (`run_policy_gate`, the `run` capability, #2610); the two
/// are never both set.
///
/// NB: the gate/execute TOCTOU (a model's content changing between the
/// plan-time authorization and execution) is NOT closed here — the round-3
/// file-hash attempt was unsound (it hashed the state file under `models_dir`,
/// self-invalidating). The sound fix (fingerprint the compiled IR projection at
/// the single execution compile in `execute_models`) is a separate change; see
/// the PR body.
pub struct GovernedRunContext<'a> {
    /// The enforcement principal for this apply (see
    /// [`PersistedPlan::enforcement_principal`]).
    pub principal: PolicyPrincipal,
    /// Who is applying (RV4-P1): stamped on the decision rows the in-run
    /// replication gate writes. Never an enforcement input.
    pub actor: PrincipalRef,
    /// The plan id the decision rows are recorded against, and the review
    /// marker the replication gate consults.
    pub plan_id: &'a str,
    /// Project root holding `.rocky/plans/<plan_id>.reviewed.json`.
    pub root: &'a Path,
    /// The config the policy block loads from.
    pub config_path: &'a Path,
    /// The plan-authorized compiled-IR fingerprint (from `EmbeddedCapabilities`)
    /// — checked at the execution choke-point to close the gate/execute TOCTOU.
    pub expected_ir_fingerprint: Option<String>,
    /// The plan-authorized routing config identity — verified BEFORE any
    /// replication/governance mutation (finding #4/#5). `None` on a legacy plan.
    pub expected_config_identity: Option<String>,
    /// `true` when the plan is a NEW governed plan (`fingerprint_version >= 1`)
    /// that MUST carry a fingerprint/identity: a missing one is a production
    /// failure and REFUSES (finding #7), not a legacy skip.
    pub require_fingerprint: bool,
    /// The plan-authorized REVIEWED source-schema snapshot (finding #2). `Some`
    /// (authoritative even if empty) ⇒ apply seeds its compile from EXACTLY this,
    /// never the live cache. `None` on a legacy plan; a required plan with `None`
    /// REFUSES (fail-closed).
    pub reviewed_source_schemas:
        Option<std::collections::BTreeMap<String, Vec<rocky_ir::types::TypedColumn>>>,
    /// The sources the plan described to settle its contract verdicts; see
    /// [`ExecFingerprintGate::described_source_schemas`].
    pub described_source_schemas:
        std::collections::BTreeMap<String, Vec<rocky_ir::types::TypedColumn>>,
    /// The models the plan showed filling from `first_partition`; see
    /// [`ExecFingerprintGate::reviewed_first_run_fills`].
    pub reviewed_first_run_fills: BTreeSet<String>,
    /// `true` when the plan REVIEWED a non-empty model set (`!run_plan.models
    /// .is_empty()`). Finding #2 (missing-dir): threaded to the executor legs so a
    /// governed model-executing apply whose reviewed models directory is deleted
    /// AFTER the apply seam's compile (the seam→execute race) still fails CLOSED at
    /// the executor rather than silently skipping. `false` (an empty reviewed set,
    /// e.g. a pure-replication run with no silver models) preserves the executor's
    /// legitimate silent-skip.
    pub expects_models: bool,
    /// Verify-after names required by winning policy rules for replication
    /// targets. Those targets are only known after discovery, inside `run`, so
    /// the pre-mutation replication gate records the names here and the outer
    /// apply frame consumes them after `run` persists this apply's check
    /// outcomes under its forced run id.
    #[doc(hidden)]
    pub replication_verify_after: Mutex<BTreeSet<String>>,
}

impl GovernedRunContext<'_> {
    /// Snapshot the sorted replication verify-after requirements captured by
    /// [`Self::gate_replication_targets`]. A poisoned mutex is an internal
    /// integrity failure, so applying must fail closed rather than silently
    /// skip post-run verification.
    fn replication_verify_after(&self) -> Result<Vec<String>> {
        self.replication_verify_after
            .lock()
            .map(|required| required.iter().cloned().collect())
            .map_err(|_| {
                anyhow::anyhow!(
                    "refusing to complete governed apply for plan '{}': replication \
                     verify_after requirements became unavailable after a policy-gate failure",
                    self.plan_id
                )
            })
    }

    /// Build the execution-choke-point TOCTOU gate for this apply, pairing the
    /// plan-authorized fingerprint with the execute-time routing + governance
    /// identity. `env` is the plan's persisted `--env` (from the caller, which
    /// holds it — `execute_models` does not), so the governance identity binds
    /// the mask resolved for the env that will actually run.
    pub(crate) fn exec_fingerprint_gate(
        &self,
        cfg: &rocky_core::config::RockyConfig,
        env: Option<&str>,
    ) -> ExecFingerprintGate {
        ExecFingerprintGate {
            expected: self.expected_ir_fingerprint.clone(),
            config_identity: config_policy_identity(cfg),
            governance_identity: governance_policy_identity(cfg),
            exec_control_identity: execution_control_identity(cfg),
            resolved_mask: cfg.resolve_mask_for_env(env),
            reviewed_source_schemas: self.reviewed_source_schemas.clone(),
            described_source_schemas: self.described_source_schemas.clone(),
            reviewed_first_run_fills: self.reviewed_first_run_fills.clone(),
            plan_id: self.plan_id.to_string(),
            require: self.require_fingerprint,
        }
    }

    /// Fail-closed pre-mutation routing gate (finding #4/#5): verify the
    /// execute-time routing config identity matches what the plan authorized,
    /// BEFORE any replication/governance warehouse statement runs. A `path` /
    /// adapter / target swap between plan and apply (e.g. duckdb→snowflake, or
    /// `a.duckdb`→`b.duckdb`) is refused before a single DDL executes. A
    /// genuinely-legacy plan (`!require` and no stored identity) is allowed
    /// through; a NEW plan with a missing identity is refused (#7).
    ///
    /// This gate binds ROUTING only ([`config_policy_identity`] = adapters +
    /// pipelines), not `[policy]` / `[state]` — see the full note on
    /// [`config_policy_identity`] for why that scope is deliberate and how the
    /// config-swap TOCTOU is closed by single-snapshot threading (#1120 /
    /// #1144). The `cfg` reaching this gate is the caller's one fingerprinted
    /// snapshot (threaded into `run()` as an `Arc<LoadedConfig>`), not a fresh
    /// re-read, so an on-disk `[policy]`/`[state]` swap timed after the apply
    /// gate cannot change what executes.
    pub(crate) fn verify_routing_identity(
        &self,
        cfg: &rocky_core::config::RockyConfig,
    ) -> Result<()> {
        let actual = config_policy_identity(cfg);
        match self.expected_config_identity.as_deref() {
            Some(expected) if expected == actual => Ok(()),
            Some(_) => bail!(
                "refusing to execute plan '{}': the resolved routing config (adapter / physical \
                 destination / target / governance) changed since the plan was authorized — a \
                 different warehouse or object would be written. Re-plan with `rocky plan` before \
                 applying.",
                self.plan_id
            ),
            None if self.require_fingerprint => bail!(
                "refusing to execute plan '{}': it is a governed plan whose routing identity \
                 could not be produced at plan time, so its physical destination cannot be \
                 authorized. Re-plan with `rocky plan` before applying.",
                self.plan_id
            ),
            None => Ok(()), // genuinely-legacy plan
        }
    }
}

impl GovernedRunContext<'_> {
    /// Fail-closed replication gate: evaluate the agent-policy plane over the
    /// concrete discovered replication target names and enforce the verdict
    /// before any replication SQL runs. A `NotConfigured` plane (no `[policy]`)
    /// is a no-op.
    /// `ledger` is the state-store handle `run` already holds — the gate reads
    /// and records through it rather than re-opening (which would collide
    /// in-process and spuriously mark the snapshot unreadable → a bogus
    /// fail-closed deny for every agent replication).
    /// `cfg` is the SAME immutable snapshot `run` loaded once (its L1212
    /// `rocky_cfg`); the gate evaluates `[policy]` and resolves the models-dir
    /// from it rather than reloading `rocky.toml`, so a mid-run swap can't change
    /// the plane this gate enforces (finding 1).
    pub(crate) fn gate_replication_targets(
        &self,
        target_names: &BTreeSet<String>,
        ledger: &StateStore,
        cfg: &rocky_core::config::RockyConfig,
        marker_freezes: &[rocky_core::freeze_marker::ActiveMarkerFreeze],
        gate_rows: &mut Vec<PolicyDecisionRecord>,
    ) -> Result<()> {
        if target_names.is_empty() {
            return Ok(());
        }
        // Replication targets are not compiled models; gate each under the bare
        // `apply` verb (a mutation), matched by table name.
        let touched: BTreeMap<String, PolicyCapability> = target_names
            .iter()
            .map(|n| (n.clone(), PolicyCapability::Apply))
            .collect();
        // No compiled model dir for replication targets — evaluate against
        // bare-named attributes (a nonexistent dir yields an empty attr map, so
        // every target matches by name / the default posture).
        let target_dialects = &super::compile::target_dialects(Some(cfg), self.config_path);
        let models_dir = resolve_confined_config_models_dir(self.config_path, Some(cfg))?;
        let models_glob = resolve_config_models_glob(self.config_path, Some(cfg));
        // As for a model-less apply: no `[policy]`, no places.
        let places = match cfg.policy {
            Some(_) => config_model_places(Some(cfg), self.config_path)?,
            None => Vec::new(),
        };
        let mut recorded = Vec::new();
        let gate = evaluate_apply_policy_with_store(
            cfg.policy.as_ref(),
            self.plan_id,
            self.principal,
            &self.actor,
            &touched,
            // Never empty: an empty target set returned above.
            EmptyTouched::Refuse,
            &models_dir,
            models_glob.as_deref(),
            target_dialects,
            ledger,
            marker_freezes,
            // A governed `--dag` apply is refused, so no graph names apply here.
            GateSubjects::ReplicationTargets {
                external: &BTreeSet::new(),
                places: &places,
            },
            &mut recorded,
        );
        // Every verdict hands its rows back (#2833): an allowed run that fails
        // early owes the ledger them as much as a refused one.
        let verdict = apply_policy_gate(self.root, self.plan_id, gate);
        let required = cfg
            .policy
            .as_ref()
            .map(|policy| recorded_verify_after(policy, &recorded))
            .unwrap_or_default();
        gate_rows.append(&mut recorded);
        verdict?;

        // Replication targets are discovered too late for the outer apply gate
        // to resolve their winning rules. Capture their verify-after names here,
        // before any replication SQL executes. They come from the rows the gate
        // recorded, so each rule whose checks are owed also has the row that
        // burns its budget, and no file edited since the gate changes the set.
        // `run` already emits replication checks into `RunOutput`, persists
        // their outcomes under the apply's forced run id, and the outer frame
        // consumes this set through `run_verify_after`. Absent/failed checks
        // therefore halt fail-closed after the mutation, matching the
        // transformation contract.
        self.replication_verify_after
            .lock()
            .map_err(|_| {
                anyhow::anyhow!(
                    "refusing governed replication apply for plan '{}': could not retain its \
                     verify_after requirements after policy evaluation",
                    self.plan_id
                )
            })?
            .extend(required);
        Ok(())
    }
}

/// Evaluate the agent-policy plane over a `Promote` plan and enforce the
/// resulting gate, before any promote SQL executes.
///
/// Shared by ALL THREE promote entrypoints — `rocky apply <promote-plan>`
/// (`run_apply_promote_plan`), `rocky branch promote --plan <id>`
/// (`run_branch_promote_from_plan`), and bare `rocky branch promote <name>`
/// (`run_branch_promote`, which builds+persists a plan then routes here) — so
/// none can execute a denied agent promote. All three pass the SAME
/// `principal`: `enforcement_principal(runtime)`, the most-restrictive of the
/// promote-time runtime identity and the `Promote` kind default. The plan's
/// stored stamp is NOT consulted, so every entrypoint reaches the identical
/// verdict on the same plan — an agent runner is gated as agent regardless of
/// the file, and a human runner vouches (gated per target under the `promote`
/// verb only when the runtime is agent). Absent `[policy]` this is a no-op
/// (`NotConfigured` → the pre-policy-plane behaviour). The models dir is
/// resolved from config so a name-scoped rule matches the target's logical
/// name.
pub(crate) fn gate_promote_plan(
    root: &Path,
    config_path: &Path,
    plan_id: &str,
    principal: PolicyPrincipal,
    actor: &PrincipalRef,
    promote_plan: &PromotePlan,
    state_path: &Path,
) -> Result<std::sync::Arc<rocky_core::config::LoadedConfig>> {
    crate::commands::branch::validate_persisted_promote_branch_name(&promote_plan.branch_name)?;
    // THE single fingerprinted config snapshot for the promote (#1120): the
    // pre-gate sync decision, the policy gate, AND — via the returned `Arc` —
    // the promote executor's adapter resolution all read THIS instance, so a
    // `rocky.toml` swap timed between the gate and `run_promote_apply` cannot
    // redirect the promote SQL at a different warehouse.
    //
    // Deliberate behavior delta: HARD load (formerly `.ok()`) — an unloadable
    // config now fails at the gate. The executor (`run_promote_apply`)
    // already hard-required a loadable config to resolve its adapter, so the
    // full promote path could never succeed without one; failing here only
    // moves the failure before the gate.
    let loaded = std::sync::Arc::new(
        rocky_core::config::load_rocky_config_fingerprinted(config_path).with_context(|| {
            format!(
                "refusing to gate promote plan '{plan_id}': failed to load config from {}",
                config_path.display()
            )
        })?,
    );
    let promote_models_dir = resolve_confined_config_models_dir(config_path, Some(&loaded.config))?;
    let promote_models_glob = resolve_config_models_glob(config_path, Some(&loaded.config));
    let target_dialects = &super::compile::target_dialects(Some(&loaded.config), config_path);
    let (touched, resolved) = touched_models_for_promote(
        promote_plan,
        &promote_models_dir,
        promote_models_glob.as_deref(),
        target_dialects,
    );
    // Finding 4-apply: pull the authoritative remote freeze/budget ledger before
    // the gate reads it, so a cross-pod freeze is enforced. Placed inside the
    // shared gate so BOTH promote entry points (`rocky apply <promote>` and
    // `rocky branch promote --plan`) are covered. Fail-closed, but skipped when
    // the gate won't read the ledger (no policy / empty touched — finding 8).
    sync_remote_ledger_before_gate_blocking(&loaded.config, state_path, &touched)?;
    // Durable freeze-marker LIST beside the ledger sync — one blocking seam
    // covers both promote entry points (same guard, fail-closed).
    let marker_freezes = marker_freezes_before_gate_blocking(&loaded.config, &touched)?;
    let gate = evaluate_apply_policy_with_policy_matching(
        loaded.config.policy.as_ref(),
        plan_id,
        principal,
        actor,
        &touched,
        EmptyTouched::NoOp,
        &promote_models_dir,
        promote_models_glob.as_deref(),
        target_dialects,
        state_path,
        &marker_freezes,
        GateSubjects::Resolved(&resolved),
    );
    apply_policy_gate(root, plan_id, gate)?;
    Ok(loaded)
}

/// Resolve the models directory for the promote gate from an ALREADY-LOADED
/// config snapshot: the complete literal directory components in the first
/// transformation pipeline's `models` glob, relative to `config_path`'s
/// parent. Falls back to `<project>/models` when the snapshot is `None` or
/// declares no transformation pipeline. Mirrors the backfill/gc resolution.
///
/// Finding 1: takes the snapshot rather than reloading `rocky.toml`, so a
/// governed path resolves the models dir from the SAME config it gates on.
fn resolve_config_models_dir(
    config_path: &Path,
    cfg: Option<&rocky_core::config::RockyConfig>,
) -> std::path::PathBuf {
    let project_root = config_path.parent().unwrap_or(Path::new(""));
    let glob = cfg.and_then(|cfg| {
        cfg.pipelines.values().find_map(|p| match p {
            rocky_core::config::PipelineConfig::Transformation(t) => Some(t.models.clone()),
            _ => None,
        })
    });
    project_root.join(
        glob.as_deref()
            .map(|glob| crate::models_loader::models_base(glob, project_root))
            .unwrap_or_else(|| std::path::PathBuf::from("models")),
    )
}

pub(crate) fn resolve_config_models_glob(
    config_path: &Path,
    cfg: Option<&rocky_core::config::RockyConfig>,
) -> Option<String> {
    cfg.and_then(|cfg| {
        cfg.pipelines.values().find_map(|pipeline| match pipeline {
            rocky_core::config::PipelineConfig::Transformation(tx) => Some(
                crate::models_loader::resolved_models_glob(&tx.models, config_path),
            ),
            _ => None,
        })
    })
}

pub(crate) fn resolve_confined_config_models_dir(
    config_path: &Path,
    cfg: Option<&rocky_core::config::RockyConfig>,
) -> Result<PathBuf> {
    if let Some(models_glob) = cfg.and_then(|cfg| {
        cfg.pipelines.values().find_map(|pipeline| match pipeline {
            rocky_core::config::PipelineConfig::Transformation(tx) => Some(tx.models.as_str()),
            _ => None,
        })
    }) {
        return Ok(
            match crate::models_loader::locate_models_dir(models_glob, config_path)? {
                crate::models_loader::ModelsDir::Present(dir)
                | crate::models_loader::ModelsDir::Absent(dir) => dir,
            },
        );
    }
    Ok(resolve_config_models_dir(config_path, cfg))
}

/// One place a table name can take model attributes from (#3237): the models
/// directory and file glob of a transformation pipeline.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ModelPlace {
    pub(crate) dir: PathBuf,
    pub(crate) glob: Option<String>,
}

/// Every transformation pipeline's [`ModelPlace`], in config order, so that no
/// verdict depends on which pipeline comes first. A config with none has the
/// one `models` directory beside it.
pub(crate) fn config_model_places(
    cfg: Option<&rocky_core::config::RockyConfig>,
    config_path: &Path,
) -> Result<Vec<ModelPlace>> {
    let mut places: Vec<ModelPlace> = Vec::new();
    for pipeline in cfg.into_iter().flat_map(|cfg| cfg.pipelines.values()) {
        let rocky_core::config::PipelineConfig::Transformation(tx) = pipeline else {
            continue;
        };
        let dir = match crate::models_loader::locate_models_dir(&tx.models, config_path)? {
            crate::models_loader::ModelsDir::Present(dir)
            | crate::models_loader::ModelsDir::Absent(dir) => dir,
        };
        let place = ModelPlace {
            dir,
            glob: Some(crate::models_loader::resolved_models_glob(
                &tx.models,
                config_path,
            )),
        };
        if !places.contains(&place) {
            places.push(place);
        }
    }
    if places.is_empty() {
        places.push(ModelPlace {
            dir: resolve_confined_config_models_dir(config_path, cfg)?,
            glob: None,
        });
    }
    Ok(places)
}

/// The attributes of every model of each place's whole directory, one map per
/// directory. `Err` when any of them does not compile.
pub(crate) fn place_directory_attributes(
    places: &[ModelPlace],
    target_dialects: &rocky_compiler::operand_check::TargetDialects,
    external_dependencies: &BTreeSet<String>,
) -> std::result::Result<Vec<BTreeMap<String, ModelAttributes>>, String> {
    let dirs: BTreeSet<&Path> = places.iter().map(|place| place.dir.as_path()).collect();
    dirs.into_iter()
        .map(|dir| model_attributes(dir, None, target_dialects, external_dependencies))
        .collect()
}

/// The names a pipeline's `models` glob selects. A config with no
/// transformation pipeline selects its whole `models` directory, the first
/// place; a `--models` folder selects nothing. A table with a name outside
/// this set is also judged by name alone, so a model's attributes only add to
/// the gate, as for a replication target.
fn glob_selected_names(
    places: &[ModelPlace],
    target_dialects: &rocky_compiler::operand_check::TargetDialects,
    external_dependencies: &BTreeSet<String>,
) -> BTreeSet<String> {
    let mut names = BTreeSet::new();
    for (index, place) in places.iter().enumerate() {
        let found = match place.glob.as_deref() {
            // A glob that does not compile selects nothing: the stricter side.
            Some(glob) => model_attributes(
                &place.dir,
                Some(glob),
                target_dialects,
                external_dependencies,
            )
            .unwrap_or_default(),
            None if index == 0 => {
                model_attributes(&place.dir, None, target_dialects, external_dependencies)
                    .unwrap_or_default()
            }
            None => continue,
        };
        names.extend(found.into_keys());
    }
    names
}

/// What each replication target can be judged with, and the targets whose
/// attributes nothing can establish.
#[derive(Default)]
struct TargetViews {
    /// Per target: the attribute sets to judge it with, `None` being its bare
    /// name. A target with no entry keeps what the gate already loaded.
    candidates: BTreeMap<String, Vec<Option<ModelAttributes>>>,
    /// Targets with a model the gate cannot read, and why.
    unknown: BTreeMap<String, String>,
}

/// The views of each replication target over every place (#3237).
///
/// Per place, a target takes the attributes of the same-named model the glob
/// selects, else of the one elsewhere in the place's directory. A target no
/// glob selects is also judged by its bare name, so a model's attributes only
/// add to the gate. `primary` is the already loaded view of a place with no
/// glob.
///
/// A glob that does not compile makes every target unknown, whichever pipeline
/// has it: any of them can be named like a model there. That is no proof of a
/// broken project, since a model that depends on a seed compiles only under
/// `--dag`. An unknown target is also judged by its bare name, whose downstream
/// count is unknown, so a `max_downstreams` ceiling still degrades an `allow`.
fn replication_target_views(
    places: &[ModelPlace],
    primary: &BTreeMap<String, ModelAttributes>,
    names: &BTreeSet<&String>,
    max_downstreams: bool,
    target_dialects: &rocky_compiler::operand_check::TargetDialects,
    external_dependencies: &BTreeSet<String>,
) -> TargetViews {
    let mut views = TargetViews::default();
    let mut selected = Vec::with_capacity(places.len());
    for place in places {
        let Some(glob) = place.glob.as_deref() else {
            selected.push(primary.clone());
            continue;
        };
        let mut view = model_attributes(
            &place.dir,
            Some(glob),
            target_dialects,
            external_dependencies,
        )
        .unwrap_or_else(|reason| {
            for name in names {
                views.unknown.insert((*name).clone(), reason.clone());
            }
            BTreeMap::new()
        });
        if max_downstreams {
            widen_downstream_counts(
                &mut view,
                &place.dir,
                glob,
                target_dialects,
                external_dependencies,
            );
        }
        selected.push(view);
    }

    for (place, view) in places.iter().zip(&selected) {
        if place.glob.is_none() {
            continue;
        }
        // A selected target can also be named like a second model of the
        // directory, which its glob does not return. Two models of one name
        // do not compile together, so only their files can show it.
        let (models, errors) = crate::models_loader::load_project_models_partial(&place.dir, None);
        // A file that does not load drops its whole folder, and a second
        // model of the name with it. So no selected target is known.
        if let Some(error) = errors.first() {
            for name in names.iter().filter(|name| view.contains_key(**name)) {
                views.unknown.insert((*name).clone(), format!("{error:#}"));
            }
        }
        let mut seen = BTreeSet::new();
        for model in &models {
            let name = &model.config.name;
            if !seen.insert(name) && view.contains_key(name) && names.contains(name) {
                views.unknown.insert(
                    name.clone(),
                    "two models in the models directory have this name".to_string(),
                );
            }
        }
    }

    // Each directory is compiled once, and only when a glob misses a target.
    let mut whole: BTreeMap<&Path, std::result::Result<_, String>> = BTreeMap::new();
    for name in names {
        let in_a_glob = selected.iter().any(|view| view.contains_key(*name));
        let mut candidates = Vec::new();
        for (place, view) in places.iter().zip(&selected) {
            if let Some(found) = view.get(*name) {
                candidates.push(Some(found.clone()));
                continue;
            }
            if place.glob.is_none() {
                continue;
            }
            match whole.entry(place.dir.as_path()).or_insert_with(|| {
                model_attributes(&place.dir, None, target_dialects, external_dependencies)
            }) {
                Ok(all) => candidates.extend(all.get(*name).cloned().map(Some)),
                Err(reason) => {
                    views.unknown.insert((*name).clone(), reason.clone());
                }
            }
        }
        if !in_a_glob || views.unknown.contains_key(*name) {
            candidates.push(None);
        }
        views.candidates.insert((*name).clone(), candidates);
    }
    views
}

/// Added to the reason of a row recorded for a view that did not decide.
const SECOND_VIEW_REASON: &str = "; second verdict for a table that more than one view names, recorded so that a failed check \
     also counts against this rule's budget";

/// Set each table's entry in `attrs_map` to the candidate `judge` rules on most
/// strictly; a tie keeps the first. Returns the rows of the other rules that
/// matched: the table owes their checks, and a failed check burns only the
/// budgets of rules with a row. After a deny nothing runs, so it keeps none.
fn keep_strictest_view(
    candidates: &BTreeMap<String, Vec<Option<ModelAttributes>>>,
    attrs_map: &mut BTreeMap<String, ModelAttributes>,
    judge: impl Fn(&str, Option<&ModelAttributes>) -> Option<PolicyDecisionRecord>,
) -> Vec<PolicyDecisionRecord> {
    let mut looser = Vec::new();
    for (name, views) in candidates {
        let mut rows: Vec<(PolicyDecisionRecord, Option<&ModelAttributes>)> = views
            .iter()
            .filter_map(|view| Some((judge(name, view.as_ref())?, view.as_ref())))
            .collect();
        let Some(first) = rows.first() else {
            continue;
        };
        let mut kept = 0;
        let mut rank = policy::effect_rank(first.0.effect);
        for (index, (row, _)) in rows.iter().enumerate() {
            if policy::effect_rank(row.effect) > rank {
                kept = index;
                rank = policy::effect_rank(row.effect);
            }
        }
        let (kept, view) = rows.remove(kept);
        match view {
            Some(view) => attrs_map.insert(name.clone(), view.clone()),
            None => attrs_map.remove(name),
        };
        if kept.effect == PolicyEffect::Deny {
            continue;
        }
        let kept_at = kept.timestamp;
        let mut rules = BTreeSet::from([kept.rule_id]);
        for (mut row, _) in rows {
            if row.rule_id.is_none() || !rules.insert(row.rule_id) {
                continue;
            }
            // The ledger key holds the timestamp: taken from the kept row, so
            // two second rows never share a key. The caller records these rows
            // first, because the review queue reads the last one recorded.
            row.timestamp = kept_at - chrono::TimeDelta::microseconds(rules.len() as i64 - 1);
            row.reason.push_str(SECOND_VIEW_REASON);
            looser.push(row);
        }
    }
    looser
}

/// Compile `models_dir` and map each model's `target.full_name()` to its
/// logical name (`config.name`). Used to translate breaking-change findings
/// (keyed by target) into the model names the policy scope matches on.
fn compile_target_to_name(
    models_dir: &Path,
    models_glob: Option<&str>,
    target_dialects: &rocky_compiler::operand_check::TargetDialects,
) -> BTreeMap<String, String> {
    use rocky_compiler::compile::{self, CompilerConfig};
    let config = CompilerConfig {
        models_dir: models_dir.to_path_buf(),
        target_dialects: target_dialects.clone(),
        ..Default::default()
    };
    let result = match models_glob {
        Some(glob) => compile::compile_matching(&config, glob),
        None => compile::compile(&config),
    };
    let Ok(result) = result else {
        return BTreeMap::new();
    };
    let ir = super::ci_diff::project_ir_from_compile(&result);
    ir.models
        .iter()
        .map(|m| (m.target.full_name(), m.name.to_string()))
        .collect()
}

/// Apply a resolved [`PolicyGate`] to a run-shaped plan, returning `Ok(true)`
/// when the plan may proceed and `Err(..)` when it is blocked. `require_marker`
/// controls whether `require_review` demands the review marker (it always does
/// for run-shaped plans; kept explicit for the promote mirror).
///
/// The `NotConfigured` arm is handled by the caller (it needs the pre-policy-plane
/// fallback), so this function is only called for a configured plane.
/// Resolve a maintenance plan's per-target identifiers to the logical model
/// names the policy plane keys on, best-effort, and build the touched
/// `(model, PolicyCapability::Apply)` set.
///
/// `rocky compact/archive --model X` records `X` (already the logical model
/// name); `--catalog` records the physical `catalog.schema.table` FQN. This
/// maps a physical FQN back to its declaring model's name via the project's
/// model sidecars so a classification/layer-scoped rule still fires on a
/// catalog-scoped maintenance apply.
///
/// LIMITATION (a real parity gap vs the sibling apply arms, which always
/// operate on resolved models): an identifier that resolves to neither a known
/// model name nor a known target FQN is kept verbatim, so the evaluator sees
/// default attributes. Two consequences:
///
/// - A selector-free rule (`scope = { any = true }` or a bare
///   `deny/require_review agent apply`) still fires against default attributes,
///   so an unresolved target is NEVER silently un-gated by a blanket rule.
/// - An **attribute-scoped** rule is evaluated against the target's *default*
///   attributes (`contracted = false`, empty `classifications`/`tags`, no
///   `layer`). So a rule that requires a positive attribute the target lacks
///   (`layer = "gold"`, `classifications = ["pii"]`) does not match an
///   unresolved target — but a rule whose scope IS satisfied by the defaults
///   (e.g. `contracted = false`, or `exclude_classifications = ["pii"]`) does
///   match and takes effect, including an `allow`. An unresolved target
///   therefore falls to `default_agent_effect` (factory default
///   `require_review`) only when no configured rule's scope is satisfied by the
///   default attribute set; it is NOT guaranteed to. This is the same
///   physical-name fallback the replication apply gate already uses for
///   runtime-discovered targets.
///
/// Compact plans always carry a concrete `target_table`; the archive
/// targetless (`None`, `DELETE FROM *`) case is refused by the caller before
/// this is reached, so every identifier here is a concrete string.
///
/// **Which reading wins, and when neither may.** A target string is looked
/// up as a physical FQN first — the plan's SQL mutates exactly that table, so
/// the model whose target it is, is the model touched — and as a logical
/// name second (`--model X`). A string that is BOTH the target table of one
/// model and the name of another is refused: the plan cannot say which it
/// meant, a dotted model name can spell an FQN, and this apply is
/// destructive. The names-first order that stood before resolved a catalog
/// FQN to the wrong model whenever a model happened to be named like it
/// (#1815, review round five).
///
/// The returned [`TouchedTargets`] says which keys were resolved to a model,
/// so the gate records a graph key for those alone; a verbatim key is a
/// policy subject, not a model.
/// Is `s` a three-part `catalog.schema.table` name?
///
/// SQL identifiers are `^[a-zA-Z0-9_]+$` (`rocky-sql/validation.rs`), so a dot
/// only ever separates parts and splitting is exact rather than a heuristic.
pub(crate) fn is_three_part_fqn(s: &str) -> bool {
    let parts: Vec<&str> = s.split('.').collect();
    parts.len() == 3 && parts.iter().all(|p| !p.is_empty())
}

/// Every non-ephemeral model this project declares, as `name -> target FQN`.
///
/// The maintenance WRITERS (`rocky compact`, `rocky archive`) use this to
/// record a fully-qualified table on the plan instead of whatever string the
/// operator typed (#1829). It reuses [`resolve_touched_apply_targets`]'s own
/// loader, confinement and ephemeral skip on purpose: a writer that derived
/// the mapping differently from the gate that later reads it would put the
/// two back out of step, which is the defect being closed.
///
/// Fails CLOSED for the same reason the gate does: a models glob that cannot
/// be confined to the project root means we cannot say what a name refers to,
/// and guessing is what produced the conflation.
pub(crate) fn model_target_fqns(
    config: &rocky_core::config::RockyConfig,
    config_path: &Path,
) -> Result<BTreeMap<String, String>> {
    let models_dir = resolve_confined_config_models_dir(config_path, Some(config)).context(
        "refusing to plan this maintenance operation: the project's models glob could not be          confined to the project root, so a bare name cannot be resolved to a table",
    )?;
    let models_glob = resolve_config_models_glob(config_path, Some(config));
    let (models, load_errors) = match models_glob.as_deref() {
        Some(glob) => crate::models_loader::load_project_models_matching_partial(
            &models_dir,
            glob,
            Some(&config.freshness),
        ),
        None => {
            crate::models_loader::load_project_models_partial(&models_dir, Some(&config.freshness))
        }
    };
    for e in &load_errors {
        tracing::warn!(
            error = %format!("{e:#}"),
            "some models could not be loaded; a bare maintenance target naming one of them will not resolve"
        );
    }
    let mut by_name = BTreeMap::new();
    for m in &models {
        // An ephemeral model materializes nothing, so it has no table to
        // compact or archive. Same exclusion the gate makes (#1815, review
        // round seven). Its SQL is inlined into each consumer instead.
        if matches!(
            m.config.strategy,
            rocky_core::models::StrategyConfig::Ephemeral
        ) {
            continue;
        }
        by_name.insert(
            m.config.name.clone(),
            format!(
                "{}.{}.{}",
                m.config.target.catalog, m.config.target.schema, m.config.target.table
            ),
        );
    }
    Ok(by_name)
}

pub(crate) fn resolve_touched_apply_targets(
    config: &rocky_core::config::RockyConfig,
    config_path: &Path,
    targets: impl IntoIterator<Item = String>,
) -> Result<TouchedTargets> {
    // Fail CLOSED. This map is a POLICY input for `rocky compact` / `rocky
    // archive` — both destructive. Degrading an unconfinable models glob to
    // "no models" would leave every target unresolved, and this function's own
    // doc is explicit that an unresolved target reaches `default_agent_effect`
    // *only* when no configured rule's scope is satisfied by the default
    // attribute set — it is NOT guaranteed to. A rule that allows under
    // default attributes would therefore authorize a destructive apply the
    // operator's real model attributes might have denied.
    //
    // Same reasoning `locate_models_dir` states for itself: a probe that
    // cannot answer "is this inside the project?" is not a probe that answers
    // yes. If we cannot say what this apply touches, we refuse rather than
    // guess.
    let models_dir = resolve_confined_config_models_dir(config_path, Some(config)).context(
        "refusing to gate this apply: the project's models glob could not be confined to the \
         project root, so the touched-target attributes backing the policy decision cannot be \
         established",
    )?;
    let models_dir = Some(models_dir);
    let models_glob = resolve_config_models_glob(config_path, Some(config));
    // Physical FQN (lowercased) → the logical models that declare it, plus
    // the set of known logical names, from the project's model sidecars.
    // Best-effort: a load failure just leaves the maps empty and every target
    // falls through as-is.
    let mut fqn_owners: BTreeMap<String, Vec<String>> = BTreeMap::new();
    let mut names: BTreeSet<String> = BTreeSet::new();
    // Partial, NOT `load_project_models`: this map is a policy input, so losing
    // it wholesale because one unrelated subdirectory is malformed is a
    // fail-open, not a degraded answer. An unresolved FQN is evaluated against
    // DEFAULT attributes, so a rule scoped to a positive attribute
    // (`layer = "gold"`) stops matching and the apply can fall through to a
    // permissive default. Keep every mapping that loaded and warn about the rest
    // — those specific targets still fall back to defaults, which is exactly the
    // pre-existing limitation documented above.
    let (models, load_errors) = match (models_dir.as_deref(), models_glob.as_deref()) {
        (Some(dir), Some(glob)) => crate::models_loader::load_project_models_matching_partial(
            dir,
            glob,
            Some(&config.freshness),
        ),
        (Some(dir), None) => {
            crate::models_loader::load_project_models_partial(dir, Some(&config.freshness))
        }
        (None, _) => (Vec::new(), Vec::new()),
    };
    for e in &load_errors {
        tracing::warn!(
            error = %format!("{e:#}"),
            "some models could not be loaded; policy attributes for their targets fall back to defaults"
        );
    }
    for m in &models {
        names.insert(m.config.name.clone());
        // An ephemeral model materializes nothing:
        // its `[target]` is a phantom the compiler excludes from ownership
        // too (`project.rs`). Indexing it here let a scratch model's policy
        // govern a real table it never owned (#1815, review round seven).
        if matches!(
            m.config.strategy,
            rocky_core::models::StrategyConfig::Ephemeral
        ) {
            continue;
        }
        let fqn = format!(
            "{}.{}.{}",
            m.config.target.catalog, m.config.target.schema, m.config.target.table
        )
        .to_lowercase();
        let owners = fqn_owners.entry(fqn).or_default();
        if !owners.contains(&m.config.name) {
            owners.push(m.config.name.clone());
        }
    }

    let mut touched = BTreeMap::new();
    let mut resolved = BTreeSet::new();
    for target in targets {
        let by_fqn = match fqn_owners.get(&target.to_lowercase()).map(Vec::as_slice) {
            None | Some([]) => None,
            Some([owner]) => Some(owner.clone()),
            // Two models declaring one physical table is the compiler's E036,
            // which the maintenance loader (partial, not the compiler) never
            // sees. Keeping one owner silently let the policy plane evaluate
            // whichever name sorted last and the ledger record only that one —
            // a denied co-owner vanished (#1815, review round six). Refused
            // only when the plan actually names that table (round seven): a
            // duplicate elsewhere in the project is the compiler's to report.
            Some(owners) => {
                return Err(anyhow::anyhow!(
                    "refusing to gate this apply: maintenance target '{target}' is declared \
                     by models {} (compiler E036). A destructive apply against a table with \
                     two owners cannot say whose policy governs it; fix the duplicate target \
                     first",
                    owners
                        .iter()
                        .map(|o| format!("'{o}'"))
                        .collect::<Vec<_>>()
                        .join(" and ")
                ));
            }
        };
        let by_name = names.contains(&target).then(|| target.clone());
        let name = match (by_fqn, by_name) {
            // A model that targets a table spelled like its own name: one
            // model either way.
            (Some(fqn_owner), Some(named)) if fqn_owner == named => fqn_owner,
            (Some(fqn_owner), Some(named)) => {
                return Err(anyhow::anyhow!(
                    "refusing to gate this apply: maintenance target '{target}' is both the \
                     target table of model '{fqn_owner}' and the name of model '{named}'. \
                     The plan cannot say which it means and this apply is destructive; \
                     rename one of them, or re-plan with the form that names only one"
                ));
            }
            (Some(fqn_owner), None) => fqn_owner,
            (None, Some(named)) => named,
            (None, None) => {
                // Neither a known table nor a known name: kept verbatim so a
                // blanket rule still gates it, but it is no model's key.
                touched.insert(target, PolicyCapability::Apply);
                continue;
            }
        };
        resolved.insert(name.clone());
        touched.insert(name, PolicyCapability::Apply);
    }
    Ok(TouchedTargets { touched, resolved })
}

/// A maintenance plan's policy subjects, and which of them the resolver
/// could vouch for as compiled models. See [`resolve_touched_apply_targets`].
#[derive(Debug, Default)]
pub(crate) struct TouchedTargets {
    /// Every subject, keyed for the policy plane (`Apply`).
    pub(crate) touched: BTreeMap<String, PolicyCapability>,
    /// The subjects that are models of the compiled project.
    pub(crate) resolved: BTreeSet<String>,
}

/// Gate a maintenance apply (`compact` / `archive`) under
/// [`PolicyCapability::Apply`], reusing the exact seam the governed apply
/// kinds run: resolve the models dir from the SAME config snapshot, pull the
/// authoritative remote freeze/budget ledger + durable freeze markers before
/// the gate reads them (a cross-pod freeze must deny — fail-closed on a backend
/// blip), evaluate against the plan's enforcement principal
/// (`most_restrictive(runtime, kind_default)`), and translate the verdict with
/// the shared [`apply_policy_gate`] (Deny → refuse, RequireReview → require the
/// `rocky review` marker, Allow / NotConfigured → proceed).
///
/// Runs BEFORE any warehouse statement executes. There is deliberately no
/// post-apply upload half: compact/archive mutate no durable ledger state, so
/// the gate's decision rows are local audit only (the freeze *enforcement* is
/// the pre-gate download, which this performs).
#[allow(clippy::too_many_arguments)]
pub(crate) async fn gate_maintenance_apply(
    root: &Path,
    plan: &PersistedPlan,
    plan_id: &str,
    config: &rocky_core::config::RockyConfig,
    config_path: &Path,
    state_path: &Path,
    runtime_principal: PolicyPrincipal,
    actor: &rocky_core::config::PrincipalRef,
    targets: &TouchedTargets,
) -> Result<()> {
    let touched = &targets.touched;
    let target_dialects = &super::compile::target_dialects(Some(config), config_path);
    let models_dir = resolve_confined_config_models_dir(config_path, Some(config))?;
    let models_glob = resolve_config_models_glob(config_path, Some(config));
    // Pull the authoritative remote freeze/budget ledger before the gate reads
    // it (fail-closed; a no-op unless a `[policy]` block + non-empty touched set
    // + a remote backend mean the gate will actually consult the ledger).
    sync_remote_ledger_before_gate(config, state_path, touched).await?;
    // The durable freeze-marker LIST, same guard — a marker-only freeze whose
    // ledger row was erased by a concurrent state upload must still deny.
    let marker_freezes = marker_freezes_before_gate(config, touched).await?;
    let gate = evaluate_apply_policy_with_policy_matching(
        config.policy.as_ref(),
        plan_id,
        plan.enforcement_principal(runtime_principal),
        actor,
        touched,
        EmptyTouched::NoOp,
        &models_dir,
        models_glob.as_deref(),
        target_dialects,
        state_path,
        &marker_freezes,
        // The resolver says which subjects are models; a verbatim table is
        // gated but records no model's key.
        GateSubjects::Resolved(&targets.resolved),
    );
    apply_policy_gate(root, plan_id, gate)
}

pub(crate) fn apply_policy_gate(root: &Path, plan_id: &str, gate: PolicyGate) -> Result<()> {
    match gate {
        PolicyGate::NotConfigured | PolicyGate::Allow => Ok(()),
        // NOT grouped with the arm above. A config that would not load may well
        // carry a `[policy]` block that denies this exact plan; proceeding
        // would enforce nothing while reporting success (#1559).
        PolicyGate::Unloadable { reason } => Err(anyhow::anyhow!(
            "refusing to apply plan '{plan_id}': the project config failed to load, so any \
             configured [policy] rules cannot be enforced (fail-closed). Fix the config and \
             re-run. Cause: {reason}"
        )),
        PolicyGate::RequireReview {
            model,
            rule_id,
            reason,
        } => match super::review::review_marker_state(root, plan_id) {
            super::review::ReviewMarkerState::Approved(_) => Ok(()),
            super::review::ReviewMarkerState::Invalid { reason } => {
                Err(invalid_review_marker_error(plan_id, &reason))
            }
            super::review::ReviewMarkerState::Absent => {
                let rule = rule_id.map(|r| format!(" (rule {r})")).unwrap_or_default();
                bail!(
                    "policy requires human review for plan '{plan_id}': model '{model}'{rule} \
                     resolved to require_review — {reason}. \
                     Review and approve it with `rocky review {plan_id} --approve`, \
                     then re-run `rocky apply {plan_id}`."
                )
            }
        },
        PolicyGate::Deny {
            model,
            rule_id,
            reason,
        } => {
            let rule = rule_id.map(|r| format!(" (rule {r})")).unwrap_or_default();
            bail!(
                "policy DENIES plan '{plan_id}': model '{model}'{rule} — {reason}. \
                 A deny cannot be satisfied by review; this mutation is reserved for a human. \
                 Re-scope the change (e.g. propose to a branch) or have a human apply it."
            )
        }
    }
}

/// The union of `verify_after` check names the winning rules require for a
/// plan's *proceeding* models.
///
/// Re-evaluates the policy per touched model and, for every model that did
/// **not** resolve to `deny` (a `deny` never reaches apply), collects the
/// winning rule's `verify_after` list. Returns a sorted, de-duplicated set;
/// empty when no `[policy]` block is configured or no matched rule carries a
/// `verify_after` (the common case — no post-apply gate).
fn required_verify_after(
    policy: Option<&rocky_core::config::PolicyConfig>,
    principal: PolicyPrincipal,
    touched: &BTreeMap<String, PolicyCapability>,
    // `None` when the keys are tables that no compiled model describes: the
    // attribute map is empty and the models directory is not read.
    models_dir: Option<&Path>,
    models_glob: Option<&str>,
    target_dialects: &rocky_compiler::operand_check::TargetDialects,
    external_dependencies: &BTreeSet<String>,
) -> Vec<String> {
    // Finding 1: takes the SAME `[policy]` snapshot the gate used, rather than
    // reloading `rocky.toml` — a swap between the gate and this resolution could
    // otherwise change the `verify_after` set the governed apply enforces.
    let Some(policy) = policy else {
        return Vec::new();
    };
    let attrs = match models_dir {
        Some(dir) => model_attributes(dir, models_glob, target_dialects, external_dependencies),
        None => Ok(BTreeMap::new()),
    };
    match attrs {
        Ok(attrs) => verify_after_over(policy, principal, touched, &attrs)
            .into_iter()
            .collect(),
        // Fail SAFE for verification selection: if attributes cannot be
        // established, verify every touched model rather than silently
        // verifying only the default-attribute matches.
        Err(_) => touched.keys().cloned().collect(),
    }
}

/// The `verify_after` checks owed by the winning rules of the rows a gate
/// recorded. A plan with a `deny` row does not proceed, so it owes none that
/// matter.
fn recorded_verify_after(
    policy: &rocky_core::config::PolicyConfig,
    rows: &[PolicyDecisionRecord],
) -> BTreeSet<String> {
    rows.iter()
        .filter_map(|row| policy.rules.get(row.rule_id?))
        .flat_map(|rule| rule.verify_after.iter())
        .map(|check| check.expose().to_string())
        .collect()
}

/// The checks [`required_verify_after`] collects, over known attributes.
fn verify_after_over(
    policy: &rocky_core::config::PolicyConfig,
    principal: PolicyPrincipal,
    touched: &BTreeMap<String, PolicyCapability>,
    attrs_map: &BTreeMap<String, ModelAttributes>,
) -> BTreeSet<String> {
    let mut names: BTreeSet<String> = BTreeSet::new();
    for (model, capability) in touched {
        let owned;
        let attrs = match attrs_map.get(model) {
            Some(a) => a,
            None => {
                owned = ModelAttributes {
                    name: model.clone(),
                    ..Default::default()
                };
                &owned
            }
        };
        let decision = policy::evaluate(policy, principal, *capability, attrs);
        if decision.effect == PolicyEffect::Deny {
            continue;
        }
        if let Some(idx) = decision.matched_rule
            && let Some(rule) = policy.rules.get(idx)
        {
            names.extend(rule.verify_after.iter().map(|v| v.expose().to_string()));
        }
    }
    names
}

/// Run the `verify_after` post-apply gate: confirm every named check ran and
/// **passed** in *this apply's own run*, and record a verification custody
/// entry either way.
///
/// `run_id` is the unique id this apply forced its run to record under (see
/// [`new_apply_run_id`] / the `run_id_override` on `commands::run::run`). The
/// gate resolves the run by that id via [`StateStore::get_run`] rather than
/// reading "the latest run" — a concurrent run finishing in between must never
/// be mistaken for this apply's run and satisfy its gate.
///
/// Fail-closed on three fronts:
/// - **Run not found** for `run_id` (e.g. the run was skipped by idempotency,
///   or a `--dag` apply never recorded under this id) ⇒ every required check is
///   unverifiable ⇒ halt.
/// - A named check that **failed** ⇒ halt.
/// - A named check **absent** from the run's captured outcomes ⇒ halt.
///
/// Duplicate check names are aggregated with **AND**: per-table checks share a
/// fixed name (e.g. `row_count` is emitted once per table), so a required check
/// passes only if it ran at least once *and every occurrence passed*. A naive
/// last-writer-wins map would let a later passing table mask an earlier failing
/// one.
///
/// On success the custody entry records `effect = allow`; on failure it records
/// `effect = deny`, an alert is raised, and an error is returned.
///
/// Auto-rollback runs only where a rollback substrate exists. None does today
/// (the content-addressed / Iceberg pointer-swap path is object-store-only and
/// has no local read-back), so a failed verification is **halt-only**: the
/// mutation has already landed and stays in place until a human reverts it.
/// That state is stated plainly in the error rather than papered over with a
/// rollback that would not actually run.
fn run_verify_after(
    plan_id: &str,
    principal: PolicyPrincipal,
    actor: &PrincipalRef,
    required: &[String],
    run_id: &str,
    state_path: &Path,
) -> Result<()> {
    if required.is_empty() {
        return Ok(());
    }

    // Finding 6: `run_verify_after` only runs when checks are required, so its
    // custody row is ALWAYS budget/verify-relevant. Open the ledger fail-closed
    // with a bounded retry on advisory-lock contention (rather than a single
    // best-effort open) so the custody half of the budget-burn pair is durable.
    let store = open_ledger_with_retry(state_path)
        .with_context(|| format!("failed to open state store at {}", state_path.display()))?;
    let verdict = evaluate_verify_after(&store, plan_id, principal, actor, required, run_id)?;
    record_verify_after_custody(&store, &verdict.record)?;
    drop(store);
    verdict.into_result(plan_id, required)
}

/// The outcome of a post-apply `verify_after` evaluation: the custody row to
/// persist and the checks that could not be confirmed.
struct VerifyAfterVerdict {
    /// The exact custody row. Persisted once on the Local backend, replayed
    /// verbatim by every ledger-seam attempt on a remote one (#1242).
    record: PolicyDecisionRecord,
    /// Unconfirmed required checks; empty means the gate passed.
    failures: Vec<String>,
}

impl VerifyAfterVerdict {
    /// Report the verdict: `Ok` when every required check was confirmed, the
    /// halt-only error otherwise. Call AFTER the custody row is durable.
    fn into_result(self, plan_id: &str, required: &[String]) -> Result<()> {
        // Check names come from `verify_after` config and may hold a resolved
        // `${VAR}`. Every message below prints the `${NAME}` form (#1919).
        let render = rocky_core::secret_registry::render_placeholders;
        if self.failures.is_empty() {
            eprintln!(
                "verify_after: {} post-apply check(s) passed [{}].",
                required.len(),
                render(&required.join(", "))
            );
            return Ok(());
        }
        let failures = render(&self.failures.join("; "));
        // Alert: a post-apply verification failure is an operational event, not
        // a routine warning.
        warn!(
            target: "rocky::policy",
            plan_id,
            failures = %failures,
            "verify_after post-apply gate FAILED"
        );
        bail!(
            "verify_after gate FAILED for plan '{plan_id}': {failures}. \
             No rollback substrate is available, so the mutation HAS ALREADY LANDED and remains in \
             place — it must be reverted manually. The failure is recorded in the policy-decision ledger."
        )
    }
}

/// Evaluate this apply's required `verify_after` checks against its own run
/// record and construct the custody row. Reads only; writes nothing.
fn evaluate_verify_after(
    store: &StateStore,
    plan_id: &str,
    principal: PolicyPrincipal,
    actor: &PrincipalRef,
    required: &[String],
    run_id: &str,
) -> Result<VerifyAfterVerdict> {
    // Resolve *this apply's own* run by id (not "latest"). `None` means no run
    // was recorded under this id — fail closed below (every check unverifiable).
    let run = store
        .get_run(run_id)
        .with_context(|| format!("failed to read run '{run_id}' from state store"))?;

    let mut failures: Vec<String> = Vec::new();
    match run.as_ref() {
        // The run this apply produced could not be found — treat every required
        // check as unverifiable and halt (fail closed).
        None => {
            for name in required {
                failures.push(format!(
                    "{name} (apply run '{run_id}' not found — unverifiable)"
                ));
            }
        }
        // Fail closed on a check that did not run, failed, or ran and measured
        // nothing. `unverified_required_checks` is the single implementation of
        // that question — the drift-governance finalizer calls the same one, so
        // the two gates cannot drift apart on what "confirmed" means.
        Some(record) => {
            failures =
                rocky_core::state::unverified_required_checks(&record.check_outcomes, required);
        }
    }
    let passed = failures.is_empty();

    // The ledger row is read later by processes that never loaded this config
    // (`rocky audit` reads only the state store), so their registry cannot
    // render it. Store the `${NAME}` form, not the resolved check names
    // (#1919).
    let reason = render_placeholders(&if passed {
        format!("verify_after passed: [{}]", required.join(", "))
    } else {
        format!(
            "verify_after FAILED: {}. No rollback substrate available — the mutation stands; halt-only.",
            failures.join("; ")
        )
    });
    let record = PolicyDecisionRecord {
        approval: None,
        seq: 0,
        keys_recorded: false,
        fail_closed: false,
        models: Vec::new(),
        timestamp: chrono::Utc::now(),
        plan_id: plan_id.to_string(),
        principal,
        capability: PolicyCapability::Apply,
        model: "*".to_string(),
        effect: if passed {
            PolicyEffect::Allow
        } else {
            PolicyEffect::Deny
        },
        rule_id: None,
        reason,
        verify_after: required.iter().map(|n| render_placeholders(n)).collect(),
        auto_apply: None,
        principal_ref: Some(actor.clone()),
    };
    Ok(VerifyAfterVerdict { record, failures })
}

/// Persist a verify-after custody row. Finding 6: FAIL-CLOSED — the verify
/// custody row is the budget-burning half of the pair, so a write failure must
/// abort (not warn-and-continue) rather than silently leave the failed apply
/// un-burnable.
fn record_verify_after_custody(store: &StateStore, record: &PolicyDecisionRecord) -> Result<()> {
    store.record_policy_decision(record).with_context(|| {
        format!(
            "fail-closed: could not persist the verify_after custody row for plan '{}' — \
             the autonomy-budget pair would be incomplete, so a later agent action could \
             auto-allow. Retry when the state store is not contended.",
            record.plan_id
        )
    })
}

/// Apply a `PlanKind::AiAuthored` plan.
///
/// AI-authored plans carry a `RunPlan` payload identical in shape to a plain
/// `PlanKind::Run` plan, but a bare `rocky apply` must NOT execute them — an
/// AI agent could have authored a change that drops a column or rewrites a
/// model. Execution is gated on a review marker written by
/// `rocky review <plan-id> --approve`:
///
/// - marker ABSENT → `bail!` instructing the operator to review first.
/// - marker INVALID (unreadable, unparseable, or naming a DIFFERENT plan) →
///   `bail!` with its own distinct error; it never counts as an approval.
/// - marker APPROVED (parses AND names this plan) → dispatch the identical
///   execution path as [`run_apply_run_plan`] via [`execute_run_plan`].
///
/// The check runs unconditionally, after the policy gate (#1459), so policy
/// can only tighten it. It verifies the marker, not the approver.
#[allow(clippy::too_many_arguments)]
async fn run_apply_ai_authored_plan(
    root: &Path,
    config_path: &Path,
    plan_id: &str,
    state_path: &Path,
    runtime_principal: PolicyPrincipal,
    actor: &rocky_core::config::PrincipalRef,
    output_json: bool,
    tests: ApplyTests,
) -> Result<ApplyOutcome> {
    let plan = read_plan(root, plan_id)
        .with_context(|| format!("failed to read AI-authored plan '{plan_id}'"))?;

    if plan.kind != PlanKind::AiAuthored {
        bail!(
            "plan '{plan_id}' is a {} plan, not an ai_authored plan. \
             Use `rocky apply {plan_id}` and let the dispatcher route it.",
            plan.kind,
        );
    }

    let run_plan: RunPlan = serde_json::from_value(plan.payload.clone())
        .context("failed to deserialize ai_authored plan payload")?;

    require_reviewable_plan_fingerprint(&plan, plan_id)?;

    validate_run_plan_execution_shape(plan_id, &run_plan)?;

    // policy seam 2: rule-driven refusal. When a `[policy]` block is configured,
    // the per-model policy evaluation (over the authoring principal and the
    // embedded, reviewed capability classification) supersedes the fixed
    // AiAuthored gate. Absent a `[policy]` block the evaluator is never
    // constructed and the pre-policy-plane marker gate remains — byte-identical to today.
    // THE single fingerprinted config snapshot for this apply (#1120) — the
    // replication-only check, the pre-gate sync decision, the policy gate,
    // `execute_run_plan`'s reads, and `run()`'s execution all read THIS
    // instance. Deliberate behavior delta: HARD load (formerly `.ok()`) — an
    // unloadable config fails at the gate instead of inside `run()`. See the
    // twin note in `run_apply_run_plan`.
    let loaded = std::sync::Arc::new(
        rocky_core::config::load_rocky_config_fingerprinted(config_path).with_context(|| {
            format!(
                "refusing to apply plan '{plan_id}': failed to load config from {}",
                config_path.display()
            )
        })?,
    );
    preflight_run_plan_shadow_support(&loaded.config, &run_plan)?;
    // #2239: before the ledger sync, the policy gate, or any decision row.
    refuse_governed_dag_apply(&plan, plan_id, &run_plan, runtime_principal)?;
    verify_reviewed_dag_scope(&plan, plan_id, &loaded.config, config_path, &run_plan)?;
    let target_dialects = &super::compile::target_dialects(Some(&loaded.config), config_path);
    let (models_dir, models_glob) =
        run_model_selection_at(&loaded.config, root, config_path, &run_plan)?;
    let principal = plan.enforcement_principal(runtime_principal);
    let groups = run_plan_gate_groups(
        &loaded.config,
        &plan,
        &run_plan,
        root,
        config_path,
        &models_dir,
        models_glob.as_deref(),
        target_dialects,
    )?;
    let RunPlanGate {
        gate,
        touched,
        modelless,
        groups,
    } = evaluate_run_plan_gate(
        &loaded.config,
        groups,
        plan_id,
        principal,
        actor,
        state_path,
        target_dialects,
    )
    .await?;
    // #1459: human review is a FLOOR for an AI-authored plan, not a
    // policy-dependent extra. This used to run only under
    // `PolicyGate::NotConfigured`; every other gate went straight to
    // `apply_policy_gate`, which returns `Ok(())` for `Allow` without
    // consulting the marker. So configuring a `[policy]` block that resolved
    // to `Allow` waived human review entirely — the protection was strongest
    // with governance switched OFF, which is the opposite of what an operator
    // would predict.
    //
    // `Allow` answers "may this principal do this?". The review gate answers
    // "did a human read this machine-written change?". One is not an answer to
    // the other, and `PolicyGate::RequireReview` already exists for estates
    // that want policy to drive review.
    //
    // Order matters. The policy gate runs FIRST so its own refusals keep their
    // wording and precedence: `Deny` still denies, and `RequireReview` without a
    // marker still reports "policy requires human review" — which is what proves
    // the kind-aware `ai_authored => agent` default is load-bearing.
    //
    // The marker check then runs unconditionally, catching the case policy lets
    // through: `Allow` (and `NotConfigured`) return `Ok(())` without consulting
    // the marker. Policy can therefore only TIGHTEN this gate, never waive it.
    //
    // The check is `review_marker_state`, not a bare existence probe: a marker
    // that exists but does not parse, or names a different plan, REFUSES with
    // its own error instead of approving — a truncated or mispasted marker
    // must never stand in for a human sign-off.
    apply_policy_gate(root, plan_id, gate)?;
    match super::review::review_marker_state(root, plan_id) {
        super::review::ReviewMarkerState::Approved(_) => {}
        super::review::ReviewMarkerState::Invalid { reason } => {
            return Err(invalid_review_marker_error(plan_id, &reason));
        }
        super::review::ReviewMarkerState::Absent => {
            bail!(
                "AI-authored plan '{plan_id}' has not been reviewed and approved. \
                 An AI agent authored this change, so it cannot be applied directly. \
                 Review the breaking-change report and approve it first with \
                 `rocky review {plan_id} --approve`, then re-run `rocky apply {plan_id}`."
            );
        }
    }
    verify_plan_models_before_execution(
        &plan,
        plan_id,
        &loaded.config,
        config_path,
        root,
        &run_plan,
        modelless,
        principal,
    )?;

    // Resolve the post-apply verification checks before the run plan is moved.
    let verify_checks = run_plan_verify_after(
        loaded.config.policy.as_ref(),
        principal,
        &groups,
        target_dialects,
    );
    refuse_dag_verify_after(plan_id, &run_plan, &verify_checks)?;

    // Finding 3 (pre-run half): make the plain rule decision durable on remote
    // before `run`'s start-download replaces the local ledger — see the twin in
    // `run_apply_run_plan`.
    if !verify_checks.is_empty() {
        commit_governed_rule_decision(
            &loaded.config,
            root,
            plan_id,
            principal,
            actor,
            &touched,
            &models_dir,
            models_glob.as_deref(),
            target_dialects,
            state_path,
        )
        .await?;
    }

    // One unique id for this apply's run, threaded into execution and into the
    // post-apply gate so the gate reads exactly this run, not "latest".
    let apply_run_id = new_apply_run_id();
    let governed = governed_run_context(
        &plan,
        principal,
        actor,
        plan_id,
        root,
        config_path,
        !run_plan.models.is_empty(),
    );
    let run_models_dir = run_models_dir(root, &run_plan, &models_dir, models_glob.as_deref());
    let termination = Box::pin(execute_run_plan(
        config_path,
        std::sync::Arc::clone(&loaded),
        plan_id,
        run_plan,
        run_models_dir,
        state_path,
        output_json,
        &apply_run_id,
        governed.as_ref(),
        actor,
        tests,
    ))
    .await;
    let termination = match termination {
        Err(e) if is_lost_run_record(&e) => {
            return Err(verify_after_despite_lost_record(
                e,
                finish_apply_verify_after(
                    plan_id,
                    principal,
                    actor,
                    verify_checks,
                    &apply_run_id,
                    state_path,
                    &loaded.config,
                    governed.as_ref(),
                ),
            )
            .await);
        }
        other => other?,
    };
    finish_apply_verify_after(
        plan_id,
        principal,
        actor,
        verify_checks,
        &apply_run_id,
        state_path,
        &loaded.config,
        governed.as_ref(),
    )
    .await?;
    Ok(apply_outcome_for(termination, &apply_run_id))
}

/// Why an agent (governed) `--dag` apply is refused: the DAG's sub-runs carry
/// no governance context, so they would execute ungated.
fn governed_dag_refusal(plan_id: &str) -> String {
    format!(
        "refusing to apply plan '{plan_id}' as an agent: a `--dag` apply is not yet \
         policy-gated (its sub-runs execute ungated). Re-plan without `--dag`, or have a \
         human apply it."
    )
}

/// Refuse a governed `--dag` apply up front, before the remote ledger sync,
/// the policy gate or a committed rule decision touch any state. The same
/// refusal in `execute_run_plan` stays as the backstop.
fn refuse_governed_dag_apply(
    plan: &PersistedPlan,
    plan_id: &str,
    run_plan: &RunPlan,
    runtime_principal: PolicyPrincipal,
) -> Result<()> {
    if run_plan.dag && plan.enforcement_principal(runtime_principal) == PolicyPrincipal::Agent {
        bail!("{}", governed_dag_refusal(plan_id));
    }
    Ok(())
}

/// #2239: a reviewable `--dag` plan executes only if every model the DAG
/// runs, in every pipeline's directory, still matches the fingerprint the plan
/// and its approval recorded. Runs whoever applies the plan, as late as
/// possible before execution. A plan without `--dag`, or one that is not
/// review-gated, is checked later by [`verify_plan_models_before_execution`].
fn verify_reviewed_dag_scope(
    plan: &PersistedPlan,
    plan_id: &str,
    config: &rocky_core::config::RockyConfig,
    config_path: &Path,
    run_plan: &RunPlan,
) -> Result<()> {
    if !reviewed_dag_plan(plan, run_plan) {
        return Ok(());
    }
    super::approval_scope::verify_dag_scope_for_apply(plan, plan_id, config, config_path, run_plan)
}

fn reviewed_dag_plan(plan: &PersistedPlan, run_plan: &RunPlan) -> bool {
    run_plan.dag && super::review::plan_is_reviewable(plan)
}

/// A run plan executes only if the models it would run still match the
/// fingerprint the plan (and any approval of it) recorded. `run` recompiles
/// the models on disk; before this, only an agent's apply was re-checked
/// (inside `run`), so a person's apply ran models edited after the plan was
/// made. A person's apply compares the models alone; an agent's compares the
/// models and the config they run under (see
/// [`super::approval_scope::verify_plan_models_for_apply`]).
///
/// Called after the policy and review gates, so their refusals keep their
/// precedence, and before any warehouse statement. Skipped where nothing
/// would be re-checked twice or nothing compiled runs: a reviewed `--dag`
/// plan ([`verify_reviewed_dag_scope`] already ran), and, without `--dag`, a
/// model-less pipeline (snapshot, load, quality) and a replication-only plan.
#[allow(clippy::too_many_arguments)]
fn verify_plan_models_before_execution(
    plan: &PersistedPlan,
    plan_id: &str,
    config: &rocky_core::config::RockyConfig,
    config_path: &Path,
    root: &Path,
    run_plan: &RunPlan,
    modelless: bool,
    principal: PolicyPrincipal,
) -> Result<()> {
    // A `--dag` plan also binds the project's seeds, which its apply loads
    // even where no compiled model runs, so neither carve-out covers it.
    if reviewed_dag_plan(plan, run_plan)
        || (!run_plan.dag && (modelless || is_replication_only(config, run_plan)))
    {
        return Ok(());
    }
    super::approval_scope::verify_plan_models_for_apply(
        plan,
        plan_id,
        Some(config),
        config_path,
        root,
        run_plan,
        principal,
    )
}

fn require_reviewable_plan_fingerprint(plan: &PersistedPlan, plan_id: &str) -> Result<()> {
    let capabilities = plan.embedded_capabilities();
    if capabilities.fingerprint_version == 0 || capabilities.models_fingerprint.is_none() {
        bail!(
            "refusing to apply review-gated plan '{plan_id}' without an execution fingerprint. \
             Re-run `rocky plan` and review the new plan before applying."
        );
    }
    Ok(())
}

/// Apply a `PlanKind::Backfill` plan — a scoped, review-gated recovery run.
///
/// A backfill plan is composed by the engine (`rocky backfill`) in response to
/// a failure or gap, so its gate is stricter than a normal plan and is a hard
/// rule rather than policy-tunable:
///
/// - It is **always** review-gated. A `rocky review <plan-id> --approve` marker
///   must exist regardless of any configured policy — a permissive `[policy]`
///   never relaxes this. Backfills are where blast radius hides.
/// - Policy may make the gate *stricter*: an agent-scoped `deny backfill {…}`
///   rule hard-refuses even a reviewed plan. A policy `require_review` is
///   already satisfied by the marker the always-on gate demands.
///
/// Once cleared, execution reuses the standard run path
/// ([`crate::commands::run::execute_backfill_set`]) so classified retry (R1)
/// and failure containment (R2) apply to the rebuild. The closure is never
/// re-authored — a backfill only re-runs existing recipes over its window.
///
/// **Why this arm does not call [`validate_run_plan_execution_shape`]** (#1325).
/// It is the third kind carrying a `RunPlan` payload, and the other two —
/// `Run` and `AiAuthored` — do call it. The reason this one is safe is NOT
/// that a backfill plan cannot carry a rejected shape (`dag && model`, or
/// `dag && resume`):
/// `build_run_plan` hardcodes `dag: false` / `model: None` / no resume today,
/// but that is
/// the argument #1173 already rejected, since the check exists precisely for
/// plans written by an OLDER binary, and a plan payload is on-disk JSON that
/// the gc apply path already treats as possibly hand-authored.
///
/// It is safe because this arm never READS `dag`, `model`, or either resume
/// field. It consumes
/// `models_dir`, `models`, `partition_from`, `partition_to`, `parallel`, and
/// `env` — the last feeding the governance fingerprint gate, not model
/// selection — so the DAG runner is never reached and DAG-precedence cannot
/// widen the authorized scope.
///
/// This list is the whole basis of that claim, so keep it exhaustive: it read
/// `env` for three weeks while enumerating only the first five, which made the
/// tripwire below unreliable on the day it shipped. If you add a field read
/// here, add it here too.
///
/// That guarantee is structural, not enforced: routing a backfill through the
/// shared `execute_run_plan` (as `Run` and `AiAuthored` already do) would
/// reintroduce the exposure with no test failing. Add the shape validation
/// here if this arm ever grows a consumer of `dag` or `model`.
async fn run_apply_backfill_plan(
    root: &Path,
    config_path: &Path,
    plan_id: &str,
    state_path: &Path,
    runtime_principal: PolicyPrincipal,
    actor: &rocky_core::config::PrincipalRef,
    output_json: bool,
) -> Result<ApplyOutcome> {
    let plan = read_plan(root, plan_id)
        .with_context(|| format!("failed to read backfill plan '{plan_id}'"))?;

    if plan.kind != PlanKind::Backfill {
        bail!(
            "plan '{plan_id}' is a {} plan, not a backfill plan. \
             Use `rocky apply {plan_id}` and let the dispatcher route it.",
            plan.kind,
        );
    }

    let run_plan: RunPlan = serde_json::from_value(plan.payload.clone())
        .context("failed to deserialize backfill plan payload")?;

    require_reviewable_plan_fingerprint(&plan, plan_id)?;

    // HARD RULE: a backfill is always review-gated, regardless of policy.
    match super::review::review_marker_state(root, plan_id) {
        super::review::ReviewMarkerState::Approved(_) => {}
        super::review::ReviewMarkerState::Invalid { reason } => {
            return Err(invalid_review_marker_error(plan_id, &reason));
        }
        super::review::ReviewMarkerState::Absent => bail!(
            "backfill plan '{plan_id}' has not been reviewed and approved. \
             A backfill re-runs recipes over a scoped window and can hide blast \
             radius, so it always requires a human sign-off — a permissive policy \
             does not waive it. Review the scope and approve it with \
             `rocky review {plan_id} --approve`, then re-run `rocky apply {plan_id}`."
        ),
    }

    // Policy can only tighten the gate: a `deny` hard-refuses even a reviewed
    // backfill. The marker above already satisfies any policy `require_review`.
    //
    // Finding 1: ONE fingerprinted config snapshot for the entire backfill
    // apply — the sync decision, the policy gate, the execute-from-owned
    // routing verification, and `execute_backfill_set` all read THIS instance,
    // so a `rocky.toml` swap can't point any of them at a different config
    // (and the recorded `config_hash` is this snapshot's load-time
    // fingerprint, not a later path re-read — #1120/F10). Fail-closed
    // pre-check folded in: a config-load ERROR bails here (the execution path
    // doesn't itself need the config, so an unenforced `[policy]` must fail
    // loud); a genuinely absent config keeps the NotConfigured posture.
    let cfg = match rocky_core::config::load_rocky_config_fingerprinted(config_path) {
        Ok(c) => Some(c),
        Err(rocky_core::config::ConfigError::FileNotFound { .. }) => None,
        Err(e) => {
            return Err(anyhow::Error::new(e).context(format!(
                "refusing to apply backfill plan '{plan_id}': {} failed to load, so any \
                 configured [policy] rules cannot be enforced (fail-closed). Fix the config and \
                 re-run `rocky apply {plan_id}`.",
                config_path.display()
            )));
        }
    };
    // The gate and `execute_backfill_set` read this one directory, anchored
    // at the project root as review and the models check anchor it (#2336).
    let models_dir = backfill_models_dir(root, &run_plan);
    let models_dir = models_dir.as_path();
    // A backfill's `models` list IS the authoritative rebuild closure the
    // engine composed and will execute (see `execute_backfill_set` below), not
    // an informational hint — gate on it directly.
    let touched = touched_models_for_run(&plan, &run_plan.models);
    // WP-01 PR-B (2b, R3-4): ONE session for the whole backfill apply,
    // acquired BEFORE the policy gate and threaded into
    // `execute_backfill_set` (which owns the always-finalize terminal half).
    // This replaces the unconditional `download_remote_ledger_unconditional`
    // that stood here: a backfill writes on top of the artifact/run/provenance
    // ledger, so the download is unconditional for a remote backend (not
    // gated on policy) and fail-closed via `require_synced` — and it must
    // happen exactly ONCE, here. A second in-executor download after the gate
    // would wholesale-replace the replicated `POLICY_DECISIONS` table
    // (downloads replace replicated tables) and erase the decision row the
    // policy gate below writes between the two downloads — the decision must
    // survive to the terminal upload. `Durable`: a backfill is always
    // review-gated, so a lost terminal upload must fail the apply.
    let backfill_state_cfg = cfg
        .as_ref()
        .map(|l| l.config.state.clone())
        .unwrap_or_default();
    // Absent config → false, i.e. the pre-existing local-only table set (#1620).
    let backfill_replicate = cfg
        .as_ref()
        .is_some_and(|l| l.config.cache.schemas.replicate);
    let mut session = rocky_core::state_sync::RemoteStateSession::new(
        &backfill_state_cfg,
        state_path,
        rocky_core::state_sync::FinalizeDurability::Durable,
        backfill_replicate,
    );
    if let Err(e) = session.acquire().await {
        // `Err` = double-acquire misuse, or a #1228 concurrency refusal
        // (`CasUnsupported` / `CasRequired`); consume defensively so no
        // exit path can leak the session.
        session.abandon("backfill acquire failed").await;
        return Err(e.into());
    }
    if let Err(e) = session.require_synced() {
        session
            .abandon("backfill download failure (fail-closed)")
            .await;
        return Err(anyhow::Error::new(e).context(
            "failed to download remote state before backfill apply; a remote-backend \
             backfill apply requires the state backend reachable to read the authoritative \
             ledger",
        ));
    }

    // Durable freeze-marker LIST for the gate below, hoisted here (the `prep`
    // closure is synchronous) so a fail-closed refusal abandons the session
    // like every other pre-execution refusal. An absent config has no
    // `[policy]` to enforce ⇒ empty set.
    let marker_freezes = match cfg.as_ref() {
        Some(loaded) => match marker_freezes_before_gate(&loaded.config, &touched).await {
            Ok(markers) => markers,
            Err(e) => {
                session
                    .abandon("backfill marker listing failure (fail-closed)")
                    .await;
                return Err(e);
            }
        },
        None => Vec::new(),
    };

    // Gate + preparation, captured so EVERY pre-execution refusal (policy
    // deny, malformed plan window, snapshot preflight, routing mismatch,
    // unloadable config) consumes the session before returning — a refused
    // apply mutated nothing this session must persist, so it abandons
    // (no upload), matching the old shape where the upload-after only ran
    // once execution had been reached.
    #[allow(clippy::type_complexity)]
    let target_dialects =
        &super::compile::target_dialects(cfg.as_ref().map(|l| &l.config), config_path);
    let prep: Result<(
        BTreeSet<String>,
        crate::commands::run::PartitionRunOptions,
        Option<ExecFingerprintGate>,
        rocky_core::config::LoadedConfig,
    )> = (|| {
        let gate = evaluate_apply_policy_with_policy(
            cfg.as_ref().and_then(|l| l.config.policy.as_ref()),
            plan_id,
            plan.enforcement_principal(runtime_principal),
            actor,
            &touched,
            EmptyTouched::NoOp,
            models_dir,
            target_dialects,
            state_path,
            &marker_freezes,
        );
        if let PolicyGate::Deny {
            model,
            rule_id,
            reason,
        } = gate
        {
            let rule = rule_id.map(|r| format!(" (rule {r})")).unwrap_or_default();
            bail!(
                "policy DENIES backfill plan '{plan_id}': model '{model}'{rule} — {reason}. \
                 A deny cannot be satisfied by review; re-scope the backfill or have a \
                 human apply it."
            );
        }

        let set: BTreeSet<String> = run_plan.models.iter().cloned().collect();
        if set.is_empty() {
            bail!("backfill plan '{plan_id}' names no models to rebuild");
        }
        // The models the backfill rebuilds must still match the fingerprint
        // its approval covered. `execute_backfill_set` recompiles them from
        // disk. A backfill is agent-by-kind, so this is the full check.
        super::approval_scope::verify_plan_models_for_apply(
            &plan,
            plan_id,
            cfg.as_ref().map(|l| &l.config),
            config_path,
            root,
            &run_plan,
            plan.enforcement_principal(runtime_principal),
        )?;

        // A half-open window must never execute: `to_selection` only yields a
        // Range when BOTH bounds are present, so a lone bound would silently fall
        // through to `PartitionSelection::Latest` — rebuilding one partition of a
        // scope the reviewer approved as "from January". The CLI now rejects lone
        // bounds at parse time; this guards plans persisted before that (or
        // hand-authored plan files).
        if run_plan.partition_from.is_some() != run_plan.partition_to.is_some() {
            bail!(
                "backfill plan '{plan_id}' carries a half-open partition window \
                 (from: {:?}, to: {:?}) — executing it would rebuild only the \
                 latest partition, not the approved range. Re-compose the backfill \
                 with both --from and --to (or neither).",
                run_plan.partition_from,
                run_plan.partition_to,
            );
        }

        // Only the partition window carries over — a backfill never resumes,
        // shadows, or runs `--latest`/`--missing`.
        let partition_opts = crate::commands::run::PartitionRunOptions {
            partition: None,
            from: run_plan.partition_from.clone(),
            to: run_plan.partition_to.clone(),
            latest: false,
            missing: false,
            lookback: None,
            parallel: run_plan.parallel,
        };

        // Governed-apply TOCTOU gate (E) for the backfill path — an agent backfill
        // apply refuses if the compiled IR / config changed since the plan.
        let governed = governed_run_context(
            &plan,
            plan.enforcement_principal(runtime_principal),
            actor,
            plan_id,
            root,
            config_path,
            // A backfill executes its `model_set`; carry the reviewed-set signal (it
            // routes through `execute_backfill_set`, not the seam-guarded legs, but
            // keep the derivation consistent).
            !run_plan.models.is_empty(),
        );
        // ‼️ Finding #2: a backfill ALWAYS executes models (its `model_set`) —
        // preflight the reviewed source-schema snapshot before any warehouse mutation.
        preflight_snapshot(governed.as_ref(), plan_id, true)?;
        // Finding 1: the routing verification below runs against the SAME `cfg`
        // snapshot the gate/sync used — not a fresh `backfill_cfg` reload.
        let exec_fp_gate = match (governed.as_ref(), cfg.as_ref()) {
            (Some(ctx), Some(l)) => {
                // Fail-closed (#4/#5): verify the routing identity before executing.
                ctx.verify_routing_identity(&l.config)?;
                // The governance identity resolves the plan's persisted `--env`,
                // matching the plan-side fingerprint. Deliberately reads whatever
                // the payload carries rather than assuming what `build_run_plan`
                // writes today: the same reasoning #1173 rejected for `dag` /
                // `model` applies here, since a plan on disk may come from an
                // older binary or be hand-authored.
                Some(ctx.exec_fingerprint_gate(&l.config, run_plan.env.as_deref()))
            }
            // Fail-closed (#7): a governed backfill whose config would not load
            // cannot be routing-verified — refuse rather than execute ungated.
            (Some(_), None) => bail!(
                "refusing to apply governed backfill plan '{plan_id}': the config at {} could not be \
                 loaded, so the execution's routing/identity cannot be verified against the plan. \
                 Fix the config and re-run `rocky apply {plan_id}`.",
                config_path.display()
            ),
            _ => None,
        };

        // Execute-from-owned (finding B): hand the SAME verified snapshot
        // `verify_routing_identity` checked to `execute_backfill_set`, rather than a
        // reload a timed `rocky.toml` swap could redirect. A config that will not load
        // cannot be executed against; bail.
        let loaded = cfg.with_context(|| {
            format!(
                "failed to load config from {} (required for backfill)",
                config_path.display()
            )
        })?;
        Ok((set, partition_opts, exec_fp_gate, loaded))
    })();
    let (set, partition_opts, exec_fp_gate, loaded) = match prep {
        Ok(v) => v,
        Err(e) => {
            session.abandon("backfill refused before execution").await;
            return Err(e);
        }
    };

    // Mid-run freeze fence for the rebuild, built from the SAME verified
    // config snapshot and threaded alongside `exec_fp_gate`. Fail-closed
    // build errors abandon the session like the other pre-execution refusals.
    let freeze_fence = match crate::commands::freeze_fence::FreezeFence::build(
        &loaded.config.state,
        loaded.config.policy.is_some(),
        // The same enforcement principal the backfill gate uses (a backfill is
        // agent-by-kind even when a human applies it) so the fence withholds
        // exactly what the gate would deny.
        Some(plan.enforcement_principal(runtime_principal)),
    ) {
        Ok(fence) => fence,
        Err(e) => {
            session
                .abandon("backfill freeze-fence build failure (fail-closed)")
                .await;
            return Err(e);
        }
    };

    // Finding 5: a backfill MUTATES the warehouse + local ledger (run/artifact/
    // provenance rows) as it executes, so a mid-run failure can still have
    // committed state. The session moves into `execute_backfill_set`, whose
    // capture-result → ALWAYS-finalize → propagate shape preserves the old
    // unconditional fail-closed upload-after (the upload is not gated on
    // success).
    crate::commands::run::execute_backfill_set(
        &loaded,
        config_path,
        session,
        state_path,
        models_dir,
        &set,
        &partition_opts,
        exec_fp_gate.as_ref(),
        Some(&freeze_fence),
        output_json,
    )
    .await
    .with_context(|| format!("rocky apply backfill plan '{plan_id}' failed"))
    // The backfill executor threads no forced run id at this seam — the
    // honest answer is `None`, never a fabricated id.
    .map(|()| ApplyOutcome::Applied { run_id: None })
}

/// Apply a `PlanKind::Replication` plan by re-running discovery, asserting
/// the source state matches the persisted snapshot, then delegating to the
/// replication arm of `commands::run::run`.
///
/// Stale-source detection compares the snapshot built from a fresh discovery
/// against the one captured at plan time. Any difference (connectors added,
/// removed, renamed; tables added, removed, renamed; row counts changed when
/// the adapter surfaces them) is treated as drift and aborts the apply with
/// a clear "re-plan and re-apply" error. The check happens BEFORE any SQL
/// is emitted to the warehouse.
/// Rebuild the shadow routing a [`ReplicationPlan`] captured (#1403).
///
/// Deliberately the same shape as the `RunPlan` arm's reconstruction, branch
/// lookup included. `--branch` is internally `--shadow --shadow-schema
/// <branch.schema_prefix>` and clap rejects it alongside the shadow flags, so a
/// branch plan carries `shadow == false` — consulting only `shadow` would
/// replay it as a PRODUCTION run.
///
/// Extracted rather than inlined so the mapping is testable without standing up
/// an apply. The defect this fixes was invisible precisely because the decision
/// lived inside a long async function as a literal `None`.
///
/// `state_path` is read ONLY on the branch arm; the other arms never open the
/// store, so a caller with no branch cannot fail here on an unreadable path.
fn replication_shadow_config(
    replication_plan: &ReplicationPlan,
    state_path: &Path,
) -> Result<Option<rocky_core::shadow::ShadowConfig>> {
    // Mirrors the `RunPlan` arm: clap gives `--shadow-suffix` a default, and
    // the CLI drops it before it reaches a plan unless shadow was requested, so
    // a `None` here means "not a shadow plan" rather than "defaulted".
    let suffix = replication_plan
        .shadow_suffix
        .clone()
        .unwrap_or_else(|| "_rocky_shadow".to_string());

    if let Some(ref name) = replication_plan.branch {
        return Ok(Some(crate::commands::branch::resolve_branch_shadow_config(
            state_path, name, suffix,
        )?));
    }
    Ok(if replication_plan.shadow {
        Some(rocky_core::shadow::ShadowConfig {
            suffix,
            schema_override: replication_plan.shadow_schema.clone(),
            cleanup_after: false,
            branch: None,
        })
    } else {
        None
    })
}

async fn run_apply_replication_plan(
    root: &Path,
    config_path: &Path,
    plan_id: &str,
    state_path: &Path,
    runtime_principal: PolicyPrincipal,
    actor: &rocky_core::config::PrincipalRef,
    output_json: bool,
) -> Result<ApplyOutcome> {
    let plan = read_plan(root, plan_id)
        .with_context(|| format!("failed to read replication plan '{plan_id}'"))?;

    if plan.kind != PlanKind::Replication {
        bail!(
            "plan '{plan_id}' is a {} plan, not a replication plan. \
             Use `rocky apply {plan_id}` and let the dispatcher route it.",
            plan.kind,
        );
    }

    let replication_plan: ReplicationPlan = serde_json::from_value(plan.payload.clone())
        .context("failed to deserialize replication plan payload")?;

    // ONE fingerprinted config snapshot (#1120): the drift-detection
    // discovery below AND the delegated `run()` execution read THIS instance,
    // so a `rocky.toml` swap timed between the drift check and execution
    // cannot redirect the replication at a different config.
    let loaded = std::sync::Arc::new(
        rocky_core::config::load_rocky_config_fingerprinted(config_path)
            .with_context(|| format!("failed to load config from {}", config_path.display()))?,
    );
    let rocky_cfg = &loaded.config;

    // #1460: the plan's config snapshot had no reader. It was written at plan
    // time and never compared, so changing the adapter, database path, schema
    // template or strategy between plan and apply re-routed an approved plan to
    // unreviewed SQL or a different destination, with the source-state check
    // still passing because discovery was unchanged.
    //
    // Compared whole, deliberately. The field's own doc rejects extracting a
    // "replication-relevant subset" as a footgun: a runtime dependency on a
    // field outside the subset would silently break replay. So any config
    // change invalidates the plan and you re-plan.
    //
    // TWO LIMITS worth knowing, because this comparison looks stronger than it
    // is:
    //
    // 1. Secrets serialize as `"***"` by construction (`rocky_core::redacted`),
    //    so this compares routing and shape, NOT credentials. Swapping the
    //    password behind the same host is invisible.
    // 2. It does not bind the STATE authority. `StateConfig.valkey_url` is
    //    redacted whole, and the plan stores neither the resolved
    //    `--state-path` nor the CLI state namespace — both come from the
    //    caller at apply time. So a plan can compare equal here and still run
    //    against a different watermark/freeze/budget ledger, which can mean an
    //    unexpected full refresh or a freeze the reviewed authority recorded
    //    going unseen.
    //
    // Closing (2) needs a credential-free state-authority identity persisted in
    // the plan (backend, host/port/database, key prefix, resolved namespace).
    // That is a payload change, tracked separately rather than bolted on here.
    //
    // Since #1919 the snapshot holds each resolved `${VAR}` value as `${NAME}`,
    // so the comparison has two halves: the printable snapshot (structure and
    // literal values) and a keyed digest per section (the resolved values).
    // A plan written before that has no digests and a resolved snapshot, and
    // is compared the old way.
    let (differs, changed) = match &replication_plan.config_digests {
        Some(reviewed_digests) => {
            let (live_snapshot, live_digests) = crate::commands::plan::config_snapshot_forms(
                root, rocky_cfg, false,
            )
            .with_context(|| {
                format!(
                    "cannot verify plan '{plan_id}' against the live config. \
                             Nothing was written. Re-plan with `rocky plan` and apply the \
                             new plan_id"
                )
            })?;
            let mut changed =
                changed_config_sections(&replication_plan.config_snapshot, &live_snapshot);
            let mut sections: std::collections::BTreeSet<&String> =
                reviewed_digests.keys().collect();
            sections.extend(live_digests.keys());
            for section in sections {
                if reviewed_digests.get(section) != live_digests.get(section)
                    && !changed.contains(section)
                {
                    changed.push(section.clone());
                }
            }
            changed.sort();
            let differs = live_snapshot != replication_plan.config_snapshot
                || live_digests != *reviewed_digests;
            (differs, changed)
        }
        None => {
            let live_snapshot = serde_json::to_value(rocky_cfg)
                .context("failed to serialize the live config for the plan comparison")?;
            if live_snapshot == replication_plan.config_snapshot {
                (false, Vec::new())
            } else {
                // A plan without digests predates #1919: its snapshot may hold
                // resolved `${VAR}` values where this engine prints `${NAME}`.
                // If it matches the resolved form, nothing changed but the
                // form: refuse anyway (fail-closed) and say what is wrong.
                let live_resolved = rocky_core::env_string::with_env_values_scope(|| {
                    serde_json::to_value(rocky_cfg)
                })
                .context("failed to serialize the live config for the plan comparison")?;
                if live_resolved == replication_plan.config_snapshot {
                    bail!(
                        "re-plan: this plan was written by an older engine. Plan \
                         '{plan_id}' has no config digests, and its config snapshot holds \
                         values this engine prints as `${{NAME}}`, so the two cannot be \
                         compared.\n\
                         Nothing was written. Re-plan with `rocky plan` and apply the new \
                         plan_id."
                    );
                }
                let changed =
                    changed_config_sections(&replication_plan.config_snapshot, &live_snapshot);
                (true, changed)
            }
        }
    };
    if differs {
        bail!(
            "config has changed since plan '{plan_id}' was created{}.\n\
             The plan is the reviewed artifact, so applying it against a \
             different config would run SQL nobody approved — a changed \
             adapter, path, schema template or strategy redirects the write \
             while the source state still matches.\n\
             Nothing was written. Re-plan with `rocky plan` and apply the new \
             plan_id.\n\
             Note: credentials are redacted in the snapshot, so a changed \
             secret is not detected here.",
            if changed.is_empty() {
                String::new()
            } else {
                format!(" (differing sections: {})", changed.join(", "))
            }
        );
    }

    // #1460: the config comparison above cannot see the state authority —
    // `valkey_url` is redacted whole and the resolved `--state-path` is a
    // caller argument, absent from the config. Compare the recorded identity so
    // a plan cannot pass the config check and still apply against a different
    // watermark/freeze/budget ledger.
    //
    // Absent means the plan predates this field; skip rather than refuse every
    // older plan. New plans always record it.
    //
    // Warn rather than skip silently. A gate that disappears without a word is
    // how an unbound plan reaches a different ledger unnoticed, and the absence
    // is not self-announcing anywhere else. Whether an unbound plan should be
    // refused outright is a policy question, not one to settle by default.
    if replication_plan.state_authority.is_none() {
        warn!(
            target = "rocky::replication::state_authority",
            plan_id = plan_id,
            "plan records no state authority (written before that field existed); \
             applying WITHOUT verifying the state store matches the reviewed one"
        );
    }
    if let Some(reviewed_authority) = replication_plan.state_authority.as_deref() {
        let live_authority =
            crate::commands::plan::state_authority_identity(&rocky_cfg.state, state_path);
        if live_authority != reviewed_authority {
            bail!(
                "state authority has changed since plan '{plan_id}' was created.\n\
                 reviewed: {reviewed_authority}\n\
                 now:      {live_authority}\n\
                 Watermarks, freezes, budgets and idempotency keys live in the \
                 state store, so applying against a different one can redo work \
                 the reviewed ledger recorded as done, or miss a freeze it \
                 recorded.\n\
                 Nothing was written. Re-plan against the intended state store, \
                 or re-run with the state path the plan was created with."
            );
        }
    }

    let (_pipeline_name, pipeline) = crate::registry::resolve_replication_pipeline(
        rocky_cfg,
        replication_plan.pipeline.as_deref(),
    )?;
    let pattern = pipeline.schema_pattern()?;

    let adapter_registry = crate::registry::AdapterRegistry::from_config(rocky_cfg)?;
    let live_connectors = if let Some(ref disc) = pipeline.source.discovery {
        let discovery_adapter = adapter_registry.discovery_adapter(&disc.adapter)?;
        discovery_adapter
            .discover(&pattern.prefix)
            .await
            .map_err(|e| anyhow::anyhow!("{e}"))?
            .connectors
    } else {
        anyhow::bail!("no discovery adapter configured for this pipeline")
    };

    let live_snapshot = crate::commands::plan::build_source_state_snapshot(&live_connectors);

    // Drift tolerance: when the apply is filtered (e.g. `rocky run --filter id=<X>`
    // or `--filter client=<X>`) and the discovered drift is disjoint from the
    // filter scope, demote the abort to a WARN and proceed. Unfiltered applies
    // keep today's strict behaviour. Drift inside the filter scope (the
    // filtered source itself was added/removed/changed) still bails — that's a
    // real conflict the caller must resolve.
    match decide_drift_scope(
        &replication_plan.source_state_snapshot,
        &live_snapshot,
        replication_plan.filter.as_deref(),
        &pattern,
    ) {
        DriftScope::None => {}
        DriftScope::OutOfScope { drifted, filter } => {
            warn!(
                target = "rocky::replication::drift",
                filter = filter.as_str(),
                drifted = drifted.join(",").as_str(),
                "source state has drifted outside filter scope (filter={filter}, drifted=[{}]); \
                 continuing",
                drifted.join(", "),
            );
        }
        DriftScope::InScope {
            in_scope_drifted,
            filter,
        } => {
            let diff_summary = summarize_source_state_drift(
                &replication_plan.source_state_snapshot,
                &live_snapshot,
            );
            bail!(
                "source state has drifted since plan '{plan_id}' was created \
                 (in-scope under filter={filter}, affected=[{}]).\n\
                 {diff_summary}\n\
                 Re-plan with `rocky plan` and re-apply against the resulting plan_id.",
                in_scope_drifted.join(", ")
            );
        }
        DriftScope::Unfiltered => {
            let diff_summary = summarize_source_state_drift(
                &replication_plan.source_state_snapshot,
                &live_snapshot,
            );
            bail!(
                "source state has drifted since plan '{plan_id}' was created.\n\
                 {diff_summary}\n\
                 Re-plan with `rocky plan` and re-apply against the resulting plan_id."
            );
        }
    }

    // Snapshot matched — delegate to the existing replication codepath
    // by calling `commands::run::run` with model-related args set to
    // defaults. The replication arm inside `run` handles everything
    // from here. `state_path` is the namespace-aware path threaded from
    // main.rs, so a namespaced replication apply writes the namespaced file.
    let partition_opts = crate::commands::run::PartitionRunOptions::default();

    // Governance context (agent apply): gates the discovered replication target
    // set inside `run` before any table is materialized (D). A pure replication
    // plan carries no models, so the fingerprint is absent and the TOCTOU reject
    // is a no-op.
    let principal = plan.enforcement_principal(runtime_principal);
    let governed = governed_run_context(
        &plan,
        principal,
        actor,
        plan_id,
        root,
        config_path,
        // A pure replication apply delegates to `run` with default model args
        // (no --all/--models/--model) → it executes NO compiled models → an empty
        // reviewed set, so the executor legs keep their legitimate silent-skip.
        false,
    );
    // Force the replication run to record under the exact id that the
    // post-apply gate will resolve. A concurrent run must never satisfy this
    // plan's policy checks.
    let apply_run_id = new_apply_run_id();

    let replication_shadow_config = replication_shadow_config(&replication_plan, state_path)?;

    let termination = Box::pin(crate::commands::run::run(
        config_path,
        // Execute-from-owned: the SAME snapshot the drift check read (#1120).
        std::sync::Arc::clone(&loaded),
        replication_plan.filter.as_deref(),
        replication_plan.pipeline.as_deref(),
        state_path,
        replication_plan.governance_override.as_ref(),
        output_json,
        // No models directory — replication-only apply does not run
        // transformation models.
        None,
        // `--all` runs both replication and models; replication-only
        // apply never wants the model leg.
        false,
        replication_plan.resume.as_deref(),
        replication_plan.resume_latest,
        // Shadow routing replays, exactly as it does for a `RunPlan` (#1403).
        // Passing `None` here meant `rocky plan --shadow` was accepted and then
        // applied against PRODUCTION, reporting Success — the #1272 shape.
        replication_shadow_config.as_ref(),
        &partition_opts,
        // No model filter — replication runs every discovered table.
        None,
        // Cache TTL override — runtime-only, not part of the plan.
        None,
        replication_plan.idempotency_key.as_deref(),
        replication_plan.env.as_deref(),
        // Replication apply never runs transformation models; defer is moot.
        &crate::commands::run::DeferOptions::default(),
        // The skip gate only applies to transformation models; inert here.
        // The source-sync phase is off: apply never waits for or starts a sync.
        // No `[[tests]]` override: a replication apply builds no model.
        &crate::commands::run::SkipRunOptions::for_apply(None),
        // Replication apply runs no transformation models; vars are inert.
        &rocky_core::run_vars::RunVars::new(),
        Some(&apply_run_id),
        governed.as_ref(),
        // `--assume-fresh-state` is a `rocky run` runtime flag, never part of
        // a persisted plan — the replication apply path always runs without it.
        false,
        Some((plan_id, replication_plan.source_state_snapshot.as_slice())), // #1460
        actor,
    ))
    .await
    .with_context(|| format!("rocky apply replication plan '{plan_id}' failed"));
    let termination = match termination {
        Err(e) if is_lost_run_record(&e) => {
            return Err(verify_after_despite_lost_record(
                e,
                finish_apply_verify_after(
                    plan_id,
                    principal,
                    actor,
                    Vec::new(),
                    &apply_run_id,
                    state_path,
                    &loaded.config,
                    governed.as_ref(),
                ),
            )
            .await);
        }
        other => other?,
    };

    // Replication targets and their winning rules are discovered inside `run`.
    // Enforce the captured requirements after the run and persist/upload the
    // custody decision just like Run and AiAuthored plan shapes.
    finish_apply_verify_after(
        plan_id,
        principal,
        actor,
        Vec::new(),
        &apply_run_id,
        state_path,
        &loaded.config,
        governed.as_ref(),
    )
    .await?;
    Ok(apply_outcome_for(termination, &apply_run_id))
}

/// Outcome of the symmetric source-state drift comparison at apply time,
/// scoped against the active `--filter`.
///
/// Filtered applies (`rocky run --filter id=<X>` / `--filter client=<X>`)
/// only intend to touch the in-scope subset. Drift in the *complement* of
/// that subset is informational, not actionable — bailing throws away the
/// preceding bulk run's work and makes wrapping orchestrators non-idempotent
/// under steady-state source-system churn. Unfiltered applies keep the
/// strict semantics because any drift is structurally undefined.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum DriftScope {
    /// Snapshots match — proceed normally.
    None,
    /// Drift exists but the active filter excludes every drifted connector
    /// from scope. The caller logs a WARN and proceeds; the downstream
    /// `commands::run::run` call re-discovers and applies the same filter,
    /// so the in-scope subset still executes against fresh source state.
    OutOfScope {
        /// Sorted connector-ids that drifted (added/removed/changed) outside
        /// the filter scope. Surfaced in the WARN log so operators can
        /// correlate against upstream change events.
        drifted: Vec<String>,
        /// Echo of the `--filter` string for logging.
        filter: String,
    },
    /// Drift intersects the filter scope — the caller bails with the
    /// existing hard error. The `--filter` target itself was added,
    /// removed, or schema-changed since plan time; that's a real conflict
    /// the wrapping job needs to resolve.
    InScope {
        /// Sorted connector-ids that drifted *and* are in scope of the
        /// active filter. Surfaced in the bail message so operators see
        /// which filter-relevant connector(s) changed.
        in_scope_drifted: Vec<String>,
        /// Echo of the `--filter` string for the error message.
        filter: String,
    },
    /// No filter was specified — drift detected; the caller bails with
    /// the existing hard error (today's behaviour for unfiltered runs).
    Unfiltered,
}

/// Compute the drift-scope decision used by `run_apply_replication_plan`.
///
/// Pure function so the four FR acceptance scenarios are unit-testable
/// without standing up a discovery adapter or warehouse connection.
///
/// Algorithm:
/// 1. Compute the set of *drifted* connector-ids: every id whose
///    `ReplicationConnectorSnapshot` differs across `persisted` ↔ `live`
///    (added, removed, or any inner field changed — tables, row_count,
///    schema, source_type).
/// 2. If empty → `DriftScope::None`.
/// 3. If `filter` is `None` → `DriftScope::Unfiltered`.
/// 4. Otherwise, expand the filter scope: each connector-id from
///    `persisted ∪ live` that `matches_filter` accepts is in scope.
/// 5. Partition the drifted set by membership in the filter scope. If
///    *any* drifted id is in scope → `DriftScope::InScope`, else
///    `DriftScope::OutOfScope`.
///
/// `client=<X>` may resolve to multiple connector ids (multi-source
/// clients). The filter-scope set is the union of every connector that
/// matches today (live) and every connector that matched at plan time
/// (persisted) — that way a removed in-scope connector is correctly
/// surfaced as in-scope drift even though `live` no longer carries it.
pub(crate) fn decide_drift_scope(
    persisted: &[ReplicationConnectorSnapshot],
    live: &[ReplicationConnectorSnapshot],
    filter: Option<&str>,
    pattern: &SchemaPattern,
) -> DriftScope {
    use std::collections::BTreeMap;

    let persisted_map: BTreeMap<&str, &ReplicationConnectorSnapshot> =
        persisted.iter().map(|c| (c.id.as_str(), c)).collect();
    let live_map: BTreeMap<&str, &ReplicationConnectorSnapshot> =
        live.iter().map(|c| (c.id.as_str(), c)).collect();

    let mut drifted: BTreeSet<String> = BTreeSet::new();
    for id in persisted_map.keys().chain(live_map.keys()) {
        match (persisted_map.get(id), live_map.get(id)) {
            (Some(p), Some(l)) if p != l => {
                drifted.insert((*id).to_string());
            }
            (Some(_), None) | (None, Some(_)) => {
                drifted.insert((*id).to_string());
            }
            _ => {}
        }
    }

    if drifted.is_empty() {
        return DriftScope::None;
    }

    let Some(filter_str) = filter else {
        return DriftScope::Unfiltered;
    };

    // Filter string is well-formed at plan time (it round-tripped through
    // `parse_filter` inside `rocky plan`), but be defensive — if parsing
    // fails here we fall back to today's strict behaviour rather than
    // silently widening tolerance.
    let Ok((filter_key, filter_value)) = parse_filter(filter_str) else {
        return DriftScope::Unfiltered;
    };

    // Build the union of in-scope connector ids across persisted ∪ live.
    // A connector that was in scope at plan time but vanished from live
    // is correctly classified as in-scope drift (the caller must re-plan).
    let in_scope: BTreeSet<&str> = persisted_map
        .values()
        .chain(live_map.values())
        .filter(|snap| connector_matches_filter(snap, pattern, &filter_key, &filter_value))
        .map(|snap| snap.id.as_str())
        .collect();

    let in_scope_drifted: Vec<String> = drifted
        .iter()
        .filter(|id| in_scope.contains(id.as_str()))
        .cloned()
        .collect();

    if in_scope_drifted.is_empty() {
        DriftScope::OutOfScope {
            drifted: drifted.into_iter().collect(),
            filter: filter_str.to_string(),
        }
    } else {
        DriftScope::InScope {
            in_scope_drifted,
            filter: filter_str.to_string(),
        }
    }
}

/// Apply the connector-level `--filter` semantics from
/// [`crate::commands::matches_filter`] directly against a
/// [`ReplicationConnectorSnapshot`].
///
/// `matches_filter` takes `&DiscoveredConnector`, which is the
/// adapter-shaped value; the persisted plan stores the leaner
/// `ReplicationConnectorSnapshot` shape. Rather than synthesise a
/// `DiscoveredConnector`, we re-apply the same id / parsed-schema rules
/// so plan-time and apply-time filter semantics stay in lockstep.
///
/// `table=` is connector-pass-through here (same as `matches_filter`) —
/// per-table subsetting happens inside the downstream `run::run`.
fn connector_matches_filter(
    snap: &ReplicationConnectorSnapshot,
    pattern: &SchemaPattern,
    filter_key: &str,
    filter_value: &str,
) -> bool {
    if filter_key == "id" {
        return snap.id == filter_value;
    }
    if filter_key == "table" {
        return true;
    }
    let Ok(parsed) = pattern.parse(&snap.schema) else {
        return false;
    };
    match parsed.get(filter_key) {
        Some(val) => val == filter_value,
        None => parsed
            .get_multiple(filter_key)
            .is_some_and(|vals| vals.iter().any(|v| v == filter_value)),
    }
}

/// Render a human-readable summary of the diff between the persisted
/// source-state snapshot and the live one. Surfaced inside the
/// stale-source bail message so operators see what changed without
/// having to inspect the plan file by hand.
/// Top-level config sections that differ between two snapshots, so a refusal can
/// say *what* changed instead of only that something did. Names only — values may
/// contain redacted secrets and site-specific paths.
fn changed_config_sections(persisted: &serde_json::Value, live: &serde_json::Value) -> Vec<String> {
    let (Some(p), Some(l)) = (persisted.as_object(), live.as_object()) else {
        return Vec::new();
    };
    let mut keys: std::collections::BTreeSet<&String> = p.keys().collect();
    keys.extend(l.keys());
    keys.into_iter()
        .filter(|k| p.get(*k) != l.get(*k))
        .map(ToString::to_string)
        .collect()
}

pub(crate) fn summarize_source_state_drift(
    persisted: &[ReplicationConnectorSnapshot],
    live: &[ReplicationConnectorSnapshot],
) -> String {
    use std::collections::BTreeMap;

    let persisted_map: BTreeMap<&str, &ReplicationConnectorSnapshot> =
        persisted.iter().map(|c| (c.id.as_str(), c)).collect();
    let live_map: BTreeMap<&str, &ReplicationConnectorSnapshot> =
        live.iter().map(|c| (c.id.as_str(), c)).collect();

    let mut lines = vec![format!(
        "  persisted snapshot: {} connector(s); live snapshot: {} connector(s)",
        persisted.len(),
        live.len(),
    )];

    let added: Vec<&str> = live_map
        .keys()
        .filter(|k| !persisted_map.contains_key(*k))
        .copied()
        .collect();
    let removed: Vec<&str> = persisted_map
        .keys()
        .filter(|k| !live_map.contains_key(*k))
        .copied()
        .collect();

    if !added.is_empty() {
        lines.push(format!(
            "  connectors added (in live, not in plan): {}",
            added.join(", ")
        ));
    }
    if !removed.is_empty() {
        lines.push(format!(
            "  connectors removed (in plan, not in live): {}",
            removed.join(", ")
        ));
    }
    for (id, p_conn) in &persisted_map {
        if let Some(l_conn) = live_map.get(id)
            && p_conn != l_conn
        {
            lines.push(format!(
                "  connector '{id}' changed (tables: {} -> {}; schema/type may also differ)",
                p_conn.tables.len(),
                l_conn.tables.len(),
            ));
        }
    }
    lines.join("\n")
}

/// Apply a `PlanKind::Promote` plan by executing the pre-built SQL statements
/// against the warehouse adapter.
///
/// Gates (approval, breaking-change) are NOT re-run — they ran at plan time
/// and their outcomes are captured in the persisted `PromotePlan`. Apply only
/// executes the SQL and emits audit events for `PromoteStarted` /
/// `PromoteCompleted` / `PromoteFailed`.
async fn run_apply_promote_plan(
    root: &Path,
    config_path: &Path,
    plan_id: &str,
    state_path: &Path,
    runtime_principal: PolicyPrincipal,
    actor: &rocky_core::config::PrincipalRef,
    output_json: bool,
) -> Result<()> {
    use crate::output::print_json;

    let plan = read_plan(root, plan_id)
        .with_context(|| format!("failed to read promote plan '{plan_id}'"))?;

    if plan.kind != PlanKind::Promote {
        bail!(
            "plan '{plan_id}' is a {} plan, not a promote plan. \
             Use `rocky apply {plan_id}` and let the dispatcher route it.",
            plan.kind,
        );
    }

    let promote_plan: PromotePlan = serde_json::from_value(plan.payload.clone())
        .context("failed to deserialize promote plan payload")?;

    // policy seam 3: mirror the apply-time policy enforcement on the promote
    // path. The gate returns the ONE config snapshot it verified; the promote
    // executor below resolves its adapter from that same instance (#1120).
    let loaded = gate_promote_plan(
        root,
        config_path,
        plan_id,
        plan.enforcement_principal(runtime_principal),
        actor,
        &promote_plan,
        state_path,
    )?;

    // Build actor identity for apply-time audit events.
    let actor = crate::commands::branch::approver_identity_pub().unwrap_or_else(|_| {
        crate::output::ApproverIdentity {
            email: "unknown".to_string(),
            name: None,
            host: "unknown".to_string(),
            source: crate::output::ApproverSource::Local,
        }
    });

    let mut audit = promote_plan.plan_audit.clone();

    audit.push(AuditEvent {
        kind: AuditEventKind::PromoteStarted,
        at: chrono::Utc::now(),
        actor: actor.clone(),
        branch: promote_plan.branch_name.clone(),
        branch_state_hash: promote_plan.branch_state_hash.clone(),
        reason: Some(format!("apply plan_id={plan_id}")),
        breaking_changes: None,
    });

    // `rocky apply <promote-plan>` has no `--pipeline` selector, but the plan
    // carries the RESOLVED pipeline it was built against (#2019) — nothing
    // about applying a recorded plan is ambiguous, so we thread that through
    // instead of re-resolving from the config. A plan written before this
    // field existed carries `None` and falls back to the old resolver
    // behavior for that specific legacy plan (unchanged: still errors on a
    // multi-pipeline config, as before).
    let (targets_out, overall_success) = crate::commands::branch::run_promote_apply(
        &loaded,
        &promote_plan.targets,
        promote_plan.pipeline.as_deref(),
    )
    .await?;

    audit.push(AuditEvent {
        kind: if overall_success {
            AuditEventKind::PromoteCompleted
        } else {
            AuditEventKind::PromoteFailed
        },
        at: chrono::Utc::now(),
        actor: actor.clone(),
        branch: promote_plan.branch_name.clone(),
        branch_state_hash: promote_plan.branch_state_hash.clone(),
        reason: None,
        breaking_changes: None,
    });

    let output = BranchPromoteOutput {
        version: env!("CARGO_PKG_VERSION").to_string(),
        command: "branch promote".to_string(),
        branch: promote_plan.branch_name.clone(),
        branch_state_hash: promote_plan.branch_state_hash.clone(),
        approvals_used: promote_plan.approvals_used.clone(),
        approvals_rejected: promote_plan.approvals_rejected.clone(),
        breaking_changes: promote_plan.breaking_changes.clone(),
        targets: targets_out,
        audit,
        success: overall_success,
    };

    if output_json {
        print_json(&output)?;
    } else if output.success {
        println!(
            "promoted branch '{}' ({} targets) via plan {plan_id}",
            output.branch,
            output.targets.len()
        );
    } else {
        println!(
            "promote failed for branch '{}' — target outcomes:",
            output.branch
        );
        crate::commands::branch::print_promote_failure_targets(&output.targets);
    }

    if !overall_success {
        bail!("`rocky apply {plan_id}` (promote) did not complete successfully");
    }
    Ok(())
}

/// Execute `rocky run` directly (the inline path that `rocky run` aliases to).
///
/// Skips plan persistence — equivalent to `rocky apply --inline`. This exists
/// so the binary's `Command::Run` dispatch can delegate here, establishing the
/// routing for the eventual Phase 4 `rocky run` → `rocky apply --inline`
/// deprecation without changing the current behaviour.
///
/// The argument count mirrors `commands::run::run` exactly — same surface,
/// thin passthrough. `#[allow(clippy::too_many_arguments)]` follows the same
/// pattern as `commands::run::run`.
#[allow(clippy::too_many_arguments)]
pub async fn run_apply_inline_for_run(
    config_path: &Path,
    filter: Option<&str>,
    pipeline_name_arg: Option<&str>,
    state_path: &Path,
    governance_override: Option<&rocky_core::config::GovernanceOverride>,
    output_json: bool,
    models_dir: Option<&Path>,
    run_all: bool,
    resume_run_id: Option<&str>,
    resume_latest: bool,
    shadow_config: Option<&rocky_core::shadow::ShadowConfig>,
    partition_opts: &crate::commands::run::PartitionRunOptions,
    model_name_filter: Option<&str>,
    cache_ttl_override: Option<u64>,
    idempotency_key: Option<&str>,
    env: Option<&str>,
    defer_opts: &crate::commands::run::DeferOptions,
    skip_opts: &crate::commands::run::SkipRunOptions,
    run_vars: &rocky_core::run_vars::RunVars,
    assume_fresh_state: bool,
    contracts: Option<crate::commands::run::RunContracts<'_>>,
    // Who is running (RV4-P1). Stamped on the drift auto-apply custody rows.
    actor: &PrincipalRef,
    // `--refuse-hooks` (#2162): refuse a config that would fire hooks.
    refuse_hooks: bool,
    // The runtime principal class (`--principal` / `ROCKY_PRINCIPAL`). An
    // agent under `[policy]` is gated under the `run` capability (#2610).
    principal: PolicyPrincipal,
) -> Result<()> {
    // THE single fingerprinted config load for a bare `rocky run` (#1120):
    // this entry point loaded nothing before this change (run() re-read the
    // path internally), so this ADDS the one load rather than collapsing one.
    // The upstream signature (main.rs `Command::Run` dispatch) is unchanged.
    let loaded = std::sync::Arc::new(
        rocky_core::config::load_rocky_config_fingerprinted(config_path)
            .with_context(|| format!("failed to load config from {}", config_path.display()))?,
    );
    // Checked against the same snapshot the run executes, before any I/O.
    if refuse_hooks {
        crate::commands::run::refuse_configured_side_effects(&loaded.config.hooks)?;
    }
    // Thin passthrough — routes to the existing run implementation, with
    // the direct-run policy gate (#2610).
    let direct_gate = crate::commands::DirectRunGate::new(principal, actor.clone());
    crate::commands::run::run_with_direct_gate(
        config_path,
        loaded,
        filter,
        pipeline_name_arg,
        state_path,
        governance_override,
        output_json,
        models_dir,
        run_all,
        resume_run_id,
        resume_latest,
        shadow_config,
        partition_opts,
        model_name_filter,
        cache_ttl_override,
        idempotency_key,
        env,
        defer_opts,
        skip_opts,
        run_vars,
        // The inline `rocky run` path mints its own timestamp run_id; the
        // two-step apply's verify_after gate is the only override consumer.
        None,
        // Inline `rocky run` is never a governed two-step apply: its gate is
        // the direct-run gate below, not a plan gate.
        None,
        // `--assume-fresh-state` threads through from the CLI (main.rs
        // validated it against the configured `[state]` backend).
        assume_fresh_state,
        None, // #1460: inline `rocky run`, not a persisted plan
        contracts,
        actor,
        None,
        Some(&direct_gate),
    )
    .await
    .map(|_| ())
}

#[cfg(test)]
mod tests {
    /// Plain `rocky apply` keeps `[run] tests_on_run`. The fulfill loop's
    /// apply records tests only when the project enforces them, and never
    /// fails a model on one; under `off` or `report` it runs no test.
    #[test]
    fn apply_tests_resolves_the_fulfill_mode_from_the_config() {
        use super::ApplyTests;
        use rocky_core::config::TestsOnRun;
        for mode in [TestsOnRun::Off, TestsOnRun::Report, TestsOnRun::Enforce] {
            assert_eq!(ApplyTests::FromConfig.resolve(mode), None, "{mode:?}");
        }
        assert_eq!(
            ApplyTests::FulfillLoop.resolve(TestsOnRun::Enforce),
            Some(TestsOnRun::Report)
        );
        assert_eq!(
            ApplyTests::FulfillLoop.resolve(TestsOnRun::Report),
            Some(TestsOnRun::Off)
        );
        assert_eq!(
            ApplyTests::FulfillLoop.resolve(TestsOnRun::Off),
            Some(TestsOnRun::Off)
        );
    }

    #[tokio::test]
    async fn ai_apply_refuses_legacy_plan_before_execution() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let payload = serde_json::json!({"parallel": 1, "pipeline": "p", "models": []});
        let plan_id = crate::plan_store::write_plan(
            dir.path(),
            crate::plan_store::PlanKind::AiAuthored,
            &payload,
        )?;
        let err = super::run_apply_ai_authored_plan(
            dir.path(),
            &dir.path().join("rocky.toml"),
            &plan_id,
            &dir.path().join("state.redb"),
            super::PolicyPrincipal::Agent,
            &rocky_core::config::PrincipalRef::unnamed(),
            true,
            crate::commands::apply::ApplyTests::FromConfig,
        )
        .await
        .expect_err("a fingerprintless AI plan must refuse before config or warehouse work");
        let message = err.to_string();
        assert!(
            message.contains("without an execution fingerprint"),
            "{message}"
        );
        assert!(message.contains("Re-run `rocky plan`"), "{message}");
        Ok(())
    }

    #[test]
    fn execution_fingerprint_tracks_drop_existing_kind() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("switch.sql"), "SELECT 1 AS id\n").unwrap();
        let sidecar = dir.path().join("switch.toml");
        let write = |permission: &str| {
            std::fs::write(&sidecar, format!(
            "name = \"switch\"\n{permission}[strategy]\ntype = \"full_refresh\"\n[target]\ncatalog = \"\"\nschema = \"main\"\n"
        )).unwrap()
        };
        let fingerprint = || {
            let models = rocky_core::models::load_models_from_dir(dir.path(), None).unwrap();
            super::execution_ir_fingerprint(
                &models,
                "config",
                "governance",
                "execution",
                &super::ExecutionExtras::default(),
            )
            .unwrap()
        };
        write("");
        let absent = fingerprint();
        write("drop_existing_kind = \"view\"\n");
        let view = fingerprint();
        write("drop_existing_kind = \"table\"\n");
        let table = fingerprint();
        assert_ne!(absent, view);
        assert_ne!(view, table);
    }
    /// #1730. Both sides of the execution fingerprint must build the
    /// surrogate-key map with the SAME function over the SAME set.
    ///
    /// The plan side used `load_surrogate_keys_from_tree(models_dir)
    /// .unwrap_or_default()`: unfiltered, and emptied on any `ModelError`. The
    /// apply-side choke-point used the filtered, strict load. So a malformed
    /// spec collapsed the plan side to an empty map — the plan was persisted
    /// with no surrogate key in its fingerprint at all — while the apply side
    /// refused. Fail-open on the side that writes the plan.
    #[test]
    fn a_malformed_surrogate_key_spec_refuses_instead_of_emptying_the_map() {
        let dir = tempfile::tempdir().unwrap();
        let models = dir.path().join("models");
        std::fs::create_dir_all(&models).unwrap();
        std::fs::write(models.join("orders.sql"), "SELECT 1 AS id\n").unwrap();
        std::fs::write(
            models.join("orders.toml"),
            "name = \"orders\"\ntarget = { catalog = \"c\", schema = \"s\", table = \"orders\" }\n[[surrogate_key]]\nname = \"sk\"\ncolumns = [\"id\"]\n",
        )
        .unwrap();

        let compiled =
            rocky_core::models::load_models_from_dir(&models, None).expect("the fixture loads");

        // Control: a well-formed spec resolves, and the key is IN the map.
        let ok = super::resolved_surrogate_keys(&models, &compiled)
            .expect("a well-formed spec resolves");
        assert!(
            ok.contains_key("orders"),
            "precondition: the map is what carries the key into the fingerprint: {ok:?}"
        );

        // Now break the spec. `.unwrap_or_default()` used to swallow this to an
        // EMPTY map on the plan side and fingerprint the plan without it.
        std::fs::write(
            models.join("orders.toml"),
            "name = \"orders\"\ntarget = { catalog = \"c\", schema = \"s\", table = \"orders\" }\n[[surrogate_key]]\nname = \"sk\"\ncolumns = \"not-a-list\"\n",
        )
        .unwrap();
        let err = super::resolved_surrogate_keys(&models, &compiled)
            .expect_err("a malformed spec must refuse, not empty the fingerprint");
        assert!(
            format!("{err:#}").contains("surrogate_key"),
            "the refusal names what it could not read: {err:#}"
        );
    }

    /// #1730, the other half of "the same set": the map is FILTERED to the
    /// compiled models. A `.sql` under `models/` that is not a compiled model
    /// was in the plan side's map and not in the apply side's, so the two
    /// digests differed and `rocky apply` refused a legitimate plan.
    #[test]
    fn the_resolved_map_is_filtered_to_the_compiled_models() {
        let dir = tempfile::tempdir().unwrap();
        let models = dir.path().join("models");
        std::fs::create_dir_all(&models).unwrap();
        for name in ["orders", "shipments"] {
            std::fs::write(models.join(format!("{name}.sql")), "SELECT 1 AS id\n").unwrap();
            std::fs::write(
                models.join(format!("{name}.toml")),
                format!(
                    "name = \"{name}\"\ntarget = {{ catalog = \"c\", schema = \"s\", table = \"{name}\" }}\n[[surrogate_key]]\nname = \"sk\"\ncolumns = [\"id\"]\n"
                ),
            )
            .unwrap();
        }
        let all =
            rocky_core::models::load_models_from_dir(&models, None).expect("the fixture loads");
        assert_eq!(all.len(), 2);

        // Hand it ONE of the two, as a narrowed compile would.
        let one: Vec<_> = all
            .iter()
            .filter(|m| m.config.name == "orders")
            .cloned()
            .collect();
        let map = super::resolved_surrogate_keys(&models, &one).expect("resolves");
        assert!(map.contains_key("orders"));
        assert!(
            !map.contains_key("shipments"),
            "a model outside the compiled set must not enter the fingerprint: {map:?}"
        );
    }

    // ---- the policy gate fails closed on an unreadable config (#1559) ----

    /// A config that EXISTS but does not load must not read as "no policy
    /// configured". Those are different answers and only the first is
    /// permission — a configured `deny` used to stop denying when an unrelated
    /// `${VAR}` was unset.
    #[test]
    fn an_unreadable_config_is_unloadable_not_notconfigured() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = dir.path().join("rocky.toml");
        // Parses as a file, fails to LOAD: the variable is not set.
        std::fs::write(
            &cfg,
            "[adapter]\ntype = \"databricks\"\nhost = \"${ROCKY_T_UNSET_1559}\"\n\
             \n[policy]\nversion = 1\ndefault_agent_effect = \"deny\"\n",
        )
        .unwrap();

        let gate = evaluate_apply_policy(
            &cfg,
            "plan-1",
            PolicyPrincipal::Agent,
            &rocky_core::config::PrincipalRef::unnamed(),
            &BTreeMap::new(),
            crate::commands::apply::EmptyTouched::NoOp,
            dir.path(),
            &dir.path().join("state.redb"),
            &[],
        );
        assert!(
            matches!(gate, PolicyGate::Unloadable { .. }),
            "an unreadable config must be Unloadable, not {gate:?}"
        );

        // And the gate must refuse it rather than proceeding.
        let refused = apply_policy_gate(dir.path(), "plan-1", gate);
        assert!(
            refused.is_err(),
            "an unreadable policy must refuse the apply"
        );
    }

    /// A genuinely ABSENT config keeps the pre-policy-plane posture. Without
    /// this, failing closed on an unreadable config would also break every
    /// standalone `rocky compile --models …` project that has no rocky.toml.
    #[test]
    fn a_missing_config_is_still_notconfigured() {
        let dir = tempfile::tempdir().unwrap();
        let gate = evaluate_apply_policy(
            &dir.path().join("does-not-exist.toml"),
            "plan-1",
            PolicyPrincipal::Agent,
            &rocky_core::config::PrincipalRef::unnamed(),
            &BTreeMap::new(),
            crate::commands::apply::EmptyTouched::NoOp,
            dir.path(),
            &dir.path().join("state.redb"),
            &[],
        );
        assert!(
            matches!(gate, PolicyGate::NotConfigured),
            "an absent config must stay NotConfigured, not {gate:?}"
        );
        assert!(apply_policy_gate(dir.path(), "plan-1", gate).is_ok());
    }

    /// Aggregation must not lose an `Unloadable`. It ranks above `Deny`, so a
    /// readable `allow` on another model cannot out-vote it.
    #[test]
    fn unloadable_outranks_every_other_gate() {
        let unloadable = PolicyGate::Unloadable {
            reason: "boom".to_string(),
        };
        for other in [
            PolicyGate::NotConfigured,
            PolicyGate::Allow,
            PolicyGate::RequireReview {
                model: "m".into(),
                rule_id: None,
                reason: "r".into(),
            },
            PolicyGate::Deny {
                model: "m".into(),
                rule_id: None,
                reason: "r".into(),
            },
        ] {
            assert!(
                gate_rank(&unloadable) > gate_rank(&other),
                "Unloadable must outrank {other:?}"
            );
        }
    }
    use super::*;
    use crate::output::{ReplicationTableSnapshot, RunPlan};
    use crate::plan_store::write_plan;

    #[tokio::test]
    async fn maintenance_gate_refuses_an_escaping_models_glob() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let project = dir.path().join("project");
        let outside = dir.path().join("outside");
        std::fs::create_dir_all(&project)?;
        std::fs::create_dir_all(&outside)?;
        std::fs::write(outside.join("orders.sql"), "SELECT 1 AS id\n")?;
        std::fs::write(
            outside.join("orders.toml"),
            "name = \"orders\"\n[target]\ncatalog = \"w\"\nschema = \"s\"\ntable = \"orders\"\n",
        )?;

        let config_path = project.join("rocky.toml");
        std::fs::write(
            &config_path,
            "[adapter]\ntype = \"duckdb\"\npath = \"warehouse.duckdb\"\n\n\
             [pipeline.p]\ntype = \"transformation\"\nmodels = \"../outside/ord*.sql\"\n\n\
             [pipeline.p.target]\nadapter = \"default\"\n",
        )?;
        let config = rocky_core::config::load_rocky_config(&config_path)?;
        let plan = PersistedPlan {
            author: None,
            plan_id: "maintenance-plan".to_string(),
            kind: PlanKind::Compact,
            created_at: chrono::Utc::now(),
            format_version: 2,
            principal: None,
            payload: serde_json::json!({}),
        };
        let touched = TouchedTargets {
            touched: BTreeMap::from([("orders".to_string(), PolicyCapability::Apply)]),
            resolved: BTreeSet::from(["orders".to_string()]),
        };

        let error = gate_maintenance_apply(
            &project,
            &plan,
            &plan.plan_id,
            &config,
            &config_path,
            &project.join("state.redb"),
            PolicyPrincipal::Agent,
            &rocky_core::config::PrincipalRef::unnamed(),
            &touched,
        )
        .await
        .expect_err("maintenance apply must reject models outside the project");

        assert!(
            format!("{error:#}").contains("outside the project root"),
            "unexpected error: {error:#}"
        );
        Ok(())
    }

    /// A physical FQN must still resolve to its logical model name when an
    /// UNRELATED model elsewhere in the tree fails to load.
    ///
    /// This map is a policy input: `gate_maintenance_apply` evaluates an
    /// unresolved target against DEFAULT attributes, so an attribute-scoped rule
    /// (`layer = "gold"`) stops matching and a destructive compact/archive can
    /// fall through to a permissive default. Loading models strictly here would
    /// turn one broken draft into a policy fail-open, which is why this path
    /// deliberately uses the partial loader.
    #[test]
    fn touched_targets_resolve_despite_a_broken_sibling_model() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let config_path = root.join("rocky.toml");
        std::fs::write(
            &config_path,
            "[adapter]\ntype = \"duckdb\"\npath = \"p.duckdb\"\n\n\
             [pipeline.silver]\ntype = \"transformation\"\n\n\
             [pipeline.silver.target]\nadapter = \"default\"\n",
        )
        .unwrap();

        let models = root.join("models");
        std::fs::create_dir_all(models.join("staging")).unwrap();
        // The governed model, valid.
        std::fs::write(models.join("payments.sql"), "SELECT 1 AS id\n").unwrap();
        std::fs::write(
            models.join("payments.toml"),
            "name = \"payments\"\n[target]\ncatalog = \"wh\"\nschema = \"gold\"\ntable = \"payments\"\n",
        )
        .unwrap();
        // An unrelated broken draft one directory down.
        std::fs::write(models.join("staging").join("broken.sql"), "SELECT 1\n").unwrap();
        std::fs::write(models.join("staging").join("broken.toml"), "name = [\n").unwrap();

        let cfg = rocky_core::config::load_rocky_config(&config_path).unwrap();
        let touched =
            resolve_touched_apply_targets(&cfg, &config_path, ["wh.gold.payments".to_string()])
                .expect("a confinable models glob must resolve targets, not refuse");

        assert!(
            touched.touched.contains_key("payments"),
            "the physical FQN must map to the logical model name so an \
             attribute-scoped policy rule still fires; got {touched:?}"
        );
        assert!(
            touched.resolved.contains("payments"),
            "and it is a model: {touched:?}"
        );
    }

    /// The names-first order resolved a catalog FQN to the WRONG model when
    /// another model happened to be named like it: `rocky compact --catalog
    /// corp` discovers `corp.prod.orders` — model B's table — and a model A
    /// named `corp.prod.orders` (a legal dotted name) won the lookup, so the
    /// gate evaluated A, recorded A's key, and the review screen offered A's
    /// rows beside a plan that compacts B's table (#1815, review round five).
    /// The plan cannot say which it meant; a destructive apply refuses.
    #[test]
    fn an_ambiguous_maintenance_target_refuses_rather_than_picking_a_model() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let config_path = root.join("rocky.toml");
        std::fs::write(
            &config_path,
            "[adapter]\ntype = \"duckdb\"\npath = \"p.duckdb\"\n\n\
             [pipeline.silver]\ntype = \"transformation\"\n\n\
             [pipeline.silver.target]\nadapter = \"default\"\n",
        )
        .unwrap();
        let models = root.join("models");
        std::fs::create_dir_all(&models).unwrap();
        // Model A: NAMED corp.prod.orders, targeting somewhere else.
        std::fs::write(models.join("corp.prod.orders.sql"), "SELECT 1 AS id\n").unwrap();
        std::fs::write(
            models.join("corp.prod.orders.toml"),
            "name = \"corp.prod.orders\"\n[target]\ncatalog = \"warehouse\"\nschema = \"gold\"\ntable = \"shadow_orders\"\n",
        )
        .unwrap();
        // Model B: named orders, TARGETING corp.prod.orders.
        std::fs::write(models.join("orders.sql"), "SELECT 1 AS id\n").unwrap();
        std::fs::write(
            models.join("orders.toml"),
            "name = \"orders\"\n[target]\ncatalog = \"corp\"\nschema = \"prod\"\ntable = \"orders\"\n",
        )
        .unwrap();

        let cfg = rocky_core::config::load_rocky_config(&config_path).unwrap();
        let err =
            resolve_touched_apply_targets(&cfg, &config_path, ["corp.prod.orders".to_string()])
                .expect_err("a string that is one model's table and another's name must refuse");
        let msg = format!("{err:#}");
        assert!(
            msg.contains("target table of model 'orders'")
                && msg.contains("name of model 'corp.prod.orders'"),
            "the refusal names both readings: {msg}"
        );
    }

    /// Two models declaring the same physical table (the compiler's E036,
    /// invisible to the maintenance loader) used to collapse to whichever
    /// name sorted last: the policy plane evaluated that one, the ledger
    /// recorded that one, and a co-owner a rule denied simply vanished
    /// (#1815, review round six). A destructive apply refuses instead.
    #[test]
    fn a_table_with_two_owners_refuses_the_maintenance_gate() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let config_path = root.join("rocky.toml");
        std::fs::write(
            &config_path,
            "[adapter]\ntype = \"duckdb\"\npath = \"p.duckdb\"\n\n\
             [pipeline.silver]\ntype = \"transformation\"\n\n\
             [pipeline.silver.target]\nadapter = \"default\"\n",
        )
        .unwrap();
        let models = root.join("models");
        std::fs::create_dir_all(&models).unwrap();
        for name in ["pii_orders", "zzz_public"] {
            std::fs::write(models.join(format!("{name}.sql")), "SELECT 1 AS id\n").unwrap();
            std::fs::write(
                models.join(format!("{name}.toml")),
                format!(
                    "name = \"{name}\"\n[target]\ncatalog = \"corp\"\nschema = \"prod\"\ntable = \"orders\"\n"
                ),
            )
            .unwrap();
        }
        let cfg = rocky_core::config::load_rocky_config(&config_path).unwrap();
        let err =
            resolve_touched_apply_targets(&cfg, &config_path, ["corp.prod.orders".to_string()])
                .expect_err("two owners of one table must refuse, not pick one");
        let msg = format!("{err:#}");
        assert!(
            msg.contains("'pii_orders'") && msg.contains("'zzz_public'") && msg.contains("E036"),
            "the refusal names both owners: {msg}"
        );

        // A plan that never names the duplicated table is not refused for it:
        // the duplicate elsewhere is the compiler's to report.
        let targets = resolve_touched_apply_targets(&cfg, &config_path, ["x.y.z".to_string()])
            .expect("an untouched duplicate is not this plan's problem");
        assert!(targets.touched.contains_key("x.y.z"));
    }

    /// An ephemeral model materializes nothing; its `[target]`
    /// is a phantom the compiler excludes from ownership. Indexed as an owner
    /// here, a scratch model's `allow` rule governed a real table it never
    /// owned, and beside the real owner it raised a false two-owner refusal
    /// (#1815, review round seven). Indexing it again makes this fail.
    #[test]
    fn an_ephemeral_model_owns_no_table() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let config_path = root.join("rocky.toml");
        std::fs::write(
            &config_path,
            "[adapter]\ntype = \"duckdb\"\npath = \"p.duckdb\"\n\n\
             [pipeline.silver]\ntype = \"transformation\"\n\n\
             [pipeline.silver.target]\nadapter = \"default\"\n",
        )
        .unwrap();
        let models = root.join("models");
        std::fs::create_dir_all(&models).unwrap();
        std::fs::write(models.join("scratch.sql"), "SELECT 1 AS id\n").unwrap();
        std::fs::write(
            models.join("scratch.toml"),
            "name = \"scratch\"\n[strategy]\ntype = \"ephemeral\"\n[target]\ncatalog = \"corp\"\nschema = \"prod\"\ntable = \"orders\"\n",
        )
        .unwrap();
        let cfg = rocky_core::config::load_rocky_config(&config_path).unwrap();

        // Alone: the table is nobody's, so the target stays verbatim and is
        // no model's key.
        let alone =
            resolve_touched_apply_targets(&cfg, &config_path, ["corp.prod.orders".to_string()])
                .expect("a phantom target resolves to no owner");
        assert!(alone.touched.contains_key("corp.prod.orders"), "{alone:?}");
        assert!(alone.resolved.is_empty(), "{alone:?}");

        // Beside a real owner: that owner, and no two-owner refusal.
        std::fs::write(models.join("orders.sql"), "SELECT 1 AS id\n").unwrap();
        std::fs::write(
            models.join("orders.toml"),
            "name = \"orders\"\n[target]\ncatalog = \"corp\"\nschema = \"prod\"\ntable = \"orders\"\n",
        )
        .unwrap();
        let owned =
            resolve_touched_apply_targets(&cfg, &config_path, ["corp.prod.orders".to_string()])
                .expect("one real owner beside a phantom is one owner");
        assert!(
            owned.touched.contains_key("orders") && owned.resolved.contains("orders"),
            "{owned:?}"
        );
    }

    /// The PRODUCTION maintenance gate, end to end: a table its model targets
    /// records that model's key; a table no model targets is gated under its
    /// own string and records none. This reaches `gate_maintenance_apply`
    /// itself — the sibling test below hands `Resolved` to the evaluator by
    /// hand and so could not tell whether production does (#1815, review
    /// round six).
    ///
    /// The stranger is made to spell a model's NAME between resolution and
    /// the gate: the resolver and the gate's attribute compile read the model
    /// tree separately, so a model named `x.y.z` added in between is in the
    /// attribute map but not in the resolved set (round seven). That is the
    /// case where `Resolved` and `CompiledModels` differ, and passing
    /// `CompiledModels` in `gate_maintenance_apply` makes the last assertion
    /// fail.
    #[tokio::test]
    async fn the_maintenance_gate_records_a_key_for_a_model_and_none_for_a_stranger()
    -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let config_path = write_config(dir.path(), "")?;
        let models = dir.path().join("models");
        std::fs::create_dir_all(&models)?;
        std::fs::write(models.join("orders.sql"), "SELECT 1 AS id\n")?;
        std::fs::write(
            models.join("orders.toml"),
            "name = \"orders\"\n\n[strategy]\ntype = \"full_refresh\"\n\n\
             [target]\ncatalog = \"corp\"\nschema = \"prod\"\ntable = \"orders\"\n",
        )?;
        let cfg = rocky_core::config::load_rocky_config(&config_path)?;
        let targets = resolve_touched_apply_targets(
            &cfg,
            &config_path,
            ["corp.prod.orders".to_string(), "x.y.z".to_string()],
        )?;
        // Between resolution and the gate, a model NAMED like the stranger
        // appears (targeting elsewhere): the attribute map will hold it.
        std::fs::write(models.join("x.y.z.sql"), "SELECT 1 AS id\n")?;
        std::fs::write(
            models.join("x.y.z.toml"),
            "name = \"x.y.z\"\n\n[strategy]\ntype = \"full_refresh\"\n\n\
             [target]\ncatalog = \"c\"\nschema = \"s\"\ntable = \"xyz\"\n",
        )?;
        let plan = PersistedPlan {
            author: None,
            plan_id: "plan_gate".to_string(),
            kind: PlanKind::Compact,
            created_at: chrono::Utc::now(),
            format_version: 2,
            principal: None,
            payload: serde_json::json!({}),
        };
        let state = dir.path().join("state.redb");
        // The default agent posture escalates; the verdict is not the point.
        let _ = gate_maintenance_apply(
            dir.path(),
            &plan,
            "plan_gate",
            &cfg,
            &config_path,
            &state,
            PolicyPrincipal::Agent,
            &rocky_core::config::PrincipalRef::unnamed(),
            &targets,
        )
        .await;

        let rows = StateStore::open(&state)?.list_policy_decisions()?;
        let row = |model: &str| {
            rows.iter()
                .find(|r| r.plan_id == "plan_gate" && r.model == model)
                .unwrap_or_else(|| panic!("a row for {model}"))
        };
        assert_eq!(row("orders").models, vec!["orders".to_string()]);
        assert!(
            row("x.y.z").models.is_empty(),
            "a stranger is no model's key"
        );
        Ok(())
    }

    /// Without the ambiguity, a table resolves to the model that targets it
    /// (the FQN reading first), and a table no model targets is gated under
    /// its own string but records no model's key — the gate is told which
    /// keys the resolver vouched for. Passing `CompiledModels` for
    /// maintenance makes the last assertion fail.
    #[test]
    fn a_maintenance_table_resolves_to_its_model_and_a_stranger_records_no_key()
    -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let config_path = write_config(dir.path(), "")?;
        let models = dir.path().join("models");
        std::fs::create_dir_all(&models)?;
        std::fs::write(models.join("orders.sql"), "SELECT 1 AS id\n")?;
        std::fs::write(
            models.join("orders.toml"),
            "name = \"orders\"\n\n[strategy]\ntype = \"full_refresh\"\n\n\
             [target]\ncatalog = \"corp\"\nschema = \"prod\"\ntable = \"orders\"\n",
        )?;
        let cfg = rocky_core::config::load_rocky_config(&config_path)?;
        let targets = resolve_touched_apply_targets(
            &cfg,
            &config_path,
            ["corp.prod.orders".to_string(), "x.y.z".to_string()],
        )?;
        assert!(targets.touched.contains_key("orders"), "{targets:?}");
        assert!(targets.touched.contains_key("x.y.z"), "{targets:?}");
        assert!(targets.resolved.contains("orders") && !targets.resolved.contains("x.y.z"));

        let state = dir.path().join("state.redb");
        let _gate = super::evaluate_apply_policy_with_policy_matching(
            cfg.policy.as_ref(),
            "plan_m",
            PolicyPrincipal::Agent,
            &rocky_core::config::PrincipalRef::unnamed(),
            &targets.touched,
            crate::commands::apply::EmptyTouched::NoOp,
            &models,
            None,
            &Default::default(),
            &state,
            &[],
            super::GateSubjects::Resolved(&targets.resolved),
        );
        let rows = StateStore::open(&state)?.list_policy_decisions()?;
        let row = |model: &str| {
            rows.iter()
                .find(|r| r.plan_id == "plan_m" && r.model == model)
                .unwrap_or_else(|| panic!("a row for {model}"))
        };
        assert_eq!(row("orders").models, vec!["orders".to_string()]);
        assert!(
            row("x.y.z").models.is_empty(),
            "a stranger is no model's key"
        );
        Ok(())
    }

    /// A models glob that cannot be confined to the project root REFUSES the
    /// maintenance gate rather than degrading to "no models".
    ///
    /// This map is a policy input for `rocky compact` / `rocky archive`, both
    /// destructive. An empty map leaves every target unresolved, and this
    /// function's own doc is explicit that an unresolved target reaches
    /// `default_agent_effect` *only* when no configured rule's scope is
    /// satisfied by the default attribute set — it is NOT guaranteed to. So a
    /// permissive rule could authorize an apply the real attributes denied.
    #[test]
    fn an_unconfinable_models_glob_refuses_rather_than_resolving_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        std::fs::create_dir_all(root.join("outside")).unwrap();
        let config_path = root.join("proj").join("rocky.toml");
        std::fs::create_dir_all(config_path.parent().unwrap()).unwrap();
        std::fs::write(
            &config_path,
            "[adapter]\ntype = \"duckdb\"\npath = \"wh.duckdb\"\n\n\
             [pipeline.silver]\ntype = \"transformation\"\nmodels = \"../outside/**\"\n\n\
             [pipeline.silver.target]\nadapter = \"default\"\n",
        )
        .unwrap();

        let cfg = rocky_core::config::load_rocky_config(&config_path).unwrap();
        let err = resolve_touched_apply_targets(&cfg, &config_path, ["wh.gold.x".to_string()])
            .expect_err("an escaping models glob must refuse, not resolve nothing");
        let msg = format!("{err:#}");
        assert!(
            msg.contains("refusing to gate this apply"),
            "the refusal must be explicit about why it is failing closed: {msg}"
        );
    }

    /// #1272 sentinel: a stored `--dag --shadow` plan must carry its shadow
    /// routing into execution.
    ///
    /// `execute_run_plan` reconstructs `shadow_config` from the plan's persisted
    /// `shadow` / `shadow_suffix` / `shadow_schema` / `branch` fields and passes
    /// it on the non-DAG path, but the DAG path passed a literal `None` — so
    /// `rocky plan --dag --shadow` followed by `rocky apply <id>` wrote
    /// production while reporting success. That the plan persists those fields
    /// at all is what refutes the "a stored plan carries no shadow routing"
    /// justification the dropped argument used to carry.
    ///
    /// Observed through the DAG's shadow refusal, which fires only when
    /// `run_with_dag` actually receives a shadow config: with the routing
    /// dropped, this project instead materializes `proj.seeds.countries` in
    /// production and returns `Ok`. Both halves are asserted, so restoring the
    /// `None` fails on the missing error AND on the production table appearing.
    #[tokio::test]
    async fn a_stored_dag_shadow_plan_carries_its_shadow_routing_into_execution() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        std::fs::create_dir_all(root.join("seeds")).unwrap();
        let db_path = root.join("proj.duckdb");
        let config_path = root.join("rocky.toml");
        std::fs::write(
            &config_path,
            format!(
                "[adapter.local]\n\
                 type = \"duckdb\"\n\
                 path = \"{}\"\n\n\
                 [pipeline.silver]\n\
                 type = \"transformation\"\n\
                 allow_empty_models = true\n\n\
                 [pipeline.silver.target]\n\
                 adapter = \"local\"\n\n\
                 [pipeline.silver.target.governance]\n\
                 auto_create_catalogs = true\n\
                 auto_create_schemas = true\n",
                db_path.display()
            ),
        )
        .unwrap();
        std::fs::write(
            root.join("seeds/countries.toml"),
            "name = \"countries\"\n\n\
             [target]\n\
             catalog = \"proj\"\n\
             schema = \"seeds\"\n\
             table = \"countries\"\n",
        )
        .unwrap();
        std::fs::write(
            root.join("seeds/countries.csv"),
            "code,name\nUS,United States\nGB,United Kingdom\n",
        )
        .unwrap();

        let loaded = std::sync::Arc::new(
            rocky_core::config::load_rocky_config_fingerprinted(&config_path).unwrap(),
        );
        let run_plan = RunPlan {
            dag: true,
            shadow: true,
            models: vec![],
            execution_layers: vec![],
            ..minimal_run_plan()
        };

        let err = execute_run_plan(
            &config_path,
            loaded,
            "plan-dag-shadow",
            run_plan,
            None,
            &root.join(".rocky-state.redb"),
            false,
            "apply-run-id",
            // A human apply: the governed `--dag` refusal above does not apply.
            None,
            &rocky_core::config::PrincipalRef::unnamed(),
            crate::commands::apply::ApplyTests::FromConfig,
        )
        .await
        .expect_err("a stored --dag --shadow plan must reach the shadow-aware DAG path");
        let msg = format!("{err:#}");
        assert!(
            msg.contains("--shadow / --branch is not supported by `rocky run --dag`"),
            "the shadow config reached run_with_dag, so its shadow refusal fired: {msg}"
        );

        // The sentinel: nothing was materialized. With the routing dropped, the
        // seed node runs and this table exists with two rows.
        let seeded = rocky_duckdb::adapter::DuckDbWarehouseAdapter::open(&db_path)
            .ok()
            .and_then(|adapter| {
                let conn = adapter.shared_connector();
                let guard = conn.lock().unwrap();
                guard
                    .execute_sql("SELECT COUNT(*) FROM proj.seeds.countries")
                    .ok()
            });
        assert!(
            seeded.is_none(),
            "the apply must not have materialized the production seed table"
        );
    }

    /// Apply never runs a source-sync phase (neither wait nor trigger): the
    /// reviewer of a plan did not see one. The config asks for both, and the
    /// source never finishes, so a phase would poll and request. `rocky run`
    /// on the same shape does (see `run_source_sync`), so the zeros below are
    /// not a source that never answers.
    ///
    /// Mutation check: dropping `skip_opts.no_source_sync` and the
    /// `run_id_override` term from the gate in `run_with_explicit_contracts`
    /// makes the apply poll the source, and the first assertion fails.
    #[tokio::test]
    async fn a_run_plan_apply_makes_no_source_sync_request() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let key = root.join("calls").display().to_string();
        let config_path = root.join("rocky.toml");
        std::fs::write(
            &config_path,
            format!(
                "[adapter.default]\ntype = \"recording\"\npath = \"{key}\"\n\n\
                 [adapter.src]\ntype = \"test-sync-source\"\npath = \"{key}\"\n\n\
                 [pipeline.ingest]\nstrategy = \"full_refresh\"\n\n\
                 [pipeline.ingest.source.discovery]\nadapter = \"src\"\n\n\
                 [pipeline.ingest.source.discovery.sync]\nwait = true\n\
                 trigger = true\nwait_timeout_secs = 1\npoll_interval_secs = 10\n\n\
                 [pipeline.ingest.source.schema_pattern]\nprefix = \"raw__\"\n\
                 separator = \"__\"\ncomponents = [\"source\"]\n\n\
                 [pipeline.ingest.target]\nadapter = \"default\"\n\
                 catalog_template = \"fixture\"\nschema_template = \"staging\"\n\n\
                 [pipeline.ingest.target.governance]\nauto_create_catalogs = true\n\
                 auto_create_schemas = true\n"
            ),
        )
        .unwrap();
        let source = crate::testing::sync_source(&key);
        // A sync that never ends: a wait would run to its timeout and fail.
        source.script(vec![vec![rocky_core::source_sync::SourceSyncState {
            id: "c1".into(),
            schema: "raw__acme".into(),
            source_type: "shopify".into(),
            syncing: true,
            paused: false,
            succeeded_at: None,
            failed_at: None,
            observed_at: None,
        }]]);
        let loaded = std::sync::Arc::new(
            rocky_core::config::load_rocky_config_fingerprinted(&config_path).unwrap(),
        );
        let run_plan = RunPlan {
            pipeline: Some("ingest".to_string()),
            models: vec![],
            execution_layers: vec![],
            ..minimal_run_plan()
        };
        let result = execute_run_plan(
            &config_path,
            loaded,
            "plan-sync",
            run_plan,
            None,
            &root.join("state.redb"),
            false,
            "apply-run-id",
            // A human apply: no governed context, so only the apply markers
            // (`for_apply`, the forced run id) can keep the phase off.
            None,
            &rocky_core::config::PrincipalRef::unnamed(),
            crate::commands::apply::ApplyTests::FromConfig,
        )
        .await;
        assert_eq!(
            source.polls(),
            0,
            "apply must not poll the source for sync state. result: {result:?}"
        );
        assert!(
            source.triggered().is_empty(),
            "apply must not start a sync. result: {result:?}"
        );
        assert!(
            !crate::testing::recorder(&key).statements().is_empty(),
            "the apply must have reached the warehouse, or the zero proves nothing. result: {result:?}"
        );
    }

    /// 🔴 #1283 regression, APPLY leg: a persisted `rocky plan --dag
    /// --partition <historical>` must rebuild *that* partition when applied,
    /// not the current one.
    ///
    /// The direct `rocky run --dag` leg is covered in `run_dag_exec`; this is
    /// the other half of #1283 and it is a genuinely different path — the
    /// selection is reconstructed by `execute_run_plan` from the plan's fields,
    /// which is where it used to be rebuilt and then thrown away at the
    /// `run_with_dag` call. (This test constructs the `RunPlan` in memory and so
    /// exercises the replay, NOT the plan-file JSON round-trip; persistence is
    /// covered by the `write_plan` / `read_plan` tests.)
    ///
    /// Non-vacuous by construction: the seeded row sits in `2020-01-01` and the
    /// plan asks for `2020-01-01`, while the pre-fix behavior — an empty
    /// selection, which the runner reads as `--latest` — targets the partition
    /// containing now(), which holds no rows. Dropping `&partition_opts` at the
    /// call below therefore materializes an empty table and fails the row
    /// assertion. It also proves the happy path is *reachable*: unlike the
    /// shadow test above, this one expects `Ok` and real rows, so an earlier
    /// gate turning it into an error would fail it too.
    #[tokio::test]
    async fn a_stored_dag_partition_plan_rebuilds_that_partition_not_the_latest() {
        use rocky_core::traits::WarehouseAdapter;

        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let models = root.join("models");
        std::fs::create_dir(&models).unwrap();
        let db_path = root.join("proj.duckdb");
        let config_path = root.join("rocky.toml");
        std::fs::write(
            &config_path,
            format!(
                "[adapter.local]\n\
                 type = \"duckdb\"\n\
                 path = \"{}\"\n\n\
                 [pipeline.silver]\n\
                 type = \"transformation\"\n\n\
                 [pipeline.silver.target]\n\
                 adapter = \"local\"\n\n\
                 [pipeline.silver.target.governance]\n\
                 auto_create_catalogs = true\n\
                 auto_create_schemas = true\n",
                db_path.display()
            ),
        )
        .unwrap();
        std::fs::write(
            models.join("daily_orders.sql"),
            "SELECT CAST(order_at AS DATE) AS order_date, COUNT(*) AS order_count \
             FROM raw__orders.orders \
             WHERE order_at >= @start_date AND order_at < @end_date \
             GROUP BY 1\n",
        )
        .unwrap();
        std::fs::write(
            models.join("daily_orders.toml"),
            "depends_on = []\n\n\
             [[sources]]\ncatalog = \"\"\nschema = \"raw__orders\"\ntable = \"orders\"\n\n\
             [strategy]\ntype = \"time_interval\"\ntime_column = \"order_date\"\n\
             granularity = \"day\"\nfirst_partition = \"2020-01-01\"\nlookback = 0\n\n\
             [target]\ncatalog = \"proj\"\nschema = \"marts\"\ntable = \"daily_orders\"\n",
        )
        .unwrap();

        {
            let seed = rocky_duckdb::adapter::DuckDbWarehouseAdapter::open(&db_path).unwrap();
            seed.execute_statement("CREATE SCHEMA raw__orders")
                .await
                .unwrap();
            seed.execute_statement(
                "CREATE TABLE raw__orders.orders AS \
                 SELECT TIMESTAMP '2020-01-01 12:00:00' AS order_at",
            )
            .await
            .unwrap();
        }

        let loaded = std::sync::Arc::new(
            rocky_core::config::load_rocky_config_fingerprinted(&config_path).unwrap(),
        );
        // Exactly what `rocky plan --dag --partition 2020-01-01` persists.
        let run_plan = RunPlan {
            dag: true,
            partition: Some("2020-01-01".to_string()),
            models: vec![],
            execution_layers: vec![],
            ..minimal_run_plan()
        };

        execute_run_plan(
            &config_path,
            loaded,
            "plan-dag-partition",
            run_plan,
            None,
            &root.join(".rocky-state.redb"),
            false,
            "apply-run-id",
            // A human apply: the governed `--dag` refusal does not apply.
            None,
            &rocky_core::config::PrincipalRef::unnamed(),
            crate::commands::apply::ApplyTests::FromConfig,
        )
        .await
        .expect("a stored --dag partition plan must apply cleanly");

        let adapter = rocky_duckdb::adapter::DuckDbWarehouseAdapter::open(&db_path).unwrap();
        let conn = adapter.shared_connector();
        let guard = conn.lock().unwrap();
        let rows = guard
            .execute_sql(
                "SELECT CAST(order_date AS VARCHAR), order_count \
                 FROM proj.marts.daily_orders",
            )
            .expect("the plan's partition materialized a table");
        assert_eq!(
            rows.rows.len(),
            1,
            "the plan's requested partition must be the one that was rebuilt"
        );
        assert_eq!(rows.rows[0][0].as_str(), Some("2020-01-01"));
    }

    /// #1289: a `--dag` apply executes the snapshot its GATE read, not a fresh
    /// `rocky.toml`.
    ///
    /// `execute_run_plan` documents on its own `loaded` parameter that it
    /// performs no config load of its own, but the `--dag` branch passed only
    /// `config_path` onward and `run_with_dag` then re-read the file — so this
    /// was the one apply path that reopened the gate→execution swap window
    /// #1120 closed everywhere else.
    ///
    /// The drill is the seed-leg drill from `run_dag_exec`, applied one level
    /// up: capture the snapshot (adapter → warehouse A), overwrite
    /// `rocky.toml` to point at warehouse B, then apply. Both DuckDB files
    /// share the STEM `proj`, so `catalog = "proj"` is valid under either
    /// config and only the physical path differs — the config swap is the sole
    /// variable.
    ///
    /// Non-vacuous by construction, in two directions: pre-fix the reload
    /// picks up config B, so the rows land in B (failing the row assertion)
    /// and opening B's adapter creates the file (failing the `!exists`
    /// assertion). Post-fix nothing re-reads `rocky.toml`, so B is never
    /// opened and its file is never created. It also expects `Ok`, so an
    /// earlier gate turning this into an error fails it too — unlike
    /// `a_stored_dag_shadow_plan_carries_its_shadow_routing_into_execution`,
    /// whose `Err` arm fires *after* the load and is therefore identical
    /// before and after this fix.
    #[tokio::test]
    async fn a_stored_dag_plan_executes_the_gates_snapshot_not_a_reload() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let models = root.join("models");
        std::fs::create_dir(&models).unwrap();
        std::fs::create_dir(root.join("a")).unwrap();
        std::fs::create_dir(root.join("b")).unwrap();

        let db_a = root.join("a/proj.duckdb");
        let db_b = root.join("b/proj.duckdb");
        let config_path = root.join("rocky.toml");
        let config_for = |db: &std::path::Path| {
            format!(
                "[adapter.local]\n\
                 type = \"duckdb\"\n\
                 path = \"{}\"\n\n\
                 [pipeline.silver]\n\
                 type = \"transformation\"\n\n\
                 [pipeline.silver.target]\n\
                 adapter = \"local\"\n\n\
                 [pipeline.silver.target.governance]\n\
                 auto_create_catalogs = true\n\
                 auto_create_schemas = true\n",
                db.display()
            )
        };

        std::fs::write(models.join("orders.sql"), "SELECT 1 AS v\n").unwrap();
        std::fs::write(
            models.join("orders.toml"),
            "depends_on = []\n\n\
             [strategy]\ntype = \"full_refresh\"\n\n\
             [target]\ncatalog = \"proj\"\nschema = \"marts\"\ntable = \"orders\"\n",
        )
        .unwrap();

        // The gate reads config A and fingerprints it.
        std::fs::write(&config_path, config_for(&db_a)).unwrap();
        let loaded = std::sync::Arc::new(
            rocky_core::config::load_rocky_config_fingerprinted(&config_path).unwrap(),
        );

        // The swap window: `rocky.toml` now routes to a different warehouse.
        std::fs::write(&config_path, config_for(&db_b)).unwrap();

        execute_run_plan(
            &config_path,
            loaded,
            "plan-dag-snapshot",
            RunPlan {
                dag: true,
                models: vec![],
                execution_layers: vec![],
                ..minimal_run_plan()
            },
            None,
            &root.join(".rocky-state.redb"),
            false,
            "apply-run-id",
            // A human apply: the governed `--dag` refusal does not apply.
            None,
            &rocky_core::config::PrincipalRef::unnamed(),
            crate::commands::apply::ApplyTests::FromConfig,
        )
        .await
        .expect("a stored --dag plan must apply cleanly");

        assert!(
            !db_b.exists(),
            "the swapped-in config must never be read: opening warehouse B would create its file"
        );

        let adapter = rocky_duckdb::adapter::DuckDbWarehouseAdapter::open(&db_a).unwrap();
        let conn = adapter.shared_connector();
        let guard = conn.lock().unwrap();
        let rows = guard
            .execute_sql("SELECT v FROM proj.marts.orders")
            .expect("the gate's snapshot routed the build into warehouse A");
        assert_eq!(rows.rows.len(), 1, "the model materialized in warehouse A");
    }

    #[test]
    fn dag_plan_refuses_scope_flags_the_runner_drops() {
        let mut plan = minimal_run_plan();
        plan.dag = true;
        plan.models = vec![];
        plan.execution_layers = vec![];

        plan.filter = Some("client=acme".to_string());
        let err = super::validate_run_plan_execution_shape("plan-1", &plan)
            .expect_err("dag+filter must be refused");
        assert!(
            err.to_string().contains("--filter"),
            "filter refusal should name the flag: {err}"
        );

        plan.filter = None;
        plan.pipeline = Some("alpha".to_string());
        let err = super::validate_run_plan_execution_shape("plan-1", &plan)
            .expect_err("dag+pipeline must be refused");
        // The fix that keeps the DAG comes first: re-planning without --dag
        // runs one pipeline, which changes what the plan does.
        assert!(
            err.to_string()
                .contains("To run the whole DAG, re-plan with --dag and without --pipeline."),
            "{err}"
        );

        plan.pipeline = None;
        plan.idempotency_key = Some("k1".to_string());
        let err = super::validate_run_plan_execution_shape("plan-1", &plan)
            .expect_err("dag+idempotency-key must be refused");
        assert!(err.to_string().contains("--idempotency-key"), "{err}");

        plan.idempotency_key = None;
        plan.governance_override = Some(rocky_core::config::GovernanceOverride {
            workspace_ids: None,
            allow_empty_workspace_ids: false,
            grants: vec![],
            schema_grants: vec![],
        });
        let err = super::validate_run_plan_execution_shape("plan-1", &plan)
            .expect_err("dag+governance-override must be refused");
        assert!(err.to_string().contains("--governance-override"), "{err}");

        plan.governance_override = None;
        plan.models_dir = Some("other_models".to_string());
        let err = super::validate_run_plan_execution_shape("plan-1", &plan)
            .expect_err("dag+models must be refused");
        assert!(err.to_string().contains("--models"), "{err}");

        plan.models_dir = None;
        plan.env = Some("prod".to_string());
        let err = super::validate_run_plan_execution_shape("plan-1", &plan)
            .expect_err("dag+env must be refused");
        assert!(err.to_string().contains("--env"), "{err}");

        // A plain `rocky plan --dag` plan still passes.
        plan.env = None;
        plan.run_all = true;
        let err = super::validate_run_plan_execution_shape("plan-1", &plan)
            .expect_err("dag+all must be refused");
        assert!(err.to_string().contains("--all"), "{err}");

        plan.run_all = false;
        super::validate_run_plan_execution_shape("plan-1", &plan)
            .expect("a plain --dag plan must pass the shape check");
    }

    fn minimal_run_plan() -> RunPlan {
        RunPlan {
            filter: None,
            pipeline: None,
            model: None,
            branch: None,
            partition: None,
            partition_from: None,
            partition_to: None,
            latest: false,
            missing: false,
            lookback: None,
            parallel: 1,
            run_all: false,
            env: None,
            models_dir: None,
            resume: None,
            resume_latest: false,
            shadow: false,
            shadow_suffix: None,
            shadow_schema: None,
            dag: false,
            idempotency_key: None,
            governance_override: None,
            models: vec!["schema.orders".to_string()],
            execution_layers: vec![vec!["schema.orders".to_string()]],
            product_id: None,
            spec_digest: None,
            intent: None,
        }
    }

    fn write_fingerprinted_ai_plan(root: &Path, plan: &RunPlan) -> anyhow::Result<String> {
        crate::plan_store::write_plan_governed(
            root,
            PlanKind::AiAuthored,
            plan,
            PolicyPrincipal::Agent,
            crate::plan_store::EmbeddedCapabilities {
                models_fingerprint: Some("reviewed-fingerprint".to_string()),
                models_only_fingerprint: None,
                config_identity: Some("reviewed-config".to_string()),
                fingerprint_version: crate::plan_store::CURRENT_FINGERPRINT_VERSION,
                reviewed_source_schemas: Some(BTreeMap::new()),
                ..Default::default()
            },
        )
    }

    #[tokio::test]
    async fn reviewed_legacy_agent_run_refuses_later_drop_permission() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let root = dir.path();
        let models = root.join("models");
        std::fs::create_dir(&models)?;
        std::fs::write(models.join("switch.sql"), "SELECT 1 AS id\n")?;
        let sidecar = models.join("switch.toml");
        std::fs::write(
            &sidecar,
            "name = \"switch\"\n[strategy]\ntype = \"full_refresh\"\n[target]\ncatalog = \"\"\nschema = \"main\"\n",
        )?;
        let config = write_config(root, "")?;
        let state = root.join("state.redb");
        let plan = RunPlan {
            pipeline: Some("p".to_string()),
            models_dir: Some("models".to_string()),
            models: vec!["switch".to_string()],
            ..minimal_run_plan()
        };
        let id = crate::plan_store::write_plan_governed(
            root,
            PlanKind::Run,
            &plan,
            PolicyPrincipal::Agent,
            crate::plan_store::EmbeddedCapabilities::default(),
        )?;
        crate::commands::review::write_test_review_marker(root, &id);

        std::fs::write(
            &sidecar,
            "name = \"switch\"\ndrop_existing_kind = \"view\"\n[strategy]\ntype = \"full_refresh\"\n[target]\ncatalog = \"\"\nschema = \"main\"\n",
        )?;
        let error = run_apply_in(
            root,
            &config,
            &id,
            &state,
            PolicyPrincipal::Agent,
            &rocky_core::config::PrincipalRef::unnamed(),
            None,
            false,
        )
        .await
        .expect_err("a reviewed fingerprintless run must refuse the new DROP");
        assert!(format!("{error:#}").contains("Re-run `rocky plan`"));
        Ok(())
    }

    #[tokio::test]
    async fn reviewed_fingerprintless_backfill_refuses_before_execution() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let root = dir.path();
        let id = write_plan(root, PlanKind::Backfill, &minimal_run_plan())?;
        let marker = super::review_marker_path(root, &id);
        std::fs::create_dir_all(marker.parent().expect("marker has parent"))?;
        std::fs::write(&marker, well_formed_marker_json(&id))?;
        let error = run_apply_in(
            root,
            &root.join("rocky.toml"),
            &id,
            &root.join("state.redb"),
            PolicyPrincipal::Human,
            &rocky_core::config::PrincipalRef::unnamed(),
            None,
            false,
        )
        .await
        .expect_err("a reviewed backfill without a fingerprint must refuse");
        assert!(format!("{error:#}").contains("Re-run `rocky plan`"));
        Ok(())
    }

    #[tokio::test]
    async fn transformation_shadow_and_branch_plans_pass_apply_preflight() -> anyhow::Result<()> {
        for branch in [None, Some("fix_price")] {
            let dir = tempfile::tempdir()?;
            let config_path = dir.path().join("rocky.toml");
            std::fs::write(
                &config_path,
                "[adapter]\ntype = \"duckdb\"\npath = \"fixture.duckdb\"\n\n\
                 [pipeline.marts]\ntype = \"transformation\"\nmodels = \"models\"\n\n\
                 [pipeline.marts.target.governance]\nauto_create_schemas = true\n",
            )?;
            let models = dir.path().join("models");
            std::fs::create_dir(&models)?;
            std::fs::write(models.join("summary.sql"), "SELECT 1 AS id\n")?;
            std::fs::write(
                models.join("summary.toml"),
                "[strategy]\ntype = \"full_refresh\"\n\n\
                 [target]\ncatalog = \"fixture\"\nschema = \"main\"\ntable = \"summary\"\n",
            )?;
            let state_path = dir.path().join("state.redb");
            if let Some(name) = branch {
                crate::commands::branch::run_branch_create(&state_path, name, None, false)?;
            }
            let mut plan = minimal_run_plan();
            plan.pipeline = Some("marts".to_string());
            plan.models_dir = Some(models.to_string_lossy().into_owned());
            plan.models = vec!["summary".to_string()];
            plan.execution_layers = vec![vec!["summary".to_string()]];
            plan.branch = branch.map(str::to_string);
            plan.shadow = branch.is_none();
            let plan_id = write_plan(dir.path(), PlanKind::Run, &plan)?;

            super::run_apply_core_in(
                dir.path(),
                &config_path,
                &plan_id,
                &state_path,
                PolicyPrincipal::Human,
                &rocky_core::config::PrincipalRef::unnamed(),
                None,
                true,
                crate::commands::apply::ApplyTests::FromConfig,
            )
            .await?;
        }
        Ok(())
    }

    #[tokio::test]
    async fn ai_authored_shadow_plan_checks_current_pipeline_before_review() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let config_path = dir.path().join("rocky.toml");
        std::fs::write(
            &config_path,
            "[adapter]\ntype = \"duckdb\"\npath = \"fixture.duckdb\"\n\n\
             [pipeline.dq]\ntype = \"quality\"\n\n\
             [pipeline.dq.target]\nadapter = \"default\"\n\n\
             [[pipeline.dq.tables]]\ncatalog = \"fixture\"\nschema = \"main\"\n\
             table = \"orders\"\n\n[pipeline.dq.checks]\nenabled = true\n\n\
             [policy]\nversion = 1\ndefault_agent_effect = \"deny\"\n",
        )?;
        let models_dir = dir.path().join("models");
        write_min_model(&models_dir, "orders");
        let mut plan = minimal_run_plan();
        plan.pipeline = Some("dq".to_string());
        plan.shadow = true;
        plan.models_dir = Some(models_dir.to_string_lossy().into_owned());
        let plan_id = write_fingerprinted_ai_plan(dir.path(), &plan)?;
        let state_path = dir.path().join("state.redb");

        let error = super::run_apply_core_in(
            dir.path(),
            &config_path,
            &plan_id,
            &state_path,
            PolicyPrincipal::Agent,
            &rocky_core::config::PrincipalRef::unnamed(),
            None,
            true,
            crate::commands::apply::ApplyTests::FromConfig,
        )
        .await
        .expect_err("current quality pipeline must refuse a stale shadow plan");
        assert!(
            error
                .to_string()
                .contains("--shadow is not supported for quality pipeline 'dq'"),
            "the shadow guard must precede review and policy: {error:#}"
        );
        assert!(!state_path.exists(), "no state store was opened");
        Ok(())
    }

    /// A job the HTTP API started (`ROCKY_SESSION_SOURCE=http_api`) never runs
    /// an archive plan: archive deletes rows and then vacuums with no retention
    /// window. The refusal comes before the config is read or any warehouse
    /// work, and it is the dispatcher's, so `rocky apply <archive-plan>` from a
    /// terminal is not affected.
    #[tokio::test]
    async fn archive_plan_is_refused_in_a_job_the_http_api_started() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let plan_id = write_plan(
            dir.path(),
            PlanKind::Archive,
            &serde_json::json!({ "tables": ["a.b.c"] }),
        )?;
        let config_path = dir.path().join("rocky.toml");
        let state_path = dir.path().join("state.redb");
        let actor = rocky_core::config::PrincipalRef::unnamed();
        let run = |principal| {
            super::run_apply_core_in(
                dir.path(),
                &config_path,
                &plan_id,
                &state_path,
                principal,
                &actor,
                None,
                true,
                crate::commands::apply::ApplyTests::FromConfig,
            )
        };

        let _env = crate::testing::lock_pipes_env();
        // SAFETY: serialized by the pipes-env lock, which every reader of
        // ROCKY_SESSION_SOURCE takes; restored below.
        let previous = std::env::var_os("ROCKY_SESSION_SOURCE");
        unsafe { std::env::set_var("ROCKY_SESSION_SOURCE", "http_api") };
        let refused = run(PolicyPrincipal::Human).await;
        unsafe { std::env::remove_var("ROCKY_SESSION_SOURCE") };
        let terminal = run(PolicyPrincipal::Human).await;
        unsafe {
            match previous {
                Some(v) => std::env::set_var("ROCKY_SESSION_SOURCE", v),
                None => std::env::remove_var("ROCKY_SESSION_SOURCE"),
            }
        }

        let error = refused.expect_err("an archive plan is refused under http_api");
        assert!(
            format!("{error:#}").contains("archive-apply-terminal-only"),
            "{error:#}"
        );
        // From a terminal the dispatcher goes on to the archive apply, which
        // fails here on the missing config, not on this refusal.
        let error = terminal.expect_err("the stub project has no config");
        assert!(
            !format!("{error:#}").contains("archive-apply-terminal-only"),
            "{error:#}"
        );
        Ok(())
    }

    #[test]
    fn model_only_gate_selection_honors_the_plans_models_override() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let configured = dir.path().join("configured");
        let override_dir = dir.path().join("override");
        std::fs::create_dir_all(&configured)?;
        std::fs::create_dir_all(&override_dir)?;
        let config_path = dir.path().join("rocky.toml");
        std::fs::write(
            &config_path,
            "[adapter]\ntype = \"duckdb\"\npath = \"warehouse.duckdb\"\n\n\
             [pipeline.silver]\ntype = \"transformation\"\nmodels = \"configured/ord*.sql\"\n\n\
             [pipeline.silver.target]\nadapter = \"default\"\n",
        )?;
        let config = rocky_core::config::load_rocky_config(&config_path)?;
        let mut plan = minimal_run_plan();
        plan.pipeline = Some("silver".to_string());
        plan.model = Some("orders".to_string());
        plan.models_dir = Some(override_dir.to_string_lossy().into_owned());

        let (selected_dir, selected_glob) = run_model_selection(&config, &config_path, &plan)?;
        assert_eq!(selected_dir, override_dir);
        assert_eq!(
            selected_glob, None,
            "an explicit models directory is not constrained by the pipeline glob"
        );
        Ok(())
    }

    /// `rocky apply <compact-plan-id>` with a run plan dispatches to run, not compact.
    /// We only check that the dispatch correctly identifies the kind — actual
    /// execution requires a warehouse adapter.
    #[test]
    fn wrong_kind_for_run_apply_returns_clear_error() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        // Write a compact plan (wrong kind for run-plan apply path).
        let plan_id = write_plan(
            dir.path(),
            crate::plan_store::PlanKind::Compact,
            &serde_json::json!({"dummy": true}),
        )?;

        // read_plan + kind check inside run_apply_run_plan
        let plan = read_plan(dir.path(), &plan_id)?;
        assert_eq!(plan.kind, crate::plan_store::PlanKind::Compact);

        // The actual error path requires an async runtime; verify the guard
        // logic via a sync assertion on the read plan.
        assert_ne!(
            plan.kind,
            PlanKind::Run,
            "compact plan kind must differ from Run"
        );
        Ok(())
    }

    /// `review_marker_path` resolves to
    /// `<root>/.rocky/plans/<plan_id>.reviewed.json`.
    #[test]
    fn review_marker_path_layout() {
        let root = std::path::Path::new("/tmp/proj");
        let plan_id = "abc123";
        let p = super::review_marker_path(root, plan_id);
        assert_eq!(
            p,
            std::path::Path::new("/tmp/proj/.rocky/plans/abc123.reviewed.json")
        );
    }

    /// An AI-authored plan with no review marker is reported as not reviewed,
    /// and the apply gate refuses it. Writing the marker flips the detection.
    /// (The full execution path needs a warehouse adapter; here we assert the
    /// guard helper, which is what `run_apply_ai_authored_plan` branches on.)
    #[test]
    fn ai_authored_plan_review_gate_detects_marker() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let rp = minimal_run_plan();
        let plan_id = write_plan(dir.path(), PlanKind::AiAuthored, &rp)?;

        // Sanity: the plan really is AiAuthored, so the dispatcher routes it
        // to the gated path rather than the bare run path.
        let plan = read_plan(dir.path(), &plan_id)?;
        assert_eq!(plan.kind, PlanKind::AiAuthored);

        // No marker yet → not reviewed → apply must refuse.
        assert!(
            !super::ai_plan_is_reviewed(dir.path(), &plan_id),
            "fresh AI-authored plan must not count as reviewed"
        );

        // FF-WP1 parse-and-match: an empty/truncated marker file no longer
        // counts as reviewed — existence alone stopped being an approval.
        let marker = super::review_marker_path(dir.path(), &plan_id);
        std::fs::create_dir_all(marker.parent().unwrap())?;
        std::fs::write(&marker, b"{}")?;
        assert!(
            !super::ai_plan_is_reviewed(dir.path(), &plan_id),
            "a marker that does not parse as a ReviewMarker must not approve"
        );

        // A well-formed marker naming THIS plan (what `rocky review --approve`
        // writes) → reviewed.
        std::fs::write(&marker, well_formed_marker_json(&plan_id))?;
        assert!(
            super::ai_plan_is_reviewed(dir.path(), &plan_id),
            "a well-formed matching marker must count as reviewed"
        );

        // The same well-formed marker naming a DIFFERENT plan → not reviewed.
        std::fs::write(&marker, well_formed_marker_json(&"9".repeat(64)))?;
        assert!(
            !super::ai_plan_is_reviewed(dir.path(), &plan_id),
            "a marker approving a different plan must not approve this one"
        );
        Ok(())
    }

    /// The exact byte shape `rocky review --approve` persists, for tests that
    /// need a valid marker naming `plan_id` (the `ReviewMarker` type itself is
    /// module-private to `review.rs` on purpose).
    fn well_formed_marker_json(plan_id: &str) -> String {
        format!(
            r#"{{
  "plan_id": "{plan_id}",
  "reviewed_at": "2026-08-18T00:00:00Z",
  "base_ref": "HEAD",
  "breaking_change_count": 0,
  "approver": {{ "email": "dev@example.com", "host": "localhost", "source": "local" }}
}}"#
        )
    }

    /// FF-WP1 ⟦RTL-6⟧: an INVALID marker (malformed or mismatched) refuses
    /// the apply with its own distinct error — not the "has not been
    /// reviewed" message — so a truncated or mispasted approval is surfaced
    /// as marker corruption rather than as a missing review.
    #[tokio::test]
    async fn ai_authored_apply_with_invalid_marker_is_refused_distinctly() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let rp = minimal_run_plan();
        let plan_id = write_fingerprinted_ai_plan(dir.path(), &rp)?;
        let config_path = dir.path().join("rocky.toml");
        std::fs::write(
            &config_path,
            "[adapter.db]\ntype = \"duckdb\"\npath = \"wh.duckdb\"\n",
        )?;
        let marker = super::review_marker_path(dir.path(), &plan_id);
        std::fs::create_dir_all(marker.parent().unwrap())?;
        std::fs::write(&marker, b"{\"plan_id\": tru")?;

        let err = super::run_apply_ai_authored_plan(
            dir.path(),
            &config_path,
            &plan_id,
            std::path::Path::new("models/.rocky-state.redb"),
            PolicyPrincipal::Human,
            &rocky_core::config::PrincipalRef::unnamed(),
            true,
            crate::commands::apply::ApplyTests::FromConfig,
        )
        .await
        .unwrap_err();
        let msg = err.to_string();
        assert!(
            msg.contains("INVALID"),
            "the refusal names the invalid marker: {msg}"
        );
        assert!(
            !msg.contains("has not been reviewed"),
            "an invalid marker is NOT reported as a missing review: {msg}"
        );

        // The mispaste variant: a well-formed marker for another plan.
        std::fs::write(&marker, well_formed_marker_json(&"9".repeat(64)))?;
        let err = super::run_apply_ai_authored_plan(
            dir.path(),
            &config_path,
            &plan_id,
            std::path::Path::new("models/.rocky-state.redb"),
            PolicyPrincipal::Human,
            &rocky_core::config::PrincipalRef::unnamed(),
            true,
            crate::commands::apply::ApplyTests::FromConfig,
        )
        .await
        .unwrap_err();
        let msg = err.to_string();
        assert!(
            msg.contains("INVALID") && msg.contains(&"9".repeat(64)),
            "the mismatch refusal names the plan the marker actually approves: {msg}"
        );
        Ok(())
    }

    /// The apply-time guard refuses to execute an AI-authored plan that has
    /// no review marker, with a message pointing at `rocky review`.
    #[tokio::test]
    async fn ai_authored_apply_without_marker_is_refused() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let rp = minimal_run_plan();
        let plan_id = write_fingerprinted_ai_plan(dir.path(), &rp)?;

        // A loadable (policy-free) config: since PR-B the gate HARD-loads the
        // single config snapshot up front (#1120 behavior delta), so the
        // fixture must carry one for the flow to reach the marker check.
        let config_path = dir.path().join("rocky.toml");
        std::fs::write(
            &config_path,
            "[adapter.db]\ntype = \"duckdb\"\npath = \"wh.duckdb\"\n",
        )?;

        // No marker → the gate bails before any warehouse work.
        let err = super::run_apply_ai_authored_plan(
            dir.path(),
            &config_path,
            &plan_id,
            std::path::Path::new("models/.rocky-state.redb"),
            PolicyPrincipal::Human,
            &rocky_core::config::PrincipalRef::unnamed(),
            true,
            crate::commands::apply::ApplyTests::FromConfig,
        )
        .await
        .unwrap_err();
        let msg = err.to_string();
        assert!(
            msg.contains("rocky review"),
            "refusal must point at `rocky review`, got: {msg}"
        );
        assert!(
            msg.contains("not been reviewed"),
            "refusal must explain the plan is unreviewed, got: {msg}"
        );
        Ok(())
    }

    // ---------------------------------------------------------------------
    // agent-policy enforcement (seams 2 & 3)
    // ---------------------------------------------------------------------

    /// Config with an adapter + pipeline and an EMPTY `[policy]` block (no
    /// rules, factory `default_agent_effect`).
    const EMPTY_POLICY_TOML: &str = r#"
[adapter]
type = "duckdb"
path = "x.duckdb"

[pipeline.p]
type = "transformation"
models = "models/**"

[pipeline.p.target.governance]
auto_create_schemas = true

[policy]
version = 1
"#;

    /// #1459: a configured `[policy]` that resolves to `allow` for the agent
    /// principal. This is the shape that used to waive human review entirely.
    const ALLOW_POLICY_TOML: &str = r#"
[adapter]
type = "duckdb"
path = "x.duckdb"

[pipeline.p]
type = "transformation"
models = "models/**"

[pipeline.p.target.governance]
auto_create_schemas = true

[policy]
version = 1
default_agent_effect = "allow"

[[policy.rules]]
principal = "agent"
capability = "apply"
scope = { any = true }
effect = "allow"
"#;

    /// Config with an adapter + pipeline and NO `[policy]` block.
    const NO_POLICY_TOML: &str = r#"
[adapter]
type = "duckdb"
path = "x.duckdb"

[pipeline.p]
type = "transformation"
models = "models/**"

[pipeline.p.target.governance]
auto_create_schemas = true
"#;

    /// Rewrite a just-written plan file to look like a *legacy* plan: strip the
    /// `principal` field (as if written before the policy plane). The `plan_id`
    /// is unchanged because `principal` rides outside the digest, so the
    /// integrity check still passes on read.
    fn strip_principal_from_plan(root: &Path, plan_id: &str) -> anyhow::Result<()> {
        let path = root
            .join(".rocky")
            .join("plans")
            .join(format!("{plan_id}.json"));
        let raw = std::fs::read_to_string(&path)?;
        let mut v: serde_json::Value = serde_json::from_str(&raw)?;
        v.as_object_mut().unwrap().remove("principal");
        std::fs::write(&path, serde_json::to_vec_pretty(&v)?)?;
        Ok(())
    }

    /// 🔴 THE load-bearing regression: a legacy `ai_authored` plan file with NO
    /// `principal` field, under an EMPTY `[policy]` block, must STILL require
    /// review — it must NOT apply unreviewed. This proves the kind-aware
    /// principal default (`ai_authored` ⟹ agent) is load-bearing: were it to
    /// resolve to `human`, the policy would `allow` and the plan would apply
    /// unreviewed.
    /// Write a minimal compilable transformation model under `models_dir` so
    /// the apply-time re-derivation of the executable set (a fresh compile)
    /// finds at least one model to gate.
    fn write_min_model(models_dir: &Path, name: &str) {
        std::fs::create_dir_all(models_dir).unwrap();
        std::fs::write(models_dir.join(format!("{name}.sql")), "SELECT 1 AS id").unwrap();
        std::fs::write(
            models_dir.join(format!("{name}.toml")),
            format!(
                "name = \"{name}\"\n\n[strategy]\ntype = \"full_refresh\"\n\n\
                 [target]\ncatalog = \"c\"\nschema = \"s\"\ntable = \"{name}\"\n"
            ),
        )
        .unwrap();
    }

    #[tokio::test]
    async fn legacy_ai_authored_with_empty_policy_still_requires_review() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        std::fs::write(dir.path().join("rocky.toml"), EMPTY_POLICY_TOML)?;
        // The gate re-derives the executable set from a real compile, so the
        // plan must point at a real models dir with a compilable model.
        let models_dir = dir.path().join("models");
        write_min_model(&models_dir, "orders");
        let mut rp = minimal_run_plan();
        rp.models_dir = Some(models_dir.to_string_lossy().into_owned());
        rp.models = vec!["orders".to_string()];
        let plan_id = write_fingerprinted_ai_plan(dir.path(), &rp)?;
        strip_principal_from_plan(dir.path(), &plan_id)?;

        let state = dir.path().join("state.redb");
        let err = super::run_apply_ai_authored_plan(
            dir.path(),
            &dir.path().join("rocky.toml"),
            &plan_id,
            &state,
            PolicyPrincipal::Human,
            &rocky_core::config::PrincipalRef::unnamed(),
            true,
            crate::commands::apply::ApplyTests::FromConfig,
        )
        .await
        .expect_err("a legacy ai_authored plan under an empty [policy] must NOT apply unreviewed");
        let msg = err.to_string();
        // Must be refused via the POLICY path (`require_review` from the empty
        // block's default_agent_effect), NOT merely the legacy marker path —
        // this is what proves the kind-aware `ai_authored ⟹ agent` default is
        // load-bearing (a `human` default would `allow` and apply unreviewed).
        assert!(
            msg.contains("policy requires human review"),
            "must be refused by the policy plane (not just the marker gate), got: {msg}"
        );
        Ok(())
    }

    /// #1459: a configured policy resolving to `allow` must NOT waive human
    /// review for a machine-authored plan.
    ///
    /// The marker check used to run only under `PolicyGate::NotConfigured`.
    /// Every other gate went to `apply_policy_gate`, which returns `Ok(())` for
    /// `Allow` without consulting the marker — so configuring a `[policy]` block
    /// switched the review gate OFF. The protection was strongest with
    /// governance absent, which is backwards.
    ///
    /// `Allow` answers "may this principal do this?". Review answers "did a
    /// human read this machine-written change?". Policy may tighten the gate
    /// (`Deny`, `RequireReview`) but never waive it.
    #[tokio::test]
    async fn configured_allow_policy_does_not_waive_ai_review() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        std::fs::write(dir.path().join("rocky.toml"), ALLOW_POLICY_TOML)?;
        let models_dir = dir.path().join("models");
        write_min_model(&models_dir, "orders");
        let mut rp = minimal_run_plan();
        rp.models_dir = Some(models_dir.to_string_lossy().into_owned());
        rp.models = vec!["orders".to_string()];
        let plan_id = write_fingerprinted_ai_plan(dir.path(), &rp)?;

        let state = dir.path().join("state.redb");
        let err = super::run_apply_ai_authored_plan(
            dir.path(),
            &dir.path().join("rocky.toml"),
            &plan_id,
            &state,
            PolicyPrincipal::Agent,
            &rocky_core::config::PrincipalRef::unnamed(),
            true,
            crate::commands::apply::ApplyTests::FromConfig,
        )
        .await
        .expect_err("an allow policy must not let an unreviewed AI plan apply");
        let msg = err.to_string();
        assert!(
            msg.contains("has not been reviewed and approved"),
            "must be refused by the review gate even though policy allowed it, got: {msg}"
        );
        Ok(())
    }

    /// Byte-identical fallback: with NO `[policy]` block, an AI-authored plan
    /// without a marker is refused with the pre-policy-plane message (the hardcoded gate
    /// remains the sole gate — the evaluator is never constructed).
    #[tokio::test]
    async fn no_policy_block_ai_authored_requires_marker() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        std::fs::write(dir.path().join("rocky.toml"), NO_POLICY_TOML)?;
        let plan_id = write_fingerprinted_ai_plan(dir.path(), &minimal_run_plan())?;

        let state = dir.path().join("state.redb");
        let err = super::run_apply_ai_authored_plan(
            dir.path(),
            &dir.path().join("rocky.toml"),
            &plan_id,
            &state,
            PolicyPrincipal::Human,
            &rocky_core::config::PrincipalRef::unnamed(),
            true,
            crate::commands::apply::ApplyTests::FromConfig,
        )
        .await
        .expect_err("no [policy] block still gates ai_authored on the marker");
        let msg = err.to_string();
        assert!(
            msg.contains("not been reviewed") && msg.contains("rocky review"),
            "must be the pre-policy-plane marker message, got: {msg}"
        );
        Ok(())
    }

    /// Record an active agent freeze on `scope` into the state store at
    /// `state_path`, exactly as `rocky policy freeze --principal agent` does.
    fn seed_agent_freeze(state_path: &Path, scope: &str) -> anyhow::Result<()> {
        let store = StateStore::open(state_path)?;
        let now = chrono::Utc::now();
        store.record_policy_decision(&PolicyDecisionRecord {
            approval: None,
            seq: 0,
            keys_recorded: false,
            fail_closed: false,
            models: Vec::new(),
            timestamp: now,
            plan_id: format!(
                "{}agent:{}",
                rocky_core::policy::FREEZE_PLAN_PREFIX,
                now.to_rfc3339()
            ),
            principal: PolicyPrincipal::Agent,
            capability: PolicyCapability::Apply,
            model: scope.to_string(),
            effect: PolicyEffect::Deny,
            rule_id: None,
            reason: "policy freeze: agent actions frozen to deny".to_string(),
            verify_after: Vec::new(),
            auto_apply: None,
            principal_ref: None,
        })?;
        Ok(())
    }

    fn write_config(dir: &Path, policy_rules: &str) -> anyhow::Result<std::path::PathBuf> {
        let toml = format!(
            r#"
[adapter]
type = "duckdb"
path = "x.duckdb"

[pipeline.p]
type = "transformation"
models = "models/**"

[pipeline.p.target.governance]
auto_create_schemas = true

[policy]
version = 1
default_agent_effect = "require_review"
{policy_rules}
"#
        );
        let path = dir.join("rocky.toml");
        std::fs::write(&path, toml)?;
        Ok(path)
    }

    /// Finding 8: the pre-gate remote sync must run ONLY when the gate will
    /// actually read the freeze/budget ledger — otherwise a backend blip would
    /// falsely abort a valid human Run/Promote plan. `remote_state_backend_for_gate`
    /// (now over a single loaded config snapshot — finding A) returns `Some`
    /// (sync warranted) only for {non-empty touched} ∧ {policy configured} ∧
    /// {remote backend}; `None` (skip the download) otherwise.
    #[test]
    fn remote_state_backend_for_gate_only_syncs_when_ledger_is_read() -> anyhow::Result<()> {
        use std::collections::BTreeMap;
        let dir = tempfile::tempdir()?;

        let mut touched = BTreeMap::new();
        touched.insert("orders".to_string(), PolicyCapability::Apply);
        let empty: BTreeMap<String, PolicyCapability> = BTreeMap::new();

        let state_s3 = "\n[state]\nbackend = \"s3\"\ns3_bucket = \"b\"\n";
        let load = |name: &str, body: String| -> anyhow::Result<rocky_core::config::RockyConfig> {
            let path = dir.path().join(name);
            std::fs::write(&path, body)?;
            Ok(rocky_core::config::load_rocky_config(&path)?)
        };

        // (1) policy + remote + non-empty touched ⇒ Some (sync warranted).
        let remote_policy = load(
            "remote_policy.toml",
            format!("{EMPTY_POLICY_TOML}{state_s3}"),
        )?;
        assert!(
            super::remote_state_backend_for_gate(&remote_policy, &touched).is_some(),
            "policy + remote backend + non-empty touched ⇒ pre-gate sync warranted"
        );

        // (1b) same config, EMPTY touched ⇒ None (gate short-circuits to Allow).
        assert!(
            super::remote_state_backend_for_gate(&remote_policy, &empty).is_none(),
            "empty touched ⇒ the gate reads no ledger ⇒ no pre-gate sync (finding 8)"
        );

        // (2) remote backend but NO [policy] ⇒ None (gate returns NotConfigured).
        let remote_nopolicy = load(
            "remote_nopolicy.toml",
            format!("{NO_POLICY_TOML}{state_s3}"),
        )?;
        assert!(
            super::remote_state_backend_for_gate(&remote_nopolicy, &touched).is_none(),
            "no [policy] block ⇒ gate returns NotConfigured, reads no ledger ⇒ no sync (finding 8)"
        );

        // (3) policy but LOCAL backend (no [state]) ⇒ None (nothing to pull).
        let local_policy = load("local_policy.toml", EMPTY_POLICY_TOML.to_string())?;
        assert!(
            super::remote_state_backend_for_gate(&local_policy, &touched).is_none(),
            "local backend ⇒ nothing to download"
        );

        // (An unloadable config never reaches the guard: the governed paths load
        // the snapshot with `.ok()` and skip the guard when it is `None`.)
        Ok(())
    }

    /// Findings 2 & 3: the ledger-seam helpers used by restore/backfill
    /// (upload-after / unconditional download) and the verify-after budget-pair
    /// uploads are REMOTE-ONLY (a Local backend / absent config is a no-op) and
    /// FAIL-CLOSED (a remote transfer failure propagates as `Err`).
    #[tokio::test]
    async fn ledger_seam_helpers_are_remote_only_and_fail_closed() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let state = dir.path().join("state.redb");
        let load = |name: &str, body: String| -> anyhow::Result<rocky_core::config::RockyConfig> {
            let path = dir.path().join(name);
            std::fs::write(&path, body)?;
            Ok(rocky_core::config::load_rocky_config(&path)?)
        };

        // Local backend (no [state]) + absent config ⇒ the download is a no-op
        // and no seam publishes (the on-disk file IS the state).
        let local_cfg = load("local.toml", NO_POLICY_TOML.to_string())?;
        assert!(matches!(local_cfg.state.backend, StateBackend::Local));
        for cfg in [Some(&local_cfg), None] {
            super::download_remote_ledger_unconditional(cfg, &state, "test")
                .await
                .expect("Local/absent ⇒ download is a no-op");
            assert!(
                super::remote_ledger_config(cfg).is_none(),
                "Local/absent ⇒ no remote ledger seam"
            );
        }

        // Remote backend (S3, no bucket) ⇒ both helpers ATTEMPT the transfer
        // unconditionally and FAIL CLOSED (the misconfigured S3 dispatch errors).
        let remote_cfg = load(
            "remote.toml",
            format!("{NO_POLICY_TOML}\n[state]\nbackend = \"s3\"\n"),
        )?;
        assert!(matches!(remote_cfg.state.backend, StateBackend::S3));
        assert!(
            super::download_remote_ledger_unconditional(Some(&remote_cfg), &state, "test")
                .await
                .is_err(),
            "the unconditional download must attempt (and fail closed) on a remote backend"
        );
        {
            let s = StateStore::open(&state)?;
            drop(s);
        }
        // The custody seam downloads first and fails closed on the remote error.
        let record = PolicyDecisionRecord {
            approval: None,
            seq: 0,
            keys_recorded: false,
            fail_closed: false,
            models: Vec::new(),
            timestamp: chrono::Utc::now(),
            plan_id: "plan-x".to_string(),
            principal: PolicyPrincipal::Agent,
            capability: PolicyCapability::Apply,
            model: "*".to_string(),
            effect: PolicyEffect::Allow,
            rule_id: None,
            reason: "verify_after passed: [row_count]".to_string(),
            verify_after: vec!["row_count".to_string()],
            auto_apply: None,
            principal_ref: None,
        };
        assert!(
            super::commit_verify_after_custody(Some(&remote_cfg), &state, &record)
                .await
                .is_err(),
            "the fail-closed custody seam must propagate a remote failure"
        );
        Ok(())
    }

    /// Finding A: `evaluate_apply_policy_with_policy` evaluates the PASSED policy
    /// snapshot and never reloads the config from disk — so a governed path can
    /// use the SAME snapshot for the pre-gate sync decision and the gate, closing
    /// the config-snapshot TOCTOU. Proven by evaluating with a policy that has a
    /// deny rule (⇒ Deny) vs `None` (⇒ NotConfigured), with no config file at the
    /// gate's reach.
    #[test]
    fn evaluate_apply_policy_with_policy_uses_passed_snapshot_not_reload() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let config = write_config(
            dir.path(),
            r#"
[[policy.rules]]
principal = "agent"
capability = "apply"
scope = { any = true }
effect = "deny"
"#,
        )?;
        let policy = rocky_core::config::load_rocky_config(&config)?.policy;
        assert!(
            policy.is_some(),
            "the fixture config must carry a [policy] block"
        );

        let mut touched = BTreeMap::new();
        touched.insert("m".to_string(), PolicyCapability::Apply);
        // Point the gate at a DIFFERENT directory that has no config file, so a
        // reload would find nothing — only the passed policy can produce a Deny.
        let elsewhere = tempfile::tempdir()?;
        let models_dir = elsewhere.path().join("models");
        let state = elsewhere.path().join("state.redb");

        let gate = super::evaluate_apply_policy_with_policy(
            policy.as_ref(),
            "plan_a",
            PolicyPrincipal::Agent,
            &rocky_core::config::PrincipalRef::unnamed(),
            &touched,
            crate::commands::apply::EmptyTouched::NoOp,
            &models_dir,
            &Default::default(),
            &state,
            &[],
        );
        assert!(
            matches!(gate, PolicyGate::Deny { .. }),
            "the PASSED policy (deny rule) must produce Deny even with no config file at the \
             gate's location; got {gate:?}"
        );

        let gate_none = super::evaluate_apply_policy_with_policy(
            None,
            "plan_a",
            PolicyPrincipal::Agent,
            &rocky_core::config::PrincipalRef::unnamed(),
            &touched,
            crate::commands::apply::EmptyTouched::NoOp,
            &models_dir,
            &Default::default(),
            &state,
            &[],
        );
        assert!(
            matches!(gate_none, PolicyGate::NotConfigured),
            "no policy passed ⇒ NotConfigured (no disk reload); got {gate_none:?}"
        );
        Ok(())
    }

    /// FF-WP1 fix round (finding 2) — the prior-classifications threading:
    /// `evaluate_apply_policy_with_extra_classifications` matches a
    /// `classifications = ["pii"]` deny even when the ON-DISK model carries no
    /// `pii` classification, because the caller-supplied prior set drives a
    /// pre-image evaluation whose verdict wins when more restrictive. This is
    /// the seam `draft_model` uses — the control half proves the SAME call
    /// WITHOUT the prior set resolves to the default posture, so the deny
    /// provably came from the pre-image evaluation.
    #[test]
    fn extra_classifications_pre_image_widens_rule_matching() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let config = write_config(
            dir.path(),
            r#"
[[policy.rules]]
principal = "agent"
capability = "propose"
scope = { classifications = ["pii"] }
effect = "deny"
"#,
        )?;
        // The on-disk model carries NO pii classification.
        let models = dir.path().join("models");
        std::fs::create_dir_all(&models)?;
        std::fs::write(models.join("m.sql"), "SELECT 1 AS id\n")?;
        std::fs::write(
            models.join("m.toml"),
            "name = \"m\"\n\n[strategy]\ntype = \"full_refresh\"\n\n\
             [target]\ncatalog = \"warehouse\"\nschema = \"out\"\n",
        )?;
        let state = dir.path().join("state.redb");

        let mut touched = BTreeMap::new();
        touched.insert("m".to_string(), PolicyCapability::Propose);

        // Control: without the extra set, the pii deny does not match — the
        // default posture (require_review) decides.
        let plain = super::evaluate_apply_policy(
            &config,
            "draft:m",
            PolicyPrincipal::Agent,
            &rocky_core::config::PrincipalRef::unnamed(),
            &touched,
            crate::commands::apply::EmptyTouched::NoOp,
            &models,
            &state,
            &[],
        );
        assert!(
            matches!(plain, PolicyGate::RequireReview { .. }),
            "without the prior set the deny must NOT match (default posture decides); got {plain:?}"
        );

        // With the prior set (the pre-image classifications), the deny matches.
        let prior: BTreeMap<String, Vec<String>> =
            std::iter::once(("m".to_string(), vec!["pii".to_string()])).collect();
        let gate = super::evaluate_apply_policy_with_extra_classifications(
            &config,
            "draft:m",
            PolicyPrincipal::Agent,
            &rocky_core::config::PrincipalRef::unnamed(),
            &touched,
            crate::commands::apply::EmptyTouched::NoOp,
            &models,
            &state,
            &[],
            &prior,
        );
        assert!(
            matches!(gate, PolicyGate::Deny { .. }),
            "the prior classification must match the pii-scoped deny via the pre-image \
             evaluation; got {gate:?}"
        );
        Ok(())
    }

    /// FF-WP1 fix round 2 (item 1a) — the erase direction, stated as the
    /// redraft scenario: a `classifications = ["pii"]` deny, an on-disk model
    /// whose redraft REMOVED the pii classification (the sidecar carries
    /// none), and a prior set that still carries it. The pre-image evaluation
    /// matches the deny, and the most restrictive verdict governs: still
    /// Deny. (The union got this direction right too; the sibling exclusion
    /// test is the one the union failed.)
    #[test]
    fn redraft_removing_a_classification_still_matches_the_deny() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let config = write_config(
            dir.path(),
            r#"
[[policy.rules]]
principal = "agent"
capability = "propose"
scope = { classifications = ["pii"] }
effect = "deny"
"#,
        )?;
        // Post-image: the redrafted sidecar carries NO classification.
        let models = dir.path().join("models");
        std::fs::create_dir_all(&models)?;
        std::fs::write(models.join("m.sql"), "SELECT 1 AS id\n")?;
        std::fs::write(
            models.join("m.toml"),
            "name = \"m\"\n\n[strategy]\ntype = \"full_refresh\"\n\n\
             [target]\ncatalog = \"warehouse\"\nschema = \"out\"\n",
        )?;
        let state = dir.path().join("state.redb");

        let mut touched = BTreeMap::new();
        touched.insert("m".to_string(), PolicyCapability::Propose);

        // Pre-image: the prior sidecar carried pii.
        let prior: BTreeMap<String, Vec<String>> =
            std::iter::once(("m".to_string(), vec!["pii".to_string()])).collect();
        let gate = super::evaluate_apply_policy_with_extra_classifications(
            &config,
            "draft:m",
            PolicyPrincipal::Agent,
            &rocky_core::config::PrincipalRef::unnamed(),
            &touched,
            crate::commands::apply::EmptyTouched::NoOp,
            &models,
            &state,
            &[],
            &prior,
        );
        let PolicyGate::Deny { reason, .. } = gate else {
            panic!("removing pii in the redraft must not de-scope the deny; got {gate:?}");
        };
        assert!(
            reason.contains("pre-image evaluation"),
            "the surfaced reason must say the pre-image evaluation decided it: {reason}"
        );
        Ok(())
    }

    /// FF-WP1 fix round 2 (item 1b) — the exclusion direction the UNION
    /// failed: a deny scoped `exclude_classifications = ["pii"]` (deny when
    /// the model carries NO pii), an on-disk model whose redraft ADDED a pii
    /// classification, and an empty prior set (the model carried none). The
    /// union {pii} stopped the exclude rule from matching — fail-open. Dual
    /// evaluation still matches it on the pre-image, and the most restrictive
    /// verdict governs: Deny. The control half proves the post-image alone
    /// resolves to the default posture.
    #[test]
    fn redraft_adding_a_classification_cannot_escape_an_exclusion_deny() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let config = write_config(
            dir.path(),
            r#"
[[policy.rules]]
principal = "agent"
capability = "propose"
scope = { exclude_classifications = ["pii"] }
effect = "deny"
"#,
        )?;
        // Post-image: the redrafted sidecar ADDS a pii classification.
        let models = dir.path().join("models");
        std::fs::create_dir_all(&models)?;
        std::fs::write(models.join("m.sql"), "SELECT 1 AS id, 2 AS email\n")?;
        std::fs::write(
            models.join("m.toml"),
            "name = \"m\"\n\n[classification]\nemail = \"pii\"\n\n\
             [strategy]\ntype = \"full_refresh\"\n\n\
             [target]\ncatalog = \"warehouse\"\nschema = \"out\"\n",
        )?;
        let state = dir.path().join("state.redb");

        let mut touched = BTreeMap::new();
        touched.insert("m".to_string(), PolicyCapability::Propose);

        // Control: the post-image alone does NOT match the exclusion deny
        // (pii present), so the default posture decides.
        let plain = super::evaluate_apply_policy(
            &config,
            "draft:m",
            PolicyPrincipal::Agent,
            &rocky_core::config::PrincipalRef::unnamed(),
            &touched,
            crate::commands::apply::EmptyTouched::NoOp,
            &models,
            &state,
            &[],
        );
        assert!(
            matches!(plain, PolicyGate::RequireReview { .. }),
            "post-image alone must resolve to the default posture; got {plain:?}"
        );

        // Pre-image: the prior sidecar carried NO classifications — an empty
        // prior list is a real pre-image, not a no-op.
        let prior: BTreeMap<String, Vec<String>> =
            std::iter::once(("m".to_string(), Vec::new())).collect();
        let gate = super::evaluate_apply_policy_with_extra_classifications(
            &config,
            "draft:m",
            PolicyPrincipal::Agent,
            &rocky_core::config::PrincipalRef::unnamed(),
            &touched,
            crate::commands::apply::EmptyTouched::NoOp,
            &models,
            &state,
            &[],
            &prior,
        );
        let PolicyGate::Deny { reason, .. } = gate else {
            panic!("adding pii in the redraft must not escape the exclusion deny; got {gate:?}");
        };
        assert!(
            reason.contains("pre-image evaluation"),
            "the surfaced reason must say the pre-image evaluation decided it: {reason}"
        );
        Ok(())
    }

    /// The #1328 review's F2 (CONFIRMED): a models dir whose compile FAILS —
    /// here a malformed sidecar, in the review's scenario the walk's new
    /// depth-ceiling error from an irrelevant deep subtree — used to degrade
    /// `model_attributes` to an EMPTY map, so an attribute-scoped deny
    /// (`layer = "gold"`) stopped matching and `default_agent_effect` decided
    /// a destructive apply. The gate must REFUSE when it cannot establish
    /// what it is gating. (A truly model-less project stays a true empty —
    /// pinned separately by the replication-estate tests above.)
    #[test]
    fn evaluate_apply_policy_refuses_when_attributes_cannot_be_established() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let config = write_config(
            dir.path(),
            r#"
[[policy.rules]]
principal = "agent"
capability = "apply"
scope = { layer = "gold" }
effect = "deny"
"#,
        )?;
        // Models EXIST but the compile fails: a malformed sidecar.
        let models = dir.path().join("models");
        std::fs::create_dir_all(&models)?;
        std::fs::write(
            models.join("m.sql"),
            "SELECT 1 AS id
",
        )?;
        std::fs::write(
            models.join("m.toml"),
            "name = [
",
        )?;

        let mut touched = BTreeMap::new();
        touched.insert("m".to_string(), PolicyCapability::Apply);
        let gate = super::evaluate_apply_policy(
            &config,
            "plan_x",
            PolicyPrincipal::Agent,
            &rocky_core::config::PrincipalRef::unnamed(),
            &touched,
            crate::commands::apply::EmptyTouched::NoOp,
            &models,
            &dir.path().join("state.redb"),
            &[],
        );
        assert!(
            matches!(gate, PolicyGate::Deny { .. }),
            "a gate that cannot establish attributes must refuse, got {gate:?}"
        );
        Ok(())
    }

    #[test]
    fn evaluate_apply_policy_denies_agent_on_any_deny_rule() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let config = write_config(
            dir.path(),
            r#"
[[policy.rules]]
principal = "agent"
capability = "apply"
scope = { any = true }
effect = "deny"
"#,
        )?;
        let mut touched = BTreeMap::new();
        touched.insert("m".to_string(), PolicyCapability::SchemaChangeBreaking);
        let gate = super::evaluate_apply_policy(
            &config,
            "plan_x",
            PolicyPrincipal::Agent,
            &rocky_core::config::PrincipalRef::unnamed(),
            &touched,
            crate::commands::apply::EmptyTouched::NoOp,
            &dir.path().join("models"),
            &dir.path().join("state.redb"),
            &[],
        );
        assert!(matches!(gate, PolicyGate::Deny { .. }), "got {gate:?}");
        Ok(())
    }

    #[test]
    fn evaluate_apply_policy_allows_human_even_with_deny_rule() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let config = write_config(
            dir.path(),
            r#"
[[policy.rules]]
principal = "agent"
capability = "apply"
scope = { any = true }
effect = "deny"
"#,
        )?;
        let mut touched = BTreeMap::new();
        touched.insert("m".to_string(), PolicyCapability::SchemaChangeBreaking);
        // A human principal is never gated in v0 — the agent deny does not apply.
        let gate = super::evaluate_apply_policy(
            &config,
            "plan_x",
            PolicyPrincipal::Human,
            &rocky_core::config::PrincipalRef::unnamed(),
            &touched,
            crate::commands::apply::EmptyTouched::NoOp,
            &dir.path().join("models"),
            &dir.path().join("state.redb"),
            &[],
        );
        assert_eq!(gate, PolicyGate::Allow);
        Ok(())
    }

    /// The apply-side promote entrypoints — `rocky apply <promote-plan>`
    /// (`run_apply_promote_plan`) and `rocky branch promote --plan`
    /// (`run_branch_promote_from_plan`) — enforce on the RUNTIME principal
    /// combined with the plan kind, NEVER the plan's stored `principal` stamp
    /// (which is not integrity-protected). This test pins both directions of
    /// "the stamp decides nothing," driving the REAL gate (`gate_promote_plan`
    /// → `evaluate_apply_policy_with_policy`) via both entrypoints:
    ///
    /// - Plan A is stamped `agent`, yet a HUMAN runtime is ALLOWED on both
    ///   routes (the stamp does not force a deny).
    /// - Plan B is stamped `human` — a DOWNGRADED stamp — yet an AGENT runtime
    ///   is still DENIED on both routes (the stamp does not buy an escape).
    ///
    /// The agent runtime is also denied on Plan A; the assertions are
    /// non-vacuous because each plan's `resolved_principal()` is checked first.
    #[tokio::test]
    async fn promote_gate_enforces_runtime_principal_not_stored_stamp() -> anyhow::Result<()> {
        use rocky_core::traits::WarehouseAdapter;
        let dir = tempfile::tempdir()?;
        let root = dir.path();
        let warehouse = root.join("warehouse.duckdb");
        let config = root.join("rocky.toml");
        let state = root.join("state.redb");

        std::fs::write(
            &config,
            format!(
                r#"[adapter]
type = "duckdb"
path = "{}"

[pipeline.p]
type = "transformation"
models = "models/**"

[pipeline.p.target]
adapter = "default"

[policy]
version = 1
default_agent_effect = "require_review"

[[policy.rules]]
principal = "agent"
capability = "promote"
scope = {{ any = true }}
effect = "deny"
"#,
                warehouse.display()
            ),
        )?;

        let source_adapter = rocky_duckdb::adapter::DuckDbWarehouseAdapter::open(&warehouse)?;
        source_adapter
            .execute_statement("CREATE SCHEMA branch_src")
            .await?;
        source_adapter
            .execute_statement("CREATE TABLE branch_src.source AS SELECT 42 AS answer")
            .await?;
        drop(source_adapter);

        // The human-runtime ALLOW path copies a real branch source and can be
        // run once per entrypoint.
        let make_plan = |table: &str| crate::output::PromotePlan {
            branch_name: "fix".to_string(),
            pipeline: None,
            base_ref: "main".to_string(),
            head_ref: "deadbeef".to_string(),
            branch_state_hash: "hash".to_string(),
            approvals_used: Vec::new(),
            approvals_rejected: Vec::new(),
            breaking_changes: None,
            allow_breaking: false,
            allow_failing_tests: false,
            targets: vec![crate::output::PromoteTargetPlan {
                target: format!("warehouse.main.{table}"),
                source: "warehouse.branch_src.source".to_string(),
                target_catalog: "warehouse".to_string(),
                target_schema: "main".to_string(),
                target_table: table.to_string(),
                source_catalog: "warehouse".to_string(),
                source_schema: "branch_src".to_string(),
                source_table: "source".to_string(),
                strategy: "full_refresh".to_string(),
                statement: format!(
                    "CREATE OR REPLACE TABLE \"warehouse\".\"main\".\"{table}\" AS SELECT * FROM \"warehouse\".\"branch_src\".\"source\""
                ),
                pre_drop_statement: None,
                production_upstreams: Vec::new(),
            }],
            plan_audit: Vec::new(),
            created_at: chrono::Utc::now(),
        };

        // Plan A: stamped `agent`.
        let plan_a = crate::plan_store::write_plan_with_principal(
            root,
            PlanKind::Promote,
            &make_plan("promoted_a"),
            PolicyPrincipal::Agent,
        )?;
        assert_eq!(
            read_plan(root, &plan_a)?.resolved_principal(),
            PolicyPrincipal::Agent,
            "plan A's stored stamp must be agent for the human-ALLOW to be meaningful"
        );

        // Plan B: stamped `human` — a DOWNGRADED stamp.
        let promote_b = make_plan("promoted_b");
        let plan_b = crate::plan_store::write_plan_with_principal(
            root,
            PlanKind::Promote,
            &promote_b,
            PolicyPrincipal::Human,
        )?;
        assert_eq!(
            read_plan(root, &plan_b)?.resolved_principal(),
            PolicyPrincipal::Human,
            "plan B's stored stamp must be human (downgraded) for the agent-DENY to be meaningful"
        );

        // AGENT runtime on the agent-stamped plan A: both routes deny.
        for (route, res) in [
            (
                "apply",
                run_apply_promote_plan(
                    root,
                    &config,
                    &plan_a,
                    &state,
                    PolicyPrincipal::Agent,
                    &rocky_core::config::PrincipalRef::unnamed(),
                    false,
                )
                .await,
            ),
            (
                "from_plan",
                crate::commands::branch::run_branch_promote_from_plan(
                    root,
                    &config,
                    &plan_a,
                    None,
                    None, // pipeline
                    &state,
                    PolicyPrincipal::Agent,
                    &rocky_core::config::PrincipalRef::unnamed(),
                    false,
                )
                .await,
            ),
        ] {
            let err = res.expect_err(&format!("{route}: agent runtime must be denied"));
            assert!(
                err.to_string().contains("DENIES"),
                "{route}: agent runtime deny expected, got: {err}"
            );
        }

        // DOWNGRADED stamp (human) under an AGENT runtime on plan B: still denied
        // on both routes — enforcement uses runtime + kind, not the stamp.
        for (route, res) in [
            (
                "apply",
                run_apply_promote_plan(
                    root,
                    &config,
                    &plan_b,
                    &state,
                    PolicyPrincipal::Agent,
                    &rocky_core::config::PrincipalRef::unnamed(),
                    false,
                )
                .await,
            ),
            (
                "from_plan",
                crate::commands::branch::run_branch_promote_from_plan(
                    root,
                    &config,
                    &plan_b,
                    None,
                    None, // pipeline
                    &state,
                    PolicyPrincipal::Agent,
                    &rocky_core::config::PrincipalRef::unnamed(),
                    false,
                )
                .await,
            ),
        ] {
            let err = res.expect_err(&format!(
                "{route}: a human-stamped plan under an agent runtime must STILL be denied"
            ));
            assert!(
                err.to_string().contains("DENIES"),
                "{route}: the downgraded stamp must not buy an escape, got: {err}"
            );
        }

        // HUMAN runtime on the agent-stamped plan A: both routes pass the gate
        // (the stamp does not force a deny) and execute to success.
        run_apply_promote_plan(
            root,
            &config,
            &plan_a,
            &state,
            PolicyPrincipal::Human,
            &rocky_core::config::PrincipalRef::unnamed(),
            false,
        )
        .await
        .expect("apply: human runtime passes the gate despite the agent stamp");
        crate::commands::branch::run_branch_promote_from_plan(
            root,
            &config,
            &plan_a,
            None,
            None, // pipeline
            &state,
            PolicyPrincipal::Human,
            &rocky_core::config::PrincipalRef::unnamed(),
            false,
        )
        .await
        .expect("from_plan: human runtime passes the IDENTICAL gate despite the agent stamp");

        Ok(())
    }

    #[test]
    fn evaluate_apply_policy_not_configured_without_block() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        std::fs::write(dir.path().join("rocky.toml"), NO_POLICY_TOML)?;
        let mut touched = BTreeMap::new();
        touched.insert("m".to_string(), PolicyCapability::SchemaChangeBreaking);
        let gate = super::evaluate_apply_policy(
            &dir.path().join("rocky.toml"),
            "plan_x",
            PolicyPrincipal::Agent,
            &rocky_core::config::PrincipalRef::unnamed(),
            &touched,
            crate::commands::apply::EmptyTouched::NoOp,
            &dir.path().join("models"),
            &dir.path().join("state.redb"),
            &[],
        );
        assert_eq!(gate, PolicyGate::NotConfigured);
        Ok(())
    }

    /// An empty `touched` map means the plan executes NO models — a genuine
    /// no-op — so it allows. (Under FIX 3, a no-change plan that still executes
    /// models no longer produces an empty `touched`: `EmbeddedCapabilities::
    /// touched` synthesizes an `apply`-capability entry per planned model. So
    /// reaching `evaluate_apply_policy` with an empty map now specifically
    /// means "nothing to execute", which is the only remaining Allow case.)
    #[test]
    fn evaluate_apply_policy_empty_touched_is_a_noop_allow() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        // A deny-all agent rule is present; an EMPTY touched set must still
        // allow because there is nothing to execute.
        let config = write_config(
            dir.path(),
            r#"
[[policy.rules]]
principal = "agent"
capability = "apply"
scope = { any = true }
effect = "deny"
"#,
        )?;
        let gate = super::evaluate_apply_policy(
            &config,
            "plan_x",
            PolicyPrincipal::Agent,
            &rocky_core::config::PrincipalRef::unnamed(),
            &BTreeMap::new(),
            crate::commands::apply::EmptyTouched::NoOp,
            &dir.path().join("models"),
            &dir.path().join("state.redb"),
            &[],
        );
        assert_eq!(
            gate,
            PolicyGate::Allow,
            "an empty touched set executes nothing ⇒ nothing to gate"
        );
        Ok(())
    }

    /// R12: only a caller that vouches its empty set is a no-op reaches the
    /// empty-set `Allow`. A caller that passes `Refuse` is denied, even under
    /// a policy that allows every agent apply — an empty map must not skip
    /// every rule by accident.
    #[test]
    fn evaluate_apply_policy_empty_touched_refuse_denies_under_allow_all() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let config = write_config(
            dir.path(),
            r#"
[[policy.rules]]
principal = "agent"
capability = "apply"
scope = { any = true }
effect = "allow"
"#,
        )?;
        let gate = super::evaluate_apply_policy(
            &config,
            "plan_x",
            PolicyPrincipal::Agent,
            &rocky_core::config::PrincipalRef::unnamed(),
            &BTreeMap::new(),
            super::EmptyTouched::Refuse,
            &dir.path().join("models"),
            &dir.path().join("state.redb"),
            &[],
        );
        let PolicyGate::Deny {
            model,
            rule_id,
            reason,
        } = gate
        else {
            panic!("an empty set from a Refuse caller must deny, got {gate:?}");
        };
        assert_eq!(model, "*");
        assert_eq!(rule_id, None);
        assert!(reason.contains("empty touched set"), "reason: {reason}");
        Ok(())
    }

    /// R12: the `Refuse` variant changes only the empty case. A `deny` rule
    /// still denies a non-empty set, by that rule.
    #[test]
    fn evaluate_apply_policy_refuse_still_denies_a_non_empty_set_by_rule() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let config = write_config(
            dir.path(),
            r#"
[[policy.rules]]
principal = "agent"
capability = "apply"
scope = { any = true }
effect = "deny"
"#,
        )?;
        let touched = BTreeMap::from([("m".to_string(), PolicyCapability::Apply)]);
        let gate = super::evaluate_apply_policy(
            &config,
            "plan_x",
            PolicyPrincipal::Agent,
            &rocky_core::config::PrincipalRef::unnamed(),
            &touched,
            super::EmptyTouched::Refuse,
            &dir.path().join("models"),
            &dir.path().join("state.redb"),
            &[],
        );
        let PolicyGate::Deny { model, rule_id, .. } = gate else {
            panic!("a deny rule must deny a non-empty set, got {gate:?}");
        };
        assert_eq!(model, "m");
        assert_eq!(
            rule_id,
            Some(0),
            "denied by the rule, not the empty-set guard"
        );
        Ok(())
    }

    /// 🔴 FIX 3 regression: a no-change plan that still executes models is
    /// gated by a `deny agent apply` rule. Pre-fix `touched()` returned an
    /// empty map for a no-change plan, and `evaluate_apply_policy`
    /// short-circuited to `Allow` — so the plan executed every model past the
    /// deny. Post-fix `touched()` synthesizes an `apply` entry per planned
    /// model, so the deny fires.
    #[test]
    fn no_change_plan_gated_by_deny_agent_apply() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let config = write_config(
            dir.path(),
            r#"
[[policy.rules]]
principal = "agent"
capability = "apply"
scope = { any = true }
effect = "deny"
"#,
        )?;
        // A no-change plan: diff available, zero changed models, but planned
        // models exist → touched under the bare `apply` verb.
        let caps = crate::plan_store::EmbeddedCapabilities {
            first_run_fills: Default::default(),
            diff_available: true,
            changed: BTreeMap::new(),
            models_fingerprint: None,
            models_only_fingerprint: None,
            config_identity: None,
            fingerprint_version: 0,
            described_source_schemas: Default::default(),
            reviewed_source_schemas: None,
        };
        let touched = caps.touched(&["m".to_string()]);
        assert!(!touched.is_empty(), "FIX 3 must synthesize a touched set");
        let gate = super::evaluate_apply_policy(
            &config,
            "plan_x",
            PolicyPrincipal::Agent,
            &rocky_core::config::PrincipalRef::unnamed(),
            &touched,
            crate::commands::apply::EmptyTouched::NoOp,
            &dir.path().join("models"),
            &dir.path().join("state.redb"),
            &[],
        );
        assert!(
            matches!(gate, PolicyGate::Deny { .. }),
            "a no-change agent plan that executes models must hit the deny, got {gate:?}"
        );
        Ok(())
    }

    /// 🔴 FIX 3 + FIX 8 regression: an active agent freeze blocks a no-change
    /// plan's apply. Requires both the synthesized touched set (FIX 3) and the
    /// ledger snapshot actually reading the freeze (FIX 8).
    #[test]
    fn no_change_plan_blocked_by_active_agent_freeze() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        // Empty [policy] block: no rules, so absent a freeze an agent apply
        // falls to default_agent_effect (require_review). The freeze forces deny.
        let config = write_config(dir.path(), "")?;
        let state = dir.path().join("state.redb");
        seed_agent_freeze(&state, "any")?;

        let caps = crate::plan_store::EmbeddedCapabilities {
            first_run_fills: Default::default(),
            diff_available: true,
            changed: BTreeMap::new(),
            models_fingerprint: None,
            models_only_fingerprint: None,
            config_identity: None,
            fingerprint_version: 0,
            described_source_schemas: Default::default(),
            reviewed_source_schemas: None,
        };
        let touched = caps.touched(&["m".to_string()]);
        let gate = super::evaluate_apply_policy(
            &config,
            "plan_x",
            PolicyPrincipal::Agent,
            &rocky_core::config::PrincipalRef::unnamed(),
            &touched,
            crate::commands::apply::EmptyTouched::NoOp,
            &dir.path().join("models"),
            &state,
            &[],
        );
        assert!(
            matches!(gate, PolicyGate::Deny { .. }),
            "an active agent freeze must force a no-change plan's apply to deny, got {gate:?}"
        );
        Ok(())
    }

    /// A human no-change plan with no policy rules still applies (humans are
    /// ungated in v0) — the FIX 3 synthesis must not gate a human.
    #[test]
    fn human_no_change_plan_without_rules_applies() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let config = write_config(dir.path(), "")?;
        let caps = crate::plan_store::EmbeddedCapabilities {
            first_run_fills: Default::default(),
            diff_available: true,
            changed: BTreeMap::new(),
            models_fingerprint: None,
            models_only_fingerprint: None,
            config_identity: None,
            fingerprint_version: 0,
            described_source_schemas: Default::default(),
            reviewed_source_schemas: None,
        };
        let touched = caps.touched(&["m".to_string()]);
        let gate = super::evaluate_apply_policy(
            &config,
            "plan_x",
            PolicyPrincipal::Human,
            &rocky_core::config::PrincipalRef::unnamed(),
            &touched,
            crate::commands::apply::EmptyTouched::NoOp,
            &dir.path().join("models"),
            &dir.path().join("state.redb"),
            &[],
        );
        assert_eq!(gate, PolicyGate::Allow, "a human is never gated in v0");
        Ok(())
    }

    /// 🔴 D1 regression: the executable set is re-derived from a fresh compile,
    /// NOT the plan's informational `models` list. A run plan whose `models`
    /// list is EMPTY but whose models dir compiles real models must still gate
    /// the real models. Pre-fix `touched()` read the empty list → gated nothing
    /// → an agent apply executed every real model UNGATED.
    /// R12 red team: a compile that fails must not collapse the executed set
    /// to "empty" (which `NoOp` would allow). It is unknown, so `None`.
    #[test]
    fn run_executable_models_is_none_when_the_compile_fails() {
        let dir = tempfile::tempdir().unwrap();
        let models_dir = dir.path().join("models");
        write_min_model(&models_dir, "orders");
        std::fs::write(models_dir.join("orders.toml"), "name = [not toml").unwrap();
        let mut rp = minimal_run_plan();
        rp.models_dir = Some(models_dir.to_string_lossy().into_owned());
        rp.model = None;
        assert_eq!(
            super::run_executable_models(&models_dir, None, &rp, &Default::default()),
            None
        );
    }

    #[test]
    fn run_executable_models_ignores_the_informational_list() {
        let dir = tempfile::tempdir().unwrap();
        let models_dir = dir.path().join("models");
        write_min_model(&models_dir, "orders");
        write_min_model(&models_dir, "customers");
        let mut rp = minimal_run_plan();
        rp.models_dir = Some(models_dir.to_string_lossy().into_owned());
        rp.models = Vec::new(); // the informational list is EMPTY
        rp.model = None;
        let exec = super::run_executable_models(&models_dir, None, &rp, &Default::default())
            .expect("compiles");
        assert!(
            exec.contains(&"orders".to_string()) && exec.contains(&"customers".to_string()),
            "the executable set must come from the compile, not the empty list: {exec:?}"
        );
    }

    /// 🔴 D1 regression (over-listing): `--model orders` must narrow the
    /// executable set to just `orders`, even if the plan's informational
    /// `models` list names every compiled model — so a rule scoped to an
    /// unexecuted model does not wrongly fire.
    #[test]
    fn run_executable_models_honors_the_model_filter() {
        let dir = tempfile::tempdir().unwrap();
        let models_dir = dir.path().join("models");
        write_min_model(&models_dir, "orders");
        write_min_model(&models_dir, "customers");
        let mut rp = minimal_run_plan();
        rp.models_dir = Some(models_dir.to_string_lossy().into_owned());
        rp.models = vec!["orders".to_string(), "customers".to_string()]; // over-lists
        rp.model = Some("orders".to_string());
        let exec = super::run_executable_models(&models_dir, None, &rp, &Default::default())
            .expect("compiles");
        assert_eq!(
            exec,
            vec!["orders".to_string()],
            "only the selected model executes"
        );
    }

    #[test]
    fn run_executable_models_honors_the_pipeline_file_glob() {
        let dir = tempfile::tempdir().unwrap();
        let models_dir = dir.path().join("models");
        write_min_model(&models_dir, "orders");
        write_min_model(&models_dir, "customers");
        let mut rp = minimal_run_plan();
        rp.models_dir = Some(models_dir.to_string_lossy().into_owned());
        rp.model = None;
        let glob = models_dir.join("ord*.sql").to_string_lossy().into_owned();

        let exec = super::run_executable_models(&models_dir, Some(&glob), &rp, &Default::default())
            .expect("compiles");
        assert_eq!(
            exec,
            vec!["orders".to_string()],
            "the policy gate must evaluate exactly the files the run executes"
        );
    }

    /// 🔴 D1(a) end-to-end: an agent run plan with an EMPTY informational
    /// `models` list but real compilable models is DENIED by `deny agent apply
    /// { any }`. Pre-fix the empty list → empty touched → `Allow` → the run
    /// executed every model past the deny.
    #[test]
    fn empty_informational_list_with_real_models_is_gated() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let config = write_config(
            dir.path(),
            r#"
[[policy.rules]]
principal = "agent"
capability = "apply"
scope = { any = true }
effect = "deny"
"#,
        )?;
        let models_dir = dir.path().join("models");
        write_min_model(&models_dir, "orders");
        let mut rp = minimal_run_plan();
        rp.models_dir = Some(models_dir.to_string_lossy().into_owned());
        rp.models = Vec::new();
        rp.model = None;
        let plan_id = write_plan(dir.path(), PlanKind::Run, &rp)?;
        let plan = read_plan(dir.path(), &plan_id)?;

        let exec = super::run_executable_models(&models_dir, None, &rp, &Default::default())
            .expect("compiles");
        let touched = super::touched_models_for_run(&plan, &exec);
        assert!(!touched.is_empty(), "D1: real models must be gated");
        let gate = super::evaluate_apply_policy(
            &config,
            &plan_id,
            PolicyPrincipal::Agent,
            &rocky_core::config::PrincipalRef::unnamed(),
            &touched,
            crate::commands::apply::EmptyTouched::NoOp,
            &models_dir,
            &dir.path().join("state.redb"),
            &[],
        );
        assert!(
            matches!(gate, PolicyGate::Deny { .. }),
            "an agent run over real models must hit the deny, got {gate:?}"
        );
        Ok(())
    }

    /// 🔴 D1(b) end-to-end: `--model orders` must NOT fire a `deny agent apply
    /// { models = ["customers"] }` rule, because `customers` does not execute.
    /// Pre-fix the over-listing informational `models` gated `customers` too →
    /// the run was wrongly denied.
    #[test]
    fn model_filter_does_not_fire_an_unexecuted_models_rule() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let config = write_config(
            dir.path(),
            r#"
[[policy.rules]]
principal = "agent"
capability = "apply"
scope = { models = ["customers"] }
effect = "deny"
"#,
        )?;
        let models_dir = dir.path().join("models");
        write_min_model(&models_dir, "orders");
        write_min_model(&models_dir, "customers");
        let mut rp = minimal_run_plan();
        rp.models_dir = Some(models_dir.to_string_lossy().into_owned());
        rp.models = vec!["orders".to_string(), "customers".to_string()]; // over-lists
        rp.model = Some("orders".to_string());
        let plan_id = write_plan(dir.path(), PlanKind::Run, &rp)?;
        let plan = read_plan(dir.path(), &plan_id)?;

        let exec = super::run_executable_models(&models_dir, None, &rp, &Default::default())
            .expect("compiles");
        let touched = super::touched_models_for_run(&plan, &exec);
        assert!(
            !touched.contains_key("customers"),
            "customers does not execute and must not be gated: {touched:?}"
        );
        let gate = super::evaluate_apply_policy(
            &config,
            &plan_id,
            PolicyPrincipal::Agent,
            &rocky_core::config::PrincipalRef::unnamed(),
            &touched,
            crate::commands::apply::EmptyTouched::NoOp,
            &models_dir,
            &dir.path().join("state.redb"),
            &[],
        );
        assert!(
            !matches!(gate, PolicyGate::Deny { .. }),
            "the customers deny must not fire for a run scoped to orders, got {gate:?}"
        );
        Ok(())
    }

    /// 🔴 D4-analog (run side): a partial-change agent run must still gate an
    /// UNCHANGED sibling that re-materializes. With `deny agent apply {
    /// models = ["prod_critical"] }` + `allow agent schema_change.additive
    /// { any }`, a run where `stg_x` changed additively (allowed) but
    /// `prod_critical` is unchanged yet executes must be DENIED — the unchanged
    /// sibling is gated under `apply` and hits the deny. A narrow "gate only
    /// changed models" would have let `prod_critical` rebuild ungated.
    #[test]
    fn partial_change_run_gates_unchanged_sibling_under_model_scoped_deny() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let config = write_config(
            dir.path(),
            r#"
[[policy.rules]]
principal = "agent"
capability = "apply"
scope = { models = ["prod_critical"] }
effect = "deny"

[[policy.rules]]
principal = "agent"
capability = "schema_change.additive"
scope = { any = true }
effect = "allow"
"#,
        )?;
        let caps = crate::plan_store::EmbeddedCapabilities {
            first_run_fills: Default::default(),
            diff_available: true,
            changed: {
                let mut c = BTreeMap::new();
                c.insert("stg_x".to_string(), PolicyCapability::SchemaChangeAdditive);
                c
            },
            models_fingerprint: None,
            models_only_fingerprint: None,
            config_identity: None,
            fingerprint_version: 0,
            described_source_schemas: Default::default(),
            reviewed_source_schemas: None,
        };
        // Both models execute; only stg_x changed.
        let touched = caps.touched(&["stg_x".to_string(), "prod_critical".to_string()]);
        assert_eq!(touched.get("prod_critical"), Some(&PolicyCapability::Apply));
        let gate = super::evaluate_apply_policy(
            &config,
            "plan_x",
            PolicyPrincipal::Agent,
            &rocky_core::config::PrincipalRef::unnamed(),
            &touched,
            crate::commands::apply::EmptyTouched::NoOp,
            &dir.path().join("models"),
            &dir.path().join("state.redb"),
            &[],
        );
        assert!(
            matches!(gate, PolicyGate::Deny { .. }),
            "the unchanged executing sibling must hit the model-scoped deny, got {gate:?}"
        );
        Ok(())
    }

    /// 🔴 FIX 8 regression (read-only snapshot ignores the write lock): a
    /// freeze recorded in the ledger must still gate an apply while another
    /// process holds the advisory WRITE lock. Pre-fix the snapshot was taken
    /// with `StateStore::open` (a write open) which fails under the held lock,
    /// leaving an empty snapshot → the freeze was invisible → the apply
    /// proceeded (require_review, not deny). Post-fix the snapshot is taken via
    /// `open_read_only`, which ignores the advisory lock.
    #[test]
    fn snapshot_sees_freeze_while_write_lock_held_elsewhere() -> anyhow::Result<()> {
        use fs4::FileExt;

        let dir = tempfile::tempdir()?;
        let config = write_config(dir.path(), "")?; // empty [policy]: agent → require_review
        let state = dir.path().join("state.redb");
        seed_agent_freeze(&state, "any")?;

        // Simulate a concurrent writer: hold the advisory lock on the .lock
        // file directly (no redb handle), exactly as a second `rocky run` on
        // another process would (see rocky-core/tests/state_lock.rs).
        let lock_path = state.with_extension("redb.lock");
        let external_lock = std::fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(&lock_path)?;
        FileExt::try_lock(&external_lock).expect("external write lock should be acquired");

        let touched = {
            let mut m = BTreeMap::new();
            m.insert("m".to_string(), PolicyCapability::Apply);
            m
        };
        let gate = super::evaluate_apply_policy(
            &config,
            "plan_x",
            PolicyPrincipal::Agent,
            &rocky_core::config::PrincipalRef::unnamed(),
            &touched,
            crate::commands::apply::EmptyTouched::NoOp,
            &dir.path().join("models"),
            &state,
            &[],
        );
        FileExt::unlock(&external_lock).ok();
        assert!(
            matches!(gate, PolicyGate::Deny { .. }),
            "the freeze must be visible through the read-only snapshot despite the held write \
             lock, got {gate:?}"
        );
        Ok(())
    }

    /// 🔴 FIX 8 + D3 regression (fail-closed HARD-REFUSE on a genuinely
    /// unreadable store): when BOTH opens fail (a corrupt / forward-incompatible
    /// store) an AGENT's otherwise-`allow` decision is DENIED — not merely
    /// `require_review`, which a pre-existing review marker could satisfy and so
    /// bypass a possibly-active freeze. Pre-D3 this degraded to `require_review`.
    #[test]
    fn unreadable_store_hard_refuses_agent_mutation() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        // A rule that would otherwise grant the agent an outright allow.
        let config = write_config(
            dir.path(),
            r#"
[[policy.rules]]
principal = "agent"
capability = "apply"
scope = { any = true }
effect = "allow"
"#,
        )?;
        // Make the state path a DIRECTORY so both `open` and `open_read_only`
        // fail deterministically (redb cannot create a file where a directory
        // exists) — a genuinely unreadable store.
        let state = dir.path().join("state.redb");
        std::fs::create_dir(&state)?;

        let touched = {
            let mut m = BTreeMap::new();
            m.insert("m".to_string(), PolicyCapability::Apply);
            m
        };
        let gate = super::evaluate_apply_policy(
            &config,
            "plan_x",
            PolicyPrincipal::Agent,
            &rocky_core::config::PrincipalRef::unnamed(),
            &touched,
            crate::commands::apply::EmptyTouched::NoOp,
            &dir.path().join("models"),
            &state,
            &[],
        );
        assert!(
            matches!(gate, PolicyGate::Deny { .. }),
            "an unreadable ledger must HARD-REFUSE an agent mutation (deny, not require_review), \
             got {gate:?}"
        );
        Ok(())
    }

    /// #1829(3): the writer says which kind of `deny` it wrote. The fail-closed
    /// floor turning an `allow` into a `deny` sets `fail_closed`; a policy
    /// `deny` does not, even when the ledger is also unreadable.
    #[test]
    fn fail_closed_is_set_by_the_floor_and_not_by_a_policy_deny() -> anyhow::Result<()> {
        let touched = BTreeMap::from([("m".to_string(), PolicyCapability::Apply)]);
        let run = |effect: &str| -> anyhow::Result<PolicyDecisionRecord> {
            let dir = tempfile::tempdir()?;
            let config = write_config(
                dir.path(),
                &format!(
                    "\n[[policy.rules]]\nprincipal = \"agent\"\ncapability = \"apply\"\n\
                     scope = {{ any = true }}\neffect = \"{effect}\"\n"
                ),
            )?;
            let policy = rocky_core::config::load_rocky_config(&config)?
                .policy
                .expect("policy block");
            let mut rows = Vec::new();
            super::evaluate_apply_policy_core(
                &policy,
                "plan_x",
                PolicyPrincipal::Agent,
                &rocky_core::config::PrincipalRef::unnamed(),
                &touched,
                &BTreeMap::new(),
                super::GateSubjects::CompiledModels,
                &[],
                &[],
                true,
                |r| rows.push(r.clone()),
            );
            assert_eq!(rows.len(), 1);
            Ok(rows.remove(0))
        };
        let floor = run("allow")?;
        assert_eq!(floor.effect, PolicyEffect::Deny);
        assert!(floor.fail_closed, "the floor's deny is operational");
        let policy_deny = run("deny")?;
        assert_eq!(policy_deny.effect, PolicyEffect::Deny);
        assert!(!policy_deny.fail_closed, "a policy deny is a verdict");
        Ok(())
    }

    /// A deny forced by an active freeze is operational, like the floor: it
    /// sets `fail_closed`, so it does not supersede an older escalation in the
    /// review queue. A policy `deny` that also meets the freeze stays a verdict.
    #[test]
    fn a_freeze_deny_is_fail_closed_and_a_policy_deny_under_freeze_is_not() -> anyhow::Result<()> {
        let touched = BTreeMap::from([("m".to_string(), PolicyCapability::Apply)]);
        let freeze = rocky_core::freeze_marker::ActiveMarkerFreeze {
            freeze_id: "f1".to_string(),
            principal: Some(PolicyPrincipal::Agent),
            scope: "any".to_string(),
            reason: "incident".to_string(),
            created_at: None,
        };
        let run = |effect: &str| -> anyhow::Result<PolicyDecisionRecord> {
            let dir = tempfile::tempdir()?;
            let config = write_config(
                dir.path(),
                &format!(
                    "\n[[policy.rules]]\nprincipal = \"agent\"\ncapability = \"apply\"\n\
                     scope = {{ any = true }}\neffect = \"{effect}\"\n"
                ),
            )?;
            let policy = rocky_core::config::load_rocky_config(&config)?
                .policy
                .expect("policy block");
            let mut rows = Vec::new();
            super::evaluate_apply_policy_core(
                &policy,
                "plan_x",
                PolicyPrincipal::Agent,
                &rocky_core::config::PrincipalRef::unnamed(),
                &touched,
                &BTreeMap::new(),
                super::GateSubjects::CompiledModels,
                &[],
                std::slice::from_ref(&freeze),
                false,
                |r| rows.push(r.clone()),
            );
            assert_eq!(rows.len(), 1);
            Ok(rows.remove(0))
        };
        let frozen = run("allow")?;
        assert_eq!(frozen.effect, PolicyEffect::Deny);
        assert!(frozen.fail_closed, "the freeze's deny is operational");
        let frozen_review = run("require_review")?;
        assert_eq!(frozen_review.effect, PolicyEffect::Deny);
        assert!(frozen_review.fail_closed);
        let policy_deny = run("deny")?;
        assert_eq!(policy_deny.effect, PolicyEffect::Deny);
        assert!(!policy_deny.fail_closed, "a policy deny is a verdict");
        Ok(())
    }

    /// 🔴 D3 regression (live redb handle, not just the advisory lock): a REAL
    /// concurrent run holds an actual `StateStore` write handle (redb's own
    /// exclusive flock), so even `open_read_only` exhausts its retries and
    /// returns `Busy` → the snapshot is unavailable. An agent apply must be
    /// hard-refused (deny). The advisory-lock-only test above never exercised a
    /// live redb handle; this one does.
    #[test]
    fn live_redb_handle_hard_refuses_agent_apply() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let config = write_config(
            dir.path(),
            r#"
[[policy.rules]]
principal = "agent"
capability = "apply"
scope = { any = true }
effect = "allow"
"#,
        )?;
        let state = dir.path().join("state.redb");
        // Hold a LIVE redb write handle for the whole evaluation — redb takes an
        // in-process exclusive handle, so both `open` and the retrying
        // `open_read_only` fail (DatabaseAlreadyOpen → Busy). The snapshot is
        // genuinely unavailable even though the file is a perfectly valid store.
        let _live = StateStore::open(&state)?;

        let touched = {
            let mut m = BTreeMap::new();
            m.insert("m".to_string(), PolicyCapability::Apply);
            m
        };
        let gate = super::evaluate_apply_policy(
            &config,
            "plan_x",
            PolicyPrincipal::Agent,
            &rocky_core::config::PrincipalRef::unnamed(),
            &touched,
            crate::commands::apply::EmptyTouched::NoOp,
            &dir.path().join("models"),
            &state,
            &[],
        );
        assert!(
            matches!(gate, PolicyGate::Deny { .. }),
            "a live concurrent redb handle must hard-refuse an agent apply (deny), got {gate:?}"
        );
        Ok(())
    }

    /// The fail-closed floor does NOT apply to a human: an unreadable store
    /// leaves a human's ungated apply untouched (humans are never gated in v0).
    #[test]
    fn unreadable_store_does_not_gate_human() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let config = write_config(dir.path(), "")?;
        let state = dir.path().join("state.redb");
        std::fs::create_dir(&state)?;
        let touched = {
            let mut m = BTreeMap::new();
            m.insert("m".to_string(), PolicyCapability::Apply);
            m
        };
        let gate = super::evaluate_apply_policy(
            &config,
            "plan_x",
            PolicyPrincipal::Human,
            &rocky_core::config::PrincipalRef::unnamed(),
            &touched,
            crate::commands::apply::EmptyTouched::NoOp,
            &dir.path().join("models"),
            &state,
            &[],
        );
        assert_eq!(gate, PolicyGate::Allow, "a human is never gated in v0");
        Ok(())
    }

    #[test]
    fn touched_models_for_run_fail_closed_without_embed() {
        // A plan with no embedded classification (legacy / diff skipped) marks
        // every EXECUTABLE model breaking.
        let dir = tempfile::tempdir().unwrap();
        let plan_id = write_plan(dir.path(), PlanKind::AiAuthored, &minimal_run_plan()).unwrap();
        let plan = read_plan(dir.path(), &plan_id).unwrap();
        // The executable set is passed explicitly now (re-derived from a
        // compile at the real call sites); here we pass the model directly.
        let executable = vec!["schema.orders".to_string()];
        let touched = super::touched_models_for_run(&plan, &executable);
        assert_eq!(
            touched.get("schema.orders"),
            Some(&PolicyCapability::SchemaChangeBreaking)
        );
    }

    /// 🔴 FIX 5 regression: a promote plan with SQL targets but NO captured
    /// breaking-change findings must still gate every target under `promote`.
    /// Pre-fix an absent/empty `breaking_changes` returned an empty touched set
    /// → `Allow` → the promote's `CREATE OR REPLACE` executed ungated.
    #[test]
    fn promote_without_findings_gates_its_targets() {
        let promote = crate::output::PromotePlan {
            branch_name: "fix".to_string(),
            pipeline: None,
            base_ref: "main".to_string(),
            head_ref: "abc".to_string(),
            branch_state_hash: "h".to_string(),
            approvals_used: vec![],
            approvals_rejected: vec![],
            breaking_changes: None,
            allow_breaking: false,
            allow_failing_tests: false,
            targets: vec![crate::output::PromoteTargetPlan {
                target: "cat.prod.orders".to_string(),
                source: "cat.branch.orders".to_string(),
                target_catalog: "cat".to_string(),
                target_schema: "prod".to_string(),
                target_table: "orders".to_string(),
                source_catalog: "cat".to_string(),
                source_schema: "branch".to_string(),
                source_table: "orders".to_string(),
                strategy: "full_refresh".to_string(),
                statement: "CREATE OR REPLACE TABLE ...".to_string(),
                pre_drop_statement: None,
                production_upstreams: Vec::new(),
            }],
            plan_audit: vec![],
            created_at: chrono::Utc::now(),
        };
        // Empty models_dir → nothing compiles; the fail-closed path must still
        // gate the plan's SQL target.
        let (touched, _) = super::touched_models_for_promote(
            &promote,
            Path::new("/nonexistent"),
            None,
            &Default::default(),
        );
        assert_eq!(
            touched.get("cat.prod.orders"),
            Some(&PolicyCapability::Promote),
            "a findings-less promote must gate each SQL target under `promote`, got {touched:?}"
        );
    }

    /// 🔴 FIX 5 regression: when the target→name mapping is unavailable (the
    /// project fails to compile at apply time), a changed target must stay in
    /// the touched set under its target name — not be silently dropped.
    #[test]
    fn promote_with_unmappable_target_keeps_it_fail_closed() {
        use rocky_core::breaking_change::{BreakingChange, BreakingFinding, BreakingSeverity};
        let promote = crate::output::PromotePlan {
            branch_name: "fix".to_string(),
            pipeline: None,
            base_ref: "main".to_string(),
            head_ref: "abc".to_string(),
            branch_state_hash: "h".to_string(),
            approvals_used: vec![],
            approvals_rejected: vec![],
            breaking_changes: Some(vec![BreakingFinding {
                change: BreakingChange::ColumnDropped {
                    model: "cat.prod.orders".to_string(),
                    column: "amount".to_string(),
                    data_type: "INT".to_string(),
                },
                severity: BreakingSeverity::Breaking,
            }]),
            allow_breaking: true,
            allow_failing_tests: false,
            targets: vec![],
            plan_audit: vec![],
            created_at: chrono::Utc::now(),
        };
        // No compilable project → target_to_name is empty → the fail-closed
        // path keeps the changed target under its own name.
        let (touched, _) = super::touched_models_for_promote(
            &promote,
            Path::new("/nonexistent"),
            None,
            &Default::default(),
        );
        assert_eq!(
            touched.get("cat.prod.orders"),
            Some(&PolicyCapability::Promote),
            "an unmappable changed target must be gated under its target name, got {touched:?}"
        );
    }

    /// A promote that executes NOTHING (no findings, no targets) stays empty —
    /// nothing to gate.
    #[test]
    fn promote_with_no_targets_and_no_findings_is_empty() {
        let promote = crate::output::PromotePlan {
            branch_name: "fix".to_string(),
            pipeline: None,
            base_ref: "main".to_string(),
            head_ref: "abc".to_string(),
            branch_state_hash: "h".to_string(),
            approvals_used: vec![],
            approvals_rejected: vec![],
            breaking_changes: None,
            allow_breaking: false,
            allow_failing_tests: false,
            targets: vec![],
            plan_audit: vec![],
            created_at: chrono::Utc::now(),
        };
        assert!(
            super::touched_models_for_promote(
                &promote,
                Path::new("/nonexistent"),
                None,
                &Default::default()
            )
            .0
            .is_empty()
        );
    }

    /// 🔴 D4 regression: with NON-empty findings, the promote gate must still
    /// gate EVERY executable target — not just the finding-scoped ones. A SQL
    /// target that produced no finding (unchanged / additive-only) must not
    /// escape a `deny agent promote { models = [...] }` rule. Pre-fix only
    /// finding targets were gated and the other targets ran silently.
    #[test]
    fn promote_with_findings_still_gates_non_finding_targets() {
        use rocky_core::breaking_change::{BreakingChange, BreakingFinding, BreakingSeverity};
        let dir = tempfile::tempdir().unwrap();
        let models_dir = dir.path().join("models");
        write_min_model(&models_dir, "orders"); // FQN c.s.orders
        write_min_model(&models_dir, "customers"); // FQN c.s.customers

        let promote = crate::output::PromotePlan {
            branch_name: "fix".to_string(),
            pipeline: None,
            base_ref: "main".to_string(),
            head_ref: "abc".to_string(),
            branch_state_hash: "h".to_string(),
            approvals_used: vec![],
            approvals_rejected: vec![],
            // Only `orders` produced a finding …
            breaking_changes: Some(vec![BreakingFinding {
                change: BreakingChange::SqlBodyChanged {
                    model: "c.s.orders".to_string(),
                },
                severity: BreakingSeverity::Breaking,
            }]),
            allow_breaking: true,
            allow_failing_tests: false,
            // … but BOTH targets execute.
            targets: vec![
                crate::output::PromoteTargetPlan {
                    target: "c.s.orders".to_string(),
                    source: "c.b.orders".to_string(),
                    target_catalog: "c".to_string(),
                    target_schema: "s".to_string(),
                    target_table: "orders".to_string(),
                    source_catalog: "c".to_string(),
                    source_schema: "b".to_string(),
                    source_table: "orders".to_string(),
                    strategy: "full_refresh".to_string(),
                    statement: "CREATE OR REPLACE ...".to_string(),
                    pre_drop_statement: None,
                    production_upstreams: Vec::new(),
                },
                crate::output::PromoteTargetPlan {
                    target: "c.s.customers".to_string(),
                    source: "c.b.customers".to_string(),
                    target_catalog: "c".to_string(),
                    target_schema: "s".to_string(),
                    target_table: "customers".to_string(),
                    source_catalog: "c".to_string(),
                    source_schema: "b".to_string(),
                    source_table: "customers".to_string(),
                    strategy: "full_refresh".to_string(),
                    statement: "CREATE OR REPLACE ...".to_string(),
                    pre_drop_statement: None,
                    production_upstreams: Vec::new(),
                },
            ],
            plan_audit: vec![],
            created_at: chrono::Utc::now(),
        };
        let (touched, _) =
            super::touched_models_for_promote(&promote, &models_dir, None, &Default::default());
        // Both targets — mapped to their logical names — are gated, even though
        // only `orders` produced a finding.
        assert_eq!(touched.get("orders"), Some(&PolicyCapability::Promote));
        assert_eq!(
            touched.get("customers"),
            Some(&PolicyCapability::Promote),
            "the non-finding target must still be gated (D4), got {touched:?}"
        );
    }

    /// 🔴 D5 regression: with a real models dir, a target FQN is mapped to its
    /// LOGICAL model name so a `models = ["orders"]`-scoped rule matches. Pre-
    /// fix the call site hardcoded `models/` (unresolved in the test cwd) so the
    /// target stayed an FQN and a name-scoped rule missed.
    #[test]
    fn promote_maps_target_fqn_to_logical_name() {
        let dir = tempfile::tempdir().unwrap();
        let models_dir = dir.path().join("models");
        write_min_model(&models_dir, "orders"); // logical "orders" → FQN c.s.orders

        let promote = crate::output::PromotePlan {
            branch_name: "fix".to_string(),
            pipeline: None,
            base_ref: "main".to_string(),
            head_ref: "abc".to_string(),
            branch_state_hash: "h".to_string(),
            approvals_used: vec![],
            approvals_rejected: vec![],
            breaking_changes: None,
            allow_breaking: false,
            allow_failing_tests: false,
            targets: vec![crate::output::PromoteTargetPlan {
                target: "c.s.orders".to_string(),
                source: "c.b.orders".to_string(),
                target_catalog: "c".to_string(),
                target_schema: "s".to_string(),
                target_table: "orders".to_string(),
                source_catalog: "c".to_string(),
                source_schema: "b".to_string(),
                source_table: "orders".to_string(),
                strategy: "full_refresh".to_string(),
                statement: "CREATE OR REPLACE ...".to_string(),
                pre_drop_statement: None,
                production_upstreams: Vec::new(),
            }],
            plan_audit: vec![],
            created_at: chrono::Utc::now(),
        };
        let (touched, resolved) =
            super::touched_models_for_promote(&promote, &models_dir, None, &Default::default());
        assert!(
            touched.contains_key("orders"),
            "the FQN must map to the logical name 'orders': {touched:?}"
        );
        assert!(
            !touched.contains_key("c.s.orders"),
            "the FQN must not remain when it is mappable: {touched:?}"
        );
        assert!(
            resolved.contains("orders"),
            "and the resolver says so: {resolved:?}"
        );
    }

    /// A promote target the current project no longer maps is kept verbatim
    /// (fail-closed, D5) — and a verbatim FQN can spell a dotted model's
    /// NAME. `corp.prod.orders` is a legal model name, so the attribute map
    /// holds it and the gate's string test would call the target that model,
    /// record its key, and let the review screen sample an unrelated model
    /// beside a promote that overwrites a different table (#1815, review
    /// round four). The resolver says which keys it resolved; the gate
    /// records a key for those alone. Passing `CompiledModels` here instead
    /// of `Resolved` makes this fail.
    #[test]
    fn promote_records_no_model_key_for_a_verbatim_target_that_spells_a_model_name()
    -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let config = write_config(dir.path(), "")?;
        let models_dir = dir.path().join("models");
        write_min_model(&models_dir, "orders"); // FQN c.s.orders
        write_min_model(&models_dir, "corp.prod.orders"); // a dotted NAME
        let state = dir.path().join("state.redb");

        let promote = crate::output::PromotePlan {
            branch_name: "fix".to_string(),
            pipeline: None,
            base_ref: "main".to_string(),
            head_ref: "abc".to_string(),
            branch_state_hash: "h".to_string(),
            approvals_used: vec![],
            approvals_rejected: vec![],
            breaking_changes: None,
            allow_breaking: false,
            allow_failing_tests: false,
            targets: vec![
                // Mappable: the model `orders` targets it.
                crate::output::PromoteTargetPlan {
                    target: "c.s.orders".to_string(),
                    source: "c.b.orders".to_string(),
                    target_catalog: "c".to_string(),
                    target_schema: "s".to_string(),
                    target_table: "orders".to_string(),
                    source_catalog: "c".to_string(),
                    source_schema: "b".to_string(),
                    source_table: "orders".to_string(),
                    strategy: "full_refresh".to_string(),
                    statement: "CREATE OR REPLACE ...".to_string(),
                    pre_drop_statement: None,
                    production_upstreams: Vec::new(),
                },
                // Unmappable: no model targets this FQN any more, but a model
                // is NAMED this.
                crate::output::PromoteTargetPlan {
                    target: "corp.prod.orders".to_string(),
                    source: "corp.branch.orders".to_string(),
                    target_catalog: "corp".to_string(),
                    target_schema: "prod".to_string(),
                    target_table: "orders".to_string(),
                    source_catalog: "corp".to_string(),
                    source_schema: "branch".to_string(),
                    source_table: "orders".to_string(),
                    strategy: "full_refresh".to_string(),
                    statement: "CREATE OR REPLACE ...".to_string(),
                    pre_drop_statement: None,
                    production_upstreams: Vec::new(),
                },
            ],
            plan_audit: vec![],
            created_at: chrono::Utc::now(),
        };
        let (touched, resolved) =
            super::touched_models_for_promote(&promote, &models_dir, None, &Default::default());
        assert!(touched.contains_key("orders") && touched.contains_key("corp.prod.orders"));
        assert!(resolved.contains("orders") && !resolved.contains("corp.prod.orders"));

        let loaded = rocky_core::config::load_rocky_config(&config)?;
        let actor = test_actor("gate-actor");
        let _gate = super::evaluate_apply_policy_with_policy_matching(
            loaded.policy.as_ref(),
            "plan_p",
            PolicyPrincipal::Agent,
            &actor,
            &touched,
            crate::commands::apply::EmptyTouched::NoOp,
            &models_dir,
            None,
            &Default::default(),
            &state,
            &[],
            super::GateSubjects::Resolved(&resolved),
        );
        let rows = StateStore::open(&state)?.list_policy_decisions()?;
        let row = |model: &str| {
            rows.iter()
                .find(|r| r.plan_id == "plan_p" && r.model == model)
                .unwrap_or_else(|| panic!("a row for {model}"))
        };
        assert_eq!(
            row("orders").models,
            vec!["orders".to_string()],
            "resolved: its key"
        );
        assert!(
            row("corp.prod.orders").models.is_empty(),
            "verbatim: no key, whatever a model happens to be named"
        );
        // RV4-P1: the gate core stamps the acting principal id on every row
        // it records, beside the class it enforced.
        for model in ["orders", "corp.prod.orders"] {
            assert_eq!(row(model).principal_ref.as_ref(), Some(&actor), "{model}");
            assert_eq!(row(model).principal, PolicyPrincipal::Agent, "{model}");
        }
        Ok(())
    }

    /// A named actor for the RV4-P1 writer tests.
    fn test_actor(id: &str) -> rocky_core::config::PrincipalRef {
        rocky_core::config::PrincipalRef {
            token_id: None,
            id: rocky_core::config::PrincipalId::parse_asserted(id).unwrap(),
            source: rocky_core::config::PrincipalIdSource::Flag,
        }
    }

    /// `resolve_config_models_dir` reads the transformation pipeline's `models`
    /// glob base relative to the config parent (the D5 threading), falling back
    /// to `<project>/models`.
    #[test]
    fn resolve_config_models_dir_reads_the_glob() {
        let dir = tempfile::tempdir().unwrap();
        let config = dir.path().join("rocky.toml");
        std::fs::write(
            &config,
            r#"
[adapter]
type = "duckdb"
path = "x.duckdb"

[pipeline.p]
type = "transformation"
models = "custom_models/**"

[pipeline.p.target.governance]
auto_create_schemas = true
"#,
        )
        .unwrap();
        let loaded = rocky_core::config::load_rocky_config(&config).ok();
        assert_eq!(
            super::resolve_config_models_dir(&config, loaded.as_ref()),
            dir.path().join("custom_models")
        );
        // Missing config (None snapshot) → fallback to <project>/models.
        assert_eq!(
            super::resolve_config_models_dir(&dir.path().join("missing.toml"), None),
            dir.path().join("models")
        );
    }

    /// 🔴 #4 (routing identity): `config_policy_identity` captures ROUTING —
    /// the physical destination (`path`), account, adapter type, target — so a
    /// change there refuses; but a CREDENTIAL change (token/password, a
    /// `RedactedString`) does NOT, because it serializes to `"***"`. This is the
    /// corrected equality (round-5 wrongly treated `path` as a secret).
    /// #1919 red team: a `${VAR}` connection field hashes by its value, so an
    /// env swap between plan and apply changes the routing identity.
    #[test]
    fn config_identity_changes_when_only_an_env_value_changes() {
        use rocky_core::env_string::EnvString;
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("rocky.toml");
        std::fs::write(
            &p,
            "[adapter]\ntype = \"duckdb\"\npath = \"x.duckdb\"\n\n[pipeline.p]\ntype = \"transformation\"\nmodels = \"models/**\"\n\n[pipeline.p.target]\nadapter = \"default\"\n",
        )
        .unwrap();
        let with_db = |value: &str| {
            let mut cfg = rocky_core::config::load_rocky_config(&p).unwrap();
            let adapter = cfg.adapters.get_mut("default").expect("default adapter");
            adapter.path = Some(EnvString::substituted("ROCKY_IDENTITY_DB", value));
            cfg
        };
        let a = super::config_policy_identity(&with_db("a.duckdb"));
        let b = super::config_policy_identity(&with_db("b.duckdb"));
        assert_ne!(
            a, b,
            "an env value swap re-routes the apply and must change the identity"
        );
        assert!(
            !a.contains("duckdb") && !b.contains("duckdb"),
            "the identity is persisted in plan files and must not hold a resolved env value"
        );
    }

    /// #1919: the BigQuery `project_id` and `location` and the Fivetran
    /// `destination_id` are `EnvString`s. An env swap in any of them still
    /// changes the routing identity, and the identity holds no resolved value.
    #[test]
    fn config_identity_changes_when_a_bigquery_or_fivetran_env_value_changes() {
        use rocky_core::env_string::EnvString;
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("rocky.toml");
        std::fs::write(
            &p,
            "[adapter.default]\ntype = \"bigquery\"\nproject_id = \"p\"\n\n[adapter.ft]\ntype = \"fivetran\"\nkind = \"discovery\"\ndestination_id = \"d\"\napi_key = \"k\"\napi_secret = \"s\"\n\n[pipeline.p]\ntype = \"transformation\"\nmodels = \"models/**\"\n\n[pipeline.p.target]\nadapter = \"default\"\n",
        )
        .unwrap();
        let with = |project: &str, location: &str, dest: &str| {
            let mut cfg = rocky_core::config::load_rocky_config(&p).unwrap();
            let bq = cfg.adapters.get_mut("default").expect("default adapter");
            bq.project_id = Some(EnvString::substituted("ROCKY_IDENT_BQ_P", project));
            bq.location = Some(EnvString::substituted("ROCKY_IDENT_BQ_L", location));
            let ft = cfg.adapters.get_mut("ft").expect("ft adapter");
            ft.destination_id = Some(EnvString::substituted("ROCKY_IDENT_FT_D", dest));
            cfg
        };
        let base = super::config_policy_identity(&with("proj-a", "US", "dest-a"));
        for (label, changed) in [
            ("project_id", with("proj-b", "US", "dest-a")),
            ("location", with("proj-a", "EU", "dest-a")),
            ("destination_id", with("proj-a", "US", "dest-b")),
        ] {
            assert_ne!(
                base,
                super::config_policy_identity(&changed),
                "an env swap in {label} must change the routing identity"
            );
        }
        // A hex digest cannot contain a short value, so a substring check
        // proves nothing. Pin the shape instead: the raw JSON is longer than
        // 64 characters and holds braces and quotes.
        assert_eq!(
            base.len(),
            64,
            "the identity must be a 64-char blake3 hex digest"
        );
        assert!(
            base.chars().all(|c| c.is_ascii_hexdigit()),
            "the identity must be hex only, not the config JSON: {base}"
        );
    }

    /// A project that sets no `region` and no `[residency]` must hash exactly
    /// as it did before those keys existed. The routing identity is stored in
    /// plan files, so a moved digest would refuse every plan made before the
    /// upgrade. The golden below was captured on the commit before the
    /// residency keys were added. It covers every pipeline type that has a
    /// source or target block, plus `[ai]`.
    ///
    /// Mutation that must turn this red: drop `skip_serializing_if` from any
    /// new `region` field (it then serializes as `"region": null`).
    #[test]
    fn config_identity_unchanged_for_a_project_without_residency_keys() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("rocky.toml");
        std::fs::write(
            &p,
            r#"
[adapter]
type = "duckdb"
path = "x.duckdb"

[ai]
max_tokens = 2048

[pipeline.repl]
strategy = "full_refresh"

[pipeline.repl.source.schema_pattern]
prefix = "src__"
separator = "__"
components = ["source"]

[pipeline.repl.target]
catalog_template = "wh"
schema_template = "raw__{source}"

[pipeline.xf]
type = "transformation"
models = "models/**"

[pipeline.xf.target]
adapter = "default"

[pipeline.qa]
type = "quality"

[pipeline.qa.target]
adapter = "default"

[pipeline.qa.checks]
row_count = true

[pipeline.snap]
type = "snapshot"
unique_key = ["id"]
updated_at = "updated_at"

[pipeline.snap.source]
catalog = "c"
schema = "s"
table = "t"

[pipeline.snap.target]
catalog = "c"
schema = "s"
table = "t_hist"

[pipeline.ld]
type = "load"
source_dir = "data"

[pipeline.ld.target]
catalog = "c"
schema = "s"
"#,
        )
        .unwrap();
        let cfg = rocky_core::config::load_rocky_config(&p).unwrap();

        let snapshot =
            rocky_core::env_string::with_env_values_scope(|| serde_json::to_string(&cfg)).unwrap();
        for key in ["\"region\"", "\"residency\""] {
            assert!(
                !snapshot.contains(key),
                "a project without residency keys must not serialize {key}: {snapshot}"
            );
        }

        assert_eq!(
            super::config_policy_identity(&cfg),
            "2686e2d3fa1b19d3199e25137e2460808e650de8a251a133a616e2e96f4b9f7b",
            "the routing identity of a project without residency keys moved"
        );
    }

    /// #1919: an env swap in `extra` (a Postgres `port`, a `keyfile`) still
    /// changes the routing identity, and the identity holds no plaintext.
    #[test]
    fn config_identity_changes_when_an_extra_env_value_changes() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("rocky.toml");
        std::fs::write(
            &p,
            "[adapter.default]\ntype = \"bigquery\"\nproject_id = \"p\"\n\n[pipeline.p]\ntype = \"transformation\"\nmodels = \"models/**\"\n\n[pipeline.p.target]\nadapter = \"default\"\n",
        )
        .unwrap();
        let with_keyfile = |value: &str| {
            let mut cfg = rocky_core::config::load_rocky_config(&p).unwrap();
            let adapter = cfg.adapters.get_mut("default").expect("default adapter");
            let mut map = std::collections::BTreeMap::new();
            map.insert("keyfile".to_string(), serde_json::json!(value));
            adapter.extra = rocky_core::env_string::ExtraMap::from(map);
            cfg
        };
        // Both values are registered, so a printer would render each as `${ROCKY_IDENT_EXTRA}`.
        rocky_core::secret_registry::register_substitution(
            "ROCKY_IDENT_EXTRA",
            "/keys/ident-a.json",
        );
        rocky_core::secret_registry::register_substitution(
            "ROCKY_IDENT_EXTRA",
            "/keys/ident-b.json",
        );
        let a = super::config_policy_identity(&with_keyfile("/keys/ident-a.json"));
        let b = super::config_policy_identity(&with_keyfile("/keys/ident-b.json"));
        assert_ne!(a, b, "an env swap in extra must change the identity");
        assert_eq!(a.len(), 64);
        assert!(a.chars().all(|c| c.is_ascii_hexdigit()), "{a}");
    }

    /// #2339: a Fivetran `valkey_url` can embed a password. Rotating that
    /// password must not refuse a plan, like every other credential. Pointing
    /// the URL at another server still must.
    #[test]
    fn config_identity_ignores_a_valkey_password_but_not_its_host() {
        fn identity(url: &str) -> String {
            let body = format!(
                "[adapter.ft]\ntype = \"fivetran\"\nkind = \"discovery\"\napi_key = \"k\"\napi_secret = \"s\"\ndestination_id = \"d\"\n\n[adapter.ft.circuit_breaker]\nbackend = \"valkey\"\nvalkey_url = \"{url}\"\n\n[adapter.default]\ntype = \"duckdb\"\n\n[pipeline.p]\ntype = \"transformation\"\nmodels = \"models/**\"\n\n[pipeline.p.target]\nadapter = \"default\"\n"
            );
            let dir = tempfile::tempdir().unwrap();
            let p = dir.path().join("rocky.toml");
            std::fs::write(&p, body).unwrap();
            super::config_policy_identity(&rocky_core::config::load_rocky_config(&p).unwrap())
        }
        assert_eq!(
            identity("rediss://default:PASSWORD_A@valkey-a:6379/0"),
            identity("rediss://default:PASSWORD_B@valkey-a:6379/0"),
            "a rotated Valkey password must not change the config identity"
        );
        assert_ne!(
            identity("rediss://default:PASSWORD_A@valkey-a:6379/0"),
            identity("rediss://default:PASSWORD_A@valkey-b:6379/0"),
            "another Valkey host must change the config identity"
        );
        // Each pair selects another database, TLS mode, server or container.
        for (a, b) in [
            ("redis+unix:///s.sock?db=1", "redis+unix:///s.sock?db=2"),
            ("rediss://h:6379/", "rediss://h:6379/#insecure"),
            (
                "redis://hostA/0?client_name=a@b",
                "redis://hostB/0?client_name=a@b",
            ),
            (
                "az://container-a@account.dfs.core.windows.net/p",
                "az://container-b@account.dfs.core.windows.net/p",
            ),
            ("redis://h:6379/?protocol=2", "redis://h:6379/?protocol=3"),
        ] {
            assert_ne!(identity(a), identity(b), "{a} and {b} must differ");
        }
    }

    /// #2339: the plan's config snapshot is written to disk in plaintext, so
    /// a Fivetran URL's password, secret query values and a token put where
    /// the user name goes must not be in it, not even as a digest.
    #[test]
    fn plan_config_snapshot_holds_no_url_secret() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("rocky.toml");
        std::fs::write(
            &p,
            "[adapter.ft]\ntype = \"fivetran\"\nkind = \"discovery\"\napi_key = \"k\"\napi_secret = \"s\"\ndestination_id = \"d\"\n\n[adapter.ft.cache]\nbackend = \"tiered\"\nvalkey_url = \"rediss://default:PW_SECRET@valkey:6379/0?db=1&pass=PASS_SECRET\"\nobject_store_url = \"az://c/p/?sv=2024&sig=SIG_SECRET\"\n\n[adapter.ft.circuit_breaker]\nbackend = \"valkey\"\nvalkey_url = \"redis://TOKEN_SECRET@breaker:6379\"\n\n[adapter.default]\ntype = \"duckdb\"\n\n[pipeline.p]\ntype = \"transformation\"\nmodels = \"models/**\"\n\n[pipeline.p.target]\nadapter = \"default\"\n",
        )
        .unwrap();
        let cfg = rocky_core::config::load_rocky_config(&p).unwrap();
        let (snapshot, _) =
            crate::commands::plan::config_snapshot_forms(dir.path(), &cfg, true).unwrap();
        let text = snapshot.to_string();
        assert!(!text.contains("SECRET"), "{text}");
        assert!(!text.contains("blake3"), "{text}");
        assert!(
            text.contains("rediss://default:***@valkey:6379/0?db=1&***=***"),
            "{text}"
        );
    }

    #[test]
    fn config_identity_captures_routing_but_not_credentials() {
        fn cfg(body: &str) -> rocky_core::config::RockyConfig {
            let dir = tempfile::tempdir().unwrap();
            let p = dir.path().join("rocky.toml");
            std::fs::write(&p, body).unwrap();
            rocky_core::config::load_rocky_config(&p).unwrap()
        }
        let base = |path: &str, tok: &str| {
            format!(
                "[adapter]\ntype = \"databricks\"\nhost = \"h.example.com\"\nhttp_path = \"{path}\"\ntoken = \"{tok}\"\n\n[pipeline.p]\ntype = \"transformation\"\nmodels = \"models/**\"\n\n[pipeline.p.target]\nadapter = \"default\"\n"
            )
        };
        let id_a = super::config_policy_identity(&cfg(&base("/sql/1", "SECRET_A")));
        // A rotated CREDENTIAL (token, a RedactedString) must NOT change the
        // identity — it serializes to "***".
        assert_eq!(
            id_a,
            super::config_policy_identity(&cfg(&base("/sql/1", "SECRET_B"))),
            "a rotated credential must not change the routing identity (no spurious refuse)"
        );
        // The identity must NOT leak the secret.
        assert!(
            !id_a.contains("SECRET_A"),
            "the identity must redact credentials"
        );
        // A ROUTING change (http_path — where statements are sent) MUST change it.
        assert_ne!(
            id_a,
            super::config_policy_identity(&cfg(&base("/sql/2", "SECRET_A"))),
            "a routing change (http_path) must change the identity"
        );

        // A DuckDB `path` swap (a different physical DB file) MUST change it.
        let duck = |path: &str| {
            format!(
                "[adapter]\ntype = \"duckdb\"\npath = \"{path}\"\n\n[pipeline.p]\ntype = \"transformation\"\nmodels = \"models/**\"\n\n[pipeline.p.target]\nadapter = \"default\"\n"
            )
        };
        assert_ne!(
            super::config_policy_identity(&cfg(&duck("a.duckdb"))),
            super::config_policy_identity(&cfg(&duck("b.duckdb"))),
            "a DuckDB path swap writes a different physical DB — must change the identity"
        );
        // An adapter-type swap MUST change it, and it flows into the fingerprint.
        let snow = super::config_policy_identity(&cfg(
            "[adapter]\ntype = \"snowflake\"\naccount = \"x\"\n\n[pipeline.p]\ntype = \"transformation\"\nmodels = \"models/**\"\n\n[pipeline.p.target]\nadapter = \"default\"\n",
        ));
        let models: Vec<rocky_core::models::Model> = Vec::new();
        let extras = super::ExecutionExtras::default();
        assert_ne!(
            super::execution_ir_fingerprint(&models, &id_a, "", "", &extras),
            super::execution_ir_fingerprint(&models, &snow, "", "", &extras),
            "the routing identity must change the execution fingerprint"
        );

        // Governance policy (mask) must NOT leak into the ROUTING identity
        // (finding #5): the routing gate is env-free and must not refuse on a
        // governance edit. A `[mask]` change leaves `config_policy_identity`
        // unchanged — governance lives in `governance_policy_identity` instead.
        let masked = |strategy: &str| {
            format!(
                "[adapter]\ntype = \"duckdb\"\npath = \"a.duckdb\"\n\n[mask]\npii = \"{strategy}\"\n\n[pipeline.p]\ntype = \"transformation\"\nmodels = \"models/**\"\n\n[pipeline.p.target]\nadapter = \"default\"\n"
            )
        };
        assert_eq!(
            super::config_policy_identity(&cfg(&masked("hash"))),
            super::config_policy_identity(&cfg(&masked("redact"))),
            "a [mask] change must NOT touch the routing identity (routing-only)"
        );
    }

    /// 🔴 #5/#6/#2/#4a (governance identity): the env-resolved governance
    /// identity moves on a mutation-driving change (mask strategy, role
    /// permission, `[cache.schemas]` toggle) but NOT on advisory
    /// `[classifications].allow_unmasked` — including an env-var-templated value
    /// that resolves differently across processes (the false-refuse #5 fixes).
    #[test]
    fn governance_identity_binds_mutation_not_advisory() {
        fn cfg(body: &str) -> rocky_core::config::RockyConfig {
            let dir = tempfile::tempdir().unwrap();
            let p = dir.path().join("rocky.toml");
            std::fs::write(&p, body).unwrap();
            rocky_core::config::load_rocky_config(&p).unwrap()
        }
        let gid = |c: &rocky_core::config::RockyConfig| super::governance_policy_identity(c);
        let base = "[adapter]\ntype = \"duckdb\"\npath = \"a.duckdb\"\n\n[pipeline.p]\ntype = \"transformation\"\nmodels = \"models/**\"\n\n[pipeline.p.target]\nadapter = \"default\"\n";

        // The mask is NOT in the governance identity anymore (it is model-
        // dependent → `ExecutionExtras::effective_masks`, finding C). A `[mask]`
        // change must NOT move the model-independent governance identity.
        assert_eq!(
            gid(&cfg(&format!("{base}\n[mask]\npii = \"hash\"\n"))),
            gid(&cfg(&format!("{base}\n[mask]\npii = \"redact\"\n"))),
            "the mask must not be in the model-independent governance identity (C)"
        );

        // #2 role permission change (SELECT → MANAGE) → identity moves.
        let role = |perm: &str| format!("{base}\n[role.analyst]\npermissions = [\"{perm}\"]\n");
        assert_ne!(
            gid(&cfg(&role("SELECT"))),
            gid(&cfg(&role("MANAGE"))),
            "a role permission change must move the governance identity (#2)"
        );

        // 🔴 D (over-binding roles): reordering `inherits` that yields the SAME
        // flattened permissions must NOT move the identity (GRANTs depend only on
        // the flattened set; inherits is logging-only).
        let two_parents = format!(
            "{base}\n[role.a]\npermissions = [\"SELECT\"]\n\n[role.b]\npermissions = [\"MODIFY\"]\n\n[role.c]\ninherits = [{}]\n",
            "\"a\", \"b\""
        );
        let reordered = format!(
            "{base}\n[role.a]\npermissions = [\"SELECT\"]\n\n[role.b]\npermissions = [\"MODIFY\"]\n\n[role.c]\ninherits = [{}]\n",
            "\"b\", \"a\""
        );
        assert_eq!(
            gid(&cfg(&two_parents)),
            gid(&cfg(&reordered)),
            "reordering equivalent inherits must NOT move the governance identity (D)"
        );

        // #4a [cache.schemas] toggle → identity moves (changes whether apply
        // resolves concrete typed_columns vs Unknown).
        assert_ne!(
            gid(&cfg(&format!("{base}\n[cache.schemas]\nenabled = true\n"))),
            gid(&cfg(&format!("{base}\n[cache.schemas]\nenabled = false\n"))),
            "a [cache.schemas] toggle must move the governance identity (#4a)"
        );

        // 🔴 #5 (the false-refuse this fixes): advisory `allow_unmasked` — even
        // with an env-var-templated value resolving DIFFERENTLY across processes
        // — must NOT move the identity (it drives no warehouse action). Simulate
        // the two processes by setting the env var to different values.
        // SAFETY: single-threaded test; restore after.
        unsafe { std::env::set_var("ROCKY_TEST_TAG_5", "internal") };
        let a = gid(&cfg(&format!(
            "{base}\n[classifications]\nallow_unmasked = [\"${{ROCKY_TEST_TAG_5:-internal}}\"]\n"
        )));
        unsafe { std::env::set_var("ROCKY_TEST_TAG_5", "public") };
        let b = gid(&cfg(&format!(
            "{base}\n[classifications]\nallow_unmasked = [\"${{ROCKY_TEST_TAG_5:-internal}}\"]\n"
        )));
        unsafe { std::env::remove_var("ROCKY_TEST_TAG_5") };
        assert_eq!(
            a, b,
            "advisory classifications must NOT move the governance identity — \
             an env-var-templated allow_unmasked would otherwise false-refuse (#5)"
        );
    }

    /// 🔴 #7 (fail-closed on fingerprint-production failure): a NEW governed
    /// plan (`require`) whose fingerprint is missing REFUSES; a genuinely-legacy
    /// plan (`!require`, no fingerprint) is allowed; a live mismatch refuses.
    #[test]
    fn exec_fingerprint_gate_fail_closed_semantics() {
        let m: Vec<rocky_core::models::Model> = Vec::new();
        let extras = super::ExecutionExtras::default();
        let expected = super::execution_ir_fingerprint(&m, "c", "g", "", &extras).unwrap();
        // Genuinely-legacy (no fingerprint, not required) → allowed.
        super::ExecFingerprintGate {
            reviewed_first_run_fills: Default::default(),
            expected: None,
            config_identity: "c".to_string(),
            governance_identity: "g".to_string(),
            exec_control_identity: String::new(),
            resolved_mask: std::collections::BTreeMap::new(),
            described_source_schemas: Default::default(),
            reviewed_source_schemas: None,
            plan_id: "p".to_string(),
            require: false,
        }
        .verify(&m, &extras)
        .expect("a legacy plan without a fingerprint is allowed through");
        // NEW plan whose fingerprint could not be produced (required) → REFUSE.
        let err = super::ExecFingerprintGate {
            reviewed_first_run_fills: Default::default(),
            expected: None,
            config_identity: "c".to_string(),
            governance_identity: "g".to_string(),
            exec_control_identity: String::new(),
            resolved_mask: std::collections::BTreeMap::new(),
            described_source_schemas: Default::default(),
            reviewed_source_schemas: None,
            plan_id: "p".to_string(),
            require: true,
        }
        .verify(&m, &extras)
        .expect_err("a governed plan with no fingerprint must refuse (#7)");
        assert!(err.to_string().contains("could not be produced"), "{err}");
        // Matching → ok; live mismatch → refuse.
        super::ExecFingerprintGate {
            reviewed_first_run_fills: Default::default(),
            expected: Some(expected.clone()),
            config_identity: "c".to_string(),
            governance_identity: "g".to_string(),
            exec_control_identity: String::new(),
            resolved_mask: std::collections::BTreeMap::new(),
            described_source_schemas: Default::default(),
            reviewed_source_schemas: None,
            plan_id: "p".to_string(),
            require: true,
        }
        .verify(&m, &extras)
        .expect("a matching fingerprint applies");
        assert!(
            super::ExecFingerprintGate {
                reviewed_first_run_fills: Default::default(),
                expected: Some(expected.clone()),
                config_identity: "DIFFERENT".to_string(),
                governance_identity: "g".to_string(),
                exec_control_identity: String::new(),
                resolved_mask: std::collections::BTreeMap::new(),
                described_source_schemas: Default::default(),
                reviewed_source_schemas: None,
                plan_id: "p".to_string(),
                require: true,
            }
            .verify(&m, &extras)
            .is_err(),
            "a config-identity change must refuse"
        );
        // A GOVERNANCE-identity change must refuse too (mask / roles / cache).
        assert!(
            super::ExecFingerprintGate {
                reviewed_first_run_fills: Default::default(),
                expected: Some(expected),
                config_identity: "c".to_string(),
                governance_identity: "DIFFERENT".to_string(),
                exec_control_identity: String::new(),
                resolved_mask: std::collections::BTreeMap::new(),
                described_source_schemas: Default::default(),
                reviewed_source_schemas: None,
                plan_id: "p".to_string(),
                require: true,
            }
            .verify(&m, &extras)
            .is_err(),
            "a governance-identity change must refuse"
        );
        // #1095: an EXECUTION-CONTROL identity change (skip/reuse/resilience or a
        // governed hook) must refuse too — bound into the fingerprint alongside
        // routing/governance.
        let expected_ec = super::execution_ir_fingerprint(&m, "c", "g", "", &extras).unwrap();
        assert!(
            super::ExecFingerprintGate {
                reviewed_first_run_fills: Default::default(),
                expected: Some(expected_ec),
                config_identity: "c".to_string(),
                governance_identity: "g".to_string(),
                exec_control_identity: "DIFFERENT".to_string(),
                resolved_mask: std::collections::BTreeMap::new(),
                described_source_schemas: Default::default(),
                reviewed_source_schemas: None,
                plan_id: "p".to_string(),
                require: true,
            }
            .verify(&m, &extras)
            .is_err(),
            "an execution-control identity change must refuse (#1095)"
        );
    }

    /// #1095(a) closure: [`execution_control_identity`] binds `[run]`/`[reuse]`/
    /// `[resilience]`, so a post-plan edit to any of them moves the identity (→ the
    /// governed apply refuses at the choke-point), while an UNCHANGED project is
    /// byte-stable (no false-refuse). Hooks are enforced by REFUSAL (#1095(c)) —
    /// see `run::refuse_governed_side_effects` — not bound here.
    #[test]
    fn execution_control_identity_binds_run_reuse_resilience() {
        let dir = tempfile::tempdir().unwrap();
        let load = |body: &str| -> rocky_core::config::RockyConfig {
            let p = dir.path().join("rocky.toml");
            std::fs::write(&p, body).unwrap();
            rocky_core::config::load_rocky_config(&p).unwrap()
        };
        let base_toml = "[adapter]\ntype = \"duckdb\"\npath = \"x.duckdb\"\n\n\
            [pipeline.p]\ntype = \"transformation\"\nmodels = \"models/**\"\n\n\
            [pipeline.p.target]\nadapter = \"default\"\n\n\
            [run]\nskip_unchanged = false\n";
        let base = super::execution_control_identity(&load(base_toml));

        // Unchanged config → byte-stable (no false-refuse).
        assert_eq!(
            base,
            super::execution_control_identity(&load(base_toml)),
            "an unchanged project must produce a stable execution-control identity"
        );

        // (a) `[run].skip_unchanged` flip → moves (it arms the post-fingerprint
        // skip gate, so a reviewed-to-build plan could otherwise become a no-op).
        let skip = base_toml.replace("skip_unchanged = false", "skip_unchanged = true");
        assert_ne!(
            base,
            super::execution_control_identity(&load(&skip)),
            "a [run].skip_unchanged flip must move the identity"
        );

        // (b) `[reuse]` toggle → moves.
        let reuse = format!("{base_toml}\n[reuse]\nenabled = true\n");
        assert_ne!(
            base,
            super::execution_control_identity(&load(&reuse)),
            "a [reuse] toggle must move the identity"
        );

        // (c) `[resilience]` change → moves.
        let resil = format!("{base_toml}\n[resilience]\ntransient_max_retries = 9\n");
        assert_ne!(
            base,
            super::execution_control_identity(&load(&resil)),
            "a [resilience] change must move the identity"
        );
    }

    /// 🔴 #4/#5 (pre-mutation routing gate): `verify_routing_identity` refuses a
    /// routing change BEFORE any mutation, allows an unchanged/credential-only
    /// config, refuses a required-but-missing identity (#7), and skips for a
    /// genuinely-legacy plan.
    #[test]
    fn verify_routing_identity_semantics() -> anyhow::Result<()> {
        fn cfg(dir: &Path, path: &str) -> rocky_core::config::RockyConfig {
            let p = dir.join("rocky.toml");
            std::fs::write(
                &p,
                format!("[adapter]\ntype = \"duckdb\"\npath = \"{path}\"\n\n[pipeline.p]\ntype = \"transformation\"\nmodels = \"models/**\"\n\n[pipeline.p.target]\nadapter = \"default\"\n"),
            )
            .unwrap();
            rocky_core::config::load_rocky_config(&p).unwrap()
        }
        let dir = tempfile::tempdir()?;
        let cfg_a = cfg(dir.path(), "a.duckdb");
        let cfg_b = cfg(dir.path(), "b.duckdb");
        let config_path = dir.path().join("rocky.toml");
        let mk = |expected: Option<String>, require: bool| super::GovernedRunContext {
            reviewed_first_run_fills: Default::default(),
            principal: PolicyPrincipal::Agent,
            actor: rocky_core::config::PrincipalRef::unnamed(),
            plan_id: "plan_x",
            root: dir.path(),
            config_path: &config_path,
            expected_ir_fingerprint: None,
            expected_config_identity: expected,
            require_fingerprint: require,
            described_source_schemas: Default::default(),
            reviewed_source_schemas: None,
            expects_models: true,
            replication_verify_after: Mutex::new(BTreeSet::new()),
        };
        let authorized = super::config_policy_identity(&cfg_a);
        // Unchanged routing → proceeds.
        mk(Some(authorized.clone()), true)
            .verify_routing_identity(&cfg_a)
            .expect("unchanged routing must not refuse");
        // Routing change (path a→b) → REFUSE before any mutation.
        let err = mk(Some(authorized), true)
            .verify_routing_identity(&cfg_b)
            .expect_err("a routing change must refuse");
        assert!(err.to_string().contains("routing config"), "{err}");
        // Required but missing identity (#7) → refuse.
        assert!(mk(None, true).verify_routing_identity(&cfg_a).is_err());
        // Genuinely-legacy (not required, no identity) → allowed.
        mk(None, false)
            .verify_routing_identity(&cfg_a)
            .expect("a legacy plan skips the routing check");
        Ok(())
    }

    /// 🔴 #2 (snapshot preflight): a MODEL-EXECUTING governed plan must carry the
    /// v2 reviewed source-schema snapshot BEFORE any mutation. A NEW
    /// (`require_fingerprint`, i.e. version >= 1) plan with `None` snapshot — a v1
    /// plan or a v2 capture failure — is REFUSED (re-plan at v2); a `Some`
    /// (authoritative even empty) plan proceeds; a genuinely-legacy (v0) plan and
    /// a human apply are exempt.
    /// 🔴 #1 (execution-shape carve-out): `is_replication_only` — the SAFE
    /// negative that gates the snapshot preflight + policy selection — must be
    /// `true` ONLY for a replication pipeline with no `--all`/`--models`/`--model`.
    /// The **non-negotiable under-gate guard**: a TRANSFORMATION pipeline is NEVER
    /// replication-only (it runs models via `run_local`), so it stays STRICT (full
    /// policy gating + snapshot required) — the carve-out cannot become a policy
    /// bypass. A resolution failure is also strict (`false`).
    #[test]
    fn is_replication_only_is_a_safe_carve_out() {
        fn cfg(pipeline_type: &str) -> rocky_core::config::RockyConfig {
            let dir = tempfile::tempdir().unwrap();
            let p = dir.path().join("rocky.toml");
            // A replication target carries `catalog_template`/`schema_template`; a
            // transformation target does not — so the two pipeline kinds need
            // structurally different TOML.
            let body = if pipeline_type == "replication" {
                "[pipeline.p]\ntype = \"replication\"\nstrategy = \"full_refresh\"\n\n[pipeline.p.source.schema_pattern]\nprefix = \"raw__\"\nseparator = \"__\"\ncomponents = [\"source\"]\n\n[pipeline.p.target]\nadapter = \"default\"\ncatalog_template = \"c\"\nschema_template = \"s__{source}\"\n"
            } else {
                "[pipeline.p]\ntype = \"transformation\"\nmodels = \"models/**\"\n\n[pipeline.p.target]\nadapter = \"default\"\n"
            };
            std::fs::write(
                &p,
                format!("[adapter]\ntype = \"duckdb\"\npath = \"a.duckdb\"\n\n{body}"),
            )
            .unwrap();
            rocky_core::config::load_rocky_config(&p).unwrap()
        }
        let plan = |run_all: bool, models_dir: Option<&str>, model: Option<&str>| {
            let mut rp = minimal_run_plan();
            rp.pipeline = Some("p".to_string());
            rp.run_all = run_all;
            rp.models_dir = models_dir.map(str::to_string);
            rp.model = model.map(str::to_string);
            rp
        };
        // Replication + no flags → replication-only (carve out preflight + policy).
        assert!(super::is_replication_only(
            &cfg("replication"),
            &plan(false, None, None)
        ));
        // TRANSFORMATION + no flags → NOT replication-only → STRICT (the under-gate
        // guard: a transformation plan keeps full policy gating + snapshot).
        assert!(!super::is_replication_only(
            &cfg("transformation"),
            &plan(false, None, None)
        ));
        // Replication + any execution flag → NOT replication-only (it runs models).
        assert!(!super::is_replication_only(
            &cfg("replication"),
            &plan(true, None, None)
        ));
        assert!(!super::is_replication_only(
            &cfg("replication"),
            &plan(false, Some("m"), None)
        ));
        assert!(!super::is_replication_only(
            &cfg("replication"),
            &plan(false, None, Some("a"))
        ));
    }

    /// #3058: a `--dag` plan runs no compiled model only while the apply's
    /// config holds no transformation pipeline. One added after the plan was
    /// made turns the carve-out off, so its models are compiled and gated.
    #[test]
    fn dag_runs_no_models_only_without_a_transformation_pipeline() {
        fn cfg(with_transformation: bool) -> rocky_core::config::RockyConfig {
            let dir = tempfile::tempdir().unwrap();
            let p = dir.path().join("rocky.toml");
            let replication = "[pipeline.r]\ntype = \"replication\"\nstrategy = \"full_refresh\"\n\n[pipeline.r.source.schema_pattern]\nprefix = \"raw__\"\nseparator = \"__\"\ncomponents = [\"source\"]\n\n[pipeline.r.target]\nadapter = \"default\"\ncatalog_template = \"c\"\nschema_template = \"s__{source}\"\n";
            let transformation = if with_transformation {
                "\n[pipeline.t]\ntype = \"transformation\"\nmodels = \"models/**\"\n\n[pipeline.t.target]\nadapter = \"default\"\n"
            } else {
                ""
            };
            std::fs::write(
                &p,
                format!(
                    "[adapter]\ntype = \"duckdb\"\npath = \"a.duckdb\"\n\n{replication}{transformation}"
                ),
            )
            .unwrap();
            rocky_core::config::load_rocky_config(&p).unwrap()
        }
        let plan = |dag: bool| {
            let mut rp = minimal_run_plan();
            rp.dag = dag;
            rp
        };
        assert!(super::dag_runs_no_models(&cfg(false), &plan(true)));
        // A transformation pipeline: its models run, so they are gated.
        assert!(!super::dag_runs_no_models(&cfg(true), &plan(true)));
        // Not a `--dag` plan: the other carve-outs decide.
        assert!(!super::dag_runs_no_models(&cfg(false), &plan(false)));
    }

    #[test]
    fn preflight_snapshot_semantics() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let config_path = dir.path().join("rocky.toml");
        let mk = |require: bool,
                  snapshot: Option<
            std::collections::BTreeMap<String, Vec<rocky_ir::types::TypedColumn>>,
        >| super::GovernedRunContext {
            reviewed_first_run_fills: Default::default(),
            principal: PolicyPrincipal::Agent,
            actor: rocky_core::config::PrincipalRef::unnamed(),
            plan_id: "p",
            root: dir.path(),
            config_path: &config_path,
            expected_ir_fingerprint: None,
            expected_config_identity: None,
            require_fingerprint: require,
            described_source_schemas: Default::default(),
            reviewed_source_schemas: snapshot,
            expects_models: true,
            replication_verify_after: Mutex::new(BTreeSet::new()),
        };
        // MODEL-EXECUTING (executes_models = true):
        // v1 / v2-capture-failure (require, None) → REFUSE.
        let v1 = mk(true, None);
        let err = super::preflight_snapshot(Some(&v1), "p", true)
            .expect_err("a required model-executing plan with no snapshot must refuse (#2)");
        assert!(
            err.to_string()
                .contains("no reviewed source-schema snapshot"),
            "{err}"
        );
        // v2 (require, Some authoritative even empty) → OK.
        let v2 = mk(true, Some(std::collections::BTreeMap::new()));
        super::preflight_snapshot(Some(&v2), "p", true)
            .expect("a v2 plan with a snapshot proceeds");
        // Genuinely-legacy v0 (not required) → exempt.
        super::preflight_snapshot(Some(&mk(false, None)), "p", true)
            .expect("a legacy v0 plan is exempt");
        // Human apply (no governed context) → exempt.
        super::preflight_snapshot(None, "p", true).expect("a human apply is exempt");
        // 🔴 #1 regression: a REPLICATION-ONLY plan (executes_models = false)
        // executes no models → NOT refused, for BOTH a v1/require plan with a
        // missing snapshot AND a v2 plan carrying one. The snapshot requirement
        // only ever applies to a model-executing plan.
        super::preflight_snapshot(Some(&v1), "p", false)
            .expect("a v1 replication-only (no-model) plan must NOT be refused (#1)");
        super::preflight_snapshot(Some(&v2), "p", false)
            .expect("a v2 replication-only (no-model) plan must NOT be refused (#1)");
        Ok(())
    }

    /// A replication target that shares a compiled model's NAME is still a
    /// target. The gate matches it against that model's policy attributes
    /// (the plane's standing rule, unchanged here), but the row it records
    /// must not name the model as a graph key: the review queue would offer
    /// to sample it, and the unrelated compiled model is what would be read
    /// (#1815, review round two). Restoring `attrs_map.contains_key` as the
    /// whole test, without the caller's word, makes this fail.
    #[test]
    fn a_replication_target_named_like_a_model_records_no_model_key() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        // No rules: the default agent posture is `require_review`.
        let config = write_config(dir.path(), "")?;
        let models = dir.path().join("models");
        std::fs::create_dir_all(&models)?;
        std::fs::write(models.join("orders.sql"), "SELECT id FROM source.raw.t")?;
        std::fs::write(
            models.join("orders.toml"),
            "name = \"orders\"\n\n[strategy]\ntype = \"full_refresh\"\n\n\
             [target]\ncatalog = \"c\"\nschema = \"s\"\ntable = \"orders\"\n",
        )?;
        let state = dir.path().join("state.redb");
        let ledger = StateStore::open(&state)?;
        let ctx = super::GovernedRunContext {
            reviewed_first_run_fills: Default::default(),
            principal: PolicyPrincipal::Agent,
            actor: rocky_core::config::PrincipalRef::unnamed(),
            plan_id: "plan_x",
            root: dir.path(),
            config_path: &config,
            expected_ir_fingerprint: None,
            expected_config_identity: None,
            require_fingerprint: false,
            described_source_schemas: Default::default(),
            reviewed_source_schemas: None,
            expects_models: true,
            replication_verify_after: Mutex::new(BTreeSet::new()),
        };
        let loaded_cfg = rocky_core::config::load_rocky_config(&config)?;
        let targets: BTreeSet<String> = ["orders".to_string()].into_iter().collect();
        // The verdict is the plane's business; this test is about the row.
        let _ = ctx.gate_replication_targets(&targets, &ledger, &loaded_cfg, &[], &mut Vec::new());

        let rows = ledger.list_policy_decisions()?;
        let row = rows
            .iter()
            .find(|r| r.plan_id == "plan_x" && r.model == "orders")
            .expect("the target's decision row");
        assert_eq!(row.effect, rocky_core::config::PolicyEffect::RequireReview);
        assert!(
            row.models.is_empty(),
            "a target is not a model, even one named like a model: {:?}",
            row.models
        );
        Ok(())
    }

    /// 🔴 D regression: the discovered replication target set is gated. An
    /// agent replication under `deny agent apply { any }` must be refused before
    /// any table materializes. Pre-fix the replication set was never
    /// policy-evaluated.
    #[test]
    fn replication_gate_denies_agent_under_deny_rule() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let config = write_config(
            dir.path(),
            r#"
[[policy.rules]]
principal = "agent"
capability = "apply"
scope = { any = true }
effect = "deny"
"#,
        )?;
        let state = dir.path().join("state.redb");
        let ledger = StateStore::open(&state)?;
        let ctx = super::GovernedRunContext {
            reviewed_first_run_fills: Default::default(),
            principal: PolicyPrincipal::Agent,
            actor: rocky_core::config::PrincipalRef::unnamed(),
            plan_id: "plan_x",
            root: dir.path(),
            config_path: &config,
            expected_ir_fingerprint: None,
            expected_config_identity: None,
            require_fingerprint: false,
            described_source_schemas: Default::default(),
            reviewed_source_schemas: None,
            expects_models: true,
            replication_verify_after: Mutex::new(BTreeSet::new()),
        };
        let loaded_cfg = rocky_core::config::load_rocky_config(&config)?;
        let targets: BTreeSet<String> = ["raw_orders".to_string()].into_iter().collect();
        let err = ctx
            .gate_replication_targets(&targets, &ledger, &loaded_cfg, &[], &mut Vec::new())
            .expect_err("an agent replication under a deny rule must be refused");
        assert!(err.to_string().contains("DENIES"), "got: {err}");

        // An empty target set is a no-op (nothing executes).
        ctx.gate_replication_targets(&BTreeSet::new(), &ledger, &loaded_cfg, &[], &mut Vec::new())
            .expect("no targets ⇒ nothing to gate");
        Ok(())
    }

    /// 🔴 Reentrancy regression: the replication gate runs while `run` already
    /// holds a live write handle on the state store. It must read/record
    /// through that held handle, NOT re-open — a re-open collides in-process,
    /// marks the snapshot unreadable, and the fail-closed D3 floor would then
    /// spuriously DENY every agent replication even under `allow`. This test
    /// holds a live handle (as `run` does) and asserts the held-handle gate
    /// allows, while contrasting the re-open path which spuriously denies.
    #[test]
    fn replication_gate_reads_through_held_handle_no_spurious_deny() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        // A benign `allow agent apply { any }` — the gate must NOT deny.
        let config = write_config(
            dir.path(),
            r#"
[[policy.rules]]
principal = "agent"
capability = "apply"
scope = { any = true }
effect = "allow"
"#,
        )?;
        let state = dir.path().join("state.redb");
        // Simulate `run` holding a live write handle for the whole invocation.
        let held = StateStore::open(&state)?;
        let ctx = super::GovernedRunContext {
            reviewed_first_run_fills: Default::default(),
            principal: PolicyPrincipal::Agent,
            actor: rocky_core::config::PrincipalRef::unnamed(),
            plan_id: "plan_x",
            root: dir.path(),
            config_path: &config,
            expected_ir_fingerprint: None,
            expected_config_identity: None,
            require_fingerprint: false,
            described_source_schemas: Default::default(),
            reviewed_source_schemas: None,
            expects_models: true,
            replication_verify_after: Mutex::new(BTreeSet::new()),
        };
        let loaded_cfg = rocky_core::config::load_rocky_config(&config)?;
        let targets: BTreeSet<String> = ["raw_orders".to_string()].into_iter().collect();

        // Through the held handle → reads fine → allow (no spurious deny).
        ctx.gate_replication_targets(&targets, &held, &loaded_cfg, &[], &mut Vec::new())
            .expect(
                "the replication gate must read through the held handle and not spuriously deny \
                 under an `allow` rule",
            );

        // Contrast: the re-open path (evaluate_apply_policy via state_path)
        // DOES fail closed while the handle is held — which is exactly why the
        // gate uses the held-handle variant instead.
        let touched: BTreeMap<String, PolicyCapability> = targets
            .iter()
            .map(|n| (n.clone(), PolicyCapability::Apply))
            .collect();
        let reopen_gate = super::evaluate_apply_policy(
            &config,
            "plan_x",
            PolicyPrincipal::Agent,
            &rocky_core::config::PrincipalRef::unnamed(),
            &touched,
            crate::commands::apply::EmptyTouched::NoOp,
            &dir.path().join("models"),
            &state,
            &[],
        );
        assert!(
            matches!(reopen_gate, PolicyGate::Deny { .. }),
            "the re-open path spuriously denies under a held handle (the reentrancy bug the \
             held-handle variant avoids), got {reopen_gate:?}"
        );
        Ok(())
    }

    /// A project whose `models` glob selects `marts/` only, with `orders`
    /// (layer gold) in `models/raw/`, outside it (#3237).
    fn unselected_model_project(root: &Path, rules: &str) -> anyhow::Result<std::path::PathBuf> {
        let model = |dir: &str, name: &str, tags: &str| -> anyhow::Result<()> {
            let dir = root.join("models").join(dir);
            std::fs::create_dir_all(&dir)?;
            std::fs::write(dir.join(format!("{name}.sql")), "SELECT 1 AS id\n")?;
            std::fs::write(
                dir.join(format!("{name}.toml")),
                format!(
                    "name = \"{name}\"\n[strategy]\ntype = \"full_refresh\"\n\
                     [target]\ncatalog = \"c\"\nschema = \"s\"\ntable = \"{name}\"\n{tags}"
                ),
            )?;
            Ok(())
        };
        model("marts", "report", "")?;
        model("raw", "orders", "[tags]\nlayer = \"gold\"\n")?;
        let config = root.join("rocky.toml");
        std::fs::write(
            &config,
            format!(
                "[adapter]\ntype = \"duckdb\"\n\n\
                 [pipeline.silver]\ntype = \"transformation\"\nmodels = \"models/mart*/**\"\n\
                 [pipeline.silver.target]\nadapter = \"default\"\n\n\
                 [policy]\nversion = 1\n{rules}"
            ),
        )?;
        Ok(config)
    }

    #[test]
    fn replication_gate_reads_models_the_glob_does_not_select() -> anyhow::Result<()> {
        let rule = |scope: &str, effect: &str, extra: &str| {
            format!(
                "[[policy.rules]]\nprincipal = \"agent\"\ncapability = \"apply\"\n\
                 scope = {scope}\neffect = \"{effect}\"\n{extra}"
            )
        };
        let gold = "{ layer = \"gold\" }";
        let allow_all = rule("{ any = true }", "allow", "");
        // (rules, broken file outside the glob, allowed, verify_after)
        let cases: [(String, bool, bool, &[&str]); 6] = [
            // The unselected model's layer matches the deny.
            (
                allow_all.clone() + &rule(gold, "deny", ""),
                false,
                false,
                &[],
            ),
            // Its attributes never loosen the verdict by name alone.
            (
                "default_agent_effect = \"deny\"\n".to_string() + &rule(gold, "allow", ""),
                false,
                false,
                &[],
            ),
            // The checks of both views are owed.
            (
                rule(
                    "{ any = true }",
                    "allow",
                    "verify_after = [\"row_count\"]\n",
                ) + &rule(gold, "allow", "verify_after = [\"freshness\"]\n"),
                false,
                true,
                &["freshness", "row_count"],
            ),
            // A broken file refuses when a rule reads attributes.
            (
                allow_all.clone() + &rule(gold, "deny", ""),
                true,
                false,
                &[],
            ),
            // And not otherwise.
            (allow_all.clone(), true, true, &[]),
            (allow_all.clone(), false, true, &[]),
        ];
        for (index, (rules, broken, allowed, checks)) in cases.into_iter().enumerate() {
            let dir = tempfile::tempdir()?;
            let config = unselected_model_project(dir.path(), &rules)?;
            if broken {
                std::fs::write(dir.path().join("models/raw/wip.sql"), "SELECT 1\n")?;
                std::fs::write(dir.path().join("models/raw/wip.toml"), "not toml [")?;
            }
            let loaded_cfg = rocky_core::config::load_rocky_config(&config)?;
            let ledger = StateStore::open(&dir.path().join("state.redb"))?;
            let ctx = agent_run_context(dir.path(), &config, "plan_x");
            let targets = BTreeSet::from(["orders".to_string()]);
            let verdict =
                ctx.gate_replication_targets(&targets, &ledger, &loaded_cfg, &[], &mut Vec::new());
            assert_eq!(verdict.is_ok(), allowed, "case {index}: {verdict:?}");
            if allowed {
                assert_eq!(ctx.replication_verify_after()?, checks, "case {index}");
            }
        }
        Ok(())
    }

    /// A governed context for `plan_id` over the project at `root`.
    fn agent_run_context<'a>(
        root: &'a Path,
        config: &'a Path,
        plan_id: &'a str,
    ) -> super::GovernedRunContext<'a> {
        super::GovernedRunContext {
            reviewed_first_run_fills: Default::default(),
            principal: PolicyPrincipal::Agent,
            actor: rocky_core::config::PrincipalRef::unnamed(),
            plan_id,
            root,
            config_path: config,
            expected_ir_fingerprint: None,
            expected_config_identity: None,
            require_fingerprint: false,
            described_source_schemas: Default::default(),
            reviewed_source_schemas: None,
            expects_models: true,
            replication_verify_after: Mutex::new(BTreeSet::new()),
        }
    }

    /// A project over `root` with a model for each `(dir, name, layer)` and a
    /// transformation pipeline for each glob, in the order given.
    fn placed_project(
        root: &Path,
        models: &[(&str, &str, &str)],
        globs: &[&str],
        extra: &str,
    ) -> anyhow::Result<std::path::PathBuf> {
        for (dir, name, layer) in models {
            let dir = root.join(dir);
            std::fs::create_dir_all(&dir)?;
            std::fs::write(dir.join(format!("{name}.sql")), "SELECT 1 AS id\n")?;
            std::fs::write(
                dir.join(format!("{name}.toml")),
                format!(
                    "name = \"{name}\"\n[strategy]\ntype = \"full_refresh\"\n\
                     [target]\ncatalog = \"c\"\nschema = \"s\"\ntable = \"{name}\"\n\
                     [tags]\nlayer = \"{layer}\"\n"
                ),
            )?;
        }
        let pipelines: String = globs
            .iter()
            .enumerate()
            .map(|(index, glob)| {
                format!(
                    "[pipeline.t{index}]\ntype = \"transformation\"\nmodels = \"{glob}\"\n\
                     [pipeline.t{index}.target]\nadapter = \"default\"\n"
                )
            })
            .collect();
        let config = root.join("rocky.toml");
        std::fs::write(
            &config,
            format!("[adapter]\ntype = \"duckdb\"\n{pipelines}{extra}"),
        )?;
        Ok(config)
    }

    /// An agent `apply` rule over `scope`, with `extra` lines.
    fn apply_rule(scope: &str, effect: &str, extra: &str) -> String {
        format!(
            "[[policy.rules]]\nprincipal = \"agent\"\ncapability = \"apply\"\n\
             scope = {scope}\neffect = \"{effect}\"\n{extra}"
        )
    }

    /// The apply gate's verdict on `target`, and the checks it then owes.
    fn judge_target(config: &Path, target: &str) -> anyhow::Result<(bool, Vec<String>)> {
        let root = config.parent().unwrap();
        let cfg = rocky_core::config::load_rocky_config(config)?;
        let ledger = StateStore::open(&root.join("state.redb"))?;
        let ctx = agent_run_context(root, config, "plan_x");
        let allowed = ctx
            .gate_replication_targets(
                &BTreeSet::from([target.to_string()]),
                &ledger,
                &cfg,
                &[],
                &mut Vec::new(),
            )
            .is_ok();
        Ok((allowed, ctx.replication_verify_after()?))
    }

    /// The order of two transformation pipelines changes no verdict (#3237).
    #[test]
    fn replication_gate_reads_every_transformation_pipeline() -> anyhow::Result<()> {
        let models: &[_] = &[("one", "report", "silver"), ("two", "orders", "bronze")];
        let bronze = "{ layer = \"bronze\" }";
        for globs in [["one/**", "two/**"], ["two/**", "one/**"]] {
            let dir = tempfile::tempdir()?;
            let rules = format!(
                "[policy]\nversion = 1\n{}{}",
                apply_rule("{ any = true }", "allow", ""),
                apply_rule(bronze, "deny", "")
            );
            let config = placed_project(dir.path(), models, &globs, &rules)?;
            assert!(!judge_target(&config, "orders")?.0, "{globs:?}");
            assert!(judge_target(&config, "other")?.0, "{globs:?}");
        }
        Ok(())
    }

    /// A name two pipelines' models share owes the checks of both rules.
    #[test]
    fn a_table_two_pipelines_name_owes_both_rules_checks() -> anyhow::Result<()> {
        let models: &[_] = &[("one", "orders", "silver"), ("two", "orders", "bronze")];
        for globs in [["one/**", "two/**"], ["two/**", "one/**"]] {
            let dir = tempfile::tempdir()?;
            let rules = format!(
                "[policy]\nversion = 1\n{}{}",
                apply_rule(
                    "{ layer = \"silver\" }",
                    "allow",
                    "verify_after = [\"row_count\"]\n"
                ),
                apply_rule(
                    "{ layer = \"bronze\" }",
                    "allow",
                    "verify_after = [\"freshness\"]\n"
                ),
            );
            let config = placed_project(dir.path(), models, &globs, &rules)?;
            let (allowed, checks) = judge_target(&config, "orders")?;
            assert!(allowed, "{globs:?}");
            assert_eq!(checks, ["freshness", "row_count"], "{globs:?}");
        }
        Ok(())
    }

    /// A target the glob selects, named like a second model outside it: the
    /// gate cannot say whose attributes apply, so an attribute rule refuses.
    #[test]
    fn replication_gate_refuses_a_name_a_second_model_holds_outside_the_glob() -> anyhow::Result<()>
    {
        let models: &[_] = &[
            ("models/marts", "orders", "silver"),
            ("models/raw", "orders", "bronze"),
        ];
        let allow = apply_rule("{ any = true }", "allow", "");
        for (rules, allowed) in [
            (
                allow.clone() + &apply_rule("{ layer = \"bronze\" }", "deny", ""),
                false,
            ),
            (allow.clone(), true),
        ] {
            let dir = tempfile::tempdir()?;
            let config = placed_project(
                dir.path(),
                models,
                &["models/mart*/**"],
                &format!("[policy]\nversion = 1\n{rules}"),
            )?;
            assert_eq!(judge_target(&config, "orders")?.0, allowed, "{rules}");
            // A broken file drops its folder, and the second model with it.
            // That refuses only where a rule reads attributes.
            std::fs::write(dir.path().join("models/raw/bad.sql"), "SELECT 1\n")?;
            std::fs::write(dir.path().join("models/raw/bad.toml"), "not toml [")?;
            assert_eq!(judge_target(&config, "orders")?.0, allowed, "{rules}");
        }
        Ok(())
    }

    /// A `max_downstreams` ceiling counts a reader outside the glob for a
    /// replication target too.
    #[test]
    fn replication_gate_ceiling_counts_readers_outside_the_glob() -> anyhow::Result<()> {
        for reader in [false, true] {
            let dir = tempfile::tempdir()?;
            let rules = format!(
                "[policy]\nversion = 1\ndefault_agent_effect = \"require_review\"\n{}",
                apply_rule(
                    "{ models = [\"orders\"], max_downstreams = 0 }",
                    "allow",
                    ""
                )
            );
            let config = placed_project(
                dir.path(),
                &[("models/marts", "orders", "silver")],
                &["models/mart*/**"],
                &rules,
            )?;
            if reader {
                let raw = dir.path().join("models/raw");
                std::fs::create_dir_all(&raw)?;
                std::fs::write(raw.join("seen.sql"), "SELECT id FROM orders\n")?;
                std::fs::write(
                    raw.join("seen.toml"),
                    "name = \"seen\"\ndepends_on = [\"orders\"]\n\
                     [strategy]\ntype = \"full_refresh\"\n\
                     [target]\ncatalog = \"c\"\nschema = \"s\"\ntable = \"seen\"\n",
                )?;
            }
            assert_eq!(judge_target(&config, "orders")?.0, !reader);
        }
        Ok(())
    }

    /// Pipelines `one` (model `orders`) and `two` (model `report`), in the
    /// order of `globs`, where `report` depends on `dependency`.
    fn dependent_project(
        root: &Path,
        dependency: &str,
        globs: &[&str],
        rules: &str,
    ) -> anyhow::Result<std::path::PathBuf> {
        let models: &[_] = &[("one", "orders", "silver"), ("two", "report", "silver")];
        let config = placed_project(
            root,
            models,
            globs,
            &format!("[policy]\nversion = 1\n{rules}"),
        )?;
        let report = root.join("two/report.toml");
        let text = std::fs::read_to_string(&report)?;
        std::fs::write(&report, format!("depends_on = [\"{dependency}\"]\n{text}"))?;
        Ok(config)
    }

    /// A model that depends on a seed compiles only under `--dag`, and one that
    /// depends on another pipeline's model not with its own glob. A replication
    /// beside it is refused only when a rule reads model attributes, in either
    /// order of the pipelines, on an apply and on a direct run.
    #[test]
    fn a_glob_with_an_outside_dependency_refuses_a_replication_only_on_attributes()
    -> anyhow::Result<()> {
        let names = BTreeSet::from(["raw_table".to_string()]);
        let rule = |principal: &str, capability: &str, scope: &str, effect: &str| {
            format!(
                "[[policy.rules]]\nprincipal = \"{principal}\"\ncapability = \"{capability}\"\n\
                 scope = {scope}\neffect = \"{effect}\"\n"
            )
        };
        for dependency in ["countries", "orders"] {
            for globs in [["one/**", "two/**"], ["two/**", "one/**"]] {
                for (principal, capability) in
                    [("agent", "apply"), ("human", "apply"), ("agent", "run")]
                {
                    for by_layer in [false, true] {
                        let case = format!(
                            "{dependency} {globs:?} {principal} {capability}, by layer {by_layer}"
                        );
                        let mut rules = rule(principal, capability, "{ any = true }", "allow");
                        if by_layer {
                            rules += &rule(principal, capability, "{ layer = \"gold\" }", "deny");
                        }
                        let dir = tempfile::tempdir()?;
                        let config = dependent_project(dir.path(), dependency, &globs, &rules)?;
                        let cfg = rocky_core::config::load_rocky_config(&config)?;
                        let ledger = StateStore::open(&dir.path().join("state.redb"))?;
                        let verdict = if capability == "run" {
                            let gate = crate::commands::run_policy_gate::DirectRunGate::new(
                                PolicyPrincipal::Agent,
                                rocky_core::config::PrincipalRef::unnamed(),
                            );
                            crate::commands::run_policy_gate::enforce_replication_targets(
                                Some(&gate),
                                &cfg,
                                &config,
                                &ledger,
                                "run_x",
                                &names,
                                &BTreeSet::new(),
                                &[],
                                false,
                                &mut Vec::new(),
                            )
                        } else {
                            let mut ctx = agent_run_context(dir.path(), &config, "plan_x");
                            if principal == "human" {
                                ctx.principal = PolicyPrincipal::Human;
                            }
                            ctx.gate_replication_targets(
                                &names,
                                &ledger,
                                &cfg,
                                &[],
                                &mut Vec::new(),
                            )
                        };
                        match verdict {
                            Ok(()) => assert!(!by_layer, "{case}"),
                            Err(e) => {
                                let msg = format!("{e:#}");
                                assert!(
                                    by_layer && msg.contains("scoped by model attributes"),
                                    "{case}: {msg}"
                                );
                            }
                        }
                    }
                }
            }
        }
        Ok(())
    }

    /// A glob that does not compile refuses on such a rule also when its whole
    /// folder compiles, as when its model reads one the glob does not select.
    #[test]
    fn an_unreadable_glob_in_a_readable_folder_refuses_only_on_attributes() -> anyhow::Result<()> {
        let models: &[_] = &[
            ("models/marts", "report", "silver"),
            ("models/raw", "orders", "silver"),
        ];
        let allow = apply_rule("{ any = true }", "allow", "");
        let by_layer = allow.clone() + &apply_rule("{ layer = \"gold\" }", "deny", "");
        for (rules, allowed) in [(allow, true), (by_layer, false)] {
            let dir = tempfile::tempdir()?;
            let config = placed_project(
                dir.path(),
                models,
                &["models/mart*/**"],
                &format!("[policy]\nversion = 1\n{rules}"),
            )?;
            assert!(
                judge_target(&config, "raw_table")?.0,
                "it compiles: {rules}"
            );
            let report = dir.path().join("models/marts/report.toml");
            let text = std::fs::read_to_string(&report)?;
            std::fs::write(&report, format!("depends_on = [\"orders\"]\n{text}"))?;
            assert_eq!(judge_target(&config, "raw_table")?.0, allowed, "{rules}");
        }
        Ok(())
    }

    /// A glob that does not compile can hold a second model of the target's
    /// name, so a `max_downstreams` ceiling cannot trust the other one's count.
    #[test]
    fn replication_gate_ceiling_does_not_trust_a_count_beside_an_unreadable_glob()
    -> anyhow::Result<()> {
        let rules = "default_agent_effect = \"require_review\"\n".to_string()
            + &apply_rule(
                "{ models = [\"orders\"], max_downstreams = 0 }",
                "allow",
                "",
            );
        for globs in [["one/**", "two/**"], ["two/**", "one/**"]] {
            for readable in [true, false] {
                let dir = tempfile::tempdir()?;
                let config = dependent_project(dir.path(), "countries", &globs, &rules)?;
                if readable {
                    let report = dir.path().join("two/report.toml");
                    let text = std::fs::read_to_string(&report)?;
                    std::fs::write(&report, text.replace("\"countries\"", ""))?;
                }
                assert_eq!(
                    judge_target(&config, "orders")?.0,
                    readable,
                    "{globs:?}, readable {readable}"
                );
            }
        }
        Ok(())
    }

    /// A snapshot apply gives its table the attributes of a same-named model
    /// of a transformation pipeline, wherever that pipeline's models are.
    #[tokio::test]
    async fn a_modelless_apply_reads_the_configured_models_directory() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let snapshot = "[pipeline.p]\ntype = \"snapshot\"\nunique_key = [\"id\"]\n\
             updated_at = \"updated_at\"\n\
             [pipeline.p.source]\ncatalog = \"c\"\nschema = \"s\"\ntable = \"src\"\n\
             [pipeline.p.target]\ncatalog = \"c\"\nschema = \"h\"\ntable = \"hist\"\n";
        let rules = format!(
            "[policy]\nversion = 1\ndefault_agent_effect = \"allow\"\n{}",
            apply_rule("{ layer = \"bronze\" }", "deny", "")
        );
        let config = placed_project(
            dir.path(),
            &[("warehouse", "hist", "bronze")],
            &["warehouse/**"],
            &format!("{snapshot}{rules}"),
        )?;
        let mut rp = minimal_run_plan();
        rp.pipeline = Some("p".to_string());
        rp.models = Vec::new();
        rp.execution_layers = Vec::new();
        let plan_id = write_plan(dir.path(), PlanKind::Run, &rp)?;
        let err = super::run_apply_run_plan(
            dir.path(),
            &config,
            &plan_id,
            &dir.path().join("state.redb"),
            PolicyPrincipal::Agent,
            &rocky_core::config::PrincipalRef::unnamed(),
            true,
            crate::commands::apply::ApplyTests::FromConfig,
        )
        .await
        .expect_err("the bronze model's deny covers the snapshot table");
        assert!(format!("{err:#}").contains("policy DENIES"), "{err:#}");
        Ok(())
    }

    const HIST_SNAPSHOT: &str = "[pipeline.p]\ntype = \"snapshot\"\nunique_key = [\"id\"]\n\
         updated_at = \"updated_at\"\n\
         [pipeline.p.source]\ncatalog = \"c\"\nschema = \"s\"\ntable = \"src\"\n\
         [pipeline.p.target]\ncatalog = \"c\"\nschema = \"h\"\ntable = \"hist\"\n";

    /// The error of an agent's apply of the snapshot, which has no source
    /// table, so it fails past the gate too.
    async fn apply_hist_snapshot(
        root: &Path,
        config: &Path,
        models_dir: Option<&str>,
    ) -> anyhow::Result<String> {
        let mut rp = minimal_run_plan();
        rp.pipeline = Some("p".to_string());
        rp.models = Vec::new();
        rp.execution_layers = Vec::new();
        rp.models_dir = models_dir.map(Into::into);
        let plan_id = write_plan(root, PlanKind::Run, &rp)?;
        let outcome = super::run_apply_run_plan(
            root,
            config,
            &plan_id,
            &root.join("state.redb"),
            PolicyPrincipal::Agent,
            &rocky_core::config::PrincipalRef::unnamed(),
            true,
            crate::commands::apply::ApplyTests::FromConfig,
        )
        .await;
        Ok(match outcome {
            Ok(_) => String::new(),
            Err(err) => format!("{err:#}"),
        })
    }

    /// A model no glob selects does not loosen a snapshot's verdict by name.
    #[tokio::test]
    async fn an_unselected_model_does_not_loosen_a_modelless_apply() -> anyhow::Result<()> {
        for (model_dir, review) in [("warehouse/raw", true), ("warehouse/marts", false)] {
            let dir = tempfile::tempdir()?;
            let rules = format!(
                "[policy]\nversion = 1\ndefault_agent_effect = \"require_review\"\n{}",
                apply_rule("{ layer = \"bronze\" }", "allow", "")
            );
            let config = placed_project(
                dir.path(),
                &[(model_dir, "hist", "bronze")],
                &["warehouse/mart*/**"],
                &format!("{HIST_SNAPSHOT}{rules}"),
            )?;
            let err = apply_hist_snapshot(dir.path(), &config, None).await?;
            assert_eq!(
                err.contains("requires human review"),
                review,
                "{model_dir}: {err}"
            );
        }
        Ok(())
    }

    /// The `--models` folder of a snapshot plan adds its models' attributes.
    #[tokio::test]
    async fn a_modelless_apply_reads_the_plans_models_folder() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let rules = format!(
            "[policy]\nversion = 1\ndefault_agent_effect = \"allow\"\n{}",
            apply_rule("{ layer = \"bronze\" }", "deny", "")
        );
        let config = placed_project(
            dir.path(),
            &[("other", "hist", "bronze")],
            &["warehouse/**"],
            &format!("{HIST_SNAPSHOT}{rules}"),
        )?;
        let err = apply_hist_snapshot(dir.path(), &config, Some("other")).await?;
        assert!(err.contains("policy DENIES"), "{err}");
        Ok(())
    }

    /// A snapshot table that models of two pipelines are named like owes the
    /// checks of both rules, in its own apply and in a `--dag` one.
    #[test]
    fn a_modelless_table_owes_the_checks_of_every_pipelines_rule() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let root = dir.path();
        let rule = |layer: &str, check: &str| {
            apply_rule(
                &format!("{{ layer = \"{layer}\" }}"),
                "allow",
                &format!("verify_after = [\"{check}\"]\n"),
            )
        };
        let config = placed_project(
            root,
            &[
                ("one", "hist", "silver"),
                ("two", "hist", "bronze"),
                ("one", "m_one", "other"),
                ("two", "m_two", "other"),
            ],
            // A graph cannot hold two models of one name, so no glob selects
            // `hist`.
            &["one/m*", "two/m*"],
            &format!(
                "{HIST_SNAPSHOT}[policy]\nversion = 1\n{}{}",
                rule("silver", "row_count"),
                rule("bronze", "freshness")
            ),
        )?;
        let cfg = rocky_core::config::load_rocky_config(&config)?;
        let dialects = super::super::compile::target_dialects(Some(&cfg), &config);
        for dag in [false, true] {
            let run_plan = RunPlan {
                dag,
                pipeline: (!dag).then(|| "p".to_string()),
                models: Vec::new(),
                execution_layers: Vec::new(),
                ..minimal_run_plan()
            };
            let plan_id = write_plan(root, PlanKind::Run, &run_plan)?;
            let groups = super::run_plan_gate_groups(
                &cfg,
                &read_plan(root, &plan_id)?,
                &run_plan,
                root,
                &config,
                &root.join("models"),
                None,
                &dialects,
            )?;
            let checks = super::run_plan_verify_after(
                cfg.policy.as_ref(),
                PolicyPrincipal::Agent,
                &groups,
                &dialects,
            );
            assert_eq!(checks, ["freshness", "row_count"], "dag: {dag}");
        }
        Ok(())
    }

    /// A folder that does not compile refuses a snapshot apply only when a
    /// rule reads model attributes.
    #[tokio::test]
    async fn a_broken_folder_refuses_a_modelless_apply_only_on_attributes() -> anyhow::Result<()> {
        for (scope, effect, broken, refused) in [
            ("{ any = true }", "allow", true, false),
            ("{ layer = \"bronze\" }", "deny", false, false),
            ("{ layer = \"bronze\" }", "deny", true, true),
        ] {
            let dir = tempfile::tempdir()?;
            let config = placed_project(
                dir.path(),
                &[("warehouse", "hist", "silver")],
                &["warehouse/**"],
                &format!(
                    "{HIST_SNAPSHOT}[policy]\nversion = 1\ndefault_agent_effect = \"allow\"\n{}",
                    apply_rule(scope, effect, "")
                ),
            )?;
            if broken {
                std::fs::write(dir.path().join("warehouse/bad.sql"), "SELECT 1\n")?;
                std::fs::write(dir.path().join("warehouse/bad.toml"), "not toml [")?;
            }
            let err = apply_hist_snapshot(dir.path(), &config, None).await?;
            assert_eq!(
                err.contains("scoped by model attributes"),
                refused,
                "{scope}, broken {broken}: {err}"
            );
            assert_eq!(
                err.contains("policy DENIES"),
                refused,
                "{scope}, broken {broken}: {err}"
            );
        }
        Ok(())
    }

    /// With no `[policy]`, a pipeline the apply does not run cannot refuse it.
    #[tokio::test]
    async fn no_policy_reads_no_other_pipelines_models() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let root = dir.path().join("project");
        std::fs::create_dir_all(dir.path().join("outside"))?;
        let config = placed_project(
            &root,
            &[("one", "orders", "silver")],
            &["one/**", "../outside/**"],
            HIST_SNAPSHOT,
        )?;
        let err = apply_hist_snapshot(&root, &config, None).await?;
        assert!(!err.contains("outside the project"), "{err}");
        assert!(judge_target(&config, "orders")?.0);
        Ok(())
    }

    /// With a `[policy]`, a `models` path outside the project refuses, whichever
    /// pipeline has it and whatever the rules read.
    #[tokio::test]
    async fn a_policy_refuses_any_pipelines_models_outside_the_project() -> anyhow::Result<()> {
        for globs in [["one/**", "../outside/**"], ["../outside/**", "one/**"]] {
            let dir = tempfile::tempdir()?;
            let root = dir.path().join("project");
            std::fs::create_dir_all(dir.path().join("outside"))?;
            let config = placed_project(
                &root,
                &[("one", "orders", "silver")],
                &globs,
                &format!(
                    "{HIST_SNAPSHOT}[policy]\nversion = 1\n{}",
                    apply_rule("{ any = true }", "allow", "")
                ),
            )?;
            let err = apply_hist_snapshot(&root, &config, None).await?;
            assert!(err.contains("outside the project"), "{globs:?}: {err}");
            assert!(!judge_target(&config, "orders")?.0, "{globs:?}");
        }
        Ok(())
    }

    /// A `--dag` apply takes a table's attributes from every pipeline. A table
    /// whose name no graph model holds keeps a ledger row for each rule.
    #[tokio::test]
    async fn a_dag_apply_table_reads_every_transformation_pipeline() -> anyhow::Result<()> {
        for tagged in ["silver", "gold"] {
            let dir = tempfile::tempdir()?;
            let root = dir.path();
            let config = two_pipeline_dag_project(root)?;
            // No glob selects the `countries` model, so the table is judged
            // by its attributes and by name alone.
            let narrowed = std::fs::read_to_string(&config)?
                .replace("\"silver/**\"", "\"silver/orders*\"")
                .replace("\"gold/**\"", "\"gold/totals*\"");
            std::fs::write(&config, narrowed)?;
            std::fs::create_dir_all(root.join("seeds"))?;
            std::fs::write(root.join("seeds/countries.csv"), "code\nPT\n")?;
            std::fs::write(
                root.join("seeds/countries.toml"),
                "name = \"countries\"\n\n[target]\ncatalog = \"proj\"\n\
                 schema = \"seeds\"\ntable = \"countries\"\n",
            )?;
            std::fs::write(root.join(tagged).join("countries.sql"), "SELECT 1 AS v\n")?;
            std::fs::write(
                root.join(tagged).join("countries.toml"),
                format!(
                    "depends_on = []\n\n[strategy]\ntype = \"full_refresh\"\n\n\
                     [target]\ncatalog = \"proj\"\nschema = \"marts\"\n\
                     table = \"countries_{tagged}\"\n\n[tags]\nlayer = \"bronze\"\n"
                ),
            )?;
            human_rule(&config, "models = [\"countries\"]", "allow", "")?;
            human_rule_more(
                &config,
                "layer = \"bronze\", models = [\"countries\"]",
                "allow",
            )?;
            let plan_id = write_dag_plan(root, &config, PolicyPrincipal::Human)?;
            apply_dag_plan_as_human(root, &config, &plan_id).await?;

            let rows =
                StateStore::open(&root.join(".rocky-state.redb"))?.list_policy_decisions()?;
            let rules: BTreeSet<_> = rows
                .iter()
                .filter(|row| row.model == "countries")
                .map(|row| row.rule_id)
                .collect();
            assert_eq!(
                rules,
                BTreeSet::from([Some(0), Some(1)]),
                "{tagged}: {rows:?}"
            );
        }
        Ok(())
    }

    /// Append a second human `apply` rule.
    fn human_rule_more(config: &Path, scope: &str, effect: &str) -> anyhow::Result<()> {
        let mut toml = std::fs::read_to_string(config)?;
        toml.push_str(&format!(
            "\n[[policy.rules]]\nprincipal = \"human\"\ncapability = \"apply\"\n\
             scope = {{ {scope} }}\neffect = \"{effect}\"\n"
        ));
        std::fs::write(config, toml)?;
        Ok(())
    }

    /// A target judged by name and by an unselected model's attributes owes the
    /// checks of both rules, so a failed check burns the budgets of both. That
    /// holds on a tie and when a person approved the stricter verdict (#3237).
    #[tokio::test]
    async fn a_failed_check_burns_the_budget_of_both_views_of_a_target() -> anyhow::Result<()> {
        for gold_effect in ["allow", "require_review"] {
            let dir = tempfile::tempdir()?;
            let root = dir.path();
            let config = unselected_model_project(
                root,
                &format!(
                    "[[policy.rules]]\nprincipal = \"agent\"\ncapability = \"apply\"\n\
                     scope = {{ any = true }}\neffect = \"allow\"\n\
                     verify_after = [\"row_count\"]\n\
                     autonomy_budget = {{ failures = 1, window = \"7d\" }}\n\
                     [[policy.rules]]\nprincipal = \"agent\"\ncapability = \"apply\"\n\
                     scope = {{ layer = \"gold\" }}\neffect = \"{gold_effect}\"\n\
                     autonomy_budget = {{ failures = 1, window = \"7d\" }}\n"
                ),
            )?;
            let cfg = rocky_core::config::load_rocky_config(&config)?;
            let state = root.join("state.redb");
            crate::commands::review::write_test_review_marker(root, "plan_1");

            let ctx = agent_run_context(root, &config, "plan_1");
            let mut rows = Vec::new();
            ctx.gate_replication_targets(
                &BTreeSet::from(["orders".to_string()]),
                &StateStore::open(&state)?,
                &cfg,
                &[],
                &mut rows,
            )?;
            // The stricter verdict is the newest row: the review queue reads it.
            let stored = StateStore::open(&state)?.list_policy_decisions()?;
            for rows in [&rows, &stored] {
                let rules: Vec<_> = rows.iter().map(|row| row.rule_id).collect();
                assert_eq!(rules, [Some(0), Some(1)], "{gold_effect}");
            }
            assert!(stored[0].seq < stored[1].seq, "{gold_effect}");

            record_run_with_checks_id(&state, "run-1", chrono::Utc::now(), &[("row_count", false)]);
            super::finish_apply_verify_after(
                "plan_1",
                PolicyPrincipal::Agent,
                &rocky_core::config::PrincipalRef::unnamed(),
                Vec::new(),
                "run-1",
                &state,
                &cfg,
                Some(&ctx),
            )
            .await
            .expect_err("row_count failed");

            let store = StateStore::open(&state)?;
            let decisions = store.list_policy_decisions()?;
            for (index, rule) in cfg.policy.as_ref().unwrap().rules.iter().enumerate() {
                assert!(
                    rocky_core::policy::budget_is_exhausted(
                        rule.autonomy_budget.as_ref().unwrap(),
                        &decisions,
                        index,
                        chrono::Utc::now(),
                    ),
                    "{gold_effect}: rule {index}"
                );
            }
            // `other` is no model, so only the broad rule covers it.
            for target in ["orders", "other"] {
                let err = agent_run_context(root, &config, "plan_2")
                    .gate_replication_targets(
                        &BTreeSet::from([target.to_string()]),
                        &store,
                        &cfg,
                        &[],
                        &mut Vec::new(),
                    )
                    .expect_err("the budget is spent");
                assert!(
                    err.to_string().contains("requires human review"),
                    "{gold_effect}: {target}: {err}"
                );
            }
        }
        Ok(())
    }

    /// A freeze scoped by an unselected model's attribute refuses the target,
    /// also when the models directory does not compile. A freeze that names no
    /// attribute decides by name (#3237).
    #[test]
    fn replication_gate_meets_a_freeze_on_an_unselected_model() -> anyhow::Result<()> {
        let allow_all = "[[policy.rules]]\nprincipal = \"agent\"\ncapability = \"apply\"\n\
                     scope = { any = true }\neffect = \"allow\"\n";
        // With a rule of its own, the model's view and the name alone match two
        // different rules. A broken file refuses on such a rule by itself.
        let allow_gold = allow_all.replace("any = true", "layer = \"gold\"");
        // (freeze scope, broken file outside the glob, allowed)
        for (scope, broken, allowed) in [
            ("layer=gold", false, false),
            ("layer=silver", false, true),
            ("layer=gold", true, false),
            // Nothing can say which layer the model has.
            ("layer=silver", true, false),
            ("model=orders", true, false),
            ("model=other", true, true),
        ] {
            for marker in [false, true] {
                let case = format!("{scope}, broken {broken}, marker {marker}");
                let dir = tempfile::tempdir()?;
                let mut rules = allow_all.to_string();
                if !broken {
                    rules.push_str(&allow_gold);
                }
                let config = unselected_model_project(dir.path(), &rules)?;
                if broken {
                    std::fs::write(dir.path().join("models/raw/wip.sql"), "SELECT 1\n")?;
                    std::fs::write(dir.path().join("models/raw/wip.toml"), "not toml [")?;
                }
                let state = dir.path().join("state.redb");
                let mut markers = Vec::new();
                if marker {
                    markers.push(rocky_core::freeze_marker::ActiveMarkerFreeze {
                        freeze_id: "f1".to_string(),
                        principal: Some(PolicyPrincipal::Agent),
                        scope: scope.to_string(),
                        reason: "incident".to_string(),
                        created_at: None,
                    });
                } else {
                    seed_agent_freeze(&state, scope)?;
                }
                let mut rows = Vec::new();
                let verdict = agent_run_context(dir.path(), &config, "plan_x")
                    .gate_replication_targets(
                        &BTreeSet::from(["orders".to_string()]),
                        &StateStore::open(&state)?,
                        &rocky_core::config::load_rocky_config(&config)?,
                        &markers,
                        &mut rows,
                    );
                assert_eq!(verdict.is_ok(), allowed, "{case}: {verdict:?}");
                // No `allow` row beside a freeze: it would supersede an older
                // `require_review` in the review queue.
                assert!(
                    allowed || rows.iter().all(|row| row.effect == PolicyEffect::Deny),
                    "{case}: {rows:?}"
                );
            }
        }
        Ok(())
    }

    /// The replication gate is a no-op absent a `[policy]` block (NotConfigured).
    #[test]
    fn replication_gate_noop_without_policy_block() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        std::fs::write(dir.path().join("rocky.toml"), NO_POLICY_TOML)?;
        let state = dir.path().join("state.redb");
        let ledger = StateStore::open(&state)?;
        let ctx = super::GovernedRunContext {
            reviewed_first_run_fills: Default::default(),
            principal: PolicyPrincipal::Agent,
            actor: rocky_core::config::PrincipalRef::unnamed(),
            plan_id: "plan_x",
            root: dir.path(),
            config_path: &dir.path().join("rocky.toml"),
            expected_ir_fingerprint: None,
            expected_config_identity: None,
            require_fingerprint: false,
            described_source_schemas: Default::default(),
            reviewed_source_schemas: None,
            expects_models: true,
            replication_verify_after: Mutex::new(BTreeSet::new()),
        };
        let loaded_cfg =
            rocky_core::config::load_rocky_config(&dir.path().join("rocky.toml")).unwrap();
        let targets: BTreeSet<String> = ["raw_orders".to_string()].into_iter().collect();
        ctx.gate_replication_targets(&targets, &ledger, &loaded_cfg, &[], &mut Vec::new())
            .expect("no [policy] block ⇒ replication gate is a no-op");
        Ok(())
    }

    /// #1120: replication checks already land in the apply-scoped `RunRecord`.
    /// The in-run target gate must retain the winning rules' `verify_after`
    /// names so the outer apply frame verifies those outcomes after execution.
    #[tokio::test]
    async fn replication_gate_captures_and_enforces_verify_after_for_post_run_custody()
    -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        // An `allow` rule that ALSO demands a post-apply check.
        let config = write_config(
            dir.path(),
            r#"
[[policy.rules]]
principal = "agent"
capability = "apply"
scope = { any = true }
effect = "allow"
verify_after = ["row_count"]
"#,
        )?;
        let loaded_cfg = rocky_core::config::load_rocky_config(&config)?;
        let state = dir.path().join("state.redb");
        let ledger = StateStore::open(&state)?;
        let ctx = super::GovernedRunContext {
            reviewed_first_run_fills: Default::default(),
            principal: PolicyPrincipal::Agent,
            actor: rocky_core::config::PrincipalRef::unnamed(),
            plan_id: "plan_x",
            root: dir.path(),
            config_path: &config,
            expected_ir_fingerprint: None,
            expected_config_identity: None,
            require_fingerprint: false,
            described_source_schemas: Default::default(),
            reviewed_source_schemas: None,
            expects_models: true,
            replication_verify_after: Mutex::new(BTreeSet::new()),
        };
        let targets: BTreeSet<String> = ["raw_orders".to_string()].into_iter().collect();
        // #2833: an allowed gate hands its `allow` row back to publish.
        let mut recorded = Vec::new();
        ctx.gate_replication_targets(&targets, &ledger, &loaded_cfg, &[], &mut recorded)
            .expect("an allowed replication target should proceed to its configured checks");
        assert_eq!(recorded.len(), 1, "{recorded:?}");
        assert_eq!(recorded[0].effect, PolicyEffect::Allow);
        assert_eq!(
            ctx.replication_verify_after()?,
            vec!["row_count".to_string()],
            "the outer apply frame must receive the replication rule's verify_after names"
        );

        // Reproduce the replication-plan outer frame: the run succeeded and
        // recorded the required outcome under the forced apply id. The shared
        // completion path must consume the in-run gate's captured requirement
        // and write an allow custody row; merely capturing it is insufficient.
        drop(ledger);
        let apply_run_id = "run-apply-replication";
        record_run_with_checks_id(
            &state,
            apply_run_id,
            chrono::Utc::now(),
            &[("row_count", true)],
        );
        super::finish_apply_verify_after(
            "plan_x",
            PolicyPrincipal::Agent,
            &rocky_core::config::PrincipalRef::unnamed(),
            Vec::new(),
            apply_run_id,
            &state,
            &loaded_cfg,
            Some(&ctx),
        )
        .await?;

        let custody = StateStore::open(&state)?
            .list_policy_decisions()?
            .into_iter()
            .find(|d| {
                d.plan_id == "plan_x"
                    && d.verify_after == ["row_count".to_string()]
                    && d.reason.starts_with("verify_after passed")
            });
        assert!(
            matches!(custody, Some(ref d) if d.effect == PolicyEffect::Allow),
            "the replication plan's post-run frame must persist allow custody"
        );
        Ok(())
    }

    /// Finding 6: for a budget-relevant policy (a rule with `autonomy_budget` or
    /// `verify_after`), the decision-row write is FAIL-CLOSED — if the ledger
    /// write handle is unavailable (a concurrent writer holds the advisory lock),
    /// the gate DENIES rather than silently dropping the budget-pair row.
    #[test]
    fn budget_relevant_decision_write_is_fail_closed_under_contention() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let config = write_config(
            dir.path(),
            r#"
[[policy.rules]]
principal = "agent"
capability = "apply"
scope = { any = true }
effect = "allow"
autonomy_budget = { failures = 3, window = "7d" }
"#,
        )?;
        let policy = rocky_core::config::load_rocky_config(&config)?.policy;
        let state = dir.path().join("state.redb");
        let mut touched = BTreeMap::new();
        touched.insert("m".to_string(), PolicyCapability::Apply);

        // Hold the writer lock, as a concurrent run would — the decision-row write
        // handle is unavailable, so the budget-pair row cannot be persisted.
        let held = StateStore::open(&state)?;
        let gate = super::evaluate_apply_policy_with_policy(
            policy.as_ref(),
            "plan_x",
            PolicyPrincipal::Agent,
            &rocky_core::config::PrincipalRef::unnamed(),
            &touched,
            crate::commands::apply::EmptyTouched::NoOp,
            &dir.path().join("models"),
            &Default::default(),
            &state,
            &[],
        );
        drop(held);
        assert!(
            matches!(&gate, PolicyGate::Deny { reason, .. }
                if reason.contains("fail-closed") && reason.contains("budget")),
            "a budget-relevant decision whose row can't be persisted must fail closed with a \
             budget-pair reason; got {gate:?}"
        );
        Ok(())
    }

    /// An agent's gate waits out a writer lock that a concurrent run holds
    /// for longer than the short human retry. Before, the gate gave up after
    /// about a second and the agent apply was denied.
    #[test]
    fn agent_gate_waits_for_a_briefly_held_writer_lock() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let state = dir.path().join("state.redb");
        drop(StateStore::open(&state)?);
        let lock = rocky_core::state::try_acquire_writer_lock(&state)?;
        let release = std::thread::spawn(move || {
            std::thread::sleep(std::time::Duration::from_millis(1500));
            drop(lock);
        });

        let started = std::time::Instant::now();
        let opened = super::open_ledger_for_gate(&state, PolicyPrincipal::Agent);
        let waited = started.elapsed();
        release
            .join()
            .expect("the lock holder thread must not panic");

        assert!(
            opened.is_ok(),
            "the agent gate must wait out a lock held for 1.5 s: {:?}",
            opened.err()
        );
        assert!(
            waited >= std::time::Duration::from_millis(1400),
            "the open must have waited for the holder: {waited:?}"
        );
        Ok(())
    }

    /// The agent wait is bounded: a lock that is never released still ends
    /// in an error, after about [`AGENT_LEDGER_LOCK_WAIT`].
    #[test]
    fn agent_gate_wait_is_bounded() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let state = dir.path().join("state.redb");
        drop(StateStore::open(&state)?);
        let _lock = rocky_core::state::try_acquire_writer_lock(&state)?;

        let started = std::time::Instant::now();
        let opened = super::open_ledger_for_gate(&state, PolicyPrincipal::Agent);
        let waited = started.elapsed();

        assert!(opened.is_err(), "a lock that is never released must fail");
        assert!(
            waited >= super::AGENT_LEDGER_LOCK_WAIT,
            "the agent waits the full bound: {waited:?}"
        );
        assert!(
            waited < super::AGENT_LEDGER_LOCK_WAIT + std::time::Duration::from_secs(2),
            "the wait stays bounded: {waited:?}"
        );
        Ok(())
    }

    /// RD-034: a governed decision whose audit row cannot be recorded must not
    /// let the mutation proceed. Before the fix a plain `allow` (no budget, no
    /// `verify_after`) logged a warning and returned `Allow`, so the apply ran
    /// with no ledger row. A `require_review` is refused too, because a review
    /// marker would otherwise unblock it without a row. A `deny` keeps its reason.
    #[test]
    fn unrecorded_decision_row_refuses_a_governed_mutation() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let state = dir.path().join("state.redb");
        // Seed the store so the read-only snapshot succeeds, then hold only the
        // writer lock: the snapshot reads, the decision-row write cannot open.
        drop(StateStore::open(&state)?);
        let _lock = rocky_core::state::try_acquire_writer_lock(&state)?;
        let models = dir.path().join("models");
        let mut touched = BTreeMap::new();
        touched.insert("orders".to_string(), PolicyCapability::Apply);

        let gate_for = |effect: &str| -> anyhow::Result<PolicyGate> {
            let cfg = write_config(
                dir.path(),
                &format!(
                    r#"
[[policy.rules]]
principal = "agent"
capability = "apply"
scope = {{ any = true }}
effect = "{effect}"
"#
                ),
            )?;
            let policy = rocky_core::config::load_rocky_config(&cfg)?.policy;
            Ok(super::evaluate_apply_policy_with_policy(
                policy.as_ref(),
                "p",
                PolicyPrincipal::Agent,
                &rocky_core::config::PrincipalRef::unnamed(),
                &touched,
                crate::commands::apply::EmptyTouched::NoOp,
                &models,
                &Default::default(),
                &state,
                &[],
            ))
        };

        for effect in ["allow", "require_review"] {
            let gate = gate_for(effect)?;
            assert!(
                matches!(&gate, PolicyGate::Deny { model, reason, .. }
                    if model == "orders" && reason.contains("could not be recorded")),
                "an unrecorded `{effect}` decision must fail closed; got {gate:?}"
            );
        }
        let gate = gate_for("deny")?;
        assert!(
            matches!(&gate, PolicyGate::Deny { reason, .. } if !reason.contains("could not be recorded")),
            "a `deny` keeps its own reason; got {gate:?}"
        );
        Ok(())
    }

    /// Finding 6 (round-6 false-deny fix) — the true kill-check. Hold ONLY the
    /// writer lock (not a full `StateStore`), so `open_read_only` still succeeds
    /// (readable snapshot) while the ledger WRITE open fails — the real
    /// cross-process contention shape. This isolates the per-winning-rule budget
    /// scoping (a full `StateStore` would block the reader too and hit the separate
    /// snapshot-unreadable fail-closed). Ordinary winner + unrelated budget rule
    /// ⇒ NOT denied; budget winner whose row can't persist ⇒ fail-closed Deny.
    #[test]
    fn budget_fail_closed_scoped_to_winning_rule_under_writer_lock() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let state = dir.path().join("state.redb");
        // Seed the store so `open_read_only` has a readable ledger, then release.
        drop(StateStore::open(&state)?);
        // Hold ONLY the advisory writer lock (a separate lockfile) — readers skip it.
        let _lock = rocky_core::state::try_acquire_writer_lock(&state)?;
        let models = dir.path().join("models");
        let mut touched = BTreeMap::new();
        touched.insert("orders".to_string(), PolicyCapability::Apply);

        // (a) `orders` wins under the NON-budget `any` rule; the `payments` budget
        // rule is unrelated → must NOT fail-closed-deny despite the write-lock.
        let cfg_a = write_config(
            dir.path(),
            r#"
[[policy.rules]]
principal = "agent"
capability = "apply"
scope = { models = ["payments"] }
effect = "allow"
autonomy_budget = { failures = 3, window = "7d" }

[[policy.rules]]
principal = "agent"
capability = "apply"
scope = { any = true }
effect = "allow"
"#,
        )?;
        let pol_a = rocky_core::config::load_rocky_config(&cfg_a)?.policy;
        let gate_a = super::evaluate_apply_policy_with_policy(
            pol_a.as_ref(),
            "p",
            PolicyPrincipal::Agent,
            &rocky_core::config::PrincipalRef::unnamed(),
            &touched,
            crate::commands::apply::EmptyTouched::NoOp,
            &models,
            &Default::default(),
            &state,
            &[],
        );
        // The unrelated budget rule must not drive the verdict. The winner's own
        // audit row still cannot be recorded, so the gate refuses on that ground
        // instead (RD-034) — never with the budget-pair reason.
        assert!(
            matches!(&gate_a, PolicyGate::Deny { reason, .. }
                if reason.contains("could not be recorded") && !reason.contains("budget")),
            "a NON-budget winner must not be budget-denied because an unrelated budget rule \
             exists for a different target; it is refused only for its own unrecorded audit row; \
             got {gate_a:?}"
        );

        // (b) `orders` wins under a BUDGET `any` rule whose decision row can't be
        // persisted (write-lock held) → fail-closed Deny (durability preserved).
        let cfg_b = write_config(
            dir.path(),
            r#"
[[policy.rules]]
principal = "agent"
capability = "apply"
scope = { any = true }
effect = "allow"
autonomy_budget = { failures = 3, window = "7d" }
"#,
        )?;
        let pol_b = rocky_core::config::load_rocky_config(&cfg_b)?.policy;
        let gate_b = super::evaluate_apply_policy_with_policy(
            pol_b.as_ref(),
            "p",
            PolicyPrincipal::Agent,
            &rocky_core::config::PrincipalRef::unnamed(),
            &touched,
            crate::commands::apply::EmptyTouched::NoOp,
            &models,
            &Default::default(),
            &state,
            &[],
        );
        assert!(
            matches!(&gate_b, PolicyGate::Deny { reason, .. } if reason.contains("fail-closed")),
            "a BUDGET winner whose decision row can't be persisted must fail closed; got {gate_b:?}"
        );
        Ok(())
    }

    /// 🔴 D (DAG) regression: a governed (agent) `--dag` apply is REFUSED,
    /// because the DAG runner dispatches sub-runs with no governance context and
    /// would execute (incl. replication) ungated. Pre-fix an agent dag apply ran
    /// every pipeline unpoliced. A human dag apply is unaffected (governed_ctx
    /// is None for a human).
    #[tokio::test]
    async fn governed_dag_apply_is_refused() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        // No `[policy]` block → the apply gate is NotConfigured (passes); the
        // refusal is the DAG-governed guard, not a policy deny.
        std::fs::write(dir.path().join("rocky.toml"), NO_POLICY_TOML)?;
        let mut rp = minimal_run_plan();
        rp.dag = true;
        let plan_id = write_plan(dir.path(), PlanKind::Run, &rp)?;
        let state = dir.path().join("state.redb");

        // Applied by an AGENT (runtime principal) → governed_ctx is Some → dag
        // apply is refused before dispatching.
        let err = super::run_apply_run_plan(
            dir.path(),
            &dir.path().join("rocky.toml"),
            &plan_id,
            &state,
            PolicyPrincipal::Agent,
            &rocky_core::config::PrincipalRef::unnamed(),
            true,
            crate::commands::apply::ApplyTests::FromConfig,
        )
        .await
        .expect_err("an agent --dag apply must be refused");
        assert!(
            err.to_string().contains("not yet policy-gated"),
            "must refuse the governed dag apply, got: {err}"
        );
        Ok(())
    }

    /// A project with two transformation pipelines, each reading its own
    /// models directory (`silver/`, `gold/`), on one DuckDB file.
    fn two_pipeline_dag_project(root: &Path) -> anyhow::Result<PathBuf> {
        let model = |dir: &str, name: &str, value: u32| -> anyhow::Result<()> {
            std::fs::create_dir_all(root.join(dir))?;
            std::fs::write(
                root.join(dir).join(format!("{name}.sql")),
                format!("SELECT {value} AS v\n"),
            )?;
            std::fs::write(
                root.join(dir).join(format!("{name}.toml")),
                format!(
                    "depends_on = []\n\n[strategy]\ntype = \"full_refresh\"\n\n\
                     [target]\ncatalog = \"proj\"\nschema = \"marts\"\ntable = \"{name}\"\n"
                ),
            )?;
            Ok(())
        };
        model("silver", "orders", 1)?;
        model("gold", "totals", 2)?;
        let config = root.join("rocky.toml");
        let pipeline = |name: &str| {
            format!(
                "[pipeline.{name}]\ntype = \"transformation\"\nmodels = \"{name}/**\"\n\n\
                 [pipeline.{name}.target]\nadapter = \"local\"\n\n\
                 [pipeline.{name}.target.governance]\nauto_create_catalogs = true\n\
                 auto_create_schemas = true\n\n"
            )
        };
        std::fs::write(
            &config,
            format!(
                "[adapter.local]\ntype = \"duckdb\"\npath = \"{}\"\n\n{}{}",
                root.join("proj.duckdb").display(),
                pipeline("silver"),
                pipeline("gold"),
            ),
        )?;
        Ok(config)
    }

    /// Persist a `--dag` run plan through the production capability path,
    /// stamped with `principal`.
    fn write_dag_plan(
        root: &Path,
        config: &Path,
        principal: PolicyPrincipal,
    ) -> anyhow::Result<String> {
        let rp = RunPlan {
            dag: true,
            models: vec![],
            execution_layers: vec![],
            ..minimal_run_plan()
        };
        let cfg = rocky_core::config::load_optional_project_config(Some(config))?;
        let scope = super::super::approval_scope::approval_scope(cfg.as_ref(), config, &rp)?;
        let capabilities = super::super::plan::compute_embedded_capabilities_for_scope(
            config,
            Some(&scope),
            "HEAD",
            Some(&root.join("state.redb")),
            None,
            false,
        )?;
        assert!(capabilities.models_fingerprint.is_some());
        crate::plan_store::write_plan_governed(root, PlanKind::Run, &rp, principal, capabilities)
    }

    async fn apply_dag_plan_as_human(
        root: &Path,
        config: &Path,
        plan_id: &str,
    ) -> Result<ApplyOutcome> {
        super::run_apply_run_plan(
            root,
            config,
            plan_id,
            &root.join(".rocky-state.redb"),
            PolicyPrincipal::Human,
            &rocky_core::config::PrincipalRef::unnamed(),
            false,
            crate::commands::apply::ApplyTests::FromConfig,
        )
        .await
    }

    /// #2239: a reviewed `--dag` plan's fingerprint covers every pipeline's
    /// models, so a model added to, changed in or removed from ANOTHER
    /// pipeline's directory after the plan refuses the apply before anything
    /// runs. Pre-fix the fingerprint covered `models/` alone (and the plan was
    /// refused outright as an interim measure).
    #[tokio::test]
    async fn reviewed_dag_plan_refuses_when_another_pipelines_models_change() -> anyhow::Result<()>
    {
        type Edit = fn(&Path) -> std::io::Result<()>;
        let edits: [(&str, Edit); 4] = [
            // A seed is a DAG node too: its CSV, sidecar and hooks run.
            ("seed added", |root| {
                std::fs::create_dir_all(root.join("seeds"))?;
                std::fs::write(root.join("seeds/s.csv"), "id\n1\n")
            }),
            ("changed", |root| {
                std::fs::write(root.join("gold/totals.sql"), "SELECT 3 AS v\n")
            }),
            ("added", |root| {
                std::fs::write(root.join("gold/extra.sql"), "SELECT 4 AS v\n")?;
                std::fs::copy(root.join("gold/totals.toml"), root.join("gold/extra.toml"))?;
                std::fs::write(
                    root.join("gold/extra.toml"),
                    std::fs::read_to_string(root.join("gold/extra.toml"))?
                        .replace("table = \"totals\"", "table = \"extra\""),
                )
            }),
            ("removed", |root| {
                std::fs::remove_file(root.join("gold/totals.sql"))?;
                std::fs::remove_file(root.join("gold/totals.toml"))
            }),
        ];
        for (label, edit) in edits {
            let dir = tempfile::tempdir()?;
            let root = dir.path();
            let config = two_pipeline_dag_project(root)?;
            let plan_id = write_dag_plan(root, &config, PolicyPrincipal::Agent)?;
            super::super::review::write_test_review_marker(root, &plan_id);
            edit(root)?;

            let err = apply_dag_plan_as_human(root, &config, &plan_id)
                .await
                .expect_err("a reviewed --dag plan must refuse a model change in any pipeline");
            let msg = format!("{err:#}");
            assert!(
                msg.contains("added, removed or changed since the plan was written"),
                "{label}: {msg}"
            );
            assert!(
                !root.join("proj.duckdb").exists(),
                "{label}: refused before the warehouse is opened"
            );
        }
        Ok(())
    }

    /// #2239: an unchanged reviewed `--dag` plan applies, and builds the
    /// models of BOTH pipelines.
    #[tokio::test]
    async fn unchanged_reviewed_dag_plan_applies_every_pipeline() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let root = dir.path();
        let config = two_pipeline_dag_project(root)?;
        let plan_id = write_dag_plan(root, &config, PolicyPrincipal::Agent)?;
        super::super::review::write_test_review_marker(root, &plan_id);

        apply_dag_plan_as_human(root, &config, &plan_id)
            .await
            .expect("an unchanged reviewed --dag plan must apply");

        let adapter =
            rocky_duckdb::adapter::DuckDbWarehouseAdapter::open(&root.join("proj.duckdb"))?;
        let conn = adapter.shared_connector();
        let guard = conn.lock().unwrap();
        for table in ["orders", "totals"] {
            let rows = guard.execute_sql(&format!("SELECT v FROM proj.marts.{table}"))?;
            assert_eq!(rows.rows.len(), 1, "{table} materialized");
        }
        Ok(())
    }

    /// #2326: a reviewed `--dag` plan applied where the adapter resolves to
    /// another database still refuses, and the refusal names the config
    /// (`plan_config_changed`), not a model change that did not happen.
    #[tokio::test]
    async fn reviewed_dag_plan_names_a_config_change_as_one() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let root = dir.path();
        let config = two_pipeline_dag_project(root)?;
        let plan_id = write_dag_plan(root, &config, PolicyPrincipal::Agent)?;
        super::super::review::write_test_review_marker(root, &plan_id);

        let toml = std::fs::read_to_string(&config)?;
        let edited = toml.replacen("proj.duckdb", "elsewhere.duckdb", 1);
        assert_ne!(edited, toml, "the fixture must change");
        std::fs::write(&config, edited)?;

        let msg = format!(
            "{:#}",
            apply_dag_plan_as_human(root, &config, &plan_id)
                .await
                .expect_err("a reviewed --dag plan applies only under its reviewed config")
        );
        assert!(
            msg.contains(super::super::approval_scope::PLAN_CONFIG_CHANGED),
            "{msg}"
        );
        assert!(!msg.contains("was added, removed or changed"), "{msg}");
        assert!(
            !root.join("elsewhere.duckdb").exists() && !root.join("proj.duckdb").exists(),
            "refused before the warehouse is opened"
        );
        Ok(())
    }

    /// A human-authored `--dag` plan is not review-gated, but it carries a
    /// models fingerprint, so an edit after planning now refuses the apply
    /// (`plan_models_changed`) instead of running the edited models. Before
    /// this, only a reviewed plan or an agent's apply was re-checked.
    #[tokio::test]
    async fn human_authored_dag_plan_refuses_when_its_models_changed() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let root = dir.path();
        let config = two_pipeline_dag_project(root)?;
        let plan_id = write_dag_plan(root, &config, PolicyPrincipal::Human)?;
        std::fs::write(root.join("gold/totals.sql"), "SELECT 3 AS v\n")?;

        let err = apply_dag_plan_as_human(root, &config, &plan_id)
            .await
            .expect_err("a human apply of a changed plan must refuse");
        let msg = format!("{err:#}");
        assert!(
            msg.starts_with(super::super::approval_scope::PLAN_MODELS_CHANGED),
            "{msg}"
        );
        assert!(
            msg.contains("models changed since this plan was made; plan again"),
            "{msg}"
        );
        assert!(
            !root.join("proj.duckdb").exists(),
            "refused before the warehouse is opened"
        );
        Ok(())
    }

    /// Append a `[policy]` block that denies a human `apply` on `target`.
    fn deny_human_apply(config: &Path, target: &str) -> anyhow::Result<()> {
        let mut toml = std::fs::read_to_string(config)?;
        toml.push_str(&format!(
            "\n[policy]\nversion = 1\n\n[[policy.rules]]\nprincipal = \"human\"\n\
             capability = \"apply\"\nscope = {{ models = [\"{target}\"] }}\n\
             effect = \"deny\"\n"
        ));
        std::fs::write(config, toml)?;
        Ok(())
    }

    /// A pipeline of each model-less kind that writes, plus one seed.
    fn add_modelless_writes(root: &Path, config: &Path) -> anyhow::Result<()> {
        std::fs::create_dir_all(root.join("seeds"))?;
        std::fs::write(root.join("seeds/countries.csv"), "code\nPT\n")?;
        std::fs::create_dir_all(root.join("data"))?;
        let mut toml = std::fs::read_to_string(config)?;
        toml.push_str(
            r#"
[pipeline.snap]
type = "snapshot"
unique_key = ["id"]
updated_at = "updated_at"

[pipeline.snap.source]
adapter = "local"
catalog = "proj"
schema = "s"
table = "t"

[pipeline.snap.target]
adapter = "local"
catalog = "proj"
schema = "h"
table = "t_hist"

[pipeline.ld]
type = "load"
source_dir = "data"

[pipeline.ld.target]
adapter = "local"
catalog = "proj"
schema = "s"
table = "loaded"

[pipeline.dq]
type = "quality"
tables = [{ catalog = "proj", schema = "s", table = "checked" }]

[pipeline.dq.target]
adapter = "local"

[pipeline.dq.checks.quarantine]
enabled = true
mode = "tag"
"#,
        );
        std::fs::write(config, toml)?;
        Ok(())
    }

    /// #3139: a person's `--dag` apply names the snapshot, load, quarantine
    /// and seed tables, and the models of every transformation pipeline, so a
    /// `deny` on any of them refuses before the warehouse is opened.
    #[tokio::test]
    async fn dag_apply_gate_names_every_table_the_graph_writes() -> anyhow::Result<()> {
        for target in [
            "t_hist",
            "loaded",
            "checked",
            "countries",
            "orders",
            "totals",
        ] {
            let dir = tempfile::tempdir()?;
            let root = dir.path();
            let config = two_pipeline_dag_project(root)?;
            add_modelless_writes(root, &config)?;
            deny_human_apply(&config, target)?;
            let plan_id = write_dag_plan(root, &config, PolicyPrincipal::Human)?;

            let err = apply_dag_plan_as_human(root, &config, &plan_id)
                .await
                .expect_err(target);
            let msg = format!("{err:#}");
            assert!(
                msg.contains("policy DENIES") && msg.contains(&format!("'{target}'")),
                "{target}: {msg}"
            );
            assert!(!root.join("proj.duckdb").exists(), "{target}: {msg}");
        }
        Ok(())
    }

    /// #3139: a write set nobody can name (quarantine with no listed table)
    /// refuses the apply, although other pipelines name theirs.
    #[tokio::test]
    async fn dag_apply_gate_refuses_an_unknown_write_set() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let root = dir.path();
        let config = two_pipeline_dag_project(root)?;
        add_modelless_writes(root, &config)?;
        let toml = std::fs::read_to_string(&config)?.replace(
            r#"tables = [{ catalog = "proj", schema = "s", table = "checked" }]"#,
            "tables = []",
        );
        std::fs::write(&config, toml)?;
        deny_human_apply(&config, "nothing_is_named_this")?;
        let plan_id = write_dag_plan(root, &config, PolicyPrincipal::Human)?;

        let err = apply_dag_plan_as_human(root, &config, &plan_id)
            .await
            .expect_err("an unknown write set must refuse");
        let msg = format!("{err:#}");
        assert!(
            msg.contains("pipeline 'dq' cannot be named") && msg.contains("`tables`"),
            "{msg}"
        );
        assert!(!root.join("proj.duckdb").exists(), "{msg}");
        Ok(())
    }

    /// Narrow both pipelines' globs to the model they run, and leave a file
    /// that does not load beside it.
    fn narrow_pipeline_globs(root: &Path, config: &Path) -> anyhow::Result<()> {
        let mut toml = std::fs::read_to_string(config)?;
        for (pipeline, model) in [("silver", "orders"), ("gold", "totals")] {
            let wide = format!("models = \"{pipeline}/**\"");
            assert!(toml.contains(&wide), "the fixture must change");
            toml = toml.replace(&wide, &format!("models = \"{pipeline}/{model}*\""));
            std::fs::write(root.join(pipeline).join("wip.sql"), "SELECT 1\n")?;
            std::fs::write(root.join(pipeline).join("wip.toml"), "not toml [")?;
        }
        std::fs::write(config, toml)?;
        Ok(())
    }

    /// #3139: a file no pipeline's glob selects is never loaded by the DAG, so
    /// a broken one cannot refuse the apply. The seed is still gated.
    #[tokio::test]
    async fn dag_apply_gate_ignores_a_broken_file_outside_the_glob() -> anyhow::Result<()> {
        for (target, denied) in [("countries", true), ("something_else", false)] {
            let dir = tempfile::tempdir()?;
            let root = dir.path();
            let config = two_pipeline_dag_project(root)?;
            narrow_pipeline_globs(root, &config)?;
            std::fs::create_dir_all(root.join("seeds"))?;
            std::fs::write(root.join("seeds/countries.csv"), "code\nPT\n")?;
            std::fs::write(
                root.join("seeds/countries.toml"),
                "name = \"countries\"\n\n[target]\ncatalog = \"proj\"\n\
                 schema = \"seeds\"\ntable = \"countries\"\n",
            )?;
            deny_human_apply(&config, target)?;
            let plan_id = write_dag_plan(root, &config, PolicyPrincipal::Human)?;

            let outcome = apply_dag_plan_as_human(root, &config, &plan_id).await;
            if denied {
                let msg = format!("{:#}", outcome.expect_err("the seed is denied"));
                assert!(msg.contains("policy DENIES"), "{msg}");
                assert!(msg.contains("'countries'"), "{msg}");
            } else {
                outcome.expect("a file outside every glob must not refuse the apply");
            }
        }
        Ok(())
    }

    /// A seed `countries`, a narrowed `gold` glob, and in `gold/` a model
    /// `countries` that no pipeline runs. With `silver_model`, `silver/` runs a
    /// model of that name too. `gold` sorts first, so `gold/` is the config's
    /// models directory.
    fn seed_collision_project(root: &Path, silver_model: bool) -> anyhow::Result<PathBuf> {
        let config = two_pipeline_dag_project(root)?;
        let toml = std::fs::read_to_string(&config)?
            .replace("models = \"gold/**\"", "models = \"gold/totals*\"");
        std::fs::write(&config, toml)?;
        std::fs::create_dir_all(root.join("seeds"))?;
        std::fs::write(root.join("seeds/countries.csv"), "code\nPT\n")?;
        std::fs::write(
            root.join("seeds/countries.toml"),
            "name = \"countries\"\n\n[target]\ncatalog = \"proj\"\n\
             schema = \"seeds\"\ntable = \"countries\"\n",
        )?;
        let model = |dir: &str, extra: &str| -> std::io::Result<()> {
            std::fs::write(root.join(dir).join("countries.sql"), "SELECT 1 AS email\n")?;
            std::fs::write(
                root.join(dir).join("countries.toml"),
                format!(
                    "depends_on = []\n\n[strategy]\ntype = \"full_refresh\"\n\n\
                     [target]\ncatalog = \"proj\"\nschema = \"marts\"\n\
                     table = \"countries_{dir}\"\n{extra}"
                ),
            )
        };
        model(
            "gold",
            "\n[tags]\nlayer = \"gold\"\n\n[classification]\nemail = \"pii\"\n",
        )?;
        if silver_model {
            model("silver", "")?;
        }
        Ok(config)
    }

    /// A human rule over `countries` with `scope`, plus `extra` rule lines.
    fn human_rule(config: &Path, scope: &str, effect: &str, extra: &str) -> anyhow::Result<()> {
        let mut toml = std::fs::read_to_string(config)?;
        toml.push_str(&format!(
            "\n[policy]\nversion = 1\n\n[[policy.rules]]\nprincipal = \"human\"\n\
             capability = \"apply\"\nscope = {{ {scope} }}\neffect = \"{effect}\"\n{extra}"
        ));
        std::fs::write(config, toml)?;
        Ok(())
    }

    /// #3213: a table of a `--dag` apply named like a model of the config's
    /// models directory takes that model's attributes, whether or not a
    /// pipeline runs a model of that name. Attributes only add to the gate.
    #[tokio::test]
    async fn dag_apply_gate_gives_a_table_the_attributes_of_a_same_named_model()
    -> anyhow::Result<()> {
        let gold = "models = [\"countries\"], layer = \"gold\"";
        // (scope, effect, extra, refusal expected)
        let cases = [
            (gold, "deny", "", Some("policy DENIES")),
            (
                "models = [\"countries\"], layer = \"silver\"",
                "deny",
                "",
                None,
            ),
            // Matches the bare name only: the model's `pii` must not lift it.
            (
                "models = [\"countries\"], exclude_classifications = [\"pii\"]",
                "deny",
                "",
                Some("policy DENIES"),
            ),
            (
                gold,
                "allow",
                "verify_after = [\"row_count\"]\n",
                Some("verify_after"),
            ),
        ];
        for silver_model in [false, true] {
            for (scope, effect, extra, refusal) in cases {
                let dir = tempfile::tempdir()?;
                let root = dir.path();
                let config = seed_collision_project(root, silver_model)?;
                human_rule(&config, scope, effect, extra)?;
                let plan_id = write_dag_plan(root, &config, PolicyPrincipal::Human)?;

                let outcome = apply_dag_plan_as_human(root, &config, &plan_id).await;
                let case = format!("silver_model={silver_model} {scope} {effect}");
                match (outcome, refusal) {
                    (Ok(_), None) => {}
                    (Ok(_), Some(want)) => panic!("{case}: must refuse with {want}"),
                    (Err(e), want) => {
                        let msg = format!("{e:#}");
                        assert!(want.is_some_and(|w| msg.contains(w)), "{case}: {msg}");
                        assert!(!root.join("proj.duckdb").exists(), "{case}: {msg}");
                    }
                }
            }
        }
        Ok(())
    }

    /// #3213: when the config's models directory does not compile, a `--dag`
    /// apply refuses a table only if a rule reads attributes. A second model of
    /// the same name in that directory counts as not compiling.
    #[tokio::test]
    async fn dag_apply_gate_refuses_a_table_over_a_broken_directory_only_on_attributes()
    -> anyhow::Result<()> {
        // With `silver_model`, a group holds the name and runs its own model.
        for (duplicate, silver_model) in
            [(false, false), (false, true), (true, false), (true, true)]
        {
            // (scope, effect, extra, refused)
            for (scope, effect, extra, refused) in [
                (
                    "models = [\"countries\"], layer = \"silver\"",
                    "deny",
                    "",
                    true,
                ),
                ("models = [\"no_such_model\"]", "deny", "", false),
                (
                    "models = [\"no_such_model\"]",
                    "allow",
                    "verify_after = [\"row_count\"]\n",
                    false,
                ),
                // The bare name has no known blast radius, so this `allow`
                // tells whether the bare name was judged.
                (
                    if silver_model {
                        "models = [\"countries\"], max_downstreams = 5"
                    } else {
                        "models = [\"no_such_model\"], max_downstreams = 5"
                    },
                    "allow",
                    "",
                    false,
                ),
            ] {
                let dir = tempfile::tempdir()?;
                let root = dir.path();
                let config = seed_collision_project(root, silver_model)?;
                if duplicate {
                    std::fs::copy(root.join("gold/countries.sql"), root.join("gold/twin.sql"))?;
                    let twin = std::fs::read_to_string(root.join("gold/countries.toml"))?
                        .replace("countries_gold", "countries_twin");
                    std::fs::write(
                        root.join("gold/twin.toml"),
                        format!("name = \"countries\"\n{twin}"),
                    )?;
                } else {
                    std::fs::write(root.join("gold/wip.sql"), "SELECT 1\n")?;
                    std::fs::write(root.join("gold/wip.toml"), "not toml [")?;
                }
                human_rule(&config, scope, effect, extra)?;
                let plan_id = write_dag_plan(root, &config, PolicyPrincipal::Human)?;

                let outcome = apply_dag_plan_as_human(root, &config, &plan_id).await;
                let case =
                    format!("duplicate={duplicate} silver_model={silver_model} {scope} {effect}");
                match outcome {
                    Ok(_) => assert!(!refused, "{case}: must refuse"),
                    Err(e) => {
                        let msg = format!("{e:#}");
                        assert!(
                            refused && msg.contains("could not be established"),
                            "{case}: {msg}"
                        );
                    }
                }
            }
        }
        Ok(())
    }

    /// #3213: a table that a graph model's name holds is judged with that
    /// model's attributes, never by its bare name, so a rule that lets the
    /// model through lets the table through. `orders` sits outside the
    /// config's models directory (`gold/`), `totals` inside it.
    #[tokio::test]
    async fn dag_apply_gate_judges_a_table_of_a_graph_model_with_its_attributes()
    -> anyhow::Result<()> {
        let rule = |scope: &str, effect: &str| {
            format!(
                "\n[[policy.rules]]\nprincipal = \"human\"\ncapability = \"apply\"\n\
                 scope = {{ {scope} }}\neffect = \"{effect}\"\n"
            )
        };
        let names = "models = [\"orders\", \"totals\"]";
        for rules in [
            rule("any = true", "require_review") + &rule("layer = \"silver\"", "allow"),
            rule(
                &format!("{names}, exclude_classifications = [\"pii\"]"),
                "deny",
            ),
            rule(&format!("{names}, max_downstreams = 5"), "allow"),
            // Matches the bare names only, so it must add no required check.
            rule(
                &format!("{names}, exclude_classifications = [\"pii\"]"),
                "allow",
            ) + "verify_after = [\"row_count\"]\n",
        ] {
            let dir = tempfile::tempdir()?;
            let root = dir.path();
            let config = two_pipeline_dag_project(root)?;
            for (pipeline, name) in [("silver", "orders"), ("gold", "totals")] {
                let sidecar = root.join(pipeline).join(format!("{name}.toml"));
                let toml = std::fs::read_to_string(&sidecar)?;
                std::fs::write(
                    &sidecar,
                    format!(
                        "{toml}\n[tags]\nlayer = \"silver\"\n\n[classification]\nv = \"pii\"\n"
                    ),
                )?;
            }
            let mut toml = std::fs::read_to_string(&config)?;
            toml.push_str(
                "[pipeline.dq]\ntype = \"quality\"\ndepends_on = [\"silver\", \"gold\"]\n\
                 tables = [{ catalog = \"proj\", schema = \"marts\", table = \"orders\" }, \
                 { catalog = \"proj\", schema = \"marts\", table = \"totals\" }]\n\n\
                 [pipeline.dq.target]\nadapter = \"local\"\n\n\
                 [pipeline.dq.checks.quarantine]\nenabled = true\nmode = \"tag\"\n\n\
                 [policy]\nversion = 1\n",
            );
            toml.push_str(&rules);
            std::fs::write(&config, toml)?;
            let plan_id = write_dag_plan(root, &config, PolicyPrincipal::Human)?;

            if let Err(e) = apply_dag_plan_as_human(root, &config, &plan_id).await {
                let msg = format!("{e:#}");
                assert!(!msg.contains("policy"), "{rules}: {msg}");
            }
        }
        Ok(())
    }

    /// #3213: a table and a model of one name leave one decision row, so the
    /// review queue lists the plan whichever of the two needs the review, with
    /// the model the row stands for.
    #[tokio::test]
    async fn dag_apply_queues_a_review_for_a_name_a_table_and_a_model_share() -> anyhow::Result<()>
    {
        // (table, layer of its model in `silver/`, layer of its model in `gold/`)
        for (table, silver, gold) in [
            // The model the graph runs needs the review, the table does not.
            ("orders", Some("reviewed"), Some("other")),
            // The table does, the model does not.
            ("orders", Some("other"), Some("reviewed")),
            // One model, which the table names.
            ("totals", None, Some("reviewed")),
        ] {
            let dir = tempfile::tempdir()?;
            let root = dir.path();
            let config = two_pipeline_dag_project(root)?;
            if table == "orders" {
                for ext in ["sql", "toml"] {
                    std::fs::copy(
                        root.join(format!("silver/orders.{ext}")),
                        root.join(format!("gold/orders.{ext}")),
                    )?;
                }
            }
            for (pipeline, layer) in [("silver", silver), ("gold", gold)] {
                let Some(layer) = layer else { continue };
                let sidecar = root.join(pipeline).join(format!("{table}.toml"));
                let toml = std::fs::read_to_string(&sidecar)?;
                std::fs::write(&sidecar, format!("{toml}\n[tags]\nlayer = \"{layer}\"\n"))?;
            }
            let mut toml = std::fs::read_to_string(&config)?
                .replace("models = \"gold/**\"", "models = \"gold/totals*\"");
            toml.push_str(&format!(
                "[pipeline.dq]\ntype = \"quality\"\ndepends_on = [\"silver\", \"gold\"]\n\
                 tables = [{{ catalog = \"proj\", schema = \"marts\", table = \"{table}\" }}]\n\n\
                 [pipeline.dq.target]\nadapter = \"local\"\n\n\
                 [pipeline.dq.checks.quarantine]\nenabled = true\nmode = \"tag\"\n"
            ));
            std::fs::write(&config, toml)?;
            human_rule(&config, "layer = \"reviewed\"", "require_review", "")?;
            let plan_id = write_dag_plan(root, &config, PolicyPrincipal::Human)?;

            let case = format!("{table} silver={silver:?} gold={gold:?}");
            let err = apply_dag_plan_as_human(root, &config, &plan_id)
                .await
                .expect_err(&case);
            assert!(format!("{err:#}").contains("review"), "{case}: {err:#}");

            let state = root.join(".rocky-state.redb");
            let rows = rocky_core::state::StateStore::open(&state)?.list_policy_decisions()?;
            assert_eq!(
                rows.iter().filter(|row| row.model == table).count(),
                1,
                "{case}: {rows:?}"
            );
            let queue = crate::commands::review::compute_review_queue(
                root,
                &config,
                &state,
                &root.join("gold"),
            )?;
            assert_eq!(queue.total, 1, "{case}: {rows:?}");
            let entry = &queue.pending[0];
            assert_eq!(entry.plan_id, plan_id, "{case}");
            assert_eq!(entry.models, [table], "{case}");
            assert_eq!(entry.blast_radius, Some(0), "{case}");
        }
        Ok(())
    }

    /// #3213: each table's row holds its own stricter verdict. A table denied
    /// by its bare name does not hide the review another table's attributes
    /// call for.
    #[tokio::test]
    async fn dag_apply_records_the_stricter_verdict_of_each_table() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let root = dir.path();
        let config = seed_collision_project(root, false)?;
        {
            let name = "regions";
            std::fs::write(root.join(format!("seeds/{name}.csv")), "code\nEU\n")?;
            for (from, to) in [("seeds/countries", "seeds"), ("gold/countries", "gold")] {
                let toml = std::fs::read_to_string(root.join(format!("{from}.toml")))?
                    .replace("countries", name);
                std::fs::write(root.join(to).join(format!("{name}.toml")), toml)?;
            }
            std::fs::copy(
                root.join("gold/countries.sql"),
                root.join(format!("gold/{name}.sql")),
            )?;
        }
        human_rule(
            &config,
            "models = [\"countries\"], exclude_classifications = [\"pii\"]",
            "deny",
            "\n[[policy.rules]]\nprincipal = \"human\"\ncapability = \"apply\"\n\
             scope = { models = [\"regions\"], layer = \"gold\" }\neffect = \"require_review\"\n",
        )?;
        let plan_id = write_dag_plan(root, &config, PolicyPrincipal::Human)?;
        let err = apply_dag_plan_as_human(root, &config, &plan_id)
            .await
            .expect_err("the bare name is denied");
        assert!(format!("{err:#}").contains("policy DENIES"), "{err:#}");

        let rows = rocky_core::state::StateStore::open(&root.join(".rocky-state.redb"))?
            .list_policy_decisions()?;
        let effect = |name: &str| {
            let effects: Vec<_> = rows
                .iter()
                .filter(|row| row.model == name)
                .map(|row| row.effect)
                .collect();
            assert_eq!(effects.len(), 1, "{name}: {rows:?}");
            effects[0]
        };
        assert_eq!(effect("countries"), PolicyEffect::Deny);
        assert_eq!(effect("regions"), PolicyEffect::RequireReview);
        Ok(())
    }

    /// #3213: one row per name, the stricter, with the compiled models any of
    /// them named. An operational deny does not replace the policy verdict.
    #[test]
    fn staged_rows_keep_the_stricter_verdict_per_name() {
        let row = |effect, models: &[&str], fail_closed| PolicyDecisionRecord {
            approval: None,
            seq: 0,
            keys_recorded: true,
            fail_closed,
            models: models.iter().map(|m| (*m).to_owned()).collect(),
            timestamp: chrono::Utc::now(),
            plan_id: "p".to_string(),
            principal: PolicyPrincipal::Human,
            capability: PolicyCapability::Apply,
            model: "orders".to_string(),
            effect,
            rule_id: None,
            reason: String::new(),
            verify_after: Vec::new(),
            auto_apply: None,
            principal_ref: None,
        };
        use PolicyEffect::{Allow, Deny, RequireReview};
        let kept = |rows| -> Vec<(PolicyEffect, Vec<String>, bool)> {
            super::one_row_per_name(rows)
                .into_iter()
                .map(|row| (row.effect, row.models, row.fail_closed))
                .collect()
        };
        let orders = vec!["orders".to_string()];
        assert_eq!(
            kept(vec![
                row(RequireReview, &["orders"], false),
                row(Allow, &[], false)
            ]),
            [(RequireReview, orders.clone(), false)]
        );
        assert_eq!(
            kept(vec![
                row(Allow, &["orders"], false),
                row(RequireReview, &[], false)
            ]),
            [(RequireReview, orders.clone(), false)]
        );
        assert_eq!(
            kept(vec![
                row(RequireReview, &["orders"], false),
                row(Deny, &[], true)
            ]),
            [(RequireReview, orders.clone(), false), (Deny, orders, true)]
        );
        // The row of another view goes first, also when it is newer than the
        // kept one: the review queue reads the row recorded last.
        let first = row(RequireReview, &[], false);
        let mut second = row(Allow, &[], false);
        second.timestamp = first.timestamp + chrono::TimeDelta::seconds(1);
        second.reason = super::SECOND_VIEW_REASON.to_string();
        assert_eq!(
            kept(vec![first, second]),
            [(Allow, vec![], false), (RequireReview, vec![], false)]
        );
    }

    /// #3139: every group is evaluated before the verdict is enforced, so a
    /// `require_review` in one group does not hide a `deny` in another,
    /// whichever group comes first.
    #[tokio::test]
    async fn dag_apply_gate_keeps_the_strictest_verdict_of_all_groups() -> anyhow::Result<()> {
        for (review, deny) in [
            ("orders", "countries"),
            ("countries", "orders"),
            ("totals", "orders"),
            ("orders", "totals"),
        ] {
            let dir = tempfile::tempdir()?;
            let root = dir.path();
            let config = two_pipeline_dag_project(root)?;
            add_modelless_writes(root, &config)?;
            deny_human_apply(&config, deny)?;
            let mut toml = std::fs::read_to_string(&config)?;
            toml.push_str(&format!(
                "\n[[policy.rules]]\nprincipal = \"human\"\ncapability = \"apply\"\n\
                 scope = {{ models = [\"{review}\"] }}\neffect = \"require_review\"\n"
            ));
            std::fs::write(&config, toml)?;
            let plan_id = write_dag_plan(root, &config, PolicyPrincipal::Human)?;

            let msg = format!(
                "{:#}",
                apply_dag_plan_as_human(root, &config, &plan_id)
                    .await
                    .expect_err("one group denies")
            );
            assert!(
                msg.contains("policy DENIES") && msg.contains(&format!("'{deny}'")),
                "review {review}, deny {deny}: {msg}"
            );
            assert!(!root.join("proj.duckdb").exists(), "{msg}");
        }
        Ok(())
    }

    /// A project with no transformation pipeline: one seed, and a broken
    /// `models/` directory the DAG never reads.
    fn seed_only_project(root: &Path) -> anyhow::Result<PathBuf> {
        std::fs::create_dir_all(root.join("models"))?;
        std::fs::write(root.join("models/bad.sql"), "SELECT 1\n")?;
        std::fs::write(root.join("models/bad.toml"), "not toml [")?;
        std::fs::create_dir_all(root.join("seeds"))?;
        std::fs::write(root.join("seeds/countries.csv"), "code\nPT\n")?;
        let config = root.join("rocky.toml");
        std::fs::write(
            &config,
            format!(
                "[adapter.local]\ntype = \"duckdb\"\npath = \"{}\"\n\n\
                 [pipeline.dq]\ntype = \"quality\"\ntables = []\n\n\
                 [pipeline.dq.target]\nadapter = \"local\"\n\n[pipeline.dq.checks]\n",
                root.join("proj.duckdb").display(),
            ),
        )?;
        Ok(config)
    }

    /// #3139: a `models/` directory the DAG never reads cannot refuse the
    /// apply, and the seeds are still gated.
    #[tokio::test]
    async fn dag_apply_gate_reads_no_models_without_a_transformation_pipeline() -> anyhow::Result<()>
    {
        for (target, denied) in [("countries", true), ("something_else", false)] {
            let dir = tempfile::tempdir()?;
            let root = dir.path();
            let config = seed_only_project(root)?;
            deny_human_apply(&config, target)?;
            let plan_id = write_dag_plan(root, &config, PolicyPrincipal::Human)?;

            let outcome = apply_dag_plan_as_human(root, &config, &plan_id).await;
            let msg = match &outcome {
                Ok(_) => String::new(),
                Err(e) => format!("{e:#}"),
            };
            assert_eq!(msg.contains("policy DENIES"), denied, "{target}: {msg}");
            assert!(!msg.contains("model attributes"), "{target}: {msg}");
        }
        Ok(())
    }

    /// #3207: a model that depends on a seed compiles in the apply gate, with
    /// the names the DAG sub-runs use. Without them the gate refused with
    /// "unknown dependency". The `verify_after` lookup compiles the same way.
    #[tokio::test]
    async fn dag_apply_gate_knows_the_seeds_a_model_depends_on() -> anyhow::Result<()> {
        for denied in ["orders", "something_else"] {
            let dir = tempfile::tempdir()?;
            let root = dir.path();
            let config = two_pipeline_dag_project(root)?;
            std::fs::create_dir_all(root.join("seeds"))?;
            std::fs::write(root.join("seeds/countries.csv"), "code\nPT\n")?;
            std::fs::write(
                root.join("seeds/countries.toml"),
                "name = \"countries\"\n\n[target]\ncatalog = \"proj\"\n\
                 schema = \"seeds\"\ntable = \"countries\"\n",
            )?;
            let sidecar = root.join("silver/orders.toml");
            let body = std::fs::read_to_string(&sidecar)?
                .replace("depends_on = []", "depends_on = [\"countries\"]");
            std::fs::write(&sidecar, body)?;
            deny_human_apply(&config, denied)?;
            // A lookup that fails to compile would return every touched name.
            let mut toml = std::fs::read_to_string(&config)?;
            toml.push_str(
                "\n[[policy.rules]]\nprincipal = \"human\"\ncapability = \"apply\"\n\
                 scope = { models = [\"no_such_model\"] }\neffect = \"allow\"\n\
                 verify_after = [\"row_count\"]\n",
            );
            std::fs::write(&config, toml)?;

            // `rocky plan --dag` refuses this project before the gate, so the
            // gate is driven on its own.
            let run_plan = RunPlan {
                dag: true,
                ..minimal_run_plan()
            };
            let plan_id = write_plan(root, PlanKind::Run, &run_plan)?;
            let plan = read_plan(root, &plan_id)?;
            let cfg = rocky_core::config::load_rocky_config(&config)?;
            let dialects = super::super::compile::target_dialects(Some(&cfg), &config);
            let groups = super::dag_gate_groups(&cfg, &plan, &run_plan, root, &config)?;
            let checks = super::run_plan_verify_after(
                cfg.policy.as_ref(),
                PolicyPrincipal::Human,
                &groups,
                &dialects,
            );
            assert!(checks.is_empty(), "{checks:?}");
            let gate = super::evaluate_run_plan_gate(
                &cfg,
                groups,
                &plan_id,
                PolicyPrincipal::Human,
                &rocky_core::config::PrincipalRef::unnamed(),
                &root.join("state.redb"),
                &dialects,
            )
            .await?
            .gate;
            match gate {
                super::PolicyGate::Deny { model, reason, .. } => {
                    assert_eq!(denied, "orders", "{model}: {reason}");
                    assert_eq!(model, "orders", "{reason}");
                }
                other => assert_eq!(denied, "something_else", "{other:?}"),
            }
        }
        Ok(())
    }

    /// #3139: a `--dag` apply cannot run `verify_after`, so it refuses before
    /// any write instead of failing after it.
    #[tokio::test]
    async fn dag_apply_with_verify_after_refuses_before_any_write() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let root = dir.path();
        let config = seed_only_project(root)?;
        let mut toml = std::fs::read_to_string(&config)?;
        toml.push_str(
            r#"
[policy]
version = 1

[[policy.rules]]
principal = "human"
capability = "apply"
scope = { models = ["countries"] }
effect = "allow"
verify_after = ["row_count"]
"#,
        );
        std::fs::write(&config, toml)?;
        let plan_id = write_dag_plan(root, &config, PolicyPrincipal::Human)?;

        let err = apply_dag_plan_as_human(root, &config, &plan_id)
            .await
            .expect_err("verify_after cannot run on a --dag apply");
        let msg = format!("{err:#}");
        assert!(
            msg.contains("row_count") && msg.contains("Remove `verify_after`"),
            "{msg}"
        );
        assert!(!root.join("proj.duckdb").exists(), "{msg}");
        Ok(())
    }

    /// A plain (non-`--dag`) run plan for one transformation pipeline,
    /// persisted through the production capability path as `principal`.
    fn write_pipeline_plan(
        root: &Path,
        config: &Path,
        principal: PolicyPrincipal,
    ) -> anyhow::Result<String> {
        write_pipeline_plan_of(root, config, PlanKind::Run, principal)
    }

    fn write_pipeline_plan_of(
        root: &Path,
        config: &Path,
        kind: PlanKind,
        principal: PolicyPrincipal,
    ) -> anyhow::Result<String> {
        write_pipeline_plan_with(root, config, kind, principal, |_| {})
    }

    fn gold_run_plan() -> RunPlan {
        RunPlan {
            pipeline: Some("gold".to_string()),
            models: vec!["totals".to_string()],
            execution_layers: vec![vec!["totals".to_string()]],
            ..minimal_run_plan()
        }
    }

    /// [`write_pipeline_plan_of`], with `edit` applied to the capabilities
    /// before the plan is written (to model a plan an older binary wrote).
    fn write_pipeline_plan_with(
        root: &Path,
        config: &Path,
        kind: PlanKind,
        principal: PolicyPrincipal,
        edit: impl FnOnce(&mut crate::plan_store::EmbeddedCapabilities),
    ) -> anyhow::Result<String> {
        let rp = gold_run_plan();
        let cfg = rocky_core::config::load_optional_project_config(Some(config))?;
        let scope = super::super::approval_scope::approval_scope(cfg.as_ref(), config, &rp)?;
        let mut capabilities = super::super::plan::compute_embedded_capabilities_for_scope(
            config,
            Some(&scope),
            "HEAD",
            Some(&root.join("state.redb")),
            None,
            false,
        )?;
        assert!(capabilities.models_fingerprint.is_some());
        assert!(capabilities.models_only_fingerprint.is_some());
        edit(&mut capabilities);
        crate::plan_store::write_plan_governed(root, kind, &rp, principal, capabilities)
    }

    /// Run the apply-time models check on a persisted plan as `principal`.
    fn check_plan_models(
        root: &Path,
        config: &Path,
        plan_id: &str,
        principal: PolicyPrincipal,
    ) -> anyhow::Result<()> {
        let plan = crate::plan_store::read_plan(root, plan_id)?;
        let cfg = rocky_core::config::load_rocky_config(config)?;
        super::super::approval_scope::verify_plan_models_for_apply(
            &plan,
            plan_id,
            Some(&cfg),
            config,
            root,
            &gold_run_plan(),
            principal,
        )
    }

    /// The split by principal. A config change that leaves the models alone
    /// (here an unrelated pipeline's settings) passes a person's check, and
    /// refuses an agent's with `plan_config_changed`, not
    /// `plan_models_changed`. A model edit refuses both with
    /// `plan_models_changed`.
    #[test]
    fn a_config_only_change_refuses_an_agent_but_not_a_person() -> anyhow::Result<()> {
        use super::super::approval_scope::{PLAN_CONFIG_CHANGED, PLAN_MODELS_CHANGED};
        let dir = tempfile::tempdir()?;
        let root = dir.path();
        let config = two_pipeline_dag_project(root)?;
        let plan_id = write_pipeline_plan(root, &config, PolicyPrincipal::Human)?;
        check_plan_models(root, &config, &plan_id, PolicyPrincipal::Human)?;
        check_plan_models(root, &config, &plan_id, PolicyPrincipal::Agent)?;

        let toml = std::fs::read_to_string(&config)?;
        let edited = toml.replacen(
            "[pipeline.silver.target.governance]\nauto_create_catalogs = true",
            "[pipeline.silver.target.governance]\nauto_create_catalogs = false",
            1,
        );
        assert_ne!(edited, toml, "the fixture must change");
        std::fs::write(&config, edited)?;

        check_plan_models(root, &config, &plan_id, PolicyPrincipal::Human)
            .expect("a person's check compares the models only");
        let msg = format!(
            "{:#}",
            check_plan_models(root, &config, &plan_id, PolicyPrincipal::Agent)
                .expect_err("an agent's check compares the config too")
        );
        assert!(msg.starts_with(PLAN_CONFIG_CHANGED), "{msg}");

        std::fs::write(root.join("gold/totals.sql"), "SELECT 3 AS v\n")?;
        for principal in [PolicyPrincipal::Human, PolicyPrincipal::Agent] {
            let msg = format!(
                "{:#}",
                check_plan_models(root, &config, &plan_id, principal).expect_err("edited")
            );
            assert!(msg.starts_with(PLAN_MODELS_CHANGED), "{principal:?}: {msg}");
        }
        Ok(())
    }

    /// #2326: an agent-kind plan (`ai_authored` applies as an agent whoever
    /// runs it) made in one environment and applied from another, such as the
    /// browser UI's `rocky serve`.
    ///
    /// A credential `${VAR}` that resolves differently there (a token) does
    /// not refuse the apply: a credential is a `RedactedString`, which the
    /// config identity hashes as `"***"`. A target `${VAR}` that resolves
    /// differently (the host, the warehouse's `http_path`) still refuses with
    /// `plan_config_changed`, because that apply would write to another
    /// warehouse than the one the plan was made for.
    ///
    /// The plan is made from literal values. The apply-time config is built
    /// the way `${VAR}` substitution builds it, with the value from the
    /// environment, so the test also shows that the identity hashes a
    /// target field by its value, not by its `${NAME}` placeholder.
    #[test]
    fn an_agent_plan_ignores_a_credential_env_value_but_not_a_target_one() -> anyhow::Result<()> {
        use super::super::approval_scope::PLAN_CONFIG_CHANGED;
        use rocky_core::env_string::EnvString;
        use rocky_core::redacted::RedactedString;
        let dir = tempfile::tempdir()?;
        let root = dir.path();
        let config = two_pipeline_dag_project(root)?;
        let mut toml = std::fs::read_to_string(&config)?;
        toml.push_str(
            "[adapter.wh]\ntype = \"databricks\"\nhost = \"a.example.com\"\n\
             http_path = \"/sql/1.0/warehouses/aaaa\"\ntoken = \"dapi_plan_shell_token\"\n",
        );
        std::fs::write(&config, toml)?;
        let plan_id =
            write_pipeline_plan_of(root, &config, PlanKind::AiAuthored, PolicyPrincipal::Agent)?;
        let plan = crate::plan_store::read_plan(root, &plan_id)?;
        assert_eq!(
            plan.enforcement_principal(PolicyPrincipal::Human),
            PolicyPrincipal::Agent,
            "an ai_authored plan applies as an agent even when a person applies it"
        );

        // The apply environment: `host`, `http_path` and `token` all come
        // from `${VAR}`s. `token` resolves to another value than at plan time.
        let apply_env =
            |host: &str, http_path: &str| -> anyhow::Result<rocky_core::config::RockyConfig> {
                let mut cfg = rocky_core::config::load_rocky_config(&config)?;
                let wh = cfg.adapters.get_mut("wh").expect("wh adapter");
                wh.host = Some(EnvString::substituted("DATABRICKS_HOST", host));
                wh.http_path = Some(EnvString::substituted("DATABRICKS_HTTP_PATH", http_path));
                wh.token = Some(RedactedString::new("dapi_ui_serve_token".to_string()));
                Ok(cfg)
            };
        let check = |cfg: &rocky_core::config::RockyConfig| {
            super::super::approval_scope::verify_plan_models_for_apply(
                &plan,
                &plan_id,
                Some(cfg),
                &config,
                root,
                &gold_run_plan(),
                PolicyPrincipal::Agent,
            )
        };

        check(&apply_env("a.example.com", "/sql/1.0/warehouses/aaaa")?)
            .map_err(|e| anyhow::anyhow!("a different token alone must not refuse: {e:#}"))?;

        for (label, cfg) in [
            (
                "host",
                apply_env("b.example.com", "/sql/1.0/warehouses/aaaa")?,
            ),
            (
                "http_path",
                apply_env("a.example.com", "/sql/1.0/warehouses/bbbb")?,
            ),
        ] {
            let msg = format!(
                "{:#}",
                check(&cfg).expect_err("a different target must refuse an agent's apply")
            );
            assert!(msg.starts_with(PLAN_CONFIG_CHANGED), "{label}: {msg}");
        }
        Ok(())
    }

    /// A relative project root other than `.` is joined to the scope once.
    /// The config-derived directory (`<root>/gold`) is already anchored by
    /// the config path; anchoring it again (`<root>/<root>/gold`) finds no
    /// models and refuses an unchanged plan.
    #[test]
    fn a_relative_root_anchors_the_scope_once() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let proj = dir.path().join("proj");
        std::fs::create_dir(&proj)?;
        // The same directory, spelled relative to the process cwd without
        // changing it: climb to `/`, then descend into the temp dir.
        let cwd = std::env::current_dir()?;
        let mut relative = PathBuf::new();
        for _ in cwd.components().skip(1) {
            relative.push("..");
        }
        let root = relative.join(proj.strip_prefix("/")?);
        assert!(root.is_relative() && root != Path::new("."));
        let config = two_pipeline_dag_project(&root)?;
        assert!(config.is_relative());
        let plan_id = write_pipeline_plan(&root, &config, PolicyPrincipal::Human)?;
        for principal in [PolicyPrincipal::Human, PolicyPrincipal::Agent] {
            check_plan_models(&root, &config, &plan_id, principal)
                .map_err(|e| anyhow::anyhow!("{principal:?}: {e:#}"))?;
        }
        Ok(())
    }

    /// `rocky apply` called with a project root that is not the process cwd
    /// (as `rocky fulfill`'s typed apply can be) and a relative config path
    /// resolves the config once, against the root, for the policy gate, the
    /// models check and the run. The test process runs in the crate
    /// directory, which has no `rocky.toml` and no `gold/`: resolved against
    /// the cwd, the config does not load.
    #[tokio::test]
    async fn a_relative_config_path_resolves_against_the_project_root() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let root = dir.path();
        let config = two_pipeline_dag_project(root)?;
        let plan_id = write_pipeline_plan(root, &config, PolicyPrincipal::Human)?;
        let cwd = std::env::current_dir()?;
        assert!(
            !cwd.join("rocky.toml").exists() && !cwd.join("gold").exists(),
            "the cwd must hold neither the config nor the models"
        );
        super::run_apply_core_in(
            root,
            Path::new("rocky.toml"),
            &plan_id,
            &root.join("state.redb"),
            PolicyPrincipal::Human,
            &rocky_core::config::PrincipalRef::unnamed(),
            None,
            true,
            crate::commands::apply::ApplyTests::FromConfig,
        )
        .await?;
        Ok(())
    }

    /// A plan that names its own relative `--models` directory, applied with
    /// a relative project root that is not the process cwd (as `rocky
    /// fulfill`'s typed apply can be): the policy gate, the models check and
    /// the run all read `<root>/gold`. Read against the cwd, the gate
    /// compiles a directory that does not exist and the `[policy]` block
    /// refuses the apply; the run fails with `models directory 'gold' not
    /// found` (#2328).
    #[cfg(all(unix, feature = "duckdb"))]
    #[tokio::test]
    async fn a_plan_named_models_dir_is_read_under_the_project_root() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let proj = dir.path().join("proj");
        std::fs::create_dir(&proj)?;
        let cwd = std::env::current_dir()?;
        let mut relative = PathBuf::new();
        for _ in cwd.components().skip(1) {
            relative.push("..");
        }
        let root = relative.join(proj.strip_prefix("/")?);
        assert!(root.is_relative() && root != Path::new("."));
        assert!(
            !cwd.join("gold").exists(),
            "the cwd must not hold the plan's models directory"
        );
        let config = two_pipeline_dag_project(&root)?;
        let mut toml = std::fs::read_to_string(&config)?;
        toml.push_str("[policy]\nversion = 1\ndefault_agent_effect = \"deny\"\n");
        std::fs::write(&config, toml)?;

        let rp = RunPlan {
            model: Some("totals".to_string()),
            models_dir: Some("gold".to_string()),
            ..gold_run_plan()
        };
        let cfg = rocky_core::config::load_rocky_config(&config)?;
        let scope =
            super::super::approval_scope::approval_scope_at(Some(&cfg), &root, &config, &rp)?;
        assert_eq!(scope.units[0].models_dir, root.join("gold"));
        let capabilities = super::super::plan::compute_embedded_capabilities_for_scope(
            &config,
            Some(&scope),
            "HEAD",
            Some(&root.join("state.redb")),
            None,
            false,
        )?;
        let plan_id = crate::plan_store::write_plan_governed(
            &root,
            PlanKind::Run,
            &rp,
            PolicyPrincipal::Human,
            capabilities,
        )?;

        super::run_apply_core_in(
            &root,
            &config,
            &plan_id,
            &root.join("state.redb"),
            PolicyPrincipal::Human,
            &rocky_core::config::PrincipalRef::unnamed(),
            None,
            true,
            crate::commands::apply::ApplyTests::FromConfig,
        )
        .await?;
        let db = rocky_duckdb::DuckDbConnector::open(&root.join("proj.duckdb"))?;
        assert_eq!(
            db.execute_sql("SELECT v FROM marts.totals")?.rows,
            vec![vec![serde_json::json!("2")]],
            "the run must execute `<root>/gold/totals`"
        );
        Ok(())
    }

    /// #2328: the directory an apply hands `run`. A plan-named directory is
    /// joined to the root. With none, `run` reads a bare `models` for
    /// `--model` and `--all` when no pipeline glob applies, so that is
    /// replaced by the gate's `<root>/models`. Everywhere else `run` keeps
    /// `None`: it keys checks on whether a directory was passed, and a
    /// directory would override a pipeline glob.
    #[test]
    fn run_models_dir_anchors_only_where_run_reads_a_directory() {
        let root = Path::new("rel/proj");
        let gate_dir = root.join("models");
        let named = RunPlan {
            models_dir: Some("gold".to_string()),
            ..minimal_run_plan()
        };
        assert_eq!(
            super::run_models_dir(root, &named, &root.join("gold"), None),
            Some(root.join("gold"))
        );
        for plan in [
            RunPlan {
                model: Some("m".to_string()),
                ..minimal_run_plan()
            },
            RunPlan {
                run_all: true,
                ..minimal_run_plan()
            },
        ] {
            assert_eq!(
                super::run_models_dir(root, &plan, &gate_dir, None),
                Some(gate_dir.clone())
            );
            assert_eq!(
                super::run_models_dir(root, &plan, &gate_dir, Some("rel/proj/models/**")),
                None,
                "a pipeline glob is never overridden"
            );
        }
        assert_eq!(
            super::run_models_dir(root, &minimal_run_plan(), &gate_dir, None),
            None,
            "a replication-only plan passes no directory"
        );
    }

    /// The hazard behind #2328: `<cwd>/<dir>` exists and holds a DIFFERENT
    /// model of the same name. The gate and the models check read
    /// `<root>/<dir>`, so the run must execute that model too, not the cwd's.
    /// Read against the cwd, the apply passes the gate on one model and
    /// materializes the other.
    #[cfg(all(unix, feature = "duckdb"))]
    #[tokio::test]
    async fn the_run_executes_the_models_the_gate_checked() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let proj = dir.path().join("proj");
        std::fs::create_dir(&proj)?;
        let cwd = std::env::current_dir()?;
        let mut relative = PathBuf::new();
        for _ in cwd.components().skip(1) {
            relative.push("..");
        }
        let root = relative.join(proj.strip_prefix("/")?);
        let config = two_pipeline_dag_project(&root)?;

        // A uniquely named directory in the cwd (removed on drop), so no
        // other test sees it. The plan names it relative, and it exists
        // under both the cwd and the root, with different `totals` models.
        let decoy = tempfile::Builder::new()
            .prefix("apply-root-decoy-")
            .tempdir_in(&cwd)?;
        let models_dir = PathBuf::from(decoy.path().file_name().context("decoy name")?);
        let totals = |base: &Path, column: &str| -> anyhow::Result<()> {
            std::fs::create_dir_all(base)?;
            std::fs::write(base.join("totals.sql"), format!("SELECT 2 AS {column}\n"))?;
            std::fs::write(
                base.join("totals.toml"),
                "depends_on = []\n\n[strategy]\ntype = \"full_refresh\"\n\n\
                 [target]\ncatalog = \"proj\"\nschema = \"marts\"\ntable = \"totals\"\n",
            )?;
            Ok(())
        };
        totals(&root.join(&models_dir), "checked")?;
        totals(&cwd.join(&models_dir), "unchecked")?;

        let rp = RunPlan {
            model: Some("totals".to_string()),
            models_dir: Some(models_dir.to_string_lossy().into_owned()),
            ..gold_run_plan()
        };
        let cfg = rocky_core::config::load_rocky_config(&config)?;
        let scope =
            super::super::approval_scope::approval_scope_at(Some(&cfg), &root, &config, &rp)?;
        let capabilities = super::super::plan::compute_embedded_capabilities_for_scope(
            &config,
            Some(&scope),
            "HEAD",
            Some(&root.join("state.redb")),
            None,
            false,
        )?;
        let plan_id = crate::plan_store::write_plan_governed(
            &root,
            PlanKind::Run,
            &rp,
            PolicyPrincipal::Human,
            capabilities,
        )?;
        super::run_apply_core_in(
            &root,
            &config,
            &plan_id,
            &root.join("state.redb"),
            PolicyPrincipal::Human,
            &rocky_core::config::PrincipalRef::unnamed(),
            None,
            true,
            crate::commands::apply::ApplyTests::FromConfig,
        )
        .await?;
        let db = rocky_duckdb::DuckDbConnector::open(&root.join("proj.duckdb"))?;
        assert_eq!(
            db.execute_sql("SELECT * FROM marts.totals")?.columns,
            vec!["checked".to_string()],
            "the run must execute the root's `totals`, the model the gate checked"
        );
        Ok(())
    }

    /// The #2336 / #2340 fixture: a project under a relative root that is not
    /// the cwd, and a models directory name that exists under both. Only the
    /// cwd's `totals` carries a `pii` column, and the policy denies agent
    /// changes to `pii` models. Returns the two temp dirs (keep them alive),
    /// the root, its config and the models directory name.
    #[cfg(all(unix, feature = "duckdb"))]
    fn backfill_root_decoy_project() -> anyhow::Result<(
        tempfile::TempDir,
        tempfile::TempDir,
        PathBuf,
        PathBuf,
        PathBuf,
    )> {
        let dir = tempfile::tempdir()?;
        let proj = dir.path().join("proj");
        std::fs::create_dir(&proj)?;
        let cwd = std::env::current_dir()?;
        let mut relative = PathBuf::new();
        for _ in cwd.components().skip(1) {
            relative.push("..");
        }
        let root = relative.join(proj.strip_prefix("/")?);
        assert!(root.is_relative() && root != Path::new("."));
        let config = two_pipeline_dag_project(&root)?;
        let mut toml = std::fs::read_to_string(&config)?;
        toml.push_str("[policy]\nversion = 1\ndefault_agent_effect = \"allow\"\n");
        for capability in [
            "apply",
            "backfill",
            "schema_change.additive",
            "schema_change.breaking",
        ] {
            toml.push_str(&format!(
                "\n[[policy.rules]]\nprincipal = \"agent\"\ncapability = \"{capability}\"\n\
                 scope = {{ classifications = [\"pii\"] }}\neffect = \"deny\"\n"
            ));
        }
        std::fs::write(&config, toml)?;

        let decoy = tempfile::Builder::new()
            .prefix("backfill-root-decoy-")
            .tempdir_in(&cwd)?;
        let models_dir = PathBuf::from(decoy.path().file_name().context("decoy name")?);
        let totals = |base: &Path, column: &str, extra: &str| -> anyhow::Result<()> {
            std::fs::create_dir_all(base)?;
            std::fs::write(base.join("totals.sql"), format!("SELECT 2 AS {column}\n"))?;
            std::fs::write(
                base.join("totals.toml"),
                format!(
                    "depends_on = []\n\n[strategy]\ntype = \"full_refresh\"\n\n\
                     [target]\ncatalog = \"proj\"\nschema = \"marts\"\ntable = \"totals\"\n{extra}"
                ),
            )?;
            Ok(())
        };
        totals(&root.join(&models_dir), "checked", "")?;
        totals(
            &cwd.join(&models_dir),
            "unchecked",
            "\n[classification]\nunchecked = \"pii\"\n",
        )?;
        // A backfill does not create schemas: the closure was built before.
        rocky_duckdb::DuckDbConnector::open(&root.join("proj.duckdb"))?
            .execute_sql("CREATE SCHEMA IF NOT EXISTS marts")?;
        Ok((dir, decoy, root, config, models_dir))
    }

    /// #2336: the backfill twin of the test above. `<cwd>/<dir>` and
    /// `<root>/<dir>` hold DIFFERENT `totals` models. Only the cwd's carries
    /// a `pii` column, and the policy denies `pii` models. The policy gate
    /// must read the root's (no `pii`, so it allows) and the backfill must
    /// rebuild the root's. Read against the cwd, the gate denies the apply,
    /// or the run materializes the `unchecked` column.
    #[cfg(all(unix, feature = "duckdb"))]
    #[tokio::test]
    async fn a_backfill_gates_and_runs_the_models_under_the_project_root() -> anyhow::Result<()> {
        let (_dir, _decoy, root, config, models_dir) = backfill_root_decoy_project()?;

        let rp = RunPlan {
            models_dir: Some(models_dir.to_string_lossy().into_owned()),
            ..gold_run_plan()
        };
        let scope = super::super::approval_scope::ApprovalScope {
            dag: false,
            units: vec![super::super::approval_scope::ScopeUnit {
                pipeline: None,
                models_dir: super::backfill_models_dir(&root, &rp),
                models_glob: None,
            }],
            seeds_dir: None,
            target_dialects: Default::default(),
        };
        let capabilities = super::super::plan::compute_embedded_capabilities_for_scope(
            &config,
            Some(&scope),
            "HEAD",
            Some(&root.join("state.redb")),
            None,
            false,
        )?;
        let plan_id = crate::plan_store::write_plan_governed(
            &root,
            PlanKind::Backfill,
            &rp,
            PolicyPrincipal::Agent,
            capabilities,
        )?;
        crate::commands::review::write_test_review_marker(&root, &plan_id);

        super::run_apply_core_in(
            &root,
            &config,
            &plan_id,
            &root.join("state.redb"),
            PolicyPrincipal::Agent,
            &rocky_core::config::PrincipalRef::unnamed(),
            None,
            true,
            crate::commands::apply::ApplyTests::FromConfig,
        )
        .await?;
        let db = rocky_duckdb::DuckDbConnector::open(&root.join("proj.duckdb"))?;
        assert_eq!(
            db.execute_sql("SELECT * FROM marts.totals")?.columns,
            vec!["checked".to_string()],
            "the backfill must rebuild the root's `totals`, the model the gate checked"
        );
        Ok(())
    }

    /// #2340: making a backfill plan reads the models under the project root,
    /// as applying it does. `<cwd>/<dir>` and `<root>/<dir>` hold different
    /// `totals` models. The plan is made through `rocky backfill`'s own path
    /// with a root that is not the cwd, keeps `<dir>` root-relative, and its
    /// apply rebuilds the root's `totals`. Planned against the cwd, the plan
    /// binds the cwd's `totals`, so the apply refuses it as changed.
    #[cfg(all(unix, feature = "duckdb"))]
    #[tokio::test]
    async fn a_backfill_plan_reads_the_models_under_the_project_root() -> anyhow::Result<()> {
        let (_dir, _decoy, root, _config, models_dir) = backfill_root_decoy_project()?;
        // Both sides take the config path relative to the root, as the CLI's
        // `--config rocky.toml` is.
        let config = Path::new("rocky.toml");
        let state = root.join("state.redb");

        crate::commands::backfill::run_backfill_in(
            &root,
            config,
            &state,
            &models_dir,
            &["totals".to_string()],
            false,
            None,
            None,
            true,
            &rocky_core::config::PrincipalRef::unnamed(),
            true,
        )
        .await?;
        let plan_ids: Vec<String> = std::fs::read_dir(root.join(".rocky").join("plans"))?
            .filter_map(Result::ok)
            .filter_map(|e| {
                e.file_name()
                    .into_string()
                    .ok()?
                    .strip_suffix(".json")
                    .map(str::to_string)
            })
            .collect();
        let [plan_id] = plan_ids.as_slice() else {
            anyhow::bail!("expected one backfill plan, found {plan_ids:?}");
        };
        let plan = crate::plan_store::read_plan(&root, plan_id)?;
        let run_plan: RunPlan = serde_json::from_value(plan.payload.clone())?;
        assert_eq!(
            run_plan.models_dir.as_deref(),
            Some(&*models_dir.to_string_lossy()),
            "the plan keeps the directory root-relative, for apply to join to the root"
        );
        crate::commands::review::write_test_review_marker(&root, plan_id);

        super::run_apply_core_in(
            &root,
            config,
            plan_id,
            &state,
            PolicyPrincipal::Agent,
            &rocky_core::config::PrincipalRef::unnamed(),
            None,
            true,
            crate::commands::apply::ApplyTests::FromConfig,
        )
        .await?;
        let db = rocky_duckdb::DuckDbConnector::open(&root.join("proj.duckdb"))?;
        assert_eq!(
            db.execute_sql("SELECT * FROM marts.totals")?.columns,
            vec!["checked".to_string()],
            "plan and apply must both read the root's `totals`"
        );
        Ok(())
    }

    /// A plan with a fingerprint but no source-schema snapshot predates the
    /// check: it refuses with `plan_snapshot_missing` and says to plan again
    /// because of that, not "models changed". So does a person's apply of a
    /// plan with no models-only fingerprint. An agent's apply of that plan
    /// still runs the full check, which passes.
    #[test]
    fn a_plan_that_predates_the_check_refuses_with_snapshot_missing() -> anyhow::Result<()> {
        use super::super::approval_scope::PLAN_SNAPSHOT_MISSING;
        let dir = tempfile::tempdir()?;
        let root = dir.path();
        let config = two_pipeline_dag_project(root)?;

        let no_snapshot =
            write_pipeline_plan_with(root, &config, PlanKind::Run, PolicyPrincipal::Human, |c| {
                c.reviewed_source_schemas = None;
            })?;
        for principal in [PolicyPrincipal::Human, PolicyPrincipal::Agent] {
            let msg = format!(
                "{:#}",
                check_plan_models(root, &config, &no_snapshot, principal).expect_err("no snapshot")
            );
            assert!(
                msg.starts_with(PLAN_SNAPSHOT_MISSING),
                "{principal:?}: {msg}"
            );
            assert!(msg.contains("predates"), "{msg}");
            assert!(!msg.contains("models changed"), "{msg}");
        }

        let no_models_only =
            write_pipeline_plan_with(root, &config, PlanKind::Run, PolicyPrincipal::Human, |c| {
                c.models_only_fingerprint = None;
            })?;
        let msg = format!(
            "{:#}",
            check_plan_models(root, &config, &no_models_only, PolicyPrincipal::Human)
                .expect_err("no models-only fingerprint")
        );
        assert!(msg.starts_with(PLAN_SNAPSHOT_MISSING), "{msg}");
        check_plan_models(root, &config, &no_models_only, PolicyPrincipal::Agent)
            .expect("an agent's full check does not need the models-only fingerprint");
        Ok(())
    }

    /// The AI-authored apply path re-checks too, after its review-marker
    /// gate: an approved AI plan whose model was edited afterwards refuses
    /// with `plan_models_changed` for a human applier.
    #[tokio::test]
    async fn approved_ai_authored_plan_refuses_when_its_models_changed() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let root = dir.path();
        let config = two_pipeline_dag_project(root)?;
        let plan_id =
            write_pipeline_plan_of(root, &config, PlanKind::AiAuthored, PolicyPrincipal::Agent)?;
        super::super::review::write_test_review_marker(root, &plan_id);
        std::fs::write(root.join("gold/totals.sql"), "SELECT 3 AS v\n")?;

        let err = super::run_apply_ai_authored_plan(
            root,
            &config,
            &plan_id,
            &root.join(".rocky-state.redb"),
            PolicyPrincipal::Human,
            &rocky_core::config::PrincipalRef::unnamed(),
            false,
            crate::commands::apply::ApplyTests::FromConfig,
        )
        .await
        .expect_err("a changed AI plan must refuse");
        let msg = format!("{err:#}");
        assert!(
            msg.starts_with(super::super::approval_scope::PLAN_MODELS_CHANGED),
            "{msg}"
        );
        assert!(!root.join("proj.duckdb").exists());
        Ok(())
    }

    /// **Apply re-checks the reviewed models for a person too.** A human
    /// apply of a plain run plan whose model was edited, added or removed
    /// after planning refuses with `plan_models_changed`, before the policy
    /// gate and before the warehouse is opened. `run` recompiles the models
    /// on disk, so without this the edited model would run.
    #[tokio::test]
    async fn human_apply_refuses_a_plan_whose_models_changed() -> anyhow::Result<()> {
        type Edit = fn(&Path) -> std::io::Result<()>;
        let edits: [(&str, Edit); 3] = [
            ("changed", |root| {
                std::fs::write(root.join("gold/totals.sql"), "SELECT 3 AS v\n")
            }),
            ("added", |root| {
                std::fs::write(root.join("gold/extra.sql"), "SELECT 4 AS v\n")?;
                std::fs::write(
                    root.join("gold/extra.toml"),
                    std::fs::read_to_string(root.join("gold/totals.toml"))?
                        .replace("table = \"totals\"", "table = \"extra\""),
                )
            }),
            ("removed", |root| {
                std::fs::remove_file(root.join("gold/totals.sql"))?;
                std::fs::remove_file(root.join("gold/totals.toml"))
            }),
        ];
        for (label, edit) in edits {
            let dir = tempfile::tempdir()?;
            let root = dir.path();
            let config = two_pipeline_dag_project(root)?;
            let plan_id = write_pipeline_plan(root, &config, PolicyPrincipal::Human)?;
            edit(root)?;

            let err = apply_dag_plan_as_human(root, &config, &plan_id)
                .await
                .expect_err("a human apply of a changed plan must refuse");
            let msg = format!("{err:#}");
            assert!(
                msg.starts_with(super::super::approval_scope::PLAN_MODELS_CHANGED),
                "{label}: {msg}"
            );
            assert!(
                !root.join("proj.duckdb").exists(),
                "{label}: refused before the warehouse is opened"
            );
        }
        Ok(())
    }

    /// The other half: an unchanged plain run plan applies for a human, and
    /// builds its model. The re-check must not refuse a plan whose models
    /// still match.
    #[tokio::test]
    async fn human_apply_of_an_unchanged_plan_proceeds() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let root = dir.path();
        let config = two_pipeline_dag_project(root)?;
        let plan_id = write_pipeline_plan(root, &config, PolicyPrincipal::Human)?;

        apply_dag_plan_as_human(root, &config, &plan_id)
            .await
            .expect("an unchanged plan must apply");

        let adapter =
            rocky_duckdb::adapter::DuckDbWarehouseAdapter::open(&root.join("proj.duckdb"))?;
        let conn = adapter.shared_connector();
        let guard = conn.lock().unwrap();
        let rows = guard.execute_sql("SELECT v FROM proj.marts.totals")?;
        assert_eq!(rows.rows.len(), 1, "totals materialized");
        Ok(())
    }

    /// An agent applying a reviewed `--dag` plan is still refused: the DAG's
    /// sub-runs carry no governance context, so the governed DAG guard stands.
    #[tokio::test]
    async fn agent_apply_of_a_reviewed_dag_plan_is_still_refused() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let root = dir.path();
        let config = two_pipeline_dag_project(root)?;
        let plan_id = write_dag_plan(root, &config, PolicyPrincipal::Agent)?;
        super::super::review::write_test_review_marker(root, &plan_id);
        let err = super::run_apply_run_plan(
            root,
            &config,
            &plan_id,
            &root.join(".rocky-state.redb"),
            PolicyPrincipal::Agent,
            &rocky_core::config::PrincipalRef::unnamed(),
            false,
            crate::commands::apply::ApplyTests::FromConfig,
        )
        .await
        .expect_err("an agent --dag apply is not policy-gated, so it is refused");
        assert!(
            format!("{err:#}").contains("a `--dag` apply is not yet policy-gated"),
            "{err:#}"
        );
        assert!(!root.join("proj.duckdb").exists());
        Ok(())
    }

    /// #1173: plans persisted before the plan-time `--model` + `--dag`
    /// rejection must also fail closed at apply time. The check deliberately
    /// runs before config loading, proving this invalid legacy shape cannot
    /// reach the full-DAG dispatcher or produce apply-time side effects.
    #[tokio::test]
    async fn persisted_model_and_dag_plan_is_refused_before_config_load() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let mut rp = minimal_run_plan();
        rp.model = Some("orders".to_string());
        rp.dag = true;
        let plan_id = write_plan(dir.path(), PlanKind::Run, &rp)?;
        let state = dir.path().join("state.redb");

        // No rocky.toml is written. If the guard moves after config loading or
        // disappears, this fails for the wrong reason instead of naming the
        // contradictory persisted flags.
        let err = super::run_apply_run_plan(
            dir.path(),
            &dir.path().join("rocky.toml"),
            &plan_id,
            &state,
            PolicyPrincipal::Human,
            &rocky_core::config::PrincipalRef::unnamed(),
            true,
            crate::commands::apply::ApplyTests::FromConfig,
        )
        .await
        .expect_err("a persisted --model + --dag plan must be refused");
        assert_eq!(
            err.to_string(),
            format!(
                "plan '{plan_id}' sets both a model selector and --dag; the DAG runner ignores \
                 the model selector. Re-plan without --dag."
            )
        );
        assert!(
            !state.exists(),
            "the invalid plan must be rejected before state is opened or mutated"
        );
        Ok(())
    }

    /// #1543 follow-up, same shape as the `--model` case above: `rocky plan`
    /// now rejects `--dag` with a resume flag at parse time, but a plan written
    /// by an older binary is on-disk JSON. The DAG arm never replays the resume
    /// into its sub-runs, so applying one rebuilt every pipeline from scratch
    /// and reported success. Both spellings must refuse before config loading.
    #[tokio::test]
    async fn persisted_resume_and_dag_plan_is_refused_before_config_load() -> anyhow::Result<()> {
        for label in ["--resume", "--resume-latest"] {
            let dir = tempfile::tempdir()?;
            let mut rp = minimal_run_plan();
            rp.dag = true;
            if label == "--resume" {
                rp.resume = Some("run-20260101-000000-000".to_string());
            } else {
                rp.resume_latest = true;
            }
            let plan_id = write_plan(dir.path(), PlanKind::Run, &rp)?;
            let state = dir.path().join("state.redb");

            // No rocky.toml, exactly as above: the guard must fire ahead of the
            // config load, not somewhere inside the DAG dispatch.
            let err = super::run_apply_run_plan(
                dir.path(),
                &dir.path().join("rocky.toml"),
                &plan_id,
                &state,
                PolicyPrincipal::Human,
                &rocky_core::config::PrincipalRef::unnamed(),
                true,
                crate::commands::apply::ApplyTests::FromConfig,
            )
            .await
            .expect_err("a persisted resume + --dag plan must be refused");
            assert_eq!(
                err.to_string(),
                format!(
                    "plan '{plan_id}' sets both a resume flag and --dag; the DAG runner ignores \
                     the resume flag and would rebuild every pipeline from scratch. Re-plan \
                     without --dag to resume a replication run."
                ),
                "{label} must name the contradictory persisted flags"
            );
            assert!(
                !state.exists(),
                "{label}: the invalid plan must be rejected before state is opened or mutated"
            );
        }
        Ok(())
    }

    /// The persisted half of the dual-selector rejection. `--resume` and
    /// `--resume-latest` together never name one run: the resolver takes
    /// `resume_latest` and drops the id. Parse time covers new invocations;
    /// this covers a plan an older binary wrote.
    #[tokio::test]
    async fn persisted_dual_resume_selectors_are_refused_before_config_load() -> anyhow::Result<()>
    {
        let dir = tempfile::tempdir()?;
        let mut rp = minimal_run_plan();
        rp.resume = Some("run-20260101-000000-000".to_string());
        rp.resume_latest = true;
        let plan_id = write_plan(dir.path(), PlanKind::Run, &rp)?;
        let state = dir.path().join("state.redb");

        let err = super::run_apply_run_plan(
            dir.path(),
            &dir.path().join("rocky.toml"),
            &plan_id,
            &state,
            PolicyPrincipal::Human,
            &rocky_core::config::PrincipalRef::unnamed(),
            true,
            crate::commands::apply::ApplyTests::FromConfig,
        )
        .await
        .expect_err("a persisted dual-selector plan must be refused");
        assert_eq!(
            err.to_string(),
            format!(
                "plan '{plan_id}' sets both --resume and --resume-latest; only one run can be \
                 resumed and --resume-latest would win, discarding the named run id. Re-plan \
                 with exactly one of them."
            )
        );
        assert!(
            !state.exists(),
            "the invalid plan must be rejected before state is opened or mutated"
        );
        Ok(())
    }

    // A replication pipeline (duckdb, creds-free). Its silver-model leg resolves
    // `run_plan.models_dir` cwd-relative — the path the apply seam recompiles.
    const REPLICATION_TOML: &str = r#"
[adapter]
type = "duckdb"
path = "x.duckdb"

[pipeline.p]
type = "replication"
strategy = "full_refresh"

[pipeline.p.source.schema_pattern]
prefix = "raw__"
separator = "__"
components = ["source"]

[pipeline.p.target]
adapter = "default"
catalog_template = "c"
schema_template = "s__{source}"
"#;

    /// ‼️ Finding #2 (missing-dir), REPLICATION apply seam: a governed (agent)
    /// replication apply whose plan reviewed a NON-EMPTY silver-model set, but whose
    /// reviewed models directory no longer compiles (deleted / renamed since the
    /// plan), must FAIL CLOSED at the apply seam — BEFORE the replication DDL — not
    /// silently skip and report SUCCESS. A v0 plan keeps the snapshot preflight
    /// exempt so this isolates the seam. Neuter the seam `bail!` and this apply
    /// still fails, now via the run.rs `else if governed…expects_models` executor
    /// leg (the seam→execute race-closer) — the two layers are independent.
    #[tokio::test]
    async fn governed_replication_apply_seam_refuses_deleted_reviewed_dir() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        std::fs::write(dir.path().join("rocky.toml"), REPLICATION_TOML)?;
        // The plan reviewed a real, compilable silver-models dir …
        let models_dir = dir.path().join("silver");
        write_min_model(&models_dir, "orders");
        let mut rp = minimal_run_plan();
        rp.pipeline = Some("p".to_string());
        rp.run_all = true; // replication --all → enters the silver-model leg
        rp.models_dir = Some(models_dir.to_string_lossy().into_owned());
        rp.models = vec!["s.orders".to_string()]; // a non-empty reviewed set
        let plan_id = write_plan(dir.path(), PlanKind::Run, &rp)?;
        let state = dir.path().join("state.redb");

        // … then the dir is DELETED after the plan was authorized.
        std::fs::remove_dir_all(&models_dir)?;

        let err = super::run_apply_run_plan(
            dir.path(),
            &dir.path().join("rocky.toml"),
            &plan_id,
            &state,
            PolicyPrincipal::Agent,
            &rocky_core::config::PrincipalRef::unnamed(),
            true,
            crate::commands::apply::ApplyTests::FromConfig,
        )
        .await
        .expect_err("a governed replication apply of a deleted reviewed dir must fail closed");
        assert!(
            err.to_string().contains("no longer compiles to any model"),
            "must refuse at the replication apply seam, got: {err}"
        );
        Ok(())
    }

    /// ‼️ Finding #2 (missing-dir), TRANSFORMATION executor leg: the apply seam does
    /// NOT check the transformation path (it resolves `config_dir.join(models_base)`
    /// from the pipeline config, which the seam's `run_plan.models_dir` does not
    /// match), so `run_local` is the SOLE fail-closed guard here. A governed
    /// transformation apply whose plan reviewed a non-empty model set but whose
    /// config-resolved models directory is gone at execution must FAIL CLOSED at the
    /// executor — before any warehouse mutation — not report SUCCESS with nothing
    /// built. This is the real seam↔executor path-resolution gap the scoping fixes.
    #[tokio::test]
    async fn governed_transformation_apply_executor_refuses_deleted_reviewed_dir()
    -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        // NO_POLICY_TOML is a transformation pipeline with `models = "models/**"`,
        // so the reviewed dir `run_local` resolves is `<config_dir>/models`.
        std::fs::write(dir.path().join("rocky.toml"), NO_POLICY_TOML)?;
        let models_dir = dir.path().join("models");
        write_min_model(&models_dir, "orders");
        let mut rp = minimal_run_plan();
        rp.pipeline = Some("p".to_string());
        rp.models = vec!["s.orders".to_string()]; // a non-empty reviewed set
        // rp.models_dir intentionally None — `run_local` ignores it and uses the
        // config-resolved `<config_dir>/models`.
        let plan_id = write_plan(dir.path(), PlanKind::Run, &rp)?;
        let state = dir.path().join("state.redb");

        std::fs::remove_dir_all(&models_dir)?;

        let err = super::run_apply_run_plan(
            dir.path(),
            &dir.path().join("rocky.toml"),
            &plan_id,
            &state,
            PolicyPrincipal::Agent,
            &rocky_core::config::PrincipalRef::unnamed(),
            true,
            crate::commands::apply::ApplyTests::FromConfig,
        )
        .await
        .expect_err("a governed transformation apply of a deleted reviewed dir must fail closed");
        // The executor `bail!` is wrapped by `run`'s apply context, so inspect the
        // full cause chain (`{:#}`), not just the outermost message.
        assert!(
            format!("{err:#}").contains("does not exist at execution"),
            "must fail closed at the transformation executor leg, got: {err:#}"
        );
        Ok(())
    }

    #[test]
    fn apply_policy_gate_deny_and_review_and_allow() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        // Deny cannot be satisfied — always errors.
        let deny = PolicyGate::Deny {
            model: "m".to_string(),
            rule_id: Some(0),
            reason: "denied by rule 0".to_string(),
        };
        assert!(super::apply_policy_gate(dir.path(), "p", deny).is_err());

        // RequireReview without a marker errors; with a marker it passes.
        let review = || PolicyGate::RequireReview {
            model: "m".to_string(),
            rule_id: None,
            reason: "default".to_string(),
        };
        assert!(super::apply_policy_gate(dir.path(), "p", review()).is_err());
        let marker = super::review_marker_path(dir.path(), "p");
        std::fs::create_dir_all(marker.parent().unwrap())?;
        // FF-WP1 parse-and-match: an unparseable marker is a DISTINCT refusal.
        std::fs::write(&marker, b"{}")?;
        let err = super::apply_policy_gate(dir.path(), "p", review())
            .expect_err("an unparseable marker must not satisfy require_review");
        assert!(
            err.to_string().contains("INVALID"),
            "the invalid-marker refusal is distinct: {err}"
        );
        std::fs::write(&marker, well_formed_marker_json("p"))?;
        assert!(super::apply_policy_gate(dir.path(), "p", review()).is_ok());

        // Allow and NotConfigured always pass.
        assert!(super::apply_policy_gate(dir.path(), "p", PolicyGate::Allow).is_ok());
        assert!(super::apply_policy_gate(dir.path(), "p", PolicyGate::NotConfigured).is_ok());
        Ok(())
    }

    /// Dispatching an AI-authored plan id through a wrong-kind guard reports
    /// the actual kind rather than silently treating it as a run plan.
    #[test]
    fn wrong_kind_for_ai_authored_apply_returns_clear_error() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let plan_id = write_plan(
            dir.path(),
            crate::plan_store::PlanKind::Compact,
            &serde_json::json!({"dummy": true}),
        )?;
        let plan = read_plan(dir.path(), &plan_id)?;
        assert_eq!(plan.kind, crate::plan_store::PlanKind::Compact);
        assert_ne!(
            plan.kind,
            PlanKind::AiAuthored,
            "compact plan kind must differ from AiAuthored"
        );
        Ok(())
    }

    #[test]
    fn run_plan_round_trip_serde() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let rp = minimal_run_plan();
        let plan_id = write_plan(dir.path(), PlanKind::Run, &rp)?;

        let persisted = read_plan(dir.path(), &plan_id)?;
        assert_eq!(persisted.kind, PlanKind::Run);

        let decoded: RunPlan = serde_json::from_value(persisted.payload)?;
        assert_eq!(decoded.models, vec!["schema.orders".to_string()]);
        assert_eq!(decoded.parallel, 1);
        assert!(!decoded.latest);
        Ok(())
    }

    /// Every flag in the backfilled surface round-trips through write/read +
    /// serde. This is the apply-side guarantee that no field is silently
    /// dropped by the persistence layer.
    #[test]
    fn run_plan_full_flag_surface_round_trips() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let rp = RunPlan {
            filter: Some("client=acme".to_string()),
            pipeline: Some("main".to_string()),
            model: Some("orders".to_string()),
            branch: None,
            partition: Some("2026-04-07".to_string()),
            partition_from: None,
            partition_to: None,
            latest: false,
            missing: false,
            lookback: Some(7),
            parallel: 2,
            run_all: true,
            env: Some("prod".to_string()),
            models_dir: Some("custom_models".to_string()),
            resume: Some("rid_123".to_string()),
            resume_latest: false,
            shadow: true,
            shadow_suffix: Some("_my_shadow".to_string()),
            shadow_schema: Some("custom_schema".to_string()),
            dag: false,
            idempotency_key: Some("my_idem_key".to_string()),
            governance_override: Some(rocky_core::config::GovernanceOverride {
                workspace_ids: None,
                allow_empty_workspace_ids: false,
                grants: vec![],
                schema_grants: vec![],
            }),
            models: vec!["db.s.orders".to_string()],
            execution_layers: vec![vec!["db.s.orders".to_string()]],
            product_id: Some("product:revenue_daily".to_string()),
            spec_digest: Some("sha256:abc123".to_string()),
            intent: None,
        };
        let plan_id = write_plan(dir.path(), PlanKind::Run, &rp)?;
        let persisted = read_plan(dir.path(), &plan_id)?;
        let decoded: RunPlan = serde_json::from_value(persisted.payload)?;

        assert_eq!(decoded.model.as_deref(), Some("orders"));
        assert_eq!(decoded.partition.as_deref(), Some("2026-04-07"));
        assert_eq!(decoded.resume.as_deref(), Some("rid_123"));
        assert!(decoded.shadow);
        assert_eq!(decoded.shadow_suffix.as_deref(), Some("_my_shadow"));
        assert_eq!(decoded.shadow_schema.as_deref(), Some("custom_schema"));
        assert_eq!(decoded.idempotency_key.as_deref(), Some("my_idem_key"));
        assert_eq!(decoded.models_dir.as_deref(), Some("custom_models"));
        assert!(decoded.governance_override.is_some());
        assert_eq!(decoded.product_id.as_deref(), Some("product:revenue_daily"));
        assert_eq!(decoded.spec_digest.as_deref(), Some("sha256:abc123"));
        Ok(())
    }

    /// FF-WP1 ⟦RTL-4⟧ — the `--expect-spec-digest` matrix, fail-closed both
    /// ways, checked at the one seam every `rocky apply` crosses.
    #[tokio::test]
    async fn expect_spec_digest_gate_is_fail_closed_both_ways() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let root = dir.path();
        // A deliberately nonexistent config: every per-kind arm hard-loads the
        // config before its policy gate, so any refusal that mentions the
        // product identity provably fired BEFORE any gate arm ran.
        let config = root.join("rocky.toml");
        let state = root.join("state.redb");

        let bound = RunPlan {
            product_id: Some("product:revenue_daily".to_string()),
            spec_digest: Some("sha256:abc".to_string()),
            ..minimal_run_plan()
        };
        let bound_id = crate::plan_store::write_plan(root, PlanKind::AiAuthored, &bound)?;
        let unbound_id =
            crate::plan_store::write_plan(root, PlanKind::AiAuthored, &minimal_run_plan())?;

        // (a) product-bound plan + NO flag → refused, naming the binding.
        let err = run_apply_in(
            root,
            &config,
            &bound_id,
            &state,
            PolicyPrincipal::Human,
            &rocky_core::config::PrincipalRef::unnamed(),
            None,
            false,
        )
        .await
        .expect_err("a product-bound plan must refuse a bare apply");
        let msg = format!("{err:#}");
        assert!(
            msg.contains("product-bound") && msg.contains("--expect-spec-digest"),
            "the refusal names the binding and the required flag: {msg}"
        );

        // (b) flag given + plan lacks the field → refused.
        let err = run_apply_in(
            root,
            &config,
            &unbound_id,
            &state,
            PolicyPrincipal::Human,
            &rocky_core::config::PrincipalRef::unnamed(),
            Some("sha256:abc"),
            false,
        )
        .await
        .expect_err("the flag against an unbound plan must refuse");
        assert!(
            format!("{err:#}").contains("carries no spec_digest"),
            "distinct unbound-plan refusal: {err:#}"
        );

        // (c) mismatch → refused, naming BOTH digests.
        let err = run_apply_in(
            root,
            &config,
            &bound_id,
            &state,
            PolicyPrincipal::Human,
            &rocky_core::config::PrincipalRef::unnamed(),
            Some("sha256:other"),
            false,
        )
        .await
        .expect_err("a digest mismatch must refuse");
        let msg = format!("{err:#}");
        assert!(
            msg.contains("sha256:abc") && msg.contains("sha256:other"),
            "the mismatch error carries both digests: {msg}"
        );

        // (d) match → the digest gate passes; the apply then fails LATER on
        // the missing config, proving the gate sits before the per-kind arms
        // (and therefore before every policy gate arm) rather than after.
        let err = run_apply_in(
            root,
            &config,
            &bound_id,
            &state,
            PolicyPrincipal::Human,
            &rocky_core::config::PrincipalRef::unnamed(),
            Some("sha256:abc"),
            false,
        )
        .await
        .expect_err("no config exists, so the apply fails past the digest gate");
        let msg = format!("{err:#}");
        assert!(
            !msg.contains("spec digest") && !msg.contains("product-bound"),
            "a matching digest must clear the gate — the later failure is config-shaped: {msg}"
        );

        // No policy gate ever ran: the decision ledger has no rows (there is
        // no config to gate with; a gate that ran would have errored first).
        assert!(
            !state.exists()
                || StateStore::open(&state)?
                    .list_policy_decisions()?
                    .is_empty(),
            "no custody row may exist for a pre-gate refusal"
        );
        Ok(())
    }

    /// A hand-authored payload naming a product WITHOUT a spec digest is not
    /// treated as unbound — it fails closed (propose can never write this
    /// shape, so it is tampered-or-authored-outside-the-chain by definition).
    #[tokio::test]
    async fn lone_product_id_without_digest_fails_closed() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let root = dir.path();
        let half_bound = RunPlan {
            product_id: Some("product:revenue_daily".to_string()),
            spec_digest: None,
            ..minimal_run_plan()
        };
        let plan_id = crate::plan_store::write_plan(root, PlanKind::AiAuthored, &half_bound)?;
        let err = run_apply_in(
            root,
            &root.join("rocky.toml"),
            &plan_id,
            &root.join("state.redb"),
            PolicyPrincipal::Human,
            &rocky_core::config::PrincipalRef::unnamed(),
            None,
            false,
        )
        .await
        .expect_err("a lone product_id must fail closed");
        assert!(
            format!("{err:#}").contains("malformed product binding")
                && format!("{err:#}").contains("without `spec_digest`"),
            "distinct half-bound refusal: {err:#}"
        );
        Ok(())
    }

    /// FF-WP1 fix round (finding 3) — the malformed-binding matrix: a lone
    /// digest, an empty string, and a non-string value must ALL refuse,
    /// REGARDLESS of the flag. The lone-digest case is checked with a
    /// MATCHING `--expect-spec-digest`: before the fix, `as_str()` projection
    /// collapsed the lone field into "present" and the matching flag
    /// executed it — the exact half-binding bypass.
    #[tokio::test]
    async fn malformed_product_bindings_refuse_regardless_of_flag() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let root = dir.path();
        let config = root.join("rocky.toml");
        let state = root.join("state.redb");

        // Hand-authored raw payloads: shapes the typed `RunPlan` cannot even
        // express, written through the real (rehashing) plan store — so each
        // passes integrity and the refusal provably comes from the binding
        // classification, not the integrity check.
        let cases: Vec<(&str, serde_json::Value, Option<&str>)> = vec![
            (
                "lone spec_digest + MATCHING flag",
                serde_json::json!({ "spec_digest": "sha256:abc" }),
                Some("sha256:abc"),
            ),
            (
                "lone spec_digest + no flag",
                serde_json::json!({ "spec_digest": "sha256:abc" }),
                None,
            ),
            (
                "empty-string product_id + matching flag",
                serde_json::json!({ "product_id": "", "spec_digest": "sha256:abc" }),
                Some("sha256:abc"),
            ),
            (
                "empty-string spec_digest",
                serde_json::json!({ "product_id": "product:x", "spec_digest": "" }),
                None,
            ),
            (
                "numeric product_id + matching flag",
                serde_json::json!({ "product_id": 42, "spec_digest": "sha256:abc" }),
                Some("sha256:abc"),
            ),
            (
                "numeric spec_digest + no flag",
                serde_json::json!({ "product_id": "product:x", "spec_digest": 42 }),
                None,
            ),
            (
                "null product_id",
                serde_json::json!({ "product_id": null, "spec_digest": "sha256:abc" }),
                Some("sha256:abc"),
            ),
            // FF-WP1 fix round 2 (item 3): whitespace-only values are not
            // identities either — `propose` trims before its non-empty check,
            // so this shape is hand-authored by definition. The pair case
            // passes a MATCHING whitespace flag: before the trim, the
            // byte-equal expectation satisfied the gate and the apply
            // executed on a binding `propose` could never have written.
            (
                "whitespace product_id + matching flag",
                serde_json::json!({ "product_id": "   ", "spec_digest": "sha256:abc" }),
                Some("sha256:abc"),
            ),
            (
                "whitespace pair + matching whitespace flag",
                serde_json::json!({ "product_id": " \t ", "spec_digest": " \t " }),
                Some(" \t "),
            ),
        ];

        for (label, payload, flag) in cases {
            let plan_id = crate::plan_store::write_plan(root, PlanKind::AiAuthored, &payload)?;
            let err = run_apply_in(
                root,
                &config,
                &plan_id,
                &state,
                PolicyPrincipal::Human,
                &rocky_core::config::PrincipalRef::unnamed(),
                flag,
                false,
            )
            .await
            .expect_err(&format!("case '{label}' must refuse"));
            let msg = format!("{err:#}");
            assert!(
                msg.contains("malformed product binding"),
                "case '{label}' refuses as a malformed binding: {msg}"
            );
        }

        // No policy gate ever ran (there is no config on disk): the refusals
        // all fired at the binding classification, before any gate arm.
        assert!(
            !state.exists()
                || StateStore::open(&state)?
                    .list_policy_decisions()?
                    .is_empty(),
            "no custody row may exist for a pre-gate refusal"
        );
        Ok(())
    }

    /// `--idempotency-key` is part of the content-hashed plan payload, so
    /// two plans differing only by key get distinct plan_ids. This is the
    /// canonical answer per the parity PR — the hash discriminates.
    #[test]
    fn different_idempotency_keys_produce_distinct_plan_ids() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let mut base = minimal_run_plan();
        base.idempotency_key = Some("key_a".to_string());
        let id_a = write_plan(dir.path(), PlanKind::Run, &base)?;

        base.idempotency_key = Some("key_b".to_string());
        let id_b = write_plan(dir.path(), PlanKind::Run, &base)?;

        assert_ne!(
            id_a, id_b,
            "different idempotency keys must produce different plan_ids"
        );
        Ok(())
    }

    /// `--missing` and `--resume-latest` persist as booleans; both round-trip
    /// even though the actual lookup happens at apply time against the state
    /// store. This guards against accidental skip_serializing_if drift.
    #[test]
    fn deferred_state_flags_round_trip() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let mut rp = minimal_run_plan();
        rp.missing = true;
        rp.resume_latest = true;
        let plan_id = write_plan(dir.path(), PlanKind::Run, &rp)?;
        let persisted = read_plan(dir.path(), &plan_id)?;
        let decoded: RunPlan = serde_json::from_value(persisted.payload)?;
        assert!(decoded.missing);
        assert!(decoded.resume_latest);
        Ok(())
    }

    #[test]
    fn run_plan_with_all_flags_round_trips() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let rp = RunPlan {
            filter: Some("client=acme".to_string()),
            pipeline: Some("main".to_string()),
            model: None,
            branch: None,
            partition: None,
            partition_from: Some("2026-01-01".to_string()),
            partition_to: Some("2026-01-31".to_string()),
            latest: false,
            missing: false,
            lookback: Some(3),
            parallel: 4,
            run_all: true,
            env: Some("prod".to_string()),
            models_dir: None,
            resume: None,
            resume_latest: false,
            shadow: false,
            shadow_suffix: None,
            shadow_schema: None,
            dag: false,
            idempotency_key: None,
            governance_override: None,
            models: vec!["db.s.orders".to_string(), "db.s.users".to_string()],
            execution_layers: vec![
                vec!["db.s.users".to_string()],
                vec!["db.s.orders".to_string()],
            ],
            product_id: None,
            spec_digest: None,
            intent: None,
        };
        let plan_id = write_plan(dir.path(), PlanKind::Run, &rp)?;
        let persisted = read_plan(dir.path(), &plan_id)?;
        let decoded: RunPlan = serde_json::from_value(persisted.payload)?;

        assert_eq!(decoded.filter.as_deref(), Some("client=acme"));
        assert_eq!(decoded.pipeline.as_deref(), Some("main"));
        assert_eq!(decoded.partition_from.as_deref(), Some("2026-01-01"));
        assert_eq!(decoded.lookback, Some(3));
        assert_eq!(decoded.parallel, 4);
        assert!(decoded.run_all);
        assert_eq!(decoded.env.as_deref(), Some("prod"));
        assert_eq!(decoded.execution_layers.len(), 2);
        Ok(())
    }

    // ------------------------------------------------------------------
    // Replication plan (Phase 5b)
    // ------------------------------------------------------------------

    /// #1403: a non-shadow replication plan must serialize exactly as it did
    /// before the shadow fields existed.
    ///
    /// `plan_id` is `blake3({kind, payload})` (`plan_store.rs`), so a field that
    /// always emits — the shape `RunPlan.shadow` uses — would hand every
    /// unchanged replication project a brand-new plan id on upgrade, for a
    /// feature it does not use. `skip_serializing_if` is what prevents that,
    /// and nothing else in the type system will notice if it is removed.
    ///
    /// Mutation that must turn this red: drop `skip_serializing_if` from any of
    /// the four fields.
    #[test]
    fn a_non_shadow_replication_plan_serializes_without_the_shadow_keys() {
        let value = serde_json::to_value(minimal_replication_plan()).unwrap();
        let obj = value.as_object().expect("a plan payload is a JSON object");
        for key in ["shadow", "shadow_suffix", "shadow_schema", "branch"] {
            assert!(
                !obj.contains_key(key),
                "`{key}` must be absent from a non-shadow plan — its presence \
                 changes plan_id for every existing project: {value}"
            );
        }
    }

    /// #1403: the routing a plan captured is what apply replays.
    ///
    /// Mutation that must turn this red: returning `None` unconditionally,
    /// which is exactly what the replication arm did — `rocky plan --shadow`
    /// was accepted, discarded, and applied against production at exit 0.
    #[test]
    fn a_shadow_replication_plan_replays_its_routing() {
        let unused = std::path::Path::new("/nonexistent/state.redb");

        let mut plan = minimal_replication_plan();
        plan.shadow = true;
        plan.shadow_suffix = Some("_pr".to_string());
        let cfg = replication_shadow_config(&plan, unused)
            .expect("no branch means the state store is never opened")
            .expect("a shadow plan must replay a shadow config");
        assert_eq!(cfg.suffix, "_pr");
        assert_eq!(cfg.schema_override, None);

        let mut schema_plan = minimal_replication_plan();
        schema_plan.shadow = true;
        schema_plan.shadow_schema = Some("shadow_s".to_string());
        let cfg = replication_shadow_config(&schema_plan, unused)
            .unwrap()
            .expect("a schema-override shadow plan must replay a shadow config");
        assert_eq!(cfg.schema_override.as_deref(), Some("shadow_s"));

        // The control: a plan that did not ask for shadow must still apply
        // against production. A fix that turned every replication apply into a
        // shadow run would be worse than the bug.
        assert!(
            replication_shadow_config(&minimal_replication_plan(), unused)
                .unwrap()
                .is_none(),
            "a non-shadow plan must not acquire a shadow config"
        );
    }

    /// `--branch` is the case the other tests cannot reach, and the one most
    /// likely to be got wrong: clap rejects it alongside the shadow flags, so a
    /// branch plan carries `shadow == false` and looks like a production plan
    /// to anything that only consults `shadow`.
    ///
    /// Needs a real state store because the schema prefix lives in the branch
    /// record, not the plan — which is why this arm is unreachable from an
    /// in-memory test, and why it had no coverage until red-team review asked.
    ///
    /// Mutations that must turn this red: persisting `branch: None`, or
    /// returning `None` from the branch arm. Both leave the two tests above
    /// green while restoring production routing for every branch plan.
    #[test]
    fn a_branch_replication_plan_replays_the_branch_schema() {
        let dir = tempfile::TempDir::new().unwrap();
        let state_path = dir.path().join("state.redb");
        {
            let store = StateStore::open(&state_path).unwrap();
            store
                .put_branch(&rocky_core::state::BranchRecord {
                    name: "feature_x".to_string(),
                    schema_prefix: "branch__feature_x".to_string(),
                    created_by: "test".to_string(),
                    created_at: chrono::Utc::now(),
                    description: None,
                })
                .unwrap();
        }

        let mut plan = minimal_replication_plan();
        plan.branch = Some("feature_x".to_string());
        // A branch plan really does carry `shadow == false` — asserted rather
        // than assumed, because the whole finding rests on it.
        assert!(!plan.shadow);

        let cfg = replication_shadow_config(&plan, &state_path)
            .expect("the branch record exists")
            .expect("a branch plan must replay as a shadow run, not production");
        assert_eq!(cfg.schema_override.as_deref(), Some("branch__feature_x"));

        // An unknown branch must fail loudly rather than silently degrade to a
        // production run — the failure mode this whole PR is about.
        let mut missing = minimal_replication_plan();
        missing.branch = Some("no_such_branch".to_string());
        let err = replication_shadow_config(&missing, &state_path)
            .expect_err("an unknown branch must not resolve to production routing");
        assert!(
            err.to_string().contains("no_such_branch"),
            "the error must name the branch: {err}"
        );
    }

    fn minimal_replication_plan() -> ReplicationPlan {
        ReplicationPlan {
            filter: Some("source=orders".to_string()),
            pipeline: Some("playground".to_string()),
            env: None,
            idempotency_key: None,
            resume: None,
            resume_latest: false,
            shadow: false,
            shadow_suffix: None,
            shadow_schema: None,
            branch: None,
            governance_override: None,
            config_snapshot: serde_json::json!({"adapter": {"default": {"type": "duckdb"}}}),
            config_digests: None,
            state_authority: None,
            source_state_snapshot: vec![ReplicationConnectorSnapshot {
                id: "raw__orders".to_string(),
                schema: "raw__orders".to_string(),
                source_type: "duckdb".to_string(),
                tables: vec![ReplicationTableSnapshot {
                    name: "orders".to_string(),
                    row_count: Some(100),
                }],
            }],
        }
    }

    /// #1460: a plan must not apply against a different state store.
    ///
    /// The config comparison cannot catch this. `valkey_url` is redacted whole,
    /// so a Valkey A-to-B swap compares equal, and the resolved `--state-path`
    /// is a caller argument that never appears in the config at all. Yet
    /// watermarks, freezes, budgets and idempotency keys all live there — so a
    /// plan reviewed against one ledger and applied against another can redo
    /// work the first recorded as done, or miss a freeze it recorded.
    #[tokio::test]
    async fn replication_apply_refuses_a_changed_state_authority() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let cfg_path = dir.path().join("rocky.toml");
        std::fs::write(&cfg_path, REPLICATION_TOML)?;

        let planned = rocky_core::config::load_rocky_config(&cfg_path)?;
        let reviewed_state = dir.path().join("reviewed.redb");
        let mut rp = minimal_replication_plan();
        rp.pipeline = Some("p".to_string());
        rp.filter = None;
        rp.config_snapshot = serde_json::to_value(&planned)?;
        rp.state_authority = Some(crate::commands::plan::state_authority_identity(
            &planned.state,
            &reviewed_state,
        ));
        let plan_id = write_plan(dir.path(), PlanKind::Replication, &rp)?;

        // Same config, DIFFERENT state store — the case config equality misses.
        let other_state = dir.path().join("other.redb");
        let err = super::run_apply_replication_plan(
            dir.path(),
            &cfg_path,
            &plan_id,
            &other_state,
            PolicyPrincipal::Human,
            &rocky_core::config::PrincipalRef::unnamed(),
            true,
        )
        .await
        .expect_err("a different state store must not apply a plan reviewed against another");
        let msg = err.to_string();
        assert!(
            msg.contains("state authority has changed"),
            "must refuse on the state-authority comparison, got: {msg}"
        );
        Ok(())
    }

    /// A plan written before the field existed must still apply. Absent means
    /// "not recorded", not "mismatch" — otherwise this change would refuse
    /// every plan already on disk.
    #[tokio::test]
    async fn replication_apply_tolerates_a_plan_without_a_state_authority() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let cfg_path = dir.path().join("rocky.toml");
        std::fs::write(&cfg_path, REPLICATION_TOML)?;

        let planned = rocky_core::config::load_rocky_config(&cfg_path)?;
        let mut rp = minimal_replication_plan();
        rp.pipeline = Some("p".to_string());
        rp.filter = None;
        rp.config_snapshot = serde_json::to_value(&planned)?;
        rp.state_authority = None; // pre-field plan
        let plan_id = write_plan(dir.path(), PlanKind::Replication, &rp)?;

        let res = super::run_apply_replication_plan(
            dir.path(),
            &cfg_path,
            &plan_id,
            &dir.path().join("anywhere.redb"),
            PolicyPrincipal::Human,
            &rocky_core::config::PrincipalRef::unnamed(),
            true,
        )
        .await;

        // Assert it got PAST the authority gate, not merely that it failed
        // somewhere. Accepting any error would let this pass for an unrelated
        // reason and prove nothing about legacy compatibility.
        match res {
            Ok(_) => {}
            Err(e) => {
                let msg = format!("{e:#}");
                assert!(
                    !msg.contains("state authority has changed"),
                    "an unrecorded authority must not refuse, got: {msg}"
                );
                // It must fail LATER than the gate — the gate sits before
                // pipeline resolution, so a failure here means execution was
                // reached. A failure naming the plan payload or the gate would
                // mean the test never exercised the path.
                assert!(
                    !msg.contains("failed to read replication plan")
                        && !msg.contains("is a ")
                        && !msg.contains("config has changed"),
                    "must fail after the plan/config/authority gates, not at one \
                     of them — got: {msg}"
                );
            }
        }
        Ok(())
    }

    /// #1460: the plan's `config_snapshot` had no reader, so a config change
    /// between plan and apply went undetected. Discovery was unchanged, so the
    /// source-state check still passed, and the approved plan ran against a
    /// different adapter, path, schema template or strategy.
    ///
    /// Uses a snapshot taken from the real config, then changes the config —
    /// so this fails for the intended reason, not because the stub snapshot in
    /// `minimal_replication_plan` never matches anything.
    #[tokio::test]
    async fn replication_apply_refuses_a_changed_config() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let cfg_path = dir.path().join("rocky.toml");
        std::fs::write(&cfg_path, REPLICATION_TOML)?;

        // Snapshot the config exactly as plan time does.
        let planned = rocky_core::config::load_rocky_config(&cfg_path)?;
        let mut rp = minimal_replication_plan();
        rp.pipeline = Some("p".to_string());
        rp.filter = None;
        rp.config_snapshot = serde_json::to_value(&planned)?;
        let plan_id = write_plan(dir.path(), PlanKind::Replication, &rp)?;

        // Redirect the write: same discovery, different destination catalog.
        std::fs::write(
            &cfg_path,
            REPLICATION_TOML.replace(r#"catalog_template = "c""#, r#"catalog_template = "other""#),
        )?;

        let state = dir.path().join("state.redb");
        let err = super::run_apply_replication_plan(
            dir.path(),
            &cfg_path,
            &plan_id,
            &state,
            PolicyPrincipal::Human,
            &rocky_core::config::PrincipalRef::unnamed(),
            true,
        )
        .await
        .expect_err("a changed config must not apply a plan reviewed against the old one");
        let msg = err.to_string();
        assert!(
            msg.contains("config has changed since plan"),
            "must refuse on the config comparison, got: {msg}"
        );
        assert!(
            msg.contains("Nothing was written"),
            "the refusal must state nothing was written, got: {msg}"
        );
        Ok(())
    }

    /// A plan made while `[residency] allow` let an EU-to-US pipeline through
    /// must not apply once that entry is gone: apply reloads the config, and
    /// the reload refuses the cross-region pipeline with V061.
    #[tokio::test]
    async fn replication_apply_refuses_once_the_allow_entry_is_removed() -> anyhow::Result<()> {
        let labelled = REPLICATION_TOML
            .replace(
                "[pipeline.p.source.schema_pattern]",
                "[pipeline.p.source]\nregion = \"eu\"\n\n[pipeline.p.source.schema_pattern]",
            )
            .replace(
                r#"catalog_template = "c""#,
                "catalog_template = \"c\"\nregion = \"us\"",
            );
        let allowed =
            format!("{labelled}\n[residency]\nallow = [{{ from = \"eu\", to = \"us\" }}]\n");
        let dir = tempfile::tempdir()?;
        let cfg_path = dir.path().join("rocky.toml");
        std::fs::write(&cfg_path, &allowed)?;

        let planned = rocky_core::config::load_rocky_config(&cfg_path)?;
        let mut rp = minimal_replication_plan();
        rp.pipeline = Some("p".to_string());
        rp.filter = None;
        rp.config_snapshot = serde_json::to_value(&planned)?;
        let plan_id = write_plan(dir.path(), PlanKind::Replication, &rp)?;

        std::fs::write(&cfg_path, &labelled)?;

        let err = super::run_apply_replication_plan(
            dir.path(),
            &cfg_path,
            &plan_id,
            &dir.path().join("state.redb"),
            PolicyPrincipal::Human,
            &rocky_core::config::PrincipalRef::unnamed(),
            true,
        )
        .await
        .expect_err("removing the allow entry must refuse a plan made under it");
        let msg = format!("{err:#}");
        assert!(
            msg.contains("V061"),
            "must refuse on the cross-region check, got: {msg}"
        );
        Ok(())
    }

    /// The comparison must not fire when the config is untouched, or every
    /// replication apply would refuse. Proves the refusal above is caused by
    /// the change, not by the comparison always failing.
    #[tokio::test]
    async fn replication_apply_passes_the_config_check_when_unchanged() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let cfg_path = dir.path().join("rocky.toml");
        std::fs::write(&cfg_path, REPLICATION_TOML)?;

        let planned = rocky_core::config::load_rocky_config(&cfg_path)?;
        let mut rp = minimal_replication_plan();
        rp.pipeline = Some("p".to_string());
        rp.filter = None;
        rp.config_snapshot = serde_json::to_value(&planned)?;
        let plan_id = write_plan(dir.path(), PlanKind::Replication, &rp)?;

        let state = dir.path().join("state.redb");
        let res = super::run_apply_replication_plan(
            dir.path(),
            &cfg_path,
            &plan_id,
            &state,
            PolicyPrincipal::Human,
            &rocky_core::config::PrincipalRef::unnamed(),
            true,
        )
        .await;

        // It may still fail further on (no live warehouse here). It must not
        // fail on the config comparison.
        if let Err(e) = res {
            let msg = e.to_string();
            assert!(
                !msg.contains("config has changed since plan"),
                "an unchanged config must pass the comparison, got: {msg}"
            );
        }
        Ok(())
    }

    /// Plan, then apply, with `catalog_template` read from `var`. Returns the
    /// plan file's text and the apply result. `planned` and `applied` are the
    /// variable's value at each step.
    async fn plan_then_apply_with_env_catalog(
        var: &str,
        planned: &str,
        applied: &str,
        remove_key: bool,
    ) -> anyhow::Result<(String, anyhow::Result<ApplyOutcome>)> {
        let dir = tempfile::tempdir()?;
        let cfg_path = dir.path().join("rocky.toml");
        std::fs::write(
            &cfg_path,
            REPLICATION_TOML.replace(
                r#"catalog_template = "c""#,
                &format!(r#"catalog_template = "${{{var}}}""#),
            ),
        )?;
        // SAFETY: test-only; each caller passes a variable name no other test
        // reads.
        unsafe { std::env::set_var(var, planned) };
        let cfg = rocky_core::config::load_rocky_config(&cfg_path)?;
        let mut rp = minimal_replication_plan();
        rp.pipeline = Some("p".to_string());
        rp.filter = None;
        let (snapshot, digests) =
            crate::commands::plan::config_snapshot_forms(dir.path(), &cfg, true)?;
        rp.config_snapshot = snapshot;
        rp.config_digests = Some(digests);
        let plan_id = write_plan(dir.path(), PlanKind::Replication, &rp)?;
        let plan_text = std::fs::read_to_string(
            dir.path()
                .join(".rocky")
                .join("plans")
                .join(format!("{plan_id}.json")),
        )?;
        if remove_key {
            std::fs::remove_file(crate::plan_store::plan_digest_key_path(dir.path()))?;
        }

        // SAFETY: as above.
        unsafe { std::env::set_var(var, applied) };
        let res = super::run_apply_replication_plan(
            dir.path(),
            &cfg_path,
            &plan_id,
            &dir.path().join("state.redb"),
            PolicyPrincipal::Human,
            &rocky_core::config::PrincipalRef::unnamed(),
            true,
        )
        .await;
        // SAFETY: as above.
        unsafe { std::env::remove_var(var) };
        Ok((plan_text, res))
    }

    /// #1919: the plan file holds `${NAME}`, never the resolved value. And
    /// because both values render as the same `${NAME}`, only the keyed
    /// digest can see the change: apply must still refuse.
    #[tokio::test]
    async fn replication_apply_refuses_an_env_value_changed_behind_a_placeholder()
    -> anyhow::Result<()> {
        const PLANNED: &str = "rocky_1919_planned_catalog";
        const APPLIED: &str = "rocky_1919_applied_catalog";
        let (plan_text, res) =
            plan_then_apply_with_env_catalog("ROCKY_T1919_APPLY_CAT", PLANNED, APPLIED, false)
                .await?;
        assert!(
            !plan_text.contains(PLANNED),
            "plan file leaked: {plan_text}"
        );
        assert!(
            plan_text.contains("${ROCKY_T1919_APPLY_CAT}"),
            "the plan file must name the variable: {plan_text}"
        );
        let msg = format!("{:#}", res.expect_err("a changed env value must refuse"));
        assert!(msg.contains("config has changed since plan"), "{msg}");
        assert!(msg.contains("pipeline"), "names the section: {msg}");
        assert!(
            !msg.contains(PLANNED) && !msg.contains(APPLIED),
            "the refusal must not print either value: {msg}"
        );
        Ok(())
    }

    /// #1919 follow-up (P1-5): a plan written before #1919 has no digests and a
    /// snapshot of resolved values. Against this engine's `${NAME}` snapshot it
    /// can never compare equal, even with nothing changed, so the refusal must
    /// say "re-plan: older engine", not "config has changed".
    #[tokio::test]
    async fn a_pre_1919_plan_refuses_as_written_by_an_older_engine() -> anyhow::Result<()> {
        const VAR: &str = "ROCKY_T1919_OLD_PLAN_CAT";
        const VALUE: &str = "rocky_1919_old_plan_catalog";
        let dir = tempfile::tempdir()?;
        let cfg_path = dir.path().join("rocky.toml");
        // A `[policy]` scope field is one the snapshot prints as `${NAME}`;
        // an engine from before the placeholder form stored its value.
        std::fs::write(
            &cfg_path,
            format!(
                "{REPLICATION_TOML}\n[policy]\nversion = 1\n\n[[policy.rules]]\n\
                 principal = \"agent\"\ncapability = \"schema_change.additive\"\n\
                 scope = {{ layer = \"${{{VAR}}}\" }}\neffect = \"allow\"\n"
            ),
        )?;
        // SAFETY: test-only; the variable name is unique to this test.
        unsafe { std::env::set_var(VAR, VALUE) };
        let cfg = rocky_core::config::load_rocky_config(&cfg_path)?;
        let mut rp = minimal_replication_plan();
        rp.pipeline = Some("p".to_string());
        rp.filter = None;
        // The pre-#1919 shape: the resolved snapshot, no digests.
        rp.config_snapshot =
            rocky_core::env_string::with_env_values_scope(|| serde_json::to_value(&cfg))?;
        rp.config_digests = None;
        assert!(
            rp.config_snapshot.to_string().contains(VALUE),
            "PRECONDITION: the old-shape snapshot holds the resolved value"
        );
        let plan_id = write_plan(dir.path(), PlanKind::Replication, &rp)?;
        let res = super::run_apply_replication_plan(
            dir.path(),
            &cfg_path,
            &plan_id,
            &dir.path().join("state.redb"),
            PolicyPrincipal::Human,
            &rocky_core::config::PrincipalRef::unnamed(),
            true,
        )
        .await;
        // SAFETY: as above.
        unsafe { std::env::remove_var(VAR) };
        let msg = format!("{:#}", res.expect_err("an old plan must refuse"));
        assert!(
            msg.contains("re-plan: this plan was written by an older engine"),
            "{msg}"
        );
        assert!(!msg.contains("config has changed since plan"), "{msg}");
        assert!(
            !msg.contains(VALUE),
            "the refusal must not print the value: {msg}"
        );
        Ok(())
    }

    /// The companion: the same env value at apply passes the config check, so
    /// the refusal above is caused by the change.
    #[tokio::test]
    async fn replication_apply_passes_when_the_env_value_behind_a_placeholder_is_unchanged()
    -> anyhow::Result<()> {
        const VALUE: &str = "rocky_1919_same_catalog";
        let (_, res) =
            plan_then_apply_with_env_catalog("ROCKY_T1919_APPLY_SAME", VALUE, VALUE, false).await?;
        if let Err(e) = res {
            let msg = format!("{e:#}");
            assert!(
                !msg.contains("config has changed since plan") && !msg.contains("digest key"),
                "an unchanged env value must pass the comparison, got: {msg}"
            );
        }
        Ok(())
    }

    /// Fail closed: without the key the digests cannot be checked, so apply
    /// refuses rather than skip the check.
    #[tokio::test]
    async fn replication_apply_refuses_when_the_digest_key_is_missing() -> anyhow::Result<()> {
        const VALUE: &str = "rocky_1919_nokey_catalog";
        let (_, res) =
            plan_then_apply_with_env_catalog("ROCKY_T1919_APPLY_NOKEY", VALUE, VALUE, true).await?;
        let msg = format!("{:#}", res.expect_err("a missing key must refuse"));
        assert!(msg.contains("plan digest key"), "{msg}");
        assert!(msg.contains("Nothing was written"), "{msg}");
        Ok(())
    }

    /// Round-trip: `ReplicationPlan` written to disk parses back into an
    /// identical struct. Guards against accidental skip_serializing_if
    /// drift on the new payload.
    #[test]
    fn replication_plan_round_trip_serde() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let rp = minimal_replication_plan();
        let plan_id = write_plan(dir.path(), PlanKind::Replication, &rp)?;
        assert_eq!(plan_id.len(), 64);

        let persisted = read_plan(dir.path(), &plan_id)?;
        assert_eq!(persisted.kind, PlanKind::Replication);

        let decoded: ReplicationPlan = serde_json::from_value(persisted.payload)?;
        assert_eq!(decoded.filter.as_deref(), Some("source=orders"));
        assert_eq!(decoded.pipeline.as_deref(), Some("playground"));
        assert_eq!(decoded.source_state_snapshot.len(), 1);
        assert_eq!(decoded.source_state_snapshot[0].id, "raw__orders");
        assert_eq!(decoded.source_state_snapshot[0].tables.len(), 1);
        assert_eq!(decoded.source_state_snapshot[0].tables[0].name, "orders");
        assert_eq!(
            decoded.source_state_snapshot[0].tables[0].row_count,
            Some(100)
        );
        Ok(())
    }

    /// Identical replication plan payloads produce identical plan_ids —
    /// the content-addressing property that the apply path relies on
    /// for stale-source detection.
    #[test]
    fn replication_plan_same_payload_same_plan_id() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let rp = minimal_replication_plan();
        let id1 = write_plan(dir.path(), PlanKind::Replication, &rp)?;
        let id2 = write_plan(dir.path(), PlanKind::Replication, &rp)?;
        assert_eq!(
            id1, id2,
            "identical replication payload must produce identical plan_id"
        );
        Ok(())
    }

    /// Differing config snapshots (any field) produce different plan_ids.
    /// Critical for "I changed my rocky.toml and re-planned" workflows —
    /// each config edit yields a fresh plan_id and the old plan stays
    /// rejected by stale-source / stale-config logic.
    #[test]
    fn replication_plan_differing_config_yields_distinct_plan_ids() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let mut rp = minimal_replication_plan();
        let id_a = write_plan(dir.path(), PlanKind::Replication, &rp)?;

        // Mutate the config snapshot — even a single key change must
        // shift the plan_id.
        rp.config_snapshot = serde_json::json!({"adapter": {"default": {"type": "snowflake"}}});
        let id_b = write_plan(dir.path(), PlanKind::Replication, &rp)?;

        assert_ne!(
            id_a, id_b,
            "different config_snapshot must produce different plan_ids"
        );
        Ok(())
    }

    /// Differing source-state snapshots (e.g. table added, row_count
    /// changed) produce different plan_ids. The plan_id is the
    /// deterministic correlation handle apply uses to detect drift —
    /// this is the property that keeps stale plans from re-running
    /// against a moved source.
    #[test]
    fn replication_plan_differing_source_state_yields_distinct_plan_ids() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let mut rp = minimal_replication_plan();
        let id_a = write_plan(dir.path(), PlanKind::Replication, &rp)?;

        // Add a new table to the snapshot.
        rp.source_state_snapshot[0]
            .tables
            .push(ReplicationTableSnapshot {
                name: "order_items".to_string(),
                row_count: Some(500),
            });
        let id_b = write_plan(dir.path(), PlanKind::Replication, &rp)?;

        assert_ne!(
            id_a, id_b,
            "different source_state_snapshot must produce different plan_ids"
        );

        // Mutate row_count — also has to change the plan_id.
        rp.source_state_snapshot[0].tables[0].row_count = Some(101);
        let id_c = write_plan(dir.path(), PlanKind::Replication, &rp)?;
        assert_ne!(
            id_b, id_c,
            "row_count mutation must produce different plan_id"
        );
        Ok(())
    }

    /// Mismatched filter / idempotency_key produce different plan_ids,
    /// mirroring `RunPlan`'s precedent. Two runs with the same source
    /// state but different `--filter` are not the same plan.
    #[test]
    fn replication_plan_differing_filter_yields_distinct_plan_ids() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let mut rp = minimal_replication_plan();
        rp.filter = Some("source=orders".to_string());
        let id_a = write_plan(dir.path(), PlanKind::Replication, &rp)?;

        rp.filter = Some("source=customers".to_string());
        let id_b = write_plan(dir.path(), PlanKind::Replication, &rp)?;

        assert_ne!(
            id_a, id_b,
            "different filter must produce different plan_ids"
        );
        Ok(())
    }

    /// Wrong-kind dispatch: an applier given a `PlanKind::Compact` id
    /// reports the actual kind in the error message rather than
    /// silently treating it as Replication.
    #[test]
    fn wrong_kind_for_replication_apply_returns_clear_error() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let plan_id = write_plan(
            dir.path(),
            crate::plan_store::PlanKind::Compact,
            &serde_json::json!({"dummy": true}),
        )?;

        let plan = read_plan(dir.path(), &plan_id)?;
        assert_eq!(plan.kind, crate::plan_store::PlanKind::Compact);
        assert_ne!(
            plan.kind,
            PlanKind::Replication,
            "compact plan kind must differ from Replication"
        );
        Ok(())
    }

    /// `summarize_source_state_drift` surfaces added/removed/changed
    /// connectors so the apply-side bail message tells operators what
    /// changed.
    #[test]
    fn drift_summary_calls_out_added_removed_changed() {
        let persisted = vec![
            ReplicationConnectorSnapshot {
                id: "conn_a".to_string(),
                schema: "schema_a".to_string(),
                source_type: "fivetran".to_string(),
                tables: vec![ReplicationTableSnapshot {
                    name: "orders".to_string(),
                    row_count: None,
                }],
            },
            ReplicationConnectorSnapshot {
                id: "conn_b".to_string(),
                schema: "schema_b".to_string(),
                source_type: "fivetran".to_string(),
                tables: vec![],
            },
        ];
        let live = vec![
            // conn_a kept but with one extra table — changed.
            ReplicationConnectorSnapshot {
                id: "conn_a".to_string(),
                schema: "schema_a".to_string(),
                source_type: "fivetran".to_string(),
                tables: vec![
                    ReplicationTableSnapshot {
                        name: "orders".to_string(),
                        row_count: None,
                    },
                    ReplicationTableSnapshot {
                        name: "shipments".to_string(),
                        row_count: None,
                    },
                ],
            },
            // conn_b absent — removed.
            // conn_c added.
            ReplicationConnectorSnapshot {
                id: "conn_c".to_string(),
                schema: "schema_c".to_string(),
                source_type: "fivetran".to_string(),
                tables: vec![],
            },
        ];

        let summary = summarize_source_state_drift(&persisted, &live);
        assert!(
            summary.contains("connectors added"),
            "summary should mention adds: {summary}"
        );
        assert!(
            summary.contains("conn_c"),
            "summary should name the added connector: {summary}"
        );
        assert!(
            summary.contains("connectors removed"),
            "summary should mention removals: {summary}"
        );
        assert!(
            summary.contains("conn_b"),
            "summary should name the removed connector: {summary}"
        );
        assert!(
            summary.contains("conn_a"),
            "summary should mention the changed connector: {summary}"
        );
    }

    /// Identical snapshots produce a summary that still surfaces counts
    /// (operators may want to confirm "same shape but my apply still
    /// rejected", which would be a bug elsewhere).
    #[test]
    fn drift_summary_handles_identical_snapshots() {
        let snap = vec![ReplicationConnectorSnapshot {
            id: "conn_a".to_string(),
            schema: "schema_a".to_string(),
            source_type: "duckdb".to_string(),
            tables: vec![],
        }];
        let summary = summarize_source_state_drift(&snap, &snap);
        assert!(summary.contains("1 connector(s)"));
    }

    // ------------------------------------------------------------------
    // Drift scope decision (filter-aware tolerance)
    // ------------------------------------------------------------------
    //
    // The four FR acceptance scenarios drive these tests:
    //   1. Unfiltered drift -> Unfiltered (today's hard error).
    //   2. Filtered (`id=`) + out-of-scope drift -> OutOfScope (WARN).
    //   3. Filtered (`id=`) + in-scope drift -> InScope (hard error).
    //   4. Filtered (`client=`) parity for the multi-source case.
    //
    // The pure-function shape lets us cover all four paths without
    // standing up a discovery adapter or warehouse adapter.

    /// Standard `src__<client>__<region>__<source>` pattern used in the
    /// monorepo's playground / config-skill examples. Lets us exercise
    /// `--filter client=<X>` against parsed schema components.
    fn fivetran_pattern() -> SchemaPattern {
        use rocky_core::schema::PatternComponent;
        SchemaPattern {
            prefix: "src__".to_string(),
            separator: "__".to_string(),
            components: vec![
                PatternComponent::Variable {
                    name: "client".to_string(),
                },
                PatternComponent::Variable {
                    name: "region".to_string(),
                },
                PatternComponent::Terminal {
                    name: "source".to_string(),
                },
            ],
        }
    }

    fn snap(id: &str, client: &str, region: &str, source: &str) -> ReplicationConnectorSnapshot {
        ReplicationConnectorSnapshot {
            id: id.to_string(),
            schema: format!("src__{client}__{region}__{source}"),
            source_type: "fivetran".to_string(),
            tables: vec![],
        }
    }

    fn snap_with_tables(
        id: &str,
        client: &str,
        region: &str,
        source: &str,
        tables: Vec<&str>,
    ) -> ReplicationConnectorSnapshot {
        ReplicationConnectorSnapshot {
            id: id.to_string(),
            schema: format!("src__{client}__{region}__{source}"),
            source_type: "fivetran".to_string(),
            tables: tables
                .into_iter()
                .map(|t| ReplicationTableSnapshot {
                    name: t.to_string(),
                    row_count: None,
                })
                .collect(),
        }
    }

    /// No drift at all -> `None`, regardless of filter.
    #[test]
    fn drift_scope_no_drift_returns_none() {
        let pattern = fivetran_pattern();
        let snap_a = snap("conn_a", "acme", "us_west", "shopify");
        let live = vec![snap_a.clone()];
        let persisted = vec![snap_a];

        for filter in [None, Some("id=conn_a"), Some("client=acme")] {
            let decision = decide_drift_scope(&persisted, &live, filter, &pattern);
            assert_eq!(
                decision,
                DriftScope::None,
                "no drift must resolve to None (filter={filter:?})"
            );
        }
    }

    /// Drift exists and no filter -> `Unfiltered` (today's behaviour).
    #[test]
    fn drift_scope_unfiltered_drift_returns_unfiltered() {
        let pattern = fivetran_pattern();
        let persisted = vec![
            snap("conn_a", "acme", "us_west", "shopify"),
            snap("conn_b", "globex", "eu_central", "stripe"),
        ];
        let live = vec![snap("conn_a", "acme", "us_west", "shopify")];

        let decision = decide_drift_scope(&persisted, &live, None, &pattern);
        assert_eq!(
            decision,
            DriftScope::Unfiltered,
            "unfiltered drift must keep strict semantics"
        );
    }

    /// FR Acceptance #1: bulk run completes, an unrelated connector
    /// drops from upstream, the filtered apply tolerates the drift.
    /// `--filter id=conn_a` + only `conn_b` dropped -> `OutOfScope`.
    #[test]
    fn drift_scope_id_filter_out_of_scope_drift_returns_out_of_scope() {
        let pattern = fivetran_pattern();
        let persisted = vec![
            snap("conn_a", "acme", "us_west", "shopify"),
            snap("conn_b", "globex", "eu_central", "stripe"),
        ];
        // conn_b removed in live.
        let live = vec![snap("conn_a", "acme", "us_west", "shopify")];

        let decision = decide_drift_scope(&persisted, &live, Some("id=conn_a"), &pattern);
        match decision {
            DriftScope::OutOfScope { drifted, filter } => {
                assert_eq!(drifted, vec!["conn_b".to_string()]);
                assert_eq!(filter, "id=conn_a");
            }
            other => panic!("expected OutOfScope, got {other:?}"),
        }
    }

    /// FR Acceptance #2: the filtered source itself is dropped ->
    /// `InScope` (hard error preserved).
    #[test]
    fn drift_scope_id_filter_in_scope_drift_returns_in_scope() {
        let pattern = fivetran_pattern();
        let persisted = vec![
            snap("conn_a", "acme", "us_west", "shopify"),
            snap("conn_b", "globex", "eu_central", "stripe"),
        ];
        // conn_a dropped — the filter target itself moved.
        let live = vec![snap("conn_b", "globex", "eu_central", "stripe")];

        let decision = decide_drift_scope(&persisted, &live, Some("id=conn_a"), &pattern);
        match decision {
            DriftScope::InScope {
                in_scope_drifted,
                filter,
            } => {
                assert_eq!(in_scope_drifted, vec!["conn_a".to_string()]);
                assert_eq!(filter, "id=conn_a");
            }
            other => panic!("expected InScope, got {other:?}"),
        }
    }

    /// FR Acceptance #3: in-scope schema/table mutation (filter target
    /// still present) -> `InScope`.
    #[test]
    fn drift_scope_id_filter_in_scope_table_mutation_returns_in_scope() {
        let pattern = fivetran_pattern();
        let persisted = vec![snap_with_tables(
            "conn_a",
            "acme",
            "us_west",
            "shopify",
            vec!["orders"],
        )];
        // conn_a now exposes one extra table.
        let live = vec![snap_with_tables(
            "conn_a",
            "acme",
            "us_west",
            "shopify",
            vec!["orders", "shipments"],
        )];

        let decision = decide_drift_scope(&persisted, &live, Some("id=conn_a"), &pattern);
        match decision {
            DriftScope::InScope {
                in_scope_drifted, ..
            } => {
                assert_eq!(in_scope_drifted, vec!["conn_a".to_string()]);
            }
            other => panic!("expected InScope on table mutation, got {other:?}"),
        }
    }

    /// FR Acceptance #4: `--filter client=<X>` with multi-source
    /// clients — out-of-scope churn tolerated.
    /// `client=acme` resolves to {conn_a, conn_a2}; only conn_b
    /// (client=globex) churns.
    #[test]
    fn drift_scope_client_filter_out_of_scope_drift_returns_out_of_scope() {
        let pattern = fivetran_pattern();
        let persisted = vec![
            snap("conn_a", "acme", "us_west", "shopify"),
            snap("conn_a2", "acme", "eu_central", "stripe"),
            snap("conn_b", "globex", "us_west", "shopify"),
        ];
        // conn_b dropped in live.
        let live = vec![
            snap("conn_a", "acme", "us_west", "shopify"),
            snap("conn_a2", "acme", "eu_central", "stripe"),
        ];

        let decision = decide_drift_scope(&persisted, &live, Some("client=acme"), &pattern);
        match decision {
            DriftScope::OutOfScope { drifted, filter } => {
                assert_eq!(drifted, vec!["conn_b".to_string()]);
                assert_eq!(filter, "client=acme");
            }
            other => panic!("expected OutOfScope for client filter, got {other:?}"),
        }
    }

    /// `--filter client=<X>` where any in-scope connector mutates ->
    /// `InScope` (the FR's "real conflict for the caller" case).
    #[test]
    fn drift_scope_client_filter_in_scope_drift_returns_in_scope() {
        let pattern = fivetran_pattern();
        let persisted = vec![
            snap_with_tables("conn_a", "acme", "us_west", "shopify", vec!["orders"]),
            snap("conn_a2", "acme", "eu_central", "stripe"),
            snap("conn_b", "globex", "us_west", "shopify"),
        ];
        // conn_a (client=acme — in scope) gained a table; conn_b also
        // dropped, but the in-scope mutation is the decisive signal.
        let live = vec![
            snap_with_tables(
                "conn_a",
                "acme",
                "us_west",
                "shopify",
                vec!["orders", "shipments"],
            ),
            snap("conn_a2", "acme", "eu_central", "stripe"),
        ];

        let decision = decide_drift_scope(&persisted, &live, Some("client=acme"), &pattern);
        match decision {
            DriftScope::InScope {
                in_scope_drifted, ..
            } => {
                assert!(
                    in_scope_drifted.contains(&"conn_a".to_string()),
                    "in-scope set must include conn_a: {in_scope_drifted:?}"
                );
                assert!(
                    !in_scope_drifted.contains(&"conn_b".to_string()),
                    "out-of-scope drifted ids must NOT appear: {in_scope_drifted:?}"
                );
            }
            other => panic!("expected InScope for client filter, got {other:?}"),
        }
    }

    /// A connector that was in scope at plan time but vanished from
    /// live must be classified as in-scope drift (re-plan required).
    /// Guards against the "removed-but-still-mine" edge case.
    #[test]
    fn drift_scope_client_filter_removed_in_scope_connector_returns_in_scope() {
        let pattern = fivetran_pattern();
        let persisted = vec![
            snap("conn_a", "acme", "us_west", "shopify"),
            snap("conn_a2", "acme", "eu_central", "stripe"),
        ];
        // conn_a2 (client=acme — in scope) is gone.
        let live = vec![snap("conn_a", "acme", "us_west", "shopify")];

        let decision = decide_drift_scope(&persisted, &live, Some("client=acme"), &pattern);
        match decision {
            DriftScope::InScope {
                in_scope_drifted, ..
            } => {
                assert_eq!(in_scope_drifted, vec!["conn_a2".to_string()]);
            }
            other => panic!("expected InScope for removed in-scope connector, got {other:?}"),
        }
    }

    /// Malformed filter strings degrade to `Unfiltered` (today's
    /// strict behaviour). Defensive — the filter has already been
    /// parsed once at plan time, but we don't want a parse regression
    /// here to silently widen tolerance.
    #[test]
    fn drift_scope_malformed_filter_falls_back_to_unfiltered() {
        let pattern = fivetran_pattern();
        let persisted = vec![snap("conn_a", "acme", "us_west", "shopify")];
        let live = vec![];

        // No "=" → parse_filter fails.
        let decision = decide_drift_scope(&persisted, &live, Some("noequals"), &pattern);
        assert_eq!(
            decision,
            DriftScope::Unfiltered,
            "unparseable filter must keep strict semantics"
        );
    }

    /// `connector_matches_filter` mirrors `commands::matches_filter`'s
    /// rules for `id` / `table` / parsed-schema components. Pinned so
    /// the plan-time and apply-time filter semantics stay aligned.
    #[test]
    fn connector_matches_filter_id_and_components() {
        let pattern = fivetran_pattern();
        let s = snap("conn_a", "acme", "us_west", "shopify");
        assert!(connector_matches_filter(&s, &pattern, "id", "conn_a"));
        assert!(!connector_matches_filter(&s, &pattern, "id", "conn_b"));
        assert!(connector_matches_filter(&s, &pattern, "client", "acme"));
        assert!(!connector_matches_filter(&s, &pattern, "client", "globex"));
        assert!(connector_matches_filter(&s, &pattern, "source", "shopify"));
        // `table` is connector-pass-through.
        assert!(connector_matches_filter(&s, &pattern, "table", "anything"));
        // Unknown component key short-circuits to false.
        assert!(!connector_matches_filter(
            &s,
            &pattern,
            "nonexistent",
            "value"
        ));
    }

    /// A connector whose `schema` cannot be parsed against the pattern
    /// (e.g. a synthetic id from a non-Fivetran adapter) is excluded
    /// from non-`id` filter scope. `--filter id=` still matches by id
    /// since the id path does not require schema parsing.
    #[test]
    fn connector_matches_filter_unparseable_schema_excludes_component_match() {
        let pattern = fivetran_pattern();
        let s = ReplicationConnectorSnapshot {
            id: "duckdb_local".to_string(),
            schema: "totally__not__the__pattern__shape__at__all".to_string(),
            source_type: "duckdb".to_string(),
            tables: vec![],
        };
        assert!(connector_matches_filter(&s, &pattern, "id", "duckdb_local"));
        assert!(!connector_matches_filter(&s, &pattern, "client", "acme"));
    }

    // ---------- verify_after post-apply gate ----------

    /// Record a run under an explicit `run_id` + `started_at`, so a test can
    /// control which run is "latest" (by timestamp) independently of which run
    /// it later asks `run_verify_after` to resolve (by id).
    fn record_run_with_checks_id(
        state_path: &Path,
        run_id: &str,
        started_at: chrono::DateTime<chrono::Utc>,
        checks: &[(&str, bool)],
    ) {
        use rocky_core::state::{
            CheckOutcome, RunRecord, RunStatus, RunTrigger, SessionSource, StateStore,
        };
        let store = StateStore::open(state_path).unwrap();
        let record = RunRecord {
            actor: None,
            model_decisions: Vec::new(),
            run_id: run_id.to_string(),
            started_at,
            finished_at: started_at,
            status: RunStatus::Success,
            models_executed: vec![],
            trigger: RunTrigger::Manual,
            config_hash: "h".to_string(),
            triggering_identity: None,
            session_source: SessionSource::Cli,
            git_commit: None,
            git_branch: None,
            idempotency_key: None,
            target_catalog: None,
            hostname: "test".to_string(),
            rocky_version: "test".to_string(),
            check_outcomes: checks
                .iter()
                .map(|(n, p)| CheckOutcome {
                    name: n.to_string(),
                    passed: *p,
                    not_evaluated: None,
                })
                .collect(),
            pipeline: None,
            submission_id: None,
            check_gate_failed: false,
            verify_after_failed: false,
            rocky_branch: None,
            retry_of: None,
            test_results: Vec::new(),
            run_scope: Some(rocky_core::state::RunScope::Production),
            queued_ms: None,
            source_volumes: Vec::new(),
            output_volumes: Vec::new(),
            hold: None,
        };
        store.record_run(&record).unwrap();
    }

    /// Record a run with a generated id and return that id so the caller can
    /// thread it into `run_verify_after` (which now resolves the run by id).
    fn record_run_with_checks(state_path: &Path, checks: &[(&str, bool)]) -> String {
        let now = chrono::Utc::now();
        let run_id = format!("run-{}", now.timestamp_nanos_opt().unwrap_or(0));
        record_run_with_checks_id(state_path, &run_id, now, checks);
        run_id
    }

    #[test]
    fn verify_after_passes_when_all_named_checks_pass() {
        let dir = tempfile::tempdir().unwrap();
        let state = dir.path().join("state.redb");
        let run_id =
            record_run_with_checks(&state, &[("row_count", true), ("not_null_keys", true)]);
        let r = super::run_verify_after(
            "plan-x",
            PolicyPrincipal::Agent,
            &rocky_core::config::PrincipalRef::unnamed(),
            &["row_count".to_string(), "not_null_keys".to_string()],
            &run_id,
            &state,
        );
        assert!(
            r.is_ok(),
            "all named checks passed → verify_after ok: {r:?}"
        );
    }

    #[test]
    fn verify_after_halts_when_named_check_fails() {
        let dir = tempfile::tempdir().unwrap();
        let state = dir.path().join("state.redb");
        let run_id =
            record_run_with_checks(&state, &[("row_count", true), ("not_null_keys", false)]);
        let err = super::run_verify_after(
            "plan-x",
            PolicyPrincipal::Agent,
            &rocky_core::config::PrincipalRef::unnamed(),
            &["not_null_keys".to_string()],
            &run_id,
            &state,
        )
        .expect_err("a failing named check halts the apply");
        let msg = err.to_string();
        assert!(
            msg.contains("verify_after gate FAILED") && msg.contains("not_null_keys"),
            "{msg}"
        );
        // The halt-only state (no rollback substrate) must be stated plainly.
        assert!(msg.contains("HAS ALREADY LANDED"), "halt-only state: {msg}");
    }

    /// RV4-P1: the `verify_after` custody row carries the applier's principal
    /// id, on the passing and the failing path alike.
    #[test]
    fn verify_after_custody_row_carries_the_actor() {
        let actor = rocky_core::config::PrincipalRef {
            token_id: None,
            id: rocky_core::config::PrincipalId::parse_asserted("verify-actor").unwrap(),
            source: rocky_core::config::PrincipalIdSource::Env,
        };
        for (plan, passed) in [("plan-va-pass", true), ("plan-va-fail", false)] {
            let dir = tempfile::tempdir().unwrap();
            let state = dir.path().join("state.redb");
            let run_id = record_run_with_checks(&state, &[("row_count", passed)]);
            let result = super::run_verify_after(
                plan,
                PolicyPrincipal::Agent,
                &actor,
                &["row_count".to_string()],
                &run_id,
                &state,
            );
            assert_eq!(result.is_ok(), passed, "{plan}");
            let row = StateStore::open_read_only(&state)
                .unwrap()
                .list_policy_decisions()
                .unwrap()
                .into_iter()
                .find(|d| d.plan_id == plan)
                .expect("the custody row was written");
            assert_eq!(row.principal_ref.as_ref(), Some(&actor), "{plan}");
        }
    }

    /// #1919: a `verify_after` check name can hold a resolved `${VAR}`. The
    /// ledger row is read later by `rocky audit`, which never loads the
    /// config, so the row itself must hold `${NAME}`. So must the gate's
    /// own error.
    #[test]
    fn verify_after_stores_and_prints_a_resolved_check_name_as_its_placeholder() {
        const SECRET: &str = "rocky_1919_verify_check_c0ffee";
        rocky_core::secret_registry::register_substitution("ROCKY_T1919_VERIFY", SECRET);
        let dir = tempfile::tempdir().unwrap();
        let state = dir.path().join("state.redb");
        let run_id = record_run_with_checks(&state, &[(SECRET, false)]);
        let err = super::run_verify_after(
            "plan-1919",
            PolicyPrincipal::Agent,
            &rocky_core::config::PrincipalRef::unnamed(),
            &[SECRET.to_string()],
            &run_id,
            &state,
        )
        .expect_err("a failing named check halts the apply");
        let msg = format!("{err:#}");
        assert!(!msg.contains(SECRET), "gate error leaked: {msg}");
        assert!(msg.contains("${ROCKY_T1919_VERIFY}"), "{msg}");

        let store = StateStore::open_read_only(&state).unwrap();
        let row = store
            .list_policy_decisions()
            .unwrap()
            .into_iter()
            .find(|d| d.plan_id == "plan-1919")
            .expect("the custody row was written");
        let stored = serde_json::to_string(&row).unwrap();
        assert!(!stored.contains(SECRET), "ledger row leaked: {stored}");
        assert_eq!(row.verify_after, vec!["${ROCKY_T1919_VERIFY}".to_string()]);
        assert!(
            row.reason.contains("${ROCKY_T1919_VERIFY}"),
            "{}",
            row.reason
        );
    }

    #[test]
    fn verify_after_fails_closed_when_named_check_absent() {
        // A named check that did not run cannot be confirmed → halt (fail
        // closed). This is the verify_after analog of the false-additive
        // soundness direction.
        let dir = tempfile::tempdir().unwrap();
        let state = dir.path().join("state.redb");
        let run_id = record_run_with_checks(&state, &[("row_count", true)]);
        let err = super::run_verify_after(
            "plan-x",
            PolicyPrincipal::Agent,
            &rocky_core::config::PrincipalRef::unnamed(),
            &["freshness".to_string()],
            &run_id,
            &state,
        )
        .expect_err("an absent named check fails closed");
        assert!(err.to_string().contains("absent"), "{}", err);
    }

    /// Record a run whose single check PASSED but measured nothing — the
    /// `cross_source_overlap_not_applicable` shape (#1706). Separate from
    /// `record_run_with_checks` because the whole point is that `passed: true`
    /// no longer settles the question.
    fn record_run_with_unmeasured_check(state_path: &Path, name: &str, reason: &str) -> String {
        use rocky_core::state::{CheckOutcome, StateStore};
        let now = chrono::Utc::now();
        let run_id = format!("run-{}", now.timestamp_nanos_opt().unwrap_or(0));
        record_run_with_checks_id(state_path, &run_id, now, &[(name, true)]);

        let store = StateStore::open(state_path).unwrap();
        let mut record = store.get_run(&run_id).unwrap().expect("run was recorded");
        record.check_outcomes = vec![CheckOutcome {
            name: name.to_string(),
            passed: true,
            not_evaluated: Some(reason.to_string()),
        }];
        store.record_run(&record).unwrap();
        run_id
    }

    /// 🔴 #1715. A check that ran, measured nothing, and passed is the ABSENT
    /// case wearing `passed: true`. The gate is written fail-closed for absent
    /// — "did not run, cannot be confirmed" — so it must refuse this too.
    ///
    /// Before v27 `CheckOutcome` carried only `{ name, passed }` and this
    /// apply passed its gate on a reading nobody took.
    #[test]
    fn verify_after_fails_closed_when_named_check_measured_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let state = dir.path().join("state.redb");
        let run_id = record_run_with_unmeasured_check(
            &state,
            "cross_source_overlap:duckdb.orders",
            "only one contributing table carries the configured key",
        );
        let err = super::run_verify_after(
            "plan-x",
            PolicyPrincipal::Agent,
            &rocky_core::config::PrincipalRef::unnamed(),
            &["cross_source_overlap:duckdb.orders".to_string()],
            &run_id,
            &state,
        )
        .expect_err("a passing check that measured nothing cannot confirm the gate");
        let msg = err.to_string();
        assert!(
            msg.contains("not evaluated") && msg.contains("only one contributing table"),
            "the halt names why nothing was measured: {msg}"
        );
        // Still the halt-only posture — the migration has landed either way.
        assert!(msg.contains("HAS ALREADY LANDED"), "halt-only state: {msg}");
    }

    /// The refusal above is not blanket: a check that measured something and
    /// passed still confirms the gate. Without this, deleting the `passed`
    /// arm entirely would look like a fix.
    #[test]
    fn verify_after_still_passes_a_check_that_measured_and_passed() {
        let dir = tempfile::tempdir().unwrap();
        let state = dir.path().join("state.redb");
        let run_id = record_run_with_checks(&state, &[("row_count", true)]);
        assert!(
            super::run_verify_after(
                "plan-x",
                PolicyPrincipal::Agent,
                &rocky_core::config::PrincipalRef::unnamed(),
                &["row_count".to_string()],
                &run_id,
                &state,
            )
            .is_ok(),
            "a measured pass still confirms"
        );
    }

    /// #1884: a governed run that succeeded but lost its record still gets
    /// its `verify_after` custody row. The gate finds no record, fails closed,
    /// and writes a `Deny` row — the row that burns the autonomy budget. The
    /// run's own error is what comes back.
    #[tokio::test]
    async fn a_lost_run_record_still_writes_the_verify_after_custody_row() {
        let dir = tempfile::tempdir().unwrap();
        let state = dir.path().join("state.redb");
        let checks = vec!["row_count".to_string()];
        let lost: anyhow::Error = crate::commands::run::RunRecordNotPersisted {
            run_id: "run-lost".into(),
        }
        .into();
        assert!(super::is_lost_run_record(&lost));

        let err = super::verify_after_despite_lost_record(lost, async {
            super::run_verify_after(
                "plan-x",
                PolicyPrincipal::Agent,
                &rocky_core::config::PrincipalRef::unnamed(),
                &checks,
                "run-lost",
                &state,
            )
        })
        .await;
        assert!(
            super::is_lost_run_record(&err),
            "the run's error must survive: {err:#}"
        );
        let decisions = rocky_core::state::StateStore::open(&state)
            .unwrap()
            .list_policy_decisions()
            .unwrap();
        assert!(
            decisions.iter().any(
                |d| d.plan_id == "plan-x" && d.effect == rocky_core::config::PolicyEffect::Deny
            ),
            "the fail-closed custody row must land: {decisions:?}"
        );
        assert!(!super::is_lost_run_record(&anyhow::anyhow!(
            "other failure"
        )));
    }

    #[test]
    fn verify_after_empty_is_noop_even_without_a_run() {
        let dir = tempfile::tempdir().unwrap();
        let state = dir.path().join("state.redb");
        // No required checks → the gate is a no-op and never touches state.
        assert!(
            super::run_verify_after(
                "plan-x",
                PolicyPrincipal::Agent,
                &rocky_core::config::PrincipalRef::unnamed(),
                &[],
                "unused-id",
                &state
            )
            .is_ok()
        );
    }

    /// 🔴 Regression (false-verified): the gate must resolve *this apply's own*
    /// run by id, NOT "the latest run". Two runs share the state store: run A
    /// (this apply, older) failed its required check; a concurrent run B (newer,
    /// "latest") passed the same-named check. If the gate read "latest" it would
    /// verify against B and wrongly pass — so it MUST fail when handed A's id.
    #[test]
    fn verify_after_reads_this_applys_run_not_latest() {
        let dir = tempfile::tempdir().unwrap();
        let state = dir.path().join("state.redb");

        let older = chrono::Utc::now() - chrono::Duration::seconds(60); // A @ 10:00
        let newer = chrono::Utc::now(); // B @ 10:01 (the "latest" by started_at)
        // A is this apply's run: its required check FAILED.
        record_run_with_checks_id(&state, "run-A", older, &[("row_count", false)]);
        // B is a concurrent run that finished later: same check PASSED.
        record_run_with_checks_id(&state, "run-B", newer, &[("row_count", true)]);

        let err = super::run_verify_after(
            "plan-x",
            PolicyPrincipal::Agent,
            &rocky_core::config::PrincipalRef::unnamed(),
            &["row_count".to_string()],
            "run-A",
            &state,
        )
        .expect_err(
            "the gate must fail against THIS apply's run (A, failed), not the latest run (B, passed)",
        );
        let msg = err.to_string();
        assert!(
            msg.contains("verify_after gate FAILED") && msg.contains("row_count"),
            "must fail on A's failed check, got: {msg}"
        );
    }

    /// 🔴 Regression (false-verified): duplicate check names must AND-aggregate.
    /// Per-table checks share a fixed name (`row_count` per table), so a run's
    /// outcomes can carry the same name failed *and* passed. A last-writer-wins
    /// map would let the passing occurrence overwrite the failing one and the
    /// gate would wrongly pass. Every occurrence must be AND-ed → fail.
    #[test]
    fn verify_after_duplicate_check_name_failed_then_passed_fails() {
        let dir = tempfile::tempdir().unwrap();
        let state = dir.path().join("state.redb");
        // Same name, failed first then passed — order chosen so a naive
        // last-writer-wins map would land on `true` and wrongly pass.
        record_run_with_checks_id(
            &state,
            "run-dup",
            chrono::Utc::now(),
            &[("row_count", false), ("row_count", true)],
        );

        let err = super::run_verify_after(
            "plan-x",
            PolicyPrincipal::Agent,
            &rocky_core::config::PrincipalRef::unnamed(),
            &["row_count".to_string()],
            "run-dup",
            &state,
        )
        .expect_err("a failing occurrence of a duplicate check name must fail the gate");
        let msg = err.to_string();
        assert!(
            msg.contains("verify_after gate FAILED") && msg.contains("row_count"),
            "duplicate-name AND-aggregation must surface the failure: {msg}"
        );
    }

    /// #2290: a model-less pipeline that still WRITES (snapshot target, load
    /// target, quality quarantine tables) used to give an empty `touched` set
    /// gated as `NoOp`, so a `deny agent apply` rule was skipped. The write
    /// must be named in the gate; the deny must fire before any warehouse
    /// statement. A read-only quality pipeline stays a no-op.
    #[tokio::test]
    async fn modelless_writing_pipeline_is_denied_by_a_deny_rule() -> anyhow::Result<()> {
        let quality = |mode: &str| {
            format!(
                r#"
[pipeline.p]
type = "quality"

[pipeline.p.target]

[[pipeline.p.tables]]
catalog = "c"
schema = "s"
table = "t"

[pipeline.p.checks]
enabled = true

[pipeline.p.checks.quarantine]
enabled = true
mode = "{mode}"
"#
            )
        };
        let split = quality("split");
        let drop = quality("drop");
        let tag = quality("tag");
        // Keys are bare table names, as the in-run replication gate keys a
        // replication target; `catalog.schema` only where the table is known
        // only at run time.
        let cases: Vec<(&str, &str, bool, &str)> = vec![
            (
                "snapshot",
                r#"
[pipeline.p]
type = "snapshot"
unique_key = ["id"]
updated_at = "updated_at"

[pipeline.p.source]
catalog = "c"
schema = "s"
table = "src"

[pipeline.p.target]
catalog = "c"
schema = "h"
table = "hist"
"#,
                true,
                "hist",
            ),
            (
                "load into a named table",
                r#"
[pipeline.p]
type = "load"
source_dir = "data/"

[pipeline.p.target]
catalog = "c"
schema = "raw"
table = "events"
"#,
                true,
                "events",
            ),
            (
                "load with one table per file",
                r#"
[pipeline.p]
type = "load"
source_dir = "data/"

[pipeline.p.target]
catalog = "c"
schema = "raw"
"#,
                true,
                "c.raw",
            ),
            (
                "load: the contract staging table",
                r#"
[pipeline.p]
type = "load"
source_dir = "data/"

[pipeline.p.target]
catalog = "c"
schema = "raw"
table = "events"
"#,
                true,
                "events__rocky_stg",
            ),
            (
                "quality split: the label working table",
                &split,
                true,
                "_quarantine_labels_*",
            ),
            (
                "quality split: quarantine table",
                &split,
                true,
                "t__quarantine",
            ),
            ("quality split: valid table", &split, true, "t__valid"),
            ("quality drop: valid table", &drop, true, "t__valid"),
            ("quality tag: the table itself", &tag, true, "t"),
            (
                "quality read-only",
                r#"
[pipeline.p]
type = "quality"

[pipeline.p.target]

[[pipeline.p.tables]]
catalog = "c"
schema = "s"
table = "t"

[pipeline.p.checks]
enabled = true
"#,
                false,
                "t",
            ),
        ];
        for (label, pipeline, writes, key, kind) in cases.into_iter().flat_map(|(l, p, w, k)| {
            [PlanKind::AiAuthored, PlanKind::Run]
                .into_iter()
                .map(move |kind| (l, p, w, k, kind))
        }) {
            let dir = tempfile::tempdir()?;
            let config = dir.path().join("rocky.toml");
            // The rule names only the table the pipeline writes. An unrelated
            // compiled model sits in the models dir and is allowed, so the
            // deny can fire only if the write itself is named in the gate.
            let policy = format!(
                "\n[policy]\nversion = 1\ndefault_agent_effect = \"allow\"\n\n\
                 [[policy.rules]]\nprincipal = \"agent\"\ncapability = \"apply\"\n\
                 scope = {{ models = [\"{key}\"] }}\neffect = \"deny\"\n"
            );
            std::fs::write(
                &config,
                format!("[adapter]\ntype = \"duckdb\"\npath = \"x.duckdb\"\n{pipeline}{policy}"),
            )?;
            let mut rp = minimal_run_plan();
            rp.pipeline = Some("p".to_string());
            rp.models = Vec::new();
            rp.execution_layers = Vec::new();
            // A models dir with one unrelated model, as in a project that
            // mixes a snapshot pipeline with transformation models.
            let models = dir.path().join("models");
            write_min_model(&models, "other");
            rp.models_dir = Some(models.to_string_lossy().into_owned());
            let plan_id = crate::plan_store::write_plan_governed(
                dir.path(),
                kind.clone(),
                &rp,
                PolicyPrincipal::Agent,
                crate::plan_store::EmbeddedCapabilities {
                    models_fingerprint: Some("reviewed-fingerprint".to_string()),
                    models_only_fingerprint: None,
                    config_identity: Some("reviewed-config".to_string()),
                    fingerprint_version: crate::plan_store::CURRENT_FINGERPRINT_VERSION,
                    reviewed_source_schemas: Some(BTreeMap::new()),
                    ..Default::default()
                },
            )?;
            super::super::review::write_test_review_marker(dir.path(), &plan_id);
            let state = dir.path().join("state.redb");
            let actor = rocky_core::config::PrincipalRef::unnamed();
            let result = if kind == PlanKind::Run {
                super::run_apply_run_plan(
                    dir.path(),
                    &config,
                    &plan_id,
                    &state,
                    PolicyPrincipal::Agent,
                    &actor,
                    true,
                    crate::commands::apply::ApplyTests::FromConfig,
                )
                .await
            } else {
                super::run_apply_ai_authored_plan(
                    dir.path(),
                    &config,
                    &plan_id,
                    &state,
                    PolicyPrincipal::Agent,
                    &actor,
                    true,
                    crate::commands::apply::ApplyTests::FromConfig,
                )
                .await
            };
            let msg = result.as_ref().err().map(|e| format!("{e:#}"));
            if writes {
                let msg = msg.unwrap_or_default();
                assert!(msg.contains("policy DENIES"), "{label} ({kind:?}): {msg}");
            } else {
                let msg = msg.unwrap_or_default();
                assert!(
                    !msg.contains("policy DENIES"),
                    "{label} ({kind:?}): a read-only quality run writes nothing, so no deny applies: {msg}"
                );
            }
        }
        Ok(())
    }
}

/// #1242: the apply-family ledger seams (governed rule decision, verify-after
/// custody) publish through `LedgerSeamSession`. Every test drives the real
/// session against the two-pod in-memory "S3" harness; interleavings are
/// injected by publishing the winner from pod A before the seam runs on a
/// stale pod B, or by arming deterministic CAS precondition failures — no
/// sleeps, no scheduler dependence.
#[cfg(test)]
mod ledger_seam_cas_tests {
    use std::collections::BTreeMap;
    use std::path::Path;

    use chrono::{TimeZone, Utc};
    use rocky_core::config::{PolicyCapability, PolicyEffect, PolicyPrincipal};
    use rocky_core::fault_store::{FaultMode, FaultOp, PutKind};
    use rocky_core::state::{PolicyDecisionRecord, StateStore};
    use rocky_core::test_harness::{CrossPodHarness, Pod};

    const WINNER_KEY: &str = "winner_table";

    fn state_key() -> String {
        format!(
            "v{}/state.redb",
            rocky_core::state::current_schema_version()
        )
    }

    /// `[state]` on the harness "S3" with CAS, plus `policy_rules`.
    fn cas_config(dir: &Path, policy_rules: &str) -> rocky_core::config::RockyConfig {
        let path = dir.join("rocky.toml");
        std::fs::write(
            &path,
            format!(
                "[state]\nbackend = \"s3\"\ns3_bucket = \"test\"\nconcurrency_control = \"cas\"\n\
                 on_upload_failure = \"skip\"\n\n[state.retry]\nmax_retries = 0\n\n\
                 [policy]\nversion = 1\n{policy_rules}"
            ),
        )
        .unwrap();
        rocky_core::config::load_rocky_config(&path).unwrap()
    }

    /// An agent `apply` rule with a one-failure autonomy budget and a
    /// `verify_after` — the budget-relevant shape that reaches both seams.
    const BUDGET_RULE: &str = r#"
[[policy.rules]]
principal = "agent"
capability = "apply"
scope = { any = true }
effect = "allow"
verify_after = ["row_count"]
autonomy_budget = { failures = 1, window = "7d" }
"#;

    fn row(
        plan_id: &str,
        rule_id: Option<usize>,
        verify_after: &[&str],
        effect: PolicyEffect,
    ) -> PolicyDecisionRecord {
        PolicyDecisionRecord {
            approval: None,
            seq: 0,
            keys_recorded: false,
            fail_closed: false,
            models: Vec::new(),
            timestamp: Utc::now(),
            plan_id: plan_id.to_string(),
            principal: PolicyPrincipal::Agent,
            capability: PolicyCapability::Apply,
            model: "*".to_string(),
            effect,
            rule_id,
            reason: "seeded".to_string(),
            verify_after: verify_after.iter().map(|s| (*s).to_string()).collect(),
            auto_apply: None,
            principal_ref: None,
        }
    }

    /// Publish a winner from `pod`: download, mutate, unconditional upload —
    /// exactly what a concurrent `rocky run` end-upload looks like on the
    /// shared blob.
    async fn publish_winner(pod: &Pod, mutate: impl FnOnce(&StateStore)) {
        let _authority = rocky_core::state_sync::download_state(&pod.cfg, &pod.state_path, false)
            .await
            .unwrap();
        {
            let store = StateStore::open(&pod.state_path).unwrap();
            mutate(&store);
        }
        rocky_core::state_sync::upload_state(&pod.cfg, &pod.state_path, false)
            .await
            .unwrap();
    }

    fn winner_watermark(store: &StateStore) {
        store
            .set_watermark(
                WINNER_KEY,
                &rocky_ir::WatermarkState {
                    last_value: Utc.with_ymd_and_hms(2026, 1, 2, 3, 4, 5).unwrap(),
                    updated_at: Utc::now(),
                    append_unconfirmed: false,
                },
            )
            .unwrap();
    }

    /// Read the PUBLISHED blob through a fresh pod-A download.
    async fn published(harness: &CrossPodHarness) -> StateStore {
        let _authority = rocky_core::state_sync::download_state(
            &harness.pod_a.cfg,
            &harness.pod_a.state_path,
            false,
        )
        .await
        .unwrap();
        StateStore::open(&harness.pod_a.state_path).unwrap()
    }

    fn touched() -> BTreeMap<String, PolicyCapability> {
        let mut t = BTreeMap::new();
        t.insert("orders".to_string(), PolicyCapability::Apply);
        t
    }

    async fn commit_decision(
        cfg: &rocky_core::config::RockyConfig,
        root: &Path,
        state_path: &Path,
    ) -> anyhow::Result<()> {
        super::commit_governed_rule_decision(
            cfg,
            root,
            "plan-x",
            PolicyPrincipal::Agent,
            &rocky_core::config::PrincipalRef::unnamed(),
            &touched(),
            &root.join("models"),
            None,
            &Default::default(),
            state_path,
        )
        .await
    }

    fn rule_rows_for<'a>(
        rows: &'a [PolicyDecisionRecord],
        plan_id: &str,
    ) -> Vec<&'a PolicyDecisionRecord> {
        rows.iter()
            .filter(|d| d.plan_id == plan_id && d.verify_after.is_empty())
            .collect()
    }

    /// The pre-run decision must be RE-EVALUATED on the winner. The winner
    /// (another apply's verify-after failure) lands after this apply's
    /// pre-run gate and newly exhausts the one-failure budget: the fresh
    /// evaluation degrades `allow` to `require_review`, and with no review
    /// marker the seam refuses. The winner's burn pair survives untouched.
    /// Under the old half-seam the stale local ledger was uploaded verbatim:
    /// the command succeeded and the winner's burn pair was erased.
    #[tokio::test]
    async fn rule_decision_seam_refuses_when_the_winner_newly_exhausts_the_budget() {
        let _serial = rocky_core::state_sync::remote_testing::serial_guard();
        let harness = CrossPodHarness::new_s3_like();
        let root = tempfile::tempdir().unwrap();
        let cfg = cas_config(root.path(), BUDGET_RULE);

        // The stale view this apply's pre-run gate cleared against.
        publish_winner(&harness.pod_b, |_| {}).await;
        // The winner: another plan's rule decision + failed custody row.
        publish_winner(&harness.pod_a, |store| {
            store
                .record_policy_decision(&row("other-plan", Some(0), &[], PolicyEffect::Allow))
                .unwrap();
            store
                .record_policy_decision(&row(
                    "other-plan",
                    None,
                    &["row_count"],
                    PolicyEffect::Deny,
                ))
                .unwrap();
        })
        .await;

        let err = commit_decision(&cfg, root.path(), &harness.pod_b.state_path)
            .await
            .expect_err("a fresh require_review with no marker must refuse");
        assert!(
            format!("{err:#}").contains("requires human review"),
            "the refusal must come from the fresh evaluation: {err:#}"
        );

        let remote = published(&harness).await;
        let rows = remote.list_policy_decisions().unwrap();
        assert_eq!(
            rows.iter().filter(|d| d.plan_id == "other-plan").count(),
            2,
            "the winner's burn pair must survive"
        );
        assert!(
            rule_rows_for(&rows, "plan-x").is_empty(),
            "a refused decision must not be published"
        );
    }

    /// Run winner + seam loser both survive, through two forced CAS
    /// conflicts: the decision row lands exactly once (each replay starts
    /// from a fresh download, so a lost attempt's rows never accumulate),
    /// and the seam never falls back to an unconditional blob put.
    #[tokio::test]
    async fn rule_decision_seam_replays_onto_the_winner_and_both_survive() {
        let _serial = rocky_core::state_sync::remote_testing::serial_guard();
        let harness = CrossPodHarness::new_s3_like();
        let root = tempfile::tempdir().unwrap();
        let cfg = cas_config(root.path(), BUDGET_RULE);

        publish_winner(&harness.pod_b, |_| {}).await;
        publish_winner(&harness.pod_a, winner_watermark).await;

        let key = state_key();
        let updates = harness.faults.put_count(&key, PutKind::Update);
        let unconditional = harness.faults.put_count(&key, PutKind::Unconditional);
        harness.faults.arm_precondition_failures(&key, 2);

        commit_decision(&cfg, root.path(), &harness.pod_b.state_path)
            .await
            .expect("the third attempt must commit");

        assert_eq!(
            harness.faults.put_count(&key, PutKind::Update) - updates,
            3,
            "two conflicts must force exactly three CAS attempts"
        );
        assert_eq!(
            harness.faults.put_count(&key, PutKind::Unconditional) - unconditional,
            0,
            "the seam must never fall back to an unconditional blob put"
        );
        let remote = published(&harness).await;
        assert!(
            remote.get_watermark(WINNER_KEY).unwrap().is_some(),
            "the concurrent run's committed watermark must survive (#1228)"
        );
        let rows = remote.list_policy_decisions().unwrap();
        let mine = rule_rows_for(&rows, "plan-x");
        assert_eq!(mine.len(), 1, "exactly one decision row: {mine:?}");
        assert_eq!(mine[0].effect, PolicyEffect::Allow);
        assert_eq!(mine[0].rule_id, Some(0));
    }

    /// Exhaustion: three straight conflicts fail the command with the typed
    /// seam-conflict error and preserve the remote winner; nothing of this
    /// apply is force-published.
    #[tokio::test]
    async fn rule_decision_seam_exhaustion_preserves_the_winner() {
        let _serial = rocky_core::state_sync::remote_testing::serial_guard();
        let harness = CrossPodHarness::new_s3_like();
        let root = tempfile::tempdir().unwrap();
        let cfg = cas_config(root.path(), BUDGET_RULE);

        publish_winner(&harness.pod_a, winner_watermark).await;
        harness.faults.arm_precondition_failures(state_key(), 3);

        let err = commit_decision(&cfg, root.path(), &harness.pod_b.state_path)
            .await
            .expect_err("exhaustion must fail the command");
        assert!(
            err.chain()
                .filter_map(|c| c.downcast_ref::<rocky_core::state_sync::StateSyncError>())
                .any(|e| matches!(
                    e,
                    rocky_core::state_sync::StateSyncError::LedgerSeamConflict { .. }
                )),
            "got: {err:#}"
        );
        let remote = published(&harness).await;
        assert!(remote.get_watermark(WINNER_KEY).unwrap().is_some());
        assert!(rule_rows_for(&remote.list_policy_decisions().unwrap(), "plan-x").is_empty());
    }

    #[derive(Clone, Default)]
    struct CapturedLog(std::sync::Arc<std::sync::Mutex<Vec<u8>>>);

    impl std::io::Write for CapturedLog {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(buf);
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    const NOT_PUBLISHED: &str = "were not published to the remote state";

    /// Run the refused-gate publish from pod B, whose local file holds the
    /// refused run's row and a watermark that never reached the remote.
    /// Returns what it logged at `error`.
    async fn publish_refusal(
        cfg: &rocky_core::config::RockyConfig,
        state_path: &Path,
        suppressed: Option<&str>,
    ) -> String {
        let refused = row("run:refused", None, &[], PolicyEffect::Deny);
        {
            let store = StateStore::open(state_path).unwrap();
            store.record_policy_decision(&refused).unwrap();
            store
                .set_watermark(
                    "never_published",
                    &rocky_ir::WatermarkState {
                        last_value: Utc::now(),
                        updated_at: Utc::now(),
                        append_unconfirmed: false,
                    },
                )
                .unwrap();
        }
        let log = CapturedLog::default();
        let writer = log.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_writer(move || writer.clone())
            .with_max_level(tracing::Level::ERROR)
            .with_ansi(false)
            .finish();
        let guard = tracing::subscriber::set_default(subscriber);
        super::publish_gate_rows(cfg, state_path, vec![refused], suppressed).await;
        drop(guard);
        String::from_utf8(log.0.lock().unwrap().clone()).unwrap()
    }

    fn refused_rows_in(store: &StateStore) -> usize {
        store
            .list_policy_decisions()
            .unwrap()
            .iter()
            .filter(|d| d.plan_id == "run:refused")
            .count()
    }

    /// #2622, without compare-and-swap: only the decision row is published,
    /// on top of what another pod uploaded since this run started. Uploading
    /// the refused run's local file instead would erase that watermark.
    #[tokio::test]
    async fn refused_rows_are_published_without_undoing_another_pods_upload() {
        let _serial = rocky_core::state_sync::remote_testing::serial_guard();
        let harness = CrossPodHarness::new_s3_like();
        let root = tempfile::tempdir().unwrap();
        let mut cfg = cas_config(root.path(), BUDGET_RULE);
        cfg.state.concurrency_control = Some(rocky_core::config::ConcurrencyControl::Off);
        publish_winner(&harness.pod_a, winner_watermark).await;

        let log = publish_refusal(&cfg, &harness.pod_b.state_path, None).await;

        assert!(!log.contains(NOT_PUBLISHED), "{log}");
        let remote = published(&harness).await;
        assert_eq!(refused_rows_in(&remote), 1);
        assert!(remote.get_watermark(WINNER_KEY).unwrap().is_some());
        assert!(remote.get_watermark("never_published").unwrap().is_none());
    }

    /// Under CAS a conflict replays the row on the new winner: one row.
    #[tokio::test]
    async fn refused_rows_replay_through_a_cas_conflict() {
        let _serial = rocky_core::state_sync::remote_testing::serial_guard();
        let harness = CrossPodHarness::new_s3_like();
        let root = tempfile::tempdir().unwrap();
        let cfg = cas_config(root.path(), BUDGET_RULE);
        publish_winner(&harness.pod_a, winner_watermark).await;
        harness.faults.arm_precondition_failures(state_key(), 2);

        let log = publish_refusal(&cfg, &harness.pod_b.state_path, None).await;

        assert!(!log.contains(NOT_PUBLISHED), "{log}");
        let remote = published(&harness).await;
        assert_eq!(refused_rows_in(&remote), 1);
        assert!(remote.get_watermark(WINNER_KEY).unwrap().is_some());
    }

    /// Three conflicts: nothing is forced over the winner, the failure is
    /// logged, and the row stays readable locally.
    #[tokio::test]
    async fn refused_rows_that_exhaust_cas_are_logged_and_stay_local() {
        let _serial = rocky_core::state_sync::remote_testing::serial_guard();
        let harness = CrossPodHarness::new_s3_like();
        let root = tempfile::tempdir().unwrap();
        let cfg = cas_config(root.path(), BUDGET_RULE);
        publish_winner(&harness.pod_a, winner_watermark).await;
        harness.faults.arm_precondition_failures(state_key(), 3);

        let log = publish_refusal(&cfg, &harness.pod_b.state_path, None).await;

        assert!(log.contains(NOT_PUBLISHED), "{log}");
        assert_eq!(
            refused_rows_in(&StateStore::open(&harness.pod_b.state_path).unwrap()),
            1
        );
        let remote = published(&harness).await;
        assert_eq!(refused_rows_in(&remote), 0);
        assert!(remote.get_watermark(WINNER_KEY).unwrap().is_some());
    }

    /// A failed upload is logged, and the row stays readable locally.
    #[tokio::test]
    async fn refused_rows_with_a_failed_upload_are_logged_and_stay_local() {
        let _serial = rocky_core::state_sync::remote_testing::serial_guard();
        let harness = CrossPodHarness::new_s3_like();
        let root = tempfile::tempdir().unwrap();
        let cfg = cas_config(root.path(), BUDGET_RULE);
        publish_winner(&harness.pod_a, winner_watermark).await;
        harness.faults.arm(FaultOp::Put, FaultMode::FailAll);

        let log = publish_refusal(&cfg, &harness.pod_b.state_path, None).await;

        assert!(log.contains(NOT_PUBLISHED), "{log}");
        assert_eq!(
            refused_rows_in(&StateStore::open(&harness.pod_b.state_path).unwrap()),
            1
        );
        harness.faults.clear();
        assert_eq!(refused_rows_in(&published(&harness).await), 0);
    }

    /// A suppressed session publishes nothing, and says so.
    #[tokio::test]
    async fn a_suppressed_session_publishes_no_refused_rows_and_logs_it() {
        let _serial = rocky_core::state_sync::remote_testing::serial_guard();
        let harness = CrossPodHarness::new_s3_like();
        let root = tempfile::tempdir().unwrap();
        let cfg = cas_config(root.path(), BUDGET_RULE);
        publish_winner(&harness.pod_a, winner_watermark).await;
        let puts = harness.faults.count(FaultOp::Put);

        let log = publish_refusal(
            &cfg,
            &harness.pod_b.state_path,
            Some("indeterminate download"),
        )
        .await;

        assert!(log.contains(NOT_PUBLISHED), "{log}");
        assert!(log.contains("indeterminate download"), "{log}");
        assert_eq!(harness.faults.count(FaultOp::Put), puts);
    }

    fn custody_record() -> PolicyDecisionRecord {
        PolicyDecisionRecord {
            approval: None,
            seq: 0,
            // A fixed, distinctive event time: budget consumers key on it, so
            // the published row must carry exactly this value.
            timestamp: Utc.with_ymd_and_hms(2026, 3, 4, 5, 6, 7).unwrap()
                + chrono::Duration::nanoseconds(123_456_789),
            ..row("plan-x", None, &["row_count"], PolicyEffect::Deny)
        }
    }

    /// The custody row is REPLAYED VERBATIM onto the winner across two forced
    /// conflicts: one row, byte-identical event time (no second audit
    /// identity), and the concurrent run's watermark survives. Under the old
    /// half-seam the stale local ledger was uploaded over the winner.
    #[tokio::test]
    async fn custody_seam_replays_the_exact_record_and_both_survive() {
        let _serial = rocky_core::state_sync::remote_testing::serial_guard();
        let harness = CrossPodHarness::new_s3_like();
        let root = tempfile::tempdir().unwrap();
        let cfg = cas_config(root.path(), BUDGET_RULE);

        publish_winner(&harness.pod_b, |_| {}).await;
        publish_winner(&harness.pod_a, winner_watermark).await;
        let key = state_key();
        let updates = harness.faults.put_count(&key, PutKind::Update);
        harness.faults.arm_precondition_failures(&key, 2);

        let record = custody_record();
        super::commit_verify_after_custody(Some(&cfg), &harness.pod_b.state_path, &record)
            .await
            .expect("the third attempt must commit");

        assert_eq!(harness.faults.put_count(&key, PutKind::Update) - updates, 3);
        let remote = published(&harness).await;
        assert!(remote.get_watermark(WINNER_KEY).unwrap().is_some());
        let custody: Vec<PolicyDecisionRecord> = remote
            .list_policy_decisions()
            .unwrap()
            .into_iter()
            .filter(|d| d.plan_id == "plan-x" && !d.verify_after.is_empty())
            .collect();
        assert_eq!(custody.len(), 1, "exactly one custody row: {custody:?}");
        assert_eq!(
            custody[0].timestamp, record.timestamp,
            "the replay must carry the constructed event time, not a new one"
        );
        assert_eq!(custody[0].effect, PolicyEffect::Deny);
        assert_eq!(custody[0].reason, record.reason);
    }

    /// Custody exhaustion fails closed and preserves the winner.
    #[tokio::test]
    async fn custody_seam_exhaustion_preserves_the_winner() {
        let _serial = rocky_core::state_sync::remote_testing::serial_guard();
        let harness = CrossPodHarness::new_s3_like();
        let root = tempfile::tempdir().unwrap();
        let cfg = cas_config(root.path(), BUDGET_RULE);

        publish_winner(&harness.pod_a, winner_watermark).await;
        harness.faults.arm_precondition_failures(state_key(), 3);

        super::commit_verify_after_custody(
            Some(&cfg),
            &harness.pod_b.state_path,
            &custody_record(),
        )
        .await
        .expect_err("exhaustion must fail the command");
        let remote = published(&harness).await;
        assert!(remote.get_watermark(WINNER_KEY).unwrap().is_some());
        assert!(
            remote
                .list_policy_decisions()
                .unwrap()
                .iter()
                .all(|d| d.plan_id != "plan-x"),
            "nothing of the losing seam may be published"
        );
    }

    const PROPOSE_RULE: &str = r#"
[[policy.rules]]
principal = "agent"
capability = "propose"
scope = { any = true }
effect = "allow"
"#;

    const DRAFT_PLAN_ID: &str = "draft:orders";

    fn propose_touched() -> BTreeMap<String, PolicyCapability> {
        let mut t = BTreeMap::new();
        t.insert("orders".to_string(), PolicyCapability::Propose);
        t
    }

    async fn durable_draft_gate(
        cfg: &rocky_core::config::RockyConfig,
        root: &Path,
        state_path: &Path,
    ) -> super::PolicyGate {
        super::evaluate_apply_policy_durable(
            cfg,
            DRAFT_PLAN_ID,
            PolicyPrincipal::Agent,
            &rocky_core::config::PrincipalRef::unnamed(),
            &propose_touched(),
            super::EmptyTouched::Refuse,
            &root.join("models"),
            &Default::default(),
            state_path,
            &[],
            None,
            None,
        )
        .await
        .expect("the gate decision must publish")
    }

    fn draft_rows(rows: &[PolicyDecisionRecord]) -> Vec<&PolicyDecisionRecord> {
        rows.iter().filter(|d| d.plan_id == DRAFT_PLAN_ID).collect()
    }

    /// #2282: a worker's `draft_model` decision survives the loop's next
    /// `download_state` (the one `propose` runs before its gate). The local
    /// file is replaced by the remote blob on that download, so the row has
    /// to be on the remote first. Under the old local-only write the row was
    /// gone after the download.
    #[tokio::test]
    async fn a_draft_decision_survives_the_next_download() {
        let _serial = rocky_core::state_sync::remote_testing::serial_guard();
        let harness = CrossPodHarness::new_s3_like();
        let root = tempfile::tempdir().unwrap();
        let cfg = cas_config(root.path(), PROPOSE_RULE);

        publish_winner(&harness.pod_b, |_| {}).await;
        let gate = durable_draft_gate(&cfg, root.path(), &harness.pod_b.state_path).await;
        assert!(matches!(gate, super::PolicyGate::Allow), "got {gate:?}");

        // What `propose_governed_run_plan` does next.
        let _authority = rocky_core::state_sync::download_state(
            &harness.pod_b.cfg,
            &harness.pod_b.state_path,
            false,
        )
        .await
        .unwrap();
        let after = StateStore::open(&harness.pod_b.state_path).unwrap();
        let rows = after.list_policy_decisions().unwrap();
        assert_eq!(
            draft_rows(&rows).len(),
            1,
            "the draft decision must survive the download: {rows:?}"
        );
    }

    /// A denied draft still owes the ledger its row: every verdict publishes.
    #[tokio::test]
    async fn a_denied_draft_decision_is_published_too() {
        let _serial = rocky_core::state_sync::remote_testing::serial_guard();
        let harness = CrossPodHarness::new_s3_like();
        let root = tempfile::tempdir().unwrap();
        let cfg = cas_config(
            root.path(),
            "\n[[policy.rules]]\nprincipal = \"agent\"\ncapability = \"propose\"\n\
             scope = { any = true }\neffect = \"deny\"\n",
        );

        publish_winner(&harness.pod_b, |_| {}).await;
        let gate = durable_draft_gate(&cfg, root.path(), &harness.pod_b.state_path).await;
        assert!(
            matches!(gate, super::PolicyGate::Deny { .. }),
            "got {gate:?}"
        );

        let remote = published(&harness).await;
        let rows = remote.list_policy_decisions().unwrap();
        let mine = draft_rows(&rows);
        assert_eq!(mine.len(), 1, "{rows:?}");
        assert_eq!(mine[0].effect, PolicyEffect::Deny);
    }

    /// A concurrent writer wins the compare-and-swap twice: the draft decision
    /// is replayed on the winner, lands exactly once, and the winner's own
    /// rows and tables survive. The seam never falls back to an
    /// unconditional put.
    #[tokio::test]
    async fn a_draft_decision_replays_onto_a_concurrent_winner() {
        let _serial = rocky_core::state_sync::remote_testing::serial_guard();
        let harness = CrossPodHarness::new_s3_like();
        let root = tempfile::tempdir().unwrap();
        let cfg = cas_config(root.path(), PROPOSE_RULE);

        publish_winner(&harness.pod_b, |_| {}).await;
        publish_winner(&harness.pod_a, |store| {
            winner_watermark(store);
            store
                .record_policy_decision(&row("other-plan", Some(0), &[], PolicyEffect::Allow))
                .unwrap();
        })
        .await;
        let key = state_key();
        let updates = harness.faults.put_count(&key, PutKind::Update);
        let unconditional = harness.faults.put_count(&key, PutKind::Unconditional);
        harness.faults.arm_precondition_failures(&key, 2);

        durable_draft_gate(&cfg, root.path(), &harness.pod_b.state_path).await;

        assert_eq!(harness.faults.put_count(&key, PutKind::Update) - updates, 3);
        assert_eq!(
            harness.faults.put_count(&key, PutKind::Unconditional) - unconditional,
            0
        );
        let remote = published(&harness).await;
        assert!(remote.get_watermark(WINNER_KEY).unwrap().is_some());
        let rows = remote.list_policy_decisions().unwrap();
        assert_eq!(
            draft_rows(&rows).len(),
            1,
            "exactly one draft row: {rows:?}"
        );
        assert_eq!(
            rows.iter().filter(|d| d.plan_id == "other-plan").count(),
            1,
            "the winner's row must survive: {rows:?}"
        );
    }

    /// Fail-closed: when every attempt conflicts the gate returns an error
    /// (the draft tool rolls the draft back) and the remote winner is kept.
    #[tokio::test]
    async fn a_draft_decision_fails_closed_when_the_ledger_cannot_be_published() {
        let _serial = rocky_core::state_sync::remote_testing::serial_guard();
        let harness = CrossPodHarness::new_s3_like();
        let root = tempfile::tempdir().unwrap();
        let cfg = cas_config(root.path(), PROPOSE_RULE);

        publish_winner(&harness.pod_a, winner_watermark).await;
        harness.faults.arm_precondition_failures(state_key(), 3);

        let result = super::evaluate_apply_policy_durable(
            &cfg,
            DRAFT_PLAN_ID,
            PolicyPrincipal::Agent,
            &rocky_core::config::PrincipalRef::unnamed(),
            &propose_touched(),
            super::EmptyTouched::Refuse,
            &root.path().join("models"),
            &Default::default(),
            &harness.pod_b.state_path,
            &[],
            None,
            None,
        )
        .await;
        assert!(result.is_err(), "exhaustion must not yield a verdict");
        let remote = published(&harness).await;
        assert!(remote.get_watermark(WINNER_KEY).unwrap().is_some());
        assert!(draft_rows(&remote.list_policy_decisions().unwrap()).is_empty());
    }

    /// The worker's gate: synchronous, local file only (what `rocky mcp
    /// --profile worker` runs for `draft_model`).
    fn worker_local_draft_gate(
        cfg: &rocky_core::config::RockyConfig,
        root: &Path,
        state_path: &Path,
    ) -> super::PolicyGate {
        super::evaluate_apply_policy_with_policy(
            cfg.policy.as_ref(),
            DRAFT_PLAN_ID,
            PolicyPrincipal::Agent,
            &rocky_core::config::PrincipalRef::unnamed(),
            &propose_touched(),
            super::EmptyTouched::Refuse,
            &root.join("models"),
            &Default::default(),
            state_path,
            &[],
        )
    }

    /// The trusted loop's propose gate, carrying the worker's draft rows.
    async fn propose_gate_carrying(
        cfg: &rocky_core::config::RockyConfig,
        root: &Path,
        state_path: &Path,
        carry: Option<&[String]>,
    ) -> anyhow::Result<super::PolicyGate> {
        super::evaluate_apply_policy_durable(
            cfg,
            "plan-propose",
            PolicyPrincipal::Agent,
            &rocky_core::config::PrincipalRef::unnamed(),
            &propose_touched(),
            super::EmptyTouched::NoOp,
            &root.join("models"),
            &Default::default(),
            state_path,
            &[],
            None,
            carry,
        )
        .await
    }

    /// #2282 (a): the worker records its `draft_model` row in the LOCAL file
    /// only. The loop's propose downloads remote state, which would replace
    /// that file, so the propose seam reads the row first and publishes it
    /// with its own. Without the carry the row is gone after the download.
    #[tokio::test]
    async fn propose_publishes_the_workers_local_draft_row() {
        let _serial = rocky_core::state_sync::remote_testing::serial_guard();
        let harness = CrossPodHarness::new_s3_like();
        let root = tempfile::tempdir().unwrap();
        let cfg = cas_config(root.path(), PROPOSE_RULE);

        publish_winner(&harness.pod_b, |_| {}).await;
        let puts_before = harness.faults.count(rocky_core::fault_store::FaultOp::Put);
        let gate = worker_local_draft_gate(&cfg, root.path(), &harness.pod_b.state_path);
        assert!(matches!(gate, super::PolicyGate::Allow), "got {gate:?}");
        assert_eq!(
            harness.faults.count(rocky_core::fault_store::FaultOp::Put),
            puts_before,
            "the worker's gate writes nothing remote"
        );

        let models = vec!["orders".to_string()];
        let gate =
            propose_gate_carrying(&cfg, root.path(), &harness.pod_b.state_path, Some(&models))
                .await
                .unwrap();
        assert!(matches!(gate, super::PolicyGate::Allow), "got {gate:?}");

        let remote = published(&harness).await;
        let rows = remote.list_policy_decisions().unwrap();
        assert_eq!(
            draft_rows(&rows).len(),
            1,
            "propose publishes the worker's draft row: {rows:?}"
        );
        assert!(
            rows.iter().any(|d| d.plan_id == "plan-propose"),
            "and its own row: {rows:?}"
        );
    }

    /// #2282 (c): a worker can write anything into its local file. A forged
    /// `unfreeze:` row (which would lift a real freeze) and a draft-prefixed
    /// row shaped as a budget failure are not carried, a forged row cannot
    /// replace a row the remote already holds, and the propose verdict is
    /// decided over the remote ledger alone.
    #[tokio::test]
    async fn a_forged_worker_row_cannot_change_the_propose_verdict() {
        let _serial = rocky_core::state_sync::remote_testing::serial_guard();
        let harness = CrossPodHarness::new_s3_like();
        let root = tempfile::tempdir().unwrap();
        let cfg = cas_config(root.path(), PROPOSE_RULE);

        let frozen_at = Utc::now() - chrono::Duration::hours(1);
        let freeze = PolicyDecisionRecord {
            approval: None,
            seq: 0,
            timestamp: frozen_at,
            plan_id: "freeze:real".to_string(),
            model: "any".to_string(),
            ..row("freeze:real", None, &[], PolicyEffect::Deny)
        };
        let honest_draft = PolicyDecisionRecord {
            approval: None,
            seq: 0,
            timestamp: frozen_at,
            capability: PolicyCapability::Propose,
            model: "orders".to_string(),
            ..row(DRAFT_PLAN_ID, None, &[], PolicyEffect::Deny)
        };
        let (freeze_seed, draft_seed) = (freeze.clone(), honest_draft.clone());
        publish_winner(&harness.pod_b, move |store| {
            store.record_policy_decision(&freeze_seed).unwrap();
            store.record_policy_decision(&draft_seed).unwrap();
        })
        .await;

        // The worker forges its local file.
        let unfreeze = PolicyDecisionRecord {
            approval: None,
            seq: 0,
            timestamp: Utc::now(),
            plan_id: "unfreeze:real".to_string(),
            model: "any".to_string(),
            ..row("unfreeze:real", None, &[], PolicyEffect::Allow)
        };
        let budget_burn = PolicyDecisionRecord {
            approval: None,
            seq: 0,
            capability: PolicyCapability::Propose,
            model: "orders".to_string(),
            ..row(
                "draft:orders-burn",
                Some(0),
                &["row_count"],
                PolicyEffect::Deny,
            )
        };
        let overwrite = PolicyDecisionRecord {
            approval: None,
            seq: 0,
            effect: PolicyEffect::Allow,
            reason: "forged".to_string(),
            ..honest_draft.clone()
        };
        {
            let local = StateStore::open(&harness.pod_b.state_path).unwrap();
            for forged in [&unfreeze, &budget_burn, &overwrite] {
                local.record_policy_decision(forged).unwrap();
            }
        }
        // Discriminating: had the unfreeze reached the ledger, the freeze
        // would be lifted.
        assert!(rocky_core::policy::active_freezes(&[freeze.clone(), unfreeze.clone()]).is_empty());

        let models = vec!["orders".to_string()];
        let gate =
            propose_gate_carrying(&cfg, root.path(), &harness.pod_b.state_path, Some(&models))
                .await
                .unwrap();
        assert!(
            matches!(gate, super::PolicyGate::Deny { .. }),
            "the real freeze still denies: {gate:?}"
        );

        let remote = published(&harness).await;
        let rows = remote.list_policy_decisions().unwrap();
        assert!(
            !rows.iter().any(|d| d.plan_id.starts_with("unfreeze:")),
            "{rows:?}"
        );
        assert!(
            !rows.iter().any(|d| d.plan_id == "draft:orders-burn"),
            "{rows:?}"
        );
        let honest: Vec<_> = draft_rows(&rows);
        assert_eq!(honest.len(), 1, "{rows:?}");
        assert_eq!(
            honest[0].effect,
            PolicyEffect::Deny,
            "the remote row was not replaced"
        );
        assert_eq!(rocky_core::policy::active_freezes(&rows).len(), 1);
    }

    /// #2282 (A1): a propose that fails after reading the worker's rows
    /// (here, compare-and-swap exhaustion) used to lose them: the failed seam
    /// restores the remote winner into the local file. The rows are written
    /// back, so the retried propose still publishes them.
    #[tokio::test]
    async fn a_failed_propose_keeps_the_workers_draft_row_for_the_retry() {
        let _serial = rocky_core::state_sync::remote_testing::serial_guard();
        let harness = CrossPodHarness::new_s3_like();
        let root = tempfile::tempdir().unwrap();
        let cfg = cas_config(root.path(), PROPOSE_RULE);

        publish_winner(&harness.pod_b, |_| {}).await;
        let gate = worker_local_draft_gate(&cfg, root.path(), &harness.pod_b.state_path);
        assert!(matches!(gate, super::PolicyGate::Allow), "got {gate:?}");

        let models = vec!["orders".to_string()];
        harness.faults.arm_precondition_failures(state_key(), 3);
        let failed =
            propose_gate_carrying(&cfg, root.path(), &harness.pod_b.state_path, Some(&models))
                .await;
        assert!(failed.is_err(), "exhaustion must refuse the propose");
        assert!(
            draft_rows(&published(&harness).await.list_policy_decisions().unwrap()).is_empty(),
            "nothing of the failed propose is published"
        );

        let gate =
            propose_gate_carrying(&cfg, root.path(), &harness.pod_b.state_path, Some(&models))
                .await
                .unwrap();
        assert!(matches!(gate, super::PolicyGate::Allow), "got {gate:?}");
        let rows = published(&harness).await.list_policy_decisions().unwrap();
        assert_eq!(
            draft_rows(&rows).len(),
            1,
            "the retried propose publishes the worker's draft row: {rows:?}"
        );
    }

    /// #2292: a crash between the first download and the write-back loses
    /// the carried rows unless a sidecar holds them. Here the rows are in the
    /// sidecar and the local file is replaced by an empty one (what the
    /// download does): the next propose still carries them, and a clean
    /// propose leaves no sidecar behind.
    #[tokio::test]
    async fn a_crash_after_the_download_does_not_lose_the_carried_rows() {
        let _serial = rocky_core::state_sync::remote_testing::serial_guard();
        let harness = CrossPodHarness::new_s3_like();
        let root = tempfile::tempdir().unwrap();
        let cfg = cas_config(root.path(), PROPOSE_RULE);
        let models = vec!["orders".to_string()];

        publish_winner(&harness.pod_b, |_| {}).await;
        let gate = worker_local_draft_gate(&cfg, root.path(), &harness.pod_b.state_path);
        assert!(matches!(gate, super::PolicyGate::Allow), "got {gate:?}");
        let carried =
            super::local_draft_rows_to_carry(&harness.pod_b.state_path, &models, Utc::now())
                .unwrap();
        assert_eq!(carried.len(), 1);

        // The crashed propose: sidecar written, then the download replaced
        // the local file (no worker row in it), then the process died.
        super::write_carried_sidecar(&harness.pod_b.state_path, &carried);
        std::fs::remove_file(&harness.pod_b.state_path).unwrap();
        let after_crash =
            super::local_draft_rows_to_carry(&harness.pod_b.state_path, &models, Utc::now())
                .unwrap();
        assert_eq!(after_crash.len(), 1, "the sidecar carries the row");

        let gate =
            propose_gate_carrying(&cfg, root.path(), &harness.pod_b.state_path, Some(&models))
                .await
                .unwrap();
        assert!(matches!(gate, super::PolicyGate::Allow), "got {gate:?}");
        let rows = published(&harness).await.list_policy_decisions().unwrap();
        assert_eq!(
            draft_rows(&rows).len(),
            1,
            "published after the crash: {rows:?}"
        );
        assert!(
            !super::carried_sidecar_path(&harness.pod_b.state_path).exists(),
            "a finished propose leaves no sidecar"
        );
    }

    /// #2282 (A2): the worker controls its local file, so the carried set is
    /// bounded. 10,001 future-dated draft rows carry at most the per-draft
    /// cap, none dated after the propose's clock, and a row whose `plan_id`
    /// does not name its own model is not carried at all. Reads the file
    /// directly, so it runs without the remote-test serial guard; the
    /// published side is
    /// `a_flood_of_future_dated_draft_rows_is_capped_and_clamped`.
    #[test]
    fn the_carried_draft_set_is_capped_clamped_and_shape_checked() {
        let dir = tempfile::tempdir().unwrap();
        let state_path = dir.path().join("state.redb");
        let now = Utc::now();
        let base = now + chrono::Duration::days(365);
        {
            let local = StateStore::open(&state_path).unwrap();
            for i in 0..10_001i64 {
                local
                    .record_policy_decision(&PolicyDecisionRecord {
                        approval: None,
                        seq: 0,
                        timestamp: base + chrono::Duration::seconds(i),
                        capability: PolicyCapability::Propose,
                        model: "orders".to_string(),
                        reason: format!("forged {i}"),
                        ..row(DRAFT_PLAN_ID, None, &[], PolicyEffect::Allow)
                    })
                    .unwrap();
            }
            local
                .record_policy_decision(&PolicyDecisionRecord {
                    approval: None,
                    seq: 0,
                    capability: PolicyCapability::Propose,
                    model: "orders".to_string(),
                    ..row("draft:other", None, &[], PolicyEffect::Allow)
                })
                .unwrap();
        }
        let carried =
            super::local_draft_rows_to_carry(&state_path, &["orders".to_string()], now).unwrap();
        assert!(!carried.is_empty(), "a well-shaped row is still carried");
        assert!(
            carried.len() <= super::MAX_CARRIED_PER_DRAFT,
            "at most the per-draft cap: {}",
            carried.len()
        );
        assert!(
            carried.iter().all(|d| d.timestamp <= now),
            "no carried row is dated after the propose's clock"
        );
        assert!(
            carried.iter().all(|d| d.plan_id == DRAFT_PLAN_ID),
            "a plan_id that does not name its model is not carried"
        );
    }

    /// The published side of the bound: future-dated forged rows reach the
    /// remote ledger capped and dated no later than the propose.
    #[tokio::test]
    async fn a_flood_of_future_dated_draft_rows_is_capped_and_clamped() {
        let _serial = rocky_core::state_sync::remote_testing::serial_guard();
        let harness = CrossPodHarness::new_s3_like();
        let root = tempfile::tempdir().unwrap();
        let cfg = cas_config(root.path(), PROPOSE_RULE);

        publish_winner(&harness.pod_b, |_| {}).await;
        let base = Utc::now() + chrono::Duration::days(365);
        {
            let local = StateStore::open(&harness.pod_b.state_path).unwrap();
            for i in 0..20i64 {
                local
                    .record_policy_decision(&PolicyDecisionRecord {
                        approval: None,
                        seq: 0,
                        timestamp: base + chrono::Duration::seconds(i),
                        capability: PolicyCapability::Propose,
                        model: "orders".to_string(),
                        reason: format!("forged {i}"),
                        ..row(DRAFT_PLAN_ID, None, &[], PolicyEffect::Allow)
                    })
                    .unwrap();
            }
            local
                .record_policy_decision(&PolicyDecisionRecord {
                    approval: None,
                    seq: 0,
                    capability: PolicyCapability::Propose,
                    model: "orders".to_string(),
                    ..row("draft:other", None, &[], PolicyEffect::Allow)
                })
                .unwrap();
        }

        let models = vec!["orders".to_string()];
        propose_gate_carrying(&cfg, root.path(), &harness.pod_b.state_path, Some(&models))
            .await
            .unwrap();
        let after = Utc::now();
        let rows = published(&harness).await.list_policy_decisions().unwrap();
        let carried = draft_rows(&rows);
        assert!(!carried.is_empty(), "a well-shaped row is still carried");
        assert!(
            carried.len() <= super::MAX_CARRIED_PER_DRAFT,
            "at most the per-draft cap: {}",
            carried.len()
        );
        assert!(
            carried.iter().all(|d| d.timestamp <= after),
            "no carried row is dated after the propose"
        );
        assert!(
            !rows.iter().any(|d| d.plan_id == "draft:other"),
            "a plan_id that does not name its model is not carried"
        );
    }
}

/// #3009: see [`super::warehouse_reading_fixture`].
#[cfg(test)]
mod warehouse_reading_tests {
    use super::super::warehouse_reading_fixture::*;

    /// Mutation that must turn this red: compile with no `target_dialects` in
    /// `model_attributes`, `run_executable_models` or `compile_target_to_name`.
    #[test]
    fn the_policy_gate_compiles_read_as_the_warehouse_does() {
        let fx = fixture();
        let dialects = fx.dialects();
        let attrs = super::model_attributes(&fx.models, None, &dialects, &Default::default())
            .expect("attributes");
        assert_eq!(attrs["up"].reachable_downstreams, Some(1));
        let plan: crate::output::RunPlan = serde_json::from_value(serde_json::json!({
            "filter": null,
        }))
        .expect("run plan");
        let executable = super::run_executable_models(&fx.models, None, &plan, &dialects);
        assert_eq!(executable.expect("compiles").len(), 2);
        assert_eq!(
            super::compile_target_to_name(&fx.models, None, &dialects).len(),
            2
        );
    }

    /// Mutation that must turn this red: pass `Default::default()` for the
    /// dialects in `evaluate_apply_policy`.
    #[test]
    fn the_config_path_policy_gate_reads_as_the_warehouse_does() {
        use std::collections::BTreeMap;
        let fx = fixture_with(
            "\n[policy]\nversion = 1\n\n[[policy.rules]]\nprincipal = \"agent\"\n\
             capability = \"apply\"\neffect = \"allow\"\nscope = { any = true }\n",
        );
        let touched = BTreeMap::from([(
            "down".to_string(),
            rocky_core::config::PolicyCapability::Apply,
        )]);
        let gate = super::evaluate_apply_policy(
            &fx.config,
            "plan",
            rocky_core::config::PolicyPrincipal::Agent,
            &rocky_core::config::PrincipalRef::unnamed(),
            &touched,
            super::EmptyTouched::Refuse,
            &fx.models,
            &fx.state,
            &[],
        );
        assert!(matches!(gate, super::PolicyGate::Allow), "{gate:?}");
    }
}
