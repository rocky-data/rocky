//! The fulfillment loop's ONLY entries into the engine.
//!
//! The fulfillment driver (a separate crate) consumes `rocky-cli` as a
//! library, and this module is the whole surface it may touch. Every
//! function here names the invariant it guards; anything not exported
//! here is not the loop's business. Structural backing: after the MCP
//! propose tool adopted [`propose_governed_run_plan`], every raw plan
//! writer in `plan_store` went `pub(crate)` — no public API can mint an
//! `AiAuthored` plan without crossing the policy gate inside the helper,
//! and a compile-fail suite pins that the writer symbols are not
//! nameable from outside this crate.

use std::path::Path;

use anyhow::{Context, Result};
use rocky_core::config::PolicyPrincipal;

use crate::commands::apply::ApplyOutcome;
use crate::output::RunPlan;
use crate::plan_store::PlanKind;

pub use crate::commands::apply::ApplyOutcome as TypedApplyOutcome;
// The runner's OWN verification oracles at `verifying` — already-pub
// engine surfaces, re-exported so the loop's whole engine surface stays
// this one module.
pub use crate::commands::compile::compile_output;
pub use crate::commands::product::{
    ProductApproveOutput, ProductCompileOutput, ProductStatusOutput, ProductVerifyOutput,
    VerifyStatus,
};
// The typed review-marker oracle the loop polls (`run_review_status` is
// its printing CLI shell).
pub use crate::commands::review::{compute_review_status, run_review_status};
pub use crate::commands::run::RunTermination;
#[cfg(feature = "duckdb")]
pub use crate::commands::test::{dialect_warning, test_output};
// How many declarative tests the runner WOULD execute for a model. The
// loop reports these as deferred at `verifying`, where the target is not
// materialised yet and none of them can run. Shares the declarative
// runner's own loader so the counted set is the executed set.
#[cfg(feature = "duckdb")]
pub use crate::commands::test::declarative_test_count;
// A digest over the EXPANDED check set — the vector the runner iterates,
// after `[[use_test]]` references are resolved. Hashing the expansion
// rather than the files it came from is what makes the custody check
// cover `models/test_definitions.toml`, which is not a lowering artifact
// and is hashed nowhere. This is the VERIFY-time entry: it pins a value
// and nothing is about to run.
#[cfg(feature = "duckdb")]
pub use crate::commands::test::declarative_check_digest;
// The count and the digest from ONE load. Calling the two entry points above
// separately makes them two reads at two times, so an edit between them lets
// the bundle report a deferred check it never pinned (#1804). The verify
// bundle needs both, so it takes this.
#[cfg(feature = "duckdb")]
pub use crate::commands::test::{DeclarativeCheckSnapshot, declarative_check_snapshot};
/// The name without the loader. A build with no duckdb feature cannot ask
/// the runner what it would execute, but the loop still names this type in
/// the signature that returns the refusal (#2841). Uninhabited, so such a
/// build cannot produce a count or a digest.
#[cfg(not(feature = "duckdb"))]
#[derive(Debug, Clone)]
pub struct DeclarativeCheckSnapshot {
    /// How many checks the runner would execute.
    pub count: usize,
    /// The digest pinning exactly that set.
    pub digest: String,
    /// Never read: it is here only so no value can exist.
    #[allow(dead_code)]
    never: std::convert::Infallible,
}
// The digest's SCHEME predicate. A persisted digest is opaque, so the
// loop cannot tell "the checks moved" from "this binary hashes a
// different preimage than the build that pinned this" without asking.
// The two need different remedies: the first is a restore, the second
// no restore can ever fix, and reporting the second as the first is a
// custody hold with an instruction that cannot resolve it.
#[cfg(feature = "duckdb")]
pub use crate::commands::test::{CHECK_SET_DIGEST_SCHEME, check_set_digest_scheme_is_current};
// The OBSERVATION-time entry: one owned, digested snapshot of the check
// set, with the warehouse it runs against already bound. The custody
// gate compares `digest()` and then hands this same handle to
// `observe_declarative_checks`, which consumes it — so the set that was
// compared is the set that runs, against the warehouse the handle
// already holds.
//
// THE ORDER, as it actually is. `bind` digests the check set FIRST and
// resolves the adapter SECOND. So the warehouse is NOT "resolved before
// the digest existed" — this comment said that and had the two lines of
// `LoadedCheckSet::bind` in the wrong order. What holds is EXPOSURE
// order, which is the property the reroute argument needs anyway: `bind`
// is the only constructor and returns both halves or neither, so no
// caller can read `digest()` from a handle whose warehouse is still
// unresolved, and `run(self)` takes no config path to resolve a
// different one.
//
// It is also NOT "no second read of the filesystem in between", which
// this comment also claimed — flatly contradicting `LoadedCheckSet`'s
// own type doc one crate over, which disowns that exact sentence by
// name. `resolve_warehouse_adapter` reads `rocky.toml` AFTER the digest
// is computed, and the bound adapter keeps reading files while it runs
// (Snowflake key-pair auth re-reads its PEM inside per-request
// `get_token`). The guarantee is caller substitution, not filesystem
// quiescence.
//
// `BindFailure` keeps a config problem from being reported as a custody
// divergence, whose remedy would not fix it.
#[cfg(feature = "duckdb")]
pub use crate::commands::test::{BindFailure, LoadedCheckSet};
// The loop's stop report (registered in export-schemas as `fulfill`),
// and the one JSON printer, so the loop's whole rocky-cli surface stays
// this module.
pub use crate::output::{FulfillOutput, print_json};

// ---------------------------------------------------------------------------
// The governed propose helper (one gate sequence, two consumers)
// ---------------------------------------------------------------------------

/// A plan's product identity, both halves together.
///
/// The pair is all-or-nothing by construction: a plan binds to a product
/// AND its approved spec revision, or to neither — an `Option` of this
/// struct cannot represent the half-bound state the MCP surface must
/// refuse by hand.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProductBinding {
    /// `product:<name>` — opaque to the engine, carried and echoed.
    pub product_id: String,
    /// `sha256:<hex>` of the approved spec — opaque to the engine.
    pub spec_digest: String,
}

/// The policy verdict that stopped (or gated) a propose.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PolicyRefusal {
    /// The model the most-restrictive verdict landed on.
    pub model: String,
    /// Zero-based index of the deciding `[[policy.rules]]` entry, when a
    /// rule (rather than the default posture) decided.
    pub rule_id: Option<usize>,
    /// The evaluator's human-readable reason.
    pub reason: String,
}

/// What a governed propose produced. Three outcomes, typed — never a
/// `Result<()>` a caller could mis-journal.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProposeOutcome {
    /// The policy allowed (or was not configured): the plan is persisted
    /// and ready for review/apply.
    Written {
        /// The persisted plan's blake3 id.
        plan_id: String,
        /// Every compiled model name (the propose-time echo).
        models: Vec<String>,
        /// The product identity, echoed when the propose carried one.
        product_id: Option<String>,
        /// The approved spec digest, echoed when the propose carried one.
        spec_digest: Option<String>,
    },
    /// The policy requires human review: the plan IS persisted (it is on
    /// its way to a reviewer) and the typed handoff carries what a
    /// runner needs to wait on `rocky review <plan_id> --approve`.
    ReviewRequired {
        /// The persisted plan's blake3 id.
        plan_id: String,
        /// The product identity, echoed when the propose carried one.
        product_id: Option<String>,
        /// The approved spec digest, echoed when the propose carried one.
        spec_digest: Option<String>,
        /// The verdict that gated it.
        refusal: PolicyRefusal,
    },
    /// The policy denies: NOTHING was persisted (a deny cannot be
    /// satisfied by review), and the decision is already in the audit
    /// ledger.
    Denied {
        /// The verdict that denied it.
        refusal: PolicyRefusal,
    },
}

/// A propose failure BEFORE the policy gate could produce an outcome.
///
/// Each variant corresponds to one failure class the MCP wire surface
/// already distinguishes; the mcp layer maps them back onto its existing
/// envelopes with the exact same wording, so extracting the helper is
/// wire-neutral. No MCP error types enter this crate.
#[derive(thiserror::Error)]
pub enum ProposeError {
    /// The project did not compile; carries the compile error chain.
    #[error("compile failed: {0}")]
    Compile(String),
    /// The project compiled to zero models — nothing to propose.
    #[error("project has no compiled models to propose")]
    EmptyProject,
    /// The requested `--model` filter matches no compiled model.
    #[error("model '{0}' not found")]
    ModelNotFound(String),
    /// Computing the deterministic plan id failed.
    #[error("failed to compute plan id: {0}")]
    PlanId(String),
    /// The remote-ledger download or decision publish around the policy gate
    /// failed (fail-closed: a cross-pod freeze must be enforced before a plan
    /// is persisted, and the gate's decision row must reach the shared ledger).
    #[error("failed to sync remote state around the policy gate: {0}")]
    LedgerDownload(String),
    /// The durable freeze-marker list failed (fail-closed for the same
    /// reason).
    #[error("failed to list durable freeze markers before the policy gate: {0}")]
    MarkerList(String),
    /// The project config exists but could not be read, so any configured
    /// `[policy]` rules cannot be evaluated (fail-closed).
    #[error(
        "the project config failed to load, so any configured [policy] rules cannot be \
         enforced (fail-closed). Fix the config and re-run. Cause: {0}"
    )]
    PolicyUnreadable(String),
    /// Persisting the gated plan failed.
    #[error("failed to write AI-authored plan: {0}")]
    PlanWrite(String),
}

/// `Debug` prints the rendered `Display` text. A derived `Debug` would print
/// the plaintext of every field and wrapped error (#1919).
impl std::fmt::Debug for ProposeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        rocky_core::secret_registry::fmt_rendered_debug(f, "ProposeError", self)
    }
}

/// Everything a governed propose needs, resolved by the caller.
#[derive(Debug)]
pub struct ProposeRequest<'a> {
    /// Project root — the plan store lives at `<root>/.rocky/plans`.
    pub root: &'a Path,
    /// The `rocky.toml` path.
    pub config_path: &'a Path,
    /// The models directory the compile reads.
    pub models_dir: &'a Path,
    /// The resolved state-store path (ledger + freeze reads).
    pub state_path: &'a Path,
    /// Single-model selection, `None` = every model.
    pub model: Option<String>,
    /// The product identity, when the plan fulfils an approved spec.
    pub product: Option<ProductBinding>,
    /// Caller-supplied idempotency key. When absent and `product` is
    /// present, the documented `<product_id>@<spec_digest>` fallback is
    /// derived so a product propose never bypasses dedup.
    pub idempotency_key: Option<String>,
    /// Who is proposing (RV4-P1), stamped on the gate's decision rows. The
    /// gate still evaluates the `agent` class.
    pub actor: &'a rocky_core::config::PrincipalRef,
}

/// Compile the project the way the MCP server's propose always has:
/// source schemas from the warm schema cache when `[cache.schemas]`
/// allows, degrading to empty on a cold cache / unloadable config (the
/// typecheck then falls back to `Unknown` for source-leaf columns).
fn compile_for_propose(
    config_path: &Path,
    models_dir: &Path,
    state_path: &Path,
) -> anyhow::Result<(
    rocky_compiler::compile::CompilerConfig,
    rocky_compiler::compile::CompileResult,
)> {
    use rocky_compiler::compile::{self, CompilerConfig};

    let source_schemas = load_source_schemas_best_effort(config_path, state_path);
    let config = CompilerConfig {
        models_dir: models_dir.to_path_buf(),
        contracts_dir: None,
        source_schemas,
        // Each model's warehouse, so the plan is refused on the cast errors
        // `rocky compile` refuses on (#2342).
        target_dialects: super::compile::target_dialects_at(config_path),
        ..Default::default()
    };
    let result = compile::compile(&config).map_err(|e| anyhow::anyhow!("compile failed: {e}"))?;
    Ok((config, result))
}

/// The sources a propose describes to settle its contract verdicts. Empty
/// when nothing needs a describe, or when the config or the adapter cannot be
/// resolved: the propose then keeps its cache-only verdict, as before #2896.
///
/// It describes for the whole project, also for a `--model` propose, and it
/// runs before the policy gate (#2934). Both are deliberate: the described
/// map is part of the plan's capabilities, which the `plan_id` hashes, and
/// the gate needs that id. So an `E011` in another model refuses a `--model`
/// propose (as any compile error there already does in `build_ai_run_plan`),
/// and a propose the policy denies has still opened the warehouse read-only.
async fn describe_for_propose(
    config_path: &Path,
    model_only: bool,
    compiler_config: &rocky_compiler::compile::CompilerConfig,
    result: &rocky_compiler::compile::CompileResult,
) -> std::collections::HashMap<String, Vec<rocky_compiler::types::TypedColumn>> {
    let Ok(cfg) = rocky_core::config::load_rocky_config(config_path) else {
        return std::collections::HashMap::new();
    };
    let Some(adapter) = ai_plan_apply_adapter(&cfg, model_only) else {
        return std::collections::HashMap::new();
    };
    super::run::describe_sources_on_adapter(result, compiler_config, &cfg, &adapter).await
}

/// The adapter `rocky apply` runs an AI-authored plan on. The plan names no
/// pipeline, so the run resolves it as a run with no `--pipeline` does: a
/// `--model` run through `resolve_model_run_target`, any other run through
/// `resolve_pipeline`. `None` when the run would refuse to pick one.
fn ai_plan_apply_adapter(
    cfg: &rocky_core::config::RockyConfig,
    model_only: bool,
) -> Option<String> {
    if model_only {
        super::run::resolve_model_run_target(cfg, None)
            .ok()
            .map(|(adapter, _, _)| adapter)
    } else {
        crate::registry::resolve_pipeline(cfg, None)
            .ok()
            .map(|(_, pipeline)| pipeline.target_adapter().to_string())
    }
}

/// Typed source schemas from the persisted schema cache, honouring
/// `[cache.schemas]`. Empty on a cold cache / missing config / disabled
/// cache — never an error (the compile degrades, exactly as `rocky
/// compile` does without a warm cache).
fn load_source_schemas_best_effort(
    config_path: &Path,
    state_path: &Path,
) -> std::collections::HashMap<String, Vec<rocky_compiler::types::TypedColumn>> {
    use rocky_compiler::schema_cache::load_source_schemas_from_cache;
    use rocky_core::state::StateStore;

    let Ok(cfg) = rocky_core::config::load_rocky_config(config_path) else {
        return std::collections::HashMap::new();
    };
    if !cfg.cache.schemas.enabled {
        return std::collections::HashMap::new();
    }
    let Ok(store) = StateStore::open_read_only_or_empty(state_path) else {
        return std::collections::HashMap::new();
    };
    load_source_schemas_from_cache(&store, chrono::Utc::now(), cfg.cache.schemas.ttl())
        .unwrap_or_default()
}

/// Build the operational `RunPlan` an AI-authored propose persists.
///
/// Shared by the governed propose helper (below); previously duplicated
/// in the MCP server.
pub(crate) fn build_ai_run_plan(
    model: Option<String>,
    result: &rocky_compiler::compile::CompileResult,
    product_id: Option<String>,
    spec_digest: Option<String>,
    idempotency_key: Option<String>,
) -> Result<RunPlan, ProposeError> {
    let errors: Vec<String> = result
        .diagnostics
        .iter()
        .filter(|diagnostic| {
            diagnostic.is_error() && !rocky_compiler::consumers::is_consumer_diagnostic(diagnostic)
        })
        .map(|diagnostic| {
            format!(
                "{} [{}] {}",
                diagnostic.model, diagnostic.code, diagnostic.message
            )
        })
        .collect();
    if !errors.is_empty() {
        return Err(ProposeError::Compile(errors.join("\n")));
    }
    let models: Vec<String> = result
        .project
        .models
        .iter()
        .map(|m| m.config.name.clone())
        .collect();
    let execution_layers: Vec<Vec<String>> = result.project.layers.clone();
    Ok(RunPlan {
        filter: None,
        pipeline: None,
        model,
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
        idempotency_key,
        governance_override: None,
        models,
        execution_layers,
        product_id,
        spec_digest,
        intent: None,
    })
}

/// The ONE governed propose sequence, shared by the MCP `propose` tool
/// and the fulfillment loop's controlled propose.
///
/// Invariant guarded: an AI-authored plan reaches disk ONLY through this
/// sequence — compile → plan build → capability classification →
/// deterministic plan id → authoritative ledger sync → durable freeze
/// markers → the policy gate — and a `deny` persists nothing. "Same
/// sequence as the MCP tool" used to be a prose claim between two
/// hand-composed copies; this function makes it structural, and the raw
/// plan writers are `pub(crate)` so no caller can skip it.
///
/// Behavior notes, pinned by the mcp wire-parity goldens:
/// - Absent a `[policy]` block the gate resolves `NotConfigured` and the
///   plan writes exactly as before the policy plane existed.
/// - `ReviewRequired` PERSISTS the plan (a reviewer needs it);
///   `Denied` does not.
/// - The propose-time capability classification is embedded into the
///   hashed payload, so the reviewed decision binds to the `plan_id`.
pub async fn propose_governed_run_plan(
    request: ProposeRequest<'_>,
) -> Result<ProposeOutcome, ProposeError> {
    let ProposeRequest {
        root,
        config_path,
        models_dir,
        state_path,
        model,
        product,
        idempotency_key,
        actor,
    } = request;

    let (compiler_config, mut result) = compile_for_propose(config_path, models_dir, state_path)
        .map_err(|e| ProposeError::Compile(format!("{e:#}")))?;
    // Check the contract types the cache cannot settle as `rocky plan` and
    // `rocky run` check them (#2896): describe the sources on the warehouse
    // the apply runs on, before `build_ai_run_plan` refuses on an error. The
    // agent's apply replays this map and never describes live.
    let described =
        describe_for_propose(config_path, model.is_some(), &compiler_config, &result).await;
    super::run::settle_contracts_with_described_sources(&mut result, &compiler_config, &described);
    if result.project.models.is_empty() {
        return Err(ProposeError::EmptyProject);
    }
    let models: Vec<String> = result
        .project
        .models
        .iter()
        .map(|m| m.config.name.clone())
        .collect();

    // A model filter must select something, or the plan applies to nothing.
    if let Some(model) = model.as_deref()
        && !models.iter().any(|m| m == model)
    {
        return Err(ProposeError::ModelNotFound(model.to_string()));
    }

    let (product_id, spec_digest) = match &product {
        Some(binding) => (
            Some(binding.product_id.clone()),
            Some(binding.spec_digest.clone()),
        ),
        None => (None, None),
    };
    // Runner-supplied idempotency key wins; when the product pair is
    // present and no key was supplied, derive the documented
    // attempt-aliasing fallback so a product propose never bypasses dedup
    // (`None` would — the run path skips dedup entirely without a key).
    let idempotency_key = idempotency_key.or_else(|| {
        product
            .as_ref()
            .map(|binding| format!("{}@{}", binding.product_id, binding.spec_digest))
    });
    let run_plan = build_ai_run_plan(
        model,
        &result,
        product_id.clone(),
        spec_digest.clone(),
        idempotency_key,
    )?;

    // Embed the propose-time change-classification so the reviewed
    // capabilities bind to the plan_id (a creds-free / non-git project
    // fails closed — every model classified breaking).
    //
    // Fingerprint the scope `rocky apply` executes for this plan, resolved
    // by the same `approval_scope` plan and apply use: the pipeline's
    // directory and file glob, not `models_dir` without a glob. Otherwise
    // plan and apply hash different model sets and the apply refuses an
    // unchanged plan. An unresolvable scope refuses the propose.
    //
    // Resolved against the config path joined to `root`, as review does, so
    // the directory and the glob are both anchored at the project root. A
    // relative glob over a root-anchored directory matches nothing.
    let scope_config_path = root.join(config_path);
    let scope = rocky_core::config::load_optional_project_config(Some(&scope_config_path))
        .map_err(anyhow::Error::from)
        .and_then(|cfg| {
            super::approval_scope::approval_scope_at(
                cfg.as_ref(),
                root,
                &scope_config_path,
                &run_plan,
            )
        })
        .map_err(|e| ProposeError::Compile(format!("{e:#}")))?;
    let mut capabilities = super::plan::compute_embedded_capabilities_for_scope(
        config_path,
        Some(&scope),
        "main",
        Some(state_path),
        None, // no `--env`; governance identity binds defaults
        // `build_ai_run_plan` persists `run_all=false, models_dir=None`,
        // so the apply never reaches the mask-reconciling model leg — the
        // mask is never bound, `false` on both sides.
        false,
    )
    // A malformed surrogate-key spec must refuse rather than fingerprint the
    // plan without it (#1730). `Compile` is the closest existing variant: the
    // spec lives beside the model and this is a project that does not load.
    .map_err(|e| ProposeError::Compile(format!("{e:#}")))?;
    // Name-sorted for a stable `plan_id`; empty is left out of the JSON.
    capabilities.described_source_schemas = described.into_iter().collect();

    // Gate on the models the apply will EXECUTE: the freshly-compiled
    // project narrowed by the plan's `--model` selection — mirroring how
    // `rocky apply` re-derives the execution set from a recompile.
    let executable: Vec<String> = run_plan
        .models
        .iter()
        .filter(|name| {
            run_plan
                .model
                .as_deref()
                .is_none_or(|target| target == name.as_str())
        })
        .cloned()
        .collect();
    let touched = capabilities.touched(&executable);

    // The deterministic id the plan will carry if written — recorded in
    // the audit ledger (and named in a review message) even when a deny
    // refuses to persist the plan.
    let plan_id =
        crate::plan_store::governed_plan_id(&PlanKind::AiAuthored, &run_plan, &capabilities)
            .map_err(|e| ProposeError::PlanId(format!("{e:#}")))?;

    // Load the config ONCE and thread that snapshot into both the
    // freeze-gate sync decision and the policy gate, so a `rocky.toml`
    // swap between the two can't let the guard skip the sync while the
    // gate then reads stale local decisions.
    //
    // Fail-closed on a load ERROR. `.ok()` here discarded it, so an unreadable
    // config produced `None`, the gate below saw no `[policy]`, and a plan a
    // configured `deny` forbids was persisted anyway. The gate's own
    // `Unloadable` arm does NOT catch this: `evaluate_apply_policy_with_policy`
    // is handed the policy directly and never loads a config, so it can never
    // report `Unloadable` itself. The refusal has to happen HERE, at the read.
    // A genuinely absent config still yields `None` and the pre-policy posture.
    let target_dialects = &super::compile::target_dialects_at(config_path);
    let cfg =
        super::apply::load_config_for_gate(config_path).map_err(ProposeError::PolicyUnreadable)?;
    // Durable freeze-marker LIST, hoisted beside the gate — a
    // marker-only freeze (its ledger row erased by a concurrent state
    // upload) must still deny the propose. Fail-closed on transport
    // failure.
    let marker_freezes = match &cfg {
        Some(cfg) => super::marker_freezes_before_gate(cfg, &touched)
            .await
            .map_err(|e| ProposeError::MarkerList(format!("{e:#}")))?,
        None => Vec::new(),
    };
    // Under a remote `[state]` backend with a `[policy]` block the gate runs
    // through the ledger seam: it reads the authoritative remote ledger (so an
    // active cross-pod freeze denies the propose instead of persisting a plan
    // a later apply would refuse) AND publishes its decision rows. A bare
    // download here replaced the replicated `policy_decisions` table and
    // dropped the worker's local `draft_model` decision before review (#2282),
    // and left this propose's own row local-only for the next download to
    // drop. The worker never uploads, so this seam also publishes the
    // worker's local draft rows. Fail-closed on a download or publish failure.
    let gate = match &cfg {
        Some(cfg) => super::evaluate_apply_policy_durable(
            cfg,
            &plan_id,
            PolicyPrincipal::Agent,
            actor,
            &touched,
            super::EmptyTouched::NoOp,
            models_dir,
            target_dialects,
            state_path,
            &marker_freezes,
            None,
            // The worker's `draft_model` rows live only in the local file
            // (the worker never writes the remote ledger); this propose
            // publishes them with its own row (#2282).
            Some(&models),
        )
        .await
        .map_err(|e| ProposeError::LedgerDownload(format!("{e:#}")))?,
        None => super::evaluate_apply_policy_with_policy(
            None,
            &plan_id,
            PolicyPrincipal::Agent,
            actor,
            &touched,
            super::EmptyTouched::NoOp,
            models_dir,
            target_dialects,
            state_path,
            &marker_freezes,
        ),
    };

    let write_plan = || {
        crate::plan_store::write_plan_governed(
            root,
            PlanKind::AiAuthored,
            &run_plan,
            PolicyPrincipal::Agent,
            capabilities,
        )
        .map_err(|e| ProposeError::PlanWrite(format!("{e:#}")))
    };

    match gate {
        // Separate from the permissive arm: an unreadable config leaves any
        // configured `[policy]` unenforceable, and a propose that writes a plan
        // under an unknown policy is exactly the fail-open #1559 describes.
        super::PolicyGate::Unloadable { reason } => Err(ProposeError::PlanWrite(format!(
            "the project config failed to load, so any configured [policy] rules cannot be \
             enforced (fail-closed). Fix the config and re-run. Cause: {reason}"
        ))),
        super::PolicyGate::NotConfigured | super::PolicyGate::Allow => {
            let plan_id = write_plan()?;
            Ok(ProposeOutcome::Written {
                plan_id,
                models,
                product_id,
                spec_digest,
            })
        }
        super::PolicyGate::RequireReview {
            model,
            rule_id,
            reason,
        } => {
            // Headed to human review — persist the plan so a reviewer can
            // approve it.
            let plan_id = write_plan()?;
            Ok(ProposeOutcome::ReviewRequired {
                plan_id,
                product_id,
                spec_digest,
                refusal: PolicyRefusal {
                    model,
                    rule_id,
                    reason,
                },
            })
        }
        super::PolicyGate::Deny {
            model,
            rule_id,
            reason,
        } => {
            // A deny cannot be satisfied by review — do NOT persist the
            // plan; the decision is already recorded in the audit ledger.
            Ok(ProposeOutcome::Denied {
                refusal: PolicyRefusal {
                    model,
                    rule_id,
                    reason,
                },
            })
        }
    }
}

// ---------------------------------------------------------------------------
// The typed apply core
// ---------------------------------------------------------------------------

/// Apply a persisted plan and return the TYPED outcome.
///
/// Invariant guarded: a resumed apply the idempotency layer deflects as
/// `skipped_in_flight` (or dedups as `skipped_idempotent`) is returned
/// as that variant — a loop journaling this call's success as `applied`
/// without matching the outcome cannot compile. The CLI's `rocky apply`
/// is this same dispatch with the value discarded.
///
/// `expect_spec_digest` is the product-identity equality gate: a plan
/// carrying a product identity refuses to apply unless the caller names
/// the digest it expects (and vice versa) — checked before any policy
/// gate arm, on the one seam every apply dispatch crosses.
#[allow(clippy::too_many_arguments)]
pub async fn apply_plan(
    root: &Path,
    config_path: &Path,
    plan_id: &str,
    state_path: &Path,
    runtime_principal: PolicyPrincipal,
    actor: &rocky_core::config::PrincipalRef,
    expect_spec_digest: Option<&str>,
    output_json: bool,
) -> Result<ApplyOutcome> {
    super::apply::run_apply_core_in(
        root,
        config_path,
        plan_id,
        state_path,
        runtime_principal,
        actor,
        expect_spec_digest,
        output_json,
        // The loop observes the applied model itself and routes a red to
        // repair. Under `enforce` the apply's own run would fail on a
        // declared-test red first and block the loop. `FulfillLoop` keeps the
        // apply from failing on a test; it does not feed the loop's verdict.
        super::apply::ApplyTests::FulfillLoop,
    )
    .await
}

// ---------------------------------------------------------------------------
// The authoritative receipt lookup
// ---------------------------------------------------------------------------

/// What an authoritative receipt lookup can honestly answer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReceiptLookup {
    /// A terminal `Succeeded` receipt exists for the key.
    Succeeded {
        /// The run that succeeded under this key.
        run_id: String,
    },
    /// A terminal `Failed` receipt exists (a retry may proceed).
    Failed {
        /// The failed run.
        run_id: String,
    },
    /// The key is claimed by a live (or apparently live) run.
    InFlight {
        /// The claiming run.
        run_id: String,
    },
    /// The authoritative store holds no record for the key.
    NoRecord,
    /// The configured idempotency backend cannot be read without
    /// mutating (no non-mutating authoritative read exists for it) — the
    /// caller must NOT guess; an `applying_unknown` state stays with a
    /// human.
    CannotAnswer {
        /// The backend that cannot answer.
        backend: String,
        /// Why, in plain language.
        reason: String,
    },
}

/// Answer "did the apply under this idempotency key complete?" from the
/// AUTHORITATIVE store — or say honestly that it cannot.
///
/// Invariant guarded: `applying_unknown` is resolved only by a terminal
/// `Succeeded` receipt, never by a blind re-apply and never by guessing.
/// The answer surface is backend-honest:
///
/// - **local** — the redb store IS the authority: all four answers.
/// - **tiered** (Valkey mirrored to redb) — a finalized receipt is
///   written through to the mirror, so a mirrored `Succeeded` proves a
///   success happened. Nothing else does: the mirror's ABSENCE proves
///   nothing, a mirrored `InFlight` may be a stale copy of a remote
///   claim, and a mirrored `Failed` may have been superseded remotely.
///   Everything but `Succeeded` is [`ReceiptLookup::CannotAnswer`].
/// - **pure Valkey / object-store** — the current API can only
///   claim-or-report (a mutating check), so the lookup always says
///   [`ReceiptLookup::CannotAnswer`] and the state stays
///   `applying_unknown` for a human. That honesty is the design's hedge
///   — a lookup that "probably" answered would quietly convert a crash
///   into a double apply.
pub fn lookup_apply_receipt(
    config_path: &Path,
    state_path: &Path,
    idempotency_key: &str,
) -> Result<ReceiptLookup> {
    use rocky_core::idempotency::{IdempotencyBackend, IdempotencyState};

    let cfg = rocky_core::config::load_rocky_config(config_path)
        .with_context(|| format!("failed to load config from {}", config_path.display()))?;
    let backend = IdempotencyBackend::from_state_config(&cfg.state);
    let cannot_answer = |reason: &str| ReceiptLookup::CannotAnswer {
        backend: backend.backend_label().to_string(),
        reason: reason.to_string(),
    };
    let mirrored = match &backend {
        IdempotencyBackend::Local => false,
        IdempotencyBackend::Valkey {
            mirror_to_redb: true,
            ..
        } => true,
        IdempotencyBackend::Valkey { .. } | IdempotencyBackend::ObjectStore { .. } => {
            return Ok(cannot_answer(
                "the configured idempotency backend has no non-mutating authoritative read; \
                 refusing to guess — resolve the receipt by hand or retry once the claim \
                 expires",
            ));
        }
    };

    let store = rocky_core::state::StateStore::open_read_only_or_empty(state_path)
        .with_context(|| format!("failed to open state store at {}", state_path.display()))?;
    let entry = store.idempotency_get(idempotency_key)?;
    let lookup = match (mirrored, entry) {
        // The local store is the authority: all four answers.
        (false, None) => ReceiptLookup::NoRecord,
        (false, Some(entry)) => match entry.state {
            IdempotencyState::Succeeded => ReceiptLookup::Succeeded {
                run_id: entry.run_id,
            },
            IdempotencyState::Failed => ReceiptLookup::Failed {
                run_id: entry.run_id,
            },
            IdempotencyState::InFlight => ReceiptLookup::InFlight {
                run_id: entry.run_id,
            },
        },
        // A mirrored Succeeded is written through — it proves a success.
        (
            true,
            Some(
                entry @ rocky_core::idempotency::IdempotencyEntry {
                    state: IdempotencyState::Succeeded,
                    ..
                },
            ),
        ) => ReceiptLookup::Succeeded {
            run_id: entry.run_id,
        },
        // Everything else on the mirror proves nothing about the remote
        // authority: absence, a possibly-stale InFlight, a possibly-
        // superseded Failed.
        (true, _) => cannot_answer(
            "the local mirror carries no terminal Succeeded receipt, and only a mirrored \
             success is authoritative — the live claim (or its absence) can only be read \
             remotely, and no non-mutating remote read exists",
        ),
    };
    Ok(lookup)
}

// ---------------------------------------------------------------------------
// The observation façade
// ---------------------------------------------------------------------------

/// A staleness observation: `MAX(time_column)` on a model's target.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MaxTimeColumnObservation {
    /// The model observed.
    pub model: String,
    /// The column read.
    pub time_column: String,
    /// The dialect-formatted target the query ran against.
    pub target: String,
    /// The observed maximum, `None` when the target is empty.
    pub max_value: Option<chrono::DateTime<chrono::Utc>>,
}

/// Read `MAX(<time_column>)` from a compiled model's target, through the
/// engine's own dialect and adapter path.
///
/// Invariant guarded: the freshness observation is a TYPED read on the
/// dialect-correct SQL path — never a shelled-out `rocky` invocation
/// (the shell swallows query errors, and row-preview refuses ad-hoc SQL
/// on masked models, so no shell route is reliable). The identifier is
/// validated before interpolation and the table reference is formatted
/// by the adapter's dialect, mirroring the replication watermark read.
pub async fn observe_max_time_column(
    config_path: &Path,
    models_dir: &Path,
    model_name: &str,
    time_column: &str,
) -> Result<MaxTimeColumnObservation> {
    use rocky_compiler::compile::{self, CompilerConfig};

    rocky_sql::validation::validate_identifier(time_column)
        .map_err(|e| anyhow::anyhow!("invalid time column '{time_column}': {e}"))?;

    let cfg = rocky_core::config::load_rocky_config(config_path)
        .with_context(|| format!("failed to load config from {}", config_path.display()))?;
    let registry = crate::registry::AdapterRegistry::from_config(&cfg)
        .context("failed to build the adapter registry")?;

    let compiler_cfg = CompilerConfig {
        target_dialects: super::compile::target_dialects_at(config_path),
        models_dir: models_dir.to_path_buf(),
        contracts_dir: None,
        source_schemas: std::collections::HashMap::new(),
        ..Default::default()
    };
    let result = compile::compile(&compiler_cfg).context("compile failed")?;
    let model = result
        .project
        .models
        .iter()
        .find(|m| m.config.name == model_name)
        .with_context(|| format!("model '{model_name}' is not in the compiled project"))?;

    // The model's own adapter override wins; otherwise the pipeline the
    // models belong to names the target adapter.
    let adapter_name = match &model.config.adapter {
        Some(name) => name.clone(),
        None => {
            let (_pname, pipeline) = crate::registry::resolve_pipeline(&cfg, None)
                .map_err(|e| anyhow::anyhow!("{e}"))?;
            pipeline_target_adapter(pipeline)
        }
    };
    let warehouse = registry
        .warehouse_adapter(&adapter_name)
        .with_context(|| format!("failed to build warehouse adapter '{adapter_name}'"))?;
    let dialect = warehouse.dialect();
    let target = &model.config.target;
    let target_ref = dialect
        .format_table_ref(&target.catalog, &target.schema, &target.table)
        .map_err(|e| anyhow::anyhow!("could not format target table: {e}"))?;
    let sql = format!(
        "SELECT {} FROM {target_ref}",
        dialect.max_aggregate(time_column)
    );
    let query = warehouse
        .execute_query(&sql)
        .await
        .map_err(|e| anyhow::anyhow!("staleness observation query failed: {e}"))?;
    let value = query
        .rows
        .first()
        .and_then(|row| row.first())
        .ok_or_else(|| {
            anyhow::anyhow!("staleness observation returned no aggregate value for {target_ref}")
        })?;
    let max_value = if value.is_null() {
        None
    } else {
        let raw = value.as_str().ok_or_else(|| {
            anyhow::anyhow!("staleness observation returned a non-string value: {value}")
        })?;
        let parsed = super::run::parse_timestamp_cell(raw)
            .with_context(|| format!("could not parse observed MAX({time_column}): {raw}"))?;
        Some(parsed)
    };
    Ok(MaxTimeColumnObservation {
        model: model_name.to_string(),
        time_column: time_column.to_string(),
        target: target_ref,
        max_value,
    })
}

/// One declared check that did not pass, as the loop may quote it.
///
/// Deliberately NARROWER than the CLI's `DeclarativeTestResult`: it drops
/// the generated `sql`. That SQL is built from sidecar `[[tests]]`, which
/// a worker holding a file writer can still append — `draft_check` left
/// the worker MCP profile, but nothing confines the worker's filesystem
/// (#1491) — and the loop's next move on a red observation is to hand
/// this evidence to a worker as a task brief.
/// Brief validation runs on the TEMPLATE, before substitution, so
/// anything interpolated is unvalidated text — keeping worker-authored
/// SQL out of the type means it cannot reach a brief by accident. The
/// `detail` strings the runner produces are counts and bounds
/// (`"3 NULL row(s) found"`, `"row count 0 outside range [1, +inf)"`),
/// never warehouse cell values, so the evidence stays useful without
/// carrying data.
#[cfg(feature = "duckdb")]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObservedCheck {
    /// The model the check belongs to.
    pub model: String,
    /// The column under test, when the check names one.
    pub column: Option<String>,
    /// The check type (`not_null`, `unique`, `row_count_range`, ...).
    pub test_type: String,
    /// `"fail"` or `"error"` (passes are not carried).
    pub status: String,
    /// The declared severity, `"error"` or `"warning"`.
    pub severity: String,
    /// What the check actually measured.
    pub detail: Option<String>,
}

/// The post-apply reading of a product's declared data checks.
#[cfg(feature = "duckdb")]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObservedChecks {
    /// Checks the model loader expanded for this model.
    pub declared: usize,
    /// Checks that actually executed.
    pub executed: usize,
    /// Checks that passed.
    pub passed: usize,
    /// Checks that failed at `severity = "error"`.
    pub failed: usize,
    /// Checks that failed at `severity = "warning"`.
    pub warned: usize,
    /// Checks whose execution errored — no verdict on the data.
    pub errored: usize,
    /// Declared checks that produced no result at all.
    pub unevaluated: usize,
    /// The non-passing checks, for the human and the repair brief.
    pub findings: Vec<ObservedCheck>,
}

/// Run the product's declared data checks against the MATERIALISED
/// output, after apply.
///
/// Invariant guarded: this is the same execution path `rocky test
/// --declarative` takes — one shared typed core
/// ([`crate::commands::test::execute_declarative`], which
/// `declarative_run` also calls), not a second check engine. The set
/// executed is the set the model loader expands, which is the set
/// [`declarative_test_count`] reports as deferred at verify: both go
/// through the runner's OWN loader, so "N deferred" at verify and "N
/// evaluated" at observation are the same predicate rather than two
/// re-derivations that have to be kept in step by hand.
///
/// Be exact about how far that goes. It is one LOADER, not one read.
/// The verify-time count, the verify-time digest, and this execution
/// are three separate reads at three separate times, and files can
/// change between them. What ties the set that RUNS to the set that
/// was APPROVED is the digest comparison the caller makes against this
/// handle — not the shared loader. The shared loader only guarantees
/// the two numbers mean the same thing about an unchanged directory.
///
/// Invariant guarded, second: what runs is the snapshot the caller
/// already digested, against the warehouse that snapshot was bound to.
/// `checks` is the ONLY parameter, and it is an OWNED
/// [`LoadedCheckSet`] consumed here. There is no path, so there is no
/// file to read: the models, the target, and the adapter were all fixed
/// before `digest()` could be called, and a rewrite of any of them
/// after the comparison has no window. This function cannot be pointed
/// at a different model, a different table, or a different warehouse
/// than the ones whose digest was compared.
///
/// Scoped to one model — the product's output model. A product is
/// answerable for what it declared about its own output, not for the rest
/// of the project.
#[cfg(feature = "duckdb")]
pub async fn observe_declarative_checks(checks: LoadedCheckSet) -> Result<ObservedChecks> {
    let run = checks.run().await?;
    let (declared, passed, failed, warned, errored, unevaluated) = (
        run.declared,
        run.passed(),
        run.failed(),
        run.warned(),
        run.errored(),
        run.unevaluated(),
    );
    let executed = run.results.len();
    let findings = run
        .results
        .into_iter()
        .filter(|r| r.status != "pass")
        .map(|r| ObservedCheck {
            model: r.model,
            column: r.column,
            test_type: r.test_type,
            status: r.status,
            severity: r.severity,
            detail: r.detail,
        })
        .collect();
    Ok(ObservedChecks {
        declared,
        executed,
        passed,
        failed,
        warned,
        errored,
        unevaluated,
        findings,
    })
}

/// The adapter a pipeline's target names.
fn pipeline_target_adapter(pipeline: &rocky_core::config::PipelineConfig) -> String {
    use rocky_core::config::PipelineConfig;
    match pipeline {
        PipelineConfig::Replication(r) => r.target.adapter.clone(),
        PipelineConfig::Transformation(t) => t.target.adapter.clone(),
        PipelineConfig::Quality(q) => q.target.adapter.clone(),
        PipelineConfig::Snapshot(s) => s.target.adapter.clone(),
        PipelineConfig::Load(l) => l.target.adapter.clone(),
    }
}

// ---------------------------------------------------------------------------
// The product verbs, typed
// ---------------------------------------------------------------------------

/// Verify a product's trust posture, classifications, and identity
/// collisions. Invariant guarded: the loop never edits `rocky.toml` —
/// this verification is how it refuses to run until a human sets the
/// frozen posture.
pub fn product_verify(
    root: &Path,
    config_path: &Path,
    product_name: &str,
) -> Result<ProductVerifyOutput> {
    let (parsed, posture) =
        super::product::product_verify_outcome(root, config_path, product_name)?;
    Ok(super::product::verify_output_for(&parsed, &posture))
}

/// Verify, then run the next lowering phase through the staged commit
/// protocol. Invariant guarded: spec-owned artifacts reach disk only
/// through the journaled commit whose marker is the manifest rename.
pub fn product_compile(
    root: &Path,
    config_path: &Path,
    state_path: Option<&Path>,
    product_name: &str,
) -> Result<ProductCompileOutput> {
    super::product::product_compile_in(root, config_path, state_path, product_name)
}

/// Read-only product status. Invariant guarded: reporting never mutates
/// (a pending staging journal is reported, not recovered).
pub fn product_status(
    root: &Path,
    state_path: Option<&Path>,
    product_name: &str,
) -> Result<ProductStatusOutput> {
    super::product::product_status_in(root, state_path, product_name)
}

/// The typed outcome of [`product_reopen_drafting`], re-exported so the
/// loop's whole engine surface stays behind this façade.
pub use rocky_core::product::commit::ReopenOutcome;

/// (Re)open the drafting window before dispatching a drafting or repair
/// worker (#1493). Invariant guarded: a committed MERGED manifest
/// belongs to the previous round — every recorded hash is byte-verified
/// FIRST (drift while no write was authorized is reported as
/// [`ReopenOutcome::Tampered`], never blessed), and only then is the
/// manifest demoted to Phase A through the staged commit, so the
/// worker's sidecar rewrite is authorized exactly like round 1's and
/// the next Phase B re-records the hashes it merges. Only the commit
/// protocol ever updates hashes.
///
/// Gated on the loop's decision, not on a product name: the fulfillment
/// record is read from `state_path` and must be this product's, at
/// `drafting`, owner-stamped by THIS process. A caller that never won
/// the record's compare-and-swap gets `reopen-undecided` and nothing is
/// mutated. The raw demotion is `pub(crate)` inside `rocky-core` and
/// cannot be named from here at all.
pub fn product_reopen_drafting(
    root: &Path,
    state_path: &Path,
    product_name: &str,
) -> Result<ReopenOutcome> {
    super::product::product_reopen_in(root, state_path, product_name)
}

/// Approve the current spec revision — the authority transition:
/// immutable digest-addressed snapshot file first, then ONE state-store
/// transaction (approval CAS + state CAS + journal append).
pub fn product_approve(
    root: &Path,
    state_path: &Path,
    product_name: &str,
) -> Result<ProductApproveOutput> {
    super::product::product_approve_in(root, state_path, product_name)
}

/// Re-exported so the loop's capability classification and gate share
/// the exact types the plan store persists.
/// What a plan says about the warehouse it was authorised to write.
///
/// Four outcomes, because collapsing them to `Option<String>` makes two
/// different facts look identical and prints a remedy that cannot work
/// for one of them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PlanRouting {
    /// The plan authorised this routing identity.
    Identity(String),
    /// A genuinely-legacy plan: `fingerprint_version == 0`, written
    /// before routing identities existed.
    ///
    /// APPLY EXEMPTS THESE — `verify_routing_identity`'s `None =>
    /// Ok(())` arm, reached when `require_fingerprint` is false. So
    /// observation exempts them too. Holding here would strand a
    /// product behind a gate the apply it is observing did not apply,
    /// with a remedy (restore the routing) that cannot create evidence
    /// the plan never carried.
    LegacyExempt,
    /// The plan requires an identity and carries none. Apply refuses
    /// this; so does observation.
    MissingButRequired,
    /// The plan could not be read at all. Distinct from "carries no
    /// identity", because the remedy is different and the message must
    /// not claim to know what the plan recorded.
    Unreadable(String),
}

/// Read what plan `plan_id` authorised.
///
/// Mirrors apply's own rule rather than inventing a second one: the
/// legacy exemption here is the same `fingerprint_version >= 1` test
/// apply uses to decide whether a missing identity is tolerable.
pub fn plan_routing(root: &std::path::Path, plan_id: &str) -> PlanRouting {
    let plan = match crate::plan_store::read_plan(root, plan_id) {
        Ok(plan) => plan,
        Err(err) => return PlanRouting::Unreadable(format!("{err:#}")),
    };
    let embedded = plan.embedded_capabilities();
    match embedded.config_identity {
        Some(identity) => PlanRouting::Identity(identity),
        // The SAME threshold apply uses (`require_fingerprint =
        // fingerprint_version >= 1`). Deliberately `>= 1`, not
        // `>= CURRENT`: gating on CURRENT would silently re-exempt v1
        // plans as the version advances.
        None if embedded.fingerprint_version >= 1 => PlanRouting::MissingButRequired,
        None => PlanRouting::LegacyExempt,
    }
}

/// The routing identity of the config at `config_path`, right now.
///
/// For the EARLY refusal only — the one that keeps a wrong-warehouse
/// query from happening. The authoritative comparison is against
/// `LoadedCheckSet::routing_identity()`, which comes from the same load
/// that produced the adapter that will execute.
pub fn current_routing_identity(config_path: &std::path::Path) -> anyhow::Result<String> {
    let cfg = rocky_core::config::load_rocky_config(config_path)
        .with_context(|| format!("failed to load config from {}", config_path.display()))?;
    Ok(super::apply::config_policy_identity(&cfg))
}

pub use crate::plan_store::EmbeddedCapabilities as ProposeCapabilities;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_bad_consumer_record_does_not_refuse_an_ai_run_plan() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path();
        let models_dir = root.join("models");
        write_file(&models_dir.join("orders.sql"), b"SELECT 1 AS id\n");
        write_file(
            &models_dir.join("orders.toml"),
            b"name = \"orders\"\n[target]\ncatalog = \"warehouse\"\nschema = \"main\"\ntable = \"orders\"\n",
        );
        write_file(
            &root.join("consumers").join("board.toml"),
            b"depends_on = [\"nowhere\"]\n",
        );
        let result = rocky_compiler::compile::compile(&rocky_compiler::compile::CompilerConfig {
            models_dir: models_dir.clone(),
            ..Default::default()
        })
        .expect("compile");
        assert!(
            result
                .diagnostics
                .iter()
                .any(rocky_compiler::consumers::is_consumer_diagnostic),
            "{:?}",
            result.diagnostics
        );
        let plan = build_ai_run_plan(None, &result, None, None, None);
        assert!(plan.is_ok(), "{plan:?}");
    }

    /// The fulfill loop's compile step reads the model errors and the consumer
    /// problems apart: a bad dashboard file has `has_errors` set, but no model
    /// error, so it must not turn the verify gate red.
    #[test]
    fn compile_output_separates_a_consumer_problem_from_model_errors() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path();
        let models_dir = root.join("models");
        write_file(&models_dir.join("orders.sql"), b"SELECT 1 AS id\n");
        write_file(
            &models_dir.join("orders.toml"),
            b"name = \"orders\"\n[target]\ncatalog = \"warehouse\"\nschema = \"main\"\ntable = \"orders\"\n",
        );
        write_file(
            &root.join("consumers").join("board.toml"),
            b"depends_on = [\"nowhere\"]\n",
        );
        let output = compile_output(
            None,
            &root.join("state.redb"),
            &models_dir,
            None,
            None,
            false,
            None,
            false,
            None,
        )
        .expect("compile");
        assert!(output.has_errors, "{:?}", output.diagnostics);
        assert!(output.model_error_lines().is_empty());
        let consumer = output.consumer_problem_lines();
        assert_eq!(consumer.len(), 1, "{consumer:?}");
        assert!(consumer[0].starts_with("E060"));
    }

    #[tokio::test]
    async fn propose_refuses_compile_diagnostics_before_plan_write() {
        for model in [None, Some("bad".to_string())] {
            let dir = tempfile::tempdir().expect("tempdir");
            let root = dir.path();
            let models_dir = root.join("models");
            write_file(&models_dir.join("bad.sql"), b"SELECT 1 AS id\n");
            write_file(
                &models_dir.join("bad.toml"),
                // `[[tests]]` on an ephemeral model is an invalid use: E038.
                b"name = \"bad\"\n[strategy]\ntype = \"ephemeral\"\n[target]\ncatalog = \"warehouse\"\nschema = \"main\"\ntable = \"bad\"\n[[tests]]\ntype = \"not_null\"\ncolumn = \"id\"\n",
            );
            let config_path = root.join("rocky.toml");
            write_file(
                &config_path,
                b"[adapter]\ntype = \"duckdb\"\npath = \"warehouse.duckdb\"\n",
            );

            let outcome = propose_governed_run_plan(ProposeRequest {
                root,
                config_path: &config_path,
                models_dir: &models_dir,
                state_path: &root.join("state.redb"),
                model,
                product: None,
                idempotency_key: None,
                actor: &rocky_core::config::PrincipalRef::unnamed(),
            })
            .await;
            assert!(
                matches!(&outcome, Err(ProposeError::Compile(reason)) if reason.contains("E038")),
                "{outcome:?}"
            );
            assert!(
                !root.join(".rocky/plans").exists(),
                "refused propose wrote a plan"
            );
        }
    }

    /// A propose must refuse when the config exists but cannot be read: any
    /// `[policy]` block in it is then unenforceable, and writing an
    /// AI-authored plan under an unknown policy is the fail-open #1559 is
    /// about.
    ///
    /// This does NOT go through the gate's `Unloadable` arm.
    /// `evaluate_apply_policy_with_policy` is handed the policy directly and
    /// never loads a config, so it can never report `Unloadable` itself — the
    /// refusal has to happen at the read. That is exactly why the first
    /// version of this fix was inert: it added the arm and left the `.ok()`.
    #[tokio::test]
    async fn propose_refuses_when_the_config_cannot_be_read() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path();
        let models_dir = root.join("models");
        write_file(&models_dir.join("orders.sql"), b"SELECT 1 AS id\n");
        write_file(
            &models_dir.join("orders.toml"),
            b"[strategy]\ntype = \"full_refresh\"\n[target]\ncatalog = \"\"\nschema = \"main\"\n",
        );
        // Parses as TOML, fails to LOAD: the variable is not set.
        let config_path = root.join("rocky.toml");
        write_file(
            &config_path,
            b"[adapter]\ntype = \"duckdb\"\npath = \"${ROCKY_T_UNSET_1559_PROPOSE}\"\n\
              \n[policy]\nversion = 1\ndefault_agent_effect = \"deny\"\n",
        );

        let outcome = propose_governed_run_plan(ProposeRequest {
            root,
            config_path: &config_path,
            models_dir: &models_dir,
            state_path: &root.join("state.redb"),
            model: Some("orders".to_string()),
            product: None,
            idempotency_key: None,
            actor: &rocky_core::config::PrincipalRef::unnamed(),
        })
        .await;

        assert!(
            matches!(outcome, Err(ProposeError::PolicyUnreadable(_))),
            "an unreadable config must refuse the propose, got: {outcome:?}"
        );
        // And nothing may be persisted.
        let plans = root.join(".rocky").join("plans");
        let written = std::fs::read_dir(&plans)
            .map(|d| d.filter_map(std::result::Result::ok).count())
            .unwrap_or(0);
        assert_eq!(written, 0, "a refused propose must not persist a plan");
    }

    /// A proposed plan fingerprints the models `rocky apply` runs: the
    /// pipeline's directory and file glob, not the whole `models_dir`. With a
    /// narrow glob (`models/marts/**`), an unchanged plan applies even after
    /// an edit to a model outside the glob, and an edit inside it refuses
    /// with `plan_models_changed`. Before, propose hashed every model under
    /// `models_dir` without the glob, so apply refused an unchanged plan.
    #[tokio::test]
    async fn a_proposed_plan_fingerprints_the_pipeline_glob_apply_runs() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path();
        let models_dir = root.join("models");
        let model = |sub: &str, name: &str, value: u32| {
            write_file(
                &models_dir.join(sub).join(format!("{name}.sql")),
                format!("SELECT {value} AS v\n").as_bytes(),
            );
            write_file(
                &models_dir.join(sub).join(format!("{name}.toml")),
                format!(
                    "[strategy]\ntype = \"full_refresh\"\n[target]\ncatalog = \"proj\"\n\
                     schema = \"{sub}\"\ntable = \"{name}\"\n"
                )
                .as_bytes(),
            );
        };
        model("marts", "totals", 2);
        model("staging", "orders", 1);
        let config_path = root.join("rocky.toml");
        write_file(
            &config_path,
            format!(
                "[adapter.local]\ntype = \"duckdb\"\npath = \"{}\"\n\n\
                 [pipeline.t]\ntype = \"transformation\"\nmodels = \"models/marts/**\"\n\n\
                 [pipeline.t.target]\nadapter = \"local\"\n\n\
                 [pipeline.t.target.governance]\nauto_create_catalogs = true\n\
                 auto_create_schemas = true\n",
                root.join("proj.duckdb").display()
            )
            .as_bytes(),
        );
        let state_path = root.join("state.redb");

        let outcome = propose_governed_run_plan(ProposeRequest {
            root,
            config_path: &config_path,
            models_dir: &models_dir,
            state_path: &state_path,
            model: None,
            product: None,
            idempotency_key: None,
            actor: &rocky_core::config::PrincipalRef::unnamed(),
        })
        .await
        .expect("propose");
        let ProposeOutcome::Written { plan_id, .. } = outcome else {
            panic!("expected a written plan, got {outcome:?}");
        };
        crate::commands::review::write_test_review_marker(root, &plan_id);
        let actor = rocky_core::config::PrincipalRef::unnamed();
        // Boxed: the apply future is too large for a test thread's stack.
        let apply = || {
            Box::pin(crate::commands::apply::run_apply_in(
                root,
                &config_path,
                &plan_id,
                &state_path,
                PolicyPrincipal::Human,
                &actor,
                None,
                false,
            ))
        };

        let inside = models_dir.join("marts/totals.sql");
        std::fs::write(&inside, "SELECT 3 AS v\n").unwrap();
        let msg = format!(
            "{:#}",
            apply().await.expect_err("an edit in the glob refuses")
        );
        assert!(
            msg.starts_with(crate::commands::approval_scope::PLAN_MODELS_CHANGED),
            "{msg}"
        );
        std::fs::write(&inside, "SELECT 2 AS v\n").unwrap();

        std::fs::write(models_dir.join("staging/orders.sql"), "SELECT 9 AS v\n").unwrap();
        apply()
            .await
            .expect("an edit outside the glob does not refuse an unchanged plan");
    }

    fn write_file(path: &Path, bytes: &[u8]) {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).expect("mkdir");
        }
        std::fs::write(path, bytes).expect("write");
    }

    fn seed_entry(state_path: &Path, key: &str, state: rocky_core::idempotency::IdempotencyState) {
        let store = rocky_core::state::StateStore::open(state_path).expect("opens");
        let now = chrono::Utc::now();
        store
            .idempotency_put(&rocky_core::idempotency::IdempotencyEntry {
                key: key.to_string(),
                run_id: format!("run-{key}"),
                state,
                stamped_at: now,
                expires_at: now + chrono::Duration::days(7),
                dedup_on: rocky_core::config::DedupPolicy::Success,
            })
            .expect("seeds");
    }

    fn config_with_state(dir: &Path, state_block: &str) -> std::path::PathBuf {
        let config = dir.join("rocky.toml");
        // The adapter path must be ABSOLUTE: a relative path resolves
        // against the test process's cwd, so the DuckDB file would outlive
        // the tempdir and collide across runs.
        let db = dir.join("wh.duckdb");
        write_file(
            &config,
            format!(
                "[adapter]\ntype = \"duckdb\"\npath = \"{}\"\n\n[pipeline.p]\n\
                 type = \"transformation\"\nmodels = \"models/**\"\n\n\
                 [pipeline.p.target.governance]\nauto_create_schemas = true\n\n{state_block}",
                db.display()
            )
            .as_bytes(),
        );
        config
    }

    // ----- the authoritative receipt lookup -----

    #[test]
    fn receipt_lookup_answers_all_four_on_the_local_backend() {
        use rocky_core::idempotency::IdempotencyState;
        let dir = tempfile::tempdir().expect("tempdir");
        let config = config_with_state(dir.path(), "");
        let state_path = dir.path().join("state.redb");
        seed_entry(&state_path, "k-succeeded", IdempotencyState::Succeeded);
        seed_entry(&state_path, "k-failed", IdempotencyState::Failed);
        seed_entry(&state_path, "k-inflight", IdempotencyState::InFlight);

        assert_eq!(
            lookup_apply_receipt(&config, &state_path, "k-succeeded").expect("reads"),
            ReceiptLookup::Succeeded {
                run_id: "run-k-succeeded".to_string()
            }
        );
        assert_eq!(
            lookup_apply_receipt(&config, &state_path, "k-failed").expect("reads"),
            ReceiptLookup::Failed {
                run_id: "run-k-failed".to_string()
            }
        );
        assert_eq!(
            lookup_apply_receipt(&config, &state_path, "k-inflight").expect("reads"),
            ReceiptLookup::InFlight {
                run_id: "run-k-inflight".to_string()
            }
        );
        assert_eq!(
            lookup_apply_receipt(&config, &state_path, "k-absent").expect("reads"),
            ReceiptLookup::NoRecord
        );
    }

    #[test]
    fn receipt_lookup_on_tiered_trusts_only_a_mirrored_success() {
        use rocky_core::idempotency::IdempotencyState;
        let dir = tempfile::tempdir().expect("tempdir");
        let config = config_with_state(
            dir.path(),
            "[state]\nbackend = \"tiered\"\nvalkey_url = \"redis://localhost:6379\"\n",
        );
        let state_path = dir.path().join("state.redb");
        seed_entry(&state_path, "k-succeeded", IdempotencyState::Succeeded);
        seed_entry(&state_path, "k-inflight", IdempotencyState::InFlight);
        seed_entry(&state_path, "k-failed", IdempotencyState::Failed);

        // A mirrored Succeeded is written through — authoritative.
        assert_eq!(
            lookup_apply_receipt(&config, &state_path, "k-succeeded").expect("reads"),
            ReceiptLookup::Succeeded {
                run_id: "run-k-succeeded".to_string()
            }
        );
        // Everything else on the mirror proves nothing: the live claim can
        // only be read remotely. Absence included — a runner that treated
        // mirror-absence as NoRecord would blind-retry into a live claim.
        for key in ["k-inflight", "k-failed", "k-absent"] {
            assert!(
                matches!(
                    lookup_apply_receipt(&config, &state_path, key).expect("reads"),
                    ReceiptLookup::CannotAnswer { .. }
                ),
                "{key} must refuse to guess on a mirror"
            );
        }
    }

    #[test]
    fn receipt_lookup_refuses_to_guess_on_an_object_store_backend() {
        let dir = tempfile::tempdir().expect("tempdir");
        let config = config_with_state(
            dir.path(),
            "[state]\nbackend = \"s3\"\ns3_bucket = \"rocky-state\"\n",
        );
        let state_path = dir.path().join("state.redb");
        let lookup =
            lookup_apply_receipt(&config, &state_path, "any-key").expect("answers honestly");
        match lookup {
            ReceiptLookup::CannotAnswer { backend, .. } => {
                assert!(
                    backend.contains("s3") || backend.contains("object"),
                    "{backend}"
                );
            }
            other => panic!("an object-store backend must refuse to guess, got {other:?}"),
        }
    }

    // ----- the observation façade -----

    #[test]
    fn observe_max_time_column_reads_the_dialect_correct_max() {
        // A real DuckDB warehouse: create the model's target with rows,
        // then observe MAX(time_column) through the engine's adapter and
        // dialect path — the same route the replication watermark uses.
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path();
        let config = config_with_state(root, "");
        write_file(
            &root.join("models/orders.sql"),
            b"SELECT 1 AS id, TIMESTAMP '2026-01-01 00:00:00' AS loaded_at\n",
        );
        write_file(
            &root.join("models/orders.toml"),
            b"name = \"orders\"\n\n[target]\ncatalog = \"wh\"\nschema = \"out\"\ntable = \"orders\"\n",
        );

        // Seed the physical target the observation reads.
        let cfg = rocky_core::config::load_rocky_config(&config).expect("config");
        let registry = crate::registry::AdapterRegistry::from_config(&cfg).expect("registry");
        let warehouse = registry.warehouse_adapter("default").expect("adapter");
        let runtime = tokio::runtime::Runtime::new().expect("runtime");
        runtime.block_on(async {
            for statement in [
                "CREATE SCHEMA IF NOT EXISTS out",
                "CREATE TABLE out.orders (id BIGINT, loaded_at TIMESTAMP)",
                "INSERT INTO out.orders VALUES (1, TIMESTAMP '2026-08-01 10:00:00'), \
                 (2, TIMESTAMP '2026-08-19 12:34:56')",
            ] {
                warehouse.execute_query(statement).await.expect(statement);
            }
            let observed =
                observe_max_time_column(&config, &root.join("models"), "orders", "loaded_at")
                    .await
                    .expect("observes");
            assert_eq!(observed.model, "orders");
            assert_eq!(observed.time_column, "loaded_at");
            let max = observed.max_value.expect("rows exist");
            assert_eq!(
                max,
                chrono::NaiveDateTime::parse_from_str("2026-08-19 12:34:56", "%Y-%m-%d %H:%M:%S")
                    .expect("parses")
                    .and_utc()
            );

            // An injection-shaped column name is refused before any SQL.
            let err = observe_max_time_column(
                &config,
                &root.join("models"),
                "orders",
                "loaded_at; DROP TABLE out.orders",
            )
            .await
            .expect_err("invalid identifier");
            assert!(
                format!("{err:#}").contains("invalid time column"),
                "{err:#}"
            );
        });
    }

    /// THE TOCTOU PIN: the checks that RUN are the checks that were
    /// DIGESTED, even when the files change in between.
    ///
    /// The custody gate reads a digest, compares it with the value this
    /// generation pinned at verify, and only then executes. If the
    /// digest came from one read of the models directory and the
    /// execution from a second, the comparison says nothing about what
    /// ran: a rewrite landing between them passes the gate and the loop
    /// executes SQL nobody approved. That shape reaches none of the
    /// gate's refusal arms — they all fire on a digest that MISMATCHES,
    /// and this one matches.
    ///
    /// So the fixture rewrites the sidecar after the load, and the
    /// rewrite is built to flip the VERDICT, not just a count: the
    /// digested set holds one check that passes, and the set on disk
    /// holds two more that fail. A second read would report failures.
    /// The owned snapshot reports the pass it was digested with.
    #[test]
    fn the_checks_that_run_are_the_snapshot_that_was_digested() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path();
        let config = config_with_state(root, "");
        let models = root.join("models");
        write_file(
            &models.join("orders.sql"),
            b"SELECT 1 AS id, NULL AS status\n",
        );
        // The APPROVED set: one check, and it passes against the seeded
        // table below.
        let approved = b"name = \"orders\"\n\n\
             [target]\ncatalog = \"wh\"\nschema = \"out\"\ntable = \"orders\"\n\n\
             [[tests]]\ntype = \"not_null\"\ncolumn = \"id\"\n";
        write_file(&models.join("orders.toml"), approved);

        let cfg = rocky_core::config::load_rocky_config(&config).expect("config");
        let registry = crate::registry::AdapterRegistry::from_config(&cfg).expect("registry");
        let warehouse = registry.warehouse_adapter("default").expect("adapter");
        let runtime = tokio::runtime::Runtime::new().expect("runtime");
        runtime.block_on(async {
            for statement in [
                "CREATE SCHEMA IF NOT EXISTS out",
                "CREATE TABLE out.orders (id BIGINT, status VARCHAR)",
                "INSERT INTO out.orders VALUES (1, NULL), (2, NULL)",
            ] {
                warehouse.execute_query(statement).await.expect(statement);
            }

            // 1. Load and digest — the custody comparison's input.
            let loaded = LoadedCheckSet::bind(&models, "orders", &config, None).expect("binds");
            let digested = loaded.digest().to_string();

            // 2. The rewrite the gate must not be fooled by. `status` is
            //    NULL in every row and the table holds 2 rows, so both
            //    added checks FAIL.
            write_file(
                &models.join("orders.toml"),
                b"name = \"orders\"\n\n\
                  [target]\ncatalog = \"wh\"\nschema = \"out\"\ntable = \"orders\"\n\n\
                  [[tests]]\ntype = \"not_null\"\ncolumn = \"id\"\n\n\
                  [[tests]]\ntype = \"not_null\"\ncolumn = \"status\"\n\n\
                  [[tests]]\ntype = \"row_count_range\"\nmin = 99\n",
            );
            // The fixture must actually exhibit the condition: a FRESH
            // load now digests differently, so a second read really
            // would run a different set.
            let after = LoadedCheckSet::bind(&models, "orders", &config, None).expect("binds");
            assert_ne!(
                digested,
                after.digest(),
                "the rewrite must change what a re-load would execute, or this proves nothing"
            );
            drop(after);

            // 3. Execute the handle from step 1.
            let observed = observe_declarative_checks(loaded).await.expect("observes");
            assert_eq!(
                observed.declared, 1,
                "the declared count is the digested snapshot's, not the file's: {observed:?}"
            );
            assert_eq!(
                observed.executed, 1,
                "exactly the digested check ran: {observed:?}"
            );
            assert_eq!(
                observed.passed, 1,
                "and it is the passing one: {observed:?}"
            );
            assert_eq!(
                observed.failed, 0,
                "a re-read would have run the two failing checks written after the digest: \
                 {observed:?}"
            );
            assert!(
                observed.findings.is_empty(),
                "no finding can come from a check the digest never covered: {observed:?}"
            );
        });
    }

    /// THE TARGET PIN: the digest covers WHERE the checks run, not just
    /// WHAT runs.
    ///
    /// The sidecar's bytes are verified against the committed lowering
    /// manifest at `product_status`, which happens BEFORE the check set
    /// is loaded. A rewrite that lands in that window and touches only
    /// `[target]` used to be invisible: the digest hashed
    /// `ModelConfig.tests` alone, so it matched, the custody gate went
    /// green, and the approved query ran against a different table.
    ///
    /// The fixture proves both halves. The digests must DIFFER, so the
    /// gate refuses — and the two tables must give DIFFERENT verdicts,
    /// so that refusal is load-bearing rather than pedantry.
    #[test]
    fn a_target_only_rewrite_moves_the_check_digest() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path();
        let config = config_with_state(root, "");
        let models = root.join("models");
        write_file(&models.join("orders.sql"), b"SELECT 1 AS id\n");
        let sidecar = |table: &str| {
            format!(
                "name = \"orders\"\n\n\
                 [target]\ncatalog = \"wh\"\nschema = \"out\"\ntable = \"{table}\"\n\n\
                 [[tests]]\ntype = \"not_null\"\ncolumn = \"id\"\n"
            )
        };
        write_file(&models.join("orders.toml"), sidecar("orders").as_bytes());

        let cfg = rocky_core::config::load_rocky_config(&config).expect("config");
        let registry = crate::registry::AdapterRegistry::from_config(&cfg).expect("registry");
        let warehouse = registry.warehouse_adapter("default").expect("adapter");
        let runtime = tokio::runtime::Runtime::new().expect("runtime");
        runtime.block_on(async {
            for statement in [
                "CREATE SCHEMA IF NOT EXISTS out",
                // The APPROVED table: the check passes here.
                "CREATE TABLE out.orders (id BIGINT)",
                "INSERT INTO out.orders VALUES (1), (2)",
                // The SWAPPED table: the same check fails here.
                "CREATE TABLE out.orders_elsewhere (id BIGINT)",
                "INSERT INTO out.orders_elsewhere VALUES (NULL), (2)",
            ] {
                warehouse.execute_query(statement).await.expect(statement);
            }
            drop(warehouse);

            // The verify-time pin, taken against the approved target.
            let verified = declarative_check_digest(&models, "orders").expect("digest");

            // The rewrite: `[[tests]]` byte-identical, `[target]` moved.
            write_file(
                &models.join("orders.toml"),
                sidecar("orders_elsewhere").as_bytes(),
            );

            // Half one — the gate can SEE it.
            let moved = LoadedCheckSet::bind(&models, "orders", &config, None).expect("binds");
            assert_ne!(
                verified,
                moved.digest(),
                "a target-only rewrite must move the digest, or the custody gate cannot see it"
            );

            // Half two — seeing it MATTERS. The same declared check
            // gives the opposite verdict against the swapped table, so a
            // digest that still matched would have blessed an answer
            // about the wrong data.
            let observed = observe_declarative_checks(moved).await.expect("observes");
            assert_eq!(
                observed.failed, 1,
                "the swapped target must flip the verdict, or the digest change proves \
                 nothing: {observed:?}"
            );
        });
    }

    /// THE WAREHOUSE PIN: the adapter is resolved BEFORE the digest is
    /// exposed, so a `rocky.toml` rewrite after the custody comparison
    /// cannot reroute the approved query.
    ///
    /// `rocky.toml` is deliberately NOT in the digest — it is
    /// operator-owned infrastructure, and hashing it raw would turn
    /// every credential rotation into a custody hold whose printed
    /// remedy (a restore) is not what the operator wants. Binding is
    /// the answer instead: `LoadedCheckSet::bind` resolves the adapter,
    /// and `run(self)` takes no config path and consumes the handle, so
    /// no caller can hand it a warehouse resolved from a different
    /// config.
    ///
    /// Precisely that, and no more. It is not a claim that nothing
    /// reads a file after the bind — the bound adapter reads its own
    /// (Snowflake key-pair auth reads its PEM inside per-request
    /// `get_token`). What is closed is CALLER SUBSTITUTION of the
    /// warehouse, which is what this test drives.
    ///
    /// The fixture exhibits the condition it claims: after the rewrite,
    /// a FRESH bind against the same config really does reach a
    /// different warehouse and really does reach the opposite verdict.
    #[test]
    fn the_warehouse_is_bound_before_the_digest_is_exposed() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path();
        let models = root.join("models");
        write_file(&models.join("orders.sql"), b"SELECT 1 AS id\n");
        write_file(
            &models.join("orders.toml"),
            b"name = \"orders\"\n\n\
              [target]\ncatalog = \"wh\"\nschema = \"out\"\ntable = \"orders\"\n\n\
              [[tests]]\ntype = \"not_null\"\ncolumn = \"id\"\n",
        );

        // Two warehouses, one config file. The approved one holds data
        // the check passes on; the other holds data it fails on.
        let config = root.join("rocky.toml");
        let write_config = |db: &std::path::Path| {
            write_file(
                &config,
                format!(
                    "[adapter]\ntype = \"duckdb\"\npath = \"{}\"\n\n[pipeline.p]\n\
                     type = \"transformation\"\nmodels = \"models/**\"\n\n\
                     [pipeline.p.target.governance]\nauto_create_schemas = true\n",
                    db.display()
                )
                .as_bytes(),
            );
        };
        // Same file STEM in two directories: DuckDB names the catalog
        // after the stem, and the sidecar's target says `wh`.
        let approved_db = root.join("approved").join("wh.duckdb");
        let other_db = root.join("other").join("wh.duckdb");
        for db in [&approved_db, &other_db] {
            std::fs::create_dir_all(db.parent().expect("has a parent")).expect("create db dir");
        }

        let runtime = tokio::runtime::Runtime::new().expect("runtime");
        runtime.block_on(async {
            for (db, rows) in [(&approved_db, "(1), (2)"), (&other_db, "(NULL), (2)")] {
                write_config(db);
                let cfg = rocky_core::config::load_rocky_config(&config).expect("config");
                let registry =
                    crate::registry::AdapterRegistry::from_config(&cfg).expect("registry");
                let warehouse = registry.warehouse_adapter("default").expect("adapter");
                for statement in [
                    "CREATE SCHEMA IF NOT EXISTS out".to_string(),
                    "CREATE TABLE out.orders (id BIGINT)".to_string(),
                    format!("INSERT INTO out.orders VALUES {rows}"),
                ] {
                    warehouse.execute_query(&statement).await.expect("seeds");
                }
                drop(warehouse);
            }

            // 1. Bind against the APPROVED warehouse.
            write_config(&approved_db);
            let bound = LoadedCheckSet::bind(&models, "orders", &config, None).expect("binds");
            let digested = bound.digest().to_string();

            // 2. Reroute the config. Not one byte under `models/`
            //    changed, so the digest is untouched — this is exactly
            //    the rewrite a digest comparison cannot see.
            write_config(&other_db);
            let rerouted = LoadedCheckSet::bind(&models, "orders", &config, None).expect("binds");
            assert_eq!(
                digested,
                rerouted.digest(),
                "the config is not part of the digest, so this rewrite must NOT move it — \
                 hashing rocky.toml would make a credential rotation a custody hold"
            );

            // 3. And the reroute really would flip the verdict: a fresh
            //    bind reaches the other warehouse and fails.
            let elsewhere = observe_declarative_checks(rerouted)
                .await
                .expect("observes");
            assert_eq!(
                elsewhere.failed, 1,
                "the fixture must exhibit the condition — the rewritten config has to reach \
                 a warehouse that answers differently: {elsewhere:?}"
            );

            // 4. The handle from step 1 still runs where it was bound.
            let observed = observe_declarative_checks(bound).await.expect("observes");
            assert_eq!(
                observed.passed, 1,
                "the bound warehouse is the approved one: {observed:?}"
            );
            assert_eq!(
                observed.failed, 0,
                "re-resolving the adapter at run time would have run the approved query \
                 against the rerouted warehouse: {observed:?}"
            );
        });
    }

    /// A config problem is NOT a custody divergence. `bind` says which
    /// of the two failed, because the two have different remedies and
    /// `step.rs` prints them differently — the custody remedy tells an
    /// operator to restore a file and then edit the product spec, which
    /// fixes nothing about an unloadable `rocky.toml`.
    #[test]
    fn bind_separates_a_bad_check_set_from_a_bad_warehouse() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path();
        let config = config_with_state(root, "");
        let models = root.join("models");
        write_file(&models.join("orders.sql"), b"SELECT 1 AS id\n");
        write_file(
            &models.join("orders.toml"),
            b"name = \"orders\"\n\n\
              [target]\ncatalog = \"wh\"\nschema = \"out\"\ntable = \"orders\"\n\n\
              [[tests]]\ntype = \"not_null\"\ncolumn = \"id\"\n",
        );

        // `LoadedCheckSet` holds a live adapter and is not `Debug`, so
        // the classifier reports the arm rather than the handle.
        let classify = |outcome: std::result::Result<LoadedCheckSet, BindFailure>| match outcome {
            Ok(_) => "bound".to_string(),
            Err(BindFailure::CheckSet(why)) => format!("check-set: {why:#}"),
            Err(BindFailure::Warehouse(why)) => format!("warehouse: {why:#}"),
        };

        // A model the project does not hold: the CHECK SET is the
        // problem, and the config is fine.
        let unknown = classify(LoadedCheckSet::bind(&models, "not_a_model", &config, None));
        assert!(
            unknown.starts_with("check-set:"),
            "an unknown model is a check-set failure, not a warehouse one: {unknown}"
        );

        // A config that does not parse: the WAREHOUSE is the problem,
        // and the check set is fine.
        write_file(&config, b"this is not toml\n");
        let broken = classify(LoadedCheckSet::bind(&models, "orders", &config, None));
        assert!(
            broken.starts_with("warehouse:"),
            "an unloadable config is a warehouse failure — reporting it as custody would \
             print a remedy that cannot fix it: {broken}"
        );
    }
}

/// `Debug` prints a resolved `${VAR}` value as `${NAME}` (#1919).
#[cfg(test)]
mod rendered_debug_1919 {
    use super::*;

    #[test]
    fn propose_error_debug_renders_a_resolved_value() {
        const SECRET: &str = "propose-cfg-1919-bf12";
        rocky_core::secret_registry::register_substitution("RV_PROPOSE_ERR_DBG", SECRET);
        let err = ProposeError::PolicyUnreadable(format!("bad host {SECRET}"));
        let debug = format!("{err:?}");
        assert!(!debug.contains(SECRET), "Debug leaks: {debug}");
        assert!(debug.contains("${RV_PROPOSE_ERR_DBG}"), "{debug}");
    }
}
