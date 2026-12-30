//! The `[policy]` gate on a one-step `rocky run` (#2610).
//!
//! `rocky run` is plan and apply fused, with no persisted plan. Before this
//! gate it read no principal, so an agent under `default_agent_effect =
//! "deny"` wrote production and left no decision in the ledger. The gate
//! evaluates each subject the run writes under [`PolicyCapability::Run`] and
//! records every verdict under the ledger id `run:<run_id>`.
//!
//! ```text
//!   rocky run (agent, [policy] set)
//!     pre-run   compiled models / model-less writes ── evaluate(run) ── record
//!     in-run    replication targets after discovery ── evaluate(run) ── record
//!   verdict     allow → run │ require_review → refuse │ deny → refuse
//! ```
//!
//! Scope, as ruled for this change:
//! - Only an `agent` with a `[policy]` block is evaluated. A human, or a
//!   project with no `[policy]`, never reaches the evaluator, so those runs
//!   are byte-identical to before.
//! - `run` is a sibling verb. Only a rule naming `run` matches it; an `apply`
//!   rule never grants a one-step write.
//! - A `--branch` run writes branch schemas, so the default posture is waived
//!   for it: only an explicit `run` rule governs it. The documented agent
//!   flow (`run --branch`, then a gated `plan promote`) keeps working under
//!   `default_agent_effect = "deny"`.
//! - `require_review` refuses: a one-step run has no plan to review, so the
//!   verdict cannot be satisfied here.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

use anyhow::{Result, bail};
use rocky_core::config::{
    PolicyCapability, PolicyEffect, PolicyPrincipal, PrincipalRef, RockyConfig,
};
use rocky_core::policy::{any_scope_reads_model_attributes, scope_matches_every_model};
use rocky_core::state::PolicyDecisionRecord;
use rocky_core::state::StateStore;

use super::apply::{
    EmptyTouched, GateSubjects, ModelPlace, PolicyGate, RunKeys, config_model_places,
    evaluate_apply_policy_durable_over, evaluate_apply_policy_with_store, is_replication_only,
    marker_freezes_before_gate, modelless_pipeline_writes, pipeline_is_replication,
    place_directory_attributes, resolve_config_models_glob, resolve_confined_config_models_dir,
    run_model_selection,
};
use crate::output::RunPlan;

/// Who is running a direct `rocky run`, for the policy gate.
///
/// `None` in place of this struct means "not a direct run": `rocky apply`
/// (gated by its own plan gate), and every internal or test caller.
#[derive(Debug, Clone)]
pub struct DirectRunGate {
    /// The runtime principal class (`--principal` / `ROCKY_PRINCIPAL`).
    pub principal: PolicyPrincipal,
    /// Who is running. A label stamped on the decision rows, never an
    /// enforcement input.
    pub actor: PrincipalRef,
    /// `true` when the caller already evaluated this run's model and
    /// model-less subjects (the `--dag` runner gates its whole graph once).
    /// The in-run replication gate still runs.
    pub pregated: bool,
}

impl DirectRunGate {
    /// A gate for a run the caller has not evaluated yet.
    pub fn new(principal: PolicyPrincipal, actor: PrincipalRef) -> Self {
        Self {
            principal,
            actor,
            pregated: false,
        }
    }

    /// The same gate, marked as evaluated by the caller.
    pub(crate) fn pregated(&self) -> Self {
        Self {
            pregated: true,
            ..self.clone()
        }
    }

    /// Whether this run reaches the evaluator at all.
    fn applies(&self, cfg: &RockyConfig) -> bool {
        self.principal == PolicyPrincipal::Agent && cfg.policy.is_some()
    }
}

/// The ledger id a direct run's decision rows carry. The `run:` prefix never
/// names a plan file, so the review queue counts these rows as non-plan rows
/// instead of offering them for approval.
pub(crate) fn ledger_id(run_id: &str) -> String {
    format!("run:{run_id}")
}

/// What a direct run selected, in the terms the subject derivation needs.
pub(crate) struct RunSelection<'a> {
    pub pipeline: Option<&'a str>,
    /// `--model <name>`, or a one-model `--select`.
    pub model: Option<&'a str>,
    /// A `--select` of two or more models. Like `model`, it takes the
    /// model-only arm of the run, whatever the pipeline type.
    pub selected: Option<&'a BTreeSet<String>>,
    pub models_dir: Option<&'a Path>,
    pub run_all: bool,
    /// `--var` values: the gate's compile must resolve `@var()` as the run's
    /// does, or it fails where the run would succeed.
    pub run_vars: &'a rocky_core::run_vars::RunVars,
}

impl RunSelection<'_> {
    /// The run takes the model-only arm (`--model`, or `--select`).
    fn model_only(&self) -> bool {
        self.model.is_some() || self.selected.is_some()
    }

    /// Whether a compiled model is one this run executes.
    fn selects(&self, name: &str) -> bool {
        match (self.model, self.selected) {
            (Some(model), _) => model == name,
            (None, Some(selected)) => selected.contains(name),
            (None, None) => true,
        }
    }
}

/// The subjects of a direct run, and the models directory and file glob the
/// gate reads their attributes from.
type PreRunSubjects = (
    BTreeMap<String, PolicyCapability>,
    EmptyTouched,
    PathBuf,
    Option<String>,
);

/// The subjects a run will write before discovery: the compiled models it
/// executes, or a model-less pipeline's write set. Replication targets are
/// known only after discovery and are gated in-run by
/// [`enforce_replication_targets`].
///
/// Follows the run's own dispatch order: a model selection takes the
/// model-only arm first, then the pipeline type decides. The directory and
/// glob come from the same helper the governed apply uses
/// ([`run_model_selection`]), so both gate what the run reads.
fn pre_run_subjects(
    cfg: &RockyConfig,
    config_path: &Path,
    selection: &RunSelection<'_>,
    branch: bool,
) -> Result<PreRunSubjects> {
    let plan = selection_plan(selection);
    let target_dialects = &super::compile::target_dialects(Some(cfg), config_path);
    let (models_dir, models_glob) = run_model_selection(cfg, config_path, &plan)?;
    if !selection.model_only() {
        if let Some((writes, empty_touched)) = modelless_pipeline_writes(cfg, selection.pipeline) {
            return Ok((run_subjects(writes), empty_touched, models_dir, models_glob));
        }
        if pipeline_is_replication(cfg, selection.pipeline) {
            // The tables are known only after discovery, and the run starts
            // a vendor sync and claims its idempotency key before that. When
            // no `run` rule or default could allow any table (an every-table
            // `deny` or `require_review` rule included), refuse here, before
            // any of it, under the pipeline's name.
            let mut touched = BTreeMap::new();
            if !run_could_be_allowed(cfg, branch) {
                let label = crate::registry::resolve_pipeline(cfg, selection.pipeline)
                    .map(|(name, _)| name.to_string())
                    .unwrap_or_else(|_| "replication".to_string());
                touched.insert(label, PolicyCapability::Run);
            }
            if is_replication_only(cfg, &plan) {
                return Ok((touched, EmptyTouched::NoOp, models_dir, models_glob));
            }
            // `--all` / `--models`: the model leg runs too.
            let (models, empty_touched) = selected_models(
                &models_dir,
                models_glob.as_deref(),
                selection,
                target_dialects,
            );
            touched.extend(run_subjects(models));
            return Ok((touched, empty_touched, models_dir, models_glob));
        }
    }
    let (models, empty_touched) = selected_models(
        &models_dir,
        models_glob.as_deref(),
        selection,
        target_dialects,
    );
    Ok((run_subjects(models), empty_touched, models_dir, models_glob))
}

/// The compiled models the run executes, or `Refuse` when the compile fails
/// and the set is unknown.
fn selected_models(
    models_dir: &Path,
    models_glob: Option<&str>,
    selection: &RunSelection<'_>,
    target_dialects: &rocky_compiler::operand_check::TargetDialects,
) -> (Vec<String>, EmptyTouched) {
    use rocky_compiler::compile::{self, CompilerConfig};
    let config = CompilerConfig {
        models_dir: models_dir.to_path_buf(),
        run_vars: selection.run_vars.clone(),
        target_dialects: target_dialects.clone(),
        ..Default::default()
    };
    let result = match models_glob {
        Some(glob) => compile::compile_matching(&config, glob),
        None => compile::compile(&config),
    };
    match result {
        Ok(result) => (
            result
                .project
                .models
                .iter()
                .map(|m| m.config.name.clone())
                .filter(|name| selection.selects(name))
                .collect(),
            EmptyTouched::NoOp,
        ),
        Err(_) => (Vec::new(), EmptyTouched::Refuse),
    }
}

/// Whether any `run` verdict for an agent could be `allow`: an `allow`
/// default posture (or a waived one), or an `allow` `run` rule. A run
/// refuses under both `deny` and `require_review`, so neither counts.
///
/// A `run` rule whose scope matches every table decides every verdict, so:
/// - an every-table `deny` refuses every table (deny overrides);
/// - the default posture applies only when no rule matched, so it never
///   applies beside an every-table rule;
/// - an every-table `allow` ties an every-table `require_review` and the
///   more restrictive effect wins, so only an `allow` with a real scope
///   predicate can outrank it.
fn run_could_be_allowed(cfg: &RockyConfig, branch: bool) -> bool {
    let Some(policy) = cfg.policy.as_ref() else {
        return true;
    };
    if branch {
        return true;
    }
    let run_rules: Vec<_> = policy
        .rules
        .iter()
        .filter(|rule| {
            rule.principal == PolicyPrincipal::Agent
                && rule.capability.matches_input(PolicyCapability::Run)
        })
        .collect();
    let every_table = |effect: PolicyEffect| {
        run_rules
            .iter()
            .any(|rule| rule.effect == effect && scope_matches_every_model(&rule.scope))
    };
    if every_table(PolicyEffect::Deny) {
        return false;
    }
    if every_table(PolicyEffect::RequireReview) {
        return run_rules.iter().any(|rule| {
            rule.effect == PolicyEffect::Allow && !scope_matches_every_model(&rule.scope)
        });
    }
    policy.default_agent_effect == PolicyEffect::Allow
        || run_rules
            .iter()
            .any(|rule| rule.effect == PolicyEffect::Allow)
}

/// A `RunPlan` carrying only the selection fields the shared helpers read.
fn selection_plan(selection: &RunSelection<'_>) -> RunPlan {
    RunPlan {
        filter: None,
        pipeline: selection.pipeline.map(str::to_string),
        // A multi-model `--select` resolves its directory as `--model` does.
        model: selection
            .model
            .map(str::to_string)
            .or_else(|| selection.selected.and_then(|s| s.iter().next().cloned())),
        branch: None,
        partition: None,
        partition_from: None,
        partition_to: None,
        latest: false,
        missing: false,
        lookback: None,
        parallel: 1,
        run_all: selection.run_all,
        env: None,
        models_dir: selection
            .models_dir
            .map(|dir| dir.to_string_lossy().into_owned()),
        resume: None,
        resume_latest: false,
        shadow: false,
        shadow_suffix: None,
        shadow_schema: None,
        dag: false,
        idempotency_key: None,
        governance_override: None,
        models: Vec::new(),
        execution_layers: Vec::new(),
        product_id: None,
        spec_digest: None,
        intent: None,
    }
}

fn run_subjects(names: impl IntoIterator<Item = String>) -> BTreeMap<String, PolicyCapability> {
    names
        .into_iter()
        .map(|name| (name, PolicyCapability::Run))
        .collect()
}

/// The config the evaluator reads: the run's own snapshot, with the default
/// posture waived for a branch-scoped run. Borrowed when nothing changes.
fn evaluation_config(cfg: &RockyConfig, branch: bool) -> std::borrow::Cow<'_, RockyConfig> {
    if !branch {
        return std::borrow::Cow::Borrowed(cfg);
    }
    let mut owned = cfg.clone();
    if let Some(policy) = owned.policy.as_mut() {
        policy.waive_default_posture = true;
    }
    std::borrow::Cow::Owned(owned)
}

/// Gate a direct run's pre-discovery subjects, before any state or warehouse
/// write. A no-op for a human, a project with no `[policy]`, or a run the
/// caller already gated.
///
/// Every verdict is recorded durably (published to a remote state backend
/// when one is configured), so the deny survives the next run's ledger
/// download and `rocky audit` lists it.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn gate_pre_run(
    gate: Option<&DirectRunGate>,
    cfg: &RockyConfig,
    config_path: &Path,
    state_path: &Path,
    run_id: &str,
    selection: &RunSelection<'_>,
    branch: bool,
) -> Result<()> {
    let Some(gate) = gate.filter(|g| !g.pregated && g.applies(cfg)) else {
        return Ok(());
    };
    let (touched, empty_touched, models_dir, models_glob) =
        pre_run_subjects(cfg, config_path, selection, branch)?;
    // A snapshot, load or quality pipeline writes tables. One takes the
    // attributes of a same-named model of any transformation pipeline, not of
    // the `models` default (#3237).
    let held = BTreeSet::new();
    let places;
    let keys = if !selection.model_only()
        && modelless_pipeline_writes(cfg, selection.pipeline).is_some()
    {
        let mut found = config_model_places(Some(cfg), config_path)?;
        if let Some(dir) = selection.models_dir {
            found.push(ModelPlace {
                dir: dir.to_path_buf(),
                glob: None,
            });
        }
        places = found;
        RunKeys::DagTables {
            must_compile: false,
            held: &held,
            places: &places,
        }
    } else {
        RunKeys::Models
    };
    gate_subjects(
        gate,
        cfg,
        state_path,
        run_id,
        &touched,
        empty_touched,
        (&models_dir, models_glob.as_deref()),
        keys,
        &BTreeSet::new(),
        branch,
        &super::compile::target_dialects(Some(cfg), config_path),
    )
    .await
}

/// Gate an explicit subject set (a direct run, or one group of a `--dag`
/// graph). See [`evaluate_apply_policy_durable_over`] for `attributes`,
/// `keys` and `external_dependencies`.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn gate_subjects(
    gate: &DirectRunGate,
    cfg: &RockyConfig,
    state_path: &Path,
    run_id: &str,
    touched: &BTreeMap<String, PolicyCapability>,
    empty_touched: EmptyTouched,
    attributes: (&Path, Option<&str>),
    keys: RunKeys<'_>,
    external_dependencies: &BTreeSet<String>,
    branch: bool,
    target_dialects: &rocky_compiler::operand_check::TargetDialects,
) -> Result<()> {
    if !gate.applies(cfg) {
        return Ok(());
    }
    let plan_id = ledger_id(run_id);
    let eval_cfg = evaluation_config(cfg, branch);
    let marker_freezes = marker_freezes_before_gate(&eval_cfg, touched).await?;
    let verdict = evaluate_apply_policy_durable_over(
        &eval_cfg,
        &plan_id,
        gate.principal,
        &gate.actor,
        touched,
        empty_touched,
        attributes,
        keys,
        external_dependencies,
        target_dialects,
        state_path,
        &marker_freezes,
        None,
        None,
    )
    .await?;
    enforce(verdict, &plan_id, branch)
}

/// Gate the replication targets a direct run discovered, before any
/// warehouse statement. Records through the state handle the run holds,
/// as the governed in-run gate does. `gate_rows` receives the rows written, on
/// every verdict, for the run to publish if it exits early (#2833).
#[allow(clippy::too_many_arguments)]
pub(crate) fn enforce_replication_targets(
    gate: Option<&DirectRunGate>,
    cfg: &RockyConfig,
    config_path: &Path,
    ledger: &StateStore,
    run_id: &str,
    targets: &BTreeSet<String>,
    // The names a `--dag` sub-run compiles with; empty for a plain run.
    external_dependencies: &BTreeSet<String>,
    marker_freezes: &[rocky_core::freeze_marker::ActiveMarkerFreeze],
    branch: bool,
    gate_rows: &mut Vec<PolicyDecisionRecord>,
) -> Result<()> {
    let Some(gate) = gate.filter(|g| g.applies(cfg)) else {
        return Ok(());
    };
    if targets.is_empty() {
        return Ok(());
    }
    let touched = run_subjects(targets.iter().cloned());
    let target_dialects = &super::compile::target_dialects(Some(cfg), config_path);
    let models_dir = resolve_confined_config_models_dir(config_path, Some(cfg))?;
    let models_glob = resolve_config_models_glob(config_path, Some(cfg));
    let places = config_model_places(Some(cfg), config_path)?;
    let plan_id = ledger_id(run_id);
    let eval_cfg = evaluation_config(cfg, branch);
    let mut recorded = Vec::new();
    let verdict = evaluate_apply_policy_with_store(
        eval_cfg.policy.as_ref(),
        &plan_id,
        gate.principal,
        &gate.actor,
        &touched,
        // Never empty: an empty target set returned above.
        EmptyTouched::Refuse,
        &models_dir,
        models_glob.as_deref(),
        target_dialects,
        ledger,
        marker_freezes,
        GateSubjects::ReplicationTargets {
            external: external_dependencies,
            places: &places,
        },
        &mut recorded,
    );
    let outcome = enforce(verdict, &plan_id, branch);
    gate_rows.append(&mut recorded);
    outcome
}

/// The refusal of a run whose verdict is `require_review` (and nothing
/// stricter: a `deny` anywhere in the run outranks it).
///
/// Typed so `rocky run` can tell it from a `deny`: a retry whose idempotency
/// key already completed reports `skipped_idempotent` instead (ruled
/// 2026-11-26), because skipping writes nothing. A `deny` still refuses.
#[derive(Debug)]
pub(crate) struct ReviewRequired(String);

impl std::fmt::Display for ReviewRequired {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for ReviewRequired {}

/// Turn a recorded verdict into the run's outcome.
fn enforce(verdict: PolicyGate, plan_id: &str, branch: bool) -> Result<()> {
    match verdict {
        PolicyGate::NotConfigured | PolicyGate::Allow => Ok(()),
        PolicyGate::Unloadable { reason } => bail!(
            "refusing agent `rocky run` ({plan_id}): the [policy] plane could not be evaluated, \
             so its rules cannot be enforced (fail-closed). Cause: {reason}"
        ),
        PolicyGate::RequireReview {
            model,
            rule_id,
            reason,
        } => {
            // A matched `run` rule governs a branch run too, so only a
            // verdict from the default posture (no rule) can point at one.
            let alternatives = match (branch, rule_id) {
                (true, _) => "Have a human run it, or change the `run` rule",
                (false, Some(_)) => {
                    "Use a reviewed plan (`rocky plan`, `rocky review <plan-id> --approve`, \
                     `rocky apply <plan-id>`), have a human run it, or change the `run` rule"
                }
                (false, None) => {
                    "Build it on a branch (`rocky run --branch <name>`, then `rocky plan \
                     promote`), use a reviewed plan (`rocky plan`, `rocky review <plan-id> \
                     --approve`, `rocky apply <plan-id>`), or have a human run it"
                }
            };
            Err(ReviewRequired(format!(
                "policy requires review for agent `rocky run` ({plan_id}): model '{model}'{} — \
                 {reason}. A one-step run has no plan to review. {alternatives}.",
                rule_suffix(rule_id)
            ))
            .into())
        }
        PolicyGate::Deny {
            model,
            rule_id,
            reason,
        } => {
            let alternatives = if branch {
                "Have a human run it, or change the `run` rule"
            } else {
                "Run it on a branch (`rocky run --branch <name>`, then `rocky plan promote`), \
                 or have a human run it"
            };
            bail!(
                "policy DENIES agent `rocky run` ({plan_id}): model '{model}'{} — {reason}. A deny \
                 cannot be satisfied by review. {alternatives}.",
                rule_suffix(rule_id)
            )
        }
    }
}

fn rule_suffix(rule_id: Option<usize>) -> String {
    rule_id
        .map(|id| format!(" (rule {id})"))
        .unwrap_or_default()
}

/// Gate a `rocky run --dag` graph once, before any node runs, under the
/// ledger id `run:<dag_id>`.
///
/// Every node that writes before discovery is a subject: each transformation
/// model and seed by name, each model-less pipeline by its write set.
/// Transformation models are evaluated per pipeline, against that pipeline's
/// own models directory, so an attribute-scoped rule (tag, layer,
/// classification, contract) sees each model's real attributes. Replication
/// pipelines are gated in their sub-runs, after discovery.
pub(crate) async fn gate_dag<'a>(
    gate: &DirectRunGate,
    cfg: &RockyConfig,
    config_path: &Path,
    state_path: &Path,
    dag_id: &str,
    nodes: impl IntoIterator<Item = (rocky_core::unified_dag::NodeKind, &'a str, Option<&'a str>)>,
) -> Result<()> {
    if !gate.applies(cfg) {
        return Ok(());
    }
    let nodes: Vec<_> = nodes.into_iter().collect();
    let external = super::run_dag_exec::dag_external_names(nodes.iter().copied());
    let mut groups = dag_subjects(cfg, nodes.iter().copied());
    // A table named like a model in the folder of any transformation pipeline
    // is a write of its own, gated even when a group holds the name (#3213):
    // that group may run a different model. An unknown write's label is never
    // taken for a model.
    let tables = groups.remove(&None).unwrap_or_default();
    let unknown = dag_writes(cfg, nodes.iter().copied()).unknown;
    let held: BTreeSet<String> = groups
        .values()
        .flat_map(|models| models.keys())
        .filter(|name| !unknown.contains(*name))
        .cloned()
        .collect();
    let dialects = super::compile::target_dialects(Some(cfg), config_path);
    for (pipeline, touched) in &groups {
        // The directory and file glob the pipeline's nodes are loaded from.
        let plan = selection_plan(&RunSelection {
            pipeline: pipeline.as_deref(),
            model: None,
            selected: None,
            models_dir: None,
            run_all: false,
            run_vars: &rocky_core::run_vars::RunVars::new(),
        });
        let (models_dir, models_glob) = run_model_selection(cfg, config_path, &plan)?;
        gate_subjects(
            gate,
            cfg,
            state_path,
            dag_id,
            touched,
            EmptyTouched::NoOp,
            (&models_dir, models_glob.as_deref()),
            RunKeys::Models,
            &external,
            // `--dag` refuses `--branch`.
            false,
            &dialects,
        )
        .await?;
    }
    // A replication sub-run also reads the whole models directory, for targets
    // the `models` glob does not select (#3237), and earlier nodes have written
    // by then. A broken file must therefore refuse here.
    let replication = nodes.iter().find_map(|(kind, label, pipeline)| {
        (*kind == rocky_core::unified_dag::NodeKind::Load
            && pipeline_is_replication(cfg, *pipeline))
        .then_some(*label)
    });
    if let (Some(label), Some(_)) = (
        replication,
        resolve_config_models_glob(config_path, Some(cfg)),
    ) {
        refuse_unreadable_models(gate, cfg, config_path, state_path, dag_id, label, &external)
            .await?;
    }
    // The names left are tables. One named like a model in the folder of any
    // transformation pipeline takes that model's attributes, also when no
    // pipeline runs that model, so each whole folder is read, not only the
    // glob's files. One that no glob selects is also judged by name alone.
    if !tables.is_empty() {
        // A replication sub-run gates its tables after discovery, against the
        // same directory, and earlier nodes have written by then. A broken
        // file must therefore refuse here. A transformation pipeline's glob
        // narrows what that gate reads, and its group above compiled it.
        let must_compile =
            replication.is_some() && resolve_config_models_glob(config_path, Some(cfg)).is_none();
        let places = config_model_places(Some(cfg), config_path)?;
        gate_subjects(
            gate,
            cfg,
            state_path,
            dag_id,
            &tables,
            EmptyTouched::NoOp,
            (
                &resolve_confined_config_models_dir(config_path, Some(cfg))?,
                None,
            ),
            RunKeys::DagTables {
                must_compile,
                held: &held,
                places: &places,
            },
            &external,
            false,
            &dialects,
        )
        .await?;
    }
    Ok(())
}

/// Refuse a `--dag` run whose replication gate could not judge its targets:
/// a rule or freeze reads model attributes and the folder of a transformation
/// pipeline does not compile.
async fn refuse_unreadable_models(
    gate: &DirectRunGate,
    cfg: &RockyConfig,
    config_path: &Path,
    state_path: &Path,
    dag_id: &str,
    label: &str,
    external: &BTreeSet<String>,
) -> Result<()> {
    let Some(policy) = cfg.policy.as_ref() else {
        return Ok(());
    };
    let dialects = super::compile::target_dialects(Some(cfg), config_path);
    let places = config_model_places(Some(cfg), config_path)?;
    let Err(reason) = place_directory_attributes(&places, &dialects, external) else {
        return Ok(());
    };
    let touched = run_subjects([label.to_string()]);
    let marker_freezes = marker_freezes_before_gate(cfg, &touched).await?;
    // An unreadable ledger is read as no freeze here: the replication gate
    // itself denies an agent on one.
    let decisions = StateStore::open_read_only(state_path)
        .ok()
        .and_then(|store| store.list_policy_decisions().ok())
        .unwrap_or_default();
    if any_scope_reads_model_attributes(
        policy,
        gate.principal,
        PolicyCapability::Run,
        &decisions,
        &marker_freezes,
    ) {
        bail!(
            "policy DENIES agent `rocky run` ({}): a rule or freeze is scoped by model \
             attributes, and {reason}",
            ledger_id(dag_id)
        );
    }
    Ok(())
}

/// The DAG graph's pre-discovery writes, grouped by the transformation
/// pipeline whose models directory holds their attributes (`None` for seeds
/// and model-less writes).
pub(super) struct DagWrites {
    pub(super) groups: BTreeMap<Option<String>, BTreeSet<String>>,
    /// Labels of model-less nodes whose write set cannot be derived.
    pub(super) unknown: BTreeSet<String>,
}

pub(super) fn dag_writes<'a>(
    cfg: &RockyConfig,
    nodes: impl IntoIterator<Item = (rocky_core::unified_dag::NodeKind, &'a str, Option<&'a str>)>,
) -> DagWrites {
    use rocky_core::unified_dag::NodeKind;
    let mut groups: BTreeMap<Option<String>, BTreeSet<String>> = BTreeMap::new();
    let mut unknown = BTreeSet::new();
    for (kind, label, pipeline) in nodes {
        match kind {
            NodeKind::Transformation => {
                groups
                    .entry(pipeline.map(str::to_string))
                    .or_default()
                    .insert(label.to_string());
            }
            NodeKind::Seed => {
                groups.entry(None).or_default().insert(label.to_string());
            }
            // A replication pipeline expands to `Source` + `Load` nodes; its
            // sub-run gates the discovered tables.
            NodeKind::Load if pipeline_is_replication(cfg, pipeline) => {}
            NodeKind::Quality | NodeKind::Snapshot | NodeKind::Load => {
                match pipeline.and_then(|p| modelless_pipeline_writes(cfg, Some(p))) {
                    Some((writes, EmptyTouched::Refuse)) if writes.is_empty() => {
                        unknown.insert(label.to_string());
                    }
                    Some((writes, _)) => groups.entry(None).or_default().extend(writes),
                    None => {
                        unknown.insert(label.to_string());
                    }
                }
            }
            // Read-only, or gated in-run after discovery.
            NodeKind::Source | NodeKind::Replication | NodeKind::Test => {}
        }
    }
    DagWrites { groups, unknown }
}

/// [`dag_writes`] as the subjects of `rocky run --dag`.
///
/// A model-less node whose write set cannot be derived is gated under its
/// own label, so an unknown write is evaluated (and denied under a deny)
/// instead of skipped.
fn dag_subjects<'a>(
    cfg: &RockyConfig,
    nodes: impl IntoIterator<Item = (rocky_core::unified_dag::NodeKind, &'a str, Option<&'a str>)>,
) -> BTreeMap<Option<String>, BTreeMap<String, PolicyCapability>> {
    let DagWrites {
        mut groups,
        unknown,
    } = dag_writes(cfg, nodes);
    if !unknown.is_empty() {
        groups.entry(None).or_default().extend(unknown);
    }
    groups
        .into_iter()
        .map(|(pipeline, names)| (pipeline, run_subjects(names)))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config(policy: &str) -> RockyConfig {
        toml::from_str(policy).expect("policy config parses")
    }

    const RULE: &str = "\n[[policy.rules]]\nprincipal = \"agent\"\ncapability = \"run\"\n\
                        scope = { any = true }\neffect = ";

    /// #2618 leaves the policy gate strict: an unparseable model makes the
    /// run's write set unknown, so a gated run is refused whole, although
    /// the ungated run refuses only that model. A healthy project lists its
    /// models.
    #[test]
    fn the_gate_refuses_a_project_with_an_unparseable_model() {
        let dir = tempfile::tempdir().unwrap();
        let write = |name: &str, sql: &str| {
            std::fs::write(dir.path().join(format!("{name}.sql")), sql).unwrap();
            std::fs::write(
                dir.path().join(format!("{name}.toml")),
                format!(
                    "name = \"{name}\"\n[strategy]\ntype = \"full_refresh\"\n\
                     [target]\ncatalog = \"c\"\nschema = \"s\"\ntable = \"{name}\"\n"
                ),
            )
            .unwrap();
        };
        write("good", "SELECT 1 AS id\n");
        let run_vars = rocky_core::run_vars::RunVars::new();
        let selection = RunSelection {
            pipeline: None,
            model: None,
            selected: None,
            models_dir: Some(dir.path()),
            run_all: false,
            run_vars: &run_vars,
        };
        let (models, empty) = selected_models(dir.path(), None, &selection, &Default::default());
        assert_eq!(
            (models, empty),
            (vec!["good".to_string()], EmptyTouched::NoOp)
        );
        write("bad", "SELECT * EXCLUDE (id FROM nowhere\n");
        let (models, empty) = selected_models(dir.path(), None, &selection, &Default::default());
        assert_eq!(
            (models, empty),
            (Vec::<String>::new(), EmptyTouched::Refuse)
        );
    }

    /// Only an `allow` can let a run through, so only an `allow` default or
    /// an `allow` `run` rule defers a replication run to its in-run gate.
    /// `require_review` refuses a run as `deny` does, at the same point.
    #[test]
    fn only_an_allow_could_allow_a_run() {
        let cases = [
            ("[policy]\nversion = 1\n".to_string(), false),
            (
                "[policy]\nversion = 1\ndefault_agent_effect = \"require_review\"\n".to_string(),
                false,
            ),
            (
                "[policy]\nversion = 1\ndefault_agent_effect = \"deny\"\n".to_string(),
                false,
            ),
            (
                "[policy]\nversion = 1\ndefault_agent_effect = \"allow\"\n".to_string(),
                true,
            ),
            (
                format!("[policy]\nversion = 1\n{RULE}\"require_review\"\n"),
                false,
            ),
            (
                format!(
                    "[policy]\nversion = 1\ndefault_agent_effect = \"deny\"\n{RULE}\"allow\"\n"
                ),
                true,
            ),
        ];
        for (policy, expected) in &cases {
            assert_eq!(
                run_could_be_allowed(&config(policy), false),
                *expected,
                "{policy}"
            );
            assert!(
                run_could_be_allowed(&config(policy), true),
                "a branch run defers to the in-run gate: {policy}"
            );
        }
        assert!(run_could_be_allowed(&config(""), false));
    }

    /// The default posture applies only when no rule matched, and a rule
    /// that matches every table always matches. So an `allow` default does
    /// not allow a run beside an every-table `require_review` or `deny`
    /// rule; only an `allow` rule with a real scope predicate can.
    #[test]
    fn an_allow_default_does_not_allow_beside_an_every_table_rule() {
        const ALLOW: &str = "[policy]\nversion = 1\ndefault_agent_effect = \"allow\"\n";
        let rule = |scope: &str, effect: &str| {
            format!(
                "\n[[policy.rules]]\nprincipal = \"agent\"\ncapability = \"run\"\n\
                 scope = {scope}\neffect = \"{effect}\"\n"
            )
        };
        let any = "{ any = true }";
        let ceiling = "{ max_downstreams = 5 }";
        let scoped = "{ models = [\"orders\"] }";
        let cases = [
            (rule(any, "require_review"), false),
            (rule(ceiling, "require_review"), false),
            (rule(any, "deny"), false),
            (rule(any, "require_review") + &rule(any, "allow"), false),
            (rule(any, "deny") + &rule(scoped, "allow"), false),
            // Controls that must still defer to the in-run gate.
            (rule(scoped, "require_review"), true),
            (rule(scoped, "deny"), true),
            (rule(any, "require_review") + &rule(scoped, "allow"), true),
            (rule(any, "allow"), true),
        ];
        for (rules, expected) in &cases {
            let policy = format!("{ALLOW}{rules}");
            assert_eq!(
                run_could_be_allowed(&config(&policy), false),
                *expected,
                "{policy}"
            );
            assert!(
                run_could_be_allowed(&config(&policy), true),
                "a branch run defers to the in-run gate: {policy}"
            );
        }
    }
}

/// #3009: see [`super::warehouse_reading_fixture`].
#[cfg(test)]
mod warehouse_reading_tests {
    use super::super::warehouse_reading_fixture::*;

    /// Mutation that must turn this red: compile with default dialects in
    /// `selected_models`.
    #[test]
    fn the_run_gate_reads_as_the_warehouse_does() {
        let fx = fixture();
        let run_vars = rocky_core::run_vars::RunVars::new();
        let selection = super::RunSelection {
            pipeline: None,
            model: None,
            selected: None,
            models_dir: None,
            run_all: false,
            run_vars: &run_vars,
        };
        let (touched, _, _, _) =
            super::pre_run_subjects(&fx.config(), &fx.config, &selection, false).expect("subjects");
        assert!(touched.contains_key("down"), "{touched:?}");
    }
}

/// #3207: the direct-run gates read the files the run loads.
#[cfg(test)]
mod loaded_files_tests {
    use std::path::{Path, PathBuf};

    use rocky_core::config::{PolicyPrincipal, PrincipalRef};

    use super::DirectRunGate;

    /// One transformation pipeline whose glob selects `orders`, a broken file
    /// beside it, and a seed `orders` depends on.
    fn project(root: &Path, denied: &str) -> PathBuf {
        let write = |rel: &str, body: &str| {
            let path = root.join(rel);
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(path, body).unwrap();
        };
        write("silver/orders.sql", "SELECT 1 AS v\n");
        write(
            "silver/orders.toml",
            "depends_on = [\"countries\"]\n\n[strategy]\ntype = \"full_refresh\"\n\n\
             [target]\ncatalog = \"proj\"\nschema = \"marts\"\ntable = \"orders\"\n",
        );
        write("silver/wip.sql", "SELECT 1\n");
        write("silver/wip.toml", "not toml [");
        write("seeds/countries.csv", "code\nPT\n");
        write(
            "seeds/countries.toml",
            "name = \"countries\"\n\n[target]\ncatalog = \"proj\"\n\
             schema = \"seeds\"\ntable = \"countries\"\n",
        );
        write(
            "rocky.toml",
            &format!(
                "[adapter.local]\ntype = \"duckdb\"\npath = \"{}\"\n\n\
                 [pipeline.silver]\ntype = \"transformation\"\nmodels = \"silver/orders*\"\n\n\
                 [pipeline.silver.target]\nadapter = \"local\"\n\n\
                 [policy]\nversion = 1\ndefault_agent_effect = \"allow\"\n\n\
                 [[policy.rules]]\nprincipal = \"agent\"\ncapability = \"run\"\n\
                 scope = {{ models = [\"{denied}\"] }}\neffect = \"deny\"\n",
                root.join("proj.duckdb").display(),
            ),
        );
        root.join("rocky.toml")
    }

    fn agent() -> DirectRunGate {
        DirectRunGate::new(PolicyPrincipal::Agent, PrincipalRef::unnamed())
    }

    fn assert_outcome(result: anyhow::Result<()>, denied: &str) {
        match result {
            Ok(()) => assert_eq!(denied, "nothing", "must have refused '{denied}'"),
            Err(e) => {
                let msg = format!("{e:#}");
                assert!(
                    denied != "nothing" && msg.contains(&format!("'{denied}'")),
                    "{denied}: {msg}"
                );
            }
        }
    }

    #[tokio::test]
    async fn the_dag_run_gate_ignores_unloaded_files_and_knows_the_seeds() {
        for denied in ["nothing", "orders", "countries"] {
            let dir = tempfile::tempdir().unwrap();
            let config = project(dir.path(), denied);
            let cfg = rocky_core::config::load_rocky_config(&config).unwrap();
            let nodes = crate::commands::run_dag_exec::dag_gate_nodes(
                &config,
                &cfg,
                &rocky_core::run_vars::RunVars::new(),
            )
            .unwrap();
            let result = super::gate_dag(
                &agent(),
                &cfg,
                &config,
                &dir.path().join("state.redb"),
                "dag-test",
                nodes
                    .iter()
                    .map(|(kind, label, pipeline)| (*kind, label.as_str(), pipeline.as_deref())),
            )
            .await;
            assert_outcome(result, denied);
        }
    }

    #[tokio::test]
    async fn the_plain_run_gate_reads_only_the_pipelines_files() {
        for denied in ["nothing", "orders"] {
            let dir = tempfile::tempdir().unwrap();
            let config = project(dir.path(), denied);
            // A plain run has no graph to name the seed.
            std::fs::write(
                dir.path().join("silver/orders.toml"),
                "depends_on = []\n\n[strategy]\ntype = \"full_refresh\"\n\n\
                 [target]\ncatalog = \"proj\"\nschema = \"marts\"\ntable = \"orders\"\n",
            )
            .unwrap();
            let cfg = rocky_core::config::load_rocky_config(&config).unwrap();
            let run_vars = rocky_core::run_vars::RunVars::new();
            let selection = super::RunSelection {
                pipeline: Some("silver"),
                model: None,
                selected: None,
                models_dir: None,
                run_all: false,
                run_vars: &run_vars,
            };
            let result = super::gate_pre_run(
                Some(&agent()),
                &cfg,
                &config,
                &dir.path().join("state.redb"),
                "run-test",
                &selection,
                false,
            )
            .await;
            assert_outcome(result, denied);
        }
    }

    /// A snapshot run gives its table the attributes of a same-named model of
    /// a transformation pipeline, wherever that pipeline's models are.
    #[tokio::test]
    async fn a_modelless_run_reads_the_configured_models_directory() {
        for layer in ["silver", "bronze"] {
            let dir = tempfile::tempdir().unwrap();
            let write = |rel: &str, body: &str| {
                let path = dir.path().join(rel);
                std::fs::create_dir_all(path.parent().unwrap()).unwrap();
                std::fs::write(path, body).unwrap();
            };
            write("warehouse/hist.sql", "SELECT 1 AS id\n");
            write(
                "warehouse/hist.toml",
                &format!(
                    "[target]\ncatalog = \"c\"\nschema = \"s\"\ntable = \"hist\"\n\
                     [tags]\nlayer = \"{layer}\"\n"
                ),
            );
            write(
                "rocky.toml",
                &format!(
                    "[adapter]\ntype = \"duckdb\"\n\
                     [pipeline.t]\ntype = \"transformation\"\nmodels = \"warehouse/**\"\n\
                     [pipeline.t.target]\nadapter = \"default\"\n\
                     [pipeline.snap]\ntype = \"snapshot\"\nunique_key = [\"id\"]\n\
                     updated_at = \"updated_at\"\n\
                     [pipeline.snap.source]\ncatalog = \"c\"\nschema = \"s\"\n\
                     table = \"src\"\n\
                     [pipeline.snap.target]\ncatalog = \"c\"\nschema = \"h\"\n\
                     table = \"hist\"\n\
                     [policy]\nversion = 1\ndefault_agent_effect = \"allow\"\n{}",
                    deny("layer = \"bronze\"")
                ),
            );
            let config = dir.path().join("rocky.toml");
            let cfg = rocky_core::config::load_rocky_config(&config).unwrap();
            let run_vars = rocky_core::run_vars::RunVars::new();
            let selection = super::RunSelection {
                pipeline: Some("snap"),
                model: None,
                selected: None,
                models_dir: None,
                run_all: false,
                run_vars: &run_vars,
            };
            let result = super::gate_pre_run(
                Some(&agent()),
                &cfg,
                &config,
                &dir.path().join("state.redb"),
                "run-test",
                &selection,
                false,
            )
            .await;
            match result {
                Ok(()) => assert_eq!(layer, "silver"),
                Err(e) => assert!(
                    layer == "bronze" && format!("{e:#}").contains("DENIES"),
                    "{layer}: {e:#}"
                ),
            }
        }
    }

    /// A snapshot `hist` beside transformation pipelines with `globs`, and a
    /// model `hist` of `layer` in `model_dir`, under `rules`.
    fn snapshot_beside(
        root: &Path,
        globs: &[&str],
        model_dir: &str,
        layer: &str,
        default: &str,
        rules: &str,
    ) -> PathBuf {
        let write = |rel: &str, body: &str| {
            let path = root.join(rel);
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(path, body).unwrap();
        };
        write(&format!("{model_dir}/hist.sql"), "SELECT 1 AS id\n");
        write(
            &format!("{model_dir}/hist.toml"),
            &format!(
                "[target]\ncatalog = \"c\"\nschema = \"s\"\ntable = \"hist_model\"\n\
                 [tags]\nlayer = \"{layer}\"\n"
            ),
        );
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
        write(
            "rocky.toml",
            &format!(
                "[adapter]\ntype = \"duckdb\"\n{pipelines}\
                 [pipeline.snap]\ntype = \"snapshot\"\nunique_key = [\"id\"]\n\
                 updated_at = \"updated_at\"\n\
                 [pipeline.snap.source]\ncatalog = \"c\"\nschema = \"s\"\ntable = \"src\"\n\
                 [pipeline.snap.target]\ncatalog = \"c\"\nschema = \"h\"\ntable = \"hist\"\n\
                 [policy]\nversion = 1\ndefault_agent_effect = \"{default}\"\n{rules}"
            ),
        );
        root.join("rocky.toml")
    }

    async fn gate_the_snapshot(config: &Path, models_dir: Option<&Path>) -> anyhow::Result<()> {
        let cfg = rocky_core::config::load_rocky_config(config).unwrap();
        let run_vars = rocky_core::run_vars::RunVars::new();
        let selection = super::RunSelection {
            pipeline: Some("snap"),
            model: None,
            selected: None,
            models_dir,
            run_all: false,
            run_vars: &run_vars,
        };
        super::gate_pre_run(
            Some(&agent()),
            &cfg,
            config,
            &config.with_file_name("state.redb"),
            "run-test",
            &selection,
            false,
        )
        .await
    }

    #[tokio::test]
    async fn a_modelless_run_reads_the_models_folder_it_was_given() {
        let dir = tempfile::tempdir().unwrap();
        let config = snapshot_beside(
            dir.path(),
            &["warehouse/**"],
            "other",
            "bronze",
            "allow",
            &deny("layer = \"bronze\""),
        );
        std::fs::create_dir_all(dir.path().join("warehouse")).unwrap();
        let other = dir.path().join("other");
        let err = gate_the_snapshot(&config, Some(&other))
            .await
            .expect_err("the folder's model is bronze");
        assert!(format!("{err:#}").contains("DENIES"), "{err:#}");
    }

    #[tokio::test]
    async fn an_unselected_model_does_not_loosen_a_modelless_run() {
        let allow = "\n[[policy.rules]]\nprincipal = \"agent\"\ncapability = \"run\"\n\
                     scope = { layer = \"bronze\" }\neffect = \"allow\"\n";
        for (model_dir, allowed) in [("warehouse/raw", false), ("warehouse/marts", true)] {
            let dir = tempfile::tempdir().unwrap();
            let config = snapshot_beside(
                dir.path(),
                &["warehouse/mart*/**"],
                model_dir,
                "bronze",
                "require_review",
                allow,
            );
            std::fs::create_dir_all(dir.path().join("warehouse/marts")).unwrap();
            let result = gate_the_snapshot(&config, None).await;
            assert_eq!(result.is_ok(), allowed, "{model_dir}: {result:?}");
        }
    }

    /// A folder that does not compile refuses a snapshot run only when a rule
    /// reads model attributes.
    #[tokio::test]
    async fn a_broken_folder_refuses_a_modelless_run_only_on_attributes() {
        let allow = "\n[[policy.rules]]\nprincipal = \"agent\"\ncapability = \"run\"\n\
                     scope = { any = true }\neffect = \"allow\"\n";
        let bronze = deny("layer = \"bronze\"");
        for (rules, broken, refused) in [
            (allow, true, false),
            (bronze.as_str(), false, false),
            (bronze.as_str(), true, true),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let config = snapshot_beside(
                dir.path(),
                &["warehouse/**"],
                "warehouse",
                "silver",
                "allow",
                rules,
            );
            if broken {
                std::fs::write(dir.path().join("warehouse/bad.sql"), "SELECT 1\n").unwrap();
                std::fs::write(dir.path().join("warehouse/bad.toml"), "not toml [").unwrap();
            }
            match gate_the_snapshot(&config, None).await {
                Ok(()) => assert!(!refused, "broken {broken}: {rules}"),
                Err(err) => assert!(
                    refused && format!("{err:#}").contains("scoped by model attributes"),
                    "broken {broken}: {err:#}"
                ),
            }
        }
    }

    /// A `--dag` table takes the attributes of a model of the second
    /// transformation pipeline, whichever one that is.
    #[tokio::test]
    async fn a_dag_table_reads_every_transformation_pipeline() {
        for tagged in ["one", "two"] {
            let dir = tempfile::tempdir().unwrap();
            let config = snapshot_beside(
                dir.path(),
                // No graph model holds `hist`: the globs select `m_*` only.
                &["one/m*", "two/m*"],
                tagged,
                "bronze",
                "allow",
                &deny("layer = \"bronze\", models = [\"hist\"]"),
            );
            // Each folder needs a model, and `hist` is in one of them only.
            for folder in ["one", "two"] {
                let folder = dir.path().join(folder);
                std::fs::create_dir_all(&folder).unwrap();
                let name = format!("m_{}", folder.file_name().unwrap().to_string_lossy());
                std::fs::write(folder.join(format!("{name}.sql")), "SELECT 1 AS id\n").unwrap();
                std::fs::write(
                    folder.join(format!("{name}.toml")),
                    format!("[target]\ncatalog = \"c\"\nschema = \"s\"\ntable = \"{name}\"\n"),
                )
                .unwrap();
            }
            let err = gate_the_dag(&config).await.expect_err("must refuse");
            assert!(format!("{err:#}").contains("DENIES"), "{tagged}: {err:#}");
        }
    }

    /// Before its first node, a `--dag` run with a replication pipeline reads
    /// the folder of every transformation pipeline.
    #[tokio::test]
    async fn a_broken_folder_of_any_pipeline_refuses_a_replicating_dag() {
        for broken in ["models", "extra"] {
            let dir = tempfile::tempdir().unwrap();
            let config = collision_project(
                dir.path(),
                true,
                true,
                &deny("layer = \"gold\", models = [\"nobody\"]"),
            );
            std::fs::create_dir_all(dir.path().join("extra")).unwrap();
            std::fs::write(dir.path().join("extra/keep.sql"), "SELECT 1 AS id\n").unwrap();
            std::fs::write(
                dir.path().join("extra/keep.toml"),
                "[target]\ncatalog = \"proj\"\nschema = \"marts\"\ntable = \"keep\"\n",
            )
            .unwrap();
            let mut text = std::fs::read_to_string(&config).unwrap();
            text.push_str(
                "\n[pipeline.z]\ntype = \"transformation\"\nmodels = \"extra/keep*\"\n\
                 [pipeline.z.target]\nadapter = \"default\"\n",
            );
            std::fs::write(&config, text).unwrap();
            gate_the_dag(&config).await.expect("nothing is broken yet");
            // `orders.sql` alone is what `silver` runs.
            std::fs::write(dir.path().join(broken).join("bad.sql"), "SELECT 1\n").unwrap();
            std::fs::write(dir.path().join(broken).join("bad.toml"), "not toml [").unwrap();
            let outcome = gate_the_dag(&config).await;
            assert!(outcome.is_err(), "{broken}");
        }
    }

    /// A `max_downstreams` ceiling counts a reader the pipeline's glob does
    /// not select, and an unreadable file there makes the count unknown.
    #[tokio::test]
    async fn a_run_gate_ceiling_counts_the_whole_models_directory() {
        #[derive(Debug, Clone, Copy)]
        enum Beside {
            Nothing,
            Reader,
            Broken,
        }
        for beside in [Beside::Nothing, Beside::Reader, Beside::Broken] {
            for dag in [false, true] {
                let dir = tempfile::tempdir().unwrap();
                let config = project(dir.path(), "nobody");
                std::fs::remove_file(dir.path().join("silver/wip.sql")).unwrap();
                std::fs::remove_file(dir.path().join("silver/wip.toml")).unwrap();
                if !dag {
                    // A plain run has no graph to name the seed.
                    let sidecar = dir.path().join("silver/orders.toml");
                    let body = std::fs::read_to_string(&sidecar).unwrap();
                    std::fs::write(
                        &sidecar,
                        body.replace("depends_on = [\"countries\"]", "depends_on = []"),
                    )
                    .unwrap();
                }
                let (sql, toml) = match beside {
                    Beside::Nothing => ("", None),
                    Beside::Reader => (
                        "SELECT v FROM orders\n",
                        Some(
                            "depends_on = [\"orders\"]\n\n[target]\ncatalog = \"proj\"\n\
                             schema = \"gold\"\ntable = \"report\"\n",
                        ),
                    ),
                    Beside::Broken => ("SELECT 1\n", Some("not toml [")),
                };
                if let Some(toml) = toml {
                    std::fs::write(dir.path().join("silver/report.sql"), sql).unwrap();
                    std::fs::write(dir.path().join("silver/report.toml"), toml).unwrap();
                }
                let raw = std::fs::read_to_string(&config).unwrap().replace(
                    "scope = { models = [\"nobody\"] }\neffect = \"deny\"",
                    "scope = { models = [\"orders\"], max_downstreams = 0 }\neffect = \"allow\"",
                );
                std::fs::write(&config, raw).unwrap();
                let cfg = rocky_core::config::load_rocky_config(&config).unwrap();
                let run_vars = rocky_core::run_vars::RunVars::new();
                let state = dir.path().join("state.redb");
                let result = if dag {
                    let nodes =
                        crate::commands::run_dag_exec::dag_gate_nodes(&config, &cfg, &run_vars)
                            .unwrap();
                    super::gate_dag(
                        &agent(),
                        &cfg,
                        &config,
                        &state,
                        "dag-test",
                        nodes.iter().map(|(kind, label, pipeline)| {
                            (*kind, label.as_str(), pipeline.as_deref())
                        }),
                    )
                    .await
                } else {
                    let selection = super::RunSelection {
                        pipeline: Some("silver"),
                        model: None,
                        selected: None,
                        models_dir: None,
                        run_all: false,
                        run_vars: &run_vars,
                    };
                    super::gate_pre_run(
                        Some(&agent()),
                        &cfg,
                        &config,
                        &state,
                        "run-test",
                        &selection,
                        false,
                    )
                    .await
                };
                match beside {
                    Beside::Nothing => result.expect("no reader, so the ceiling holds"),
                    Beside::Reader | Beside::Broken => {
                        let msg = format!("{:#}", result.expect_err("must require review"));
                        assert!(
                            msg.contains("requires review") && msg.contains("max_downstreams"),
                            "{beside:?} dag={dag}: {msg}"
                        );
                    }
                }
            }
        }
    }

    /// A snapshot pipeline that writes the table `customers`. No pipeline runs
    /// the model `customers` (layer `gold`, a `pii` column). With `silver`, a
    /// transformation pipeline runs `orders` from the same directory; with
    /// `replicate`, the graph has a replication pipeline too.
    fn collision_project(root: &Path, silver: bool, replicate: bool, rule: &str) -> PathBuf {
        let write = |rel: &str, body: &str| {
            let path = root.join(rel);
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(path, body).unwrap();
        };
        let target = |table: &str| {
            format!("[target]\ncatalog = \"proj\"\nschema = \"marts\"\ntable = \"{table}\"\n")
        };
        write("models/customers.sql", "SELECT 1 AS email\n");
        write(
            "models/customers.toml",
            &format!(
                "{}\n[tags]\nlayer = \"gold\"\n\n[classification]\nemail = \"pii\"\n",
                target("customers")
            ),
        );
        write("models/orders.sql", "SELECT 1 AS v\n");
        write("models/orders.toml", &target("orders"));
        let mut pipelines = String::from(
            "[pipeline.snap]\ntype = \"snapshot\"\nunique_key = [\"id\"]\n\
             updated_at = \"updated_at\"\n\n\
             [pipeline.snap.source]\ncatalog = \"proj\"\nschema = \"raw\"\n\
             table = \"customers\"\n\n\
             [pipeline.snap.target]\ncatalog = \"proj\"\nschema = \"history\"\n\
             table = \"customers\"\n\n",
        );
        if silver {
            pipelines.push_str(
                "[pipeline.silver]\ntype = \"transformation\"\nmodels = \"models/orders*\"\n\n\
                 [pipeline.silver.target]\nadapter = \"default\"\n\n",
            );
        }
        if replicate {
            pipelines.push_str(
                "[pipeline.rep]\ntype = \"replication\"\nstrategy = \"full_refresh\"\n\n\
                 [pipeline.rep.source.discovery]\nadapter = \"default\"\n\n\
                 [pipeline.rep.source.schema_pattern]\nprefix = \"raw__\"\n\
                 separator = \"__\"\ncomponents = [\"source\"]\n\n\
                 [pipeline.rep.target]\nadapter = \"default\"\n\
                 catalog_template = \"proj\"\nschema_template = \"staging__{source}\"\n\n",
            );
        }
        write(
            "rocky.toml",
            &format!(
                "[adapter]\ntype = \"duckdb\"\npath = '{}'\n\n{pipelines}\
                 [policy]\nversion = 1\ndefault_agent_effect = \"allow\"\n{rule}",
                root.join("proj.duckdb").display(),
            ),
        );
        root.join("rocky.toml")
    }

    fn deny(scope: &str) -> String {
        format!(
            "\n[[policy.rules]]\nprincipal = \"agent\"\ncapability = \"run\"\n\
             scope = {{ {scope} }}\neffect = \"deny\"\n"
        )
    }

    /// `rocky policy freeze --principal agent --scope <scope>`.
    fn freeze(state: &Path, scope: &str) {
        let now = chrono::Utc::now();
        super::StateStore::open(state)
            .unwrap()
            .record_policy_decision(&super::PolicyDecisionRecord {
                approval: None,
                seq: 0,
                keys_recorded: false,
                fail_closed: false,
                models: Vec::new(),
                timestamp: now,
                plan_id: format!("{}agent:test", rocky_core::policy::FREEZE_PLAN_PREFIX),
                principal: PolicyPrincipal::Agent,
                capability: super::PolicyCapability::Apply,
                model: scope.to_string(),
                effect: super::PolicyEffect::Deny,
                rule_id: None,
                reason: "freeze".to_string(),
                verify_after: Vec::new(),
                auto_apply: None,
                principal_ref: None,
            })
            .unwrap();
    }

    async fn gate_the_dag(config: &Path) -> anyhow::Result<()> {
        let cfg = rocky_core::config::load_rocky_config(config).unwrap();
        let run_vars = rocky_core::run_vars::RunVars::new();
        let nodes = crate::commands::run_dag_exec::dag_gate_nodes(config, &cfg, &run_vars).unwrap();
        super::gate_dag(
            &agent(),
            &cfg,
            config,
            &config.with_file_name("state.redb"),
            "dag-test",
            nodes
                .iter()
                .map(|(kind, label, pipeline)| (*kind, label.as_str(), pipeline.as_deref())),
        )
        .await
    }

    /// A table named like a model takes that model's attributes under `--dag`,
    /// also when no pipeline in the graph runs the model.
    #[tokio::test]
    async fn a_dag_table_named_like_a_model_takes_its_attributes() {
        // (rule scope, freeze scope, refused)
        let cases = [
            (Some("layer = \"gold\""), None, true),
            (Some("classifications = [\"pii\"]"), None, true),
            (Some("tags = { layer = \"gold\" }"), None, true),
            (None, Some("layer=gold"), true),
            // Controls: the model does not carry these.
            (Some("layer = \"silver\""), None, false),
            (Some("exclude_classifications = [\"pii\"]"), None, false),
            (None, Some("layer=silver"), false),
        ];
        for (silver, replicate) in [(false, false), (true, false), (false, true), (true, true)] {
            for (rule, frozen, refused) in &cases {
                let dir = tempfile::tempdir().unwrap();
                // `orders` is no subject of these rules.
                let rule = rule.map_or(String::new(), |scope| {
                    deny(&format!("models = [\"customers\"], {scope}"))
                });
                let config = collision_project(dir.path(), silver, replicate, &rule);
                if let Some(scope) = frozen {
                    freeze(&dir.path().join("state.redb"), scope);
                }
                let result = gate_the_dag(&config).await;
                let case = format!("silver={silver} replicate={replicate} {rule} {frozen:?}");
                // With `silver`, no glob selects the `customers` model, so the
                // table is judged by name alone too, which has no `pii`.
                let refused = *refused || (silver && rule.contains("exclude_classifications"));
                match result {
                    Ok(()) => assert!(!refused, "must refuse: {case}"),
                    Err(e) => {
                        let msg = format!("{e:#}");
                        assert!(refused && msg.contains("'customers'"), "{case}: {msg}");
                        assert!(!msg.contains("could not be established"), "{case}: {msg}");
                    }
                }
            }
        }
    }

    /// #3213: a table that shares its name with two models takes the
    /// attributes of the one the graph runs and of the one in the config's
    /// models directory.
    #[tokio::test]
    async fn a_dag_table_shared_by_two_models_takes_both_sets_of_attributes() {
        for tagged in ["first", "second"] {
            let dir = tempfile::tempdir().unwrap();
            let write = |rel: &str, body: &str| {
                let path = dir.path().join(rel);
                std::fs::create_dir_all(path.parent().unwrap()).unwrap();
                std::fs::write(path, body).unwrap();
            };
            // `first` is the config's models directory, and runs `orders` only.
            // `second` runs a `customers` of its own.
            for (dir_name, name) in [
                ("first", "orders"),
                ("first", "customers"),
                ("second", "customers"),
            ] {
                let gold = if dir_name == tagged && name == "customers" {
                    "\n[tags]\nlayer = \"gold\"\n"
                } else {
                    ""
                };
                write(&format!("{dir_name}/{name}.sql"), "SELECT 1 AS v\n");
                write(
                    &format!("{dir_name}/{name}.toml"),
                    &format!(
                        "[target]\ncatalog = \"proj\"\nschema = \"{dir_name}\"\n\
                         table = \"{name}\"\n{gold}"
                    ),
                );
            }
            let pipeline = |name: &str, glob: &str| {
                format!(
                    "[pipeline.{name}]\ntype = \"transformation\"\nmodels = \"{glob}\"\n\n\
                     [pipeline.{name}.target]\nadapter = \"default\"\n\n"
                )
            };
            write(
                "rocky.toml",
                &format!(
                    "[adapter]\ntype = \"duckdb\"\npath = '{}'\n\n{}{}\
                     [pipeline.snap]\ntype = \"snapshot\"\nunique_key = [\"id\"]\n\
                     updated_at = \"updated_at\"\n\n\
                     [pipeline.snap.source]\ncatalog = \"proj\"\nschema = \"raw\"\n\
                     table = \"customers\"\n\n\
                     [pipeline.snap.target]\ncatalog = \"proj\"\nschema = \"history\"\n\
                     table = \"customers\"\n\n\
                     [policy]\nversion = 1\ndefault_agent_effect = \"allow\"\n{}",
                    dir.path().join("proj.duckdb").display(),
                    pipeline("first", "first/orders*"),
                    pipeline("second", "second/**"),
                    deny("models = [\"customers\"], layer = \"gold\""),
                ),
            );
            let err = gate_the_dag(&dir.path().join("rocky.toml"))
                .await
                .expect_err(tagged);
            let msg = format!("{err:#}");
            assert!(msg.contains("'customers'"), "{tagged}: {msg}");
        }
    }

    /// #3213: a table that shares its name with a model the graph runs takes
    /// that model's attributes, also when the model is outside the config's
    /// models directory (`first/`).
    #[tokio::test]
    async fn a_dag_table_of_a_graph_model_is_not_judged_by_its_bare_name() {
        let dir = tempfile::tempdir().unwrap();
        let write = |rel: &str, body: &str| {
            let path = dir.path().join(rel);
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(path, body).unwrap();
        };
        let mut pipelines = String::new();
        for (pipeline, name) in [("first", "alpha"), ("second", "beta")] {
            write(&format!("{pipeline}/{name}.sql"), "SELECT 1 AS v\n");
            write(
                &format!("{pipeline}/{name}.toml"),
                &format!(
                    "[target]\ncatalog = \"proj\"\nschema = \"marts\"\ntable = \"{name}\"\n\n\
                     [tags]\nlayer = \"silver\"\n"
                ),
            );
            pipelines.push_str(&format!(
                "[pipeline.{pipeline}]\ntype = \"transformation\"\nmodels = \"{pipeline}/**\"\n\n\
                 [pipeline.{pipeline}.target]\nadapter = \"default\"\n\n"
            ));
        }
        write(
            "rocky.toml",
            &format!(
                "[adapter]\ntype = \"duckdb\"\npath = '{}'\n\n{pipelines}\
                 [pipeline.dq]\ntype = \"quality\"\n\
                 tables = [{{ catalog = \"proj\", schema = \"marts\", table = \"alpha\" }}, \
                 {{ catalog = \"proj\", schema = \"marts\", table = \"beta\" }}]\n\n\
                 [pipeline.dq.target]\nadapter = \"default\"\n\n\
                 [pipeline.dq.checks.quarantine]\nenabled = true\nmode = \"tag\"\n\n\
                 [policy]\nversion = 1\ndefault_agent_effect = \"require_review\"\n\n\
                 [[policy.rules]]\nprincipal = \"agent\"\ncapability = \"run\"\n\
                 scope = {{ layer = \"silver\" }}\neffect = \"allow\"\n",
                dir.path().join("proj.duckdb").display(),
            ),
        );
        gate_the_dag(&dir.path().join("rocky.toml"))
            .await
            .expect("both tables take their model's layer");
    }

    /// When that directory does not compile, the gate refuses if a rule or a
    /// freeze reads attributes, and only then.
    #[tokio::test]
    async fn a_broken_models_directory_refuses_a_dag_table_only_when_attributes_decide() {
        let cases = [
            (Some("layer = \"gold\""), None, true),
            (Some("classifications = [\"pii\"]"), None, true),
            (Some("contracted = true"), None, true),
            (None, Some("layer=gold"), true),
            (None, Some("tag=owner"), true),
            (None, None, false),
            (
                Some("models = [\"orders_*\"], layer = \"gold\""),
                None,
                false,
            ),
            (None, Some("model=orders_*"), false),
        ];
        for silver in [false, true] {
            for (rule, frozen, refused) in &cases {
                let dir = tempfile::tempdir().unwrap();
                let rule = rule.map_or(String::new(), deny);
                let config = collision_project(dir.path(), silver, false, &rule);
                std::fs::write(dir.path().join("models/wip.sql"), "SELECT 1\n").unwrap();
                std::fs::write(dir.path().join("models/wip.toml"), "not toml [").unwrap();
                if let Some(scope) = frozen {
                    freeze(&dir.path().join("state.redb"), scope);
                }
                let result = gate_the_dag(&config).await;
                let case = format!("silver={silver} {rule} {frozen:?}");
                match result {
                    Ok(()) => assert!(!refused, "must refuse: {case}"),
                    Err(e) => {
                        let msg = format!("{e:#}");
                        assert!(
                            *refused && msg.contains("could not be established"),
                            "{case}: {msg}"
                        );
                    }
                }
            }
        }
    }

    /// #3213: with that directory broken, a table whose name a graph model
    /// holds is still not judged by its bare name, which has no known blast
    /// radius and would turn this `allow` into a review.
    #[tokio::test]
    async fn a_broken_models_directory_does_not_judge_a_graph_model_by_its_bare_name() {
        let dir = tempfile::tempdir().unwrap();
        let write = |rel: &str, body: &str| {
            let path = dir.path().join(rel);
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(path, body).unwrap();
        };
        let mut pipelines = String::new();
        for (pipeline, name, glob) in [
            ("first", "alpha", "first/alpha*"),
            ("second", "beta", "second/**"),
        ] {
            write(&format!("{pipeline}/{name}.sql"), "SELECT 1 AS v\n");
            write(
                &format!("{pipeline}/{name}.toml"),
                &format!("[target]\ncatalog = \"proj\"\nschema = \"marts\"\ntable = \"{name}\"\n"),
            );
            pipelines.push_str(&format!(
                "[pipeline.{pipeline}]\ntype = \"transformation\"\nmodels = \"{glob}\"\n\n\
                 [pipeline.{pipeline}.target]\nadapter = \"default\"\n\n"
            ));
        }
        write("first/wip.sql", "SELECT 1\n");
        write("first/wip.toml", "not toml [");
        write(
            "rocky.toml",
            &format!(
                "[adapter]\ntype = \"duckdb\"\npath = '{}'\n\n{pipelines}\
                 [pipeline.dq]\ntype = \"quality\"\n\
                 tables = [{{ catalog = \"proj\", schema = \"marts\", table = \"beta\" }}]\n\n\
                 [pipeline.dq.target]\nadapter = \"default\"\n\n\
                 [pipeline.dq.checks.quarantine]\nenabled = true\nmode = \"tag\"\n\n\
                 [policy]\nversion = 1\ndefault_agent_effect = \"allow\"\n\n\
                 [[policy.rules]]\nprincipal = \"agent\"\ncapability = \"run\"\n\
                 scope = {{ models = [\"beta\"], max_downstreams = 5 }}\neffect = \"allow\"\n",
                dir.path().join("proj.duckdb").display(),
            ),
        );
        gate_the_dag(&dir.path().join("rocky.toml"))
            .await
            .expect("beta's own group judged it");
    }

    /// A replication pipeline and a seed, on a DuckDB file that holds the
    /// source table. With `transform`, a model that depends on the seed too.
    #[cfg(feature = "duckdb")]
    async fn replication_project(root: &Path, transform: bool) -> PathBuf {
        use rocky_core::traits::WarehouseAdapter;

        let db = root.join("warehouse.duckdb");
        {
            let warehouse = rocky_duckdb::adapter::DuckDbWarehouseAdapter::open(&db).unwrap();
            for sql in [
                "CREATE SCHEMA raw__acme",
                "CREATE TABLE raw__acme.t00 AS SELECT 1 AS id",
            ] {
                warehouse.execute_statement(sql).await.unwrap();
            }
        }
        let write = |rel: &str, body: &str| {
            let path = root.join(rel);
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(path, body).unwrap();
        };
        write("seeds/countries.csv", "code\nPT\n");
        write(
            "seeds/countries.toml",
            "name = \"countries\"\n\n[target]\ncatalog = \"warehouse\"\n\
             schema = \"seeds\"\ntable = \"countries\"\n",
        );
        let silver = if transform {
            write("models/orders.sql", "SELECT 1 AS v\n");
            write(
                "models/orders.toml",
                "depends_on = [\"countries\"]\n\n[strategy]\ntype = \"full_refresh\"\n\n\
                 [target]\ncatalog = \"warehouse\"\nschema = \"marts\"\ntable = \"orders\"\n",
            );
            "[pipeline.silver]\ntype = \"transformation\"\n\n\
             [pipeline.silver.target]\nadapter = \"default\"\n\n\
             [pipeline.silver.target.governance]\nauto_create_schemas = true\n\n"
        } else {
            ""
        };
        write(
            "rocky.toml",
            &format!(
                "[adapter]\ntype = \"duckdb\"\npath = '{}'\n\n\
                 [pipeline.rep]\ntype = \"replication\"\nstrategy = \"full_refresh\"\n\n\
                 [pipeline.rep.source.discovery]\nadapter = \"default\"\n\n\
                 [pipeline.rep.source.schema_pattern]\nprefix = \"raw__\"\n\
                 separator = \"__\"\ncomponents = [\"source\"]\n\n\
                 [pipeline.rep.target]\nadapter = \"default\"\n\
                 catalog_template = \"warehouse\"\nschema_template = \"staging__{{source}}\"\n\n\
                 [pipeline.rep.target.governance]\nauto_create_schemas = true\n\n\
                 {silver}[policy]\nversion = 1\ndefault_agent_effect = \"allow\"\n",
                db.display(),
            ),
        );
        root.join("rocky.toml")
    }

    /// Narrow the transformation pipeline's glob to `marts/`, and add `extra`
    /// files and a `run` deny on layer gold for table `t00` (#3237). The deny
    /// names `t00` so it covers no seed: a seed the older gate refuses would
    /// hide the check under test.
    #[cfg(feature = "duckdb")]
    async fn narrowed_replication_project(
        root: &Path,
        gold_rule: bool,
        extra: &[(&str, &str)],
    ) -> PathBuf {
        let config = replication_project(root, true).await;
        std::fs::create_dir_all(root.join("models/marts")).unwrap();
        for file in ["orders.sql", "orders.toml"] {
            std::fs::rename(
                root.join("models").join(file),
                root.join("models/marts").join(file),
            )
            .unwrap();
        }
        for (rel, body) in extra {
            let path = root.join(rel);
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(path, body).unwrap();
        }
        let mut text = std::fs::read_to_string(&config).unwrap().replace(
            "type = \"transformation\"\n",
            "type = \"transformation\"\nmodels = \"models/mart*/**\"\n",
        );
        if gold_rule {
            text.push_str(
                "\n[[policy.rules]]\nprincipal = \"agent\"\ncapability = \"run\"\n\
                 scope = { models = [\"t00\"], layer = \"gold\" }\neffect = \"deny\"\n",
            );
        }
        std::fs::write(&config, text).unwrap();
        config
    }

    #[cfg(feature = "duckdb")]
    #[tokio::test]
    async fn the_replication_gate_reads_a_model_the_glob_does_not_select() {
        let dir = tempfile::tempdir().unwrap();
        let config = narrowed_replication_project(
            dir.path(),
            true,
            &[
                ("models/raw/t00.sql", "SELECT 1 AS id\n"),
                (
                    "models/raw/t00.toml",
                    "[strategy]\ntype = \"full_refresh\"\n\n[target]\ncatalog = \"warehouse\"\n\
                     schema = \"raw\"\ntable = \"t00\"\n\n[tags]\nlayer = \"gold\"\n",
                ),
            ],
        )
        .await;
        run_dag_as_agent(&config).await.expect_err("must refuse");
        let written = tables_written(dir.path()).await;
        assert!(!written.contains(&"t00".to_string()), "{written:?}");
    }

    #[cfg(feature = "duckdb")]
    #[tokio::test]
    async fn a_broken_file_outside_the_glob_refuses_before_any_write() {
        let broken = [
            ("models/raw/wip.sql", "SELECT 1\n"),
            ("models/raw/wip.toml", "not toml ["),
        ];
        let dir = tempfile::tempdir().unwrap();
        let config = narrowed_replication_project(dir.path(), true, &broken).await;
        let err = run_dag_as_agent(&config).await.expect_err("must refuse");
        let msg = format!("{err:#}");
        assert!(msg.contains("model attributes"), "{msg}");
        assert_eq!(tables_written(dir.path()).await, Vec::<String>::new());

        // With no rule that reads attributes, the run goes ahead.
        let dir = tempfile::tempdir().unwrap();
        let config = narrowed_replication_project(dir.path(), false, &broken).await;
        run_dag_as_agent(&config).await.expect("run --dag");
        assert_eq!(
            tables_written(dir.path()).await,
            ["countries", "orders", "t00"]
        );
    }

    /// The early check itself: a graph with a seed also meets the older table
    /// gate, which would hide this one.
    #[cfg(feature = "duckdb")]
    #[tokio::test]
    async fn an_unreadable_directory_refuses_a_freeze_scoped_by_attributes() {
        for (scope, refused) in [("layer=gold", true), ("model=t00", false)] {
            let dir = tempfile::tempdir().unwrap();
            let config = narrowed_replication_project(
                dir.path(),
                false,
                &[
                    ("models/raw/wip.sql", "SELECT 1\n"),
                    ("models/raw/wip.toml", "not toml ["),
                ],
            )
            .await;
            let state = dir.path().join("state.redb");
            freeze(&state, scope);
            let outcome = super::refuse_unreadable_models(
                &agent(),
                &rocky_core::config::load_rocky_config(&config).unwrap(),
                &config,
                &state,
                "dag-test",
                "rep",
                &Default::default(),
            )
            .await;
            assert_eq!(outcome.is_err(), refused, "{scope}: {outcome:?}");
        }
    }

    #[cfg(feature = "duckdb")]
    async fn run_dag_as_agent(config: &Path) -> anyhow::Result<()> {
        crate::commands::run_dag_exec::run_with_dag_and_contracts(
            config,
            std::sync::Arc::new(
                rocky_core::config::load_rocky_config_fingerprinted(config).unwrap(),
            ),
            &config.with_file_name("state.redb"),
            false,
            &crate::commands::run::PartitionRunOptions::default(),
            &crate::commands::run::SkipRunOptions::default(),
            None,
            None,
            &PrincipalRef::unnamed(),
            None,
            &rocky_core::run_vars::RunVars::new(),
            Some(&agent()),
        )
        .await
    }

    #[cfg(feature = "duckdb")]
    async fn tables_written(root: &Path) -> Vec<String> {
        use rocky_core::traits::WarehouseAdapter;

        let warehouse =
            rocky_duckdb::adapter::DuckDbWarehouseAdapter::open(&root.join("warehouse.duckdb"))
                .unwrap();
        let rows = warehouse
            .execute_query(
                "SELECT table_name FROM information_schema.tables \
                 WHERE table_schema <> 'raw__acme' ORDER BY 1",
            )
            .await
            .unwrap();
        rows.rows
            .iter()
            .map(|row| row[0].as_str().unwrap().to_string())
            .collect()
    }

    /// The replication gate inside a `--dag` sub-run compiles the models with
    /// the seed names, so a model that depends on a seed does not fail it.
    #[cfg(feature = "duckdb")]
    #[tokio::test]
    async fn the_dag_replication_gate_knows_the_seeds() {
        let dir = tempfile::tempdir().unwrap();
        let config = replication_project(dir.path(), true).await;
        run_dag_as_agent(&config).await.expect("run --dag");
        assert_eq!(
            tables_written(dir.path()).await,
            ["countries", "orders", "t00"]
        );
    }

    /// The replication gate reads the config's models directory. A broken file
    /// there refuses the run before the seed is written.
    #[cfg(feature = "duckdb")]
    #[tokio::test]
    async fn a_broken_replication_models_file_refuses_before_any_write() {
        let dir = tempfile::tempdir().unwrap();
        let config = replication_project(dir.path(), false).await;
        std::fs::create_dir_all(dir.path().join("models")).unwrap();
        std::fs::write(dir.path().join("models/wip.sql"), "SELECT 1\n").unwrap();
        std::fs::write(dir.path().join("models/wip.toml"), "not toml [").unwrap();
        let err = run_dag_as_agent(&config).await.expect_err("must refuse");
        let msg = format!("{err:#}");
        assert!(msg.contains("model attributes"), "{msg}");
        assert_eq!(tables_written(dir.path()).await, Vec::<String>::new());
    }
}
