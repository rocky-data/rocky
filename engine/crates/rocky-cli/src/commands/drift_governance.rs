//! Run-loop governance for auto-applying additive source drift.
//!
//! Default-off. When `[resilience] auto_apply_additive_drift = true` **and** a
//! `[policy]` rule grants the `schema_change.additive` capability for a
//! table's scope, the replication run loop may migrate a target on its own
//! authority — but only for a *provably additive* change. Every drift
//! mutation the run would otherwise apply unconditionally is first routed
//! through [`DriftGovernor::govern`], which:
//!
//! 1. converts the detected [`DriftResult`] to typed breaking-change findings,
//! 2. classifies them and asks [`rocky_core::auto_apply::is_auto_apply_eligible`]
//!    whether the change is provably additive, contract-clean, and
//!    policy-allowed,
//! 3. records a custody entry either way, and
//! 4. returns [`GovernDecision::Apply`] (proceed with the mutation) or
//!    [`GovernDecision::Refuse`] (do **not** mutate — the run surfaces a
//!    require-review failure for that table).
//!
//! After the run, [`finalize_drift_verify_after`] runs the post-apply
//! `verify_after` gate over every table that was auto-migrated: it reads the
//! run's recorded check outcomes and halts (recording a `deny` custody row) if
//! a required check failed or did not run. There is no rollback substrate on a
//! plain warehouse target, so a failed verification is halt-only — the
//! migration has already landed and stays until a human reverts it.

use anyhow::{Result, bail};
use std::sync::Arc;
use tracing::warn;

use rocky_core::auto_apply::{self, RefuseReason};
use rocky_core::breaking_change::BreakingFinding;
use rocky_core::config::{
    PolicyCapability, PolicyConfig, PolicyEffect, PolicyPrincipal, PrincipalRef, RockyConfig,
};
use rocky_core::policy::{self, ModelAttributes};
use rocky_core::state::{AutoApplyCustody, PolicyDecisionRecord, StateStore};
use rocky_core::state_sync::DecisionRowLog;
use rocky_ir::DriftResult;

/// The wire spelling of a change-classification capability, for custody rows.
fn capability_wire(cap: PolicyCapability) -> &'static str {
    match cap {
        PolicyCapability::SchemaChangeAdditive => "schema_change.additive",
        PolicyCapability::SchemaChangeBreaking => "schema_change.breaking",
        PolicyCapability::ValueChange => "value_change",
        _ => "apply",
    }
}

/// The outcome of governing one detected drift.
pub(crate) enum GovernDecision {
    /// Provably additive + policy-allowed — the caller proceeds with the
    /// mutation exactly as the ungoverned path would.
    Apply,
    /// Not eligible — the caller must **not** mutate. The string is an
    /// operator-facing reason; the run surfaces it as a require-review failure.
    Refuse(String),
}

/// Per-table governor for additive-drift auto-apply, built once per table when
/// the opt-in is set. Carries the policy verdict for `schema_change.additive`
/// on that table's scope so [`Self::govern`] can combine it with the actual
/// detected drift.
///
/// Present on a [`TableTask`](super::run) whenever the config opt-in is on,
/// with or without a `[policy]` block (without one, it governs fail-closed as
/// `require_review`; see [`Self::build`]). With the opt-in off it is absent, and
/// the drift path is untouched and byte-identical to today.
#[derive(Debug, Clone)]
pub(crate) struct DriftGovernor {
    run_id: String,
    /// The *static* policy effect resolved at build time. [`Self::govern`]
    /// tightens it with the ledger-derived breakers (active freezes, autonomy
    /// budget burn) before deciding — the same
    /// [`policy::autonomy_degradation`] step the shared apply seam runs.
    effect: PolicyEffect,
    matched_rule: Option<usize>,
    policy_reason: String,
    verify_after: Vec<String>,
    contracted: bool,
    /// The `[policy]` block, kept so `govern` can project the winning rule's
    /// autonomy budget over the decision ledger. `None` when the governor was
    /// built in the no-`[policy]` fail-closed posture (nothing is granted, so
    /// there is no budget to project).
    policy: Option<PolicyConfig>,
    /// The attributes the static decision was evaluated against — reused for
    /// the dynamic breakers so freeze scope selectors match the same identity
    /// the `[policy]` scope matched.
    attrs: ModelAttributes,
    /// Whether the decision ledger this run opened is authoritative. `false`
    /// when the local store was bootstrapped fresh for a forward-incompatible
    /// schema (`on_schema_mismatch = recreate`) or an authoritative remote
    /// state download failed — in either case an active freeze or an exhausted
    /// budget recorded elsewhere is invisible, so auto-apply must refuse
    /// (fail-closed) rather than proceed with no memory of it.
    ledger_authoritative: bool,
    /// The durable freeze-marker set projected at run entry, OR-ed into the
    /// dynamic freeze breaker beside the ledger projection — a marker-only
    /// freeze (its ledger row erased by a concurrent state upload) must refuse
    /// auto-apply too. This is the run-entry snapshot; per-`govern` refreshes
    /// would be one LIST per drifted table, so mid-run freezes are instead
    /// caught by the run's freeze fence at the documented boundaries.
    marker_freezes: Vec<rocky_core::freeze_marker::ActiveMarkerFreeze>,
    /// Who is running (RV4-P1), stamped on every custody row this governor
    /// writes. The rows are still evaluated as the `agent` class.
    actor: PrincipalRef,
    /// Receives each custody row once the ledger holds it, so a dropped
    /// `--watch` run can publish it without reading the ledger (#2998).
    row_log: DecisionRowLog,
}

impl DriftGovernor {
    /// Share `row_log` with the run's state session.
    pub(crate) fn with_row_log(mut self, row_log: DecisionRowLog) -> Self {
        self.row_log = row_log;
        self
    }

    /// Build the governor for one table, or `None` when auto-apply is not
    /// enabled for this run (`[resilience] auto_apply_additive_drift` is off).
    ///
    /// With the flag on and no `[policy]` block this still returns `Some`,
    /// governing as `require_review`, so every drift is refused. Returning
    /// `None` there would let the drift path apply changes ungoverned.
    ///
    /// A replication (bronze) target is not a compiled model, so it is
    /// evaluated against a bare-named [`ModelAttributes`] — the policy scope
    /// matches on the table name, tags/classifications/layer are empty, and
    /// the blast radius is uncomputable (a `max_downstreams` ceiling therefore
    /// fails closed inside the evaluator). `contracted` is `false`: the
    /// bronze layer sits behind no contract.
    /// `ledger_authoritative` is `false` when the state store this run opened
    /// cannot be trusted to carry prior freeze/budget history (recreated for a
    /// forward-incompatible schema, or an authoritative remote download
    /// failed); [`Self::govern`] then refuses every auto-apply (fail-closed).
    pub(crate) fn build(
        cfg: &RockyConfig,
        run_id: &str,
        model_name: &str,
        ledger_authoritative: bool,
        marker_freezes: &[rocky_core::freeze_marker::ActiveMarkerFreeze],
        actor: &PrincipalRef,
    ) -> Option<Self> {
        if !cfg.resilience.auto_apply_additive_drift {
            return None;
        }
        // The opt-in is on. A missing `[policy]` block grants nothing — but it
        // must NOT disable governance, or the pre-existing drift path would
        // mutate UNGOVERNED (fail-open: a breaking retype would silently apply).
        // Govern with a no-grant, fail-closed posture instead: the effect is
        // `require_review`, so `is_auto_apply_eligible` refuses every drift until
        // a `[policy]` block grants `schema_change.additive` — through a matching
        // rule, or through `default_agent_effect = "allow"`, since the gate
        // evaluates as `PolicyPrincipal::Agent` below and an unmatched agent gets
        // that default.
        let attrs = ModelAttributes {
            name: model_name.to_string(),
            ..Default::default()
        };
        let Some(policy) = cfg.policy.as_ref() else {
            return Some(Self {
                run_id: run_id.to_string(),
                effect: PolicyEffect::RequireReview,
                matched_rule: None,
                policy_reason:
                    "auto-apply is enabled but no [policy] block grants schema_change.additive"
                        .to_string(),
                verify_after: Vec::new(),
                contracted: false,
                policy: None,
                attrs,
                ledger_authoritative,
                marker_freezes: marker_freezes.to_vec(),
                actor: actor.clone(),
                row_log: DecisionRowLog::default(),
            });
        };
        let decision = policy::evaluate(
            policy,
            PolicyPrincipal::Agent,
            PolicyCapability::SchemaChangeAdditive,
            &attrs,
        );
        let verify_after = decision
            .matched_rule
            .and_then(|i| policy.rules.get(i))
            .map(|r| {
                r.verify_after
                    .iter()
                    .map(|v| v.expose().to_string())
                    .collect()
            })
            .unwrap_or_default();
        Some(Self {
            run_id: run_id.to_string(),
            effect: decision.effect,
            matched_rule: decision.matched_rule,
            policy_reason: decision.reason,
            verify_after,
            contracted: false,
            policy: Some(policy.clone()),
            attrs,
            ledger_authoritative,
            marker_freezes: marker_freezes.to_vec(),
            actor: actor.clone(),
            row_log: DecisionRowLog::default(),
        })
    }

    /// Govern one detected drift: classify, decide, and record custody.
    ///
    /// `model` is the fully-qualified target name the custody row is attributed
    /// to. The static build-time effect is first tightened by the dynamic
    /// ledger breakers — an active `rocky policy freeze` matching the agent
    /// principal forces `deny`, an exhausted autonomy budget degrades `allow`
    /// to `require_review` — exactly as the shared apply seam does after
    /// `policy::evaluate`. The ledger snapshot is taken per govern call,
    /// before this decision's own row is written. Fail-closed: an unreadable
    /// ledger degrades the effect to at least `require_review` (a possibly
    /// active freeze must never be silently invisible), and anything not
    /// provably additive+allowed is a [`GovernDecision::Refuse`].
    ///
    /// Writes exactly one **plain** decision row (empty `verify_after`,
    /// `rule_id` = the winning rule) under `autoapply:<run_id>`, mirroring the
    /// apply seam's row shape so [`policy::budget_failures_in_window`] can
    /// pair it with the post-run verification row
    /// [`finalize_drift_verify_after`] files under the *same* plan id — the
    /// pairing that lets repeated auto-heal verification failures burn the
    /// granting rule's autonomy budget.
    pub(crate) async fn govern(
        &self,
        drift: &DriftResult,
        model: &str,
        state: &Arc<StateStore>,
    ) -> GovernDecision {
        // Dynamic tightening over the prior decision ledger (freeze → deny,
        // exhausted budget → require_review). Monotone: never widens the
        // static effect.
        let (effect, degrade_suffix): (PolicyEffect, Option<String>) = if !self.ledger_authoritative
        {
            // The store this run opened cannot be trusted to carry prior
            // freeze/budget history (recreated for a forward-incompatible
            // schema, or an authoritative remote download failed). An active
            // freeze or exhausted budget recorded elsewhere would be invisible,
            // so refuse auto-apply outright — `require_review` makes
            // `is_auto_apply_eligible` refuse.
            (
                tighten_to_require_review(self.effect),
                Some(
                    "policy ledger non-authoritative (recreated for a forward-incompatible \
                     schema, or an authoritative remote state download failed) — auto-apply \
                     refused (fail-closed)"
                        .to_string(),
                ),
            )
        } else {
            // Read the prior decision ledger on the blocking pool — this runs
            // on the concurrent per-table drift path, so the redb read must not
            // stall the tokio worker.
            let store = Arc::clone(state);
            let ledger = tokio::task::spawn_blocking(move || store.list_policy_decisions()).await;
            match ledger {
                Ok(Ok(prior)) => match &self.policy {
                    Some(policy) => {
                        let (effect, degradation) = policy::autonomy_degradation(
                            self.effect,
                            self.matched_rule,
                            policy,
                            PolicyPrincipal::Agent,
                            &self.attrs,
                            &prior,
                            &self.marker_freezes,
                            chrono::Utc::now(),
                        );
                        (effect, degradation.reason_suffix())
                    }
                    // No [policy] block: the static posture is already the
                    // fail-closed require-review floor and grants nothing, so
                    // there is no budget (or enforceable freeze) to project.
                    None => (self.effect, None),
                },
                // Fail-closed: with the ledger unreadable, a possibly-active
                // freeze is invisible — never proceed on the static allow.
                Ok(Err(e)) => (
                    tighten_to_require_review(self.effect),
                    Some(format!(
                        "policy ledger unreadable ({e}) — freeze/budget state unverifiable, \
                         degraded to require_review (fail-closed)"
                    )),
                ),
                // The blocking read task itself failed (panic / cancellation);
                // treat the ledger as unverifiable, same fail-closed posture.
                Err(e) => (
                    tighten_to_require_review(self.effect),
                    Some(format!(
                        "policy ledger read task failed ({e}) — freeze/budget state \
                         unverifiable, degraded to require_review (fail-closed)"
                    )),
                ),
            }
        };

        let findings = auto_apply::drift_findings(drift, model);
        let refs: Vec<&BreakingFinding> = findings.iter().collect();
        let classification = policy::classify_model_findings(&refs);
        let verdict =
            auto_apply::is_auto_apply_eligible(&findings, classification, effect, self.contracted);
        let applied = verdict.is_apply();
        let summary = auto_apply::drift_summary(drift);

        let (row_effect, mut reason) = if applied {
            let mut reason = format!(
                "auto-applied additive drift on '{model}' ({summary}); {}",
                self.policy_reason
            );
            if !self.verify_after.is_empty() {
                reason.push_str(&format!(
                    "; verify_after due post-run: [{}]",
                    self.verify_after.join(", ")
                ));
            }
            (PolicyEffect::Allow, reason)
        } else {
            let detail = verdict
                .refuse_reason()
                .map(RefuseReason::to_string)
                .unwrap_or_default();
            // The recorded effect for a refusal is the MOST RESTRICTIVE of the
            // eligibility-derived effect and the tightened policy effect. The
            // eligibility gate can trip on a non-policy reason first (e.g.
            // `NotAdditive`), but a freeze that resolved the tightened policy
            // to `deny` must still record `deny` — otherwise a hard freeze on
            // non-additive drift would be logged as a mere `require_review`.
            let eligibility_effect = match verdict.refuse_reason() {
                Some(RefuseReason::PolicyNotAllow(PolicyEffect::Deny)) => PolicyEffect::Deny,
                _ => PolicyEffect::RequireReview,
            };
            let row_effect =
                if policy::effect_rank(effect) >= policy::effect_rank(eligibility_effect) {
                    effect
                } else {
                    eligibility_effect
                };
            (
                row_effect,
                format!("auto-apply of drift on '{model}' refused: {detail} ({summary})"),
            )
        };
        if let Some(suffix) = &degrade_suffix {
            reason.push_str("; ");
            reason.push_str(suffix);
        }
        // Stored in the `${NAME}` form, as `finalize_drift_verify_after` stores
        // its row: the reason quotes the rule's `verify_after` check names and
        // the policy's own reason, and `rocky audit` reads this row without
        // loading the config, so it cannot render it later (#1919).
        let reason = rocky_core::secret_registry::render_placeholders(&reason);

        let record = PolicyDecisionRecord {
            approval: None,
            seq: 0,
            keys_recorded: false,
            fail_closed: false,
            models: Vec::new(),
            timestamp: chrono::Utc::now(),
            plan_id: decision_plan_id(&self.run_id),
            principal: PolicyPrincipal::Agent,
            capability: PolicyCapability::SchemaChangeAdditive,
            model: model.to_string(),
            effect: row_effect,
            rule_id: self.matched_rule,
            reason: reason.clone(),
            // A PLAIN evaluation row — the required post-run checks ride on
            // the verification outcome row `finalize_drift_verify_after`
            // files under the same plan id. Keeping this row plain is what
            // lets `budget_failures_in_window` attribute a later verification
            // failure to `rule_id` (its attribution leg only matches rows
            // with an empty `verify_after`).
            verify_after: Vec::new(),
            auto_apply: Some(AutoApplyCustody {
                drift_summary: summary,
                classification: capability_wire(classification).to_string(),
                applied,
                // No rollback substrate on a plain warehouse target — a failed
                // verification is halt-only. A content-addressed / Iceberg
                // target would capture a snapshot pointer here (see
                // `revert_pointer_for`); that path is object-store-only and not
                // reachable on this drive.
                revert_pointer: revert_pointer_for(),
            }),
            principal_ref: Some(self.actor.clone()),
        };
        // Persist the custody row on the blocking pool. `row_persisted` gates
        // the fail-closed decision below: a panicking write task counts as
        // not-persisted, same as a returned error.
        let store = Arc::clone(state);
        let row_log = Arc::clone(&self.row_log);
        // Log the row on the blocking thread: the run future can be dropped
        // while this task is awaited, and the commit still lands.
        let write_outcome = tokio::task::spawn_blocking(move || {
            let written = store.record_policy_decision(&record);
            if written.is_ok() {
                row_log
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .push(record);
            }
            written
        })
        .await;
        let row_persisted = matches!(write_outcome, Ok(Ok(_)));
        match &write_outcome {
            Ok(Ok(_)) => {}
            Ok(Err(e)) => warn!(
                target: "rocky::policy",
                error = %e,
                model,
                "failed to record auto-apply custody entry"
            ),
            Err(e) => warn!(
                target: "rocky::policy",
                error = %e,
                model,
                "auto-apply custody write task failed"
            ),
        }

        govern_outcome(applied, row_persisted, model, reason)
    }
}

/// Decide the govern outcome from the applied verdict and whether the custody
/// row persisted.
///
/// Fail-closed on a lost custody row (D7): the plain decision row carries the
/// authorization + budget-attribution state, so an *applied* mutation whose row
/// failed to persist is REFUSED — a later verification failure could never pair
/// with a missing row to burn the granting rule's budget, and no mutation may
/// stand without a durable custody record. A refused drift mutated nothing, so
/// a lost refusal row is best-effort and keeps the original refusal reason.
fn govern_outcome(
    applied: bool,
    row_persisted: bool,
    model: &str,
    refuse_reason: String,
) -> GovernDecision {
    if applied && !row_persisted {
        return GovernDecision::Refuse(format!(
            "auto-apply refused for '{model}': the mutation was authorized but its \
             policy-decision row failed to persist. Refusing rather than mutating without a \
             durable custody record that a later verification failure can account against the \
             granting rule's autonomy budget."
        ));
    }
    if applied {
        GovernDecision::Apply
    } else {
        GovernDecision::Refuse(refuse_reason)
    }
}

/// Whether an auto-heal verification outcome must halt the run.
///
/// Fail-closed (C): the run halts when the verification FAILED **or** when the
/// verification-custody row could not be persisted (`!persisted`) — even on the
/// passing path, an applied mutation with no durable proof of verification must
/// not report success.
fn verify_outcome_halts(passed: bool, persisted: bool) -> bool {
    !persisted || !passed
}

/// Tighten `effect` to at least `require_review` — the fail-closed floor for
/// an unreadable ledger. Never softens a `deny`.
fn tighten_to_require_review(effect: PolicyEffect) -> PolicyEffect {
    match effect {
        PolicyEffect::Allow => PolicyEffect::RequireReview,
        PolicyEffect::RequireReview | PolicyEffect::Deny => effect,
    }
}

/// The revert pointer captured before an auto-applied migration, when a
/// rollback substrate exists.
///
/// A content-addressed / Iceberg target would return the current snapshot
/// pointer so a failed `verify_after` could restore it with a metadata-only
/// pointer swap. The replication drift path mutates a plain warehouse table
/// (`ALTER TABLE ADD COLUMN`) with no such substrate, so this is always
/// `None` here and a failed verification is halt-only. Kept as a seam so the
/// substrate-present path can fill it in without reshaping the custody record.
fn revert_pointer_for() -> Option<String> {
    None
}

/// The `plan_id` under which this run's auto-apply rows are filed — both the
/// plain decision rows `govern` writes and the post-run verification rows
/// [`finalize_drift_verify_after`] writes. Sharing one plan id is what lets
/// [`policy::budget_failures_in_window`] pair a verification failure (a
/// `deny` row with a non-empty `verify_after`) with the plain decision row
/// carrying the granting `rule_id`, so repeated auto-heal verification
/// failures burn that rule's autonomy budget. The two row shapes stay
/// distinguishable by `verify_after` (empty = decision, non-empty =
/// verification outcome).
/// Whether any rule in `policy` demands `verify_after` checks. When none does,
/// every heal resolves to an empty required set, so there is nothing to verify.
fn policy_demands_verification(policy: Option<&PolicyConfig>) -> bool {
    policy.is_some_and(|p| p.rules.iter().any(|r| !r.verify_after.is_empty()))
}

pub(crate) fn decision_plan_id(run_id: &str) -> String {
    format!("autoapply:{run_id}")
}

/// The decision rows run `run_id` filed for its auto-applied drift: the plain
/// apply rows and the `verify_after` outcome rows. A budget burn needs both
/// (`budget_failures_in_window`), so they travel together (#2943).
///
/// Empty, with a warning, when the ledger cannot be listed.
pub(crate) fn drift_custody_rows(
    store: Option<&StateStore>,
    run_id: &str,
) -> Vec<PolicyDecisionRecord> {
    let Some(store) = store else {
        return Vec::new();
    };
    let plan_id = decision_plan_id(run_id);
    match store.list_policy_decisions() {
        Ok(rows) => rows.into_iter().filter(|d| d.plan_id == plan_id).collect(),
        Err(error) => {
            warn!(
                target: "rocky::policy",
                error = %error,
                "could not read the run's auto-apply custody rows to publish them"
            );
            Vec::new()
        }
    }
}

/// Run the post-apply `verify_after` gate over every table this run
/// auto-migrated.
///
/// Reads the run's recorded [`check_outcomes`](rocky_core::state::RunRecord)
/// — the same pass/fail the two-step `rocky apply` gate reads — and, for each
/// applied auto-heal whose granting rule requires named checks (`policy`
/// resolves `rule_id` → the rule's `verify_after` list), confirms every
/// required check ran and passed. Duplicate check names (a per-table check
/// emitted once per table) are AND-aggregated, so a required check passes only
/// if every occurrence passed. Records an `allow`/`deny` verification custody
/// row per table — under the **same** `autoapply:<run_id>` plan id as the
/// decision rows, so a failure burns the granting rule's autonomy budget (see
/// [`decision_plan_id`]) — and returns `Err` (halting the run) when any
/// required check failed or was absent. The migration already landed and,
/// with no rollback substrate, stays in place until a human reverts it.
///
/// A no-op when nothing was auto-applied or no granting rule demanded checks.
/// Fail-closed when the ledger cannot be read (no store, or a list error)
/// while some policy rule demands `verify_after` checks.
pub(crate) fn finalize_drift_verify_after(
    store: Option<&StateStore>,
    run_id: &str,
    policy: Option<&PolicyConfig>,
    actor: &PrincipalRef,
) -> Result<()> {
    // Fail closed when the ledger cannot be read: an auto-applied heal may be
    // waiting for its checks. The only exception is a policy where no rule
    // demands `verify_after` checks — then there is provably nothing to verify.
    let demands_checks = policy_demands_verification(policy);
    let Some(store) = store else {
        if !demands_checks {
            return Ok(());
        }
        bail!(
            "verify_after gate cannot run: no state store is open, so the auto-applied drift \
             decisions it must verify cannot be read (fail-closed)"
        );
    };
    let decisions = match store.list_policy_decisions() {
        Ok(decisions) => decisions,
        Err(_) if !demands_checks => return Ok(()),
        Err(e) => bail!(
            "verify_after gate cannot run: the policy-decision ledger is unreadable ({e}), so \
             the auto-applied drift decisions it must verify cannot be read (fail-closed)"
        ),
    };
    let decision_plan = decision_plan_id(run_id);
    // Applied decision rows are PLAIN (empty verify_after); the non-empty
    // filter excludes verification-outcome rows a partial earlier finalize
    // may have written under the same plan id.
    let healed: Vec<&PolicyDecisionRecord> = decisions
        .iter()
        .filter(|d| {
            d.plan_id == decision_plan
                && d.auto_apply.as_ref().is_some_and(|a| a.applied)
                && d.verify_after.is_empty()
        })
        .collect();
    if healed.is_empty() {
        return Ok(());
    }

    // This run's recorded check outcomes. A run recorded under this id must
    // exist (the finalizer runs after `record_run`); an absent run leaves the
    // list empty ⇒ every required check reads as "absent" ⇒ fail closed.
    let outcomes: Vec<rocky_core::state::CheckOutcome> = match store.get_run(run_id) {
        Ok(Some(record)) => record.check_outcomes,
        _ => Vec::new(),
    };

    let mut halted: Vec<String> = Vec::new();
    for d in healed {
        // The checks the granting rule requires, resolved from the plain
        // decision row's `rule_id`. No rule / no policy / no checks ⇒ this
        // heal carries no post-run gate.
        let required: Vec<String> = match (d.rule_id, policy) {
            (Some(idx), Some(policy)) => policy
                .rules
                .get(idx)
                .map(|r| {
                    r.verify_after
                        .iter()
                        .map(|v| v.expose().to_string())
                        .collect()
                })
                .unwrap_or_default(),
            _ => Vec::new(),
        };
        if required.is_empty() {
            continue;
        }
        // Fail closed on a check that did not run, failed, or ran and measured
        // nothing — through the same implementation the two-step `rocky apply`
        // gate calls, so the two cannot answer "confirmed" differently.
        let failures = rocky_core::state::unverified_required_checks(&outcomes, &required);
        let passed = failures.is_empty();
        // Stored in the `${NAME}` form: `rocky audit` reads this row without
        // loading the config, so it cannot render it later (#1919).
        let render = rocky_core::secret_registry::render_placeholders;
        let reason = render(&if passed {
            format!(
                "verify_after passed for auto-applied drift on '{}': [{}]",
                d.model,
                required.join(", ")
            )
        } else {
            format!(
                "verify_after FAILED for auto-applied drift on '{}': {}. No rollback substrate — \
                 the migration stands; halt-only.",
                d.model,
                failures.join("; ")
            )
        });
        // Filed under the SAME plan id as the decision row (see
        // `decision_plan_id`): a `deny` outcome here + the plain decision row
        // carrying `rule_id` is exactly the pair
        // `budget_failures_in_window` counts against the granting rule.
        let record = PolicyDecisionRecord {
            approval: None,
            seq: 0,
            keys_recorded: false,
            fail_closed: false,
            models: Vec::new(),
            timestamp: chrono::Utc::now(),
            plan_id: decision_plan.clone(),
            principal: PolicyPrincipal::Agent,
            capability: PolicyCapability::SchemaChangeAdditive,
            model: d.model.clone(),
            effect: if passed {
                PolicyEffect::Allow
            } else {
                PolicyEffect::Deny
            },
            // Keep the granting rule on the outcome row for the audit trail;
            // budget attribution reads the plain decision row, never this one.
            rule_id: d.rule_id,
            reason: reason.clone(),
            verify_after: required.iter().map(|n| render(n)).collect(),
            auto_apply: d.auto_apply.clone(),
            principal_ref: Some(actor.clone()),
        };
        // Persist the verification-custody row. Fail-closed (C): the row is the
        // durable record that an auto-applied mutation was verified; if its
        // append fails — even on the PASSING path — the mutation stands with no
        // durable proof, so the run must HALT rather than report success.
        let persist_err = store.record_policy_decision(&record).err();
        if let Some(e) = &persist_err {
            warn!(
                target: "rocky::policy",
                error = %e,
                model = %d.model,
                "failed to record verify_after custody entry — halting (fail-closed)"
            );
        }
        if verify_outcome_halts(passed, persist_err.is_none()) {
            if let Some(e) = &persist_err {
                halted.push(format!(
                    "verify_after custody row for '{}' failed to persist ({e}) — no durable proof \
                     of verification; halt-only",
                    d.model
                ));
            } else {
                warn!(
                    target: "rocky::policy",
                    model = %d.model,
                    failures = %render(&failures.join("; ")),
                    "verify_after post-apply gate FAILED for auto-applied drift"
                );
                halted.push(reason);
            }
        }
    }

    if !halted.is_empty() {
        bail!(
            "verify_after gate FAILED after auto-applying additive drift: {}. The migration(s) \
             already landed and remain in place (no rollback substrate on this backend); revert \
             manually. The failure is recorded in the policy-decision ledger.",
            halted.join("; ")
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use rocky_core::config::ResilienceConfig;
    use rocky_core::state::CheckOutcome;

    fn temp_store() -> (StateStore, tempfile::TempDir) {
        let dir = tempfile::TempDir::new().unwrap();
        let store = StateStore::open(&dir.path().join("state.redb")).unwrap();
        (store, dir)
    }

    /// A config with the auto-apply opt-in ON and no `[policy]` block — the
    /// exact shape the fail-open regression guards.
    fn cfg_opt_in_no_policy() -> RockyConfig {
        RockyConfig {
            residency: None,
            connectors: Default::default(),
            contracts: Default::default(),
            state: Default::default(),
            adapters: Default::default(),
            pipelines: Default::default(),
            hooks: Default::default(),
            cost: Default::default(),
            budget: Default::default(),
            product_budget: Default::default(),
            schema_evolution: Default::default(),
            retry: None,
            portability: Default::default(),
            lint: Default::default(),
            cache: Default::default(),
            mask: Default::default(),
            classifications: Default::default(),
            roles: Default::default(),
            ai: Default::default(),
            branch: Default::default(),
            freshness: Default::default(),
            imports: Default::default(),
            run: Default::default(),
            selectors: Default::default(),
            reuse: Default::default(),
            gc: Default::default(),
            policy: None,
            fulfill: Default::default(),
            resilience: ResilienceConfig {
                auto_apply_additive_drift: true,
                ..Default::default()
            },
            schedule: Default::default(),
        }
    }

    #[test]
    fn opt_in_without_policy_governs_fail_closed_not_open() {
        // Codex red-team regression (fail-OPEN → fail-CLOSED): with the opt-in
        // ON but NO `[policy]` block, `build` must still return a governor with
        // a no-grant, require-review posture — never `None`. Returning `None`
        // skipped governance entirely and let the pre-existing drift path mutate
        // a breaking change ungoverned. Pre-fix, `build` returned `None` and the
        // `.expect` below panics; post-fix it governs and refuses.
        let cfg = cfg_opt_in_no_policy();
        let gov = DriftGovernor::build(
            &cfg,
            "run-x",
            "wh.raw.orders",
            true,
            &[],
            &PrincipalRef::unnamed(),
        )
        .expect("opt-in on ⇒ a governor must exist even without a [policy] block");
        assert_eq!(
            gov.effect,
            PolicyEffect::RequireReview,
            "no [policy] grant ⇒ every drift is refused to require-review"
        );
    }

    fn tref() -> rocky_ir::TableRef {
        rocky_ir::TableRef {
            catalog: "wh".to_string(),
            schema: "raw".to_string(),
            table: "orders".to_string(),
        }
    }

    fn additive_add_drift() -> DriftResult {
        DriftResult {
            table: tref(),
            drifted_columns: Vec::new(),
            action: rocky_ir::DriftAction::Ignore,
            added_columns: vec![rocky_ir::ColumnInfo {
                name: "email".to_string(),
                data_type: "VARCHAR".to_string(),
                nullable: true,
            }],
            grace_period_columns: Vec::new(),
            columns_to_drop: Vec::new(),
        }
    }

    fn breaking_retype_drift() -> DriftResult {
        DriftResult {
            table: tref(),
            drifted_columns: vec![rocky_ir::DriftedColumn {
                name: "amount".to_string(),
                source_type: "VARCHAR".to_string(),
                target_type: "INT".to_string(),
            }],
            action: rocky_ir::DriftAction::DropAndRecreate,
            added_columns: Vec::new(),
            grace_period_columns: Vec::new(),
            columns_to_drop: Vec::new(),
        }
    }

    #[tokio::test]
    async fn no_policy_governor_refuses_every_drift_at_the_run_loop() {
        // Re-red-team Q5: prove the full fail-closed property end-to-end, not
        // just that `build` returns a governor. With the opt-in on and no
        // [policy] block, `govern` must REFUSE every drift the run loop would
        // otherwise apply — a breaking retype AND a plain additive add (no
        // grant ⇒ nothing auto-applies) — recording a require-review custody
        // row and never authorising a mutation.
        let cfg = cfg_opt_in_no_policy();
        let gov = DriftGovernor::build(
            &cfg,
            "run-x",
            "wh.raw.orders",
            true,
            &[],
            &PrincipalRef::unnamed(),
        )
        .expect("governor present");
        let (store, _d) = temp_store();
        let state = Arc::new(store);

        // A breaking retype is refused (fails the additive proof first).
        let d = gov
            .govern(&breaking_retype_drift(), "wh.raw.orders", &state)
            .await;
        assert!(
            matches!(d, GovernDecision::Refuse(_)),
            "a breaking retype must be refused"
        );

        // A plain additive add is ALSO refused: additive-ness passes, but there
        // is no policy grant, so `effect != Allow` refuses it too.
        let d = gov
            .govern(&additive_add_drift(), "wh.raw.orders", &state)
            .await;
        assert!(
            matches!(d, GovernDecision::Refuse(_)),
            "an additive add must be refused when no [policy] rule grants it"
        );

        // Both refusals recorded a require-review custody row; nothing applied.
        let decisions = state.list_policy_decisions().unwrap();
        assert_eq!(decisions.len(), 2, "one custody row per governed drift");
        assert!(
            decisions
                .iter()
                .all(|r| r.effect == PolicyEffect::RequireReview),
            "no-grant refusals record require-review, not allow/deny"
        );
        assert!(
            decisions
                .iter()
                .all(|r| r.auto_apply.as_ref().is_some_and(|a| !a.applied)),
            "nothing was auto-applied"
        );
    }

    /// RV4-P1: the governed custody row and its verification row both carry
    /// the run's principal id; the class stays `agent`.
    #[tokio::test]
    async fn drift_custody_rows_carry_the_run_actor() {
        let actor = PrincipalRef {
            token_id: None,
            id: rocky_core::config::PrincipalId::parse_asserted("drift-actor").unwrap(),
            source: rocky_core::config::PrincipalIdSource::Flag,
        };
        let cfg = cfg_opt_in_no_policy();
        let gov = DriftGovernor::build(&cfg, "run-act", "wh.raw.orders", true, &[], &actor)
            .expect("governor present");
        let (store, _d) = temp_store();
        let state = Arc::new(store);
        let _ = gov
            .govern(&additive_add_drift(), "wh.raw.orders", &state)
            .await;
        let rows = state.list_policy_decisions().unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].principal_ref.as_ref(), Some(&actor));
        assert_eq!(rows[0].principal, PolicyPrincipal::Agent);

        // The verification row `finalize_drift_verify_after` writes.
        let (store, _d) = temp_store();
        let policy = granting_policy(&["row_count"], None);
        store
            .record_policy_decision(&applied_decision("run-v", "wh.raw.orders"))
            .unwrap();
        store
            .record_run(&run_with_checks("run-v", &[("row_count", true)]))
            .unwrap();
        finalize_drift_verify_after(Some(&store), "run-v", Some(&policy), &actor).unwrap();
        let verify_rows: Vec<_> = store
            .list_policy_decisions()
            .unwrap()
            .into_iter()
            .filter(|r| !r.verify_after.is_empty())
            .collect();
        assert_eq!(verify_rows.len(), 1);
        assert_eq!(verify_rows[0].principal_ref.as_ref(), Some(&actor));
    }

    /// A `[policy]` block whose rule 0 grants `schema_change.additive` on any
    /// scope with the given `verify_after` checks and optional budget — the
    /// shape the finalize gate resolves required checks from.
    fn granting_policy(
        checks: &[&str],
        budget: Option<rocky_core::config::AutonomyBudget>,
    ) -> PolicyConfig {
        PolicyConfig {
            version: 1,
            default_agent_effect: PolicyEffect::RequireReview,
            rules: vec![rocky_core::config::PolicyRule {
                principal: PolicyPrincipal::Agent,
                capability: PolicyCapability::SchemaChangeAdditive,
                scope: rocky_core::config::PolicyScope {
                    any: true,
                    ..Default::default()
                },
                effect: PolicyEffect::Allow,
                verify_after: checks.iter().map(|c| (*c).into()).collect(),
                conditions: None,
                autonomy_budget: budget,
            }],
            tests: Vec::new(),
            waive_default_posture: false,
        }
    }

    /// #1919 follow-up (P1-4): the plain decision row's `reason` quotes the
    /// rule's `verify_after` check names. `rocky audit` reads it without the
    /// config, so it is stored in the `${NAME}` form, as the verification row
    /// already is.
    #[tokio::test]
    async fn the_decision_row_reason_is_stored_rendered() {
        const CHECK: &str = "rocky_t1919_drift_reason_check_9c1e";
        rocky_core::secret_registry::register_substitution("ROCKY_T1919_DRIFT_CHECK", CHECK);
        let cfg = cfg_opt_in_with_policy(granting_policy(&[CHECK], None));
        let gov = DriftGovernor::build(
            &cfg,
            "run-1919",
            "wh.raw.orders",
            true,
            &[],
            &PrincipalRef::unnamed(),
        )
        .expect("governor present");
        let (store, _d) = temp_store();
        let state = Arc::new(store);
        let d = gov
            .govern(&additive_add_drift(), "wh.raw.orders", &state)
            .await;
        if let GovernDecision::Refuse(why) = &d {
            panic!("PRECONDITION: a granted additive drift applies, got a refusal: {why}");
        }
        let rows = state.list_policy_decisions().unwrap();
        assert_eq!(rows.len(), 1, "one plain decision row");
        let reason = &rows[0].reason;
        assert!(!reason.contains(CHECK), "stored resolved: {reason}");
        assert!(
            reason.contains("verify_after due post-run: [${ROCKY_T1919_DRIFT_CHECK}]"),
            "{reason}"
        );
    }

    /// A config with the auto-apply opt-in ON and the given `[policy]` block.
    fn cfg_opt_in_with_policy(policy: PolicyConfig) -> RockyConfig {
        let mut cfg = cfg_opt_in_no_policy();
        cfg.policy = Some(policy);
        cfg
    }

    /// An applied auto-heal *decision* row in the post-fix shape: PLAIN
    /// (empty `verify_after`), `rule_id` = the granting rule, custody payload
    /// attached. Written by `govern` under `autoapply:<run_id>`.
    fn applied_decision(run_id: &str, model: &str) -> PolicyDecisionRecord {
        PolicyDecisionRecord {
            approval: None,
            seq: 0,
            keys_recorded: false,
            fail_closed: false,
            models: Vec::new(),
            timestamp: chrono::Utc::now(),
            plan_id: decision_plan_id(run_id),
            principal: PolicyPrincipal::Agent,
            capability: PolicyCapability::SchemaChangeAdditive,
            model: model.to_string(),
            effect: PolicyEffect::Allow,
            rule_id: Some(0),
            reason: "auto-applied".to_string(),
            verify_after: Vec::new(),
            auto_apply: Some(AutoApplyCustody {
                drift_summary: "added nullable column 'email' (VARCHAR)".to_string(),
                classification: "schema_change.additive".to_string(),
                applied: true,
                revert_pointer: None,
            }),
            principal_ref: None,
        }
    }

    /// Find this run's verification-outcome rows: filed under the SAME plan id
    /// as the decision rows, distinguished by a non-empty `verify_after`.
    fn verify_rows(store: &StateStore, run_id: &str) -> Vec<PolicyDecisionRecord> {
        store
            .list_policy_decisions()
            .unwrap()
            .into_iter()
            .filter(|d| d.plan_id == decision_plan_id(run_id) && !d.verify_after.is_empty())
            .collect()
    }

    fn run_with_checks(run_id: &str, checks: &[(&str, bool)]) -> rocky_core::state::RunRecord {
        rocky_core::state::RunRecord {
            actor: None,
            model_decisions: Vec::new(),
            run_id: run_id.to_string(),
            started_at: chrono::Utc::now(),
            finished_at: chrono::Utc::now(),
            status: rocky_core::state::RunStatus::Success,
            models_executed: Vec::new(),
            trigger: rocky_core::state::RunTrigger::Manual,
            config_hash: String::new(),
            triggering_identity: None,
            session_source: rocky_core::state::SessionSource::Cli,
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
        }
    }

    #[test]
    fn no_auto_heals_is_ok() {
        let (store, _d) = temp_store();
        let policy = granting_policy(&["row_count"], None);
        assert!(
            finalize_drift_verify_after(
                Some(&store),
                "run-1",
                Some(&policy),
                &PrincipalRef::unnamed()
            )
            .is_ok()
        );
    }

    /// A missing state store cannot be read, so it cannot prove that no
    /// auto-applied drift is waiting for a `verify_after` check. When a policy
    /// rule demands checks, the gate must fail closed rather than pass.
    #[test]
    fn missing_store_fails_closed_when_a_rule_demands_checks() {
        let policy = granting_policy(&["row_count"], None);
        let err =
            finalize_drift_verify_after(None, "run-1", Some(&policy), &PrincipalRef::unnamed())
                .expect_err("an unreadable ledger must not pass a verify_after obligation");
        assert!(err.to_string().contains("verify_after"), "{err}");
    }

    /// With no rule that demands checks there is provably nothing to verify,
    /// so a missing store stays a no-op.
    #[test]
    fn missing_store_is_ok_when_no_rule_demands_checks() {
        let actor = PrincipalRef::unnamed();
        assert!(finalize_drift_verify_after(None, "run-1", None, &actor).is_ok());
        let policy = granting_policy(&[], None);
        assert!(finalize_drift_verify_after(None, "run-1", Some(&policy), &actor).is_ok());
    }

    #[test]
    fn passing_verify_after_records_allow_and_succeeds() {
        let (store, _d) = temp_store();
        let policy = granting_policy(&["row_count"], None);
        store
            .record_policy_decision(&applied_decision("run-1", "wh.raw.orders"))
            .unwrap();
        store
            .record_run(&run_with_checks("run-1", &[("row_count", true)]))
            .unwrap();
        assert!(
            finalize_drift_verify_after(
                Some(&store),
                "run-1",
                Some(&policy),
                &PrincipalRef::unnamed()
            )
            .is_ok()
        );
        // A verification custody row was written with effect=allow, under the
        // same plan id as the decision row.
        let rows = verify_rows(&store, "run-1");
        assert_eq!(rows.len(), 1, "one verification outcome row");
        assert_eq!(rows[0].effect, PolicyEffect::Allow);
        assert_eq!(rows[0].verify_after, vec!["row_count".to_string()]);
    }

    /// #1732, the discriminating case. `verify_after` fails **closed** on a
    /// required check that is ABSENT from the run record — and absence is not
    /// a failing check, so the run's own check gate has nothing to gate on and
    /// stays `false`.
    ///
    /// That is why `verify_after_failed` is its own persisted verdict rather
    /// than a reading of `check_gate_failed`: on this shape, the one the
    /// resume gate would consult says the run was fine while an auto-applied
    /// migration stands unconfirmed.
    #[test]
    fn an_absent_required_check_fails_verify_after_while_the_check_gate_stays_false() {
        let (store, _d) = temp_store();
        let policy = granting_policy(&["row_count"], None);
        store
            .record_policy_decision(&applied_decision("run-1", "wh.raw.orders"))
            .unwrap();
        // The run recorded NO check outcome at all — `row_count` never ran.
        let record = run_with_checks("run-1", &[]);
        assert!(
            !record.check_gate_failed,
            "nothing failed, so the check gate has nothing to gate on"
        );
        store.record_run(&record).unwrap();

        let err = finalize_drift_verify_after(
            Some(&store),
            "run-1",
            Some(&policy),
            &PrincipalRef::unnamed(),
        )
        .expect_err("an absent required check must fail the gate closed");
        assert!(
            err.to_string().contains("absent — did not run"),
            "the refusal names the absence rather than a failure: {err}"
        );

        let rows = verify_rows(&store, "run-1");
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].effect, PolicyEffect::Deny);
    }

    #[test]
    fn failing_verify_after_halts_and_records_deny() {
        let (store, _d) = temp_store();
        let policy = granting_policy(&["row_count"], None);
        store
            .record_policy_decision(&applied_decision("run-2", "wh.raw.orders"))
            .unwrap();
        store
            .record_run(&run_with_checks("run-2", &[("row_count", false)]))
            .unwrap();
        let err = finalize_drift_verify_after(
            Some(&store),
            "run-2",
            Some(&policy),
            &PrincipalRef::unnamed(),
        )
        .unwrap_err();
        assert!(
            err.to_string().contains("verify_after gate FAILED"),
            "{err}"
        );
        let rows = verify_rows(&store, "run-2");
        assert_eq!(rows.len(), 1, "one verification outcome row");
        assert_eq!(rows[0].effect, PolicyEffect::Deny);
        // Custody detail from the decision row is preserved on the outcome row.
        assert!(rows[0].auto_apply.as_ref().is_some_and(|a| a.applied));
    }

    #[test]
    fn absent_required_check_halts() {
        // The required check never ran ⇒ fail closed (halt).
        let (store, _d) = temp_store();
        let policy = granting_policy(&["row_count"], None);
        store
            .record_policy_decision(&applied_decision("run-3", "wh.raw.orders"))
            .unwrap();
        store.record_run(&run_with_checks("run-3", &[])).unwrap();
        assert!(
            finalize_drift_verify_after(
                Some(&store),
                "run-3",
                Some(&policy),
                &PrincipalRef::unnamed()
            )
            .is_err()
        );
    }

    /// 🔴 #1715, the drift-governance half. A required check that ran,
    /// measured nothing, and passed must fail the finalizer closed — the same
    /// answer the two-step `rocky apply` gate gives, because both call
    /// `unverified_required_checks`.
    ///
    /// This is the surface that matters most: the migration has ALREADY
    /// landed when the finalizer runs, and before v27 an auto-applied schema
    /// change was confirmed by a check with no reading behind it.
    #[test]
    fn a_required_check_that_measured_nothing_fails_verify_after_closed() {
        let (store, _d) = temp_store();
        let policy = granting_policy(&["cross_source_overlap:duckdb.orders"], None);
        store
            .record_policy_decision(&applied_decision("run-1715", "wh.raw.orders"))
            .unwrap();

        // The reachable shape (#1706): passes, measures nothing.
        let mut record =
            run_with_checks("run-1715", &[("cross_source_overlap:duckdb.orders", true)]);
        record.check_outcomes[0].not_evaluated =
            Some("only one contributing table carries the configured key".to_string());
        assert!(
            record.check_outcomes[0].passed,
            "the shape under test is a PASSING outcome"
        );
        assert!(
            !record.check_gate_failed,
            "nothing failed, so the run's own check gate stays false — this is \
             the same blind spot as the absent case"
        );
        store.record_run(&record).unwrap();

        let err = finalize_drift_verify_after(
            Some(&store),
            "run-1715",
            Some(&policy),
            &PrincipalRef::unnamed(),
        )
        .expect_err("a check that measured nothing cannot confirm the migration");
        assert!(
            err.to_string().contains("not evaluated")
                && err.to_string().contains("only one contributing table"),
            "the refusal names why nothing was measured: {err}"
        );

        let rows = verify_rows(&store, "run-1715");
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].effect, PolicyEffect::Deny);
    }

    /// The companion to the above: a check that DID measure and passed still
    /// confirms, so the refusal is about the reading and not about the check
    /// name. Without this, deleting the passing arm would read as a fix.
    #[test]
    fn a_required_check_that_measured_and_passed_still_confirms() {
        let (store, _d) = temp_store();
        let policy = granting_policy(&["row_count"], None);
        store
            .record_policy_decision(&applied_decision("run-ok", "wh.raw.orders"))
            .unwrap();
        store
            .record_run(&run_with_checks("run-ok", &[("row_count", true)]))
            .unwrap();
        assert!(
            finalize_drift_verify_after(
                Some(&store),
                "run-ok",
                Some(&policy),
                &PrincipalRef::unnamed()
            )
            .is_ok(),
            "a measured pass still confirms the migration"
        );
        assert_eq!(verify_rows(&store, "run-ok")[0].effect, PolicyEffect::Allow);
    }

    #[test]
    fn duplicate_check_names_and_aggregate() {
        // Same check emitted twice, one failing ⇒ the name fails (AND).
        let (store, _d) = temp_store();
        let policy = granting_policy(&["row_count"], None);
        store
            .record_policy_decision(&applied_decision("run-4", "wh.raw.orders"))
            .unwrap();
        store
            .record_run(&run_with_checks(
                "run-4",
                &[("row_count", true), ("row_count", false)],
            ))
            .unwrap();
        assert!(
            finalize_drift_verify_after(
                Some(&store),
                "run-4",
                Some(&policy),
                &PrincipalRef::unnamed()
            )
            .is_err()
        );
    }

    /// A freeze-decision row exactly as `rocky policy freeze` records it.
    fn freeze_record(principal: PolicyPrincipal, scope: &str) -> PolicyDecisionRecord {
        let now = chrono::Utc::now();
        let label = match principal {
            PolicyPrincipal::Agent => "agent",
            PolicyPrincipal::Human => "human",
        };
        PolicyDecisionRecord {
            approval: None,
            seq: 0,
            keys_recorded: false,
            fail_closed: false,
            models: Vec::new(),
            timestamp: now,
            plan_id: format!("{}{label}:{}", policy::FREEZE_PLAN_PREFIX, now.to_rfc3339()),
            principal,
            capability: PolicyCapability::Apply,
            model: scope.to_string(),
            effect: PolicyEffect::Deny,
            rule_id: None,
            reason: "policy freeze: agent actions frozen to deny".to_string(),
            verify_after: Vec::new(),
            auto_apply: None,
            principal_ref: None,
        }
    }

    /// 🔴 Regression (freeze seam): an active `rocky policy freeze` matching
    /// the agent principal must make the auto-apply governor refuse a drift
    /// that a `[policy]` rule statically grants. Pre-fix, `govern` used only
    /// the build-time static effect — the freeze ledger was never consulted —
    /// so the additive add auto-applied straight through an active freeze.
    #[tokio::test]
    async fn active_freeze_blocks_auto_apply_even_with_a_granting_rule() {
        let cfg = cfg_opt_in_with_policy(granting_policy(&[], None));
        let gov = DriftGovernor::build(
            &cfg,
            "run-fz",
            "wh.raw.orders",
            true,
            &[],
            &PrincipalRef::unnamed(),
        )
        .expect("governor present");
        assert_eq!(
            gov.effect,
            PolicyEffect::Allow,
            "the static grant must be allow — otherwise this test is vacuous"
        );

        let (store, _d) = temp_store();
        store
            .record_policy_decision(&freeze_record(PolicyPrincipal::Agent, "any"))
            .unwrap();
        let state = Arc::new(store);

        let d = gov
            .govern(&additive_add_drift(), "wh.raw.orders", &state)
            .await;
        let GovernDecision::Refuse(reason) = d else {
            panic!("an active agent freeze must refuse the auto-apply");
        };
        assert!(
            reason.contains("freeze"),
            "refusal must cite the freeze: {reason}"
        );

        // The custody row records the freeze-forced deny.
        let decisions = state.list_policy_decisions().unwrap();
        let row = decisions
            .iter()
            .find(|r| r.plan_id == decision_plan_id("run-fz"))
            .expect("custody row");
        assert_eq!(row.effect, PolicyEffect::Deny);
        assert!(row.auto_apply.as_ref().is_some_and(|a| !a.applied));
    }

    /// A human-scoped freeze does not gate the agent's auto-apply (principals
    /// are matched, not blanket): the granting rule still applies.
    #[tokio::test]
    async fn human_scoped_freeze_does_not_block_agent_auto_apply() {
        let cfg = cfg_opt_in_with_policy(granting_policy(&[], None));
        let gov = DriftGovernor::build(
            &cfg,
            "run-hfz",
            "wh.raw.orders",
            true,
            &[],
            &PrincipalRef::unnamed(),
        )
        .expect("governor");
        let (store, _d) = temp_store();
        store
            .record_policy_decision(&freeze_record(PolicyPrincipal::Human, "any"))
            .unwrap();
        let state = Arc::new(store);
        let d = gov
            .govern(&additive_add_drift(), "wh.raw.orders", &state)
            .await;
        assert!(
            matches!(d, GovernDecision::Apply),
            "a human-principal freeze must not gate the agent grant"
        );
    }

    /// 🔴 Regression (budget seam): an exhausted autonomy budget on the
    /// granting rule must degrade the auto-apply grant to require-review.
    /// Pre-fix, `govern` never projected the budget, so the grant stood
    /// regardless of prior verify-after failures.
    #[tokio::test]
    async fn exhausted_autonomy_budget_degrades_auto_apply_to_refuse() {
        let budget = rocky_core::config::AutonomyBudget {
            failures: 1,
            window: "7d".to_string().into(),
        };
        let cfg = cfg_opt_in_with_policy(granting_policy(&["row_count"], Some(budget)));
        let gov = DriftGovernor::build(
            &cfg,
            "run-b2",
            "wh.raw.orders",
            true,
            &[],
            &PrincipalRef::unnamed(),
        )
        .expect("governor");
        assert_eq!(gov.effect, PolicyEffect::Allow);

        let (store, _d) = temp_store();
        // Seed a prior run's failed auto-heal in the post-fix row shape: a
        // plain decision row attributing rule 0 + a deny verification row with
        // a non-empty verify_after, both under the same plan id.
        store
            .record_policy_decision(&applied_decision("run-b1", "wh.raw.orders"))
            .unwrap();
        store
            .record_policy_decision(&PolicyDecisionRecord {
                approval: None,
                seq: 0,
                keys_recorded: false,
                fail_closed: false,
                models: Vec::new(),
                timestamp: chrono::Utc::now(),
                plan_id: decision_plan_id("run-b1"),
                principal: PolicyPrincipal::Agent,
                capability: PolicyCapability::SchemaChangeAdditive,
                model: "wh.raw.orders".to_string(),
                effect: PolicyEffect::Deny,
                rule_id: Some(0),
                reason: "verify_after FAILED".to_string(),
                verify_after: vec!["row_count".to_string()],
                auto_apply: None,
                principal_ref: None,
            })
            .unwrap();
        let state = Arc::new(store);

        let d = gov
            .govern(&additive_add_drift(), "wh.raw.orders", &state)
            .await;
        let GovernDecision::Refuse(reason) = d else {
            panic!("an exhausted autonomy budget must refuse the auto-apply");
        };
        assert!(
            reason.contains("autonomy budget exhausted"),
            "refusal must cite the budget: {reason}"
        );
    }

    /// 🔴 THE row-shape regression: a failed auto-heal verification must burn
    /// the granting rule's autonomy budget. Pre-fix the two ledger rows could
    /// never pair — the decision row carried a non-empty `verify_after` (so it
    /// failed the attribution leg of `budget_failures_in_window`) and the
    /// verification row was filed under a *different* plan id
    /// (`autoapply-verify:<run_id>`), so the failure leg pointed at a plan
    /// with no attribution row. The count stayed 0 forever, and repeated
    /// auto-heal failures never degraded the rule.
    #[tokio::test]
    async fn auto_heal_verify_failure_burns_the_granting_rules_budget() {
        let policy = granting_policy(&["row_count"], None);
        let cfg = cfg_opt_in_with_policy(policy.clone());
        let gov = DriftGovernor::build(
            &cfg,
            "run-burn",
            "wh.raw.orders",
            true,
            &[],
            &PrincipalRef::unnamed(),
        )
        .expect("governor");

        let (store, _d) = temp_store();
        let state = Arc::new(store);

        // The governed heal applies (grant is allow, drift provably additive).
        let d = gov
            .govern(&additive_add_drift(), "wh.raw.orders", &state)
            .await;
        assert!(matches!(d, GovernDecision::Apply), "the heal must apply");

        let store = Arc::into_inner(state).unwrap();

        // The decision row is PLAIN (empty verify_after) with the granting
        // rule attributed, and preserves the custody payload.
        let decision = store
            .list_policy_decisions()
            .unwrap()
            .into_iter()
            .find(|r| r.plan_id == decision_plan_id("run-burn"))
            .expect("decision row");
        assert!(
            decision.verify_after.is_empty(),
            "the decision row must be plain so budget attribution can match it"
        );
        assert_eq!(decision.rule_id, Some(0));
        let custody = decision.auto_apply.as_ref().expect("custody payload");
        assert!(custody.applied);
        assert_eq!(custody.classification, "schema_change.additive");
        assert!(custody.drift_summary.contains("email"));

        // The required check fails post-run; the finalize gate halts and files
        // the deny verification row under the SAME plan id.
        store
            .record_run(&run_with_checks("run-burn", &[("row_count", false)]))
            .unwrap();
        let err = finalize_drift_verify_after(
            Some(&store),
            "run-burn",
            Some(&policy),
            &PrincipalRef::unnamed(),
        )
        .unwrap_err();
        assert!(err.to_string().contains("verify_after gate FAILED"));

        // The pair now counts against rule 0's budget.
        let decisions = store.list_policy_decisions().unwrap();
        let failures = policy::budget_failures_in_window(
            &decisions,
            0,
            chrono::Duration::days(7),
            chrono::Utc::now(),
        );
        assert_eq!(
            failures, 1,
            "the failed auto-heal verification must burn the granting rule's budget"
        );
    }

    /// 🔴 D2 regression: a non-authoritative ledger (recreated for a
    /// forward-incompatible schema, or an authoritative remote download failed)
    /// must refuse every auto-apply — an active freeze / exhausted budget
    /// recorded elsewhere is invisible to a fresh-empty local store. Pre-fix
    /// the governor had no authority signal and would auto-apply against the
    /// empty ledger. Driven through the real `govern` producer.
    #[tokio::test]
    async fn non_authoritative_ledger_refuses_auto_apply() {
        // A granting policy that WOULD auto-apply an additive add on an
        // authoritative ledger — so a refusal here is due solely to authority.
        let cfg = cfg_opt_in_with_policy(granting_policy(&[], None));
        let gov = DriftGovernor::build(
            &cfg,
            "run-na",
            "wh.raw.orders",
            /* authoritative */ false,
            &[],
            &PrincipalRef::unnamed(),
        )
        .expect("governor");
        let (store, _d) = temp_store();
        let state = Arc::new(store);

        let d = gov
            .govern(&additive_add_drift(), "wh.raw.orders", &state)
            .await;
        let GovernDecision::Refuse(reason) = d else {
            panic!("a non-authoritative ledger must refuse the auto-apply");
        };
        assert!(
            reason.contains("non-authoritative"),
            "refusal must cite the non-authoritative ledger: {reason}"
        );
        // Sanity: the SAME governor with an authoritative ledger applies — proves
        // the refusal is authority-driven, not policy-driven (non-vacuous).
        let gov_ok = DriftGovernor::build(
            &cfg,
            "run-ok",
            "wh.raw.orders",
            true,
            &[],
            &PrincipalRef::unnamed(),
        )
        .expect("governor");
        let (store2, _d2) = temp_store();
        let d2 = gov_ok
            .govern(&additive_add_drift(), "wh.raw.orders", &Arc::new(store2))
            .await;
        assert!(
            matches!(d2, GovernDecision::Apply),
            "the same grant on an authoritative ledger must apply"
        );

        // Download-failure origin (PR-A / RD-001, derivation parity): derive
        // `ledger_authoritative` exactly as `run()` does — an ungoverned run's
        // failed download resolves to `Indeterminate`, whose `is_usable()` is
        // false — and the governor must refuse just like the literal `false`
        // above. This pins the elect-past `Err` path to the same fail-closed
        // refusal as the forward-incompat origin.
        let authority = crate::commands::run::resolve_replication_authority(
            Err(rocky_core::state_sync::StateSyncError::S3Download(
                "injected (test)".into(),
            )),
            /* governed_with_policy */ false,
            /* assume_fresh_state */ false,
        )
        .expect("an ungoverned run continues past a failed download");
        // The run.rs derivation with `was_recreated_for_forward_incompat()`
        // false: authority alone decides.
        let ledger_authoritative = authority.is_usable();
        assert!(!ledger_authoritative);
        let gov_dl = DriftGovernor::build(
            &cfg,
            "run-dl",
            "wh.raw.orders",
            ledger_authoritative,
            &[],
            &PrincipalRef::unnamed(),
        )
        .expect("governor");
        let (store3, _d3) = temp_store();
        let d3 = gov_dl
            .govern(&additive_add_drift(), "wh.raw.orders", &Arc::new(store3))
            .await;
        let GovernDecision::Refuse(reason) = d3 else {
            panic!("a download-failure (Indeterminate) ledger must refuse the auto-apply");
        };
        assert!(
            reason.contains("non-authoritative"),
            "refusal must cite the non-authoritative ledger: {reason}"
        );
    }

    /// 🔴 D6 regression: freeze composition records the tightened policy
    /// effect. With an Agent freeze active AND non-additive drift, eligibility
    /// returns `NotAdditive` *before* the policy check — so the naive refusal
    /// effect is `require_review`. But the tightened policy resolved to `deny`
    /// (the freeze), and the custody row MUST record `deny`. Pre-fix the row
    /// recorded `require_review`, understating the freeze. Driven through the
    /// real `govern` producer.
    #[tokio::test]
    async fn freeze_plus_non_additive_records_deny_not_require_review() {
        let cfg = cfg_opt_in_with_policy(granting_policy(&[], None));
        let gov = DriftGovernor::build(
            &cfg,
            "run-d6",
            "wh.raw.orders",
            true,
            &[],
            &PrincipalRef::unnamed(),
        )
        .expect("governor");
        let (store, _d) = temp_store();
        store
            .record_policy_decision(&freeze_record(PolicyPrincipal::Agent, "any"))
            .unwrap();
        let state = Arc::new(store);

        // A breaking retype: eligibility trips on NotAdditive before the policy
        // check, yet the active freeze tightened the policy effect to deny.
        let d = gov
            .govern(&breaking_retype_drift(), "wh.raw.orders", &state)
            .await;
        assert!(matches!(d, GovernDecision::Refuse(_)), "must refuse");

        let row = state
            .list_policy_decisions()
            .unwrap()
            .into_iter()
            .find(|r| r.plan_id == decision_plan_id("run-d6"))
            .expect("custody row");
        assert_eq!(
            row.effect,
            PolicyEffect::Deny,
            "a freeze that resolved policy to deny must record deny, even when a non-policy \
             eligibility gate (NotAdditive) tripped first"
        );
    }

    /// 🔴 D7 regression: a lost custody row must fail closed. `govern_outcome`
    /// is the production decision the write path calls: an *applied* mutation
    /// whose row failed to persist is REFUSED (never Apply), while a refused
    /// drift keeps its refusal reason regardless of the write result. Pre-fix
    /// govern returned Apply even when the plain-row append failed, so a later
    /// verification failure could never burn the budget.
    #[test]
    fn lost_custody_row_fails_closed_for_an_applied_mutation() {
        // Applied + row did NOT persist → refuse (fail-closed).
        let d = govern_outcome(true, false, "wh.raw.orders", "n/a".to_string());
        let GovernDecision::Refuse(reason) = d else {
            panic!("an applied mutation with a lost custody row must be refused");
        };
        assert!(reason.contains("failed to persist"), "{reason}");

        // Applied + row persisted → apply.
        assert!(matches!(
            govern_outcome(true, true, "wh.raw.orders", "n/a".to_string()),
            GovernDecision::Apply
        ));

        // Refused + row lost → still refuse, keeping the original reason (the
        // drift mutated nothing, so the lost row is best-effort).
        let d = govern_outcome(
            false,
            false,
            "wh.raw.orders",
            "additive proof failed".to_string(),
        );
        let GovernDecision::Refuse(reason) = d else {
            panic!("a refused drift stays refused");
        };
        assert_eq!(reason, "additive proof failed");
    }

    /// 🔴 C regression: a verification-custody append failure halts even on the
    /// PASSING path. Pre-fix, `passed = true` + a failed append only warned and
    /// the finalizer returned success — an auto-applied mutation stood with no
    /// durable proof of verification. `verify_outcome_halts` is the production
    /// decision the finalize loop calls.
    #[test]
    fn passing_verify_with_lost_custody_row_halts() {
        // Passing verification but the row did NOT persist → HALT.
        assert!(
            verify_outcome_halts(true, false),
            "a passing verification whose custody row was lost must halt (fail-closed)"
        );
        // Passing + persisted → no halt (the normal success path).
        assert!(!verify_outcome_halts(true, true));
        // Failing verification always halts, regardless of persistence.
        assert!(verify_outcome_halts(false, true));
        assert!(verify_outcome_halts(false, false));
    }
}
