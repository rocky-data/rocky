//! `rocky review <plan-id>` — human sign-off gate for AI-authored plans.
//!
//! An AI agent can author a `PlanKind::AiAuthored` plan, but a bare
//! `rocky apply` refuses to execute it (see [`crate::commands::apply`]). This
//! command is the gate that unblocks apply:
//!
//! 1. Read the plan and assert it is `PlanKind::AiAuthored`.
//! 2. Compile the working-tree models and the models at `base_ref`, then run
//!    the semantic breaking-change classifier across the two `ProjectIr`
//!    snapshots — reusing the exact same compile + classifier path as
//!    `rocky ci-diff` / the branch-promote gate.
//! 3. Without `--approve`: report the findings (dry run); the plan stays
//!    blocked.
//! 4. With `--approve`: record one approval row in the policy-decision
//!    ledger, then write a review marker at
//!    `<root>/.rocky/plans/<plan_id>.reviewed.json`. `rocky apply` checks the
//!    marker's CONTENTS before executing, not just its presence: it must parse
//!    and name that exact plan. The marker is unsigned, so it records that an
//!    approval was made on this machine, not who made it.
//!
//! The ledger row goes first, through the same ledger seam `rocky policy
//! freeze` uses ([`rocky_core::state_sync::LedgerSeamSession`]): the local
//! store, or the remote `[state]` ledger with its CAS replay. If that write
//! fails, no marker is written and apply stays blocked. If the marker write
//! fails after the row committed, the error names the row; re-running
//! `--approve` records a second row. The marker is a local file: it unblocks
//! `rocky apply` on this machine only, while the ledger row is visible to
//! every reader of the shared ledger.
//!
//! The marker is written even when breaking changes exist: approving over a
//! reported break is allowed.
//!
//! The classifier may skip for a missing models directory, a base ref with no
//! models, or no git history (no repository, or no commits). The marker can still be
//! written then, when the selected models compile for conditional DROP review.
//! A failed DROP compile refuses approval. A marker count of zero does not
//! prove that a base delta was computed. `--approve` refuses, and writes no
//! marker, when HEAD or the base ref's models do not compile, when the base
//! ref names no commit, or when git cannot read it: the count would read as
//! zero breaking changes for a compare that never ran. On
//! the CLI the approver identity falls back to `unknown` when git identity
//! cannot be read. Under `ROCKY_SESSION_SOURCE=http_api` (a job the HTTP API
//! started) the marker records `ApproverSource::HttpApi`, and an unreadable
//! identity refuses with `approver_identity_unresolved` instead; see
//! [`review_approver`].
//!
//! One case is NOT recoverable and refuses instead (#1680): a `rocky.toml`
//! that is PRESENT and does not load. The schema cache the classifier types
//! against is gated on that config, so an unloadable one turns a real type
//! change into `Unknown`-vs-`Unknown` and reports zero breaking changes.
//! Approving on that is weaker informed approval than the loaded path, so
//! `compute_review_findings` returns `Err` and `compute_review` propagates it
//! before the `--approve` branch — **no marker is written**. A project with no
//! `rocky.toml` at all is unchanged; so is an unset `${VAR}` in an adapter's
//! connection fields, which this path now tolerates (#1536) where the strict
//! loader it used before silently cooled the cache.
//!
//! The marker-only kinds (gc / restore / compact / archive) short-circuit in
//! `compute_review_marker_only`. There is no breaking-change gate on them —
//! reviewing is purely the human sign-off. A dry run reads no config. An
//! approval reads it to find the `[state]` backend the ledger row goes to:
//! no `rocky.toml` at all selects the local store, and a present
//! `rocky.toml` that does not load refuses, with no row and no marker.
//! Recording to the local store there would leave a row the next remote
//! download erases.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};
use chrono::{DateTime, Utc};
use rocky_core::breaking_change::{self, BreakingFinding};
use rocky_core::config::{PolicyCapability, PolicyEffect, PolicyPrincipal, PrincipalRef};
use rocky_core::state::{ApprovalCustody, PolicyDecisionRecord, SessionSource, StateStore};
use serde::{Deserialize, Serialize};

use crate::commands::apply::{FAIL_CLOSED_FLOOR_MARKER, ai_plan_is_reviewed, review_marker_path};
use crate::commands::approval_scope::{
    ApprovalScope, CompiledUnit, NoModels, ScopeUnit, approval_scope_at, scope_fingerprint,
};
use crate::commands::audit::{blast_radius_union, compile_project_with_schemas, plan_file_path};
use crate::output::{
    ApproverIdentity, ReviewOutput, ReviewQueueEntry, ReviewQueueOutput, RunPlan, print_json,
};
use crate::plan_store::{PersistedPlan, PlanKind, read_plan};

const VERSION: &str = env!("CARGO_PKG_VERSION");

/// On-disk review marker written by `rocky review <plan-id> --approve`.
///
/// Internal artifact, not a CLI output — it only needs serde, not
/// `JsonSchema` (deliberate: the typed status surface is
/// [`crate::output::ReviewStatusOutput`], projected from this). The apply
/// gate checks it via [`review_marker_state`]: the marker must exist, parse,
/// AND name the plan being applied — a truncated or mispasted marker never
/// approves.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct ReviewMarker {
    /// The AI-authored plan this marker approves.
    plan_id: String,
    /// When the approval was recorded.
    reviewed_at: DateTime<Utc>,
    /// Git ref the working tree was compared against at review time.
    base_ref: String,
    /// Count of breaking-severity findings the approver signed off on.
    breaking_change_count: usize,
    /// Best-effort git identity of the approver.
    approver: ApproverIdentity,
    /// The ledger key of the approval row written with this marker. A plan can
    /// have several approval rows, so only this says which one the marker
    /// stands for. `None` on a marker from before the field; it still approves.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    decision_ref: Option<String>,
}

/// What the on-disk review marker for a plan amounts to.
///
/// The single oracle behind the apply gates, the review queue's
/// reviewed-filter, and `rocky review --status` — so "approved" means the
/// same thing everywhere: the marker exists, parses as a [`ReviewMarker`],
/// and its `plan_id` matches the plan being asked about.
#[derive(Debug)]
pub(crate) enum ReviewMarkerState {
    /// No marker on disk — the plan awaits review.
    Absent,
    /// A well-formed marker naming this exact plan.
    Approved(ReviewMarker),
    /// A marker file exists but is unreadable, unparseable, or names a
    /// DIFFERENT plan. Never approves; the apply gates refuse it with a
    /// distinct error rather than reading it as "not reviewed".
    Invalid { reason: String },
}

/// Read and classify the review marker for `plan_id` under `root`.
pub(crate) fn review_marker_state(root: &Path, plan_id: &str) -> ReviewMarkerState {
    let path = review_marker_path(root, plan_id);
    let bytes = match std::fs::read(&path) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return ReviewMarkerState::Absent,
        Err(e) => {
            return ReviewMarkerState::Invalid {
                reason: format!("the marker at {} is unreadable: {e}", path.display()),
            };
        }
        Ok(bytes) => bytes,
    };
    match serde_json::from_slice::<ReviewMarker>(&bytes) {
        Err(e) => ReviewMarkerState::Invalid {
            reason: format!(
                "the marker at {} does not parse as a review marker: {e}",
                path.display()
            ),
        },
        Ok(marker) if marker.plan_id != plan_id => ReviewMarkerState::Invalid {
            reason: format!(
                "the marker at {} approves plan '{}', not '{plan_id}'",
                path.display(),
                marker.plan_id
            ),
        },
        Ok(marker) => ReviewMarkerState::Approved(marker),
    }
}

/// Who is approving a plan, for the approval row in the policy-decision
/// ledger.
///
/// Passing one to the review core is what makes it approve; `None` is a dry
/// run. An approval also needs an explicit state path, so the findings and
/// the ledger row read one store: the core refuses an approval without one.
#[derive(Debug, Clone)]
pub struct ApprovalContext {
    /// The approver's id, recorded as the row's `principal_ref`.
    pub actor: PrincipalRef,
    /// The approver's class (`human` / `agent`), recorded as the row's
    /// `principal`.
    pub principal: PolicyPrincipal,
}

/// Execute `rocky review <plan-id>`.
///
/// Resolves the worktree root from the process cwd (mirroring
/// [`crate::commands::run_apply`]) and delegates to [`run_review_in`].
pub async fn run_review(
    config_path: &Path,
    state_path: &Path,
    plan_id: &str,
    base_ref: &str,
    approve: Option<ApprovalContext>,
    output_json: bool,
) -> Result<()> {
    let cwd = std::env::current_dir().context("failed to get current working directory")?;
    run_review_in(
        &cwd,
        config_path,
        state_path,
        plan_id,
        base_ref,
        approve,
        output_json,
    )
    .await
}

/// Inner implementation — takes an explicit `root` for the plans / marker
/// directory so tests can pass a temp dir without touching the
/// process-global cwd.
pub(crate) async fn run_review_in(
    root: &Path,
    config_path: &Path,
    state_path: &Path,
    plan_id: &str,
    base_ref: &str,
    approve: Option<ApprovalContext>,
    output_json: bool,
) -> Result<()> {
    let approving = approve.is_some();
    let output = compute_review_with_disclosure(
        root,
        config_path,
        Some(state_path),
        plan_id,
        base_ref,
        approve,
        |drops, findings| {
            if approving {
                eprintln!("Review findings before approval:");
                for drop in drops {
                    eprintln!(
                        "  {}: -- {} (only if the existing object is a {})",
                        drop.model, drop.drop_sql, drop.existing_kind
                    );
                }
                if let Some(findings) = findings {
                    for finding in findings.iter().filter(|f| f.is_breaking()) {
                        eprintln!("  breaking: {:?}", finding.change);
                    }
                }
            }
            Ok(())
        },
    )
    .await?;

    if output_json {
        print_json(&output)?;
    } else {
        if let Some(ref message) = output.message {
            println!("{message}");
        }
        if let Some(ref f) = output.breaking_changes {
            let breaking: Vec<&BreakingFinding> = f.iter().filter(|x| x.is_breaking()).collect();
            if !breaking.is_empty() {
                println!("breaking changes ({}):", breaking.len());
                for finding in breaking {
                    println!("  - {:?}", finding.change);
                }
            }
        }
    }

    Ok(())
}

/// Review (and optionally sign off on) an AI-authored / agent-authored plan,
/// returning the typed [`ReviewOutput`] without rendering it.
///
/// The reusable core behind both `rocky review <plan-id>` and the governor's
/// `review_queue` approve action. When `approve` is `true` it writes the
/// sign-off marker at `<root>/.rocky/plans/<plan_id>.reviewed.json` (the same
/// artifact `rocky apply` checks); the marker records the caller's git identity
/// and timestamp. Errors (bails) when the plan is not reviewable. No stdout.
/// Whether `rocky review` — and `GET /api/v1/review/{plan_id}` — has anything
/// to say about this plan.
///
/// Review applies to the kinds an apply gates on `require_review`: AI-authored
/// plans, agent-authored run plans, backfills, and the marker-only kinds (gc,
/// restore, compact, archive). A human-authored run plan is never gated, so
/// reviewing one would write a marker that means nothing.
///
/// Public because the HTTP route needs the same answer *before* it calls
/// [`compute_review`], to refuse with `409` rather than read its own refusal
/// out of an error message — a rule stated twice drifts, and a rule matched by
/// text drifts silently.
pub fn plan_is_reviewable(plan: &crate::plan_store::PersistedPlan) -> bool {
    matches!(
        plan.kind,
        PlanKind::AiAuthored
            | PlanKind::Backfill
            | PlanKind::Gc
            | PlanKind::Restore
            | PlanKind::Compact
            | PlanKind::Archive
    ) || (plan.kind == PlanKind::Run
        && plan.resolved_principal() == rocky_core::config::PolicyPrincipal::Agent)
}

pub async fn compute_review(
    root: &Path,
    config_path: &Path,
    plan_id: &str,
    base_ref: &str,
    approve: Option<ApprovalContext>,
) -> Result<ReviewOutput> {
    compute_review_with_state_path(root, config_path, None, plan_id, base_ref, approve).await
}

/// Review with the state path already resolved by the caller. This keeps
/// branch routing in the same state namespace as plan and apply.
pub async fn compute_review_with_state_path(
    root: &Path,
    config_path: &Path,
    state_path: Option<&Path>,
    plan_id: &str,
    base_ref: &str,
    approve: Option<ApprovalContext>,
) -> Result<ReviewOutput> {
    compute_review_with_disclosure(
        root,
        config_path,
        state_path,
        plan_id,
        base_ref,
        approve,
        |_, _| Ok(()),
    )
    .await
}

/// Run an approval guard after the review is computed and before its marker
/// is written. MCP uses this to bind confirmation to disclosed findings.
pub async fn compute_review_with_disclosure(
    root: &Path,
    config_path: &Path,
    state_path: Option<&Path>,
    plan_id: &str,
    base_ref: &str,
    approve: Option<ApprovalContext>,
    disclose: impl FnOnce(
        &[crate::output::ConditionalDrop],
        &Option<Vec<BreakingFinding>>,
    ) -> Result<()>,
) -> Result<ReviewOutput> {
    compute_review_with_disclosure_and_seam(
        root,
        config_path,
        state_path,
        plan_id,
        base_ref,
        approve,
        disclose,
        || Ok(()),
        None,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn compute_review_with_disclosure_and_seam(
    root: &Path,
    config_path: &Path,
    state_path: Option<&Path>,
    plan_id: &str,
    base_ref: &str,
    approve: Option<ApprovalContext>,
    disclose: impl FnOnce(
        &[crate::output::ConditionalDrop],
        &Option<Vec<BreakingFinding>>,
    ) -> Result<()>,
    after_drop_snapshot: impl FnOnce() -> Result<()>,
    // The git repository the base compile reads. Production passes `None`
    // (the process cwd); tests pass a scratch repository.
    repo_dir: Option<&Path>,
) -> Result<ReviewOutput> {
    let plan = read_plan(root, plan_id)
        .with_context(|| format!("failed to read plan '{plan_id}' for review"))?;
    // One store for the findings and the approval row: an approval without
    // an explicit state path would record into a default the caller never
    // named. Every production approver passes one.
    if approve.is_some() && state_path.is_none() {
        bail!(
            "cannot approve plan '{plan_id}': an approval needs an explicit state path for its \
             ledger row"
        );
    }

    // `rocky review` writes the human sign-off marker that satisfies a
    // `require_review` policy effect. It applies to AI-authored plans and to
    // agent-authored `Run` plans (`rocky plan --principal agent`) — both carry
    // the identical `RunPlan` payload shape — and to the marker-only kinds
    // (gc, restore, compact, archive), whose apply gates on `require_review`
    // the same way. Human-authored plans are never gated, so reviewing one is a
    // no-op the guard rejects rather than silently writing a marker that means
    // nothing.
    if !plan_is_reviewable(&plan) {
        bail!(
            "plan '{plan_id}' is a {} plan authored by {}; `rocky review` only applies to \
             AI-authored plans, agent-authored run plans, backfills, gc plans, restore plans, \
             and compact / archive plans.",
            plan.kind,
            serde_json::to_value(plan.resolved_principal())
                .ok()
                .and_then(|v| v.as_str().map(str::to_string))
                .unwrap_or_else(|| "human".to_string()),
        );
    }

    // The marker-only kinds (gc / restore / compact / archive) carry their own
    // payload shape (not a `RunPlan`) and change no model definitions, so the
    // breaking-change gate does not apply — reviewing is purely the human
    // sign-off that unblocks the apply. Branch here, before the `RunPlan`
    // deserialize the other kinds need.
    if matches!(
        plan.kind,
        PlanKind::Gc | PlanKind::Restore | PlanKind::Compact | PlanKind::Archive
    ) {
        return compute_review_marker_only(
            root,
            config_path,
            state_path,
            plan_id,
            approve,
            &plan.kind,
            disclose,
        )
        .await;
    }

    let run_plan: RunPlan = serde_json::from_value(plan.payload.clone())
        .context("failed to deserialize plan payload")?;
    let resolved_config_path = root.join(config_path);

    // Run plans use apply's execution selection, including the pipeline glob.
    // Backfills below use their persisted directory and rebuild set instead.
    // Every arm anchors at this project root exactly once: a directory the
    // plan names is joined to `root`, and one from the config is already
    // anchored by `resolved_config_path`. Joining that one again would double
    // a relative root (#2328).
    let (models_dir, models_glob) = if plan.kind == PlanKind::Backfill {
        // Backfill executes its persisted directory and model set, without the
        // transformation pipeline's glob.
        (super::apply::backfill_models_dir(root, &run_plan), None)
    } else {
        match rocky_core::config::load_optional_project_config(Some(&resolved_config_path))
            .with_context(|| {
                format!(
                    "failed to load config from {}",
                    resolved_config_path.display()
                )
            })? {
            Some(cfg) => {
                super::apply::run_model_selection_at(&cfg, root, &resolved_config_path, &run_plan)?
            }
            None => (
                super::apply::plan_models_dir(root, run_plan.models_dir.as_deref().map(Path::new)),
                None,
            ),
        }
    };
    let default_state_path = review_state_path(&models_dir);
    let state_path = state_path.unwrap_or(&default_state_path);

    // `?` here is the whole point of the change: a present-but-unloadable
    // `rocky.toml` propagates BEFORE the `--approve` branch below, so no marker
    // is written and no zero count is recorded.
    //
    // #2236: findings cover the set apply executes, not the whole directory.
    // Run plans compile through the pipeline glob above, and a `--model` plan
    // keeps only that model. A backfill compiles its whole persisted
    // directory, as `execute_backfill_set` does, and keeps its rebuild closure.
    let executed_models: Option<BTreeSet<String>> = if plan.kind == PlanKind::Backfill {
        Some(run_plan.models.iter().cloned().collect())
    } else {
        run_plan.model.clone().map(|model| BTreeSet::from([model]))
    };
    //
    // #2239: the review covers the same scope the plan fingerprinted and apply
    // executes. For a run plan that is the directory and glob selected above;
    // for a `--dag` plan, every transformation pipeline's directory and glob.
    let scope = if plan.kind == PlanKind::Backfill {
        ApprovalScope {
            dag: false,
            units: vec![ScopeUnit {
                pipeline: None,
                models_dir: models_dir.clone(),
                models_glob: None,
            }],
            seeds_dir: None,
            target_dialects: super::compile::target_dialects_at(&resolved_config_path),
        }
    } else {
        let cfg = rocky_core::config::load_optional_project_config(Some(&resolved_config_path))?;
        approval_scope_at(cfg.as_ref(), root, &resolved_config_path, &run_plan)?
    };
    let findings = if scope.dag {
        dag_review_findings(
            &resolved_config_path,
            &scope,
            state_path,
            base_ref,
            repo_dir,
        )?
    } else {
        compute_review_findings(
            &resolved_config_path,
            &models_dir,
            models_glob.as_deref(),
            executed_models.as_ref(),
            state_path,
            base_ref,
            repo_dir,
        )?
    };
    // RD-048: an approval records a breaking-change count, and a count of
    // zero from a compare that never ran reads as "no breaking changes". So
    // `--approve` refuses when HEAD or the base ref does not compile. The dry
    // run still reports, with no findings, so the reviewer sees the cause.
    let approving = approve.is_some();
    let findings = match findings {
        ReviewFindings::NotComputed(reason) if approving => bail!(
            "cannot approve plan '{plan_id}': the breaking-change findings could not be \
             computed because {reason}. No review marker was written. Fix the compile error \
             (or pass a base ref whose models compile), then re-run `rocky review {plan_id} \
             --approve`"
        ),
        other => other.into_output(),
    };
    let breaking_count = findings
        .as_ref()
        .map(|f| f.iter().filter(|x| x.is_breaking()).count())
        .unwrap_or(0);
    let loaded_config =
        rocky_core::config::load_optional_project_config(Some(&resolved_config_path))?;
    // A proposed plan can name compiled models even when its implicit pipeline
    // is replication. Those declarations still need DROP disclosure and a
    // fingerprinted approval; only a plan with no models can skip both.
    // A `--dag` plan runs every transformation pipeline, whatever the
    // pipeline its payload names, so it is never replication-only.
    let replication_only = plan.kind != PlanKind::Backfill
        && !run_plan.dag
        && run_plan.models.is_empty()
        && loaded_config
            .as_ref()
            .is_some_and(|cfg| super::apply::is_replication_only(cfg, &run_plan));
    let approval_models = if approving && !replication_only {
        Some(compile_approval_models(&plan, &scope)?)
    } else {
        None
    };
    let mut conditional_drops = Vec::new();
    if replication_only {
        // No models run, so nothing can be dropped.
    } else if let Some(units) = &approval_models {
        for unit in units {
            conditional_drops.extend(super::plan::conditional_drops_from_models(
                &resolved_config_path,
                unit.models(),
                unit.unit.models_glob.as_deref(),
                state_path,
                &unit.unit.run_plan_for(&run_plan),
            )?);
        }
    } else {
        for unit in disclosed_units(&scope) {
            conditional_drops.extend(super::plan::conditional_drops_for_run_plan(
                &resolved_config_path,
                &unit.models_dir,
                unit.models_glob.as_deref(),
                state_path,
                &unit.run_plan_for(&run_plan),
            )?);
        }
    }
    if plan.kind == PlanKind::Backfill {
        conditional_drops.retain(|drop| run_plan.models.iter().any(|model| model == &drop.model));
    }

    after_drop_snapshot()?;
    if let Some(units) = &approval_models {
        verify_current_models_for_approval(&plan, &run_plan, &resolved_config_path, &scope, units)?;
    }

    disclose(&conditional_drops, &findings)?;

    let mut marker_written = false;
    let mut decision_ref = None;
    if let Some(ctx) = approve {
        let session_source = super::run_audit::detect_session_source();
        let approver = review_approver(
            session_source,
            crate::commands::branch::approver_identity_pub(),
        )?;
        let models: BTreeSet<String> = match &executed_models {
            Some(executed) => executed.clone(),
            None => approval_models
                .iter()
                .flatten()
                .flat_map(|unit| unit.models().iter().map(|m| m.config.name.clone()))
                .collect(),
        };
        let record = approval_record(
            plan_id,
            &plan.kind,
            &ctx,
            session_source,
            base_ref,
            breaking_count,
            models.into_iter().collect(),
        );
        let recorded = record_plan_approval(loaded_config.as_ref(), state_path, record).await?;
        let marker = ReviewMarker {
            plan_id: plan_id.to_string(),
            reviewed_at: Utc::now(),
            base_ref: base_ref.to_string(),
            breaking_change_count: breaking_count,
            approver,
            decision_ref: Some(recorded.clone()),
        };
        write_review_marker(root, plan_id, &marker)
            .with_context(|| marker_after_ledger_error(plan_id, &recorded))?;
        decision_ref = Some(recorded);
        marker_written = true;
        tracing::info!(
            target: "rocky::review",
            plan_id,
            base_ref,
            breaking_count,
            "AI-authored plan approved — review marker written"
        );
    } else {
        tracing::info!(
            target: "rocky::review",
            plan_id,
            base_ref,
            breaking_count,
            "AI-authored plan reviewed (dry run) — apply remains blocked"
        );
    }

    let mut message = build_message(approving, breaking_count, &findings, plan_id);
    for drop in &conditional_drops {
        message.push('\n');
        message.push_str(&format!(
            "{}: -- {} (only if the existing object is a {})",
            drop.model, drop.drop_sql, drop.existing_kind
        ));
    }

    Ok(ReviewOutput {
        version: VERSION.to_string(),
        command: "review".to_string(),
        plan_id: plan_id.to_string(),
        base_ref: base_ref.to_string(),
        approved: approving,
        marker_written,
        decision_ref,
        breaking_changes: findings,
        conditional_drops,
        message: Some(message),
    })
}

/// The ledger row an approval records: one plan-level `allow` that carries
/// [`ApprovalCustody`], so every reader classifies it as an approval and not
/// as a policy evaluation.
///
/// It has no `rule_id` and no `verify_after`, so neither the freeze reader
/// nor the autonomy budget reads it. Its `model` is a label, not a graph
/// key, so it supersedes no `require_review` row in the review queue.
fn approval_record(
    plan_id: &str,
    kind: &PlanKind,
    ctx: &ApprovalContext,
    channel: SessionSource,
    base_ref: &str,
    breaking_change_count: usize,
    models: Vec<String>,
) -> PolicyDecisionRecord {
    let reason = if base_ref.is_empty() {
        format!("approved {kind} plan")
    } else {
        format!(
            "approved {kind} plan against {base_ref} with {breaking_change_count} breaking \
             change(s)"
        )
    };
    PolicyDecisionRecord {
        timestamp: Utc::now(),
        plan_id: plan_id.to_string(),
        principal: ctx.principal,
        capability: approval_capability(kind),
        model: format!("approval: {kind} plan"),
        models,
        keys_recorded: true,
        fail_closed: false,
        effect: PolicyEffect::Allow,
        rule_id: None,
        reason,
        verify_after: Vec::new(),
        auto_apply: None,
        principal_ref: Some(ctx.actor.clone()),
        seq: 0,
        approval: Some(ApprovalCustody {
            channel: Some(channel),
            base_ref: base_ref.to_string(),
            breaking_change_count,
        }),
    }
}

/// The capability the plan's apply gate evaluates, which is what the
/// approval unblocks.
fn approval_capability(kind: &PlanKind) -> PolicyCapability {
    match kind {
        PlanKind::Run
        | PlanKind::AiAuthored
        | PlanKind::Compact
        | PlanKind::Archive
        | PlanKind::Replication => PolicyCapability::Apply,
        PlanKind::Backfill => PolicyCapability::Backfill,
        PlanKind::Gc => PolicyCapability::Gc,
        PlanKind::Restore => PolicyCapability::Restore,
        PlanKind::Promote => PolicyCapability::Promote,
    }
}

/// Record the approval row through the ledger seam and return its ledger key.
///
/// The seam is the one `rocky policy freeze` uses: a local store is written
/// directly; a remote `[state]` ledger is downloaded, written and uploaded
/// with `on_upload_failure = fail`, replaying on a CAS conflict. The record
/// is built once by the caller and only cloned per attempt, so a replay never
/// adds a second row. `None` config (no `rocky.toml`) is the local store.
async fn record_plan_approval(
    config: Option<&rocky_core::config::RockyConfig>,
    state_path: &Path,
    record: PolicyDecisionRecord,
) -> Result<String> {
    let decision_ref =
        rocky_core::state::policy_decision_key(&record.timestamp, &record.plan_id, &record.model);
    let plan_id = record.plan_id.clone();
    let default_state = rocky_core::config::StateConfig::default();
    let (state_cfg, replicate_schema_cache) = match config {
        Some(cfg) => (&cfg.state, cfg.cache.schemas.replicate),
        None => (&default_state, false),
    };
    rocky_core::state_sync::LedgerSeamSession::new(state_cfg, state_path, replicate_schema_cache)
        .execute(move |store, _generation| {
            let record = record.clone();
            Box::pin(async move {
                store.record_policy_decision(&record)?;
                Ok(())
            })
        })
        .await
        .with_context(|| {
            format!(
                "failed to record the approval of plan '{plan_id}' in the policy-decision \
                 ledger ([state] backend `{}`, local file {}) (fail-closed). No review marker \
                 was written, so `rocky apply {plan_id}` stays blocked",
                state_cfg.backend,
                state_path.display()
            )
        })?;
    Ok(decision_ref)
}

/// The error when the marker write fails after the approval row committed.
fn marker_after_ledger_error(plan_id: &str, decision_ref: &str) -> String {
    format!(
        "approval recorded as {decision_ref}, but the review marker was not written; \
         `rocky apply {plan_id}` stays blocked. Re-run `rocky review {plan_id} --approve` \
         (it records a second approval row)"
    )
}

/// The units whose DROPs a review discloses: a plain plan's single unit, or
/// every `--dag` pipeline whose directory exists (the DAG skips the rest).
fn disclosed_units(scope: &ApprovalScope) -> Vec<&ScopeUnit> {
    if scope.dag {
        scope.present_units().collect()
    } else {
        scope.units.iter().collect()
    }
}

/// Breaking-change findings for a `--dag` plan: each pipeline's directory
/// and glob, concatenated (#2239). The result is never a partial clean list:
/// any pipeline that cannot compile makes the whole result
/// [`ReviewFindings::NotComputed`]. Otherwise every compared pipeline's
/// findings are kept, and the result is [`ReviewFindings::Skipped`] only when
/// no pipeline was compared at all.
///
/// A skipped pipeline has nothing at the base, so it has no findings to add.
/// Letting it mark the whole result skipped would throw away the findings of
/// the pipelines that were compared: a deleted pipeline next to a new one
/// would review as "skipped", with a breaking count of zero.
fn dag_review_findings(
    config_path: &Path,
    scope: &ApprovalScope,
    state_path: &Path,
    base_ref: &str,
    repo_dir: Option<&Path>,
) -> Result<ReviewFindings> {
    let mut findings = Vec::new();
    let mut compared = false;
    // Every unit, including one whose directory is gone at HEAD: a pipeline
    // whose models were all deleted still has removals to report against the
    // base.
    for unit in &scope.units {
        match compute_review_findings(
            config_path,
            &unit.models_dir,
            unit.models_glob.as_deref(),
            None,
            state_path,
            base_ref,
            repo_dir,
        )? {
            ReviewFindings::Computed(unit_findings) => {
                compared = true;
                findings.extend(unit_findings);
            }
            ReviewFindings::Skipped => {}
            not_computed @ ReviewFindings::NotComputed(_) => return Ok(not_computed),
        }
    }
    if !compared {
        return Ok(ReviewFindings::Skipped);
    }
    Ok(ReviewFindings::Computed(findings))
}

/// Compile the approval snapshot once, including the plan's reviewed schemas,
/// over the scope apply executes (#2239).
fn compile_approval_models(
    plan: &PersistedPlan,
    scope: &ApprovalScope,
) -> Result<Vec<CompiledUnit>> {
    let stale =
        || anyhow::anyhow!("the models changed since this plan was written; re-run `rocky plan`");
    let capabilities = plan.embedded_capabilities();
    if capabilities.fingerprint_version == 0 || capabilities.models_fingerprint.is_none() {
        return Err(stale());
    }
    let source_schemas = capabilities.reviewed_source_schemas.ok_or_else(stale)?;
    scope
        .compile(&source_schemas.into_iter().collect(), NoModels::Empty)
        .context("failed to compile models for conditional DROP review")
}

/// Recompute the plan-time execution fingerprint from the disclosed snapshot.
/// This also makes a `NoModels` DROP preview safe: a removed model cannot turn
/// a previously disclosed DROP into an empty approval. For a `--dag` plan the
/// snapshot holds every pipeline's models, so a model added, removed or
/// changed in any pipeline's directory refuses the approval (#2239).
///
/// It compares the plan's **models-only** fingerprint (models, SQL, sidecars,
/// contracts and the masks they use), as a person's `rocky apply` does
/// (#2326). The full fingerprint also hashes adapters and pipelines with
/// their `${VAR}` values resolved, so it moves when the same plan is approved
/// from another environment, such as the browser UI's `rocky serve`, and a
/// person could not approve a plan whose models had not changed.
///
/// The same holds for every kind that reaches this check, AI-authored and
/// backfill plans included. What a person approves is what review disclosed
/// (breaking-change findings and conditional DROPs), and both are computed
/// from the models. The config those models run under is still bound where
/// it matters: an agent-kind plan applies as an agent
/// ([`PersistedPlan::enforcement_principal`]), and an agent's apply compares
/// the full fingerprint ([`super::approval_scope::verify_plan_models_for_apply`]).
///
/// So approval can pass where apply still refuses. An agent-kind plan
/// approved in another environment is refused at apply there with
/// `plan_config_changed` when its config resolves differently, and a
/// person's `--dag` apply compares the full fingerprint
/// ([`super::approval_scope::verify_dag_scope_for_apply`]). Apply is the
/// stricter side in both cases, so nothing runs unchecked.
///
/// A plan written before the models-only fingerprint existed is compared on
/// its full fingerprint, as before: stricter, never looser.
fn verify_current_models_for_approval(
    plan: &PersistedPlan,
    run_plan: &RunPlan,
    config_path: &Path,
    scope: &ApprovalScope,
    units: &[CompiledUnit],
) -> Result<()> {
    let stale =
        || anyhow::anyhow!("the models changed since this plan was written; re-run `rocky plan`");
    let capabilities = plan.embedded_capabilities();
    let expected = capabilities
        .models_fingerprint
        .as_deref()
        .ok_or_else(stale)?;
    if capabilities.fingerprint_version == 0 {
        return Err(stale());
    }
    let config = rocky_core::config::load_optional_project_config(Some(config_path))?;
    let ids = super::approval_scope::plan_scope_identities(plan, scope, config.as_ref(), run_plan);
    let (actual, expected) = match capabilities.models_only_fingerprint.as_deref() {
        Some(expected_models_only) => (
            super::approval_scope::scope_models_only_fingerprint(scope, units, &ids.resolved_mask),
            expected_models_only,
        ),
        None => (scope_fingerprint(scope, units, &ids.borrowed()), expected),
    };
    let actual = actual.map_err(|_| stale())?;
    if actual.as_deref() != Some(expected) {
        return Err(stale());
    }
    Ok(())
}

/// Review (and optionally approve) a `PlanKind::Gc` reclamation plan or a
/// `PlanKind::Restore` restoration plan — and, since the compact/archive apply
/// policy gate landed, `PlanKind::Compact` / `PlanKind::Archive` maintenance
/// plans.
///
/// None of these change model definitions, so there is no breaking-change gate
/// to compute — reviewing is the human sign-off that unblocks the apply.
/// `--approve` writes the same marker (`<plan_id>.reviewed.json`) the apply gate
/// checks; without it, apply stays blocked. The marker is payload-agnostic, so
/// the existing `ai_plan_is_reviewed` gate in `commands::apply` recognises it —
/// which is exactly what clears a `require_review` verdict on a compact/archive
/// apply.
#[allow(clippy::too_many_arguments)]
async fn compute_review_marker_only(
    root: &Path,
    config_path: &Path,
    state_path: Option<&Path>,
    plan_id: &str,
    approve: Option<ApprovalContext>,
    kind: &PlanKind,
    disclose: impl FnOnce(
        &[crate::output::ConditionalDrop],
        &Option<Vec<BreakingFinding>>,
    ) -> Result<()>,
) -> Result<ReviewOutput> {
    disclose(&[], &None)?;
    let approving = approve.is_some();
    let mut marker_written = false;
    let mut decision_ref = None;
    if let Some(ctx) = approve {
        let session_source = super::run_audit::detect_session_source();
        let approver = review_approver(
            session_source,
            crate::commands::branch::approver_identity_pub(),
        )?;
        // Checked by the caller; repeated so this function cannot record a
        // row into a store nobody named.
        let Some(state_path) = state_path else {
            bail!(
                "cannot approve plan '{plan_id}': an approval needs an explicit state path for \
                 its ledger row"
            );
        };
        // The ledger row needs the `[state]` backend. Credential-tolerant, as
        // the run-plan path above (#1536). No file selects the local store; a
        // file that does not load refuses before anything is written.
        let resolved_config_path = root.join(config_path);
        let config = rocky_core::config::load_optional_project_config(Some(
            &resolved_config_path,
        ))
        .with_context(|| {
            format!(
                "refusing to approve plan '{plan_id}': {} failed to load, so the [state] backend \
                 for the approval row cannot be resolved. Nothing was recorded and no review \
                 marker was written",
                resolved_config_path.display()
            )
        })?;
        let record = approval_record(plan_id, kind, &ctx, session_source, "", 0, Vec::new());
        let recorded = record_plan_approval(config.as_ref(), state_path, record).await?;
        let marker = ReviewMarker {
            plan_id: plan_id.to_string(),
            reviewed_at: Utc::now(),
            base_ref: String::new(),
            breaking_change_count: 0,
            approver,
            decision_ref: Some(recorded.clone()),
        };
        write_review_marker(root, plan_id, &marker)
            .with_context(|| marker_after_ledger_error(plan_id, &recorded))?;
        decision_ref = Some(recorded);
        marker_written = true;
        tracing::info!(
            target: "rocky::review",
            plan_id,
            kind = %kind,
            "marker-only plan approved — review marker written"
        );
    }

    let message = match (kind, approving) {
        (PlanKind::Restore, true) => format!(
            "approved restore plan '{plan_id}' — `rocky apply {plan_id}` is now unblocked on this machine. Apply \
             rebuilds each artifact from its recorded recipe and asserts the recomputed blake3 \
             equals the tombstoned hash before any write becomes visible."
        ),
        (PlanKind::Restore, false) => format!(
            "reviewed restore plan '{plan_id}' — re-run with `--approve` to unblock \
             `rocky apply {plan_id}`. Restoration is symmetric-caution gated: even a human \
             restore goes through review."
        ),
        (PlanKind::Compact, true) => format!(
            "approved compact plan '{plan_id}' — `rocky apply {plan_id}` is now unblocked on this machine. \
             Apply runs the OPTIMIZE / VACUUM maintenance SQL against the target."
        ),
        (PlanKind::Compact, false) => format!(
            "reviewed compact plan '{plan_id}' — re-run with `--approve` to unblock \
             `rocky apply {plan_id}`."
        ),
        (PlanKind::Archive, true) => format!(
            "approved archive plan '{plan_id}' — `rocky apply {plan_id}` is now unblocked on this machine. \
             Apply runs the DELETE + VACUUM SQL against the target (a destructive operation)."
        ),
        (PlanKind::Archive, false) => format!(
            "reviewed archive plan '{plan_id}' — re-run with `--approve` to unblock \
             `rocky apply {plan_id}`. Archive is destructive (DELETE + VACUUM)."
        ),
        (_, true) => format!(
            "approved gc plan '{plan_id}' — `rocky apply {plan_id}` is now unblocked on this machine. Apply \
             re-verifies each artifact against the live ledger before evicting (a tombstone + \
             retired ledger row; no physical byte deletion), and every eviction is tombstoned \
             for restore."
        ),
        (_, false) => format!(
            "reviewed gc plan '{plan_id}' — re-run with `--approve` to unblock \
             `rocky apply {plan_id}`. Deletion is symmetric-caution gated: even a human gc goes \
             through review."
        ),
    };

    Ok(ReviewOutput {
        version: VERSION.to_string(),
        command: "review".to_string(),
        plan_id: plan_id.to_string(),
        base_ref: String::new(),
        approved: approving,
        marker_written,
        decision_ref,
        breaking_changes: None,
        conditional_drops: Vec::new(),
        message: Some(message),
    })
}

/// Build the human-readable summary line for the review outcome.
///
/// When approving over breaking changes, the message makes that LOUD so the
/// sign-off is never silent.
fn build_message(
    approve: bool,
    breaking_count: usize,
    findings: &Option<Vec<BreakingFinding>>,
    plan_id: &str,
) -> String {
    if findings.is_none() {
        let suffix = if approve {
            format!(
                "approved plan '{plan_id}' (breaking-change gate skipped — could not compile base or HEAD)"
            )
        } else {
            format!(
                "reviewed plan '{plan_id}' (breaking-change gate skipped — could not compile base or HEAD); apply remains blocked"
            )
        };
        return suffix;
    }

    match (approve, breaking_count) {
        (true, 0) => {
            format!(
                "approved plan '{plan_id}' — no breaking changes detected; `rocky apply {plan_id}` is now unblocked on this machine"
            )
        }
        (true, n) => {
            format!(
                "approved plan '{plan_id}' WITH {n} breaking change(s) — the approver explicitly signed off on them; `rocky apply {plan_id}` is now unblocked on this machine"
            )
        }
        (false, 0) => {
            format!(
                "reviewed plan '{plan_id}' — no breaking changes detected; re-run with `--approve` to unblock `rocky apply {plan_id}`"
            )
        }
        (false, n) => {
            format!(
                "reviewed plan '{plan_id}' — {n} breaking change(s) detected; apply remains blocked. Re-run with `--approve` to sign off on them"
            )
        }
    }
}

/// The schema-cache state path for a models directory already anchored at
/// the review project root: the CLI/MCP default under that directory.
fn review_state_path(models_dir: &Path) -> PathBuf {
    rocky_core::state::resolve_state_path(None, models_dir).path
}

/// Whether `cfg` declares at least one transformation pipeline, so has a
/// models directory for the breaking-change gates to compare.
pub(crate) fn declares_models_pipeline(cfg: &rocky_core::config::RockyConfig) -> bool {
    cfg.pipelines
        .values()
        .any(|pipeline| pipeline.as_transformation().is_some())
}

/// The outcome of the breaking-change compare for a review.
///
/// `--approve` refuses on [`Self::NotComputed`]. It still approves on
/// [`Self::Skipped`], where the base has no models or there is no git
/// history. A project that declares no transformation pipeline and has no
/// models directory also skips when its base cannot be read.
#[derive(Debug)]
enum ReviewFindings {
    /// Both sides compiled and the classifier ran.
    Computed(Vec<BreakingFinding>),
    /// Nothing to compare: the base ref holds no models, or there is no git
    /// history. A project that declares no transformation pipeline and has
    /// no models directory also skips when its base cannot be read. A HEAD
    /// with no models is NOT on its own a skip:
    /// against a base with models it is a compare whose findings are removals.
    Skipped,
    /// The compare could not run: HEAD or the base ref does not compile, the
    /// base ref names no commit, or git cannot read it. The string names the
    /// failure.
    NotComputed(String),
}

impl ReviewFindings {
    /// The findings as the JSON output carries them: `None` when no compare
    /// ran.
    fn into_output(self) -> Option<Vec<BreakingFinding>> {
        match self {
            Self::Computed(findings) => Some(findings),
            Self::Skipped | Self::NotComputed(_) => None,
        }
    }
}

/// Compute the breaking-change findings between `base_ref` and the working
/// tree, reusing the exact compile + classifier path that `rocky ci-diff`
/// and the branch-promote gate use.
///
/// Returns:
/// - `Ok(Computed(findings))` when both refs compiled and the typed-IR diff
///   ran. `findings` is the full classified list including `Info`-severity
///   entries; callers filter on [`BreakingFinding::is_breaking`].
/// - `Ok(Skipped)` when there is nothing to compare: the base ref holds no
///   models, or there is no git history. A HEAD with no models (the models
///   directory is missing or empty, or the glob matches nothing) does NOT
///   skip on its own: when the base has models, each one is reported as
///   removed.
///   Approval still requires a successful conditional DROP calculation.
/// - `Ok(NotComputed(reason))` when HEAD or the base ref does not compile,
///   the base ref names no commit, or git cannot read the base ref.
///   `--approve` refuses on it, before any marker is written.
/// - `Err` when a `rocky.toml` is PRESENT and does not load (#1680). That is
///   not a skip: the schema cache the classifier types against is gated on the
///   config, so an unloadable config silently downgrades a type change to "no
///   breaking changes" — and `--approve` used to record that as a signed-off
///   zero. Refusing here is what keeps the marker's count honest, because the
///   caller propagates before any marker is written.
///
/// `models_glob` narrows both compiles to the files the run executor loads.
/// `executed_models`, when set, keeps only findings on those models (by model
/// name, on either side of the diff).
fn compute_review_findings(
    config_path: &Path,
    models_dir: &Path,
    models_glob: Option<&str>,
    executed_models: Option<&BTreeSet<String>>,
    state_path: &Path,
    base_ref: &str,
    repo_dir: Option<&Path>,
) -> Result<ReviewFindings> {
    use rocky_compiler::compile::CompilerConfig;

    // The config is read BEFORE the models-dir check so a broken `rocky.toml`
    // refuses whether or not the project also has a models directory — the
    // refusal must not depend on which degradation is hit first.
    //
    // Credential-TOLERANT (`load_optional_project_config`): `rocky review`
    // compiles and diffs, it opens no warehouse connection, so an unset
    // `${DATABRICKS_HOST}` must not block a review (#1536). Under the strict
    // loader this site used before, that unset variable failed the load and
    // silently cooled the cache — the review then classified against `Unknown`
    // leaf types.
    // Head and base are read alike (#3009).
    let target_dialects = super::compile::target_dialects_at(config_path);
    let loaded_cfg = rocky_core::config::load_optional_project_config(Some(config_path))
        .with_context(|| format!("failed to load config from {}", config_path.display()))?;

    // A HEAD with no models is not "nothing to compare" on its own. A change
    // that deletes every model leaves the directory missing or empty, and
    // the base still holds the models it deleted. So HEAD's model set is
    // `None` here and the base decides: no models there either skips, and
    // models there diff against an empty HEAD as removals.
    let head_has_dir = models_dir.is_dir();
    // A config that declares no transformation pipeline (a replication-only
    // project, say) and has no models directory used to skip before git was
    // read. Its base is still read, because a replication `--all` run can
    // execute models from that directory, so deleting them is still gated.
    // But a base it cannot read (a `--base-ref` that does not exist locally,
    // or a git read failure) skips, as it did before, instead of refusing.
    // A project with no `rocky.toml` is not lenient: `models/` is its models
    // directory by default.
    let lenient_base = !head_has_dir
        && loaded_cfg
            .as_ref()
            .is_some_and(|cfg| !declares_models_pipeline(cfg));
    if !head_has_dir {
        tracing::info!(
            target: "rocky::review",
            models_dir = %models_dir.display(),
            "models directory missing at HEAD — comparing against the base's models"
        );
    }

    // Seed both compiles with the cached source schemas so the resulting IR
    // uses real types rather than `Unknown`. A project with NO `rocky.toml`
    // still degrades to an empty map, and so does a cold or unreadable cache:
    // those cost only type precision and are not the approver's to fix.
    let source_schemas = match loaded_cfg {
        Some(cfg) => {
            let schema_cfg = cfg.cache.schemas.with_ttl_override(None);
            crate::source_schemas::load_cached_source_schemas(&schema_cfg, state_path)
        }
        None => std::collections::HashMap::new(),
    };

    // `None` when HEAD holds no models: a missing directory, an empty one,
    // or a glob matching nothing.
    let head_compile = if !head_has_dir {
        None
    } else {
        let config = CompilerConfig {
            target_dialects: target_dialects.clone(),
            models_dir: models_dir.to_path_buf(),
            contracts_dir: None,
            source_schemas: source_schemas.clone(),
            ..Default::default()
        };
        let compiled = match models_glob {
            Some(glob) => rocky_compiler::compile::compile_matching(&config, glob),
            None => rocky_compiler::compile::compile(&config),
        };
        match compiled {
            Ok(r) => Some(r),
            Err(e) if crate::commands::branch::is_no_models(&e) => {
                tracing::info!(
                    target: "rocky::review",
                    error = %e,
                    "no models at HEAD — comparing against the base's models"
                );
                None
            }
            Err(e) => {
                tracing::warn!(
                    target: "rocky::review",
                    error = %e,
                    "HEAD compile failed — breaking-change findings not computed"
                );
                return Ok(ReviewFindings::NotComputed(format!(
                    "the models in {} do not compile: {e}",
                    models_dir.display()
                )));
            }
        }
    };

    let base_compile = match super::ci_diff::extract_base_compile_typed_in(
        base_ref,
        models_dir,
        source_schemas,
        models_glob,
        repo_dir,
        &target_dialects,
    ) {
        Ok(r) => r,
        Err(error) => {
            use crate::commands::branch::{BaseCompileGateAction, base_compile_gate_action_for};
            return Ok(match base_compile_gate_action_for(&error, lenient_base) {
                BaseCompileGateAction::Skip => {
                    tracing::warn!(
                        target: "rocky::review",
                        reason = %error,
                        "nothing to compare at the base — breaking-change gate skipped"
                    );
                    ReviewFindings::Skipped
                }
                // A mistyped ref or a git read failure is not "no models at
                // the base". `--approve` refuses on it.
                BaseCompileGateAction::Refuse => {
                    tracing::warn!(
                        target: "rocky::review",
                        reason = %error,
                        "base compile failed — breaking-change findings not computed"
                    );
                    ReviewFindings::NotComputed(error.to_string())
                }
            });
        }
    };

    let base_ir = super::ci_diff::project_ir_from_compile(&base_compile);
    // The base has models. A HEAD with none removes every one of them, and
    // the diff reports each as `ModelRemoved`.
    let head_ir = match &head_compile {
        Some(compile) => super::ci_diff::project_ir_from_compile(compile),
        None => crate::commands::branch::empty_project_ir(),
    };
    let no_keys = Default::default();
    let mut findings = breaking_change::diff_project_ir_with_keys(
        &base_ir,
        &base_compile.surrogate_keys,
        &head_ir,
        head_compile
            .as_ref()
            .map_or(&no_keys, |c| &c.surrogate_keys),
    );
    if let Some(names) = executed_models {
        // Findings are keyed by target name. Map each executed model to its
        // target on BOTH sides, so a removed or retargeted model still shows.
        let targets: BTreeSet<String> = base_ir
            .models
            .iter()
            .chain(head_ir.models.iter())
            .filter(|model| names.contains(model.name.as_ref()))
            .map(|model| model.target.full_name())
            .collect();
        findings.retain(|finding| targets.contains(finding.change.model()));
    }
    Ok(ReviewFindings::Computed(findings))
}

/// Write the review marker to `<root>/.rocky/plans/<plan_id>.reviewed.json`.
///
/// Staged write: the bytes go to a `.tmp` sibling in the same directory and
/// land via an atomic rename, so a crash mid-write leaves NO marker (a
/// half-written marker would otherwise exist-but-not-parse, and the marker is
/// the human sign-off that unblocks `rocky apply`). A stale `.tmp` from a
/// crashed writer is overwritten by the next approval and never read by the
/// gate (only the exact `.reviewed.json` path is).
///
/// Factored out so the marker-writing logic is unit-testable without standing
/// up a git repo or running the compiler.
fn write_review_marker(root: &Path, plan_id: &str, marker: &ReviewMarker) -> Result<()> {
    let path = review_marker_path(root, plan_id);
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)
            .with_context(|| format!("failed to create plans directory at {}", parent.display()))?;
    }
    let bytes = serde_json::to_vec_pretty(marker).context("failed to serialize review marker")?;
    let tmp = path.with_extension("json.tmp");
    std::fs::write(&tmp, bytes)
        .with_context(|| format!("failed to stage review marker at {}", tmp.display()))?;
    std::fs::rename(&tmp, &path).with_context(|| {
        format!(
            "failed to move the staged review marker into place at {}",
            path.display()
        )
    })?;
    Ok(())
}

/// Who approved and through which channel, for the text form of
/// `rocky review --status`.
///
/// The git identity is the machine's, so it has its own labelled line and is
/// never shown as the approver: over the HTTP API it is the server's. `HttpApi`
/// says "over the HTTP API", never "from the browser": the source names the
/// channel, not the person.
fn approver_lines(
    approver: &ApproverIdentity,
    approved_by: Option<&crate::output::ApprovedBy>,
) -> [String; 3] {
    use crate::output::ApproverSource;
    let (channel, owner) = match approver.source {
        ApproverSource::Local => ("locally", "the terminal user's"),
        ApproverSource::HttpApi => ("over the HTTP API", "the server's"),
        ApproverSource::CiOidc => ("from CI (OIDC)", "the CI job's"),
        ApproverSource::Pat => ("with a personal access token", "the token user's"),
    };
    [
        format!("approved {channel}"),
        format!("approver: {}", approved_by_line(approved_by)),
        format!("git identity: {} ({owner})", approver.email),
    ]
}

/// The stable code an HTTP-API approval refuses with when the server's git
/// identity cannot be read. It is in the error text, so the failed job's
/// `error` carries it.
pub(crate) const APPROVER_IDENTITY_UNRESOLVED: &str = "approver_identity_unresolved";

/// Who the review marker names as approver.
///
/// ```text
///   session source   git identity   -> approver
///   http_api         resolved       -> that identity, source HttpApi
///   http_api         unresolved     -> Err(approver_identity_unresolved)
///   http_api         "unknown"      -> Err(approver_identity_unresolved)
///   anything else    resolved       -> that identity, source Local
///   anything else    unresolved     -> "unknown", source Local (unchanged)
/// ```
///
/// The HTTP API refuses where the CLI falls back. A terminal user sees the
/// `unknown` they produced; an approval clicked in a browser would carry it
/// with nobody watching. `ROCKY_SESSION_SOURCE=http_api` is set by the
/// server on its job children (`api::job_subprocess_command`). The MCP
/// `approve_plan_id` path calls the same core without that variable, so it
/// keeps the `Local` / `unknown` behaviour.
pub(crate) fn review_approver(
    session_source: rocky_core::state::SessionSource,
    git_identity: Result<ApproverIdentity>,
) -> Result<ApproverIdentity> {
    use rocky_core::state::SessionSource;
    match session_source {
        SessionSource::HttpApi => match git_identity {
            // A git config that literally says `unknown` names nobody either.
            Ok(identity) if identity.email.trim().eq_ignore_ascii_case("unknown") => bail!(
                "{APPROVER_IDENTITY_UNRESOLVED}: refusing to approve over the HTTP API because \
                 the server's git identity is the placeholder `{}`, which names nobody. Set \
                 `git config --global user.email <addr>` for the user running `rocky serve`, \
                 or approve in a terminal with `rocky review <plan-id> --approve`.",
                identity.email.trim()
            ),
            Ok(identity) => Ok(ApproverIdentity {
                source: crate::output::ApproverSource::HttpApi,
                ..identity
            }),
            Err(e) => bail!(
                "{APPROVER_IDENTITY_UNRESOLVED}: refusing to approve over the HTTP API because \
                 the server's git identity cannot be read ({e:#}). The marker would name an \
                 `unknown` approver. Set `git config --global user.email <addr>` for the user \
                 running `rocky serve`, or approve in a terminal with `rocky review <plan-id> \
                 --approve`."
            ),
        },
        SessionSource::Cli | SessionSource::Dagster | SessionSource::Lsp => Ok(git_identity
            .unwrap_or_else(|_| ApproverIdentity {
                email: "unknown".to_string(),
                name: None,
                host: "unknown".to_string(),
                source: crate::output::ApproverSource::Local,
            })),
    }
}

/// Test-support: an approval by an unnamed human, as a terminal user with no
/// `--principal-id` would make it.
#[cfg(test)]
pub(crate) fn test_approval() -> Option<ApprovalContext> {
    Some(ApprovalContext {
        actor: PrincipalRef::unnamed(),
        principal: PolicyPrincipal::Human,
    })
}

/// Test-support: write a WELL-FORMED review marker naming `plan_id`, exactly
/// as `rocky review --approve` would. Since the apply gate parses and matches
/// the marker (FF-WP1), test fixtures can no longer plant a bare `{}` — they
/// go through this so "approved" in a test means what it means in production.
#[cfg(test)]
pub(crate) fn write_test_review_marker(root: &Path, plan_id: &str) {
    let marker = ReviewMarker {
        decision_ref: None,
        plan_id: plan_id.to_string(),
        reviewed_at: Utc::now(),
        base_ref: "HEAD".to_string(),
        breaking_change_count: 0,
        approver: ApproverIdentity {
            email: "dev@example.com".to_string(),
            name: Some("Dev".to_string()),
            host: "localhost".to_string(),
            source: crate::output::ApproverSource::Local,
        },
    };
    write_review_marker(root, plan_id, &marker).expect("test marker write");
}

/// Compute the typed `rocky review <plan-id> --status` payload — the runner's
/// marker oracle.
///
/// Reads the plan (integrity-checked — a tampered plan file errors here, it
/// does not report a status) and classifies the marker via
/// [`review_marker_state`]. An absent marker is `reviewed: false`; a marker
/// that is malformed or names a different plan is an ERROR (the same distinct
/// refusal the apply gate raises), never a silent `false` a polling runner
/// would wait on forever.
///
/// It opens no state store, so `approved_by` is always absent. The fulfillment
/// loop calls this one while it holds its own store. To show the approver,
/// call [`compute_review_status_with_approver`].
pub fn compute_review_status(
    root: &Path,
    plan_id: &str,
) -> Result<crate::output::ReviewStatusOutput> {
    review_status_and_row_key(root, plan_id).map(|(status, _)| status)
}

/// [`compute_review_status`], plus the person the approval row names.
///
/// Display only. A store or a row that cannot be read leaves `approved_by`
/// absent and never changes `reviewed`.
pub fn compute_review_status_with_approver(
    root: &Path,
    state_path: &Path,
    plan_id: &str,
) -> Result<crate::output::ReviewStatusOutput> {
    let (mut status, row_key) = review_status_and_row_key(root, plan_id)?;
    status.approved_by = row_key.and_then(|key| approved_by(state_path, plan_id, &key));
    Ok(status)
}

/// The redb cache budget for reading one approval row: open, read, drop.
const APPROVAL_ROW_CACHE_BYTES: usize = 1 << 20;

/// The person that the approval row under `row_key` names, or `None` when that
/// is unknown here.
///
/// The marker is a project file, so it can hold any key. The row must be an
/// approval of this plan. There is no fallback to another row of the plan: it
/// could name someone who did not make the approval the marker stands for.
fn approved_by(
    state_path: &Path,
    plan_id: &str,
    row_key: &str,
) -> Option<crate::output::ApprovedBy> {
    let row = StateStore::open_read_only_or_empty_with_cache(state_path, APPROVAL_ROW_CACHE_BYTES)
        .and_then(|store| store.policy_decision(row_key));
    match row {
        Ok(Some(row)) if row.plan_id == plan_id && row.approval.is_some() => {
            row.principal_ref.map(Into::into)
        }
        Ok(_) => None,
        Err(error) => {
            tracing::warn!(
                target: "rocky::review",
                plan_id,
                %error,
                "cannot read the approval row, so the approver is unknown"
            );
            None
        }
    }
}

/// The status, and the key of the approval row the marker points to. Both come
/// from one read of the marker.
fn review_status_and_row_key(
    root: &Path,
    plan_id: &str,
) -> Result<(crate::output::ReviewStatusOutput, Option<String>)> {
    let plan = read_plan(root, plan_id)
        .with_context(|| format!("failed to read plan '{plan_id}' for status"))?;
    let product_id = plan
        .payload
        .get("product_id")
        .and_then(|v| v.as_str())
        .map(str::to_string);
    let spec_digest = plan
        .payload
        .get("spec_digest")
        .and_then(|v| v.as_str())
        .map(str::to_string);

    let (reviewed, reviewed_at, approver, breaking_change_count, row_key) =
        match review_marker_state(root, plan_id) {
            ReviewMarkerState::Absent => (false, None, None, None, None),
            ReviewMarkerState::Approved(marker) => (
                true,
                Some(marker.reviewed_at),
                Some(marker.approver),
                Some(marker.breaking_change_count as u64),
                marker.decision_ref,
            ),
            ReviewMarkerState::Invalid { reason } => bail!(
                "review marker for plan '{plan_id}' is invalid: {reason}. A truncated or \
                 mispasted marker never approves — re-approve with \
                 `rocky review {plan_id} --approve` to rewrite it atomically."
            ),
        };

    let status = crate::output::ReviewStatusOutput {
        version: VERSION.to_string(),
        command: "review_status".to_string(),
        plan_id: plan_id.to_string(),
        kind: plan.kind.to_string(),
        reviewed,
        reviewed_at,
        approver,
        approved_by: None,
        breaking_change_count,
        product_id,
        spec_digest,
    };
    Ok((status, row_key))
}

/// The person behind an approval, in words. An absent person is unknown, and
/// is never read as the git identity beside it.
pub(crate) fn approved_by_line(approved_by: Option<&crate::output::ApprovedBy>) -> String {
    use rocky_core::config::PrincipalIdSource;
    let Some(person) = approved_by else {
        return "unknown (no readable approval row)".to_string();
    };
    match person.source {
        PrincipalIdSource::ServeToken => {
            format!("{} (rocky serve checked their token)", person.id)
        }
        PrincipalIdSource::Flag | PrincipalIdSource::Env => {
            format!("{} (named by the caller, not checked)", person.id)
        }
        PrincipalIdSource::McpProfile => format!("{} (an MCP server)", person.id),
        PrincipalIdSource::Default => "no named person".to_string(),
    }
}

/// Execute `rocky review <plan-id> --status`.
pub fn run_review_status(state_path: &Path, plan_id: &str, output_json: bool) -> Result<()> {
    let cwd = std::env::current_dir().context("failed to get current working directory")?;
    let output = compute_review_status_with_approver(&cwd, state_path, plan_id)?;
    if output_json {
        crate::output::print_json(&output)?;
    } else {
        let state = if output.reviewed {
            format!(
                "approved{}",
                output
                    .reviewed_at
                    .map(|t| format!(" at {t}"))
                    .unwrap_or_default()
            )
        } else {
            "pending review".to_string()
        };
        println!("plan {} ({}): {state}", output.plan_id, output.kind);
        if let Some(approver) = &output.approver {
            for line in approver_lines(approver, output.approved_by.as_ref()) {
                println!("  {line}");
            }
        }
        if let (Some(product), Some(digest)) = (&output.product_id, &output.spec_digest) {
            println!("  product: {product} @ {digest}");
        }
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// `rocky review --queue` — the pending-review work queue
// ---------------------------------------------------------------------------

/// Upper bound on decision history scanned when building the queue.
const MAX_HISTORY_SCAN: usize = 10_000;

/// Human-readable description of the queue ordering.
const QUEUE_RANKING: &str = "blast_radius × change_class × staleness";

/// Execute `rocky review --queue`.
///
/// Lists every `require_review` policy decision not yet cleared by a sign-off
/// marker, ranked so the change most in need of a human floats to the top. The
/// approval path is unchanged: each entry names the `rocky review <plan_id>
/// --approve` command that clears it.
pub fn run_review_queue(
    config_path: &Path,
    state_path: &Path,
    models_dir: &Path,
    output_json: bool,
) -> Result<()> {
    let cwd = std::env::current_dir().context("failed to get current working directory")?;
    run_review_queue_in(&cwd, config_path, state_path, models_dir, output_json)
}

/// Inner implementation — takes an explicit `root` (for the marker check) so
/// tests can drive it without touching the process cwd.
pub(crate) fn run_review_queue_in(
    root: &Path,
    config_path: &Path,
    state_path: &Path,
    models_dir: &Path,
    output_json: bool,
) -> Result<()> {
    let output = compute_review_queue(root, config_path, state_path, models_dir)?;

    if output_json {
        print_json(&output)?;
    } else {
        render_queue_text(&output);
    }
    Ok(())
}

/// Build the ranked pending-review queue without rendering it.
///
/// The reusable core behind both `rocky review --queue` and the governor's
/// `review_queue` MCP tool. `root` locates the sign-off markers that clear an
/// escalation and the plan files that make one approvable; the CLI resolves it
/// from the process cwd, the MCP server passes its project root. Reads only —
/// no stdout.
pub fn compute_review_queue(
    root: &Path,
    config_path: &Path,
    state_path: &Path,
    models_dir: &Path,
) -> Result<ReviewQueueOutput> {
    let decisions: Vec<PolicyDecisionRecord> = if state_path.exists() {
        let store = StateStore::open_read_only(state_path)
            .with_context(|| format!("failed to open state store at {}", state_path.display()))?;
        store
            .list_policy_decisions()
            .context("failed to read the policy-decision ledger")?
    } else {
        Vec::new()
    };

    let (pending, excluded_non_plan_rows) = build_queue(
        root,
        config_path,
        state_path,
        models_dir,
        &decisions,
        Utc::now(),
        MAX_HISTORY_SCAN,
    )?;

    Ok(ReviewQueueOutput {
        version: VERSION.to_string(),
        command: "review".to_string(),
        ranking: QUEUE_RANKING.to_string(),
        total: pending.len() as u64,
        excluded_non_plan_rows,
        pending,
    })
}

/// Assemble the ranked queue from the decision ledger, scanning at most the
/// `max_scan` **newest** ledger rows. Returns the ranked entries plus the
/// count of outstanding escalations excluded because no plan file backs them.
/// Factored out (with an injectable scan cap) so the ranking and the cap
/// semantics are unit-testable without a state store.
///
/// Refuses when `rocky.toml` is present and does not load (#1702). An absent
/// `rocky.toml` is still fine — it ranks against a cold schema cache, as it
/// always did.
#[allow(clippy::too_many_arguments)]
fn build_queue(
    root: &Path,
    config_path: &Path,
    state_path: &Path,
    models_dir: &Path,
    decisions: &[PolicyDecisionRecord],
    now: DateTime<Utc>,
    max_scan: usize,
) -> Result<(Vec<ReviewQueueEntry>, u64)> {
    // Read the config FIRST — before the outstanding-selection short-circuit
    // below, and before the compile. `rocky review --queue` refuses a
    // present-but-unloadable `rocky.toml`, full stop; the refusal must not
    // depend on whether the ledger happens to hold a pending row today. The
    // cost is one read-only schema-cache scan on an otherwise-empty queue,
    // which is the price of a rule with no exceptions.
    //
    // The loader is the credential-tolerant one (`load_optional_project_config`
    // under `load_project_source_schemas`): `rocky review --queue` reads the
    // state store and compiles offline, and opens no warehouse connection.
    let source_schemas =
        crate::source_schemas::load_project_source_schemas(config_path, state_path, None)?;

    // Scan the NEWEST `max_scan` rows (matching `list_runs` newest-first
    // convention) so a long-lived ledger never ages genuinely-pending
    // escalations out of the queue. "Newest" is insertion order, not the
    // storage order: a row written after the clock stepped back sorts early
    // by timestamp but must not fall out of the cap (#2293).
    let mut newest_first: Vec<&PolicyDecisionRecord> = decisions.iter().collect();
    newest_first.sort_by_key(|d| std::cmp::Reverse(ledger_order(d)));
    let (outstanding, excluded_non_plan) = select_outstanding(
        newest_first.into_iter().take(max_scan),
        |plan_id| ai_plan_is_reviewed(root, plan_id),
        |plan_id| plan_file_path(root, plan_id).exists(),
    );
    if outstanding.is_empty() {
        return Ok((Vec::new(), excluded_non_plan));
    }

    // One compile serves every model's blast radius. A COMPILE failure still
    // leaves every blast radius unknown (weight-and-staleness-only ranking)
    // rather than failing the whole queue — that degrade is deliberate and
    // unchanged. Only the config leg above refuses, and it already ran.
    let compiled = compile_project_with_schemas(
        source_schemas,
        models_dir,
        &super::compile::target_dialects_at(config_path),
    )
    .ok();

    // Whether the samples route would get past its own front door for this
    // project: the strict config loader, the adapter registry, and pipeline
    // resolution with no `pipeline` parameter (the UI sends none). The queue
    // itself tolerates an unset credential and an absent config on purpose;
    // the route does not, and a queue that offered a read there would be
    // advertising an answer the route cannot give (#1815, review round
    // three). Decided once; it is the project's, not a row's.
    let route_front_door_open = rocky_core::config::load_rocky_config(config_path)
        .ok()
        .filter(|cfg| crate::registry::AdapterRegistry::from_config(cfg).is_ok())
        .is_some_and(|cfg| crate::registry::resolve_pipeline(&cfg, None).is_ok());

    let mut entries: Vec<ReviewQueueEntry> = outstanding
        .into_iter()
        .map(|d| {
            // One derivation serves both the ranking and the entry's `models`,
            // so what a consumer is told the row stands for is exactly what
            // the blast radius was computed over.
            let models = queue_graph_keys(d, compiled.as_ref());
            // What the samples route would read for this row, decided by the
            // route's own admission (`preview_rows::admit_model`) and not by
            // any consumer's reading of a name. `models` ranks and audits;
            // only this licenses an offer to read (#1815).
            let preview_model = match (models.as_slice(), compiled.as_ref()) {
                ([only], Some(result)) if route_front_door_open => {
                    crate::commands::preview_rows::admit_model(result, models_dir, only)
                        .ok()
                        .map(|_| only.clone())
                }
                _ => None,
            };
            // Deduplicated union, all-or-nothing: an absent member makes the
            // whole answer unknown rather than a partial count dressed as a
            // measurement, and no members at all is unknown too. See
            // `blast_radius_union` for why union and not `max`, and why the
            // plan's own models stay in.
            let blast_radius = compiled
                .as_ref()
                .and_then(|r| blast_radius_union(r, models.iter().map(String::as_str)))
                .map(|reached| reached.len() as u64);
            let change_class_weight = change_class_weight(d.capability);
            let staleness_seconds = (now - d.timestamp).num_seconds().max(0);
            let score = queue_score(blast_radius, change_class_weight, staleness_seconds);
            ReviewQueueEntry {
                plan_id: d.plan_id.clone(),
                decision_ref: format!("{}|{}|{}", d.timestamp.to_rfc3339(), d.plan_id, d.model),
                timestamp: d.timestamp.to_rfc3339(),
                principal: d.principal,
                principal_id: d.principal_ref.as_ref().map(|r| r.id.to_string()),
                capability: d.capability,
                model: d.model.clone(),
                models,
                preview_model,
                rule_id: d.rule_id,
                reason: d.reason.clone(),
                blast_radius,
                change_class_weight,
                staleness_seconds,
                score,
                approve_command: format!("rocky review {} --approve", d.plan_id),
            }
        })
        .collect();

    // Highest score first; deterministic tie-break on plan_id then model.
    entries.sort_by(|a, b| {
        b.score
            .total_cmp(&a.score)
            .then_with(|| a.plan_id.cmp(&b.plan_id))
            .then_with(|| a.model.cmp(&b.model))
    });
    Ok((entries, excluded_non_plan))
}

/// Whether `d` is an operational `deny` (the fail-closed floor, or a freeze)
/// rather than a policy verdict.
///
/// `fail_closed` answers it for a row this binary wrote. A legacy row (written
/// before the field, or by an older binary on a shared ledger) has no field
/// and reads `false`, so the floor's fixed reason text
/// ([`FAIL_CLOSED_FLOOR_MARKER`]) marks it too. A legacy freeze deny carries
/// no such fixed text that tells it from a policy deny, so it still reads as
/// policy.
fn is_fail_closed_deny(d: &PolicyDecisionRecord) -> bool {
    d.fail_closed || d.reason.contains(FAIL_CLOSED_FLOOR_MARKER)
}

/// The pending escalations to surface: the latest `require_review` decision
/// per `(plan_id, model)` whose plan has not yet been signed off **and whose
/// plan actually exists to be approved**.
///
/// A re-evaluated plan appends a fresh ledger row each time, so the queue
/// keeps only the newest row per `(plan_id, model)` — current state, not
/// history — and drops any whose plan already carries a review marker
/// (`is_reviewed`).
///
/// Decision-only custody rows never map to a persisted plan: the MCP draft
/// tools file refusals under `draft:*` / `draft-contract:*` / `draft-check:*`
/// ids and the drift auto-apply path files evaluations under
/// `autoapply:<run_id>`. Nothing can approve those (`rocky review` bails at
/// `read_plan`), so surfacing them would pollute the queue with permanently
/// unclearable entries. The `plan_exists` probe drops them from the *queue*
/// while they remain in the *ledger* (the audit history); the count of
/// dropped rows is returned so the queue can say so.
///
/// Pure over the ledger + the two predicates so the dedup/filter logic is
/// testable without a state store. Accepts any iteration order — the dedup
/// keeps the newest row per key regardless.
pub(crate) fn select_outstanding<'a>(
    decisions: impl IntoIterator<Item = &'a PolicyDecisionRecord>,
    is_reviewed: impl Fn(&str) -> bool,
    plan_exists: impl Fn(&str) -> bool,
) -> (Vec<&'a PolicyDecisionRecord>, u64) {
    let mut latest: BTreeMap<(&str, &str), &PolicyDecisionRecord> = BTreeMap::new();
    // A policy `deny` supersedes an older `require_review`: policy tightened
    // and the plan re-ran, so approving the old escalation is moot (#1829).
    // Two kinds of `deny` row are left out of the pick, so they neither queue
    // nor supersede:
    //   - a fail-closed deny (`fail_closed`): the gate could not read the
    //     ledger snapshot, or an active freeze forced the deny; neither says
    //     anything about the plan. Letting it
    //     supersede hid an escalation the policy still required until someone
    //     retried the mutation (#1815, review round three);
    //   - a deny that is not an evaluation (freeze or verify-after custody):
    //     its `deny` is an administrative or verification verdict.
    // A row written before `fail_closed` existed (or by an older binary on a
    // shared ledger) lacks the field; see `is_fail_closed_deny` for how the
    // floor's own text still marks it.
    for d in decisions.into_iter().filter(|d| {
        d.effect != PolicyEffect::Deny || (d.is_evaluation() && !is_fail_closed_deny(d))
    }) {
        latest
            .entry((d.plan_id.as_str(), d.model.as_str()))
            .and_modify(|cur| {
                if ledger_order(d) > ledger_order(cur) {
                    *cur = d;
                }
            })
            .or_insert(d);
    }
    let mut excluded_non_plan: u64 = 0;
    let outstanding = latest
        .into_values()
        // The LATEST of `require_review`, `allow` and a policy `deny` per key
        // decides. A `require_review` that a later `allow` or policy `deny`
        // for the same (plan, model) superseded is history: policy loosened, the plan re-ran, approving
        // it is moot. Filtering to `require_review` BEFORE picking the
        // latest kept such rows approvable (#1815, review round two).
        .filter(|d| d.effect == PolicyEffect::RequireReview)
        .filter(|d| !is_reviewed(&d.plan_id))
        .filter(|d| {
            if plan_exists(&d.plan_id) {
                true
            } else {
                excluded_non_plan += 1;
                false
            }
        })
        .collect();
    (outstanding, excluded_non_plan)
}

/// The order that says which of two ledger rows is the later one: insertion
/// order first, the timestamp only to place rows from before `seq` existed
/// (`seq == 0`, which sort before every stamped row).
///
/// The timestamp alone is wrong after a clock rollback: a row written after
/// the clock stepped back carries the earlier time, so a timestamp pick keeps
/// the older row (#2293).
pub(crate) fn ledger_order(d: &PolicyDecisionRecord) -> (u64, chrono::DateTime<chrono::Utc>) {
    (d.seq, d.timestamp)
}

/// The graph keys a queue row stands for — what the ranking resolves and what
/// the entry reports as `models`, from one derivation so the two cannot drift.
///
/// The recorded set when there is one: producers write it when they know
/// their subject is a compiled model (the apply-time gate, since #1815) or
/// which models a plan-level escalation covers (#1766). Otherwise the row's
/// bare `model` is a key only if the compiled graph has it. Nothing about the
/// string itself can say: the same field holds a compiled model's name, a
/// replication target's table name (gated under bare `apply`, never a model)
/// and, on a pre-v28 plan-level row, a label — and a model name may carry a
/// dot (`v2.fct_orders`), so an identifier check fails both ways. Two rules
/// were tried and rejected on the record: the capability (the gate records
/// ordinary rows with the plan's capability) and identifier syntax (admits a
/// replication target, rejects a dotted name).
///
/// No keys means unknown: a subject no graph can name, a model since removed,
/// a compile that failed, or a row from before its producer recorded the set.
/// `graph_keys` is deliberately not used here: it also yields the label, on
/// purpose, so `audit --for` can match it.
///
/// **The producer's word stands.** A row whose producer recorded its set
/// (`keys_recorded`) is taken as written, an empty set included: the gate
/// wrote "no compiled model" for a replication target, and resolving its
/// bare name against the graph anyway turned a target called `orders` into
/// the compiled model `orders` and offered its rows (#1815, review round
/// seven). Only a row that never said — pre-v29 — is resolved by the graph.
fn queue_graph_keys(
    d: &PolicyDecisionRecord,
    compiled: Option<&rocky_compiler::compile::CompileResult>,
) -> Vec<String> {
    if !d.models.is_empty() || d.keys_recorded {
        return d.models.clone();
    }
    let in_graph = compiled.is_some_and(|r| r.semantic_graph.model_schema(&d.model).is_some());
    if in_graph {
        vec![d.model.clone()]
    } else {
        Vec::new()
    }
}

/// Record the "this plan awaits review" escalation for an unconditionally
/// review-gated plan (gc / backfill / restore) at **plan creation**.
///
/// Those plans never pass through `evaluate_apply_policy` before their apply
/// bails on the missing review marker, so without this row the decision-driven
/// review queue (and the governor's MCP approve path) would never list them —
/// even though `compute_review` was built to approve them. One plan-level row
/// (a representative `model` summary, not one row per affected model) keeps
/// the ledger lean.
///
/// `model_summary` is the human label — `"backfill: 3 model(s)"` — and is what
/// the queue and the `decision_ref` display. `models` carries the graph keys
/// behind it. The two are separate on purpose: the summary is not a model name,
/// so a ranking or a `--for <model>` match that reads it finds nothing (#1766).
/// Pass every model the plan touches; passing an empty slice records the row
/// with no keys, which reads back as "blast radius unknown" — honest, but it
/// forfeits the ranking, so do it only when the set genuinely cannot be
/// resolved.
///
/// Best-effort like every other ledger write: the review-marker gate at apply
/// is the safety boundary, the ledger is the trail — a locked or unreadable
/// state store must not fail plan creation.
#[allow(clippy::too_many_arguments)]
pub(crate) fn record_plan_review_escalation(
    state_path: &Path,
    plan_id: &str,
    principal: PolicyPrincipal,
    actor: &rocky_core::config::PrincipalRef,
    capability: PolicyCapability,
    model_summary: &str,
    models: Vec<String>,
    reason: &str,
) {
    let record = PolicyDecisionRecord {
        approval: None,
        seq: 0,
        // The plan-level writer names its set on purpose.
        keys_recorded: true,
        fail_closed: false,
        models,
        timestamp: Utc::now(),
        plan_id: plan_id.to_string(),
        principal,
        capability,
        model: model_summary.to_string(),
        effect: PolicyEffect::RequireReview,
        rule_id: None,
        reason: reason.to_string(),
        verify_after: Vec::new(),
        auto_apply: None,
        principal_ref: Some(actor.clone()),
    };
    let written = StateStore::open(state_path).and_then(|s| s.record_policy_decision(&record));
    if let Err(e) = written {
        tracing::warn!(
            target: "rocky::review",
            plan_id,
            error = %e,
            "failed to record the plan's review escalation to the ledger (continuing) — \
             the plan is still review-gated at apply, but the review queue will not list it"
        );
    }
}

/// Composite priority score: `(blast + 1) × change_class_weight ×
/// (1 + staleness_hours)`. Higher sorts first. An unknown blast radius
/// contributes as zero so the entry still ranks on class and age rather than
/// dropping out.
///
/// **What "unknown" covers**, stated in full because an earlier version of this
/// comment named only the first two and was therefore false: the project failed
/// to compile; the model is gone from the graph; the row is a pre-v28
/// plan-level escalation, which recorded no model set and whose `model` is a
/// label no graph resolves; or the row named models and **any one of them** is
/// absent. That last case is all-or-nothing on purpose — a partly resolvable
/// plan is unknown, not a small number. Zero is the ranking's honest floor for
/// every one of those, and it is not a measured radius of zero, which is
/// `Some(0)` and means the plan really does reach nothing.
fn queue_score(blast_radius: Option<u64>, change_class_weight: u32, staleness_seconds: i64) -> f64 {
    let staleness_factor = 1.0 + (staleness_seconds.max(0) as f64 / 3600.0);
    (blast_radius.unwrap_or(0) + 1) as f64 * f64::from(change_class_weight) * staleness_factor
}

/// Change-class weight for the ranking: a breaking schema change outranks a
/// bare mutating verb, which outranks an additive / value-only change.
fn change_class_weight(capability: PolicyCapability) -> u32 {
    match capability {
        PolicyCapability::SchemaChangeBreaking => 3,
        PolicyCapability::Apply | PolicyCapability::Promote | PolicyCapability::Backfill => 2,
        _ => 1,
    }
}

/// Render the queue as a concise human-readable list.
fn render_queue_text(out: &ReviewQueueOutput) {
    if out.pending.is_empty() {
        println!("review queue: no escalations awaiting review");
        render_excluded_note(out.excluded_non_plan_rows);
        return;
    }
    println!(
        "review queue: {} escalation(s) awaiting review (ranked by {})",
        out.total, out.ranking
    );
    render_excluded_note(out.excluded_non_plan_rows);
    for (i, e) in out.pending.iter().enumerate() {
        let blast = e
            .blast_radius
            .map(|b| format!("{b} downstream"))
            .unwrap_or_else(|| "blast radius unknown".to_string());
        let principal = serde_json::to_value(e.principal)
            .ok()
            .and_then(|v| v.as_str().map(str::to_string))
            .unwrap_or_default();
        // `class(id)`, e.g. `agent(mcp-worker)`; a row from before ids
        // existed reads `human(unrecorded)`.
        let principal = format!(
            "{principal}({})",
            e.principal_id
                .as_deref()
                .unwrap_or(rocky_core::config::PRINCIPAL_ID_UNRECORDED)
        );
        println!(
            "  {}. {} ({}) — {}, waited {}s [score {:.1}]",
            i + 1,
            e.model,
            principal,
            blast,
            e.staleness_seconds,
            e.score,
        );
        println!("     {}", e.reason);
        // The label above is display text; on a plan-level row the names are
        // in `models`, and the JSON carries them, so the text does too.
        if e.models.as_slice() != std::slice::from_ref(&e.model) {
            let listed = if e.models.is_empty() {
                "none the compiled graph can name".to_string()
            } else {
                e.models.join(", ")
            };
            println!("     models: {listed}");
        }
        println!("     approve: {}", e.approve_command);
    }
}

/// One-line footnote for custody rows the queue excluded because no plan file
/// backs them (nothing to approve). Silent when there are none.
fn render_excluded_note(excluded: u64) {
    if excluded > 0 {
        println!(
            "  ({excluded} decision-only custody row(s) excluded — no persisted plan to approve; \
             they remain in `rocky audit`)"
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::commands::approval_scope::approval_scope;
    use crate::output::ApproverSource;

    fn git_identity_for_test() -> Result<ApproverIdentity> {
        Ok(ApproverIdentity {
            email: "ops@example.com".to_string(),
            name: Some("Ops".to_string()),
            host: "laptop".to_string(),
            source: ApproverSource::Local,
        })
    }

    /// The approver table, every row. Over the HTTP API the identity is
    /// kept and the source becomes `HttpApi`; an unreadable identity
    /// REFUSES there, while every other session keeps the `unknown`
    /// fallback.
    #[test]
    fn review_approver_stamps_http_api_and_refuses_an_unresolved_identity() {
        use rocky_core::state::SessionSource;
        let approver =
            review_approver(SessionSource::HttpApi, git_identity_for_test()).expect("resolved");
        assert_eq!(approver.source, ApproverSource::HttpApi);
        assert_eq!(approver.email, "ops@example.com");
        assert_eq!(approver.name.as_deref(), Some("Ops"));

        let err = review_approver(
            SessionSource::HttpApi,
            Err(anyhow::anyhow!("git user.email is not configured")),
        )
        .expect_err("no identity over the HTTP API must refuse");
        let msg = format!("{err:#}");
        assert!(msg.starts_with(APPROVER_IDENTITY_UNRESOLVED), "{msg}");
        assert!(msg.contains("user.email"), "{msg}");

        for source in [
            SessionSource::Cli,
            SessionSource::Dagster,
            SessionSource::Lsp,
        ] {
            let approver = review_approver(source, git_identity_for_test()).unwrap();
            assert_eq!(approver.source, ApproverSource::Local, "{source:?}");
            let approver = review_approver(source, Err(anyhow::anyhow!("no git"))).unwrap();
            assert_eq!(approver.email, "unknown", "{source:?}");
            assert_eq!(approver.source, ApproverSource::Local, "{source:?}");
        }
    }

    /// A git config whose email is literally `unknown` (any case, any
    /// surrounding space) is the placeholder the CLI writes when it has no
    /// identity. Over the HTTP API it refuses like an unreadable identity;
    /// the CLI keeps it.
    #[test]
    fn review_approver_refuses_a_literal_unknown_email_over_the_http_api() {
        use rocky_core::state::SessionSource;
        for email in ["unknown", "Unknown", " UNKNOWN "] {
            let identity = Ok(ApproverIdentity {
                email: email.to_string(),
                name: None,
                host: "laptop".to_string(),
                source: ApproverSource::Local,
            });
            let err = review_approver(SessionSource::HttpApi, identity)
                .expect_err("a literal `unknown` email must refuse over the HTTP API");
            let msg = format!("{err:#}");
            assert!(msg.starts_with(APPROVER_IDENTITY_UNRESOLVED), "{msg}");
        }
        let near_miss = Ok(ApproverIdentity {
            email: "unknown@example.com".to_string(),
            name: None,
            host: "laptop".to_string(),
            source: ApproverSource::Local,
        });
        let approver = review_approver(SessionSource::HttpApi, near_miss).expect("a real address");
        assert_eq!(approver.email, "unknown@example.com");
        let cli = Ok(ApproverIdentity {
            email: "unknown".to_string(),
            name: None,
            host: "laptop".to_string(),
            source: ApproverSource::Local,
        });
        assert_eq!(
            review_approver(SessionSource::Cli, cli).unwrap().email,
            "unknown"
        );
    }

    /// **The production read.** Under `ROCKY_SESSION_SOURCE=http_api` (what
    /// the server sets on its job children) a marker-only approval writes a
    /// marker whose approver source is `http_api`, or refuses and writes
    /// nothing. Which one depends on this machine's git identity, so the
    /// test asserts the branch that identity selects, and both branches
    /// assert something.
    #[tokio::test]
    async fn an_http_api_approval_writes_http_api_or_refuses_without_a_marker() {
        let _env = crate::testing::lock_pipes_env();
        // SAFETY: serialized by the pipes-env lock, which every reader of
        // ROCKY_SESSION_SOURCE takes; restored below.
        let previous = std::env::var_os("ROCKY_SESSION_SOURCE");
        unsafe { std::env::set_var("ROCKY_SESSION_SOURCE", "http_api") };
        let dir = tempfile::tempdir().unwrap();
        let plan_id = "c".repeat(64);
        let state = dir.path().join("state.redb");
        let result = compute_review_marker_only(
            dir.path(),
            Path::new("rocky.toml"),
            Some(&state),
            &plan_id,
            test_approval(),
            &PlanKind::Gc,
            |_, _| Ok(()),
        )
        .await;
        unsafe {
            match previous {
                Some(v) => std::env::set_var("ROCKY_SESSION_SOURCE", v),
                None => std::env::remove_var("ROCKY_SESSION_SOURCE"),
            }
        }
        match crate::commands::branch::approver_identity_pub() {
            Ok(identity) => {
                let output = result.expect("an identity resolves, so the approval lands");
                let ReviewMarkerState::Approved(marker) = review_marker_state(dir.path(), &plan_id)
                else {
                    panic!("the marker must parse and name the plan");
                };
                assert_eq!(marker.approver.source, ApproverSource::HttpApi);
                assert_eq!(marker.approver.email, identity.email);
                // The marker names the ledger row written with it.
                assert!(marker.decision_ref.is_some());
                assert_eq!(marker.decision_ref, output.decision_ref);
            }
            Err(_) => {
                let err = result.expect_err("no identity over the HTTP API must refuse");
                assert!(format!("{err:#}").contains(APPROVER_IDENTITY_UNRESOLVED));
                assert!(matches!(
                    review_marker_state(dir.path(), &plan_id),
                    ReviewMarkerState::Absent
                ));
            }
        }
    }

    /// Markers written before `http_api` existed parse unchanged, and a new
    /// marker carrying it round-trips. `review --status` shows the channel.
    #[test]
    fn old_and_new_markers_parse_and_status_names_the_channel() {
        let dir = tempfile::tempdir().unwrap();
        let plan_id = "d".repeat(64);
        let old = serde_json::json!({
            "plan_id": plan_id,
            "reviewed_at": "2026-09-01T12:00:00Z",
            "base_ref": "HEAD",
            "breaking_change_count": 0,
            "approver": {"email": "dev@example.com", "name": "Dev", "host": "box", "source": "local"}
        });
        let path = review_marker_path(dir.path(), &plan_id);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, serde_json::to_vec(&old).unwrap()).unwrap();
        let ReviewMarkerState::Approved(marker) = review_marker_state(dir.path(), &plan_id) else {
            panic!("an old marker must still approve");
        };
        assert_eq!(marker.approver.source, ApproverSource::Local);
        assert_eq!(
            approver_lines(&marker.approver, None),
            [
                "approved locally",
                "approver: unknown (no readable approval row)",
                "git identity: dev@example.com (the terminal user's)",
            ]
        );

        let mut new = old.clone();
        new["approver"]["source"] = serde_json::json!("http_api");
        std::fs::write(&path, serde_json::to_vec(&new).unwrap()).unwrap();
        let ReviewMarkerState::Approved(marker) = review_marker_state(dir.path(), &plan_id) else {
            panic!("a new marker must approve");
        };
        assert_eq!(marker.approver.source, ApproverSource::HttpApi);
        assert_eq!(
            approver_lines(
                &marker.approver,
                Some(&crate::output::ApprovedBy {
                    id: "alice".to_string(),
                    source: rocky_core::config::PrincipalIdSource::ServeToken,
                    verified: false,
                })
            ),
            [
                "approved over the HTTP API",
                "approver: alice (rocky serve checked their token)",
                "git identity: dev@example.com (the server's)",
            ]
        );
        assert_eq!(
            serde_json::to_value(&marker).unwrap()["approver"]["source"],
            "http_api"
        );
    }

    #[tokio::test]
    async fn approval_discloses_drops_before_marker_and_refuses_failed_review() -> anyhow::Result<()>
    {
        let dir = tempfile::tempdir()?;
        let root = dir.path();
        let models = root.join("models");
        std::fs::create_dir(&models)?;
        std::fs::write(models.join("switch.sql"), "SELECT 1 AS id\n")?;
        let sidecar = models.join("switch.toml");
        std::fs::write(
            &sidecar,
            "name = \"switch\"\ndrop_existing_kind = \"table\"\n[strategy]\ntype = \"view\"\n[target]\ncatalog = \"\"\nschema = \"main\"\n",
        )?;
        let config = root.join("rocky.toml");
        std::fs::write(
            &config,
            "[adapter.default]\ntype = \"duckdb\"\ndatabase = \":memory:\"\n",
        )?;
        let run_plan: RunPlan = serde_json::from_value(
            serde_json::json!({"parallel": 1, "models_dir": "models", "model": "switch"}),
        )?;
        let capabilities = super::super::plan::compute_embedded_capabilities(
            &config,
            &models,
            "HEAD",
            Some(&root.join("state.redb")),
            None,
            false,
        )?;
        let id = crate::plan_store::write_plan_governed(
            root,
            PlanKind::AiAuthored,
            &run_plan,
            PolicyPrincipal::Agent,
            capabilities,
        )?;
        let marker = review_marker_path(root, &id);
        let state = root.join("state.redb");
        let output = compute_review_with_disclosure(
            root,
            &config,
            Some(&state),
            &id,
            "HEAD",
            test_approval(),
            |drops, _| {
                assert!(!marker.exists(), "the marker must follow disclosure");
                assert_eq!(drops.len(), 1);
                assert_eq!(drops[0].drop_sql, "DROP TABLE IF EXISTS main.switch");
                Ok(())
            },
        )
        .await?;
        assert!(output.marker_written);
        std::fs::remove_file(&marker)?;
        std::fs::write(&sidecar, "invalid = [")?;
        let error = compute_review_with_state_path(
            root,
            &config,
            Some(&state),
            &id,
            "HEAD",
            test_approval(),
        )
        .await
        .expect_err("failed DROP review must refuse approval");
        // RD-048: the HEAD compile failure now refuses at the breaking-change
        // compare, before the DROP review runs.
        assert!(format!("{error:#}").contains("do not compile"));
        assert!(!marker.exists());
        Ok(())
    }

    #[tokio::test]
    async fn removed_model_refuses_approval_until_restored_with_drop_disclosed()
    -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let root = dir.path();
        let models = root.join("models");
        std::fs::create_dir(&models)?;
        let sql = models.join("switch.sql");
        let sidecar = models.join("switch.toml");
        std::fs::write(&sql, "SELECT 1 AS id\n")?;
        std::fs::write(
            &sidecar,
            "name = \"switch\"\ndrop_existing_kind = \"table\"\n[strategy]\ntype = \"view\"\n[target]\ncatalog = \"\"\nschema = \"main\"\n",
        )?;
        let config = root.join("rocky.toml");
        std::fs::write(
            &config,
            "[adapter.default]\ntype = \"duckdb\"\ndatabase = \":memory:\"\n",
        )?;
        let state = root.join("state.redb");
        let run_plan = RunPlan {
            models_dir: Some("models".to_string()),
            model: Some("switch".to_string()),
            ..serde_json::from_value(serde_json::json!({"parallel": 1}))?
        };
        let capabilities = super::super::plan::compute_embedded_capabilities(
            &config,
            &models,
            "HEAD",
            Some(&state),
            None,
            false,
        )?;
        assert!(capabilities.models_fingerprint.is_some());
        let id = crate::plan_store::write_plan_governed(
            root,
            PlanKind::AiAuthored,
            &run_plan,
            PolicyPrincipal::Agent,
            capabilities,
        )?;
        let marker = review_marker_path(root, &id);
        let saved_sql = std::fs::read(&sql)?;
        let saved_sidecar = std::fs::read(&sidecar)?;
        std::fs::remove_file(&sql)?;
        std::fs::remove_file(&sidecar)?;
        let error = compute_review_with_state_path(
            root,
            &config,
            Some(&state),
            &id,
            "HEAD",
            test_approval(),
        )
        .await
        .expect_err("a removed model must not be approved");
        assert!(
            error
                .to_string()
                .contains("the models changed since this plan was written; re-run `rocky plan`")
        );
        assert!(!marker.exists());

        std::fs::write(&sql, saved_sql)?;
        std::fs::write(&sidecar, saved_sidecar)?;
        let review = compute_review_with_state_path(
            root,
            &config,
            Some(&state),
            &id,
            "HEAD",
            test_approval(),
        )
        .await?;
        assert!(review.marker_written);
        assert_eq!(review.conditional_drops.len(), 1);
        assert_eq!(
            review.conditional_drops[0].drop_sql,
            "DROP TABLE IF EXISTS main.switch"
        );
        Ok(())
    }

    #[tokio::test]
    async fn model_restored_after_drop_snapshot_cannot_gain_approval() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let root = dir.path();
        let models = root.join("models");
        std::fs::create_dir(&models)?;
        let sql = models.join("switch.sql");
        let sidecar = models.join("switch.toml");
        std::fs::write(&sql, "SELECT 1 AS id\n")?;
        std::fs::write(
            &sidecar,
            "name = \"switch\"\ndrop_existing_kind = \"table\"\n[strategy]\ntype = \"view\"\n[target]\ncatalog = \"\"\nschema = \"main\"\n",
        )?;
        let config = root.join("rocky.toml");
        std::fs::write(
            &config,
            "[adapter.default]\ntype = \"duckdb\"\ndatabase = \":memory:\"\n",
        )?;
        let state = root.join("state.redb");
        let capabilities = super::super::plan::compute_embedded_capabilities(
            &config,
            &models,
            "HEAD",
            Some(&state),
            None,
            false,
        )?;
        let run_plan: RunPlan = serde_json::from_value(
            serde_json::json!({"parallel": 1, "models_dir": "models", "model": "switch"}),
        )?;
        let id = crate::plan_store::write_plan_governed(
            root,
            PlanKind::AiAuthored,
            &run_plan,
            PolicyPrincipal::Agent,
            capabilities,
        )?;
        let saved_sql = std::fs::read(&sql)?;
        let saved_sidecar = std::fs::read(&sidecar)?;
        std::fs::remove_file(&sql)?;
        std::fs::remove_file(&sidecar)?;

        let error = compute_review_with_disclosure_and_seam(
            root,
            &config,
            Some(&state),
            &id,
            "HEAD",
            test_approval(),
            |_, _| anyhow::bail!("disclosure must not run after a stale snapshot"),
            || {
                std::fs::write(&sql, &saved_sql)?;
                std::fs::write(&sidecar, &saved_sidecar)?;
                Ok(())
            },
            None,
        )
        .await
        .expect_err("restoring the model after DROP capture must not approve it");
        assert!(
            error
                .to_string()
                .contains("the models changed since this plan was written")
        );
        assert!(!review_marker_path(root, &id).exists());
        Ok(())
    }

    #[tokio::test]
    async fn v1_replication_only_plan_can_be_approved() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let root = dir.path();
        let models = root.join("models");
        std::fs::create_dir(&models)?;
        std::fs::write(models.join("m.sql"), "SELECT 1 AS id\n")?;
        std::fs::write(
            models.join("m.toml"),
            "name = \"m\"\n[strategy]\ntype = \"full_refresh\"\n[target]\ncatalog = \"\"\nschema = \"main\"\n",
        )?;
        let config = root.join("rocky.toml");
        std::fs::write(
            &config,
            "[adapter]\ntype = \"duckdb\"\npath = \"a.duckdb\"\n\n[pipeline.p]\ntype = \"replication\"\nstrategy = \"full_refresh\"\n\n[pipeline.p.source.schema_pattern]\nprefix = \"raw__\"\nseparator = \"__\"\ncomponents = [\"source\"]\n\n[pipeline.p.target]\nadapter = \"default\"\ncatalog_template = \"c\"\nschema_template = \"s__{source}\"\n",
        )?;
        let state = root.join("state.redb");
        let mut capabilities = super::super::plan::compute_embedded_capabilities(
            &config,
            &models,
            "HEAD",
            Some(&state),
            None,
            false,
        )?;
        assert!(capabilities.models_fingerprint.is_some());
        capabilities.fingerprint_version = 1;
        capabilities.reviewed_source_schemas = None;
        let run_plan: RunPlan =
            serde_json::from_value(serde_json::json!({"parallel": 1, "pipeline": "p"}))?;
        let id = crate::plan_store::write_plan_governed(
            root,
            PlanKind::AiAuthored,
            &run_plan,
            PolicyPrincipal::Agent,
            capabilities,
        )?;
        let output = compute_review_with_state_path(
            root,
            &config,
            Some(&state),
            &id,
            "HEAD",
            test_approval(),
        )
        .await?;
        assert!(output.marker_written);
        assert!(output.conditional_drops.is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn review_branch_drop_matches_executed_target_before_approval() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let models = dir.path().join("models");
        std::fs::create_dir(&models)?;
        std::fs::write(models.join("switch.sql"), "SELECT 1 AS id\n")?;
        std::fs::write(
            models.join("switch.toml"),
            "name = \"switch\"\ndrop_existing_kind = \"table\"\n[strategy]\ntype = \"view\"\n[target]\ncatalog = \"\"\nschema = \"main\"\n",
        )?;
        let config = dir.path().join("rocky.toml");
        std::fs::write(
            &config,
            "[adapter.default]\ntype = \"duckdb\"\ndatabase = \":memory:\"\n",
        )?;
        let state_path = dir.path().join("isolated_state.redb");
        let store = StateStore::open(&state_path)?;
        store.put_branch(&rocky_core::state::BranchRecord {
            name: "review_branch".to_string(),
            schema_prefix: "branch_schema".to_string(),
            created_by: "test".to_string(),
            created_at: Utc::now(),
            description: None,
        })?;
        drop(store);
        let payload = serde_json::json!({
            "parallel": 1, "models_dir": "models", "model": "switch",
            "branch": "review_branch"
        });
        let plan_id = crate::plan_store::write_plan(dir.path(), PlanKind::AiAuthored, &payload)?;
        let review = compute_review_with_state_path(
            dir.path(),
            &config,
            Some(&state_path),
            &plan_id,
            "HEAD",
            None,
        )
        .await?;
        assert!(!review.marker_written);
        assert_eq!(review.conditional_drops.len(), 1);
        let drop = &review.conditional_drops[0];
        let model = rocky_core::models::load_models_from_dir(&models, None)?.remove(0);
        let shadow = crate::commands::branch::resolve_branch_shadow_config(
            &state_path,
            "review_branch",
            "_rocky_shadow".to_string(),
        )?;
        let target = rocky_core::shadow::shadow_target(&model.to_model_ir().target, &shadow);
        let dialect = rocky_duckdb::dialect::DuckDbSqlDialect::plain();
        let executed_target = rocky_core::traits::SqlDialect::format_table_ref(
            &dialect,
            &target.catalog,
            &target.schema,
            &target.table,
        )?;
        let executed_drop = crate::commands::run::strategy_switch_drop_sql(
            &dialect,
            &executed_target,
            rocky_core::traits::ObjectKind::Table,
        )
        .unwrap();
        assert_eq!(drop.target, executed_target);
        assert_eq!(drop.drop_sql, executed_drop);
        assert!(drop.target.contains("branch_schema"));
        Ok(())
    }

    #[tokio::test]
    async fn review_uses_apply_pipeline_glob_when_plan_omits_models_dir() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let default_models = dir.path().join("models");
        let selected_models = dir.path().join("selected");
        std::fs::create_dir(&default_models)?;
        std::fs::create_dir(&selected_models)?;
        std::fs::write(default_models.join("benign.sql"), "SELECT 1 AS id\n")?;
        std::fs::write(selected_models.join("switch.sql"), "SELECT 1 AS id\n")?;
        std::fs::write(
            selected_models.join("switch.toml"),
            "name = \"switch\"\ndrop_existing_kind = \"table\"\n[strategy]\ntype = \"view\"\n[target]\ncatalog = \"\"\nschema = \"main\"\n",
        )?;
        let config = dir.path().join("rocky.toml");
        std::fs::write(
            &config,
            "[adapter.default]\ntype = \"duckdb\"\ndatabase = \":memory:\"\n\n[pipeline.p]\ntype = \"transformation\"\nmodels = \"selected/switch.sql\"\n\n[pipeline.p.target]\nadapter = \"default\"\n",
        )?;
        let payload = serde_json::json!({"parallel": 1, "pipeline": "p", "models": []});
        let plan_id = crate::plan_store::write_plan(dir.path(), PlanKind::AiAuthored, &payload)?;
        let state = dir.path().join("state.redb");
        let review = compute_review_with_state_path(
            dir.path(),
            Path::new("rocky.toml"),
            Some(&state),
            &plan_id,
            "HEAD",
            None,
        )
        .await?;

        let plan: RunPlan = serde_json::from_value(payload)?;
        let cfg = rocky_core::config::load_optional_project_config(Some(&config))?.unwrap();
        let (apply_dir, apply_glob) =
            super::super::apply::run_model_selection(&cfg, &config, &plan)?;
        assert_eq!(apply_dir, selected_models);
        let compiled = rocky_compiler::compile::compile_matching(
            &rocky_compiler::compile::CompilerConfig {
                models_dir: apply_dir,
                ..Default::default()
            },
            apply_glob.as_deref().unwrap(),
        )?;
        assert_eq!(compiled.project.models.len(), 1);
        let model = &compiled.project.models[0];
        let dialect = rocky_duckdb::dialect::DuckDbSqlDialect::plain();
        let expected = super::super::plan::conditional_kind_drop_detail(
            model,
            &model.to_model_ir(),
            &dialect,
        )?
        .unwrap();
        assert_eq!(review.conditional_drops.len(), 1);
        assert_eq!(review.conditional_drops[0].model, expected.model);
        assert_eq!(review.conditional_drops[0].target, expected.target);
        assert_eq!(review.conditional_drops[0].drop_sql, expected.drop_sql);
        assert_eq!(
            review.conditional_drops[0].drop_sql,
            "DROP TABLE IF EXISTS main.switch"
        );
        assert!(!review.marker_written);

        let capabilities = super::super::plan::compute_embedded_capabilities(
            &config,
            &selected_models,
            "HEAD",
            Some(&state),
            None,
            false,
        )?;
        let governed_id = crate::plan_store::write_plan_governed(
            dir.path(),
            PlanKind::AiAuthored,
            &plan,
            PolicyPrincipal::Agent,
            capabilities,
        )?;
        let approved = compute_review_with_state_path(
            dir.path(),
            Path::new("rocky.toml"),
            Some(&state),
            &governed_id,
            "HEAD",
            test_approval(),
        )
        .await?;
        assert!(approved.marker_written);
        assert_eq!(approved.conditional_drops.len(), 1);
        assert_eq!(
            approved.conditional_drops[0].drop_sql,
            review.conditional_drops[0].drop_sql
        );
        Ok(())
    }

    #[tokio::test]
    async fn backfill_drop_review_uses_persisted_directory_without_pipeline_glob()
    -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let models = dir.path().join("models");
        std::fs::create_dir(&models)?;
        std::fs::write(models.join("visible.sql"), "SELECT 1 AS id\n")?;
        std::fs::write(
            models.join("visible.toml"),
            "name = \"visible\"\ndrop_existing_kind = \"table\"\n[strategy]\ntype = \"view\"\n[target]\ncatalog = \"\"\nschema = \"main\"\n",
        )?;
        std::fs::write(models.join("recovery.sql"), "SELECT 2 AS id\n")?;
        std::fs::write(
            models.join("recovery.toml"),
            "name = \"recovery\"\ndrop_existing_kind = \"table\"\n[strategy]\ntype = \"view\"\n[target]\ncatalog = \"\"\nschema = \"main\"\n",
        )?;
        std::fs::write(
            dir.path().join("rocky.toml"),
            "[adapter.default]\ntype = \"duckdb\"\ndatabase = \":memory:\"\n\n[pipeline.p]\ntype = \"transformation\"\nmodels = \"models/visible.sql\"\n\n[pipeline.p.target]\nadapter = \"default\"\n",
        )?;
        let payload = serde_json::json!({"parallel": 1, "pipeline": "p", "models_dir": "models", "models": ["recovery"]});
        let plan_id = crate::plan_store::write_plan(dir.path(), PlanKind::Backfill, &payload)?;
        let review = compute_review_with_state_path(
            dir.path(),
            Path::new("rocky.toml"),
            Some(&dir.path().join("state.redb")),
            &plan_id,
            "HEAD",
            None,
        )
        .await?;
        assert_eq!(review.conditional_drops.len(), 1);
        assert_eq!(review.conditional_drops[0].model, "recovery");
        assert_eq!(
            review.conditional_drops[0].drop_sql,
            "DROP TABLE IF EXISTS main.recovery"
        );
        Ok(())
    }

    /// Commit `files` as the base, then write `head` over the working tree.
    fn git_project(
        root: &Path,
        config: &str,
        base: &[(&str, &str)],
        head: &[(&str, &str)],
    ) -> anyhow::Result<()> {
        let git = |args: &[&str]| -> anyhow::Result<()> {
            let out = std::process::Command::new("git")
                .args(args)
                .current_dir(root)
                .output()?;
            anyhow::ensure!(out.status.success(), "git {args:?} failed: {out:?}");
            Ok(())
        };
        std::fs::create_dir_all(root.join("models"))?;
        std::fs::write(root.join("rocky.toml"), config)?;
        for (path, body) in base {
            std::fs::write(root.join(path), body)?;
        }
        git(&["init", "-q"])?;
        git(&["add", "-A"])?;
        git(&[
            "-c",
            "user.email=t@example.com",
            "-c",
            "user.name=t",
            "-c",
            "commit.gpgsign=false",
            "commit",
            "-q",
            "-m",
            "base",
        ])?;
        for (path, body) in head {
            std::fs::write(root.join(path), body)?;
        }
        Ok(())
    }

    fn sidecar(name: &str) -> String {
        format!(
            "name = \"{name}\"\n[strategy]\ntype = \"full_refresh\"\n[target]\ncatalog = \"\"\nschema = \"main\"\ntable = \"{name}\"\n"
        )
    }

    async fn dry_review(root: &Path, plan_id: &str) -> anyhow::Result<ReviewOutput> {
        compute_review_with_disclosure_and_seam(
            root,
            Path::new("rocky.toml"),
            Some(&root.join("state.redb")),
            plan_id,
            "HEAD",
            None,
            |_, _| Ok(()),
            || Ok(()),
            Some(root),
        )
        .await
    }

    /// A git project with no `rocky.toml` and one model `m`, whose plan is
    /// fingerprinted against `head` so `--approve` reaches the marker write.
    fn rd048_project(root: &Path, base_toml: &str, head_toml: &str) -> anyhow::Result<String> {
        git_project(
            root,
            "",
            &[
                ("models/m.sql", "SELECT 1 AS id\n"),
                ("models/m.toml", base_toml),
            ],
            &[("models/m.toml", head_toml)],
        )?;
        std::fs::remove_file(root.join("rocky.toml"))?;
        let run_plan: RunPlan =
            serde_json::from_value(serde_json::json!({ "parallel": 1, "models_dir": "models" }))?;
        let capabilities = super::super::plan::compute_embedded_capabilities(
            &root.join("rocky.toml"),
            &root.join("models"),
            "HEAD",
            Some(&root.join("state.redb")),
            None,
            false,
        )?;
        crate::plan_store::write_plan_governed(
            root,
            PlanKind::AiAuthored,
            &run_plan,
            PolicyPrincipal::Agent,
            capabilities,
        )
    }

    async fn review_in_repo(
        root: &Path,
        plan_id: &str,
        approve: bool,
    ) -> anyhow::Result<ReviewOutput> {
        compute_review_with_disclosure_and_seam(
            root,
            Path::new("rocky.toml"),
            Some(&root.join("state.redb")),
            plan_id,
            "HEAD",
            if approve { test_approval() } else { None },
            |_, _| Ok(()),
            || Ok(()),
            Some(root),
        )
        .await
    }

    /// RD-048: a base ref whose models do not compile refuses `--approve`.
    /// Before the fix the compare was skipped, the count read as zero, and
    /// the marker was written.
    #[tokio::test]
    async fn approve_refuses_when_the_base_ref_does_not_compile() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let root = dir.path();
        let plan_id = rd048_project(root, "[strategy\n", &sidecar("m"))?;

        let dry = review_in_repo(root, &plan_id, false).await?;
        assert!(
            dry.breaking_changes.is_none(),
            "the dry run reports no findings"
        );

        let err = review_in_repo(root, &plan_id, true)
            .await
            .expect_err("an approval over a compare that never ran must refuse");
        let msg = format!("{err:#}");
        assert!(
            msg.contains("could not be computed") && msg.contains("did not compile"),
            "the refusal names the compile failure: {msg}"
        );
        assert!(!review_marker_path(root, &plan_id).exists());
        Ok(())
    }

    /// Review findings for `root`'s `models/` against `HEAD`, read in `root`.
    fn findings_in_repo(root: &Path) -> anyhow::Result<ReviewFindings> {
        let models_dir = root.join("models");
        compute_review_findings(
            &root.join("rocky.toml"),
            &models_dir,
            None,
            None,
            &review_state_path(&models_dir),
            "HEAD",
            Some(root),
        )
    }

    /// A HEAD that deletes every model is a change to review. Before, the
    /// gate skipped on a HEAD with no models, so deleting the whole project
    /// reviewed as "nothing to compare". Both shapes a deletion leaves are
    /// covered: the directory gone (what a git checkout of the commit
    /// leaves) and the directory kept but empty.
    #[test]
    fn review_reports_every_base_model_removed_when_head_has_none() -> anyhow::Result<()> {
        for remove_dir in [true, false] {
            let dir = tempfile::tempdir()?;
            let root = dir.path();
            git_project(
                root,
                "",
                &[
                    ("models/m.sql", "SELECT 1 AS id\n"),
                    ("models/m.toml", &sidecar("m")),
                ],
                &[],
            )?;
            std::fs::remove_file(root.join("rocky.toml"))?;
            if remove_dir {
                std::fs::remove_dir_all(root.join("models"))?;
            } else {
                std::fs::remove_file(root.join("models/m.sql"))?;
                std::fs::remove_file(root.join("models/m.toml"))?;
            }

            let findings = match findings_in_repo(root)? {
                ReviewFindings::Computed(findings) => findings,
                ReviewFindings::Skipped => {
                    panic!("a HEAD with no models must be compared (remove_dir={remove_dir})")
                }
                ReviewFindings::NotComputed(reason) => {
                    panic!("the compare must run (remove_dir={remove_dir}): {reason}")
                }
            };
            assert_eq!(
                findings.len(),
                1,
                "one finding per base model: {findings:?}"
            );
            assert!(findings[0].is_breaking());
            assert!(
                matches!(
                    &findings[0].change,
                    breaking_change::BreakingChange::ModelRemoved { model }
                        if model.ends_with("main.m")
                ),
                "the deleted model is reported removed: {findings:?}"
            );
        }
        Ok(())
    }

    fn dag_scope(root: &Path, dirs: &[&str]) -> ApprovalScope {
        ApprovalScope {
            dag: true,
            units: dirs
                .iter()
                .map(|d| crate::commands::approval_scope::ScopeUnit {
                    pipeline: Some((*d).to_string()),
                    models_dir: root.join(d),
                    models_glob: None,
                })
                .collect(),
            seeds_dir: None,
            target_dialects: Default::default(),
        }
    }

    /// A `--dag` review keeps every compared pipeline's findings. Pipeline
    /// `models` is deleted at HEAD (its model is removed); pipeline `newdir`
    /// is new, with nothing at the base, so it skips. Before, that one skip
    /// turned the whole review into `Skipped` with a breaking count of zero.
    #[test]
    fn dag_review_keeps_removals_next_to_a_new_pipeline() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let root = dir.path();
        git_project(
            root,
            "",
            &[
                ("models/m.sql", "SELECT 1 AS id\n"),
                ("models/m.toml", &sidecar("m")),
            ],
            &[],
        )?;
        std::fs::remove_file(root.join("rocky.toml"))?;
        std::fs::remove_dir_all(root.join("models"))?;
        std::fs::create_dir(root.join("newdir"))?;
        std::fs::write(root.join("newdir/c.sql"), "SELECT 1 AS id\n")?;
        std::fs::write(root.join("newdir/c.toml"), sidecar("c"))?;

        let models_dir = root.join("models");
        let findings = dag_review_findings(
            &root.join("rocky.toml"),
            &dag_scope(root, &["models", "newdir"]),
            &review_state_path(&models_dir),
            "HEAD",
            Some(root),
        )?;
        let ReviewFindings::Computed(findings) = findings else {
            panic!("the deleted pipeline was compared; the review must not skip: {findings:?}");
        };
        assert_eq!(
            findings.iter().filter(|f| f.is_breaking()).count(),
            1,
            "the removal is counted: {findings:?}"
        );
        Ok(())
    }

    /// Every `--dag` pipeline missing, and no git history: nothing was
    /// compared, so the review is `Skipped`, not "compared, zero breaking".
    #[test]
    fn dag_review_skips_when_every_pipeline_is_missing_and_there_is_no_git() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let root = dir.path();
        let findings = dag_review_findings(
            &root.join("rocky.toml"),
            &dag_scope(root, &["a", "b"]),
            &root.join("state.redb"),
            "HEAD",
            Some(root),
        )?;
        assert!(matches!(findings, ReviewFindings::Skipped), "{findings:?}");
        Ok(())
    }

    /// A config with no transformation pipeline and no models directory
    /// skips when its base ref does not exist, as it did before. A config
    /// WITH a transformation pipeline and a missing directory fails closed
    /// on the same bad ref.
    #[test]
    fn review_skips_a_project_with_no_models_pipeline_before_reading_git() -> anyhow::Result<()> {
        let adapter = "[adapter]\ntype = \"duckdb\"\npath = \":memory:\"\n";
        let with_tx = format!(
            "{adapter}\n[pipeline.t]\ntype = \"transformation\"\n\n[pipeline.t.target]\nadapter = \"default\"\n"
        );
        for (config, skips) in [(adapter.to_string(), true), (with_tx, false)] {
            let dir = tempfile::tempdir()?;
            let root = dir.path();
            git_project(root, &config, &[], &[])?;
            std::fs::remove_dir_all(root.join("models"))?;
            let models_dir = root.join("models");
            let findings = compute_review_findings(
                &root.join("rocky.toml"),
                &models_dir,
                None,
                None,
                &review_state_path(&models_dir),
                "no-such-ref",
                Some(root),
            )?;
            if skips {
                assert!(matches!(findings, ReviewFindings::Skipped), "{findings:?}");
            } else {
                assert!(
                    matches!(&findings, ReviewFindings::NotComputed(r) if r.contains("no-such-ref")),
                    "a models project with a bad base ref fails closed: {findings:?}"
                );
            }
        }
        Ok(())
    }

    /// Both sides empty still skips: there is nothing to compare at either
    /// ref, whether HEAD's directory is missing or empty.
    #[test]
    fn review_skips_when_neither_head_nor_base_has_models() -> anyhow::Result<()> {
        for remove_dir in [true, false] {
            let dir = tempfile::tempdir()?;
            let root = dir.path();
            git_project(root, "", &[], &[])?;
            std::fs::remove_file(root.join("rocky.toml"))?;
            if remove_dir {
                std::fs::remove_dir_all(root.join("models"))?;
            }
            assert!(
                matches!(findings_in_repo(root)?, ReviewFindings::Skipped),
                "no models at HEAD or the base skips (remove_dir={remove_dir})"
            );
        }
        Ok(())
    }

    /// RD-048: a HEAD that does not compile refuses `--approve` with the
    /// compile failure, before any other approval step runs.
    #[tokio::test]
    async fn approve_refuses_when_head_does_not_compile() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let root = dir.path();
        let plan_id = rd048_project(root, &sidecar("m"), &sidecar("m"))?;
        std::fs::write(root.join("models/m.toml"), "[strategy\n")?;

        let err = review_in_repo(root, &plan_id, true)
            .await
            .expect_err("an approval over a HEAD that does not compile must refuse");
        let msg = format!("{err:#}");
        assert!(
            msg.contains("could not be computed") && msg.contains("do not compile"),
            "the refusal names the compile failure: {msg}"
        );
        assert!(!review_marker_path(root, &plan_id).exists());
        Ok(())
    }

    /// A `--base-ref` that names no commit (a typo such as `mian`) refuses
    /// `--approve`. Before, git's failure read as "no models at base", the
    /// compare was skipped, and the marker recorded zero breaking changes.
    #[tokio::test]
    async fn approve_refuses_when_the_base_ref_does_not_exist() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let root = dir.path();
        let plan_id = rd048_project(root, &sidecar("m"), &sidecar("m"))?;

        let err = compute_review_with_disclosure_and_seam(
            root,
            Path::new("rocky.toml"),
            Some(&root.join("state.redb")),
            &plan_id,
            "mian",
            test_approval(),
            |_, _| Ok(()),
            || Ok(()),
            Some(root),
        )
        .await
        .expect_err("an approval against a ref that names no commit must refuse");
        let msg = format!("{err:#}");
        assert!(
            msg.contains("base ref 'mian' does not name a commit"),
            "the refusal names the bad ref: {msg}"
        );
        assert!(!review_marker_path(root, &plan_id).exists());
        Ok(())
    }

    /// The control: the same project with both sides compiling approves.
    #[tokio::test]
    async fn approve_writes_the_marker_when_both_sides_compile() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let root = dir.path();
        let plan_id = rd048_project(root, &sidecar("m"), &sidecar("m"))?;

        let out = review_in_repo(root, &plan_id, true).await?;
        assert!(out.marker_written);
        assert!(out.breaking_changes.is_some(), "the compare ran");

        // C2-P0 test 6, run-plan half: the main path records one approval
        // row at the explicit state path the findings read, never at the
        // default `<models>/.rocky-state.redb`, with the approval's scope.
        let rows = StateStore::open_read_only(&root.join("state.redb"))?.list_policy_decisions()?;
        let approvals: Vec<_> = rows
            .iter()
            .filter(|d| d.kind() == rocky_core::state::DecisionKind::Approval)
            .collect();
        assert_eq!(approvals.len(), 1, "{rows:?}");
        let row = approvals[0];
        assert_eq!(row.plan_id, plan_id);
        assert_eq!(row.capability, PolicyCapability::Apply);
        assert_eq!(row.model, "approval: ai_authored plan");
        assert_eq!(row.models, vec!["m".to_string()]);
        assert!(row.keys_recorded);
        assert_eq!(row.principal, PolicyPrincipal::Human);
        assert_eq!(row.principal_ref, Some(PrincipalRef::unnamed()));
        assert_eq!(row.rule_id, None);
        assert!(row.verify_after.is_empty());
        let custody = row.approval.as_ref().expect("custody");
        assert_eq!(custody.base_ref, "HEAD");
        assert_eq!(custody.breaking_change_count, 0);
        assert!(custody.channel.is_some());
        assert_eq!(
            out.decision_ref,
            Some(rocky_core::state::policy_decision_key(
                &row.timestamp,
                &row.plan_id,
                &row.model
            ))
        );
        assert!(
            !root.join("models").join(".rocky-state.redb").exists(),
            "nothing at the default path"
        );
        Ok(())
    }

    fn finding_models(review: &ReviewOutput) -> BTreeSet<String> {
        review
            .breaking_changes
            .as_ref()
            .expect("the breaking-change gate must run")
            .iter()
            .filter(|finding| finding.is_breaking())
            .map(|finding| finding.change.model().to_string())
            .collect()
    }

    const GLOB_CONFIG_2236: &str = "[adapter.default]\ntype = \"duckdb\"\ndatabase = \":memory:\"\n\n\
        [pipeline.p]\ntype = \"transformation\"\nmodels = \"models/a.sql\"\n\n\
        [pipeline.p.target]\nadapter = \"default\"\n";

    /// #2236: a run plan's findings compile the pipeline glob, the set apply
    /// executes. Pre-fix, review compiled the whole directory: an invalid
    /// model outside the glob failed the compile and the gate was skipped,
    /// which hid the breaking change in the executed model.
    #[tokio::test]
    async fn run_plan_findings_use_the_executed_pipeline_glob() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let root = dir.path();
        let a_toml = sidecar("a");
        let b_toml = sidecar("b");
        git_project(
            root,
            GLOB_CONFIG_2236,
            &[
                ("models/a.sql", "SELECT 1 AS id, 'x' AS name\n"),
                ("models/a.toml", &a_toml),
                ("models/b.sql", "SELECT 1 AS id\n"),
                ("models/b.toml", &b_toml),
            ],
            &[
                ("models/a.sql", "SELECT 1 AS id\n"),
                ("models/b.sql", "SELECT id FROM\n"),
            ],
        )?;
        let payload = serde_json::json!({"parallel": 1, "pipeline": "p", "models": []});
        let plan_id = crate::plan_store::write_plan(root, PlanKind::AiAuthored, &payload)?;
        let review = dry_review(root, &plan_id).await?;
        assert_eq!(
            finding_models(&review),
            BTreeSet::from([".main.a".to_string()])
        );
        Ok(())
    }

    /// #2328: a project root that is not the cwd, given relative to it (as
    /// `rocky fulfill`'s typed apply can pass one). The pipeline glob's
    /// directory is anchored by the config path, which is already under the
    /// root. Joining the root to it again doubled a relative root
    /// (`proj/proj/models`): the directory was missing, so the
    /// breaking-change gate was skipped.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_relative_root_reads_the_pipeline_directory_once() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let cwd = std::env::current_dir()?;
        let mut root = PathBuf::new();
        for _ in cwd.components().skip(1) {
            root.push("..");
        }
        let root = root.join(dir.path().strip_prefix("/")?);
        assert!(root.is_relative());
        let a_toml = sidecar("a");
        git_project(
            &root,
            GLOB_CONFIG_2236,
            &[
                ("models/a.sql", "SELECT 1 AS id, 'x' AS name\n"),
                ("models/a.toml", &a_toml),
            ],
            &[("models/a.sql", "SELECT 1 AS id\n")],
        )?;
        let payload = serde_json::json!({"parallel": 1, "pipeline": "p", "models": []});
        let plan_id = crate::plan_store::write_plan(&root, PlanKind::AiAuthored, &payload)?;
        let review = dry_review(&root, &plan_id).await?;
        assert_eq!(
            finding_models(&review),
            BTreeSet::from([".main.a".to_string()])
        );
        Ok(())
    }

    /// #2236: a backfill's findings come from its persisted directory and
    /// keep only its rebuild closure; a `--model` run plan keeps only that
    /// model. Pre-fix, both reported the breaking change in `b`, which the
    /// apply does not execute.
    #[tokio::test]
    async fn backfill_and_model_findings_keep_only_the_executed_models() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let root = dir.path();
        let a_toml = sidecar("a");
        let b_toml = sidecar("b");
        git_project(
            root,
            GLOB_CONFIG_2236,
            &[
                ("models/a.sql", "SELECT 1 AS id, 'x' AS name\n"),
                ("models/a.toml", &a_toml),
                ("models/b.sql", "SELECT 1 AS id, 'y' AS label\n"),
                ("models/b.toml", &b_toml),
            ],
            &[
                ("models/a.sql", "SELECT 1 AS id\n"),
                ("models/b.sql", "SELECT 1 AS id\n"),
            ],
        )?;
        // The pipeline glob names only `a`; a backfill must ignore it, so the
        // closure `b` (outside the glob) still reports.
        let backfill = crate::plan_store::write_plan(
            root,
            PlanKind::Backfill,
            &serde_json::json!({"parallel": 1, "pipeline": "p", "models_dir": "models", "models": ["b"]}),
        )?;
        assert_eq!(
            finding_models(&dry_review(root, &backfill).await?),
            BTreeSet::from([".main.b".to_string()])
        );
        let model_run = crate::plan_store::write_plan(
            root,
            PlanKind::AiAuthored,
            &serde_json::json!({"parallel": 1, "models_dir": "models", "model": "a", "models": ["a"]}),
        )?;
        assert_eq!(
            finding_models(&dry_review(root, &model_run).await?),
            BTreeSet::from([".main.a".to_string()])
        );
        Ok(())
    }

    /// Two transformation pipelines, each with its own models directory.
    const DAG_CONFIG_2239: &str = "[adapter.default]\ntype = \"duckdb\"\ndatabase = \":memory:\"\n\n\
        [pipeline.silver]\ntype = \"transformation\"\nmodels = \"models/**\"\n\n\
        [pipeline.silver.target]\nadapter = \"default\"\n\n\
        [pipeline.gold]\ntype = \"transformation\"\nmodels = \"gold/**\"\n\n\
        [pipeline.gold.target]\nadapter = \"default\"\n";

    /// Persist an agent-stamped `--dag` run plan through the production
    /// capability path.
    fn write_agent_dag_plan(root: &Path) -> anyhow::Result<String> {
        let run_plan: RunPlan = serde_json::from_value(serde_json::json!({
            "parallel": 1, "dag": true, "models": []
        }))?;
        let config = root.join("rocky.toml");
        let cfg = rocky_core::config::load_optional_project_config(Some(&config))?;
        let scope = approval_scope(cfg.as_ref(), &config, &run_plan)?;
        let capabilities = super::super::plan::compute_embedded_capabilities_for_scope(
            &config,
            Some(&scope),
            "HEAD",
            Some(&root.join("state.redb")),
            None,
            false,
        )?;
        crate::plan_store::write_plan_governed(
            root,
            PlanKind::Run,
            &run_plan,
            PolicyPrincipal::Agent,
            capabilities,
        )
    }

    /// #2239: a `--dag` plan's breaking-change findings cover every pipeline
    /// the DAG runs, not only `models/`. Pre-fix the review was refused (and
    /// before that interim refusal, compiled `models/` alone).
    #[tokio::test]
    async fn dag_plan_findings_cover_every_pipeline() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let root = dir.path();
        std::fs::create_dir_all(root.join("gold"))?;
        let a_toml = sidecar("a");
        let b_toml = sidecar("b");
        git_project(
            root,
            DAG_CONFIG_2239,
            &[
                ("models/a.sql", "SELECT 1 AS id, 'x' AS name\n"),
                ("models/a.toml", &a_toml),
                ("gold/b.sql", "SELECT 1 AS id, 'y' AS label\n"),
                ("gold/b.toml", &b_toml),
            ],
            &[
                ("models/a.sql", "SELECT 1 AS id\n"),
                ("gold/b.sql", "SELECT 1 AS id\n"),
            ],
        )?;
        let plan_id = write_agent_dag_plan(root)?;
        assert_eq!(
            finding_models(&dry_review(root, &plan_id).await?),
            BTreeSet::from([".main.a".to_string(), ".main.b".to_string()])
        );
        Ok(())
    }

    /// #2239: approving a `--dag` plan discloses every pipeline's conditional
    /// DROP, and a model that changes in ANOTHER pipeline's directory after
    /// the plan refuses the approval and writes no marker.
    #[tokio::test]
    async fn dag_plan_approval_covers_every_pipelines_models() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let root = dir.path();
        std::fs::write(root.join("rocky.toml"), DAG_CONFIG_2239)?;
        for (dir, name) in [("models", "a"), ("gold", "b")] {
            std::fs::create_dir_all(root.join(dir))?;
            std::fs::write(
                root.join(dir).join(format!("{name}.sql")),
                "SELECT 1 AS id\n",
            )?;
            std::fs::write(
                root.join(dir).join(format!("{name}.toml")),
                format!(
                    "name = \"{name}\"\ndrop_existing_kind = \"table\"\n[strategy]\n\
                     type = \"view\"\n[target]\ncatalog = \"\"\nschema = \"main\"\n"
                ),
            )?;
        }
        let state = root.join("state.redb");
        let review = |plan_id: String| {
            let state = state.clone();
            async move {
                compute_review_with_state_path(
                    root,
                    Path::new("rocky.toml"),
                    Some(&state),
                    &plan_id,
                    "HEAD",
                    test_approval(),
                )
                .await
            }
        };

        let plan_id = write_agent_dag_plan(root)?;
        let approved = review(plan_id.clone()).await?;
        assert!(approved.marker_written);
        let dropped: BTreeSet<&str> = approved
            .conditional_drops
            .iter()
            .map(|drop| drop.model.as_str())
            .collect();
        assert_eq!(dropped, BTreeSet::from(["a", "b"]));

        std::fs::remove_file(review_marker_path(root, &plan_id))?;
        std::fs::write(root.join("gold/b.sql"), "SELECT 2 AS id\n")?;
        let err = review(plan_id.clone())
            .await
            .expect_err("a model changed in another pipeline's directory");
        assert!(
            err.to_string()
                .contains("the models changed since this plan was written"),
            "{err:#}"
        );
        assert!(matches!(
            review_marker_state(root, &plan_id),
            ReviewMarkerState::Absent
        ));
        Ok(())
    }

    /// The approval snapshot and plan fingerprint use the pipeline glob, the
    /// set apply executes, as findings do (#2236). Pre-fix both compiled the
    /// whole directory, so an invalid model OUTSIDE the glob left the plan
    /// with no fingerprint and the approval refused.
    #[tokio::test]
    async fn run_plan_approval_uses_the_pipeline_glob() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let root = dir.path();
        std::fs::write(root.join("rocky.toml"), GLOB_CONFIG_2236)?;
        std::fs::create_dir_all(root.join("models"))?;
        std::fs::write(root.join("models/a.sql"), "SELECT 1 AS id\n")?;
        std::fs::write(root.join("models/a.toml"), sidecar("a"))?;
        // Outside the glob, and does not compile.
        std::fs::write(root.join("models/b.sql"), "SELEC oops\n")?;
        std::fs::write(root.join("models/b.toml"), "name = [\n")?;

        let run_plan: RunPlan = serde_json::from_value(serde_json::json!({
            "parallel": 1, "pipeline": "p", "models": ["a"]
        }))?;
        let config = root.join("rocky.toml");
        let cfg = rocky_core::config::load_optional_project_config(Some(&config))?;
        let scope = approval_scope(cfg.as_ref(), &config, &run_plan)?;
        assert_eq!(
            scope.units[0]
                .models_glob
                .as_deref()
                .map(|g| g.ends_with("models/a.sql")),
            Some(true)
        );
        let capabilities = super::super::plan::compute_embedded_capabilities_for_scope(
            &config,
            Some(&scope),
            "HEAD",
            Some(&root.join("state.redb")),
            None,
            false,
        )?;
        assert!(
            capabilities.models_fingerprint.is_some(),
            "the executed set compiles, so the plan is fingerprinted"
        );
        let plan_id = crate::plan_store::write_plan_governed(
            root,
            PlanKind::AiAuthored,
            &run_plan,
            PolicyPrincipal::Agent,
            capabilities,
        )?;
        let approved = compute_review_with_state_path(
            root,
            Path::new("rocky.toml"),
            Some(&root.join("state.redb")),
            &plan_id,
            "HEAD",
            test_approval(),
        )
        .await?;
        assert!(approved.marker_written);
        Ok(())
    }

    /// #2326: approval compares the models-only fingerprint. The plan is made
    /// with one adapter value and approved with another, as when a plan made
    /// in a shell is approved from the browser UI's `rocky serve`, where a
    /// `${VAR}` resolves differently. No model changed, so the approval
    /// passes. Before the fix it compared the full fingerprint, which hashes
    /// the resolved adapter, and refused. A model edit still refuses.
    ///
    /// The plan is AI-authored on purpose: an agent-kind plan approved by a
    /// person takes the same path.
    #[tokio::test]
    async fn approval_ignores_a_config_change_that_leaves_the_models_alone() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let root = dir.path();
        let config = root.join("rocky.toml");
        std::fs::write(&config, GLOB_CONFIG_2236)?;
        std::fs::create_dir_all(root.join("models"))?;
        std::fs::write(root.join("models/a.sql"), "SELECT 1 AS id\n")?;
        std::fs::write(root.join("models/a.toml"), sidecar("a"))?;

        let run_plan: RunPlan = serde_json::from_value(serde_json::json!({
            "parallel": 1, "pipeline": "p", "models": ["a"]
        }))?;
        let cfg = rocky_core::config::load_optional_project_config(Some(&config))?;
        let scope = approval_scope(cfg.as_ref(), &config, &run_plan)?;
        let capabilities = super::super::plan::compute_embedded_capabilities_for_scope(
            &config,
            Some(&scope),
            "HEAD",
            Some(&root.join("state.redb")),
            None,
            false,
        )?;
        assert!(capabilities.models_only_fingerprint.is_some());
        let plan_id = crate::plan_store::write_plan_governed(
            root,
            PlanKind::AiAuthored,
            &run_plan,
            PolicyPrincipal::Agent,
            capabilities,
        )?;
        let state = root.join("state.redb");
        let approve = || {
            compute_review_with_state_path(
                root,
                Path::new("rocky.toml"),
                Some(&state),
                &plan_id,
                "HEAD",
                test_approval(),
            )
        };

        // The approving environment resolves the adapter differently.
        let edited = GLOB_CONFIG_2236.replacen(
            "database = \":memory:\"",
            "database = \"elsewhere.duckdb\"",
            1,
        );
        assert_ne!(edited, GLOB_CONFIG_2236, "the fixture must change");
        std::fs::write(&config, edited)?;
        let approved = approve()
            .await
            .expect("a config-only change must not refuse a person's approval");
        assert!(approved.marker_written);

        // A model edit still refuses, and writes no marker.
        std::fs::remove_file(review_marker_path(root, &plan_id))?;
        std::fs::write(root.join("models/a.sql"), "SELECT 2 AS id\n")?;
        let err = approve().await.expect_err("a changed model must refuse");
        assert!(
            err.to_string()
                .contains("the models changed since this plan was written"),
            "{err:#}"
        );
        assert!(matches!(
            review_marker_state(root, &plan_id),
            ReviewMarkerState::Absent
        ));
        Ok(())
    }

    /// A plan with no models-only fingerprint (written before it existed) is
    /// still compared on its full fingerprint, so a config-only change
    /// refuses its approval as it did before #2326: stricter, never looser.
    #[tokio::test]
    async fn approval_of_a_plan_without_a_models_only_fingerprint_compares_the_full_one()
    -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let root = dir.path();
        let config = root.join("rocky.toml");
        std::fs::write(&config, GLOB_CONFIG_2236)?;
        std::fs::create_dir_all(root.join("models"))?;
        std::fs::write(root.join("models/a.sql"), "SELECT 1 AS id\n")?;
        std::fs::write(root.join("models/a.toml"), sidecar("a"))?;
        let run_plan: RunPlan = serde_json::from_value(serde_json::json!({
            "parallel": 1, "pipeline": "p", "models": ["a"]
        }))?;
        let cfg = rocky_core::config::load_optional_project_config(Some(&config))?;
        let scope = approval_scope(cfg.as_ref(), &config, &run_plan)?;
        let mut capabilities = super::super::plan::compute_embedded_capabilities_for_scope(
            &config,
            Some(&scope),
            "HEAD",
            Some(&root.join("state.redb")),
            None,
            false,
        )?;
        capabilities.models_only_fingerprint = None;
        let plan_id = crate::plan_store::write_plan_governed(
            root,
            PlanKind::AiAuthored,
            &run_plan,
            PolicyPrincipal::Agent,
            capabilities,
        )?;
        std::fs::write(
            &config,
            GLOB_CONFIG_2236.replacen(
                "database = \":memory:\"",
                "database = \"elsewhere.duckdb\"",
                1,
            ),
        )?;
        let err = compute_review_with_state_path(
            root,
            Path::new("rocky.toml"),
            Some(&root.join("state.redb")),
            &plan_id,
            "HEAD",
            test_approval(),
        )
        .await
        .expect_err("a legacy plan keeps the full compare");
        assert!(
            err.to_string()
                .contains("the models changed since this plan was written"),
            "{err:#}"
        );
        Ok(())
    }

    #[tokio::test]
    async fn marker_only_review_guard_refuses_before_marker_write() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let plan_id =
            crate::plan_store::write_plan(dir.path(), PlanKind::Gc, &serde_json::json!({}))?;
        let state = dir.path().join("state.redb");
        let result = compute_review_with_disclosure(
            dir.path(),
            Path::new("rocky.toml"),
            Some(&state),
            &plan_id,
            "HEAD",
            test_approval(),
            |_, _| anyhow::bail!("review token missing"),
        )
        .await;
        assert!(
            format!("{:#}", result.expect_err("the guard refuses"))
                .contains("review token missing")
        );
        assert!(!review_marker_path(dir.path(), &plan_id).exists());
        assert!(!state.exists(), "a refused approval records no ledger row");
        Ok(())
    }

    fn dummy_marker(plan_id: &str) -> ReviewMarker {
        ReviewMarker {
            decision_ref: None,
            plan_id: plan_id.to_string(),
            reviewed_at: Utc::now(),
            base_ref: "HEAD".to_string(),
            breaking_change_count: 0,
            approver: ApproverIdentity {
                email: "dev@example.com".to_string(),
                name: Some("Dev".to_string()),
                host: "localhost".to_string(),
                source: ApproverSource::Local,
            },
        }
    }

    #[test]
    fn write_review_marker_creates_file_at_expected_path() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let plan_id = "a".repeat(64);

        // No marker before.
        let marker_path = review_marker_path(dir.path(), &plan_id);
        assert!(!marker_path.exists());

        write_review_marker(dir.path(), &plan_id, &dummy_marker(&plan_id))?;

        // Marker present after, at the canonical location apply checks.
        assert!(marker_path.exists(), "marker file must exist after write");
        assert_eq!(
            marker_path,
            dir.path()
                .join(".rocky")
                .join("plans")
                .join(format!("{plan_id}.reviewed.json"))
        );

        // Round-trips back into a ReviewMarker.
        let bytes = std::fs::read(&marker_path)?;
        let parsed: ReviewMarker = serde_json::from_slice(&bytes)?;
        assert_eq!(parsed.plan_id, plan_id);
        assert_eq!(parsed.base_ref, "HEAD");
        Ok(())
    }

    /// `--approve` writes the marker; the dry-run path does not. We exercise
    /// the marker-writing decision directly (the full `run_review_in` needs a
    /// git repo + models tree for the compile step).
    #[test]
    fn dry_run_leaves_no_marker_approve_writes_one() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let plan_id = "b".repeat(64);
        let marker_path = review_marker_path(dir.path(), &plan_id);

        // Dry run: simulate by simply not calling the writer.
        assert!(
            !marker_path.exists(),
            "dry run must not create a marker file"
        );

        // Approve: the writer creates it.
        write_review_marker(dir.path(), &plan_id, &dummy_marker(&plan_id))?;
        assert!(
            marker_path.exists(),
            "approve must create the marker file that unblocks apply"
        );
        Ok(())
    }

    /// FF-WP1 ⟦RTL-6⟧ marker atomicity: the crash window between the tmp
    /// write and the rename leaves NO marker — the on-disk residue of that
    /// crash (a staged `.tmp`, no `.reviewed.json`) reads as Absent, so apply
    /// still refuses. And once renamed, the marker is whole by construction.
    #[test]
    fn a_crashed_staged_write_leaves_no_marker() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let plan_id = "c".repeat(64);
        let marker_path = review_marker_path(dir.path(), &plan_id);

        // The exact bytes write_review_marker stages, parked at the exact tmp
        // path it uses — the disk state of a crash between write and rename.
        let tmp = marker_path.with_extension("json.tmp");
        std::fs::create_dir_all(marker_path.parent().unwrap())?;
        std::fs::write(&tmp, serde_json::to_vec_pretty(&dummy_marker(&plan_id))?)?;

        assert!(!marker_path.exists(), "no marker may exist mid-crash");
        assert!(
            matches!(
                review_marker_state(dir.path(), &plan_id),
                ReviewMarkerState::Absent
            ),
            "the staged tmp is never read as an approval"
        );
        assert!(
            !ai_plan_is_reviewed(dir.path(), &plan_id),
            "apply's gate still refuses"
        );

        // The completed write lands atomically over the same path.
        write_review_marker(dir.path(), &plan_id, &dummy_marker(&plan_id))?;
        assert!(marker_path.exists());
        assert!(
            matches!(
                review_marker_state(dir.path(), &plan_id),
                ReviewMarkerState::Approved(_)
            ),
            "the renamed marker approves"
        );
        Ok(())
    }

    /// FF-WP1 ⟦RTL-6⟧ parse-and-match: a marker that is malformed, or that
    /// names a DIFFERENT plan, is Invalid — never Approved, never Absent.
    #[test]
    fn malformed_or_mismatched_markers_are_invalid_not_approved() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let plan_id = "d".repeat(64);
        let marker_path = review_marker_path(dir.path(), &plan_id);
        std::fs::create_dir_all(marker_path.parent().unwrap())?;

        // Truncated / malformed bytes.
        std::fs::write(&marker_path, b"{\"plan_id\": \"dddd")?;
        let state = review_marker_state(dir.path(), &plan_id);
        assert!(
            matches!(&state, ReviewMarkerState::Invalid { reason } if reason.contains("parse")),
            "malformed marker must be Invalid: {state:?}"
        );
        assert!(!ai_plan_is_reviewed(dir.path(), &plan_id));

        // Well-formed marker approving a DIFFERENT plan, copied to this
        // plan's marker path (the mispaste / copy attack).
        let other_id = "e".repeat(64);
        std::fs::write(
            &marker_path,
            serde_json::to_vec_pretty(&dummy_marker(&other_id))?,
        )?;
        let state = review_marker_state(dir.path(), &plan_id);
        assert!(
            matches!(&state, ReviewMarkerState::Invalid { reason } if reason.contains(&other_id)),
            "a mismatched marker must be Invalid and name the plan it actually approves: {state:?}"
        );
        assert!(
            !ai_plan_is_reviewed(dir.path(), &plan_id),
            "a copied marker from another plan never approves this one"
        );
        Ok(())
    }

    /// The status names the person from the one row the marker points to. Any
    /// other row of the plan is never used, and what cannot be read is unknown,
    /// not an error.
    #[test]
    fn the_status_names_only_the_person_on_the_row_the_marker_points_to() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let root = dir.path();
        let state = root.join("state.redb");
        let plan = |n: u32| {
            crate::plan_store::write_plan(
                root,
                PlanKind::AiAuthored,
                &serde_json::json!({ "parallel": n }),
            )
        };
        let (plan_id, other_plan) = (plan(1)?, plan(2)?);
        // The key holds the time, so each row gets its own.
        let made = std::cell::Cell::new(0);
        let row = |plan_id: &str, actor: PrincipalRef| {
            made.set(made.get() + 1);
            let ctx = ApprovalContext {
                actor,
                principal: PolicyPrincipal::Human,
            };
            let kind = PlanKind::AiAuthored;
            PolicyDecisionRecord {
                timestamp: Utc::now() + chrono::Duration::seconds(made.get()),
                ..approval_record(plan_id, &kind, &ctx, SessionSource::HttpApi, "", 0, vec![])
            }
        };
        let flag = |id: &str| PrincipalRef::resolve(Some(id), None, None).unwrap();
        let alice = PrincipalRef {
            source: rocky_core::config::PrincipalIdSource::ServeToken,
            token_id: Some("alice-1".to_string()),
            ..flag("alice")
        };
        let named = row(&plan_id, alice);
        let unnamed = row(&plan_id, PrincipalRef::unnamed());
        let later = row(&plan_id, flag("bob"));
        let other = row(&other_plan, flag("carol"));
        let mut old = row(&plan_id, flag("dan"));
        old.principal_ref = None;
        let mut verdict = row(&plan_id, flag("erin"));
        verdict.approval = None;
        let key = |r: &PolicyDecisionRecord| {
            rocky_core::state::policy_decision_key(&r.timestamp, &r.plan_id, &r.model)
        };
        {
            let store = StateStore::open(&state)?;
            for r in [&named, &unnamed, &later, &other, &old, &verdict] {
                store.record_policy_decision(r)?;
            }
            assert_eq!(store.list_policy_decisions()?.len(), 6, "six keys");
        }

        let status = |row_key: Option<String>, state: &Path| {
            let marker = ReviewMarker {
                decision_ref: row_key,
                ..dummy_marker(&plan_id)
            };
            write_review_marker(root, &plan_id, &marker).unwrap();
            let status = compute_review_status_with_approver(root, state, &plan_id).unwrap();
            assert!(status.reviewed, "the approver never changes the sign-off");
            status.approved_by.map(|who| {
                assert!(!who.verified);
                (who.id, serde_json::to_value(who.source).unwrap())
            })
        };
        let who = |id: &str, source: &str| Some((id.to_string(), source.into()));
        assert_eq!(
            status(Some(key(&named)), &state),
            who("alice", "serve_token")
        );
        assert_eq!(status(Some(key(&later)), &state), who("bob", "flag"));
        assert_eq!(
            status(Some(key(&unnamed)), &state),
            who("unnamed", "default")
        );
        for (row_key, why) in [
            (None, "a marker from before the field"),
            (Some("no such row".to_string()), "a missing row"),
            (Some(key(&other)), "another plan's row"),
            (Some(key(&old)), "a row with no person"),
            (Some(key(&verdict)), "a row that is no approval"),
        ] {
            assert_eq!(status(row_key, &state), None, "{why}");
        }
        assert_eq!(status(Some(key(&named)), &root.join("none.redb")), None);
        assert!(!root.join("none.redb").exists(), "a read creates no store");
        let broken = root.join("broken.redb");
        std::fs::write(&broken, "not a store")?;
        assert_eq!(status(Some(key(&named)), &broken), None);

        // The loop's oracle opens no store, so it never names anyone.
        assert!(compute_review_status(root, &plan_id)?.approved_by.is_none());
        Ok(())
    }

    /// FF-WP1: `rocky review --status` — the runner's typed marker oracle.
    /// Pending → reviewed:false with the product binding surfaced from the
    /// plan payload; approved → the marker's identity fields; a malformed
    /// marker is an ERROR, never a silent false.
    #[test]
    fn review_status_reports_pending_then_approved_and_errors_on_invalid() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let payload = serde_json::json!({
            "parallel": 1,
            "product_id": "product:revenue_daily",
            "spec_digest": "sha256:abc",
        });
        let plan_id = crate::plan_store::write_plan(dir.path(), PlanKind::AiAuthored, &payload)?;

        // Pending.
        let status = compute_review_status(dir.path(), &plan_id)?;
        assert_eq!(status.command, "review_status");
        assert_eq!(status.plan_id, plan_id);
        assert_eq!(status.kind, "ai_authored");
        assert!(!status.reviewed);
        assert!(status.reviewed_at.is_none());
        assert!(status.approver.is_none());
        assert_eq!(status.product_id.as_deref(), Some("product:revenue_daily"));
        assert_eq!(status.spec_digest.as_deref(), Some("sha256:abc"));

        // Approved.
        write_review_marker(dir.path(), &plan_id, &dummy_marker(&plan_id))?;
        let status = compute_review_status(dir.path(), &plan_id)?;
        assert!(status.reviewed);
        assert!(status.reviewed_at.is_some());
        assert_eq!(
            status.approver.as_ref().map(|a| a.email.as_str()),
            Some("dev@example.com")
        );
        assert_eq!(status.breaking_change_count, Some(0));

        // Invalid marker → hard error (a polling runner must not wait on a
        // silent false), naming the marker problem.
        std::fs::write(review_marker_path(dir.path(), &plan_id), b"garbage")?;
        let err = compute_review_status(dir.path(), &plan_id)
            .expect_err("an invalid marker is an error, not a status");
        assert!(
            format!("{err:#}").contains("invalid"),
            "the error says the marker is invalid: {err:#}"
        );

        // And an unknown plan errors at the integrity-checked read.
        assert!(compute_review_status(dir.path(), &"f".repeat(64)).is_err());
        Ok(())
    }

    #[test]
    fn message_makes_approval_over_breaking_changes_loud() {
        let findings = Some(vec![]); // gate ran, present (count comes from arg)
        let msg = build_message(true, 3, &findings, "deadbeef");
        assert!(
            msg.contains("WITH 3 breaking change(s)"),
            "approval over breaking changes must be loud: {msg}"
        );
        assert!(msg.contains("explicitly signed off"));
    }

    #[test]
    fn message_dry_run_with_breaking_changes_stays_blocked() {
        let findings = Some(vec![]);
        let msg = build_message(false, 2, &findings, "deadbeef");
        assert!(msg.contains("apply remains blocked"), "dry run msg: {msg}");
        assert!(msg.contains("--approve"));
    }

    #[test]
    fn message_handles_skipped_gate() {
        let msg = build_message(false, 0, &None, "deadbeef");
        assert!(msg.contains("gate skipped"), "skipped-gate msg: {msg}");
    }

    // ---------- review queue ----------

    use chrono::TimeZone;
    use rocky_core::config::PolicyPrincipal;

    fn qd(
        secs: u32,
        plan_id: &str,
        model: &str,
        effect: PolicyEffect,
        cap: PolicyCapability,
    ) -> PolicyDecisionRecord {
        PolicyDecisionRecord {
            approval: None,
            seq: 0,
            keys_recorded: false,
            fail_closed: false,
            models: Vec::new(),
            timestamp: Utc.with_ymd_and_hms(2026, 7, 7, 0, 0, secs).unwrap(),
            plan_id: plan_id.to_string(),
            principal: PolicyPrincipal::Agent,
            capability: cap,
            model: model.to_string(),
            effect,
            rule_id: None,
            reason: "test".to_string(),
            verify_after: Vec::new(),
            auto_apply: None,
            principal_ref: None,
        }
    }

    #[test]
    fn change_class_weight_orders_breaking_over_verb_over_additive() {
        assert!(
            change_class_weight(PolicyCapability::SchemaChangeBreaking)
                > change_class_weight(PolicyCapability::Apply)
        );
        assert!(
            change_class_weight(PolicyCapability::Apply)
                > change_class_weight(PolicyCapability::SchemaChangeAdditive)
        );
        assert_eq!(
            change_class_weight(PolicyCapability::ValueChange),
            change_class_weight(PolicyCapability::SchemaChangeAdditive)
        );
    }

    #[test]
    fn queue_score_rewards_blast_class_and_staleness() {
        // More blast radius ranks higher, all else equal.
        assert!(queue_score(Some(5), 1, 0) > queue_score(Some(0), 1, 0));
        // A more disruptive change class ranks higher.
        assert!(queue_score(Some(0), 3, 0) > queue_score(Some(0), 1, 0));
        // A staler escalation ranks higher.
        assert!(queue_score(Some(0), 1, 7200) > queue_score(Some(0), 1, 0));
        // An unknown blast radius contributes as zero, not as a drop-out.
        assert_eq!(queue_score(None, 2, 0), queue_score(Some(0), 2, 0));
    }

    /// The queue's own description of its ordering has to name the factors
    /// `queue_score` actually multiplies. It said "classification", which in
    /// this codebase is the `[classification]` block's column tags — nothing
    /// the queue reads — and the browser UI prints the string above the
    /// queue, so the page told a reader that classified data ranks higher
    /// (#2009). The middle factor is the change class.
    ///
    /// WHAT THIS PINS, exactly: the string's three tokens and their order,
    /// and that each of the three factors moves the score. WHAT IT CANNOT
    /// PIN: that the middle token names what `change_class_weight` READS.
    /// Rewrite that function tomorrow to read a column classification and
    /// every assertion below still passes — its only argument is a
    /// `PolicyCapability`, so today the compiler is what ties the token to
    /// the change class, not this test. A reviewer changing the weight has
    /// to re-read the string; nothing here will remind them.
    #[test]
    fn the_ranking_string_names_the_factors_the_score_multiplies() {
        assert_eq!(
            QUEUE_RANKING.split(" × ").collect::<Vec<_>>(),
            vec!["blast_radius", "change_class", "staleness"],
            "the three factors, in the order the score applies them"
        );
        assert!(
            !QUEUE_RANKING.contains("classification"),
            "`classification` names the column tags, which the queue never reads: {QUEUE_RANKING}"
        );
        // Each factor moves the score, so none of the three is decoration.
        assert!(queue_score(Some(5), 1, 0) > queue_score(Some(0), 1, 0));
        assert!(
            queue_score(
                Some(0),
                change_class_weight(PolicyCapability::SchemaChangeBreaking),
                0
            ) > queue_score(
                Some(0),
                change_class_weight(PolicyCapability::ValueChange),
                0
            )
        );
        assert!(queue_score(Some(0), 1, 7200) > queue_score(Some(0), 1, 0));
    }

    #[test]
    fn select_outstanding_filters_effect_and_reviewed_and_dedupes() {
        let decisions = vec![
            // require_review, plan A / model x — two rows, newest wins.
            qd(
                1,
                "planA",
                "x",
                PolicyEffect::RequireReview,
                PolicyCapability::SchemaChangeAdditive,
            ),
            qd(
                9,
                "planA",
                "x",
                PolicyEffect::RequireReview,
                PolicyCapability::SchemaChangeBreaking,
            ),
            // require_review on an already-reviewed plan — dropped.
            qd(
                2,
                "planReviewed",
                "y",
                PolicyEffect::RequireReview,
                PolicyCapability::Apply,
            ),
            // not a require_review — never in the queue.
            qd(
                3,
                "planC",
                "z",
                PolicyEffect::Deny,
                PolicyCapability::SchemaChangeBreaking,
            ),
            qd(
                4,
                "planD",
                "w",
                PolicyEffect::Allow,
                PolicyCapability::SchemaChangeAdditive,
            ),
        ];

        let (out, excluded) =
            select_outstanding(&decisions, |plan_id| plan_id == "planReviewed", |_| true);

        // Only planA/x survives: deny + allow excluded, planReviewed filtered.
        assert_eq!(out.len(), 1);
        assert_eq!(excluded, 0);
        let d = out[0];
        assert_eq!(d.plan_id, "planA");
        assert_eq!(d.model, "x");
        // The newest of the two planA/x rows wins (the breaking one at secs=9).
        assert_eq!(d.capability, PolicyCapability::SchemaChangeBreaking);
    }

    /// The latest of `require_review`, `allow` and a policy `deny` per
    /// (plan, model) decides. A later `allow` or policy `deny` supersedes an
    /// older `require_review`. A later fail-closed `deny` (ledger unreadable)
    /// does NOT: it says nothing about the plan, so the escalation stays.
    /// The reverse orders queue: the newest row is the escalation.
    #[test]
    fn a_later_allow_or_policy_deny_supersedes_but_a_fail_closed_deny_does_not() {
        let mut fail_closed_deny = qd(5, "planB", "y", PolicyEffect::Deny, PolicyCapability::Apply);
        fail_closed_deny.fail_closed = true;
        let decisions = vec![
            qd(
                1,
                "planA",
                "x",
                PolicyEffect::RequireReview,
                PolicyCapability::Apply,
            ),
            qd(
                5,
                "planA",
                "x",
                PolicyEffect::Allow,
                PolicyCapability::Apply,
            ),
            qd(
                1,
                "planB",
                "y",
                PolicyEffect::RequireReview,
                PolicyCapability::Apply,
            ),
            fail_closed_deny,
            qd(
                1,
                "planC",
                "z",
                PolicyEffect::Allow,
                PolicyCapability::Apply,
            ),
            qd(
                5,
                "planC",
                "z",
                PolicyEffect::RequireReview,
                PolicyCapability::Apply,
            ),
            qd(1, "planD", "w", PolicyEffect::Deny, PolicyCapability::Apply),
            qd(
                5,
                "planD",
                "w",
                PolicyEffect::RequireReview,
                PolicyCapability::Apply,
            ),
            // A policy deny after the escalation supersedes it.
            qd(
                1,
                "planE",
                "v",
                PolicyEffect::RequireReview,
                PolicyCapability::Apply,
            ),
            qd(5, "planE", "v", PolicyEffect::Deny, PolicyCapability::Apply),
        ];
        let (out, excluded) = select_outstanding(&decisions, |_| false, |_| true);
        assert_eq!(excluded, 0);
        let mut plans: Vec<&str> = out.iter().map(|d| d.plan_id.as_str()).collect();
        plans.sort_unstable();
        assert_eq!(
            plans,
            vec!["planB", "planC", "planD"],
            "an allow or policy deny supersedes; a fail-closed deny does not; new escalations queue"
        );
    }

    /// #1829, legacy rows: a floor deny written before `fail_closed` existed
    /// (or by an older binary on a shared ledger) has no field and reads
    /// `false`. The floor's fixed reason text still marks it, so it does not
    /// supersede the escalation. A plain policy deny of the same shape does.
    #[test]
    fn a_legacy_floor_deny_without_the_field_does_not_supersede() {
        let legacy_json = |reason: &str| {
            serde_json::json!({
                "timestamp": "2026-07-07T00:00:05Z",
                "plan_id": "planL",
                "principal": "agent",
                "capability": "apply",
                "model": "m",
                "effect": "deny",
                "rule_id": null,
                "reason": reason,
            })
        };
        let floor_reason = format!(
            "matched rule 0; policy ledger unreadable — freeze/budget state unverifiable, agent \
             mutation refused {}",
            crate::commands::apply::FAIL_CLOSED_FLOOR_MARKER
        );
        let legacy_floor: PolicyDecisionRecord =
            serde_json::from_value(legacy_json(&floor_reason)).expect("a legacy row parses");
        assert!(
            !legacy_floor.fail_closed,
            "the field is absent on a legacy row"
        );
        let legacy_policy: PolicyDecisionRecord =
            serde_json::from_value(legacy_json("matched rule 0")).expect("a legacy row parses");
        let escalation = qd(
            1,
            "planL",
            "m",
            PolicyEffect::RequireReview,
            PolicyCapability::Apply,
        );

        let floor = vec![escalation.clone(), legacy_floor];
        let (out, _) = select_outstanding(&floor, |_| false, |_| true);
        assert_eq!(
            out.len(),
            1,
            "the escalation stays after a legacy floor deny"
        );
        assert_eq!(out[0].effect, PolicyEffect::RequireReview);

        let policy = vec![escalation, legacy_policy];
        let (out, _) = select_outstanding(&policy, |_| false, |_| true);
        assert!(out.is_empty(), "a legacy policy deny still supersedes");
    }

    /// FIX: decision-only custody rows (`draft:*`, `autoapply:*`, …) whose
    /// plan_id resolves to no persisted plan must not render as approvable
    /// queue items — `rocky review --approve` bails at `read_plan` for them,
    /// so they would sit pending forever. They stay in the ledger; the queue
    /// counts them out.
    #[test]
    fn select_outstanding_excludes_planless_custody_rows_and_counts_them() {
        let decisions = vec![
            qd(
                1,
                "draft:orders_daily",
                "orders_daily",
                PolicyEffect::RequireReview,
                PolicyCapability::SchemaChangeBreaking,
            ),
            qd(
                2,
                "draft-contract:orders_daily",
                "orders_daily",
                PolicyEffect::RequireReview,
                PolicyCapability::Apply,
            ),
            qd(
                3,
                "autoapply:run-abc",
                "raw_events",
                PolicyEffect::RequireReview,
                PolicyCapability::SchemaChangeAdditive,
            ),
            // A real planned escalation — its plan file exists.
            qd(
                4,
                "planReal",
                "dim_customer",
                PolicyEffect::RequireReview,
                PolicyCapability::Apply,
            ),
        ];

        let (out, excluded) =
            select_outstanding(&decisions, |_| false, |plan_id| plan_id == "planReal");

        assert_eq!(out.len(), 1, "only the plan-backed escalation surfaces");
        assert_eq!(out[0].plan_id, "planReal");
        assert_eq!(excluded, 3, "the three custody-only rows are counted out");
    }

    /// #2293: a row written after the clock stepped back is the later one. The
    /// queue picks by insertion order, so the `allow` that cleared an
    /// escalation wins although its timestamp is older, and a `require_review`
    /// written after a rollback is not hidden by an older `allow`.
    #[test]
    fn queue_picks_the_row_written_last_after_a_clock_rollback() {
        let dir = tempfile::tempdir().unwrap();
        let store = StateStore::open(&dir.path().join("state.redb")).unwrap();
        // Written first, dated later (10:00).
        let mut first = qd(
            0,
            "planA",
            "m",
            PolicyEffect::RequireReview,
            PolicyCapability::Apply,
        );
        // Written second, dated EARLIER (09:58): the clock stepped back.
        let mut second = qd(
            0,
            "planA",
            "m",
            PolicyEffect::Allow,
            PolicyCapability::Apply,
        );
        first.timestamp = Utc.with_ymd_and_hms(2026, 7, 7, 10, 0, 0).unwrap();
        second.timestamp = Utc.with_ymd_and_hms(2026, 7, 7, 9, 58, 0).unwrap();
        store.record_policy_decision(&first).unwrap();
        store.record_policy_decision(&second).unwrap();
        let rows = store.list_policy_decisions().unwrap();
        let (out, _) = select_outstanding(&rows, |_| false, |_| true);
        assert!(
            out.is_empty(),
            "the later allow cleared the escalation: {out:?}"
        );

        // The other way round: the allow is dated later, the escalation was
        // written last (dated earlier). The escalation is outstanding.
        let dir = tempfile::tempdir().unwrap();
        let store = StateStore::open(&dir.path().join("state.redb")).unwrap();
        let mut allow = qd(
            0,
            "planB",
            "m",
            PolicyEffect::Allow,
            PolicyCapability::Apply,
        );
        let mut escalation = qd(
            0,
            "planB",
            "m",
            PolicyEffect::RequireReview,
            PolicyCapability::Apply,
        );
        allow.timestamp = Utc.with_ymd_and_hms(2026, 7, 7, 10, 0, 0).unwrap();
        escalation.timestamp = Utc.with_ymd_and_hms(2026, 7, 7, 9, 58, 0).unwrap();
        store.record_policy_decision(&allow).unwrap();
        store.record_policy_decision(&escalation).unwrap();
        let rows = store.list_policy_decisions().unwrap();
        let (out, _) = select_outstanding(&rows, |_| false, |_| true);
        assert_eq!(out.len(), 1, "the escalation was written last: {out:?}");
        assert_eq!(out[0].effect, PolicyEffect::RequireReview);
    }

    /// #2293: the scan cap keeps the rows written last, not the rows dated
    /// last, so an escalation written after a rollback is not aged out.
    #[test]
    fn queue_scan_cap_keeps_rows_written_last_after_a_clock_rollback() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let plans_dir = root.join(".rocky").join("plans");
        std::fs::create_dir_all(&plans_dir).unwrap();
        std::fs::write(plans_dir.join("planX.json"), "{}").unwrap();
        let store = StateStore::open(&root.join("state.redb")).unwrap();
        // Three escalations; the last one written is dated EARLIEST.
        for (i, hour) in [(1, 12), (2, 11), (3, 9)] {
            let mut r = qd(
                0,
                "planX",
                &format!("m{i}"),
                PolicyEffect::RequireReview,
                PolicyCapability::Apply,
            );
            r.timestamp = Utc.with_ymd_and_hms(2026, 7, 7, hour, 0, 0).unwrap();
            store.record_policy_decision(&r).unwrap();
        }
        let decisions = store.list_policy_decisions().unwrap();
        let now = Utc.with_ymd_and_hms(2026, 7, 7, 13, 0, 0).unwrap();
        let (entries, _) = build_queue(
            root,
            &root.join("rocky.toml"),
            &root.join("state.redb"),
            &root.join("models"),
            &decisions,
            now,
            2,
        )
        .expect("no rocky.toml is written here, so the config leg must not refuse");
        let models: Vec<&str> = entries.iter().map(|e| e.model.as_str()).collect();
        assert!(
            models.contains(&"m3"),
            "the row written last must stay in the cap: {models:?}"
        );
        assert!(!models.contains(&"m1"), "m1 was written first: {models:?}");
    }

    /// FIX: the scan cap must keep the NEWEST rows. `list_policy_decisions`
    /// returns oldest-first, so a naive head-`take` would silently age the
    /// newest genuinely-pending escalations out of a >cap ledger.
    #[test]
    fn queue_scan_cap_keeps_newest_rows() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        // Every row references a real plan file so the existence filter is not
        // what excludes anything here.
        let plans_dir = root.join(".rocky").join("plans");
        std::fs::create_dir_all(&plans_dir).unwrap();
        std::fs::write(plans_dir.join("planX.json"), "{}").unwrap();

        // Oldest-first ledger, one model per row (m1 oldest … m5 newest).
        let decisions: Vec<PolicyDecisionRecord> = (1..=5)
            .map(|i| {
                qd(
                    i,
                    "planX",
                    &format!("m{i}"),
                    PolicyEffect::RequireReview,
                    PolicyCapability::Apply,
                )
            })
            .collect();

        let now = Utc.with_ymd_and_hms(2026, 7, 7, 1, 0, 0).unwrap();
        let (entries, excluded) = build_queue(
            root,
            &root.join("rocky.toml"),
            &root.join("state.redb"),
            &root.join("models"),
            &decisions,
            now,
            2, // injected cap — production passes MAX_HISTORY_SCAN
        )
        .expect("no rocky.toml is written here, so the config leg must not refuse");

        assert_eq!(excluded, 0);
        assert_eq!(entries.len(), 2, "only the capped scan window surfaces");
        let models: Vec<&str> = entries.iter().map(|e| e.model.as_str()).collect();
        assert!(
            models.contains(&"m5"),
            "the newest pending row must appear: {models:?}"
        );
        assert!(
            models.contains(&"m4"),
            "the second-newest pending row must appear: {models:?}"
        );
        assert!(
            !models.contains(&"m1"),
            "rows beyond the cap are the OLDEST, not the newest: {models:?}"
        );
    }

    /// FIX: the review gate's paths anchor at the project root, not the
    /// process cwd — a governor MCP approve runs from an unrelated cwd.
    #[test]
    fn review_gate_paths_resolve_against_root_not_cwd() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        std::fs::create_dir_all(root.join("models")).unwrap();
        let cfg: rocky_core::config::RockyConfig =
            toml::from_str("[adapter.default]\ntype = \"duckdb\"\n").unwrap();
        let select = |models_dir: &Path| {
            let plan: RunPlan = serde_json::from_value(serde_json::json!({
                "parallel": 1, "model": "m", "models_dir": models_dir,
            }))
            .unwrap();
            super::super::apply::run_model_selection_at(&cfg, root, &root.join("rocky.toml"), &plan)
                .unwrap()
        };

        let (models_dir, glob) = select(Path::new("models"));
        assert_eq!(models_dir, root.join("models"));
        assert!(glob.is_none());
        assert!(
            models_dir.is_dir(),
            "root-joined models dir must be found regardless of cwd"
        );
        // The schema-cache state path follows the CLI/MCP default
        // (`<models_dir>/.rocky-state.redb`), not the old hardcoded
        // cwd-relative `.rocky/state.redb`.
        assert_eq!(
            review_state_path(&models_dir),
            root.join("models").join(".rocky-state.redb")
        );

        // An absolute selected directory is used verbatim.
        let elsewhere = tempfile::tempdir().unwrap();
        let (abs_dir, _) = select(elsewhere.path());
        assert_eq!(abs_dir, elsewhere.path());
    }

    /// FIX: an approved plan's later apply-time re-evaluation rows (same
    /// plan_id) must not resurrect it in the queue — the marker filter clears
    /// every row of a reviewed plan, whatever model the row names.
    #[test]
    fn approved_plan_does_not_relist_after_apply_records_more_rows() {
        let decisions = vec![
            qd(
                1,
                "planB",
                "a",
                PolicyEffect::RequireReview,
                PolicyCapability::Backfill,
            ),
            // Post-approval apply evaluated policy again and recorded fresh
            // rows under the same plan.
            qd(
                5,
                "planB",
                "a",
                PolicyEffect::RequireReview,
                PolicyCapability::Backfill,
            ),
            qd(
                6,
                "planB",
                "b",
                PolicyEffect::RequireReview,
                PolicyCapability::Backfill,
            ),
        ];
        let (out, excluded) = select_outstanding(&decisions, |pid| pid == "planB", |_| true);
        assert!(out.is_empty(), "a reviewed plan never re-lists: {out:?}");
        assert_eq!(excluded, 0);
    }

    // ------------------------------------------------------------------
    // #1680 — the priority case.
    //
    // `rocky review <plan> --approve` on a PRESENT-but-unloadable
    // `rocky.toml` used to fold every config error into an empty schema map,
    // classify a real type change as `Unknown`-vs-`Unknown`, find nothing,
    // and then write a marker recording `breaking_change_count = 0`. That is
    // a signed-off zero for a gate that never ran.
    // ------------------------------------------------------------------

    /// Parses as TOML, fails a validator: `fivetran` is discovery-only and
    /// needs `kind = "discovery"`. Present-and-broken, never absent.
    const BROKEN_CONFIG_1680: &str =
        "[adapter.ft]\ntype = \"fivetran\"\napi_key = \"k\"\napi_secret = \"s\"\n";

    /// Loads under the credential-TOLERANT loader (#1536), refuses under the
    /// strict one this site used before.
    const UNSET_CREDENTIAL_CONFIG_1680: &str = "[adapters.default]\ntype = \"databricks\"\n\
         host = \"${ROCKY_T_1680_REVIEW_UNSET}\"\n";

    /// Build a reviewable AI-authored plan in `root`, with a real models tree
    /// so the refusal cannot be confused with the missing-models-dir skip.
    fn seed_reviewable_plan(root: &Path) -> anyhow::Result<String> {
        let models_dir = root.join("models");
        std::fs::create_dir_all(&models_dir)?;
        std::fs::write(models_dir.join("m.sql"), "SELECT id FROM src.raw.t")?;
        std::fs::write(
            models_dir.join("m.toml"),
            "name = \"m\"\n[strategy]\ntype = \"full_refresh\"\n[target]\ncatalog = \"\"\nschema = \"main\"\n",
        )?;
        let payload = serde_json::json!({ "parallel": 1, "models_dir": "models" });
        crate::plan_store::write_plan(root, PlanKind::AiAuthored, &payload)
    }

    fn seed_fingerprinted_reviewable_plan(root: &Path) -> anyhow::Result<String> {
        let legacy = seed_reviewable_plan(root)?;
        let plan = read_plan(root, &legacy)?;
        let run_plan: RunPlan = serde_json::from_value(plan.payload)?;
        let capabilities = super::super::plan::compute_embedded_capabilities(
            &root.join("rocky.toml"),
            &root.join("models"),
            "HEAD",
            Some(&root.join("state.redb")),
            None,
            false,
        )?;
        crate::plan_store::write_plan_governed(
            root,
            PlanKind::AiAuthored,
            &run_plan,
            PolicyPrincipal::Agent,
            capabilities,
        )
    }

    /// FAIL-BEFORE: with a broken config, `--approve` must refuse and write NO
    /// marker. On unmodified production code this returns `Ok`, reports
    /// "no breaking changes", and leaves a marker on disk.
    #[tokio::test]
    async fn review_approve_refuses_an_unloadable_config_and_writes_no_marker() -> anyhow::Result<()>
    {
        let dir = tempfile::tempdir()?;
        let root = dir.path();
        let plan_id = seed_reviewable_plan(root)?;
        let config_path = root.join("rocky.toml");
        std::fs::write(&config_path, BROKEN_CONFIG_1680)?;

        let marker_path = review_marker_path(root, &plan_id);
        assert!(!marker_path.exists(), "no marker before the approve");

        let err = compute_review_with_state_path(
            root,
            &config_path,
            Some(&root.join("state.redb")),
            &plan_id,
            "HEAD",
            test_approval(),
        )
        .await
        .expect_err("--approve on an unloadable rocky.toml must refuse");
        let rendered = format!("{err:#}");
        assert!(
            rendered.contains("failed to load config from") && rendered.contains("rocky.toml"),
            "the refusal must name the config file, got: {rendered}"
        );

        // The load-bearing half: nothing was recorded.
        assert!(
            !marker_path.exists(),
            "a refused review must leave NO approval marker on disk"
        );
        assert!(
            !ai_plan_is_reviewed(root, &plan_id),
            "a refused review must not unblock `rocky apply`"
        );
        Ok(())
    }

    /// The dry run refuses too — the report it would print carries the same
    /// bogus zero, so `--approve` is not the only surface that must not lie.
    #[tokio::test]
    async fn review_dry_run_refuses_an_unloadable_config() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let root = dir.path();
        let plan_id = seed_reviewable_plan(root)?;
        let config_path = root.join("rocky.toml");
        std::fs::write(&config_path, BROKEN_CONFIG_1680)?;

        assert!(
            compute_review(root, &config_path, &plan_id, "HEAD", None)
                .await
                .is_err(),
            "the dry run must refuse an unloadable config too"
        );
        Ok(())
    }

    /// HONEST FAILURE (a): a project with NO `rocky.toml` reviews exactly as
    /// before — the gate is skipped for want of a git base, and `--approve`
    /// still writes the marker.
    #[tokio::test]
    async fn review_approve_still_works_without_any_config() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let root = dir.path();
        let plan_id = seed_fingerprinted_reviewable_plan(root)?;
        let config_path = root.join("rocky.toml");
        assert!(!config_path.exists());

        // Discriminate: the gate itself must SKIP on an absent config and
        // REFUSE on a broken one. Without this the assertion below would pass
        // for the wrong reason — the marker is written here anyway, because
        // the base compile has no git repo to read.
        let models_dir = root.join("models");
        let state_path = review_state_path(&models_dir);
        assert!(
            compute_review_findings(
                &config_path,
                &models_dir,
                None,
                None,
                &state_path,
                "HEAD",
                None
            )
            .is_ok(),
            "an absent rocky.toml must skip the gate, never refuse it"
        );
        let broken = root.join("broken.toml");
        std::fs::write(&broken, BROKEN_CONFIG_1680)?;
        assert!(
            compute_review_findings(&broken, &models_dir, None, None, &state_path, "HEAD", None)
                .is_err(),
            "a present-but-broken rocky.toml must refuse the gate"
        );

        let out = compute_review_with_state_path(
            root,
            &config_path,
            Some(&root.join("state.redb")),
            &plan_id,
            "HEAD",
            test_approval(),
        )
        .await
        .expect("a missing rocky.toml must not refuse a review");
        assert!(out.marker_written, "the marker must still be written");
        assert!(review_marker_path(root, &plan_id).exists());
        Ok(())
    }

    /// HONEST FAILURE (b): a VALID config whose adapter connection field holds
    /// an unset `${VAR}` must not refuse. This site used the STRICT loader, so
    /// that config used to fail the load and silently cool the schema cache —
    /// the classifier then typed every source leaf as `Unknown`. The tolerant
    /// loader accepts it, and the review proceeds.
    #[tokio::test]
    async fn review_approve_tolerates_an_unset_credential_var() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let root = dir.path();
        let config_path = root.join("rocky.toml");
        std::fs::write(&config_path, UNSET_CREDENTIAL_CONFIG_1680)?;
        let plan_id = seed_fingerprinted_reviewable_plan(root)?;

        // Pin that the loader swap is what decides this, in both directions.
        assert!(
            rocky_core::config::load_rocky_config(&config_path).is_err(),
            "fixture must fail the STRICT loader, or this proves nothing"
        );
        assert!(
            rocky_core::config::load_optional_project_config(Some(&config_path))
                .expect("the tolerant loader must accept an unset adapter credential")
                .is_some()
        );

        let out = compute_review_with_state_path(
            root,
            &config_path,
            Some(&root.join("state.redb")),
            &plan_id,
            "HEAD",
            test_approval(),
        )
        .await
        .expect("an unset credential var must not refuse a review");
        assert!(out.marker_written, "the marker must still be written");
        Ok(())
    }

    /// The marker-only kinds have no breaking-change gate, but since C2-P0
    /// an approval records a ledger row, and the row needs the `[state]`
    /// backend the config names. So a present config that does not load
    /// refuses the approval, with no row and no marker. Pinned so the change
    /// from the earlier carve-out is a decision on the record.
    #[tokio::test]
    async fn marker_only_kinds_refuse_approval_on_an_unloadable_config() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let root = dir.path();
        let plan_id =
            crate::plan_store::write_plan(root, PlanKind::Gc, &serde_json::json!({ "a": 1 }))?;
        let config_path = root.join("rocky.toml");
        std::fs::write(&config_path, BROKEN_CONFIG_1680)?;

        let out = compute_review_with_state_path(
            root,
            &config_path,
            Some(&root.join("state.redb")),
            &plan_id,
            "HEAD",
            test_approval(),
        )
        .await
        .expect_err("the ledger row's backend cannot be resolved");
        assert!(
            format!("{out:#}").contains("refusing to approve"),
            "{out:#}"
        );
        assert!(!review_marker_path(root, &plan_id).exists());
        assert!(!root.join("state.redb").exists());
        Ok(())
    }

    // ------------------------------------------------------------------
    // `rocky review --queue` — the config leg (#1702)
    //
    // `build_queue` called `compile_project(..).ok()`, which re-swallowed the
    // refusal #1667 added inside `audit::compile_project`. A broken
    // `rocky.toml` therefore ranked EVERY escalation with "blast radius
    // unknown" — the same ranking a healthy project with no downstream models
    // produces. These tests drive `compute_review_queue`, the caller shared by
    // the CLI, `GET /api/v1/review/queue` and the governor's `review_queue`
    // MCP tool, so a `.ok()` put back at the call site fails them.
    // ------------------------------------------------------------------

    /// Parses as TOML, fails a validator: `fivetran` is discovery-only and
    /// needs `kind = "discovery"`. Present-and-broken, never absent.
    const BROKEN_CONFIG_1702: &str =
        "[adapter.ft]\ntype = \"fivetran\"\napi_key = \"k\"\napi_secret = \"s\"\n";

    /// Loads under the credential-TOLERANT loader (#1536), refuses under the
    /// strict one: `${...}` is unset and sits in an adapter connection field.
    const UNSET_CREDENTIAL_CONFIG_1702: &str = "[adapters.wh]\ntype = \"databricks\"\n\
         host = \"${ROCKY_T_1702_UNSET}\"\n";

    /// One outstanding `require_review` escalation, backed by a plan file so
    /// `select_outstanding` keeps it. Returns the state-store path.
    fn seed_pending_escalation(root: &Path) -> std::path::PathBuf {
        let plans = root.join(".rocky").join("plans");
        std::fs::create_dir_all(&plans).unwrap();
        std::fs::write(plans.join("planQ.json"), "{}").unwrap();

        let state_path = root.join("state.redb");
        let store = StateStore::open(&state_path).unwrap();
        store
            .record_policy_decision(&qd(
                1,
                "planQ",
                "fct_orders",
                PolicyEffect::RequireReview,
                PolicyCapability::SchemaChangeBreaking,
            ))
            .unwrap();
        state_path
    }

    // --- #1766: a plan-level escalation's blast radius ------------------
    //
    // `record_plan_review_escalation` puts a human SUMMARY in `model`
    // ("backfill: 3 model(s)", "gc: 9 artifact(s) across 4 model(s)",
    // "restore: orders (a1b2c3...)"). None of those is a graph key, so the
    // ranking's `blast_radius_of` lookup missed on every plan-level row and
    // the whole class ranked on class and age alone. The `models` set is what
    // it looks up now.

    /// A four-model graph on disk: `a -> b -> c` and `a -> d`.
    ///
    /// Transitive downstream counts: a=3, b=1, c=0, d=0.
    fn write_blast_graph(models_dir: &Path) {
        std::fs::create_dir_all(models_dir).unwrap();
        for (name, sql) in [
            ("a", "SELECT id FROM source.raw.t"),
            ("b", "SELECT id FROM a"),
            ("c", "SELECT id FROM b"),
            ("d", "SELECT id FROM a"),
        ] {
            std::fs::write(models_dir.join(format!("{name}.sql")), sql).unwrap();
            std::fs::write(
                models_dir.join(format!("{name}.toml")),
                format!(
                    "name = \"{name}\"\n\n[strategy]\ntype = \"full_refresh\"\n\n\
                     [target]\ncatalog = \"c\"\nschema = \"s\"\ntable = \"{name}\"\n"
                ),
            )
            .unwrap();
        }
    }

    /// Back a plan id with a file so `select_outstanding` keeps its row.
    fn touch_plan_file(root: &Path, plan_id: &str) {
        let plans = root.join(".rocky").join("plans");
        std::fs::create_dir_all(&plans).unwrap();
        std::fs::write(plans.join(format!("{plan_id}.json")), "{}").unwrap();
    }

    /// **The fixture the plan asked for.** Two pending gc plans, ranked.
    ///
    /// This is the case nobody had checked: backfill's collision was
    /// documented, gc's was assumed to be "the same code shape" without
    /// anyone running it. It is the same USER-VISIBLE consequence — two gc
    /// plans, one that would delete a leaf and one that would delete a model
    /// three others read from, arriving in the queue indistinguishable.
    ///
    /// The discriminator is deliberate: `gc_aaa` (the harmless one) sorts
    /// FIRST on the plan-id tie-break, so under the old lookup — where both
    /// radii are unknown and both scores equal — it leads the queue. It only
    /// drops to second if the ranking actually resolved `gc_bbb`'s models.
    /// Reverting `graph_keys()` to `&d.model` makes this test fail.
    #[test]
    fn two_pending_gc_plans_rank_by_what_they_would_delete_not_by_age() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        let models_dir = root.join("models");
        write_blast_graph(&models_dir);
        let state_path = root.join("state.redb");

        // gc_aaa evicts from `c`, a leaf: nothing downstream.
        touch_plan_file(root, "gc_aaa");
        record_plan_review_escalation(
            &state_path,
            "gc_aaa",
            PolicyPrincipal::Human,
            &rocky_core::config::PrincipalRef::unnamed(),
            PolicyCapability::Gc,
            "gc: 1 artifact(s) across 1 model(s)",
            vec!["c".to_string()],
            "gc plan awaits review",
        );
        // gc_bbb evicts from `b`, which `c` reads from.
        touch_plan_file(root, "gc_bbb");
        let queue_actor = rocky_core::config::PrincipalRef {
            token_id: None,
            id: rocky_core::config::PrincipalId::parse_asserted("queue-actor").unwrap(),
            source: rocky_core::config::PrincipalIdSource::Flag,
        };
        record_plan_review_escalation(
            &state_path,
            "gc_bbb",
            PolicyPrincipal::Human,
            &queue_actor,
            PolicyCapability::Gc,
            "gc: 1 artifact(s) across 1 model(s)",
            vec!["b".to_string()],
            "gc plan awaits review",
        );

        let out = compute_review_queue(root, &root.join("rocky.toml"), &state_path, &models_dir)
            .expect("the queue must rank");
        assert_eq!(out.total, 2);
        assert_eq!(
            out.pending[0].plan_id, "gc_bbb",
            "the gc plan with something downstream must outrank the leaf one; \
             it does not sort first on id, so only the blast radius can put it there"
        );
        assert_eq!(out.pending[0].blast_radius, Some(1));
        // RV4-P1: the escalation row carries the actor, and the queue shows it.
        assert_eq!(out.pending[0].principal_id.as_deref(), Some("queue-actor"));
        assert_eq!(out.pending[1].principal_id.as_deref(), Some("unnamed"));
        assert_eq!(out.pending[1].plan_id, "gc_aaa");
        assert_eq!(
            out.pending[1].blast_radius,
            Some(0),
            "a leaf's radius is a MEASURED zero, which must not read as unknown"
        );
        // The label is untouched, so the drill keys and the display are too.
        assert_eq!(out.pending[0].model, "gc: 1 artifact(s) across 1 model(s)");
        assert!(
            out.pending[0]
                .decision_ref
                .ends_with("|gc: 1 artifact(s) across 1 model(s)"),
            "the decision_ref still ends in the label: {}",
            out.pending[0].decision_ref
        );
    }

    /// A backfill's radius is the union over its models, and the order the
    /// set arrives in cannot change it.
    ///
    /// The seed `a` reaches `b`, `c` and `d`; the leaves reach nothing. The
    /// union is the same three whichever way the list is written, which is
    /// what a set-valued answer has to guarantee.
    #[test]
    fn a_backfill_ranks_on_the_union_of_its_models_whatever_the_order() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        let models_dir = root.join("models");
        write_blast_graph(&models_dir);
        let state_path = root.join("state.redb");

        for (plan_id, models) in [
            ("bf_widest_last", vec!["c", "d", "a"]),
            ("bf_widest_first", vec!["a", "c", "d"]),
        ] {
            touch_plan_file(root, plan_id);
            record_plan_review_escalation(
                &state_path,
                plan_id,
                PolicyPrincipal::Agent,
                &rocky_core::config::PrincipalRef::unnamed(),
                PolicyCapability::Backfill,
                "backfill: 3 model(s)",
                models.into_iter().map(str::to_string).collect(),
                "backfill plan awaits review",
            );
        }

        let out = compute_review_queue(root, &root.join("rocky.toml"), &state_path, &models_dir)
            .expect("the queue must rank");
        assert_eq!(out.total, 2);
        for e in &out.pending {
            assert_eq!(
                e.blast_radius,
                Some(3),
                "{} must rank on `a` (b, c, d downstream), not on a leaf",
                e.plan_id
            );
        }
    }

    /// **Union, not `max`.** Two disjoint roots reach twice as far as one.
    ///
    /// `blast_radius_of` takes a single name, so an aggregation rule had to be
    /// chosen, and `max` was the wrong one: it discards every closure but the
    /// biggest. A plan over `a` and `x` — three downstream models each, no
    /// overlap — reaches six models, and `max` reported three, the same number
    /// as a plan over `a` alone. The two plans were indistinguishable in the
    /// ranking, which is the defect #1766 exists to remove.
    ///
    /// Restoring `max` makes this fail. `sum` would pass here and fail
    /// `overlapping_closures_are_counted_once` below; only the deduplicated
    /// union passes both.
    #[test]
    fn two_disjoint_roots_reach_further_than_one() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        let models_dir = root.join("models");
        std::fs::create_dir_all(&models_dir).unwrap();
        // Two unrelated trees: a -> {b, c, d} and x -> {y, z, w}.
        for (name, sql) in [
            ("a", "SELECT id FROM source.raw.t"),
            ("b", "SELECT id FROM a"),
            ("c", "SELECT id FROM b"),
            ("d", "SELECT id FROM a"),
            ("x", "SELECT id FROM source.raw.u"),
            ("y", "SELECT id FROM x"),
            ("z", "SELECT id FROM y"),
            ("w", "SELECT id FROM x"),
        ] {
            std::fs::write(models_dir.join(format!("{name}.sql")), sql).unwrap();
            std::fs::write(
                models_dir.join(format!("{name}.toml")),
                format!(
                    "name = \"{name}\"\n\n[strategy]\ntype = \"full_refresh\"\n\n\
                     [target]\ncatalog = \"c\"\nschema = \"s\"\ntable = \"{name}\"\n"
                ),
            )
            .unwrap();
        }
        let state_path = root.join("state.redb");

        // `bf_one` sorts FIRST on the plan-id tie-break, so under `max` — where
        // both score 3 — it led the queue. Only a wider measured radius on
        // `bf_two` can move it.
        touch_plan_file(root, "bf_one");
        record_plan_review_escalation(
            &state_path,
            "bf_one",
            PolicyPrincipal::Agent,
            &rocky_core::config::PrincipalRef::unnamed(),
            PolicyCapability::Backfill,
            "backfill: 1 model(s)",
            vec!["a".to_string()],
            "backfill plan awaits review",
        );
        touch_plan_file(root, "bf_two");
        record_plan_review_escalation(
            &state_path,
            "bf_two",
            PolicyPrincipal::Agent,
            &rocky_core::config::PrincipalRef::unnamed(),
            PolicyCapability::Backfill,
            "backfill: 2 model(s)",
            vec!["a".to_string(), "x".to_string()],
            "backfill plan awaits review",
        );

        let out = compute_review_queue(root, &root.join("rocky.toml"), &state_path, &models_dir)
            .expect("the queue must rank");
        assert_eq!(out.total, 2);
        let radius = |plan: &str| {
            out.pending
                .iter()
                .find(|e| e.plan_id == plan)
                .unwrap_or_else(|| panic!("{plan} must be in the queue"))
                .blast_radius
        };
        assert_eq!(radius("bf_one"), Some(3), "a alone reaches b, c, d");
        assert_eq!(
            radius("bf_two"),
            Some(6),
            "a and x are disjoint, so the plan reaches all six — `max` said 3"
        );
        assert_eq!(
            out.pending[0].plan_id, "bf_two",
            "the wider plan leads; it does not sort first on id, so only the \
             radius can put it there"
        );
    }

    /// The union counts each reached model **once**, so an overlap is not
    /// double-counted.
    ///
    /// This is the half that rules out `sum`. `a` reaches `b`, `c`, `d`; `b`
    /// reaches `c`. A plan over both reaches three distinct models, not four.
    #[test]
    fn overlapping_closures_are_counted_once() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        let models_dir = root.join("models");
        write_blast_graph(&models_dir);
        let state_path = root.join("state.redb");

        touch_plan_file(root, "bf_overlap");
        record_plan_review_escalation(
            &state_path,
            "bf_overlap",
            PolicyPrincipal::Agent,
            &rocky_core::config::PrincipalRef::unnamed(),
            PolicyCapability::Backfill,
            "backfill: 2 model(s)",
            vec!["a".to_string(), "b".to_string()],
            "backfill plan awaits review",
        );

        let out = compute_review_queue(root, &root.join("rocky.toml"), &state_path, &models_dir)
            .expect("the queue must rank");
        assert_eq!(
            out.pending[0].blast_radius,
            Some(3),
            "a reaches b, c, d and b reaches c — three distinct models, not four"
        );
    }

    /// **A partly resolvable plan is unknown, not a small number.**
    ///
    /// The sharpest case in the whole fix, and the one the first version got
    /// wrong. `c` is a live leaf, so `blast_radius_of("c")` returns
    /// `Some(empty)` — a real, measured zero. `deleted_since` is absent and
    /// returns `None`. Under a `filter_map` + `max` the absent member was
    /// simply dropped, leaving `Some(0)`, and the queue rendered
    /// "0 downstream" for a plan half of which could not be looked up at all.
    ///
    /// A measured zero and an unknown are different answers. Only one of them
    /// is true here, and it is not the one that reads as a measurement.
    ///
    /// The second half is the discriminator: the SAME leaf alone really does
    /// measure zero, so this test cannot pass by making every leaf unknown.
    #[test]
    fn a_partly_resolvable_plan_is_unknown_not_a_measured_zero() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        let models_dir = root.join("models");
        write_blast_graph(&models_dir);
        let state_path = root.join("state.redb");

        // A live leaf PLUS a model the graph no longer has.
        touch_plan_file(root, "gc_partial");
        record_plan_review_escalation(
            &state_path,
            "gc_partial",
            PolicyPrincipal::Human,
            &rocky_core::config::PrincipalRef::unnamed(),
            PolicyCapability::Gc,
            "gc: 2 artifact(s) across 2 model(s)",
            vec!["c".to_string(), "deleted_since".to_string()],
            "gc plan awaits review",
        );
        // The same leaf on its own.
        touch_plan_file(root, "gc_leaf_only");
        record_plan_review_escalation(
            &state_path,
            "gc_leaf_only",
            PolicyPrincipal::Human,
            &rocky_core::config::PrincipalRef::unnamed(),
            PolicyCapability::Gc,
            "gc: 1 artifact(s) across 1 model(s)",
            vec!["c".to_string()],
            "gc plan awaits review",
        );

        let out = compute_review_queue(root, &root.join("rocky.toml"), &state_path, &models_dir)
            .expect("the queue must rank");
        let radius = |plan: &str| {
            out.pending
                .iter()
                .find(|e| e.plan_id == plan)
                .unwrap_or_else(|| panic!("{plan} must be in the queue"))
                .blast_radius
        };
        assert_eq!(
            radius("gc_partial"),
            None,
            "one member of this plan cannot be resolved, so the radius is \
             unknown — never a zero that reads as a measurement"
        );
        assert_eq!(
            radius("gc_leaf_only"),
            Some(0),
            "the same leaf alone IS a measured zero, so unknown is not simply \
             what every leaf now returns"
        );
    }

    /// **The empty set is reachable, and it must rank as unknown.**
    ///
    /// Three ways to get here, and all of them end in the same honest answer:
    /// a pre-v28 row (no `models` key in the blob at all), a row whose models
    /// were all deleted from the graph since, and a caller that resolved no
    /// model set to record. None of them may produce a measured `Some(0)` —
    /// that would claim "nothing downstream" about a plan nobody could look
    /// up, and rank it above a real leaf on the tie-break.
    #[test]
    fn a_plan_level_row_with_no_resolvable_model_ranks_unknown_not_zero() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        let models_dir = root.join("models");
        write_blast_graph(&models_dir);
        let state_path = root.join("state.redb");

        // (1) Empty set — a pre-v28 row reads back exactly like this.
        touch_plan_file(root, "p_empty");
        record_plan_review_escalation(
            &state_path,
            "p_empty",
            PolicyPrincipal::Agent,
            &rocky_core::config::PrincipalRef::unnamed(),
            PolicyCapability::Backfill,
            "backfill: 2 model(s)",
            Vec::new(),
            "backfill plan awaits review",
        );
        // (2) A set naming only models the graph does not have.
        touch_plan_file(root, "p_gone");
        record_plan_review_escalation(
            &state_path,
            "p_gone",
            PolicyPrincipal::Agent,
            &rocky_core::config::PrincipalRef::unnamed(),
            PolicyCapability::Backfill,
            "backfill: 1 model(s)",
            vec!["deleted_since".to_string()],
            "backfill plan awaits review",
        );

        let out = compute_review_queue(root, &root.join("rocky.toml"), &state_path, &models_dir)
            .expect("the queue must rank");
        assert_eq!(
            out.total, 2,
            "both rows still LIST — unknown is not a drop-out"
        );
        for e in &out.pending {
            assert_eq!(
                e.blast_radius, None,
                "{} resolves no model, so its radius is unknown, never a measured zero",
                e.plan_id
            );
        }
        // And the entry says which it is. The pre-v28 row's `model` is a label
        // that resolves nowhere, and the entry does not hand it over as if it
        // were a name: `models` is empty, which is the documented "unknown".
        let by_plan = |plan: &str| {
            out.pending
                .iter()
                .find(|e| e.plan_id == plan)
                .unwrap_or_else(|| panic!("{plan} must be listed"))
        };
        assert!(
            by_plan("p_empty").models.is_empty(),
            "a pre-v28 plan-level row reports no keys, never its label as one"
        );
        assert_eq!(by_plan("p_empty").model, "backfill: 2 model(s)");
        assert_eq!(by_plan("p_gone").models, vec!["deleted_since".to_string()]);
    }

    /// The entry's `models` is the set the ranking resolved, from the same
    /// derivation, so a consumer that wants a model NAME reads it from there
    /// and never parses the label. Three shapes, one rule each:
    ///
    /// - an ordinary evaluation row: `models` is the one graph key, which is
    ///   `model` itself;
    /// - a plan-level row with its set: `models` is that set, and `model`
    ///   stays the label;
    /// - a plan-level row without one (covered above): `models` is empty.
    ///
    /// The UI used a `^[a-zA-Z0-9_]+$` regex on `model` to decide whether it
    /// could sample it, which accepted `"backfill_3_models"` as a name and
    /// would have sampled a real model of that name (#1815). Restoring the
    /// label as the ordinary row's key, dropping the set from a plan-level
    /// row, or deciding by capability or by identifier syntax instead of by
    /// the compiled graph, makes this fail: the dotted model below is a real
    /// graph key an identifier check rejects, and the replication target is
    /// an identifier no graph has.
    #[test]
    fn the_entry_reports_the_graph_keys_the_ranking_resolved() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        let models_dir = root.join("models");
        write_blast_graph(&models_dir);
        let config_path = write_single_pipeline_config(root);
        let state_path = root.join("state.redb");

        // An ordinary evaluation row: `model` is the graph key, the set empty.
        touch_plan_file(root, "ordinary");
        {
            let store = StateStore::open(&state_path).unwrap();
            store
                .record_policy_decision(&qd(
                    1,
                    "ordinary",
                    "a",
                    PolicyEffect::RequireReview,
                    PolicyCapability::SchemaChangeBreaking,
                ))
                .unwrap();
        }
        // A model whose name carries a dot. Rocky loads it as a model, the
        // graph indexes it by that exact string, and an identifier check
        // rejects it — so the graph, not the syntax, must decide.
        std::fs::write(models_dir.join("v2.fct_orders.sql"), "SELECT id FROM a").unwrap();
        std::fs::write(
            models_dir.join("v2.fct_orders.toml"),
            "name = \"v2.fct_orders\"\n\n[strategy]\ntype = \"full_refresh\"\n\n\
             [target]\ncatalog = \"c\"\nschema = \"s\"\ntable = \"fct_orders\"\n",
        )
        .unwrap();
        touch_plan_file(root, "dotted");
        {
            let store = StateStore::open(&state_path).unwrap();
            store
                .record_policy_decision(&qd(
                    4,
                    "dotted",
                    "v2.fct_orders",
                    PolicyEffect::RequireReview,
                    PolicyCapability::Apply,
                ))
                .unwrap();
        }
        // A replication target: gated under bare `apply` by TABLE name, which
        // is an identifier and is not a model. It must not be handed over as
        // one — the UI would offer to sample it, and a compiled model that
        // happened to share the name would be what got sampled.
        touch_plan_file(root, "replication");
        {
            let store = StateStore::open(&state_path).unwrap();
            store
                .record_policy_decision(&qd(
                    3,
                    "replication",
                    "raw_orders",
                    PolicyEffect::RequireReview,
                    PolicyCapability::Apply,
                ))
                .unwrap();
        }
        // The apply-time gate's row for a gc plan: the plan's capability, a
        // real model name, no set. A capability-based rule called this
        // plan-level and threw the name away; the name is the key.
        touch_plan_file(root, "gc_applied");
        {
            let store = StateStore::open(&state_path).unwrap();
            store
                .record_policy_decision(&qd(
                    2,
                    "gc_applied",
                    "b",
                    PolicyEffect::RequireReview,
                    PolicyCapability::Gc,
                ))
                .unwrap();
        }
        // A plan-level row with its set; its `model` is a label that would
        // pass the identifier regex the UI used to trust.
        touch_plan_file(root, "bf");
        record_plan_review_escalation(
            &state_path,
            "bf",
            PolicyPrincipal::Agent,
            &rocky_core::config::PrincipalRef::unnamed(),
            PolicyCapability::Backfill,
            "backfill_2_models",
            vec!["b".to_string(), "d".to_string()],
            "backfill plan awaits review",
        );

        let out = compute_review_queue(root, &config_path, &state_path, &models_dir)
            .expect("the queue must rank");
        let by_plan = |plan: &str| {
            out.pending
                .iter()
                .find(|e| e.plan_id == plan)
                .unwrap_or_else(|| panic!("{plan} must be listed"))
        };
        let ordinary = by_plan("ordinary");
        assert_eq!(ordinary.model, "a");
        assert_eq!(ordinary.models, vec!["a".to_string()]);
        // b, c, d and the dotted model below all sit downstream of `a`.
        assert_eq!(ordinary.blast_radius, Some(4), "ranked on `a`, the one key");

        let gc_applied = by_plan("gc_applied");
        assert_eq!(gc_applied.models, vec!["b".to_string()]);
        assert_eq!(
            gc_applied.blast_radius,
            Some(1),
            "a gc row over a real name ranks on it"
        );

        let dotted = by_plan("dotted");
        assert_eq!(dotted.models, vec!["v2.fct_orders".to_string()]);
        assert_eq!(
            dotted.blast_radius,
            Some(0),
            "a leaf the graph has: a measured zero"
        );

        let replication = by_plan("replication");
        assert!(
            replication.models.is_empty(),
            "a replication target is not a model, whatever its name looks like"
        );
        assert_eq!(replication.blast_radius, None);

        let bf = by_plan("bf");
        assert_eq!(bf.model, "backfill_2_models", "the label is untouched");
        assert_eq!(bf.models, vec!["b".to_string(), "d".to_string()]);
        // `b` reaches `c`; `d` is a leaf. Ranked on the label it would be
        // unknown (`None`), since no graph has a model called that.
        assert_eq!(
            bf.blast_radius,
            Some(1),
            "ranked on the set, not on the label"
        );

        // A graph key is not a licence to read: the samples route refuses a
        // dotted name, so the queue offers none — while `a` is readable, a
        // target is not a model, and two models are not one to read.
        assert_eq!(ordinary.preview_model.as_deref(), Some("a"));
        assert_eq!(dotted.preview_model, None);
        assert_eq!(replication.preview_model, None);
        assert_eq!(bf.preview_model, None);
    }

    /// `preview_model` follows the samples route's own admission, not the
    /// graph's: a model a restore plan recorded that is gone from the current
    /// project, and a model that no longer compiles, are graph keys the route
    /// would refuse, so no offer is made. Deciding from `models` alone makes
    /// this fail.
    #[test]
    fn the_entry_offers_a_read_only_where_the_samples_route_would_answer() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        let models_dir = root.join("models");
        write_blast_graph(&models_dir);
        let config_path = write_single_pipeline_config(root);
        // A model whose SQL does not parse: in the project, with an error.
        std::fs::write(models_dir.join("shaky.sql"), "SELECT FROM WHERE").unwrap();
        std::fs::write(
            models_dir.join("shaky.toml"),
            "name = \"shaky\"\n\n[strategy]\ntype = \"full_refresh\"\n\n\
             [target]\ncatalog = \"c\"\nschema = \"s\"\ntable = \"shaky\"\n",
        )
        .unwrap();
        let state_path = root.join("state.redb");

        // A restore plan's recorded set names a tombstoned model the current
        // project no longer has.
        touch_plan_file(root, "restore_gone");
        record_plan_review_escalation(
            &state_path,
            "restore_gone",
            PolicyPrincipal::Human,
            &rocky_core::config::PrincipalRef::unnamed(),
            PolicyCapability::Restore,
            "restore: gone (abc123…)",
            vec!["gone".to_string()],
            "restore plan awaits review",
        );
        touch_plan_file(root, "shaky_plan");
        {
            let store = StateStore::open(&state_path).unwrap();
            store
                .record_policy_decision(&qd(
                    1,
                    "shaky_plan",
                    "shaky",
                    PolicyEffect::RequireReview,
                    PolicyCapability::Apply,
                ))
                .unwrap();
        }

        let out = compute_review_queue(root, &config_path, &state_path, &models_dir)
            .expect("a model that fails to parse degrades the ranking, it does not refuse");
        let by_plan = |plan: &str| out.pending.iter().find(|e| e.plan_id == plan).unwrap();
        assert_eq!(by_plan("restore_gone").models, vec!["gone".to_string()]);
        assert_eq!(
            by_plan("restore_gone").preview_model,
            None,
            "not in the current project"
        );
        assert_eq!(
            by_plan("shaky_plan").preview_model,
            None,
            "the route refuses compile errors"
        );
    }

    /// The samples route has a front door the queue must not promise past:
    /// the strict config loader, the adapter registry, and pipeline
    /// resolution with no name. With two pipelines the UI (which sends no
    /// `pipeline`) would get `pipeline_error` on every click; with no config
    /// at all, `config_error`. The queue still ranks — its own tolerance is
    /// deliberate and pinned elsewhere — but offers no read. Dropping the
    /// front-door check makes this fail.
    #[test]
    fn the_entry_offers_no_read_where_the_routes_front_door_is_shut() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        let models_dir = root.join("models");
        write_blast_graph(&models_dir);
        let state_path = root.join("state.redb");
        touch_plan_file(root, "ordinary");
        {
            let store = StateStore::open(&state_path).unwrap();
            store
                .record_policy_decision(&qd(
                    1,
                    "ordinary",
                    "a",
                    PolicyEffect::RequireReview,
                    PolicyCapability::Apply,
                ))
                .unwrap();
        }

        // No config at all: the queue ranks, the route would refuse.
        let out = compute_review_queue(root, &root.join("rocky.toml"), &state_path, &models_dir)
            .expect("the queue ranks without a config");
        assert_eq!(
            out.pending[0].models,
            vec!["a".to_string()],
            "still a graph key"
        );
        assert_eq!(
            out.pending[0].preview_model, None,
            "no config, no front door"
        );

        // Two pipelines: the route cannot pick one without a name.
        let config_path = root.join("rocky.toml");
        std::fs::write(
            &config_path,
            format!(
                "[adapter]\ntype = \"duckdb\"\npath = '{}'\n\n\
             [pipeline.p]\ntype = \"transformation\"\nmodels = \"models/**\"\n\n\
             [pipeline.p.target.governance]\nauto_create_schemas = true\n\n\
             [pipeline.q]\ntype = \"transformation\"\nmodels = \"models/**\"\n\n\
             [pipeline.q.target.governance]\nauto_create_schemas = true\n",
                root.join("x.duckdb").display()
            ),
        )
        .unwrap();
        let out = compute_review_queue(root, &config_path, &state_path, &models_dir)
            .expect("the queue ranks with two pipelines");
        assert_eq!(
            out.pending[0].preview_model, None,
            "two pipelines, no name: shut"
        );

        // One pipeline: open, and `a` is readable.
        write_single_pipeline_config(root);
        let out = compute_review_queue(root, &config_path, &state_path, &models_dir)
            .expect("the queue ranks with one pipeline");
        assert_eq!(out.pending[0].preview_model.as_deref(), Some("a"));
    }

    /// A config the samples route's front door accepts: the strict loader,
    /// the adapter registry, and pipeline resolution with no name. The queue
    /// tolerates more than the route does, so a queue that offers a read
    /// without this would be advertising an answer the route cannot give.
    fn write_single_pipeline_config(root: &Path) -> std::path::PathBuf {
        let config_path = root.join("rocky.toml");
        std::fs::write(
            &config_path,
            format!(
                "[adapter]\ntype = \"duckdb\"\npath = '{}'\n\n\
             [pipeline.p]\ntype = \"transformation\"\nmodels = \"models/**\"\n\n\
             [pipeline.p.target.governance]\nauto_create_schemas = true\n",
                root.join("x.duckdb").display()
            ),
        )
        .unwrap();
        config_path
    }

    /// `blast_radius_union` over no names is `None`, not `Some(∅)`: an empty
    /// union would report as a measured zero for a row that named nothing.
    /// The queue reaches this through a pre-v28 plan-level row, and the test
    /// above pins the queue's answer; this one pins the function's, so the
    /// guard cannot quietly move to one caller.
    /// **The producer binds the contract.** This drives the real apply-time
    /// gate, not a hand-built row: with a policy that escalates every agent
    /// apply, a touched set holding a compiled model and a replication-target
    /// name records two rows under ONE plan. The compiled model's row carries
    /// its own key; the target's carries none, because the gate could not
    /// name a model for it. The queue then reports exactly that, and lists
    /// both rows — one per (plan, model), never one per plan.
    ///
    /// Restoring `models: Vec::new()` in the gate's record makes the first
    /// assertion fail; making the queue accept any identifier makes the
    /// target's assertion fail.
    #[test]
    fn the_apply_gate_records_a_compiled_models_key_and_no_key_for_a_target() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        let models_dir = root.join("models");
        write_blast_graph(&models_dir);
        let state_path = root.join("state.redb");
        let config_path = root.join("rocky.toml");
        std::fs::write(
            &config_path,
            format!(
                "[adapter]\ntype = \"duckdb\"\npath = '{}'\n\n\
             [pipeline.p]\ntype = \"transformation\"\nmodels = \"models/**\"\n\n\
             [pipeline.p.target.governance]\nauto_create_schemas = true\n\n\
             [policy]\nversion = 1\ndefault_agent_effect = \"require_review\"\n",
                root.join("x.duckdb").display()
            ),
        )
        .unwrap();

        touch_plan_file(root, "plan_e2e");
        let touched: BTreeMap<String, PolicyCapability> = [
            ("a".to_string(), PolicyCapability::Apply),
            ("raw_orders".to_string(), PolicyCapability::Apply),
        ]
        .into_iter()
        .collect();
        let gate = crate::commands::apply::evaluate_apply_policy(
            &config_path,
            "plan_e2e",
            PolicyPrincipal::Agent,
            &rocky_core::config::PrincipalRef::unnamed(),
            &touched,
            crate::commands::apply::EmptyTouched::NoOp,
            &models_dir,
            &state_path,
            &[],
        );
        assert!(
            matches!(
                gate,
                crate::commands::apply::PolicyGate::RequireReview { .. }
            ),
            "the default posture escalates: {gate:?}"
        );

        // What the gate wrote.
        let rows = StateStore::open(&state_path)
            .unwrap()
            .list_policy_decisions()
            .unwrap();
        let row = |model: &str| {
            rows.iter()
                .find(|r| r.plan_id == "plan_e2e" && r.model == model)
                .unwrap_or_else(|| panic!("a row for {model}"))
        };
        assert_eq!(
            row("a").models,
            vec!["a".to_string()],
            "a compiled model records its key"
        );
        assert!(
            row("raw_orders").models.is_empty(),
            "a target is not a model"
        );

        // What the queue says about it.
        let out = compute_review_queue(root, &config_path, &state_path, &models_dir)
            .expect("the queue must rank");
        let entries: Vec<_> = out
            .pending
            .iter()
            .filter(|e| e.plan_id == "plan_e2e")
            .collect();
        assert_eq!(entries.len(), 2, "one row per (plan, model), both listed");
        let entry = |model: &str| entries.iter().find(|e| e.model == model).unwrap();
        assert_eq!(entry("a").models, vec!["a".to_string()]);
        assert_eq!(entry("a").blast_radius, Some(3));
        assert!(entry("raw_orders").models.is_empty());
        assert_eq!(entry("raw_orders").blast_radius, None);
    }

    /// **The queue must not undo the gate's word.** A replication target
    /// called `orders`, gated beside a compiled model also called `orders`:
    /// the gate records `keys_recorded` with an empty set — "this is no
    /// model" — and the queue used to resolve the bare name against the graph
    /// anyway, hand over the compiled model as the key, and offer its rows
    /// (#1815, review round seven). Dropping the `keys_recorded` check makes
    /// this fail.
    #[test]
    fn the_queue_keeps_a_gates_no_model_word_even_when_a_model_shares_the_name() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        let models_dir = root.join("models");
        write_blast_graph(&models_dir);
        // A compiled model that happens to share the target's name.
        std::fs::write(models_dir.join("orders.sql"), "SELECT id FROM a").unwrap();
        std::fs::write(
            models_dir.join("orders.toml"),
            "name = \"orders\"\n\n[strategy]\ntype = \"full_refresh\"\n\n\
             [target]\ncatalog = \"c\"\nschema = \"s\"\ntable = \"orders\"\n",
        )
        .unwrap();
        let state_path = root.join("state.redb");
        let config_path = root.join("rocky.toml");
        std::fs::write(
            &config_path,
            format!(
                "[adapter]\ntype = \"duckdb\"\npath = '{}'\n\n\
             [pipeline.p]\ntype = \"transformation\"\nmodels = \"models/**\"\n\n\
             [pipeline.p.target.governance]\nauto_create_schemas = true\n\n\
             [policy]\nversion = 1\ndefault_agent_effect = \"require_review\"\n",
                root.join("x.duckdb").display()
            ),
        )
        .unwrap();
        touch_plan_file(root, "repl");
        let cfg = rocky_core::config::load_rocky_config(&config_path).unwrap();
        {
            // The real replication gate path, through the held-store evaluator,
            // with the place that gives the target the model's attributes.
            let places =
                crate::commands::apply::config_model_places(Some(&cfg), &config_path).unwrap();
            let ledger = StateStore::open(&state_path).unwrap();
            let touched: BTreeMap<String, PolicyCapability> =
                [("orders".to_string(), PolicyCapability::Apply)]
                    .into_iter()
                    .collect();
            let _ = crate::commands::apply::evaluate_apply_policy_with_store(
                cfg.policy.as_ref(),
                "repl",
                PolicyPrincipal::Agent,
                &rocky_core::config::PrincipalRef::unnamed(),
                &touched,
                crate::commands::apply::EmptyTouched::NoOp,
                &models_dir,
                None,
                &Default::default(),
                &ledger,
                &[],
                crate::commands::apply::GateSubjects::ReplicationTargets {
                    external: &Default::default(),
                    places: &places,
                },
                &mut Vec::new(),
            );
            let rows = ledger.list_policy_decisions().unwrap();
            let row = rows
                .iter()
                .find(|r| r.plan_id == "repl")
                .expect("the target's row");
            assert!(
                row.keys_recorded && row.models.is_empty(),
                "the gate's word: no model"
            );
        }

        let out = compute_review_queue(root, &config_path, &state_path, &models_dir)
            .expect("the queue must rank");
        let entry = out
            .pending
            .iter()
            .find(|e| e.plan_id == "repl")
            .expect("listed");
        assert!(
            entry.models.is_empty(),
            "the queue keeps the gate's word: {:?}",
            entry.models
        );
        assert_eq!(
            entry.preview_model, None,
            "and offers no read of the same-named model"
        );
        assert_eq!(entry.blast_radius, None);
    }

    /// When the compile fails, a bare `model` cannot be checked against any
    /// graph, so it is unknown — but a set the producer recorded stands,
    /// because the producer knew. The ranking is unchanged either way (every
    /// radius is already unknown under a failed compile); what this pins is
    /// that the entry does not invent a key it cannot vouch for, and does not
    /// drop one it was given.
    #[test]
    fn a_failed_compile_keeps_recorded_keys_and_vouches_for_no_bare_name() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        let models_dir = root.join("models");
        write_blast_graph(&models_dir);
        // A model that does not parse breaks the compile.
        std::fs::write(models_dir.join("broken.sql"), "SELECT FROM WHERE").unwrap();
        std::fs::write(
            models_dir.join("broken.toml"),
            "name = \"broken\"\n\n[strategy]\ntype = \"full_refresh\"\n\n\
             [target]\ncatalog = \"c\"\nschema = \"s\"\ntable = \"broken\"\n",
        )
        .unwrap();
        let state_path = root.join("state.redb");

        touch_plan_file(root, "bare");
        {
            let store = StateStore::open(&state_path).unwrap();
            store
                .record_policy_decision(&qd(
                    1,
                    "bare",
                    "a",
                    PolicyEffect::RequireReview,
                    PolicyCapability::Apply,
                ))
                .unwrap();
        }
        touch_plan_file(root, "recorded");
        record_plan_review_escalation(
            &state_path,
            "recorded",
            PolicyPrincipal::Agent,
            &rocky_core::config::PrincipalRef::unnamed(),
            PolicyCapability::Backfill,
            "backfill: 2 model(s)",
            vec!["a".to_string(), "b".to_string()],
            "backfill plan awaits review",
        );

        let out = compute_review_queue(root, &root.join("rocky.toml"), &state_path, &models_dir)
            .expect("a failed compile degrades the ranking, it does not refuse the queue");
        let by_plan = |plan: &str| out.pending.iter().find(|e| e.plan_id == plan).unwrap();
        assert!(
            by_plan("bare").models.is_empty(),
            "no graph to check the bare name against"
        );
        assert_eq!(
            by_plan("recorded").models,
            vec!["a".to_string(), "b".to_string()]
        );
        for e in &out.pending {
            assert_eq!(
                e.blast_radius, None,
                "{}: nothing resolves without a compile",
                e.plan_id
            );
        }
    }

    #[test]
    fn a_union_over_no_subjects_is_unknown_not_zero() {
        let tmp = tempfile::tempdir().unwrap();
        let models_dir = tmp.path().join("models");
        write_blast_graph(&models_dir);
        let compiled =
            compile_project_with_schemas(Default::default(), &models_dir, &Default::default())
                .expect("the blast graph compiles");
        assert_eq!(blast_radius_union(&compiled, std::iter::empty()), None);
        assert_eq!(
            blast_radius_union(&compiled, ["c"]).map(|s| s.len()),
            Some(0),
            "a live leaf alone really is a measured zero — the discriminator"
        );
    }

    /// A present-but-unloadable `rocky.toml` refuses the queue, and the error
    /// NAMES the file. Restoring `compile_project(..).ok()` makes this fail:
    /// the queue returns `Ok` with one entry whose `blast_radius` is `None`.
    #[test]
    fn review_queue_refuses_a_present_but_unloadable_config() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        let state_path = seed_pending_escalation(root);
        let cfg = root.join("rocky.toml");
        std::fs::write(&cfg, BROKEN_CONFIG_1702).unwrap();

        let err = compute_review_queue(root, &cfg, &state_path, &root.join("models"))
            .expect_err("a present but unloadable rocky.toml must refuse `rocky review --queue`");
        let rendered = format!("{err:#}");
        assert!(
            rendered.contains(&cfg.display().to_string()),
            "the refusal must name the config file: {rendered}"
        );
        assert!(
            rendered.contains("discovery-only") || rendered.contains("kind = \"discovery\""),
            "the loader's own error must survive: {rendered}"
        );
    }

    /// The refusal does not depend on the ledger holding a pending row today.
    /// The config is read BEFORE the outstanding-selection short-circuit, so
    /// `rocky review --queue` on a broken config refuses whether or not there
    /// is anything to rank. Moving the read below that short-circuit makes
    /// this fail while the test above still passes.
    #[test]
    fn review_queue_refuses_an_unloadable_config_with_an_empty_ledger() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        let cfg = root.join("rocky.toml");
        std::fs::write(&cfg, BROKEN_CONFIG_1702).unwrap();

        let err = compute_review_queue(root, &cfg, &root.join("state.redb"), &root.join("models"))
            .expect_err("an empty queue must not excuse an unloadable config");
        assert!(
            format!("{err:#}").contains(&cfg.display().to_string()),
            "{err:#}"
        );
    }

    /// Honest failure (a): absent is not invalid. With NO `rocky.toml` the
    /// queue ranks exactly as it always did — a cold schema cache, so the
    /// blast radius is unknown and the entry still lists.
    ///
    /// The second half is the discriminator: it pins that a present-but-broken
    /// config in the SAME shape does refuse, so this guard cannot pass just
    /// because the config leg was removed altogether.
    #[test]
    fn review_queue_still_ranks_without_any_config() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        let state_path = seed_pending_escalation(root);
        let cfg = root.join("rocky.toml");
        assert!(!cfg.exists());

        let out = compute_review_queue(root, &cfg, &state_path, &root.join("models"))
            .expect("a missing rocky.toml must not refuse the queue");
        assert_eq!(out.total, 1);
        assert_eq!(out.pending[0].model, "fct_orders");
        assert_eq!(
            out.pending[0].blast_radius, None,
            "no models dir and a cold cache — the blast radius is unknown, as before"
        );

        std::fs::write(&cfg, BROKEN_CONFIG_1702).unwrap();
        assert!(
            compute_review_queue(root, &cfg, &state_path, &root.join("models")).is_err(),
            "a present-but-broken config in the same project must refuse"
        );
    }

    /// Honest failure (b): a config that LOADS but holds an unset `${VAR}` in
    /// an adapter connection field must not refuse. `rocky review --queue`
    /// opens no warehouse connection, so it uses the credential-tolerant
    /// loader and reads the schema cache the strict loader would have skipped.
    #[test]
    fn review_queue_tolerates_an_unset_credential_var() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        let state_path = seed_pending_escalation(root);
        let cfg = root.join("rocky.toml");
        std::fs::write(&cfg, UNSET_CREDENTIAL_CONFIG_1702).unwrap();

        // The loader choice is what makes the difference — pin both directions.
        assert!(
            rocky_core::config::load_rocky_config(&cfg).is_err(),
            "fixture must fail the STRICT loader, or this proves nothing"
        );
        assert!(
            rocky_core::config::load_optional_project_config(Some(&cfg))
                .expect("the tolerant loader must accept an unset adapter credential")
                .is_some()
        );

        let out = compute_review_queue(root, &cfg, &state_path, &root.join("models"))
            .expect("an unset ${VAR} in adapter credentials must not refuse the queue");
        assert_eq!(out.total, 1);
    }
}

/// C2-P0: `rocky review --approve` records one approval row in the
/// policy-decision ledger before it writes the review marker.
#[cfg(test)]
mod approval_ledger_tests {
    use super::*;
    use rocky_core::state::DecisionKind;

    fn gc_plan(root: &Path) -> String {
        crate::plan_store::write_plan(root, PlanKind::Gc, &serde_json::json!({})).unwrap()
    }

    fn rows_at(state: &Path) -> Vec<PolicyDecisionRecord> {
        if !state.exists() {
            return Vec::new();
        }
        StateStore::open_read_only(state)
            .unwrap()
            .list_policy_decisions()
            .unwrap()
    }

    fn approvals(rows: &[PolicyDecisionRecord]) -> Vec<&PolicyDecisionRecord> {
        rows.iter()
            .filter(|d| d.kind() == DecisionKind::Approval)
            .collect()
    }

    async fn approve(root: &Path, state: &Path, plan_id: &str) -> Result<ReviewOutput> {
        compute_review_with_state_path(
            root,
            Path::new("rocky.toml"),
            Some(state),
            plan_id,
            "HEAD",
            test_approval(),
        )
        .await
    }

    fn winner() -> PolicyDecisionRecord {
        PolicyDecisionRecord {
            approval: None,
            seq: 0,
            keys_recorded: false,
            fail_closed: false,
            models: Vec::new(),
            timestamp: Utc::now(),
            plan_id: "existing-run-winner".to_string(),
            principal: PolicyPrincipal::Agent,
            capability: PolicyCapability::Apply,
            model: "winner".to_string(),
            effect: PolicyEffect::Allow,
            rule_id: None,
            reason: "remote winner".to_string(),
            verify_after: Vec::new(),
            auto_apply: None,
            principal_ref: None,
        }
    }

    const CAS_STATE: &str = "[state]
backend = \"s3\"
s3_bucket = \"test\"
concurrency_control = \"cas\"
on_upload_failure = \"skip\"

[state.retry]
max_retries = 0
";

    /// Test 1. The row goes first. With the marker path blocked by a
    /// directory, the approval fails, the row is in the ledger, the marker is
    /// absent, apply stays blocked, and the review queue still lists the
    /// plan: the approval row's label does not supersede the escalation.
    /// Mutation: write the marker before the row and the ledger stays empty.
    #[tokio::test]
    async fn the_row_lands_before_the_marker_and_a_failed_marker_keeps_apply_blocked() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let plan_id = gc_plan(root);
        let state = root.join("state.redb");
        record_plan_review_escalation(
            &state,
            &plan_id,
            PolicyPrincipal::Agent,
            &PrincipalRef::unnamed(),
            PolicyCapability::Gc,
            "gc: 1 artifact(s)",
            vec!["orders".to_string()],
            "gc needs review",
        );
        let marker = review_marker_path(root, &plan_id);
        std::fs::create_dir_all(marker.join("blocker")).unwrap();

        let err = approve(root, &state, &plan_id)
            .await
            .expect_err("a marker that cannot be written fails the approval");
        let text = format!("{err:#}");
        assert!(text.contains("approval recorded as"), "{text}");
        assert!(text.contains("stays blocked"), "{text}");

        let rows = rows_at(&state);
        let recorded = approvals(&rows);
        assert_eq!(recorded.len(), 1, "the row committed first: {rows:?}");
        let row = recorded[0];
        assert_eq!(row.plan_id, plan_id);
        assert_eq!(row.effect, PolicyEffect::Allow);
        assert_eq!(row.capability, PolicyCapability::Gc);
        assert_eq!(row.principal, PolicyPrincipal::Human);
        assert_eq!(row.principal_ref, Some(PrincipalRef::unnamed()));
        assert!(text.contains(&rocky_core::state::policy_decision_key(
            &row.timestamp,
            &row.plan_id,
            &row.model
        )));

        assert!(!ai_plan_is_reviewed(root, &plan_id), "apply stays blocked");
        let (outstanding, _) =
            select_outstanding(&rows, |p| ai_plan_is_reviewed(root, p), |_| true);
        assert!(
            outstanding
                .iter()
                .any(|d| d.plan_id == plan_id && d.effect == PolicyEffect::RequireReview),
            "the escalation is still outstanding: {outstanding:?}"
        );

        std::fs::remove_dir_all(&marker).unwrap();
        let out = approve(root, &state, &plan_id).await.unwrap();
        assert!(out.marker_written);
        assert!(out.decision_ref.is_some());
        assert_eq!(
            approvals(&rows_at(&state)).len(),
            2,
            "a re-run records a second row"
        );
        let rows = rows_at(&state);
        let (outstanding, _) =
            select_outstanding(&rows, |p| ai_plan_is_reviewed(root, p), |_| true);
        assert!(outstanding.is_empty(), "the marker clears the queue");
    }

    /// Test 2. A remote `[state]` ledger that cannot be reached refuses the
    /// approval: no row and no marker, locally or anywhere. Mutation: record
    /// the row with a local open and the approval succeeds.
    #[tokio::test]
    async fn an_unreachable_remote_ledger_writes_no_row_and_no_marker() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        std::fs::write(root.join("rocky.toml"), "[state]\nbackend = \"s3\"\n").unwrap();
        let plan_id = gc_plan(root);
        let state = root.join("state.redb");

        let err = approve(root, &state, &plan_id)
            .await
            .expect_err("an unreachable remote ledger refuses the approval");
        let text = format!("{err:#}");
        assert!(
            text.contains("failed to record the approval") && text.contains("fail-closed"),
            "{text}"
        );
        assert!(!review_marker_path(root, &plan_id).exists());
        assert!(!state.exists(), "no local row either");
    }

    /// Test 3. A marker-only approval on a `rocky.toml` that is present and
    /// does not load refuses before anything is written. A dry run still
    /// reads no config. Mutation: fall back to the local store on a load
    /// error and the approval records a row the next download would erase.
    #[tokio::test]
    async fn a_broken_config_refuses_a_marker_only_approval() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        std::fs::write(root.join("rocky.toml"), "this is [not toml").unwrap();
        let plan_id = gc_plan(root);
        let state = root.join("state.redb");

        let err = approve(root, &state, &plan_id)
            .await
            .expect_err("a broken config refuses the approval");
        assert!(
            format!("{err:#}").contains("refusing to approve"),
            "{err:#}"
        );
        assert!(!review_marker_path(root, &plan_id).exists());
        assert!(!state.exists(), "no row");

        let dry = compute_review_with_state_path(
            root,
            Path::new("rocky.toml"),
            Some(&state),
            &plan_id,
            "HEAD",
            None,
        )
        .await
        .expect("a dry run reads no config");
        assert!(!dry.approved);
        assert_eq!(dry.decision_ref, None);
    }

    /// No `rocky.toml` at all: the local store, as before.
    #[tokio::test]
    async fn no_config_records_to_the_local_store() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let plan_id = gc_plan(root);
        let state = root.join("state.redb");
        let out = approve(root, &state, &plan_id).await.unwrap();
        assert!(out.marker_written);
        let rows = rows_at(&state);
        assert_eq!(approvals(&rows).len(), 1);
        assert_eq!(
            out.decision_ref,
            Some(rocky_core::state::policy_decision_key(
                &rows[0].timestamp,
                &rows[0].plan_id,
                &rows[0].model
            ))
        );
    }

    /// Test 4. Under CAS, two conflicts replay the transition: one approval
    /// row lands next to the remote winner, and one marker. Three conflicts
    /// exhaust the seam: the command fails, no marker, and the remote keeps
    /// only the winner. Each attempt starts from a fresh download, so the
    /// attempt must write the row every time. Mutation: write the row on the
    /// first attempt only and the committed replay holds no approval.
    #[tokio::test(flavor = "multi_thread")]
    async fn cas_conflicts_replay_to_one_row_and_exhaustion_writes_no_marker() {
        use rocky_core::test_harness::CrossPodHarness;

        let _serial = rocky_core::state_sync::remote_testing::serial_guard();
        let harness = CrossPodHarness::new_s3_like();
        {
            let store = harness.open_store(&harness.pod_b);
            store.record_policy_decision(&winner()).unwrap();
        }
        harness.upload(&harness.pod_b).await.unwrap();
        let object_key = format!(
            "v{}/state.redb",
            rocky_core::state::current_schema_version()
        );
        let remote_rows = || async {
            let verify = tempfile::tempdir().unwrap();
            let path = verify.path().join("verify.redb");
            let _authority =
                rocky_core::state_sync::download_state(&harness.pod_b.cfg, &path, false)
                    .await
                    .unwrap();
            StateStore::open(&path)
                .unwrap()
                .list_policy_decisions()
                .unwrap()
        };

        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        std::fs::write(root.join("rocky.toml"), CAS_STATE).unwrap();

        let exhausted = gc_plan(root);
        harness.faults.arm_precondition_failures(&object_key, 3);
        let err = approve(root, &harness.pod_a.state_path, &exhausted)
            .await
            .expect_err("three conflicts fail the approval");
        assert!(format!("{err:#}").contains("fail-closed"), "{err:#}");
        assert!(!review_marker_path(root, &exhausted).exists());
        harness.faults.clear();
        let rows = remote_rows().await;
        assert!(rows.iter().any(|r| r.plan_id == "existing-run-winner"));
        assert!(approvals(&rows).is_empty(), "nothing committed: {rows:?}");

        let replayed =
            crate::plan_store::write_plan(root, PlanKind::Gc, &serde_json::json!({ "n": 2 }))
                .unwrap();
        harness.faults.arm_precondition_failures(&object_key, 2);
        let out = approve(root, &harness.pod_a.state_path, &replayed)
            .await
            .expect("the third attempt commits");
        assert!(out.marker_written);
        harness.faults.clear();
        let rows = remote_rows().await;
        assert!(rows.iter().any(|r| r.plan_id == "existing-run-winner"));
        let recorded = approvals(&rows);
        assert_eq!(recorded.len(), 1, "one row across the replays: {rows:?}");
        assert_eq!(recorded[0].plan_id, replayed);
    }

    /// Test 5. Across the v32 -> v33 bump: only `v32/state.redb` holds the
    /// shared ledger. The approval carries it forward, writes `v33/` with the
    /// old rows and the approval, and never writes `v32/`. Mutation: record
    /// the row in the local store instead of through the seam and no `v33/`
    /// key is written.
    #[tokio::test(flavor = "multi_thread")]
    async fn an_approval_carries_the_previous_version_ledger_forward() {
        use rocky_core::test_harness::CrossPodHarness;

        let _serial = rocky_core::state_sync::remote_testing::serial_guard();
        let harness = CrossPodHarness::new_s3_like();
        let current = rocky_core::state::current_schema_version();
        let seed_dir = tempfile::tempdir().unwrap();
        let seed = seed_dir.path().join("seed.redb");
        StateStore::open(&seed)
            .unwrap()
            .record_policy_decision(&winner())
            .unwrap();
        rocky_core::state::force_schema_version(&seed, &(current - 1).to_string());
        let old_bytes = std::fs::read(&seed).unwrap();
        let old_key = format!("v{}/state.redb", current - 1);
        let new_key = format!("v{current}/state.redb");
        harness
            .provider
            .put(&old_key, old_bytes.clone().into())
            .await
            .unwrap();

        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        std::fs::write(root.join("rocky.toml"), CAS_STATE).unwrap();
        let plan_id = gc_plan(root);
        approve(root, &harness.pod_a.state_path, &plan_id)
            .await
            .unwrap();

        let new_bytes = harness.provider.get(&new_key).await.unwrap();
        let check = seed_dir.path().join("check.redb");
        std::fs::write(&check, &new_bytes).unwrap();
        // A replicated blob carries only the replicated tables; the
        // read-write open adds the local ones.
        let rows = StateStore::open(&check)
            .unwrap()
            .list_policy_decisions()
            .unwrap();
        assert!(rows.iter().any(|r| r.plan_id == "existing-run-winner"));
        assert_eq!(approvals(&rows).len(), 1, "{rows:?}");
        assert_eq!(
            harness.provider.get(&old_key).await.unwrap().to_vec(),
            old_bytes,
            "the previous version's key is never written"
        );
    }

    /// An approval with no state path is refused before anything is written.
    #[tokio::test]
    async fn an_approval_without_a_state_path_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let plan_id = gc_plan(root);
        let err = compute_review(
            root,
            Path::new("rocky.toml"),
            &plan_id,
            "HEAD",
            test_approval(),
        )
        .await
        .expect_err("no state path");
        assert!(
            format!("{err:#}").contains("explicit state path"),
            "{err:#}"
        );
        assert!(!review_marker_path(root, &plan_id).exists());
    }

    /// Test 10. `rocky audit` and `rocky audit --for <plan_id>` show the row
    /// as an approval with the approver's id and channel. Mutation: drop
    /// `kind` from the audit entry and the row reads as a bare `allow`.
    #[tokio::test]
    async fn audit_shows_the_approval_row() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let plan_id = gc_plan(root);
        let state = root.join("state.redb");
        approve(root, &state, &plan_id).await.unwrap();

        let out = crate::commands::audit::compute_audit(
            &state,
            None,
            &crate::commands::audit::AuditQuery::default(),
        )
        .unwrap();
        let json = serde_json::to_value(&out).unwrap();
        let entry = &json["decisions"][0];
        assert_eq!(entry["kind"], "approval", "{entry}");
        assert_eq!(entry["effect"], "allow", "{entry}");
        assert_eq!(entry["principal_id"], "unnamed", "{entry}");
        assert_eq!(entry["principal_id_source"], "default", "{entry}");
        assert!(entry["approval_channel"].is_string(), "{entry}");

        let chain = crate::commands::audit::compute_audit_for(
            root,
            &root.join("rocky.toml"),
            &state,
            &root.join("models"),
            &plan_id,
        )
        .unwrap();
        assert_eq!(chain.decisions.total, 1);
        assert_eq!(
            chain.decisions.entries[0].kind,
            crate::output::BriefDecisionKind::Approval
        );
    }
}

/// #3009: see [`super::warehouse_reading_fixture`].
#[cfg(test)]
mod warehouse_reading_tests {
    use super::super::warehouse_reading_fixture::*;

    /// #3023: `review --approve` types a `CAST` on the base as on HEAD, so the
    /// narrowing is the only type finding. Mutation that must turn this red:
    /// compile the base or HEAD with default dialects in
    /// `compute_review_findings`.
    #[test]
    fn review_findings_type_a_cast_alike_on_both_sides() {
        let fx = narrowed_cast_fixture();
        let findings = super::compute_review_findings(
            &fx.config,
            &fx.models,
            None,
            None,
            &fx.state,
            "HEAD",
            Some(fx.dir.path()),
        )
        .expect("findings");
        let super::ReviewFindings::Computed(findings) = findings else {
            panic!("the compare must run");
        };
        assert_only_the_narrowing(&findings);
    }
}
