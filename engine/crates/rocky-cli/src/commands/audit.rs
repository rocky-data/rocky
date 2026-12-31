//! `rocky audit` — query the agent-policy decision ledger.
//!
//! Two modes:
//!
//! - Bare `rocky audit` reads the [`POLICY_DECISIONS`](rocky_core::state) table
//!   and renders every recorded policy decision (oldest first). Each row is one
//!   evaluation the policy plane made at a mutating enforcement seam
//!   (`rocky apply` / promote) — reads are never recorded, so this is the trail
//!   of *governed mutations*, not inspection.
//! - `rocky audit --for <table|run|plan>` assembles the **custody chain** for a
//!   single subject: who proposed the change and what the policy plane decided,
//!   what the plan changed, which runs materialized it, what a post-apply
//!   verification found, and what sits downstream in its blast radius. It is a
//!   one-query drill-down for the "alert → full chain" path. Every link fails
//!   closed: a link whose signal is genuinely not recorded renders
//!   `unavailable` with a note rather than a fabricated value.

use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};
use chrono::{DateTime, Duration, Utc};
use rocky_compiler::compile::{self, CompilerConfig};
use rocky_core::config::{PRINCIPAL_ID_UNRECORDED, PolicyEffect, PrincipalId};
use rocky_core::env_string::EnvString;
use rocky_core::state::{PolicyDecisionRecord, RunRecord, StateStore};

use crate::output::{
    AuditChainBlastRadius, AuditChainDecisions, AuditChainPlan, AuditChainRuns, AuditChainVerify,
    AuditDecisionEntry, AuditFilter, AuditForOutput, AuditOutput, AuditPlanChange,
    AuditProductScope, AuditRunEntry, AuditScorecardOutput, AuditSubjectKind, AuditVerifyEntry,
    BriefDecisionKind, ScorecardDimension, ScorecardGroup, ScorecardUnavailableMetric,
    ScorecardVerifyAfter, SectionAvailability, print_json,
};
use crate::plan_store::read_plan;

const VERSION: &str = env!("CARGO_PKG_VERSION");

/// Upper bound on run/decision history scanned when assembling a chain.
const MAX_HISTORY_SCAN: usize = 10_000;

/// Execute `rocky audit`.
///
/// Opens the state store read-only and lists the policy-decision ledger. An
/// absent state file is not an error — it renders an empty ledger (no plan has
/// been applied against a `[policy]` block yet).
pub fn run_audit(
    state_path: &Path,
    product: Option<&str>,
    actor: Option<&str>,
    since: Option<&str>,
    output_json: bool,
) -> Result<()> {
    // Parse the filter before touching the product spec or the store, so a
    // malformed flag is a usage error even on an empty ledger.
    let query = AuditQuery::parse(actor, since, Utc::now())?;
    let scope = match product {
        Some(name) => {
            let root =
                std::env::current_dir().context("failed to get current working directory")?;
            Some(resolve_product_scope(&root, name).map_err(|reject| anyhow::anyhow!("{reject}"))?)
        }
        None => None,
    };
    let output = compute_audit(state_path, scope, &query)?;

    if output_json {
        print_json(&output)?;
    } else {
        render_text(&output);
    }
    Ok(())
}

/// Resolve `--product <name>` to the filter the ledger is scoped by: the
/// product's one output model, read from `products/<name>.toml` under `root`
/// through the same loader `rocky product status` uses.
///
/// # Errors
///
/// The loader's rejection: `spec-file-missing` when no spec exists under the
/// name, or the parse or name-mismatch rejection for a spec that does.
pub fn resolve_product_scope(
    root: &Path,
    product: &str,
) -> rocky_core::product::spec::SpecResult<AuditProductScope> {
    let parsed = crate::commands::product::load_spec(root, product)?;
    Ok(AuditProductScope {
        name: product.to_string(),
        output_model: parsed.product().output_model().to_string(),
    })
}

/// The loader's code for "no `products/<name>.toml`".
const SPEC_FILE_MISSING: &str = "spec-file-missing";

/// Whether `name` is a bare identifier (`[A-Za-z_][A-Za-z0-9_]*`), the only
/// shape a product spec path is ever built from. Anything else — a `/`, a
/// `..`, an empty name — could address a file outside `products/`.
pub(crate) fn is_bare_product_name(name: &str) -> bool {
    let mut bytes = name.bytes();
    match bytes.next() {
        Some(b) if b.is_ascii_alphabetic() || b == b'_' => {}
        _ => return false,
    }
    bytes.all(|b| b.is_ascii_alphanumeric() || b == b'_')
}

/// The `--actor` / `--since` filter of `rocky audit` (RV4-P1), parsed.
///
/// `Default` is "no filter": every row passes.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AuditQuery {
    /// Keep only the rows whose principal id equals this. The reserved word
    /// [`PRINCIPAL_ID_UNRECORDED`] keeps the rows with no id instead.
    pub actor: Option<PrincipalId>,
    /// Keep only the rows recorded at or after this instant (inclusive).
    pub since: Option<DateTime<Utc>>,
}

impl AuditQuery {
    /// Parse the raw `--actor` / `--since` values. `now` anchors a `<N>d` /
    /// `<N>h` duration. Reads no environment variable: the filter names whom
    /// to look for, it is not the caller's own identity.
    ///
    /// # Errors
    ///
    /// An `--actor` value outside the id grammar (no row can carry it), or a
    /// `--since` value in none of the accepted shapes.
    pub fn parse(actor: Option<&str>, since: Option<&str>, now: DateTime<Utc>) -> Result<Self> {
        let actor = actor
            .map(|raw| {
                // Grammar only: `unnamed` and `unrecorded` are valid filters
                // even though nobody may assert them.
                PrincipalId::try_from(raw.to_string())
                    .map_err(|e| anyhow::anyhow!("invalid --actor: {e}"))
            })
            .transpose()?;
        let since = since.map(|raw| parse_since(raw, now)).transpose()?;
        Ok(Self { actor, since })
    }

    /// Whether neither filter is set.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.actor.is_none() && self.since.is_none()
    }

    /// The serializable echo of this filter, `None` when it is empty.
    fn echo(&self) -> Option<AuditFilter> {
        (!self.is_empty()).then(|| AuditFilter {
            actor: self.actor.as_ref().map(|a| a.as_str().to_string()),
            since: self
                .since
                .map(|t| t.to_rfc3339_opts(chrono::SecondsFormat::AutoSi, true)),
        })
    }

    /// Whether `d` is in the time range (`timestamp >= since`, inclusive).
    fn in_range(&self, d: &PolicyDecisionRecord) -> bool {
        self.since.is_none_or(|since| d.timestamp >= since)
    }

    /// Whether `d` matches the actor filter.
    fn actor_matches(&self, d: &PolicyDecisionRecord) -> bool {
        match &self.actor {
            None => true,
            Some(want) if want.as_str() == PRINCIPAL_ID_UNRECORDED => d.principal_ref.is_none(),
            Some(want) => d.principal_ref.as_ref().is_some_and(|r| &r.id == want),
        }
    }
}

/// Parse `rocky audit --since`: `YYYY-MM-DD` (00:00 UTC that day), an RFC 3339
/// timestamp with an offset (normalized to UTC), or a `<N>d` / `<N>h` duration
/// back from `now` (the same grammar as `--window`). A date in the future is
/// valid and simply matches nothing.
pub(crate) fn parse_since(raw: &str, now: DateTime<Utc>) -> Result<DateTime<Utc>> {
    let trimmed = raw.trim();
    if let Ok(date) = chrono::NaiveDate::parse_from_str(trimmed, "%Y-%m-%d") {
        return Ok(date.and_time(chrono::NaiveTime::MIN).and_utc());
    }
    if let Ok(ts) = DateTime::parse_from_rfc3339(trimmed) {
        return Ok(ts.with_timezone(&Utc));
    }
    // `parse_window` treats `all` as "no bound"; that is not a time.
    if !trimmed.eq_ignore_ascii_case("all")
        && let Ok(Some(bound)) = parse_window(Some(trimmed), now)
    {
        return Ok(bound);
    }
    bail!(
        "invalid --since '{raw}': expected YYYY-MM-DD (00:00 UTC), an RFC 3339 timestamp with \
         an offset (e.g. 2026-10-01T09:00:00+01:00), or a '<N>d' / '<N>h' duration (e.g. 7d)"
    )
}

/// Compose the ledger without rendering it: every recorded decision, oldest
/// first, or under `product` only the rows about that product's output model,
/// and under `query` only the rows that match its actor and time range.
///
/// The reusable core behind `rocky audit` and `GET /api/v1/audit`. Opens the
/// store read-only; an absent store is an empty ledger, not an error.
pub fn compute_audit(
    state_path: &Path,
    product: Option<AuditProductScope>,
    query: &AuditQuery,
) -> Result<AuditOutput> {
    let decisions = if state_path.exists() {
        let store = StateStore::open_read_only_or_empty(state_path)
            .with_context(|| format!("failed to open state store at {}", state_path.display()))?;
        store
            .list_policy_decisions()
            .context("failed to read the policy-decision ledger")?
    } else {
        Vec::new()
    };
    Ok(audit_output_from(decisions, product, query))
}

/// The pure half of [`compute_audit`]: filter and project rows already read.
fn audit_output_from(
    decisions: Vec<PolicyDecisionRecord>,
    product: Option<AuditProductScope>,
    query: &AuditQuery,
) -> AuditOutput {
    // Only a filter for a NAMED actor can drop a row for having no id; the
    // count tells the reader what that filter could not see.
    let counts_unattributed = query
        .actor
        .as_ref()
        .is_some_and(|a| a.as_str() != PRINCIPAL_ID_UNRECORDED);
    let mut unattributed_skipped: u64 = 0;
    let mut entries: Vec<AuditDecisionEntry> = Vec::new();
    for d in decisions {
        // `graph_keys`, not `d.model`, for the same reason the `--for`
        // matcher uses it: a plan-level escalation's `model` is a summary,
        // so a backfill or gc that touches the product's OUTPUT MODEL was
        // filtered out of the product's own custody chain (#1766). It now
        // matches on the models it recorded, and still on the summary.
        let in_product = product
            .as_ref()
            .is_none_or(|scope| d.graph_keys().any(|m| m == scope.output_model));
        if !in_product || !query.in_range(&d) {
            continue;
        }
        if !query.actor_matches(&d) {
            if counts_unattributed && d.principal_ref.is_none() {
                unattributed_skipped += 1;
            }
            continue;
        }
        entries.push(to_decision_entry(d));
    }

    AuditOutput {
        version: VERSION.to_string(),
        command: "audit".to_string(),
        product,
        filter: query.echo(),
        unattributed_skipped,
        decisions: entries,
    }
}

/// Map a ledger record to its serializable entry.
fn to_decision_entry(d: PolicyDecisionRecord) -> AuditDecisionEntry {
    let kind = d.kind().into();
    let approval_channel = d.approval.as_ref().and_then(|a| a.channel);
    let (principal_id, principal_id_source, principal_token_id) = match d.principal_ref {
        Some(r) => (Some(r.id.to_string()), Some(r.source), r.token_id),
        None => (None, None, None),
    };
    AuditDecisionEntry {
        timestamp: d.timestamp.to_rfc3339(),
        plan_id: d.plan_id,
        principal: d.principal,
        capability: d.capability,
        model: d.model.into(),
        effect: d.effect,
        rule_id: d.rule_id,
        reason: d.reason.into(),
        principal_id,
        principal_id_source,
        principal_token_id,
        // No source is proof until signed approvals exist (RV4-P2), and that
        // includes `serve_token` (ADR-IDENTITY-WRITES, R10).
        principal_id_verified: false,
        kind,
        approval_channel,
    }
}

/// The verdict for text output. An evaluation prints its policy effect. Any
/// other row prints its kind with the recorded effect beside it, so an
/// approval's `allow` never reads as a policy allow.
fn verdict_label(d: &AuditDecisionEntry) -> String {
    let effect = serde_plain(&d.effect);
    match d.kind {
        BriefDecisionKind::Evaluation => effect,
        BriefDecisionKind::Approval => match d.approval_channel {
            Some(channel) => format!("approval ({}) [effect {effect}]", serde_plain(&channel)),
            None => format!("approval [effect {effect}]"),
        },
        BriefDecisionKind::VerifyAfterCustody
        | BriefDecisionKind::Freeze
        | BriefDecisionKind::Unfreeze => format!("{} [effect {effect}]", serde_plain(&d.kind)),
    }
}

/// `class(id)` for text output, e.g. `agent(mcp-worker)` or
/// `human(unrecorded)` for a row written before ids existed.
fn principal_label(d: &AuditDecisionEntry) -> String {
    format!(
        "{}({})",
        serde_plain(&d.principal),
        d.principal_id.as_deref().unwrap_or(PRINCIPAL_ID_UNRECORDED)
    )
}

/// The note for rows an `--actor` filter could not attribute.
fn unattributed_note(skipped: u64) -> Option<String> {
    (skipped > 0).then(|| {
        format!(
            "{skipped} decision(s) in range carry no principal id (recorded before ids); \
             --actor unrecorded lists them"
        )
    })
}

/// Render the ledger as a compact human-readable table.
fn render_text(out: &AuditOutput) {
    if out.decisions.is_empty() {
        println!("policy audit: no decisions recorded");
        if let Some(note) = unattributed_note(out.unattributed_skipped) {
            println!("  {note}");
        }
        return;
    }
    println!("policy audit: {} decision(s)", out.decisions.len());
    if let Some(note) = unattributed_note(out.unattributed_skipped) {
        println!("  {note}");
    }
    for d in &out.decisions {
        let principal = principal_label(d);
        let capability = serde_plain(&d.capability);
        let effect = verdict_label(d);
        let rule = d
            .rule_id
            .map(|r| format!("rule {r}"))
            .unwrap_or_else(|| "default".to_string());
        println!(
            "  {} {principal}/{capability} {} {} [{effect} via {rule}] — {}",
            d.timestamp, d.model, d.plan_id, d.reason,
        );
    }
}

/// Serialize a small serde enum to its wire spelling for text output.
fn serde_plain<T: serde::Serialize>(value: &T) -> String {
    serde_json::to_value(value)
        .ok()
        .and_then(|v| v.as_str().map(str::to_string))
        .unwrap_or_default()
}

// ---------------------------------------------------------------------------
// `rocky audit --for` — the custody chain
// ---------------------------------------------------------------------------

/// Execute `rocky audit --for <selector>`.
///
/// Resolves the selector to a plan, run, or model, then assembles the custody
/// chain from the ledger, the plan file, the run ledger, and a fresh compile
/// (for the downstream blast radius). Reads only — no mutation.
pub fn run_audit_for(
    config_path: &Path,
    state_path: &Path,
    models_dir: &Path,
    selector: &str,
    output_json: bool,
) -> Result<()> {
    let root = std::env::current_dir().context("failed to get current working directory")?;
    let output = compute_audit_for(&root, config_path, state_path, models_dir, selector)?;

    if output_json {
        print_json(&output)?;
    } else {
        render_chain_text(&output);
    }
    Ok(())
}

/// Assemble the custody chain for `selector` without rendering it.
///
/// The reusable core behind both `rocky audit --for` and the governor's
/// `audit_query` MCP tool. `root` locates the on-disk plan files (the plan-vs-run
/// vs-model subject disambiguation); the CLI resolves it from the process cwd,
/// the MCP server passes its project root. Reads only — no mutation, no stdout.
pub fn compute_audit_for(
    root: &Path,
    config_path: &Path,
    state_path: &Path,
    models_dir: &Path,
    selector: &str,
) -> Result<AuditForOutput> {
    let (decisions, runs): (Vec<PolicyDecisionRecord>, Vec<RunRecord>) = if state_path.exists() {
        let store = StateStore::open_read_only_or_empty(state_path)
            .with_context(|| format!("failed to open state store at {}", state_path.display()))?;
        let d = store
            .list_policy_decisions()
            .context("failed to read the policy-decision ledger")?;
        let r = store
            .list_runs(MAX_HISTORY_SCAN)
            .context("failed to read run history")?;
        (d, r)
    } else {
        (Vec::new(), Vec::new())
    };

    // Resolve the subject kind (plan file > run id > ledger plan id > model
    // name). The ledger fallback matters twice: a plan whose .rocky/plans
    // file was housekept away (or queried from a clone sharing only the state
    // store) still has decision rows keyed by its plan_id, and decision-only
    // custody ids (`freeze:…`, `draft:…`, `autoapply:…` — the rows the review
    // queue's footnote sends here) are plan-keyed but never 64-hex and never
    // on disk. Without it, both fall through to the Model join
    // (`d.model == selector`), match nothing, and the drill-down reports
    // "nothing in the ledger references this subject" while the ledger holds
    // exactly those rows.
    let is_hex64 = selector.len() == 64 && selector.chars().all(|c| c.is_ascii_hexdigit());
    let plan_on_disk = is_hex64 && plan_file_path(root, selector).exists();
    let run_match = runs.iter().any(|r| r.run_id == selector);
    let plan_in_ledger = decisions.iter().any(|d| d.plan_id == selector);
    // A `product:<name>` subject (#2003) resolves through its spec's output
    // model — the join `rocky audit --product <name>` scopes the ledger by.
    // Decision rows carry no product id: the product loop files its rows
    // under `draft:<model>` plan ids, so `product:<name>` used to fall through
    // to the Model join and answer an empty, unresolved chain for a product
    // with decisions on record.
    //
    // The spec path is built only from a bare identifier — the guard the
    // product routes apply — so `product:../rocky` never opens a file outside
    // `products/`; such a subject is no product, and resolves as a model. A
    // product with no spec file is the same unresolved model chain it always
    // was (an approved product whose spec was deleted still lists). A spec
    // that exists but does not load is refused as the typed `SpecRejected`,
    // so the HTTP route and the MCP tool can answer it as a spec problem.
    let product_scope = match selector.strip_prefix("product:") {
        Some(name)
            if is_bare_product_name(name) && !plan_on_disk && !run_match && !plan_in_ledger =>
        {
            match resolve_product_scope(root, name) {
                Ok(scope) => Some(scope),
                Err(reject) if reject.code == SPEC_FILE_MISSING => None,
                Err(reject) => return Err(anyhow::Error::new(reject)),
            }
        }
        _ => None,
    };
    let kind = if plan_on_disk {
        AuditSubjectKind::Plan
    } else if run_match {
        AuditSubjectKind::Run
    } else if plan_in_ledger {
        AuditSubjectKind::Plan
    } else if product_scope.is_some() {
        AuditSubjectKind::Product
    } else {
        AuditSubjectKind::Model
    };
    // The name the model-keyed links join on: the product's output model for
    // a product subject, the selector itself otherwise.
    let join_key: &str = product_scope
        .as_ref()
        .map_or(selector, |scope| scope.output_model.as_str());

    // The set of models the subject touches — drives the runs join and the
    // blast-radius computation.
    let subject_run: Option<&RunRecord> = match kind {
        AuditSubjectKind::Run => runs.iter().find(|r| r.run_id == selector),
        _ => None,
    };

    let decisions_link = build_decisions_link(kind, join_key, &decisions);
    let plan_link = build_plan_link(kind, selector, &decisions_link, root);
    let runs_link = build_runs_link(kind, join_key, subject_run, &runs);
    let verify_link = build_verify_link(kind, selector, &plan_link, &decisions);

    // Subject models for the blast radius: the model itself, the run's executed
    // models, or the plan's changed models.
    let subject_models: Vec<String> = match kind {
        AuditSubjectKind::Model | AuditSubjectKind::Product => vec![join_key.to_string()],
        AuditSubjectKind::Run => subject_run
            .map(|r| {
                let mut m: Vec<String> = r
                    .models_executed
                    .iter()
                    .map(|e| e.model_name.clone())
                    .collect();
                m.sort();
                m.dedup();
                m
            })
            .unwrap_or_default(),
        AuditSubjectKind::Plan => plan_link.changes.iter().map(|c| c.model.clone()).collect(),
    };
    let blast_link = build_blast_radius_link(config_path, state_path, models_dir, &subject_models);

    let resolved = match kind {
        // A product subject is chosen only when its spec loaded.
        AuditSubjectKind::Plan | AuditSubjectKind::Run | AuditSubjectKind::Product => true,
        AuditSubjectKind::Model => {
            !decisions_link.entries.is_empty()
                || !runs_link.runs.is_empty()
                || blast_link.availability == SectionAvailability::Available
        }
    };

    Ok(AuditForOutput {
        version: VERSION.to_string(),
        command: "audit".to_string(),
        subject: selector.to_string(),
        subject_kind: kind,
        resolved,
        decisions: decisions_link,
        plan: plan_link,
        runs: runs_link,
        verify_after: verify_link,
        blast_radius: blast_link,
    })
}

/// Path a plan file would occupy — existence-checked without the
/// dir-creating side effects of [`read_plan`].
///
/// Shared with the review queue, which uses the same probe to drop
/// decision-only custody rows (drafts, auto-apply evaluations) that resolve
/// to no reviewable plan.
pub(crate) fn plan_file_path(root: &Path, plan_id: &str) -> PathBuf {
    root.join(".rocky")
        .join("plans")
        .join(format!("{plan_id}.json"))
}

fn build_decisions_link(
    kind: AuditSubjectKind,
    selector: &str,
    decisions: &[PolicyDecisionRecord],
) -> AuditChainDecisions {
    // A run is not keyed to any policy decision — the ledger keys on plan_id,
    // and a `RunRecord` carries no plan_id — so a run selector cannot join back
    // to a decision. Fail closed rather than fabricate a link.
    if kind == AuditSubjectKind::Run {
        return AuditChainDecisions {
            availability: SectionAvailability::Unavailable,
            note: Some(
                "the run ledger is not keyed to policy decisions (a run records no plan_id), \
                 so a run selector cannot be joined to a decision"
                    .to_string(),
            ),
            total: 0,
            entries: Vec::new(),
        };
    }

    let mut matched: Vec<&PolicyDecisionRecord> = decisions
        .iter()
        .filter(|d| match kind {
            AuditSubjectKind::Plan => d.plan_id == selector,
            // A product subject arrives here as its output model (#2003).
            // `graph_keys` yields the recorded model set AND `model`, so a
            // backfill / gc / restore escalation is now findable by the models
            // it actually touches — it never was, because its `model` holds a
            // summary no user would type (#1766). Purely additive: the summary
            // still matches too, which the audit screen depends on
            // (`AuditScreen.tsx` renders `subject={entry.model}`).
            AuditSubjectKind::Model | AuditSubjectKind::Product | AuditSubjectKind::Run => {
                d.graph_keys().any(|m| m == selector)
            }
        })
        .collect();
    // Newest first.
    matched.sort_by_key(|d| std::cmp::Reverse(d.timestamp));

    if matched.is_empty() {
        return AuditChainDecisions {
            availability: SectionAvailability::NoData,
            note: Some("no policy decisions recorded for this subject".to_string()),
            total: 0,
            entries: Vec::new(),
        };
    }

    let entries: Vec<AuditDecisionEntry> = matched
        .into_iter()
        .cloned()
        .map(to_decision_entry)
        .collect();
    AuditChainDecisions {
        availability: SectionAvailability::Available,
        note: None,
        total: entries.len() as u64,
        entries,
    }
}

fn build_plan_link(
    kind: AuditSubjectKind,
    selector: &str,
    decisions_link: &AuditChainDecisions,
    root: &Path,
) -> AuditChainPlan {
    // Which plan governs the subject?
    let plan_id: Option<String> = match kind {
        AuditSubjectKind::Plan => Some(selector.to_string()),
        // The newest decision on the model names the plan that governed it.
        AuditSubjectKind::Model | AuditSubjectKind::Product => {
            decisions_link.entries.first().map(|e| e.plan_id.clone())
        }
        AuditSubjectKind::Run => None,
    };

    let Some(plan_id) = plan_id else {
        let note = match kind {
            AuditSubjectKind::Run => {
                "the run ledger is not keyed to a plan, so no plan diff can be linked to a run"
                    .to_string()
            }
            _ => "no decision names a governing plan for this subject".to_string(),
        };
        return AuditChainPlan {
            availability: SectionAvailability::Unavailable,
            note: Some(note),
            plan_id: None,
            principal: None,
            kind: None,
            diff_available: false,
            changes: Vec::new(),
        };
    };

    if !plan_file_path(root, &plan_id).exists() {
        return AuditChainPlan {
            availability: SectionAvailability::Unavailable,
            note: Some(format!(
                "plan '{plan_id}' is no longer on disk (its .rocky/plans file was removed), \
                 so the recorded change classification cannot be read"
            )),
            plan_id: Some(plan_id),
            principal: None,
            kind: None,
            diff_available: false,
            changes: Vec::new(),
        };
    }

    let plan = match read_plan(root, &plan_id) {
        Ok(p) => p,
        Err(e) => {
            return AuditChainPlan {
                availability: SectionAvailability::Unavailable,
                note: Some(format!("plan '{plan_id}' could not be read: {e}")),
                plan_id: Some(plan_id),
                principal: None,
                kind: None,
                diff_available: false,
                changes: Vec::new(),
            };
        }
    };

    let embedded = plan.embedded_capabilities();
    let mut changes: Vec<AuditPlanChange> = embedded
        .changed
        .iter()
        .map(|(model, capability)| AuditPlanChange {
            model: model.clone(),
            capability: *capability,
        })
        .collect();
    changes.sort_by(|a, b| a.model.cmp(&b.model));

    let note = if !embedded.diff_available {
        Some(
            "the base↔head change classification was unavailable when the plan was authored — \
             every planned model was treated as a breaking change (fail-closed)"
                .to_string(),
        )
    } else {
        None
    };

    AuditChainPlan {
        availability: SectionAvailability::Available,
        note,
        plan_id: Some(plan_id),
        principal: Some(plan.resolved_principal()),
        kind: Some(plan.kind.to_string()),
        diff_available: embedded.diff_available,
        changes,
    }
}

fn build_runs_link(
    kind: AuditSubjectKind,
    selector: &str,
    subject_run: Option<&RunRecord>,
    runs: &[RunRecord],
) -> AuditChainRuns {
    let matched: Vec<&RunRecord> = match kind {
        AuditSubjectKind::Run => subject_run.into_iter().collect(),
        AuditSubjectKind::Model | AuditSubjectKind::Product => {
            let mut m: Vec<&RunRecord> = runs
                .iter()
                .filter(|r| r.models_executed.iter().any(|e| e.model_name == selector))
                .collect();
            m.sort_by_key(|r| std::cmp::Reverse(r.started_at));
            m
        }
        // A plan is not linked to a run in the ledger.
        AuditSubjectKind::Plan => Vec::new(),
    };

    if kind == AuditSubjectKind::Plan {
        return AuditChainRuns {
            availability: SectionAvailability::Unavailable,
            note: Some(
                "the run ledger is not keyed to a plan, so runs cannot be joined to a plan_id"
                    .to_string(),
            ),
            total: 0,
            runs: Vec::new(),
        };
    }

    if matched.is_empty() {
        return AuditChainRuns {
            availability: SectionAvailability::NoData,
            note: Some("no runs recorded for this subject".to_string()),
            total: 0,
            runs: Vec::new(),
        };
    }

    let entries: Vec<AuditRunEntry> = matched
        .into_iter()
        .map(|r| AuditRunEntry {
            run_id: r.run_id.clone(),
            status: run_status_str(r.status).to_string(),
            started_at: r.started_at.to_rfc3339(),
            finished_at: r.finished_at.to_rfc3339(),
            triggering_identity: r.triggering_identity.clone(),
        })
        .collect();

    AuditChainRuns {
        availability: SectionAvailability::Available,
        note: None,
        total: entries.len() as u64,
        runs: entries,
    }
}

/// The verify-after link: post-apply verification outcomes, read from the
/// decision ledger's custody rows (state v17+ persists them with a non-empty
/// `verify_after` check list).
///
/// The rows are keyed by plan id: the two-step `rocky apply` gate files its
/// verification row under the applied plan's id, and the drift auto-apply
/// path files its rows under `autoapply-verify:<run_id>`. A model subject
/// therefore joins through its governing plan (the one the plan link
/// resolved); a run subject joins through the auto-apply synthetic id. When
/// no row matches, the link says so ("not recorded" for a subject with no
/// resolvable plan; "no data" when the plan simply has no verification rows)
/// — never a fabricated verdict.
fn build_verify_link(
    kind: AuditSubjectKind,
    selector: &str,
    plan_link: &AuditChainPlan,
    decisions: &[PolicyDecisionRecord],
) -> AuditChainVerify {
    // Which plan id's custody rows count as this subject's verification?
    let subject_plan_id: Option<String> = match kind {
        AuditSubjectKind::Plan => Some(selector.to_string()),
        AuditSubjectKind::Model | AuditSubjectKind::Product => plan_link.plan_id.clone(),
        AuditSubjectKind::Run => Some(format!("autoapply-verify:{selector}")),
    };

    let Some(subject_plan_id) = subject_plan_id else {
        return AuditChainVerify {
            availability: SectionAvailability::Unavailable,
            note: Some(
                "verification custody rows are keyed by plan id, and no plan governs this \
                 subject, so no verify-after outcome can be joined to it"
                    .to_string(),
            ),
            total: 0,
            entries: Vec::new(),
        };
    };

    let mut matched: Vec<&PolicyDecisionRecord> = decisions
        .iter()
        .filter(|d| d.plan_id == subject_plan_id && !d.verify_after.is_empty())
        .collect();
    // Newest first.
    matched.sort_by_key(|d| std::cmp::Reverse(d.timestamp));

    if matched.is_empty() {
        return AuditChainVerify {
            availability: SectionAvailability::NoData,
            note: Some(format!(
                "no post-apply verification outcome was recorded for plan '{subject_plan_id}' — \
                 either its apply required no verify_after checks or it has not been applied"
            )),
            total: 0,
            entries: Vec::new(),
        };
    }

    let entries: Vec<AuditVerifyEntry> = matched
        .into_iter()
        .map(|d| AuditVerifyEntry {
            timestamp: d.timestamp.to_rfc3339(),
            plan_id: d.plan_id.clone(),
            checks: d.verify_after.iter().map(EnvString::from).collect(),
            passed: d.effect == PolicyEffect::Allow,
            reason: EnvString::from(&d.reason),
        })
        .collect();

    AuditChainVerify {
        availability: SectionAvailability::Available,
        note: None,
        total: entries.len() as u64,
        entries,
    }
}

fn build_blast_radius_link(
    config_path: &Path,
    state_path: &Path,
    models_dir: &Path,
    subject_models: &[String],
) -> AuditChainBlastRadius {
    if subject_models.is_empty() {
        return AuditChainBlastRadius {
            availability: SectionAvailability::NoData,
            note: Some("no subject models to compute a blast radius for".to_string()),
            model: None,
            direct: Vec::new(),
            transitive: Vec::new(),
            total: 0,
        };
    }

    let result = match compile_project(config_path, state_path, models_dir) {
        Ok(r) => r,
        Err(e) => {
            return AuditChainBlastRadius {
                availability: SectionAvailability::Unavailable,
                note: Some(format!(
                    "models did not compile, so the downstream blast radius could not be computed: {e}"
                )),
                model: None,
                direct: Vec::new(),
                transitive: Vec::new(),
                total: 0,
            };
        }
    };

    let mut direct: BTreeSet<String> = BTreeSet::new();
    let mut transitive: BTreeSet<String> = BTreeSet::new();
    let mut any_present = false;
    for model in subject_models {
        if let Some((d, t)) = blast_radius_of(&result, model) {
            any_present = true;
            direct.extend(d);
            transitive.extend(t);
        }
    }

    // Don't count the subject models themselves as their own blast radius.
    for m in subject_models {
        direct.remove(m);
        transitive.remove(m);
    }

    let model = if subject_models.len() == 1 {
        Some(subject_models[0].clone())
    } else {
        None
    };

    if !any_present {
        return AuditChainBlastRadius {
            availability: SectionAvailability::NoData,
            note: Some(
                "the subject was not found in the compiled graph (it may have been removed), \
                 so no downstream blast radius could be computed"
                    .to_string(),
            ),
            model,
            direct: Vec::new(),
            transitive: Vec::new(),
            total: 0,
        };
    }

    let transitive: Vec<String> = transitive.into_iter().collect();
    AuditChainBlastRadius {
        availability: SectionAvailability::Available,
        note: None,
        model,
        direct: direct.into_iter().collect(),
        total: transitive.len() as u64,
        transitive,
    }
}

fn run_status_str(status: rocky_core::state::RunStatus) -> &'static str {
    use rocky_core::state::RunStatus;
    match status {
        RunStatus::Success => "success",
        RunStatus::PartialFailure => "partial_failure",
        RunStatus::Failure => "failure",
        RunStatus::SkippedIdempotent => "skipped_idempotent",
        RunStatus::SkippedInFlight => "skipped_in_flight",
    }
}

/// Compile the project so downstream lineage carries real types. Seeds the
/// compile with cached source schemas like `rocky lineage` does; a cold or
/// unreadable cache degrades to an empty map, a present-but-unloadable
/// `rocky.toml` refuses.
pub(crate) fn compile_project(
    config_path: &Path,
    state_path: &Path,
    models_dir: &Path,
) -> Result<compile::CompileResult> {
    // Present-but-unloadable `rocky.toml` refuses (#1625); absent still gives
    // a cold map.
    let source_schemas =
        crate::source_schemas::load_project_source_schemas(config_path, state_path, None)?;
    compile_project_with_schemas(
        source_schemas,
        models_dir,
        &super::compile::target_dialects_at(config_path),
    )
}

/// The compiler config [`compile_project`] compiles with, for a caller that
/// compiles a second time over more sources.
pub(crate) fn project_compiler_config(
    config_path: &Path,
    state_path: &Path,
    models_dir: &Path,
) -> Result<CompilerConfig> {
    let source_schemas =
        crate::source_schemas::load_project_source_schemas(config_path, state_path, None)?;
    Ok(compiler_config_with_schemas(
        source_schemas,
        models_dir,
        &super::compile::target_dialects_at(config_path),
    ))
}

fn compiler_config_with_schemas(
    source_schemas: HashMap<String, Vec<rocky_compiler::types::TypedColumn>>,
    models_dir: &Path,
    target_dialects: &rocky_compiler::operand_check::TargetDialects,
) -> CompilerConfig {
    CompilerConfig {
        models_dir: models_dir.to_path_buf(),
        contracts_dir: None,
        source_schemas,
        target_dialects: target_dialects.clone(),
        ..Default::default()
    }
}

/// The compile half of [`compile_project`], with the source-schema seed already
/// resolved by the caller.
///
/// Split out for the one caller that must treat the two failures differently:
/// `rocky review --queue` degrades on a **compile** failure (it ranks with
/// "blast radius unknown" rather than failing the whole queue) but must still
/// refuse a present-but-unloadable `rocky.toml` (#1702). Calling
/// `compile_project(..).ok()` collapsed both into the degrade.
pub(crate) fn compile_project_with_schemas(
    source_schemas: HashMap<String, Vec<rocky_compiler::types::TypedColumn>>,
    models_dir: &Path,
    target_dialects: &rocky_compiler::operand_check::TargetDialects,
) -> Result<compile::CompileResult> {
    let config = compiler_config_with_schemas(source_schemas, models_dir, target_dialects);
    compile::compile(&config).context("failed to compile models for blast-radius analysis")
}

/// The `(direct, transitive)` downstream model sets for `model`, or `None`
/// when the model is absent from the compiled graph. Both lists are sorted and
/// deduplicated; neither includes `model` itself.
///
/// A model that only may read another one counts as its reader (#3385): the
/// `max_downstreams` ceiling and the backfill closure rest on this set, and a
/// reader left out of it reads as "not affected".
pub(crate) fn blast_radius_of(
    result: &compile::CompileResult,
    model: &str,
) -> Option<(Vec<String>, Vec<String>)> {
    let graph = &result.semantic_graph;
    graph.model_schema(model)?;
    let readers = |name: &str| -> Vec<String> {
        let known = graph
            .model_schema(name)
            .map_or(&[][..], |schema| schema.downstream.as_slice());
        known
            .iter()
            .chain(graph.possible_readers(name))
            .cloned()
            .collect()
    };

    let mut direct = readers(model);
    direct.sort();
    direct.dedup();

    // BFS the transitive downstream closure.
    let mut seen: BTreeSet<String> = BTreeSet::new();
    let mut queue: VecDeque<String> = direct.iter().cloned().collect();
    while let Some(m) = queue.pop_front() {
        if !seen.insert(m.clone()) {
            continue;
        }
        queue.extend(readers(&m).into_iter().filter(|d| !seen.contains(d)));
    }
    seen.remove(model);
    let transitive: Vec<String> = seen.into_iter().collect();
    Some((direct, transitive))
}

/// The transitive downstream models reached by **all** of `models`, unioned and
/// deduplicated — or `None` if any one of them is absent from the graph.
///
/// The queue's aggregation rule for a plan-level escalation, factored out
/// beside [`blast_radius_of`] so there is one derivation of "how far does this
/// reach" rather than a second one invented at the call site.
///
/// **Union, not `max`.** The glossary defines a blast radius as the *set* of
/// downstream models, and [`build_blast_radius_link`] already unions across
/// subjects. `max` throws away disjoint closures: a plan over two unrelated
/// roots with three downstream models each reaches six, and `max` calls it
/// three — the same number as a plan over one of them. `sum` has the opposite
/// fault and double-counts an overlap. The deduplicated union is the only one
/// of the three that counts each reached model once.
///
/// **All-or-nothing, and this is the load-bearing half.** If any named model is
/// absent, the answer is `None` — unknown — not a partial count. A plan over a
/// live leaf and a since-deleted model would otherwise resolve the leaf to an
/// empty set and report a **measured zero**, which reads as "nothing
/// downstream" about a plan half of which could not be looked up at all.
/// Unknown and zero are different answers and only one of them is honest here.
///
/// **The plan's own models are NOT removed**, which is where this parts company
/// with [`build_blast_radius_link`]'s subject removal — deliberately, so the
/// difference is on the record rather than an oversight. That function answers
/// "what else does this subject reach", so excluding the subject is right. A
/// backfill's model list is a transitively closed set by construction, so
/// removing its members would make **every** backfill measure exactly zero and
/// re-open the ranking collapse this exists to fix. Here the question is how
/// much the plan's change reaches, and a model rebuilt because another member
/// changed is part of that reach.
///
/// **No subjects, no answer.** An empty set of names unions to an empty set,
/// which would report as a measured zero for a row that named nothing — the
/// same partial-count-as-measurement the all-or-nothing rule refuses. A row
/// that resolves to no keys (a pre-v28 plan-level escalation) is unknown.
pub(crate) fn blast_radius_union<'a>(
    result: &compile::CompileResult,
    models: impl IntoIterator<Item = &'a str>,
) -> Option<BTreeSet<String>> {
    let mut models = models.into_iter().peekable();
    models.peek()?;
    let mut union: BTreeSet<String> = BTreeSet::new();
    for model in models {
        let (_, transitive) = blast_radius_of(result, model)?;
        union.extend(transitive);
    }
    Some(union)
}

/// Render the custody chain as a concise human-readable report.
fn render_chain_text(out: &AuditForOutput) {
    let kind = serde_plain(&out.subject_kind);
    println!("custody chain for {kind} '{}'", out.subject);
    if !out.resolved {
        println!("  (nothing in the ledger, run history, or graph references this subject)");
    }

    // Decisions.
    println!("\ndecision — who proposed, what policy decided:");
    match out.decisions.availability {
        SectionAvailability::Available => {
            for d in &out.decisions.entries {
                let rule = d
                    .rule_id
                    .map(|r| format!("rule {r}"))
                    .unwrap_or_else(|| "default posture".to_string());
                println!(
                    "  {} {}/{} {} → {} via {} — {}",
                    d.timestamp,
                    principal_label(d),
                    serde_plain(&d.capability),
                    d.model,
                    verdict_label(d).to_uppercase(),
                    rule,
                    d.reason,
                );
            }
        }
        _ => println!(
            "  {}",
            status_line(&out.decisions.availability, &out.decisions.note)
        ),
    }

    // Plan diff.
    println!("\nplan — what the plan changed:");
    match out.plan.availability {
        SectionAvailability::Available => {
            if let Some(pid) = &out.plan.plan_id {
                let principal = out
                    .plan
                    .principal
                    .as_ref()
                    .map(serde_plain)
                    .unwrap_or_default();
                let kind = out.plan.kind.clone().unwrap_or_default();
                println!("  plan {pid} ({kind}, authored by {principal})");
            }
            if out.plan.changes.is_empty() {
                println!("  (no per-model change classification recorded)");
            }
            for c in &out.plan.changes {
                println!("  {} → {}", c.model, serde_plain(&c.capability));
            }
            if let Some(note) = &out.plan.note {
                println!("  note: {note}");
            }
        }
        _ => println!("  {}", status_line(&out.plan.availability, &out.plan.note)),
    }

    // Runs.
    println!("\nruns — what materialized it:");
    match out.runs.availability {
        SectionAvailability::Available => {
            for r in &out.runs.runs {
                let who = r
                    .triggering_identity
                    .clone()
                    .unwrap_or_else(|| "unknown".to_string());
                println!(
                    "  {} {} (started {}, by {})",
                    r.run_id, r.status, r.started_at, who
                );
            }
        }
        _ => println!("  {}", status_line(&out.runs.availability, &out.runs.note)),
    }

    // Verify-after.
    println!("\nverify-after — what verification found:");
    match out.verify_after.availability {
        SectionAvailability::Available => {
            for v in &out.verify_after.entries {
                let verdict = if v.passed { "PASSED" } else { "FAILED" };
                println!(
                    "  {} {} [{}] — {}",
                    v.timestamp,
                    verdict,
                    rocky_core::env_string::join_rendered(&v.checks, ", "),
                    v.reason,
                );
            }
        }
        _ => println!(
            "  {}",
            status_line(&out.verify_after.availability, &out.verify_after.note)
        ),
    }

    // Blast radius.
    println!("\nblast radius — what it touches downstream:");
    match out.blast_radius.availability {
        SectionAvailability::Available => {
            println!(
                "  {} downstream model(s) transitively; direct: {}",
                out.blast_radius.total,
                if out.blast_radius.direct.is_empty() {
                    "—".to_string()
                } else {
                    out.blast_radius.direct.join(", ")
                },
            );
            if !out.blast_radius.transitive.is_empty() {
                println!("  transitive: {}", out.blast_radius.transitive.join(", "));
            }
        }
        _ => println!(
            "  {}",
            status_line(&out.blast_radius.availability, &out.blast_radius.note)
        ),
    }
}

/// One-line status for a non-available chain link.
fn status_line(availability: &SectionAvailability, note: &Option<String>) -> String {
    let marker = match availability {
        SectionAvailability::Available => "available",
        SectionAvailability::NoData => "no data",
        SectionAvailability::Unavailable => "not recorded",
    };
    match note {
        Some(n) => format!("{marker}: {n}"),
        None => marker.to_string(),
    }
}

// ---------------------------------------------------------------------------
// `rocky audit --scorecard` — the decisions-by-group trust scorecard
// ---------------------------------------------------------------------------

/// Execute `rocky audit --scorecard --by <dimension> [--window <span>]`.
///
/// Aggregates the persisted policy-decision ledger into a decisions-by-group
/// trust scorecard: per group (principal / rule / scope) the acceptance,
/// denial, and escalation rates over a `--window`. Reads only.
///
/// Fails closed like the estate brief: a ledger that cannot be read renders the
/// whole scorecard `unavailable` with a note (exit 0) rather than propagating a
/// hard error, and metrics the ledger does not persist are declared
/// `unavailable` rather than fabricated. A malformed `--window`, by contrast,
/// is a usage error and is surfaced as one.
pub fn run_audit_scorecard(
    state_path: &Path,
    by: ScorecardDimension,
    window: Option<&str>,
    output_json: bool,
) -> Result<()> {
    let output = compute_audit_scorecard(state_path, by, window)?;

    if output_json {
        print_json(&output)?;
    } else {
        render_scorecard_text(&output);
    }
    Ok(())
}

/// Aggregate the trust scorecard without rendering it.
///
/// The reusable core behind both `rocky audit --scorecard` and the governor's
/// `scorecard` MCP tool. A malformed `--window` is a usage error (propagated);
/// a ledger read failure renders the whole scorecard `unavailable` rather than a
/// smoothed-over zero. Reads only — no stdout.
pub fn compute_audit_scorecard(
    state_path: &Path,
    by: ScorecardDimension,
    window: Option<&str>,
) -> Result<AuditScorecardOutput> {
    let now = Utc::now();
    let window_label = window.unwrap_or("all").to_string();
    let window_start = parse_window(window, now)?;

    let output = match load_decisions_for_scorecard(state_path) {
        Ok(decisions) => build_scorecard(by, &window_label, window_start, &decisions),
        Err(err) => AuditScorecardOutput {
            version: VERSION.to_string(),
            command: "audit".to_string(),
            by,
            window: window_label,
            window_start: window_start.map(|t| t.to_rfc3339()),
            availability: SectionAvailability::Unavailable,
            note: Some(format!(
                "the policy-decision ledger could not be read, so no scorecard could be \
                 composed: {err}"
            )),
            total_decisions: 0,
            groups: Vec::new(),
            verify_after: None,
            unavailable_metrics: scorecard_unavailable_metrics(false),
        },
    };
    Ok(output)
}

/// Read the decision ledger for a scorecard. An absent state file is not an
/// error — it yields an empty ledger (renders as `no_data`). An open/read
/// failure is surfaced so the caller can fail the section closed.
fn load_decisions_for_scorecard(state_path: &Path) -> Result<Vec<PolicyDecisionRecord>> {
    if !state_path.exists() {
        return Ok(Vec::new());
    }
    let store = StateStore::open_read_only_or_empty(state_path)
        .with_context(|| format!("failed to open state store at {}", state_path.display()))?;
    store
        .list_policy_decisions()
        .context("failed to read the policy-decision ledger")
}

/// Parse the `--window` flag into an inclusive lower bound.
///
/// `None` and `all` mean all-time (no bound). Otherwise the value is a
/// `<N><unit>` duration with `unit` in `{d, h}` (days / hours), e.g. `30d` or
/// `24h`. A malformed *or out-of-range* value is a usage error, not a
/// fail-closed section and never a panic — an absurd magnitude (`100000000d`)
/// bails with the same clean error as a syntactic one, never overflowing the
/// `TimeDelta` / `DateTime` subtraction.
pub(crate) fn parse_window(
    window: Option<&str>,
    now: DateTime<Utc>,
) -> Result<Option<DateTime<Utc>>> {
    let Some(raw) = window else {
        return Ok(None);
    };
    let raw = raw.trim();
    if raw.eq_ignore_ascii_case("all") {
        return Ok(None);
    }

    let malformed = || {
        format!("invalid --window '{raw}': expected 'all' or a '<N>d' / '<N>h' duration (e.g. 30d)")
    };

    // Guard the byte slice below against a non-ASCII last char splitting a
    // UTF-8 boundary; a duration is always ASCII.
    if !raw.is_ascii() || raw.len() < 2 {
        bail!(malformed());
    }
    let (magnitude, unit) = raw.split_at(raw.len() - 1);
    let n: i64 = match magnitude.parse::<i64>() {
        Ok(n) if n >= 0 => n,
        _ => bail!(malformed()),
    };

    // Build the span with the checked constructors: `Duration::days` /
    // `Duration::hours` panic on `TimeDelta` overflow, and subtracting an
    // over-large span from `now` panics on `DateTime` underflow. An
    // i64-parseable but absurd magnitude must degrade to the usage error, not
    // crash.
    let span = match unit {
        "d" | "D" => Duration::try_days(n),
        "h" | "H" => Duration::try_hours(n),
        _ => bail!(malformed()),
    };
    let Some(span) = span else {
        bail!(malformed());
    };
    match now.checked_sub_signed(span) {
        Some(lower_bound) => Ok(Some(lower_bound)),
        None => bail!(malformed()),
    }
}

/// The ledger key that cites a single decision (`timestamp|plan_id|model`) —
/// the same composite the brief and review queue use.
fn scorecard_decision_ref(d: &PolicyDecisionRecord) -> String {
    format!("{}|{}|{}", d.timestamp.to_rfc3339(), d.plan_id, d.model)
}

/// The group label for a decision under a grouping dimension.
///
/// `Scope` groups by the concrete `model` the decision was about — the ledger
/// records the matched model, not the rule's scope predicates, so the model is
/// the honest stand-in for "scope."
fn scorecard_group_key(by: ScorecardDimension, d: &PolicyDecisionRecord) -> String {
    match by {
        ScorecardDimension::Principal => serde_plain(&d.principal),
        ScorecardDimension::Rule => d
            .rule_id
            .map(|r| format!("rule {r}"))
            .unwrap_or_else(|| "default posture".to_string()),
        ScorecardDimension::Scope => d.model.clone(),
    }
}

/// Running per-group counts while aggregating the ledger.
#[derive(Default)]
struct GroupAccumulator {
    allow: u64,
    require_review: u64,
    deny: u64,
    /// Citations backing the counts, in insertion order (newest first, since
    /// the ledger is sorted newest-first before aggregation).
    decision_refs: Vec<String>,
}

impl GroupAccumulator {
    fn record(&mut self, d: &PolicyDecisionRecord) {
        match d.effect {
            PolicyEffect::Allow => self.allow += 1,
            PolicyEffect::RequireReview => self.require_review += 1,
            PolicyEffect::Deny => self.deny += 1,
        }
        self.decision_refs.push(scorecard_decision_ref(d));
    }

    fn into_group(self, key: String) -> ScorecardGroup {
        let total = self.allow + self.require_review + self.deny;
        let rate = |n: u64| {
            if total == 0 {
                0.0
            } else {
                n as f64 / total as f64
            }
        };
        ScorecardGroup {
            key,
            total,
            allow: self.allow,
            require_review: self.require_review,
            deny: self.deny,
            acceptance_rate: rate(self.allow),
            denial_rate: rate(self.deny),
            review_rate: rate(self.require_review),
            decision_refs: self.decision_refs,
        }
    }
}

/// Compose the scorecard from a decision ledger. Pure over its inputs so the
/// aggregation is unit-testable without a state store.
fn build_scorecard(
    by: ScorecardDimension,
    window_label: &str,
    window_start: Option<DateTime<Utc>>,
    decisions: &[PolicyDecisionRecord],
) -> AuditScorecardOutput {
    // Window filter, then newest-first so each group's citations lead with the
    // most recent decision. The whole ledger is aggregated (no scan cap): the
    // store already materialized every row, and truncating would bias the
    // rates — a scorecard must summarize exactly what is persisted.
    let mut windowed: Vec<&PolicyDecisionRecord> = decisions
        .iter()
        .filter(|d| window_start.is_none_or(|lo| d.timestamp >= lo))
        .collect();
    windowed.sort_by_key(|d| std::cmp::Reverse(d.timestamp));

    // EVALUATIONS, so the scorecard reconciles: the group totals sum to this,
    // and a reader adding allow + require_review + deny across the groups gets
    // the same number. Counting every ledger event here while the rates count
    // only evaluations would leave the document internally inconsistent, which
    // is harder to explain than either choice on its own.
    //
    // A window holding only freezes therefore reports "no policy decisions",
    // which is the true answer for a POLICY scorecard: an operator freezing a
    // scope is not policy evaluating a plan.
    let total_decisions = windowed.iter().filter(|d| d.is_evaluation()).count() as u64;

    // EVALUATIONS ONLY. `policy_decisions` holds more than evaluations, and
    // counting the rest by `effect` is what made a failed post-apply check
    // halve the acceptance rate and every `rocky policy freeze` raise the
    // denial rate (#1921). A verification verdict and an administrative freeze
    // are not statements about what policy allowed.
    //
    // The window filter above is deliberately left over ALL rows: the
    // verify-after aggregate below reads the same slice and needs its own
    // kind.
    let mut accumulators: BTreeMap<String, GroupAccumulator> = BTreeMap::new();
    for d in windowed.iter().filter(|d| d.is_evaluation()) {
        accumulators
            .entry(scorecard_group_key(by, d))
            .or_default()
            .record(d);
    }

    let mut groups: Vec<ScorecardGroup> = accumulators
        .into_iter()
        .map(|(key, acc)| acc.into_group(key))
        .collect();
    // Busiest group first; deterministic tie-break on the label.
    groups.sort_by(|a, b| b.total.cmp(&a.total).then_with(|| a.key.cmp(&b.key)));

    let verify_after = build_scorecard_verify_after(&windowed);

    // Rows the rates deliberately exclude, reported so the numbers reconcile.
    // Without this a reader sees `rocky audit` list more rows than the
    // scorecard counted and cannot tell why: `plan_id` reveals a freeze, but
    // nothing on the audit entry reveals a verification custody row. Carrying
    // it in the existing `note` keeps the explanation next to the number and
    // needs no output-shape change (#1921).
    let excluded = windowed.len() as u64 - total_decisions;

    let (availability, note) = if total_decisions == 0 {
        (
            SectionAvailability::NoData,
            Some(if excluded == 0 {
                "no policy decisions fall in the window".to_string()
            } else {
                format!(
                    "no policy decisions fall in the window; {excluded} ledger \
                     row(s) here are not evaluations (post-apply verification \
                     custody, or freeze/unfreeze) and do not count toward these \
                     rates"
                )
            }),
        )
    } else if excluded > 0 {
        (
            SectionAvailability::Available,
            Some(format!(
                "{excluded} ledger row(s) in this window are not policy \
                 evaluations (post-apply verification custody, or \
                 freeze/unfreeze) and are excluded from these rates"
            )),
        )
    } else {
        (SectionAvailability::Available, None)
    };

    AuditScorecardOutput {
        version: VERSION.to_string(),
        command: "audit".to_string(),
        by,
        window: window_label.to_string(),
        window_start: window_start.map(|t| t.to_rfc3339()),
        availability,
        note,
        total_decisions,
        groups,
        unavailable_metrics: scorecard_unavailable_metrics(verify_after.is_some()),
        verify_after,
    }
}

/// Aggregate the window's post-apply verification custody rows (non-empty
/// `verify_after`) into a pass rate. `None` when no such row falls in the
/// window — the caller then declares `verify_after_pass_rate` unavailable
/// rather than reporting a rate over nothing.
fn build_scorecard_verify_after(
    windowed: &[&PolicyDecisionRecord],
) -> Option<ScorecardVerifyAfter> {
    let rows: Vec<&&PolicyDecisionRecord> = windowed
        .iter()
        .filter(|d| !d.verify_after.is_empty())
        .collect();
    if rows.is_empty() {
        return None;
    }
    let total = rows.len() as u64;
    let passed = rows
        .iter()
        .filter(|d| d.effect == PolicyEffect::Allow)
        .count() as u64;
    let failed = rows
        .iter()
        .filter(|d| d.effect == PolicyEffect::Deny)
        .count() as u64;
    Some(ScorecardVerifyAfter {
        total,
        passed,
        failed,
        pass_rate: passed as f64 / total as f64,
    })
}

/// The scorecard metrics the persisted ledger cannot support for this window,
/// each rendered `unavailable` with the reason — never faked into a number.
///
/// `verify_after_pass_rate` is computed from the verification custody rows
/// when any fall in the window (`verify_recorded`); it is declared
/// unavailable only when none do.
fn scorecard_unavailable_metrics(verify_recorded: bool) -> Vec<ScorecardUnavailableMetric> {
    let mut metrics = Vec::with_capacity(3);
    if !verify_recorded {
        metrics.push(ScorecardUnavailableMetric {
            metric: "verify_after_pass_rate".to_string(),
            availability: SectionAvailability::Unavailable,
            note: "no post-apply verification custody row falls in the window, so a \
                   verify-after pass rate cannot be computed over it"
                .to_string(),
        });
    }
    metrics.push(ScorecardUnavailableMetric {
        metric: "reverts".to_string(),
        availability: SectionAvailability::Unavailable,
        note: "reverts / rollbacks of an applied change are not recorded to the ledger, so a \
               revert count cannot be computed"
            .to_string(),
    });
    metrics.push(ScorecardUnavailableMetric {
        metric: "escalation_latency".to_string(),
        availability: SectionAvailability::Unavailable,
        note: "an approval of a require_review escalation is recorded to the ledger as an \
               approval row, but escalation latency is not computed from it yet, and a denial \
               records nothing"
            .to_string(),
    });
    metrics
}

/// Render the scorecard as a concise human-readable report.
fn render_scorecard_text(out: &AuditScorecardOutput) {
    let by = serde_plain(&out.by);
    println!("policy scorecard by {by} ({} window)", out.window);

    match out.availability {
        SectionAvailability::Available => {
            println!(
                "  {} decision(s) across {} group(s)",
                out.total_decisions,
                out.groups.len()
            );
            for g in &out.groups {
                println!(
                    "  {}: {} decision(s) — accept {:.1}% / review {:.1}% / deny {:.1}% \
                     [allow {}, review {}, deny {}]",
                    g.key,
                    g.total,
                    g.acceptance_rate * 100.0,
                    g.review_rate * 100.0,
                    g.denial_rate * 100.0,
                    g.allow,
                    g.require_review,
                    g.deny,
                );
            }
        }
        _ => println!("  {}", status_line(&out.availability, &out.note)),
    }

    if let Some(v) = &out.verify_after {
        println!(
            "\nverify-after: {:.1}% pass rate over {} verification row(s) [{} passed, {} failed]",
            v.pass_rate * 100.0,
            v.total,
            v.passed,
            v.failed,
        );
    }

    // The honesty footer: what the ledger cannot support, stated plainly.
    println!("\nnot recorded — uncomputable from the persisted ledger:");
    for m in &out.unavailable_metrics {
        println!("  {} — {}", m.metric, m.note);
    }
}

#[cfg(test)]
mod tests {
    use std::fs;

    use chrono::{TimeZone, Utc};
    use rocky_compiler::compile::{self, CompilerConfig};
    use rocky_core::config::{PolicyCapability, PolicyEffect, PolicyPrincipal};
    use tempfile::TempDir;

    use super::*;

    fn decision(
        secs: u32,
        plan_id: &str,
        model: &str,
        effect: PolicyEffect,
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
            capability: PolicyCapability::Apply,
            model: model.to_string(),
            effect,
            rule_id: Some(0),
            reason: "test".to_string(),
            verify_after: Vec::new(),
            auto_apply: None,
            principal_ref: None,
        }
    }

    // -----------------------------------------------------------------
    // RV4-P1: `--actor` / `--since`
    // -----------------------------------------------------------------

    fn actor(id: &str) -> rocky_core::config::PrincipalRef {
        rocky_core::config::PrincipalRef {
            token_id: None,
            id: rocky_core::config::PrincipalId::parse_asserted(id).unwrap(),
            source: rocky_core::config::PrincipalIdSource::Flag,
        }
    }

    fn row_at(ts: DateTime<Utc>, plan: &str, who: Option<&str>) -> PolicyDecisionRecord {
        PolicyDecisionRecord {
            approval: None,
            seq: 0,
            timestamp: ts,
            principal_ref: who.map(actor),
            ..decision(0, plan, "fct_orders", PolicyEffect::Allow)
        }
    }

    fn query(actor: Option<&str>, since: Option<&str>) -> AuditQuery {
        AuditQuery::parse(
            actor,
            since,
            Utc.with_ymd_and_hms(2026, 10, 5, 12, 0, 0).unwrap(),
        )
        .unwrap()
    }

    fn plans(out: &AuditOutput) -> Vec<&str> {
        out.decisions.iter().map(|d| d.plan_id.as_str()).collect()
    }

    /// `--since` is inclusive: a row stamped exactly at the bound is kept,
    /// one nanosecond earlier is dropped.
    #[test]
    fn audit_since_boundary_is_inclusive() {
        let bound = Utc.with_ymd_and_hms(2026, 10, 1, 0, 0, 0).unwrap();
        let rows = vec![
            row_at(
                bound - chrono::Duration::nanoseconds(1),
                "early",
                Some("alice"),
            ),
            row_at(bound, "equal", Some("alice")),
            row_at(bound + chrono::Duration::seconds(1), "later", Some("alice")),
        ];
        let out = audit_output_from(rows, None, &query(None, Some("2026-10-01")));
        assert_eq!(plans(&out), vec!["equal", "later"]);
        assert_eq!(
            out.filter,
            Some(AuditFilter {
                actor: None,
                since: Some("2026-10-01T00:00:00Z".to_string()),
            })
        );
    }

    /// An offset timestamp is normalized to UTC before the comparison.
    #[test]
    fn audit_since_offset_is_normalized_to_utc() {
        // 09:00 at +02:00 is 07:00 UTC.
        let q = query(None, Some("2026-10-01T09:00:00+02:00"));
        assert_eq!(
            q.since,
            Some(Utc.with_ymd_and_hms(2026, 10, 1, 7, 0, 0).unwrap())
        );
        let rows = vec![
            row_at(
                Utc.with_ymd_and_hms(2026, 10, 1, 6, 59, 59).unwrap(),
                "before",
                None,
            ),
            row_at(
                Utc.with_ymd_and_hms(2026, 10, 1, 7, 0, 0).unwrap(),
                "at",
                None,
            ),
        ];
        let out = audit_output_from(rows, None, &q);
        assert_eq!(plans(&out), vec!["at"]);
        assert_eq!(
            out.filter.and_then(|f| f.since).as_deref(),
            Some("2026-10-01T07:00:00Z")
        );
    }

    /// The `--since` shapes: a date, RFC 3339, a duration; a future date is
    /// valid and matches nothing; garbage and `all` are usage errors.
    #[test]
    fn audit_since_accepted_shapes() {
        let now = Utc.with_ymd_and_hms(2026, 10, 5, 12, 0, 0).unwrap();
        assert_eq!(
            parse_since("7d", now).unwrap(),
            Utc.with_ymd_and_hms(2026, 9, 28, 12, 0, 0).unwrap()
        );
        assert_eq!(
            parse_since("6h", now).unwrap(),
            Utc.with_ymd_and_hms(2026, 10, 5, 6, 0, 0).unwrap()
        );
        assert!(parse_since("2099-01-01", now).is_ok());
        for bad in [
            "all",
            "yesterday",
            "2026-10-01T09:00:00",
            "2026-13-01",
            "",
            "7w",
        ] {
            let err = parse_since(bad, now).expect_err(bad).to_string();
            assert!(err.contains("invalid --since"), "{bad}: {err}");
        }
        let rows = vec![row_at(now, "today", Some("alice"))];
        let out = audit_output_from(rows, None, &query(None, Some("2099-01-01")));
        assert!(out.decisions.is_empty(), "a future bound lists nothing");
    }

    /// `--actor` keeps exactly that id's rows, counts the id-less rows it had
    /// to drop, and does not count rows of other named actors.
    #[test]
    fn audit_actor_filter_matches_and_counts_unattributed() {
        let t = Utc.with_ymd_and_hms(2026, 10, 2, 0, 0, 0).unwrap();
        let rows = vec![
            row_at(t, "a1", Some("alice")),
            row_at(t, "b1", Some("bob")),
            row_at(t, "old1", None),
            row_at(t, "old2", None),
            row_at(t, "a2", Some("alice")),
            // Out of range: neither listed nor counted.
            row_at(
                Utc.with_ymd_and_hms(2026, 9, 1, 0, 0, 0).unwrap(),
                "old0",
                None,
            ),
        ];
        let out = audit_output_from(rows, None, &query(Some("alice"), Some("2026-10-01")));
        assert_eq!(plans(&out), vec!["a1", "a2"]);
        assert_eq!(out.unattributed_skipped, 2);
        let entry = &out.decisions[0];
        assert_eq!(entry.principal_id.as_deref(), Some("alice"));
        assert_eq!(
            entry.principal_id_source,
            Some(rocky_core::config::PrincipalIdSource::Flag)
        );
        assert!(!entry.principal_id_verified);
        assert_eq!(
            unattributed_note(out.unattributed_skipped).as_deref(),
            Some(
                "2 decision(s) in range carry no principal id (recorded before ids); \
                 --actor unrecorded lists them"
            )
        );
    }

    /// `--actor unrecorded` lists the id-less rows and counts nothing; no
    /// filter lists everything and counts nothing.
    #[test]
    fn audit_actor_unrecorded_lists_rows_without_an_id() {
        let t = Utc.with_ymd_and_hms(2026, 10, 2, 0, 0, 0).unwrap();
        let rows = || vec![row_at(t, "a1", Some("alice")), row_at(t, "old1", None)];
        let out = audit_output_from(rows(), None, &query(Some("unrecorded"), None));
        assert_eq!(plans(&out), vec!["old1"]);
        assert_eq!(out.unattributed_skipped, 0);
        assert_eq!(out.decisions[0].principal_id, None);
        assert_eq!(out.decisions[0].principal_id_source, None);

        let all = audit_output_from(rows(), None, &AuditQuery::default());
        assert_eq!(plans(&all), vec!["a1", "old1"]);
        assert_eq!(all.unattributed_skipped, 0);
        assert_eq!(all.filter, None);
        let json = serde_json::to_value(&all).unwrap();
        assert!(json.get("filter").is_none(), "no filter, no key: {json}");
        assert_eq!(json["unattributed_skipped"], 0);
    }

    /// `--actor` rejects a value no row can carry, rather than listing
    /// nothing; the reserved words are valid filters.
    #[test]
    fn audit_actor_value_is_checked() {
        let now = Utc::now();
        for bad in ["Alice", "a@b.c", "a:b", ""] {
            let err = AuditQuery::parse(Some(bad), None, now).expect_err(bad);
            assert!(err.to_string().contains("invalid --actor"), "{bad}: {err}");
        }
        for ok in ["unnamed", "unrecorded", "mcp-worker"] {
            assert!(AuditQuery::parse(Some(ok), None, now).is_ok(), "{ok}");
        }
    }

    /// `--actor` composes with `--product`: a row must match both.
    #[test]
    fn audit_actor_composes_with_product() {
        let t = Utc.with_ymd_and_hms(2026, 10, 2, 0, 0, 0).unwrap();
        let mut other = row_at(t, "other-model", Some("alice"));
        other.model = "dim_customers".to_string();
        let rows = vec![
            row_at(t, "mine", Some("alice")),
            other,
            row_at(t, "bob", Some("bob")),
        ];
        let scope = AuditProductScope {
            name: "orders".to_string(),
            output_model: "fct_orders".to_string(),
        };
        let out = audit_output_from(rows, Some(scope), &query(Some("alice"), None));
        assert_eq!(plans(&out), vec!["mine"]);
    }

    /// Text output shows `class(id)`, with `unrecorded` for an id-less row.
    #[test]
    fn audit_principal_label_shows_class_and_id() {
        let t = Utc.with_ymd_and_hms(2026, 10, 2, 0, 0, 0).unwrap();
        let named = to_decision_entry(row_at(t, "p", Some("alice")));
        let old = to_decision_entry(row_at(t, "p", None));
        assert_eq!(principal_label(&named), "agent(alice)");
        assert_eq!(principal_label(&old), "agent(unrecorded)");
    }

    fn write_model(dir: &Path, name: &str, sql: &str) {
        fs::write(dir.join(format!("{name}.sql")), sql).unwrap();
        fs::write(
            dir.join(format!("{name}.toml")),
            format!(
                "name = \"{name}\"\n\n[strategy]\ntype = \"full_refresh\"\n\n\
                 [target]\ncatalog = \"c\"\nschema = \"s\"\ntable = \"{name}\"\n"
            ),
        )
        .unwrap();
    }

    /// `rocky audit --for <model>` finds a plan-level escalation by the models
    /// it touches, and no longer by the label it displays.
    ///
    /// Before #1766 the filter compared the selector to `model`, which on a
    /// backfill / gc / restore row holds a summary — `"backfill: 3 model(s)"`.
    /// A user auditing `dim_customer` got "no policy decisions recorded for
    /// this subject" while a backfill of `dim_customer` sat pending review.
    ///
    /// The last assertion is the one that pins the trade: the label stops
    /// being a working selector. It was never a model name, so nothing a user
    /// would type is lost — but it IS a behaviour change, so it is asserted
    /// rather than left to be discovered.
    #[test]
    fn a_plan_level_decision_is_found_by_its_models_not_by_its_label() {
        use rocky_core::config::{PolicyCapability, PolicyEffect, PolicyPrincipal};

        let label = "backfill: 2 model(s)";
        let plan_level = PolicyDecisionRecord {
            approval: None,
            seq: 0,
            keys_recorded: false,
            fail_closed: false,
            models: vec!["dim_customer".to_string(), "fct_orders".to_string()],
            timestamp: Utc::now(),
            plan_id: "planBF".to_string(),
            principal: PolicyPrincipal::Agent,
            capability: PolicyCapability::Backfill,
            model: label.to_string(),
            effect: PolicyEffect::RequireReview,
            rule_id: None,
            reason: "backfill plan awaits review".to_string(),
            verify_after: Vec::new(),
            auto_apply: None,
            principal_ref: None,
        };
        let decisions = vec![plan_level];

        for wanted in ["dim_customer", "fct_orders"] {
            let link = build_decisions_link(AuditSubjectKind::Model, wanted, &decisions);
            assert_eq!(
                link.total, 1,
                "auditing '{wanted}' must reach the backfill that touches it"
            );
            assert_eq!(link.availability, SectionAvailability::Available);
        }

        // A model the plan does not touch still misses.
        let miss = build_decisions_link(AuditSubjectKind::Model, "agg_daily", &decisions);
        assert_eq!(miss.total, 0);

        // The label still matches. `engine/ui/src/governor/AuditScreen.tsx`
        // renders `<CustodyLink subject={entry.model} />`, so the label IS a
        // live selector on a link the UI generates. Making the models set
        // exclusive would have turned that link into "no policy decisions
        // recorded for this subject" — a regression, not a tidy-up.
        let by_label = build_decisions_link(AuditSubjectKind::Model, label, &decisions);
        assert_eq!(
            by_label.total, 1,
            "the audit screen builds a custody link out of this exact string; \
             it must keep resolving"
        );
    }

    /// An ORDINARY decision row — the overwhelming majority — is unaffected:
    /// its `model` is the graph key and it carries no separate set, so it is
    /// still found by exactly the name it records.
    ///
    /// This is the regression half of the test above. `graph_keys()` falls
    /// back to `model` when the set is empty; drop that fallback and every
    /// ordinary `rocky audit --for <model>` returns nothing, which the
    /// plan-level test alone would not catch.
    #[test]
    fn an_ordinary_decision_is_still_found_by_its_model() {
        use rocky_core::config::{PolicyCapability, PolicyEffect, PolicyPrincipal};

        let decisions = vec![PolicyDecisionRecord {
            approval: None,
            seq: 0,
            keys_recorded: false,
            fail_closed: false,
            models: Vec::new(),
            timestamp: Utc::now(),
            plan_id: "planA".to_string(),
            principal: PolicyPrincipal::Human,
            capability: PolicyCapability::SchemaChangeAdditive,
            model: "dim_customer".to_string(),
            effect: PolicyEffect::Allow,
            rule_id: Some(0),
            reason: "allow by rule 0".to_string(),
            verify_after: Vec::new(),
            auto_apply: None,
            principal_ref: None,
        }];

        let link = build_decisions_link(AuditSubjectKind::Model, "dim_customer", &decisions);
        assert_eq!(link.total, 1);
        let miss = build_decisions_link(AuditSubjectKind::Model, "fct_orders", &decisions);
        assert_eq!(miss.total, 0);
    }

    /// A product's custody chain includes a plan-level escalation that touches
    /// its output model — driven through `compute_audit`, not through the
    /// accessor.
    ///
    /// `rocky audit --product <p>` scopes the ledger to the product's
    /// `output.model`. It compared that to `PolicyDecisionRecord::model`, which
    /// on a backfill / gc / restore row is a summary — so a gc plan proposing
    /// to delete the product's own output was **absent from the product's
    /// custody chain**, on the screen a governor reads to decide.
    ///
    /// An earlier version of this test called `graph_keys()` directly and
    /// proved nothing about the filter: restoring `d.model == scope.output_model`
    /// at the call site left it green. It now goes through `compute_audit`, so
    /// the production plumbing is what is under test.
    #[test]
    fn a_products_custody_chain_includes_a_plan_level_row_touching_its_output_model() {
        let dir = TempDir::new().unwrap();
        let root = dir.path();
        let state_path = root.join("state.redb");

        let plan_level = |plan_id: &str, models: Vec<&str>, label: &str| PolicyDecisionRecord {
            approval: None,
            seq: 0,
            keys_recorded: false,
            fail_closed: false,
            models: models.into_iter().map(str::to_string).collect(),
            timestamp: Utc.with_ymd_and_hms(2026, 9, 8, 0, 0, 1).unwrap(),
            plan_id: plan_id.to_string(),
            principal: PolicyPrincipal::Human,
            capability: PolicyCapability::Gc,
            model: label.to_string(),
            effect: PolicyEffect::RequireReview,
            rule_id: None,
            reason: "gc plan awaits review".to_string(),
            verify_after: Vec::new(),
            auto_apply: None,
            principal_ref: None,
        };

        {
            let store = StateStore::open(&state_path).unwrap();
            // An ordinary row about the output model — matched before and after.
            store
                .record_policy_decision(&decision(
                    1,
                    "plan-ordinary",
                    "revenue_daily",
                    PolicyEffect::Allow,
                ))
                .unwrap();
            // A gc plan that WOULD DELETE the product's output model. Its
            // `model` is a summary, so the old filter dropped it.
            store
                .record_policy_decision(&plan_level(
                    "plan-gc-hits",
                    vec!["revenue_daily", "staging_orders"],
                    "gc: 4 artifact(s) across 2 model(s)",
                ))
                .unwrap();
            // A gc plan touching only unrelated models — must STAY out.
            store
                .record_policy_decision(&plan_level(
                    "plan-gc-misses",
                    vec!["staging_orders"],
                    "gc: 1 artifact(s) across 1 model(s)",
                ))
                .unwrap();
        }

        fs::create_dir_all(root.join("products")).unwrap();
        fs::write(
            root.join("products/daily_revenue.toml"),
            SPEC_FIXTURE.replace("name   = \"revenue_daily\"", "name   = \"daily_revenue\""),
        )
        .unwrap();
        let scope = resolve_product_scope(root, "daily_revenue").unwrap();
        assert_eq!(scope.output_model, "revenue_daily");

        let scoped = compute_audit(&state_path, Some(scope), &AuditQuery::default()).unwrap();
        let plans: Vec<&str> = scoped
            .decisions
            .iter()
            .map(|d| d.plan_id.as_str())
            .collect();

        assert!(
            plans.contains(&"plan-gc-hits"),
            "a gc plan that would delete this product's output model belongs in \
             its custody chain; got {plans:?}"
        );
        assert!(
            plans.contains(&"plan-ordinary"),
            "the ordinary row must still match — the fix is additive, not a swap"
        );
        assert!(
            !plans.contains(&"plan-gc-misses"),
            "scoping must still exclude a plan that does not touch the product; \
             got {plans:?}"
        );
    }

    #[test]
    fn blast_radius_transitive_closure() {
        let dir = TempDir::new().unwrap();
        let models_dir = dir.path();
        // a -> b -> c, plus a -> d (fans out). c and d are leaves.
        write_model(models_dir, "a", "SELECT id FROM source.raw.t");
        write_model(models_dir, "b", "SELECT id FROM a");
        write_model(models_dir, "c", "SELECT id FROM b");
        write_model(models_dir, "d", "SELECT id FROM a");

        let config = CompilerConfig {
            models_dir: models_dir.to_path_buf(),
            ..Default::default()
        };
        let result = compile::compile(&config).unwrap();

        let (direct, transitive) = blast_radius_of(&result, "a").expect("a is in the graph");
        assert_eq!(direct, vec!["b".to_string(), "d".to_string()]);
        assert_eq!(
            transitive,
            vec!["b".to_string(), "c".to_string(), "d".to_string()]
        );
        // A leaf has an empty blast radius.
        let (ld, lt) = blast_radius_of(&result, "c").expect("c is in the graph");
        assert!(ld.is_empty() && lt.is_empty());
        // An unknown model is absent from the graph.
        assert!(blast_radius_of(&result, "nope").is_none());
    }

    /// The answer key's spec fixture: product `revenue_daily`, output model
    /// `revenue_daily`.
    const SPEC_FIXTURE: &str =
        include_str!("../../../rocky-core/src/product/testdata/revenue_daily.spec.toml");

    /// `compute_audit` lists the whole ledger oldest first, and under a
    /// product scope keeps only the rows about the product's output model,
    /// which is the spec's `output.model`, not its name.
    #[test]
    fn compute_audit_scopes_the_ledger_to_the_products_output_model() {
        let dir = TempDir::new().unwrap();
        let root = dir.path();
        let state_path = root.join("state.redb");
        {
            let store = StateStore::open(&state_path).unwrap();
            for (secs, plan, model, effect) in [
                (1, "plan-a", "revenue_daily", PolicyEffect::Allow),
                (2, "plan-b", "orders", PolicyEffect::Deny),
                (3, "plan-c", "revenue_daily", PolicyEffect::RequireReview),
            ] {
                store
                    .record_policy_decision(&decision(secs, plan, model, effect))
                    .unwrap();
            }
        }
        let plan_ids = |out: &AuditOutput| -> Vec<String> {
            out.decisions.iter().map(|d| d.plan_id.clone()).collect()
        };

        let whole = compute_audit(&state_path, None, &AuditQuery::default()).unwrap();
        assert!(whole.product.is_none());
        assert_eq!(plan_ids(&whole), ["plan-a", "plan-b", "plan-c"]);

        // `daily_revenue` names `revenue_daily` as its output model.
        fs::create_dir_all(root.join("products")).unwrap();
        fs::write(
            root.join("products/daily_revenue.toml"),
            SPEC_FIXTURE.replace("name   = \"revenue_daily\"", "name   = \"daily_revenue\""),
        )
        .unwrap();
        let scope = resolve_product_scope(root, "daily_revenue").unwrap();
        assert_eq!(
            scope,
            AuditProductScope {
                name: "daily_revenue".to_string(),
                output_model: "revenue_daily".to_string(),
            }
        );
        let scoped =
            compute_audit(&state_path, Some(scope.clone()), &AuditQuery::default()).unwrap();
        assert_eq!(scoped.product, Some(scope));
        assert_eq!(plan_ids(&scoped), ["plan-a", "plan-c"]);

        // No spec under the name, and a spec that declares another name:
        // the loader's own codes, which the route maps to 404 and 409.
        assert_eq!(
            resolve_product_scope(root, "nope").unwrap_err().code,
            "spec-file-missing"
        );
        fs::write(root.join("products/other.toml"), SPEC_FIXTURE).unwrap();
        assert_eq!(
            resolve_product_scope(root, "other").unwrap_err().code,
            "product-name-mismatch"
        );

        // An absent store is an empty ledger, scoped or not.
        let empty =
            compute_audit(&root.join("missing.redb"), None, &AuditQuery::default()).unwrap();
        assert!(empty.decisions.is_empty());
    }

    /// FIX: a selector that matches ledger plan_ids must resolve as a Plan
    /// subject even when the plan file is gone (housekeeping, shared state
    /// store) or the id is a decision-only custody key (`freeze:…`,
    /// `draft:…`, `autoapply:…` — never 64-hex, never on disk). Pre-fix these
    /// fell through to the Model join, matched nothing, and the drill-down
    /// claimed nothing in the ledger referenced the subject.
    #[test]
    fn audit_for_resolves_ledger_plan_ids_without_a_plan_file() {
        let dir = TempDir::new().unwrap();
        let root = dir.path();
        let models_dir = root.join("models");
        fs::create_dir_all(&models_dir).unwrap();
        let state_path = root.join("state.redb");
        {
            let store = rocky_core::state::StateStore::open(&state_path).unwrap();
            store
                .record_policy_decision(&decision(1, "freeze:global", "*", PolicyEffect::Deny))
                .unwrap();
        }

        let out = compute_audit_for(
            root,
            &root.join("rocky.toml"),
            &state_path,
            &models_dir,
            "freeze:global",
        )
        .unwrap();

        assert_eq!(out.subject_kind, AuditSubjectKind::Plan);
        assert!(out.resolved, "a ledger-only plan id must resolve: {out:?}");
        assert_eq!(out.decisions.total, 1);
        assert_eq!(out.decisions.entries[0].plan_id, "freeze:global");
    }

    /// #2003: `product:<name>` resolves through the spec's output model — the
    /// join `--product` uses — instead of falling through to an empty,
    /// unresolved model chain. The product loop files its rows under
    /// `draft:<model>` plan ids; none of them names the product.
    #[test]
    fn audit_for_resolves_a_product_subject_through_its_output_model() {
        let dir = TempDir::new().unwrap();
        let root = dir.path();
        let models_dir = root.join("models");
        fs::create_dir_all(&models_dir).unwrap();
        let state_path = root.join("state.redb");
        {
            let store = rocky_core::state::StateStore::open(&state_path).unwrap();
            for (seq, model) in [(1, "revenue_daily"), (2, "revenue_daily"), (3, "other")] {
                store
                    .record_policy_decision(&decision(
                        seq,
                        &format!("draft:{model}"),
                        model,
                        PolicyEffect::Allow,
                    ))
                    .unwrap();
            }
        }
        fs::create_dir_all(root.join("products")).unwrap();
        fs::write(
            root.join("products/daily_revenue.toml"),
            SPEC_FIXTURE.replace("name   = \"revenue_daily\"", "name   = \"daily_revenue\""),
        )
        .unwrap();

        let out = compute_audit_for(
            root,
            &root.join("rocky.toml"),
            &state_path,
            &models_dir,
            "product:daily_revenue",
        )
        .unwrap();

        assert_eq!(out.subject_kind, AuditSubjectKind::Product);
        assert!(out.resolved, "a product with a spec must resolve: {out:?}");
        assert_eq!(out.subject, "product:daily_revenue");
        assert_eq!(out.decisions.total, 2, "{:?}", out.decisions);
        assert!(
            out.decisions
                .entries
                .iter()
                .all(|e| e.plan_id == "draft:revenue_daily")
        );
        assert_eq!(out.plan.plan_id.as_deref(), Some("draft:revenue_daily"));
    }

    /// #2003: a `product:` subject with no spec, or a name that is not a bare
    /// identifier, is the unresolved model chain it always was. The traversal
    /// case must not open the file it names: `x.toml` beside `products/` is
    /// not TOML, so reading it would be an error, not an `Ok`.
    #[test]
    fn audit_for_product_subject_without_a_loadable_name_stays_an_unresolved_model() {
        let dir = TempDir::new().unwrap();
        let root = dir.path();
        fs::create_dir_all(root.join("products")).unwrap();
        fs::write(root.join("x.toml"), "not = [toml").unwrap();
        for subject in ["product:nope", "product:../x", "product:", "product:a/b"] {
            let out = compute_audit_for(
                root,
                &root.join("rocky.toml"),
                &root.join("state.redb"),
                &root.join("models"),
                subject,
            )
            .unwrap_or_else(|e| panic!("{subject}: {e:#}"));
            assert_eq!(out.subject_kind, AuditSubjectKind::Model, "{subject}");
            assert!(!out.resolved, "{subject}");
        }
    }

    /// #2003: a spec that exists but does not load is refused with the typed
    /// loader rejection, so callers can answer it as a spec problem.
    #[test]
    fn audit_for_refuses_a_product_subject_whose_spec_does_not_load() {
        let dir = TempDir::new().unwrap();
        let root = dir.path();
        fs::create_dir_all(root.join("products")).unwrap();
        fs::write(root.join("products/broken.toml"), "not = [toml").unwrap();
        let err = compute_audit_for(
            root,
            &root.join("rocky.toml"),
            &root.join("state.redb"),
            &root.join("models"),
            "product:broken",
        )
        .expect_err("an invalid spec must not resolve");
        let reject = err
            .downcast_ref::<rocky_core::product::spec::SpecRejected>()
            .unwrap_or_else(|| panic!("not a typed spec rejection: {err:#}"));
        assert_ne!(reject.code, SPEC_FILE_MISSING);
    }

    #[test]
    fn audit_for_propagates_run_history_read_failure() {
        let dir = TempDir::new().unwrap();
        let root = dir.path();
        let state_path = root.join("state.redb");
        {
            let store = StateStore::open(&state_path).unwrap();
            store.insert_corrupt_run_history_row("run-corrupt").unwrap();
        }

        let err = compute_audit_for(
            root,
            &root.join("rocky.toml"),
            &state_path,
            &root.join("models"),
            "run-corrupt",
        )
        .expect_err("a corrupt run-history row must fail the custody chain");

        assert!(
            format!("{err:#}").contains("failed to read run history"),
            "unexpected error: {err:#}"
        );
    }

    #[test]
    fn decisions_link_scopes_by_model_for_a_model_subject() {
        let decisions = vec![
            decision(1, "planA", "fct_orders", PolicyEffect::Deny),
            decision(2, "planB", "dim_customer", PolicyEffect::Allow),
            decision(3, "planC", "fct_orders", PolicyEffect::RequireReview),
        ];
        let link = build_decisions_link(AuditSubjectKind::Model, "fct_orders", &decisions);
        assert_eq!(link.availability, SectionAvailability::Available);
        assert_eq!(link.total, 2);
        // Newest first.
        assert_eq!(link.entries[0].plan_id, "planC");
        assert_eq!(link.entries[1].plan_id, "planA");
    }

    #[test]
    fn decisions_link_scopes_by_plan_for_a_plan_subject() {
        let decisions = vec![
            decision(1, "planA", "fct_orders", PolicyEffect::Deny),
            decision(2, "planA", "dim_customer", PolicyEffect::Allow),
            decision(3, "planB", "raw_events", PolicyEffect::Allow),
        ];
        let link = build_decisions_link(AuditSubjectKind::Plan, "planA", &decisions);
        assert_eq!(link.total, 2);
        assert!(link.entries.iter().all(|e| e.plan_id == "planA"));
    }

    #[test]
    fn decisions_link_for_a_run_is_unavailable_not_fabricated() {
        let decisions = vec![decision(1, "planA", "fct_orders", PolicyEffect::Deny)];
        let link = build_decisions_link(AuditSubjectKind::Run, "run-123", &decisions);
        assert_eq!(link.availability, SectionAvailability::Unavailable);
        assert!(link.entries.is_empty());
        assert!(link.note.unwrap().contains("not keyed"));
    }

    #[test]
    fn decisions_link_no_match_is_no_data() {
        let decisions = vec![decision(1, "planA", "fct_orders", PolicyEffect::Deny)];
        let link = build_decisions_link(AuditSubjectKind::Model, "unseen", &decisions);
        assert_eq!(link.availability, SectionAvailability::NoData);
        assert_eq!(link.total, 0);
    }

    /// A verification custody row: the shape `run_verify_after` (two-step
    /// apply) and the drift auto-apply path persist — non-empty
    /// `verify_after`, effect = the aggregate verdict.
    fn verify_row(
        secs: u32,
        plan_id: &str,
        effect: PolicyEffect,
        checks: &[&str],
        reason: &str,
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
            capability: PolicyCapability::Apply,
            model: "*".to_string(),
            effect,
            rule_id: None,
            reason: reason.to_string(),
            verify_after: checks.iter().map(ToString::to_string).collect(),
            auto_apply: None,
            principal_ref: None,
        }
    }

    fn plan_link_naming(plan_id: Option<&str>) -> AuditChainPlan {
        AuditChainPlan {
            availability: SectionAvailability::Available,
            note: None,
            plan_id: plan_id.map(str::to_string),
            principal: None,
            kind: None,
            diff_available: true,
            changes: Vec::new(),
        }
    }

    #[test]
    fn verify_link_renders_persisted_rows_for_a_plan_subject() {
        let decisions = vec![
            // Plain evaluation row — not a verification outcome.
            decision(1, "planA", "fct_orders", PolicyEffect::RequireReview),
            verify_row(
                2,
                "planA",
                PolicyEffect::Allow,
                &["row_count", "not_null"],
                "verify_after passed: [row_count, not_null]",
            ),
            verify_row(
                3,
                "planA",
                PolicyEffect::Deny,
                &["row_count"],
                "verify_after FAILED: row_count (failed).",
            ),
            // Another plan's verification — out of scope.
            verify_row(4, "planB", PolicyEffect::Allow, &["freshness"], "ok"),
        ];
        let link = build_verify_link(
            AuditSubjectKind::Plan,
            "planA",
            &plan_link_naming(Some("planA")),
            &decisions,
        );
        assert_eq!(link.availability, SectionAvailability::Available);
        assert_eq!(link.total, 2);
        // Newest first: the failed verification (secs=3) leads.
        assert!(!link.entries[0].passed);
        assert!(link.entries[0].reason.rendered().contains("FAILED"));
        assert_eq!(link.entries[0].checks, vec!["row_count".to_string()]);
        assert!(link.entries[1].passed);
        assert_eq!(link.entries[1].checks.len(), 2);
    }

    #[test]
    fn verify_link_for_a_model_joins_through_its_governing_plan() {
        let decisions = vec![
            decision(1, "planA", "fct_orders", PolicyEffect::Allow),
            // The verification row carries model "*" — it is reachable from the
            // model subject only through the governing plan id.
            verify_row(
                2,
                "planA",
                PolicyEffect::Allow,
                &["row_count"],
                "verify_after passed: [row_count]",
            ),
        ];
        let link = build_verify_link(
            AuditSubjectKind::Model,
            "fct_orders",
            &plan_link_naming(Some("planA")),
            &decisions,
        );
        assert_eq!(link.availability, SectionAvailability::Available);
        assert_eq!(link.total, 1);
        assert!(link.entries[0].passed);

        // No governing plan resolved → honest unavailable, not fabricated.
        let none = build_verify_link(
            AuditSubjectKind::Model,
            "fct_orders",
            &plan_link_naming(None),
            &decisions,
        );
        assert_eq!(none.availability, SectionAvailability::Unavailable);
        assert!(none.entries.is_empty());
    }

    #[test]
    fn verify_link_for_a_run_joins_the_auto_apply_custody_rows() {
        let decisions = vec![verify_row(
            1,
            "autoapply-verify:run-42",
            PolicyEffect::Deny,
            &["row_count"],
            "verify_after FAILED: row_count (failed). No rollback substrate available.",
        )];
        let link = build_verify_link(
            AuditSubjectKind::Run,
            "run-42",
            &plan_link_naming(None),
            &decisions,
        );
        assert_eq!(link.availability, SectionAvailability::Available);
        assert_eq!(link.total, 1);
        assert!(!link.entries[0].passed);
        assert_eq!(link.entries[0].plan_id, "autoapply-verify:run-42");
    }

    #[test]
    fn verify_link_without_rows_stays_honestly_not_recorded() {
        let decisions = vec![decision(1, "planA", "fct_orders", PolicyEffect::Allow)];
        let link = build_verify_link(
            AuditSubjectKind::Plan,
            "planA",
            &plan_link_naming(Some("planA")),
            &decisions,
        );
        assert_eq!(link.availability, SectionAvailability::NoData);
        assert_eq!(link.total, 0);
        assert!(link.entries.is_empty());
        assert!(link.note.unwrap().contains("no post-apply verification"));
    }

    #[test]
    fn blast_radius_link_with_no_subject_models_is_no_data() {
        let link = build_blast_radius_link(
            Path::new("rocky.toml"),
            Path::new(".rocky/state.redb"),
            Path::new("models"),
            &[],
        );
        assert_eq!(link.availability, SectionAvailability::NoData);
        assert_eq!(link.total, 0);
    }

    // ---------- scorecard ----------

    /// Full-control decision builder: principal, rule, effect, model, and a
    /// second offset in a fixed day so timestamps order deterministically.
    /// **The legacy matrix (#1921).** Every kind the ledger holds, classified.
    ///
    /// The two that matter most are the last two: a governed auto-apply row is
    /// a GENUINE evaluation that happens to carry custody detail, and removing
    /// it from the rates would be the same defect in the opposite direction.
    /// #1919: a ledger row written before the fix holds resolved values.
    /// `rocky audit` renders them through the registry on the way out, both
    /// in the decision list and in the custody chain's verify entries.
    #[test]
    fn audit_prints_a_resolved_value_in_an_old_ledger_row_as_its_placeholder() {
        const SECRET: &str = "rocky_1919_audit_check_5a5a5a";
        rocky_core::secret_registry::register_substitution("ROCKY_T1919_AUDIT", SECRET);
        let mut row = sc_decision(
            1,
            "plan-a",
            SECRET,
            PolicyPrincipal::Agent,
            Some(0),
            PolicyEffect::Deny,
        );
        row.verify_after = vec![SECRET.to_string()];
        row.reason = format!("verify_after FAILED: {SECRET} (absent — did not run)");

        let entry = serde_json::to_string(&to_decision_entry(row.clone())).unwrap();
        let plan_link = AuditChainPlan {
            availability: SectionAvailability::Unavailable,
            note: None,
            plan_id: None,
            principal: None,
            kind: None,
            diff_available: false,
            changes: Vec::new(),
        };
        let link = build_verify_link(
            AuditSubjectKind::Plan,
            "plan-a",
            &plan_link,
            std::slice::from_ref(&row),
        );
        assert_eq!(link.entries.len(), 1, "PRECONDITION: the row joined");
        let verify = serde_json::to_string(&link).unwrap();
        for printed in [entry, verify] {
            assert!(!printed.contains(SECRET), "leaked: {printed}");
            assert!(printed.contains("${ROCKY_T1919_AUDIT}"), "{printed}");
        }
    }

    #[test]
    fn every_ledger_row_kind_is_classified() {
        use rocky_core::state::DecisionKind;

        let evaluation = sc_decision(
            1,
            "plan-a",
            "orders",
            PolicyPrincipal::Agent,
            Some(0),
            PolicyEffect::Allow,
        );
        assert_eq!(evaluation.kind(), DecisionKind::Evaluation);

        let mut verification = evaluation.clone();
        verification.verify_after = vec!["row_count".to_string()];
        assert_eq!(verification.kind(), DecisionKind::VerifyAfterCustody);

        let mut freeze = evaluation.clone();
        freeze.plan_id = format!(
            "{}agent:2026-09-13T00:00:00Z",
            rocky_core::policy::FREEZE_PLAN_PREFIX
        );
        freeze.effect = PolicyEffect::Deny;
        assert_eq!(freeze.kind(), DecisionKind::Freeze);

        let mut unfreeze = evaluation.clone();
        unfreeze.plan_id = format!(
            "{}agent:2026-09-13T00:00:00Z",
            rocky_core::policy::UNFREEZE_PLAN_PREFIX
        );
        assert_eq!(unfreeze.kind(), DecisionKind::Unfreeze);

        // A plain governed auto-apply row: custody payload, still an evaluation.
        let mut auto_apply_eval = evaluation.clone();
        auto_apply_eval.auto_apply = Some(rocky_core::state::AutoApplyCustody {
            drift_summary: "1 column added".to_string(),
            classification: "additive".to_string(),
            applied: true,
            revert_pointer: None,
        });
        assert_eq!(
            auto_apply_eval.kind(),
            DecisionKind::Evaluation,
            "auto_apply is an orthogonal payload, not a kind — classifying it as \
             custody would take real evaluations out of the rates"
        );

        // Its LATER verification row carries both fields; verify_after wins.
        let mut auto_apply_verification = auto_apply_eval.clone();
        auto_apply_verification.verify_after = vec!["row_count".to_string()];
        assert_eq!(
            auto_apply_verification.kind(),
            DecisionKind::VerifyAfterCustody
        );

        // C2-P0: a `rocky review --approve` row.
        assert_eq!(approval_row(3, "plan-a").kind(), DecisionKind::Approval);
    }

    fn approval_row(secs: u32, plan_id: &str) -> PolicyDecisionRecord {
        let mut row = sc_decision(
            secs,
            plan_id,
            "approval: run plan",
            PolicyPrincipal::Human,
            None,
            PolicyEffect::Allow,
        );
        row.keys_recorded = true;
        row.models = vec!["orders".to_string()];
        row.principal_ref = Some(rocky_core::config::PrincipalRef::unnamed());
        row.approval = Some(rocky_core::state::ApprovalCustody {
            channel: Some(rocky_core::state::SessionSource::HttpApi),
            base_ref: "HEAD".to_string(),
            breaking_change_count: 1,
        });
        row
    }

    /// C2-P0 test 9. An approval row is an `allow` that no rate counts and no
    /// gate reads: the scorecard total and allow count, the autonomy budget
    /// and the active freezes are the same with it present. Mutation: drop
    /// the `approval` arm from `DecisionKind` and the scorecard counts it.
    #[test]
    fn an_approval_row_is_not_counted_and_moves_no_gate() {
        let evaluation = sc_decision(
            1,
            "plan-a",
            "orders",
            PolicyPrincipal::Agent,
            Some(0),
            PolicyEffect::RequireReview,
        );
        let mut failed_check = sc_decision(
            2,
            "plan-a",
            "orders",
            PolicyPrincipal::Agent,
            None,
            PolicyEffect::Deny,
        );
        failed_check.verify_after = vec!["row_count".to_string()];
        let without = vec![evaluation, failed_check];
        let mut with = without.clone();
        with.push(approval_row(3, "plan-a"));

        let before = build_scorecard(ScorecardDimension::Principal, "all", None, &without);
        let after = build_scorecard(ScorecardDimension::Principal, "all", None, &with);
        assert_eq!(after.total_decisions, before.total_decisions);
        assert_eq!(after.total_decisions, 1);
        assert_eq!(
            after.groups.iter().map(|g| g.allow).sum::<u64>(),
            0,
            "the approval is not a policy allow"
        );

        let now = Utc.with_ymd_and_hms(2026, 7, 8, 0, 0, 0).unwrap();
        let window = chrono::Duration::days(7);
        assert_eq!(
            rocky_core::policy::budget_failures_in_window(&with, 0, window, now),
            rocky_core::policy::budget_failures_in_window(&without, 0, window, now),
        );
        assert!(rocky_core::policy::active_freezes(&with).is_empty());
    }

    /// C2-P0 test 10, the entry shape: kind, approver id and channel.
    #[test]
    fn an_approval_entry_names_its_kind_id_and_channel() {
        let entry = to_decision_entry(approval_row(3, "plan-a"));
        assert_eq!(entry.kind, BriefDecisionKind::Approval);
        assert_eq!(entry.principal_id.as_deref(), Some("unnamed"));
        assert_eq!(
            entry.approval_channel,
            Some(rocky_core::state::SessionSource::HttpApi)
        );
        assert_eq!(verdict_label(&entry), "approval (http_api) [effect allow]");

        let evaluation = to_decision_entry(sc_decision(
            1,
            "plan-a",
            "orders",
            PolicyPrincipal::Agent,
            Some(0),
            PolicyEffect::Allow,
        ));
        assert_eq!(evaluation.kind, BriefDecisionKind::Evaluation);
        assert_eq!(evaluation.approval_channel, None);
        assert_eq!(verdict_label(&evaluation), "allow");
        let json = serde_json::to_value(&evaluation).unwrap();
        assert!(json.get("approval_channel").is_none());
        assert_eq!(json["kind"], "evaluation");
    }

    /// **The defect this closes.** A failed post-apply check must not move the
    /// acceptance rate of a policy that denied nothing.
    ///
    /// Before: total=2, allow=1, acceptance=0.50. The verification row was
    /// counted as a policy evaluation AND in its own aggregate.
    #[test]
    fn a_failed_verification_does_not_move_the_acceptance_rate() {
        let evaluation = sc_decision(
            1,
            "plan-a",
            "orders",
            PolicyPrincipal::Agent,
            Some(0),
            PolicyEffect::Allow,
        );
        let mut verification = sc_decision(
            2,
            "plan-a",
            "orders",
            PolicyPrincipal::Agent,
            Some(0),
            PolicyEffect::Deny,
        );
        verification.verify_after = vec!["row_count".to_string()];

        let out = build_scorecard(
            ScorecardDimension::Principal,
            "all",
            None,
            &[evaluation, verification],
        );

        assert_eq!(out.total_decisions, 1, "one policy evaluation was recorded");
        let g = &out.groups[0];
        assert_eq!(g.total, 1);
        assert_eq!(g.allow, 1);
        assert!(
            (g.acceptance_rate - 1.0).abs() < f64::EPSILON,
            "policy allowed 1 of 1"
        );

        // The verification still has its OWN aggregate — excluded from the
        // rates, not discarded.
        let va = out
            .verify_after
            .expect("the verification row is still reported");
        assert_eq!((va.total, va.passed), (1, 0));
    }

    /// An administrative freeze must not raise the reported denial rate, and an
    /// unfreeze must not raise acceptance. One `rocky policy freeze --all`
    /// writes one row per principal, so this is two Deny rows from one command.
    #[test]
    fn freezing_a_scope_does_not_move_the_policy_rates() {
        let evaluation = sc_decision(
            1,
            "plan-a",
            "orders",
            PolicyPrincipal::Agent,
            Some(0),
            PolicyEffect::Allow,
        );

        let mut freeze = sc_decision(
            2,
            "x",
            "orders",
            PolicyPrincipal::Agent,
            None,
            PolicyEffect::Deny,
        );
        freeze.plan_id = format!(
            "{}agent:2026-09-13T00:00:00Z",
            rocky_core::policy::FREEZE_PLAN_PREFIX
        );
        let mut unfreeze = sc_decision(
            3,
            "y",
            "orders",
            PolicyPrincipal::Agent,
            None,
            PolicyEffect::Allow,
        );
        unfreeze.plan_id = format!(
            "{}agent:2026-09-13T00:00:01Z",
            rocky_core::policy::UNFREEZE_PLAN_PREFIX
        );

        let out = build_scorecard(
            ScorecardDimension::Principal,
            "all",
            None,
            &[evaluation, freeze, unfreeze],
        );

        assert_eq!(out.total_decisions, 1, "freezes are not policy decisions");
        let g = &out.groups[0];
        assert_eq!((g.total, g.allow, g.deny), (1, 1, 0));
        assert!(
            (g.denial_rate - 0.0).abs() < f64::EPSILON,
            "a freeze must not read as a denial"
        );
    }

    /// A window holding nothing but administrative rows reports no decisions,
    /// which is the true answer for a POLICY scorecard rather than a zero rate
    /// computed over events that evaluated nothing.
    #[test]
    fn a_window_of_only_freezes_reports_no_policy_decisions() {
        let mut freeze = sc_decision(
            1,
            "x",
            "orders",
            PolicyPrincipal::Agent,
            None,
            PolicyEffect::Deny,
        );
        freeze.plan_id = format!(
            "{}agent:2026-09-13T00:00:00Z",
            rocky_core::policy::FREEZE_PLAN_PREFIX
        );

        let out = build_scorecard(ScorecardDimension::Principal, "all", None, &[freeze]);

        assert_eq!(out.total_decisions, 0);
        assert!(out.groups.is_empty());
    }

    /// The exclusion is reported, not silent. A reader comparing `rocky audit`
    /// against the scorecard must be able to account for the difference —
    /// `plan_id` reveals a freeze, but nothing on an audit entry reveals a
    /// verification custody row.
    #[test]
    fn the_scorecard_says_how_many_rows_it_excluded() {
        let evaluation = sc_decision(
            1,
            "plan-a",
            "orders",
            PolicyPrincipal::Agent,
            Some(0),
            PolicyEffect::Allow,
        );
        let mut verification = sc_decision(
            2,
            "plan-a",
            "orders",
            PolicyPrincipal::Agent,
            Some(0),
            PolicyEffect::Deny,
        );
        verification.verify_after = vec!["row_count".to_string()];

        let out = build_scorecard(
            ScorecardDimension::Principal,
            "all",
            None,
            &[evaluation.clone(), verification],
        );
        let note = out.note.expect("an exclusion must be reported");
        assert!(note.contains('1'), "{note}");
        assert!(note.contains("not policy evaluations"), "{note}");

        // No exclusions, no note: the field stays quiet when there is nothing
        // to reconcile.
        let clean = build_scorecard(ScorecardDimension::Principal, "all", None, &[evaluation]);
        assert!(clean.note.is_none());
    }

    fn sc_decision(
        secs: u32,
        plan_id: &str,
        model: &str,
        principal: PolicyPrincipal,
        rule_id: Option<usize>,
        effect: PolicyEffect,
    ) -> PolicyDecisionRecord {
        PolicyDecisionRecord {
            approval: None,
            seq: 0,
            keys_recorded: false,
            fail_closed: false,
            models: Vec::new(),
            timestamp: Utc.with_ymd_and_hms(2026, 7, 7, 0, 0, secs).unwrap(),
            plan_id: plan_id.to_string(),
            principal,
            capability: PolicyCapability::Apply,
            model: model.to_string(),
            effect,
            rule_id,
            reason: "test".to_string(),
            verify_after: Vec::new(),
            auto_apply: None,
            principal_ref: None,
        }
    }

    /// The seed used by the hand-computed-truth tests below. Ten decisions:
    ///
    /// agent: 3 allow, 2 require_review, 2 deny  (7 total)
    /// human: 3 allow                            (3 total)
    ///
    /// by rule: rule 0 → 4 (agent), rule 1 → 3 (agent), default posture →
    /// 3 (human, rule_id None).
    fn seed() -> Vec<PolicyDecisionRecord> {
        use PolicyEffect::{Allow, Deny, RequireReview};
        use PolicyPrincipal::{Agent, Human};
        vec![
            sc_decision(1, "p1", "bronze_a", Agent, Some(0), Allow),
            sc_decision(2, "p1", "bronze_b", Agent, Some(0), Allow),
            sc_decision(3, "p2", "silver_a", Agent, Some(0), RequireReview),
            sc_decision(4, "p2", "silver_b", Agent, Some(0), Deny),
            sc_decision(5, "p3", "bronze_a", Agent, Some(1), Allow),
            sc_decision(6, "p3", "silver_a", Agent, Some(1), RequireReview),
            sc_decision(7, "p3", "gold_a", Agent, Some(1), Deny),
            sc_decision(8, "p4", "bronze_a", Human, None, Allow),
            sc_decision(9, "p4", "silver_a", Human, None, Allow),
            sc_decision(10, "p5", "gold_a", Human, None, Allow),
        ]
    }

    fn group<'a>(out: &'a AuditScorecardOutput, key: &str) -> &'a ScorecardGroup {
        out.groups
            .iter()
            .find(|g| g.key == key)
            .unwrap_or_else(|| panic!("group '{key}' not found in {:?}", out.groups))
    }

    #[test]
    fn scorecard_by_principal_matches_hand_computed_truth() {
        let out = build_scorecard(ScorecardDimension::Principal, "all", None, &seed());
        assert_eq!(out.availability, SectionAvailability::Available);
        assert_eq!(out.total_decisions, 10);
        assert_eq!(out.groups.len(), 2);

        let agent = group(&out, "agent");
        assert_eq!(
            (agent.total, agent.allow, agent.require_review, agent.deny),
            (7, 3, 2, 2)
        );
        assert!((agent.acceptance_rate - 3.0 / 7.0).abs() < 1e-9);
        assert!((agent.denial_rate - 2.0 / 7.0).abs() < 1e-9);
        assert!((agent.review_rate - 2.0 / 7.0).abs() < 1e-9);
        // The three rates partition the group.
        assert!((agent.acceptance_rate + agent.review_rate + agent.denial_rate - 1.0).abs() < 1e-9);

        let human = group(&out, "human");
        assert_eq!(
            (human.total, human.allow, human.require_review, human.deny),
            (3, 3, 0, 0)
        );
        assert!((human.acceptance_rate - 1.0).abs() < 1e-9);
        assert_eq!(human.denial_rate, 0.0);
    }

    #[test]
    fn scorecard_by_rule_groups_by_rule_id_and_default_posture() {
        let out = build_scorecard(ScorecardDimension::Rule, "all", None, &seed());
        assert_eq!(out.groups.len(), 3);

        let r0 = group(&out, "rule 0");
        assert_eq!(
            (r0.total, r0.allow, r0.require_review, r0.deny),
            (4, 2, 1, 1)
        );

        let r1 = group(&out, "rule 1");
        assert_eq!(
            (r1.total, r1.allow, r1.require_review, r1.deny),
            (3, 1, 1, 1)
        );

        // rule_id None renders as the default posture, not a fabricated index.
        let default = group(&out, "default posture");
        assert_eq!((default.total, default.allow), (3, 3));
    }

    #[test]
    fn scorecard_by_scope_groups_by_model() {
        let out = build_scorecard(ScorecardDimension::Scope, "all", None, &seed());
        // bronze_a = secs 1, 5, 8 → 3 rows, all allow.
        let bronze_a = group(&out, "bronze_a");
        assert_eq!((bronze_a.total, bronze_a.allow), (3, 3));
        // silver_a = secs 3 (review), 6 (review), 9 (allow) → 3 rows.
        let silver_a = group(&out, "silver_a");
        assert_eq!(
            (silver_a.total, silver_a.allow, silver_a.require_review),
            (3, 1, 2)
        );
        // gold_a = secs 7 (deny), 10 (allow).
        let gold_a = group(&out, "gold_a");
        assert_eq!((gold_a.total, gold_a.allow, gold_a.deny), (2, 1, 1));
    }

    #[test]
    fn scorecard_groups_ranked_by_total_desc() {
        let out = build_scorecard(ScorecardDimension::Principal, "all", None, &seed());
        // agent (7) outranks human (3).
        assert_eq!(out.groups[0].key, "agent");
        assert_eq!(out.groups[1].key, "human");
    }

    #[test]
    fn scorecard_decision_refs_are_complete_and_newest_first() {
        let out = build_scorecard(ScorecardDimension::Principal, "all", None, &seed());
        let agent = group(&out, "agent");
        // One ref per decision — a governor can recount from these.
        assert_eq!(agent.decision_refs.len() as u64, agent.total);
        // Newest first: the agent's newest decision is at secs=7 (p3/gold_a).
        assert!(agent.decision_refs[0].contains("|p3|gold_a"));
        // Every ref is a full ledger key (timestamp|plan_id|model).
        for r in &agent.decision_refs {
            assert_eq!(r.matches('|').count(), 2, "ref not a full ledger key: {r}");
        }
    }

    #[test]
    fn scorecard_window_excludes_out_of_window_decisions() {
        // A lower bound at secs=5 keeps only decisions 5..=10 (6 rows).
        let lo = Utc.with_ymd_and_hms(2026, 7, 7, 0, 0, 5).unwrap();
        let out = build_scorecard(
            ScorecardDimension::Principal,
            "5s-cutoff",
            Some(lo),
            &seed(),
        );
        assert_eq!(out.total_decisions, 6);
        // agent within window: secs 5 (allow), 6 (review), 7 (deny) → 3.
        let agent = group(&out, "agent");
        assert_eq!(
            (agent.total, agent.allow, agent.require_review, agent.deny),
            (3, 1, 1, 1)
        );
        // human within window: secs 8, 9, 10 → 3 allow.
        assert_eq!(group(&out, "human").total, 3);
    }

    #[test]
    fn scorecard_empty_ledger_is_no_data_not_unavailable() {
        let out = build_scorecard(ScorecardDimension::Principal, "all", None, &[]);
        assert_eq!(out.availability, SectionAvailability::NoData);
        assert_eq!(out.total_decisions, 0);
        assert!(out.groups.is_empty());
        // The honesty footer is present even with no data.
        assert_eq!(out.unavailable_metrics.len(), 3);
    }

    #[test]
    fn scorecard_unavailable_metrics_include_verify_only_when_no_rows_exist() {
        // The seed carries no verification custody rows → the pass rate is
        // honestly declared uncomputable, alongside the never-persisted two.
        let out = build_scorecard(ScorecardDimension::Principal, "all", None, &seed());
        assert!(out.verify_after.is_none());
        let names: Vec<&str> = out
            .unavailable_metrics
            .iter()
            .map(|m| m.metric.as_str())
            .collect();
        assert_eq!(
            names,
            vec!["verify_after_pass_rate", "reverts", "escalation_latency"]
        );
        // None is faked into a number — all render unavailable with a reason.
        for m in &out.unavailable_metrics {
            assert_eq!(m.availability, SectionAvailability::Unavailable);
            assert!(!m.note.is_empty());
        }
    }

    #[test]
    fn scorecard_computes_verify_after_pass_rate_from_custody_rows() {
        let mut decisions = seed();
        decisions.push(verify_row(
            11,
            "p6",
            PolicyEffect::Allow,
            &["row_count"],
            "verify_after passed: [row_count]",
        ));
        decisions.push(verify_row(
            12,
            "p6",
            PolicyEffect::Allow,
            &["not_null"],
            "verify_after passed: [not_null]",
        ));
        decisions.push(verify_row(
            13,
            "p7",
            PolicyEffect::Deny,
            &["row_count"],
            "verify_after FAILED: row_count (failed).",
        ));

        let out = build_scorecard(ScorecardDimension::Principal, "all", None, &decisions);
        let v = out.verify_after.expect("verify rows exist in the window");
        assert_eq!((v.total, v.passed, v.failed), (3, 2, 1));
        assert!((v.pass_rate - 2.0 / 3.0).abs() < 1e-9);
        // The pass rate is computed, so it is no longer declared unavailable.
        assert!(
            out.unavailable_metrics
                .iter()
                .all(|m| m.metric != "verify_after_pass_rate")
        );

        // Windowing applies to the verification rows too: a cutoff past them
        // degrades back to the honest declaration.
        let lo = Utc.with_ymd_and_hms(2026, 7, 7, 0, 0, 14).unwrap();
        let windowed = build_scorecard(
            ScorecardDimension::Principal,
            "cutoff",
            Some(lo),
            &decisions,
        );
        assert!(windowed.verify_after.is_none());
        assert!(
            windowed
                .unavailable_metrics
                .iter()
                .any(|m| m.metric == "verify_after_pass_rate")
        );
    }

    #[test]
    fn parse_window_accepts_all_and_durations_and_rejects_garbage() {
        let now = Utc.with_ymd_and_hms(2026, 7, 8, 12, 0, 0).unwrap();
        assert_eq!(parse_window(None, now).unwrap(), None);
        assert_eq!(parse_window(Some("all"), now).unwrap(), None);
        assert_eq!(parse_window(Some("ALL"), now).unwrap(), None);
        assert_eq!(
            parse_window(Some("30d"), now).unwrap(),
            Some(now - Duration::days(30))
        );
        assert_eq!(
            parse_window(Some("24h"), now).unwrap(),
            Some(now - Duration::hours(24))
        );
        // Malformed values are usage errors, not silently-defaulted windows.
        assert!(parse_window(Some("30"), now).is_err());
        assert!(parse_window(Some("d"), now).is_err());
        assert!(parse_window(Some("30w"), now).is_err());
        assert!(parse_window(Some("-5d"), now).is_err());
        assert!(parse_window(Some("thirtyd"), now).is_err());
        // i64-parseable but out-of-range magnitudes must degrade to the usage
        // error, never panic on TimeDelta / DateTime overflow (a fat-fingered
        // extra-zeros window like 100000000d ≈ 273k years).
        assert!(parse_window(Some("100000000d"), now).is_err());
        assert!(parse_window(Some("200000000000d"), now).is_err());
        assert!(parse_window(Some("100000000000h"), now).is_err());
        // An i64-overflowing magnitude was already rejected at the parse step.
        assert!(parse_window(Some("9999999999999999999999d"), now).is_err());
    }

    #[test]
    fn scorecard_group_key_maps_each_dimension() {
        let d = sc_decision(
            1,
            "p1",
            "fct_orders",
            PolicyPrincipal::Agent,
            Some(3),
            PolicyEffect::Deny,
        );
        assert_eq!(
            scorecard_group_key(ScorecardDimension::Principal, &d),
            "agent"
        );
        assert_eq!(scorecard_group_key(ScorecardDimension::Rule, &d), "rule 3");
        assert_eq!(
            scorecard_group_key(ScorecardDimension::Scope, &d),
            "fct_orders"
        );
        // A default-posture decision (rule_id None) never fabricates an index.
        let dd = sc_decision(
            2,
            "p1",
            "m",
            PolicyPrincipal::Human,
            None,
            PolicyEffect::Allow,
        );
        assert_eq!(
            scorecard_group_key(ScorecardDimension::Rule, &dd),
            "default posture"
        );
    }

    // ------------------------------------------------------------------
    // #1680: caller-coupled fail-before for #1667's conversion at this site.
    // `compile_project` here also backs `rocky backfill` and the review queue.
    // ------------------------------------------------------------------

    /// Parses as TOML, fails a validator: `fivetran` is discovery-only and
    /// needs `kind = "discovery"`. Present-and-broken, never absent.
    const BROKEN_CONFIG_1680: &str =
        "[adapter.ft]\ntype = \"fivetran\"\napi_key = \"k\"\napi_secret = \"s\"\n";

    /// A present-but-unloadable `rocky.toml` refuses the blast-radius compile,
    /// naming the file.
    #[test]
    fn audit_compile_project_refuses_a_present_but_unloadable_config() {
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
        let Err(err) = compile_project(&cfg, &tmp.path().join("state.redb"), &models_dir) else {
            panic!("a present but unloadable rocky.toml must refuse the audit compile");
        };
        let rendered = format!("{err:#}");
        assert!(
            rendered.contains("failed to load config from") && rendered.contains("rocky.toml"),
            "the refusal must name the config file, got: {rendered}"
        );
    }

    /// Honest-failure guard: no `rocky.toml` still compiles.
    #[test]
    fn audit_compile_project_still_runs_without_any_config() {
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

        compile_project(&cfg, &tmp.path().join("state.redb"), &models_dir)
            .expect("a missing rocky.toml must not refuse the audit compile");
    }
}

/// #3009: see [`super::warehouse_reading_fixture`].
#[cfg(test)]
mod warehouse_reading_tests {
    use super::super::warehouse_reading_fixture::*;

    /// Mutation that must turn this red: compile with default dialects in
    /// `compile_project`.
    #[test]
    fn audit_reads_as_the_warehouse_does() {
        let fx = fixture();
        let result = super::compile_project(&fx.config, &fx.state, &fx.models).expect("compiles");
        assert_eq!(
            super::blast_radius_of(&result, "up").map(|(direct, _)| direct),
            Some(vec!["down".to_string()])
        );
    }
}
