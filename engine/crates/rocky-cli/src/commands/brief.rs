//! `rocky brief` — the governor's estate digest.
//!
//! A typed projection of the state store and the policy-decision ledger over
//! a time window. It answers the human-oversight question for an
//! agent-operated estate — *what happened, and what needs me?* — without a
//! dashboard: agent activity by principal, the ranked queue of decisions
//! still awaiting review, runs, drift, freshness, quality, and cost.
//!
//! Composition is **template-first**: every section is an independent typed
//! query over data already recorded by `rocky run` / `rocky apply`, rendered
//! with no narration layer. Each section fails closed — a query that returns
//! nothing renders as `no_data`, and a signal that is not persisted at all
//! renders as `unavailable` with a note, never as a smoothed-over "all
//! clear". Every line item carries a ledger citation (`run_id`, `plan_id`, or
//! the composite `decision_ref`) so a governor can drill from the digest into
//! `rocky audit` / `rocky replay` and check it.
//!
//! Markdown mode (`--output` anything but `json`) renders the same data as a
//! Slack/email-ready document — the payload a webhook hook posts. JSON mode
//! is the machine surface for a Dagster asset or the governor's own agent.

use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use anyhow::{Context, Result};
use chrono::{DateTime, Duration, Utc};

use rocky_core::config::{
    PolicyEffect, PolicyPrincipal, RockyConfig, load_optional_project_config, parse_window_duration,
};
use rocky_core::cost::{WarehouseType, compute_observed_cost_usd, warehouse_size_to_dbu_per_hour};
use rocky_core::policy;
use rocky_core::state::{
    DagChange, PolicyDecisionRecord, QualitySnapshot, RunRecord, RunStatus, RunTrigger, StateStore,
    UnrecordedScope,
};

use crate::commands::apply::ai_plan_is_reviewed;
use crate::commands::audit::plan_file_path;
use crate::commands::review::select_outstanding;
use crate::output::{
    BriefActiveFreeze, BriefAgentActivitySection, BriefAutonomySection, BriefBudgetStatus,
    BriefCostSection, BriefDecisionEntry, BriefDecisionKind, BriefDegradedRule, BriefDriftEntry,
    BriefDriftSection, BriefEscalationsSection, BriefFailedModel, BriefFreshnessEntry,
    BriefFreshnessSection, BriefOutput, BriefPrincipalActivity, BriefQualityEntry,
    BriefQualitySection, BriefRunCost, BriefRunEntry, BriefRunsSection, BriefSchedulerFailureEntry,
    BriefSchedulerSection, BriefSinceMode, ProductionRunScope, SectionAvailability, print_json,
};

const VERSION: &str = env!("CARGO_PKG_VERSION");

/// Upper bound on the run/decision history the digest scans. Windowing then
/// prunes to the requested span; the cap only guards against an unbounded
/// scan on a very long-lived state store.
const MAX_HISTORY_SCAN: usize = 10_000;

/// How `--since` was requested. Parsed from the (clap-validated) flag value.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BriefSince {
    /// Everything since the previous `--since last` digest (the stored
    /// cursor). Advances the cursor on success.
    Last,
    /// A rolling 24-hour window ending now.
    Hours24,
    /// A rolling 7-day window ending now.
    Days7,
}

impl BriefSince {
    /// Parse the `--since` flag. clap already constrains the value, so an
    /// unrecognised token falls back to the digest default (`last`) rather
    /// than erroring.
    #[must_use]
    pub fn parse(s: &str) -> Self {
        match s {
            "24h" => Self::Hours24,
            "7d" => Self::Days7,
            _ => Self::Last,
        }
    }

    fn mode(self) -> BriefSinceMode {
        match self {
            Self::Last => BriefSinceMode::Last,
            Self::Hours24 => BriefSinceMode::Hours24,
            Self::Days7 => BriefSinceMode::Days7,
        }
    }
}

/// Execute `rocky brief`.
///
/// `json` selects the machine surface; any other output format renders the
/// Markdown digest. The digest reads the state store at `state_path` and
/// loads `rocky.toml` at `config_path` best-effort (only the cost section
/// depends on the config, and it degrades gracefully when it can't be read).
/// The project root (for the review markers and plan files the "Needs you"
/// section checks) resolves from the process cwd, mirroring `rocky review`.
pub fn run_brief(
    state_path: &Path,
    config_path: &Path,
    since: BriefSince,
    json: bool,
) -> Result<()> {
    let root = std::env::current_dir().context("failed to get current working directory")?;
    let now = Utc::now();
    let output = compute_brief(&root, state_path, config_path, since, now)?;
    emit(&output, json)?;

    // A present-but-unloadable `rocky.toml` degrades the digest rather than
    // refusing it (#1727), but it must not exit 0: three sections could not be
    // computed. Emitted FIRST, so a wrapper parsing stdout still gets the six
    // sections that did render — including the escalation list, which has no
    // other route on a broken config since #1704.
    //
    // The cursor is deliberately NOT advanced below: a degraded digest must not
    // consume the `--since last` window, or the sections it could not render
    // would be silently skipped for the next reader too.
    if let Some(err) = &output.config_error {
        anyhow::bail!(
            "{err}\n\nThe digest above is degraded: cost, autonomy and scheduler could not \
             be computed. The other six sections are complete."
        );
    }

    // Advance the digest cursor only after a successful render, and only for
    // the `--since last` mode — the relative windows never touch it. Advancing
    // to the same `now` the digest was composed at keeps the next `--since
    // last` window contiguous. `compute_brief` opened the store read-only, so
    // this is a separate short write (the read handle is already dropped).
    if let BriefSince::Last = since
        && state_path.exists()
    {
        let store = StateStore::open(state_path)
            .with_context(|| format!("failed to open state store at {}", state_path.display()))?;
        store
            .set_last_brief_at(now)
            .context("failed to advance the brief cursor")?;
    }

    Ok(())
}

/// Compose the estate digest without rendering or advancing the cursor.
///
/// This is the reusable core behind both `rocky brief` and the governor's
/// `estate_brief` MCP tool: it opens the state store **read-only**, projects
/// every section over the `--since` window at the caller-supplied `now`, and
/// returns the typed [`BriefOutput`]. It performs no I/O to stdout and never
/// mutates the brief cursor — the cursor advance is [`run_brief`]'s job, so the
/// conversational MCP surface can query the digest without consuming the Slack
/// hook's `--since last` cursor.
///
/// `root` locates the on-disk review markers and plan files the escalations
/// section filters on — the same anchoring `compute_review_queue` uses; the
/// CLI resolves it from the process cwd, the MCP server passes its project
/// root.
///
/// Fails closed: an absent state store yields a fully `unavailable` digest
/// rather than an error.
///
/// `rocky.toml` is read ONCE here and passed to the three sections that need
/// it (cost, autonomy, scheduler). Each used to load the file for itself and
/// swallow the error, so a broken config produced a digest with no dollar
/// figures, no budget degradations and an unavailable scheduler — the same
/// digest a healthy config-less project produces (#1702). It now refuses,
/// naming the file. An absent `rocky.toml` is still `None` and every section
/// renders exactly as before.
///
/// The loader is the credential-tolerant one: the brief reads the state store,
/// the `[state]` durable tier and the incident directory. Tolerance is scoped
/// to adapter CONNECTION fields, so an unresolved `${VAR}` under `[state]` is
/// still refused and no literal placeholder can reach the object-store
/// provider. Adapters are read for their `type` only, to price runs.
pub fn compute_brief(
    root: &Path,
    state_path: &Path,
    config_path: &Path,
    since: BriefSince,
    now: DateTime<Utc>,
) -> Result<BriefOutput> {
    // A `rocky.toml` that is present and does not load no longer refuses the
    // whole digest (#1727). Six of the nine sections take no config argument
    // at all, and one of them — the escalation list — has no other route since
    // #1704 converted `rocky review --queue` to refuse on the same error. An
    // upgrade that leaves an inert `[schema_evolution]` section behind should
    // not cost an operator their digest AND their review queue at once.
    //
    // Nothing is computed from defaults, which is the rule #1667 set: the
    // three config-dependent sections are marked `Unavailable` carrying the
    // loader's own error, exactly as `rocky audit` already does for its
    // blast-radius section. The command still exits non-zero.
    let (cfg, config_error): (Option<RockyConfig>, Option<String>) =
        match load_optional_project_config(Some(config_path)) {
            Ok(cfg) => (cfg, None),
            Err(e) => (
                None,
                Some(format!(
                    "failed to load config from {}: {e:#}",
                    config_path.display()
                )),
            ),
        };

    // Fail closed on an absent state store: there is no history to project.
    // The config error still rides along — a fresh project with a broken
    // `rocky.toml` must not exit 0 just because there is no history yet.
    if !state_path.exists() {
        let mut out = empty_brief(
            now,
            since,
            None,
            "state store not found — no runs, decisions, or metrics have been recorded yet",
        );
        out.config_error = config_error;
        return Ok(out);
    }

    // Read-only throughout — the cursor advance is the caller's concern.
    let store = StateStore::open_read_only_or_empty(state_path)
        .with_context(|| format!("failed to open state store at {}", state_path.display()))?;

    let since_ts: Option<DateTime<Utc>> = match since {
        BriefSince::Last => store
            .get_last_brief_at()
            .context("failed to read the brief cursor")?,
        BriefSince::Hours24 => Some(now - Duration::hours(24)),
        BriefSince::Days7 => Some(now - Duration::days(7)),
    };

    let decisions = store
        .list_policy_decisions()
        .context("failed to read the policy-decision ledger")?;
    // A brief reports on production (#2201): shadow and branch runs wrote
    // elsewhere and are left out. Runs recorded before runs carried a scope
    // ARE counted — the brief exists to surface what happened, and dropping
    // them could hide a production failure. `run_scope` in the output says
    // how many of each the window held. The filter runs inside the scan, so a
    // burst of shadow runs cannot push production runs past the cap.
    let (counted_runs, run_scope) =
        ProductionRunScope::read(&store, MAX_HISTORY_SCAN, UnrecordedScope::Count, |r| {
            in_window(r.started_at, since_ts)
        })
        .context("failed to read the run ledger")?;
    let windowed_runs: Vec<&RunRecord> = counted_runs.iter().collect();
    // Quality snapshots carry the run that wrote them; one from a shadow or
    // branch run measured a non-production table.
    let non_production = store
        .list_runs_matching(MAX_HISTORY_SCAN, |r| {
            !r.counts_as_production(UnrecordedScope::Count)
        })
        .context("failed to read the run ledger")?;
    let non_production_runs: BTreeSet<&str> =
        non_production.iter().map(|r| r.run_id.as_str()).collect();
    let mut windowed_decisions: Vec<&PolicyDecisionRecord> = decisions
        .iter()
        .filter(|d| in_window(d.timestamp, since_ts))
        .collect();
    // Newest first for every decision-derived section.
    windowed_decisions.sort_by_key(|d| Reverse(d.timestamp));

    let agent_activity = build_agent_activity(&windowed_decisions);
    // Escalations are a *current-state* projection, like `autonomy` below: an
    // escalation raised BEFORE the window that is still pending is precisely
    // what "Needs you" exists to surface — the review queue ranks staleness
    // up, so yesterday's unactioned item must not vanish from today's
    // `--since last` brief. Selection runs over the full ledger, newest
    // first; approved/withdrawn items drop out via the same
    // outstanding-selection core the review queue uses.
    let mut all_decisions_newest_first: Vec<&PolicyDecisionRecord> = decisions.iter().collect();
    all_decisions_newest_first.sort_by_key(|d| Reverse(d.timestamp));
    let escalations = build_escalations(root, &all_decisions_newest_first);
    let runs_section = build_runs(&windowed_runs);
    let drift = build_drift(&store, since_ts);
    let (freshness, quality) =
        build_freshness_and_quality(&store, &windowed_runs, &non_production_runs, since_ts);
    let cost = build_cost(cfg.as_ref(), &windowed_runs);
    // Autonomy state is a *current-state* projection: each budget uses its own
    // window and freezes are current, so it reads the full ledger, not the
    // `--since` slice.
    let autonomy = build_autonomy(cfg.as_ref(), &decisions, now);
    let mut scheduler = build_scheduler(
        cfg.as_ref(),
        &store,
        since_ts,
        &crate::commands::scheduler::rocky_dir_for_config(config_path),
        MAX_HISTORY_SCAN,
    );

    // The three config-dependent sections carry the LOADER's error rather than
    // the absent-config note they would otherwise show (#1727). "no rocky.toml"
    // and "your rocky.toml does not load" are different facts, and only the
    // second one is actionable.
    //
    // Overwriting the note, not the numbers: each of the three already renders
    // `Unavailable` with no computed values when handed `None`, so there is
    // nothing fabricated to correct — only a reason to sharpen.
    let mut cost = cost;
    let mut autonomy = autonomy;
    if let Some(err) = &config_error {
        cost.availability = SectionAvailability::Unavailable;
        cost.note = Some(err.clone());
        autonomy.availability = SectionAvailability::Unavailable;
        autonomy.note = Some(err.clone());
        scheduler.availability = SectionAvailability::Unavailable;
        scheduler.note = Some(err.clone());
    }

    Ok(BriefOutput {
        version: VERSION.to_string(),
        command: "brief".to_string(),
        generated_at: now.to_rfc3339(),
        since_mode: since.mode(),
        since_timestamp: since_ts.map(|t| t.to_rfc3339()),
        config_error: config_error.clone(),
        agent_activity,
        escalations,
        runs: runs_section,
        drift,
        freshness,
        quality,
        cost,
        autonomy,
        scheduler,
        run_scope,
    })
}

/// True when `ts` falls at or after the window's lower bound. An unbounded
/// window (a first-ever `--since last`) admits everything.
fn in_window(ts: DateTime<Utc>, since_ts: Option<DateTime<Utc>>) -> bool {
    since_ts.is_none_or(|lo| ts >= lo)
}

// ---------------------------------------------------------------------------
// Section builders
// ---------------------------------------------------------------------------

fn decision_ref(d: &PolicyDecisionRecord) -> String {
    format!("{}|{}|{}", d.timestamp.to_rfc3339(), d.plan_id, d.model)
}

fn decision_entry(d: &PolicyDecisionRecord) -> BriefDecisionEntry {
    BriefDecisionEntry {
        timestamp: d.timestamp.to_rfc3339(),
        decision_ref: decision_ref(d),
        plan_id: d.plan_id.clone(),
        principal: d.principal,
        capability: d.capability,
        model: d.model.clone(),
        effect: d.effect,
        kind: d.kind().into(),
        rule_id: d.rule_id,
        reason: d.reason.clone(),
    }
}

fn build_agent_activity(decisions: &[&PolicyDecisionRecord]) -> BriefAgentActivitySection {
    if decisions.is_empty() {
        return BriefAgentActivitySection {
            availability: SectionAvailability::NoData,
            note: Some("no policy decisions recorded in the window".to_string()),
            total: 0,
            allow: 0,
            require_review: 0,
            deny: 0,
            by_principal: Vec::new(),
            decisions: Vec::new(),
        };
    }

    let (mut total, mut allow, mut require_review, mut deny) = (0u64, 0u64, 0u64, 0u64);
    // Per-principal counts `[total, allow, review, deny]`, keyed by a rank
    // so the digest lists human before agent deterministically.
    let mut per_principal: BTreeMap<u8, [u64; 4]> = BTreeMap::new();
    // The counters are named after policy effects, so only policy
    // EVALUATIONS fit them (#2043). A freeze is recorded as `deny`, an
    // unfreeze as `allow`, and a verification row's `effect` is a check
    // verdict: counting those by effect is the #1921 defect the trust
    // scorecard already fixed. They stay in the `decisions` list below,
    // labelled with their kind — a failed post-apply verification is the row
    // a governor most needs to see.
    for d in decisions.iter().filter(|d| d.is_evaluation()) {
        total += 1;
        let bucket = per_principal
            .entry(principal_rank(d.principal))
            .or_default();
        bucket[0] += 1;
        match d.effect {
            PolicyEffect::Allow => {
                allow += 1;
                bucket[1] += 1;
            }
            PolicyEffect::RequireReview => {
                require_review += 1;
                bucket[2] += 1;
            }
            PolicyEffect::Deny => {
                deny += 1;
                bucket[3] += 1;
            }
        }
    }

    let by_principal = per_principal
        .into_iter()
        .map(|(rank, counts)| BriefPrincipalActivity {
            principal: principal_from_rank(rank),
            total: counts[0],
            allow: counts[1],
            require_review: counts[2],
            deny: counts[3],
        })
        .collect();

    BriefAgentActivitySection {
        availability: SectionAvailability::Available,
        note: None,
        total,
        allow,
        require_review,
        deny,
        by_principal,
        decisions: decisions.iter().map(|d| decision_entry(d)).collect(),
    }
}

/// The "Needs you" section: decisions **still** awaiting review.
///
/// Reuses the review queue's outstanding-selection core
/// ([`select_outstanding`]) over the FULL ledger (current-state, not the
/// `--since` slice — a still-pending escalation raised before the window is
/// exactly what "Needs you" must surface), so the digest and
/// `rocky review --queue` agree: one
/// entry per `(plan_id, model)` (the newest row), already-approved plans
/// dropped (their sign-off marker exists), and decision-only custody rows
/// with no persisted plan dropped (nothing to approve). The raw per-effect
/// counts stay in the agent-activity section, which reports history, not the
/// outstanding workload.
fn build_escalations(root: &Path, decisions: &[&PolicyDecisionRecord]) -> BriefEscalationsSection {
    let (outstanding, _excluded_non_plan) = select_outstanding(
        decisions.iter().copied(),
        |plan_id| ai_plan_is_reviewed(root, plan_id),
        |plan_id| plan_file_path(root, plan_id).exists(),
    );

    // Newest first — the section's declared "recency" ranking.
    let mut outstanding = outstanding;
    outstanding.sort_by_key(|d| Reverse(d.timestamp));
    let pending: Vec<BriefDecisionEntry> = outstanding.into_iter().map(decision_entry).collect();

    if pending.is_empty() {
        return BriefEscalationsSection {
            availability: SectionAvailability::NoData,
            note: Some("no decisions awaiting review".to_string()),
            total: 0,
            ranking: "recency".to_string(),
            pending,
        };
    }

    BriefEscalationsSection {
        availability: SectionAvailability::Available,
        note: None,
        total: pending.len() as u64,
        ranking: "recency".to_string(),
        pending,
    }
}

fn build_runs(runs: &[&RunRecord]) -> BriefRunsSection {
    if runs.is_empty() {
        return BriefRunsSection {
            availability: SectionAvailability::NoData,
            note: Some("no runs recorded in the window".to_string()),
            total: 0,
            succeeded: 0,
            partial_failure: 0,
            failed: 0,
            attention: Vec::new(),
        };
    }

    let (mut succeeded, mut partial_failure, mut failed) = (0u64, 0u64, 0u64);
    let mut attention: Vec<&RunRecord> = Vec::new();
    for r in runs {
        match r.status {
            RunStatus::Success => succeeded += 1,
            RunStatus::PartialFailure => {
                partial_failure += 1;
                attention.push(r);
            }
            RunStatus::Failure => {
                failed += 1;
                attention.push(r);
            }
            RunStatus::SkippedIdempotent | RunStatus::SkippedInFlight => {}
        }
    }
    // Newest first.
    attention.sort_by_key(|r| Reverse(r.started_at));

    let attention = attention
        .into_iter()
        .map(|r| BriefRunEntry {
            run_id: r.run_id.clone(),
            status: run_status_str(r.status).to_string(),
            trigger: run_trigger_str(&r.trigger).to_string(),
            started_at: r.started_at.to_rfc3339(),
            finished_at: r.finished_at.to_rfc3339(),
            failed_models: r
                .models_executed
                .iter()
                .filter(|m| m.status != "success")
                .map(|m| BriefFailedModel {
                    model_name: m.model_name.clone(),
                    status: m.status.clone(),
                })
                .collect(),
        })
        .collect();

    BriefRunsSection {
        availability: SectionAvailability::Available,
        note: None,
        total: runs.len() as u64,
        succeeded,
        partial_failure,
        failed,
        attention,
    }
}

fn build_drift(store: &StateStore, since_ts: Option<DateTime<Utc>>) -> BriefDriftSection {
    // Schema drift is surfaced at run time via the `drift_detected` hook but
    // is not persisted to the state store today, so the DAG-snapshot table is
    // the only durable drift signal — and nothing writes it in the run path.
    // Fail closed to `unavailable` rather than fabricate an all-clear.
    match store.get_latest_dag_snapshot() {
        Ok(Some(snapshot))
            if in_window(snapshot.timestamp, since_ts) && !snapshot.changes.is_empty() =>
        {
            let events = snapshot
                .changes
                .iter()
                .map(|c| BriefDriftEntry {
                    timestamp: snapshot.timestamp.to_rfc3339(),
                    graph_hash: snapshot.graph_hash.clone(),
                    change: render_dag_change(c),
                })
                .collect();
            BriefDriftSection {
                availability: SectionAvailability::Available,
                note: None,
                events,
            }
        }
        Ok(Some(_)) => BriefDriftSection {
            availability: SectionAvailability::NoData,
            note: Some("no schema-drift changes recorded in the window".to_string()),
            events: Vec::new(),
        },
        Ok(None) | Err(_) => BriefDriftSection {
            availability: SectionAvailability::Unavailable,
            note: Some(
                "schema drift is surfaced at run time via the drift_detected hook but is not \
                 persisted to the state store — no durable drift signal to report"
                    .to_string(),
            ),
            events: Vec::new(),
        },
    }
}

fn build_freshness_and_quality(
    store: &StateStore,
    runs: &[&RunRecord],
    non_production_runs: &BTreeSet<&str>,
    since_ts: Option<DateTime<Utc>>,
) -> (BriefFreshnessSection, BriefQualitySection) {
    // Distinct model names seen in the window, in a stable order.
    let mut model_names: Vec<String> = runs
        .iter()
        .flat_map(|r| r.models_executed.iter().map(|m| m.model_name.clone()))
        .collect();
    model_names.sort();
    model_names.dedup();

    // Latest quality snapshot per model, if any is recorded and in window.
    let mut snapshots: Vec<QualitySnapshot> = Vec::new();
    let mut query_failed = false;
    for name in &model_names {
        // The newest snapshot a production run wrote. The read loads every
        // snapshot of the model before it truncates, so no cap is saved by
        // asking for fewer.
        match store.get_quality_trend(name, usize::MAX) {
            Ok(trend) => {
                if let Some(snap) = trend
                    .into_iter()
                    .find(|s| !non_production_runs.contains(s.run_id.as_str()))
                    && in_window(snap.timestamp, since_ts)
                {
                    snapshots.push(snap);
                }
            }
            Err(_) => query_failed = true,
        }
    }

    if query_failed && snapshots.is_empty() {
        let note = "quality snapshots could not be read from the state store".to_string();
        return (
            BriefFreshnessSection {
                availability: SectionAvailability::Unavailable,
                note: Some(note.clone()),
                models: Vec::new(),
            },
            BriefQualitySection {
                availability: SectionAvailability::Unavailable,
                note: Some(note),
                models: Vec::new(),
            },
        );
    }

    // Freshness: only models whose snapshot recorded a lag.
    let mut freshness: Vec<BriefFreshnessEntry> = snapshots
        .iter()
        .filter_map(|s| {
            s.metrics
                .freshness_lag_seconds
                .map(|lag| BriefFreshnessEntry {
                    model_name: s.model_name.clone(),
                    run_id: s.run_id.clone(),
                    freshness_lag_seconds: lag,
                    observed_at: s.timestamp.to_rfc3339(),
                })
        })
        .collect();
    // Worst (stalest) first.
    freshness.sort_by_key(|f| Reverse(f.freshness_lag_seconds));

    let freshness_section = if freshness.is_empty() {
        BriefFreshnessSection {
            availability: SectionAvailability::NoData,
            note: Some(
                "no freshness metrics recorded in the window (freshness lag is captured only \
                 when a quality snapshot records it)"
                    .to_string(),
            ),
            models: Vec::new(),
        }
    } else {
        BriefFreshnessSection {
            availability: SectionAvailability::Available,
            note: None,
            models: freshness,
        }
    };

    // Quality: every model with a snapshot.
    let mut quality: Vec<BriefQualityEntry> = snapshots
        .iter()
        .map(|s| BriefQualityEntry {
            model_name: s.model_name.clone(),
            run_id: s.run_id.clone(),
            observed_at: s.timestamp.to_rfc3339(),
            row_count: s.metrics.row_count,
            max_null_rate: s.metrics.null_rates.values().copied().reduce(f64::max),
        })
        .collect();
    quality.sort_by_key(|q| Reverse(q.observed_at.clone()));

    let quality_section = if quality.is_empty() {
        BriefQualitySection {
            availability: SectionAvailability::NoData,
            note: Some("no quality snapshots recorded in the window".to_string()),
            models: Vec::new(),
        }
    } else {
        BriefQualitySection {
            availability: SectionAvailability::Available,
            note: None,
            models: quality,
        }
    };

    (freshness_section, quality_section)
}

fn build_cost(cfg: Option<&RockyConfig>, runs: &[&RunRecord]) -> BriefCostSection {
    if runs.is_empty() {
        return BriefCostSection {
            availability: SectionAvailability::NoData,
            note: Some("no runs recorded in the window".to_string()),
            adapter_type: None,
            run_count: 0,
            total_cost_usd: None,
            total_duration_ms: 0,
            total_bytes_scanned: None,
            per_run: Vec::new(),
            budget: None,
        };
    }

    // A missing config only costs the dollar figures; durations and bytes
    // stand on their own. A config that is present and does not load never
    // reaches here — `compute_brief` already refused.
    let adapter_info: Option<(String, WarehouseType, f64, f64)> = cfg.and_then(|c| {
        let dbu_per_hour = warehouse_size_to_dbu_per_hour(&c.cost.warehouse_size);
        let cost_per_dbu = c.cost.compute_cost_per_dbu_or_default();
        resolve_warehouse_type(c).map(|(name, wh)| (name, wh, dbu_per_hour, cost_per_dbu))
    });

    let mut per_run: Vec<BriefRunCost> = Vec::with_capacity(runs.len());
    let mut total_cost = 0.0;
    let mut any_cost = false;
    let mut total_duration_ms: u64 = 0;
    let mut total_bytes: u64 = 0;
    let mut any_bytes = false;

    for r in runs {
        let mut run_cost = 0.0;
        let mut run_any_cost = false;
        let mut run_bytes: u64 = 0;
        let mut run_any_bytes = false;
        for exec in &r.models_executed {
            if let Some((_, wh, dbu, per_dbu)) = adapter_info.as_ref()
                && let Some(c) = compute_observed_cost_usd(
                    *wh,
                    exec.bytes_scanned,
                    exec.duration_ms,
                    *dbu,
                    *per_dbu,
                )
            {
                run_cost += c;
                run_any_cost = true;
            }
            if let Some(b) = exec.bytes_scanned {
                run_bytes = run_bytes.saturating_add(b);
                run_any_bytes = true;
            }
        }
        let duration_ms = (r.finished_at - r.started_at).num_milliseconds().max(0) as u64;
        total_duration_ms = total_duration_ms.saturating_add(duration_ms);
        if run_any_cost {
            total_cost += run_cost;
            any_cost = true;
        }
        if run_any_bytes {
            total_bytes = total_bytes.saturating_add(run_bytes);
            any_bytes = true;
        }
        per_run.push(BriefRunCost {
            run_id: r.run_id.clone(),
            cost_usd: run_any_cost.then_some(run_cost),
            duration_ms,
            bytes_scanned: run_any_bytes.then_some(run_bytes),
        });
    }

    // Priciest first (by cost, then duration), for the exception view.
    per_run.sort_by(|a, b| {
        b.cost_usd
            .unwrap_or(0.0)
            .total_cmp(&a.cost_usd.unwrap_or(0.0))
            .then(b.duration_ms.cmp(&a.duration_ms))
    });

    let budget = cfg
        .as_ref()
        .and_then(|c| c.budget.max_usd)
        .map(|ceiling| build_budget(ceiling, &per_run));

    let note = if adapter_info.is_none() {
        Some(
            "cost not computed — config not loaded or the adapter is not a billed warehouse; \
             durations and bytes are still reported"
                .to_string(),
        )
    } else if !any_cost {
        Some("adapter reported no billed bytes/duration cost for these runs".to_string())
    } else {
        None
    };

    BriefCostSection {
        availability: SectionAvailability::Available,
        note,
        adapter_type: adapter_info.map(|(name, _, _, _)| name),
        run_count: runs.len() as u64,
        total_cost_usd: any_cost.then_some(total_cost),
        total_duration_ms,
        total_bytes_scanned: any_bytes.then_some(total_bytes),
        per_run,
        budget,
    }
}

fn build_budget(ceiling: f64, per_run: &[BriefRunCost]) -> BriefBudgetStatus {
    let runs_over_budget = per_run
        .iter()
        .filter(|r| r.cost_usd.is_some_and(|c| c > ceiling))
        .count() as u64;
    // `per_run` is already sorted priciest first.
    let worst = per_run.iter().find(|r| r.cost_usd.is_some());
    BriefBudgetStatus {
        max_usd_per_run: ceiling,
        runs_over_budget,
        worst_run_id: worst.map(|r| r.run_id.clone()),
        worst_run_cost_usd: worst.and_then(|r| r.cost_usd),
    }
}

/// Build the autonomy section: rules whose autonomy budget is exhausted right
/// now (auto-degraded to `require_review`) and policy freezes in force.
///
/// Freezes come from two sources, merged: the ledger projection and — when the
/// `[state]` backend has a durable object tier — the durable freeze-marker
/// set, so reporting cannot disagree with enforcement (a marker-only freeze,
/// its ledger row erased by a concurrent state upload, still shows here).
/// Budget degradations additionally need the `[policy]` block to know which
/// rules carry a budget and its window. All are current-state projections.
/// Fails closed: an unreadable config still shows ledger freezes but notes
/// budgets are unavailable, and an unreachable marker tier sets the section
/// note rather than silently rendering ledger-only.
fn build_autonomy(
    cfg: Option<&RockyConfig>,
    decisions: &[PolicyDecisionRecord],
    now: DateTime<Utc>,
) -> BriefAutonomySection {
    let mut active_freezes: Vec<BriefActiveFreeze> = policy::active_freezes(decisions)
        .into_iter()
        .map(|f| BriefActiveFreeze {
            principal: f.principal,
            scope: f.scope,
            frozen_at: f.frozen_at.to_rfc3339(),
            plan_id: f.plan_id,
            unreadable_marker: false,
        })
        .collect();

    let mut degraded_rules: Vec<BriefDegradedRule> = Vec::new();
    let mut note: Option<String> = None;

    // Durable freeze-marker merge. Not gated on `[policy]` presence — the
    // brief is reporting, and `rocky policy freeze` works without a `[policy]`
    // block. Skipped when there is no durable object tier (Local /
    // Valkey-only). Driven on the dedicated state-sync runtime so this is
    // safe from both the sync CLI arm and the async MCP `estate_brief` tool.
    // `markers_read` is true only when a durable marker tier exists and its
    // listing succeeded: then every freeze is in the set (each freeze on such a
    // backend writes its marker before the ledger upload).
    let mut markers_read = false;
    let marker_note: Option<String> = match cfg {
        None => None, // the config note below already covers the absent case
        Some(cfg) => match rocky_core::state_sync::durable_tier_provider(&cfg.state) {
            Ok(None) => None,
            Ok(Some(provider)) => {
                let listed = crate::commands::policy::block_on_state_sync(async {
                    rocky_core::freeze_marker::load_active_marker_freezes(&provider)
                        .await
                        .map_err(rocky_core::state_sync::StateSyncError::ObjectStore)
                });
                match listed {
                    Ok(markers) => {
                        merge_marker_freezes(&mut active_freezes, markers);
                        markers_read = true;
                        None
                    }
                    // Never a silent all-clear: an unreadable marker tier is
                    // surfaced as a note while enforcement fails closed.
                    Err(e) => Some(format!(
                        "durable freeze markers unreachable ({e}) — marker freezes not shown; \
                         enforcement fails closed where `[policy]` is configured"
                    )),
                }
            }
            Err(e) => Some(format!(
                "durable `[state]` tier unresolvable ({e}) — marker freezes not shown; \
                 enforcement fails closed where `[policy]` is configured"
            )),
        },
    };

    // On a remote `[state]` backend the local ledger is only a mirror, and a
    // read-only brief must not download the authority (that download replaces
    // the local file). The mirror can be stale or empty, so a failure count
    // from it can miss an exhausted budget. Same rule `/policy` follows for
    // `local_mirror` (#2899). The count is skipped, not shown as a lower
    // bound: a concurrent upload can also erase rows from the authority.
    let remote = cfg.is_some_and(|c| crate::commands::policy_show_remote_backend(&c.state));
    let budgets_skipped = remote
        && cfg.is_some_and(|c| {
            c.policy
                .as_ref()
                .is_some_and(|p| p.rules.iter().any(|r| r.autonomy_budget.is_some()))
        });
    // The same staleness hits the freeze set when no durable marker tier was
    // read (Valkey, or a marker tier that failed): the mirror is then the only
    // freeze source, and a freeze another pod recorded may be missing. Gated
    // on `[policy]`, since only then does a freeze take effect.
    let freezes_mirror_only = remote && !markers_read && cfg.is_some_and(|c| c.policy.is_some());

    match cfg {
        Some(cfg) => match &cfg.policy {
            Some(_) if budgets_skipped => {
                note = Some(
                    "[state] is a remote backend and this brief read only the local ledger \
                     mirror, which can be stale — autonomy budget failures not counted"
                        .to_string(),
                );
            }
            Some(pol) => {
                for (idx, rule) in pol.rules.iter().enumerate() {
                    let Some(budget) = &rule.autonomy_budget else {
                        continue;
                    };
                    let Some(window) = parse_window_duration(budget.window.expose()) else {
                        continue;
                    };
                    let failures = policy::budget_failures_in_window(decisions, idx, window, now);
                    if failures >= budget.failures {
                        degraded_rules.push(BriefDegradedRule {
                            rule_id: idx,
                            failures,
                            limit: budget.failures,
                            window: budget.window.clone(),
                        });
                    }
                }
            }
            None => note = Some("no [policy] block configured — no autonomy budgets".to_string()),
        },
        None => {
            note = Some(
                "no rocky.toml — budget degradations unavailable; freezes shown from the ledger"
                    .to_string(),
            );
        }
    }

    // Fold the marker-tier note in — it must survive both availability arms
    // below (an unreadable marker tier is never an unqualified all-clear).
    // The marker note already says marker freezes are missing when the tier
    // failed, so the mirror-only freeze note is added only with no tier at all.
    let mirror_freeze_note = (freezes_mirror_only && marker_note.is_none()).then(|| {
        "[state] has no durable freeze-marker tier, so freezes come only from the local \
         ledger mirror, which can be stale — a freeze recorded by another pod may be missing"
            .to_string()
    });
    let note = [note, mirror_freeze_note, marker_note]
        .into_iter()
        .flatten()
        .reduce(|a, b| format!("{a}; {b}"));

    // Nothing found on a mirror is not an all-clear: `no_data` would claim the
    // whole ledger was looked at.
    if (budgets_skipped || freezes_mirror_only) && active_freezes.is_empty() {
        return BriefAutonomySection {
            availability: SectionAvailability::Unavailable,
            note,
            degraded_rules,
            active_freezes,
        };
    }

    if degraded_rules.is_empty() && active_freezes.is_empty() {
        return BriefAutonomySection {
            availability: SectionAvailability::NoData,
            note: Some(note.unwrap_or_else(|| {
                "no autonomy budgets exhausted and no active freezes".to_string()
            })),
            degraded_rules,
            active_freezes,
        };
    }

    BriefAutonomySection {
        availability: SectionAvailability::Available,
        note,
        degraded_rules,
        active_freezes,
    }
}

/// Merge the durable freeze-marker projection into the ledger-projected
/// freeze list — union with dedupe on `(principal, scope)`, keeping the
/// ledger entry when both exist (a marker-writing freeze records both). A
/// marker whose `principal` is `None` (unreadable body, conservatively
/// matching both principals) maps to one entry per principal — display parity
/// with enforcement. The marker's `freeze:<freeze_id>` citation fills the
/// `plan_id` slot, distinguishing marker entries from ledger ones
/// (`freeze:<principal>:<rfc3339>`).
fn merge_marker_freezes(
    active: &mut Vec<BriefActiveFreeze>,
    markers: Vec<rocky_core::freeze_marker::ActiveMarkerFreeze>,
) {
    let existing: BTreeSet<(u8, String)> = active
        .iter()
        .map(|f| (principal_rank(f.principal), f.scope.clone()))
        .collect();
    for marker in markers {
        let principals = match marker.principal {
            Some(p) => vec![p],
            None => vec![PolicyPrincipal::Agent, PolicyPrincipal::Human],
        };
        for principal in principals {
            if existing.contains(&(principal_rank(principal), marker.scope.clone())) {
                continue;
            }
            active.push(BriefActiveFreeze {
                principal,
                scope: marker.scope.clone(),
                frozen_at: marker
                    .created_at
                    .map(|t| t.to_rfc3339())
                    .unwrap_or_default(),
                plan_id: format!("freeze:{}", marker.freeze_id),
                unreadable_marker: marker.principal.is_none(),
            });
        }
    }
}

/// Resolve the billed-warehouse type for the project's adapters. Prefers the
/// `default` adapter for determinism, then the first declared. Returns `None`
/// for non-billed sources (Fivetran, Airbyte). Mirrors the resolution
/// `rocky cost` uses so the two surfaces agree.
fn resolve_warehouse_type(
    cfg: &rocky_core::config::RockyConfig,
) -> Option<(String, WarehouseType)> {
    let preferred = cfg
        .adapters
        .iter()
        .find(|(k, _)| k.as_str() == "default")
        .or_else(|| cfg.adapters.iter().next())?;
    let wh = WarehouseType::from_adapter_type(&preferred.1.adapter_type)?;
    Some((preferred.1.adapter_type.clone(), wh))
}

// ---------------------------------------------------------------------------
// Small stringifiers
// ---------------------------------------------------------------------------

fn run_status_str(status: RunStatus) -> &'static str {
    match status {
        RunStatus::Success => "success",
        RunStatus::PartialFailure => "partial_failure",
        RunStatus::Failure => "failure",
        RunStatus::SkippedIdempotent => "skipped_idempotent",
        RunStatus::SkippedInFlight => "skipped_in_flight",
    }
}

fn run_trigger_str(trigger: &RunTrigger) -> &'static str {
    match trigger {
        RunTrigger::Manual => "manual",
        RunTrigger::Sensor => "sensor",
        RunTrigger::Schedule => "schedule",
        RunTrigger::Ci => "ci",
        RunTrigger::Webhook => "webhook",
    }
}

fn principal_rank(p: PolicyPrincipal) -> u8 {
    match p {
        PolicyPrincipal::Human => 0,
        PolicyPrincipal::Agent => 1,
    }
}

fn principal_from_rank(rank: u8) -> PolicyPrincipal {
    match rank {
        0 => PolicyPrincipal::Human,
        _ => PolicyPrincipal::Agent,
    }
}

/// Serialise a small serde enum to its wire spelling for Markdown output.
fn plain<T: serde::Serialize>(value: &T) -> String {
    serde_json::to_value(value)
        .ok()
        .and_then(|v| v.as_str().map(str::to_string))
        .unwrap_or_default()
}

fn render_dag_change(change: &DagChange) -> String {
    match change {
        DagChange::ModelAdded(m) => format!("model added: {m}"),
        DagChange::ModelRemoved(m) => format!("model removed: {m}"),
        DagChange::ColumnAdded { model, column } => format!("column added: {model}.{column}"),
        DagChange::ColumnRemoved { model, column } => format!("column removed: {model}.{column}"),
        DagChange::ColumnTypeChanged {
            model,
            column,
            from,
            to,
        } => format!("column type changed: {model}.{column} {from} → {to}"),
        DagChange::DependencyAdded { from, to } => format!("dependency added: {from} → {to}"),
        DagChange::DependencyRemoved { from, to } => format!("dependency removed: {from} → {to}"),
    }
}

/// Short prefix of a 64-hex id for Markdown citations (full value stays in
/// JSON). Ids shorter than the prefix render verbatim.
fn short(id: &str) -> String {
    if id.len() > 12 {
        format!("{}…", &id[..12])
    } else {
        id.to_string()
    }
}

// ---------------------------------------------------------------------------
// Emit
// ---------------------------------------------------------------------------

fn emit(output: &BriefOutput, json: bool) -> Result<()> {
    if json {
        print_json(output)
    } else {
        print!("{}", render_markdown(output));
        Ok(())
    }
}

/// A fully fail-closed digest for the no-state-store case: every section
/// `unavailable` with the same explanatory note.
fn empty_brief(
    now: DateTime<Utc>,
    since: BriefSince,
    since_ts: Option<DateTime<Utc>>,
    note: &str,
) -> BriefOutput {
    let note = note.to_string();
    BriefOutput {
        version: VERSION.to_string(),
        command: "brief".to_string(),
        generated_at: now.to_rfc3339(),
        since_mode: since.mode(),
        since_timestamp: since_ts.map(|t| t.to_rfc3339()),
        config_error: None,
        agent_activity: BriefAgentActivitySection {
            availability: SectionAvailability::Unavailable,
            note: Some(note.clone()),
            total: 0,
            allow: 0,
            require_review: 0,
            deny: 0,
            by_principal: Vec::new(),
            decisions: Vec::new(),
        },
        escalations: BriefEscalationsSection {
            availability: SectionAvailability::Unavailable,
            note: Some(note.clone()),
            total: 0,
            ranking: "recency".to_string(),
            pending: Vec::new(),
        },
        runs: BriefRunsSection {
            availability: SectionAvailability::Unavailable,
            note: Some(note.clone()),
            total: 0,
            succeeded: 0,
            partial_failure: 0,
            failed: 0,
            attention: Vec::new(),
        },
        drift: BriefDriftSection {
            availability: SectionAvailability::Unavailable,
            note: Some(note.clone()),
            events: Vec::new(),
        },
        freshness: BriefFreshnessSection {
            availability: SectionAvailability::Unavailable,
            note: Some(note.clone()),
            models: Vec::new(),
        },
        quality: BriefQualitySection {
            availability: SectionAvailability::Unavailable,
            note: Some(note.clone()),
            models: Vec::new(),
        },
        cost: BriefCostSection {
            availability: SectionAvailability::Unavailable,
            note: Some(note.clone()),
            adapter_type: None,
            run_count: 0,
            total_cost_usd: None,
            total_duration_ms: 0,
            total_bytes_scanned: None,
            per_run: Vec::new(),
            budget: None,
        },
        autonomy: BriefAutonomySection {
            availability: SectionAvailability::Unavailable,
            note: Some(note.clone()),
            degraded_rules: Vec::new(),
            active_freezes: Vec::new(),
        },
        scheduler: BriefSchedulerSection {
            availability: SectionAvailability::Unavailable,
            note: Some(note),
            scheduled_pipelines: 0,
            paused: Vec::new(),
            consecutive_failures: Vec::new(),
            runs_in_window: 0,
            failed_in_window: 0,
            incident_count: 0,
            latest_incident: None,
        },
        run_scope: ProductionRunScope {
            unrecorded_runs_counted: true,
            ..ProductionRunScope::default()
        },
    }
}

/// Scheduler section: a current-state projection over the schedule cursors,
/// the window's scheduler-triggered runs, and the incident directory. Fails
/// closed per the template rule — `unavailable` with a note when a source
/// cannot be read, never a smoothed narrative.
fn build_scheduler(
    cfg: Option<&RockyConfig>,
    store: &StateStore,
    since_ts: Option<DateTime<Utc>>,
    rocky_dir: &Path,
    scan_cap: usize,
) -> BriefSchedulerSection {
    let config = match cfg {
        Some(c) => c,
        // The only way to get here is an ABSENT `rocky.toml` — `compute_brief`
        // refuses a present one that does not load. Schedules live in the
        // config, so with no config there is nothing to project and the
        // section stays `unavailable` rather than reporting a fabricated zero.
        None => {
            return BriefSchedulerSection {
                availability: SectionAvailability::Unavailable,
                note: Some("no rocky.toml — scheduled pipelines unknown".to_string()),
                scheduled_pipelines: 0,
                paused: Vec::new(),
                consecutive_failures: Vec::new(),
                runs_in_window: 0,
                failed_in_window: 0,
                incident_count: 0,
                latest_incident: None,
            };
        }
    };
    let scheduled: Vec<String> = config
        .pipelines
        .iter()
        .filter(|(_, p)| p.schedule().is_some())
        .map(|(name, _)| name.clone())
        .collect();
    // NO early return on an empty `scheduled` list (#1727). Webhook ingress
    // needs no `[schedule]` — it admits any pipeline in `config.pipelines` —
    // and a failed webhook demand writes an incident bundle. Returning
    // `NoData` here skipped both the incident inventory and the
    // `Schedule|Webhook` run scan below, so a webhook-only project rendered
    // "no data in window" with `incident_count: 0` while its incident
    // directory held bundles.
    //
    // Everything below already handles an empty list: the cursor loop does not
    // iterate, and the run scan selects on TRIGGER KIND rather than on the
    // names in `scheduled`. `scheduled_pipelines: 0` is then the honest zero
    // it always was.
    let mut paused = Vec::new();
    let mut failures = Vec::new();
    for name in &scheduled {
        match store.get_schedule_state(name) {
            // No cursor yet — the scheduler has never ticked this pipeline.
            Ok(None) => {}
            Ok(Some(cursor)) => {
                if cursor.paused {
                    paused.push(name.clone());
                }
                if cursor.consecutive_failures > 0 {
                    failures.push(BriefSchedulerFailureEntry {
                        pipeline: name.clone(),
                        consecutive_failures: cursor.consecutive_failures,
                    });
                }
            }
            // A cursor we cannot read must not render as "not paused / no
            // failures" — that is exactly the smoothed-over narrative the
            // section rules forbid.
            Err(e) => {
                return BriefSchedulerSection {
                    availability: SectionAvailability::Unavailable,
                    note: Some(format!("schedule cursor for `{name}` unreadable: {e}")),
                    scheduled_pipelines: scheduled.len() as u64,
                    paused: Vec::new(),
                    consecutive_failures: Vec::new(),
                    runs_in_window: 0,
                    failed_in_window: 0,
                    incident_count: 0,
                    latest_incident: None,
                };
            }
        }
    }
    failures.sort_by_key(|f| std::cmp::Reverse(f.consecutive_failures));

    // Both scheduler-spawned trigger kinds: coordinate demands (cron / after /
    // freshness) record `Schedule`, webhook-ingress demands record `Webhook`.
    // Both flow through the same claim machine and incident hook.
    //
    // Queried with the predicate BELOW the recency cap (`list_runs_matching`),
    // never by filtering an already-capped page: on a store where manual runs
    // outnumber the cap, page-then-filter would report zero scheduler runs —
    // a false all-clear — while the failed scheduled run sits just past the
    // page boundary.
    let sched_runs = match store.list_runs_matching(scan_cap, |r| {
        matches!(r.trigger, RunTrigger::Schedule | RunTrigger::Webhook)
            && in_window(r.started_at, since_ts)
            && r.counts_as_production(UnrecordedScope::Count)
    }) {
        Ok(runs) => runs,
        Err(e) => {
            return BriefSchedulerSection {
                availability: SectionAvailability::Unavailable,
                note: Some(format!("run ledger unreadable: {e}")),
                scheduled_pipelines: scheduled.len() as u64,
                paused,
                consecutive_failures: failures,
                runs_in_window: 0,
                failed_in_window: 0,
                incident_count: 0,
                latest_incident: None,
            };
        }
    };
    // Failure classes only — the skip statuses did no work and are neither
    // success nor failure (mirrors `RunStatus::terminal_outcome`).
    let failed_in_window = sched_runs
        .iter()
        .filter(|r| matches!(r.status, RunStatus::Failure | RunStatus::PartialFailure))
        .count() as u64;

    // Incidents: count only names the incident writer itself produces
    // (`is_bundle_name`) — a foreign `.json` in the directory is not a
    // bundle. Newest-last by name (names begin with the UTC timestamp;
    // 1-second resolution). Per-entry read errors fail the section closed:
    // an inventory that silently dropped entries could under-report.
    // An incident-inventory failure marks the section unavailable but must
    // NOT discard the run counts already soundly computed above — zeroing a
    // known failed_in_window would be its own smoothed-over story.
    let runs_in_window = sched_runs.len() as u64;
    let unavailable =
        |note: String, paused: Vec<String>, failures: Vec<BriefSchedulerFailureEntry>| {
            BriefSchedulerSection {
                availability: SectionAvailability::Unavailable,
                note: Some(note),
                scheduled_pipelines: scheduled.len() as u64,
                paused,
                consecutive_failures: failures,
                runs_in_window,
                failed_in_window,
                incident_count: 0,
                latest_incident: None,
            }
        };
    let incidents_dir = rocky_dir.join("incidents");
    if let Ok(meta) = std::fs::symlink_metadata(&incidents_dir)
        && meta.file_type().is_symlink()
    {
        return unavailable(
            format!(
                "{} is a symlink; refusing to read through it",
                incidents_dir.display()
            ),
            paused,
            failures,
        );
    }
    let (incident_count, latest_incident) = match std::fs::read_dir(&incidents_dir) {
        Ok(entries) => {
            let mut names: Vec<String> = Vec::new();
            for entry in entries {
                let entry = match entry {
                    Ok(e) => e,
                    Err(e) => {
                        return unavailable(
                            format!("incidents directory unreadable: {e}"),
                            paused,
                            failures,
                        );
                    }
                };
                // Regular files only — a directory or symlink wearing a
                // bundle-shaped name is not a bundle.
                let is_file = match entry.file_type() {
                    Ok(ft) => ft.is_file(),
                    Err(e) => {
                        return unavailable(
                            format!("incidents directory unreadable: {e}"),
                            paused,
                            failures,
                        );
                    }
                };
                if is_file
                    && let Some(name) = entry.file_name().to_str()
                    && rocky_core::schedule::incidents::is_bundle_name(name)
                {
                    names.push(name.to_string());
                }
            }
            names.sort();
            // Project-relative (`.rocky/incidents/<name>`): directly openable
            // from the project root, host-portable, and no absolute-path
            // disclosure on the MCP surface that reuses this projection.
            let latest = names.last().map(|n| format!(".rocky/incidents/{n}"));
            (names.len() as u64, latest)
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => (0, None),
        Err(e) => {
            return unavailable(
                format!("incidents directory unreadable: {e}"),
                paused,
                failures,
            );
        }
    };

    BriefSchedulerSection {
        availability: SectionAvailability::Available,
        note: None,
        scheduled_pipelines: scheduled.len() as u64,
        paused,
        consecutive_failures: failures,
        runs_in_window,
        failed_in_window,
        incident_count,
        latest_incident,
    }
}

/// Render the digest as a Slack/email-ready Markdown document.
fn render_markdown(out: &BriefOutput) -> String {
    let mut s = String::new();
    s.push_str("# Rocky estate brief\n\n");
    let window = match &out.since_timestamp {
        Some(from) => format!("{from} → {}", out.generated_at),
        None => format!("all history → {}", out.generated_at),
    };
    s.push_str(&format!(
        "_Window: {window}  (mode: {})_\n",
        plain(&out.since_mode)
    ));

    // Needs you — escalations first: this is the point of the digest.
    s.push_str("\n## Needs you\n");
    match out.escalations.availability {
        SectionAvailability::Available => {
            s.push_str(&format!(
                "{} decision(s) awaiting review (ranked by {}):\n",
                out.escalations.total, out.escalations.ranking
            ));
            for d in &out.escalations.pending {
                s.push_str(&format!(
                    "- {}/{} `{}` — {} (plan {}, {}) [decision {}]\n",
                    plain(&d.principal),
                    plain(&d.capability),
                    d.model,
                    d.reason,
                    short(&d.plan_id),
                    rule_label(d.rule_id),
                    short(&d.decision_ref),
                ));
            }
        }
        _ => s.push_str(&section_status(
            &out.escalations.availability,
            &out.escalations.note,
        )),
    }

    // Agent activity.
    s.push_str("\n## Agent activity\n");
    match out.agent_activity.availability {
        SectionAvailability::Available => {
            s.push_str(&format!(
                "{} policy evaluation(s): {} allow · {} review · {} deny\n",
                out.agent_activity.total,
                out.agent_activity.allow,
                out.agent_activity.require_review,
                out.agent_activity.deny,
            ));
            for p in &out.agent_activity.by_principal {
                s.push_str(&format!(
                    "- {}: {} ({} allow, {} review, {} deny)\n",
                    plain(&p.principal),
                    p.total,
                    p.allow,
                    p.require_review,
                    p.deny,
                ));
            }
            s.push_str("\nDecisions:\n");
            for d in &out.agent_activity.decisions {
                // An evaluation prints its policy verdict. Any other row
                // prints its KIND, with the recorded effect beside it, so a
                // freeze never reads as a DENY (#2043).
                let verdict = match d.kind {
                    BriefDecisionKind::Evaluation => plain(&d.effect).to_uppercase(),
                    BriefDecisionKind::VerifyAfterCustody
                    | BriefDecisionKind::Freeze
                    | BriefDecisionKind::Unfreeze
                    | BriefDecisionKind::Approval => {
                        format!("{} [effect {}]", plain(&d.kind), plain(&d.effect))
                    }
                };
                s.push_str(&format!(
                    "- {}  {}/{} `{}` {} ({}) — plan {}\n",
                    d.timestamp,
                    plain(&d.principal),
                    plain(&d.capability),
                    d.model,
                    verdict,
                    rule_label(d.rule_id),
                    short(&d.plan_id),
                ));
            }
        }
        _ => s.push_str(&section_status(
            &out.agent_activity.availability,
            &out.agent_activity.note,
        )),
    }

    // Runs.
    s.push_str("\n## Runs\n");
    if let Some(note) = out.run_scope.note() {
        s.push_str(&format!("({note})\n"));
    }
    match out.runs.availability {
        SectionAvailability::Available => {
            s.push_str(&format!(
                "{} run(s): {} ok · {} partial · {} failed\n",
                out.runs.total, out.runs.succeeded, out.runs.partial_failure, out.runs.failed,
            ));
            if out.runs.attention.is_empty() {
                s.push_str("No runs need attention.\n");
            } else {
                s.push_str("\nNeeds attention:\n");
                for r in &out.runs.attention {
                    let failed: Vec<String> = r
                        .failed_models
                        .iter()
                        .map(|m| format!("{} ({})", m.model_name, m.status))
                        .collect();
                    let failed = if failed.is_empty() {
                        "—".to_string()
                    } else {
                        failed.join(", ")
                    };
                    s.push_str(&format!(
                        "- {}  {}  (started {}) — failed: {} [run {}]\n",
                        r.run_id, r.status, r.started_at, failed, r.run_id,
                    ));
                }
            }
        }
        _ => s.push_str(&section_status(&out.runs.availability, &out.runs.note)),
    }

    // Drift.
    s.push_str("\n## Drift\n");
    match out.drift.availability {
        SectionAvailability::Available => {
            for e in &out.drift.events {
                s.push_str(&format!(
                    "- {}  {} [graph {}]\n",
                    e.timestamp,
                    e.change,
                    short(&e.graph_hash)
                ));
            }
        }
        _ => s.push_str(&section_status(&out.drift.availability, &out.drift.note)),
    }

    // Freshness.
    s.push_str("\n## Freshness\n");
    match out.freshness.availability {
        SectionAvailability::Available => {
            for f in &out.freshness.models {
                s.push_str(&format!(
                    "- {}  lag {}s (observed {}) [run {}]\n",
                    f.model_name, f.freshness_lag_seconds, f.observed_at, f.run_id,
                ));
            }
        }
        _ => s.push_str(&section_status(
            &out.freshness.availability,
            &out.freshness.note,
        )),
    }

    // Quality.
    s.push_str("\n## Quality\n");
    match out.quality.availability {
        SectionAvailability::Available => {
            for q in &out.quality.models {
                let nulls = q
                    .max_null_rate
                    .map(|r| format!(", max null {:.1}%", r * 100.0))
                    .unwrap_or_default();
                s.push_str(&format!(
                    "- {}  {} rows{} (observed {}) [run {}]\n",
                    q.model_name, q.row_count, nulls, q.observed_at, q.run_id,
                ));
            }
        }
        _ => s.push_str(&section_status(
            &out.quality.availability,
            &out.quality.note,
        )),
    }

    // Cost.
    s.push_str("\n## Cost\n");
    match out.cost.availability {
        SectionAvailability::Available => {
            let total = out
                .cost
                .total_cost_usd
                .map(|c| format!("${c:.6}"))
                .unwrap_or_else(|| "n/a".to_string());
            s.push_str(&format!(
                "{} run(s), total {} / {}ms\n",
                out.cost.run_count, total, out.cost.total_duration_ms,
            ));
            if let Some(a) = &out.cost.adapter_type {
                s.push_str(&format!("adapter: {a}\n"));
            }
            if let Some(b) = &out.cost.budget {
                s.push_str(&format!(
                    "budget: ${:.2}/run ceiling — {} run(s) over budget\n",
                    b.max_usd_per_run, b.runs_over_budget,
                ));
            }
            for r in &out.cost.per_run {
                let cost = r
                    .cost_usd
                    .map(|c| format!("${c:.6}"))
                    .unwrap_or_else(|| "n/a".to_string());
                s.push_str(&format!(
                    "- {}  {} / {}ms [run {}]\n",
                    r.run_id, cost, r.duration_ms, r.run_id,
                ));
            }
            if let Some(note) = &out.cost.note {
                s.push_str(&format!("_{note}_\n"));
            }
        }
        _ => s.push_str(&section_status(&out.cost.availability, &out.cost.note)),
    }

    // Autonomy — budget degradations + freezes. These are escalation classes:
    // a degraded rule or an active freeze is a change in the estate's posture.
    s.push_str("\n## Autonomy\n");
    match out.autonomy.availability {
        SectionAvailability::Available => {
            // With a note set, an empty list may mean "not counted" (a remote
            // ledger mirror, no rocky.toml), so it is not printed as an all-clear.
            if out.autonomy.degraded_rules.is_empty() {
                if out.autonomy.note.is_none() {
                    s.push_str("No autonomy budgets exhausted.\n");
                }
            } else {
                s.push_str("Budget-exhausted rules (auto-degraded to require_review):\n");
                for r in &out.autonomy.degraded_rules {
                    s.push_str(&format!(
                        "- rule {} — {}/{} verify-after failures in {} [degraded to require_review]\n",
                        r.rule_id, r.failures, r.limit, r.window,
                    ));
                }
            }
            if out.autonomy.active_freezes.is_empty() {
                s.push_str("No active policy freezes.\n");
            } else {
                s.push_str("Active policy freezes (forcing deny):\n");
                for f in &out.autonomy.active_freezes {
                    s.push_str(&format!(
                        "- {} on scope `{}` (since {}) [freeze {}]\n",
                        plain(&f.principal),
                        f.scope,
                        f.frozen_at,
                        short(&f.plan_id),
                    ));
                }
            }
            if let Some(note) = &out.autonomy.note {
                s.push_str(&format!("_{note}_\n"));
            }
        }
        _ => s.push_str(&section_status(
            &out.autonomy.availability,
            &out.autonomy.note,
        )),
    }

    // Scheduler — the resident scheduler's posture: holds, failure streaks,
    // window activity, and the incident spool.
    s.push_str("\n## Scheduler\n");
    match out.scheduler.availability {
        SectionAvailability::Available => {
            s.push_str(&format!(
                "{} scheduled pipeline(s); {} scheduler run(s) in window · {} failed\n",
                out.scheduler.scheduled_pipelines,
                out.scheduler.runs_in_window,
                out.scheduler.failed_in_window,
            ));
            if !out.scheduler.paused.is_empty() {
                s.push_str(&format!("Paused: {}\n", out.scheduler.paused.join(", ")));
            }
            for f in &out.scheduler.consecutive_failures {
                s.push_str(&format!(
                    "- {} — {} consecutive failure(s)\n",
                    f.pipeline, f.consecutive_failures,
                ));
            }
            if out.scheduler.incident_count > 0 {
                s.push_str(&format!(
                    "{} incident bundle(s) on disk{}\n",
                    out.scheduler.incident_count,
                    out.scheduler
                        .latest_incident
                        .as_deref()
                        .map(|p| format!(" — latest: {p}"))
                        .unwrap_or_default(),
                ));
            }
            if let Some(note) = &out.scheduler.note {
                s.push_str(&format!("_{note}_\n"));
            }
        }
        _ => s.push_str(&section_status(
            &out.scheduler.availability,
            &out.scheduler.note,
        )),
    }

    s
}

fn rule_label(rule_id: Option<usize>) -> String {
    rule_id.map_or_else(|| "default posture".to_string(), |r| format!("rule {r}"))
}

/// Markdown line for a non-available section: the marker plus any note.
fn section_status(availability: &SectionAvailability, note: &Option<String>) -> String {
    let marker = match availability {
        SectionAvailability::Available => "available",
        SectionAvailability::NoData => "no data in window",
        SectionAvailability::Unavailable => "unavailable",
    };
    match note {
        Some(n) => format!("_{marker}: {n}_\n"),
        None => format!("_{marker}_\n"),
    }
}

#[cfg(test)]
mod tests {
    /// #1727. A degraded digest must not consume the `--since last` window.
    ///
    /// `run_brief` emits, then bails on `config_error`, then advances the
    /// cursor. The order is the whole behaviour: if the bail moved below the
    /// advance, a project with a broken `rocky.toml` would consume its window
    /// on every run, and the six sections it COULD render would be silently
    /// skipped for the next reader too — the exact silent-skip #1727 exists to
    /// stop.
    ///
    /// Asserted over this file's own source because `run_brief` reads the
    /// process cwd and prints to stdout, so no unit test reaches it — the same
    /// shape `run.rs` uses for its stamp-ordering guards. The claim was a
    /// comment with nothing behind it until this test.
    ///
    /// Every `find` takes the FIRST occurrence, which is the production site.
    #[test]
    fn a_degraded_digest_bails_before_the_cursor_advances() {
        let source = include_str!("brief.rs");
        let emit = source
            .find("emit(&output, json)?;")
            .expect("run_brief no longer emits before deciding; re-anchor this test");
        let bail = source
            .find("if let Some(err) = &output.config_error {")
            .expect("the degraded-digest refusal is gone — see #1727");
        let advance = source
            .find(".set_last_brief_at(now)")
            .expect("the cursor advance moved; re-anchor this test");

        assert!(
            emit < bail,
            "the digest must be emitted BEFORE the refusal, or a wrapper parsing \
             stdout loses the six sections that did render (#1727)"
        );
        assert!(
            bail < advance,
            "a degraded digest must not advance the `--since last` cursor: the \
             sections it could not render would be silently skipped for the next \
             reader too (#1727)"
        );
    }

    use super::*;
    use chrono::TimeZone;
    use rocky_core::config::PolicyCapability;
    use rocky_core::state::ModelExecution;

    fn ts(h: u32) -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2026, 7, 7, h, 0, 0).unwrap()
    }

    fn decision(
        h: u32,
        principal: PolicyPrincipal,
        effect: PolicyEffect,
        model: &str,
        rule_id: Option<usize>,
    ) -> PolicyDecisionRecord {
        PolicyDecisionRecord {
            approval: None,
            seq: 0,
            keys_recorded: false,
            fail_closed: false,
            models: Vec::new(),
            timestamp: ts(h),
            plan_id: format!("plan-{model}-{h}"),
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

    fn exec(name: &str, status: &str) -> ModelExecution {
        ModelExecution {
            failure: None,
            reused_from_run_id: None,
            row_count: None,
            model_name: name.to_string(),
            started_at: ts(1),
            finished_at: ts(1),
            duration_ms: 10,
            rows_affected: Some(1),
            status: status.to_string(),
            sql_hash: "h".to_string(),
            skip_hash: None,
            upstream_freshness: None,
            bytes_scanned: None,
            bytes_written: None,
            egress_bytes: None,
            tenant: None,
            recipe_hash: None,
            input_hash: None,
            input_proof_class: None,
            env_hash: None,
            hash_scheme: None,
            output_column_hashes: None,
            attempts: Vec::new(),
            output_version: None,
            stored_bytes: None,
            upstream_reads: None,
            output_target: None,
            due_at: None,
            wait_for_upstream_ms: None,
        }
    }

    fn run(id: &str, status: RunStatus, models: Vec<ModelExecution>) -> RunRecord {
        RunRecord {
            actor: None,
            model_decisions: Vec::new(),
            run_id: id.to_string(),
            started_at: ts(2),
            finished_at: ts(3),
            status,
            models_executed: models,
            trigger: RunTrigger::Manual,
            config_hash: "c".to_string(),
            triggering_identity: None,
            session_source: rocky_core::state::SessionSource::Cli,
            git_commit: None,
            git_branch: None,
            idempotency_key: None,
            target_catalog: None,
            hostname: "host".to_string(),
            rocky_version: "0.0.0-test".to_string(),
            check_outcomes: Vec::new(),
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
    fn in_window_admits_all_when_unbounded() {
        assert!(in_window(ts(1), None));
        assert!(in_window(ts(1), Some(ts(1))));
        assert!(!in_window(ts(1), Some(ts(2))));
    }

    #[test]
    fn agent_activity_counts_by_effect_and_principal() {
        let d = [
            decision(
                9,
                PolicyPrincipal::Agent,
                PolicyEffect::Deny,
                "fct_orders",
                Some(0),
            ),
            decision(
                10,
                PolicyPrincipal::Agent,
                PolicyEffect::Allow,
                "bronze",
                Some(1),
            ),
            decision(
                11,
                PolicyPrincipal::Agent,
                PolicyEffect::RequireReview,
                "dim_customer",
                None,
            ),
            decision(
                12,
                PolicyPrincipal::Human,
                PolicyEffect::Allow,
                "x",
                Some(2),
            ),
        ];
        let refs: Vec<&PolicyDecisionRecord> = d.iter().collect();
        let section = build_agent_activity(&refs);
        assert_eq!(section.availability, SectionAvailability::Available);
        assert_eq!(section.total, 4);
        assert_eq!(section.allow, 2);
        assert_eq!(section.require_review, 1);
        assert_eq!(section.deny, 1);
        // Two principals, human before agent.
        assert_eq!(section.by_principal.len(), 2);
        assert_eq!(section.by_principal[0].principal, PolicyPrincipal::Human);
        assert_eq!(section.by_principal[1].principal, PolicyPrincipal::Agent);
        let agent = &section.by_principal[1];
        assert_eq!(agent.total, 3);
        assert_eq!(agent.allow, 1);
        assert_eq!(agent.require_review, 1);
        assert_eq!(agent.deny, 1);
    }

    /// #2043: the counters count policy EVALUATIONS only. A freeze is
    /// recorded as `deny`, an unfreeze as `allow`, and a failed post-apply
    /// verification as `deny`; none is a policy decision, so none moves a
    /// counter. All of them stay in the list, labelled with their kind.
    #[test]
    fn agent_activity_counts_evaluations_only_and_lists_every_row_with_its_kind() {
        let evaluation = decision(9, PolicyPrincipal::Agent, PolicyEffect::Allow, "a", None);
        let mut freeze = decision(10, PolicyPrincipal::Human, PolicyEffect::Deny, "b", None);
        freeze.plan_id = format!("{}models/b", rocky_core::policy::FREEZE_PLAN_PREFIX);
        let mut unfreeze = decision(11, PolicyPrincipal::Human, PolicyEffect::Allow, "b", None);
        unfreeze.plan_id = format!("{}models/b", rocky_core::policy::UNFREEZE_PLAN_PREFIX);
        let mut verification = decision(12, PolicyPrincipal::Agent, PolicyEffect::Deny, "c", None);
        verification.verify_after = vec!["not_null_id".to_string()];
        // C2-P0: a person's `rocky review --approve` row is an `allow` that
        // is a sign-off, not a policy verdict.
        let mut approval = decision(13, PolicyPrincipal::Human, PolicyEffect::Allow, "d", None);
        approval.approval = Some(rocky_core::state::ApprovalCustody {
            channel: Some(rocky_core::state::SessionSource::Cli),
            base_ref: "HEAD".to_string(),
            breaking_change_count: 0,
        });
        let rows = [evaluation, freeze, unfreeze, verification, approval];
        let refs: Vec<&PolicyDecisionRecord> = rows.iter().collect();

        let section = build_agent_activity(&refs);

        assert_eq!(section.availability, SectionAvailability::Available);
        assert_eq!(section.total, 1, "only the evaluation is counted");
        assert_eq!(section.allow, 1);
        assert_eq!(section.require_review, 0);
        assert_eq!(
            section.deny, 0,
            "no freeze or failed check is a policy deny"
        );
        assert_eq!(
            section.by_principal.len(),
            1,
            "the human only froze and unfroze"
        );
        assert_eq!(section.by_principal[0].principal, PolicyPrincipal::Agent);
        assert_eq!(section.by_principal[0].total, 1);
        assert_eq!(section.by_principal[0].deny, 0);
        let kinds: Vec<BriefDecisionKind> = section.decisions.iter().map(|d| d.kind).collect();
        assert_eq!(
            kinds,
            vec![
                BriefDecisionKind::Evaluation,
                BriefDecisionKind::Freeze,
                BriefDecisionKind::Unfreeze,
                BriefDecisionKind::VerifyAfterCustody,
                BriefDecisionKind::Approval,
            ],
            "every row is listed, labelled with its kind"
        );
    }

    /// The text brief prints the KIND on a row that is not an evaluation, so
    /// a freeze never reads as `DENY` (#2043, decided 2026-09-30).
    #[test]
    fn text_brief_labels_non_evaluation_rows_by_kind() {
        let evaluation = decision(9, PolicyPrincipal::Agent, PolicyEffect::Deny, "a", None);
        let mut freeze = decision(10, PolicyPrincipal::Human, PolicyEffect::Deny, "b", None);
        freeze.plan_id = format!("{}models/b", rocky_core::policy::FREEZE_PLAN_PREFIX);
        let rows = [evaluation, freeze];
        let refs: Vec<&PolicyDecisionRecord> = rows.iter().collect();
        let section = build_agent_activity(&refs);
        let mut out = empty_brief(ts(12), BriefSince::Hours24, None, "not wired");
        out.agent_activity = section;

        let text = render_markdown(&out);

        let lines: Vec<&str> = text.lines().collect();
        let eval_line = lines
            .iter()
            .find(|l| l.contains("`a`"))
            .expect("evaluation row");
        let freeze_line = lines
            .iter()
            .find(|l| l.contains("`b`"))
            .expect("freeze row");
        assert!(eval_line.contains(" DENY "), "{eval_line}");
        assert!(
            freeze_line.contains("freeze [effect deny]"),
            "{freeze_line}"
        );
        assert!(!freeze_line.contains("DENY"), "{freeze_line}");
        assert!(
            text.contains("1 policy evaluation(s): 0 allow · 0 review · 1 deny"),
            "{text}"
        );
    }

    #[test]
    fn agent_activity_empty_is_no_data() {
        let section = build_agent_activity(&[]);
        assert_eq!(section.availability, SectionAvailability::NoData);
        assert!(section.note.is_some());
    }

    /// Create the plan file the escalation filter probes for, so a synthetic
    /// decision row renders as an approvable escalation.
    fn seed_plan_file(root: &std::path::Path, plan_id: &str) {
        let dir = root.join(".rocky").join("plans");
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join(format!("{plan_id}.json")), "{}").unwrap();
    }

    /// Write the sign-off marker `rocky review --approve` would leave — a
    /// well-formed one, since the reviewed-filter parses and matches it.
    fn seed_review_marker(root: &std::path::Path, plan_id: &str) {
        crate::commands::review::write_test_review_marker(root, plan_id);
    }

    #[test]
    fn escalations_only_require_review() {
        let root = tempfile::tempdir().unwrap();
        let d = [
            decision(
                9,
                PolicyPrincipal::Agent,
                PolicyEffect::Deny,
                "fct_orders",
                Some(0),
            ),
            decision(
                11,
                PolicyPrincipal::Agent,
                PolicyEffect::RequireReview,
                "dim_customer",
                None,
            ),
        ];
        seed_plan_file(root.path(), &d[0].plan_id);
        seed_plan_file(root.path(), &d[1].plan_id);
        let refs: Vec<&PolicyDecisionRecord> = d.iter().collect();
        let section = build_escalations(root.path(), &refs);
        assert_eq!(section.availability, SectionAvailability::Available);
        assert_eq!(section.total, 1);
        assert_eq!(section.pending[0].model, "dim_customer");
        // The pending entry carries its ledger citations.
        assert!(section.pending[0].decision_ref.contains("dim_customer"));
        assert!(section.pending[0].plan_id.contains("dim_customer"));
    }

    /// FIX: "Needs you" reports the *outstanding* workload, not history — it
    /// must agree with the review queue's selection: dedup to the newest row
    /// per `(plan_id, model)`, drop already-approved plans, and drop
    /// decision-only custody rows with no persisted plan.
    #[test]
    fn escalations_drop_reviewed_plans_planless_rows_and_duplicates() {
        let root = tempfile::tempdir().unwrap();
        let mut approved = decision(
            8,
            PolicyPrincipal::Agent,
            PolicyEffect::RequireReview,
            "fct_orders",
            Some(0),
        );
        approved.plan_id = "planApproved".to_string();
        seed_plan_file(root.path(), "planApproved");
        seed_review_marker(root.path(), "planApproved");

        let mut draft = decision(
            9,
            PolicyPrincipal::Agent,
            PolicyEffect::RequireReview,
            "orders_daily",
            None,
        );
        draft.plan_id = "draft:orders_daily".to_string();

        let mut pending_old = decision(
            10,
            PolicyPrincipal::Agent,
            PolicyEffect::RequireReview,
            "dim_customer",
            None,
        );
        pending_old.plan_id = "planPending".to_string();
        let mut pending_new = decision(
            11,
            PolicyPrincipal::Agent,
            PolicyEffect::RequireReview,
            "dim_customer",
            None,
        );
        pending_new.plan_id = "planPending".to_string();
        seed_plan_file(root.path(), "planPending");

        let d = [approved, draft, pending_old, pending_new];
        let refs: Vec<&PolicyDecisionRecord> = d.iter().collect();
        let section = build_escalations(root.path(), &refs);

        // One outstanding escalation: the newest planPending/dim_customer row.
        assert_eq!(section.total, 1, "pending: {:?}", section.pending);
        assert_eq!(section.pending[0].plan_id, "planPending");
        assert_eq!(section.pending[0].timestamp, ts(11).to_rfc3339());
        // The history counts are the agent-activity section's job and stay raw.
        let activity = build_agent_activity(&refs);
        assert_eq!(activity.require_review, 4);
    }

    #[test]
    fn runs_surface_failed_models_with_run_id() {
        let ok = run("run-ok", RunStatus::Success, vec![exec("a", "success")]);
        let partial = run(
            "run-partial",
            RunStatus::PartialFailure,
            vec![exec("good", "success"), exec("bad", "failed")],
        );
        let refs = [&ok, &partial];
        let section = build_runs(&refs);
        assert_eq!(section.availability, SectionAvailability::Available);
        assert_eq!(section.total, 2);
        assert_eq!(section.succeeded, 1);
        assert_eq!(section.partial_failure, 1);
        // Only the partial run needs attention, and it cites its run_id +
        // the failed model.
        assert_eq!(section.attention.len(), 1);
        assert_eq!(section.attention[0].run_id, "run-partial");
        assert_eq!(section.attention[0].failed_models.len(), 1);
        assert_eq!(section.attention[0].failed_models[0].model_name, "bad");
    }

    #[test]
    fn runs_empty_is_no_data() {
        let section = build_runs(&[]);
        assert_eq!(section.availability, SectionAvailability::NoData);
    }

    #[test]
    fn markdown_leads_with_needs_you_and_cites() {
        let root = tempfile::tempdir().unwrap();
        let d = [decision(
            11,
            PolicyPrincipal::Agent,
            PolicyEffect::RequireReview,
            "dim_customer",
            Some(3),
        )];
        seed_plan_file(root.path(), &d[0].plan_id);
        let refs: Vec<&PolicyDecisionRecord> = d.iter().collect();
        let out = BriefOutput {
            version: "0".to_string(),
            command: "brief".to_string(),
            generated_at: ts(12).to_rfc3339(),
            since_mode: BriefSinceMode::Hours24,
            since_timestamp: Some(ts(1).to_rfc3339()),
            config_error: None,
            agent_activity: build_agent_activity(&refs),
            escalations: build_escalations(root.path(), &refs),
            runs: build_runs(&[]),
            drift: BriefDriftSection {
                availability: SectionAvailability::Unavailable,
                note: Some("not wired".to_string()),
                events: Vec::new(),
            },
            freshness: BriefFreshnessSection {
                availability: SectionAvailability::NoData,
                note: None,
                models: Vec::new(),
            },
            quality: BriefQualitySection {
                availability: SectionAvailability::NoData,
                note: None,
                models: Vec::new(),
            },
            cost: BriefCostSection {
                availability: SectionAvailability::NoData,
                note: None,
                adapter_type: None,
                run_count: 0,
                total_cost_usd: None,
                total_duration_ms: 0,
                total_bytes_scanned: None,
                per_run: Vec::new(),
                budget: None,
            },
            autonomy: BriefAutonomySection {
                availability: SectionAvailability::NoData,
                note: None,
                degraded_rules: Vec::new(),
                active_freezes: Vec::new(),
            },
            scheduler: BriefSchedulerSection {
                availability: SectionAvailability::NoData,
                note: None,
                scheduled_pipelines: 0,
                paused: Vec::new(),
                consecutive_failures: Vec::new(),
                runs_in_window: 0,
                failed_in_window: 0,
                incident_count: 0,
                latest_incident: None,
            },
            run_scope: ProductionRunScope::default(),
        };
        let md = render_markdown(&out);
        assert!(md.starts_with("# Rocky estate brief"));
        assert!(md.contains("## Needs you"));
        assert!(md.contains("dim_customer"));
        assert!(md.contains("rule 3"));
        // Drift fails closed, not silently.
        assert!(md.contains("unavailable: not wired"));
    }

    /// FIX: escalations are a current-state projection — a still-pending
    /// escalation raised BEFORE the `--since` window must not vanish from
    /// the digest ("Needs you" and `rocky review --queue` must agree; the
    /// queue ranks staleness UP). History sections stay windowed.
    #[test]
    fn escalations_survive_the_since_window() {
        let root = tempfile::tempdir().unwrap();
        let state_path = root.path().join("state.redb");
        let stale = decision(
            1,
            PolicyPrincipal::Agent,
            PolicyEffect::RequireReview,
            "fct_orders",
            None,
        );
        {
            let store = rocky_core::state::StateStore::open(&state_path).unwrap();
            store.record_policy_decision(&stale).unwrap();
        }
        seed_plan_file(root.path(), &stale.plan_id);

        // `now` is days after the decision, so the 24h window excludes it.
        let now = ts(1) + Duration::days(3);
        let out = compute_brief(
            root.path(),
            &state_path,
            &root.path().join("rocky.toml"),
            BriefSince::Hours24,
            now,
        )
        .unwrap();

        assert_eq!(
            out.escalations.total, 1,
            "a pending escalation older than the window must still surface"
        );
        assert_eq!(out.escalations.pending[0].model, "fct_orders");
        // The windowed history sections do NOT admit the old row.
        assert_eq!(
            out.agent_activity.total, 0,
            "agent activity reports the window, not all history"
        );
    }

    /// Load a fixture `rocky.toml` the way `compute_brief` does, so the
    /// section tests drive the builders with the same `Option<&RockyConfig>`
    /// the production caller passes.
    fn loaded(config: &Path) -> RockyConfig {
        load_optional_project_config(Some(config))
            .expect("the fixture config must load")
            .expect("the fixture config must exist")
    }

    /// Scheduler-section fixture: a config with two scheduled pipelines and
    /// one unscheduled, returning the config path.
    fn scheduler_project(tmp: &tempfile::TempDir) -> std::path::PathBuf {
        let config = tmp.path().join("rocky.toml");
        std::fs::write(
            &config,
            "[adapter]\ntype = \"duckdb\"\npath = \"x.duckdb\"\n\n\
             [pipeline.alpha]\ntype = \"transformation\"\nmodels = \"models/**\"\n\n\
             [pipeline.alpha.target.governance]\nauto_create_schemas = true\n\n\
             [pipeline.alpha.schedule]\ncron = \"* * * * *\"\ntimezone = \"UTC\"\n\n\
             [pipeline.beta]\ntype = \"transformation\"\nmodels = \"models/**\"\n\n\
             [pipeline.beta.target.governance]\nauto_create_schemas = true\n\n\
             [pipeline.beta.schedule]\ncron = \"0 * * * *\"\ntimezone = \"UTC\"\n\n\
             [pipeline.gamma]\ntype = \"transformation\"\nmodels = \"models/**\"\n\n\
             [pipeline.gamma.target.governance]\nauto_create_schemas = true\n",
        )
        .unwrap();
        config
    }

    /// The full projection: holds and failure streaks from the cursors,
    /// scheduler-spawned runs (schedule AND webhook triggers) from the window,
    /// manual runs excluded, skip statuses not counted as failures, and the
    /// incident spool surfaced with its newest bundle.
    #[test]
    fn scheduler_section_projects_holds_streaks_window_and_incidents() {
        let tmp = tempfile::tempdir().unwrap();
        let config = scheduler_project(&tmp);
        let state_path = tmp.path().join("state.redb");
        let store = StateStore::open(&state_path).unwrap();

        let paused_rec = rocky_core::schedule::record::ScheduleStateRecord {
            paused: true,
            ..Default::default()
        };
        store.put_schedule_state("alpha", &paused_rec).unwrap();
        let failing_rec = rocky_core::schedule::record::ScheduleStateRecord {
            consecutive_failures: 3,
            ..Default::default()
        };
        store.put_schedule_state("beta", &failing_rec).unwrap();

        let mut sched_fail = run("r1", RunStatus::Failure, vec![]);
        sched_fail.trigger = RunTrigger::Schedule;
        let mut hook_ok = run("r2", RunStatus::Success, vec![]);
        hook_ok.trigger = RunTrigger::Webhook;
        let mut sched_skip = run("r3", RunStatus::SkippedIdempotent, vec![]);
        sched_skip.trigger = RunTrigger::Schedule;
        let manual_fail = run("r4", RunStatus::Failure, vec![]);
        for r in [&sched_fail, &hook_ok, &sched_skip, &manual_fail] {
            store.record_run(r).unwrap();
        }

        let rocky_dir = tmp.path().join(".rocky");
        let incidents = rocky_dir.join("incidents");
        std::fs::create_dir_all(&incidents).unwrap();
        std::fs::write(incidents.join("20260101T000000Z-beta-aaaaaaaa.json"), "{}").unwrap();
        std::fs::write(incidents.join("20260102T000000Z-beta-bbbbbbbb.json"), "{}").unwrap();
        std::fs::write(incidents.join("notes.txt"), "ignored").unwrap();

        let s = build_scheduler(
            Some(&loaded(&config)),
            &store,
            Some(ts(1)),
            &rocky_dir,
            MAX_HISTORY_SCAN,
        );
        assert!(matches!(s.availability, SectionAvailability::Available));
        assert_eq!(s.scheduled_pipelines, 2, "gamma has no [schedule]");
        assert_eq!(s.paused, vec!["alpha".to_string()]);
        assert_eq!(s.consecutive_failures.len(), 1);
        assert_eq!(s.consecutive_failures[0].pipeline, "beta");
        assert_eq!(s.consecutive_failures[0].consecutive_failures, 3);
        assert_eq!(
            s.runs_in_window, 3,
            "schedule + webhook + skipped; manual excluded"
        );
        assert_eq!(s.failed_in_window, 1, "skip statuses are not failures");
        assert_eq!(s.incident_count, 2, "non-json files ignored");
        assert_eq!(
            s.latest_incident.as_deref(),
            Some(".rocky/incidents/20260102T000000Z-beta-bbbbbbbb.json"),
            "project-relative, never an absolute host path"
        );

        // The markdown surfaces the hold and the streak.
        let mut out = empty_brief(ts(12), BriefSince::Hours24, Some(ts(1)), "x");
        out.scheduler = s;
        let md = render_markdown(&out);
        assert!(md.contains("## Scheduler"), "{md}");
        assert!(md.contains("Paused: alpha"), "{md}");
        assert!(md.contains("beta — 3 consecutive failure(s)"), "{md}");
        assert!(md.contains("2 incident bundle(s)"), "{md}");
    }

    /// #1727. No `[schedule]` block anywhere is an honest `scheduled_pipelines:
    /// 0`, NOT a short circuit.
    ///
    /// The old `NoData` early return skipped the incident inventory and the
    /// `Schedule|Webhook` run scan below it. Webhook ingress needs no
    /// `[schedule]` — it admits any pipeline in `config.pipelines` — and a
    /// failed webhook demand writes an incident bundle, so a webhook-only
    /// project reported "no data in window" with `incident_count: 0` while its
    /// incident directory held bundles.
    #[test]
    fn scheduler_section_is_no_data_without_schedules() {
        let tmp = tempfile::tempdir().unwrap();
        let config = tmp.path().join("rocky.toml");
        std::fs::write(
            &config,
            "[adapter]\ntype = \"duckdb\"\npath = \"x.duckdb\"\n\n\
             [pipeline.gamma]\ntype = \"transformation\"\nmodels = \"models/**\"\n\n\
             [pipeline.gamma.target.governance]\nauto_create_schemas = true\n",
        )
        .unwrap();
        let state_path = tmp.path().join("state.redb");
        let store = StateStore::open(&state_path).unwrap();
        let s = build_scheduler(
            Some(&loaded(&config)),
            &store,
            None,
            &tmp.path().join(".rocky"),
            MAX_HISTORY_SCAN,
        );
        assert!(
            matches!(s.availability, SectionAvailability::Available),
            "an unscheduled project is answerable, not unanswerable: {s:?}"
        );
        assert_eq!(s.scheduled_pipelines, 0);
        assert_eq!(s.incident_count, 0, "no bundles were written");
    }

    /// #1727, the case the early return hid: a webhook-only project. No
    /// `[schedule]` anywhere, and an incident bundle on disk.
    #[test]
    fn a_webhook_only_project_still_counts_its_incidents() {
        let tmp = tempfile::tempdir().unwrap();
        let config = tmp.path().join("rocky.toml");
        std::fs::write(
            &config,
            "[adapter]\ntype = \"duckdb\"\npath = \"x.duckdb\"\n\n\
             [pipeline.gamma]\ntype = \"transformation\"\nmodels = \"models/**\"\n\n\
             [pipeline.gamma.target.governance]\nauto_create_schemas = true\n",
        )
        .unwrap();
        let state_path = tmp.path().join("state.redb");
        let store = StateStore::open(&state_path).unwrap();

        let rocky_dir = tmp.path().join(".rocky");
        let incidents = rocky_dir.join("incidents");
        std::fs::create_dir_all(&incidents).unwrap();
        // A name the incident writer itself produces.
        let bundle = "20260906T120000Z-gamma-webhook.json";
        assert!(
            rocky_core::schedule::incidents::is_bundle_name(bundle),
            "precondition: the fixture uses a real bundle name"
        );
        std::fs::write(incidents.join(bundle), "{}").unwrap();

        let s = build_scheduler(
            Some(&loaded(&config)),
            &store,
            None,
            &rocky_dir,
            MAX_HISTORY_SCAN,
        );

        assert_eq!(
            s.incident_count, 1,
            "the bundle is on disk; reporting 0 is the fabricated zero: {s:?}"
        );
        assert_eq!(s.scheduled_pipelines, 0, "and nothing IS scheduled");
    }

    /// With NO `rocky.toml` the section fails closed with a note — the digest
    /// must never render "no holds" out of a config it never read.
    ///
    /// The note used to say "config unreadable", which was wrong for the case
    /// it actually described: this test always passed a MISSING file. A config
    /// that is present and does not load no longer reaches this function at
    /// all — `compute_brief` refuses it (#1702).
    #[test]
    fn scheduler_section_fails_closed_without_a_config() {
        let tmp = tempfile::tempdir().unwrap();
        let state_path = tmp.path().join("state.redb");
        let store = StateStore::open(&state_path).unwrap();
        let s = build_scheduler(
            None,
            &store,
            None,
            &tmp.path().join(".rocky"),
            MAX_HISTORY_SCAN,
        );
        assert!(matches!(s.availability, SectionAvailability::Unavailable));
        assert!(
            s.note.as_deref().unwrap().contains("no rocky.toml"),
            "{:?}",
            s.note
        );
    }

    /// The run query must filter BELOW the recency cap: a scheduled failure
    /// older than a flood of newer manual runs still surfaces even when the
    /// scan cap is smaller than the flood. Page-then-filter would return a
    /// false all-clear here.
    #[test]
    fn scheduler_section_finds_runs_past_a_manual_flood() {
        let tmp = tempfile::tempdir().unwrap();
        let config = scheduler_project(&tmp);
        let state_path = tmp.path().join("state.redb");
        let store = StateStore::open(&state_path).unwrap();

        let mut sched_fail = run("sched-old", RunStatus::Failure, vec![]);
        sched_fail.trigger = RunTrigger::Schedule;
        sched_fail.started_at = ts(2);
        store.record_run(&sched_fail).unwrap();
        for i in 0..3 {
            let mut manual = run(&format!("manual-{i}"), RunStatus::Success, vec![]);
            manual.started_at = ts(5 + i);
            store.record_run(&manual).unwrap();
        }

        // Cap smaller than the manual flood: a capped page of the newest 2
        // runs contains only manual successes.
        let s = build_scheduler(
            Some(&loaded(&config)),
            &store,
            Some(ts(1)),
            &tmp.path().join(".rocky"),
            2,
        );
        assert_eq!(s.runs_in_window, 1, "the scheduled failure must be found");
        assert_eq!(s.failed_in_window, 1);
    }

    /// Foreign `.json` files in `.rocky/incidents/` are not bundles and must
    /// not be counted or reported as the newest incident.
    #[test]
    fn scheduler_section_counts_only_real_bundle_names() {
        let tmp = tempfile::tempdir().unwrap();
        let config = scheduler_project(&tmp);
        let state_path = tmp.path().join("state.redb");
        let store = StateStore::open(&state_path).unwrap();
        let incidents = tmp.path().join(".rocky").join("incidents");
        std::fs::create_dir_all(&incidents).unwrap();
        std::fs::write(incidents.join("20260101T000000Z-beta-aaaaaaaa.json"), "{}").unwrap();
        std::fs::write(incidents.join("zzz-notes.json"), "{}").unwrap();
        std::fs::create_dir_all(incidents.join("20260103T000000Z-fake-dirbundle.json")).unwrap();

        let s = build_scheduler(
            Some(&loaded(&config)),
            &store,
            None,
            &tmp.path().join(".rocky"),
            MAX_HISTORY_SCAN,
        );
        assert_eq!(
            s.incident_count, 1,
            "foreign json and bundle-named directories are not bundles"
        );
        assert_eq!(
            s.latest_incident.as_deref(),
            Some(".rocky/incidents/20260101T000000Z-beta-aaaaaaaa.json"),
            "a foreign name sorting last must not become the newest incident"
        );
    }

    /// A symlinked incidents directory fails the section closed instead of
    /// reading (and later sweeping) through it.
    #[cfg(unix)]
    #[test]
    fn scheduler_section_refuses_a_symlinked_incidents_dir() {
        let tmp = tempfile::tempdir().unwrap();
        let config = scheduler_project(&tmp);
        let state_path = tmp.path().join("state.redb");
        let store = StateStore::open(&state_path).unwrap();
        let victim = tmp.path().join("victim");
        std::fs::create_dir_all(&victim).unwrap();
        let rocky_dir = tmp.path().join(".rocky");
        std::fs::create_dir_all(&rocky_dir).unwrap();
        std::os::unix::fs::symlink(&victim, rocky_dir.join("incidents")).unwrap();

        let mut sched_fail = run("r-sched", RunStatus::Failure, vec![]);
        sched_fail.trigger = RunTrigger::Schedule;
        store.record_run(&sched_fail).unwrap();

        let s = build_scheduler(
            Some(&loaded(&config)),
            &store,
            None,
            &rocky_dir,
            MAX_HISTORY_SCAN,
        );
        assert!(matches!(s.availability, SectionAvailability::Unavailable));
        assert!(
            s.note.as_deref().unwrap().contains("symlink"),
            "{:?}",
            s.note
        );
        assert_eq!(
            s.failed_in_window, 1,
            "an inventory failure must not zero the run counts already computed"
        );
        assert_eq!(s.runs_in_window, 1);
    }

    /// The DANGLING half of the same guard, pinned: a `.rocky/incidents`
    /// symlink whose target is gone must not report zero incidents. The guard
    /// stats the link rather than following it, so it fires before `read_dir`
    /// can return the `NotFound` that a never-created directory also returns
    /// (#1707). Without this the section would under-report to 0 in a brief a
    /// human reads to decide something.
    #[cfg(unix)]
    #[test]
    fn scheduler_section_refuses_a_dangling_incidents_symlink() {
        let tmp = tempfile::tempdir().unwrap();
        let config = scheduler_project(&tmp);
        let state_path = tmp.path().join("state.redb");
        let store = StateStore::open(&state_path).unwrap();
        let rocky_dir = tmp.path().join(".rocky");
        std::fs::create_dir_all(&rocky_dir).unwrap();
        // The target is never created: the link resolves to nothing.
        std::os::unix::fs::symlink(tmp.path().join("gone"), rocky_dir.join("incidents")).unwrap();

        let mut sched_fail = run("r-sched", RunStatus::Failure, vec![]);
        sched_fail.trigger = RunTrigger::Schedule;
        store.record_run(&sched_fail).unwrap();

        let s = build_scheduler(
            Some(&loaded(&config)),
            &store,
            None,
            &rocky_dir,
            MAX_HISTORY_SCAN,
        );
        assert!(
            matches!(s.availability, SectionAvailability::Unavailable),
            "a dangling incidents link must fail the section closed, not read as 0"
        );
        assert_eq!(
            s.incident_count, 0,
            "an unavailable section reports no count at all"
        );
        assert!(
            s.note.as_deref().unwrap().contains("symlink"),
            "{:?}",
            s.note
        );
    }

    // ------------------------------------------------------------------
    // The config leg (#1702). Three sections read `rocky.toml` and each
    // swallowed the load error for itself: cost silently dropped the dollar
    // figures, autonomy noted "not loaded", scheduler said "unreadable". The
    // digest that came out of a broken config was the digest a healthy
    // config-less project produces. `compute_brief` now reads the file ONCE
    // and refuses when it is present and does not load.
    // ------------------------------------------------------------------

    /// Parses as TOML, fails a validator: `fivetran` is discovery-only and
    /// needs `kind = "discovery"`. Present-and-broken, never absent.
    const BROKEN_CONFIG_1702: &str =
        "[adapter.ft]\ntype = \"fivetran\"\napi_key = \"k\"\napi_secret = \"s\"\n";

    /// Loads under the credential-TOLERANT loader (#1536), refuses under the
    /// strict one: `${...}` is unset and sits in an adapter connection field.
    const UNSET_CREDENTIAL_CONFIG_1702: &str = "[adapters.wh]\ntype = \"databricks\"\n\
         host = \"${ROCKY_T_1702_UNSET}\"\n";

    /// A state store with one recorded run, so the digest has history.
    fn brief_state(root: &Path) -> std::path::PathBuf {
        let state_path = root.join("state.redb");
        let store = rocky_core::state::StateStore::open(&state_path).unwrap();
        store
            .record_run(&run("r1", RunStatus::Success, vec![]))
            .unwrap();
        state_path
    }

    /// #1727. A present-but-unloadable `rocky.toml` DEGRADES the digest — it
    /// no longer deletes it.
    ///
    /// Six of the nine sections take no config argument, and one of them — the
    /// escalation list — has no other route since #1704 converted
    /// `rocky review --queue` to refuse on the same error. Refusing the whole
    /// digest cost an operator their review queue as well.
    ///
    /// Nothing is computed from defaults, which is #1667's rule: the three
    /// config-dependent sections are `Unavailable` carrying the loader's own
    /// error, and `config_error` is set so `run_brief` exits non-zero.
    #[test]
    fn brief_degrades_on_a_present_but_unloadable_config() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        let state_path = brief_state(root);
        let cfg = root.join("rocky.toml");
        std::fs::write(&cfg, BROKEN_CONFIG_1702).unwrap();

        let out = compute_brief(root, &state_path, &cfg, BriefSince::Days7, ts(10))
            .expect("the digest renders; the three config sections do not");

        let err = out
            .config_error
            .as_deref()
            .expect("the loader's error must reach the output, or the CLI exits 0");
        assert!(
            err.contains(&cfg.display().to_string()),
            "it must name the config file: {err}"
        );
        assert!(
            err.contains("discovery-only") || err.contains("kind = \"discovery\""),
            "the loader's own error must survive: {err}"
        );

        // The three that need the config say so, with that same error.
        for (name, availability, note) in [
            ("cost", out.cost.availability, &out.cost.note),
            ("autonomy", out.autonomy.availability, &out.autonomy.note),
            ("scheduler", out.scheduler.availability, &out.scheduler.note),
        ] {
            assert!(
                matches!(availability, SectionAvailability::Unavailable),
                "{name} must not be computed from defaults"
            );
            assert_eq!(
                note.as_deref(),
                Some(err),
                "{name} must carry the loader's error, not the absent-config note"
            );
        }

        // THE POINT: the escalation list still renders. This is the assertion
        // that fails on the pre-#1727 tree.
        assert!(
            !matches!(
                out.escalations.availability,
                SectionAvailability::Unavailable
            ),
            "the escalation list needs no config and has no other route: {:?}",
            out.escalations
        );
    }

    /// #1727, the hole the degrade opens if the config error is dropped at the
    /// absent-state-store short-circuit: a FRESH project with a broken
    /// `rocky.toml` would render a fully-unavailable digest, set no
    /// `config_error`, and exit 0 — silence in both directions.
    #[test]
    fn an_unloadable_config_survives_the_absent_state_store_short_circuit() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        let cfg = root.join("rocky.toml");
        std::fs::write(&cfg, BROKEN_CONFIG_1702).unwrap();

        let out = compute_brief(
            root,
            &root.join("state.redb"),
            &cfg,
            BriefSince::Days7,
            ts(10),
        )
        .expect("an absent state store yields a digest, not an error");
        assert!(
            out.config_error
                .as_deref()
                .is_some_and(|e| e.contains(&cfg.display().to_string())),
            "an absent state store must not excuse an unloadable config: {:?}",
            out.config_error
        );
    }

    /// Honest failure (a): absent is not invalid. With NO `rocky.toml` the
    /// digest renders exactly as before — no dollar figures, the autonomy note
    /// about missing budgets, and an unavailable scheduler section.
    ///
    /// The second half is the discriminator, so this guard cannot pass just
    /// because the config leg was dropped altogether.
    #[test]
    fn brief_still_renders_without_any_config() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        let state_path = brief_state(root);
        let cfg = root.join("rocky.toml");
        assert!(!cfg.exists());

        let out = compute_brief(root, &state_path, &cfg, BriefSince::Days7, ts(10))
            .expect("a missing rocky.toml must not refuse `rocky brief`");
        assert!(out.cost.total_cost_usd.is_none(), "no config → no pricing");
        assert!(matches!(
            out.scheduler.availability,
            SectionAvailability::Unavailable
        ));
        assert!(
            out.scheduler
                .note
                .as_deref()
                .unwrap()
                .contains("no rocky.toml"),
            "{:?}",
            out.scheduler.note
        );

        // The discriminator, so this guard cannot pass just because the config
        // leg was dropped altogether: the same project with a PRESENT but
        // unloadable config is a different answer. It no longer refuses
        // (#1727), but it carries the loader's error and a different note —
        // "no rocky.toml" and "your rocky.toml does not load" must never read
        // the same.
        std::fs::write(&cfg, BROKEN_CONFIG_1702).unwrap();
        let broken = compute_brief(root, &state_path, &cfg, BriefSince::Days7, ts(10))
            .expect("a broken config degrades the digest rather than deleting it");
        assert!(
            broken.config_error.is_some(),
            "the CLI exits non-zero off this field"
        );
        let note = broken.scheduler.note.as_deref().unwrap_or_default();
        assert!(
            !note.contains("no rocky.toml"),
            "a present-but-broken config must not be reported as an absent one: {note}"
        );
    }

    /// #2201: the quality section reports the newest snapshot a PRODUCTION
    /// run wrote, not a newer one a shadow run wrote against its own table.
    #[test]
    fn brief_quality_reads_production_snapshots_only() {
        use rocky_core::state::RunScope;
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        let state_path = root.join("state.redb");
        let store = rocky_core::state::StateStore::open(&state_path).unwrap();
        let prod = run("prod", RunStatus::Success, vec![exec("m", "success")]);
        store.record_run(&prod).unwrap();
        let mut shadow = run("shadow", RunStatus::Success, vec![exec("m", "success")]);
        shadow.run_scope = Some(RunScope::Shadow { schema: None });
        store.record_run(&shadow).unwrap();
        for (run_id, hour, rows) in [("prod", 2, 10u64), ("shadow", 3, 99)] {
            store
                .record_quality(
                    &serde_json::from_value(serde_json::json!({
                        "timestamp": ts(hour).to_rfc3339(),
                        "run_id": run_id,
                        "model_name": "m",
                        "metrics": {"row_count": rows, "null_rates": {}},
                    }))
                    .unwrap(),
                )
                .unwrap();
        }
        drop(store);

        let out = compute_brief(
            root,
            &state_path,
            &root.join("rocky.toml"),
            BriefSince::Days7,
            ts(10),
        )
        .unwrap();
        assert_eq!(out.quality.models.len(), 1, "{:?}", out.quality);
        assert_eq!(out.quality.models[0].run_id, "prod");
        assert_eq!(out.quality.models[0].row_count, 10);
    }

    /// #2201: the digest reports on production. A failed shadow run and a
    /// failed branch run are left out of the runs section, a pre-#2200 run
    /// with no scope is counted, and `run_scope` says so.
    #[test]
    fn brief_counts_production_runs_only() {
        use rocky_core::state::RunScope;
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        let state_path = root.join("state.redb");
        let store = rocky_core::state::StateStore::open(&state_path).unwrap();
        store
            .record_run(&run("prod-ok", RunStatus::Success, vec![]))
            .unwrap();
        let mut shadow = run("shadow-bad", RunStatus::Failure, vec![exec("m", "failed")]);
        shadow.run_scope = Some(RunScope::Shadow { schema: None });
        store.record_run(&shadow).unwrap();
        let mut branch = run("branch-bad", RunStatus::Failure, vec![exec("m", "failed")]);
        branch.run_scope = Some(RunScope::Branch { name: "b".into() });
        store.record_run(&branch).unwrap();
        let mut legacy = run("legacy-bad", RunStatus::Failure, vec![exec("m", "failed")]);
        legacy.run_scope = None;
        store.record_run(&legacy).unwrap();
        drop(store);

        let out = compute_brief(
            root,
            &state_path,
            &root.join("rocky.toml"),
            BriefSince::Days7,
            ts(10),
        )
        .unwrap();
        assert_eq!(out.runs.total, 2, "{:?}", out.runs);
        assert_eq!(out.runs.failed, 1);
        let attention: Vec<&str> = out
            .runs
            .attention
            .iter()
            .map(|r| r.run_id.as_str())
            .collect();
        assert_eq!(attention, vec!["legacy-bad"]);
        assert_eq!(
            out.run_scope,
            ProductionRunScope {
                unrecorded_runs_counted: true,
                production_runs: 1,
                unrecorded_runs: 1,
                excluded_runs: 2,
            }
        );
        let md = render_markdown(&out);
        assert!(
            md.contains("2 shadow/branch run(s) left out")
                && md.contains("1 run(s) with no recorded scope counted as production"),
            "{md}"
        );
    }

    /// Honest failure (b): a config holding an unset `${VAR}` in an adapter
    /// connection field now LOADS. The scheduler section reaches its real
    /// answer (an honest `scheduled_pipelines: 0` — the config declares no
    /// `[schedule]`) instead of the `unavailable` the strict loader forced. The brief opens no warehouse
    /// connection, and tolerance is scoped to adapter connection fields, so no
    /// literal placeholder can reach the `[state]` durable-tier provider.
    #[test]
    fn brief_tolerates_an_unset_credential_var() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        let state_path = brief_state(root);
        let cfg = root.join("rocky.toml");
        std::fs::write(&cfg, UNSET_CREDENTIAL_CONFIG_1702).unwrap();

        assert!(
            rocky_core::config::load_rocky_config(&cfg).is_err(),
            "fixture must fail the STRICT loader, or this proves nothing"
        );

        let out = compute_brief(root, &state_path, &cfg, BriefSince::Days7, ts(10))
            .expect("an unset ${VAR} in adapter credentials must not refuse `rocky brief`");
        assert!(
            out.config_error.is_none(),
            "the tolerant loader accepted it, so the digest is not degraded: {:?}",
            out.config_error
        );
        assert!(
            matches!(out.scheduler.availability, SectionAvailability::Available),
            "the config loaded, so the scheduler section reports its real answer — \
             an honest `scheduled_pipelines: 0` since #1727, not a short circuit: {:?}",
            out.scheduler
        );
        assert_eq!(out.scheduler.scheduled_pipelines, 0);
    }

    /// A marker with an unreadable body is listed once per principal, and
    /// every such row says so: the browser UI needs the flag to lift it, as
    /// `rocky policy unfreeze` lifts it only with no principal and scope `any`.
    /// A readable marker row never carries the flag.
    #[test]
    fn an_unreadable_marker_freeze_is_flagged_on_both_rows() {
        use rocky_core::freeze_marker::ActiveMarkerFreeze;
        let marker = |id: &str, principal, scope: &str| ActiveMarkerFreeze {
            freeze_id: id.to_string(),
            principal,
            scope: scope.to_string(),
            reason: String::new(),
            created_at: None,
        };
        let mut active = Vec::new();
        merge_marker_freezes(
            &mut active,
            vec![
                marker("bad", None, "any"),
                marker("ok", Some(PolicyPrincipal::Agent), "layer=gold"),
            ],
        );
        assert_eq!(active.len(), 3);
        let flagged: Vec<_> = active
            .iter()
            .filter(|f| f.unreadable_marker)
            .map(|f| (f.principal, f.scope.as_str(), f.plan_id.as_str()))
            .collect();
        assert_eq!(
            flagged,
            vec![
                (PolicyPrincipal::Agent, "any", "freeze:bad"),
                (PolicyPrincipal::Human, "any", "freeze:bad"),
            ]
        );
        assert!(
            active
                .iter()
                .any(|f| f.plan_id == "freeze:ok" && !f.unreadable_marker)
        );
    }

    // --- #2899: the autonomy budget count on a remote `[state]` backend ---

    /// A config whose rule 0 has a one-failure budget, on the given `[state]`
    /// block. Valkey keeps its ledger remotely but has no object tier, so no
    /// marker read leaves the machine.
    fn budget_cfg(state: &str) -> RockyConfig {
        policy_cfg(state, "autonomy_budget = { failures = 1, window = \"7d\" }")
    }

    fn policy_cfg(state: &str, rule_extra: &str) -> RockyConfig {
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join("rocky.toml");
        std::fs::write(
            &path,
            format!(
                r#"
[adapter]
type = "duckdb"
path = "x.duckdb"

[pipeline.p]
type = "transformation"
models = "models/**"

[pipeline.p.target.governance]
auto_create_schemas = true

{state}

[policy]
version = 1

[[policy.rules]]
principal = "agent"
capability = "apply"
scope = {{ any = true }}
effect = "allow"
{rule_extra}
"#
            ),
        )
        .unwrap();
        rocky_core::config::parse_rocky_config(&path).unwrap()
    }

    const VALKEY_STATE: &str = "[state]\nbackend = \"valkey\"\nvalkey_url = \"redis://example\"\n";

    fn budget_decision(
        plan_id: &str,
        effect: PolicyEffect,
        rule_id: Option<usize>,
        verify_after: Vec<String>,
        now: DateTime<Utc>,
    ) -> PolicyDecisionRecord {
        PolicyDecisionRecord {
            approval: None,
            seq: 0,
            keys_recorded: false,
            fail_closed: false,
            models: Vec::new(),
            timestamp: now - Duration::hours(1),
            plan_id: plan_id.to_string(),
            principal: PolicyPrincipal::Agent,
            capability: PolicyCapability::Apply,
            model: "m".to_string(),
            effect,
            rule_id,
            reason: "r".to_string(),
            verify_after,
            auto_apply: None,
            principal_ref: None,
        }
    }

    /// Rule 0 allowed plan p1, then p1 failed its verify-after check: one
    /// failure, which exhausts a one-failure budget.
    fn one_burned_failure(now: DateTime<Utc>) -> Vec<PolicyDecisionRecord> {
        vec![
            budget_decision("p1", PolicyEffect::Allow, Some(0), Vec::new(), now),
            budget_decision(
                "p1",
                PolicyEffect::Deny,
                Some(0),
                vec!["row_count".to_string()],
                now,
            ),
        ]
    }

    #[test]
    fn a_local_backend_counts_the_budget_from_the_ledger() {
        let now = Utc::now();
        let cfg = budget_cfg("");
        let out = build_autonomy(Some(&cfg), &one_burned_failure(now), now);
        assert_eq!(out.availability, SectionAvailability::Available);
        assert_eq!(out.degraded_rules.len(), 1, "{out:?}");
        assert_eq!(out.degraded_rules[0].failures, 1);
        assert!(out.note.is_none(), "{out:?}");
    }

    /// #2899. On a remote backend the local ledger is a mirror that can be
    /// stale, so the brief must not count failures from it, and finding
    /// nothing must not read as an all-clear (`no_data`).
    #[test]
    fn a_remote_backend_does_not_count_the_budget_from_the_local_mirror() {
        let now = Utc::now();
        let cfg = budget_cfg(VALKEY_STATE);
        for decisions in [one_burned_failure(now), Vec::new()] {
            let out = build_autonomy(Some(&cfg), &decisions, now);
            assert_eq!(
                out.availability,
                SectionAvailability::Unavailable,
                "{out:?}"
            );
            assert!(out.degraded_rules.is_empty(), "{out:?}");
            let note = out.note.as_deref().unwrap_or_default();
            assert!(note.contains("local ledger mirror"), "{note}");
            assert!(note.contains("not counted"), "{note}");
        }
    }

    /// #2899. A freeze in the mirror still shows, so the section is
    /// `available`, but the text must not print the budget all-clear line.
    #[test]
    fn a_remote_backend_with_a_freeze_shows_it_without_a_budget_all_clear() {
        let now = Utc::now();
        let cfg = budget_cfg(VALKEY_STATE);
        let mut decisions = one_burned_failure(now);
        let mut freeze = budget_decision(
            &format!("freeze:agent:{}", now.to_rfc3339()),
            PolicyEffect::Deny,
            None,
            Vec::new(),
            now,
        );
        freeze.model = "any".to_string();
        decisions.push(freeze);
        let autonomy = build_autonomy(Some(&cfg), &decisions, now);
        assert_eq!(
            autonomy.availability,
            SectionAvailability::Available,
            "{autonomy:?}"
        );
        assert_eq!(autonomy.active_freezes.len(), 1, "{autonomy:?}");
        assert!(autonomy.degraded_rules.is_empty());
        assert!(autonomy.note.is_some());

        let mut out = empty_brief(now, BriefSince::Hours24, None, "test");
        out.autonomy = autonomy;
        let md = render_markdown(&out);
        assert!(!md.contains("No autonomy budgets exhausted."), "{md}");
        assert!(md.contains("local ledger mirror"), "{md}");
    }

    /// #2899 review F1. Valkey has no durable freeze-marker tier, so the
    /// mirror is the only freeze source. With no budget rule, finding no
    /// freeze in it must still not read as an all-clear (`no_data`).
    #[test]
    fn a_remote_backend_without_a_marker_tier_gives_no_freeze_all_clear() {
        let now = Utc::now();
        let cfg = policy_cfg(VALKEY_STATE, "");
        let out = build_autonomy(Some(&cfg), &[], now);
        assert_eq!(
            out.availability,
            SectionAvailability::Unavailable,
            "{out:?}"
        );
        let note = out.note.as_deref().unwrap_or_default();
        assert!(note.contains("freezes come only from the local"), "{note}");
        assert!(!note.contains("not counted"), "{note}");

        // A local backend with the same policy is a full read: `no_data`.
        let local = policy_cfg("", "");
        let out = build_autonomy(Some(&local), &[], now);
        assert_eq!(out.availability, SectionAvailability::NoData, "{out:?}");
    }
}
