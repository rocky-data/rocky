//! `rocky tick` — one demand-reconciliation pass (experimental).
//!
//! A tick evaluates every scheduled pipeline's standing demand once (`cron`,
//! `after`, `freshness`), runs what is due through child `rocky run` processes,
//! records scheduler state, and emits a typed [`TickOutput`]. There is no
//! daemon: the tick comes from an external timer (cron, systemd, CI). The
//! reconciler core lives in `rocky-core`; this wrapper resolves the instant that
//! drives every scheduling decision (via `--now`, else `Utc::now()`) and passes
//! it down. That instant does not reach the webhook spool's tombstone sweep,
//! which ages files by their filesystem mtime and reads the wall clock that
//! stamped them — otherwise `--now <future>` erased the dedup window (#1716).
//!
//! This layer is deliberately thin: it loads config + state, resolves the
//! per-pipeline member-model freshness budgets the core cannot load itself
//! (model files live behind the CLI), calls
//! [`tick_once`](rocky_core::schedule::tick_once), and maps the reconciler's
//! [`TickReport`] onto the wire [`TickOutput`]. Exit codes mirror `rocky run`:
//! `0` nothing-due-or-all-succeeded, `2` at least one executed run failed or was
//! partial, `1` tick infrastructure error (config invalid, state unopenable).

use std::collections::BTreeMap;
use std::path::Path;
use std::time::Instant;

use anyhow::{Context, Result};
use chrono::{DateTime, Utc};

use rocky_core::config::{RockyConfig, TransformationPipelineConfig, load_rocky_config};
use rocky_core::schedule::demand::{SkipReason, SourceSkip};
use rocky_core::schedule::{
    DemandKind, Drain, SubprocessSpawner, TerminalOutcome, TickOptions, TickReport, TickSkipReason,
    tick_once,
};

use crate::commands::run::PartialFailure;
use crate::output::{
    ExecutedRunOutput, PipelineDemandStatus, SkippedDemandOutput, SourceEvaluation, TickCounts,
    TickOutput, print_json,
};

const VERSION: &str = env!("CARGO_PKG_VERSION");

/// Run one demand-reconciliation tick.
///
/// `now_arg` is the injected evaluation instant (`--now`); `None` reads the wall
/// clock. It is the only clock the reconciler consults to decide what is due;
/// the spool's tombstone sweep reads the filesystem clock instead. A `PartialFailure`
/// sentinel is returned (after the JSON is emitted) when any executed run failed
/// or was partial, so `rocky/src/main.rs` maps it to exit 2; a genuine infra
/// fault returns an ordinary error mapped to exit 1.
///
/// # Errors
///
/// Returns an error (exit 1) when the config cannot be loaded, the selected
/// pipeline does not exist, the state store cannot be opened, or the tick itself
/// faults (state I/O, lock I/O, an `after` cycle). Every such case runs nothing
/// — fail closed.
pub async fn run_tick(
    config_path: &Path,
    state_path: &Path,
    dry_run: bool,
    pipeline: Option<String>,
    now_arg: Option<String>,
    json: bool,
) -> Result<()> {
    // An invalid `--now` is an input error ⇒ exit 1, nothing runs.
    let now_arg = match now_arg {
        Some(raw) => Some(
            DateTime::parse_from_rfc3339(&raw)
                .map(|dt| dt.with_timezone(&Utc))
                .with_context(|| format!("invalid --now '{raw}': expected an RFC3339 timestamp"))?,
        ),
        None => None,
    };

    // Config parse error ⇒ exit 1, nothing runs.
    let config = load_rocky_config(config_path)
        .with_context(|| format!("failed to load config from {}", config_path.display()))?;
    if let Some(name) = pipeline.as_deref() {
        crate::registry::resolve_pipeline(&config, Some(name))?;
    }

    // The only wall-clock read in the reconciler. Everything downstream takes
    // this instant as a parameter.
    let now = now_arg.unwrap_or_else(Utc::now);

    // State open error ⇒ exit 1, nothing runs. Create the parent directory so a
    // first-ever tick on a fresh project can open (and create) the store.
    if let Some(parent) = state_path.parent()
        && !parent.as_os_str().is_empty()
    {
        std::fs::create_dir_all(parent)
            .with_context(|| format!("failed to create state directory {}", parent.display()))?;
    }
    // The reconciler opens the store itself (it releases the flock around each
    // child spawn), so the CLI passes the resolved path. Absolutize it (lexical,
    // no I/O) so the child — forwarded this exact path via `--state-path` — opens
    // the same file regardless of any cwd difference.
    let state_path = std::path::absolute(state_path).unwrap_or_else(|_| state_path.to_path_buf());

    // Per-pipeline member-model freshness budgets (F3). The reconciler core
    // loads no model files; the CLI resolves each freshness-scheduled
    // transformation pipeline's members and passes the tightest budgets in. A
    // pipeline with no entry falls back to the project `[freshness]` default —
    // the exact pre-wiring behavior.
    let member_budgets = build_member_budgets(&config, config_path, pipeline.as_deref());

    // Anchored to the config file's directory, NOT the process cwd — two ticks
    // launched from different cwds must contend on the same lock and see the
    // same webhook spool. `rocky_dir_for_config` is that rule.
    let rocky_dir = crate::commands::scheduler::rocky_dir_for_config(config_path);

    let opts = TickOptions {
        dry_run,
        pipeline_filter: pipeline,
        // One-shot: no resident server, so no gate to share with its reads.
        store_gate: None,
        config_path: config_path.to_path_buf(),
        rocky_dir,
        // Deliberately `None`, unlike `serve --scheduler`. A one-shot tick has
        // no span of its own to attribute a child to (there is no resident
        // loop to anchor one to), so there is nothing here to describe. It
        // costs nothing: with no context to stamp, the spawner leaves the
        // child's trace-context environment untouched, so an ambient
        // `TRACEPARENT`/`TRACESTATE` pair — exported by the cron wrapper, CI
        // job, or orchestrator that invoked `rocky tick` — is inherited intact
        // by the child and adopted there. Stamping a value here would only
        // overwrite that inherited context with a less specific one.
        trace_context: None,
        member_budgets,
        state_path: state_path.clone(),
        // `rocky tick` is one-shot: there is no resident loop to drain, so the
        // reconciler evaluates every scheduled pipeline. Serve mode supplies a
        // real drain (see `commands::scheduler`).
        drain: Drain::default(),
    };

    let spawner = SubprocessSpawner::new();
    let start = Instant::now();
    // Any TickError (state fault, lock I/O fault, `after` cycle) is an infra
    // error ⇒ exit 1 with nothing run. Lock contention with a live `rocky run`
    // is NOT an error — the reconciler reports it as a `state_busy` skip, exit 0.
    let report = tick_once(&config, &state_path, now, &spawner, &opts)
        .await
        .context("tick failed")?;
    let duration_ms = start.elapsed().as_millis() as u64;

    let output = build_tick_output(&report, now, dry_run, duration_ms);

    if json {
        print_json(&output)?;
    } else {
        render_text(&output);
    }

    // The JSON has already been emitted, so a wrapper parsing stdout still sees
    // the full report before the process exits non-zero.
    match tick_verdict(&report, &output) {
        TickVerdict::Ok => Ok(()),
        TickVerdict::SpoolUnreadable(reason) => Err(anyhow::anyhow!(
            "the webhook spool could not be read, so no pending demand was \
             consumed this tick: {reason}. Scheduled work still ran — see the \
             report above. This does not clear on its own; fix the path at \
             `.rocky/pending-demands`."
        )),
        TickVerdict::Unhealthy { count, run_id } => Err(PartialFailure {
            count,
            run_id,
            // `rocky tick` reports the reconciler's own tally, not a
            // replication run's check gate — there is no gate to report here.
            check_gate_failed: false,
            statement_may_still_run: false,
            append_refused: false,
            // `rocky tick` holds no remote-state session of its own, and this
            // sentinel is the reconciler's tally rather than one run's record.
            // `Lost` is the honest value: no record was written for THIS error,
            // so nothing may be uploaded on its authority (#1836).
            custody: crate::commands::run::RecordCustody::Lost,
        }
        .into()),
    }
}

/// What `rocky tick` reports to its caller once the report has been emitted.
///
/// Extracted from [`run_tick`] so the PRECEDENCE between the two non-zero arms
/// is assertable without a config, a state store and a spawner.
#[derive(Debug, PartialEq, Eq)]
enum TickVerdict {
    /// Exit 0.
    Ok,
    /// Exit 1 — the webhook spool could not be read. Carries the reason.
    SpoolUnreadable(String),
    /// Exit 2 — an executed run failed or was partial (mirrors `rocky run`).
    Unhealthy { count: usize, run_id: String },
}

/// Decide the tick's exit posture.
///
/// **`SpoolUnreadable` outranks `Unhealthy`, deliberately.** A failed run is
/// per-tick and already loud: it is in `counts.failed`, in `executed`, and in
/// the run's own record. An unreadable spool is neither. It is silent — #1710
/// made the scan refuse instead of reading a dangling link as an empty spool,
/// and #1752 put the reason in the JSON and on the scheduler's span, but
/// neither reached the exit code, and no first-party consumer of `rocky tick`
/// reads its JSON at all (#1731). And it does not self-heal: the scan errs
/// only when something IS at the spool path and cannot be read, so the next
/// tick fixes nothing.
///
/// Ordering them the other way would let a run that keeps failing mask the
/// persistent fault indefinitely — the same invisibility this arm exists to
/// end, one layer up.
///
/// An ABSENT spool directory is not this case: it reads as an empty list and
/// returns [`TickVerdict::Ok`] exactly as it always has. Nor is a dry run —
/// `consume_webhook_demands` is `!dry_run`-gated, so `spool_unreadable` is
/// always `None` there.
fn tick_verdict(report: &TickReport, output: &TickOutput) -> TickVerdict {
    if let Some(reason) = &report.spool_unreadable {
        return TickVerdict::SpoolUnreadable(reason.clone());
    }

    let count = output.counts.failed + output.counts.partial;
    if count > 0 {
        let run_id = output
            .executed
            .iter()
            .find(|e| e.outcome != "success" && e.hold.is_none())
            .map(|e| e.submission_id.clone())
            .unwrap_or_default();
        return TickVerdict::Unhealthy { count, run_id };
    }

    TickVerdict::Ok
}

/// Resolve each freshness-scheduled transformation pipeline's member-model
/// budgets (`max_lag_seconds`), keyed by pipeline name.
///
/// Only transformation pipelines have member models, and only `freshness = true`
/// pipelines consult the budget — so nothing else is loaded. A pipeline whose
/// models cannot be loaded (missing dir, read fault) is omitted with a logged
/// warning, so it falls back to the project default rather than aborting the
/// tick; the
/// `V043`-class validation warning is the pre-tick signal for that gap.
pub(crate) fn build_member_budgets(
    config: &RockyConfig,
    config_path: &Path,
    filter: Option<&str>,
) -> BTreeMap<String, Vec<u64>> {
    let mut budgets = BTreeMap::new();
    for (name, pipeline) in &config.pipelines {
        if let Some(f) = filter
            && name.as_str() != f
        {
            continue;
        }
        let Some(schedule) = pipeline.schedule() else {
            continue;
        };
        if !schedule.freshness {
            continue;
        }
        let Some(tx) = pipeline.as_transformation() else {
            continue;
        };
        match member_max_lags(name, tx, config_path) {
            Ok(lags) if !lags.is_empty() => {
                budgets.insert(name.clone(), lags);
            }
            Ok(_) => {}
            Err(e) => {
                tracing::warn!(
                    pipeline = %name,
                    error = %e,
                    "could not load member models for the freshness budget; \
                     falling back to the project default"
                );
            }
        }
    }
    budgets
}

/// The `max_lag_seconds` of every member model that declares its own freshness
/// block. Models without one inherit the project default, which is already the
/// reconciler's fallback — so only own-declared budgets count as member lags.
///
/// A models directory that does not exist gives no lags, and a warning unless
/// the pipeline sets `allow_empty_models = true`: a child `rocky run` of this
/// pipeline would fail on it, and the budget falls back to the project default.
fn member_max_lags(
    name: &str,
    tx: &TransformationPipelineConfig,
    config_path: &Path,
) -> Result<Vec<u64>> {
    let models_dir = match crate::models_loader::locate_models_dir(&tx.models, config_path)? {
        crate::models_loader::ModelsDir::Present(dir) => dir,
        crate::models_loader::ModelsDir::Absent(dir) => {
            if !tx.allow_empty_models {
                tracing::warn!(
                    "{}",
                    crate::models_loader::missing_models_dir_warning(
                        &dir,
                        name,
                        "its freshness budget falls back to the project default",
                    )
                );
            }
            return Ok(Vec::new());
        }
    };
    // Partial: a broken draft in one subdirectory must not drop every healthy
    // member budget and silently widen this pipeline to the project default.
    // `None` on purpose: only own-declared budgets count as member lags (see
    // this function's doc comment). Inheriting the project default here would
    // put it into the MIN and silently narrow the pipeline's freshness budget
    // to the project value whenever any model declares a wider one.
    let (models, load_errors) =
        crate::models_loader::load_project_models_partial(&models_dir, None);
    // Tolerant on purpose — the tick must not wedge on one broken model — but
    // never silent: a model missing from this set is invisible to schedule
    // evaluation, and that absence must be visible (#1262).
    for e in &load_errors {
        tracing::warn!(
            error = %format!("{e:#}"),
            "some models could not be loaded; they are invisible to this tick's schedule evaluation"
        );
    }
    Ok(models
        .iter()
        .filter_map(|m| {
            m.config
                .freshness
                .as_ref()
                .and_then(rocky_core::models::ModelFreshnessConfig::budget_seconds)
        })
        .collect())
}

/// Map the reconciler's [`TickReport`] onto the wire [`TickOutput`].
///
/// Pure: no I/O, no clock — every value comes from `report`, `now`, `dry_run`,
/// or `duration_ms`, so the mapping is unit-testable without running a tick.
fn build_tick_output(
    report: &TickReport,
    now: DateTime<Utc>,
    dry_run: bool,
    duration_ms: u64,
) -> TickOutput {
    let evaluated: Vec<PipelineDemandStatus> = report
        .evaluated
        .iter()
        .map(|ev| {
            let mut sources: Vec<SourceEvaluation> = ev.skips.iter().map(map_source_skip).collect();
            let (due, due_source, logical_ts) = match &ev.due {
                Some(d) => {
                    sources.push(SourceEvaluation {
                        source: demand_kind_str(d.source).to_string(),
                        reason: "due".to_string(),
                        resume_at: None,
                        missed: None,
                    });
                    (
                        true,
                        Some(demand_kind_str(d.source).to_string()),
                        Some(d.logical_ts),
                    )
                }
                None => (false, None, None),
            };
            PipelineDemandStatus {
                pipeline: ev.pipeline.clone(),
                due,
                due_source,
                logical_ts,
                sources,
            }
        })
        .collect();

    let executed: Vec<ExecutedRunOutput> = report
        .executed
        .iter()
        .map(|e| ExecutedRunOutput {
            pipeline: e.pipeline.clone(),
            source: demand_kind_str(e.source).to_string(),
            logical_ts: e.logical_ts,
            submission_id: e.submission_id.clone(),
            exit_code: e.exit_code,
            outcome: terminal_outcome_str(e.outcome).to_string(),
            attempts: e.attempts,
            hold: e.hold.clone(),
        })
        .collect();

    let mut skipped: Vec<SkippedDemandOutput> = report
        .skipped
        .iter()
        .map(|s| {
            let (reason, resume_at, missed) = map_tick_skip_reason(&s.reason);
            SkippedDemandOutput {
                pipeline: Some(s.pipeline.clone()),
                source: s.source.map(|k| demand_kind_str(k).to_string()),
                reason: reason.to_string(),
                resume_at,
                missed,
            }
        })
        .collect();

    // A whole-tick skip (a live reconciler already held the lock) is a
    // pipeline-less `tick_in_progress` entry, preserving the flat skip-reason
    // contract rather than a parallel top-level flag.
    if report.skipped_whole_tick {
        skipped.push(SkippedDemandOutput {
            pipeline: None,
            source: None,
            reason: "tick_in_progress".to_string(),
            resume_at: None,
            missed: None,
        });
    }

    // The webhook spool could not be read, so no pending demand was consumed.
    // Pipeline-less, because the scan fails before any pipeline is known, but
    // `webhook`-sourced, because that is the demand source it silenced.
    //
    // #1710 made the scan refuse instead of reading a dangling symlink as an
    // empty spool. The refusal reached only a log line, so this JSON — the
    // contract the Python SDK and the VS Code extension read — was byte-
    // identical to a healthy idle tick in every health-bearing field (#1731).
    if let Some(reason) = &report.spool_unreadable {
        tracing::warn!(
            reason = reason.as_str(),
            "webhook spool unreadable this tick"
        );
    }
    // The skips the tick synthesises for a whole source or the whole pass —
    // the unreadable spool, the store held by another `rocky` process before
    // any pipeline was evaluated — from the ONE derivation the scheduler's
    // span, log and metrics use, so this list and those counts agree (#1812).
    for synth in crate::commands::scheduler::synthesized_skips(report) {
        skipped.push(SkippedDemandOutput {
            pipeline: None,
            source: synth.source.map(str::to_string),
            reason: synth.reason.to_string(),
            resume_at: None,
            missed: None,
        });
    }

    let succeeded = executed.iter().filter(|e| e.outcome == "success").count();
    // A run a freeze held is counted as held, not failed or partial: the
    // freeze, not the pipeline, stopped it, so it does not fail the tick
    // (#2569). A fence hit after earlier layers committed ends `partial`.
    let partial = executed
        .iter()
        .filter(|e| e.outcome == "partial" && e.hold.is_none())
        .count();
    let held = executed.iter().filter(|e| e.hold.is_some()).count();
    let failed = executed
        .iter()
        .filter(|e| e.outcome == "failure" && e.hold.is_none())
        .count();
    let due = evaluated.iter().filter(|p| p.due).count();

    let counts = TickCounts {
        evaluated: evaluated.len(),
        due,
        executed: executed.len(),
        succeeded,
        partial,
        failed,
        held,
        skipped: skipped.len(),
    };

    TickOutput {
        version: VERSION.to_string(),
        command: "tick".to_string(),
        dry_run,
        now,
        evaluated,
        executed,
        skipped,
        tick_in_progress: report.skipped_whole_tick,
        lock_overridden: report.lock_overridden,
        counts,
        duration_ms,
    }
}

/// Map a per-source [`SourceSkip`] onto the wire [`SourceEvaluation`].
fn map_source_skip(skip: &SourceSkip) -> SourceEvaluation {
    let (reason, resume_at, missed) = match &skip.reason {
        SkipReason::NotDue => ("not_due", None, None),
        SkipReason::Disabled => ("disabled", None, None),
        SkipReason::Paused => ("paused", None, None),
        SkipReason::CatchupSkipped { missed } => ("catchup_skipped", None, Some(*missed)),
        SkipReason::FailureBackoff { resume_at } => ("failure_backoff", Some(*resume_at), None),
        SkipReason::PartialBackoff { resume_at } => ("partial_backoff", Some(*resume_at), None),
        SkipReason::FreezeHold { resume_at } => ("freeze_hold", Some(*resume_at), None),
        SkipReason::Superseded => ("superseded", None, None),
        SkipReason::HistoryError | SkipReason::CursorError => ("history_unavailable", None, None),
    };
    SourceEvaluation {
        source: demand_kind_str(skip.source).to_string(),
        reason: reason.to_string(),
        resume_at,
        missed,
    }
}

/// Map a [`TickSkipReason`] onto its wire string plus any structured detail.
fn map_tick_skip_reason(
    reason: &TickSkipReason,
) -> (&'static str, Option<DateTime<Utc>>, Option<u32>) {
    match reason {
        TickSkipReason::NotDue => ("not_due", None, None),
        TickSkipReason::Disabled => ("disabled", None, None),
        TickSkipReason::Paused => ("paused", None, None),
        TickSkipReason::InFlight => ("in_flight", None, None),
        TickSkipReason::CatchupSkipped { missed } => ("catchup_skipped", None, Some(*missed)),
        TickSkipReason::FailureBackoff { resume_at } => ("failure_backoff", Some(*resume_at), None),
        TickSkipReason::PartialBackoff { resume_at } => ("partial_backoff", Some(*resume_at), None),
        TickSkipReason::FreezeHold { resume_at } => ("freeze_hold", Some(*resume_at), None),
        TickSkipReason::Dedup => ("dedup", None, None),
        TickSkipReason::ConfigError => ("config_error", None, None),
        TickSkipReason::HistoryUnavailable => ("history_unavailable", None, None),
        TickSkipReason::StateBusy => ("state_busy", None, None),
    }
}

/// Stable wire string for a demand source.
fn demand_kind_str(kind: DemandKind) -> &'static str {
    match kind {
        DemandKind::Cron => "cron",
        DemandKind::After => "after",
        DemandKind::Freshness => "freshness",
        DemandKind::Webhook => "webhook",
    }
}

/// Stable wire string for a terminal run outcome.
fn terminal_outcome_str(outcome: TerminalOutcome) -> &'static str {
    match outcome {
        TerminalOutcome::Success => "success",
        TerminalOutcome::Partial => "partial",
        TerminalOutcome::Failure => "failure",
    }
}

/// Human-readable one-shot summary for `--output text`.
fn render_text(o: &TickOutput) {
    let mode = if o.dry_run { " (dry-run)" } else { "" };
    println!(
        "tick{mode}: {} evaluated, {} due, {} executed, {} skipped",
        o.counts.evaluated, o.counts.due, o.counts.executed, o.counts.skipped
    );
    if o.tick_in_progress {
        println!("  skipped: another reconciler holds the tick lock (tick_in_progress)");
        return;
    }
    if o.lock_overridden {
        println!("  note: proceeded via wedge override (prior reconciler's lock heartbeat stale)");
    }
    for e in &o.executed {
        let held = e
            .hold
            .as_ref()
            .map(|h| format!(", held by freeze {}", h.freeze_id))
            .unwrap_or_default();
        println!(
            "  ran {} ({}) → {} (exit {}, attempts {}{held})",
            e.pipeline, e.source, e.outcome, e.exit_code, e.attempts
        );
    }
    for s in &o.skipped {
        let who = s.pipeline.as_deref().unwrap_or("<tick>");
        let src = s
            .source
            .as_deref()
            .map(|x| format!(" {x}"))
            .unwrap_or_default();
        let resume = s
            .resume_at
            .map(|t| format!(" (resume {})", t.to_rfc3339()))
            .unwrap_or_default();
        println!("  skipped {who}{src}: {}{resume}", s.reason);
    }
    if o.counts.failed + o.counts.partial > 0 {
        println!(
            "  {} run(s) failed or were partial — exit 2",
            o.counts.failed + o.counts.partial
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rocky_core::schedule::demand::EvaluatedPipeline;
    use rocky_core::schedule::{Demand, ExecutedDemand, SkippedDemand};

    fn ts(s: &str) -> DateTime<Utc> {
        DateTime::parse_from_rfc3339(s).unwrap().with_timezone(&Utc)
    }

    #[tokio::test]
    async fn unknown_pipeline_filter_fails_before_state_open() {
        let dir = tempfile::tempdir().unwrap();
        let config_path = dir.path().join("rocky.toml");
        let state_path = dir.path().join("state.redb");
        std::fs::write(
            &config_path,
            r#"
[adapter.db]
type = "duckdb"

[pipeline.raw]
type = "transformation"
[pipeline.raw.target]
adapter = "db"
[pipeline.raw.schedule]
cron = "0 3 * * *"
"#,
        )
        .unwrap();

        let error = run_tick(
            &config_path,
            &state_path,
            true,
            Some("typo".to_string()),
            Some("2026-07-18T03:00:00Z".to_string()),
            false,
        )
        .await
        .unwrap_err();

        assert!(
            error
                .to_string()
                .contains("pipeline 'typo' not found in config")
        );
        assert!(!state_path.exists());
    }

    /// The project `[freshness]` default must NOT become a member budget.
    ///
    /// #1435 wired project-level freshness inheritance into model config
    /// resolution. `member_max_lags` deliberately loads without it, because
    /// the reconciler already falls back to the project default when the
    /// member list is empty. If inheritance leaked in here, every model
    /// would contribute the project value, the MIN would collapse to it,
    /// and a pipeline whose only declared budget is wider would silently
    /// start firing on the narrower project window.
    #[test]
    fn the_project_freshness_default_is_not_a_member_budget() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let config_path = root.join("rocky.toml");
        std::fs::write(
            &config_path,
            r#"
[adapter.db]
type = "duckdb"

[freshness]
expected_lag_seconds = 600

[pipeline.silver]
type = "transformation"
models = "models/**"
[pipeline.silver.target]
adapter = "db"
[pipeline.silver.schedule]
freshness = true
"#,
        )
        .unwrap();
        let models = root.join("models");
        std::fs::create_dir_all(&models).unwrap();
        // One model declares a WIDER budget than the project default, and one
        // declares none at all.
        std::fs::write(
            models.join("declared.toml"),
            "name = \"declared\"\ntarget = { catalog = \"c\", schema = \"s\", table = \"declared\" }\n\n[freshness]\nmax_lag_seconds = 3600\n",
        )
        .unwrap();
        std::fs::write(models.join("declared.sql"), "SELECT 1").unwrap();
        std::fs::write(
            models.join("silent.toml"),
            "name = \"silent\"\ntarget = { catalog = \"c\", schema = \"s\", table = \"silent\" }\n",
        )
        .unwrap();
        std::fs::write(models.join("silent.sql"), "SELECT 1").unwrap();

        let cfg = load_rocky_config(&config_path).unwrap();
        let budgets = build_member_budgets(&cfg, &config_path, None);
        assert_eq!(
            budgets.get("silver").map(Vec::as_slice),
            Some([3600u64].as_slice()),
            "only the own-declared budget counts as a member lag"
        );

        let resolved = rocky_core::schedule::demand::resolve_freshness_budget(
            budgets.get("silver").map(Vec::as_slice).unwrap_or_default(),
            cfg.freshness.expected_lag_seconds,
        );
        assert_eq!(
            resolved,
            Some(3600),
            "the pipeline's freshness budget must stay at the declared 3600s, \
             not narrow to the 600s project default"
        );
    }

    /// #1731. The refusal must reach the JSON, which is the contract the
    /// Python SDK and the VS Code extension read. Before this, a tick whose
    /// spool could not be read came back byte-identical to a healthy idle tick
    /// in every health-bearing field.
    #[test]
    fn an_unreadable_spool_reaches_the_json_as_a_pipeline_less_skip() {
        let report = TickReport {
            spool_unreadable: Some(
                "the webhook spool at '/p/.rocky/pending-demands' cannot be read: dangling symlink"
                    .to_string(),
            ),
            ..TickReport::default()
        };
        let out = build_tick_output(&report, ts("2026-05-02T03:05:00Z"), false, 0);

        let entry = out
            .skipped
            .iter()
            .find(|s| s.reason == "spool_unreadable")
            .expect("the refusal must be on the wire, not only in the log");
        assert!(
            entry.pipeline.is_none(),
            "the scan fails before any pipeline is known"
        );
        assert_eq!(
            entry.source.as_deref(),
            Some("webhook"),
            "pipeline-less, but it is the webhook source that was silenced"
        );
        assert_eq!(out.counts.skipped, 1, "and it counts as a skip");

        // The control: a healthy tick is unchanged on the wire.
        let clean = build_tick_output(&TickReport::default(), ts("2026-05-02T03:05:00Z"), false, 0);
        assert!(clean.skipped.is_empty());
        assert_eq!(clean.counts.skipped, 0);
    }

    /// The whole-pass `state_busy` — the store held by another process before
    /// any pipeline was evaluated — reaches the JSON as one pipeline-less skip
    /// and counts as one, from the derivation the scheduler's span, log and
    /// metrics share; a pipeline-scoped `state_busy` the reconciler already
    /// recorded is not doubled (#1812, review round two).
    #[test]
    fn a_held_store_reaches_the_json_as_one_pipeline_less_skip() {
        let busy = TickReport {
            state_busy: true,
            ..TickReport::default()
        };
        let out = build_tick_output(&busy, ts("2026-05-02T03:05:00Z"), false, 0);
        let entries: Vec<_> = out
            .skipped
            .iter()
            .filter(|s| s.reason == "state_busy")
            .collect();
        assert_eq!(entries.len(), 1, "one whole-pass entry: {:?}", out.skipped);
        assert!(entries[0].pipeline.is_none() && entries[0].source.is_none());
        assert_eq!(out.counts.skipped, 1, "and it counts as a skip");

        let already_recorded = TickReport {
            state_busy: true,
            skipped: vec![rocky_core::schedule::SkippedDemand {
                pipeline: "raw".to_string(),
                source: None,
                reason: TickSkipReason::StateBusy,
            }],
            ..TickReport::default()
        };
        let out = build_tick_output(&already_recorded, ts("2026-05-02T03:05:00Z"), false, 0);
        let entries: Vec<_> = out
            .skipped
            .iter()
            .filter(|s| s.reason == "state_busy")
            .collect();
        assert_eq!(
            entries.len(),
            1,
            "the pipeline-scoped one, not doubled: {:?}",
            out.skipped
        );
        assert_eq!(entries[0].pipeline.as_deref(), Some("raw"));
        assert_eq!(out.counts.skipped, 1);
    }

    /// Build a report + output pair whose only executed run FAILED, so the
    /// exit-2 arm is live. Used to prove the precedence, not just the arm.
    fn unhealthy_pair(spool_unreadable: Option<&str>) -> (TickReport, TickOutput) {
        let report = TickReport {
            spool_unreadable: spool_unreadable.map(str::to_string),
            ..TickReport::default()
        };
        let mut output = build_tick_output(&report, ts("2026-05-02T03:05:00Z"), false, 0);
        output.counts.failed = 1;
        output.executed.push(ExecutedRunOutput {
            pipeline: "raw".to_string(),
            source: "cron".to_string(),
            logical_ts: ts("2026-05-02T03:05:00Z"),
            submission_id: "sub-9".to_string(),
            exit_code: 1,
            outcome: "failed".to_string(),
            attempts: 1,
            hold: None,
        });
        (report, output)
    }

    /// 🔴 #1731. An unreadable spool must reach the EXIT CODE, not only the
    /// JSON. The realistic out-of-process caller is a cron entry checking
    /// `$?`, and no first-party consumer of `rocky tick` reads its JSON.
    #[test]
    fn an_unreadable_spool_is_a_non_zero_tick() {
        let report = TickReport {
            spool_unreadable: Some("dangling symlink".to_string()),
            ..TickReport::default()
        };
        let output = build_tick_output(&report, ts("2026-05-02T03:05:00Z"), false, 0);

        assert_eq!(
            tick_verdict(&report, &output),
            TickVerdict::SpoolUnreadable("dangling symlink".to_string()),
            "the reason rides the verdict so the operator sees it on stderr"
        );
    }

    /// 🔴 #1731, the arm that keeps the fix from re-opening the hole it
    /// closes. A tick can be BOTH unhealthy and spool-unreadable. If exit 2
    /// won, a run that keeps failing would mask the persistent spool fault
    /// indefinitely — the same invisibility one layer up.
    #[test]
    fn an_unreadable_spool_outranks_a_failed_run() {
        let (report, output) = unhealthy_pair(Some("dangling symlink"));
        assert!(
            output.counts.failed > 0,
            "precondition: the exit-2 arm is genuinely live"
        );
        assert_eq!(
            tick_verdict(&report, &output),
            TickVerdict::SpoolUnreadable("dangling symlink".to_string()),
            "the silent, persistent fault must not hide behind the loud one"
        );
    }

    /// The control for the arm above: with a readable spool the same failing
    /// run still reports exit 2, carrying the run id. Without this, returning
    /// `SpoolUnreadable` unconditionally would look like a fix.
    /// A run a freeze held does not fail the tick, whether it ended `failure`
    /// or `partial` (a fence hit after earlier layers committed) (#2569).
    #[test]
    fn a_held_run_does_not_fail_the_tick_even_when_partial() {
        let hold = rocky_core::state::RunHold {
            kind: rocky_core::state::RunHoldKind::Freeze,
            freeze_id: "f-1".to_string(),
            scope: "any".to_string(),
            reason: "release".to_string(),
        };
        let held = |outcome, exit_code, id: &str| ExecutedDemand {
            pipeline: "raw".to_string(),
            source: DemandKind::Cron,
            logical_ts: ts("2026-05-02T03:00:00Z"),
            submission_id: id.to_string(),
            exit_code,
            outcome,
            attempts: 1,
            hold: Some(hold.clone()),
        };
        let report = TickReport {
            executed: vec![
                held(TerminalOutcome::Partial, 2, "sub-p"),
                held(TerminalOutcome::Failure, 1, "sub-f"),
            ],
            ..TickReport::default()
        };
        let output = build_tick_output(&report, ts("2026-05-02T03:05:00Z"), false, 0);
        assert_eq!(output.counts.held, 2);
        assert_eq!(output.counts.partial, 0);
        assert_eq!(output.counts.failed, 0);
        assert_eq!(tick_verdict(&report, &output), TickVerdict::Ok);
        assert_eq!(
            output.executed[0]
                .hold
                .as_ref()
                .map(|h| h.freeze_id.as_str()),
            Some("f-1")
        );
    }

    #[test]
    fn a_failed_run_with_a_readable_spool_is_still_exit_two() {
        let (report, output) = unhealthy_pair(None);
        assert_eq!(
            tick_verdict(&report, &output),
            TickVerdict::Unhealthy {
                count: 1,
                run_id: "sub-9".to_string(),
            },
        );
    }

    /// An ABSENT spool is not a fault. `list_pending_files` reads a missing
    /// directory as an empty list, so `spool_unreadable` stays `None` and the
    /// tick exits 0 exactly as it always has — the contract change is scoped
    /// to a spool that is present and cannot be read.
    #[test]
    fn a_healthy_tick_is_still_exit_zero() {
        let report = TickReport::default();
        let output = build_tick_output(&report, ts("2026-05-02T03:05:00Z"), false, 0);
        assert_eq!(tick_verdict(&report, &output), TickVerdict::Ok);
    }

    #[test]
    fn maps_executed_skipped_and_counts() {
        let report = TickReport {
            evaluated: vec![
                EvaluatedPipeline {
                    pipeline: "raw".to_string(),
                    due: Some(Demand {
                        pipeline: "raw".to_string(),
                        source: DemandKind::Cron,
                        logical_ts: ts("2026-05-02T03:00:00Z"),
                        claim_discriminator: None,
                    }),
                    anchor_init: None,
                    catchup_advance: None,
                    skips: vec![],
                },
                EvaluatedPipeline {
                    pipeline: "staging".to_string(),
                    due: None,
                    anchor_init: None,
                    catchup_advance: None,
                    skips: vec![SourceSkip {
                        source: DemandKind::After,
                        reason: SkipReason::NotDue,
                    }],
                },
            ],
            executed: vec![ExecutedDemand {
                pipeline: "raw".to_string(),
                source: DemandKind::Cron,
                logical_ts: ts("2026-05-02T03:00:00Z"),
                submission_id: "sub-1".to_string(),
                exit_code: 0,
                outcome: TerminalOutcome::Success,
                attempts: 1,
                hold: None,
            }],
            skipped: vec![SkippedDemand {
                pipeline: "staging".to_string(),
                source: Some(DemandKind::After),
                reason: TickSkipReason::NotDue,
            }],
            skipped_whole_tick: false,
            lock_overridden: false,
            state_busy: false,
            drained: false,
            spool_unreadable: None,
        };

        let out = build_tick_output(&report, ts("2026-05-02T03:05:00Z"), false, 42);

        assert_eq!(out.command, "tick");
        assert_eq!(out.counts.evaluated, 2);
        assert_eq!(out.counts.due, 1);
        assert_eq!(out.counts.executed, 1);
        assert_eq!(out.counts.succeeded, 1);
        assert_eq!(out.counts.skipped, 1);
        assert!(!out.tick_in_progress);

        let raw = out.evaluated.iter().find(|p| p.pipeline == "raw").unwrap();
        assert!(raw.due);
        assert_eq!(raw.due_source.as_deref(), Some("cron"));
        assert!(
            raw.sources
                .iter()
                .any(|s| s.reason == "due" && s.source == "cron")
        );

        assert_eq!(out.executed[0].submission_id, "sub-1");
        assert_eq!(out.executed[0].outcome, "success");
        assert_eq!(out.skipped[0].reason, "not_due");
        assert_eq!(out.skipped[0].pipeline.as_deref(), Some("staging"));
    }

    #[test]
    fn whole_tick_skip_becomes_pipeline_less_entry() {
        let report = TickReport {
            skipped_whole_tick: true,
            ..Default::default()
        };
        let out = build_tick_output(&report, ts("2026-05-02T03:05:00Z"), false, 1);
        assert!(out.tick_in_progress);
        let entry = out
            .skipped
            .iter()
            .find(|s| s.reason == "tick_in_progress")
            .expect("a tick_in_progress skip entry");
        assert!(entry.pipeline.is_none());
        assert_eq!(out.counts.executed, 0);
    }

    #[test]
    fn history_unavailable_and_backoff_reasons_surface() {
        let report = TickReport {
            skipped: vec![
                SkippedDemand {
                    pipeline: "a".to_string(),
                    source: Some(DemandKind::After),
                    reason: TickSkipReason::HistoryUnavailable,
                },
                SkippedDemand {
                    pipeline: "b".to_string(),
                    source: Some(DemandKind::Freshness),
                    reason: TickSkipReason::FailureBackoff {
                        resume_at: ts("2026-05-02T04:00:00Z"),
                    },
                },
            ],
            ..Default::default()
        };
        let out = build_tick_output(&report, ts("2026-05-02T03:05:00Z"), true, 3);
        let a = out
            .skipped
            .iter()
            .find(|s| s.pipeline.as_deref() == Some("a"))
            .unwrap();
        assert_eq!(a.reason, "history_unavailable");
        let b = out
            .skipped
            .iter()
            .find(|s| s.pipeline.as_deref() == Some("b"))
            .unwrap();
        assert_eq!(b.reason, "failure_backoff");
        assert_eq!(b.resume_at, Some(ts("2026-05-02T04:00:00Z")));
    }
}
