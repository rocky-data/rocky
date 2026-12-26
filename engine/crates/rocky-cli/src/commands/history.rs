//! `rocky history` — display run history from the state store.

use std::path::Path;

use anyhow::Result;
use chrono::{DateTime, Utc};

use rocky_core::state::{RecordedTarget, RunRecord, SessionSource, StateStore, StoredBytesBasis};

use super::run_stored_bytes::{STORED_BYTES_ESTIMATE_NOTE, stored_bytes_cell};

use crate::output::{
    HistoryOutput, JobActor, ModelExecutionRecord, ModelHistoryOutput, RecipeExecutionRecord,
    RecipeHistoryOutput, RecipeIdentityView, RollingDimension, RollingStats, RunHistoryRecord,
    RunModelRecord, UnrecordedRunEvidence, UnrecordedRunRecord, print_json,
};

const VERSION: &str = env!("CARGO_PKG_VERSION");

/// Convert a [`SessionSource`] enum value to its JSON wire string.
/// Kept as a free fn (not a `Display` impl) so the string shape stays
/// local to `history.rs` — adding or renaming a variant shouldn't ripple
/// through other `rocky` commands that read the enum without emitting
/// JSON.
fn session_source_str(source: SessionSource) -> &'static str {
    match source {
        SessionSource::Cli => "cli",
        SessionSource::Dagster => "dagster",
        SessionSource::Lsp => "lsp",
        SessionSource::HttpApi => "http_api",
    }
}

/// Build a [`RunHistoryRecord`] from the state-store [`RunRecord`].
/// The `audit` flag controls whether the 8-field governance audit
/// trail is populated on the output record — default `false` keeps the
/// JSON payload byte-identical to schema v5 for downstream consumers
/// that haven't updated yet.
fn record_to_history(run: &RunRecord, audit: bool) -> RunHistoryRecord {
    let duration_ms = (run.finished_at - run.started_at).num_milliseconds().max(0) as u64;
    let models: Vec<RunModelRecord> = run
        .models_executed
        .iter()
        .map(|m| RunModelRecord {
            model_name: m.model_name.clone(),
            duration_ms: m.duration_ms,
            rows_affected: m.rows_affected,
            status: m.status.clone(),
            recipe_identity: RecipeIdentityView::from_execution(m),
        })
        .collect();
    let (
        triggering_identity,
        session_source,
        git_commit,
        git_branch,
        idempotency_key,
        target_catalog,
        hostname,
        rocky_version,
    ) = if audit {
        (
            run.triggering_identity.clone(),
            Some(session_source_str(run.session_source).to_string()),
            run.git_commit.clone(),
            run.git_branch.clone(),
            run.idempotency_key.clone(),
            // A target prints resolved, as `rocky run` does (#1919).
            run.target_catalog.clone(),
            Some(run.hostname.clone()),
            Some(run.rocky_version.clone()),
        )
    } else {
        (None, None, None, None, None, None, None, None)
    };
    RunHistoryRecord {
        run_id: run.run_id.clone(),
        started_at: run.started_at,
        status: format!("{:?}", run.status),
        trigger: format!("{:?}", run.trigger),
        models_executed: run.models_executed.len(),
        duration_ms,
        models,
        pipeline: run.pipeline.clone(),
        submission_id: run.submission_id.clone(),
        // Not audit-gated, like `pipeline` above (#2158 drain review, finding
        // 6): it is an operational join key `preview diff`/`preview cost`
        // need to pair a run, not a governance-audit field, so it must not
        // require `--audit` to appear.
        rocky_branch: run.rocky_branch.clone(),
        run_scope: crate::output::RunScopeKind::of(run),
        model_decisions: run
            .model_decisions
            .iter()
            .map(|d| crate::output::RunModelDecisionRecord {
                model_name: d.model_name.clone(),
                decision: d.decision.clone(),
                reason_code: d.reason_code.clone(),
                reused_from_run_id: d.reused_from_run_id.clone(),
            })
            .collect(),
        triggering_identity,
        actor: run.actor.as_ref().filter(|_| audit).map(|actor| JobActor {
            name: actor.id.to_string(),
            token_id: actor.token_id.clone().filter(|t| !t.is_empty()),
        }),
        session_source,
        git_commit,
        git_branch,
        idempotency_key,
        target_catalog,
        hostname,
        rocky_version,
        test_results: run.test_results.iter().map(Into::into).collect(),
    }
}

/// The longest prefix of `s` that is at most `max_bytes` long and ends on a
/// char boundary. Raw byte slicing (`&s[..n]`) panics mid-codepoint, and none
/// of the strings sliced for display here are guaranteed ASCII: `--recipe` is
/// an arbitrary CLI argument and model names/hashes can arrive via state sync
/// from another writer.
fn prefix_on_char_boundary(s: &str, max_bytes: usize) -> &str {
    if s.len() <= max_bytes {
        return s;
    }
    let mut end = max_bytes;
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    &s[..end]
}

/// Truncate a text-table cell to `max` bytes, appending `…` when cut, so
/// long model names don't break the fixed-column recipe-history layout.
fn truncate_cell(s: &str, max: usize) -> String {
    if s.len() <= max {
        s.to_string()
    } else {
        format!("{}…", prefix_on_char_boundary(s, max.saturating_sub(1)))
    }
}

/// Parse a `--since` filter string (RFC 3339 or `YYYY-MM-DD`) into a UTC
/// timestamp. Shared by the run-level and model-level cores.
pub(crate) fn parse_since(since: Option<&str>) -> Result<Option<DateTime<Utc>>> {
    since
        .map(|s| {
            s.parse::<DateTime<Utc>>()
                .or_else(|_| {
                    // Try parsing as date-only (YYYY-MM-DD)
                    chrono::NaiveDate::parse_from_str(s, "%Y-%m-%d")
                        .map(|d| d.and_hms_opt(0, 0, 0).unwrap().and_utc())
                })
                .map_err(|e| anyhow::anyhow!("invalid --since date: {e}"))
        })
        .transpose()
}

/// redb cache budget for request-local opens: open the store, read once, drop
/// it. Every consumer of [`history_runs_output`] (the `GET /api/v1/runs`
/// handler, `rocky history`, the MCP `history` tool) and the UI read routes
/// (`/runs/{id}/replay-check`, `/recipes/{hash}/history`) opens
/// this way. The default ~1 GiB cache capacity only turns a full-table
/// `list_runs` scan into retained RSS on glibc: +8.6 MB per request at 1,435
/// rows, ratcheting with history size while the route is polled (#1399). 1 MiB
/// is the measured budget at which the retained step collapses ~8x with
/// request latency unchanged. The other opens in this file share the shape and
/// can adopt the policy once measured.
pub(crate) const HISTORY_REQUEST_CACHE_BYTES: usize = 1 << 20;

/// How a request-local read opens the state store.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum StoreBudget {
    /// redb's cache capped at [`HISTORY_REQUEST_CACHE_BYTES`]: the HTTP routes.
    RequestScoped,
    /// redb's default cache: the CLI.
    Default,
}

/// Run `read` against the state store opened read-only with `budget` (an
/// empty in-memory view when the file does not exist; nothing is created),
/// and drop the store before returning.
///
/// The one open every request-local read uses: `GET /api/v1/runs`,
/// `/runs/{id}/replay-check` and `/recipes/{hash}/history`.
/// redb holds an exclusive file lock while a handle lives, so `read` must do
/// store reads only. Load config and models before calling it, compute after.
pub(crate) fn with_store<T>(
    state_path: &Path,
    budget: StoreBudget,
    read: impl FnOnce(&StateStore) -> Result<T>,
) -> Result<T> {
    let store = match budget {
        StoreBudget::RequestScoped => {
            StateStore::open_read_only_or_empty_with_cache(state_path, HISTORY_REQUEST_CACHE_BYTES)?
        }
        StoreBudget::Default => StateStore::open_read_only_or_empty(state_path)?,
    };
    let out = read(&store);
    drop(store);
    #[cfg(test)]
    open_probe::record(state_path, budget);
    out
}

/// Which budget each state path was opened with through [`with_store`], so a
/// route test can prove its read went through the funnel and not around it.
#[cfg(test)]
pub(crate) mod open_probe {
    use super::StoreBudget;
    use std::path::{Path, PathBuf};
    use std::sync::Mutex;

    static OPENS: Mutex<Vec<(PathBuf, StoreBudget)>> = Mutex::new(Vec::new());

    pub(super) fn record(path: &Path, budget: StoreBudget) {
        OPENS.lock().unwrap().push((path.to_path_buf(), budget));
    }

    /// The budgets `path` was opened with, oldest first.
    pub(crate) fn budgets_for(path: &Path) -> Vec<StoreBudget> {
        OPENS
            .lock()
            .unwrap()
            .iter()
            .filter(|(p, _)| p == path)
            .map(|(_, budget)| *budget)
            .collect()
    }
}

/// [`with_store`] with [`StoreBudget::RequestScoped`].
pub(crate) fn with_request_scoped_store<T>(
    state_path: &Path,
    read: impl FnOnce(&StateStore) -> Result<T>,
) -> Result<T> {
    with_store(state_path, StoreBudget::RequestScoped, read)
}

/// Build the project-level run-history output from the state store (the
/// model-unscoped `rocky history`). Pure compute — no printing — so other
/// surfaces (the MCP `history` tool) can reuse it.
pub fn history_runs_output(
    state_path: &Path,
    since: Option<&str>,
    audit: bool,
) -> Result<HistoryOutput> {
    history_runs_output_filtered(state_path, since, audit, None)
}

/// [`history_runs_output`] restricted to runs whose `trigger` matches.
///
/// The filter applies BELOW the 50-run recency cap (#1304): filtering the
/// capped result instead would let a busy project's manual runs crowd every
/// scheduler run out of the window, reporting "no matching runs" over a
/// project full of them.
pub fn history_runs_output_filtered(
    state_path: &Path,
    since: Option<&str>,
    audit: bool,
    trigger: Option<&str>,
) -> Result<HistoryOutput> {
    with_request_scoped_store(state_path, |store| {
        let since_ts = parse_since(since)?;

        let runs = match trigger {
            Some(trigger) => {
                // Match on the same Debug form the output serializes (`"Schedule"`,
                // `"Webhook"`, ...) so the filter vocabulary IS the wire vocabulary.
                store.list_runs_matching(50, |run| format!("{:?}", run.trigger) == trigger)?
            }
            None => store.list_runs(50)?,
        };
        let filtered: Vec<_> = if let Some(ts) = since_ts {
            runs.into_iter().filter(|r| r.started_at >= ts).collect()
        } else {
            runs
        };
        let runs: Vec<RunHistoryRecord> = filtered
            .iter()
            .map(|r| record_to_history(r, audit))
            .collect();
        // A trigger filter selects on a field only a record carries, so a
        // record-less run can never match it.
        let unrecorded_runs = match trigger {
            Some(_) => Vec::new(),
            None => unrecorded_runs(store, since_ts)?,
        };
        Ok(HistoryOutput {
            version: VERSION.to_string(),
            command: "history".to_string(),
            count: runs.len(),
            runs,
            unrecorded_runs,
        })
    })
}

/// The runs whose start is in the ledger and whose record is not, newest
/// first, within the same 50-run window and `--since` bound as the recorded
/// runs (#1884): replication checkpoint headers and the run-started markers
/// every other run kind writes.
fn unrecorded_runs(
    store: &StateStore,
    since: Option<DateTime<Utc>>,
) -> Result<Vec<UnrecordedRunRecord>> {
    let checkpoints = store
        .list_recordless_run_progress(UNRECORDED_RUN_LIMIT)?
        .into_iter()
        .map(|p| UnrecordedRunRecord {
            pipeline: p.scope.as_ref().map(|scope| scope.pipeline.clone()),
            run_id: p.run_id,
            started_at: p.started_at,
            evidence: UnrecordedRunEvidence::Checkpoint,
            total_tables: Some(p.total_tables),
            superseded: p.superseded,
        });
    let markers = store
        .list_recordless_run_markers(UNRECORDED_RUN_LIMIT)?
        .into_iter()
        .map(|m| UnrecordedRunRecord {
            run_id: m.run_id,
            started_at: m.started_at,
            pipeline: m.pipeline,
            evidence: UnrecordedRunEvidence::RunStarted,
            total_tables: None,
            superseded: false,
        });
    let mut runs: Vec<UnrecordedRunRecord> = checkpoints
        .chain(markers)
        .filter(|r| since.is_none_or(|ts| r.started_at >= ts))
        .collect();
    runs.sort_by(|a, b| {
        b.started_at
            .cmp(&a.started_at)
            .then_with(|| b.run_id.cmp(&a.run_id))
    });
    runs.truncate(UNRECORDED_RUN_LIMIT);
    Ok(runs)
}

/// The window [`unrecorded_runs`] lists, matching the recorded-run page.
const UNRECORDED_RUN_LIMIT: usize = 50;

/// One run by id, as `rocky history --run <id>` prints it: a
/// [`HistoryOutput`] whose `runs` holds exactly that run. The same envelope
/// as the list, so a consumer reads one shape whether it asked for fifty
/// runs or one. A run the store does not hold is an error naming the id,
/// never an empty list.
pub fn history_run_output(state_path: &Path, run_id: &str, audit: bool) -> Result<HistoryOutput> {
    let store = StateStore::open_read_only_or_empty(state_path)?;
    let run = store
        .get_run(run_id)?
        .ok_or_else(|| anyhow::anyhow!("no run with id '{run_id}' in the state store"))?;
    let runs = vec![record_to_history(&run, audit)];
    Ok(HistoryOutput {
        version: VERSION.to_string(),
        command: "history".to_string(),
        count: runs.len(),
        runs,
        unrecorded_runs: Vec::new(),
    })
}

/// Build the model-scoped run-history output from the state store (the
/// `rocky history --model <name>` path), augmenting with [`RollingStats`]
/// when `rolling_stats` is set. Pure compute — no printing.
pub fn model_history_output(
    state_path: &Path,
    model_name: &str,
    since: Option<&str>,
    rolling_stats: bool,
    window: usize,
) -> Result<ModelHistoryOutput> {
    let store = StateStore::open_read_only_or_empty(state_path)?;
    let since_ts = parse_since(since)?;

    // Fetch a wide enough pool so that rolling stats can find `window`
    // successful executions even when recent history includes failures.
    let fetch_limit = if rolling_stats {
        window.saturating_mul(5).max(100)
    } else {
        50
    };
    let executions = store.get_model_history_with_run_ids(model_name, fetch_limit)?;

    let filtered: Vec<_> = if let Some(ts) = since_ts {
        executions
            .into_iter()
            .filter(|(_, e)| e.started_at >= ts)
            .collect()
    } else {
        executions
    };
    let (run_ids, filtered): (Vec<_>, Vec<_>) = filtered.into_iter().unzip();

    let stats: Option<RollingStats> = if rolling_stats {
        Some(compute_rolling_stats(&filtered, window))
    } else {
        None
    };

    let executions: Vec<ModelExecutionRecord> = filtered
        .iter()
        .zip(run_ids)
        .map(|(e, run_id)| ModelExecutionRecord {
            run_id: Some(run_id),
            started_at: e.started_at,
            finished_at: Some(e.finished_at),
            duration_ms: e.duration_ms,
            rows_affected: e.rows_affected,
            status: format!("{:?}", e.status),
            sql_hash: e.sql_hash.clone(),
            target: e.output_target.as_ref().map(RecordedTarget::full_name),
            stored_bytes: e.stored_bytes.map(|s| s.bytes),
            stored_bytes_basis: e.stored_bytes.map(|s| s.basis),
            recipe_identity: RecipeIdentityView::from_execution(e),
        })
        .collect();
    Ok(ModelHistoryOutput {
        version: VERSION.to_string(),
        command: "history".to_string(),
        model: model_name.to_string(),
        count: executions.len(),
        executions,
        rolling_stats: stats,
    })
}

/// How many recent runs `rocky history --recipe <hash>` scans. A recipe can
/// re-run far more often than the model-agnostic `rocky history` view lists,
/// so this is deliberately larger than the 50-run default; the redb scan is
/// cheap and bounded.
const RECIPE_SCAN_RUN_LIMIT: usize = 500;

/// Build the recipe-scoped output for `rocky history --recipe <hash>` — every
/// recorded execution of one exact program, across all runs. Pure compute —
/// no printing — so other surfaces can reuse it.
///
/// Runs are scanned newest-first and each run's model executions are visited
/// in recorded order, so the result is newest-run-first. An unknown hash
/// yields an empty `executions` list (not an error): "no run produced this
/// program" is a valid, queryable answer.
pub fn recipe_history_output(
    state_path: &Path,
    recipe_hash: &str,
    since: Option<&str>,
) -> Result<RecipeHistoryOutput> {
    let store = StateStore::open_read_only_or_empty(state_path)?;
    recipe_history_from_store(&store, recipe_hash, since)
}

/// [`recipe_history_output`] with the request-local cache budget
/// ([`HISTORY_REQUEST_CACHE_BYTES`], #1399), for the HTTP route.
pub fn recipe_history_output_request_scoped(
    state_path: &Path,
    recipe_hash: &str,
    since: Option<&str>,
) -> Result<RecipeHistoryOutput> {
    with_request_scoped_store(state_path, |store| {
        recipe_history_from_store(store, recipe_hash, since)
    })
}

fn recipe_history_from_store(
    store: &StateStore,
    recipe_hash: &str,
    since: Option<&str>,
) -> Result<RecipeHistoryOutput> {
    let since_ts = parse_since(since)?;

    let runs = store.list_runs(RECIPE_SCAN_RUN_LIMIT)?;
    let mut executions: Vec<RecipeExecutionRecord> = Vec::new();
    for run in &runs {
        if let Some(ts) = since_ts
            && run.started_at < ts
        {
            continue;
        }
        for m in &run.models_executed {
            if m.recipe_hash.as_deref() != Some(recipe_hash) {
                continue;
            }
            executions.push(RecipeExecutionRecord {
                run_id: run.run_id.clone(),
                model_name: m.model_name.clone(),
                started_at: m.started_at,
                duration_ms: m.duration_ms,
                rows_affected: m.rows_affected,
                status: m.status.clone(),
                sql_hash: m.sql_hash.clone(),
                recipe_identity: RecipeIdentityView::from_execution(m),
            });
        }
    }

    Ok(RecipeHistoryOutput {
        version: VERSION.to_string(),
        command: "history".to_string(),
        recipe_hash: recipe_hash.to_string(),
        count: executions.len(),
        executions,
    })
}

/// The text form of `rocky history --model <name>`.
fn render_model_history(output: &ModelHistoryOutput) -> String {
    let mut lines = vec![
        format!("History for model: {}", output.model),
        format!(
            "{:<24} {:<10} {:<12} {:<20} {:<14} {:<10}",
            "STARTED", "DURATION", "ROWS", "STORED BYTES", "STATUS", "SQL HASH"
        ),
        "-".repeat(93),
    ];
    for exec in &output.executions {
        lines.push(format!(
            "{:<24} {:<10} {:<12} {:<20} {:<14} {:<10}",
            exec.started_at.format("%Y-%m-%d %H:%M:%S"),
            format!("{}ms", exec.duration_ms),
            exec.rows_affected
                .map(|r| r.to_string())
                .unwrap_or_else(|| "-".to_string()),
            stored_bytes_cell(exec.stored_bytes, exec.stored_bytes_basis),
            exec.status,
            prefix_on_char_boundary(&exec.sql_hash, 8),
        ));
    }
    if output
        .executions
        .iter()
        .any(|e| e.stored_bytes_basis == Some(StoredBytesBasis::AllocatedBlocks))
    {
        lines.push(STORED_BYTES_ESTIMATE_NOTE.to_string());
    }
    lines.push(format!("\nTotal executions: {}\n", output.executions.len()));
    lines.join("\n")
}

/// Execute `rocky history`.
///
/// When `audit` is true, both the JSON output (the eight new optional
/// fields on [`RunHistoryRecord`]) and the text output (a second
/// governance table below the default table) include the full audit
/// trail. Defaults preserved so existing consumers don't see a
/// schema change.
///
/// When `rolling_stats` is true and `model_filter` is set, augments
/// `ModelHistoryOutput` with a [`RollingStats`] block computed over the
/// `window` most recent successful executions.
#[allow(clippy::too_many_arguments)]
pub fn run_history(
    state_path: &Path,
    model_filter: Option<&str>,
    since: Option<&str>,
    audit: bool,
    rolling_stats: bool,
    window: usize,
    recipe: Option<&str>,
    run: Option<&str>,
    output_json: bool,
) -> Result<()> {
    if let Some(run_id) = run {
        let output = history_run_output(state_path, run_id, audit)?;
        if output_json {
            print_json(&output)?;
        } else {
            print_runs_table(&output);
            if audit {
                let store = StateStore::open_read_only_or_empty(state_path)?;
                let record = store.get_run(run_id)?.ok_or_else(|| {
                    anyhow::anyhow!("no run with id '{run_id}' in the state store")
                })?;
                print_audit_table(std::slice::from_ref(&record));
            }
        }
        return Ok(());
    }
    if let Some(recipe_hash) = recipe {
        let output = recipe_history_output(state_path, recipe_hash, since)?;
        if output_json {
            print_json(&output)?;
        } else {
            let short = prefix_on_char_boundary(recipe_hash, 16);
            println!("Executions of recipe {short}…:");
            println!(
                "{:<24} {:<24} {:<24} {:<10} {:<12} {:<10}",
                "RUN ID", "MODEL", "STARTED", "DURATION", "STATUS", "INPUT"
            );
            println!("{}", "-".repeat(106));
            for exec in &output.executions {
                let input_class = exec
                    .recipe_identity
                    .as_ref()
                    .and_then(|r| r.input_proof_class.as_deref())
                    .unwrap_or("-");
                println!(
                    "{:<24} {:<24} {:<24} {:<10} {:<12} {:<10}",
                    exec.run_id,
                    truncate_cell(&exec.model_name, 23),
                    exec.started_at.format("%Y-%m-%d %H:%M:%S"),
                    format!("{}ms", exec.duration_ms),
                    exec.status,
                    input_class,
                );
            }
            println!("\nTotal executions: {}", output.executions.len());
        }
        return Ok(());
    }
    if let Some(model_name) = model_filter {
        let output = model_history_output(state_path, model_name, since, rolling_stats, window)?;
        if output_json {
            print_json(&output)?;
        } else {
            print!("{}", render_model_history(&output));
        }
    } else {
        let output = history_runs_output(state_path, since, audit)?;
        if output_json {
            print_json(&output)?;
        } else {
            print_runs_table(&output);

            if audit {
                // Re-read the raw records for the governance table — the typed
                // output drops the audit-trail source fields when `audit` is
                // false, and the text table wants the full `RunRecord`.
                let store = StateStore::open_read_only_or_empty(state_path)?;
                let since_ts = parse_since(since)?;
                let runs = store.list_runs(50)?;
                let filtered: Vec<_> = if let Some(ts) = since_ts {
                    runs.into_iter().filter(|r| r.started_at >= ts).collect()
                } else {
                    runs
                };
                print_audit_table(&filtered);
            }
        }
    }

    Ok(())
}

/// Print the governance audit trail as a second table below the
/// default run summary. Keeps the default output untouched; operators
/// explicitly pass `--audit` when they need the governance view.
///
/// Column widths are intentionally modest — `git_commit` is printed
/// short (8 chars) and `hostname` truncated to 16, so the table stays
/// usable in a 160-column terminal.
/// The run summary table `rocky history` prints, one row per run.
fn print_runs_table(output: &HistoryOutput) {
    println!(
        "{:<24} {:<24} {:<10} {:<8} {:<10} {:<10}",
        "RUN ID", "STARTED", "STATUS", "MODELS", "TRIGGER", "SCOPE"
    );
    println!("{}", "-".repeat(89));

    for run in &output.runs {
        println!(
            "{:<24} {:<24} {:<10} {:<8} {:<10} {:<10}",
            run.run_id,
            run.started_at.format("%Y-%m-%d %H:%M:%S"),
            run.status,
            run.models_executed,
            run.trigger,
            run.run_scope.as_str(),
        );
    }
    println!("\nTotal runs: {}", output.runs.len());
    if !output.unrecorded_runs.is_empty() {
        println!(
            "\n{} run(s) started but have NO run record (still running, crashed, or the \
             record write failed) — the history above is not complete:",
            output.unrecorded_runs.len()
        );
        for run in &output.unrecorded_runs {
            println!(
                "  {:<24} {:<24} {}",
                run.run_id,
                run.started_at.format("%Y-%m-%d %H:%M:%S"),
                run.pipeline.as_deref().unwrap_or("-"),
            );
        }
    }
}

/// The ACTOR cell of the audit table: the person's name cut to 17 bytes, or `-`.
/// A `PrincipalId` is checked ASCII, so the cut cannot split a character.
fn actor_cell(run: &RunRecord) -> String {
    let full = run
        .actor
        .as_ref()
        .map_or_else(|| "-".to_string(), |a| a.id.to_string());
    full.chars().take(17).collect()
}

fn print_audit_table(runs: &[RunRecord]) {
    if runs.is_empty() {
        return;
    }
    println!();
    println!("Governance audit trail (--audit):");
    println!(
        "{:<24} {:<18} {:<18} {:<8} {:<10} {:<16} {:<20} {:<12}",
        "RUN ID", "IDENTITY", "ACTOR", "SOURCE", "COMMIT", "BRANCH", "CATALOG", "HOST"
    );
    println!("{}", "-".repeat(131));
    for run in runs {
        let run_id = &run.run_id;
        let identity = run.triggering_identity.as_deref().unwrap_or("-");
        let identity = if identity.len() > 17 {
            &identity[..17]
        } else {
            identity
        };
        let actor = actor_cell(run);
        let actor = actor.as_str();
        let source = session_source_str(run.session_source);
        let commit = run
            .git_commit
            .as_deref()
            .map(|c| &c[..c.len().min(8)])
            .unwrap_or("-");
        let branch_full = run.git_branch.as_deref().unwrap_or("-");
        let branch = if branch_full.len() > 15 {
            &branch_full[..15]
        } else {
            branch_full
        };
        let catalog_full = run.target_catalog.as_deref().unwrap_or("-");
        let catalog = if catalog_full.len() > 19 {
            &catalog_full[..19]
        } else {
            catalog_full
        };
        let host_full = run.hostname.as_str();
        let host = if host_full.len() > 11 {
            &host_full[..11]
        } else {
            host_full
        };
        println!(
            "{:<24} {:<18} {:<18} {:<8} {:<10} {:<16} {:<20} {:<12}",
            run_id, identity, actor, source, commit, branch, catalog, host
        );
    }
    println!();
    // Emit version + idempotency key as an extra per-run detail line
    // because they don't fit a fixed-column layout cleanly.
    for run in runs {
        let run_id = &run.run_id;
        let key = run.idempotency_key.as_deref().unwrap_or("-");
        println!(
            "  {}  version={}  idempotency_key={}",
            run_id, run.rocky_version, key
        );
    }
}

/// Compute population mean and std dev for a slice of `f64` values.
/// Returns `(mean, std_dev)`. Returns `(0.0, 0.0)` for an empty slice.
fn pop_mean_std(values: &[f64]) -> (f64, f64) {
    let n = values.len();
    if n == 0 {
        return (0.0, 0.0);
    }
    let mean = values.iter().sum::<f64>() / n as f64;
    let variance = values.iter().map(|v| (v - mean).powi(2)).sum::<f64>() / n as f64;
    (mean, variance.sqrt())
}

/// Compute z-score of `value` given `mean` and `std_dev`.
/// Returns `None` when `std_dev` is 0.
fn z_score(value: f64, mean: f64, std_dev: f64) -> Option<f64> {
    if std_dev == 0.0 {
        None
    } else {
        Some((value - mean) / std_dev)
    }
}

/// Compute rolling stats over `executions`, taking up to `window` most-recent
/// successful executions (status `"success"`, case-insensitive lowercase).
///
/// `executions` is expected to be newest-first (as returned by
/// `StateStore::get_model_history`). The most-recent successful execution
/// supplies the "latest" value used for the z-score.
fn compute_rolling_stats(
    executions: &[rocky_core::state::ModelExecution],
    window: usize,
) -> RollingStats {
    // Filter to successful executions, newest-first, take up to `window`.
    let successful: Vec<_> = executions
        .iter()
        .filter(|e| e.status.eq_ignore_ascii_case("success"))
        .take(window)
        .collect();

    let samples = successful.len();

    // Duration dimension — all successful executions contribute.
    let duration_values: Vec<f64> = successful.iter().map(|e| e.duration_ms as f64).collect();
    let (dur_mean, dur_std) = pop_mean_std(&duration_values);
    let dur_latest = successful.first().map(|e| e.duration_ms as f64);
    let dur_z = if samples >= 2 {
        dur_latest.and_then(|v| z_score(v, dur_mean, dur_std))
    } else {
        None
    };

    // Rows dimension — only executions where rows_affected is Some.
    let rows_values: Vec<f64> = successful
        .iter()
        .filter_map(|e| e.rows_affected.map(|r| r as f64))
        .collect();
    let (rows_mean, rows_std) = pop_mean_std(&rows_values);
    // "Latest" for rows: the most-recent successful execution that has rows_affected set.
    let rows_latest = successful
        .iter()
        .find_map(|e| e.rows_affected.map(|r| r as f64));
    let rows_z = if rows_values.len() >= 2 {
        rows_latest.and_then(|v| z_score(v, rows_mean, rows_std))
    } else {
        None
    };

    // Health score: 1.0 - clamp((max(|z_rows|, |z_duration|) - 2) / 4, 0, 1)
    let max_abs_z = match (rows_z, dur_z) {
        (Some(rz), Some(dz)) => rz.abs().max(dz.abs()),
        (Some(rz), None) => rz.abs(),
        (None, Some(dz)) => dz.abs(),
        (None, None) => 0.0,
    };
    let health_score = 1.0 - ((max_abs_z - 2.0) / 4.0).clamp(0.0, 1.0);

    RollingStats {
        window,
        samples,
        rows_affected: RollingDimension {
            mean: rows_mean,
            std_dev: rows_std,
            latest_z_score: rows_z,
        },
        duration_ms: RollingDimension {
            mean: dur_mean,
            std_dev: dur_std,
            latest_z_score: dur_z,
        },
        health_score,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rocky_core::state::{ModelExecution, RunStatus, RunTrigger};

    #[test]
    fn prefix_on_char_boundary_never_splits_a_codepoint() {
        // 16 bytes would land mid-'€' (3 bytes each): floor to the boundary.
        let s = "€€€€€€"; // 18 bytes, 6 chars
        assert_eq!(prefix_on_char_boundary(s, 16), "€€€€€");
        assert_eq!(prefix_on_char_boundary(s, 18), s);
        assert_eq!(prefix_on_char_boundary(s, 2), "");
        assert_eq!(prefix_on_char_boundary("abcdef", 4), "abcd");
        // The pre-fix shape: `&arg[..16]` panicked on exactly this input.
        assert_eq!(truncate_cell("é-model-name-that-is-long", 10), "é-model-…");
    }

    fn sample_record() -> RunRecord {
        RunRecord {
            actor: None,
            model_decisions: Vec::new(),
            run_id: "run-abc-001".to_string(),
            started_at: Utc::now(),
            finished_at: Utc::now() + chrono::Duration::seconds(30),
            status: RunStatus::Success,
            models_executed: vec![ModelExecution {
                failure: None,
                reused_from_run_id: None,
                row_count: None,
                model_name: "orders".to_string(),
                started_at: Utc::now(),
                finished_at: Utc::now(),
                duration_ms: 1234,
                rows_affected: Some(100),
                status: "success".to_string(),
                sql_hash: "hash1".to_string(),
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
            }],
            trigger: RunTrigger::Manual,
            config_hash: "cfg-hash".to_string(),
            triggering_identity: Some("hugo".to_string()),
            session_source: SessionSource::Dagster,
            git_commit: Some("1234567890abcdef1234567890abcdef12345678".to_string()),
            git_branch: Some("feat/governance".to_string()),
            idempotency_key: Some("my-key".to_string()),
            target_catalog: Some("warehouse_main".to_string()),
            hostname: "dev-laptop".to_string(),
            rocky_version: "1.16.0".to_string(),
            check_outcomes: Vec::new(),
            pipeline: None,
            submission_id: None,
            check_gate_failed: false,
            verify_after_failed: false,
            // Deliberately different from `git_branch` — the two are
            // independent fields (#2032).
            rocky_branch: Some("pr-preview-governance".to_string()),
            retry_of: None,
            test_results: Vec::new(),
            run_scope: Some(rocky_core::state::RunScope::Branch {
                name: "pr-preview-governance".to_string(),
            }),
            queued_ms: None,
            source_volumes: Vec::new(),
            output_volumes: Vec::new(),
            hold: None,
        }
    }

    /// The request-local open the UI read routes share
    /// (`/runs/{id}/replay-check`, `/recipes/{hash}/history`)
    /// really caps redb's cache. A parity test cannot tell: a bigger cache
    /// returns the same rows. Evictions only happen when the cache is full,
    /// so a store bigger than the 1 MiB budget must evict on a full scan,
    /// and the unbudgeted open (default ~1 GiB) must not.
    #[test]
    fn request_scoped_open_caps_the_redb_cache() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("state.redb");
        {
            let store = StateStore::open(&path).unwrap();
            let base = Utc::now();
            for i in 0..1_500i64 {
                let mut run = sample_record();
                run.run_id = format!("run-{i:05}");
                run.started_at = base + chrono::Duration::seconds(i);
                // ~2 KiB per row: the table is well past 1 MiB.
                run.models_executed[0].sql_hash = "x".repeat(2_048);
                run.models_executed[0].recipe_hash = Some("recipe-1".to_string());
                store.record_run(&run).unwrap();
            }
        }
        assert!(std::fs::metadata(&path).unwrap().len() > 2 * u64::from(1u32 << 20));

        let evictions = {
            with_request_scoped_store(&path, |store| {
                recipe_history_from_store(store, "recipe-1", None)?;
                Ok(store.cache_evictions())
            })
            .unwrap()
        };
        assert!(evictions > 0, "the 1 MiB budget never bound");

        let unbudgeted = {
            let store = StateStore::open_read_only_or_empty(&path).unwrap();
            recipe_history_from_store(&store, "recipe-1", None).unwrap();
            store.cache_evictions()
        };
        assert_eq!(unbudgeted, 0, "the fixture no longer discriminates");
    }

    fn named_actor(name: &str, token_id: Option<&str>) -> rocky_core::config::PrincipalRef {
        rocky_core::config::PrincipalRef {
            id: rocky_core::config::PrincipalId::try_from(name.to_string()).unwrap(),
            source: rocky_core::config::PrincipalIdSource::ServeToken,
            token_id: token_id.map(str::to_string),
        }
    }

    #[test]
    fn the_actor_shows_in_audit_output_and_the_table_cell() {
        let mut run = sample_record();
        assert_eq!(actor_cell(&run), "-");
        run.actor = Some(named_actor("alice", Some("laptop")));
        let actor = record_to_history(&run, true).actor.expect("actor");
        assert_eq!(actor.name, "alice");
        assert_eq!(actor.token_id.as_deref(), Some("laptop"));
        assert_eq!(actor_cell(&run), "alice");
        assert!(record_to_history(&run, false).actor.is_none());

        // No token id, or an empty one, leaves the key out of the JSON.
        for token in [None, Some("")] {
            run.actor = Some(named_actor("alice", token));
            let json = serde_json::to_value(record_to_history(&run, true)).unwrap();
            assert!(json["actor"].get("token_id").is_none(), "{token:?}");
            assert_eq!(json["actor"]["name"], "alice");
        }

        run.actor = Some(named_actor("a-person-with-a-long-name", None));
        assert_eq!(actor_cell(&run), "a-person-with-a-l");
    }

    #[test]
    fn record_to_history_skips_audit_fields_by_default() {
        let record = sample_record();
        let history = record_to_history(&record, false);
        assert_eq!(history.run_id, "run-abc-001");
        assert_eq!(history.trigger, "Manual");
        assert!(history.triggering_identity.is_none());
        assert!(history.session_source.is_none());
        assert!(history.git_commit.is_none());
        assert!(history.hostname.is_none());
        assert!(history.rocky_version.is_none());
        // NOT an audit field (drain review of #2158, finding 6) — an
        // operational join key like `pipeline`, so it survives the `!audit`
        // gate that zeroes every true governance-audit field above.
        assert_eq!(
            history.rocky_branch.as_deref(),
            Some("pr-preview-governance"),
            "rocky_branch must be emitted even without --audit"
        );
        // #2201: the scope is emitted without --audit too.
        assert_eq!(history.run_scope, crate::output::RunScopeKind::Branch);
    }

    /// Stored decisions reach `rocky history` without `--audit`, and a run
    /// that stored none omits the key.
    #[test]
    fn record_to_history_reports_model_decisions() {
        let mut run = sample_record();
        let bare = serde_json::to_value(record_to_history(&run, false)).unwrap();
        assert!(bare.get("model_decisions").is_none(), "{bare}");

        run.model_decisions = vec![rocky_core::state::ModelDecisionRecord {
            model_name: "orders".to_string(),
            decision: "reused".to_string(),
            reason_code: "reused_prior_bytes".to_string(),
            reused_from_run_id: Some("run-0".to_string()),
        }];
        let value = serde_json::to_value(record_to_history(&run, false)).unwrap();
        assert_eq!(
            value["model_decisions"],
            serde_json::json!([{
                "model_name": "orders",
                "decision": "reused",
                "reason_code": "reused_prior_bytes",
                "reused_from_run_id": "run-0",
            }])
        );
    }

    /// #2201: every recorded scope surfaces in `rocky history`, and a record
    /// written before runs carried a scope reads as `unrecorded`.
    #[test]
    fn record_to_history_reports_every_run_scope() {
        use crate::output::RunScopeKind;
        use rocky_core::state::RunScope;
        let mut record = sample_record();
        record.rocky_branch = None;
        for (scope, want) in [
            (Some(RunScope::Production), RunScopeKind::Production),
            (
                Some(RunScope::Shadow { schema: None }),
                RunScopeKind::Shadow,
            ),
            (
                Some(RunScope::Branch { name: "b".into() }),
                RunScopeKind::Branch,
            ),
            (None, RunScopeKind::Unrecorded),
        ] {
            record.run_scope = scope;
            assert_eq!(record_to_history(&record, false).run_scope, want);
        }
        let json = serde_json::to_value(record_to_history(&record, false)).unwrap();
        assert_eq!(json["run_scope"], "unrecorded");
    }

    #[test]
    fn record_to_history_populates_audit_fields_when_requested() {
        let record = sample_record();
        let history = record_to_history(&record, true);
        assert_eq!(history.triggering_identity.as_deref(), Some("hugo"));
        assert_eq!(history.session_source.as_deref(), Some("dagster"));
        assert_eq!(
            history.git_commit.as_deref(),
            Some("1234567890abcdef1234567890abcdef12345678")
        );
        assert_eq!(history.git_branch.as_deref(), Some("feat/governance"));
        assert_eq!(history.idempotency_key.as_deref(), Some("my-key"));
        assert_eq!(history.target_catalog.as_deref(), Some("warehouse_main"));
        assert_eq!(history.hostname.as_deref(), Some("dev-laptop"));
        assert_eq!(history.rocky_version.as_deref(), Some("1.16.0"));
        assert_eq!(
            history.rocky_branch.as_deref(),
            Some("pr-preview-governance"),
            "rocky_branch must thread through independently of git_branch"
        );
    }

    #[test]
    fn session_source_str_round_trip() {
        assert_eq!(session_source_str(SessionSource::Cli), "cli");
        assert_eq!(session_source_str(SessionSource::Dagster), "dagster");
        assert_eq!(session_source_str(SessionSource::Lsp), "lsp");
        assert_eq!(session_source_str(SessionSource::HttpApi), "http_api");
    }

    #[test]
    fn recipe_identity_view_none_when_nothing_recorded() {
        // A pre-triple / default execution records no recipe identity.
        let exec = make_exec(1, None, "success");
        assert!(
            RecipeIdentityView::from_execution(&exec).is_none(),
            "no recorded triple → omitted entirely"
        );

        let mut recorded = make_exec(1, None, "success");
        recorded.recipe_hash = Some("r-hash".to_string());
        recorded.env_hash = Some("e-hash".to_string());
        recorded.hash_scheme = Some("v1".to_string());
        let view = RecipeIdentityView::from_execution(&recorded).expect("triple present");
        assert_eq!(view.recipe_hash.as_deref(), Some("r-hash"));
        assert_eq!(view.env_hash.as_deref(), Some("e-hash"));
        assert!(view.input_hash.is_none(), "default path observes no inputs");
    }

    fn exec_with_recipe(model: &str, recipe: &str) -> ModelExecution {
        let mut e = make_exec(10, Some(5), "success");
        e.model_name = model.to_string();
        e.recipe_hash = Some(recipe.to_string());
        e.env_hash = Some("env-1".to_string());
        e.hash_scheme = Some("v1".to_string());
        e
    }

    fn run_with(run_id: &str, execs: Vec<ModelExecution>) -> RunRecord {
        RunRecord {
            actor: None,
            model_decisions: Vec::new(),
            run_id: run_id.to_string(),
            started_at: Utc::now(),
            finished_at: Utc::now() + chrono::Duration::seconds(1),
            status: RunStatus::Success,
            models_executed: execs,
            trigger: RunTrigger::Manual,
            config_hash: "cfg".to_string(),
            triggering_identity: None,
            session_source: SessionSource::Cli,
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
    fn recipe_history_filters_by_recipe_hash_across_runs() {
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join("state.redb");
        let store = rocky_core::state::StateStore::open(&path).unwrap();

        store
            .record_run(&run_with(
                "run-1",
                vec![
                    exec_with_recipe("customer_orders", "recipe-A"),
                    exec_with_recipe("raw_orders", "recipe-B"),
                ],
            ))
            .unwrap();
        // A second run re-executes the same program (recipe-A).
        store
            .record_run(&run_with(
                "run-2",
                vec![exec_with_recipe("customer_orders", "recipe-A")],
            ))
            .unwrap();
        // Drop the write handle so the read-only query can open the store
        // (redb is single-writer; a held write handle blocks the reader).
        drop(store);

        let out = recipe_history_output(&path, "recipe-A", None).unwrap();
        assert_eq!(out.count, 2, "recipe-A ran in both runs");
        assert_eq!(out.recipe_hash, "recipe-A");
        assert!(
            out.executions
                .iter()
                .all(|e| e.model_name == "customer_orders"),
            "only the recipe-A program's executions are returned"
        );
        assert!(
            out.executions.iter().all(|e| e
                .recipe_identity
                .as_ref()
                .and_then(|r| r.recipe_hash.as_deref())
                == Some("recipe-A")),
            "each execution carries its recipe-identity triple"
        );

        let other = recipe_history_output(&path, "recipe-B", None).unwrap();
        assert_eq!(other.count, 1);

        let unknown = recipe_history_output(&path, "no-such-hash", None).unwrap();
        assert_eq!(unknown.count, 0, "an unknown hash is empty, not an error");
    }

    /// Each entry carries its run, table and size. An unknown size is an
    /// absent key and a `-` cell, never `0`.
    #[test]
    fn model_history_shows_stored_bytes_and_never_a_guess() {
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join("state.redb");
        let store = StateStore::open(&path).unwrap();
        let base = Utc::now();
        let target = |catalog: &str| RecordedTarget {
            model: "orders".to_string(),
            catalog: catalog.to_string(),
            schema: "sales".to_string(),
            table: "orders".to_string(),
        };
        let size = |bytes, basis| Some(rocky_core::state::StoredBytes { bytes, basis });
        for (i, (run_id, stored_bytes, output_target)) in [
            // A view, or a record written before both fields existed.
            ("unknown", None, None),
            // A snapshot pipeline records a size and no target.
            (
                "snapshot",
                size(262_144, StoredBytesBasis::AllocatedBlocks),
                None,
            ),
            (
                "exact",
                size(10, StoredBytesBasis::DataFiles),
                Some(target("acme")),
            ),
            // A measured empty table is a real 0.
            (
                "empty",
                size(0, StoredBytesBasis::DataFiles),
                Some(target("")),
            ),
        ]
        .into_iter()
        .enumerate()
        {
            let mut exec = make_exec(5, None, "success");
            exec.finished_at = base + chrono::Duration::seconds(7);
            exec.stored_bytes = stored_bytes;
            exec.output_target = output_target;
            let mut run = run_with(run_id, vec![exec]);
            run.started_at = base - chrono::Duration::minutes(i as i64);
            store.record_run(&run).unwrap();
        }
        drop(store);

        let out = model_history_output(&path, "orders", None, false, 20).unwrap();
        let json = serde_json::to_value(&out).unwrap();
        let execs = json["executions"].as_array().unwrap();
        let ids: Vec<_> = execs
            .iter()
            .map(|e| e["run_id"].as_str().unwrap())
            .collect();
        assert_eq!(ids, ["unknown", "snapshot", "exact", "empty"]);
        assert_eq!(
            out.executions[0].finished_at,
            Some(base + chrono::Duration::seconds(7))
        );
        for key in ["target", "stored_bytes", "stored_bytes_basis"] {
            assert!(execs[0].get(key).is_none(), "{key}: {}", execs[0]);
        }
        assert_eq!(execs[1]["stored_bytes"], 262_144);
        assert_eq!(execs[1]["stored_bytes_basis"], "allocated_blocks");
        assert!(execs[1].get("target").is_none());
        assert_eq!(execs[2]["target"], "acme.sales.orders");
        assert_eq!(execs[2]["stored_bytes_basis"], "data_files");
        assert_eq!(execs[3]["target"], "sales.orders");
        assert_eq!(execs[3]["stored_bytes"], 0);

        let text = render_model_history(&out);
        // The date and the time are two words, so the size is the fifth.
        let cells: Vec<_> = text
            .lines()
            .skip(3)
            .take(4)
            .map(|line| line.split_whitespace().nth(4).unwrap())
            .collect();
        assert_eq!(cells, ["-", "262144", "10", "0"]);
        assert_eq!(text.matches("262144 (est)").count(), 1, "{text}");
        assert!(text.contains(STORED_BYTES_ESTIMATE_NOTE), "{text}");
        assert!(text.ends_with("\n\nTotal executions: 4\n"), "{text}");
    }

    /// The estimate note prints only when a row is an estimate.
    #[test]
    fn model_history_text_has_no_estimate_note_without_an_estimate() {
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join("state.redb");
        let store = StateStore::open(&path).unwrap();
        store
            .record_run(&run_with("r", vec![make_exec(5, None, "success")]))
            .unwrap();
        drop(store);
        let out = model_history_output(&path, "orders", None, false, 20).unwrap();
        assert!(!render_model_history(&out).contains("(est)"));
    }

    // ── helpers ──────────────────────────────────────────────────────────────

    fn make_exec(duration_ms: u64, rows_affected: Option<u64>, status: &str) -> ModelExecution {
        ModelExecution {
            failure: None,
            reused_from_run_id: None,
            row_count: None,
            model_name: "orders".to_string(),
            started_at: Utc::now(),
            finished_at: Utc::now(),
            duration_ms,
            rows_affected,
            status: status.to_string(),
            sql_hash: "abc".to_string(),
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

    // ── rolling stats unit tests ─────────────────────────────────────────────

    /// All samples equal → std_dev = 0, z_score = None, health = 1.0.
    #[test]
    fn rolling_stats_all_equal_samples() {
        let execs = vec![
            make_exec(100, Some(50), "success"),
            make_exec(100, Some(50), "success"),
            make_exec(100, Some(50), "success"),
        ];
        let stats = compute_rolling_stats(&execs, 20);
        assert_eq!(stats.samples, 3);
        assert!((stats.duration_ms.mean - 100.0).abs() < 1e-9);
        assert!((stats.duration_ms.std_dev).abs() < 1e-9);
        assert!(
            stats.duration_ms.latest_z_score.is_none(),
            "std_dev=0 → z=None"
        );
        assert!((stats.rows_affected.mean - 50.0).abs() < 1e-9);
        assert!(stats.rows_affected.std_dev.abs() < 1e-9);
        assert!(stats.rows_affected.latest_z_score.is_none());
        assert!((stats.health_score - 1.0).abs() < 1e-9);
    }

    /// Window of size 1: single sample → std_dev = 0, z = None, health = 1.0.
    #[test]
    fn rolling_stats_single_sample() {
        let execs = vec![make_exec(200, Some(10), "success")];
        let stats = compute_rolling_stats(&execs, 20);
        assert_eq!(stats.samples, 1);
        assert!((stats.duration_ms.mean - 200.0).abs() < 1e-9);
        assert!(stats.duration_ms.std_dev.abs() < 1e-9);
        assert!(stats.duration_ms.latest_z_score.is_none());
        assert!((stats.rows_affected.mean - 10.0).abs() < 1e-9);
        assert!(stats.rows_affected.latest_z_score.is_none());
        assert!((stats.health_score - 1.0).abs() < 1e-9);
    }

    /// Normal case — hand-computed values.
    ///
    /// Samples (newest-first, as `get_model_history` returns):
    ///   duration_ms = [30, 20, 10]  → mean=20, pop-std=√(200/3) ≈ 8.165
    ///   rows_affected = [30, 20, 10]
    ///   latest (first element) = 30
    ///   z_duration = (30 - 20) / √(200/3) ≈ 1.2247
    ///   z_rows = same
    ///   max |z| ≈ 1.2247 < 2 → health = 1.0
    #[test]
    fn rolling_stats_normal_case() {
        // Newest-first
        let execs = vec![
            make_exec(30, Some(30), "success"),
            make_exec(20, Some(20), "success"),
            make_exec(10, Some(10), "success"),
        ];
        let stats = compute_rolling_stats(&execs, 20);
        assert_eq!(stats.samples, 3);

        let expected_mean = 20.0_f64;
        let expected_std = (200.0_f64 / 3.0).sqrt();
        let expected_z = (30.0 - expected_mean) / expected_std;

        assert!((stats.duration_ms.mean - expected_mean).abs() < 1e-9);
        assert!((stats.duration_ms.std_dev - expected_std).abs() < 1e-9);
        let dz = stats
            .duration_ms
            .latest_z_score
            .expect("z_score should be Some");
        assert!((dz - expected_z).abs() < 1e-9);

        assert!((stats.rows_affected.mean - expected_mean).abs() < 1e-9);
        let rz = stats
            .rows_affected
            .latest_z_score
            .expect("rows z_score should be Some");
        assert!((rz - expected_z).abs() < 1e-9);

        // max |z| ≈ 1.2247 < 2 → health_score = 1.0
        assert!((stats.health_score - 1.0).abs() < 1e-9);
    }

    /// Non-successful executions are excluded from rolling stats.
    #[test]
    fn rolling_stats_filters_non_success() {
        let execs = vec![
            make_exec(100, Some(10), "success"),
            make_exec(999, Some(9999), "failure"),
            make_exec(100, Some(10), "success"),
        ];
        let stats = compute_rolling_stats(&execs, 20);
        assert_eq!(stats.samples, 2, "failure row should be excluded");
        assert!((stats.duration_ms.mean - 100.0).abs() < 1e-9);
    }

    /// Health degrades linearly from 1.0 at |z|=2 to 0.0 at |z|=6.
    #[test]
    fn rolling_stats_health_score_formula() {
        // Construct samples where latest z ≈ 4 (midpoint → health = 0.5).
        // Use values [0, 0, ..., 0, 8] (9 zeros + one 8) → mean=0.8, pop-std ≈ 2.4,
        // latest (8) → z ≈ 3.0 → health = 1 - (3-2)/4 = 0.75
        let mut execs: Vec<ModelExecution> =
            std::iter::repeat_with(|| make_exec(0, Some(0), "success"))
                .take(9)
                .collect();
        // Prepend the "newest" outlier (duration=8, rows=8)
        execs.insert(0, make_exec(8, Some(8), "success"));

        let stats = compute_rolling_stats(&execs, 20);
        // mean = (8 + 0*9) / 10 = 0.8
        // variance = (sum of (v - 0.8)^2) / 10 = (9 * 0.64 + 1 * 51.84) / 10 = 5.76 → std = 2.4
        let mean = 0.8_f64;
        let std = 2.4_f64;
        let z = (8.0 - mean) / std; // ≈ 3.0
        let expected_health = 1.0 - ((z - 2.0) / 4.0).clamp(0.0, 1.0);

        assert!((stats.duration_ms.mean - mean).abs() < 1e-9);
        assert!((stats.duration_ms.std_dev - std).abs() < 1e-9);
        let dz = stats.duration_ms.latest_z_score.expect("z should be Some");
        assert!((dz - z).abs() < 1e-9);
        assert!((stats.health_score - expected_health).abs() < 1e-9);
    }

    /// `rocky history --run <id>` is `history_run_output` plus one
    /// `print_json`: the list envelope holding exactly that run, `--audit`
    /// honoured the same way as the list.
    #[test]
    fn history_run_output_serves_exactly_one_run() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("state.redb");
        {
            let store = StateStore::open(&path).unwrap();
            let mut other = sample_record();
            other.run_id = "run-other".to_string();
            store.record_run(&other).unwrap();
            store.record_run(&sample_record()).unwrap();
        }

        let out = history_run_output(&path, "run-abc-001", false).unwrap();
        assert_eq!(out.command, "history");
        assert_eq!(out.count, 1);
        assert_eq!(out.runs.len(), 1);
        assert_eq!(out.runs[0].run_id, "run-abc-001");
        assert!(
            out.runs[0].hostname.is_none(),
            "audit fields stay absent without --audit"
        );

        let audited = history_run_output(&path, "run-abc-001", true).unwrap();
        assert_eq!(audited.runs[0].hostname.as_deref(), Some("dev-laptop"));

        let err = history_run_output(&path, "run-none", false).unwrap_err();
        assert!(err.to_string().contains("run-none"), "{err}");
    }
}
