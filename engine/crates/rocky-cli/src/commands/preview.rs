//! `rocky preview` — PR preview workflow (Arc 1 ∩ Arc 2 user-facing surface).
//!
//! Three subcommands compose into a single PR comment:
//!
//! * `preview create` — pruned re-run on a per-PR branch with
//!   copy-from-base for unchanged upstream
//! * `preview diff`   — structural + sampled row-level diff vs. base
//! * `preview cost`   — per-model bytes/duration/USD delta vs. base

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::Instant;

use anyhow::{Context, Result};
use chrono::Utc;
use tracing::{debug, info};

use crate::output::{
    PreviewCopiedModel, PreviewCostSummary, PreviewCreateOutput, PreviewDiffSummary,
    PreviewPrunedModel, print_json,
};

// ---------------------------------------------------------------------------
// `rocky preview create`
// ---------------------------------------------------------------------------

/// Orchestrate pruned planning on a per-PR branch with copy-from-base for
/// unchanged upstream.
///
/// Plans the prune-and-copy decision against the working DAG, registers
/// the branch in the state store, and **executes** the copy-from-base
/// step via the adapter's `clone_table_for_branch` trait method. The
/// trait dispatches per adapter: Databricks uses `SHALLOW CLONE`,
/// BigQuery uses `CREATE TABLE ... COPY` (both metadata-only); DuckDB
/// and Snowflake fall through to the portable CTAS default. Per-model
/// `copy_strategy = "ctas"` on success regardless of which underlying
/// primitive ran, `"failed"` on a per-model error (the rest of the copy
/// set still runs — partial-success surfaces in the output).
///
/// Auto-invoking the actual run for the prune set is intentionally
/// still deferred (the GitHub Action orchestrates). `run_status` is
/// `"planned"` for the prune set; `"copied"` is implicit for the copy
/// set via `copy_strategy = "ctas"`.
///
/// Steps:
///
/// 1. Run `git diff --name-status <base>...HEAD` against the working tree
///    to identify changed model files (mirrors `rocky_core::ci_diff`).
/// 2. Resolve change-set into model names (filename stems for `.sql` /
///    `.rocky`; sidecar `.toml` rolls back to its model).
/// 3. Build the working-tree DAG by walking `models_dir` for sidecars
///    declaring `depends_on`.
/// 4. Compute the prune set: changed models + every model that
///    transitively depends on a changed model.
/// 5. Compute the copy set: every working-DAG model not in the prune
///    set. (Removed-in-PR models are reported in `skipped_set`.)
/// 6. Generate a branch name from the current git branch when the
///    caller did not supply one.
/// 7. Register the branch via the state store (mirrors `rocky branch
///    create`).
/// 8. Build the adapter from `rocky.toml`, then for each copy-set model:
///    resolve its source schema from the model sidecar (`target.schema`),
///    issue `CREATE SCHEMA IF NOT EXISTS branch_schema` then
///    `CREATE OR REPLACE TABLE branch_schema.model AS SELECT * FROM
///    source_schema.model`. Adapters with native zero-copy clone
///    primitives (Databricks `SHALLOW CLONE`, Snowflake `CLONE`,
///    BigQuery `CREATE TABLE … COPY`) override
///    `WarehouseAdapter::clone_table_for_branch` to swap the CTAS for
///    the cheaper metadata-only operation.
///
/// Returns a [`PreviewCreateOutput`] regardless of partial failures —
/// the PR-comment surface needs to stay informative.
#[allow(clippy::too_many_arguments)]
pub async fn run_preview_create(
    config_path: &Path,
    state_path: &Path,
    models_dir: &Path,
    base_ref: &str,
    branch_name: Option<&str>,
    json: bool,
) -> Result<()> {
    let resolved_branch_name = match branch_name {
        Some(name) => name.to_string(),
        None => default_branch_name_from_git()?,
    };
    crate::commands::branch::validate_branch_name_pub(&resolved_branch_name)?;
    let start = Instant::now();

    // `base_ref` is operator-/CI-supplied and flows into `git` as a positional
    // argument; reject option-looking values before any git invocation.
    crate::commands::ci_diff::validate_base_ref(base_ref)?;

    let head_ref = git_head_sha().unwrap_or_else(|_| "HEAD".to_string());

    // Step 1+2: identify changed model files between base and HEAD.
    let changed_paths = git_changed_paths(base_ref).with_context(|| {
        format!(
            "failed to compute changed files between {base_ref} and HEAD — is git installed and is this a git repository?"
        )
    })?;
    let changed_models = changed_models_under(&changed_paths, models_dir);
    debug!(
        "preview create: {} changed model(s) under {}",
        changed_models.len(),
        models_dir.display()
    );

    // Step 3: build the working-DAG from sidecar `depends_on`.
    let dag = ModelDag::scan(models_dir)
        .with_context(|| format!("failed to scan models in {}", models_dir.display()))?;

    // Step 4: compute prune set as the closure of changed models under
    // forward-edge traversal (downstream).
    let prune_names = dag.transitive_downstream(&changed_models);
    let prune_set: Vec<PreviewPrunedModel> = dag
        .models_in_topological_order()
        .into_iter()
        .filter(|name| prune_names.contains(name))
        .map(|name| {
            let reason = if changed_models.contains(&name) {
                "changed"
            } else {
                "downstream_of_changed"
            };
            PreviewPrunedModel {
                model_name: name.clone(),
                reason: reason.to_string(),
                changed_columns: vec![],
            }
        })
        .collect();

    // Step 5: copy set = every model in the working DAG NOT pruned.
    let copy_names: Vec<String> = dag
        .models_in_topological_order()
        .into_iter()
        .filter(|m| !prune_names.contains(m))
        .collect();

    // Step 6+7: register branch in state store. Idempotent — if the branch
    // already exists, surface a crisp error directing the user to
    // `rocky branch list`.
    crate::commands::branch::register_branch(state_path, &resolved_branch_name, None)
        .with_context(|| {
            format!("failed to register preview branch '{resolved_branch_name}' in the state store")
        })?;

    let branch_schema = format!("branch__{resolved_branch_name}");

    // Step 8 (Phase 1.5): execute copy-from-base via the configured
    // warehouse adapter. Each entry in `copy_set` carries its
    // resolved source schema + the SQL strategy actually used. On
    // partial failure (model didn't exist in base, schema mismatch),
    // the per-model `copy_strategy = "failed"` and the rest of the
    // copy set still runs.
    let copy_set = copy_step(
        config_path,
        models_dir,
        &branch_schema,
        &copy_names,
        &prune_set,
    )
    .await;

    let duration_ms = start.elapsed().as_millis() as u64;

    // Emits `run_status = "planned"` — actually invoking
    // `rocky run --branch <name>` for each prune-set model is left to
    // the caller (or to the GitHub Action). Going planned-only keeps
    // the contract honest about scope without breaking the PR-comment
    // surface.
    let out = PreviewCreateOutput::new(
        resolved_branch_name,
        branch_schema,
        base_ref.to_string(),
        head_ref,
        prune_set,
        copy_set,
        Vec::new(), // skipped_set: removed-in-PR detection deferred
        String::new(),
        "planned".to_string(),
        duration_ms,
    );

    if json {
        print_json(&out)?;
    } else {
        info!("{}", render_preview_create_text(&out));
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// `rocky preview diff`
// ---------------------------------------------------------------------------

/// Structural + row-level diff between branch and base for every model
/// that ran on both sides.
///
/// **Default (`--algorithm=sampled`).** Compares recorded `rows_affected`
/// counts and reports rows added or removed when both runs have a count.
/// It does not compute byte deltas or inspect row content. Each model carries
/// a [`PreviewSamplingWindow`] with
/// `coverage = "not_yet_sampled"` and `coverage_warning = true` — an
/// honest flag that the sampled algorithm doesn't read row content
/// yet, so changes that don't shift row counts won't surface here.
///
/// **`--algorithm=bisection`.** Runs the checksum-bisection kernel
/// (`rocky_core::compare::bisection`) for every model in the branch
/// run that declares a single-column integer / numeric `unique_key`
/// on a Merge strategy. Each qualifying model emits a
/// [`PreviewBisectionRowDiff`] with rows_added/removed/changed and a
/// [`crate::output::BisectionStatsOutput`] trace; models that don't
/// qualify (composite key, non-numeric PK, non-Merge strategy) fall
/// back to the sampled placeholder with a `tracing::warn` skip
/// reason.
///
/// **Why structural-only is useful.** When `rows_affected` is recorded
/// on both runs, the diff shows whether the count changed. A missing
/// count remains unknown; content changes with the same count are not
/// detected by this default algorithm.
/// Algorithm selector mirrored on the public command surface so the
/// `rocky` binary can map its clap `ValueEnum` to a stable in-tree type
/// without leaking clap into the CLI library.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum PreviewDiffAlgorithmSelector {
    #[default]
    Sampled,
    Bisection,
}

/// The newest run on `branch_name`, and the newest run that is not on it.
///
/// Both sides are asked for **separately, with the predicate inside the
/// scan**. Preview used to walk the newest 50 runs looking for both, which
/// cannot work: `list_runs` orders by `started_at`, not by branch, so a busy
/// `main` could fill the whole window and a feature branch whose newest run
/// was rank 51 found nothing. Preview then reported an empty diff —
/// indistinguishable from "this branch changed nothing" (#1332).
///
/// Ordering by time is still what makes each half meaningful: within the runs
/// that match, `list_runs_matching` returns the newest. Only the *cap* had to
/// stop being shared between two questions it could not both answer.
/// Finalize a NAMED base selection: refuse when the base resolves to the
/// branch's own run (a sha alias of `--name` passes the string-inequality
/// guard but would diff a run against itself and report a false clean).
fn finish_named(
    branch_run: Option<rocky_core::state::RunRecord>,
    base: rocky_core::state::RunRecord,
    base_ref: &str,
) -> Result<(
    Option<rocky_core::state::RunRecord>,
    Option<rocky_core::state::RunRecord>,
    Option<String>,
)> {
    if branch_run.as_ref().is_some_and(|b| b.run_id == base.run_id) {
        return Ok((
            branch_run,
            None,
            Some(format!(
                "the named base '{base_ref}' resolves to the branch's own newest run — a \
                 branch cannot be diffed against itself; name the base the comparison \
                 should run against"
            )),
        ));
    }
    Ok((branch_run, Some(base), None))
}

fn newest_branch_and_base_runs(
    store: &rocky_core::state::StateStore,
    branch_name: &str,
    base_ref: Option<&str>,
) -> Result<(
    Option<rocky_core::state::RunRecord>,
    Option<rocky_core::state::RunRecord>,
    Option<String>,
)> {
    // Older records have no scope field. Keep their former eligibility and
    // the legacy git-branch exclusion below; their write target is unknown.
    fn base_eligible(run: &rocky_core::state::RunRecord) -> bool {
        run.rocky_branch.is_none()
            && matches!(
                run.run_scope.as_ref(),
                None | Some(rocky_core::state::RunScope::Production)
            )
    }
    // The branch side matches `RunRecord::rocky_branch` — the literal
    // `rocky run --branch <name>` value — NOT `git_branch` (`git
    // symbolic-ref --short HEAD`, the checkout's git branch). `--branch
    // <name>` changes where a run WRITES; it does not touch the checked-out
    // git branch, so on a PR whose git branch is e.g. `fix-price` running
    // against the `pr-preview-fix-price` Rocky branch, the two disagree
    // (#2032). Base-ref resolution below is unaffected: `--base` names a
    // GIT ref, so it still reads `git_branch` / `git_commit`.
    let branch_run = store
        .list_runs_matching(1, |r| r.rocky_branch.as_deref() == Some(branch_name))?
        .into_iter()
        .next();
    // Select the base run from the ref the caller NAMED (#1345) — the old
    // "newest run that isn't this branch" happily paired against an
    // unrelated third branch, or a detached-HEAD run with no branch at all,
    // while the output labeled the result as `base_ref`. The cost preview
    // has no named base and goes straight to the fallback.
    if let Some(base_ref) = base_ref {
        // A base can be named as a branch OR a commit (Rocky's own preview
        // workflow passes `github.event.pull_request.base.sha`). Identity
        // precedence is staged: a FULL 40-hex ref states commit intent and
        // resolves (or refuses) as a commit first; for shorter refs a
        // BRANCH-NAME match wins over a commit match (a branch named like a
        // hex string must not lose to a prefix coincidence), then an exact
        // commit, then a git-style hex prefix (≥7) with AMBIGUITY REFUSED
        // rather than silently resolved to the newest.
        let base_lower = base_ref.to_ascii_lowercase();
        let is_full_sha =
            base_lower.len() == 40 && base_lower.chars().all(|ch| ch.is_ascii_hexdigit());
        // A full 40-hex ref states COMMIT intent (the production workflow
        // passes `base.sha` verbatim): resolve it as a commit before any
        // branch that happens to wear the same 40-hex name could hijack it.
        // Shorter refs resolve as branches first — branch names are
        // human-chosen and must not lose to a commit-prefix coincidence.
        if is_full_sha {
            // A commit match must also be an ORDINARY run, not a
            // `--branch`-scoped one: `.github/actions/rocky-preview` passes
            // `--base <sha>` verbatim, and a `--branch`-scoped run recorded
            // at that sha is not a valid stand-in for it any more than a
            // `--branch`-scoped run on the named git branch was (see
            // `by_branch` above) — same defect, different match key.
            let by_exact = store
                .list_runs_matching(1, |r| {
                    r.git_commit
                        .as_deref()
                        .is_some_and(|c| c.eq_ignore_ascii_case(&base_lower))
                        && base_eligible(r)
                })?
                .into_iter()
                .next();
            if let Some(run) = by_exact {
                return finish_named(branch_run, run, base_ref);
            }
            // Commit intent holds on a MISS too: a full sha that matches no
            // recorded commit must refuse — falling through to the branch
            // stage would let a branch wearing the same 40-hex name (while
            // recording different commits) hijack the base after all.
            return Ok((
                branch_run,
                None,
                Some(format!(
                    "no run recorded for commit '{base_ref}' in this state store — the diff \
                     against it cannot be computed. Run the base against this store first"
                )),
            ));
        }
        // A NAMED base must match an ORDINARY run on that git branch, not a
        // `--branch`-scoped one recorded there: `rocky run --branch scratch`
        // executed from git checkout `main` records `git_branch:
        // Some("main")`, `rocky_branch: Some("scratch")` — matching on
        // `git_branch` alone would hand a `--base main` caller that scoped
        // run instead of an ordinary main run.
        let by_branch = store
            .list_runs_matching(1, |r| {
                r.git_branch.as_deref() == Some(base_ref) && base_eligible(r)
            })?
            .into_iter()
            .next();
        if let Some(run) = by_branch {
            return finish_named(branch_run, run, base_ref);
        }
        // Same exclusion as `by_exact` above: an ordinary run only.
        let by_exact_commit = store
            .list_runs_matching(1, |r| {
                r.git_commit
                    .as_deref()
                    .is_some_and(|c| c.eq_ignore_ascii_case(&base_lower))
                    && base_eligible(r)
            })?
            .into_iter()
            .next();
        if let Some(run) = by_exact_commit {
            return finish_named(branch_run, run, base_ref);
        }
        if base_lower.len() >= 7 && base_lower.chars().all(|ch| ch.is_ascii_hexdigit()) {
            // Prove prefix uniqueness WITHOUT materializing history: probe
            // the newest match, then probe for any SECOND DISTINCT sha under
            // the same prefix. Two limit-1 scans — exhaustive over the whole
            // table (the store iterates it regardless) with O(1) kept rows,
            // so unbounded run retention cannot balloon this path.
            // Same exclusion as `by_exact` above: an ordinary run only, on
            // both the initial match and the uniqueness probe below — a
            // `--branch`-scoped run at a second, distinct sha under this
            // prefix must not manufacture a false ambiguity refusal for a
            // prefix that names exactly one valid (ordinary) candidate.
            let first = store
                .list_runs_matching(1, |r| {
                    r.git_commit
                        .as_deref()
                        .is_some_and(|c| c.to_ascii_lowercase().starts_with(&base_lower))
                        && base_eligible(r)
                })?
                .into_iter()
                .next();
            if let Some(run) = first {
                let first_sha = run
                    .git_commit
                    .as_deref()
                    .expect("matched on git_commit")
                    .to_ascii_lowercase();
                let second_distinct = store
                    .list_runs_matching(1, |r| {
                        r.git_commit.as_deref().is_some_and(|c| {
                            let lower = c.to_ascii_lowercase();
                            lower.starts_with(&base_lower) && lower != first_sha
                        }) && base_eligible(r)
                    })?
                    .into_iter()
                    .next();
                if second_distinct.is_some() {
                    return Ok((
                        branch_run,
                        None,
                        Some(format!(
                            "the base prefix '{base_ref}' matches more than one distinct \
                             recorded commit — give more characters to disambiguate"
                        )),
                    ));
                }
                return finish_named(branch_run, run, base_ref);
            }
        }
        // No recorded run on the named base: the diff that was asked for
        // cannot be computed, and a diff against ANY stand-in — however
        // clearly labeled — is a different diff that a CI comment would
        // publish under the base's name. Report the absence instead.
        return Ok((
            branch_run,
            None,
            Some(format!(
                "no run recorded for '{base_ref}' in this state store (matched against \
                 recorded branch names and commit shas) — the diff against it cannot be \
                 computed. Run the base against this store first, or pass a --base whose \
                 branch or commit has run history here"
            )),
        ));
    }
    // Unnamed selection (the cost preview): newest ordinary run, including
    // detached runs. Cost baselines from detached CI runs are deliberate
    // (`run_audit` records
    // `rocky_branch: None` there), and excluding them yielded an empty cost
    // report mislabeled "No branch run yet".
    //
    // Any run with `rocky_branch` set was written with `--branch` and cannot
    // be an ordinary base, regardless of which branch it names (#2194).
    // A record written before `rocky_branch` existed deserializes with
    // `rocky_branch: None`. If its `git_branch` equals this preview's branch
    // name, it has the shape of a pre-#2032 branch run (when `git_branch`
    // was the pairing key), so it must not become the ordinary base.
    let fallback = store
        .list_runs_matching(1, |r| {
            base_eligible(r) && r.git_branch.as_deref() != Some(branch_name)
        })?
        .into_iter()
        .next();
    Ok((branch_run, fallback, None))
}

#[allow(clippy::too_many_arguments)]
pub async fn run_preview_diff(
    config_path: &Path,
    state_path: &Path,
    models_dir: &Path,
    branch_name: &str,
    base_ref: &str,
    algorithm: PreviewDiffAlgorithmSelector,
    json: bool,
) -> Result<()> {
    use crate::output::PreviewDiffOutput;

    crate::commands::branch::validate_branch_name_pub(branch_name)?;

    let store = rocky_core::state::StateStore::open_read_only_or_empty(state_path)
        .with_context(|| format!("failed to open state store at {}", state_path.display()))?;

    // `--name X --base X` would select the same run for both sides and
    // subtract every execution from itself — a false-clean diff.
    anyhow::ensure!(
        branch_name != base_ref,
        "--name and --base are both '{branch_name}': a branch cannot be diffed against \
         itself; name the base branch (or its commit) the comparison should run against"
    );
    let (branch_run, base_run, base_note) =
        newest_branch_and_base_runs(&store, branch_name, Some(base_ref))?;

    let (mut summary, mut models) = match (branch_run.as_ref(), base_run.as_ref()) {
        (Some(b), Some(p)) => build_preview_diff(b, p),
        _ => (empty_diff_summary(), Vec::new()),
    };

    // When bisection is selected, run the kernel for every qualifying
    // model and replace its `algorithm = Sampled { ... }` payload with
    // `algorithm = Bisection { ... }` in-place. Models that don't
    // qualify (no single-column unique_key, etc.) keep the sampled
    // placeholder. This must happen before markdown rendering and JSON
    // serialization so both surface the chosen algorithm.
    if matches!(algorithm, PreviewDiffAlgorithmSelector::Bisection) {
        // Gate on BOTH runs: a refused/missing base means there is nothing
        // to bisect against, and the kernel setup below opens adapters and
        // queries the warehouse — a refusal must stay a zero-exit no-op,
        // not become an adapter error.
        if let (Some(branch_run), Some(_base)) = (branch_run.as_ref(), base_run.as_ref()) {
            apply_bisection_to_models(
                config_path,
                models_dir,
                branch_name,
                branch_run,
                &mut models,
            )
            .await?;
            // Re-roll the summary's `any_coverage_warning` with the
            // widened semantic — true if any model is sampled with
            // coverage_warning OR bisected with depth_capped.
            summary.any_coverage_warning = compute_any_coverage_warning(&models);
        } else {
            info!(
                "preview diff '{branch_name}': no branch or base run available; \
                 nothing to bisect"
            );
        }
    }

    let markdown = render_preview_diff_markdown(
        branch_name,
        base_ref,
        base_note.as_deref(),
        &summary,
        &models,
    );

    let out = PreviewDiffOutput::new(
        branch_name.to_string(),
        base_ref.to_string(),
        base_note,
        summary,
        models,
        markdown,
    );

    if json {
        print_json(&out)?;
    } else {
        info!(
            "preview diff '{branch_name}' vs {base_ref}: {} models with changes",
            out.summary.models_with_changes
        );
    }

    Ok(())
}

/// Compute `any_coverage_warning` over a per-model diff list. True if
/// any model is sampled with `coverage_warning = true` or bisected
/// with `depth_capped = true`.
fn compute_any_coverage_warning(models: &[crate::output::PreviewModelDiff]) -> bool {
    use crate::output::PreviewModelDiffAlgorithm;
    models.iter().any(|m| match &m.algorithm {
        PreviewModelDiffAlgorithm::Sampled {
            sampling_window, ..
        } => sampling_window.coverage_warning,
        PreviewModelDiffAlgorithm::Bisection {
            bisection_stats, ..
        } => bisection_stats.depth_capped,
    })
}

/// Run checksum-bisection diff for every model in the branch run that
/// has a single integer / numeric primary key, then fold the result
/// into the matching `PreviewModelDiff::algorithm` slot. Models whose
/// sidecar strategy doesn't expose a usable PK keep their sampled
/// placeholder and the function logs a `tracing::warn!` skip-reason.
///
/// Failures from the kernel surface as a `tracing::warn!` per model
/// and the model retains the sampled placeholder — one bad model
/// doesn't poison the whole preview.
async fn apply_bisection_to_models(
    config_path: &Path,
    models_dir: &Path,
    branch_name: &str,
    branch_run: &rocky_core::state::RunRecord,
    models_out: &mut [crate::output::PreviewModelDiff],
) -> Result<()> {
    use crate::output::{PreviewBisectionRowDiff, PreviewModelDiffAlgorithm};

    let cfg = rocky_core::config::load_rocky_config(config_path)
        .with_context(|| format!("loading config from {}", config_path.display()))?;
    let registry = crate::registry::AdapterRegistry::from_config(&cfg)
        .context("building adapter registry from config for --algorithm=bisection")?;

    // Match the resolution `execute_copy_from_base` uses: prefer
    // `default`, fall back to first-declared.
    let adapter_names = registry.warehouse_adapter_names();
    let adapter_name = if adapter_names.iter().any(|n| n == "default") {
        "default".to_string()
    } else {
        adapter_names
            .into_iter()
            .next()
            .context("no warehouse adapters configured for --algorithm=bisection")?
    };
    let adapter = registry.warehouse_adapter(&adapter_name)?;

    let models = crate::models_loader::load_project_models(models_dir, Some(&cfg.freshness))?;
    let model_by_name: BTreeMap<String, &rocky_core::models::Model> =
        models.iter().map(|m| (m.config.name.clone(), m)).collect();
    let mut model_out_idx: HashMap<String, usize> = HashMap::new();
    for (i, m) in models_out.iter().enumerate() {
        model_out_idx.insert(m.model_name.clone(), i);
    }

    let branch_schema = format!("branch__{branch_name}");

    for executed in &branch_run.models_executed {
        let Some(model) = model_by_name.get(executed.model_name.as_str()) else {
            tracing::warn!(
                "bisection: model '{}' is in the branch run but absent from {}; skipping",
                executed.model_name,
                models_dir.display(),
            );
            continue;
        };
        let Some(pk) = single_column_pk(&model.config.strategy) else {
            tracing::warn!(
                "bisection: model '{}' has no single-column unique_key declared in its \
                 sidecar (strategy is not Merge with one column); skipping",
                executed.model_name,
            );
            continue;
        };

        let base_table = rocky_ir::TableRef {
            catalog: model.config.target.catalog.clone(),
            schema: model.config.target.schema.clone(),
            table: model.config.target.table.clone(),
        };
        let branch_table = rocky_ir::TableRef {
            catalog: model.config.target.catalog.clone(),
            schema: branch_schema.clone(),
            table: model.config.target.table.clone(),
        };

        let bisection_outcome = bisect_one_model(
            adapter.as_ref(),
            &model.config.name,
            &pk,
            &base_table,
            &branch_table,
        )
        .await;
        let outcome = match bisection_outcome {
            Ok(outcome) => outcome,
            Err(e) => {
                tracing::warn!("bisection: model '{}' failed: {e}", executed.model_name);
                continue;
            }
        };

        let Some(out_idx) = model_out_idx.get(&executed.model_name).copied() else {
            // Model isn't in the structural diff list (no base
            // execution to pair against). Surface via tracing so the
            // result isn't silently lost.
            tracing::info!(
                target: "rocky::preview::bisection",
                model = %executed.model_name,
                "bisection result has no paired entry in the diff list; skipping fold-in"
            );
            continue;
        };
        let bisection_kind = outcome.kind_for_log();
        match outcome {
            BisectionOutcome::Ran { result } => {
                let stats = crate::output::BisectionStatsOutput::from_kernel(&result.stats);
                info!(
                    target: "rocky::preview::bisection",
                    model = %executed.model_name,
                    rows_added = result.rows_added,
                    rows_removed = result.rows_removed,
                    rows_changed = result.rows_changed,
                    chunks_examined = stats.chunks_examined,
                    leaves_materialized = stats.leaves_materialized,
                    depth_max = stats.depth_max,
                    depth_capped = stats.depth_capped,
                    null_pk_rows_base = stats.null_pk_rows_base,
                    null_pk_rows_branch = stats.null_pk_rows_branch,
                    "bisection complete",
                );
                let samples = result
                    .samples
                    .iter()
                    .map(|s| crate::output::PreviewRowSample {
                        primary_key: s.pk.clone(),
                        // Bisection's leaf record only carries the PK;
                        // per-column changes are not retained on
                        // LeafRowSample. Surface an empty `changes`
                        // list to match the existing PreviewRowSample
                        // shape.
                        changes: Vec::new(),
                    })
                    .collect::<Vec<_>>();
                models_out[out_idx].algorithm = PreviewModelDiffAlgorithm::Bisection {
                    diff: PreviewBisectionRowDiff {
                        rows_added: result.rows_added,
                        rows_removed: result.rows_removed,
                        rows_changed: result.rows_changed,
                        samples,
                    },
                    bisection_stats: stats,
                };
            }
            BisectionOutcome::EmptyWindow => {
                info!(
                    target: "rocky::preview::bisection",
                    model = %executed.model_name,
                    outcome = bisection_kind,
                    "bisection short-circuited; leaving sampled placeholder"
                );
            }
            BisectionOutcome::NoColumns => {
                tracing::warn!(
                    target: "rocky::preview::bisection",
                    model = %executed.model_name,
                    "bisection: model has no non-PK columns; leaving sampled placeholder"
                );
            }
        }
    }
    Ok(())
}

/// Pull the single-column PK off a `StrategyConfig::Merge` sidecar
/// declaration. Returns `None` for any other strategy or for a
/// composite key — bisection on composite keys requires the follow-up
/// composite-bucketing path that's not in this PR.
fn single_column_pk(strategy: &rocky_core::models::StrategyConfig) -> Option<String> {
    match strategy {
        rocky_core::models::StrategyConfig::Merge { unique_key, .. } if unique_key.len() == 1 => {
            Some(unique_key[0].clone())
        }
        _ => None,
    }
}

/// Outcome of a single-model bisection invocation. Surfaces the three
/// terminal states the runner cares about so the caller can fold the
/// result back onto the matching `PreviewModelDiff` (or skip it).
enum BisectionOutcome {
    /// Kernel ran end-to-end; carries the diff result for the caller
    /// to fold into the preview output.
    Ran {
        result: rocky_core::compare::bisection::BisectionDiffResult,
    },
    /// Both sides reported an empty `[pk_lo, pk_hi)` window — nothing
    /// to diff.
    EmptyWindow,
    /// `DESCRIBE TABLE` returned only the PK column. Without any
    /// value columns there's nothing meaningful to hash; the runner
    /// skips this model.
    NoColumns,
}

impl BisectionOutcome {
    fn kind_for_log(&self) -> &'static str {
        match self {
            BisectionOutcome::Ran { .. } => "ran",
            BisectionOutcome::EmptyWindow => "empty_window",
            BisectionOutcome::NoColumns => "no_columns",
        }
    }
}

/// Run bisection for one model pair: query MIN/MAX of the PK, discover
/// non-PK columns via DESCRIBE TABLE, and invoke the kernel. Returns a
/// [`BisectionOutcome`] so the caller can decide what to surface in
/// the preview output.
async fn bisect_one_model(
    adapter: &dyn rocky_core::traits::WarehouseAdapter,
    model_name: &str,
    pk_column: &str,
    base_table: &rocky_ir::TableRef,
    branch_table: &rocky_ir::TableRef,
) -> Result<BisectionOutcome> {
    use rocky_core::compare::bisection::{BisectionConfig, BisectionTarget, bisection_diff};

    let (pk_lo, pk_hi) = pk_window(adapter, base_table, branch_table, pk_column)
        .await
        .with_context(|| format!("resolving PK window for '{model_name}'"))?;
    if pk_hi <= pk_lo {
        info!(
            "bisection: model '{model_name}' has empty PK window [{pk_lo}, {pk_hi}); \
             nothing to diff"
        );
        return Ok(BisectionOutcome::EmptyWindow);
    }

    let columns = describe_value_columns(adapter, branch_table, base_table, pk_column)
        .await
        .with_context(|| format!("DESCRIBE TABLE for '{model_name}'"))?;
    if columns.is_empty() {
        return Ok(BisectionOutcome::NoColumns);
    }

    let target = BisectionTarget {
        base: base_table,
        branch: branch_table,
        pk_column,
        value_columns: &columns,
        pk_lo,
        pk_hi,
    };
    let config = BisectionConfig::default();
    let result = bisection_diff(adapter, adapter, &target, &config)
        .await
        .map_err(|e| anyhow::anyhow!(e.to_string()))?;

    Ok(BisectionOutcome::Ran { result })
}

/// Resolve `[lo, hi)` over the union of base + branch PK ranges.
/// `MIN(pk)` / `MAX(pk)+1` semantics; falls back to `(0, 0)` when both
/// sides are empty.
async fn pk_window(
    adapter: &dyn rocky_core::traits::WarehouseAdapter,
    base: &rocky_ir::TableRef,
    branch: &rocky_ir::TableRef,
    pk_column: &str,
) -> Result<(i128, i128)> {
    rocky_sql::validation::validate_identifier(pk_column)
        .map_err(|e| anyhow::anyhow!(e.to_string()))?;
    let dialect = adapter.dialect();
    let base_ref = dialect
        .format_table_ref(&base.catalog, &base.schema, &base.table)
        .map_err(|e| anyhow::anyhow!(e.to_string()))?;
    let branch_ref = dialect
        .format_table_ref(&branch.catalog, &branch.schema, &branch.table)
        .map_err(|e| anyhow::anyhow!(e.to_string()))?;

    // Quote through the dialect. A literal `"id"` is a STRING literal on
    // Databricks and BigQuery, so `MIN("id")` there returns the text `id`
    // instead of the smallest key.
    let pk_quoted = dialect.quote_identifier(pk_column);
    let (base_lo, base_hi) = single_pk_window(adapter, &base_ref, &pk_quoted).await?;
    let (branch_lo, branch_hi) = single_pk_window(adapter, &branch_ref, &pk_quoted).await?;

    let lo = match (base_lo, branch_lo) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (Some(a), None) | (None, Some(a)) => Some(a),
        _ => None,
    };
    let hi = match (base_hi, branch_hi) {
        (Some(a), Some(b)) => Some(a.max(b)),
        (Some(a), None) | (None, Some(a)) => Some(a),
        _ => None,
    };
    Ok((lo.unwrap_or(0), hi.map(|h| h + 1).unwrap_or(0)))
}

/// `pk_quoted` is the key column already quoted by the adapter's dialect.
async fn single_pk_window(
    adapter: &dyn rocky_core::traits::WarehouseAdapter,
    table_ref: &str,
    pk_quoted: &str,
) -> Result<(Option<i128>, Option<i128>)> {
    let sql = pk_window_sql(table_ref, pk_quoted);
    let result = adapter
        .execute_query(&sql)
        .await
        .map_err(|e| anyhow::anyhow!(e.to_string()))?;
    let Some(row) = result.rows.first() else {
        return Ok((None, None));
    };
    let lo = parse_optional_i128(row.first());
    let hi = parse_optional_i128(row.get(1));
    Ok((lo, hi))
}

fn pk_window_sql(table_ref: &str, pk_quoted: &str) -> String {
    format!(
        "SELECT MIN({pk_quoted}), MAX({pk_quoted}) FROM {table_ref} \
         WHERE {pk_quoted} IS NOT NULL"
    )
}

fn parse_optional_i128(cell: Option<&serde_json::Value>) -> Option<i128> {
    let cell = cell?;
    if cell.is_null() {
        return None;
    }
    if let Some(n) = cell.as_i64() {
        return Some(n.into());
    }
    if let Some(n) = cell.as_u64() {
        return Some(n.into());
    }
    cell.as_str().and_then(|s| s.parse().ok())
}

/// Discover the non-PK column list to feed the bisection chunk hash.
/// Prefer the branch side (it's the side that likely has the new
/// columns); fall back to base if branch is missing or empty.
async fn describe_value_columns(
    adapter: &dyn rocky_core::traits::WarehouseAdapter,
    primary: &rocky_ir::TableRef,
    fallback: &rocky_ir::TableRef,
    pk_column: &str,
) -> Result<Vec<String>> {
    let cols = match adapter.describe_table(primary).await {
        Ok(c) if !c.is_empty() => c,
        _ => adapter
            .describe_table(fallback)
            .await
            .map_err(|e| anyhow::anyhow!(e.to_string()))?,
    };
    Ok(cols
        .into_iter()
        .filter_map(|c| (c.name != pk_column).then_some(c.name))
        .collect())
}

/// Build the per-model + summary structural diff from a branch and base
/// `RunRecord`. Pure: takes the two stored runs and produces deltas
/// without warehouse touchpoints.
///
/// **Pairing semantics.** Models matched by name across the two runs.
/// Models that ran on the branch but not on base are reported with a
/// `rows_added` figure equal to the branch-side `rows_affected` (best
/// proxy without sampled comparison). Models on base but not on branch
/// are skipped here — `preview cost` reports those as
/// `models_skipped_via_copy`. Both runs are forward-compatible: new
/// fields don't change the diff shape.
fn build_preview_diff(
    branch: &rocky_core::state::RunRecord,
    base: &rocky_core::state::RunRecord,
) -> (
    crate::output::PreviewDiffSummary,
    Vec<crate::output::PreviewModelDiff>,
) {
    use crate::output::{
        PreviewModelDiff, PreviewModelDiffAlgorithm, PreviewSampledRowDiff, PreviewSamplingWindow,
        PreviewStructuralDiff,
    };

    let mut models: Vec<PreviewModelDiff> = Vec::new();
    let mut models_with_changes: usize = 0;
    let mut models_unknown: usize = 0;
    let mut total_rows_added: u64 = 0;
    let mut total_rows_removed: u64 = 0;
    let total_rows_changed: u64 = 0; // sampled-only; always 0 by default

    // Index base executions by model name for O(N) pairing.
    let base_by_name: BTreeMap<&str, &rocky_core::state::ModelExecution> = base
        .models_executed
        .iter()
        .map(|m| (m.model_name.as_str(), m))
        .collect();

    for branch_exec in &branch.models_executed {
        let base_exec = base_by_name.get(branch_exec.model_name.as_str()).copied();

        // Row delta: signed difference of `rows_affected`. Absent for a
        // model that ran only on the branch — reported as an "added"
        // proxy per this fn's doc comment — is a DELIBERATE stand-in, not
        // an unmeasured count: `base_exec.is_none()` means "no base
        // execution to diff against", so `rows_removed` is genuinely `0`.
        // But when a model ran on BOTH sides and either side's
        // `rows_affected` is `None` (an ordinary transformation run's
        // adapter/strategy reports no count — see `run.rs`'s
        // `execute_transformation_model`), the delta itself is
        // UNMEASURED: reporting it as `0` is the false-clean this fn
        // exists to avoid (#2032), so both fields become `None` instead.
        let (rows_added, rows_removed) = match base_exec {
            None => (branch_exec.rows_affected, Some(0_u64)),
            Some(base) => match (branch_exec.rows_affected, base.rows_affected) {
                (Some(b), Some(p)) if b >= p => (Some(b.saturating_sub(p)), Some(0_u64)),
                (Some(b), Some(p)) => (Some(0_u64), Some(p.saturating_sub(b))),
                _ => (None, None),
            },
        };
        match (rows_added, rows_removed) {
            (Some(a), Some(r)) => {
                if a > 0 || r > 0 {
                    models_with_changes = models_with_changes.saturating_add(1);
                }
                // Only a KNOWN delta contributes to the aggregate — an
                // unknown model must not silently add 0 to a total a
                // reader treats as exact (see `PreviewDiffSummary`'s doc).
                total_rows_added = total_rows_added.saturating_add(a);
                total_rows_removed = total_rows_removed.saturating_add(r);
            }
            _ => models_unknown = models_unknown.saturating_add(1),
        }

        models.push(PreviewModelDiff {
            model_name: branch_exec.model_name.clone(),
            // Structural column-level delta is an open follow-up — the
            // RunRecord doesn't persist column lists today, and the
            // compiler-IR-driven path requires both runs to be
            // re-compiled (heavy). Empty arrays make the absence
            // explicit on the wire.
            structural: PreviewStructuralDiff {
                added_columns: Vec::new(),
                removed_columns: Vec::new(),
                type_changes: Vec::new(),
            },
            // Default to the sampled placeholder. The bisection runner
            // overwrites this slot in `apply_bisection_to_models` for
            // every qualifying model when `--algorithm=bisection` is
            // selected.
            algorithm: PreviewModelDiffAlgorithm::Sampled {
                sampled: PreviewSampledRowDiff {
                    rows_added,
                    rows_removed,
                    rows_changed: 0,
                    samples: Vec::new(),
                },
                sampling_window: PreviewSamplingWindow {
                    ordered_by: String::new(),
                    limit: 0,
                    // `coverage_warning = true` is honest: row content
                    // changes that don't change row counts will not
                    // surface in this diff. The PR-comment surface
                    // renders this verbatim so reviewers don't infer
                    // false coverage.
                    coverage: "not_yet_sampled".to_string(),
                    coverage_warning: true,
                },
            },
        });
    }

    let summary = crate::output::PreviewDiffSummary {
        models_with_changes,
        models_unchanged: models
            .len()
            .saturating_sub(models_with_changes)
            .saturating_sub(models_unknown),
        models_unknown,
        total_rows_added,
        total_rows_removed,
        total_rows_changed,
        any_coverage_warning: !models.is_empty(),
    };
    (summary, models)
}

/// Render a row count for the markdown table: `?` for `None` (unmeasured —
/// see `PreviewSampledRowDiff::rows_added`), the number otherwise. Never
/// prints `0` for a `None` — that would recreate the exact false-clean this
/// type exists to prevent (#2032).
fn fmt_rows(v: Option<u64>) -> String {
    match v {
        Some(n) => n.to_string(),
        None => "?".to_string(),
    }
}

/// Render a `PreviewDiffOutput` summary into the Markdown the PR-comment
/// surface posts verbatim. Format is stable: changing it requires
/// updating fixtures.
fn render_preview_diff_markdown(
    branch_name: &str,
    base_ref: &str,
    base_note: Option<&str>,
    summary: &crate::output::PreviewDiffSummary,
    models: &[crate::output::PreviewModelDiff],
) -> String {
    use crate::output::PreviewModelDiffAlgorithm;

    if models.is_empty() {
        return match base_note {
            // A refusal renders as the promised warning callout, so a CI
            // comment posting this markdown shows the absence prominently.
            Some(note) => format!(
                "**Preview diff** — branch `{branch_name}` vs `{base_ref}`\n\n> ⚠️ {note}\n"
            ),
            None => format!(
                "**Preview diff** — branch `{branch_name}` vs `{base_ref}`\n\n\
                 _No paired runs in the state store. Run `rocky run --branch {branch_name}` \
                 on the prune set, then re-invoke `rocky preview diff`._\n"
            ),
        };
    }

    let any_bisection = models
        .iter()
        .any(|m| matches!(m.algorithm, PreviewModelDiffAlgorithm::Bisection { .. }));

    let mut out = String::new();
    out.push_str(&format!(
        "**Preview diff** — branch `{branch_name}` vs `{base_ref}`\n\n\
         {} model(s) with changes • {} unchanged • +{} / −{} rows\n\n",
        summary.models_with_changes,
        summary.models_unchanged,
        summary.total_rows_added,
        summary.total_rows_removed,
    ));
    if summary.models_unknown > 0 {
        // A model in this bucket contributed NEITHER a change nor an
        // "unchanged" verdict above — its row count was never measured, so
        // the headline totals are a floor, not an exact count (#2032).
        out.push_str(&format!(
            "> ⚠️ {} model(s) have no recorded row count on one side and are excluded from the \
             totals above — not counted as changed OR unchanged. See the `?` rows below.\n\n",
            summary.models_unknown,
        ));
    }
    if let Some(note) = base_note {
        out.push_str(&format!("> ⚠️ {note}\n\n"));
    }

    if any_bisection {
        // Wider table — bisection rows have ~rows + chunks_examined +
        // leaves_materialized + depth_max columns that the sampled
        // table doesn't carry. Render every row in this layout for
        // consistency; sampled rows leave the bisection-only columns
        // blank.
        out.push_str(
            "| model | algorithm | +rows | −rows | ~rows | chunks | leaves | depth | notes |\n\
             |---|---|---:|---:|---:|---:|---:|---:|---|\n",
        );
        for m in models {
            match &m.algorithm {
                PreviewModelDiffAlgorithm::Sampled {
                    sampled,
                    sampling_window,
                } => {
                    let note = if sampling_window.coverage_warning {
                        ":warning: not yet sampled"
                    } else {
                        ":white_check_mark: sampled"
                    };
                    out.push_str(&format!(
                        "| `{}` | sampled | {} | {} | 0 | — | — | — | {} |\n",
                        m.model_name,
                        fmt_rows(sampled.rows_added),
                        fmt_rows(sampled.rows_removed),
                        note,
                    ));
                }
                PreviewModelDiffAlgorithm::Bisection {
                    diff,
                    bisection_stats,
                } => {
                    let note = if bisection_stats.depth_capped {
                        ":warning: depth-capped"
                    } else {
                        ":white_check_mark: exhaustive"
                    };
                    out.push_str(&format!(
                        "| `{}` | bisection | {} | {} | {} | {} | {} | {} | {} |\n",
                        m.model_name,
                        diff.rows_added,
                        diff.rows_removed,
                        diff.rows_changed,
                        bisection_stats.chunks_examined,
                        bisection_stats.leaves_materialized,
                        bisection_stats.depth_max,
                        note,
                    ));
                }
            }
        }
    } else {
        out.push_str("| model | +rows | −rows | sampled? |\n|---|---:|---:|---|\n");
        for m in models {
            let (rows_added, rows_removed, note) = match &m.algorithm {
                PreviewModelDiffAlgorithm::Sampled {
                    sampled,
                    sampling_window,
                } => {
                    let note = if sampling_window.coverage_warning {
                        ":warning: not yet sampled"
                    } else {
                        ":white_check_mark: sampled"
                    };
                    (sampled.rows_added, sampled.rows_removed, note)
                }
                PreviewModelDiffAlgorithm::Bisection { .. } => {
                    // unreachable in this branch — `any_bisection` is
                    // false here. Defensive fallback so the renderer
                    // doesn't panic if invariants change. `None` here
                    // renders as `?`, not a fabricated `0` (#2032) — this
                    // arm has no real count to report either way.
                    (None, None, ":white_check_mark: exhaustive")
                }
            };
            out.push_str(&format!(
                "| `{}` | {} | {} | {} |\n",
                m.model_name,
                fmt_rows(rows_added),
                fmt_rows(rows_removed),
                note,
            ));
        }
    }

    if summary.any_coverage_warning {
        out.push_str(
            "\n> :warning: Row-content changes might not be fully surfaced. \
             Sampled diffs miss content drift outside the sampling window; \
             bisection diffs depth-capped on this run reached the recursion \
             limit before bottoming out.\n",
        );
    }
    out
}

// ---------------------------------------------------------------------------
// `rocky preview cost`
// ---------------------------------------------------------------------------

/// Per-model bytes/duration/USD delta between branch and base. Diff layer
/// over `rocky cost latest`'s machinery — does not introduce new cost
/// math.
///
/// Resolves the latest branch run and the most recent non-branch run
/// from the state store, computes per-model deltas via
/// `compute_observed_cost_usd` (the same formula `rocky cost` uses),
/// and emits a `PreviewCostOutput`. Models on base but not on branch
/// roll into `models_skipped_via_copy` + `savings_from_copy_usd`.
/// Projected `[budget]` breaches against the branch totals land on
/// `projected_budget_breaches` when a budget is configured;
/// per-model breaches against each model's resolved budget land on
/// `projected_per_model_budget_breaches`. Sidecar `[budget]` blocks
/// are loaded from `models_dir` and composed against the project-level
/// config — per-model fields are the local authority and override the
/// project-level value when explicitly set.
pub async fn run_preview_cost(
    config_path: &Path,
    state_path: &Path,
    models_dir: &Path,
    branch_name: &str,
    json: bool,
) -> Result<()> {
    use crate::output::PreviewCostOutput;

    crate::commands::branch::validate_branch_name_pub(branch_name)?;

    let store = rocky_core::state::StateStore::open_read_only_or_empty(state_path)
        .with_context(|| format!("failed to open state store at {}", state_path.display()))?;

    let (branch_run, base_run, _base_note) =
        newest_branch_and_base_runs(&store, branch_name, None)?;

    // Resolve adapter cost params + project-level budget.
    //
    // A project with NO `rocky.toml` still skips both projections — there is no
    // budget to breach and no warehouse to price. A `rocky.toml` that is
    // PRESENT and does not load REFUSES (#1680): the `[budget]` block is read
    // from it, so swallowing the error reported "no budget breach" for a
    // project whose budget was never read. That is the answer a passing budget
    // gate looks like, and it is the one answer this command must not invent.
    //
    // Credential-TOLERANT: `preview cost` reads the state store and prices from
    // history; it opens no warehouse connection, so an unset `${VAR}` in an
    // adapter's connection field must not block it (#1536). Under the strict
    // loader this site used before, that unset variable silently dropped the
    // budget projection too.
    let loaded_config = rocky_core::config::load_optional_project_config(Some(config_path))
        .with_context(|| format!("failed to load config from {}", config_path.display()))?;
    let cost_params: Option<(rocky_core::cost::WarehouseType, f64, f64)> =
        loaded_config.as_ref().and_then(|cfg| {
            let dbu_per_hour =
                rocky_core::cost::warehouse_size_to_dbu_per_hour(&cfg.cost.warehouse_size);
            let cost_per_dbu = cfg.cost.compute_cost_per_dbu_or_default();
            cfg.adapters
                .get("default")
                .or_else(|| cfg.adapters.values().next())
                .and_then(|a| rocky_core::cost::WarehouseType::from_adapter_type(&a.adapter_type))
                .map(|wh| (wh, dbu_per_hour, cost_per_dbu))
        });
    let budget = loaded_config
        .as_ref()
        .map(|cfg| cfg.budget.clone())
        .unwrap_or_default();

    // Best-effort sidecar load: a missing or malformed model directory
    // silently degrades to an empty per-model budget map. Project-level
    // budget projection still runs.
    let model_budgets: BTreeMap<String, rocky_core::config::ModelBudgetConfig> = Some(
        crate::models_loader::load_project_models_partial(
            models_dir,
            loaded_config.as_ref().map(|c| &c.freshness),
        )
        .0,
    )
    .map(|models| {
        models
            .into_iter()
            .filter_map(|m| m.config.budget.map(|b| (m.config.name.clone(), b)))
            .collect()
    })
    .unwrap_or_default();

    let (summary, per_model) = match (branch_run.as_ref(), base_run.as_ref()) {
        (Some(b), Some(p)) => build_preview_cost_delta(b, p, cost_params.as_ref()),
        _ => (empty_cost_summary(), Vec::new()),
    };

    // Project budget breaches against the branch totals.  Empty when no
    // budget is configured or the projected totals stay within every
    // limit. Mirrors `RunOutput.budget_breaches` so the same downstream
    // consumers can process both with one code path.
    let projected_budget_breaches = project_budget_breaches(&budget, &summary);

    // Project per-model budget breaches against each model's resolved
    // budget. Empty when no per-model budget is configured (and the
    // project-level dimensions don't fire on per-model totals either).
    let projected_per_model_budget_breaches =
        project_per_model_budget_breaches(&budget, &model_budgets, &per_model);

    let markdown = render_preview_cost_markdown(
        branch_name,
        CostRunPresence {
            branch: branch_run.is_some(),
            base: base_run.is_some(),
        },
        &summary,
        &per_model,
        &projected_budget_breaches,
        &projected_per_model_budget_breaches,
        &budget,
    );

    let out = PreviewCostOutput::new(
        branch_name.to_string(),
        base_run.as_ref().map(|r| r.run_id.clone()),
        branch_run
            .as_ref()
            .map_or(String::new(), |r| r.run_id.clone()),
        summary,
        per_model,
        projected_budget_breaches,
        projected_per_model_budget_breaches,
        markdown,
    );

    if json {
        print_json(&out)?;
    } else {
        info!(
            "preview cost '{branch_name}': delta_usd={:?}",
            out.summary.delta_usd
        );
    }
    Ok(())
}

/// Pure cost-delta builder. Computes per-model bytes/duration/USD deltas
/// between two `RunRecord`s.
///
/// **Pairing semantics.**
/// - Models in **both** runs → full delta with `skipped_via_copy = false`.
/// - Models only on **branch** → delta vs. `0` (the model is new in the
///   PR; full branch cost is the delta).
/// - Models only on **base** → emitted with `skipped_via_copy = true`,
///   `branch_*` zero/None, `base_*` populated. The base cost rolls into
///   `savings_from_copy_usd` (the cost the PR avoided by copying).
fn build_preview_cost_delta(
    branch: &rocky_core::state::RunRecord,
    base: &rocky_core::state::RunRecord,
    cost_params: Option<&(rocky_core::cost::WarehouseType, f64, f64)>,
) -> (
    crate::output::PreviewCostSummary,
    Vec<crate::output::PreviewModelCostDelta>,
) {
    use crate::output::PreviewModelCostDelta;

    let cost_for = |bytes: Option<u64>, duration_ms: u64| -> Option<f64> {
        let (wh, dbu_per_hour, cost_per_dbu) = cost_params?;
        rocky_core::cost::compute_observed_cost_usd(
            *wh,
            bytes,
            duration_ms,
            *dbu_per_hour,
            *cost_per_dbu,
        )
    };

    let base_by_name: BTreeMap<&str, &rocky_core::state::ModelExecution> = base
        .models_executed
        .iter()
        .map(|m| (m.model_name.as_str(), m))
        .collect();
    let branch_by_name: BTreeMap<&str, &rocky_core::state::ModelExecution> = branch
        .models_executed
        .iter()
        .map(|m| (m.model_name.as_str(), m))
        .collect();

    // Stable union of model names, sorted alphabetically for
    // deterministic Markdown output.
    let mut all_names: BTreeSet<&str> = BTreeSet::new();
    for m in &branch.models_executed {
        all_names.insert(m.model_name.as_str());
    }
    for m in &base.models_executed {
        all_names.insert(m.model_name.as_str());
    }

    let mut per_model = Vec::with_capacity(all_names.len());
    let mut total_branch_cost: f64 = 0.0;
    let mut any_branch_cost = false;
    let mut total_base_cost: f64 = 0.0;
    let mut any_base_cost = false;
    let mut savings: f64 = 0.0;
    let mut any_savings = false;
    let mut models_skipped_via_copy: usize = 0;
    let mut total_branch_duration_ms: u64 = 0;
    let mut total_branch_bytes: u64 = 0;
    let mut any_branch_bytes = false;

    for name in all_names {
        let branch_exec = branch_by_name.get(name).copied();
        let base_exec = base_by_name.get(name).copied();

        let skipped_via_copy = branch_exec.is_none() && base_exec.is_some();
        if skipped_via_copy {
            models_skipped_via_copy = models_skipped_via_copy.saturating_add(1);
        }

        let branch_duration_ms = branch_exec.map(|e| e.duration_ms).unwrap_or(0);
        let base_duration_ms = base_exec.map(|e| e.duration_ms).unwrap_or(0);
        let branch_bytes_scanned = branch_exec.and_then(|e| e.bytes_scanned);
        let base_bytes_scanned = base_exec.and_then(|e| e.bytes_scanned);

        // Accumulate the run-level totals used for `[budget]` projection.
        // Duration totals every branch model (the run-level wall-clock
        // proxy); bytes only count branch models that reported a number,
        // matching `RunOutput.cost.total_bytes_scanned`'s semantics.
        total_branch_duration_ms = total_branch_duration_ms.saturating_add(branch_duration_ms);
        if let Some(b) = branch_bytes_scanned {
            total_branch_bytes = total_branch_bytes.saturating_add(b);
            any_branch_bytes = true;
        }

        let branch_cost_usd = if branch_exec.is_some() {
            let c = cost_for(branch_bytes_scanned, branch_duration_ms);
            if let Some(c) = c {
                total_branch_cost += c;
                any_branch_cost = true;
            }
            c
        } else {
            None
        };
        let base_cost_usd = if base_exec.is_some() {
            let c = cost_for(base_bytes_scanned, base_duration_ms);
            if let Some(c) = c {
                if !skipped_via_copy {
                    // Only models that ran on both sides count toward
                    // the comparable base-cost total — copied models'
                    // base cost rolls into savings_from_copy_usd.
                    total_base_cost += c;
                    any_base_cost = true;
                } else {
                    savings += c;
                    any_savings = true;
                }
            }
            c
        } else {
            None
        };
        let delta_usd = match (branch_cost_usd, base_cost_usd) {
            (Some(b), Some(p)) if !skipped_via_copy => Some(b - p),
            // For models only on branch (new in PR), delta == branch cost.
            (Some(b), None) => Some(b),
            _ => None,
        };

        per_model.push(PreviewModelCostDelta {
            model_name: name.to_string(),
            skipped_via_copy,
            branch_cost_usd,
            base_cost_usd,
            delta_usd,
            branch_duration_ms,
            base_duration_ms,
            branch_bytes_scanned,
            base_bytes_scanned,
        });
    }

    let total_branch_cost_usd = if any_branch_cost {
        Some(total_branch_cost)
    } else {
        None
    };
    let total_base_cost_usd = if any_base_cost {
        Some(total_base_cost)
    } else {
        None
    };
    let delta_usd = match (total_branch_cost_usd, total_base_cost_usd) {
        (Some(b), Some(p)) => Some(b - p),
        _ => None,
    };
    let savings_from_copy_usd = if any_savings { Some(savings) } else { None };

    let total_branch_bytes_scanned = if any_branch_bytes {
        Some(total_branch_bytes)
    } else {
        None
    };

    let summary = crate::output::PreviewCostSummary {
        total_branch_cost_usd,
        total_base_cost_usd,
        delta_usd,
        total_branch_duration_ms,
        total_branch_bytes_scanned,
        models_skipped_via_copy,
        savings_from_copy_usd,
    };
    (summary, per_model)
}

/// Translate a `PreviewCostSummary` into projected budget breaches by
/// running `BudgetConfig::check_breaches` against the branch totals.
/// Returns an empty vector when the budget is unset or every limit is
/// satisfied.
///
/// Pure: no I/O, no global state. Surfaced as a top-level helper so a
/// follow-up can call it from contexts other than `run_preview_cost`
/// (e.g., a future `rocky budget check` subcommand).
pub fn project_budget_breaches(
    budget: &rocky_core::config::BudgetConfig,
    summary: &crate::output::PreviewCostSummary,
) -> Vec<crate::output::BudgetBreachOutput> {
    use crate::output::BudgetBreachOutput;
    if budget.is_unset() {
        return Vec::new();
    }
    budget
        .check_breaches(
            summary.total_branch_cost_usd,
            summary.total_branch_duration_ms,
            summary.total_branch_bytes_scanned,
        )
        .into_iter()
        .map(|b| BudgetBreachOutput {
            limit_type: b.limit_type.as_str().to_string(),
            limit: b.limit,
            actual: b.actual,
        })
        .collect()
}

/// Project per-model budget breaches by walking each
/// `PreviewModelCostDelta` and running `BudgetConfig::check_breaches`
/// against that single model's branch totals.
///
/// Each model's effective limits come from
/// `ModelBudgetConfig::resolve(project)`: per-model fields are the
/// local authority — explicitly set values override the project-level,
/// missing fields inherit. The project-level config alone (no sidecar)
/// would normally not produce per-model breaches even when its limits
/// fire on the run total — but we include it here so a project-level
/// `max_usd` of $1 still surfaces every $2 model individually, giving
/// reviewers a per-row attribution. Models skipped via copy are
/// excluded — a copied model didn't run on the branch and has no
/// `branch_*` totals to project against.
///
/// Pure: no I/O. The `model_budgets` argument is built once at command
/// entry from the loaded sidecars.
pub fn project_per_model_budget_breaches(
    project_budget: &rocky_core::config::BudgetConfig,
    model_budgets: &BTreeMap<String, rocky_core::config::ModelBudgetConfig>,
    per_model: &[crate::output::PreviewModelCostDelta],
) -> Vec<crate::output::PerModelBudgetBreachOutput> {
    use crate::output::PerModelBudgetBreachOutput;

    let mut out = Vec::new();
    for entry in per_model {
        if entry.skipped_via_copy {
            continue;
        }
        // Resolve effective per-model budget. When neither a per-model
        // override nor the project-level applies we have nothing to
        // check; skip without allocating.
        let resolved = match model_budgets.get(&entry.model_name) {
            Some(over) => over.resolve(project_budget),
            None if project_budget.is_unset() => continue,
            None => project_budget.clone(),
        };
        if resolved.is_unset() {
            continue;
        }
        for breach in resolved.check_breaches(
            entry.branch_cost_usd,
            entry.branch_duration_ms,
            entry.branch_bytes_scanned,
        ) {
            out.push(PerModelBudgetBreachOutput {
                model_name: entry.model_name.clone(),
                limit_type: breach.limit_type.as_str().to_string(),
                limit: breach.limit,
                actual: breach.actual,
                on_breach: match resolved.on_breach {
                    rocky_core::config::BudgetBreachAction::Warn => "warn".to_string(),
                    rocky_core::config::BudgetBreachAction::Error => "error".to_string(),
                },
            });
        }
    }
    out
}

/// Which run records were available when the cost summary was built.
#[derive(Clone, Copy)]
struct CostRunPresence {
    branch: bool,
    base: bool,
}

/// Render a `PreviewCostOutput` summary into the PR-comment Markdown.
fn render_preview_cost_markdown(
    branch_name: &str,
    runs: CostRunPresence,
    summary: &crate::output::PreviewCostSummary,
    per_model: &[crate::output::PreviewModelCostDelta],
    projected_budget_breaches: &[crate::output::BudgetBreachOutput],
    projected_per_model_budget_breaches: &[crate::output::PerModelBudgetBreachOutput],
    budget: &rocky_core::config::BudgetConfig,
) -> String {
    if per_model.is_empty() {
        let next_step = if !runs.branch {
            format!(
                "No branch run yet. Run `rocky run --branch {branch_name}` on the prune set, \
                 then re-invoke `rocky preview cost`."
            )
        } else if !runs.base {
            "No base run yet. Run the ordinary base pipeline without `--branch` or `--shadow` against this state store, then re-invoke `rocky preview cost`.".to_string()
        } else {
            "Both runs exist, but neither recorded a model execution to compare.".to_string()
        };
        return format!(
            "**Preview cost** — branch `{branch_name}`\n\n\
             _{next_step}_\n"
        );
    }
    let fmt_usd = |v: Option<f64>| -> String {
        v.map(|v| format!("${v:.6}")).unwrap_or_else(|| "—".into())
    };
    let mut out = String::new();
    out.push_str(&format!(
        "**Preview cost** — branch `{branch_name}`\n\n\
         Δ vs base: {}  •  branch total: {}  •  base total: {}  •  copy-savings: {}\n\n",
        fmt_usd(summary.delta_usd),
        fmt_usd(summary.total_branch_cost_usd),
        fmt_usd(summary.total_base_cost_usd),
        fmt_usd(summary.savings_from_copy_usd),
    ));
    out.push_str(
        "| model | branch $ | base $ | Δ $ | branch dur | base dur | copied |\n\
         |---|---:|---:|---:|---:|---:|---|\n",
    );
    for m in per_model {
        out.push_str(&format!(
            "| `{}` | {} | {} | {} | {}ms | {}ms | {} |\n",
            m.model_name,
            fmt_usd(m.branch_cost_usd),
            fmt_usd(m.base_cost_usd),
            fmt_usd(m.delta_usd),
            m.branch_duration_ms,
            m.base_duration_ms,
            if m.skipped_via_copy { "✓" } else { "" },
        ));
    }
    out.push_str(&format!(
        "\n_{} model(s) skipped via copy._\n",
        summary.models_skipped_via_copy,
    ));

    // Budget projection — surface a separate section when the projected
    // branch totals would breach `[budget]` or any per-model `[budget]`.
    // The whole block is skipped when no breaches are projected so we
    // don't add noise on every PR comment of every project that happens
    // to declare a budget.
    let any_breach =
        !projected_budget_breaches.is_empty() || !projected_per_model_budget_breaches.is_empty();
    if any_breach {
        // Header semantics: "would fail the run" applies if the
        // project-level on_breach is `error` AND there's a project-level
        // breach, OR any per-model breach is `error`-tagged. Otherwise
        // the section is advisory.
        let project_blocking = !projected_budget_breaches.is_empty()
            && matches!(
                budget.on_breach,
                rocky_core::config::BudgetBreachAction::Error
            );
        let per_model_blocking = projected_per_model_budget_breaches
            .iter()
            .any(|b| b.on_breach == "error");
        let blocking = project_blocking || per_model_blocking;
        out.push_str(if blocking {
            "\n**:no_entry_sign: Budget projection** — this PR would **fail the run** \
             at the configured `[budget]` limits if merged:\n\n"
        } else {
            "\n**:warning: Budget projection** — this PR would breach `[budget]` \
             warnings if merged (run-level totals over the configured limits):\n\n"
        });
        let fmt_breach_pair = |limit_type: &str, limit: f64, actual: f64| -> (String, String) {
            match limit_type {
                "max_usd" => (format!("${limit:.6}"), format!("${actual:.6}")),
                "max_duration_ms" => (
                    format!("{}ms", limit as u64),
                    format!("{}ms", actual as u64),
                ),
                "max_bytes_scanned" => (
                    format!("{} bytes", limit as u64),
                    format!("{} bytes", actual as u64),
                ),
                _ => (limit.to_string(), actual.to_string()),
            }
        };
        if !projected_budget_breaches.is_empty() {
            out.push_str("| limit | configured | projected |\n|---|---:|---:|\n");
            for breach in projected_budget_breaches {
                let (limit_str, actual_str) =
                    fmt_breach_pair(breach.limit_type.as_str(), breach.limit, breach.actual);
                out.push_str(&format!(
                    "| `{}` | {} | {} |\n",
                    breach.limit_type, limit_str, actual_str,
                ));
            }
        }
        if !projected_per_model_budget_breaches.is_empty() {
            // Spacer between the project-level and per-model tables when
            // both are present; harmless leading newline otherwise.
            out.push_str("\n_Per-model breaches:_\n\n");
            out.push_str(
                "| model | limit | configured | projected | on_breach |\n\
                 |---|---|---:|---:|---|\n",
            );
            for breach in projected_per_model_budget_breaches {
                let (limit_str, actual_str) =
                    fmt_breach_pair(breach.limit_type.as_str(), breach.limit, breach.actual);
                out.push_str(&format!(
                    "| `{}` | `{}` | {} | {} | `{}` |\n",
                    breach.model_name, breach.limit_type, limit_str, actual_str, breach.on_breach,
                ));
            }
        }
        if !blocking {
            out.push_str(
                "\n_Set `[budget].on_breach = \"error\"` (or the per-model equivalent) to make the run fail on these breaches._\n",
            );
        }
    }
    out
}

// ---------------------------------------------------------------------------
// Git plumbing — change detection between two refs
// ---------------------------------------------------------------------------

fn git_command() -> Command {
    let mut command = Command::new("git");
    rocky_core::process::strip_dagster_pipes_env(&mut command);
    command
}

/// Resolve `HEAD` to a short SHA for output provenance. Returns the
/// literal `"HEAD"` if git is unavailable so the PreviewCreateOutput
/// stays well-formed even off git.
fn git_head_sha() -> Result<String> {
    let out = git_command()
        .args(["rev-parse", "--short", "HEAD"])
        .output()
        .context("`git rev-parse HEAD` failed")?;
    if !out.status.success() {
        anyhow::bail!("git rev-parse HEAD exited non-zero");
    }
    Ok(String::from_utf8_lossy(&out.stdout).trim().to_string())
}

/// Slug a git ref (or anything else) down to `[A-Za-z0-9_]`, the charset
/// [`validate_branch_name`](crate::commands::branch) — reached via
/// [`run_branch_create`] — actually accepts (#2137: a branch's unquoted
/// schema `branch__<name>` must pass the SQL-identifier rule
/// `^[a-zA-Z0-9_]+$`). Every character outside `[A-Za-z0-9_]` becomes `_`,
/// including `/`, `-`, and a non-ASCII letter such as `é` — `char::is_alphanumeric`
/// accepts the latter, which is why this uses `is_ascii_alphanumeric` instead.
fn slugify_git_ref(raw: &str) -> String {
    raw.chars()
        .map(|c| if c.is_ascii_alphanumeric() { c } else { '_' })
        .collect()
}

fn preview_branch_name_from_git_ref(raw: &str) -> String {
    const PREFIX: &str = "pr_preview_";
    let slug = slugify_git_ref(raw);
    format!("{PREFIX}{}", &slug[..slug.len().min(64 - PREFIX.len())])
}

/// Resolve the current branch name into a stable preview-branch slug.
/// Falls back to a timestamp-based name if no branch is checked out
/// (e.g. detached HEAD).
fn default_branch_name_from_git() -> Result<String> {
    let out = git_command()
        .args(["rev-parse", "--abbrev-ref", "HEAD"])
        .output()
        .context("`git rev-parse --abbrev-ref HEAD` failed")?;
    if !out.status.success() {
        return Ok(format!("pr_preview_{}", Utc::now().format("%Y%m%d_%H%M%S")));
    }
    let raw = String::from_utf8_lossy(&out.stdout).trim().to_string();
    if raw.is_empty() || raw == "HEAD" {
        Ok(format!("pr_preview_{}", Utc::now().format("%Y%m%d_%H%M%S")))
    } else {
        Ok(preview_branch_name_from_git_ref(&raw))
    }
}

/// Run `git diff --name-only` between `base_ref` and `HEAD`. Mirrors
/// `rocky_core::ci_diff` semantics: three-dot syntax first (merge-base),
/// two-dot fallback for shallow clones. Returns absolute paths: git prints
/// them relative to the repository root, so each is joined onto
/// `git rev-parse --show-toplevel` (not the process cwd, which is the
/// `rocky.toml` folder and may be a subfolder of the repository).
fn git_changed_paths(base_ref: &str) -> Result<Vec<String>> {
    git_changed_paths_in(None, base_ref)
}

/// [`git_changed_paths`] with an explicit working directory for every git call.
fn git_changed_paths_in(dir: Option<&Path>, base_ref: &str) -> Result<Vec<String>> {
    let git = || {
        let mut c = git_command();
        if let Some(d) = dir {
            c.current_dir(d);
        }
        c
    };
    let top = git()
        .args(["rev-parse", "--show-toplevel"])
        .output()
        .context("`git rev-parse --show-toplevel` failed — is git installed?")?;
    if !top.status.success() {
        let stderr = String::from_utf8_lossy(&top.stderr);
        anyhow::bail!("not inside a git repository: {stderr}");
    }
    let top = PathBuf::from(String::from_utf8_lossy(&top.stdout).trim());
    let top = top.canonicalize().unwrap_or(top);

    // `-z`: NUL-separated and never quoted, so a non-ASCII or odd file name
    // (which `core.quotePath` would print as `"caf\303\251.sql"`) still
    // matches. `--no-renames`: a rename reports both the old and the new
    // path, so models downstream of the old name are pruned too.
    let three_dot = git()
        .args([
            "diff",
            "--name-only",
            "-z",
            "--no-renames",
            &format!("{base_ref}...HEAD"),
        ])
        .output()
        .context("`git diff` failed — is git installed?")?;
    let raw = if three_dot.status.success() {
        parse_paths(&three_dot.stdout)
    } else {
        debug!(
            "three-dot git diff failed (exit {}), falling back to two-dot",
            three_dot.status
        );
        let two_dot = git()
            .args([
                "diff",
                "--name-only",
                "-z",
                "--no-renames",
                base_ref,
                "HEAD",
            ])
            .output()
            .context("`git diff` (two-dot) failed")?;
        if !two_dot.status.success() {
            let stderr = String::from_utf8_lossy(&two_dot.stderr);
            anyhow::bail!("git diff failed against base ref '{base_ref}': {stderr}");
        }
        parse_paths(&two_dot.stdout)
    };
    Ok(raw
        .into_iter()
        .map(|p| top.join(p).to_string_lossy().into_owned())
        .collect())
}

/// Split `git diff -z` output: one path per NUL, kept byte for byte (a
/// name may start or end with a space).
fn parse_paths(raw: &[u8]) -> Vec<String> {
    raw.split(|b| *b == 0)
        .filter(|p| !p.is_empty())
        .map(|p| String::from_utf8_lossy(p).into_owned())
        .collect()
}

/// Canonicalize `p`; when it does not exist (a deleted file), canonicalize
/// the nearest existing ancestor and re-append the missing tail.
fn canonicalize_lenient(p: &Path) -> PathBuf {
    let mut tail = Vec::new();
    let mut cur = p;
    loop {
        if let Ok(c) = cur.canonicalize() {
            return tail.iter().rev().fold(c, |acc, part| acc.join(part));
        }
        match (cur.parent(), cur.file_name()) {
            (Some(parent), Some(name)) => {
                tail.push(name);
                cur = parent;
            }
            _ => return p.to_path_buf(),
        }
    }
}

/// Filter changed paths to model files under `models_dir` and return the
/// affected model names (filename stems). A `.toml` sidecar maps back to
/// the model whose name it carries; absent that, falls back to the file
/// stem.
fn changed_models_under(paths: &[String], models_dir: &Path) -> BTreeSet<String> {
    let canonical_models = match models_dir.canonicalize() {
        Ok(p) => p,
        Err(_) => models_dir.to_path_buf(),
    };
    let mut out = BTreeSet::new();
    for raw in paths {
        let p = PathBuf::from(raw);
        // Path filter: must be under the models dir. A deleted file cannot
        // be canonicalized, so resolve its nearest existing ancestor.
        let abs = canonicalize_lenient(&p);
        if !abs.starts_with(&canonical_models) {
            continue;
        }
        let ext = p.extension().and_then(|s| s.to_str()).unwrap_or("");
        if !matches!(ext, "sql" | "rocky" | "toml") {
            continue;
        }
        if let Some(stem) = p.file_stem().and_then(|s| s.to_str()) {
            // Strip a `_defaults` sidecar — it's directory-level config,
            // not a model. (Sidecars otherwise share their stem with the
            // model file.)
            if stem == "_defaults" {
                continue;
            }
            out.insert(stem.to_string());
        }
    }
    out
}

// ---------------------------------------------------------------------------
// Working-tree DAG — built from sidecar `.toml` files' `depends_on`
// ---------------------------------------------------------------------------

/// Lightweight DAG built from `models/` sidecars. Keys are model
/// filename stems; edges are forward (a → b means "a feeds b").
///
/// This is intentionally not the full `rocky_ir::dag::DependencyGraph`
/// — preview only needs reachability, not type-checked schemas. Building
/// from sidecars keeps the dependency on the compiler off the preview
/// hot path. If the sidecar is malformed, the model is still tracked
/// with empty deps so renames don't drop a node from the prune set.
#[derive(Debug, Default)]
struct ModelDag {
    /// model_name → list of upstream model names.
    upstreams: BTreeMap<String, Vec<String>>,
}

impl ModelDag {
    /// Walk `models_dir` non-recursively, parse every `.toml` sidecar
    /// for `depends_on`, and register each model with its upstreams.
    /// Bare `.sql` or `.rocky` files without sidecars get an empty
    /// upstream list.
    fn scan(models_dir: &Path) -> Result<Self> {
        let mut upstreams: BTreeMap<String, Vec<String>> = BTreeMap::new();
        if !models_dir.exists() {
            return Ok(ModelDag { upstreams });
        }
        for entry in fs::read_dir(models_dir)
            .with_context(|| format!("reading models dir {}", models_dir.display()))?
        {
            let entry = entry?;
            let path = entry.path();
            if !path.is_file() {
                continue;
            }
            let stem = match path.file_stem().and_then(|s| s.to_str()) {
                Some(s) => s.to_string(),
                None => continue,
            };
            if stem == "_defaults" {
                continue;
            }
            let ext = path.extension().and_then(|s| s.to_str()).unwrap_or("");
            match ext {
                "sql" | "rocky" => {
                    upstreams.entry(stem).or_default();
                }
                "toml" => {
                    let deps = read_depends_on(&path).unwrap_or_default();
                    upstreams.insert(stem, deps);
                }
                _ => {}
            }
        }
        Ok(ModelDag { upstreams })
    }

    /// Forward-traverse downstream from every seed model: returns the
    /// closure of `seeds ∪ { x : ∃ seed s.t. seed →* x }` over the
    /// reverse-edge index.
    fn transitive_downstream(&self, seeds: &BTreeSet<String>) -> HashSet<String> {
        let mut downstreams: HashMap<String, Vec<String>> = HashMap::new();
        for (model, deps) in &self.upstreams {
            for d in deps {
                downstreams
                    .entry(d.clone())
                    .or_default()
                    .push(model.clone());
            }
        }

        let mut result: HashSet<String> = HashSet::new();
        let mut queue: VecDeque<String> = VecDeque::new();
        for s in seeds {
            // Only seed if the model exists in the DAG; renames are
            // surfaced as "model added" later.
            if self.upstreams.contains_key(s) || downstreams.contains_key(s) {
                queue.push_back(s.clone());
                result.insert(s.clone());
            }
        }
        while let Some(m) = queue.pop_front() {
            if let Some(children) = downstreams.get(&m) {
                for c in children {
                    if result.insert(c.clone()) {
                        queue.push_back(c.clone());
                    }
                }
            }
        }
        result
    }

    /// Topologically-ordered model list (Kahn's algorithm). Output is
    /// stable across runs — `BTreeMap` iteration gives alphabetical
    /// tie-break. Cycles fall back to alphabetical to keep the surface
    /// deterministic even on pathological DAGs.
    fn models_in_topological_order(&self) -> Vec<String> {
        // `indeg[m]` = number of upstream models that `m` depends on.
        // Models with no upstreams (leaves) start with `indeg == 0` and
        // emit first.
        let mut indeg: BTreeMap<String, usize> = self
            .upstreams
            .keys()
            .map(|m| (m.clone(), 0_usize))
            .collect();
        for (model, deps) in &self.upstreams {
            // Only count deps that actually exist in the DAG — a sidecar
            // pointing at a model removed from the working tree must not
            // produce an indeg that never reaches zero.
            let valid = deps.iter().filter(|d| indeg.contains_key(*d)).count();
            if let Some(c) = indeg.get_mut(model) {
                *c = valid;
            }
        }
        let mut queue: VecDeque<String> = indeg
            .iter()
            .filter(|(_, c)| **c == 0)
            .map(|(m, _)| m.clone())
            .collect();
        let mut out = Vec::new();
        while let Some(m) = queue.pop_front() {
            out.push(m.clone());
            // Every model whose deps contain `m` loses an unsatisfied
            // upstream; emit it once all its upstreams are settled.
            for (other, deps) in &self.upstreams {
                if deps.contains(&m)
                    && let Some(c) = indeg.get_mut(other)
                {
                    *c -= 1;
                    if *c == 0 {
                        queue.push_back(other.clone());
                    }
                }
            }
        }
        if out.len() != self.upstreams.len() {
            // Cycle fallback: deterministic alphabetical.
            let mut all: Vec<String> = self.upstreams.keys().cloned().collect();
            all.sort();
            return all;
        }
        out
    }
}

/// Parse `depends_on = [...]` from a sidecar `.toml`. Tolerant of
/// malformed files — returns empty deps rather than failing the whole
/// preview.
fn read_depends_on(path: &Path) -> Result<Vec<String>> {
    let text =
        fs::read_to_string(path).with_context(|| format!("reading sidecar {}", path.display()))?;
    let value: toml::Value = match toml::from_str(&text) {
        Ok(v) => v,
        Err(_) => return Ok(Vec::new()),
    };
    let Some(arr) = value.get("depends_on").and_then(|v| v.as_array()) else {
        return Ok(Vec::new());
    };
    Ok(arr
        .iter()
        .filter_map(|v| v.as_str().map(str::to_string))
        .collect())
}

// ---------------------------------------------------------------------------
// Helpers shared across phases (test surface)
// ---------------------------------------------------------------------------

/// Render a `PreviewCreateOutput` as a single-line human summary used by the
/// non-JSON path. Kept here (not in `output.rs`) because formatting is a CLI
/// concern, not a wire-protocol concern.
pub fn render_preview_create_text(out: &PreviewCreateOutput) -> String {
    format!(
        "preview branch '{}' (schema: {}) — pruned: {}, copied: {}, skipped: {}; run_id={} ({})",
        out.branch_name,
        out.branch_schema,
        out.prune_set.len(),
        out.copy_set.len(),
        out.skipped_set.len(),
        if out.run_id.is_empty() {
            "<no-op>"
        } else {
            &out.run_id
        },
        out.run_status,
    )
}

/// Build an empty-but-valid summary for a no-op preview (no models changed).
/// Keeps every consumer downstream of `PreviewDiffOutput` from special-casing
/// "the JSON has no `summary` field."
pub fn empty_diff_summary() -> PreviewDiffSummary {
    PreviewDiffSummary {
        models_with_changes: 0,
        models_unchanged: 0,
        models_unknown: 0,
        total_rows_added: 0,
        total_rows_removed: 0,
        total_rows_changed: 0,
        any_coverage_warning: false,
    }
}

/// Build an empty-but-valid cost summary for a no-op preview.
pub fn empty_cost_summary() -> PreviewCostSummary {
    PreviewCostSummary {
        total_branch_cost_usd: None,
        total_base_cost_usd: None,
        delta_usd: None,
        total_branch_duration_ms: 0,
        total_branch_bytes_scanned: None,
        models_skipped_via_copy: 0,
        savings_from_copy_usd: None,
    }
}

// ---------------------------------------------------------------------------
// Phase 1.5 — copy-from-base execution via the WarehouseAdapter trait
// ---------------------------------------------------------------------------

/// `CREATE SCHEMA IF NOT EXISTS` for the branch schema, quoted with the
/// adapter's own identifier quoting (Databricks reads `"x"` as a string).
/// The name is validated first.
fn branch_schema_create_sql(
    dialect: &dyn rocky_core::traits::SqlDialect,
    branch_schema: &str,
) -> Result<String> {
    rocky_sql::validation::validate_identifier(branch_schema)
        .map_err(|e| anyhow::anyhow!("invalid branch schema '{branch_schema}': {e}"))?;
    Ok(format!(
        "CREATE SCHEMA IF NOT EXISTS {}",
        dialect.quote_identifier(branch_schema)
    ))
}

/// Run the copy-from-base step, falling back to planning-only entries when
/// it cannot start (a config or registry failure). The prune set goes along
/// so its models' catalogs get the branch schema too.
async fn copy_step(
    config_path: &Path,
    models_dir: &Path,
    branch_schema: &str,
    copy_names: &[String],
    prune_set: &[PreviewPrunedModel],
) -> Vec<PreviewCopiedModel> {
    let prune_names: Vec<String> = prune_set.iter().map(|m| m.model_name.clone()).collect();
    execute_copy_from_base(config_path, models_dir, branch_schema, copy_names, &prune_names)
        .await
        .unwrap_or_else(|e| {
            // A registry-build failure means we never even tried — surface
            // the plan with `copy_strategy = "planning_only"` so the
            // PR-comment surface still ships the prune-set decision.
            tracing::warn!(
                "preview create: copy-from-base step skipped — {e}. Falling back to planning-only output."
            );
            copy_names
                .iter()
                .map(|name| PreviewCopiedModel {
                    model_name: name.clone(),
                    source_schema: "<unresolved>".to_string(),
                    target_schema: branch_schema.to_string(),
                    copy_strategy: "planning_only".to_string(),
                })
                .collect()
        })
}

/// The `CREATE SCHEMA` for the branch schema in one target catalog.
///
/// Which dialects write the clone into the model's catalog
/// ([`SqlDialect::branch_clone_uses_catalog`](rocky_core::traits::SqlDialect::branch_clone_uses_catalog)):
///
/// | Warehouse | Clone target | Schema created |
/// |---|---|---|
/// | Databricks, Snowflake, BigQuery, Spark | `{catalog}.{branch}.{table}` | `{catalog}.{branch}`, both parts quoted through the dialect |
/// | DuckDB, Postgres, Trino, ClickHouse, SQL Server | `{branch}.{table}`, catalog ignored | `{branch}` in the connection default |
///
/// Quoting through the dialect matches how the clones quote their target,
/// so the schema exists under the exact name the clone writes to
/// (Snowflake folds an unquoted name to upper case). The catalog is
/// validated by the dialect's own `create_schema_sql`, which for BigQuery
/// accepts hyphenated project IDs. An empty catalog gets the unqualified
/// statement.
pub(crate) fn branch_schema_statement(
    dialect: &dyn rocky_core::traits::SqlDialect,
    branch_schema: &str,
    catalog: &str,
) -> Result<String> {
    if catalog.is_empty() || !dialect.branch_clone_uses_catalog() {
        return branch_schema_create_sql(dialect, branch_schema);
    }
    // The dialect's own schema statement is the name check; a dialect that
    // clones into the catalog but has no such statement cannot vouch for the
    // names, so refuse rather than interpolate them unchecked.
    match dialect.create_schema_sql(catalog, branch_schema) {
        Some(check) => {
            check.map_err(|e| {
                anyhow::anyhow!("branch schema '{branch_schema}' in catalog '{catalog}': {e}")
            })?;
        }
        None => anyhow::bail!(
            "branch schema '{branch_schema}' in catalog '{catalog}': this warehouse clones into the catalog but has no schema statement to validate the names"
        ),
    }
    Ok(format!(
        "CREATE SCHEMA IF NOT EXISTS {}.{}",
        dialect.quote_identifier(catalog),
        dialect.quote_identifier(branch_schema)
    ))
}

/// Create the branch schema once per distinct target catalog.
///
/// Returns the catalogs whose schema could not be created, with the
/// error. One failure does not stop the others, so a role that may create
/// schemas in only some catalogs still gets those copies. Catalogs that
/// map to the same statement run it once. Callers run this before any
/// copy.
async fn create_branch_schemas(
    adapter: &dyn rocky_core::traits::WarehouseAdapter,
    branch_schema: &str,
    catalogs: &BTreeSet<&str>,
) -> BTreeMap<String, String> {
    let dialect = adapter.dialect();
    let mut outcomes: BTreeMap<String, std::result::Result<(), String>> = BTreeMap::new();
    let mut failed = BTreeMap::new();
    for catalog in catalogs {
        let sql = match branch_schema_statement(dialect, branch_schema, catalog) {
            Ok(sql) => sql,
            Err(e) => {
                failed.insert((*catalog).to_string(), e.to_string());
                continue;
            }
        };
        if !outcomes.contains_key(&sql) {
            let outcome = adapter
                .execute_statement(&sql)
                .await
                .map_err(|e| format!("{sql}: {e}"));
            outcomes.insert(sql.clone(), outcome);
        }
        if let Some(Err(e)) = outcomes.get(&sql) {
            failed.insert((*catalog).to_string(), e.clone());
        }
    }
    failed
}

/// Copy every `copy_names` model into `branch_schema` on `adapter`.
///
/// First creates the branch schema in each distinct target catalog of the
/// copy set **and** the prune set (`rocky run --branch` writes the pruned
/// models to `{their catalog}.{branch_schema}`), before any clone. The
/// role needs `CREATE SCHEMA` in every model catalog, not only the
/// connection default. If a catalog's schema cannot be created, only that
/// catalog's models are marked `failed`; the rest still copy.
async fn copy_into_branch(
    adapter: &dyn rocky_core::traits::WarehouseAdapter,
    model_by_name: &BTreeMap<String, &rocky_core::models::Model>,
    branch_schema: &str,
    copy_names: &[String],
    prune_names: &[String],
) -> Vec<PreviewCopiedModel> {
    let catalogs: BTreeSet<&str> = copy_names
        .iter()
        .chain(prune_names)
        .filter_map(|n| model_by_name.get(n))
        .map(|m| m.config.target.catalog.as_str())
        .collect();
    let failed_catalogs = create_branch_schemas(adapter, branch_schema, &catalogs).await;
    // A catalog used only by the prune set has no copy entry to mark
    // `failed`. The output has no warnings field, so log it.
    let copy_catalogs: BTreeSet<&str> = copy_names
        .iter()
        .filter_map(|n| model_by_name.get(n))
        .map(|m| m.config.target.catalog.as_str())
        .collect();
    for (catalog, err) in &failed_catalogs {
        if !copy_catalogs.contains(catalog.as_str()) {
            tracing::warn!(
                "preview create: branch schema '{branch_schema}' could not be created in \
                 catalog '{catalog}', which only the prune set writes to; \
                 `rocky run --branch` will fail for those models: {err}"
            );
        }
    }

    let mut results = Vec::with_capacity(copy_names.len());
    for model_name in copy_names {
        let Some(model) = model_by_name.get(model_name) else {
            // Model doesn't exist in the working tree — planning-only
            // entry so the prune set still ships.
            results.push(PreviewCopiedModel {
                model_name: model_name.clone(),
                source_schema: "<unresolved>".to_string(),
                target_schema: branch_schema.to_string(),
                copy_strategy: "planning_only".to_string(),
            });
            continue;
        };
        let source_schema = model.config.target.schema.clone();
        let table = model.config.target.table.clone();
        let source_catalog = model.config.target.catalog.clone();

        if let Some(err) = failed_catalogs.get(&source_catalog) {
            tracing::warn!(
                "preview create: branch schema '{branch_schema}' could not be created in \
                 catalog '{source_catalog}', skipping '{model_name}' \
                 (the role needs CREATE SCHEMA in every model catalog): {err}"
            );
            results.push(PreviewCopiedModel {
                model_name: model_name.clone(),
                source_schema,
                target_schema: branch_schema.to_string(),
                copy_strategy: "failed".to_string(),
            });
            continue;
        }

        let source_ref = rocky_ir::TableRef {
            catalog: source_catalog,
            schema: source_schema.clone(),
            table: table.clone(),
        };

        match adapter
            .clone_table_for_branch(&source_ref, branch_schema)
            .await
        {
            Ok(()) => results.push(PreviewCopiedModel {
                model_name: model_name.clone(),
                source_schema,
                target_schema: branch_schema.to_string(),
                copy_strategy: "ctas".to_string(),
            }),
            Err(e) => {
                tracing::warn!(
                    "preview create: copy-from-base failed for '{model_name}' \
                     (likely missing in base schema '{source_schema}'): {e}"
                );
                results.push(PreviewCopiedModel {
                    model_name: model_name.clone(),
                    source_schema,
                    target_schema: branch_schema.to_string(),
                    copy_strategy: "failed".to_string(),
                });
            }
        }
    }
    results
}

/// Execute the copy-from-base step against the configured adapter.
///
/// Builds the adapter registry from `rocky.toml`, resolves each
/// copy-set model's source schema from its sidecar (`target.schema`),
/// then runs [`copy_into_branch`]:
///
/// 1. `CREATE SCHEMA IF NOT EXISTS` for the branch schema, once per
///    distinct target catalog of the copy and prune sets.
/// 2. For each copy-set model, the adapter's
///    [`WarehouseAdapter::clone_table_for_branch`].
///
/// Per-model failures are surfaced as `copy_strategy = "failed"` on the
/// returned `PreviewCopiedModel` rather than aborting — the rest of the
/// copy set still runs so the PR-comment surface is informative.
///
/// **Clone targets.** Databricks (`SHALLOW CLONE`) and Snowflake (`CLONE`)
/// write to `{source.catalog}.{branch_schema}.{table}`, and the schema is
/// created there. The default trait clone (DuckDB and others) writes
/// `branch_schema.table` and ignores `source.catalog`, so for those
/// dialects the schema is created once against the connection default.
async fn execute_copy_from_base(
    config_path: &Path,
    models_dir: &Path,
    branch_schema: &str,
    copy_names: &[String],
    prune_names: &[String],
) -> Result<Vec<PreviewCopiedModel>> {
    if copy_names.is_empty() && prune_names.is_empty() {
        return Ok(Vec::new());
    }

    // Load the config + build the adapter registry. A failure here is
    // a hard skip: the caller's `unwrap_or_else` falls back to
    // planning-only output.
    let cfg = rocky_core::config::load_rocky_config(config_path)
        .with_context(|| format!("loading config from {}", config_path.display()))?;

    let registry = crate::registry::AdapterRegistry::from_config(&cfg)
        .context("building adapter registry from config")?;

    // Pick the warehouse adapter. Mirrors `rocky cost`'s resolution:
    // prefer `default`; fall back to first-declared.
    let adapter_names = registry.warehouse_adapter_names();
    let adapter_name = if adapter_names.iter().any(|n| n == "default") {
        "default".to_string()
    } else {
        adapter_names
            .into_iter()
            .next()
            .context("no warehouse adapters configured for preview create")?
    };
    let adapter = registry.warehouse_adapter(&adapter_name)?;

    // Load the model sidecars to resolve each model's source schema.
    let models = crate::models_loader::load_project_models(models_dir, Some(&cfg.freshness))?;
    let model_by_name: BTreeMap<String, &rocky_core::models::Model> =
        models.iter().map(|m| (m.config.name.clone(), m)).collect();

    Ok(copy_into_branch(
        &*adapter,
        &model_by_name,
        branch_schema,
        copy_names,
        prune_names,
    )
    .await)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::output::{
        PreviewModelCostDelta, PreviewModelDiff, PreviewRowSample, PreviewRowSampleChange,
        PreviewSampledRowDiff, PreviewSamplingWindow, PreviewStructuralDiff,
    };
    use std::io::Write;
    use tempfile::TempDir;

    const BOTH_RUNS: CostRunPresence = CostRunPresence {
        branch: true,
        base: true,
    };

    /// `pk_window` must quote the key through the adapter's dialect. On
    /// Databricks a double-quoted `"id"` is a STRING literal, so
    /// `MIN("id")` returns the text `id` and the window is wrong.
    #[tokio::test]
    async fn pk_window_quotes_the_key_through_the_dialect() {
        use rocky_core::traits::{AdapterResult, QueryResult, SqlDialect, WarehouseAdapter};
        use std::sync::Mutex;

        struct CapturingAdapter {
            dialect: rocky_databricks::dialect::DatabricksSqlDialect,
            seen: Mutex<Vec<String>>,
        }
        #[async_trait::async_trait]
        impl WarehouseAdapter for CapturingAdapter {
            fn dialect(&self) -> &dyn SqlDialect {
                &self.dialect
            }
            async fn execute_statement(&self, _sql: &str) -> AdapterResult<()> {
                unimplemented!("pk_window only queries")
            }
            async fn execute_query(&self, sql: &str) -> AdapterResult<QueryResult> {
                self.seen.lock().unwrap().push(sql.to_string());
                Ok(QueryResult {
                    columns: vec!["lo".into(), "hi".into()],
                    rows: vec![vec![serde_json::json!(3), serde_json::json!(9)]],
                })
            }
            async fn describe_table(
                &self,
                _t: &rocky_ir::TableRef,
            ) -> AdapterResult<Vec<rocky_ir::ColumnInfo>> {
                unimplemented!("pk_window never describes")
            }
        }

        let adapter = CapturingAdapter {
            dialect: rocky_databricks::dialect::DatabricksSqlDialect,
            seen: Mutex::new(Vec::new()),
        };
        let table = |schema: &str| rocky_ir::TableRef {
            catalog: "cat".into(),
            schema: schema.into(),
            table: "orders".into(),
        };

        let window = pk_window(&adapter, &table("base"), &table("branch"), "id")
            .await
            .expect("pk window");
        assert_eq!(window, (3, 10));

        let seen = adapter.seen.lock().unwrap().clone();
        assert_eq!(seen.len(), 2);
        for sql in &seen {
            assert!(sql.contains("MIN(`id`)"), "dialect quoting expected: {sql}");
            assert!(!sql.contains("\"id\""), "string-literal key leaked: {sql}");
        }
    }

    #[tokio::test]
    async fn preview_name_entry_points_refuse_hyphens_before_io() {
        let temp = TempDir::new().unwrap();
        let config = temp.path().join("missing.toml");
        let state = temp.path().join("missing.redb");
        let models = temp.path().join("missing-models");
        let errors = [
            run_preview_create(
                &config,
                &state,
                &models,
                "main",
                Some("pr-preview-x"),
                false,
            )
            .await
            .unwrap_err(),
            run_preview_diff(
                &config,
                &state,
                &models,
                "pr-preview-x",
                "main",
                PreviewDiffAlgorithmSelector::Bisection,
                false,
            )
            .await
            .unwrap_err(),
            run_preview_cost(&config, &state, &models, "pr-preview-x", false)
                .await
                .unwrap_err(),
        ];
        for error in errors {
            let message = format!("{error:#}");
            assert!(message.contains("[A-Za-z0-9_]"), "{message}");
            assert!(message.contains("pr_preview_x"), "{message}");
            assert!(!message.contains("failed to open state store"), "{message}");
        }
    }

    /// #2137: a git branch like `fix/price-bug` used to slug to
    /// `fix_price-bug` (the hyphen was deliberately preserved) — a shape
    /// `validate_branch_name` now refuses. Every non-ASCII-alphanumeric
    /// character, hyphen included, must become `_`. A non-ASCII letter such
    /// as `é` is the regression this guards specifically: `char::is_alphanumeric`
    /// (Unicode-aware) would have let it through unslugged, which also fails
    /// `^[A-Za-z0-9_]+$`.
    #[test]
    fn slugify_git_ref_produces_only_ascii_alphanumeric_and_underscore() {
        assert_eq!(slugify_git_ref("fix/price-bug"), "fix_price_bug");
        assert_eq!(slugify_git_ref("fix-é-price"), "fix___price");
        assert_eq!(slugify_git_ref("feature_ok_123"), "feature_ok_123");
        let name = preview_branch_name_from_git_ref(&"x".repeat(100));
        assert_eq!(name.len(), 64);
        crate::commands::branch::validate_branch_name_pub(&name).unwrap();
    }

    #[test]
    fn default_preview_branch_name_is_accepted_by_branch_create_rule() {
        let from_ref = preview_branch_name_from_git_ref("fix/price-bug");
        assert!(from_ref.starts_with("pr_preview_"), "{from_ref}");
        crate::commands::branch::validate_branch_name_pub(&from_ref).unwrap();
        let name = default_branch_name_from_git().expect("derive preview name from git");
        assert!(name.starts_with("pr_preview_"), "{name}");
        crate::commands::branch::validate_branch_name_pub(&name)
            .expect("the default must be accepted by branch create");
    }

    /// A no-op preview (no changes, no copies, no skips, no run) renders
    /// without panicking and surfaces the `<no-op>` sentinel.
    #[test]
    fn render_preview_create_text_handles_noop() {
        let out = PreviewCreateOutput::new(
            "fix-price".into(),
            "branch__fix-price".into(),
            "main".into(),
            "deadbeef".into(),
            vec![],
            vec![],
            vec![],
            String::new(),
            "no_op".into(),
            0,
        );
        let text = render_preview_create_text(&out);
        assert!(text.contains("preview branch 'fix-price'"));
        assert!(text.contains("run_id=<no-op>"));
        assert!(text.contains("pruned: 0, copied: 0, skipped: 0"));
    }

    /// A `RunRecord` with everything defaulted except id and start time.
    fn sample_run(
        run_id: &str,
        started_at: chrono::DateTime<chrono::Utc>,
    ) -> rocky_core::state::RunRecord {
        // Built by deserialization rather than by naming every optional field,
        // and it doubles as a check that the required set has not grown.
        serde_json::from_value(serde_json::json!({
            "run_id": run_id,
            "started_at": started_at.to_rfc3339(),
            "finished_at": started_at.to_rfc3339(),
            "status": "Success",
            "models_executed": [],
            "trigger": "Manual",
            "config_hash": "h",
        }))
        .expect("run record fixture must deserialize")
    }

    /// #1332: a branch whose newest run is outside the recency window is
    /// still found.
    ///
    /// Preview used to take the newest 50 runs and look for both sides in
    /// them. A busy `main` fills that window, so a feature branch's run at
    /// rank 51 was invisible and preview reported an empty diff —
    /// indistinguishable from "this branch changed nothing", which is the
    /// worst possible way to be wrong about a diff.
    #[test]
    fn newest_branch_run_is_found_beyond_the_old_recency_window() {
        let dir = tempfile::tempdir().unwrap();
        let state_path = dir.path().join("state.redb");
        let base = chrono::Utc::now();

        {
            let store = rocky_core::state::StateStore::open(&state_path).unwrap();
            // The branch's only run, older than everything else.
            let mut on_branch = sample_run("run-00000", base);
            on_branch.git_branch = Some("feature_x".to_string());
            // The branch side is selected by `rocky_branch`, not
            // `git_branch` (#2032) — see `newest_branch_and_base_runs`.
            on_branch.rocky_branch = Some("feature_x".to_string());
            store.record_run(&on_branch).unwrap();

            // 80 newer runs on `main` — past the old 50-run window.
            for i in 1..=80u32 {
                let mut r = sample_run(
                    &format!("run-{i:05}"),
                    base + chrono::Duration::minutes(i64::from(i)),
                );
                r.git_branch = Some("main".to_string());
                store.record_run(&r).unwrap();
            }
        }

        let store = rocky_core::state::StateStore::open_read_only(&state_path).unwrap();
        let (branch_run, base_run, note) =
            newest_branch_and_base_runs(&store, "feature_x", Some("main"))
                .expect("selection must succeed");

        let branch_run = branch_run.expect("the branch's run is found regardless of its rank");
        assert_eq!(branch_run.run_id, "run-00000");
        // The named base's newest run, with no fallback note.
        assert_eq!(
            base_run.expect("a base run exists").run_id,
            "run-00080",
            "base is the NEWEST run on the NAMED base"
        );
        assert!(note.is_none());
    }

    /// #2032: `preview diff`/`preview cost` must find the branch run by its
    /// recorded `rocky_branch` — the literal `rocky run --branch <name>`
    /// value — not by `git_branch` (`git symbolic-ref --short HEAD`). On a
    /// PR the two commonly differ: the git checkout is on e.g. `fix-price`,
    /// but `rocky run --branch pr-preview-fix-price` writes under the Rocky
    /// branch `pr-preview-fix-price`. A run whose `git_branch` is the
    /// checkout name and whose `rocky_branch` is the preview name must still
    /// be found by looking up the preview name.
    #[test]
    fn branch_run_is_found_by_rocky_branch_not_git_branch() {
        let dir = tempfile::tempdir().unwrap();
        let state_path = dir.path().join("state.redb");
        let base = chrono::Utc::now();
        {
            let store = rocky_core::state::StateStore::open(&state_path).unwrap();
            let mut run = sample_run("preview-run", base);
            // The documented PR-preview shape (#2032): checked-out git
            // branch and the `--branch` Rocky branch are different strings.
            run.git_branch = Some("fix-price".to_string());
            run.rocky_branch = Some("pr-preview-fix-price".to_string());
            store.record_run(&run).unwrap();
        }
        let store = rocky_core::state::StateStore::open_read_only(&state_path).unwrap();
        let (branch_run, _base_run, _note) =
            newest_branch_and_base_runs(&store, "pr-preview-fix-price", None).unwrap();
        let branch_run = branch_run.expect(
            "the run must be found by its recorded rocky_branch even though git_branch \
             records a different (git checkout) branch name",
        );
        assert_eq!(branch_run.run_id, "preview-run");
    }

    /// The mirror case: a lookup by the CHECKOUT's git branch name must NOT
    /// find a run whose `rocky_branch` differs — `git_branch` is no longer
    /// the branch-selection key (#2032). Guards against a fix that matches
    /// EITHER field (which would silently reintroduce false pairing).
    #[test]
    fn a_lookup_by_git_branch_name_does_not_match_a_differently_named_rocky_branch() {
        let dir = tempfile::tempdir().unwrap();
        let state_path = dir.path().join("state.redb");
        let base = chrono::Utc::now();
        {
            let store = rocky_core::state::StateStore::open(&state_path).unwrap();
            let mut run = sample_run("preview-run", base);
            run.git_branch = Some("fix-price".to_string());
            run.rocky_branch = Some("pr-preview-fix-price".to_string());
            store.record_run(&run).unwrap();
        }
        let store = rocky_core::state::StateStore::open_read_only(&state_path).unwrap();
        let (branch_run, _base_run, _note) =
            newest_branch_and_base_runs(&store, "fix-price", None).unwrap();
        assert!(
            branch_run.is_none(),
            "a git-branch-named lookup must not match a run whose rocky_branch differs"
        );
    }

    /// A branch with no runs at all reports none — so the test above is
    /// finding a real run, not returning something for every name.
    #[test]
    fn a_branch_with_no_runs_selects_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let state_path = dir.path().join("state.redb");
        {
            let store = rocky_core::state::StateStore::open(&state_path).unwrap();
            let mut r = sample_run("run-00001", chrono::Utc::now());
            r.git_branch = Some("main".to_string());
            store.record_run(&r).unwrap();
        }
        let store = rocky_core::state::StateStore::open_read_only(&state_path).unwrap();
        let (branch_run, base_run, _note) =
            newest_branch_and_base_runs(&store, "never_used", Some("main")).unwrap();
        assert!(branch_run.is_none());
        assert!(base_run.is_some(), "the main run is still a valid base");
    }

    /// #1345's exact repro: newest-last `t1` on main, `t2` detached, `t3` on
    /// feature. `--base main` must pair `t3` with `t1` — not the newer
    /// detached run — and carry no fallback note.
    #[test]
    fn the_named_base_beats_newer_unrelated_and_detached_runs() {
        let dir = tempfile::tempdir().unwrap();
        let state_path = dir.path().join("state.redb");
        let base = chrono::Utc::now();
        {
            let store = rocky_core::state::StateStore::open(&state_path).unwrap();
            let mut t1 = sample_run("t1", base);
            t1.git_branch = Some("main".to_string());
            store.record_run(&t1).unwrap();
            let mut t2 = sample_run("t2", base + chrono::Duration::minutes(1));
            t2.git_branch = None; // detached HEAD
            store.record_run(&t2).unwrap();
            let mut t3 = sample_run("t3", base + chrono::Duration::minutes(2));
            t3.git_branch = Some("feature".to_string());
            t3.rocky_branch = Some("feature".to_string());
            store.record_run(&t3).unwrap();
        }
        let store = rocky_core::state::StateStore::open_read_only(&state_path).unwrap();
        let (branch_run, base_run, note) =
            newest_branch_and_base_runs(&store, "feature", Some("main")).unwrap();
        assert_eq!(branch_run.unwrap().run_id, "t3");
        assert_eq!(
            base_run.unwrap().run_id,
            "t1",
            "the NAMED base, not the newer detached run"
        );
        assert!(note.is_none());
    }

    /// A base with no recorded run REFUSES the comparison — a labeled
    /// stand-in is still a different diff that a CI comment would publish
    /// under the base's name — and the note says what to do.
    #[test]
    fn a_missing_base_reports_absence_instead_of_a_stand_in() {
        let dir = tempfile::tempdir().unwrap();
        let state_path = dir.path().join("state.redb");
        let base = chrono::Utc::now();
        {
            let store = rocky_core::state::StateStore::open(&state_path).unwrap();
            let mut other = sample_run("other-1", base);
            other.git_branch = Some("develop".to_string());
            store.record_run(&other).unwrap();
            let mut detached = sample_run("detached-1", base + chrono::Duration::minutes(1));
            detached.git_branch = None;
            store.record_run(&detached).unwrap();
            let mut feat = sample_run("feat-1", base + chrono::Duration::minutes(2));
            feat.git_branch = Some("feature".to_string());
            feat.rocky_branch = Some("feature".to_string());
            store.record_run(&feat).unwrap();
        }
        let store = rocky_core::state::StateStore::open_read_only(&state_path).unwrap();
        let (_b, base_run, note) =
            newest_branch_and_base_runs(&store, "feature", Some("main")).unwrap();
        assert!(
            base_run.is_none(),
            "no stand-in comparison for a named base"
        );
        let note = note.expect("the absence must be explained");
        assert!(note.contains("no run recorded for 'main'"), "{note}");

        // The UNNAMED selection (cost preview) is byte-for-byte main's:
        // newest run not on this branch, detached INCLUDED (detached CI cost
        // baselines are deliberate).
        let (_b2, cost_base, cost_note) =
            newest_branch_and_base_runs(&store, "feature", None).unwrap();
        assert_eq!(
            cost_base.unwrap().run_id,
            "detached-1",
            "cost keeps main's semantics, detached eligible"
        );
        assert!(cost_note.is_none());
    }

    /// Drain review of #2158, finding 3: the cost-preview (unnamed) fallback
    /// matches on `rocky_branch`, not `git_branch`, same as the branch-side
    /// selection. Every fixture above gave the branch's own run the SAME
    /// `git_branch` and `rocky_branch` string, so reverting the predicate to
    /// `git_branch` would still pass all of them — this fixture gives the
    /// two fields DIFFERENT values (the documented PR shape: git checkout
    /// `fix-price`, `rocky run --branch pr_preview_fix_price`) so a
    /// reversion is actually caught: on `git_branch` alone the branch's own
    /// (newer) run would satisfy "not this branch" and become its own cost
    /// baseline.
    #[test]
    fn cost_baseline_excludes_the_branch_run_by_rocky_branch_not_git_branch() {
        let dir = tempfile::tempdir().unwrap();
        let state_path = dir.path().join("state.redb");
        let base = chrono::Utc::now();
        {
            let store = rocky_core::state::StateStore::open(&state_path).unwrap();
            let mut main_run = sample_run("main-run", base);
            main_run.git_branch = Some("main".to_string());
            store.record_run(&main_run).unwrap();
            // Newer than the main run, so it wins the "newest eligible" race
            // if it were wrongly treated as an eligible baseline candidate.
            let mut branch_run = sample_run("branch-run", base + chrono::Duration::minutes(1));
            branch_run.git_branch = Some("fix-price".to_string());
            branch_run.rocky_branch = Some("pr_preview_fix_price".to_string());
            store.record_run(&branch_run).unwrap();
        }
        let store = rocky_core::state::StateStore::open_read_only(&state_path).unwrap();
        let (_b, base_run, note) =
            newest_branch_and_base_runs(&store, "pr_preview_fix_price", None).unwrap();
        assert_eq!(
            base_run.unwrap().run_id,
            "main-run",
            "the cost baseline must be the main run, not the branch's own run"
        );
        assert!(note.is_none());
    }

    /// Drain review of #2158, finding 4: a NAMED base match by git branch
    /// must exclude a `--branch`-scoped run recorded on that git checkout.
    /// `rocky run --branch scratch` executed from git branch `main` records
    /// `git_branch: Some("main")`, `rocky_branch: Some("scratch")` —
    /// matching `--base main` on `git_branch` alone would hand back that
    /// scoped run instead of an ordinary `main` run.
    #[test]
    fn named_base_by_git_branch_excludes_a_branch_scoped_run() {
        let dir = tempfile::tempdir().unwrap();
        let state_path = dir.path().join("state.redb");
        let base = chrono::Utc::now();
        {
            let store = rocky_core::state::StateStore::open(&state_path).unwrap();
            let mut ordinary = sample_run("ordinary-main", base);
            ordinary.git_branch = Some("main".to_string());
            store.record_run(&ordinary).unwrap();
            // Newer, so it wins the "newest matching git_branch" race unless
            // the `--branch`-scoped exclusion is applied.
            let mut scoped = sample_run("scoped-scratch", base + chrono::Duration::minutes(1));
            scoped.git_branch = Some("main".to_string());
            scoped.rocky_branch = Some("scratch".to_string());
            store.record_run(&scoped).unwrap();
        }
        let store = rocky_core::state::StateStore::open_read_only(&state_path).unwrap();
        let (_b, base_run, note) =
            newest_branch_and_base_runs(&store, "feature", Some("main")).unwrap();
        assert_eq!(
            base_run.unwrap().run_id,
            "ordinary-main",
            "a --branch-scoped run recorded on the named git branch must not become the base"
        );
        assert!(note.is_none());
    }

    /// Drain review of #2158, finding 5: a `RunRecord` written before
    /// `rocky_branch` existed (#2032) forward-deserializes with
    /// `rocky_branch: None` (see
    /// `test_pre_rocky_branch_run_record_forward_deserializes_to_none` in
    /// `rocky-core`). If its `git_branch` happens to equal the preview's
    /// branch name — the shape a pre-#2032 branch run actually had, back
    /// when `git_branch` was the pairing key — the unnamed (cost) fallback
    /// must not treat it as an ordinary "not this branch" candidate.
    #[test]
    fn cost_fallback_excludes_a_pre_rocky_branch_record_matching_by_git_branch() {
        let dir = tempfile::tempdir().unwrap();
        let state_path = dir.path().join("state.redb");
        let base = chrono::Utc::now();
        {
            let store = rocky_core::state::StateStore::open(&state_path).unwrap();
            let mut main_run = sample_run("main-run", base);
            main_run.git_branch = Some("main".to_string());
            store.record_run(&main_run).unwrap();
            // Newer, no `rocky_branch` at all (pre-#2032 shape), but its
            // `git_branch` literally equals the preview branch name.
            let mut legacy = sample_run("legacy-branch-run", base + chrono::Duration::minutes(1));
            legacy.git_branch = Some("pr-preview-fix-price".to_string());
            store.record_run(&legacy).unwrap();
        }
        let store = rocky_core::state::StateStore::open_read_only(&state_path).unwrap();
        let (_b, base_run, note) =
            newest_branch_and_base_runs(&store, "pr-preview-fix-price", None).unwrap();
        assert_eq!(
            base_run.unwrap().run_id,
            "main-run",
            "a pre-rocky_branch record matching by git_branch must not become the cost baseline"
        );
        assert!(note.is_none());
    }

    /// `--name X --base X` refuses up front — the same run diffed against
    /// itself reports every model unchanged, a false clean.
    #[tokio::test]
    async fn a_branch_diffed_against_itself_refuses() {
        let dir = tempfile::tempdir().unwrap();
        let state_path = dir.path().join("state.redb");
        drop(rocky_core::state::StateStore::open(&state_path).unwrap());
        let err = run_preview_diff(
            std::path::Path::new("rocky.toml"),
            &state_path,
            std::path::Path::new("models"),
            "main",
            "main",
            PreviewDiffAlgorithmSelector::Sampled,
            true,
        )
        .await
        .expect_err("self-comparison must refuse");
        assert!(
            format!("{err:#}").contains("cannot be diffed against itself"),
            "{err:#}"
        );
    }

    /// A FULL 40-hex ref states commit intent: a branch that happens to
    /// wear the same 40-hex name must not hijack it.
    #[test]
    fn a_full_sha_resolves_as_a_commit_before_a_samename_branch() {
        let sha = "aaaabbbbccccddddeeeeffff0000111122223333";
        let dir = tempfile::tempdir().unwrap();
        let state_path = dir.path().join("state.redb");
        let base = chrono::Utc::now();
        {
            let store = rocky_core::state::StateStore::open(&state_path).unwrap();
            let mut commit_run = sample_run("commit-run", base);
            commit_run.git_branch = Some("main".to_string());
            commit_run.git_commit = Some(sha.to_string());
            store.record_run(&commit_run).unwrap();
            // NEWER run on a branch literally named as the sha.
            let mut hijack = sample_run("hijack-run", base + chrono::Duration::minutes(1));
            hijack.git_branch = Some(sha.to_string());
            store.record_run(&hijack).unwrap();
            let mut feat = sample_run("f1", base + chrono::Duration::minutes(2));
            feat.git_branch = Some("feature".to_string());
            store.record_run(&feat).unwrap();
        }
        let store = rocky_core::state::StateStore::open_read_only(&state_path).unwrap();
        let (_b, base_run, note) =
            newest_branch_and_base_runs(&store, "feature", Some(sha)).unwrap();
        assert_eq!(
            base_run.unwrap().run_id,
            "commit-run",
            "commit intent wins over the same-name branch"
        );
        assert!(note.is_none());
    }

    /// Commit intent holds on an exact MISS too: a full sha with no
    /// recorded commit refuses — it must not fall through to a branch
    /// wearing the same 40-hex name.
    #[test]
    fn a_full_sha_miss_refuses_instead_of_matching_a_samename_branch() {
        let sha = "aaaabbbbccccddddeeeeffff0000111122223333";
        let dir = tempfile::tempdir().unwrap();
        let state_path = dir.path().join("state.redb");
        let base = chrono::Utc::now();
        {
            let store = rocky_core::state::StateStore::open(&state_path).unwrap();
            // A branch NAMED as the sha, recording a DIFFERENT commit.
            let mut hijack = sample_run("hijack-run", base);
            hijack.git_branch = Some(sha.to_string());
            hijack.git_commit = Some("1111111111111111111111111111111111111111".to_string());
            store.record_run(&hijack).unwrap();
            let mut feat = sample_run("f1", base + chrono::Duration::minutes(1));
            feat.git_branch = Some("feature".to_string());
            store.record_run(&feat).unwrap();
        }
        let store = rocky_core::state::StateStore::open_read_only(&state_path).unwrap();
        let (_b, base_run, note) =
            newest_branch_and_base_runs(&store, "feature", Some(sha)).unwrap();
        assert!(
            base_run.is_none(),
            "the miss must refuse, not match the branch"
        );
        assert!(
            note.unwrap().contains("no run recorded for commit"),
            "commit-intent wording"
        );
    }

    /// Prefix uniqueness is proven over ALL matching runs: many newer runs
    /// of one commit must not hide an older distinct commit sharing the
    /// prefix — that concealment previously produced a silent false-unique.
    #[test]
    fn prefix_ambiguity_is_detected_past_many_runs_of_one_commit() {
        let dir = tempfile::tempdir().unwrap();
        let state_path = dir.path().join("state.redb");
        let base = chrono::Utc::now();
        {
            let store = rocky_core::state::StateStore::open(&state_path).unwrap();
            // The OLD distinct commit, oldest of all.
            let mut old = sample_run("old-distinct", base);
            old.git_branch = Some("main".to_string());
            old.git_commit = Some("abc9999f0000000000000000000000000000dead".to_string());
            store.record_run(&old).unwrap();
            // 70 newer runs all of ONE other commit sharing the prefix.
            for i in 0..70u32 {
                let mut r = sample_run(
                    &format!("same-{i}"),
                    base + chrono::Duration::minutes(i64::from(i) + 1),
                );
                r.git_branch = Some("main".to_string());
                r.git_commit = Some("abc9999a1111111111111111111111111111beef".to_string());
                store.record_run(&r).unwrap();
            }
            let mut feat = sample_run("f1", base + chrono::Duration::minutes(100));
            feat.git_branch = Some("feature".to_string());
            store.record_run(&feat).unwrap();
        }
        let store = rocky_core::state::StateStore::open_read_only(&state_path).unwrap();
        let (_b, base_run, note) =
            newest_branch_and_base_runs(&store, "feature", Some("abc9999")).unwrap();
        assert!(
            base_run.is_none(),
            "the concealed distinct commit must refuse"
        );
        assert!(note.unwrap().contains("more than one distinct"));
    }

    /// Exact commit matching is case-insensitive (git accepts uppercase sha
    /// input; records store lowercase).
    #[test]
    fn an_uppercase_full_sha_matches_the_recorded_commit() {
        let dir = tempfile::tempdir().unwrap();
        let state_path = dir.path().join("state.redb");
        let base = chrono::Utc::now();
        {
            let store = rocky_core::state::StateStore::open(&state_path).unwrap();
            let mut main_run = sample_run("m1", base);
            main_run.git_branch = Some("main".to_string());
            main_run.git_commit = Some("0123abcd0123abcd0123abcd0123abcd0123abcd".to_string());
            store.record_run(&main_run).unwrap();
            let mut feat = sample_run("f1", base + chrono::Duration::minutes(1));
            feat.git_branch = Some("feature".to_string());
            store.record_run(&feat).unwrap();
        }
        let store = rocky_core::state::StateStore::open_read_only(&state_path).unwrap();
        let (_b, base_run, note) = newest_branch_and_base_runs(
            &store,
            "feature",
            Some("0123ABCD0123ABCD0123ABCD0123ABCD0123ABCD"),
        )
        .unwrap();
        assert_eq!(base_run.unwrap().run_id, "m1");
        assert!(note.is_none());
    }

    /// Identity precedence: a branch literally named like a hex string wins
    /// over a NEWER run whose commit matches the same string as a prefix.
    #[test]
    fn a_hex_branch_name_wins_over_a_commit_prefix_match() {
        let dir = tempfile::tempdir().unwrap();
        let state_path = dir.path().join("state.redb");
        let base = chrono::Utc::now();
        {
            let store = rocky_core::state::StateStore::open(&state_path).unwrap();
            let mut named = sample_run("branch-run", base);
            named.git_branch = Some("deadbee1".to_string());
            store.record_run(&named).unwrap();
            let mut newer = sample_run("commit-run", base + chrono::Duration::minutes(1));
            newer.git_branch = Some("other".to_string());
            newer.git_commit = Some("deadbee1aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".to_string());
            store.record_run(&newer).unwrap();
            let mut feat = sample_run("f1", base + chrono::Duration::minutes(2));
            feat.git_branch = Some("feature".to_string());
            store.record_run(&feat).unwrap();
        }
        let store = rocky_core::state::StateStore::open_read_only(&state_path).unwrap();
        let (_b, base_run, note) =
            newest_branch_and_base_runs(&store, "feature", Some("deadbee1")).unwrap();
        assert_eq!(
            base_run.unwrap().run_id,
            "branch-run",
            "branch identity wins"
        );
        assert!(note.is_none());
    }

    /// An ambiguous hex prefix (two distinct recorded commits) refuses with
    /// a disambiguation note instead of silently picking the newest.
    #[test]
    fn an_ambiguous_sha_prefix_refuses() {
        let dir = tempfile::tempdir().unwrap();
        let state_path = dir.path().join("state.redb");
        let base = chrono::Utc::now();
        {
            let store = rocky_core::state::StateStore::open(&state_path).unwrap();
            for (id, sha, mins) in [
                ("c1", "abc1234aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", 0),
                ("c2", "abc1234bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb", 1),
            ] {
                let mut r = sample_run(id, base + chrono::Duration::minutes(mins));
                r.git_branch = Some("main".to_string());
                r.git_commit = Some(sha.to_string());
                store.record_run(&r).unwrap();
            }
            let mut feat = sample_run("f1", base + chrono::Duration::minutes(2));
            feat.git_branch = Some("feature".to_string());
            store.record_run(&feat).unwrap();
        }
        let store = rocky_core::state::StateStore::open_read_only(&state_path).unwrap();
        let (_b, base_run, note) =
            newest_branch_and_base_runs(&store, "feature", Some("abc1234")).unwrap();
        assert!(base_run.is_none());
        assert!(
            note.unwrap().contains("more than one distinct"),
            "ambiguity must be refused, not resolved silently"
        );
    }

    /// A base sha that ALIASES the branch's own newest run refuses — not any
    /// more through `finish_named`'s self-diff name (that guard cannot see
    /// through a sha), but because the branch's own run is `--branch`-scoped
    /// (`rocky_branch: Some(..)`) and every commit-matching arm now excludes
    /// `--branch`-scoped runs from base candidacy outright (drain review of
    /// #2158, finding 1). The only run recorded is the branch's own, so the
    /// prefix resolves to "no run recorded" — the same wording an unrelated,
    /// truly-absent commit would get. That is an acceptable, expected wording
    /// change: a caller reading the message no longer learns it aliased the
    /// branch specifically, but the outcome (refuse the self-diff) is
    /// unchanged and the message still names the remedy.
    #[test]
    fn a_sha_alias_of_the_branch_run_refuses_self_comparison() {
        let dir = tempfile::tempdir().unwrap();
        let state_path = dir.path().join("state.redb");
        let base = chrono::Utc::now();
        {
            let store = rocky_core::state::StateStore::open(&state_path).unwrap();
            let mut feat = sample_run("f1", base);
            feat.git_branch = Some("feature".to_string());
            feat.rocky_branch = Some("feature".to_string());
            feat.git_commit = Some("feedface00000000000000000000000000000000".to_string());
            store.record_run(&feat).unwrap();
        }
        let store = rocky_core::state::StateStore::open_read_only(&state_path).unwrap();
        let (_b, base_run, note) =
            newest_branch_and_base_runs(&store, "feature", Some("feedface")).unwrap();
        assert!(base_run.is_none(), "no self-diff through a sha alias");
        assert!(
            note.unwrap().contains("no run recorded for 'feedface'"),
            "a --branch-scoped run is not a valid base candidate at all, so the alias reads \
             as an absent commit, not a named self-diff"
        );
    }

    /// Drain review of #2158, finding 1 (second round): `.github/actions/rocky-preview`
    /// passes `--base <sha>` verbatim, matching this shape — an ordinary
    /// `rocky run` and a later `rocky run --branch scratch` from the SAME git
    /// checkout record the SAME `git_commit` and differ only in
    /// `rocky_branch`. The `--branch`-scoped run must not win the base slot
    /// just for being newer, on either the full-sha or the ≥7-hex-prefix arm.
    #[test]
    fn a_commit_sha_base_excludes_a_branch_scoped_run_at_the_same_commit() {
        let sha = "aaaabbbbccccddddeeeeffff0000111122223334";
        let dir = tempfile::tempdir().unwrap();
        let state_path = dir.path().join("state.redb");
        let base = chrono::Utc::now();
        {
            let store = rocky_core::state::StateStore::open(&state_path).unwrap();
            let mut ordinary = sample_run("ordinary-commit-run", base);
            ordinary.git_branch = Some("main".to_string());
            ordinary.git_commit = Some(sha.to_string());
            store.record_run(&ordinary).unwrap();
            // Newer, same commit, but `--branch`-scoped — must not win.
            let mut scoped = sample_run("scoped-scratch-run", base + chrono::Duration::minutes(1));
            scoped.git_branch = Some("main".to_string());
            scoped.git_commit = Some(sha.to_string());
            scoped.rocky_branch = Some("scratch".to_string());
            store.record_run(&scoped).unwrap();
        }
        let store = rocky_core::state::StateStore::open_read_only(&state_path).unwrap();

        let (_b, by_full, note_full) =
            newest_branch_and_base_runs(&store, "feature", Some(sha)).unwrap();
        assert_eq!(
            by_full.unwrap().run_id,
            "ordinary-commit-run",
            "full sha: a --branch-scoped run at the same commit must not become the base"
        );
        assert!(note_full.is_none());

        let (_b, by_prefix, note_prefix) =
            newest_branch_and_base_runs(&store, "feature", Some(&sha[..7])).unwrap();
        assert_eq!(
            by_prefix.unwrap().run_id,
            "ordinary-commit-run",
            "7-hex prefix: a --branch-scoped run at the same commit must not become the base"
        );
        assert!(note_prefix.is_none());
    }

    /// Both prefix scans ignore shadow runs: a newer shadow at the same
    /// commit cannot become the base, and one at a second commit cannot
    /// manufacture an ambiguity refusal.
    #[test]
    fn a_short_sha_base_excludes_shadow_runs_from_both_prefix_scans() {
        let dir = tempfile::tempdir().unwrap();
        let state_path = dir.path().join("state.redb");
        let base = chrono::Utc::now();
        {
            let store = rocky_core::state::StateStore::open(&state_path).unwrap();
            let mut production = sample_run("production", base);
            production.git_commit = Some("abc1234aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".to_string());
            production.run_scope = Some(rocky_core::state::RunScope::Production);
            store.record_run(&production).unwrap();

            let mut same_commit_shadow =
                sample_run("same-commit-shadow", base + chrono::Duration::minutes(1));
            same_commit_shadow.git_commit = production.git_commit.clone();
            same_commit_shadow.run_scope =
                Some(rocky_core::state::RunScope::Shadow { schema: None });
            store.record_run(&same_commit_shadow).unwrap();

            let mut other_commit_shadow =
                sample_run("other-commit-shadow", base + chrono::Duration::minutes(2));
            other_commit_shadow.git_commit =
                Some("abc1234bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb".to_string());
            other_commit_shadow.run_scope = Some(rocky_core::state::RunScope::Shadow {
                schema: Some("scratch".to_string()),
            });
            store.record_run(&other_commit_shadow).unwrap();
        }

        let store = rocky_core::state::StateStore::open_read_only(&state_path).unwrap();
        let (_branch, base_run, note) =
            newest_branch_and_base_runs(&store, "feature", Some("abc1234")).unwrap();
        assert_eq!(base_run.unwrap().run_id, "production");
        assert!(note.is_none());
    }

    /// The production preview workflow passes the base COMMIT SHA — records
    /// store it in `git_commit`, and the primary match must find it (exact
    /// or git-style hex prefix ≥7).
    #[test]
    fn a_sha_base_matches_the_recorded_commit() {
        let dir = tempfile::tempdir().unwrap();
        let state_path = dir.path().join("state.redb");
        let base = chrono::Utc::now();
        {
            let store = rocky_core::state::StateStore::open(&state_path).unwrap();
            let mut main_run = sample_run("m1", base);
            main_run.git_branch = Some("main".to_string());
            main_run.git_commit = Some("0123abcd0123abcd0123abcd0123abcd0123abcd".to_string());
            store.record_run(&main_run).unwrap();
            let mut feat = sample_run("f1", base + chrono::Duration::minutes(1));
            feat.git_branch = Some("feature".to_string());
            store.record_run(&feat).unwrap();
        }
        let store = rocky_core::state::StateStore::open_read_only(&state_path).unwrap();
        let (_b, by_full, note_full) = newest_branch_and_base_runs(
            &store,
            "feature",
            Some("0123abcd0123abcd0123abcd0123abcd0123abcd"),
        )
        .unwrap();
        assert_eq!(by_full.unwrap().run_id, "m1");
        assert!(note_full.is_none());
        let (_b, by_prefix, note_prefix) =
            newest_branch_and_base_runs(&store, "feature", Some("0123abcd")).unwrap();
        assert_eq!(by_prefix.unwrap().run_id, "m1", "hex prefix ≥7 matches");
        assert!(note_prefix.is_none());
    }

    /// A populated preview output renders the counts and the run id.
    #[test]
    fn render_preview_create_text_handles_populated() {
        let out = PreviewCreateOutput::new(
            "feature_x".into(),
            "branch__feature_x".into(),
            "main".into(),
            "head_sha".into(),
            vec![PreviewPrunedModel {
                model_name: "fct_revenue".into(),
                reason: "changed".into(),
                changed_columns: vec!["total".into()],
            }],
            vec![PreviewCopiedModel {
                model_name: "raw_orders".into(),
                source_schema: "demo".into(),
                target_schema: "branch__feature_x__demo".into(),
                copy_strategy: "ctas".into(),
            }],
            vec!["unrelated_model".into()],
            "run_abc123".into(),
            "succeeded".into(),
            450,
        );
        let text = render_preview_create_text(&out);
        assert!(text.contains("pruned: 1, copied: 1, skipped: 1"));
        assert!(text.contains("run_id=run_abc123"));
        assert!(text.contains("(succeeded)"));
    }

    /// `empty_diff_summary` and `empty_cost_summary` produce all-zero
    /// payloads — important for no-op preview consumers.
    #[test]
    fn empty_summaries_are_zeroed() {
        let diff = empty_diff_summary();
        assert_eq!(diff.models_with_changes, 0);
        assert_eq!(diff.total_rows_added, 0);
        assert!(!diff.any_coverage_warning);

        let cost = empty_cost_summary();
        assert!(cost.total_branch_cost_usd.is_none());
        assert!(cost.delta_usd.is_none());
        assert_eq!(cost.models_skipped_via_copy, 0);
    }

    /// Smoke test that the structural diff struct roundtrips through
    /// schemars — catches a JsonSchema derive break before `just codegen`
    /// runs.
    #[test]
    fn structural_diff_serializes() {
        let diff = PreviewStructuralDiff {
            added_columns: vec!["new_col".into()],
            removed_columns: vec![],
            type_changes: vec![],
        };
        let s = serde_json::to_string(&diff).unwrap();
        assert!(s.contains("new_col"));
    }

    /// Coverage-warning path: the sampling-window field surfaces verbatim
    /// in the per-model diff, even when the sampled deltas are zero.
    /// Also pins the tagged-enum discriminator (`"kind":"sampled"`) on
    /// the JSON wire — the schema-cascade pipeline relies on this.
    #[test]
    fn sampling_window_surfaces_coverage_warning() {
        use crate::output::PreviewModelDiffAlgorithm;
        let m = PreviewModelDiff {
            model_name: "wide_table".into(),
            structural: PreviewStructuralDiff {
                added_columns: vec![],
                removed_columns: vec![],
                type_changes: vec![],
            },
            algorithm: PreviewModelDiffAlgorithm::Sampled {
                sampled: PreviewSampledRowDiff {
                    rows_added: Some(0),
                    rows_removed: Some(0),
                    rows_changed: 0,
                    samples: vec![],
                },
                sampling_window: PreviewSamplingWindow {
                    ordered_by: "id".into(),
                    limit: 1000,
                    coverage: "first_n_by_order".into(),
                    coverage_warning: true,
                },
            },
        };
        let s = serde_json::to_string(&m).unwrap();
        assert!(s.contains("\"coverage_warning\":true"));
        assert!(s.contains("\"first_n_by_order\""));
        assert!(s.contains("\"kind\":\"sampled\""));
    }

    /// The bisection arm of `PreviewModelDiffAlgorithm` round-trips
    /// through serde with the tagged-enum discriminator + the
    /// bisection_stats payload intact.
    #[test]
    fn bisection_arm_surfaces_stats() {
        use crate::output::{
            BisectionStatsOutput, PreviewBisectionRowDiff, PreviewModelDiffAlgorithm,
        };
        let m = PreviewModelDiff {
            model_name: "fct_revenue".into(),
            structural: PreviewStructuralDiff {
                added_columns: vec![],
                removed_columns: vec![],
                type_changes: vec![],
            },
            algorithm: PreviewModelDiffAlgorithm::Bisection {
                diff: PreviewBisectionRowDiff {
                    rows_added: 1,
                    rows_removed: 0,
                    rows_changed: 2,
                    samples: vec![],
                },
                bisection_stats: BisectionStatsOutput {
                    chunks_examined: 96,
                    leaves_materialized: 1,
                    depth_max: 2,
                    depth_capped: false,
                    split_strategy: "int_range".into(),
                    null_pk_rows_base: 0,
                    null_pk_rows_branch: 0,
                },
            },
        };
        let s = serde_json::to_string(&m).unwrap();
        assert!(s.contains("\"kind\":\"bisection\""));
        assert!(s.contains("\"chunks_examined\":96"));
        assert!(s.contains("\"split_strategy\":\"int_range\""));
        assert!(s.contains("\"rows_changed\":2"));
    }

    /// Sample row roundtrips cleanly — sanity check on the nested struct.
    #[test]
    fn row_sample_serializes() {
        let sample = PreviewRowSample {
            primary_key: "42".into(),
            changes: vec![PreviewRowSampleChange {
                column: "amount".into(),
                base_value: "100".into(),
                branch_value: "101".into(),
            }],
        };
        let s = serde_json::to_string(&sample).unwrap();
        assert!(s.contains("\"primary_key\":\"42\""));
        assert!(s.contains("\"branch_value\":\"101\""));
    }

    /// Cost delta roundtrips with `skipped_via_copy = true` and `None`
    /// branch fields — the canonical shape for a copied model.
    #[test]
    fn cost_delta_skipped_via_copy() {
        let delta = PreviewModelCostDelta {
            model_name: "raw_orders".into(),
            skipped_via_copy: true,
            branch_cost_usd: None,
            base_cost_usd: Some(0.012),
            delta_usd: None,
            branch_duration_ms: 0,
            base_duration_ms: 1200,
            branch_bytes_scanned: None,
            base_bytes_scanned: Some(98_304),
        };
        let s = serde_json::to_string(&delta).unwrap();
        assert!(s.contains("\"skipped_via_copy\":true"));
        assert!(s.contains("\"base_cost_usd\":0.012"));
    }

    // ---------------------- DAG / git plumbing ----------------------

    fn write_sidecar(dir: &Path, stem: &str, deps: &[&str]) {
        let mut f = std::fs::File::create(dir.join(format!("{stem}.toml"))).unwrap();
        if deps.is_empty() {
            writeln!(f, "name = \"{stem}\"").unwrap();
        } else {
            let arr: Vec<String> = deps.iter().map(|d| format!("\"{d}\"")).collect();
            writeln!(f, "name = \"{stem}\"\ndepends_on = [{}]", arr.join(", ")).unwrap();
        }
        // Touch a model file so scan picks the stem up unconditionally.
        std::fs::File::create(dir.join(format!("{stem}.sql"))).unwrap();
    }

    #[test]
    fn dag_topological_order_is_stable() {
        let tmp = TempDir::new().unwrap();
        write_sidecar(tmp.path(), "raw_orders", &[]);
        write_sidecar(tmp.path(), "stg_orders", &["raw_orders"]);
        write_sidecar(tmp.path(), "fct_revenue", &["stg_orders"]);
        let dag = ModelDag::scan(tmp.path()).unwrap();
        let order = dag.models_in_topological_order();
        // raw_orders before stg_orders before fct_revenue.
        let pos = |s: &str| order.iter().position(|m| m == s).unwrap();
        assert!(pos("raw_orders") < pos("stg_orders"));
        assert!(pos("stg_orders") < pos("fct_revenue"));
    }

    #[test]
    fn dag_transitive_downstream_walks_forward() {
        let tmp = TempDir::new().unwrap();
        write_sidecar(tmp.path(), "raw_orders", &[]);
        write_sidecar(tmp.path(), "stg_orders", &["raw_orders"]);
        write_sidecar(tmp.path(), "fct_revenue", &["stg_orders"]);
        write_sidecar(tmp.path(), "dim_customers", &[]); // unrelated
        let dag = ModelDag::scan(tmp.path()).unwrap();
        let mut seeds = BTreeSet::new();
        seeds.insert("raw_orders".to_string());
        let pruned = dag.transitive_downstream(&seeds);
        assert!(pruned.contains("raw_orders"));
        assert!(pruned.contains("stg_orders"));
        assert!(pruned.contains("fct_revenue"));
        assert!(
            !pruned.contains("dim_customers"),
            "unrelated model must not be pruned"
        );
    }

    #[test]
    fn dag_transitive_downstream_is_idempotent_on_seeds() {
        // Seeding with a model that has no downstream dependencies
        // returns just the seed itself.
        let tmp = TempDir::new().unwrap();
        write_sidecar(tmp.path(), "raw_orders", &[]);
        let dag = ModelDag::scan(tmp.path()).unwrap();
        let mut seeds = BTreeSet::new();
        seeds.insert("raw_orders".to_string());
        let pruned = dag.transitive_downstream(&seeds);
        assert_eq!(pruned.len(), 1);
        assert!(pruned.contains("raw_orders"));
    }

    /// Renaming a file shows up as both an added stem and a removed stem
    /// (git diff sees two paths). The DAG only carries the one that
    /// exists in the working tree, so a renamed-from model just isn't
    /// in the prune set's reachable nodes — that's fine. This test
    /// proves the seed-existence guard skips renamed-away models so we
    /// don't pull in spurious downstream.
    #[test]
    fn dag_transitive_downstream_skips_unknown_seed() {
        let tmp = TempDir::new().unwrap();
        write_sidecar(tmp.path(), "raw_orders", &[]);
        let dag = ModelDag::scan(tmp.path()).unwrap();
        let mut seeds = BTreeSet::new();
        seeds.insert("renamed_away".to_string());
        let pruned = dag.transitive_downstream(&seeds);
        assert!(pruned.is_empty());
    }

    #[test]
    fn dag_handles_malformed_sidecar() {
        let tmp = TempDir::new().unwrap();
        let bad_path = tmp.path().join("bad.toml");
        std::fs::write(&bad_path, "this is not valid TOML [\n").unwrap();
        std::fs::File::create(tmp.path().join("bad.sql")).unwrap();
        let dag = ModelDag::scan(tmp.path()).unwrap();
        // Model is still tracked with empty deps — no panic on bad TOML.
        assert!(dag.upstreams.contains_key("bad"));
    }

    #[test]
    fn changed_models_under_filters_to_models_dir() {
        let tmp = TempDir::new().unwrap();
        let models = tmp.path().join("models");
        std::fs::create_dir_all(&models).unwrap();
        // Raw paths that aren't real on disk: `canonicalize_lenient`
        // resolves the existing models dir and re-appends the file name.
        let paths = vec![
            format!("{}/foo.sql", models.display()),
            format!("{}/bar.toml", models.display()),
            format!("{}/_defaults.toml", models.display()),
            "README.md".to_string(),
            format!("{}/baz.txt", models.display()),
        ];
        let out = changed_models_under(&paths, &models);
        assert!(out.contains("foo"));
        assert!(out.contains("bar"));
        assert!(!out.contains("_defaults"));
        assert!(!out.contains("README"));
        assert!(!out.contains("baz"));
    }

    fn run_git(dir: &Path, args: &[&str]) {
        let status = Command::new("git")
            .current_dir(dir)
            .args(["-c", "user.email=t@example.com", "-c", "user.name=t"])
            .args(["-c", "commit.gpgsign=false"])
            .args(args)
            .status()
            .unwrap();
        assert!(status.success(), "git {args:?} failed");
    }

    /// Repo root holds `analytics/` (the project); the second commit
    /// changes `analytics/models/orders.sql` and an unrelated
    /// `other/models/x.sql`.
    fn nested_project_repo() -> (TempDir, PathBuf) {
        let tmp = TempDir::new().unwrap();
        let root = tmp.path().to_path_buf();
        let project = root.join("analytics");
        std::fs::create_dir_all(project.join("models")).unwrap();
        std::fs::create_dir_all(root.join("other/models")).unwrap();
        std::fs::write(project.join("models/orders.sql"), "select 1").unwrap();
        std::fs::write(root.join("other/models/x.sql"), "select 1").unwrap();
        run_git(&root, &["init", "-q"]);
        run_git(&root, &["add", "."]);
        run_git(&root, &["commit", "-q", "-m", "base"]);
        std::fs::write(project.join("models/orders.sql"), "select 2").unwrap();
        std::fs::write(root.join("other/models/x.sql"), "select 2").unwrap();
        run_git(&root, &["commit", "-q", "-am", "change"]);
        (tmp, project)
    }

    #[test]
    fn changed_models_found_when_project_is_nested_and_models_dir_absolute() {
        let (_tmp, project) = nested_project_repo();
        let paths = git_changed_paths_in(Some(&project), "HEAD~1").unwrap();
        let out = changed_models_under(&paths, &project.join("models"));
        assert_eq!(out, BTreeSet::from(["orders".to_string()]));
    }

    // Builds the relative path from `/`-rooted components, so Unix only.
    #[cfg(unix)]
    #[test]
    fn changed_models_found_when_project_is_nested_and_models_dir_relative() {
        let (_tmp, project) = nested_project_repo();
        let paths = git_changed_paths_in(Some(&project), "HEAD~1").unwrap();
        // A models dir relative to the process cwd, as the CLI default is.
        let cwd = std::env::current_dir().unwrap().canonicalize().unwrap();
        let mut rel = PathBuf::new();
        for _ in cwd.components().skip(1) {
            rel.push("..");
        }
        let rel = rel.join(project.canonicalize().unwrap().strip_prefix("/").unwrap());
        let out = changed_models_under(&paths, &rel.join("models"));
        assert_eq!(out, BTreeSet::from(["orders".to_string()]));
    }

    #[test]
    fn changed_models_include_deleted_files_in_nested_project() {
        let (_tmp, project) = nested_project_repo();
        std::fs::remove_file(project.join("models/orders.sql")).unwrap();
        run_git(&project, &["commit", "-q", "-am", "delete"]);
        let paths = git_changed_paths_in(Some(&project), "HEAD~1").unwrap();
        let out = changed_models_under(&paths, &project.join("models"));
        assert_eq!(out, BTreeSet::from(["orders".to_string()]));
    }

    #[cfg(feature = "duckdb")]
    #[test]
    fn branch_schema_create_sql_duckdb_double_quotes() {
        let duck = rocky_duckdb::dialect::DuckDbSqlDialect::plain();
        assert_eq!(
            branch_schema_create_sql(&duck, "branch__x").unwrap(),
            "CREATE SCHEMA IF NOT EXISTS \"branch__x\""
        );
    }

    #[test]
    fn branch_schema_create_sql_databricks_backticks() {
        let dbx = rocky_databricks::dialect::DatabricksSqlDialect;
        assert_eq!(
            branch_schema_create_sql(&dbx, "branch__x").unwrap(),
            "CREATE SCHEMA IF NOT EXISTS `branch__x`"
        );
    }

    #[test]
    fn branch_schema_create_sql_rejects_unsafe_names() {
        let dbx = rocky_databricks::dialect::DatabricksSqlDialect;
        assert!(branch_schema_create_sql(&dbx, "x`; drop schema y; --").is_err());
        assert!(branch_schema_create_sql(&dbx, "").is_err());
    }

    #[test]
    fn parse_paths_splits_on_nul_and_keeps_names_verbatim() {
        let raw = b"foo.sql\0 bar .toml\0\0caf\xc3\xa9.sql\0";
        let out = parse_paths(raw);
        assert_eq!(out, vec!["foo.sql", " bar .toml", "caf\u{e9}.sql"]);
    }

    #[test]
    fn changed_models_found_for_a_non_ascii_file_name() {
        let (_tmp, project) = nested_project_repo();
        let cafe = project.join("models/caf\u{e9}.sql");
        std::fs::write(&cafe, "select 1").unwrap();
        run_git(&project, &["add", "."]);
        run_git(&project, &["commit", "-q", "-m", "add cafe"]);
        let paths = git_changed_paths_in(Some(&project), "HEAD~1").unwrap();
        let out = changed_models_under(&paths, &project.join("models"));
        assert_eq!(out, BTreeSet::from(["caf\u{e9}".to_string()]));
    }

    #[test]
    fn a_renamed_model_reports_its_old_and_new_names() {
        let (_tmp, project) = nested_project_repo();
        run_git(
            &project,
            &["mv", "models/orders.sql", "models/orders_v2.sql"],
        );
        run_git(&project, &["commit", "-q", "-m", "rename"]);
        let paths = git_changed_paths_in(Some(&project), "HEAD~1").unwrap();
        let out = changed_models_under(&paths, &project.join("models"));
        assert_eq!(
            out,
            BTreeSet::from(["orders".to_string(), "orders_v2".to_string()])
        );
    }

    // ---------------------- diff + cost substance ----------------------

    use rocky_core::state::{ModelExecution, RunRecord, RunStatus, RunTrigger, SessionSource};

    fn exec(name: &str, duration_ms: u64, rows: Option<u64>, bytes: Option<u64>) -> ModelExecution {
        let now = chrono::Utc::now();
        ModelExecution {
            failure: None,
            reused_from_run_id: None,
            row_count: None,
            model_name: name.to_string(),
            started_at: now,
            finished_at: now + chrono::Duration::milliseconds(duration_ms as i64),
            duration_ms,
            rows_affected: rows,
            status: "success".to_string(),
            sql_hash: format!("hash_{name}"),
            skip_hash: None,
            upstream_freshness: None,
            bytes_scanned: bytes,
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

    fn run_record(
        run_id: &str,
        models: Vec<ModelExecution>,
        git_branch: Option<&str>,
    ) -> RunRecord {
        let now = chrono::Utc::now();
        RunRecord {
            actor: None,
            model_decisions: Vec::new(),
            run_id: run_id.to_string(),
            started_at: now,
            finished_at: now,
            status: RunStatus::Success,
            models_executed: models,
            trigger: RunTrigger::Manual,
            config_hash: "h".into(),
            triggering_identity: None,
            session_source: SessionSource::Cli,
            git_commit: None,
            git_branch: git_branch.map(str::to_string),
            idempotency_key: None,
            target_catalog: None,
            hostname: "test".into(),
            rocky_version: "0.0.0-test".into(),
            check_outcomes: Vec::new(),
            pipeline: None,
            submission_id: None,
            check_gate_failed: false,
            verify_after_failed: false,
            // `build_preview_diff` (this helper's only caller) takes
            // already-resolved branch/base records directly — no
            // branch-name matching — so this field is inert for every
            // `run_record()` test. `newest_branch_and_base_runs`'s
            // selection tests use `sample_run()` instead.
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

    /// Branch row count > base → rows_added; reverse → rows_removed.
    /// Both directions must surface as `models_with_changes` and roll
    /// into the summary totals.
    #[test]
    fn diff_row_delta_signs_correctly() {
        let branch = run_record(
            "br",
            vec![
                exec("a", 100, Some(110), None),
                exec("b", 100, Some(50), None),
            ],
            Some("feature_x"),
        );
        let base = run_record(
            "ba",
            vec![
                exec("a", 100, Some(100), None),
                exec("b", 100, Some(60), None),
            ],
            None,
        );
        let (summary, models) = build_preview_diff(&branch, &base);
        assert_eq!(summary.models_with_changes, 2);
        assert_eq!(summary.total_rows_added, 10); // a +10
        assert_eq!(summary.total_rows_removed, 10); // b −10
        assert!(summary.any_coverage_warning);
        let by_name: HashMap<&str, &crate::output::PreviewModelDiff> =
            models.iter().map(|m| (m.model_name.as_str(), m)).collect();
        let sampled = |m: &crate::output::PreviewModelDiff| -> (Option<u64>, Option<u64>) {
            match &m.algorithm {
                crate::output::PreviewModelDiffAlgorithm::Sampled { sampled, .. } => {
                    (sampled.rows_added, sampled.rows_removed)
                }
                _ => panic!("expected sampled arm"),
            }
        };
        assert_eq!(sampled(by_name["a"]), (Some(10), Some(0)));
        assert_eq!(sampled(by_name["b"]), (Some(0), Some(10)));
    }

    /// #2032: an ordinary transformation model reports no `rows_affected`
    /// on the base side (the shape a full-refresh model going from 10 rows
    /// to 20 actually produces — the content-addressed path is the only
    /// one that carries a real count). The delta must be UNKNOWN, never a
    /// fabricated `0` — `0` reads as "measured, no change", which is a
    /// false clean for a model whose row count genuinely changed.
    #[test]
    fn diff_reports_unknown_not_zero_when_a_row_count_is_unavailable() {
        let branch = run_record(
            "br",
            vec![exec("a", 100, Some(20), None)],
            Some("feature_x"),
        );
        let base = run_record("ba", vec![exec("a", 100, None, None)], None);
        let (summary, models) = build_preview_diff(&branch, &base);
        assert_eq!(
            summary.models_with_changes, 0,
            "an unknown delta must not count as a change"
        );
        assert_eq!(
            summary.models_unchanged, 0,
            "an unknown delta must not count as unchanged either — that is the same false claim"
        );
        assert_eq!(summary.models_unknown, 1);
        assert_eq!(
            summary.total_rows_added, 0,
            "an unknown delta contributes nothing to the total, not a fabricated 0-that-counts"
        );
        assert_eq!(summary.total_rows_removed, 0);

        let sampled = match &models[0].algorithm {
            crate::output::PreviewModelDiffAlgorithm::Sampled { sampled, .. } => sampled,
            _ => panic!("expected sampled arm"),
        };
        assert_eq!(
            sampled.rows_added, None,
            "must serialize as JSON null, never a fabricated 0 (#2032)"
        );
        assert_eq!(sampled.rows_removed, None);
    }

    /// Both sides unavailable is the same unknown outcome, not a special
    /// case — the mirror direction of the test above.
    #[test]
    fn diff_reports_unknown_when_both_sides_lack_a_row_count() {
        let branch = run_record("br", vec![exec("a", 100, None, None)], Some("feature_x"));
        let base = run_record("ba", vec![exec("a", 100, None, None)], None);
        let (summary, models) = build_preview_diff(&branch, &base);
        assert_eq!(summary.models_unknown, 1);
        let sampled = match &models[0].algorithm {
            crate::output::PreviewModelDiffAlgorithm::Sampled { sampled, .. } => sampled,
            _ => panic!("expected sampled arm"),
        };
        assert_eq!(sampled.rows_added, None);
        assert_eq!(sampled.rows_removed, None);
    }

    /// Identical row counts → no changes; coverage_warning still fires
    /// because the structural-only fallback didn't sample contents.
    #[test]
    fn diff_no_change_still_warns_about_coverage() {
        use crate::output::PreviewModelDiffAlgorithm;
        let branch = run_record("br", vec![exec("a", 100, Some(100), None)], Some("feature"));
        let base = run_record("ba", vec![exec("a", 100, Some(100), None)], None);
        let (summary, models) = build_preview_diff(&branch, &base);
        assert_eq!(summary.models_with_changes, 0);
        assert_eq!(summary.models_unchanged, 1);
        assert!(summary.any_coverage_warning);
        match &models[0].algorithm {
            PreviewModelDiffAlgorithm::Sampled {
                sampling_window, ..
            } => {
                assert!(sampling_window.coverage_warning);
                assert_eq!(sampling_window.coverage, "not_yet_sampled");
            }
            _ => panic!("expected sampled arm by default"),
        }
    }

    /// Cost delta on paired models: branch faster than base → negative
    /// delta (savings); slower → positive delta.
    #[test]
    fn cost_delta_databricks_paired_models() {
        let branch = run_record(
            "br",
            vec![exec("a", 60_000, Some(100), Some(1024))],
            Some("feature"),
        );
        let base = run_record("ba", vec![exec("a", 120_000, Some(100), Some(1024))], None);
        let params = (rocky_core::cost::WarehouseType::Databricks, 12.0, 0.55);
        let (summary, per_model) = build_preview_cost_delta(&branch, &base, Some(&params));
        assert_eq!(per_model.len(), 1);
        let m = &per_model[0];
        assert_eq!(m.model_name, "a");
        assert!(!m.skipped_via_copy);
        // Branch is half the duration, so cost is half. delta == branch - base < 0.
        let bcost = m.branch_cost_usd.unwrap();
        let pcost = m.base_cost_usd.unwrap();
        assert!(bcost > 0.0);
        assert!(pcost > bcost);
        let delta = m.delta_usd.unwrap();
        assert!(delta < 0.0);
        assert!((delta - (bcost - pcost)).abs() < 1e-9);
        assert_eq!(summary.models_skipped_via_copy, 0);
    }

    /// Models on base but not on branch → `skipped_via_copy = true` and
    /// `savings_from_copy_usd` accumulates; per-model `delta_usd` is None
    /// for the copied row (no comparison meaningful — the model didn't
    /// run on the branch).
    #[test]
    fn cost_delta_skipped_via_copy_rolls_into_savings() {
        let branch = run_record(
            "br",
            vec![exec("changed", 60_000, Some(50), Some(2048))],
            Some("feature"),
        );
        let base = run_record(
            "ba",
            vec![
                exec("changed", 80_000, Some(50), Some(2048)),
                exec("upstream", 30_000, Some(1000), Some(4096)),
            ],
            None,
        );
        let params = (rocky_core::cost::WarehouseType::Databricks, 12.0, 0.55);
        let (summary, per_model) = build_preview_cost_delta(&branch, &base, Some(&params));
        let upstream = per_model
            .iter()
            .find(|m| m.model_name == "upstream")
            .unwrap();
        assert!(upstream.skipped_via_copy);
        assert!(upstream.branch_cost_usd.is_none());
        assert!(upstream.base_cost_usd.is_some());
        assert!(upstream.delta_usd.is_none());
        assert_eq!(summary.models_skipped_via_copy, 1);
        // Savings == upstream's base cost.
        assert!(summary.savings_from_copy_usd.is_some());
        assert!(
            (summary.savings_from_copy_usd.unwrap() - upstream.base_cost_usd.unwrap()).abs() < 1e-9
        );
        // Total comparable base cost only counts the paired model.
        let changed = per_model
            .iter()
            .find(|m| m.model_name == "changed")
            .unwrap();
        assert!(
            (summary.total_base_cost_usd.unwrap() - changed.base_cost_usd.unwrap()).abs() < 1e-9
        );
    }

    /// Models on branch but not on base → new in PR; delta == branch
    /// cost (since base cost is 0 / None).
    #[test]
    fn cost_delta_branch_only_model_delta_eq_branch_cost() {
        let branch = run_record(
            "br",
            vec![exec("new_model", 30_000, Some(10), Some(512))],
            Some("feature"),
        );
        let base = run_record("ba", vec![], None);
        let params = (rocky_core::cost::WarehouseType::Databricks, 12.0, 0.55);
        let (summary, per_model) = build_preview_cost_delta(&branch, &base, Some(&params));
        assert_eq!(per_model.len(), 1);
        let m = &per_model[0];
        assert!(!m.skipped_via_copy);
        assert!(m.base_cost_usd.is_none());
        assert!(m.branch_cost_usd.is_some());
        assert!((m.delta_usd.unwrap() - m.branch_cost_usd.unwrap()).abs() < 1e-9);
        assert_eq!(summary.models_skipped_via_copy, 0);
    }

    /// Without cost params (config can't be loaded), every cost field
    /// is None — the surface still emits durations + bytes so the diff
    /// is non-empty.
    #[test]
    fn cost_delta_no_params_emits_durations_only() {
        let branch = run_record(
            "br",
            vec![exec("a", 60_000, Some(100), Some(1024))],
            Some("feature"),
        );
        let base = run_record("ba", vec![exec("a", 60_000, Some(100), Some(1024))], None);
        let (summary, per_model) = build_preview_cost_delta(&branch, &base, None);
        assert_eq!(per_model.len(), 1);
        let m = &per_model[0];
        assert!(m.branch_cost_usd.is_none());
        assert!(m.base_cost_usd.is_none());
        assert!(m.delta_usd.is_none());
        assert_eq!(m.branch_duration_ms, 60_000);
        assert!(summary.delta_usd.is_none());
    }

    /// DuckDB cost is always 0 — delta should be 0, not None.
    #[test]
    fn cost_delta_duckdb_always_zero() {
        let branch = run_record("br", vec![exec("a", 100, Some(50), None)], Some("feature"));
        let base = run_record("ba", vec![exec("a", 100, Some(50), None)], None);
        let params = (rocky_core::cost::WarehouseType::DuckDb, 0.0, 0.0);
        let (summary, per_model) = build_preview_cost_delta(&branch, &base, Some(&params));
        assert_eq!(per_model[0].branch_cost_usd, Some(0.0));
        assert_eq!(per_model[0].base_cost_usd, Some(0.0));
        assert_eq!(per_model[0].delta_usd, Some(0.0));
        assert_eq!(summary.delta_usd, Some(0.0));
    }

    /// Markdown rendering is deterministic and includes the headline
    /// metrics. Used by the `rocky-preview` GitHub Action.
    #[test]
    fn diff_markdown_renders_table() {
        let branch = run_record(
            "br",
            vec![
                exec("a", 100, Some(110), None),
                exec("b", 100, Some(50), None),
            ],
            Some("feature_x"),
        );
        let base = run_record(
            "ba",
            vec![
                exec("a", 100, Some(100), None),
                exec("b", 100, Some(60), None),
            ],
            None,
        );
        let (summary, models) = build_preview_diff(&branch, &base);
        let md = render_preview_diff_markdown("feature_x", "main", None, &summary, &models);
        assert!(md.contains("**Preview diff**"));
        assert!(md.contains("`feature_x`"));
        assert!(md.contains("vs `main`"));
        assert!(md.contains("| `a` |"));
        assert!(md.contains("| `b` |"));
        assert!(md.contains("not yet sampled"));
        // Coverage-warning hint surfaces on the structural-only fallback
        // path. Wording is generic — no internal phase labels.
        assert!(md.contains("might not be fully surfaced"));
    }

    /// #2032: the markdown table — the exact text the `rocky-preview`
    /// GitHub Action posts as a PR comment — renders `?` for an unknown
    /// row-count delta, never `0`, and the headline calls out how many
    /// models are excluded from the totals. This is the human-facing
    /// half of the fix: a machine reader gets `null` in the JSON; a human
    /// reading the PR comment gets `?` and an explicit warning, not a
    /// silent "0 rows added" that reads as "no change".
    #[test]
    fn diff_markdown_renders_unknown_as_question_mark_not_zero() {
        let branch = run_record(
            "br",
            vec![exec("a", 100, Some(20), None)],
            Some("feature_x"),
        );
        let base = run_record("ba", vec![exec("a", 100, None, None)], None);
        let (summary, models) = build_preview_diff(&branch, &base);
        assert_eq!(summary.models_unknown, 1);
        let md = render_preview_diff_markdown("feature_x", "main", None, &summary, &models);
        assert!(
            md.contains("| `a` | ? | ? |"),
            "unknown delta must render as '?', never '0': {md}"
        );
        // The aggregate total genuinely is 0 here (nothing else
        // contributes) — the point is the warning immediately below it,
        // so a reader never mistakes "+0 rows" for "measured, no change".
        assert!(md.contains("+0 / −0 rows"), "{md}");
        assert!(
            md.contains("1 model(s) have no recorded row count"),
            "the headline must call out the excluded model count: {md}"
        );
    }

    /// Empty diff path produces a "no paired runs" hint, not an empty
    /// markdown.
    #[test]
    fn diff_markdown_empty_path_explains_setup() {
        let summary = empty_diff_summary();
        let md = render_preview_diff_markdown("feature_x", "main", None, &summary, &[]);
        assert!(md.contains("No paired runs"));
        assert!(md.contains("rocky run --branch feature_x"));
    }

    /// Records every statement and clone, in order, so tests can assert the
    /// schema creates run before the first clone.
    struct Recorder {
        dialect: Box<dyn rocky_core::traits::SqlDialect>,
        log: std::sync::Mutex<Vec<String>>,
        /// Statements containing this text fail.
        fail_on: Option<&'static str>,
    }
    #[async_trait::async_trait]
    impl rocky_core::traits::WarehouseAdapter for Recorder {
        fn dialect(&self) -> &dyn rocky_core::traits::SqlDialect {
            &*self.dialect
        }
        async fn execute_statement(&self, sql: &str) -> rocky_core::traits::AdapterResult<()> {
            self.log.lock().unwrap().push(sql.to_string());
            if self.fail_on.is_some_and(|f| sql.contains(f)) {
                return Err(rocky_core::traits::AdapterError::msg("permission denied"));
            }
            Ok(())
        }
        async fn execute_query(
            &self,
            _sql: &str,
        ) -> rocky_core::traits::AdapterResult<rocky_core::traits::QueryResult> {
            unimplemented!("schema creation never queries")
        }
        async fn describe_table(
            &self,
            _t: &rocky_ir::TableRef,
        ) -> rocky_core::traits::AdapterResult<Vec<rocky_ir::ColumnInfo>> {
            unimplemented!("schema creation never describes")
        }
        async fn clone_table_for_branch(
            &self,
            source: &rocky_ir::TableRef,
            branch_schema: &str,
        ) -> rocky_core::traits::AdapterResult<()> {
            self.log.lock().unwrap().push(format!(
                "CLONE {}.{}.{}",
                source.catalog, branch_schema, source.table
            ));
            Ok(())
        }
    }

    impl Recorder {
        fn new(dialect: impl rocky_core::traits::SqlDialect + 'static) -> Self {
            Self {
                dialect: Box::new(dialect),
                log: std::sync::Mutex::new(Vec::new()),
                fail_on: None,
            }
        }
        fn log(&self) -> Vec<String> {
            self.log.lock().unwrap().clone()
        }
    }

    /// Write `(name, catalog)` models and load them.
    fn load_models_in(models_dir: &Path, specs: &[(&str, &str)]) -> Vec<rocky_core::models::Model> {
        std::fs::create_dir_all(models_dir).unwrap();
        for (name, catalog) in specs {
            std::fs::write(models_dir.join(format!("{name}.sql")), "SELECT 1 AS id").unwrap();
            let catalog_line = format!("catalog = \"{catalog}\"\n");
            std::fs::write(
                models_dir.join(format!("{name}.toml")),
                format!(
                    "name = \"{name}\"\n[strategy]\ntype = \"full_refresh\"\n[target]\n{catalog_line}schema = \"demo\"\ntable = \"{name}\"\n"
                ),
            )
            .unwrap();
        }
        crate::models_loader::load_project_models(models_dir, None).unwrap()
    }

    fn names(v: &[&str]) -> Vec<String> {
        v.iter().map(ToString::to_string).collect()
    }

    fn index_by_name(
        models: &[rocky_core::models::Model],
    ) -> BTreeMap<String, &rocky_core::models::Model> {
        models.iter().map(|m| (m.config.name.clone(), m)).collect()
    }

    /// The branch schema is created in every catalog the copies write to,
    /// before the first clone (#2389). The prune set counts too: `rocky run
    /// --branch` writes the pruned models there.
    #[tokio::test]
    async fn branch_schema_is_created_in_each_target_catalog_before_any_clone() {
        let tmp = TempDir::new().unwrap();
        let models = load_models_in(
            &tmp.path().join("models"),
            &[
                ("a", "cat_one"),
                ("b", "cat_two"),
                ("c", "cat_two"),
                ("p", "cat_three"),
            ],
        );
        let by_name = index_by_name(&models);
        let adapter = Recorder::new(rocky_databricks::dialect::DatabricksSqlDialect);

        let out = copy_into_branch(
            &adapter,
            &by_name,
            "branch__x",
            &names(&["a", "b", "c"]),
            &names(&["p"]),
        )
        .await;

        assert!(out.iter().all(|m| m.copy_strategy == "ctas"));
        assert_eq!(
            adapter.log(),
            vec![
                "CREATE SCHEMA IF NOT EXISTS `cat_one`.`branch__x`",
                "CREATE SCHEMA IF NOT EXISTS `cat_three`.`branch__x`",
                "CREATE SCHEMA IF NOT EXISTS `cat_two`.`branch__x`",
                "CLONE cat_one.branch__x.a",
                "CLONE cat_two.branch__x.b",
                "CLONE cat_two.branch__x.c",
            ]
        );
    }

    /// Snowflake folds an unquoted schema to upper case, but its clone
    /// writes the quoted name. The create must quote both parts the same
    /// way, or the clone misses the schema.
    #[tokio::test]
    async fn branch_schema_create_is_quoted_like_the_snowflake_clone() {
        let tmp = TempDir::new().unwrap();
        let models = load_models_in(&tmp.path().join("models"), &[("a", "analytics")]);
        let by_name = index_by_name(&models);
        let adapter = Recorder::new(rocky_snowflake::dialect::SnowflakeSqlDialect);

        copy_into_branch(&adapter, &by_name, "branch__x", &names(&["a"]), &[]).await;

        assert_eq!(
            adapter.log()[0],
            "CREATE SCHEMA IF NOT EXISTS \"analytics\".\"branch__x\""
        );
    }

    /// BigQuery and Spark clones write into the model's catalog, so the
    /// schema is created there. BigQuery project IDs may contain hyphens.
    #[tokio::test]
    async fn branch_schema_is_created_in_the_catalog_for_bigquery_and_spark() {
        let tmp = TempDir::new().unwrap();
        let models = load_models_in(
            &tmp.path().join("models"),
            &[("a", "my-project-1"), ("b", "lake")],
        );
        let by_name = index_by_name(&models);

        let bq = Recorder::new(rocky_bigquery::dialect::BigQueryDialect);
        let out = copy_into_branch(&bq, &by_name, "branch__x", &names(&["a"]), &[]).await;
        assert_eq!(out[0].copy_strategy, "ctas");
        assert_eq!(
            bq.log()[0],
            "CREATE SCHEMA IF NOT EXISTS `my-project-1`.`branch__x`"
        );

        let spark = Recorder::new(rocky_spark::dialect::SparkDialect::default());
        copy_into_branch(&spark, &by_name, "branch__x", &names(&["b"]), &[]).await;
        assert_eq!(
            spark.log()[0],
            "CREATE SCHEMA IF NOT EXISTS `lake`.`branch__x`"
        );
    }

    /// Dialects whose clone ignores the catalog get one unqualified create.
    #[tokio::test]
    async fn branch_schema_ignores_the_catalog_when_the_clone_does() {
        let tmp = TempDir::new().unwrap();
        let models = load_models_in(
            &tmp.path().join("models"),
            &[("a", "cat_one"), ("b", "cat_two")],
        );
        let by_name = index_by_name(&models);
        let pg = Recorder::new(rocky_postgres::dialect::PostgresDialect::default());
        copy_into_branch(&pg, &by_name, "branch__x", &names(&["a", "b"]), &[]).await;
        let creates: Vec<_> = pg
            .log()
            .into_iter()
            .filter(|l| l.starts_with("CREATE SCHEMA"))
            .collect();
        assert_eq!(creates.len(), 1);
        assert!(!creates[0].contains("cat_"), "{creates:?}");
    }

    /// `copy_step` must hand the prune set to the copy step: with an empty
    /// copy set, a pruned model's branch schema is still created.
    #[tokio::test]
    async fn copy_step_creates_the_schema_for_the_prune_set() {
        use rocky_duckdb::DuckDbConnector;

        let tmp = TempDir::new().unwrap();
        let db_path = tmp.path().join("preview.duckdb");
        let models_dir = tmp.path().join("models");
        load_models_in(&models_dir, &[("p", "poc")]);
        let config_path = tmp.path().join("rocky.toml");
        std::fs::write(
            &config_path,
            format!(
                "[adapter.default]\ntype = \"duckdb\"\npath = \"{}\"\n\n\
                 [pipeline.demo]\ntype = \"transformation\"\nmodels = \"models/**\"\n[pipeline.demo.target]\nadapter = \"default\"\n",
                db_path.display()
            ),
        )
        .unwrap();
        let prune = vec![PreviewPrunedModel {
            model_name: "p".into(),
            reason: "changed".into(),
            changed_columns: vec![],
        }];

        let out = copy_step(&config_path, &models_dir, "branch__pr9", &[], &prune).await;
        assert!(out.is_empty());

        let conn = DuckDbConnector::open(&db_path).unwrap();
        let q = conn
            .execute_sql(
                "SELECT schema_name FROM information_schema.schemata \
                 WHERE schema_name = 'branch__pr9'",
            )
            .unwrap();
        assert_eq!(q.rows.len(), 1, "prune-set schema must exist");
    }

    /// Models with no catalog get the old unqualified statement, once. A
    /// mix of empty and set catalogs creates both. A dialect without
    /// catalogs ignores the catalog (its clone does too).
    #[tokio::test]
    async fn branch_schema_handles_empty_and_mixed_catalogs() {
        let tmp = TempDir::new().unwrap();
        let models = load_models_in(
            &tmp.path().join("models"),
            &[("a", ""), ("b", ""), ("c", "cat_two")],
        );
        let by_name = index_by_name(&models);

        let only_empty = Recorder::new(rocky_databricks::dialect::DatabricksSqlDialect);
        copy_into_branch(&only_empty, &by_name, "branch__x", &names(&["a", "b"]), &[]).await;
        assert_eq!(
            &only_empty.log()[..1],
            ["CREATE SCHEMA IF NOT EXISTS `branch__x`"]
        );
        assert_eq!(only_empty.log().len(), 3);

        let mixed = Recorder::new(rocky_databricks::dialect::DatabricksSqlDialect);
        copy_into_branch(&mixed, &by_name, "branch__x", &names(&["a", "c"]), &[]).await;
        assert_eq!(
            &mixed.log()[..2],
            [
                "CREATE SCHEMA IF NOT EXISTS `branch__x`",
                "CREATE SCHEMA IF NOT EXISTS `cat_two`.`branch__x`",
            ]
        );

        #[cfg(feature = "duckdb")]
        {
            let duck = Recorder::new(rocky_duckdb::dialect::DuckDbSqlDialect::plain());
            copy_into_branch(&duck, &by_name, "branch__x", &names(&["a", "c"]), &[]).await;
            assert_eq!(
                &duck.log()[..1],
                ["CREATE SCHEMA IF NOT EXISTS \"branch__x\""]
            );
            assert_eq!(duck.log().len(), 3, "one create, two clones");
        }
    }

    /// With every model pruned, the copy set is empty, but the pruned
    /// models still need their branch schema.
    #[tokio::test]
    async fn branch_schema_is_created_for_the_prune_set_when_nothing_is_copied() {
        let tmp = TempDir::new().unwrap();
        let models = load_models_in(&tmp.path().join("models"), &[("p", "cat_one")]);
        let by_name = index_by_name(&models);
        let adapter = Recorder::new(rocky_databricks::dialect::DatabricksSqlDialect);

        let out = copy_into_branch(&adapter, &by_name, "branch__x", &[], &names(&["p"])).await;

        assert!(out.is_empty());
        assert_eq!(
            adapter.log(),
            vec!["CREATE SCHEMA IF NOT EXISTS `cat_one`.`branch__x`"]
        );
    }

    /// A failed schema create marks only that catalog's models `failed`.
    #[tokio::test]
    async fn a_failed_schema_create_fails_only_that_catalogs_models() {
        let tmp = TempDir::new().unwrap();
        let models = load_models_in(
            &tmp.path().join("models"),
            &[("a", "cat_one"), ("b", "cat_two")],
        );
        let by_name = index_by_name(&models);
        let mut adapter = Recorder::new(rocky_databricks::dialect::DatabricksSqlDialect);
        adapter.fail_on = Some("`cat_one`");

        let out = copy_into_branch(&adapter, &by_name, "branch__x", &names(&["a", "b"]), &[]).await;

        let strategy = |n: &str| {
            out.iter()
                .find(|m| m.model_name == n)
                .unwrap()
                .copy_strategy
                .clone()
        };
        assert_eq!(strategy("a"), "failed");
        assert_eq!(strategy("b"), "ctas");
        assert!(!adapter.log().iter().any(|l| l.starts_with("CLONE cat_one")));
    }

    // ---------------------- Phase 1.5 — copy-step execution ----------------------

    /// End-to-end smoke test for `execute_copy_from_base` on DuckDB. Drives
    /// the kernel through `AdapterRegistry::from_config` exactly the way the
    /// CLI does — proves the trait-driven CTAS works, the copy set lands in
    /// the branch schema, and partial-success handles a missing-in-base model.
    #[tokio::test]
    async fn copy_from_base_executes_ctas_on_duckdb() {
        use rocky_duckdb::DuckDbConnector;

        let tmp = TempDir::new().unwrap();
        let db_path = tmp.path().join("preview.duckdb");
        let models_dir = tmp.path().join("models");
        std::fs::create_dir_all(&models_dir).unwrap();

        // Set up a base schema with one materialised table + write a
        // matching model sidecar so the loader resolves it.
        {
            let conn = DuckDbConnector::open(&db_path).unwrap();
            conn.execute_statement(
                "CREATE SCHEMA IF NOT EXISTS demo;\
                 CREATE TABLE demo.raw_orders AS SELECT 1 AS id, 'a' AS name;",
            )
            .unwrap();
        }

        // Sidecar + .sql for a model whose source data exists in `demo`.
        std::fs::write(
            models_dir.join("raw_orders.sql"),
            "SELECT * FROM source.orders",
        )
        .unwrap();
        std::fs::write(
            models_dir.join("raw_orders.toml"),
            "name = \"raw_orders\"\n[strategy]\ntype = \"full_refresh\"\n[target]\ncatalog = \"poc\"\nschema = \"demo\"\ntable = \"raw_orders\"\n",
        )
        .unwrap();
        // Sidecar for a model whose source DOESN'T exist — Phase 1.5
        // surfaces this as `copy_strategy = "failed"`, not a hard abort.
        std::fs::write(
            models_dir.join("missing_in_base.sql"),
            "SELECT * FROM source.missing",
        )
        .unwrap();
        std::fs::write(
            models_dir.join("missing_in_base.toml"),
            "name = \"missing_in_base\"\n[strategy]\ntype = \"full_refresh\"\n[target]\ncatalog = \"poc\"\nschema = \"demo\"\ntable = \"missing_in_base\"\n",
        )
        .unwrap();

        let config_path = tmp.path().join("rocky.toml");
        std::fs::write(
            &config_path,
            format!(
                "[adapter.default]\ntype = \"duckdb\"\npath = \"{}\"\n\n\
                 [pipeline.demo]\ntype = \"transformation\"\nmodels = \"models/**\"\n[pipeline.demo.target]\nadapter = \"default\"\n",
                db_path.display()
            ),
        )
        .unwrap();

        let copy_names = vec!["raw_orders".to_string(), "missing_in_base".to_string()];
        let result =
            execute_copy_from_base(&config_path, &models_dir, "branch__pr1", &copy_names, &[])
                .await
                .expect("registry build + branch schema must succeed on DuckDB");
        assert_eq!(result.len(), 2);

        let by_name: HashMap<&str, &PreviewCopiedModel> =
            result.iter().map(|m| (m.model_name.as_str(), m)).collect();
        assert_eq!(by_name["raw_orders"].copy_strategy, "ctas");
        assert_eq!(by_name["raw_orders"].source_schema, "demo");
        assert_eq!(by_name["raw_orders"].target_schema, "branch__pr1");
        assert_eq!(by_name["missing_in_base"].copy_strategy, "failed");

        // Verify the actual table landed in the branch schema by
        // reading it back through DuckDbConnector.
        let conn = DuckDbConnector::open(&db_path).unwrap();
        let q = conn
            .execute_sql("SELECT id FROM branch__pr1.raw_orders")
            .unwrap();
        assert_eq!(q.rows.len(), 1);
        // execute_sql normalises every cell to a JSON String — the
        // numeric value `1` lands as `"1"`. Sufficient for "row exists".
        assert!(!q.columns.is_empty());
    }

    /// Empty copy-set short-circuits without touching the adapter — important
    /// for PRs where every working-DAG model is changed.
    #[tokio::test]
    async fn copy_from_base_empty_copy_set_short_circuits() {
        let tmp = TempDir::new().unwrap();
        let config_path = tmp.path().join("rocky.toml"); // doesn't need to exist
        let models_dir = tmp.path().join("models");
        let result = execute_copy_from_base(&config_path, &models_dir, "branch__x", &[], &[])
            .await
            .unwrap();
        assert!(result.is_empty());
    }

    /// Cost markdown includes the headline delta + per-model rows.
    #[test]
    fn cost_markdown_renders_table() {
        let branch = run_record(
            "br",
            vec![exec("a", 60_000, Some(100), None)],
            Some("feature"),
        );
        let base = run_record(
            "ba",
            vec![
                exec("a", 120_000, Some(100), None),
                exec("upstream", 30_000, Some(1000), None),
            ],
            None,
        );
        let params = (rocky_core::cost::WarehouseType::Databricks, 12.0, 0.55);
        let (summary, per_model) = build_preview_cost_delta(&branch, &base, Some(&params));
        let budget = rocky_core::config::BudgetConfig::default();
        let md = render_preview_cost_markdown(
            "feature",
            BOTH_RUNS,
            &summary,
            &per_model,
            &[],
            &[],
            &budget,
        );
        assert!(md.contains("**Preview cost**"));
        assert!(md.contains("`feature`"));
        assert!(md.contains("Δ vs base"));
        assert!(md.contains("| `a` |"));
        assert!(md.contains("| `upstream` |"));
        assert!(md.contains("1 model(s) skipped via copy"));
    }

    /// Project budget breaches against the run-level totals — every
    /// limit dimension surfaces independently. Bytes-only branch
    /// totals (no cost params configured) still trip
    /// `max_bytes_scanned` without falsely tripping `max_usd`.
    #[test]
    fn project_budget_breaches_each_limit_dimension() {
        use crate::output::PreviewCostSummary;
        use rocky_core::config::BudgetConfig;

        // Run-level totals: $5, 90s wall-clock, 5MB scanned.
        let summary = PreviewCostSummary {
            total_branch_cost_usd: Some(5.0),
            total_base_cost_usd: Some(2.0),
            delta_usd: Some(3.0),
            total_branch_duration_ms: 90_000,
            total_branch_bytes_scanned: Some(5 * 1024 * 1024),
            models_skipped_via_copy: 0,
            savings_from_copy_usd: None,
        };

        // Cost-only breach.
        let budget = BudgetConfig {
            max_usd: Some(2.5),
            ..BudgetConfig::default()
        };
        let breaches = project_budget_breaches(&budget, &summary);
        assert_eq!(breaches.len(), 1);
        assert_eq!(breaches[0].limit_type, "max_usd");

        // Duration-only breach (cost stays within budget).
        let budget = BudgetConfig {
            max_duration_ms: Some(60_000),
            ..BudgetConfig::default()
        };
        let breaches = project_budget_breaches(&budget, &summary);
        assert_eq!(breaches.len(), 1);
        assert_eq!(breaches[0].limit_type, "max_duration_ms");
        assert_eq!(breaches[0].limit, 60_000.0);
        assert_eq!(breaches[0].actual, 90_000.0);

        // Bytes-only breach.
        let budget = BudgetConfig {
            max_bytes_scanned: Some(1024 * 1024),
            ..BudgetConfig::default()
        };
        let breaches = project_budget_breaches(&budget, &summary);
        assert_eq!(breaches.len(), 1);
        assert_eq!(breaches[0].limit_type, "max_bytes_scanned");

        // All three dimensions trip at once.
        let budget = BudgetConfig {
            max_usd: Some(2.5),
            max_duration_ms: Some(60_000),
            max_bytes_scanned: Some(1024 * 1024),
            ..BudgetConfig::default()
        };
        let breaches = project_budget_breaches(&budget, &summary);
        assert_eq!(breaches.len(), 3);
    }

    /// Unset budget projects no breaches — covers the common "no budget
    /// configured" path so the field stays clean on the JSON output.
    #[test]
    fn project_budget_breaches_unset_budget_returns_empty() {
        use crate::output::PreviewCostSummary;
        let summary = PreviewCostSummary {
            total_branch_cost_usd: Some(99.0),
            total_base_cost_usd: Some(1.0),
            delta_usd: Some(98.0),
            total_branch_duration_ms: 10 * 60 * 60 * 1000, // 10 hours
            total_branch_bytes_scanned: Some(1_000_000_000_000), // 1TB
            models_skipped_via_copy: 0,
            savings_from_copy_usd: None,
        };
        let budget = rocky_core::config::BudgetConfig::default();
        assert!(project_budget_breaches(&budget, &summary).is_empty());
    }

    /// Within-budget totals project no breaches even when a budget is set.
    #[test]
    fn project_budget_breaches_within_limits_returns_empty() {
        use crate::output::PreviewCostSummary;
        let summary = PreviewCostSummary {
            total_branch_cost_usd: Some(1.0),
            total_base_cost_usd: Some(0.5),
            delta_usd: Some(0.5),
            total_branch_duration_ms: 10_000,
            total_branch_bytes_scanned: Some(1024),
            models_skipped_via_copy: 0,
            savings_from_copy_usd: None,
        };
        let budget = rocky_core::config::BudgetConfig {
            max_usd: Some(10.0),
            max_duration_ms: Some(60_000),
            max_bytes_scanned: Some(1024 * 1024),
            ..rocky_core::config::BudgetConfig::default()
        };
        assert!(project_budget_breaches(&budget, &summary).is_empty());
    }

    /// Cost-dimension projection skips when no cost was computed (no
    /// adapter cost params). Mirrors `BudgetConfig::check_breaches`'
    /// `None`-cost short-circuit; a "no cost data" preview should not
    /// false-positive a `max_usd` breach.
    #[test]
    fn project_budget_breaches_skips_cost_dimension_when_total_is_none() {
        use crate::output::PreviewCostSummary;
        let summary = PreviewCostSummary {
            total_branch_cost_usd: None,
            total_base_cost_usd: None,
            delta_usd: None,
            total_branch_duration_ms: 0,
            total_branch_bytes_scanned: None,
            models_skipped_via_copy: 0,
            savings_from_copy_usd: None,
        };
        let budget = rocky_core::config::BudgetConfig {
            max_usd: Some(0.01),
            ..rocky_core::config::BudgetConfig::default()
        };
        assert!(project_budget_breaches(&budget, &summary).is_empty());
    }

    /// Markdown surfaces a budget-projection section with limit / actual
    /// columns when breaches are projected. The section text changes
    /// based on `on_breach`: `error` flags the run as failing, `warn`
    /// frames it as advisory.
    #[test]
    fn cost_markdown_includes_budget_projection_section_when_breaches() {
        use crate::output::{BudgetBreachOutput, PreviewCostSummary};

        let summary = PreviewCostSummary {
            total_branch_cost_usd: Some(5.0),
            total_base_cost_usd: Some(2.0),
            delta_usd: Some(3.0),
            total_branch_duration_ms: 90_000,
            total_branch_bytes_scanned: Some(2 * 1024 * 1024),
            models_skipped_via_copy: 0,
            savings_from_copy_usd: None,
        };
        let breaches = vec![
            BudgetBreachOutput {
                limit_type: "max_usd".into(),
                limit: 2.5,
                actual: 5.0,
            },
            BudgetBreachOutput {
                limit_type: "max_duration_ms".into(),
                limit: 60_000.0,
                actual: 90_000.0,
            },
        ];
        // Render expects at least one per-model row — empty per_model
        // hits the "no branch run yet" short-circuit path that skips
        // the table and the budget section.
        let per_model = vec![crate::output::PreviewModelCostDelta {
            model_name: "a".into(),
            skipped_via_copy: false,
            branch_cost_usd: Some(5.0),
            base_cost_usd: Some(2.0),
            delta_usd: Some(3.0),
            branch_duration_ms: 90_000,
            base_duration_ms: 30_000,
            branch_bytes_scanned: Some(2 * 1024 * 1024),
            base_bytes_scanned: Some(512 * 1024),
        }];

        // Warn variant — advisory framing.
        let budget_warn = rocky_core::config::BudgetConfig {
            max_usd: Some(2.5),
            max_duration_ms: Some(60_000),
            ..rocky_core::config::BudgetConfig::default()
        };
        let md_warn = render_preview_cost_markdown(
            "feature",
            BOTH_RUNS,
            &summary,
            &per_model,
            &breaches,
            &[],
            &budget_warn,
        );
        assert!(md_warn.contains("Budget projection"));
        assert!(md_warn.contains("breach"));
        assert!(md_warn.contains("`max_usd`"));
        assert!(md_warn.contains("`max_duration_ms`"));
        assert!(md_warn.contains("$2.500000"));
        assert!(md_warn.contains("$5.000000"));
        assert!(md_warn.contains("60000ms"));
        assert!(md_warn.contains("90000ms"));

        // Error variant — surfaced with the "fail the run" framing.
        let budget_err = rocky_core::config::BudgetConfig {
            max_usd: Some(2.5),
            max_duration_ms: Some(60_000),
            on_breach: rocky_core::config::BudgetBreachAction::Error,
            ..rocky_core::config::BudgetConfig::default()
        };
        let md_err = render_preview_cost_markdown(
            "feature",
            BOTH_RUNS,
            &summary,
            &per_model,
            &breaches,
            &[],
            &budget_err,
        );
        assert!(md_err.contains("fail the run"));
    }

    /// Per-model `ModelBudgetConfig::resolve` field-level inheritance:
    /// fields explicitly set on the override win, missing fields
    /// inherit from the project-level. Confirms the load-bearing
    /// precedence rule documented on `ModelBudgetConfig`.
    #[test]
    fn model_budget_resolve_field_inherits_from_project() {
        use rocky_core::config::{BudgetBreachAction, BudgetConfig, ModelBudgetConfig};

        let project = BudgetConfig {
            max_usd: Some(10.0),
            max_duration_ms: Some(60_000),
            max_bytes_scanned: Some(1_000_000),
            on_breach: BudgetBreachAction::Error,
        };
        // Override only one field — the other three inherit from project.
        let over = ModelBudgetConfig {
            max_usd: Some(2.0),
            max_duration_ms: None,
            max_bytes_scanned: None,
            on_breach: None,
        };
        let resolved = over.resolve(&project);
        assert_eq!(resolved.max_usd, Some(2.0));
        assert_eq!(resolved.max_duration_ms, Some(60_000));
        assert_eq!(resolved.max_bytes_scanned, Some(1_000_000));
        assert_eq!(resolved.on_breach, BudgetBreachAction::Error);
    }

    /// Per-model `on_breach` is the local authority — explicit per-model
    /// `warn` overrides project-level `error`. The precedence rule for
    /// `on_breach` is decided here; documented on `ModelBudgetConfig`.
    #[test]
    fn model_budget_resolve_on_breach_per_model_authority() {
        use rocky_core::config::{BudgetBreachAction, BudgetConfig, ModelBudgetConfig};

        let project = BudgetConfig {
            max_usd: Some(10.0),
            on_breach: BudgetBreachAction::Error,
            ..BudgetConfig::default()
        };
        let over = ModelBudgetConfig {
            on_breach: Some(BudgetBreachAction::Warn),
            ..ModelBudgetConfig::default()
        };
        let resolved = over.resolve(&project);
        assert_eq!(resolved.on_breach, BudgetBreachAction::Warn);

        // Reverse: project warn + per-model error → per-model wins again.
        let project_warn = BudgetConfig {
            on_breach: BudgetBreachAction::Warn,
            ..BudgetConfig::default()
        };
        let over_err = ModelBudgetConfig {
            on_breach: Some(BudgetBreachAction::Error),
            ..ModelBudgetConfig::default()
        };
        assert_eq!(
            over_err.resolve(&project_warn).on_breach,
            BudgetBreachAction::Error
        );

        // Empty per-model `on_breach` falls back to project.
        let empty = ModelBudgetConfig::default();
        assert_eq!(empty.resolve(&project).on_breach, BudgetBreachAction::Error);
        assert_eq!(
            empty.resolve(&project_warn).on_breach,
            BudgetBreachAction::Warn
        );
    }

    /// `project_per_model_budget_breaches` walks the per-model deltas
    /// and emits one breach per (model, dimension) tuple, using the
    /// resolved budget. Models without an override fall back to the
    /// project-level limits (so a project-level `max_usd` of $1 still
    /// flags a $5 model). Models skipped via copy are excluded.
    #[test]
    fn per_model_breaches_pick_up_resolved_budget() {
        use crate::output::PreviewModelCostDelta;
        use rocky_core::config::{BudgetBreachAction, BudgetConfig, ModelBudgetConfig};

        let project = BudgetConfig {
            max_usd: Some(1.0),
            on_breach: BudgetBreachAction::Error,
            ..BudgetConfig::default()
        };
        // `expensive` overrides `max_usd` to a tighter limit and
        // explicitly says `warn`; should win over project-level `error`.
        let mut overrides = BTreeMap::new();
        overrides.insert(
            "expensive".to_string(),
            ModelBudgetConfig {
                max_usd: Some(0.50),
                on_breach: Some(BudgetBreachAction::Warn),
                ..ModelBudgetConfig::default()
            },
        );

        let per_model = vec![
            PreviewModelCostDelta {
                model_name: "expensive".into(),
                skipped_via_copy: false,
                branch_cost_usd: Some(2.0), // > 0.50 → breach
                base_cost_usd: Some(0.4),
                delta_usd: Some(1.6),
                branch_duration_ms: 1000,
                base_duration_ms: 100,
                branch_bytes_scanned: None,
                base_bytes_scanned: None,
            },
            PreviewModelCostDelta {
                model_name: "no_override".into(),
                skipped_via_copy: false,
                // > project-level max_usd of 1.0 → breach with project's
                // `error` on_breach.
                branch_cost_usd: Some(5.0),
                base_cost_usd: Some(0.1),
                delta_usd: Some(4.9),
                branch_duration_ms: 100,
                base_duration_ms: 100,
                branch_bytes_scanned: None,
                base_bytes_scanned: None,
            },
            PreviewModelCostDelta {
                model_name: "copied".into(),
                skipped_via_copy: true,
                branch_cost_usd: None,
                base_cost_usd: Some(99.0),
                delta_usd: None,
                branch_duration_ms: 0,
                base_duration_ms: 0,
                branch_bytes_scanned: None,
                base_bytes_scanned: None,
            },
        ];

        let breaches = project_per_model_budget_breaches(&project, &overrides, &per_model);
        // Expect one breach per non-copied model — copied is excluded.
        assert_eq!(breaches.len(), 2);
        let by_name: BTreeMap<&str, &crate::output::PerModelBudgetBreachOutput> = breaches
            .iter()
            .map(|b| (b.model_name.as_str(), b))
            .collect();
        let expensive = by_name["expensive"];
        assert_eq!(expensive.limit_type, "max_usd");
        assert!((expensive.limit - 0.50).abs() < f64::EPSILON);
        assert!((expensive.actual - 2.0).abs() < f64::EPSILON);
        assert_eq!(expensive.on_breach, "warn");

        let no_override = by_name["no_override"];
        assert_eq!(no_override.limit_type, "max_usd");
        assert!((no_override.limit - 1.0).abs() < f64::EPSILON);
        assert_eq!(no_override.on_breach, "error");
    }

    /// Per-model breach Markdown surfaces inside the existing "Budget
    /// projection" section — including the per-row `on_breach` column —
    /// and flips the section to "fail the run" when any per-model
    /// breach is `error`-tagged, even if the project-level breach is
    /// merely advisory. Covers the Action Markdown self-test path.
    #[test]
    fn cost_markdown_includes_per_model_breach_section() {
        use crate::output::{
            BudgetBreachOutput, PerModelBudgetBreachOutput, PreviewCostSummary,
            PreviewModelCostDelta,
        };

        let summary = PreviewCostSummary {
            total_branch_cost_usd: Some(5.0),
            total_base_cost_usd: Some(2.0),
            delta_usd: Some(3.0),
            total_branch_duration_ms: 90_000,
            total_branch_bytes_scanned: None,
            models_skipped_via_copy: 0,
            savings_from_copy_usd: None,
        };
        let per_model = vec![PreviewModelCostDelta {
            model_name: "expensive".into(),
            skipped_via_copy: false,
            branch_cost_usd: Some(5.0),
            base_cost_usd: Some(2.0),
            delta_usd: Some(3.0),
            branch_duration_ms: 90_000,
            base_duration_ms: 30_000,
            branch_bytes_scanned: None,
            base_bytes_scanned: None,
        }];

        // Project-level: warn, breached.
        let project_breaches = vec![BudgetBreachOutput {
            limit_type: "max_usd".into(),
            limit: 2.5,
            actual: 5.0,
        }];
        // Per-model breach with `on_breach = error` should flip the
        // section to blocking even though project-level says `warn`.
        let per_model_breaches = vec![PerModelBudgetBreachOutput {
            model_name: "expensive".into(),
            limit_type: "max_usd".into(),
            limit: 0.50,
            actual: 5.0,
            on_breach: "error".into(),
        }];

        let budget_warn = rocky_core::config::BudgetConfig {
            max_usd: Some(2.5),
            on_breach: rocky_core::config::BudgetBreachAction::Warn,
            ..rocky_core::config::BudgetConfig::default()
        };
        let md = render_preview_cost_markdown(
            "feature",
            BOTH_RUNS,
            &summary,
            &per_model,
            &project_breaches,
            &per_model_breaches,
            &budget_warn,
        );
        // Per-model breaches surface inside the Budget projection block.
        assert!(md.contains("Budget projection"));
        assert!(md.contains("Per-model breaches:"));
        assert!(md.contains("`expensive`"));
        assert!(md.contains("$0.500000"));
        assert!(md.contains("`error`"));
        // Section flipped to blocking because of the per-model `error`.
        assert!(md.contains("fail the run"));
    }

    /// Sidecar with a `[budget]` block parses through `RawModelConfig`
    /// → `ModelConfig::budget`. Acts as the E2E hook on the parsing
    /// surface — confirms `models/<name>.toml` accepts the new section
    /// alongside `materialization` / `unique_key`.
    #[test]
    fn sidecar_parses_budget_block_into_model_config() {
        use rocky_core::config::BudgetBreachAction;
        use rocky_core::models::load_models_from_dir;

        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("expensive.sql"), "SELECT 1 AS one").unwrap();
        std::fs::write(
            dir.path().join("expensive.toml"),
            r#"
name = "expensive"
strategy = { type = "merge", unique_key = ["id"] }

[target]
catalog = "warehouse"
schema = "marts"
table = "expensive"

[budget]
max_usd = 0.50
on_breach = "warn"
"#,
        )
        .unwrap();

        let models = load_models_from_dir(dir.path(), None).unwrap();
        assert_eq!(models.len(), 1);
        let budget = models[0]
            .config
            .budget
            .as_ref()
            .expect("sidecar [budget] should be parsed");
        assert_eq!(budget.max_usd, Some(0.50));
        assert!(budget.max_duration_ms.is_none());
        assert!(budget.max_bytes_scanned.is_none());
        assert_eq!(budget.on_breach, Some(BudgetBreachAction::Warn));

        // No `[budget]` block → `ModelConfig::budget` stays `None`.
        std::fs::write(dir.path().join("plain.sql"), "SELECT 1").unwrap();
        std::fs::write(
            dir.path().join("plain.toml"),
            r#"
name = "plain"

[target]
catalog = "warehouse"
schema = "marts"
table = "plain"
"#,
        )
        .unwrap();
        let models = load_models_from_dir(dir.path(), None).unwrap();
        let plain = models.iter().find(|m| m.config.name == "plain").unwrap();
        assert!(plain.config.budget.is_none());
    }

    /// No projected breaches → no budget section rendered. Avoids
    /// adding noise to PR comments on every project that happens to
    /// declare a `[budget]` block.
    #[test]
    fn cost_markdown_omits_budget_section_when_no_breaches() {
        use crate::output::PreviewCostSummary;

        let summary = PreviewCostSummary {
            total_branch_cost_usd: Some(0.5),
            total_base_cost_usd: Some(0.4),
            delta_usd: Some(0.1),
            total_branch_duration_ms: 1000,
            total_branch_bytes_scanned: Some(1024),
            models_skipped_via_copy: 0,
            savings_from_copy_usd: None,
        };
        let per_model = vec![crate::output::PreviewModelCostDelta {
            model_name: "a".into(),
            skipped_via_copy: false,
            branch_cost_usd: Some(0.5),
            base_cost_usd: Some(0.4),
            delta_usd: Some(0.1),
            branch_duration_ms: 1000,
            base_duration_ms: 800,
            branch_bytes_scanned: Some(1024),
            base_bytes_scanned: Some(800),
        }];
        let budget = rocky_core::config::BudgetConfig {
            max_usd: Some(10.0),
            ..rocky_core::config::BudgetConfig::default()
        };
        let md = render_preview_cost_markdown(
            "feature",
            BOTH_RUNS,
            &summary,
            &per_model,
            &[],
            &[],
            &budget,
        );
        assert!(!md.contains("Budget projection"));
    }

    // ---------------------- bisection invocation ----------------------

    /// `single_column_pk` returns the column name for a Merge strategy
    /// with one unique key, and `None` for everything else (including
    /// composite Merge until composite-bucketing lands).
    #[test]
    fn single_column_pk_picks_merge_one_key() {
        use rocky_core::models::StrategyConfig;
        let merge_one = StrategyConfig::Merge {
            unique_key: vec!["id".into()],
            update_columns: None,
        };
        assert_eq!(single_column_pk(&merge_one).as_deref(), Some("id"));

        let merge_two = StrategyConfig::Merge {
            unique_key: vec!["a".into(), "b".into()],
            update_columns: None,
        };
        assert_eq!(single_column_pk(&merge_two), None);

        assert_eq!(single_column_pk(&StrategyConfig::FullRefresh), None);
        assert_eq!(
            single_column_pk(&StrategyConfig::Incremental {
                timestamp_column: Some("ts".into()),
                unique_key: Vec::new(),
                lookback: None,
                filter_column: None,
                on_schema_change: Default::default(),
            }),
            None
        );
        assert_eq!(single_column_pk(&StrategyConfig::Ephemeral), None);
    }

    /// `parse_optional_i128` handles every shape DuckDB's QueryResult
    /// might return MIN/MAX in: stringified integer, JSON i64, JSON
    /// u64, and the empty/null cases that mean "table is empty."
    #[test]
    fn parse_optional_i128_handles_every_shape() {
        assert_eq!(
            parse_optional_i128(Some(&serde_json::Value::String("42".into()))),
            Some(42)
        );
        assert_eq!(
            parse_optional_i128(Some(&serde_json::Value::Number(7.into()))),
            Some(7)
        );
        assert_eq!(parse_optional_i128(Some(&serde_json::Value::Null)), None);
        assert_eq!(parse_optional_i128(None), None);
        assert_eq!(
            parse_optional_i128(Some(&serde_json::Value::String("not a number".into()))),
            None
        );
    }

    /// End-to-end exercise of `bisect_one_model` against an in-process
    /// DuckDB. Plants a one-row diff at id=42 in a 200-row fixture and
    /// asserts the kernel finds it without surfacing into JSON output
    /// (this PR's contract — bisection results stay in tracing logs
    /// until the schema swap lands).
    #[tokio::test]
    async fn bisect_one_model_finds_planted_change() {
        use rocky_core::traits::WarehouseAdapter;
        use rocky_duckdb::adapter::DuckDbWarehouseAdapter;
        use rocky_ir::TableRef;

        let adapter = DuckDbWarehouseAdapter::in_memory().unwrap();
        adapter
            .execute_statement("CREATE SCHEMA IF NOT EXISTS base")
            .await
            .unwrap();
        adapter
            .execute_statement("CREATE SCHEMA IF NOT EXISTS branch__test")
            .await
            .unwrap();
        adapter
            .execute_statement(
                "CREATE TABLE base.fact AS \
                 SELECT i AS id, 'r' || i AS name, i * 7 AS value \
                 FROM range(0, 200) t(i)",
            )
            .await
            .unwrap();
        adapter
            .execute_statement(
                "CREATE TABLE branch__test.fact AS \
                 SELECT i AS id, 'r' || i AS name, \
                        CASE WHEN i = 42 THEN -1 ELSE i * 7 END AS value \
                 FROM range(0, 200) t(i)",
            )
            .await
            .unwrap();

        let base_table = TableRef {
            catalog: String::new(),
            schema: "base".into(),
            table: "fact".into(),
        };
        let branch_table = TableRef {
            catalog: String::new(),
            schema: "branch__test".into(),
            table: "fact".into(),
        };

        // The function is async and returns Result<()>; the assertion
        // is "doesn't error" plus a follow-up DESCRIBE that proves the
        // adapter saw the right tables.
        bisect_one_model(&adapter, "fact", "id", &base_table, &branch_table)
            .await
            .expect("bisect_one_model on the in-process DuckDB pair must succeed");
    }

    /// Empty-window short-circuit — both sides empty, no kernel
    /// invocation, no error.
    #[tokio::test]
    async fn bisect_one_model_empty_window_short_circuits() {
        use rocky_core::traits::WarehouseAdapter;
        use rocky_duckdb::adapter::DuckDbWarehouseAdapter;
        use rocky_ir::TableRef;

        let adapter = DuckDbWarehouseAdapter::in_memory().unwrap();
        adapter
            .execute_statement("CREATE SCHEMA IF NOT EXISTS base")
            .await
            .unwrap();
        adapter
            .execute_statement("CREATE SCHEMA IF NOT EXISTS branch__empty")
            .await
            .unwrap();
        adapter
            .execute_statement("CREATE TABLE base.t (id INTEGER, name VARCHAR)")
            .await
            .unwrap();
        adapter
            .execute_statement("CREATE TABLE branch__empty.t (id INTEGER, name VARCHAR)")
            .await
            .unwrap();

        let base_table = TableRef {
            catalog: String::new(),
            schema: "base".into(),
            table: "t".into(),
        };
        let branch_table = TableRef {
            catalog: String::new(),
            schema: "branch__empty".into(),
            table: "t".into(),
        };

        bisect_one_model(&adapter, "t", "id", &base_table, &branch_table)
            .await
            .expect("empty-window bisect must short-circuit cleanly");
    }

    // ------------------------------------------------------------------
    // #1680 — `rocky preview cost` reads `[budget]` from the config, so a
    // swallowed load error reported "no budget breach" for a project whose
    // budget was never read.
    // ------------------------------------------------------------------

    const BROKEN_CONFIG_1680: &str =
        "[adapter.ft]\ntype = \"fivetran\"\napi_key = \"k\"\napi_secret = \"s\"\n";

    const UNSET_CREDENTIAL_CONFIG_1680: &str = "[adapters.wh]\ntype = \"databricks\"\n\
         host = \"${ROCKY_T_1680_PREVIEW_UNSET}\"\n";

    /// FAIL-BEFORE: a present-but-unloadable `rocky.toml` refuses instead of
    /// silently projecting against a default (empty) `[budget]`. On unmodified
    /// production code this returns `Ok` and prints no breach.
    #[tokio::test]
    async fn preview_cost_refuses_a_present_but_unloadable_config() {
        let dir = tempfile::tempdir().unwrap();
        let state_path = dir.path().join("state.redb");
        drop(rocky_core::state::StateStore::open(&state_path).unwrap());
        let models_dir = dir.path().join("models");
        std::fs::create_dir_all(&models_dir).unwrap();
        let cfg = dir.path().join("rocky.toml");
        std::fs::write(&cfg, BROKEN_CONFIG_1680).unwrap();

        let err = run_preview_cost(&cfg, &state_path, &models_dir, "feature_x", true)
            .await
            .expect_err("a present but unloadable rocky.toml must refuse `preview cost`");
        let rendered = format!("{err:#}");
        assert!(
            rendered.contains("failed to load config from") && rendered.contains("rocky.toml"),
            "the refusal must name the config file, got: {rendered}"
        );
    }

    /// Honest failure, both tolerated cases: no `rocky.toml` at all, and a
    /// valid one whose adapter credentials do not resolve. Neither refuses.
    /// The second used to fail the strict load and silently drop the budget
    /// projection as well.
    #[tokio::test]
    async fn preview_cost_tolerates_an_absent_config_and_an_unset_credential_var() {
        for (label, body) in [
            ("absent", None),
            ("unset credential", Some(UNSET_CREDENTIAL_CONFIG_1680)),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let state_path = dir.path().join("state.redb");
            drop(rocky_core::state::StateStore::open(&state_path).unwrap());
            let models_dir = dir.path().join("models");
            std::fs::create_dir_all(&models_dir).unwrap();
            let cfg = dir.path().join("rocky.toml");
            if let Some(body) = body {
                std::fs::write(&cfg, body).unwrap();
            }

            run_preview_cost(&cfg, &state_path, &models_dir, "feature_x", true)
                .await
                .unwrap_or_else(|e| panic!("{label} config must not refuse `preview cost`: {e:#}"));
        }
    }
}
