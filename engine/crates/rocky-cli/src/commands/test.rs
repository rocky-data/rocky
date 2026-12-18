//! `rocky test` — local model testing via DuckDB + declarative test execution.

use std::path::Path;
use std::sync::Arc;

use anyhow::{Context, Result};
use tracing::{debug, info};

use rocky_core::traits::WarehouseAdapter;

use crate::output::{
    DeclarativeTestResult, DeclarativeTestSummary, ModelTestResult, TestFailure, TestOutput,
    UnitTestSummary, print_json,
};
use crate::registry::{self, AdapterRegistry};

use super::declarative_test::{TestBatching, execute_model_tests};
use super::{ModelNotFound, ModelScope};

/// Map the engine test runner's `ModelTestResult` to the JsonSchema-derived
/// output shape. Centralized so `test_output` + `run_test` agree.
fn to_output_results(
    results: &[rocky_engine::test_runner::ModelTestResult],
) -> Vec<ModelTestResult> {
    results
        .iter()
        .map(|r| ModelTestResult {
            model: r.model.clone(),
            status: match r.status {
                rocky_engine::test_runner::ModelTestStatus::Pass => "pass".to_string(),
                rocky_engine::test_runner::ModelTestStatus::Fail => "fail".to_string(),
            },
            error: r.error.clone(),
        })
        .collect()
}

/// Build the JSON-output unit-test summary from the engine runner, or `None`
/// when the project declares no `[[test]]` blocks.
fn unit_summary(run: &rocky_engine::test_runner::UnitTestRun) -> Option<UnitTestSummary> {
    if run.results.is_empty() {
        return None;
    }
    Some(UnitTestSummary {
        total: run.total(),
        passed: run.passed(),
        failed: run.total() - run.passed(),
        results: run.results.clone(),
    })
}

/// The short table-mode marker of one unit test's dialect notice.
fn dialect_marker(dialect: &rocky_core::unit_test::UnitTestDialect) -> String {
    use rocky_core::unit_test::UnitTestDialectStatus;
    let target = match dialect.status {
        UnitTestDialectStatus::NonDuckdbTarget | UnitTestDialectStatus::MultipleTargets => {
            format!("target {}", dialect.targets.join(", "))
        }
        UnitTestDialectStatus::UnresolvedTarget => "target unresolved".to_string(),
    };
    if dialect.refused {
        format!("refused, {target}")
    } else if dialect.ran_on_duckdb {
        format!("ran on DuckDB, {target}")
    } else {
        format!("not run, {target}")
    }
}

/// The one table-mode warning line for unit tests whose model is not
/// DuckDB-only, or `None` when every unit test targets DuckDB.
pub fn dialect_warning(results: &[rocky_core::unit_test::UnitTestResult]) -> Option<String> {
    let marked: Vec<&rocky_core::unit_test::UnitTestDialect> =
        results.iter().filter_map(|r| r.dialect.as_ref()).collect();
    if marked.is_empty() {
        return None;
    }
    let mut targets: Vec<&str> = marked
        .iter()
        .flat_map(|d| d.targets.iter().map(String::as_str))
        .collect();
    targets.sort_unstable();
    targets.dedup();
    let unresolved = marked
        .iter()
        .any(|d| d.status == rocky_core::unit_test::UnitTestDialectStatus::UnresolvedTarget);
    let mut named = targets.join(", ");
    if unresolved {
        if !named.is_empty() {
            named.push_str(", ");
        }
        named.push_str("unresolved");
    }
    let ran = marked.iter().filter(|d| d.ran_on_duckdb).count();
    let refused = marked.iter().filter(|d| d.refused).count();
    if ran > 0 {
        return Some(format!(
            "warning: {ran} unit test(s) ran on DuckDB, not on their target warehouse \
             (target: {named}); SQL both accept can behave differently there. \
             --strict-dialect refuses them"
        ));
    }
    if refused > 0 {
        return Some(format!(
            "warning: --strict-dialect refused {refused} unit test(s) that would run on \
             DuckDB, not on their target warehouse (target: {named})"
        ));
    }
    // Every marked test failed before its model's SQL reached DuckDB (a
    // compile failure, a cycle, a fixture). They would still run on DuckDB.
    Some(format!(
        "warning: {} unit test(s) did not run; they would run on DuckDB, not on their \
         target warehouse (target: {named}). --strict-dialect refuses them",
        marked.len()
    ))
}

/// Side-effect-free core of `rocky test` (DuckDB-based local tests): run the
/// tests and assemble the typed [`TestOutput`] without printing.
///
/// The `run_test` wrapper calls this and prints; the in-process MCP server
/// (`rocky-mcp`) obtains the struct directly.
// Reusable typed-output core for the in-process MCP server. `run_test`
// re-runs the test runner so it can also render text.
/// Refuse a `--model` selector that names no model in the project.
///
/// Every count on [`rocky_engine::test_runner::TestResult`] is post-filter, so
/// without this an unknown name is reported as `total: 0` — byte-identical to
/// a real model that declares no tests, and exit 0 either way (#1428). Mirrors
/// the check `rocky compile --model` performs (`commands::compile`), and
/// returns the same typed [`ModelNotFound`] so the message matches `rocky run
/// --model` and the MCP layer can classify it as `model_not_found`.
fn reject_unknown_model(model_filter: Option<&str>, all_models: &[String]) -> Result<()> {
    if let Some(filter) = model_filter
        && !all_models.iter().any(|name| name == filter)
    {
        return Err(anyhow::Error::new(ModelNotFound(filter.to_string())));
    }
    Ok(())
}

pub fn test_output(
    models_dir: &Path,
    contracts_dir: Option<&Path>,
    model_filter: Option<&str>,
    config_path: &Path,
    strict_dialect: bool,
) -> Result<TestOutput> {
    let project_config = rocky_core::config::load_optional_project_config(Some(config_path))
        .with_context(|| format!("failed to load config from {}", config_path.display()))?;
    let extensions = crate::registry::duckdb_extensions_from(project_config.as_ref());
    let target_dialects = super::compile::target_dialects(project_config.as_ref(), config_path);
    let result =
        rocky_engine::test_runner::run_tests_with(rocky_engine::test_runner::TestRunInputs {
            models_dir,
            project_root: models_dir.parent().unwrap_or_else(|| Path::new(".")),
            models: rocky_engine::test_runner::TestModels::Dir,
            contracts_dir,
            model_filter,
            run_vars: &rocky_core::run_vars::RunVars::new(),
            gates: None,
            inlined_gates: None,
            strict_contracts: false,
            target_dialects: target_dialects.clone(),
            extensions: extensions.clone(),
        })?;
    reject_unknown_model(model_filter, &result.all_models)?;
    let failures: Vec<TestFailure> = result
        .failures
        .iter()
        .map(|(name, error)| TestFailure {
            name: name.clone(),
            error: error.clone(),
        })
        .collect();
    let model_results = to_output_results(&result.model_results);
    let mut output = TestOutput::new(result.total, result.passed, failures)
        .with_model_results(model_results)
        .with_diagnostics(result.diagnostics.clone());
    let unit_run = rocky_engine::test_runner::run_unit_tests(
        models_dir,
        model_filter,
        &extensions,
        &target_dialects,
        strict_dialect,
    )?;
    if let Some(summary) = unit_summary(&unit_run) {
        output = output.with_unit_tests(summary);
    }
    Ok(output)
}

/// Execute `rocky test` (DuckDB-based local tests).
pub fn run_test(
    models_dir: &Path,
    contracts_dir: Option<&Path>,
    model_filter: Option<&str>,
    output_json: bool,
    run_vars: &rocky_core::run_vars::RunVars,
) -> Result<()> {
    run_test_with_selection(
        None,
        models_dir,
        contracts_dir,
        model_filter,
        output_json,
        run_vars,
        None,
        false,
    )
}

/// Narrow a full test run to the selected models. Every model still executes
/// (a selected model's upstreams must exist in DuckDB); only the reported
/// results, failures, diagnostics, and unit tests are scoped — the same
/// contract `--model` has.
fn retain_selected(
    result: &mut rocky_engine::test_runner::TestResult,
    unit_run: &mut rocky_engine::test_runner::UnitTestRun,
    selected: &std::collections::BTreeSet<String>,
) {
    result.failures.retain(|(name, _)| selected.contains(name));
    result.model_results.retain(|r| selected.contains(&r.model));
    // A consumer record problem (E060) is about the project, not one model.
    // A scoped run keeps it in the report; `consumer_diagnostics_fail_the_run`
    // decides whether it fails the run.
    result.diagnostics.retain(|d| {
        selected.contains(&d.model) || rocky_compiler::consumers::is_consumer_diagnostic(d)
    });
    result.total = result.model_results.len();
    result.passed = result
        .model_results
        .iter()
        .filter(|r| r.status == rocky_engine::test_runner::ModelTestStatus::Pass)
        .count();
    unit_run.results.retain(|r| selected.contains(&r.model));
}

/// Whether a consumer record error (E060) fails `rocky test`.
///
/// It fails only a run that covers the whole project. A run scoped by
/// `--model`, `--select` or `--exclude` reports it in `diagnostics` and does
/// not fail on it, so a scoped run is not blocked by a file it never selected.
fn consumer_diagnostics_fail_the_run(
    diagnostics: &[rocky_compiler::diagnostic::Diagnostic],
    scoped: bool,
) -> bool {
    !scoped
        && diagnostics
            .iter()
            .any(rocky_compiler::consumers::is_consumer_diagnostic)
}

/// [`run_test`] scoped by `--select` / `--exclude`.
///
/// `config_path` is the project's `rocky.toml`. When it loads, the run
/// applies the per-model-target checks `rocky ci` applies (see
/// [`super::ci::with_project_gates`]), so `rocky test` refuses what `rocky ci`
/// refuses. `None`, or no file there, runs no such check.
///
/// Every unit test runs on DuckDB. A unit test whose model's target
/// warehouse is not DuckDB alone (another warehouse, several, or none
/// resolved) carries a `dialect` notice, and the table output warns once.
/// `strict_dialect` (`--strict-dialect`) refuses those tests instead.
#[allow(clippy::too_many_arguments)]
pub fn run_test_with_selection(
    config_path: Option<&Path>,
    models_dir: &Path,
    contracts_dir: Option<&Path>,
    model_filter: Option<&str>,
    output_json: bool,
    run_vars: &rocky_core::run_vars::RunVars,
    selection: Option<(
        &crate::selection::SelectionArgs,
        &crate::selection::StateContext<'_>,
    )>,
    strict_dialect: bool,
) -> Result<()> {
    let selected = match selection {
        Some((args, ctx)) if args.is_active() => Some(crate::selection::resolve_in_dir(
            args, models_dir, None, ctx,
        )?),
        _ => None,
    };
    let project_config = match config_path {
        Some(path) => rocky_core::config::load_optional_project_config(Some(path))
            .with_context(|| format!("failed to load config from {}", path.display()))?,
        None => None,
    };
    let extensions = crate::registry::duckdb_extensions_from(project_config.as_ref());
    let target_dialects = super::compile::target_dialects(
        project_config.as_ref(),
        config_path.unwrap_or_else(|| Path::new("rocky.toml")),
    );
    let mut result = super::ci::with_project_gates(
        project_config.as_ref(),
        config_path.unwrap_or_else(|| Path::new("rocky.toml")),
        |gates, inlined_gates| {
            rocky_engine::test_runner::run_tests_with(rocky_engine::test_runner::TestRunInputs {
                models_dir,
                project_root: models_dir.parent().unwrap_or_else(|| Path::new(".")),
                models: rocky_engine::test_runner::TestModels::Dir,
                contracts_dir,
                model_filter,
                run_vars,
                gates,
                inlined_gates,
                strict_contracts: project_config
                    .as_ref()
                    .is_some_and(|config| config.contracts.strict),
                target_dialects: target_dialects.clone(),
                extensions: extensions.clone(),
            })
        },
    )?;
    // `run_test` deliberately re-runs the engine rather than calling
    // `test_output` (see that function's note), so the check has to be made
    // here too — this is the path the CLI actually takes.
    reject_unknown_model(model_filter, &result.all_models)?;
    let mut unit_run = rocky_engine::test_runner::run_unit_tests(
        models_dir,
        model_filter,
        &extensions,
        &target_dialects,
        strict_dialect,
    )?;
    if let Some(set) = &selected {
        retain_selected(&mut result, &mut unit_run, set);
    }
    let unit_failed = unit_run.total() - unit_run.passed();

    if output_json {
        let failures: Vec<TestFailure> = result
            .failures
            .iter()
            .map(|(name, error)| TestFailure {
                name: name.clone(),
                error: error.clone(),
            })
            .collect();
        let model_results = to_output_results(&result.model_results);
        let mut output = TestOutput::new(result.total, result.passed, failures)
            .with_model_results(model_results)
            .with_diagnostics(result.diagnostics.clone());
        if let Some(summary) = unit_summary(&unit_run) {
            output = output.with_unit_tests(summary);
        }
        print_json(&output)?;
    } else {
        let scope = match model_filter {
            Some(m) => format!(" (model={m})"),
            None => String::new(),
        };
        println!("Testing {} models{scope}...", result.total);
        println!();

        for d in &result.diagnostics {
            if d.is_error() {
                println!("  \u{2717} {} — {}", d.model, d.message);
            }
        }

        if result.failures.is_empty()
            && !result
                .diagnostics
                .iter()
                .any(rocky_compiler::diagnostic::Diagnostic::is_error)
        {
            println!("  All {} models passed", result.passed);
        } else {
            for (name, err) in &result.failures {
                println!("  \u{2717} {name} — {err}");
            }
        }

        println!();
        println!(
            "  Result: {} passed, {} failed",
            result.passed,
            result.failures.len()
        );

        if unit_run.total() > 0 {
            println!();
            println!(
                "  Unit tests: {} passed, {unit_failed} failed",
                unit_run.passed()
            );
            if let Some(warning) = dialect_warning(&unit_run.results) {
                println!("  {warning}");
            }
            for r in &unit_run.results {
                let marker = r.dialect.as_ref().map(dialect_marker);
                if !r.passed {
                    let suffix = marker.map(|m| format!(" [{m}]")).unwrap_or_default();
                    println!(
                        "  \u{2717} {}::{} — {}{suffix}",
                        r.model,
                        r.test,
                        r.error.as_deref().unwrap_or("output mismatch")
                    );
                } else if let Some(marker) = marker {
                    // A pass that ran on another dialect than its target is
                    // listed too, so every result states where it ran.
                    println!("  \u{2713} {}::{} [{marker}]", r.model, r.test);
                }
            }
        }
    }

    if !result.failures.is_empty() || unit_failed > 0 {
        anyhow::bail!("test failures detected");
    }
    // A consumer record error (E060) is reported as a diagnostic, after the
    // model tests have run. It fails a whole-project run only.
    if consumer_diagnostics_fail_the_run(
        &result.diagnostics,
        model_filter.is_some() || selected.is_some(),
    ) {
        anyhow::bail!("consumer record errors detected (E060)");
    }

    Ok(())
}

// ---------------------------------------------------------------------------
// Declarative test runner (`rocky test --declarative`)
// ---------------------------------------------------------------------------

/// Load every `.sql` and `.rocky` model beneath the models directory.
fn load_all_models(
    models_dir: &Path,
    project_freshness: Option<&rocky_core::config::ProjectFreshnessConfig>,
) -> Result<Vec<rocky_core::models::Model>> {
    let mut all = crate::models_loader::load_project_models(models_dir, project_freshness)?;
    all.sort_unstable_by(|a, b| a.config.name.cmp(&b.config.name));
    Ok(all)
}

/// How many declarative tests [`run_declarative_tests`] would execute for
/// `model` — the number a caller may report as deferred when the target is
/// not materialised yet.
///
/// Counts the model loader's EXPANDED `ModelConfig.tests` vector, which is
/// the exact vector the runner iterates. That matters: the loader appends
/// every `[[use_test]]` reference to `tests` after resolving it against
/// `test_definitions.toml`, and the runner cannot tell an expanded
/// reference from an inline test. Counting the sidecar's raw `[[tests]]`
/// array instead would undercount by exactly the `[[use_test]]`
/// references — and the sidecar merge preserves those, because the product
/// lowering owns only `tests`.
///
/// Goes through [`load_all_models`], the same loader the runner uses, so
/// the counted set is the executed set by construction rather than by a
/// re-derivation that has to be kept in step by hand.
///
/// An unknown model is an error, never a zero: a caller must be able to
/// tell "no checks" from "no answer".
pub fn declarative_test_count(models_dir: &Path, model: &str) -> Result<usize> {
    // No project `[freshness]`: this entry point takes a models directory and
    // loads no `RockyConfig`, and the count reads only `tests`.
    let all_models = load_all_models(models_dir, None)?;
    let found = all_models
        .iter()
        .find(|loaded| loaded.config.name == model)
        .ok_or_else(|| anyhow::Error::new(ModelNotFound(model.to_string())))?;
    Ok(found.config.tests.len())
}

/// Exactly what a check-set digest covers: everything
/// [`execute_declarative`] reads out of a loaded model, and nothing else.
///
/// That loop reads two fields and no others — `tests` (WHAT runs) and
/// `target` (the `catalog.schema.table` the generated SQL names, i.e.
/// WHERE it runs). Digesting `tests` alone left a hole: a sidecar
/// rewrite that touched only `[target]` produced the same digest and a
/// different table, so the comparison went green while the approved
/// query ran somewhere else.
///
/// The rule for adding a field here is the loop above: digest it when
/// execution reads it. `ModelConfig.adapter` is deliberately absent —
/// the declarative path ignores the per-model override and runs every
/// check through the pipeline's adapter, so hashing it would raise
/// custody holds over a value that cannot change what happens.
///
/// **Adding or removing a field here MUST bump
/// [`CHECK_SET_DIGEST_SCHEME`].** That rule is the whole reason the
/// scheme tag exists — see its docs.
#[cfg(feature = "duckdb")]
#[derive(serde::Serialize)]
struct CheckSetPreimage<'a> {
    /// The expanded `[[tests]]` vector the runner iterates.
    tests: &'a [rocky_core::tests::TestDecl],
    /// The table those checks are generated against.
    target: &'a rocky_core::models::TargetConfig,
}

/// The preimage scheme every [`check_set_digest`] result declares, as a
/// prefix on the digest string.
///
/// **Outside the hash, on purpose.** A version folded INTO the preimage
/// changes the hash and nothing else: the result is still a bare
/// `sha256:<hex>`, indistinguishable from one taken under any other
/// scheme, so a reader holding a persisted digest cannot tell "the
/// checks changed" from "this binary hashes different things now". The
/// tag has to be readable without the preimage, so it is a prefix.
///
/// What it prevents. A persisted `checks_digest` is compared at
/// post-apply observation against a digest recomputed HERE, and a
/// mismatch is reported as a custody divergence whose printed remedy is
/// "restore the file you changed". Change the preimage — which the
/// comment on [`CheckSetPreimage`] positively invites, and which this
/// work package already did once by folding `target` in — and every
/// generation pinned by the previous build mismatches on an untouched
/// directory. It lands at `applied`, where `rocky product approve` is
/// refused, and no restore can change a hash algorithm. That is an
/// unrecoverable hold, produced by an upgrade rather than by anything
/// an operator did.
///
/// With the tag, a mismatched SCHEME is a different fact from a
/// mismatched DIGEST, and the loop can say so and route it to a remedy
/// that works (`UnevaluableCause::CheckSchemeChanged` — a `blocked`
/// whose `--retry` starts a fresh generation that re-pins at its own
/// verify).
///
/// So: bump this whenever [`CheckSetPreimage`] changes shape. Old
/// values are never re-derived — there is deliberately no scheme-1
/// compatibility path, because a second live preimage is a second thing
/// to keep correct, and the whole point is that the OLD generation
/// cannot be certified by a binary that no longer computes its digest.
#[cfg(feature = "duckdb")]
pub const CHECK_SET_DIGEST_SCHEME: &str = "checks/1";

/// Whether `digest` was produced by the scheme this binary computes.
///
/// An untagged value (anything a build before the tag existed wrote) is
/// NOT current, and neither is a future tag. Both mean the same thing to
/// the observation gate: the comparison is unavailable, which is not the
/// same as the comparison failing.
#[cfg(feature = "duckdb")]
#[must_use]
pub fn check_set_digest_scheme_is_current(digest: &str) -> bool {
    match digest.split_once(':') {
        Some((scheme, _)) => scheme == CHECK_SET_DIGEST_SCHEME,
        None => false,
    }
}

/// THE ONE PLACE a check-set digest is computed.
///
/// Both sides of the custody comparison come through here — the
/// verify-time [`declarative_check_digest`] and the observation-time
/// [`LoadedCheckSet::bind`]. Two preimages that drifted apart would
/// mismatch on an untouched directory, and that reads as a legitimate
/// custody divergence: a hold nobody can diagnose and no restore can
/// clear. One function, so they cannot drift.
///
/// Hashes what the loader actually produces — `ModelConfig.tests` after
/// every `[[use_test]]` reference has been resolved — rather than the
/// files it produced them from. That distinction is the whole point: a
/// sidecar's `[[use_test]]` entry carries only a name and a binding, and
/// the check's TYPE and SQL come from `models/test_definitions.toml`,
/// which is not a lowering artifact and is not hashed anywhere. Hashing
/// the source files therefore misses an edit to a shared definition,
/// while hashing the expansion cannot — and cannot be bypassed by a
/// future layer of indirection either, because any expansion has to land
/// in this same vector before it can run.
///
/// Deterministic: the vector is file order (inline tests, then resolved
/// references in reference order), `TestDecl` and `TargetConfig`
/// serialize their fields in declaration order, and no field is a map or
/// set. Pinned by `the_check_digest_is_stable_across_loads`.
///
/// An unknown model is an error, never a digest over an empty set — the
/// same rule [`declarative_test_count`] follows, for the same reason.
///
/// The result is SCHEME-TAGGED (`checks/1:sha256:…`). The tag is added
/// here rather than inside `content_digest`, which is the shared spec /
/// manifest hash — changing that function's output format would change
/// every spec digest in the product plane too.
#[cfg(feature = "duckdb")]
fn check_set_digest(models: &[rocky_core::models::Model], model: &str) -> Result<String> {
    let found = models
        .iter()
        .find(|loaded| loaded.config.name == model)
        .ok_or_else(|| anyhow::Error::new(ModelNotFound(model.to_string())))?;
    let bytes = serde_json::to_vec(&CheckSetPreimage {
        tests: &found.config.tests,
        target: &found.config.target,
    })
    .context("failed to serialize the expanded check set")?;
    let hash = rocky_core::product::manifest::content_digest(&bytes);
    Ok(format!("{CHECK_SET_DIGEST_SCHEME}:{hash}"))
}

/// A digest over the EXPANDED check set a model would execute.
///
/// Digests one load and drops it. That is right where nothing is about
/// to execute — the verify bundle pins a value for a later comparison.
/// A caller that will RUN the checks must use [`LoadedCheckSet`]
/// instead, which keeps the digested snapshot and executes that same
/// one.
///
/// Resolves NO warehouse adapter, on purpose. This is the verify-time
/// side: it only needs a value to pin. Making it read `rocky.toml` would
/// turn an unloadable config at verify into an absent digest, and an
/// absent digest dooms the whole generation at observation — a config
/// problem punished as a custody failure.
#[cfg(feature = "duckdb")]
pub fn declarative_check_digest(models_dir: &Path, model: &str) -> Result<String> {
    // `None` = declared-only freshness. Safe here because the digest hashes
    // `tests` and `target` only, and project-freshness inheritance writes
    // `freshness` alone (pinned by
    // `the_check_digest_ignores_the_project_freshness_block`). Reading the
    // project block would need `rocky.toml`, which this side must not open.
    check_set_digest(&load_all_models(models_dir, None)?, model)
}

/// How many declared checks there are, and the digest of the set they form —
/// derived from **one** load.
///
/// [`declarative_test_count`] and [`declarative_check_digest`] each load the
/// models directory themselves. Called separately, they are two reads at two
/// times, and an edit landing between them makes the number reported describe
/// a different set than the one pinned: "1 check deferred" alongside a digest
/// taken over zero checks, both internally consistent, the digest comparison
/// green because it was taken after the edit (#1804).
///
/// The digest still covers approved → executed. This covers reported →
/// pinned, which nothing did. An edit BEFORE the snapshot is caught by the
/// existing comparison at observation; an edit between the two derivations is
/// now impossible by construction, because there is only one.
///
/// Both entry points above stay: they have callers that need one answer and
/// should not pay for the other.
#[cfg(feature = "duckdb")]
pub fn declarative_check_snapshot(
    models_dir: &Path,
    model: &str,
) -> Result<DeclarativeCheckSnapshot> {
    snapshot_from_loader(model, || load_all_models(models_dir, None))
}

/// [`declarative_check_snapshot`] with the load supplied.
///
/// The property this whole change is about — **one** load, not two — is the
/// ABSENCE of a second call, and no test can observe an absence directly. So
/// the load is a parameter: a test hands in a loader that answers differently
/// each time it is called, and a second call becomes visible as a count and a
/// digest that disagree. That is the defect, reproduced on demand.
#[cfg(feature = "duckdb")]
fn snapshot_from_loader(
    model: &str,
    mut load: impl FnMut() -> Result<Vec<rocky_core::models::Model>>,
) -> Result<DeclarativeCheckSnapshot> {
    let all_models = load()?;
    let found = all_models
        .iter()
        .find(|loaded| loaded.config.name == model)
        .ok_or_else(|| anyhow::Error::new(ModelNotFound(model.to_string())))?;
    let count = found.config.tests.len();
    Ok(DeclarativeCheckSnapshot {
        count,
        digest: check_set_digest(&all_models, model)?,
    })
}

/// One verify-time reading of a model's declared check set (#1804).
///
/// The two fields come from the same in-memory load, so they cannot describe
/// different sets. That is the whole point of the type — a caller holding one
/// of these is holding a count that provably belongs to the digest beside it.
#[cfg(feature = "duckdb")]
#[derive(Debug, Clone)]
pub struct DeclarativeCheckSnapshot {
    /// How many checks the runner would execute.
    pub count: usize,
    /// The digest pinning exactly that set.
    pub digest: String,
}

/// Why [`LoadedCheckSet::bind`] could not hand back a runnable handle.
///
/// Two failures, two different remedies, so they are two variants. A
/// check set that will not load is the custody gate's business — the
/// operator restores what changed. An unresolvable warehouse is not: the
/// remedy is to fix `rocky.toml` (or wait out a warehouse that is down)
/// and re-run. Collapsing them into one error would print the custody
/// remedy — "restore the file you changed … put the change in the
/// product spec" — at someone whose config has a typo.
#[cfg(feature = "duckdb")]
#[derive(Debug)]
pub enum BindFailure {
    /// The models directory would not load, or it holds no such model.
    CheckSet(anyhow::Error),
    /// The config would not load, or it names no resolvable adapter.
    Warehouse(anyhow::Error),
}

#[cfg(feature = "duckdb")]
impl std::fmt::Display for BindFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::CheckSet(err) | Self::Warehouse(err) => write!(f, "{err:#}"),
        }
    }
}

/// One loaded, digested, warehouse-BOUND check set — the snapshot that
/// is compared against the pinned digest and then executed.
///
/// This type exists because the custody gate is a
/// time-of-check/time-of-use problem. The comparison is only worth
/// making if nothing between it and the execution can change what runs
/// or where it runs. Three reads used to sit in that window, and each
/// one was a way past a matching digest:
///
/// ```text
///   digest ─── models reread ────┐
///          ├── target reread ────┼──▶ compare ──▶ EXECUTE
///          └── rocky.toml reread ┘        (a rewrite in here was invisible)
/// ```
///
///  - A second [`load_all_models`] call compared snapshot A and ran
///    snapshot B, so a rewrite of a sidecar or of
///    `models/test_definitions.toml` slipped past.
///  - `[target]` is read by the execution loop but was outside the
///    digest, so a target-only sidecar rewrite kept the digest and
///    moved the table.
///  - The warehouse adapter was resolved from `rocky.toml` AFTER the
///    comparison, so a config rewrite rerouted the approved query to a
///    different warehouse.
///
/// So the snapshot is OWNED and the warehouse is BOUND. [`Self::bind`]
/// reads the filesystem — models and config — and keeps both; the
/// target rides inside [`check_set_digest`]'s preimage; [`Self::run`]
/// CONSUMES the handle to execute it.
///
/// The property that is structural is CALLER SUBSTITUTION, and it is
/// worth stating exactly, because the obvious stronger claim is false.
/// [`Self::run`] takes no models directory, no config path, and no
/// model filter, and it consumes `self` — so no caller can hand this
/// handle a different snapshot, point it at a different warehouse, or
/// widen its scope, and doing any of those means changing this
/// signature and every caller. That is a compile error rather than a
/// review catch, and it is the whole guarantee.
///
/// It is NOT "nothing reads a file after the digest", and this must not
/// be written as if it were. `models_dir` is a field on the handle, so
/// `run` could re-open the directory without any signature changing at
/// all — only the fact that it does not, and the comment on that field,
/// stop it. And the bound adapter reads files of its own while
/// executing: Snowflake key-pair auth reads its PEM inside `get_token`,
/// which runs per request. The guarantee is about which snapshot and
/// which warehouse a caller can select, not about filesystem
/// quiescence.
///
/// The same shape is pushed one layer up: `observe_declarative_checks`
/// takes the handle and nothing else.
#[cfg(feature = "duckdb")]
pub struct LoadedCheckSet {
    /// Every model the loader produced, in loader order — kept whole so
    /// the execution core sees exactly what a plain declarative run
    /// sees (the empty-project refusal and the unknown-model refusal
    /// both read this vector).
    models: Vec<rocky_core::models::Model>,
    /// Where the snapshot was read from. Carried for the refusal
    /// message only — never re-read.
    models_dir: std::path::PathBuf,
    /// The model whose expanded checks [`Self::digest`] covers, and the
    /// only model [`Self::run`] executes.
    model: String,
    /// The digest over that model's expanded checks AND its target.
    digest: String,
    /// The warehouse those checks execute against, resolved from the
    /// config before this handle existed — but AFTER `digest`, which
    /// [`Self::bind`] computes first. The appositive that used to sit
    /// here ("and therefore its digest") had those two lines the wrong
    /// way round. Only the HANDLE orders them: both fields are set
    /// together or the constructor fails, so `digest()` is never
    /// readable while `warehouse` is still open.
    /// Held as the live adapter, not as a name: nothing later re-reads
    /// `rocky.toml` to decide where the query goes.
    warehouse: Arc<dyn WarehouseAdapter>,
    /// The routing identity of the config load that produced
    /// `warehouse` — the SAME load, never a second one.
    ///
    /// This is what makes the observation comparable to the apply. The
    /// apply refused unless the config's routing identity equalled the
    /// one its plan authorised; holding the value here lets the caller
    /// ask the same question of the config that chose THIS adapter.
    routing_identity: String,
}

#[cfg(feature = "duckdb")]
impl LoadedCheckSet {
    /// Read the project and the config once each, digest `model`'s
    /// expanded check set, and bind the warehouse it will run against.
    ///
    /// The ONLY constructor. "A handle exists" therefore means "the
    /// warehouse is already resolved", so there is no half-bound state
    /// for a later read to fill in.
    ///
    /// Check set first, warehouse second: a caller that gets
    /// [`BindFailure::CheckSet`] gets the same error
    /// [`declarative_check_digest`] would have given it for the same
    /// directory, rather than that error being masked by a config
    /// problem. (`declarative_run` orders these the other way round, and
    /// says why on its own helper — it has no digest to protect.)
    ///
    /// An unknown model is an error, never a digest over an empty set.
    pub fn bind(
        models_dir: &Path,
        model: &str,
        config_path: &Path,
        pipeline_name: Option<&str>,
    ) -> std::result::Result<Self, BindFailure> {
        // The SAME load as `declarative_check_digest`, freshness `None`
        // included, so the observation-time digest compares like for like
        // with the verify-time one. Nothing executed from this set reads
        // the freshness field, so declared-only freshness changes no check.
        let models = load_all_models(models_dir, None).map_err(BindFailure::CheckSet)?;
        let digest = check_set_digest(&models, model).map_err(BindFailure::CheckSet)?;
        let (warehouse, routing_identity, _project_freshness) =
            resolve_warehouse_adapter(config_path, pipeline_name)
                .map_err(BindFailure::Warehouse)?;
        Ok(Self {
            model: model.to_string(),
            digest,
            models,
            models_dir: models_dir.to_path_buf(),
            warehouse,
            routing_identity,
        })
    }

    /// The digest of the snapshot this handle owns.
    pub fn digest(&self) -> &str {
        &self.digest
    }

    /// The routing identity of the config that chose this handle's
    /// warehouse.
    ///
    /// Compare it against the `config_identity` the applied plan
    /// carries. Equal means the checks are about to read the warehouse
    /// the apply wrote. Unequal means they are not, and nothing else in
    /// this handle can tell you that — the check-set digest covers the
    /// checks and the target table NAME, never the connection.
    pub fn routing_identity(&self) -> &str {
        &self.routing_identity
    }

    /// Execute the checks of the snapshot this handle owns.
    ///
    /// Takes `self` by value on purpose: the handle a caller compared
    /// is the handle that runs, and it cannot be compared again
    /// afterwards against something else. Takes nothing ELSE on
    /// purpose either — see the type docs. `self.models_dir` is used
    /// only to name the directory in the empty-project refusal; it is
    /// never opened.
    pub(crate) async fn run(self) -> Result<DeclarativeRun> {
        // Never batched: this is the custody path, and its digest
        // (`check_set_digest`) pins what runs, not how it is grouped into
        // queries. One query per test keeps it exactly as approved.
        execute_declarative(
            &self.models,
            &self.models_dir,
            &self.warehouse,
            Some(&self.model),
            TestBatching::Off,
        )
        .await
    }
}

/// Model names, for [`reject_unknown_model`] — which takes `&[String]` so it
/// can serve both the declarative path (loaded `Model`s) and the compiled
/// path (`TestResult::all_models`).
fn model_names(models: &[rocky_core::models::Model]) -> Vec<String> {
    models.iter().map(|m| m.config.name.clone()).collect()
}

/// One declarative run, typed: what the loader said should run, and what
/// actually ran.
///
/// The two counts are the honesty carrier. They are derived from ONE
/// [`load_all_models`] call — so there is no second reading to drift —
/// but on two independent predicates: `declared` counts the expanded
/// `[[tests]]` of every model the selection names, while `results` is
/// produced by the execution loop. A caller can therefore tell "every
/// declared check ran and passed" from "nothing ran", which are the same
/// tally otherwise. Today the two counts always agree; the point is that
/// a future short-circuit in the execution loop shows up as a shortfall
/// instead of silently reading as health.
pub(crate) struct DeclarativeRun {
    /// Expanded `[[tests]]` the loader produced for the selected models.
    pub(crate) declared: usize,
    /// One entry per check the runner actually executed.
    pub(crate) results: Vec<DeclarativeTestResult>,
}

impl DeclarativeRun {
    /// Checks the loader declared that produced no result at all.
    pub(crate) fn unevaluated(&self) -> usize {
        self.declared.saturating_sub(self.results.len())
    }

    /// Checks that failed at `severity = "error"` — the applied output
    /// contradicting something the product declared about itself.
    pub(crate) fn failed(&self) -> usize {
        self.results
            .iter()
            .filter(|r| r.status == "fail" && r.severity == "error")
            .count()
    }

    /// Checks that failed at `severity = "warning"`: reported, never
    /// treated as a defect.
    pub(crate) fn warned(&self) -> usize {
        self.results
            .iter()
            .filter(|r| r.status == "fail" && r.severity == "warning")
            .count()
    }

    /// Checks whose execution errored — the runner could not tell
    /// whether the data is right.
    pub(crate) fn errored(&self) -> usize {
        self.results.iter().filter(|r| r.status == "error").count()
    }

    /// Checks that passed.
    pub(crate) fn passed(&self) -> usize {
        self.results.iter().filter(|r| r.status == "pass").count()
    }
}

/// Load, select, and execute the declarative checks — the typed core of
/// `rocky test --declarative`.
///
/// [`run_declarative_tests`] is this function plus reporting and the exit
/// rule, and the fulfillment loop's observation façade is this function
/// plus a verdict. Sharing it is deliberate: a second check engine that
/// drifted from the one `rocky test` runs would let the loop bless data
/// the CLI calls broken.
pub(crate) async fn declarative_run(
    config_path: &Path,
    models_dir: &Path,
    pipeline_name: Option<&str>,
    model_filter: Option<&str>,
    batching: TestBatching,
) -> Result<DeclarativeRun> {
    // 1. Load config + adapter registry.
    // The identity is for the custody comparison at observation; a plain
    // `rocky test --declarative` pins nothing and has nothing to compare.
    let (warehouse_adapter, _routing_identity, project_freshness) =
        resolve_warehouse_adapter(config_path, pipeline_name)?;

    // 2. Load all models, with the project `[freshness]` block threaded down
    // so a model that declares none of its own inherits it (#1435).
    let all_models = load_all_models(models_dir, Some(&project_freshness))?;

    execute_declarative(
        &all_models,
        models_dir,
        &warehouse_adapter,
        model_filter,
        batching,
    )
    .await
}

/// Resolve the warehouse adapter the declarative checks execute against.
///
/// Split out so [`declarative_run`] and [`LoadedCheckSet::run`] resolve
/// it identically. Config resolution stays FIRST in `declarative_run`,
/// so an unloadable config still reports itself before an empty models
/// directory does.
/// Resolve the warehouse, and the routing identity of the config that
/// chose it, from ONE load.
///
/// The identity is derived here rather than by a caller re-loading
/// `rocky.toml`, and that is the whole point of returning it. A second
/// load would identify snapshot A while the adapter came from snapshot
/// B, so a routing swap landing between the two reads would compare
/// equal and then execute against the other warehouse — the same
/// two-reads defect [`LoadedCheckSet`] exists to close for the check
/// set, in the one place it would still have been open.
///
/// It is [`super::apply::config_policy_identity`], not a narrower
/// derivation of its own: the apply gate refuses on exactly this value,
/// so re-deriving it here would let the two gates disagree about what
/// counts as a reroute, silently. Credentials are excluded by
/// construction — every one serialises as `"***"` — so a rotation does
/// not move it.
fn resolve_warehouse_adapter(
    config_path: &Path,
    pipeline_name: Option<&str>,
) -> Result<(
    Arc<dyn WarehouseAdapter>,
    String,
    rocky_core::config::ProjectFreshnessConfig,
)> {
    let rocky_cfg = rocky_core::config::load_rocky_config(config_path).context(format!(
        "failed to load config from {}",
        config_path.display()
    ))?;
    let routing_identity = super::apply::config_policy_identity(&rocky_cfg);
    let (_, pipeline) = registry::resolve_pipeline(&rocky_cfg, pipeline_name)?;
    let adapter_registry = AdapterRegistry::from_config(&rocky_cfg)?;
    let warehouse = adapter_registry.warehouse_adapter(pipeline.target_adapter())?;
    Ok((warehouse, routing_identity, rocky_cfg.freshness))
}

/// Select and execute the declarative checks of an ALREADY-LOADED
/// project snapshot.
///
/// Takes the models as a borrowed slice rather than a directory: this
/// is the seam that lets a caller digest a snapshot and execute that
/// same snapshot (see [`LoadedCheckSet`]). Nothing here touches the
/// filesystem.
async fn execute_declarative(
    all_models: &[rocky_core::models::Model],
    models_dir: &Path,
    warehouse_adapter: &Arc<dyn WarehouseAdapter>,
    model_filter: Option<&str>,
    batching: TestBatching,
) -> Result<DeclarativeRun> {
    // The loader is deliberately tolerant of a missing or empty directory
    // (`models_loader::load_project_models` returns an empty Vec, pinned by
    // its own `a_missing_directory_yields_no_models` test), so this path used
    // to report `total: 0` and exit 0 for a models dir that does not exist —
    // while `rocky test` WITHOUT `--declarative` compiles the project and
    // fails with `no models found in <dir>`. One command, two answers to the
    // same question. Refuse here so both paths agree (#1428).
    if all_models.is_empty() {
        anyhow::bail!("no models found in {}", models_dir.display());
    }
    // Checked against `all_models`, NOT the filtered set below: the filter and
    // the has-tests predicate are fused in one closure, and `tests.is_empty()`
    // short-circuits first, so a model that exists but declares no tests is
    // indistinguishable there from a name that does not exist at all. The
    // former must stay exit 0; only the latter is an error.
    reject_unknown_model(model_filter, &model_names(all_models))?;

    Ok(execute_checks(all_models, warehouse_adapter, model_filter, batching).await)
}

/// Execute the declarative checks of `models` against one warehouse, with
/// no refusal of an empty set or an unknown `--model`: the caller has made
/// those checks over the whole project already.
async fn execute_checks(
    all_models: &[rocky_core::models::Model],
    warehouse_adapter: &Arc<dyn WarehouseAdapter>,
    model_filter: Option<&str>,
    batching: TestBatching,
) -> DeclarativeRun {
    // The declared count, on the NAME predicate alone — deliberately not
    // the has-tests closure below. A model the selection names but whose
    // checks never reach the execution loop is a shortfall a caller can
    // see, not a silent zero.
    let selected = |m: &&rocky_core::models::Model| match model_filter {
        Some(filter) => m.config.name == filter,
        None => true,
    };
    let declared: usize = all_models
        .iter()
        .filter(selected)
        .map(|m| m.config.tests.len())
        .sum();

    // 3. Filter to models that have [[tests]] declared.
    let models_with_tests: Vec<_> = all_models
        .iter()
        .filter(|m| {
            if m.config.tests.is_empty() {
                return false;
            }
            if let Some(filter) = model_filter {
                m.config.name == filter
            } else {
                true
            }
        })
        .collect();

    // 4. Execute each test.
    let mut results = Vec::new();
    let mut queries = 0;
    for model in &models_with_tests {
        debug!(model = %model.config.name, tests = model.config.tests.len(), "running declarative tests");

        let run = execute_model_tests(
            &model.config.tests,
            &model.config.name,
            &model.config.target,
            warehouse_adapter.as_ref(),
            batching,
        )
        .await;
        queries += run.queries;
        results.extend(run.results);
    }
    debug!(
        tests = results.len(),
        queries,
        ?batching,
        "declarative test queries sent"
    );

    DeclarativeRun { declared, results }
}

/// `rocky test --declarative` with neither `--models` nor `--pipeline`:
/// every transformation pipeline's own models, each checked against the
/// warehouse its pipeline targets.
///
/// Returns `Ok(None)` when the project declares no transformation pipeline;
/// the caller then reads the `--models` default as before.
async fn whole_project_declarative_run(
    config_path: &Path,
    model_filter: Option<&str>,
    batching: TestBatching,
) -> Result<Option<DeclarativeRun>> {
    let rocky_cfg = rocky_core::config::load_rocky_config(config_path).context(format!(
        "failed to load config from {}",
        config_path.display()
    ))?;
    let transformation_pipelines: Vec<(&String, &rocky_core::config::PipelineConfig)> = rocky_cfg
        .pipelines
        .iter()
        .filter(|(_, pipeline)| pipeline.as_transformation().is_some())
        .collect();
    if transformation_pipelines.is_empty() {
        return Ok(None);
    }
    let loaded = crate::models_loader::load_transformation_models(config_path, &rocky_cfg)?;
    let all_models = crate::models_loader::union_by_model_name(&loaded.by_pipeline);
    if all_models.is_empty() {
        anyhow::bail!(
            "no models found in any transformation pipeline of {}",
            config_path.display()
        );
    }
    reject_unknown_model(model_filter, &model_names(&all_models))?;

    let adapter_registry = AdapterRegistry::from_config(&rocky_cfg)?;
    let mut run = DeclarativeRun {
        declared: 0,
        results: Vec::new(),
    };
    // One file can be claimed by two pipelines whose roots nest; its tests
    // run once, under the first pipeline that claims it.
    let mut seen: std::collections::HashSet<String> = std::collections::HashSet::new();
    for (name, pipeline) in transformation_pipelines {
        let Some(models) = loaded.by_pipeline.get(name) else {
            continue;
        };
        let models: Vec<rocky_core::models::Model> = models
            .iter()
            .filter(|m| seen.insert(m.config.name.clone()))
            .cloned()
            .collect();
        let has_selected_tests = models
            .iter()
            .any(|m| !m.config.tests.is_empty() && model_filter.is_none_or(|f| m.config.name == f));
        if !has_selected_tests {
            continue;
        }
        let warehouse = adapter_registry.warehouse_adapter(pipeline.target_adapter())?;
        let pipeline_run = execute_checks(&models, &warehouse, model_filter, batching).await;
        run.declared += pipeline_run.declared;
        run.results.extend(pipeline_run.results);
    }
    Ok(Some(run))
}

/// Execute `rocky test --declarative`: run `[[tests]]` from model sidecars
/// against the configured warehouse adapter.
///
/// With [`ModelScope::WholeProject`] (no `--models`) and no `--pipeline`,
/// every transformation pipeline's models run, each against its own
/// pipeline's warehouse. Otherwise the models under `models_dir` run against
/// the one pipeline `--pipeline` names (or the only one defined).
pub async fn run_declarative_tests(
    config_path: &Path,
    models_dir: &Path,
    scope: ModelScope,
    pipeline_name: Option<&str>,
    model_filter: Option<&str>,
    batching: TestBatching,
    output_json: bool,
) -> Result<()> {
    let whole_project = match (scope, pipeline_name) {
        (ModelScope::WholeProject, None) => {
            whole_project_declarative_run(config_path, model_filter, batching).await?
        }
        (ModelScope::WholeProject, Some(_)) | (ModelScope::Dir, _) => None,
    };
    let run = match whole_project {
        Some(run) => run,
        None => {
            declarative_run(
                config_path,
                models_dir,
                pipeline_name,
                model_filter,
                batching,
            )
            .await?
        }
    };
    let summary = summarize_declarative(run.results);
    let DeclarativeTestSummary {
        total,
        passed,
        failed,
        warned,
        errored,
        results,
    } = summary;

    if results.is_empty() {
        info!("no declarative tests found in models directory");
        if output_json {
            let output = TestOutput {
                declarative: Some(DeclarativeTestSummary {
                    total: 0,
                    passed: 0,
                    failed: 0,
                    warned: 0,
                    errored: 0,
                    results: vec![],
                }),
                ..TestOutput::new(0, 0, vec![])
            };
            print_json(&output)?;
        } else {
            println!("No declarative tests found.");
        }
        return Ok(());
    }

    // 6. Report.
    if output_json {
        let output = TestOutput {
            declarative: Some(DeclarativeTestSummary {
                total,
                passed,
                failed,
                warned,
                errored,
                results,
            }),
            ..TestOutput::new(0, 0, vec![])
        };
        print_json(&output)?;
    } else {
        println!("Declarative tests: {} total", total);
        println!();

        for r in &results {
            let icon = match r.status.as_str() {
                "pass" => "\u{2713}",
                "fail" if r.severity == "warning" => "\u{26A0}",
                _ => "\u{2717}",
            };
            let col = r
                .column
                .as_deref()
                .map(|c| format!(".{c}"))
                .unwrap_or_default();
            let detail = r
                .detail
                .as_deref()
                .map(|d| format!(" — {d}"))
                .unwrap_or_default();
            println!(
                "  {icon} {model}{col} [{test_type}]{detail}",
                model = r.model,
                test_type = r.test_type,
            );
        }

        println!();
        println!("  Result: {passed} passed, {failed} failed, {warned} warned, {errored} errored");
    }

    if failed > 0 || errored > 0 {
        anyhow::bail!(
            "declarative test failures: {failed} hard failure(s), {errored} execution error(s)"
        );
    }

    Ok(())
}

/// Typed declarative-check result for in-process callers, using the same
/// loader and executor as `rocky test --declarative`.
pub async fn declarative_test_output(
    config_path: &Path,
    models_dir: &Path,
    pipeline_name: Option<&str>,
    model_filter: Option<&str>,
) -> Result<DeclarativeTestSummary> {
    let run = declarative_run(
        config_path,
        models_dir,
        pipeline_name,
        model_filter,
        TestBatching::Off,
    )
    .await?;
    Ok(summarize_declarative(run.results))
}

/// Tally declarative results into the summary `rocky test --declarative`
/// reports.
fn summarize_declarative(results: Vec<DeclarativeTestResult>) -> DeclarativeTestSummary {
    DeclarativeTestSummary {
        total: results.len(),
        passed: results.iter().filter(|r| r.status == "pass").count(),
        failed: results
            .iter()
            .filter(|r| r.status == "fail" && r.severity == "error")
            .count(),
        warned: results
            .iter()
            .filter(|r| r.status == "fail" && r.severity == "warning")
            .count(),
        errored: results.iter().filter(|r| r.status == "error").count(),
        results,
    }
}

#[cfg(test)]
mod tests {
    use super::{
        CHECK_SET_DIGEST_SCHEME, check_set_digest_scheme_is_current, declarative_check_digest,
        declarative_test_count, load_all_models, whole_project_declarative_run,
    };

    /// A two-model project with a consumer record that names a model that
    /// does not exist (E060). Returns the project dir and its models dir.
    fn project_with_a_bad_consumer() -> (tempfile::TempDir, std::path::PathBuf) {
        let tmp = tempfile::tempdir().expect("tempdir");
        let models = tmp.path().join("models");
        std::fs::create_dir(&models).expect("models dir");
        for name in ["raw_orders", "good_mart"] {
            let sql = if name == "raw_orders" {
                "SELECT 1 AS id"
            } else {
                "SELECT id FROM raw_orders"
            };
            std::fs::write(models.join(format!("{name}.sql")), sql).expect("sql");
            std::fs::write(
                models.join(format!("{name}.toml")),
                format!(
                    "name = \"{name}\"\n[strategy]\ntype = \"full_refresh\"\n\
                     [target]\ncatalog = \"wh\"\nschema = \"main\"\ntable = \"{name}\"\n"
                ),
            )
            .expect("sidecar");
        }
        let consumers = tmp.path().join("consumers");
        std::fs::create_dir(&consumers).expect("consumers dir");
        std::fs::write(consumers.join("board.toml"), "depends_on = [\"nowhere\"]\n")
            .expect("consumer");
        (tmp, models)
    }

    fn run_scoped(
        models: &std::path::Path,
        model: Option<&str>,
        select: Option<&str>,
    ) -> anyhow::Result<()> {
        let args = crate::selection::SelectionArgs {
            select: select.map(|s| vec![s.to_string()]).unwrap_or_default(),
            ..Default::default()
        };
        let state = models.parent().unwrap().join("state.redb");
        let ctx = crate::selection::StateContext {
            config_path: &models.parent().unwrap().join("rocky.toml"),
            state_path: &state,
            cache_ttl_override: None,
        };
        super::run_test_with_selection(
            None,
            models,
            None,
            model,
            true,
            &rocky_core::run_vars::RunVars::new(),
            select.map(|_| (&args, &ctx)),
            false,
        )
    }

    /// A consumer record error fails a whole-project `rocky test`, and only
    /// that: `--model` and `--select` report it but do not fail on it.
    #[test]
    fn a_consumer_error_fails_only_a_whole_project_test() {
        let (_tmp, models) = project_with_a_bad_consumer();
        let err = run_scoped(&models, None, None).expect_err("whole project fails");
        assert!(err.to_string().contains("E060"), "{err:#}");
        run_scoped(&models, Some("good_mart"), None).expect("--model does not fail on E060");
        run_scoped(&models, None, Some("name:good_mart")).expect("--select does not fail on E060");
    }

    #[test]
    fn a_scoped_test_still_reports_the_consumer_error() {
        let (_tmp, models) = project_with_a_bad_consumer();
        let mut result =
            rocky_engine::test_runner::run_tests_with(rocky_engine::test_runner::TestRunInputs {
                models_dir: &models,
                project_root: models.parent().unwrap_or_else(|| std::path::Path::new(".")),
                models: rocky_engine::test_runner::TestModels::Dir,
                contracts_dir: None,
                model_filter: None,
                run_vars: &rocky_core::run_vars::RunVars::new(),
                gates: None,
                inlined_gates: None,
                strict_contracts: false,
                target_dialects: Default::default(),
                extensions: Default::default(),
            })
            .expect("run");
        let mut unit_run = rocky_engine::test_runner::run_unit_tests(
            &models,
            None,
            &rocky_duckdb::ExtensionOptions::default(),
            &Default::default(),
            false,
        )
        .expect("unit run");
        let selected = std::collections::BTreeSet::from(["good_mart".to_string()]);
        super::retain_selected(&mut result, &mut unit_run, &selected);
        assert!(
            result
                .diagnostics
                .iter()
                .any(rocky_compiler::consumers::is_consumer_diagnostic),
            "{:?}",
            result.diagnostics
        );
        assert!(super::consumer_diagnostics_fail_the_run(
            &result.diagnostics,
            false
        ));
        assert!(!super::consumer_diagnostics_fail_the_run(
            &result.diagnostics,
            true
        ));
    }

    /// A project whose `flagged` model has one passing `[[test]]`, with
    /// `rocky_toml` as its config. Returns the project dir and its models dir.
    fn unit_test_project(rocky_toml: &str) -> (tempfile::TempDir, std::path::PathBuf) {
        let tmp = tempfile::tempdir().expect("tempdir");
        let models = tmp.path().join("models");
        std::fs::create_dir(&models).expect("models dir");
        std::fs::write(models.join("orders.sql"), "SELECT 0 AS id, 0 AS amount").expect("sql");
        std::fs::write(
            models.join("orders.toml"),
            "[strategy]\ntype = \"full_refresh\"\n[target]\ncatalog = \"wh\"\nschema = \"main\"\n",
        )
        .expect("sidecar");
        std::fs::write(
            models.join("flagged.sql"),
            "SELECT id, amount FROM orders WHERE amount > 100",
        )
        .expect("sql");
        std::fs::write(
            models.join("flagged.toml"),
            "[strategy]\ntype = \"full_refresh\"\n\
             [target]\ncatalog = \"wh\"\nschema = \"main\"\n\n\
             [[test]]\nname = \"keeps_high\"\n\n\
             [[test.given]]\nref = \"orders\"\n\
             rows = [ { id = 1, amount = 150 }, { id = 2, amount = 50 } ]\n\n\
             [test.expect]\nrows = [ { id = 1, amount = 150 } ]\n",
        )
        .expect("sidecar");
        std::fs::write(tmp.path().join("rocky.toml"), rocky_toml).expect("rocky.toml");
        (tmp, models)
    }

    /// A Snowflake adapter config. It loads without credentials and nothing
    /// connects to it: unit tests run on an in-memory DuckDB.
    const SNOWFLAKE_TOML: &str = "[adapter.snow]\ntype = \"snowflake\"\naccount = \"example\"\n\
         [pipeline.trans]\ntype = \"transformation\"\nmodels = \"models/**\"\n\
         [pipeline.trans.target]\nadapter = \"snow\"\n";

    const DUCKDB_TOML: &str = "[adapter]\ntype = \"duckdb\"\n\
         [pipeline.trans]\ntype = \"transformation\"\nmodels = \"models/**\"\n\
         [pipeline.trans.target]\n";

    fn unit_results(
        tmp: &tempfile::TempDir,
        models: &std::path::Path,
    ) -> Vec<rocky_core::unit_test::UnitTestResult> {
        let output = super::test_output(models, None, None, &tmp.path().join("rocky.toml"), false)
            .expect("test output");
        output.unit_tests.expect("unit tests ran").results
    }

    /// The config's warehouse adapter decides the notice: a Snowflake
    /// project's unit test says it ran on DuckDB with target Snowflake; a
    /// DuckDB project's JSON carries no `dialect` key.
    #[test]
    fn the_config_target_marks_unit_tests_on_a_non_duckdb_project() {
        let (tmp, models) = unit_test_project(SNOWFLAKE_TOML);
        let results = unit_results(&tmp, &models);
        assert!(results[0].passed, "{results:?}");
        let dialect = results[0].dialect.as_ref().expect("marked");
        assert_eq!(dialect.targets, vec!["Snowflake".to_string()]);
        assert!(dialect.ran_on_duckdb);

        let (tmp, models) = unit_test_project(DUCKDB_TOML);
        let results = unit_results(&tmp, &models);
        assert!(results[0].passed, "{results:?}");
        let json = serde_json::to_string(&results).expect("json");
        assert!(!json.contains("\"dialect\""), "{json}");
    }

    /// A project with no `rocky.toml` is unresolved, not DuckDB. A model two
    /// pipelines load, one on DuckDB and one on Snowflake, has both targets.
    #[test]
    fn no_config_is_unresolved_and_two_targets_are_multiple() {
        use rocky_core::unit_test::UnitTestDialectStatus;
        let (tmp, models) = unit_test_project(DUCKDB_TOML);
        std::fs::remove_file(tmp.path().join("rocky.toml")).expect("remove config");
        let results = unit_results(&tmp, &models);
        let dialect = results[0].dialect.as_ref().expect("marked");
        assert_eq!(dialect.status, UnitTestDialectStatus::UnresolvedTarget);
        assert!(dialect.targets.is_empty());

        let (tmp, models) = unit_test_project(
            "[adapter.duck]\ntype = \"duckdb\"\n\
             [adapter.snow]\ntype = \"snowflake\"\naccount = \"example\"\n\
             [pipeline.local]\ntype = \"transformation\"\nmodels = \"models/**\"\n\
             [pipeline.local.target]\nadapter = \"duck\"\n\
             [pipeline.prod]\ntype = \"transformation\"\nmodels = \"models/**\"\n\
             [pipeline.prod.target]\nadapter = \"snow\"\n",
        );
        let results = unit_results(&tmp, &models);
        let dialect = results[0].dialect.as_ref().expect("marked");
        assert_eq!(dialect.status, UnitTestDialectStatus::MultipleTargets);
        assert_eq!(
            dialect.targets,
            vec!["DuckDB".to_string(), "Snowflake".to_string()]
        );
    }

    /// `--strict-dialect` fails `rocky test` on a Snowflake project and
    /// passes it on a DuckDB project.
    #[test]
    fn strict_dialect_fails_only_a_non_duckdb_project() {
        let run = |toml: &str| {
            let (tmp, models) = unit_test_project(toml);
            super::run_test_with_selection(
                Some(&tmp.path().join("rocky.toml")),
                &models,
                None,
                None,
                true,
                &rocky_core::run_vars::RunVars::new(),
                None,
                true,
            )
        };
        let err = run(SNOWFLAKE_TOML).expect_err("strict refuses Snowflake");
        assert!(err.to_string().contains("test failures"), "{err:#}");
        run(DUCKDB_TOML).expect("strict passes a DuckDB project");
    }

    #[test]
    fn the_table_warning_names_the_target() {
        let (tmp, models) = unit_test_project(SNOWFLAKE_TOML);
        let results = unit_results(&tmp, &models);
        let warning = super::dialect_warning(&results).expect("warns");
        assert!(warning.contains("ran on DuckDB"), "{warning}");
        assert!(warning.contains("Snowflake"), "{warning}");
        assert_eq!(
            super::dialect_marker(results[0].dialect.as_ref().expect("marked")),
            "ran on DuckDB, target Snowflake"
        );
        let (tmp, models) = unit_test_project(DUCKDB_TOML);
        assert_eq!(super::dialect_warning(&unit_results(&tmp, &models)), None);
    }

    /// A marked test that never ran (a compile failure or an E058 cycle, not
    /// a refusal) still gets the warning line.
    #[test]
    fn the_warning_prints_for_a_marked_test_that_did_not_run() {
        use rocky_core::unit_test::{UnitTestDialect, UnitTestDialectStatus, UnitTestResult};
        let not_run = UnitTestResult {
            model: "flagged".to_string(),
            test: "keeps_high".to_string(),
            passed: false,
            error: Some("model 'flagged' did not compile".to_string()),
            mismatches: Vec::new(),
            dialect: Some(UnitTestDialect {
                status: UnitTestDialectStatus::NonDuckdbTarget,
                targets: vec!["Snowflake".to_string()],
                ran_on_duckdb: false,
                refused: false,
            }),
        };
        let warning = super::dialect_warning(&[not_run]).expect("warns");
        assert!(
            warning.starts_with("warning: 1 unit test(s) did not run"),
            "{warning}"
        );
        assert!(warning.contains("Snowflake"), "{warning}");
    }

    /// A project with three pipelines — `transform` (models/**), `reporting`
    /// (reporting/**) and a quality pipeline — and one model with a
    /// declarative test in each model root, on a DuckDB file that holds
    /// both tables.
    fn three_pipeline_project() -> tempfile::TempDir {
        let tmp = tempfile::tempdir().expect("tempdir");
        let root = tmp.path();
        let db_path = root.join("w.duckdb");
        let db = rocky_duckdb::DuckDbConnector::open(&db_path).expect("open duckdb");
        db.execute_statement(
            "CREATE TABLE main.stg AS SELECT 1 AS id; CREATE TABLE main.rep AS SELECT 1 AS id;",
        )
        .expect("seed duckdb");
        drop(db);
        std::fs::write(
            root.join("rocky.toml"),
            format!(
                "[adapter]\ntype = \"duckdb\"\npath = \"{}\"\n\n\
                 [pipeline.transform]\ntype = \"transformation\"\nmodels = \"models/**\"\n\
                 [pipeline.transform.target]\n\n\
                 [pipeline.reporting]\ntype = \"transformation\"\nmodels = \"reporting/**\"\n\
                 [pipeline.reporting.target]\n\n\
                 [pipeline.dq]\ntype = \"quality\"\n[pipeline.dq.target]\nadapter = \"default\"\n\
                 [pipeline.dq.checks]\nenabled = true\n\
                 [[pipeline.dq.tables]]\ncatalog = \"w\"\nschema = \"main\"\ntable = \"stg\"\n",
                db_path.display()
            ),
        )
        .expect("write config");
        for (dir, name) in [("models", "stg"), ("reporting", "rep")] {
            let dir = root.join(dir);
            std::fs::create_dir_all(&dir).expect("mkdir");
            std::fs::write(dir.join(format!("{name}.sql")), "SELECT 1 AS id").expect("sql");
            std::fs::write(
                dir.join(format!("{name}.toml")),
                format!(
                    "name = \"{name}\"\n\n[strategy]\ntype = \"full_refresh\"\n\n\
                     [target]\ncatalog = \"w\"\nschema = \"main\"\ntable = \"{name}\"\n\n\
                     [[tests]]\ntype = \"not_null\"\ncolumn = \"id\"\n"
                ),
            )
            .expect("sidecar");
        }
        tmp
    }

    /// With neither `--models` nor `--pipeline`, every transformation
    /// pipeline's declarative tests run, each on its own models. Before, a
    /// project with more than one pipeline refused with "Use --pipeline".
    #[tokio::test]
    async fn declarative_tests_cover_every_transformation_pipeline() {
        let tmp = three_pipeline_project();
        let run = whole_project_declarative_run(
            &tmp.path().join("rocky.toml"),
            None,
            super::TestBatching::Off,
        )
        .await
        .expect("run")
        .expect("transformation pipelines");
        let mut models: Vec<&str> = run.results.iter().map(|r| r.model.as_str()).collect();
        models.sort_unstable();
        assert_eq!(models, ["rep", "stg"], "{:?}", run.results);
        assert!(
            run.results.iter().all(|r| r.status == "pass"),
            "{:?}",
            run.results
        );
        assert_eq!(run.declared, 2);
    }

    /// Two pipelines whose roots nest claim the same file. Its tests run
    /// once, not once per pipeline.
    #[tokio::test]
    async fn a_model_claimed_by_two_nested_pipelines_runs_its_tests_once() {
        let tmp = three_pipeline_project();
        let root = tmp.path();
        let config = root.join("rocky.toml");
        let text = std::fs::read_to_string(&config).expect("read config");
        std::fs::write(
            &config,
            text.replace("models = \"reporting/**\"", "models = \"models/**\""),
        )
        .expect("write config");
        let run = whole_project_declarative_run(&config, None, super::TestBatching::Off)
            .await
            .expect("run")
            .expect("transformation pipelines");
        let models: Vec<&str> = run.results.iter().map(|r| r.model.as_str()).collect();
        assert_eq!(models, ["stg"], "{:?}", run.results);
        assert_eq!(run.declared, 1);
    }

    /// `--model` still scopes the run, and a name no pipeline declares is
    /// refused rather than reported as zero tests.
    #[tokio::test]
    async fn whole_project_declarative_run_scopes_and_refuses_unknown_models() {
        let tmp = three_pipeline_project();
        let config = tmp.path().join("rocky.toml");
        let run = whole_project_declarative_run(&config, Some("rep"), super::TestBatching::Off)
            .await
            .expect("run")
            .expect("transformation pipelines");
        assert_eq!(run.results.len(), 1);
        assert_eq!(run.results[0].model, "rep");

        let Err(err) =
            whole_project_declarative_run(&config, Some("nope"), super::TestBatching::Off).await
        else {
            panic!("an unknown model must be refused");
        };
        assert!(err.to_string().contains("nope"), "{err:#}");
    }

    /// Write a one-model project whose sidecar carries `sidecar_extra`,
    /// plus a named-test registry. Returns the models dir.
    fn project(sidecar_extra: &str) -> (tempfile::TempDir, std::path::PathBuf) {
        let tmp = tempfile::tempdir().expect("tempdir");
        let models = tmp.path().join("models");
        std::fs::create_dir(&models).expect("create models dir");
        std::fs::write(
            models.join("test_definitions.toml"),
            "[positive]\ntype = \"expression\"\nexpression = \"amount > 0\"\n",
        )
        .expect("write test definitions");
        std::fs::write(models.join("orders.sql"), "SELECT 1 AS id").expect("write model sql");
        std::fs::write(
            models.join("orders.toml"),
            format!(
                "name = \"orders\"\n\n[strategy]\ntype = \"full_refresh\"\n\n\
                 [target]\ncatalog = \"c\"\nschema = \"s\"\ntable = \"orders\"\n\n\
                 [[tests]]\ntype = \"not_null\"\ncolumn = \"id\"\n{sidecar_extra}"
            ),
        )
        .expect("write model sidecar");
        (tmp, models)
    }

    /// #1804: the count and the digest must describe the SAME set.
    ///
    /// The defect was two reads of `models/` at two times — the reported count
    /// from one, the pinned digest from another, with the posture, status and
    /// manifest checks in between. An edit landing in that window let the
    /// bundle say "1 declarative check deferred" and pin a digest taken over
    /// zero checks. Both internally consistent; the digest comparison green,
    /// because it was taken after the edit.
    ///
    /// Exhibits the race rather than asserting the shape. The loader is a
    /// parameter, and this one ANSWERS DIFFERENTLY on its second call — the
    /// edit, landing exactly in the window. A single-load implementation
    /// cannot see the second answer; a two-load one reports the first count
    /// beside a digest of the second set, which is the bug.
    #[test]
    fn a_second_load_would_be_visible_and_there_is_not_one() {
        let (_tmp, with_check) = project("");
        let (_tmp2, without_check) = project("");
        std::fs::write(
            without_check.join("orders.toml"),
            "name = \"orders\"\n\n[strategy]\ntype = \"full_refresh\"\n\n\
             [target]\ncatalog = \"c\"\nschema = \"s\"\ntable = \"orders\"\n",
        )
        .expect("rewrite sidecar");

        // The two states the race straddles, and they must actually differ.
        let before = declarative_test_count(&with_check, "orders").expect("count");
        let after = declarative_test_count(&without_check, "orders").expect("count");
        assert_eq!(
            (before, after),
            (1, 0),
            "PRECONDITION: the edit changes the set"
        );
        let digest_after = declarative_check_digest(&without_check, "orders").expect("digest");

        let mut calls = 0;
        let snapshot = super::snapshot_from_loader("orders", || {
            calls += 1;
            // First call: the pre-edit directory. Every call after: post-edit.
            let dir = if calls == 1 {
                &with_check
            } else {
                &without_check
            };
            super::load_all_models(dir, None)
        })
        .expect("snapshot");

        assert_eq!(
            snapshot.count, 1,
            "the count is the one the single load saw"
        );
        assert_ne!(
            snapshot.digest, digest_after,
            "and the digest is NOT the post-edit set's — a second load here \
             would pin a set the reported count does not describe"
        );
        assert_eq!(calls, 1, "one load, which is the whole fix");
    }

    /// The other direction, and the one that makes the test above mean
    /// something: on an UNCHANGED directory the snapshot must agree with both
    /// single-purpose entry points. A snapshot that always reported zero would
    /// satisfy the assertions above.
    #[test]
    fn the_snapshot_agrees_with_both_entry_points_on_a_quiet_directory() {
        let (_tmp, models) = project("");

        let snapshot = super::declarative_check_snapshot(&models, "orders").expect("snapshot");
        assert_eq!(
            snapshot.count,
            declarative_test_count(&models, "orders").expect("count")
        );
        assert_eq!(
            snapshot.digest,
            declarative_check_digest(&models, "orders").expect("digest")
        );
        assert_eq!(snapshot.count, 1, "and it is the non-empty case");
    }

    /// An unknown model is an error, never a zero — the same rule
    /// `declarative_test_count` follows. A caller must be able to tell
    /// "no checks" from "no answer", and a snapshot reporting `count: 0`
    /// for a model that does not exist would pin a digest for nothing.
    #[test]
    fn the_snapshot_refuses_an_unknown_model() {
        let (_tmp, models) = project("");

        assert!(super::declarative_check_snapshot(&models, "not_a_model").is_err());
    }

    /// Write a `rocky.toml` whose duckdb pipeline routes at `db_name`,
    /// carrying `secret` as the adapter's token.
    ///
    /// The path is made ABSOLUTE under `dir`. A relative one is resolved
    /// against the test process's cwd, so binding would create or open a
    /// database in the worktree and two tests running in parallel would
    /// share it. The identity is over the string in the config either
    /// way, so absolute costs the assertions nothing.
    fn config_at(
        dir: &std::path::Path,
        cfg_name: &str,
        db_name: &str,
        secret: &str,
    ) -> std::path::PathBuf {
        let db_path = dir.join(db_name);
        let db_path = db_path.to_string_lossy().into_owned();
        let db_path = db_path.as_str();
        let cfg = dir.join(cfg_name);
        std::fs::write(
            &cfg,
            format!(
                "[adapters.wh]\ntype = \"duckdb\"\npath = \"{db_path}\"\ntoken = \"{secret}\"\n\n\
                 [pipeline.main]\ntype = \"transformation\"\n\n\
                 [pipeline.main.target]\nadapter = \"wh\"\n"
            ),
        )
        .expect("write rocky.toml");
        cfg
    }

    /// The identity `bind` carries MUST be the one the apply gate
    /// refuses on — not a narrower derivation of its own.
    ///
    /// This is the whole reason observation can be compared to an apply
    /// at all. Two derivations would let the two gates disagree about
    /// what a re-route is, and disagree silently: apply would refuse a
    /// change observation waved through, or the reverse.
    ///
    /// Asserted as EQUALITY against `config_policy_identity` over the
    /// same config, rather than "the strings differ when routing
    /// changes". A private derivation that happened to move on the same
    /// inputs would pass the weaker test and still be a second
    /// derivation.
    #[test]
    #[cfg(feature = "duckdb")]
    fn bind_carries_the_identity_the_apply_gate_refuses_on() {
        let (tmp, models) = project("");
        let cfg_path = config_at(tmp.path(), "rocky.toml", "a.duckdb", "SECRET_A");

        let set = super::LoadedCheckSet::bind(&models, "orders", &cfg_path, None)
            .expect("bind should succeed on a well-formed project");
        let loaded = rocky_core::config::load_rocky_config(&cfg_path).expect("load config");
        assert_eq!(
            set.routing_identity(),
            crate::commands::apply::config_policy_identity(&loaded),
            "the observation gate must compare the SAME value the apply gate refuses on"
        );
    }

    /// A ROTATION IS NOT A RE-ROUTE, and a re-route IS one.
    ///
    /// Both halves matter and they fail in opposite directions. If a
    /// rotated credential moved the identity, every rotation would
    /// strand an applied product in a hold whose printed remedy —
    /// restore the routing — could not clear it. If a changed route did
    /// NOT move it, the gate would be inert and observation would go on
    /// certifying the wrong warehouse, which is the defect this exists
    /// to close.
    #[test]
    #[cfg(feature = "duckdb")]
    fn routing_identity_moves_on_a_re_route_and_not_on_a_rotation() {
        let (tmp, models) = project("");

        let cfg_a = config_at(tmp.path(), "a.toml", "a.duckdb", "SECRET_A");
        let base = super::LoadedCheckSet::bind(&models, "orders", &cfg_a, None)
            .expect("bind a")
            .routing_identity()
            .to_string();

        // Same route, different credential. SAME directory, so the
        // resolved database path is byte-identical and the credential is
        // genuinely the only thing that moved.
        let cfg_rotated = config_at(tmp.path(), "rotated.toml", "a.duckdb", "SECRET_B");
        let rotated = super::LoadedCheckSet::bind(&models, "orders", &cfg_rotated, None)
            .expect("bind rotated")
            .routing_identity()
            .to_string();
        assert_eq!(
            base, rotated,
            "a rotated credential must NOT read as a re-route — every credential \
             serialises as \"***\", and a hold here could not be cleared by the remedy \
             the operator is given"
        );

        // Different route, same credential — again same directory, so
        // the database NAME is the only difference.
        let cfg_moved = config_at(tmp.path(), "moved.toml", "b.duckdb", "SECRET_A");
        let moved = super::LoadedCheckSet::bind(&models, "orders", &cfg_moved, None)
            .expect("bind moved")
            .routing_identity()
            .to_string();
        assert_ne!(
            base, moved,
            "a changed route MUST move the identity, or the gate is inert and observation \
             keeps certifying whatever the config names now"
        );
    }

    /// The digest must be reproducible across loads, or the custody gate
    /// it backs reports divergence on every run and the loop never
    /// observes anything.
    ///
    /// Also the load-bearing half: the digest must MOVE when the shared
    /// `test_definitions.toml` changes, even though the model sidecar is
    /// byte-identical. That is the whole bypass — a `[[use_test]]` entry
    /// names a check whose SQL lives in that file, which no manifest
    /// hashes — and a digest that did not move here would be a gate that
    /// reports clean while the executed SQL changed.
    /// The custody digest is computed at verify WITHOUT `rocky.toml` and at
    /// observation with it available, so the two loads differ in whether
    /// the project `[freshness]` block is threaded down. The digest must
    /// not see that difference, or every project with a `[freshness]`
    /// block would fail custody on its first observation. Exhibit the
    /// condition first: the inherited load really does carry a freshness
    /// block the bare load lacks.
    #[test]
    fn the_check_digest_ignores_the_project_freshness_block() {
        let (_tmp, models) = project_with_use_test("amount > 0");
        let project = rocky_core::config::ProjectFreshnessConfig {
            expected_lag_seconds: Some(3600),
            ..Default::default()
        };
        let bare = load_all_models(&models, None).expect("load without project freshness");
        let inherited = load_all_models(&models, Some(&project)).expect("load with it");
        let find = |set: &[rocky_core::models::Model]| {
            set.iter()
                .find(|m| m.config.name == "orders")
                .expect("orders model")
                .config
                .freshness
                .clone()
        };
        assert!(
            find(&bare).is_none(),
            "control: the model declares no freshness of its own"
        );
        assert!(
            find(&inherited).is_some(),
            "treatment: the project block was inherited"
        );
        assert_eq!(
            super::check_set_digest(&bare, "orders").expect("digest"),
            super::check_set_digest(&inherited, "orders").expect("digest"),
            "the digest must hash tests and target only, never the inherited freshness block"
        );
    }

    #[test]
    fn the_check_digest_is_stable_across_loads_and_moves_with_the_definitions() {
        let (_tmp, models) = project_with_use_test("amount > 0");
        let first = declarative_check_digest(&models, "orders").expect("digest");
        let second = declarative_check_digest(&models, "orders").expect("digest");
        assert_eq!(first, second, "the same files must digest the same");

        // Change ONLY the shared definition. The sidecar is untouched.
        let sidecar_before = std::fs::read(models.join("orders.toml")).expect("sidecar readable");
        let (_tmp2, edited) = project_with_use_test("amount > -1000000");
        let sidecar_after = std::fs::read(edited.join("orders.toml")).expect("sidecar readable");
        assert_eq!(
            sidecar_before, sidecar_after,
            "the fixture must differ ONLY in test_definitions.toml, or this proves nothing"
        );
        let moved = declarative_check_digest(&edited, "orders").expect("digest");
        assert_ne!(
            first, moved,
            "editing the shared definition changes what would execute, so the digest \
             must move — the sidecar hash alone cannot see this"
        );
    }

    /// Every digest DECLARES the preimage it was taken over, and the
    /// declaration is readable without the preimage.
    ///
    /// This is the property the whole scheme tag exists for. The
    /// persisted `checks_digest` is compared at post-apply observation
    /// against a digest recomputed by whatever binary is running then. A
    /// bare `sha256:<hex>` cannot say which fields it covered, so a
    /// build that changed `CheckSetPreimage` reads every older pin as
    /// "the checks moved" — a custody hold whose printed remedy is a
    /// restore, at a state where re-approving is refused. Unrecoverable,
    /// and caused by an upgrade rather than by anything anyone did.
    ///
    /// Two halves, and the second is the one that would rot: the tag is
    /// present, and the predicate the loop routes on actually reads it.
    /// A predicate that answered `true` for an untagged value would let
    /// exactly the stranded case back through, silently.
    #[test]
    fn a_check_digest_declares_its_preimage_scheme_outside_the_hash() {
        let (_tmp, models) = project("");
        let digest = declarative_check_digest(&models, "orders").expect("digest");
        let (scheme, hash) = digest
            .split_once(':')
            .expect("the scheme rides as a prefix, not inside the hash");
        assert_eq!(scheme, CHECK_SET_DIGEST_SCHEME);
        assert!(
            hash.starts_with("sha256:"),
            "and the hash itself is untouched underneath it: {digest}"
        );
        assert!(
            check_set_digest_scheme_is_current(&digest),
            "a digest this build produced is current by construction: {digest}"
        );

        // THE HALF THAT EARNS THE TEST. `hash` is exactly what a build
        // before the tag wrote, and it must NOT read as current — that
        // value is the stranded generation.
        assert!(
            !check_set_digest_scheme_is_current(hash),
            "an untagged digest is from an older scheme, not a matching one: {hash}"
        );
        assert!(
            !check_set_digest_scheme_is_current("checks/99:sha256:abc"),
            "and so is a scheme this build does not compute"
        );
        assert!(
            !check_set_digest_scheme_is_current(""),
            "a value with no separator at all cannot claim the current scheme"
        );
    }

    /// A model sidecar whose only check is a `[[use_test]]` reference,
    /// plus the shared definition that gives it its SQL.
    fn project_with_use_test(expression: &str) -> (tempfile::TempDir, std::path::PathBuf) {
        let tmp = tempfile::tempdir().expect("tempdir");
        let models = tmp.path().join("models");
        std::fs::create_dir_all(&models).expect("models dir");
        std::fs::write(
            models.join("_defaults.toml"),
            "[target]\ncatalog = \"wh\"\nschema = \"out\"\n",
        )
        .expect("defaults");
        std::fs::write(models.join("orders.sql"), "SELECT 1 AS amount").expect("sql");
        std::fs::write(
            models.join("orders.toml"),
            "name = \"orders\"\n\n[[use_test]]\nname = \"positive_amount\"\ncolumn = \"amount\"\n",
        )
        .expect("sidecar");
        std::fs::write(
            models.join("test_definitions.toml"),
            format!("[positive_amount]\ntype = \"expression\"\nexpression = \"{expression}\"\n"),
        )
        .expect("definitions");
        (tmp, models)
    }

    #[test]
    fn declarative_test_count_includes_expanded_use_test_references() {
        // #1495: the model loader resolves every `[[use_test]]` against
        // `test_definitions.toml` and APPENDS it to `ModelConfig.tests`,
        // which is the vector `run_declarative_tests` iterates. Counting
        // the sidecar's raw `[[tests]]` array would report 1 here and
        // silently drop the reference — an undercount, and the third
        // one found in this area. Counting through the runner's own
        // loader makes the counted set the executed set.
        let (_tmp, models) = project("\n[[use_test]]\nname = \"positive\"\n");
        assert_eq!(
            declarative_test_count(&models, "orders").expect("count"),
            2,
            "the expanded [[use_test]] reference must be counted alongside the inline test"
        );
        // The loader agrees with the counter, by construction.
        let loaded = load_all_models(&models, None).expect("load models");
        assert_eq!(loaded[0].config.tests.len(), 2);
    }

    #[test]
    fn declarative_test_count_refuses_an_unknown_model_rather_than_returning_zero() {
        // A caller must be able to tell "no checks" from "no answer".
        let (_tmp, models) = project("");
        assert_eq!(declarative_test_count(&models, "orders").expect("count"), 1);
        let err = declarative_test_count(&models, "nope").expect_err("unknown model");
        assert!(
            err.to_string().contains("nope"),
            "the refusal must name the model: {err}"
        );
    }

    #[test]
    fn declarative_loader_includes_tests_from_rocky_models() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let models = tmp.path().join("models");
        std::fs::create_dir(&models).expect("create models dir");
        std::fs::write(
            models.join("orders.rocky"),
            "from raw_orders\nselect { id }\n",
        )
        .expect("write rocky model");
        std::fs::write(
            models.join("orders.toml"),
            "name = \"orders\"\n\n[strategy]\ntype = \"full_refresh\"\n\n[target]\ncatalog = \"c\"\nschema = \"s\"\ntable = \"orders\"\n\n[[tests]]\ntype = \"not_null\"\ncolumn = \"id\"\n",
        )
        .expect("write model sidecar");

        let loaded = load_all_models(&models, None).expect("load models");

        assert_eq!(loaded.len(), 1);
        assert_eq!(loaded[0].config.name, "orders");
        assert_eq!(loaded[0].config.tests.len(), 1);
        assert_eq!(loaded[0].config.tests[0].column.as_deref(), Some("id"));
    }
}

/// #3009: see [`super::warehouse_reading_fixture`].
#[cfg(test)]
mod warehouse_reading_tests {
    use super::super::warehouse_reading_fixture::*;

    /// Mutation that must turn this red: run `test_output`'s model suite with
    /// default dialects.
    #[test]
    fn the_typed_test_output_reads_as_the_warehouse_does() {
        let fx = fixture();
        let output =
            super::test_output(&fx.models, None, None, &fx.config, false).expect("tests run");
        assert!(output.failures.is_empty(), "{:?}", output.failures);
        assert_eq!((output.total, output.passed), (2, 2));
    }
}
