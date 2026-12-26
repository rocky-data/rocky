//! `rocky preview rows` — sample result rows for a model (or one of its
//! CTEs).
//!
//! Compiles the project, takes the target model's compiled SELECT (macros
//! expanded), masks any classification-tagged columns inline so the preview
//! matches what the materialized target would expose, wraps the query in a
//! `LIMIT`, and executes it against the pipeline's configured adapter via
//! [`WarehouseAdapter::execute_query`].
//!
//! **Scope (Phase 1):** models with an executable `SELECT` body (raw-SQL and
//! `.rocky` DSL models, in any pipeline type). Time-interval models and
//! non-`SELECT` bodies are rejected; a config-only replication model with no
//! SQL file surfaces as `model_not_found`. Warehouse (non-DuckDB) execution is
//! gated behind `--allow-warehouse`. The preview reads *materialized* upstream
//! state — if an
//! upstream table doesn't exist yet, the adapter error is surfaced as
//! `upstream_not_materialized`. A missing target *catalog* is surfaced
//! separately as `missing_catalog`: on DuckDB the catalog is the database file
//! name and can't be created by `rocky run`, so it's a config mismatch rather
//! than a not-yet-materialized state.
//!
//! Failure modes emit a `{"error_kind": ...}` envelope to stdout (parsed by
//! the VS Code extension) and exit non-zero. See [`err`].

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;
use std::time::Instant;

use anyhow::{Result, anyhow};

use rocky_compiler::compile::{self, CompilerConfig};
use rocky_compiler::diagnostic::Severity;
use rocky_core::config::PipelineConfig;
use rocky_core::masking::inline_mask_expr;
use rocky_core::models::StrategyConfig;
use rocky_core::traits::WarehouseAdapter;
use rocky_ir::MaskStrategy;

use crate::output::{PreviewRowsOutput, print_json};
use crate::registry::{self, AdapterRegistry};

const VERSION: &str = env!("CARGO_PKG_VERSION");

/// Execute `rocky preview rows`: run [`compute_preview_rows`] and print it.
///
/// The printing lives here and nowhere else, so the HTTP route can reuse the
/// core without a handler ever writing to stdout.
#[allow(clippy::too_many_arguments)]
pub async fn run_preview_rows(
    config_path: &Path,
    _state_path: &Path,
    model: &str,
    cte: Option<&str>,
    limit: u32,
    allow_warehouse: bool,
    pipeline_name: Option<&str>,
    models_dir: &Path,
    sql_file: Option<&Path>,
    output_json: bool,
) -> Result<()> {
    match compute_preview_rows(
        config_path,
        model,
        cte,
        limit,
        allow_warehouse,
        pipeline_name,
        models_dir,
        sql_file,
        // The CLI holds no admission permit: it is one process, one sample.
        None,
    )
    .await
    {
        Ok(out) => {
            if output_json {
                print_json(&out)?;
            } else {
                print_table(&out);
            }
            Ok(())
        }
        Err(failure) => {
            // Same bytes the printing `err()` helper emitted: the envelope on
            // stdout in JSON mode (the VS Code extension reads it even on a
            // non-zero exit), and the human message through the returned error.
            if output_json {
                println!("{}", failure.envelope());
            }
            Err(anyhow!("{}", failure.message))
        }
    }
}

/// What the blocking stage of a preview decides, handed to the warehouse
/// stage: the adapter to run against, the exact SQL to run, and the pipeline
/// the model was resolved on (its type shapes one error message).
struct PreparedPreview {
    adapter: Arc<dyn WarehouseAdapter>,
    adapter_name: String,
    adapter_type: String,
    pipeline: PipelineConfig,
    final_sql: String,
}

/// Test hook: after the adapter is built, keep it on a blocking task for this
/// long, as a slow warehouse query does (#2987). Keyed like
/// [`PREPARE_HOLD_FOR_TEST`].
#[cfg(test)]
pub(crate) static QUERY_HOLD_FOR_TEST: std::sync::Mutex<
    Option<(std::path::PathBuf, std::time::Duration)>,
> = std::sync::Mutex::new(None);

#[cfg(test)]
async fn hold_query_for_test(config_path: &Path, adapter: &Arc<dyn WarehouseAdapter>) {
    let hold = QUERY_HOLD_FOR_TEST
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .clone();
    if let Some((held_path, delay)) = hold
        && held_path == config_path
    {
        let adapter = Arc::clone(adapter);
        // Detached from the caller on purpose: dropping this future does not
        // stop the blocking task, which is how `execute_query` behaves.
        let _ = tokio::task::spawn_blocking(move || {
            let _held = adapter;
            std::thread::sleep(delay);
        })
        .await;
    }
}

/// Test hook: hold the blocking stage of every preview of the named config
/// for this long, so a test can watch a caller's deadline fire during a
/// compile that outlives it (#1816). Keyed by config path so tests that share
/// the process do not hold each other; one entry, so one test at a time.
#[cfg(test)]
pub(crate) static PREPARE_HOLD_FOR_TEST: std::sync::Mutex<
    Option<(std::path::PathBuf, std::time::Duration)>,
> = std::sync::Mutex::new(None);

#[cfg(test)]
fn hold_for_test(config_path: &Path) {
    let hold = PREPARE_HOLD_FOR_TEST
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .clone();
    if let Some((held_path, delay)) = hold
        && held_path == config_path
    {
        std::thread::sleep(delay);
    }
}

/// The blocking stage of a preview: load the config, gate remote execution,
/// compile, admit the model, decide the masking, build the SQL and construct
/// the adapter. Every step is synchronous — the compiler has no `await` in
/// it — so [`compute_preview_rows`] runs this on Tokio's blocking pool rather
/// than inline in the async task (#1816). Inline, a caller's deadline could
/// not fire until the compile returned: a Tokio timeout is checked between
/// polls, and a poll that is inside a synchronous compile does not return.
///
/// The blocking task owns its inputs (it can outlive a caller that stopped
/// waiting); this borrows them from it.
#[allow(clippy::too_many_arguments)]
fn prepare_preview(
    config_path: &Path,
    model: &str,
    cte: Option<&str>,
    limit: u32,
    allow_warehouse: bool,
    pipeline_name: Option<&str>,
    models_dir: &Path,
    sql_file: Option<&Path>,
) -> std::result::Result<PreparedPreview, PreviewFailure> {
    #[cfg(test)]
    hold_for_test(config_path);

    // `--sql-file` (ad-hoc selection preview) and `--cte` are mutually
    // exclusive: ad-hoc runs the file's SQL, not a model CTE.
    if sql_file.is_some() && cte.is_some() {
        return Err(fail(
            "invalid_arguments",
            "--sql-file and --cte cannot be combined",
            None,
        ));
    }

    // Validate identifiers up-front — never interpolate unvalidated input.
    rocky_sql::validation::validate_identifier(model).map_err(|_| {
        fail(
            "invalid_model_name",
            &format!("invalid model name '{model}'"),
            None,
        )
    })?;
    if let Some(c) = cte {
        rocky_sql::validation::validate_identifier(c)
            .map_err(|_| fail("invalid_cte_name", &format!("invalid CTE name '{c}'"), None))?;
    }

    let rocky_cfg = rocky_core::config::load_rocky_config(config_path).map_err(|e| {
        fail(
            "config_error",
            &format!("failed to load config from {}: {e}", config_path.display()),
            None,
        )
    })?;

    let registry = AdapterRegistry::from_config(&rocky_cfg)
        .map_err(|e| fail("config_error", &format!("{e}"), None))?;

    let (_pname, pipeline) = registry::resolve_pipeline(&rocky_cfg, pipeline_name)
        .map_err(|e| fail("pipeline_error", &format!("{e}"), None))?;

    let adapter_name = pipeline_target_adapter(pipeline);
    let adapter_type = rocky_cfg
        .adapters
        .get(&adapter_name)
        .map(|c| c.adapter_type.clone())
        .unwrap_or_else(|| "unknown".to_string());

    // Gate (before compile, so it can't fail on missing warehouse creds):
    // remote execution requires an explicit opt-in.
    require_warehouse_consent("preview", &adapter_name, &adapter_type, allow_warehouse)?;

    let parse_dialect =
        rocky_compiler::operand_check::OperandDialect::parse_dialect_of(&adapter_type);
    let compiler_cfg = CompilerConfig {
        // Each model's warehouse, as `rocky compile` resolves it (#2342).
        target_dialects: super::compile::target_dialects(Some(&rocky_cfg), config_path),
        strict_contracts: false,
        models_dir: models_dir.to_path_buf(),
        contracts_dir: None,
        required_explicit_contract_model: None,
        source_schemas: std::collections::HashMap::new(),
        mask: rocky_cfg.mask.clone(),
        allow_unmasked: rocky_cfg.classifications.allow_unmasked.clone(),
        project_freshness: rocky_cfg.freshness.clone(),
        run_vars: rocky_core::run_vars::RunVars::new(),
        source_provenance: Default::default(),
        preserve_authored_sql: false,
        external_dependencies: Default::default(),
        project: None,
    };
    let result = compile::compile(&compiler_cfg)
        .map_err(|e| fail("compile_error", &format!("compile failed: {e}"), None))?;

    let Admitted {
        model: m,
        expanded,
        macro_defs,
    } = admit_model(&result, models_dir, model)?;

    // Resolve which output columns must be masked (workspace-default env),
    // and which classified columns this preview cannot mask at all.
    let masks = rocky_cfg.resolve_mask_for_env(None);
    let MaskResolution { masked, unresolved } = resolve_classified_columns(
        &m.config.classification,
        &masks,
        &rocky_cfg.classifications.allow_unmasked,
    );

    // Fail closed. A tag that resolves only under `[mask.<env>]` is absent
    // from `resolve_mask_for_env(None)`, which used to leave `masked` empty
    // and send the plain SELECT — the raw values of a column the project
    // classified. W004 does not catch it either: its coverage set counts a
    // key found in ANY env-override table, so an env-only entry warns
    // nothing. Refusing here is the same fail-safe the CTE and ad-hoc paths
    // already take, and it is the one a browser holding a read-only token
    // reaches (#2029).
    if !unresolved.is_empty() {
        return Err(unresolved_masking_failure(model, &unresolved));
    }

    // CTE side-door: a CTE's intermediate columns carry no classification, so
    // previewing one could leak a value the model output would mask. Refuse.
    if cte.is_some() && !masked.is_empty() {
        return Err(fail(
            "cte_masking_unverified",
            &format!(
                "model '{model}' has masked columns; CTE preview is disabled to avoid leaking pre-mask values"
            ),
            None,
        ));
    }

    let inner = expanded.trim().trim_end_matches(';').trim();
    let final_sql = if let Some(path) = sql_file {
        // Ad-hoc selection preview. The snippet has no model-output
        // classification to mask against, so refuse if the enclosing model has
        // ANY masked column rather than risk leaking a pre-mask value (the same
        // fail-safe as CTE preview).
        if !masked.is_empty() {
            let cols: Vec<&String> = masked.keys().collect();
            return Err(fail(
                "adhoc_masking_blocked",
                &format!(
                    "model '{model}' has masked columns; ad-hoc selection preview is disabled to avoid leaking pre-mask values"
                ),
                Some(serde_json::json!({ "columns": cols })),
            ));
        }
        let raw = std::fs::read_to_string(path).map_err(|e| {
            fail(
                "adhoc_read_error",
                &format!("failed to read selection from {}: {e}", path.display()),
                None,
            )
        })?;
        // Expand macros in the selection too (it may reference Rocky macros).
        let ad_expanded = rocky_core::macros::expand_macros(&raw, &macro_defs).map_err(|e| {
            fail(
                "compile_error",
                &format!("macro expansion failed: {e}"),
                None,
            )
        })?;
        let ad_trimmed = ad_expanded.trim().trim_end_matches(';').trim();
        if !rocky_sql::parser::is_single_select(ad_trimmed, parse_dialect) {
            return Err(fail(
                "unsupported_model_kind",
                "selection is not a single SELECT statement",
                None,
            ));
        }
        wrap_with_limit(&adapter_type, ad_trimmed, limit)
    } else if let Some(cte_name) = cte {
        let isolated = rocky_sql::parser::isolate_cte(&expanded, cte_name, parse_dialect)
            .map_err(|e| fail("cte_error", &format!("{e}"), None))?;
        wrap_with_limit(
            &adapter_type,
            isolated.trim().trim_end_matches(';').trim(),
            limit,
        )
    } else if masked.is_empty() {
        wrap_with_limit(&adapter_type, inner, limit)
    } else {
        // The typed columns include `[[surrogate_key]]` columns (#2705), which
        // the run adds around the SQL previewed here. Leave them out; a masked
        // key is then missing from the list and the preview refuses.
        let keys: Vec<String> = rocky_core::models::surrogate_keys_for_model_file(&m.file_path)
            .ok()
            .flatten()
            .map(|(_, specs)| specs.into_iter().map(|k| k.name).collect())
            .unwrap_or_default();
        let ordered: Vec<String> = result
            .type_check
            .typed_models
            .get(model)
            .map(|cols| {
                cols.iter()
                    .map(|c| c.name.clone())
                    .filter(|n| !keys.iter().any(|k| k.eq_ignore_ascii_case(n)))
                    .collect()
            })
            .unwrap_or_default();
        build_masking_projection(inner, &ordered, &masked, &adapter_type, limit).map_err(|cols| {
            fail(
                "unmaskable_column",
                &format!(
                    "can't safely mask column(s) {cols:?} for adapter '{adapter_type}'; preview refused to avoid leaking unmasked values"
                ),
                Some(serde_json::json!({ "columns": cols })),
            )
        })?
    };

    // Build the adapter (after the gate + compile, so warehouse credential
    // construction only happens once the run is authorized). Executing against
    // it is the caller's, async, stage.
    let adapter = registry
        .warehouse_adapter(&adapter_name)
        .map_err(|e| fail("adapter_error", &format!("{e}"), None))?;

    Ok(PreparedPreview {
        adapter,
        adapter_name,
        adapter_type,
        pipeline: pipeline.clone(),
        final_sql,
    })
}

/// Compute one preview: resolve the model, gate remote execution, mask what
/// must be masked, and run the query. Prints nothing.
///
/// Shared by `rocky preview rows` and `GET /api/v1/models/{name}/rows`, so the
/// two cannot answer differently: same gate, same masking refusal, same SQL.
///
/// Two stages. The blocking one ([`prepare_preview`]: config, gate, compile,
/// masking, SQL, adapter) runs on Tokio's blocking pool, so a caller that
/// wraps this future in a deadline sees the deadline fire during a compile
/// that outlives it, rather than only once the compile returns (#1816). The
/// warehouse one (`ping`, `execute_query`) is async and is dropped with the
/// future. A compile the caller stopped waiting for cannot be cancelled; it
/// finishes on the blocking pool on its own.
///
/// `permit` is whatever admission the caller holds for the sample — the
/// route's one-at-a-time permit; the CLI passes `None`. It travels into the
/// blocking stage and back out, so a caller that stops waiting releases it
/// when the compile actually returns, not when it stops waiting: the next
/// sample must not compile beside the one still running.
#[allow(clippy::too_many_arguments)]
pub async fn compute_preview_rows(
    config_path: &Path,
    model: &str,
    cte: Option<&str>,
    limit: u32,
    allow_warehouse: bool,
    pipeline_name: Option<&str>,
    models_dir: &Path,
    sql_file: Option<&Path>,
    permit: Option<tokio::sync::OwnedSemaphorePermit>,
) -> std::result::Result<PreviewRowsOutput, PreviewFailure> {
    let start = Instant::now();

    let blocking = {
        let config_path = config_path.to_path_buf();
        let model = model.to_string();
        let cte = cte.map(str::to_string);
        let pipeline_name = pipeline_name.map(str::to_string);
        let models_dir = models_dir.to_path_buf();
        let sql_file = sql_file.map(Path::to_path_buf);
        tokio::task::spawn_blocking(move || {
            let prepared = prepare_preview(
                &config_path,
                &model,
                cte.as_deref(),
                limit,
                allow_warehouse,
                pipeline_name.as_deref(),
                &models_dir,
                sql_file.as_deref(),
            );
            // The permit leaves with the result: dropped when this task's
            // output is, which for a caller that stopped waiting is when the
            // compile returns.
            (prepared, permit)
        })
    };
    let (prepared, permit) = blocking.await.map_err(|e| {
        fail(
            "internal_error",
            &format!("preview preparation did not complete: {e}"),
            None,
        )
    })?;
    let _held = permit;
    let PreparedPreview {
        adapter,
        adapter_name,
        adapter_type,
        pipeline,
        final_sql,
    } = prepared?;

    // The last check before the warehouse sees it. The wrapper is text around
    // user SQL, so the string that is actually sent is what gets checked.
    refuse_a_second_statement(&adapter_type, &final_sql)?;

    #[cfg(test)]
    hold_query_for_test(config_path, &adapter).await;

    adapter.ping().await.map_err(|e| {
        fail(
            "connection_error",
            &format!("failed to connect to {adapter_name}: {e}"),
            None,
        )
    })?;
    let query_result = match adapter.execute_query(&final_sql).await {
        Ok(r) => r,
        Err(e) => {
            let msg = e.to_string();
            let kind = classify_query_error_kind(&msg);
            let human = match kind {
                "missing_catalog" => format!(
                    "the target catalog doesn't exist (`rocky run` won't create one) — check that the `catalog` in your config matches an existing database; for DuckDB that's the file name, e.g. `playground` for `playground.duckdb`. ({msg})"
                ),
                "upstream_not_materialized" => upstream_not_materialized_message(&pipeline, &msg),
                _ => format!("query failed: {msg}"),
            };
            return Err(fail(kind, &human, None));
        }
    };

    let row_count = query_result.rows.len();
    let out = PreviewRowsOutput {
        version: VERSION.to_string(),
        command: "preview-rows".to_string(),
        model: model.to_string(),
        cte: cte.map(str::to_string),
        columns: query_result.columns.clone(),
        rows: query_result.rows.clone(),
        row_count,
        limit_applied: limit,
        truncated: row_count as u64 >= u64::from(limit),
        executed_sql: final_sql,
        adapter_kind: adapter_type,
        duration_ms: start.elapsed().as_millis() as u64,
    };

    Ok(out)
}

/// The consent gate every warehouse-executing read shares: a remote adapter
/// needs `allow_warehouse`; a local DuckDB adapter needs nothing.
pub(crate) fn require_warehouse_consent(
    action: &str,
    adapter_name: &str,
    adapter_type: &str,
    allow_warehouse: bool,
) -> std::result::Result<(), PreviewFailure> {
    if is_local_adapter(adapter_type) || allow_warehouse {
        return Ok(());
    }
    Err(fail(
        "warehouse_gated",
        &format!(
            "{action} would execute against '{adapter_name}' ({adapter_type}); pass --allow-warehouse to run against a remote warehouse"
        ),
        Some(serde_json::json!({ "adapter_kind": adapter_type })),
    ))
}

/// DuckDB is the only "local" adapter — it needs no credentials and incurs no
/// warehouse cost, so it's never gated.
fn is_local_adapter(adapter_type: &str) -> bool {
    adapter_type.eq_ignore_ascii_case("duckdb")
}

/// Human message for a missing referenced table, scoped to the pipeline type.
/// `rocky run` only materializes models on a **transformation** pipeline; on a
/// replication pipeline it copies sources, so advising `rocky run` would be
/// misleading — the referenced model is never built by this pipeline.
fn upstream_not_materialized_message(pipeline: &PipelineConfig, adapter_msg: &str) -> String {
    if matches!(pipeline, PipelineConfig::Transformation(_)) {
        format!(
            "a referenced table doesn't exist yet — run upstream models first (`rocky run`). ({adapter_msg})"
        )
    } else {
        format!(
            "a referenced table doesn't exist yet, and this '{}' pipeline doesn't materialize transformation models (it replicates sources). Materialize the referenced model with a transformation pipeline first. ({adapter_msg})",
            pipeline.pipeline_type_str()
        )
    }
}

/// Target adapter name for any pipeline variant (preview reads the model's
/// compiled SQL, so the pipeline type doesn't matter — only its adapter does).
fn pipeline_target_adapter(pipeline: &PipelineConfig) -> String {
    match pipeline {
        PipelineConfig::Replication(r) => r.target.adapter.clone(),
        PipelineConfig::Transformation(t) => t.target.adapter.clone(),
        PipelineConfig::Quality(q) => q.target.adapter.clone(),
        PipelineConfig::Snapshot(s) => s.target.adapter.clone(),
        PipelineConfig::Load(l) => l.target.adapter.clone(),
    }
}

/// Wrap an arbitrary `SELECT` (or `WITH … SELECT`) so it always returns at
/// most `limit` rows, regardless of any inner `LIMIT`/`ORDER BY`.
///
/// The adapter's dialect shapes the limit (`TOP (n)` on SQL Server, which
/// also needs the inner query's CTEs lifted out of the derived table); an
/// adapter type with no known dialect keeps the `LIMIT` form.
fn wrap_with_limit(adapter_type: &str, inner: &str, limit: u32) -> String {
    match crate::registry::warehouse_dialect_for_type(adapter_type) {
        Some(dialect) => dialect.wrap_select_limited(inner, "rocky_preview", "*", u64::from(limit)),
        None => format!("SELECT * FROM ({inner}) AS rocky_preview LIMIT {limit}"),
    }
}

/// How a model's classified columns resolve against the masks in force for
/// this preview.
struct MaskResolution {
    /// Column → the strategy that will replace its value.
    masked: BTreeMap<String, MaskStrategy>,
    /// Classified columns with NO applicable strategy, as `(column, tag)`.
    /// Non-empty means the preview must refuse: returning them would hand the
    /// caller the raw values of a column the project classified (#2029).
    unresolved: Vec<(String, String)>,
}

/// Split a model's `[classification]` columns into "will be masked" and
/// "cannot be masked", given the strategies `resolve_mask_for_env` produced
/// and the operator's `[classifications.allow_unmasked]` list.
///
/// Three inputs, no I/O, so the four configurations a project can be in are
/// testable directly:
///
/// ```text
///   [mask] pii = "hash"        → masked      the tag has a workspace default
///   [mask] internal = "none"   → neither     raw ON PURPOSE: `none` is
///                                            "explicit identity (not a gap; a
///                                            policy decision)" in the config's
///                                            own words, and `inline_mask_expr`
///                                            returns no expression for it
///   [mask.prod] pii = "hash"   → UNRESOLVED  env overrides do not apply here,
///                                            and W004 stays silent about it
///   no [mask] entry            → UNRESOLVED  W004 warns, but warnings do not gate
///   allow_unmasked = ["pii"]   → neither     raw ON PURPOSE, the same list that
///                                            suppresses W004
/// ```
///
/// The distinction the refusal draws is **written down or not**, never
/// "masked or not": a tag an operator answered — with a strategy, with `none`,
/// or by listing it under `allow_unmasked` — is their decision to make. Only a
/// tag that resolves to *nothing here* is refused, because that is the case
/// where no one has said anything and the value would leave anyway.
fn resolve_classified_columns(
    classification: &BTreeMap<String, String>,
    masks: &BTreeMap<String, MaskStrategy>,
    allow_unmasked: &[String],
) -> MaskResolution {
    let allowed: std::collections::BTreeSet<&str> =
        allow_unmasked.iter().map(String::as_str).collect();
    let mut masked = BTreeMap::new();
    let mut unresolved = Vec::new();
    for (col, tag) in classification {
        match masks.get(tag) {
            // An explicit `none` is a policy decision, not a gap: the operator
            // wrote the entry and chose identity. Refusing it would break a
            // configuration the config reference documents.
            Some(MaskStrategy::None) => {}
            Some(&strat) => {
                masked.insert(col.clone(), strat);
            }
            _ if allowed.contains(tag.as_str()) => {}
            _ => unresolved.push((col.clone(), tag.clone())),
        }
    }
    MaskResolution { masked, unresolved }
}

/// The refusal for [`MaskResolution::unresolved`]: name every column and tag,
/// and both ways out — a `[mask]` strategy, or the explicit opt-out.
fn unresolved_masking_failure(model: &str, unresolved: &[(String, String)]) -> PreviewFailure {
    let columns: Vec<String> = unresolved
        .iter()
        .map(|(col, tag)| format!("{col} ({tag})"))
        .collect();
    let tags: std::collections::BTreeSet<&str> =
        unresolved.iter().map(|(_, tag)| tag.as_str()).collect();
    fail(
        "masking_unresolved",
        &format!(
            "model '{model}' classifies {n} column(s) whose tag resolves to no mask strategy \
             for this preview: {cols}. Previewing would return their raw values. Give {tag_list} \
             a strategy under `[mask]` — an entry under `[mask.<env>]` alone does not apply \
             here — or list the tag in `[classifications.allow_unmasked]` to return it unmasked \
             on purpose.",
            n = unresolved.len(),
            cols = columns.join(", "),
            tag_list = tags
                .iter()
                .map(|t| format!("`{t}`"))
                .collect::<Vec<_>>()
                .join(", "),
        ),
        Some(serde_json::json!({
            "columns": unresolved.iter().map(|(c, _)| c).collect::<Vec<_>>(),
            "tags": tags.iter().collect::<Vec<_>>(),
        })),
    )
}

/// Build a `LIMIT`-bounded masking projection over a model's ordered output
/// columns, replacing classified columns with their inline mask expression.
///
/// Returns `Err(columns)` listing the columns that can't be safely masked —
/// either the output schema couldn't be enumerated, a column name isn't a
/// simple identifier, a masked column is absent from the schema, or the
/// adapter has no mask expression for the strategy. The caller turns this into
/// a fail-safe `unmaskable_column` refusal rather than risk leaking.
fn build_masking_projection(
    inner: &str,
    ordered_cols: &[String],
    masked: &BTreeMap<String, MaskStrategy>,
    adapter_type: &str,
    limit: u32,
) -> Result<String, Vec<String>> {
    if ordered_cols.is_empty() {
        // Can't enumerate the output — refuse rather than `SELECT *` and leak.
        let mut cols: Vec<String> = masked.keys().cloned().collect();
        cols.sort();
        return Err(cols);
    }

    // A column name is quoted so a reserved word (`order`) stays usable. With
    // no dialect for the adapter type it is written as it is.
    let dialect = crate::registry::warehouse_dialect_for_type(adapter_type);
    let quoted = |col: &str| match &dialect {
        Some(dialect) => dialect.bare_column_identifier(col),
        None => col.to_string(),
    };

    let mut unmaskable: Vec<String> = Vec::new();
    let mut items: Vec<String> = Vec::with_capacity(ordered_cols.len());
    for col in ordered_cols {
        if rocky_sql::validation::validate_identifier(col).is_err() {
            // A non-simple identifier can't be interpolated safely.
            if masked.contains_key(col) {
                unmaskable.push(col.clone());
            }
            // Even untagged, we can't build a faithful projection — bail.
            unmaskable.push(col.clone());
            continue;
        }
        let column = quoted(col);
        match masked.get(col) {
            Some(&strat) => match inline_mask_expr(strat, &column, adapter_type) {
                Some(expr) => items.push(format!("{expr} AS {column}")),
                None => unmaskable.push(col.clone()),
            },
            None => items.push(column),
        }
    }
    // Every masked column must have appeared in the enumerated schema.
    for mcol in masked.keys() {
        if !ordered_cols.iter().any(|c| c == mcol) {
            unmaskable.push(mcol.clone());
        }
    }

    if !unmaskable.is_empty() {
        unmaskable.sort();
        unmaskable.dedup();
        return Err(unmaskable);
    }

    let list = items.join(", ");
    Ok(match dialect {
        Some(dialect) => dialect.wrap_select_limited(inner, "rocky_src", &list, u64::from(limit)),
        None => format!("SELECT {list} FROM ({inner}) AS rocky_src LIMIT {limit}"),
    })
}

/// Heuristic: does an adapter error look like a missing upstream table?
fn looks_like_missing_relation(msg: &str) -> bool {
    let m = msg.to_lowercase();
    m.contains("does not exist")
        || m.contains("no such table")
        || m.contains("cannot be resolved")
        || m.contains("not found")
        || (m.contains("table") && m.contains("exist"))
}

/// Heuristic: does an adapter error indicate a missing *catalog* (database)?
///
/// DuckDB 2.0 reports a missing catalog on a three-part name as a missing
/// two-part schema: `Table with name "nosuch.main.t" does not exist because
/// schema "nosuch.main" does not exist.` Rocky identifiers cannot contain a
/// `.`, so a dotted schema there names a missing catalog; an undotted one is
/// a missing schema, which `rocky run` can create. Other engines say
/// `Catalog "<name>" does not exist`; anchoring on the quote right after the
/// word `catalog` avoids matching DuckDB's `Catalog Error:` prefix. A missing
/// catalog is a target-config mismatch, not a not-yet-materialized state: on
/// DuckDB the catalog is the database file name and can't be created by
/// `rocky run`, so the `upstream_not_materialized` guidance would be wrong.
fn looks_like_missing_catalog(msg: &str) -> bool {
    let m = msg.to_lowercase();
    let named_catalog = (m.contains("does not exist") || m.contains("not found"))
        && (m.contains("catalog \"") || m.contains("catalog '"));
    let dotted_schema = m
        .split_once(" does not exist because schema \"")
        .and_then(|(_, rest)| rest.split_once('"'))
        .is_some_and(|(schema, tail)| schema.contains('.') && tail.starts_with(" does not exist."));
    named_catalog || dotted_schema
}

/// Map a failed preview query's error string to a structured `error_kind`.
///
/// A missing catalog is checked before the broader missing-relation heuristic so
/// a catalog-level failure isn't mislabelled `upstream_not_materialized` (which
/// tells the user to `rocky run`, advice that can't fix a catalog mismatch).
fn classify_query_error_kind(msg: &str) -> &'static str {
    if looks_like_missing_catalog(msg) {
        "missing_catalog"
    } else if looks_like_missing_relation(msg) {
        "upstream_not_materialized"
    } else {
        "execution_error"
    }
}

/// Why a preview refused, in the shape both callers need.
///
/// The CLI prints it as the `{"error_kind","message",…extra}` envelope the VS
/// Code extension reads; `GET /api/v1/models/{name}/rows` maps [`Self::kind`]
/// to a status code. It carries no printing of its own precisely so the two
/// cannot drift: one construction site, two renderings.
#[derive(Debug, Clone)]
pub struct PreviewFailure {
    /// The stable `error_kind` string. Part of the CLI's output contract —
    /// renaming one is a breaking change for the extension and for the route's
    /// status mapping alike.
    pub kind: String,
    /// The human message. The CLI puts it on stderr and in the envelope; the
    /// route puts it in the error envelope's `message`.
    pub message: String,
    /// Extra fields merged into the envelope beside `error_kind`/`message`.
    pub extra: Option<serde_json::Value>,
}

impl PreviewFailure {
    /// The envelope the CLI prints in `--output json` mode, byte for byte what
    /// the printing `err()` helper used to emit.
    fn envelope(&self) -> serde_json::Value {
        let mut obj = serde_json::Map::new();
        obj.insert(
            "error_kind".to_string(),
            serde_json::Value::String(self.kind.clone()),
        );
        obj.insert(
            "message".to_string(),
            serde_json::Value::String(self.message.clone()),
        );
        if let Some(serde_json::Value::Object(extra_map)) = self.extra.clone() {
            for (k, v) in extra_map {
                obj.insert(k, v);
            }
        }
        serde_json::Value::Object(obj)
    }
}

/// Build a [`PreviewFailure`]. Prints nothing: the caller decides how to
/// render it.
/// A model the preview route has admitted, with what the route needs next.
pub(crate) struct Admitted<'a> {
    pub(crate) model: &'a rocky_core::models::Model,
    /// The model's SQL with Rocky macros expanded.
    pub(crate) expanded: String,
    /// The macro set, kept for an ad-hoc selection that references macros.
    pub(crate) macro_defs: Vec<rocky_core::macros::MacroDef>,
}

/// The route's admission rules for a model, in one place: a valid name, a
/// model of the compiled project, not time-interval, free of compile errors,
/// and a single SELECT once macros are expanded. Every refusal is the same
/// envelope the route returns.
///
/// One derivation, on purpose. The review queue asks this before it offers a
/// sample (`ReviewQueueEntry::preview_model`), so what the queue says the
/// route would read is exactly what the route reads. A consumer that decided
/// from a name alone got it wrong both ways — a dotted model name the route
/// refuses, a target that is no model (#1815).
pub(crate) fn admit_model<'a>(
    result: &'a compile::CompileResult,
    models_dir: &Path,
    model: &str,
) -> std::result::Result<Admitted<'a>, PreviewFailure> {
    rocky_sql::validation::validate_identifier(model).map_err(|_| {
        fail(
            "invalid_model_name",
            &format!("invalid model name '{model}'"),
            None,
        )
    })?;
    let Some(m) = result
        .project
        .models
        .iter()
        .find(|m| m.config.name == model)
    else {
        return Err(fail(
            "model_not_found",
            &format!("model '{model}' not found in pipeline"),
            None,
        ));
    };

    // Guards.
    if matches!(m.config.strategy, StrategyConfig::TimeInterval { .. }) {
        return Err(fail(
            "unsupported_model_kind",
            &format!(
                "model '{model}' is a time-interval model; preview rows can't resolve partition placeholders"
            ),
            None,
        ));
    }
    let model_has_errors = m.sql.trim().is_empty()
        || result
            .diagnostics
            .iter()
            .any(|d| d.model == model && d.severity == Severity::Error);
    if model_has_errors {
        return Err(fail(
            "compile_error",
            &format!("model '{model}' has compile errors; fix them before previewing"),
            None,
        ));
    }

    // Expand Rocky macros (model.sql may contain unexpanded macro calls).
    let macros_dir = models_dir.join("../macros");
    let macro_defs = if macros_dir.is_dir() {
        rocky_core::macros::load_macros_from_dir(&macros_dir)
            .map_err(|e| fail("compile_error", &format!("macro load failed: {e}"), None))?
    } else {
        Vec::new()
    };
    let expanded = rocky_core::macros::expand_macros(&m.sql, &macro_defs).map_err(|e| {
        fail(
            "compile_error",
            &format!("macro expansion failed: {e}"),
            None,
        )
    })?;

    if !rocky_sql::parser::is_single_select(
        &expanded,
        result.project.target_dialects.parse_dialect(model),
    ) {
        return Err(fail(
            "unsupported_model_kind",
            &format!("model '{model}' did not compile to a single SELECT statement"),
            None,
        ));
    }
    Ok(Admitted {
        model: m,
        expanded,
        macro_defs,
    })
}

/// Refuse a preview that could run more than the one `SELECT` it shows.
///
/// A warehouse runs every statement of a string. A `;` must be provably inside
/// a string or comment, and a carriage return must be part of a `\r\n`: a lone
/// one ends a line comment on the warehouse but not in the parser.
fn refuse_a_second_statement(adapter_type: &str, sql: &str) -> Result<(), PreviewFailure> {
    let lone_return = sql.replace("\r\n", "\n").contains('\r');
    let unproven = sql.contains(';')
        && rocky_sql::parser::require_single_statement(
            sql,
            rocky_compiler::operand_check::OperandDialect::parse_dialect_of(adapter_type),
        )
        .is_err();
    // T-SQL needs no `;` between statements, and nests block comments where
    // the parser does not. So SQL Server text is scanned whether or not it
    // holds a `;`.
    let unscanned_tsql = adapter_type.eq_ignore_ascii_case("sqlserver")
        && rocky_sql::validation::reject_statement_terminator("the preview", sql).is_err();
    if lone_return || unproven || unscanned_tsql {
        return Err(fail(
            "unsupported_model_kind",
            "the preview SQL could not be shown to be one statement",
            None,
        ));
    }
    Ok(())
}

fn fail(kind: &str, message: &str, extra: Option<serde_json::Value>) -> PreviewFailure {
    PreviewFailure {
        kind: kind.to_string(),
        message: message.to_string(),
        extra,
    }
}

/// Minimal column-aligned table for the human (`--output table`) path.
fn print_table(out: &PreviewRowsOutput) {
    println!("{}", out.columns.join(" | "));
    for row in &out.rows {
        let cells: Vec<String> = row
            .iter()
            .map(|v| match v {
                serde_json::Value::Null => "NULL".to_string(),
                serde_json::Value::String(s) => s.clone(),
                other => other.to_string(),
            })
            .collect();
        println!("{}", cells.join(" | "));
    }
    let suffix = if out.truncated { " (truncated)" } else { "" };
    println!("({} rows{suffix})", out.row_count);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_is_local_adapter() {
        assert!(is_local_adapter("duckdb"));
        assert!(is_local_adapter("DuckDB"));
        assert!(!is_local_adapter("databricks"));
        assert!(!is_local_adapter("snowflake"));
    }

    /// The limit wrapper is text around user SQL. A selection that closes the
    /// wrapper early must not reach the warehouse: DuckDB runs every statement
    /// of a string. A lone carriage return ends a DuckDB line comment but not
    /// the parser's, so the parser alone reads one SELECT here.
    #[cfg(feature = "duckdb")]
    #[tokio::test]
    async fn preview_never_runs_a_second_statement_hidden_by_a_carriage_return() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("p.duckdb");
        {
            let conn = rocky_duckdb::DuckDbConnector::open(&db).unwrap();
            conn.execute_statement("CREATE TABLE victim (id INT)")
                .unwrap();
        }
        let config = dir.path().join("rocky.toml");
        std::fs::write(
            &config,
            format!(
                "[adapter]\ntype = \"duckdb\"\npath = '{}'\n\n\
                 [pipeline.p]\ntype = \"transformation\"\nmodels = \"models/**\"\n\n\
                 [pipeline.p.target.governance]\nauto_create_schemas = true\n",
                db.display()
            ),
        )
        .unwrap();
        let models = dir.path().join("models");
        std::fs::create_dir_all(&models).unwrap();
        std::fs::write(models.join("m.sql"), "SELECT 1 AS a\n").unwrap();
        std::fs::write(
            models.join("m.toml"),
            "name = \"m\"\n[target]\ncatalog = \"p\"\nschema = \"main\"\ntable = \"m\"\n",
        )
        .unwrap();
        let selection = dir.path().join("selection.sql");
        std::fs::write(
            &selection,
            "SELECT 1 AS a -- x\r) AS q; DROP TABLE victim; SELECT (1",
        )
        .unwrap();

        let result = compute_preview_rows(
            &config,
            "m",
            None,
            10,
            true,
            None,
            &models,
            Some(&selection),
            None,
        )
        .await;

        let conn = rocky_duckdb::DuckDbConnector::open(&db).unwrap();
        assert!(
            conn.execute_sql("SELECT * FROM victim").is_ok(),
            "the preview dropped a table: {result:?}"
        );
        assert!(result.is_err(), "the selection is refused: {result:?}");
    }

    /// DuckDB nests comments, so `SELECT 1 AS a` is inside a comment here and
    /// the selection is a `DELETE`. The gate must read it that way. Mutation
    /// that must turn this red: pass `ParseDialect::UNTARGETED` to
    /// `is_single_select` for a selection in `prepare_preview`.
    #[cfg(feature = "duckdb")]
    #[tokio::test]
    async fn the_selection_gate_reads_nested_comments_as_duckdb_does() {
        let dir = tempfile::tempdir().unwrap();
        let config = dir.path().join("rocky.toml");
        std::fs::write(
            &config,
            format!(
                "[adapter]\ntype = \"duckdb\"\npath = '{}'\n\n\
                 [pipeline.p]\ntype = \"transformation\"\nmodels = \"models/**\"\n\n\
                 [pipeline.p.target]\n",
                dir.path().join("p.duckdb").display()
            ),
        )
        .unwrap();
        let models = dir.path().join("models");
        std::fs::create_dir_all(&models).unwrap();
        std::fs::write(models.join("m.sql"), "SELECT 1 AS a\n").unwrap();
        std::fs::write(
            models.join("m.toml"),
            "name = \"m\"\n[target]\ncatalog = \"p\"\nschema = \"main\"\ntable = \"m\"\n",
        )
        .unwrap();
        let selection = dir.path().join("selection.sql");
        std::fs::write(&selection, "/* /* */ SELECT 1 AS a -- */ DELETE FROM m").unwrap();

        let failure = compute_preview_rows(
            &config,
            "m",
            None,
            10,
            true,
            None,
            &models,
            Some(&selection),
            None,
        )
        .await
        .expect_err("the selection is refused");

        assert_eq!(failure.kind, "unsupported_model_kind", "{failure:?}");
        assert_eq!(
            failure.message, "selection is not a single SELECT statement",
            "{failure:?}"
        );
    }

    /// Preview the one model `sql` in a DuckDB project.
    #[cfg(feature = "duckdb")]
    async fn preview_model(sql: &str) -> Result<PreviewRowsOutput, PreviewFailure> {
        let dir = tempfile::tempdir().unwrap();
        let config = dir.path().join("rocky.toml");
        std::fs::write(
            &config,
            format!(
                "[adapter]\ntype = \"duckdb\"\npath = '{}'\n\n\
                 [pipeline.p]\ntype = \"transformation\"\nmodels = \"models/**\"\n\n\
                 [pipeline.p.target]\n",
                dir.path().join("p.duckdb").display()
            ),
        )
        .unwrap();
        let models = dir.path().join("models");
        std::fs::create_dir_all(&models).unwrap();
        std::fs::write(models.join("m.sql"), sql).unwrap();
        std::fs::write(
            models.join("m.toml"),
            "name = \"m\"\n[target]\ncatalog = \"p\"\nschema = \"main\"\ntable = \"m\"\n",
        )
        .unwrap();
        compute_preview_rows(&config, "m", None, 10, true, None, &models, None, None).await
    }

    /// Without comment nesting this reads as a bare `SELECT`. Mutation that
    /// must turn this red: pass `ParseDialect::UNTARGETED` to
    /// `is_single_select` in `admit_model`.
    #[cfg(feature = "duckdb")]
    #[tokio::test]
    async fn the_model_gate_reads_nested_comments_as_duckdb_does() {
        let preview = preview_model("SELECT /* /* */ -- */ 1 AS a\n")
            .await
            .expect("DuckDB reads one SELECT");
        assert_eq!(preview.row_count, 1);
    }

    /// DuckDB reads `e';'` as one string. With no target it is a column `e`
    /// aliased twice, which does not parse, so the statement check would
    /// refuse it. A nested comment cannot show this: the lexical scan refuses
    /// one on every warehouse. Mutation that must turn this red: pass another
    /// adapter type to `refuse_a_second_statement` in `compute_preview_rows`,
    /// or `ParseDialect::UNTARGETED` to `require_single_statement` in it.
    #[cfg(feature = "duckdb")]
    #[tokio::test]
    async fn the_statement_check_reads_an_escape_string_as_duckdb_does() {
        let preview = preview_model("SELECT e';' AS a\n")
            .await
            .expect("DuckDB reads one statement");
        assert_eq!(preview.row_count, 1);
    }

    /// A nested block comment hides a quote from T-SQL but opens a string for
    /// the parser, so a second statement needs no `;` at all.
    #[test]
    fn sql_server_text_is_scanned_without_a_semicolon() {
        let hidden = "SELECT 1 AS a /* /* */ , ' */ ) AS q DROP TABLE victim \
                      SELECT * FROM (SELECT 1 AS b --'\n, 2 AS c";
        let sql = wrap_with_limit("sqlserver", hidden, 10);
        assert!(
            refuse_a_second_statement("sqlserver", &sql).is_err(),
            "{sql}"
        );
        let plain = wrap_with_limit("sqlserver", "SELECT a FROM t WHERE b = 'x' -- note\n", 10);
        assert!(
            refuse_a_second_statement("sqlserver", &plain).is_ok(),
            "{plain}"
        );
    }

    #[test]
    fn test_wrap_with_limit() {
        assert_eq!(
            wrap_with_limit("databricks", "SELECT a FROM t", 100),
            "SELECT * FROM (SELECT a FROM t) AS rocky_preview LIMIT 100"
        );
        // T-SQL: TOP, and the model's CTE lifted out of the derived table.
        assert_eq!(
            wrap_with_limit("sqlserver", "WITH x AS (SELECT 1 AS a) SELECT a FROM x", 5),
            "WITH x AS (SELECT 1 AS a\n)\nSELECT TOP (5) * FROM (\nSELECT a FROM x\n) AS rocky_preview"
        );
    }

    #[test]
    fn test_masking_projection_masks_tagged_column() {
        let masked = BTreeMap::from([("email".to_string(), MaskStrategy::Hash)]);
        let cols = vec!["id".to_string(), "email".to_string()];
        let sql = build_masking_projection("SELECT id, email FROM u", &cols, &masked, "duckdb", 50)
            .unwrap();
        assert!(sql.contains("\"id\","));
        assert!(sql.contains("sha256(CAST(\"email\" AS VARCHAR)) AS \"email\""));
        assert!(sql.ends_with("AS rocky_src LIMIT 50"));
    }

    #[test]
    fn test_masking_projection_passes_untagged() {
        let masked = BTreeMap::from([("email".to_string(), MaskStrategy::Redact)]);
        let cols = vec!["id".to_string(), "email".to_string(), "name".to_string()];
        let sql =
            build_masking_projection("SELECT * FROM u", &cols, &masked, "databricks", 10).unwrap();
        // Untagged columns pass through verbatim.
        assert!(sql.contains("SELECT `id`, '***' AS `email`, `name` FROM"));
    }

    #[test]
    fn test_masking_projection_quotes_a_reserved_word() {
        let masked = BTreeMap::from([("end".to_string(), MaskStrategy::Redact)]);
        let cols = vec!["order".to_string(), "end".to_string()];
        let sql =
            build_masking_projection("SELECT * FROM u", &cols, &masked, "duckdb", 10).unwrap();
        assert!(
            sql.contains("SELECT \"order\", '***' AS \"end\" FROM"),
            "{sql}"
        );
    }

    #[test]
    fn test_masking_projection_empty_schema_refuses() {
        let masked = BTreeMap::from([("email".to_string(), MaskStrategy::Hash)]);
        let err =
            build_masking_projection("SELECT * FROM u", &[], &masked, "duckdb", 10).unwrap_err();
        assert_eq!(err, vec!["email".to_string()]);
    }

    #[test]
    fn test_masking_projection_unsupported_dialect_refuses() {
        let masked = BTreeMap::from([("email".to_string(), MaskStrategy::Hash)]);
        let cols = vec!["id".to_string(), "email".to_string()];
        // BigQuery has no inline Hash expression yet → fail-safe refusal.
        let err =
            build_masking_projection("SELECT id, email FROM u", &cols, &masked, "bigquery", 10)
                .unwrap_err();
        assert_eq!(err, vec!["email".to_string()]);
    }

    #[test]
    fn test_masking_projection_missing_masked_column_refuses() {
        // A masked column that the typed schema doesn't contain → refuse.
        let masked = BTreeMap::from([("ssn".to_string(), MaskStrategy::Hash)]);
        let cols = vec!["id".to_string(), "email".to_string()];
        let err = build_masking_projection("SELECT id, email FROM u", &cols, &masked, "duckdb", 10)
            .unwrap_err();
        assert_eq!(err, vec!["ssn".to_string()]);
    }

    #[test]
    fn test_looks_like_missing_relation() {
        assert!(looks_like_missing_relation(
            "Catalog Error: Table with name stg_orders does not exist!"
        ));
        assert!(looks_like_missing_relation("no such table: foo"));
        assert!(!looks_like_missing_relation("syntax error near SELECT"));
    }

    #[test]
    fn test_looks_like_missing_catalog() {
        assert!(looks_like_missing_catalog(
            "DuckDB error: Binder Error: Catalog \"main\" does not exist!"
        ));
        // A missing *table* carries a `Catalog Error:` prefix but names the
        // table, not a catalog — must not be misread as a missing catalog.
        assert!(!looks_like_missing_catalog(
            "Catalog Error: Table with name stg_orders does not exist!"
        ));
        assert!(!looks_like_missing_catalog("syntax error near SELECT"));
        // DuckDB 2.0's wording for a missing catalog on a three-part name.
        assert!(looks_like_missing_catalog(
            "DuckDB error: Catalog Error: Table with name \"nosuch.main.t\" does not exist \
             because schema \"nosuch.main\" does not exist."
        ));
        // A missing schema in an attached catalog is not a missing catalog.
        assert!(!looks_like_missing_catalog(
            "DuckDB error: Catalog Error: Table with name \"nosch.t\" does not exist \
             because schema \"nosch\" does not exist."
        ));
    }

    /// The classifier reads the text real DuckDB 2.0 produces, not a
    /// hand-written copy of it.
    #[cfg(feature = "duckdb")]
    #[test]
    fn a_live_duckdb_missing_catalog_classifies_as_missing_catalog() {
        let db = rocky_duckdb::DuckDbConnector::in_memory().unwrap();
        let catalog = db.execute_sql("SELECT * FROM nosuch.main.t").unwrap_err();
        assert_eq!(
            classify_query_error_kind(&catalog.to_string()),
            "missing_catalog"
        );
        let schema = db.execute_sql("SELECT * FROM memory.nosch.t").unwrap_err();
        assert_eq!(
            classify_query_error_kind(&schema.to_string()),
            "upstream_not_materialized"
        );
        let table = db
            .execute_sql("SELECT * FROM memory.main.nope")
            .unwrap_err();
        assert_eq!(
            classify_query_error_kind(&table.to_string()),
            "upstream_not_materialized"
        );
    }

    #[test]
    fn test_classify_query_error_kind() {
        // A missing catalog must win over the broader missing-relation match.
        assert_eq!(
            classify_query_error_kind(
                "DuckDB error: Binder Error: Catalog \"main\" does not exist!"
            ),
            "missing_catalog"
        );
        assert_eq!(
            classify_query_error_kind("Catalog Error: Table with name stg_orders does not exist!"),
            "upstream_not_materialized"
        );
        assert_eq!(
            classify_query_error_kind("syntax error near SELECT"),
            "execution_error"
        );
    }

    /// Every configuration a classified column can be in, and what the
    /// preview does about it (#2029). The second row is the one that used to
    /// return raw values with no signal anywhere: an env-only `[mask.prod]`
    /// entry does not reach `resolve_mask_for_env(None)`, and W004 counts it
    /// as covering the tag, so the compiler says nothing either.
    #[test]
    fn a_classified_column_is_masked_allowed_or_refused_never_silently_raw() {
        let classification: BTreeMap<String, String> = [("email".to_string(), "pii".to_string())]
            .into_iter()
            .collect();

        // 1. A workspace default → masked.
        let masks: BTreeMap<String, MaskStrategy> = [("pii".to_string(), MaskStrategy::Hash)]
            .into_iter()
            .collect();
        let r = resolve_classified_columns(&classification, &masks, &[]);
        assert_eq!(r.masked.get("email"), Some(&MaskStrategy::Hash));
        assert!(r.unresolved.is_empty());

        // 2. `[mask.prod]` only: `resolve_mask_for_env(None)` yields nothing,
        //    so the column is refused rather than returned raw.
        let r = resolve_classified_columns(&classification, &BTreeMap::new(), &[]);
        assert!(r.masked.is_empty());
        assert_eq!(r.unresolved, vec![("email".to_string(), "pii".to_string())]);

        // 3. An explicit `none` is a POLICY DECISION, not a gap — the config
        //    reference says so in those words — so the rows come back, and the
        //    column is neither masked nor refused. THIS is the row that bounds
        //    the guard from above: every other assertion here is "is refused",
        //    and a guard that refuses more satisfies all of them.
        //    `04-governance/05-classification-masking-compliance` ships exactly
        //    this shape (`internal = "none"` with `region = "internal"`), so
        //    refusing it would break a documented example.
        let none: BTreeMap<String, MaskStrategy> = [("pii".to_string(), MaskStrategy::None)]
            .into_iter()
            .collect();
        let r = resolve_classified_columns(&classification, &none, &[]);
        assert!(
            r.masked.is_empty() && r.unresolved.is_empty(),
            "an explicit `none` is the operator's decision; the preview must return the rows"
        );

        // 4. The operator's explicit opt-out: raw on purpose, no refusal.
        let r = resolve_classified_columns(&classification, &BTreeMap::new(), &["pii".to_string()]);
        assert!(r.masked.is_empty());
        assert!(
            r.unresolved.is_empty(),
            "`[classifications.allow_unmasked]` is a deliberate choice, not an omission"
        );

        // An unclassified column is never either.
        let r = resolve_classified_columns(&BTreeMap::new(), &masks, &[]);
        assert!(r.masked.is_empty() && r.unresolved.is_empty());
    }

    /// The refusal names every column, every tag, and both ways out — an
    /// operator reading it must not have to guess which knob applies.
    #[test]
    fn the_unresolved_masking_refusal_names_the_columns_and_both_remedies() {
        let unresolved = vec![
            ("email".to_string(), "pii".to_string()),
            ("ssn".to_string(), "secret".to_string()),
        ];
        let failure = unresolved_masking_failure("dim_customer", &unresolved);
        assert_eq!(failure.kind, "masking_unresolved");
        for needle in [
            "dim_customer",
            "email (pii)",
            "ssn (secret)",
            "`[mask.<env>]` alone does not apply",
            "allow_unmasked",
        ] {
            assert!(
                failure.message.contains(needle),
                "the refusal must name {needle}: {}",
                failure.message
            );
        }
        let extra = failure.extra.expect("the envelope carries the columns");
        assert_eq!(extra["columns"], serde_json::json!(["email", "ssn"]));
        assert_eq!(extra["tags"], serde_json::json!(["pii", "secret"]));
    }

    /// Parse a `rocky.toml` body into its single pipeline config.
    fn single_pipeline(toml_body: &str) -> rocky_core::config::PipelineConfig {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("rocky.toml");
        std::fs::write(&path, toml_body).unwrap();
        let cfg = rocky_core::config::load_rocky_config(&path).unwrap();
        let (_, pipeline) = registry::resolve_pipeline(&cfg, None).unwrap();
        pipeline.clone()
    }

    /// Transformation pipeline → `rocky run` *does* materialize models, so the
    /// "run upstream models first" advice is correct.
    #[test]
    fn upstream_message_transformation_advises_run() {
        let pipeline = single_pipeline(
            "[adapter]\ntype = \"duckdb\"\npath = \"x.duckdb\"\n\n\
             [pipeline.t]\ntype = \"transformation\"\n\n\
             [pipeline.t.target]\nadapter = \"default\"\n",
        );
        let msg = upstream_not_materialized_message(&pipeline, "Catalog Error: no such table");
        assert!(
            msg.contains("run upstream models first (`rocky run`)"),
            "{msg}"
        );
    }

    /// Replication pipeline → `rocky run` copies sources, it doesn't build
    /// models, so it must NOT advise `rocky run` for a missing model.
    #[test]
    fn upstream_message_replication_does_not_advise_run() {
        let pipeline = single_pipeline(
            "[adapter]\ntype = \"duckdb\"\npath = \"x.duckdb\"\n\n\
             [pipeline.r]\ntype = \"replication\"\n\n\
             [pipeline.r.source.schema_pattern]\nprefix = \"raw__\"\nseparator = \"__\"\ncomponents = [\"source\"]\n\n\
             [pipeline.r.target]\ncatalog_template = \"c\"\nschema_template = \"s__{source}\"\n",
        );
        let msg = upstream_not_materialized_message(&pipeline, "Catalog Error: no such table");
        assert!(!msg.contains("run upstream models first"), "{msg}");
        assert!(msg.contains("replicates sources"), "{msg}");
        assert!(msg.contains("replication"), "{msg}");
    }
}
