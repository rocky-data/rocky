//! `rocky freshness` — check source and model freshness against the warehouse.
//!
//! dbt's `source freshness`, for Rocky's transformation pipelines. Two inputs:
//!
//! - **Sources.** Every `[[pipeline.<name>.sources]]` entry with a
//!   `freshness` block. Rocky reads `MAX(loaded_at_field)` (narrowed by the
//!   optional `filter`) and grades its age against `warn_after` /
//!   `error_after`.
//! - **Models.** Every model with a `[freshness]` block. With a
//!   `time_column`, Rocky reads `MAX(time_column)` from the model's target
//!   table. Without one, it reads the model's last successful build from the
//!   state store. The model's `warn_after` / `error_after` levels grade it, as
//!   for a source (a deprecated `max_lag_seconds` is one of the two levels).
//!
//! ```text
//!   age = now - max_loaded_at
//!   age > error_after  -> error          (exit 1)
//!   age > warn_after   -> warn           (exit 0)
//!   otherwise          -> pass
//!   query/config fails -> runtime_error  (exit 1)
//!   no rows            -> worst configured threshold (never loaded)
//! ```
//!
//! Read-only: nothing is written to the warehouse or the state store.

use std::collections::{BTreeSet, HashMap};
use std::path::Path;

use anyhow::{Context, Result};
use chrono::{DateTime, Utc};
use schemars::JsonSchema;
use serde::Serialize;

use rocky_core::config::{PipelineConfig, RockyConfig, TransformationPipelineConfig};
use rocky_core::source_freshness::{
    FreshnessStatus, FreshnessThresholds, PipelineSourceConfig, evaluate,
    generate_max_loaded_at_sql, parse_loaded_at_cell_for,
};
use rocky_core::traits::WarehouseAdapter;

use super::history::with_request_scoped_store;
use super::warehouse_read::{ReadRouteError, WarehouseAccess};
use crate::output::print_json;
use crate::registry::AdapterRegistry;

/// JSON output for `rocky freshness`.
#[derive(Debug, Serialize, JsonSchema)]
pub struct FreshnessOutput {
    pub version: String,
    pub command: String,
    /// The instant every age was measured against.
    pub checked_at: DateTime<Utc>,
    /// One entry per declared source freshness block.
    pub sources: Vec<FreshnessCheckResult>,
    /// One entry per model `[freshness]` block.
    pub models: Vec<FreshnessCheckResult>,
    pub summary: FreshnessSummary,
    /// What the report could not check. One entry per transformation
    /// pipeline whose models directory does not exist, unless the pipeline
    /// sets `allow_empty_models = true`. Omitted when empty.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub warnings: Vec<String>,
}

/// Counts per status across `sources` and `models`.
#[derive(Debug, Default, Serialize, JsonSchema, PartialEq, Eq)]
pub struct FreshnessSummary {
    pub pass: usize,
    pub warn: usize,
    pub error: usize,
    pub runtime_error: usize,
}

/// One freshness check.
#[derive(Debug, Serialize, JsonSchema)]
pub struct FreshnessCheckResult {
    /// Source `schema.table` (or `catalog.schema.table`), or the model name.
    pub name: String,
    /// The pipeline that declares the source or loads the model.
    pub pipeline: String,
    /// The table the measurement was taken from (`catalog.schema.table`).
    pub table: String,
    /// The column read with `MAX(..)`. `None` when the measurement is the
    /// model's last successful build from the state store.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub loaded_at_field: Option<String>,
    /// Where `max_loaded_at` came from: `warehouse` or `state_store`.
    pub measured_from: String,
    /// The newest load time seen. `None` when the table is empty, every value
    /// is NULL, the model was never built, or the check could not run.
    pub max_loaded_at: Option<DateTime<Utc>>,
    /// `checked_at - max_loaded_at`, in seconds. Negative when the newest
    /// load time is in the future (clock skew).
    pub age_seconds: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub warn_after_seconds: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error_after_seconds: Option<u64>,
    /// `pass`, `warn`, `error`, or `runtime_error`.
    pub status: FreshnessStatus,
    /// Why the status is what it is, when that is not just the age.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
}

impl FreshnessOutput {
    /// True when any check is `error` or `runtime_error`.
    pub fn has_failures(&self) -> bool {
        self.summary.error > 0 || self.summary.runtime_error > 0
    }
}

/// Execute `rocky freshness`.
///
/// Prints the report, then fails (exit 1) when any check is `error` or
/// `runtime_error`. `warn` alone exits 0.
pub async fn run_freshness(
    config_path: &Path,
    state_path: &Path,
    pipeline: Option<&str>,
    output_json: bool,
) -> Result<()> {
    let cfg = rocky_core::config::load_rocky_config(config_path)
        .with_context(|| format!("failed to load config from {}", config_path.display()))?;
    let output = freshness_output(&cfg, config_path, state_path, pipeline, Utc::now()).await?;

    if output_json {
        print_json(&output)?;
    } else {
        render_text(&output);
    }

    if output.has_failures() {
        anyhow::bail!(
            "freshness check failed: {} error, {} runtime_error",
            output.summary.error,
            output.summary.runtime_error
        );
    }
    Ok(())
}

/// Build the report with `now` injected (the clock seam the tests use).
pub async fn freshness_output(
    cfg: &RockyConfig,
    config_path: &Path,
    state_path: &Path,
    pipeline: Option<&str>,
    now: DateTime<Utc>,
) -> Result<FreshnessOutput> {
    let pipelines = selected_pipelines(cfg, pipeline)?;
    let registry = AdapterRegistry::from_config(cfg)?;
    let plan = plan_freshness(cfg, config_path, pipelines)?;
    check_planned(
        plan,
        &registry,
        Builds::Store(state_path),
        WarehouseAccess::Cli,
        now,
    )
    .await
}

/// [`freshness_output`] for `GET /api/v1/freshness`.
///
/// The consent gate and the read-only adapters come from
/// [`WarehouseAccess::registry`]. Every state-store fact is read under
/// `store_access` and the store is dropped BEFORE the first warehouse query,
/// so a slow warehouse never holds the state lock. A busy store is an error,
/// not a `runtime_error` row.
pub(crate) async fn freshness_read(
    access: WarehouseAccess,
    config_path: &Path,
    state_path: &Path,
    pipeline: Option<&str>,
    store_access: std::sync::Arc<tokio::sync::Semaphore>,
    now: DateTime<Utc>,
) -> Result<FreshnessOutput> {
    let cfg = rocky_core::config::load_rocky_config(config_path)
        .with_context(|| format!("failed to load config from {}", config_path.display()))?;
    let pipelines = selected_pipelines(&cfg, pipeline)
        .map_err(|e| anyhow::Error::new(ReadRouteError::Pipeline(format!("{e:#}"))))?;
    let plan = plan_freshness(&cfg, config_path, pipelines)?;
    let registry = access.registry(&cfg, &plan.adapters(), "freshness")?;

    let keys = plan.build_keys();
    let builds = if keys.is_empty() {
        LastBuilds::new()
    } else {
        let _held = store_access.acquire_owned().await?;
        with_request_scoped_store(state_path, |store| Ok(read_last_builds(store, &keys)))?
    };

    check_planned(plan, &registry, Builds::Read(&builds), access, now).await
}

fn selected_pipelines<'a>(
    cfg: &'a RockyConfig,
    pipeline: Option<&'a str>,
) -> Result<Vec<(&'a str, &'a TransformationPipelineConfig)>> {
    let pipelines = match pipeline {
        Some(name) => {
            let p = cfg
                .pipelines
                .get(name)
                .with_context(|| format!("pipeline '{name}' not found in config"))?;
            let tx = p.as_transformation().with_context(|| {
                format!(
                    "pipeline '{name}' is type '{}', but `rocky freshness` checks transformation \
                     pipelines (replication pipelines enforce freshness through \
                     `[checks.freshness]` during `rocky run`)",
                    p.pipeline_type_str()
                )
            })?;
            vec![(name, tx)]
        }
        None => cfg
            .pipelines
            .iter()
            .filter_map(|(n, p)| match p {
                PipelineConfig::Transformation(tx) => Some((n.as_str(), tx.as_ref())),
                _ => None,
            })
            .collect(),
    };
    Ok(pipelines)
}

/// What one pipeline has to check.
struct PlannedPipeline {
    name: String,
    target_adapter: String,
    sources: Vec<PipelineSourceConfig>,
    models: Vec<rocky_core::models::Model>,
}

/// Every check the report will run, read from config and model files only.
struct FreshnessPlan {
    pipelines: Vec<PlannedPipeline>,
    warnings: Vec<String>,
}

impl FreshnessPlan {
    /// Every adapter a check can query: each pipeline's target adapter and
    /// each model's `adapter` override.
    fn adapters(&self) -> BTreeSet<String> {
        self.pipelines
            .iter()
            .flat_map(|p| {
                std::iter::once(p.target_adapter.clone())
                    .chain(p.models.iter().filter_map(|m| m.config.adapter.clone()))
            })
            .collect()
    }

    /// `(model name, target table)` of every model, the two keys run history
    /// can file its builds under.
    fn build_keys(&self) -> Vec<(String, String)> {
        self.pipelines
            .iter()
            .flat_map(|p| &p.models)
            .map(|m| (m.config.name.clone(), m.config.target.table.clone()))
            .collect()
    }
}

fn plan_freshness(
    cfg: &RockyConfig,
    config_path: &Path,
    pipelines: Vec<(&str, &TransformationPipelineConfig)>,
) -> Result<FreshnessPlan> {
    let mut planned = Vec::new();
    // Two pipelines may load the same models directory; check each model once.
    let mut seen_models: std::collections::HashSet<String> = std::collections::HashSet::new();
    let mut warnings = Vec::new();
    for (name, tx) in pipelines {
        let sources: Vec<PipelineSourceConfig> = tx
            .sources
            .iter()
            .filter(|s| s.freshness.is_some())
            .cloned()
            .collect();
        let mut models = load_models_with_freshness(cfg, name, tx, config_path, &mut warnings)?;
        models.retain(|m| seen_models.insert(m.config.name.clone()));
        if sources.is_empty() && models.is_empty() {
            continue;
        }
        planned.push(PlannedPipeline {
            name: name.to_string(),
            target_adapter: tx.target.adapter.clone(),
            sources,
            models,
        });
    }
    Ok(FreshnessPlan {
        pipelines: planned,
        warnings,
    })
}

/// A model's newest successful production build, or why history could not be
/// read, keyed by model name.
type LastBuilds = HashMap<String, std::result::Result<Option<DateTime<Utc>>, String>>;

fn read_last_builds(
    store: &rocky_core::state::StateStore,
    keys: &[(String, String)],
) -> LastBuilds {
    keys.iter()
        .map(|(model, table)| {
            let last = last_production_build(store, [model.as_str(), table.as_str()])
                .map_err(|e| format!("could not read run history: {e}"));
            (model.clone(), last)
        })
        .collect()
}

/// Where [`check_planned`] gets a model's last build.
enum Builds<'a> {
    /// Open the state store when the first model needs it (the CLI).
    Store(&'a Path),
    /// Read before any warehouse query (the route).
    Read(&'a LastBuilds),
}

async fn check_planned(
    plan: FreshnessPlan,
    registry: &AdapterRegistry,
    builds: Builds<'_>,
    access: WarehouseAccess,
    now: DateTime<Utc>,
) -> Result<FreshnessOutput> {
    let mut sources = Vec::new();
    let mut models = Vec::new();

    for planned in &plan.pipelines {
        let name = planned.name.as_str();
        let default_adapter = registry
            .warehouse_adapter(&planned.target_adapter)
            .with_context(|| format!("pipeline '{name}': no warehouse adapter"))?;

        for source in &planned.sources {
            access.check_deadline()?;
            sources.push(check_source(default_adapter.as_ref(), access, name, source, now).await);
        }

        let mut store: Option<rocky_core::state::StateStore> = None;
        for model in &planned.models {
            access.check_deadline()?;
            let adapter = match &model.config.adapter {
                Some(a) => match registry.warehouse_adapter(a) {
                    Ok(a) => a,
                    Err(e) => {
                        models.push(model_runtime_error(name, model, format!("{e:#}")));
                        continue;
                    }
                },
                None => default_adapter.clone(),
            };
            let freshness = model
                .config
                .freshness
                .as_ref()
                .expect("filtered to freshness");
            let mut fallback_reason = None;
            if freshness.time_column.is_some() {
                let result = check_model_column(adapter.as_ref(), access, name, model, now).await;
                // An inherited `time_column` (from `_defaults.toml` or the
                // project `[freshness]`) was not written for this model and may
                // not exist on it. Fall back to the last successful build
                // rather than report a runtime error the model never asked for.
                if result.status != FreshnessStatus::RuntimeError || freshness.declared_in_sidecar {
                    models.push(result);
                    continue;
                }
                fallback_reason = result.message;
            }
            let last_built = match &builds {
                Builds::Read(read) => read
                    .get(&model.config.name)
                    .cloned()
                    .unwrap_or_else(|| Err("run history was not read".to_string())),
                Builds::Store(state_path) => {
                    if store.is_none() {
                        store = Some(
                            rocky_core::state::StateStore::open_read_only_or_empty(state_path)
                                .with_context(|| {
                                    format!("failed to open state store {}", state_path.display())
                                })?,
                        );
                    }
                    last_production_build(
                        store.as_ref().expect("opened above"),
                        [
                            model.config.name.as_str(),
                            model.config.target.table.as_str(),
                        ],
                    )
                    .map_err(|e| format!("could not read run history: {e}"))
                }
            };
            let mut result = check_model_state(last_built, name, model, now);
            if let Some(reason) = fallback_reason {
                result.message = Some(format!(
                    "inherited time_column could not be read ({reason}); measured the last \
                     successful build instead{}",
                    result
                        .message
                        .as_deref()
                        .map(|m| format!(": {m}"))
                        .unwrap_or_default()
                ));
            }
            models.push(result);
        }
    }

    let mut summary = FreshnessSummary::default();
    for r in sources.iter().chain(models.iter()) {
        match r.status {
            FreshnessStatus::Pass => summary.pass += 1,
            FreshnessStatus::Warn => summary.warn += 1,
            FreshnessStatus::Error => summary.error += 1,
            FreshnessStatus::RuntimeError => summary.runtime_error += 1,
        }
    }

    Ok(FreshnessOutput {
        version: env!("CARGO_PKG_VERSION").to_string(),
        command: "freshness".to_string(),
        checked_at: now,
        sources,
        models,
        summary,
        warnings: plan.warnings,
    })
}

/// The models of pipeline `name` that declare freshness. A models directory
/// that does not exist gives none, and adds a warning unless the pipeline
/// sets `allow_empty_models = true`: `rocky run` fails on it, so the report
/// must not read as "no model declares freshness".
fn load_models_with_freshness(
    cfg: &RockyConfig,
    name: &str,
    tx: &TransformationPipelineConfig,
    config_path: &Path,
    warnings: &mut Vec<String>,
) -> Result<Vec<rocky_core::models::Model>> {
    let dir = match crate::models_loader::locate_models_dir(&tx.models, config_path)? {
        crate::models_loader::ModelsDir::Present(dir) => dir,
        crate::models_loader::ModelsDir::Absent(dir) => {
            if !tx.allow_empty_models {
                warnings.push(crate::models_loader::missing_models_dir_warning(
                    &dir,
                    name,
                    "no model freshness was checked for it",
                ));
            }
            return Ok(Vec::new());
        }
    };
    let glob = crate::models_loader::resolved_models_glob(&tx.models, config_path);
    let mut models =
        crate::models_loader::load_project_models_matching(&dir, &glob, Some(&cfg.freshness))?;
    // An ephemeral model has no table to measure: its consumers inline it.
    models.retain(|m| {
        m.config.freshness.is_some()
            && !matches!(
                m.config.strategy,
                rocky_core::models::StrategyConfig::Ephemeral
            )
    });
    models.sort_by(|a, b| a.config.name.cmp(&b.config.name));
    Ok(models)
}

/// One `MAX(field)` read: `(Some(max) | None for no rows, message)`.
///
/// A route gets fixed text in place of a warehouse error or a column value.
async fn read_max(
    adapter: &dyn WarehouseAdapter,
    access: WarehouseAccess,
    catalog: &str,
    schema: &str,
    table: &str,
    field: &str,
    filter: Option<&str>,
) -> Result<(Option<DateTime<Utc>>, Option<String>), String> {
    let sql = generate_max_loaded_at_sql(catalog, schema, table, field, filter, adapter.dialect())?;
    let result = adapter.execute_query(&sql).await.map_err(|e| {
        match (access, access.sealed_refusal(&e.to_string())) {
            (_, Some(why)) => format!("the freshness query failed: {why}"),
            (WarehouseAccess::Cli, None) => format!("the freshness query failed: {e}"),
            (WarehouseAccess::ReadRoute { .. }, None) if adapter.is_missing_object_error(&e) => {
                "the freshness query failed: the table does not exist".to_string()
            }
            (WarehouseAccess::ReadRoute { .. }, None) => {
                "the freshness query failed; run `rocky freshness` on the server for the error"
                    .to_string()
            }
        }
    })?;
    let row = result
        .rows
        .first()
        .ok_or_else(|| "the freshness query returned no rows".to_string())?;
    let count = rocky_core::checks::cell_as_u64(row.first());
    let cell = row
        .get(1)
        .ok_or_else(|| "the freshness query returned a row without its MAX cell".to_string())?;
    if cell.is_null() {
        let why = match count {
            Some(0) => "no rows to measure: the table is empty (or `filter` matched none)",
            _ => "every value of the column is NULL",
        };
        return Ok((None, Some(why.to_string())));
    }
    let text = match cell {
        serde_json::Value::String(s) => s.clone(),
        other => other.to_string(),
    };
    parse_loaded_at_cell_for(adapter.dialect().name(), &text)
        .map(|ts| (Some(ts), None))
        .ok_or_else(|| {
            let value = match access {
                WarehouseAccess::Cli => text.as_str(),
                WarehouseAccess::ReadRoute { .. } => "the newest value",
            };
            format!("could not read {value} as a timestamp; use a DATE or TIMESTAMP column")
        })
}

fn qualified(catalog: &str, schema: &str, table: &str) -> String {
    if catalog.is_empty() {
        format!("{schema}.{table}")
    } else {
        format!("{catalog}.{schema}.{table}")
    }
}

async fn check_source(
    adapter: &dyn WarehouseAdapter,
    access: WarehouseAccess,
    pipeline: &str,
    source: &PipelineSourceConfig,
    now: DateTime<Utc>,
) -> FreshnessCheckResult {
    let freshness = source
        .freshness
        .as_ref()
        .expect("filtered to declared freshness");
    let mut result = FreshnessCheckResult {
        name: source.full_name(),
        pipeline: pipeline.to_string(),
        table: qualified(&source.catalog, &source.schema, &source.table),
        loaded_at_field: Some(freshness.loaded_at_field.clone()),
        measured_from: "warehouse".to_string(),
        max_loaded_at: None,
        age_seconds: None,
        warn_after_seconds: None,
        error_after_seconds: None,
        status: FreshnessStatus::RuntimeError,
        message: None,
    };
    let thresholds = match freshness.validate() {
        Ok(t) => t,
        Err(problems) => {
            result.message = Some(format!(
                "invalid freshness config (E050): {}",
                problems
                    .iter()
                    .map(ToString::to_string)
                    .collect::<Vec<_>>()
                    .join("; ")
            ));
            return result;
        }
    };
    result.warn_after_seconds = thresholds.warn_after_seconds;
    result.error_after_seconds = thresholds.error_after_seconds;
    let read = read_max(
        adapter,
        access,
        &source.catalog,
        &source.schema,
        &source.table,
        &freshness.loaded_at_field,
        freshness.filter.as_deref(),
    )
    .await;
    grade(&mut result, read, now, &thresholds);
    result
}

fn model_shell(pipeline: &str, model: &rocky_core::models::Model) -> FreshnessCheckResult {
    let t = &model.config.target;
    let thresholds = model
        .config
        .freshness
        .as_ref()
        .map(rocky_core::models::ModelFreshnessConfig::thresholds)
        .unwrap_or_default();
    FreshnessCheckResult {
        name: model.config.name.clone(),
        pipeline: pipeline.to_string(),
        table: qualified(&t.catalog, &t.schema, &t.table),
        loaded_at_field: model
            .config
            .freshness
            .as_ref()
            .and_then(|f| f.time_column.clone()),
        measured_from: "warehouse".to_string(),
        max_loaded_at: None,
        age_seconds: None,
        warn_after_seconds: thresholds.warn_after_seconds,
        error_after_seconds: thresholds.error_after_seconds,
        status: FreshnessStatus::RuntimeError,
        message: None,
    }
}

fn model_runtime_error(
    pipeline: &str,
    model: &rocky_core::models::Model,
    message: String,
) -> FreshnessCheckResult {
    let mut r = model_shell(pipeline, model);
    r.message = Some(message);
    r
}

async fn check_model_column(
    adapter: &dyn WarehouseAdapter,
    access: WarehouseAccess,
    pipeline: &str,
    model: &rocky_core::models::Model,
    now: DateTime<Utc>,
) -> FreshnessCheckResult {
    let freshness = model
        .config
        .freshness
        .as_ref()
        .expect("filtered to freshness");
    let column = freshness.time_column.as_deref().expect("checked by caller");
    let thresholds = freshness.thresholds();
    let t = &model.config.target;
    let mut result = model_shell(pipeline, model);
    let read = read_max(
        adapter, access, &t.catalog, &t.schema, &t.table, column, None,
    )
    .await;
    grade(&mut result, read, now, &thresholds);
    result
}

/// The newest successful build of a model by a production run (#2201).
///
/// Run history keys an execution by the model name, or by the target table
/// (the last asset-key component), so every key is searched. A shadow or
/// branch run built somewhere other than the production target, so its
/// build never makes the production model fresh. A run recorded before
/// runs carried a scope counts, as in the other reporting readers.
fn last_production_build<'a>(
    store: &rocky_core::state::StateStore,
    keys: impl IntoIterator<Item = &'a str>,
) -> Result<Option<DateTime<Utc>>, rocky_core::state::StateError> {
    let mut last_built: Option<DateTime<Utc>> = None;
    for key in keys {
        let history = store.get_model_history_matching(key, 50, |r| {
            r.counts_as_production(rocky_core::state::UnrecordedScope::Count)
        })?;
        let newest = history
            .iter()
            .filter(|e| e.status == "success")
            .map(|e| e.finished_at)
            .max();
        last_built = last_built.max(newest);
    }
    Ok(last_built)
}

/// Without a `time_column`, a model is as fresh as its last successful build.
fn check_model_state(
    last_built: std::result::Result<Option<DateTime<Utc>>, String>,
    pipeline: &str,
    model: &rocky_core::models::Model,
    now: DateTime<Utc>,
) -> FreshnessCheckResult {
    let freshness = model
        .config
        .freshness
        .as_ref()
        .expect("filtered to freshness");
    let thresholds = freshness.thresholds();
    let mut result = model_shell(pipeline, model);
    result.measured_from = "state_store".to_string();
    result.loaded_at_field = None;
    let last_built = match last_built {
        Ok(t) => t,
        Err(message) => {
            result.message = Some(message);
            return result;
        }
    };
    let read = Ok((
        last_built,
        last_built
            .is_none()
            .then(|| "no successful build recorded in the state store".to_string()),
    ));
    grade(&mut result, read, now, &thresholds);
    result
}

fn grade(
    result: &mut FreshnessCheckResult,
    read: Result<(Option<DateTime<Utc>>, Option<String>), String>,
    now: DateTime<Utc>,
    thresholds: &FreshnessThresholds,
) {
    match read {
        Ok((max, message)) => {
            let (status, age) = evaluate(max, now, thresholds);
            result.max_loaded_at = max;
            result.age_seconds = age;
            result.status = status;
            result.message = message.or_else(|| {
                age.filter(|a| *a < 0).map(|_| {
                    "the newest load time is in the future: clock skew, a future-dated row, or a \
                         local-time column read as UTC"
                        .to_string()
                })
            });
        }
        Err(message) => {
            result.status = FreshnessStatus::RuntimeError;
            result.message = Some(message);
        }
    }
}

fn status_label(s: FreshnessStatus) -> &'static str {
    match s {
        FreshnessStatus::Pass => "PASS",
        FreshnessStatus::Warn => "WARN",
        FreshnessStatus::Error => "ERROR",
        FreshnessStatus::RuntimeError => "RUNTIME_ERROR",
    }
}

fn render_text(output: &FreshnessOutput) {
    for warning in &output.warnings {
        println!("warning: {warning}");
    }
    if output.sources.is_empty() && output.models.is_empty() {
        if !output.warnings.is_empty() {
            println!("No freshness checked.");
            return;
        }
        println!(
            "No freshness declared. Add a `freshness` block to a `[[pipeline.<name>.sources]]` \
             entry or a model `[freshness]` block."
        );
        return;
    }
    for (title, rows) in [("Sources", &output.sources), ("Models", &output.models)] {
        if rows.is_empty() {
            continue;
        }
        println!("{title}:");
        for r in rows {
            let age = r
                .age_seconds
                .map_or_else(|| "-".to_string(), |a| format!("{a}s"));
            println!(
                "  {:<14} {:<40} age {:<10}{}",
                status_label(r.status),
                r.name,
                age,
                r.message
                    .as_deref()
                    .map(|m| format!("  ({m})"))
                    .unwrap_or_default()
            );
        }
    }
    let s = &output.summary;
    println!(
        "\n{} pass, {} warn, {} error, {} runtime_error",
        s.pass, s.warn, s.error, s.runtime_error
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    use rocky_core::state::{RunRecord, RunScope, StateStore};

    fn run(id: &str, at: DateTime<Utc>, scope: Option<&RunScope>) -> RunRecord {
        serde_json::from_value(serde_json::json!({
            "run_id": id,
            "started_at": at,
            "finished_at": at,
            "status": "Success",
            "models_executed": [{
                "model_name": "orders",
                "started_at": at,
                "finished_at": at,
                "duration_ms": 1,
                "rows_affected": null,
                "status": "success",
                "sql_hash": id,
            }],
            "trigger": "Manual",
            "config_hash": "h",
            "hostname": "test",
            "rocky_version": "0.0.0-test",
            "run_scope": scope,
        }))
        .expect("run record")
    }

    /// A pipeline whose models directory does not exist makes the report
    /// say so, instead of reading as a project with no model freshness.
    /// `allow_empty_models = true` keeps it silent.
    #[tokio::test]
    async fn a_missing_models_dir_is_a_warning_unless_allowed() {
        for allow in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let config_path = dir.path().join("rocky.toml");
            let toml = format!(
                "[adapter]\ntype = \"duckdb\"\npath = \"{}\"\n\n\
                 [pipeline.silver]\ntype = \"transformation\"\nmodels = \"models/**\"\n\
                 allow_empty_models = {allow}\n\n\
                 [pipeline.silver.target.governance]\nauto_create_schemas = true\n",
                dir.path().join("w.duckdb").display()
            );
            std::fs::write(&config_path, toml).unwrap();
            let cfg = rocky_core::config::load_rocky_config(&config_path).unwrap();
            let output = freshness_output(
                &cfg,
                &config_path,
                &dir.path().join("state.redb"),
                None,
                Utc::now(),
            )
            .await
            .unwrap();
            assert!(output.models.is_empty(), "allow={allow}");
            if allow {
                assert!(output.warnings.is_empty(), "{:?}", output.warnings);
            } else {
                assert_eq!(output.warnings.len(), 1, "{:?}", output.warnings);
                let warning = &output.warnings[0];
                assert!(warning.contains("does not exist"), "{warning}");
                assert!(warning.contains("pipeline 'silver'"), "{warning}");
                assert!(warning.contains("allow_empty_models = true"), "{warning}");
            }
            let json = serde_json::to_value(&output).unwrap();
            assert_eq!(json.get("warnings").is_some(), !allow, "{json}");
        }
    }

    /// #2201: a newer shadow or branch build does not make the production
    /// model fresh; the newest production build does.
    #[test]
    fn last_build_ignores_shadow_and_branch_runs() {
        let dir = tempfile::TempDir::new().unwrap();
        let store = StateStore::open(&dir.path().join("state.redb")).unwrap();
        let t0 = Utc::now() - chrono::Duration::hours(5);
        store
            .record_run(&run("prod", t0, Some(&RunScope::Production)))
            .unwrap();
        store
            .record_run(&run(
                "shadow",
                t0 + chrono::Duration::hours(1),
                Some(&RunScope::Shadow { schema: None }),
            ))
            .unwrap();
        store
            .record_run(&run(
                "branch",
                t0 + chrono::Duration::hours(2),
                Some(&RunScope::Branch { name: "b".into() }),
            ))
            .unwrap();
        assert_eq!(last_production_build(&store, ["orders"]).unwrap(), Some(t0));

        // A run recorded before runs carried a scope still counts.
        let legacy = t0 + chrono::Duration::hours(3);
        store.record_run(&run("legacy", legacy, None)).unwrap();
        assert_eq!(
            last_production_build(&store, ["orders"]).unwrap(),
            Some(legacy)
        );
    }
}
