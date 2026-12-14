//! `rocky retention-status` — report per-model data retention policies.
//!
//! Compiles the project, walks the resolved model set, and emits one row per
//! model with the declared retention (if any). When `--drift` is set, also
//! probes the warehouse via the governance adapter's
//! [`read_retention_days`] method and populates `warehouse_days` /
//! recomputes `in_sync`. The probe is Databricks + Snowflake only —
//! DuckDB / BigQuery inherit the default `Ok(None)` impl from the trait and
//! `--drift` degrades to "no observation" on those targets.
//!
//! [`read_retention_days`]: rocky_core::traits::GovernanceAdapter::read_retention_days

use std::path::Path;

use anyhow::{Context, Result};
use rocky_core::traits::GovernanceAdapter;
use rocky_ir::TableRef;

use super::warehouse_read::{ReadRouteError, WarehouseAccess};
use crate::output::{ModelRetentionStatus, RetentionStatusOutput, print_json};
use crate::registry::AdapterRegistry;

/// Execute `rocky retention-status`.
///
/// `model_filter`, when set, restricts the output to a single model. When
/// `drift` is true, Rocky resolves a governance adapter per model (via the
/// model's `[adapter]` override, falling back to the first pipeline's target
/// adapter) and probes the warehouse. Probe errors surface per-model on
/// stderr but do not fail the whole command.
pub async fn run_retention_status(
    config_path: &Path,
    models_dir: &Path,
    model_filter: Option<&str>,
    drift: bool,
    output_json: bool,
) -> Result<()> {
    // Compile the project so we see the resolved ModelConfig (with
    // retention flattened to a typed `Option<RetentionPolicy>`). We
    // don't need the full SQL typecheck result — just the models.
    let compile = rocky_compiler::compile::compile(&rocky_compiler::compile::CompilerConfig {
        target_dialects: super::compile::checked_target_dialects_at(config_path)?,
        models_dir: models_dir.to_path_buf(),
        contracts_dir: None,
        source_schemas: std::collections::HashMap::new(),
        ..Default::default()
    })
    .context("failed to compile project for retention-status")?;

    // When `--drift` is set, we need the adapter registry + a default
    // adapter name to probe each model against. Build both lazily so the
    // declaration-only path (no `--drift`) doesn't pay the cost of loading
    // `rocky.toml`.
    let probe_ctx = if drift {
        Some(
            build_probe_context(config_path)
                .context("failed to resolve governance adapter for --drift probe")?,
        )
    } else {
        None
    };

    // An unknown `--model` is a mistake, not an empty result: refuse it the
    // way `rocky compile --model` does, rather than reporting zero rows at
    // exit 0 (#1428).
    check_model_filter(&compile.project.models, model_filter)?;

    // The declaration-only path is the very function the HTTP route calls.
    let mut rows: Vec<ModelRetentionStatus> = match probe_ctx.as_ref() {
        None => retention_declared_output(&compile.project.models, model_filter)?.models,
        Some(ctx) => {
            let mut rows = Vec::new();
            for model in &compile.project.models {
                if model_filter.is_some_and(|name| model.config.name != name) {
                    continue;
                }
                let configured = model.config.retention.map(|r| r.duration_days);
                let warehouse_days = probe_model_retention(ctx, model).await;
                rows.push(ModelRetentionStatus {
                    model: model.config.name.clone(),
                    configured_days: configured,
                    warehouse_days,
                    in_sync: compute_in_sync(configured, warehouse_days),
                });
            }
            rows
        }
    };

    if drift {
        // Keep the existing UX of limiting --drift output to models with a
        // declared policy — that's the only set where the comparison is
        // meaningful. Unlike v1, we no longer print a "deferred" note since
        // the probe is live.
        rows.retain(|r| r.configured_days.is_some());
    }

    if output_json {
        // `rows` can only be empty under `--drift`, which retains just the
        // models declaring a policy. Every other route is already closed: a
        // project with no models fails in `compile::compile` above with
        // `ProjectError::NoModels`, and an unknown `--model` was refused
        // above — so there is no "project declares no models" case to report
        // here. Say why the drift result is empty, and keep the claim scoped
        // to what was actually examined: under `--model` this describes one
        // model, not the project (#1428).
        let output = if drift && rows.is_empty() {
            RetentionStatusOutput::empty(match model_filter {
                Some(name) => format!("model '{name}' declares no retention policy"),
                None => "no models declare a retention policy".to_string(),
            })
        } else {
            RetentionStatusOutput::new(rows)
        };
        print_json(&output)?;
    } else {
        println!(
            "{:<40} {:<16} {:<16} {:<8}",
            "MODEL", "CONFIGURED", "WAREHOUSE", "IN SYNC"
        );
        println!("{}", "-".repeat(82));
        for row in &rows {
            let cfg = row
                .configured_days
                .map(|d| format!("{d} days"))
                .unwrap_or_else(|| "-".to_string());
            let wh = row
                .warehouse_days
                .map(|d| format!("{d} days"))
                .unwrap_or_else(|| "-".to_string());
            println!(
                "{:<40} {:<16} {:<16} {:<8}",
                row.model,
                cfg,
                wh,
                if row.in_sync { "yes" } else { "no" }
            );
        }
        if rows.is_empty() {
            println!(
                "No models{}.",
                if model_filter.is_some() {
                    " matched the filter"
                } else {
                    ""
                }
            );
        }
    }

    Ok(())
}

/// Refuse a `--model` that names no model of the project.
fn check_model_filter(models: &[rocky_core::models::Model], filter: Option<&str>) -> Result<()> {
    if let Some(filter) = filter
        && !models.iter().any(|m| m.config.name == filter)
    {
        return Err(anyhow::Error::new(super::ModelNotFound(filter.to_string())));
    }
    Ok(())
}

/// The declaration-only report (`rocky retention-status` without `--drift`)
/// over an already compiled project.
///
/// Pure: it reads each model's declared retention and nothing else. It opens
/// no state store, builds no adapter and probes no warehouse. The HTTP route
/// calls it over the server's own compile.
///
/// # Errors
///
/// A [`super::ModelNotFound`] when `model_filter` names no model.
pub(crate) fn retention_declared_output(
    models: &[rocky_core::models::Model],
    model_filter: Option<&str>,
) -> Result<RetentionStatusOutput> {
    check_model_filter(models, model_filter)?;
    let rows = models
        .iter()
        .filter(|m| model_filter.is_none_or(|name| m.config.name == name))
        .map(|m| {
            let configured = m.config.retention.map(|r| r.duration_days);
            ModelRetentionStatus {
                model: m.config.name.clone(),
                configured_days: configured,
                warehouse_days: None,
                in_sync: compute_in_sync(configured, None),
            }
        })
        .collect();
    Ok(RetentionStatusOutput::new(rows))
}

/// One model's drift-probe input, copied out of the compiled project so the
/// route holds no lock while it waits on the warehouse.
pub(crate) struct RetentionProbeTarget {
    pub(crate) model: String,
    pub(crate) configured_days: u32,
    /// The model's own `[adapter]` override, if any.
    pub(crate) adapter: Option<String>,
    pub(crate) table: TableRef,
}

/// The models that declare a retention policy, as probe targets. Applies the
/// same `model_filter` refusal as the declaration-only report.
///
/// # Errors
///
/// A [`super::ModelNotFound`] when `model_filter` names no model.
pub(crate) fn retention_probe_targets(
    models: &[rocky_core::models::Model],
    model_filter: Option<&str>,
) -> Result<Vec<RetentionProbeTarget>> {
    check_model_filter(models, model_filter)?;
    Ok(models
        .iter()
        .filter(|m| model_filter.is_none_or(|name| m.config.name == name))
        .filter_map(|m| {
            let days = m.config.retention?.duration_days;
            let t = &m.config.target;
            Some(RetentionProbeTarget {
                model: m.config.name.clone(),
                configured_days: days,
                adapter: m.config.adapter.clone(),
                table: TableRef {
                    catalog: t.catalog.clone(),
                    schema: t.schema.clone(),
                    table: t.table.clone(),
                },
            })
        })
        .collect())
}

/// The drift report (`rocky retention-status --drift`) for
/// `GET /api/v1/retention?drift=true`.
///
/// Consent is checked for every adapter a probe can reach BEFORE any adapter
/// is built ([`WarehouseAccess::registry`]), and only for adapters that have a
/// retention probe. A probe that fails leaves `warehouse_days` empty and is
/// logged with the model and adapter, never the warehouse text.
pub(crate) async fn retention_drift_read(
    access: WarehouseAccess,
    config_path: &Path,
    targets: Vec<RetentionProbeTarget>,
    model_filter: Option<&str>,
) -> Result<RetentionStatusOutput> {
    if targets.is_empty() {
        return Ok(RetentionStatusOutput::empty(match model_filter {
            Some(name) => format!("model '{name}' declares no retention policy"),
            None => "no models declare a retention policy".to_string(),
        }));
    }
    let cfg = rocky_core::config::load_rocky_config(config_path)
        .context("failed to load rocky.toml for the drift probe")?;
    let default_adapter = cfg
        .pipelines
        .values()
        .next()
        .map(|pc| pc.target_adapter().to_string())
        .ok_or_else(|| {
            anyhow::Error::new(ReadRouteError::Pipeline(
                "rocky.toml has no pipelines to probe against".to_string(),
            ))
        })?;
    let adapter_of =
        |t: &RetentionProbeTarget| t.adapter.clone().unwrap_or_else(|| default_adapter.clone());
    // Only an adapter with a retention probe is consented to, built or read.
    // DuckDB and BigQuery have none: a model on them keeps an empty
    // `warehouse_days`, and a missing DuckDB file or a BigQuery credential
    // cannot fail the report for the Databricks models beside them.
    let has_probe = |t: &RetentionProbeTarget| {
        cfg.adapters
            .get(&adapter_of(t))
            .is_some_and(|a| RETENTION_PROBE_ADAPTERS.contains(&a.adapter_type.as_str()))
    };
    let touched: std::collections::BTreeSet<String> = targets
        .iter()
        .filter(|t| has_probe(t))
        .map(adapter_of)
        .collect();
    let registry = if touched.is_empty() {
        None
    } else {
        Some(access.registry(&cfg, &touched, "retention")?)
    };

    let rows = probe_rows(
        access,
        &targets,
        &has_probe,
        &adapter_of,
        |adapter, table| {
            let governance: Option<Box<dyn GovernanceAdapter>> =
                registry.as_ref().map(|r| r.governance_adapter(&adapter));
            async move {
                match governance {
                    Some(g) => g.read_retention_days(&table).await,
                    None => Ok(None),
                }
            }
        },
    )
    .await?;
    Ok(RetentionStatusOutput::new(rows))
}

/// Adapter types whose governance adapter reads a table's retention back.
const RETENTION_PROBE_ADAPTERS: [&str; 2] = ["databricks", "snowflake"];

/// Probe each target in order. A target with no probe, or whose probe fails,
/// keeps an empty `warehouse_days`. A failure is logged on the server with the
/// model and adapter only, never the warehouse's text, so the operator can
/// tell it from a real "no retention set". No new probe starts after the
/// access deadline.
async fn probe_rows<R, Fut>(
    access: WarehouseAccess,
    targets: &[RetentionProbeTarget],
    has_probe: &dyn Fn(&RetentionProbeTarget) -> bool,
    adapter_of: &dyn Fn(&RetentionProbeTarget) -> String,
    read: R,
) -> Result<Vec<ModelRetentionStatus>>
where
    R: Fn(String, TableRef) -> Fut,
    Fut: std::future::Future<Output = rocky_core::traits::AdapterResult<Option<u32>>>,
{
    let mut rows = Vec::with_capacity(targets.len());
    for target in targets {
        access.check_deadline()?;
        let warehouse_days = if has_probe(target) {
            let adapter = adapter_of(target);
            match read(adapter.clone(), target.table.clone()).await {
                Ok(days) => days,
                Err(_) => {
                    tracing::warn!(
                        model = %target.model,
                        adapter = %adapter,
                        "retention probe failed; warehouse_days left empty"
                    );
                    None
                }
            }
        } else {
            None
        };
        let configured = Some(target.configured_days);
        rows.push(ModelRetentionStatus {
            model: target.model.clone(),
            configured_days: configured,
            warehouse_days,
            in_sync: compute_in_sync(configured, warehouse_days),
        });
    }
    Ok(rows)
}

/// Compute the `in_sync` flag preserving the v1 semantics.
///
/// Matches the previous `configured == warehouse_days` comparison: two
/// `None`s collapse to `true` (a model with no declared retention is
/// trivially "in sync"); everything else compares literally.
fn compute_in_sync(configured: Option<u32>, warehouse: Option<u32>) -> bool {
    configured == warehouse
}

/// Probe context shared across all models for a single `--drift` run.
///
/// Holding the [`AdapterRegistry`] at the command boundary (rather than
/// rebuilding per model) lets the dispatch remain `O(1)` per probe.
struct ProbeContext {
    registry: AdapterRegistry,
    /// Default adapter name to use when a model doesn't set its own
    /// `[adapter]` override. Today this is the first pipeline's target
    /// adapter — most configs have one pipeline; for multi-pipeline
    /// configs the per-model override is how users scope to a different
    /// warehouse.
    default_adapter: String,
}

fn build_probe_context(config_path: &Path) -> Result<ProbeContext> {
    let cfg = rocky_core::config::load_rocky_config(config_path)
        .context("failed to load rocky.toml for --drift probe")?;
    let default_adapter = cfg
        .pipelines
        .values()
        .next()
        .map(|pc| pc.target_adapter().to_string())
        .context(
            "rocky.toml has no pipelines; --drift needs at least one pipeline target adapter to probe against",
        )?;
    let registry = AdapterRegistry::from_config(&cfg)
        .context("failed to build adapter registry for --drift probe")?;
    Ok(ProbeContext {
        registry,
        default_adapter,
    })
}

/// Probe a single model's retention. Returns `None` on any failure —
/// errors are surfaced on stderr per-model but never abort the command.
async fn probe_model_retention(
    ctx: &ProbeContext,
    model: &rocky_core::models::Model,
) -> Option<u32> {
    let adapter_name = model
        .config
        .adapter
        .as_deref()
        .unwrap_or(&ctx.default_adapter);
    let governance: Box<dyn GovernanceAdapter> = ctx.registry.governance_adapter(adapter_name);

    let target = &model.config.target;
    let table = TableRef {
        catalog: target.catalog.clone(),
        schema: target.schema.clone(),
        table: target.table.clone(),
    };

    match governance.read_retention_days(&table).await {
        Ok(days) => days,
        Err(e) => {
            // Surface per-model errors on stderr (even in JSON mode — stderr
            // is a separate stream from stdout, so plain text here doesn't
            // pollute the JSON payload) so operators can see why a probe
            // didn't resolve. Continue with warehouse_days = None rather
            // than aborting the whole command.
            eprintln!(
                "warning: retention probe failed for model '{}' (adapter '{}'): {}",
                model.config.name, adapter_name, e
            );
            None
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    /// A remote adapter without consent is refused before any adapter is
    /// built, so this needs no credentials and reaches no warehouse.
    #[tokio::test]
    async fn drift_read_refuses_a_remote_adapter_without_consent() {
        let dir = tempfile::tempdir().unwrap();
        let config = dir.path().join("rocky.toml");
        fs::write(
            &config,
            "[adapter]\ntype = \"databricks\"\nhost = \"example.invalid\"\n\
             http_path = \"/sql/1.0/warehouses/x\"\ntoken = \"unused\"\n\n\
             [pipeline.main]\ntype = \"transformation\"\nmodels = \"models/**\"\n\n\
             [pipeline.main.target.governance]\nauto_create_schemas = true\n",
        )
        .unwrap();
        let targets = vec![RetentionProbeTarget {
            model: "m".into(),
            configured_days: 90,
            adapter: None,
            table: TableRef {
                catalog: "c".into(),
                schema: "s".into(),
                table: "t".into(),
            },
        }];
        let access = WarehouseAccess::ReadRoute {
            allow_warehouse: false,
            deadline: None,
        };
        let err = retention_drift_read(access, &config, targets, None)
            .await
            .unwrap_err();
        assert!(
            matches!(
                err.downcast_ref::<ReadRouteError>(),
                Some(ReadRouteError::Consent(_))
            ),
            "{err:#}"
        );
    }

    fn target(model: &str, adapter: Option<&str>) -> RetentionProbeTarget {
        RetentionProbeTarget {
            model: model.into(),
            configured_days: 90,
            adapter: adapter.map(Into::into),
            table: TableRef {
                catalog: "c".into(),
                schema: "s".into(),
                table: model.into(),
            },
        }
    }

    /// A probe that answers fills `warehouse_days` from the right table and
    /// adapter. One that fails or answers nothing leaves it empty and out of
    /// sync, without stopping the next model. A target with no probe is never
    /// read.
    #[tokio::test]
    async fn probe_rows_reads_the_right_table_and_survives_a_failed_probe() {
        let targets = vec![
            target("same", None),
            target("short", Some("other")),
            target("broken", None),
            target("unset", None),
            target("local", Some("duck")),
        ];
        let access = WarehouseAccess::ReadRoute {
            allow_warehouse: true,
            deadline: None,
        };
        let seen = std::sync::Mutex::new(Vec::new());
        let rows = probe_rows(
            access,
            &targets,
            &|t| t.adapter.as_deref() != Some("duck"),
            &|t| t.adapter.clone().unwrap_or_else(|| "default".into()),
            |adapter, table| {
                seen.lock().unwrap().push((adapter, table.table.clone()));
                async move {
                    match table.table.as_str() {
                        "same" => Ok(Some(90)),
                        "short" => Ok(Some(30)),
                        "broken" => Err(rocky_core::traits::AdapterError::msg("denied")),
                        _ => Ok(None),
                    }
                }
            },
        )
        .await
        .unwrap();
        let got: Vec<_> = rows
            .iter()
            .map(|r| (r.model.as_str(), r.warehouse_days, r.in_sync))
            .collect();
        assert_eq!(
            got,
            vec![
                ("same", Some(90), true),
                ("short", Some(30), false),
                ("broken", None, false),
                ("unset", None, false),
                ("local", None, false),
            ]
        );
        let seen = seen.into_inner().unwrap();
        assert_eq!(
            seen,
            vec![
                ("default".to_string(), "same".to_string()),
                ("other".to_string(), "short".to_string()),
                ("default".to_string(), "broken".to_string()),
                ("default".to_string(), "unset".to_string()),
            ],
            "the no-probe adapter was read"
        );
    }

    /// No new probe starts after the access deadline.
    #[tokio::test]
    async fn probe_rows_stops_at_the_deadline() {
        let access = WarehouseAccess::ReadRoute {
            allow_warehouse: true,
            deadline: Some(std::time::Instant::now() - std::time::Duration::from_secs(1)),
        };
        let targets = vec![target("m", None)];
        let err = probe_rows(
            access,
            &targets,
            &|_| true,
            &|_| "default".into(),
            |_, _| async { Ok(Some(1)) },
        )
        .await
        .unwrap_err();
        assert!(
            matches!(
                err.downcast_ref::<ReadRouteError>(),
                Some(ReadRouteError::Deadline)
            ),
            "{err:#}"
        );
    }

    /// No target: an explained empty report, with no config read at all.
    #[tokio::test]
    async fn drift_read_with_no_declared_policy_is_an_explained_empty_report() {
        let access = WarehouseAccess::ReadRoute {
            allow_warehouse: false,
            deadline: None,
        };
        let out = retention_drift_read(access, Path::new("/nonexistent"), vec![], None)
            .await
            .unwrap();
        assert!(out.models.is_empty());
        assert!(out.message.is_some());
    }

    #[test]
    fn in_sync_both_none_is_true() {
        // v1 contract: two None values collapse to `true`, matching the
        // original `configured == warehouse_days` semantics. A model with
        // no declared retention is never flagged as out-of-sync.
        assert!(compute_in_sync(None, None));
    }

    #[test]
    fn in_sync_equal_values_is_true() {
        assert!(compute_in_sync(Some(90), Some(90)));
    }

    #[test]
    fn in_sync_diverging_values_is_false() {
        assert!(!compute_in_sync(Some(90), Some(30)));
    }

    #[test]
    fn in_sync_configured_but_no_warehouse_is_false() {
        // DuckDB / BigQuery case: configured_days set, warehouse_days None
        // because the adapter doesn't support the probe. Still "out of
        // sync" under the literal comparison — that matches v1 semantics.
        assert!(!compute_in_sync(Some(90), None));
    }

    #[test]
    fn in_sync_warehouse_but_no_configured_is_false() {
        // Model with no `retention = ...` declaration but the warehouse
        // has a non-default value. Under literal comparison this is "out
        // of sync" — which is truthful: Rocky didn't ask for it.
        assert!(!compute_in_sync(None, Some(90)));
    }

    /// End-to-end: write a minimal rocky.toml + a model sidecar with
    /// `retention = "90d"`, drive `run_retention_status` with `--drift`,
    /// and assert it returns cleanly when the target adapter can't probe
    /// (DuckDB here — falls through to NoopGovernanceAdapter → default
    /// trait impl → `Ok(None)`).
    ///
    /// Verifies the probe wiring end-to-end: config load → AdapterRegistry
    /// build → per-model governance_adapter() dispatch → `Ok(None)` return
    /// → no command-level failure. The `in_sync` assertion pins the
    /// "configured but no warehouse observation" semantics documented in
    /// [`in_sync_configured_but_no_warehouse_is_false`].
    #[tokio::test]
    async fn drift_probe_on_duckdb_target_returns_ok_with_none_warehouse_days() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();

        // Minimal rocky.toml with a DuckDB target — no governance backend,
        // so the probe falls through to NoopGovernanceAdapter and the trait
        // default returns Ok(None).
        let cfg_path = root.join("rocky.toml");
        fs::write(
            &cfg_path,
            r#"
[adapter.local]
type = "duckdb"

[pipeline.demo]
type = "transformation"
models = "models/**"

[pipeline.demo.target]
adapter = "local"
"#,
        )
        .unwrap();

        // Minimal SQL model with a retention sidecar.
        let models_dir = root.join("models");
        fs::create_dir_all(&models_dir).unwrap();
        fs::write(models_dir.join("events.sql"), "SELECT 1 AS id\n").unwrap();
        fs::write(
            models_dir.join("events.toml"),
            r#"
name = "events"
retention = "90d"

[target]
catalog = "warehouse"
schema = "analytics"
table = "events"
"#,
        )
        .unwrap();

        // Run with --drift. Assertion is that the command completes
        // without returning an error — the probe was dispatched, the
        // NoopGovernanceAdapter returned Ok(None), and `in_sync` computed
        // to `false` (configured=90, warehouse=None). We assert the exit
        // shape, not the stdout, because the human-readable printer is
        // covered by the `in_sync_*` unit tests above.
        let result = run_retention_status(
            &cfg_path,
            &models_dir,
            None,
            true, // --drift
            true, // json (keeps stdout a single well-formed payload)
        )
        .await;
        assert!(
            result.is_ok(),
            "run_retention_status should not fail when the probe returns Ok(None); \
             got: {result:?}"
        );
    }

    /// Same end-to-end shape but without `--drift`: verifies the
    /// declaration-only path (no registry build, no probe) still works
    /// after the signature change — a guard against regressing v1
    /// behaviour while adding v2.
    #[tokio::test]
    async fn declaration_only_path_skips_probe_and_succeeds() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();

        let cfg_path = root.join("rocky.toml");
        fs::write(
            &cfg_path,
            r#"
[adapter.local]
type = "duckdb"

[pipeline.demo]
type = "transformation"
models = "models/**"

[pipeline.demo.target]
adapter = "local"
"#,
        )
        .unwrap();

        let models_dir = root.join("models");
        fs::create_dir_all(&models_dir).unwrap();
        fs::write(models_dir.join("events.sql"), "SELECT 1 AS id\n").unwrap();
        fs::write(
            models_dir.join("events.toml"),
            r#"
name = "events"

[target]
catalog = "warehouse"
schema = "analytics"
table = "events"
"#,
        )
        .unwrap();

        // drift=false: no probe, no registry build, should work even if
        // the rocky.toml were malformed for adapter construction.
        run_retention_status(&cfg_path, &models_dir, None, false, true)
            .await
            .expect("declaration-only path should succeed");
    }

    /// #3021: the report parses each model, so it refuses a `rocky.toml` that
    /// does not load, with or without `--drift`.
    #[tokio::test]
    async fn a_config_that_does_not_load_is_refused() {
        let tmp = tempfile::tempdir().unwrap();
        let cfg_path = tmp.path().join("rocky.toml");
        fs::write(&cfg_path, "not toml ===\n").unwrap();
        let models_dir = tmp.path().join("models");
        fs::create_dir_all(&models_dir).unwrap();
        fs::write(models_dir.join("events.sql"), "SELECT 1 AS id\n").unwrap();
        fs::write(
            models_dir.join("events.toml"),
            "name = \"events\"\n[target]\ncatalog = \"c\"\nschema = \"s\"\ntable = \"events\"\n",
        )
        .unwrap();

        let err = run_retention_status(&cfg_path, &models_dir, None, false, true)
            .await
            .expect_err("a broken rocky.toml");
        assert!(
            format!("{err:#}").contains("failed to load config"),
            "{err:#}"
        );
    }
}
