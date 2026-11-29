use rocky_core::env_string::ExposeOpt;
use std::path::Path;
use std::time::Instant;

use anyhow::Result;
use schemars::JsonSchema;
use serde::Serialize;

/// Health check status.
#[derive(Debug, Serialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum HealthStatus {
    Healthy,
    Warning,
    Critical,
}

/// A single health check result.
#[derive(Debug, Serialize, JsonSchema)]
pub struct HealthCheck {
    pub name: String,
    pub status: HealthStatus,
    pub message: String,
    pub duration_ms: u64,
    #[serde(skip_serializing_if = "Vec::is_empty", default)]
    pub details: Vec<(String, String)>,
}

/// Doctor output structure.
#[derive(Debug, Serialize, JsonSchema)]
pub struct DoctorOutput {
    pub command: String,
    pub overall: String,
    pub checks: Vec<HealthCheck>,
    pub suggestions: Vec<String>,
}

/// Which health checks `rocky doctor` runs.
///
/// `--check <name>` picks one check by name. `--check-set` picks a group. The
/// two flags conflict, so a named check can never be silently skipped by a set.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, clap::ValueEnum)]
pub enum DoctorCheckSet {
    /// Every check, including the ones that reach a remote state backend or a
    /// warehouse.
    #[default]
    All,
    /// Only checks that read local files: no network call, no warehouse call
    /// and no write to a remote state backend. It skips `state_rw`,
    /// `state_concurrency`, `auth` and `statement_timeout`.
    Local,
}

/// The checks in the [`DoctorCheckSet::Local`] set. A check not listed here is
/// not local, so a check added later stays out of the set until someone adds it.
const LOCAL_CHECKS: &[&str] = &[
    "config",
    "state",
    "state_schema",
    "adapters",
    "pipelines",
    "state_sync",
    "scheduler",
    "spool",
];

impl DoctorCheckSet {
    /// Whether the check called `name` belongs to this set.
    fn includes(self, name: &str) -> bool {
        match self {
            DoctorCheckSet::All => true,
            DoctorCheckSet::Local => LOCAL_CHECKS.contains(&name),
        }
    }
}

/// Exit code returned when `rocky doctor` finds at least one Critical
/// health check.
///
/// Deliberately distinct from `2`: that code is reserved for `rocky run`
/// partial-success (one or more tables materialized, one or more failed),
/// which Dagster keys on via `allow_partial=True`. A doctor failure and a
/// partial run are different conditions, so they must not share an exit
/// code. See the exit-code convention in `rocky/src/main.rs`.
const DOCTOR_CRITICAL_EXIT_CODE: i32 = 3;

/// Run the health checks of `check_set` and build the report.
///
/// Never exits the process: the caller decides what a `critical` overall means.
/// `rocky doctor` exits `3`; `GET /api/v1/doctor` answers `200` with the report.
pub(crate) async fn doctor_output(
    config_path: &Path,
    state_path: &Path,
    check_filter: Option<&str>,
    check_set: DoctorCheckSet,
    verbose: bool,
) -> DoctorOutput {
    let (checks, suggestions) =
        collect_health_checks_in(config_path, state_path, check_filter, check_set, verbose).await;

    // Determine overall status
    let has_critical = checks
        .iter()
        .any(|c| matches!(c.status, HealthStatus::Critical));
    let has_warning = checks
        .iter()
        .any(|c| matches!(c.status, HealthStatus::Warning));
    let overall = if has_critical {
        "critical"
    } else if has_warning {
        "warning"
    } else {
        "healthy"
    };

    // A check message, detail or suggestion can quote a config value or an
    // adapter error that embeds one (a host, a URL). Print each resolved
    // `${VAR}` value as `${NAME}` (#1919).
    let render = rocky_core::secret_registry::render_placeholders;
    let checks = checks
        .into_iter()
        .map(|c| HealthCheck {
            message: render(&c.message),
            details: c
                .details
                .iter()
                .map(|(k, v)| (render(k), render(v)))
                .collect(),
            ..c
        })
        .collect();
    let suggestions = suggestions.iter().map(|s| render(s)).collect();
    DoctorOutput {
        command: "doctor".into(),
        overall: overall.into(),
        checks,
        suggestions,
    }
}

/// Execute `rocky doctor` — aggregate health checks, render, and exit.
///
/// The report is built by [`doctor_output`], which is what the HTTP route
/// serves too; only this wrapper exits the process.
pub async fn doctor(
    config_path: &Path,
    state_path: &Path,
    output_json: bool,
    check_filter: Option<&str>,
    check_set: DoctorCheckSet,
    verbose: bool,
) -> Result<()> {
    let doctor_output =
        doctor_output(config_path, state_path, check_filter, check_set, verbose).await;
    let has_critical = doctor_output.overall == "critical";

    if output_json {
        println!("{}", serde_json::to_string_pretty(&doctor_output)?);
    } else {
        // Human-readable output
        println!("\nRocky Doctor\n");
        for check in &doctor_output.checks {
            let icon = match check.status {
                HealthStatus::Healthy => "  ok ",
                HealthStatus::Warning => "  !! ",
                HealthStatus::Critical => " ERR ",
            };
            println!(
                "{} {} — {} ({}ms)",
                icon, check.name, check.message, check.duration_ms
            );
            if !check.details.is_empty() {
                for (label, value) in &check.details {
                    println!("        {label}: {value}");
                }
            }
        }
        println!("\nOverall: {}\n", doctor_output.overall);
        if !doctor_output.suggestions.is_empty() {
            println!("Suggestions:");
            for s in &doctor_output.suggestions {
                println!("  - {s}");
            }
            println!();
        }
    }

    if has_critical {
        std::process::exit(DOCTOR_CRITICAL_EXIT_CODE);
    }

    Ok(())
}

/// Run every requested health check and return the results plus
/// remediation suggestions.
///
/// Split out of [`doctor`] so tests can assert check outcomes (e.g. a
/// broken `rocky.toml` under `--check adapters` produces a Critical)
/// without the `process::exit` the wrapper performs.
#[cfg(test)]
async fn collect_health_checks(
    config_path: &Path,
    state_path: &Path,
    check_filter: Option<&str>,
    verbose: bool,
) -> (Vec<HealthCheck>, Vec<String>) {
    collect_health_checks_in(
        config_path,
        state_path,
        check_filter,
        DoctorCheckSet::All,
        verbose,
    )
    .await
}

/// [`collect_health_checks`] for one [`DoctorCheckSet`]. A check runs when it
/// is in the set and passes the `--check` filter.
async fn collect_health_checks_in(
    config_path: &Path,
    state_path: &Path,
    check_filter: Option<&str>,
    check_set: DoctorCheckSet,
    verbose: bool,
) -> (Vec<HealthCheck>, Vec<String>) {
    let run = |name: &str| check_set.includes(name) && should_run(name, check_filter);
    let mut checks: Vec<HealthCheck> = Vec::new();
    let mut suggestions: Vec<String> = Vec::new();

    // 1. Config validation
    if run("config") {
        let start = Instant::now();
        let details = if verbose {
            vec![("path".into(), config_path.display().to_string())]
        } else {
            Vec::new()
        };
        match rocky_core::config::load_rocky_config(config_path) {
            Ok(_) => {
                checks.push(HealthCheck {
                    name: "config".into(),
                    status: HealthStatus::Healthy,
                    message: "Config syntax valid".into(),
                    duration_ms: start.elapsed().as_millis() as u64,
                    details,
                });
            }
            Err(e) => {
                checks.push(HealthCheck {
                    name: "config".into(),
                    status: HealthStatus::Critical,
                    message: format!("Config invalid: {e}"),
                    duration_ms: start.elapsed().as_millis() as u64,
                    details,
                });
                suggestions.push(format!("Fix config file at {}", config_path.display()));
            }
        }
    }

    // 2. State store
    if run("state") {
        let start = Instant::now();
        let details = if verbose {
            let mut details = vec![("path".into(), state_path.display().to_string())];
            if state_path.exists() {
                details.push((
                    "size_bytes".into(),
                    std::fs::metadata(state_path)
                        .map(|metadata| metadata.len().to_string())
                        .unwrap_or_else(|_| "n/a".into()),
                ));
            }
            details
        } else {
            Vec::new()
        };
        match rocky_core::state::StateStore::open_read_only_or_empty(state_path) {
            Ok(store) => {
                // Try reading watermarks to verify the DB is healthy
                match store.list_watermarks() {
                    Ok(wms) => {
                        checks.push(HealthCheck {
                            name: "state".into(),
                            status: HealthStatus::Healthy,
                            message: format!("State store healthy ({} watermarks)", wms.len()),
                            duration_ms: start.elapsed().as_millis() as u64,
                            details,
                        });
                    }
                    Err(e) => {
                        checks.push(HealthCheck {
                            name: "state".into(),
                            status: HealthStatus::Warning,
                            message: format!("State store read error: {e}"),
                            duration_ms: start.elapsed().as_millis() as u64,
                            details,
                        });
                        suggestions.push(
                            "State store may be corrupted — try deleting and re-running".into(),
                        );
                    }
                }
            }
            Err(e) => {
                checks.push(HealthCheck {
                    name: "state".into(),
                    status: HealthStatus::Warning,
                    message: format!("Cannot open state store: {e}"),
                    duration_ms: start.elapsed().as_millis() as u64,
                    details,
                });
            }
        }
    }

    // 2b. State-schema compatibility. A deploy-time gate for rolling upgrades
    //     that cross a redb schema version: return Critical when the on-disk
    //     state is *newer* than this binary supports (forward-incompatible), so
    //     an orchestrator can put `state_schema` in its strict-startup checks
    //     and fail an incompatible pod fast and visibly at boot — instead of
    //     after a per-run, hour-long retry spiral. Uses `peek_schema_version`
    //     so it reports the on-disk version precisely when it is newer (the
    //     normal open path hard-fails there). A missing/unversioned store, or
    //     one older than this binary (which auto-migrates forward), is healthy.
    if run("state_schema") {
        let start = Instant::now();
        let supported = rocky_core::state::current_schema_version();
        match rocky_core::state::StateStore::peek_schema_version(state_path) {
            Ok(on_disk) => {
                let details = if verbose {
                    vec![
                        ("supported".into(), format!("v{supported}")),
                        (
                            "on_disk".into(),
                            on_disk
                                .map(|v| format!("v{v}"))
                                .unwrap_or_else(|| "none".into()),
                        ),
                    ]
                } else {
                    Vec::new()
                };
                let (status, message) = classify_state_schema(on_disk, supported);
                if matches!(status, HealthStatus::Critical) {
                    suggestions.push(
                        "state_schema: an incompatible pod met newer on-disk state — complete the \
                         rollout or roll this pod forward to the newer engine"
                            .into(),
                    );
                }
                checks.push(HealthCheck {
                    name: "state_schema".into(),
                    status,
                    message,
                    duration_ms: start.elapsed().as_millis() as u64,
                    details,
                });
            }
            Err(e) => {
                checks.push(HealthCheck {
                    name: "state_schema".into(),
                    status: HealthStatus::Warning,
                    message: format!("Cannot read on-disk state schema version: {e}"),
                    duration_ms: start.elapsed().as_millis() as u64,
                    details: Vec::new(),
                });
            }
        }
    }

    // 3. Adapter configuration checks (without actual connectivity)
    if run("adapters") {
        let start = Instant::now();
        match rocky_core::config::load_rocky_config(config_path) {
            Err(e) => checks.push(config_load_failed("adapters", &e, start, &mut suggestions)),
            Ok(cfg) => {
                let mut adapter_ok = true;
                let mut details = Vec::new();
                for (name, adapter) in &cfg.adapters {
                    if verbose {
                        details.push((format!("{name}.type"), adapter.adapter_type.clone()));
                        details.push((
                            format!("{name}.credential"),
                            credential_kind(adapter).into(),
                        ));
                    }
                    match adapter.adapter_type.as_str() {
                        "databricks" => {
                            if adapter.host.is_none() || adapter.host.expose_opt() == Some("") {
                                suggestions.push(format!("adapters.{name}: host not configured"));
                                adapter_ok = false;
                            }
                            if adapter.token.is_none() && adapter.client_id.is_none() {
                                suggestions.push(format!(
                                    "adapters.{name}: no auth configured \
                                 (set DATABRICKS_TOKEN or DATABRICKS_CLIENT_ID/SECRET)"
                                ));
                                adapter_ok = false;
                            }
                        }
                        "fivetran" if adapter.api_key.is_none() => {
                            suggestions.push(format!("adapters.{name}: FIVETRAN_API_KEY not set"));
                            adapter_ok = false;
                        }
                        _ => {}
                    }
                }
                checks.push(HealthCheck {
                    name: "adapters".into(),
                    status: if adapter_ok {
                        HealthStatus::Healthy
                    } else {
                        HealthStatus::Warning
                    },
                    message: if adapter_ok {
                        format!("{} adapter(s) configured", cfg.adapters.len())
                    } else {
                        "Some adapters have missing configuration".into()
                    },
                    duration_ms: start.elapsed().as_millis() as u64,
                    details,
                });
            }
        }
    }

    // 4. Pipeline validation
    if run("pipelines") {
        let start = Instant::now();
        match rocky_core::config::load_rocky_config(config_path) {
            Err(e) => checks.push(config_load_failed("pipelines", &e, start, &mut suggestions)),
            Ok(cfg) => {
                let mut issues = Vec::new();
                let mut details = Vec::new();
                for (name, pipeline) in &cfg.pipelines {
                    if verbose {
                        details.push((
                            format!("pipeline.{name}"),
                            pipeline.pipeline_type_str().into(),
                        ));
                    }
                    // Check schema pattern is parseable (replication pipelines only)
                    if let Some(repl) = pipeline.as_replication()
                        && let Err(e) = repl.schema_pattern()
                    {
                        issues.push(format!("pipeline '{name}': invalid schema pattern: {e}"));
                    }
                }
                let pipeline_count = cfg.pipelines.len();
                checks.push(HealthCheck {
                    name: "pipelines".into(),
                    status: if issues.is_empty() {
                        HealthStatus::Healthy
                    } else {
                        HealthStatus::Warning
                    },
                    message: if issues.is_empty() {
                        format!("{pipeline_count} pipeline(s) valid")
                    } else {
                        format!("{} issue(s) found", issues.len())
                    },
                    duration_ms: start.elapsed().as_millis() as u64,
                    details,
                });
                suggestions.extend(issues);
            }
        }
    }

    // 5. State sync configuration
    if run("state_sync") {
        let start = Instant::now();
        match rocky_core::config::load_rocky_config(config_path) {
            Err(e) => checks.push(config_load_failed(
                "state_sync",
                &e,
                start,
                &mut suggestions,
            )),
            Ok(cfg) => {
                let backend = &cfg.state.backend;
                let details = if verbose {
                    vec![("backend".into(), backend.to_string())]
                } else {
                    Vec::new()
                };
                // A `local` state backend is the healthy default for a single-node
                // project (it mirrors the `state_rw` check, which already treats
                // local as Healthy — no remote probe needed). `Warning` is
                // reserved for a misconfigured remote backend, surfaced by the
                // `state_rw` RW probe below.
                checks.push(HealthCheck {
                    name: "state_sync".into(),
                    status: HealthStatus::Healthy,
                    message: format!("State backend: {backend}"),
                    duration_ms: start.elapsed().as_millis() as u64,
                    details,
                });
            }
        }
    }

    // 6. State backend RW probe — actually write/read/delete a test
    //    object against the configured backend. Complements `state_sync`
    //    (which only inspects the backend type) by surfacing permission
    //    and reachability problems that would otherwise only manifest at
    //    end-of-run upload time.
    if run("state_rw") {
        let start = Instant::now();
        match rocky_core::config::load_rocky_config(config_path) {
            Err(e) => checks.push(config_load_failed("state_rw", &e, start, &mut suggestions)),
            Ok(cfg) => {
                let backend = &cfg.state.backend;
                let details = if verbose {
                    vec![("backend".into(), backend.to_string())]
                } else {
                    Vec::new()
                };
                if *backend == rocky_core::config::StateBackend::Local {
                    checks.push(HealthCheck {
                        name: "state_rw".into(),
                        status: HealthStatus::Healthy,
                        message: "Local backend — no remote probe needed".into(),
                        duration_ms: start.elapsed().as_millis() as u64,
                        details,
                    });
                } else {
                    match rocky_core::state_sync::probe_state_backend(&cfg.state).await {
                        Ok(()) => {
                            checks.push(HealthCheck {
                                name: "state_rw".into(),
                                status: HealthStatus::Healthy,
                                message: format!("State backend RW probe succeeded ({backend})"),
                                duration_ms: start.elapsed().as_millis() as u64,
                                details,
                            });
                        }
                        Err(e) => {
                            checks.push(HealthCheck {
                                name: "state_rw".into(),
                                status: HealthStatus::Critical,
                                message: format!("State backend RW probe failed: {e}"),
                                duration_ms: start.elapsed().as_millis() as u64,
                                details,
                            });
                            suggestions.push(format!(
                                "state_rw: verify the '{backend}' backend has read+write access \
                             to the configured bucket / prefix (tried put/get/delete of a \
                             short-lived marker object)"
                            ));
                        }
                    }
                }
            }
        }
    }

    // 7. Lost-update exposure of the configured remote state backend: the
    //    resolved concurrency mode, the conditional-write probe, and the
    //    `cas-required` marker. Silent on `local` — the check simply isn't
    //    emitted.
    if run("state_concurrency")
        && let Some(check) =
            state_concurrency_check(config_path, state_path, verbose, &mut suggestions).await
    {
        checks.push(check);
    }

    // 8. Auth — construct adapters and ping each warehouse
    if run("auth") {
        let start = Instant::now();
        match rocky_core::config::load_rocky_config(config_path) {
            Ok(cfg) => {
                match crate::registry::AdapterRegistry::from_config(&cfg) {
                    Ok(registry) => {
                        let names = registry.warehouse_adapter_names();
                        if names.is_empty() {
                            checks.push(HealthCheck {
                                name: "auth".into(),
                                status: HealthStatus::Warning,
                                message: "No warehouse adapters registered".into(),
                                duration_ms: start.elapsed().as_millis() as u64,
                                details: Vec::new(),
                            });
                        } else {
                            let mut all_ok = true;
                            for name in &names {
                                let adapter = registry.warehouse_adapter(name).unwrap();
                                let ping_start = Instant::now();
                                match adapter.ping().await {
                                    Ok(()) => {
                                        checks.push(HealthCheck {
                                            name: format!("auth/{name}"),
                                            status: HealthStatus::Healthy,
                                            message: format!("Authenticated to {name}"),
                                            duration_ms: ping_start.elapsed().as_millis() as u64,
                                            details: Vec::new(),
                                        });
                                    }
                                    Err(e) => {
                                        all_ok = false;
                                        // Frame common auth failures (403/401)
                                        // into an actionable message; stash the
                                        // raw error in verbose `details`.
                                        let framed =
                                            crate::output::frame_warehouse_adapter_error(&e, name);
                                        let message = match &framed {
                                            Some(m) => format!("Ping failed: {m}"),
                                            None => format!("Ping failed: {e}"),
                                        };
                                        let details = if verbose || framed.is_some() {
                                            vec![("raw".into(), format!("{e}"))]
                                        } else {
                                            Vec::new()
                                        };
                                        checks.push(HealthCheck {
                                            name: format!("auth/{name}"),
                                            status: HealthStatus::Critical,
                                            message,
                                            duration_ms: ping_start.elapsed().as_millis() as u64,
                                            details,
                                        });
                                        suggestions.push(format!(
                                            "Adapter '{name}': verify credentials and network access"
                                        ));
                                    }
                                }
                            }
                            if all_ok {
                                let details = if verbose {
                                    vec![("warehouse_count".into(), names.len().to_string())]
                                } else {
                                    Vec::new()
                                };
                                checks.push(HealthCheck {
                                    name: "auth".into(),
                                    status: HealthStatus::Healthy,
                                    message: format!(
                                        "All {} warehouse adapter(s) authenticated",
                                        names.len()
                                    ),
                                    duration_ms: start.elapsed().as_millis() as u64,
                                    details,
                                });
                            }
                        }

                        // Discovery adapters (e.g., Fivetran)
                        let disc_names = registry.discovery_adapter_names();
                        for name in &disc_names {
                            let adapter = registry.discovery_adapter(name).unwrap();
                            let ping_start = Instant::now();
                            match adapter.ping().await {
                                Ok(()) => {
                                    checks.push(HealthCheck {
                                        name: format!("auth/{name}"),
                                        status: HealthStatus::Healthy,
                                        message: format!("Discovery adapter {name} reachable"),
                                        duration_ms: ping_start.elapsed().as_millis() as u64,
                                        details: Vec::new(),
                                    });
                                }
                                Err(e) => {
                                    checks.push(HealthCheck {
                                        name: format!("auth/{name}"),
                                        status: HealthStatus::Critical,
                                        message: format!("Discovery ping failed: {e}"),
                                        duration_ms: ping_start.elapsed().as_millis() as u64,
                                        details: Vec::new(),
                                    });
                                    suggestions.push(format!(
                                        "Discovery adapter '{name}': verify API credentials"
                                    ));
                                }
                            }
                        }
                    }
                    Err(e) => {
                        checks.push(HealthCheck {
                            name: "auth".into(),
                            status: HealthStatus::Critical,
                            message: format!("Adapter construction failed: {e}"),
                            duration_ms: start.elapsed().as_millis() as u64,
                            details: Vec::new(),
                        });
                        suggestions.push(
                            "Fix adapter configuration — see `rocky doctor --check adapters` for details".into(),
                        );
                    }
                }
            }
            Err(e) => {
                checks.push(HealthCheck {
                    name: "auth".into(),
                    status: HealthStatus::Critical,
                    message: format!("Cannot load config: {e}"),
                    duration_ms: start.elapsed().as_millis() as u64,
                    details: Vec::new(),
                });
            }
        }
    }

    // 9. Databricks statement timeout, one check per `databricks` adapter.
    //    Silent when the project declares none.
    if run("statement_timeout") {
        statement_timeout_checks(config_path, &mut checks, &mut suggestions).await;
    }

    // N. Scheduler health (native orchestration). Silent when no pipeline
    //    declares a `[schedule]` — the check simply isn't emitted.
    // The check records its own remediation hints as it decides status, so a
    // config-load failure no longer draws a misleading "a reconciler is wedged".
    if run("scheduler")
        && let Some(check) = scheduler_check(config_path, state_path, verbose, &mut suggestions)
    {
        checks.push(check);
    }

    // N+1. Webhook spool health. Deliberately NOT folded into
    //      `scheduler_check`: that one is silent when no pipeline declares a
    //      `[schedule]`, and a webhook needs no schedule — `webhook_trigger`
    //      accepts a demand for any pipeline in `config.pipelines`. So a
    //      project with zero `[schedule]` blocks can still quarantine demands,
    //      and folding this in would have warned exactly where it was not
    //      needed and stayed silent where it was (#1712).
    if run("spool")
        && let Some(check) = spool_check(config_path, &mut suggestions, check_set)
    {
        checks.push(check);
    }

    (checks, suggestions)
}

/// The largest `STATEMENT_TIMEOUT` Databricks accepts, in seconds (2 days).
/// It is also the system default.
const DATABRICKS_MAX_STATEMENT_TIMEOUT_SECS: u64 = 172_800;

/// Report the statement timeout of every `databricks` adapter's warehouse.
///
/// The Databricks Statement Execution API has no idempotency key. A submit
/// that is sent again after a lost answer can leave a second copy running. The
/// warehouse's `STATEMENT_TIMEOUT` is what bounds how long that copy runs
/// (#2774). It does not stop the copy from writing. This check only reads the
/// value: Rocky does not set it.
async fn statement_timeout_checks(
    config_path: &Path,
    checks: &mut Vec<HealthCheck>,
    suggestions: &mut Vec<String>,
) {
    let start = Instant::now();
    let cfg = match rocky_core::config::load_rocky_config(config_path) {
        Ok(cfg) => cfg,
        Err(e) => {
            checks.push(config_load_failed(
                "statement_timeout",
                &e,
                start,
                suggestions,
            ));
            return;
        }
    };
    let mut names: Vec<&String> = cfg
        .adapters
        .iter()
        .filter(|(_, adapter)| adapter.adapter_type == "databricks")
        .map(|(name, _)| name)
        .collect();
    if names.is_empty() {
        return;
    }
    names.sort();

    let registry = match crate::registry::AdapterRegistry::from_config(&cfg) {
        Ok(registry) => registry,
        Err(e) => {
            checks.push(HealthCheck {
                name: "statement_timeout".into(),
                status: HealthStatus::Warning,
                message: format!("Could not read the statement timeout: {e}"),
                duration_ms: start.elapsed().as_millis() as u64,
                details: Vec::new(),
            });
            return;
        }
    };
    for name in names {
        match registry.databricks_connector(name) {
            Ok(connector) => {
                checks.push(statement_timeout_check(name, &connector, suggestions).await);
            }
            Err(e) => checks.push(HealthCheck {
                name: format!("statement_timeout/{name}"),
                status: HealthStatus::Warning,
                message: format!("Could not read the statement timeout: {e}"),
                duration_ms: start.elapsed().as_millis() as u64,
                details: Vec::new(),
            }),
        }
    }
}

/// Read one warehouse's effective `STATEMENT_TIMEOUT` and classify it.
async fn statement_timeout_check(
    name: &str,
    connector: &rocky_databricks::connector::DatabricksConnector,
    suggestions: &mut Vec<String>,
) -> HealthCheck {
    let start = Instant::now();
    // Rocky sets no session value, so a new statement reads the value the
    // warehouse or workspace gives every statement Rocky sends.
    let read = match connector.execute_sql("SET STATEMENT_TIMEOUT").await {
        Ok(result) => statement_timeout_value(&result),
        Err(e) => Err(e.to_string()),
    };
    let (status, message, details) = classify_statement_timeout(read);
    if matches!(status, HealthStatus::Warning) {
        suggestions.push(format!(
            "statement_timeout/{name}: set a STATEMENT_TIMEOUT between 1 and \
             {DATABRICKS_MAX_STATEMENT_TIMEOUT_SECS} seconds on the SQL warehouse or \
             workspace, and check it with `SET STATEMENT_TIMEOUT`"
        ));
    }
    HealthCheck {
        name: format!("statement_timeout/{name}"),
        status,
        message,
        duration_ms: start.elapsed().as_millis() as u64,
        details,
    }
}

/// The `value` cell of a `SET <parameter>` result. `Ok(None)` is a NULL value.
fn statement_timeout_value(
    result: &rocky_databricks::connector::QueryResult,
) -> Result<Option<String>, String> {
    let column = result
        .columns
        .iter()
        .position(|c| c.name.eq_ignore_ascii_case("value"))
        .ok_or("the result has no `value` column")?;
    let cell = result
        .rows
        .first()
        .and_then(|row| row.get(column))
        .ok_or("the result has no row")?;
    Ok(match cell {
        serde_json::Value::Null => None,
        serde_json::Value::String(s) => Some(s.clone()),
        other => Some(other.to_string()),
    })
}

/// Classify a read of `STATEMENT_TIMEOUT`.
///
/// A whole number from 1 to 172800 is a bound. `0`, an empty value and NULL
/// are unbounded. Anything else, a failed read included, is unknown. Both
/// unbounded and unknown warn; neither is Critical.
fn classify_statement_timeout(
    read: Result<Option<String>, String>,
) -> (HealthStatus, String, Vec<(String, String)>) {
    const UNBOUNDED: &str = "No statement timeout: nothing bounds how long an orphaned copy of a \
                             statement can run";
    let value = match read {
        Ok(value) => value.unwrap_or_default(),
        Err(e) => {
            return (
                HealthStatus::Warning,
                format!("Could not read the statement timeout: {e}"),
                Vec::new(),
            );
        }
    };
    let value = value.trim();
    if value.is_empty() {
        return (HealthStatus::Warning, UNBOUNDED.into(), Vec::new());
    }
    match value.parse::<u64>() {
        Ok(0) => (HealthStatus::Warning, UNBOUNDED.into(), Vec::new()),
        Ok(secs) if secs < DATABRICKS_MAX_STATEMENT_TIMEOUT_SECS => (
            HealthStatus::Healthy,
            format!("Statement timeout: {secs}s"),
            Vec::new(),
        ),
        Ok(DATABRICKS_MAX_STATEMENT_TIMEOUT_SECS) => (
            HealthStatus::Healthy,
            format!("Statement timeout: {DATABRICKS_MAX_STATEMENT_TIMEOUT_SECS}s (2 days)"),
            vec![(
                "note".into(),
                "this is the system default; a lower value on the warehouse or workspace stops \
                 an orphaned copy sooner"
                    .into(),
            )],
        ),
        _ => (
            HealthStatus::Warning,
            format!("Unexpected statement timeout value: '{value}'"),
            Vec::new(),
        ),
    }
}

/// Lost-update exposure of the configured `[state]` backend: can two runs
/// sharing this state silently overwrite each other's committed watermarks?
///
/// Returns `None` (silent) for [`StateBackend::Local`] — a local state file has
/// a single writer by construction, so `concurrency_control = "off"` is correct
/// there and warning about it would be noise.
///
/// Resolves the mode exactly as a writer does at startup
/// ([`resolve_concurrency_control`][rocky_core::state_sync::resolve_concurrency_control]):
/// an unset `concurrency_control` takes the backend default, and a `cas`
/// request on a conditional-write backend runs the same conditional-write
/// probe (a throwaway object under its own key — never the state object). It
/// also checks for the `cas-required` marker beside the state object. The
/// message names the resolved mode, where it came from, and the probe result.
///
/// Capability is **derived**, never re-listed here: the check asks
/// [`cas_supported_on`][rocky_core::state_sync::cas_supported_on], the same
/// predicate `RemoteStateSession` gates its write path on. A backend that gains
/// compare-and-swap support therefore changes the runtime and this diagnostic in
/// one commit.
///
/// Verdicts:
///
/// - resolved `cas`, probe supported — Healthy. Every write of the shared state
///   object from this writer commits by compare-and-swap: the end-of-run
///   upload, and every ledger seam (`rocky policy` freeze/unfreeze, `rocky gc`,
///   `rocky restore`, and `rocky apply`'s governed rule decision and
///   verify-after custody). The message still says the guarantee is between
///   writers that ALL run with `cas`.
/// - resolved `cas`, probe inconclusive — Warning: the store's support could
///   not be confirmed.
/// - explicit `cas`, probe unsupported — Critical: every writer refuses to
///   start.
/// - resolved `off` while the `cas-required` marker exists — Warning: the
///   configured mode and the marker disagree, and this writer will refuse its
///   uploads.
/// - unset, probe unsupported — Warning: fell back to `off`.
/// - explicit `off` on a backend that would honour `cas` — Warning naming the
///   setting as the fix.
/// - `cas` on a backend that **cannot** honour it — Warning: the engine
///   downgrades to an unconditional upload.
/// - `off` on a backend that cannot honour `cas` either — Warning.
async fn state_concurrency_check(
    config_path: &Path,
    state_path: &Path,
    verbose: bool,
    suggestions: &mut Vec<String>,
) -> Option<HealthCheck> {
    use rocky_core::config::{ConcurrencyControl, StateBackend};
    use rocky_core::state_sync::{
        CasProbeOutcome, ConcurrencySource, StateSyncError, cas_required_marker_present,
        cas_required_marker_relative_key, cas_supported_on, requested_concurrency_control,
        resolve_concurrency_control,
    };

    let start = Instant::now();
    // A config we cannot READ is not the same as a project on `local`.
    // Swallowing the error here would emit no check at all, so `rocky doctor
    // --check state_concurrency` on a broken `rocky.toml` would report
    // `overall: healthy` with exit 0 over a deployment whose protection nobody
    // could confirm. Fail loudly, as the other config-dependent checks do.
    let config = match rocky_core::config::load_rocky_config(config_path) {
        Ok(config) => config,
        Err(e) => {
            return Some(config_load_failed(
                "state_concurrency",
                &e,
                start,
                suggestions,
            ));
        }
    };

    let backend = config.state.backend;
    // Exhaustive by design: a backend added later must decide explicitly
    // whether it is the single-writer local store (this check stays silent) or
    // a shared location the check has to speak about.
    let single_writer_local = match backend {
        StateBackend::Local => true,
        StateBackend::S3 | StateBackend::Gcs | StateBackend::Valkey | StateBackend::Tiered => false,
    };
    if single_writer_local {
        return None;
    }

    // DERIVED, never re-listed here: `cas_supported_on` is the engine's own
    // capability predicate, the one `RemoteStateSession` gates its write path
    // on.
    let cas_supported = cas_supported_on(backend);
    let (requested, source) = requested_concurrency_control(&config.state);
    // The same resolution a writer performs at startup, probe included.
    let resolution = resolve_concurrency_control(&config.state).await;
    let marker_key = cas_required_marker_relative_key(state_path);
    let marker = cas_required_marker_present(&config.state, state_path).await;
    let marker_present = matches!(marker, Ok(Some(true)));

    let probe_text = match &resolution {
        Ok(r) => r
            .probe
            .as_ref()
            .map_or_else(|| "not run".to_string(), ToString::to_string),
        Err(StateSyncError::CasUnsupported { reason, .. }) => format!("unsupported ({reason})"),
        Err(e) => format!("failed ({e})"),
    };
    let resolved_text = match &resolution {
        Ok(r) => r.mode.to_string(),
        Err(_) => "none — writers refuse to start".to_string(),
    };
    let summary = format!(
        "Resolved mode: {resolved_text} (requested {requested}, {source}); conditional-write \
         probe: {probe_text}."
    );

    let (status, message) = match &resolution {
        // Explicit `cas` the store provably does not honour: every writer
        // refuses at startup, so nothing from this config writes state.
        Err(e) => {
            suggestions.push(format!(
                "state_concurrency: the '{backend}' store does not honour conditional writes — \
                 fix the store, or set concurrency_control = \"off\" and serialize writers"
            ));
            (
                HealthStatus::Critical,
                format!(
                    "[state] concurrency_control = \"cas\" cannot run on this '{backend}' store, \
                     so every state writer refuses to start: {e}. {summary}"
                ),
            )
        }
        // The configured mode resolves to `off` but CAS writers have marked the
        // state object: this writer's unconditional uploads will be refused.
        Ok(r) if r.mode == ConcurrencyControl::Off && marker_present => {
            suggestions.push(format!(
                "state_concurrency: set [state] concurrency_control = \"cas\" on this writer; \
                 delete the '{marker_key}' marker only if every writer of this state is \
                 deliberately moving to \"off\""
            ));
            (
                HealthStatus::Warning,
                format!(
                    "[state] concurrency_control resolves to \"off\" on the '{backend}' backend, \
                     but the cas-required marker '{marker_key}' exists: other writers of this \
                     state use compare-and-swap, so every upload from this writer will be \
                     refused. The configured mode and the marker disagree. {summary}"
                ),
            )
        }
        // Resolved `off` and the marker could not be checked. The upload path
        // fails closed on the same error, so say uploads may be refused
        // rather than giving the plain `off` warning.
        Ok(r) if r.mode == ConcurrencyControl::Off && marker.is_err() => {
            let e = marker
                .as_ref()
                .err()
                .map(ToString::to_string)
                .unwrap_or_default();
            suggestions.push(format!(
                "state_concurrency: check read access to '{marker_key}' on the '{backend}' \
                 state location, then re-run rocky doctor"
            ));
            (
                HealthStatus::Warning,
                format!(
                    "[state] concurrency_control resolves to \"off\" on the '{backend}' backend, \
                     and the cas-required marker '{marker_key}' could not be checked ({e}). An \
                     \"off\" upload checks the marker first and is refused while it cannot be \
                     checked, so uploads from this writer may fail. {summary}"
                ),
            )
        }
        Ok(r) if r.mode == ConcurrencyControl::Cas => match &r.probe {
            Some(CasProbeOutcome::Inconclusive(why)) => {
                suggestions.push(format!(
                    "state_concurrency: check read+write access to the '{backend}' state \
                     location, then re-run rocky doctor to confirm conditional-write support"
                ));
                (
                    HealthStatus::Warning,
                    format!(
                        "[state] runs with concurrency_control = \"cas\" on the '{backend}' \
                         backend, but the conditional-write probe could not finish ({why}), so \
                         nobody has confirmed the store enforces it. Writers keep \"cas\" rather \
                         than fall back to unconditional uploads. {summary}"
                    ),
                )
            }
            // Every writer of the shared object from this config commits by
            // compare-and-swap (#1242 removed the last unconditional seam). The
            // message keeps the one condition this check cannot see.
            _ => (
                HealthStatus::Healthy,
                format!(
                    "[state] concurrency_control = \"cas\" protects every state write from this \
                     writer on the '{backend}' backend: the end-of-run upload and the ledger \
                     seams (`rocky policy`, `rocky gc`, `rocky restore`, `rocky apply`) all \
                     commit by compare-and-swap. The protection holds between writers that all \
                     run with \"cas\" — a writer on this state with concurrency_control = \
                     \"off\" still uploads unconditionally until the cas-required marker \
                     exists. {summary}"
                ),
            ),
        },
        // Resolved `off`, no marker. Requested but unsupported by the backend.
        // Distinct from the `off` cases on purpose: the operator has already
        // made the right decision and the engine is silently not honouring it,
        // so the wording must not read as "you forgot to turn it on".
        Ok(_) if requested == ConcurrencyControl::Cas && !cas_supported => {
            suggestions.push(format!(
                "state_concurrency: concurrency_control = \"cas\" cannot take effect on the \
                 '{backend}' backend — move [state] to a backend that performs compare-and-swap \
                 writes, or serialize runs so only one writes this state at a time"
            ));
            (
                HealthStatus::Warning,
                format!(
                    "[state] concurrency_control = \"cas\" is a no-op on the '{backend}' backend: \
                     Rocky performs no compare-and-swap state write there, so each run falls back \
                     to an unconditional upload. This deployment has asked for lost-update \
                     protection and is not getting it — concurrent runs sharing this state can \
                     still silently overwrite each other's committed state. {summary}"
                ),
            )
        }
        // Defaulted to `cas`, but the probe showed the store ignores or rejects
        // conditional writes, so writers fell back to `off`.
        Ok(r) if requested == ConcurrencyControl::Cas => {
            let why = match &r.probe {
                Some(CasProbeOutcome::Unsupported(why)) => why.clone(),
                _ => "the store did not prove support".to_string(),
            };
            suggestions.push(format!(
                "state_concurrency: the '{backend}' store does not honour conditional writes \
                 ({why}) — move [state] to a store that does, or set concurrency_control = \
                 \"off\" explicitly and serialize writers"
            ));
            (
                HealthStatus::Warning,
                format!(
                    "[state] concurrency_control is unset, so the '{backend}' backend defaults to \
                     \"cas\", but this store does not honour conditional writes ({why}): writers \
                     fall back to \"off\" (unconditional, last writer wins). {summary}"
                ),
            )
        }
        // Explicitly turned off, on a backend that would honour `cas`.
        Ok(_) if cas_supported => {
            suggestions.push(
                "state_concurrency: set [state] concurrency_control = \"cas\" (or remove the \
                 explicit \"off\") so a run that loses a write race fails instead of \
                 overwriting the winner's committed state"
                    .into(),
            );
            (
                HealthStatus::Warning,
                format!(
                    "[state] backend = \"{backend}\" runs with concurrency_control = \"off\": the \
                     end-of-run upload is unconditional, so concurrent runs sharing this state can \
                     silently overwrite each other's committed state (last writer wins). This \
                     backend performs compare-and-swap writes — set concurrency_control = \
                     \"cas\". {summary}"
                ),
            )
        }
        // Not enabled, and enabling it would not help on this backend either.
        Ok(_) => {
            suggestions.push(format!(
                "state_concurrency: no concurrency_control setting protects the '{backend}' \
                 backend — move [state] to a backend that performs compare-and-swap writes, or \
                 serialize runs so only one writes this state at a time"
            ));
            (
                HealthStatus::Warning,
                format!(
                    "[state] backend = \"{backend}\" runs with concurrency_control = \"off\", and \
                     Rocky performs no compare-and-swap state write on it, so setting \"cas\" would \
                     not help either: concurrent runs sharing this state can silently overwrite \
                     each other's committed state (last writer wins). {summary}"
                ),
            )
        }
    };

    let details = if verbose {
        let marker_text = match &marker {
            Ok(Some(true)) => format!("present ({marker_key})"),
            Ok(Some(false)) => format!("absent ({marker_key})"),
            Ok(None) => "n/a (no conditional-write object tier)".to_string(),
            Err(e) => format!("unknown ({e})"),
        };
        vec![
            ("backend".into(), backend.to_string()),
            ("concurrency_control".into(), requested.to_string()),
            (
                "concurrency_control_source".into(),
                match source {
                    ConcurrencySource::Explicit => "explicit".to_string(),
                    ConcurrencySource::Defaulted => "backend default".to_string(),
                },
            ),
            ("resolved".into(), resolved_text),
            ("cas_probe".into(), probe_text),
            ("cas_supported".into(), cas_supported.to_string()),
            (
                "cas_effective".into(),
                matches!(&resolution, Ok(r) if r.mode == ConcurrencyControl::Cas).to_string(),
            ),
            ("cas_required_marker".into(), marker_text),
            // Only the default state file's marker is inspected; with
            // `namespacing = "pipeline"` each namespace has its own.
            (
                "cas_required_marker_scope".into(),
                "default state file only".to_string(),
            ),
        ]
    } else {
        Vec::new()
    };

    Some(HealthCheck {
        name: "state_concurrency".into(),
        status,
        message,
        duration_ms: start.elapsed().as_millis() as u64,
        details,
    })
}

/// Health of native orchestration: is a reconciler wedged, and is the timer
/// alive? Returns `None` (silent) when no pipeline declares a `[schedule]`.
///
/// Two signals, both offline (filesystem + state only — never the warehouse):
/// - **Critical** when `.rocky/tick.lock` is held but its heartbeat is stale
///   past [`LOCK_TAKEOVER_AFTER`] — a live-but-wedged reconciler no restart-free
///   takeover can dislodge.
/// - **Warning** when the most recent `last_evaluated_at` across all scheduled
///   pipelines is older than 2× the shortest cron interval — the timer looks
///   dead (nothing is driving ticks). Keyed off cron cadence; a project with
///   only `after`/`freshness` schedules has no fixed interval, so this signal is
///   skipped for it (the wedge Critical still applies).
///
/// Works for both `rocky serve --scheduler` and cron-driven `rocky tick`, since
/// both write the same `tick.lock` heartbeat and `schedule_state`.
/// Quarantined webhook demands sitting in the spool.
///
/// A `.corrupt-*` file is payload the engine could not parse and deliberately
/// did NOT delete, so that a human can look at it. Until this check existed
/// nothing told anyone: `count_corrupt` had no production caller, and a
/// quarantined demand was invisible outside a directory listing (#1712).
///
/// **Silent only when the spool is genuinely absent.** A project that has
/// never received a webhook has no spool directory and nothing to report, so
/// emitting a healthy check there would be noise on every `rocky doctor` run.
///
/// Absence is decided with [`rocky_core::schedule::spool::classify_missing_spool`]
/// (the shared path classifier plus the spool sentinel), not `Path::exists()`. `exists()` follows symlinks, so a spool that is a
/// symlink to a deleted directory answers `false` and would be reported as
/// "no webhooks here" — the shape of #1668/#1707/#1739. A path that is present
/// but cannot be inspected is a WARNING, not silence: absence is unproven, and
/// a spool nobody can read is exactly the state this check exists to surface.
fn spool_check(
    config_path: &Path,
    suggestions: &mut Vec<String>,
    check_set: DoctorCheckSet,
) -> Option<HealthCheck> {
    use rocky_core::path_presence::PathPresence;
    use rocky_core::schedule::spool;

    let start = Instant::now();
    let rocky_dir = crate::commands::scheduler::rocky_dir_for_config(config_path);
    let dir = spool::spool_dir(&rocky_dir);

    // Does the spool exist at all? `read_dir` answers NotFound for both "never
    // created" and "the symlink dangles" — and, on a platform that masks a
    // refused listing, "exists but cannot be listed". Ask the same
    // discriminator the spool's own read sites use, sentinel included (#1903).
    if std::fs::read_dir(dir.as_path()).is_err() {
        match spool::classify_missing_spool(&dir) {
            // Nothing here. No webhook has ever been spooled: stay silent.
            PathPresence::Absent => return None,
            PathPresence::Present { detail } => {
                suggestions.push(format!(
                    "inspect {} — the webhook spool is present but unreadable, so \
                     queued demands cannot be counted",
                    dir.as_path().display()
                ));
                return Some(HealthCheck {
                    name: "spool".into(),
                    status: HealthStatus::Warning,
                    message: format!(
                        "the webhook spool cannot be read: {detail}. Quarantined \
                         demands cannot be counted."
                    ),
                    duration_ms: start.elapsed().as_millis() as u64,
                    details: vec![("spool".into(), dir.as_path().display().to_string())],
                });
            }
        }
    }

    // The local set is a read-only probe: `count_corrupt` can create the
    // spool's sentinel file, so it counts without creating anything.
    let counted = match check_set {
        DoctorCheckSet::All => spool::count_corrupt(&rocky_dir),
        DoctorCheckSet::Local => spool::count_corrupt_read_only(&rocky_dir),
    };
    let (status, message) = match counted {
        Ok(0) => (
            HealthStatus::Healthy,
            "no quarantined webhook demands".to_string(),
        ),
        Ok(n) => {
            suggestions.push(format!(
                "inspect the {n} quarantined webhook demand(s) in {} — each is a \
                 payload the engine could not parse; delete them once handled",
                dir.as_path().display()
            ));
            (
                HealthStatus::Warning,
                format!(
                    "{n} quarantined webhook demand(s) — payload the engine could \
                     not parse and did not delete"
                ),
            )
        }
        Err(e) => {
            suggestions.push(format!(
                "inspect {} — the webhook spool could not be counted",
                dir.as_path().display()
            ));
            (
                HealthStatus::Warning,
                format!("the webhook spool could not be counted: {e}"),
            )
        }
    };

    Some(HealthCheck {
        name: "spool".into(),
        status,
        message,
        duration_ms: start.elapsed().as_millis() as u64,
        details: vec![("spool".into(), dir.as_path().display().to_string())],
    })
}

fn scheduler_check(
    config_path: &Path,
    state_path: &Path,
    verbose: bool,
    suggestions: &mut Vec<String>,
) -> Option<HealthCheck> {
    use rocky_core::schedule::{LOCK_TAKEOVER_AFTER, cron_interval_estimate, probe_tick_lock};

    let start = Instant::now();
    // A config we cannot READ is not the same as a project with no schedules.
    // Swallowing the error here emitted no check at all, so `rocky doctor
    // --check scheduler` on a broken `rocky.toml` reported `overall: healthy`
    // with exit 0 while the resident scheduler skipped every iteration. Fail
    // loudly instead — the same treatment the adapters/pipelines/state checks
    // already give an unreadable config.
    let config = match rocky_core::config::load_rocky_config(config_path) {
        Ok(c) => c,
        Err(e) => return Some(config_load_failed("scheduler", &e, start, suggestions)),
    };
    let scheduled: Vec<(&String, &rocky_core::config::ScheduleConfig)> = config
        .pipelines
        .iter()
        .filter_map(|(name, p)| p.schedule().map(|s| (name, s)))
        .collect();
    if scheduled.is_empty() {
        return None; // Nothing scheduled — stay silent.
    }

    let now = chrono::Utc::now();
    let rocky_dir = crate::commands::scheduler::rocky_dir_for_config(config_path);

    let mut status = HealthStatus::Healthy;
    let mut messages: Vec<String> = Vec::new();
    let mut details: Vec<(String, String)> = Vec::new();

    // 1. Wedged reconciler: lock held with a stale heartbeat.
    match probe_tick_lock(&rocky_dir) {
        Ok(Some(probe)) if probe.held => match probe.heartbeat_age {
            Some(age) if age > LOCK_TAKEOVER_AFTER => {
                status = HealthStatus::Critical;
                suggestions.push("a reconciler is wedged — restart the `rocky serve --scheduler` (or the process running `rocky tick`) that holds `.rocky/tick.lock`".into());
                messages.push(format!(
                    "a reconciler holds .rocky/tick.lock but its heartbeat is {}s stale — it is wedged; restart the holding process",
                    age.as_secs()
                ));
            }
            _ => details.push(("tick_lock".into(), "held by a live reconciler".into())),
        },
        Ok(Some(_)) => details.push(("tick_lock".into(), "free".into())),
        Ok(None) => details.push(("tick_lock".into(), "never taken".into())),
        // A probe we could not perform is not evidence of health: recording the
        // error while leaving the status Healthy reported a green check whose
        // own message said it could not tell.
        Err(e) => {
            status = HealthStatus::Warning;
            messages.push(format!("could not probe the tick lock: {e}"));
        }
    }

    // 2. Dead timer: the newest last_evaluated_at across scheduled pipelines is
    //    older than 2× the shortest cron interval.
    let shortest_interval = scheduled
        .iter()
        .filter_map(|(_, s)| {
            let cron = s.cron.as_deref()?;
            let tz = s.timezone.as_deref().unwrap_or("UTC");
            cron_interval_estimate(cron, tz, now)
        })
        .min();

    // An ABSENT state file is normal — no tick has run yet — and stays healthy.
    // A file that EXISTS but cannot be opened (corrupt, unreadable, forward-
    // incompatible) is a real fault, and discarding that error left the check
    // reporting "reconciler healthy" over a broken store.
    let store = match rocky_core::state::StateStore::open_read_only_or_empty(state_path) {
        Ok(store) => Some(store),
        Err(e) => {
            if state_path.exists() {
                if !matches!(status, HealthStatus::Critical) {
                    status = HealthStatus::Warning;
                }
                messages.push(format!("could not read scheduler state: {e}"));
            }
            None
        }
    };
    let most_recent_eval = store.as_ref().and_then(|store| {
        scheduled
            .iter()
            .filter_map(|(name, _)| {
                store
                    .get_schedule_state(name)
                    .ok()
                    .flatten()?
                    .last_evaluated_at
                    .as_deref()
                    .and_then(|s| chrono::DateTime::parse_from_rfc3339(s).ok())
                    .map(|dt| dt.with_timezone(&chrono::Utc))
            })
            .max()
    });

    match (shortest_interval, most_recent_eval) {
        (Some(interval), Some(last)) => {
            details.push(("last_evaluated".into(), last.to_rfc3339()));
            let age = now.signed_duration_since(last).to_std().unwrap_or_default();
            if age > interval * 2 {
                if !matches!(status, HealthStatus::Critical) {
                    status = HealthStatus::Warning;
                }
                suggestions.push(
                    "no recent scheduler tick — confirm `rocky serve --scheduler` or the cron driving `rocky tick` is running".into(),
                );
                messages.push(format!(
                    "no tick has evaluated any schedule in {}s (>2× the shortest interval, {}s) — the scheduler timer may be dead",
                    age.as_secs(),
                    interval.as_secs()
                ));
            }
        }
        (_, None) => details.push((
            "last_evaluated".into(),
            "never (no tick has run yet)".into(),
        )),
        (None, _) => {} // Only after/freshness schedules — no fixed interval.
    }

    let message = if messages.is_empty() {
        format!(
            "{} scheduled pipeline(s); reconciler healthy",
            scheduled.len()
        )
    } else {
        messages.join("; ")
    };
    if !verbose {
        details.clear();
    }

    Some(HealthCheck {
        name: "scheduler".into(),
        status,
        message,
        duration_ms: start.elapsed().as_millis() as u64,
        details,
    })
}

fn should_run(name: &str, filter: Option<&str>) -> bool {
    filter.is_none_or(|f| f == name)
}

/// Classify on-disk-vs-supported state-schema compatibility for the
/// `state_schema` check.
///
/// `Critical` **iff** the on-disk schema is *newer* than this binary supports
/// (forward-incompatible — the deploy-safety signal). An on-disk schema that is
/// older (auto-migrates forward), exactly equal, or absent is `Healthy`.
fn classify_state_schema(on_disk: Option<u32>, supported: u32) -> (HealthStatus, String) {
    match on_disk {
        Some(found) if found > supported => (
            HealthStatus::Critical,
            format!(
                "on-disk state schema v{found} is newer than this binary supports \
                 (v{supported}); this pod is forward-incompatible. Upgrade rocky. On the \
                 local backend the run refuses unless you set [state] on_schema_mismatch = \
                 recreate, which moves the newer file to <file>.v{found}.bak and runs a \
                 full refresh."
            ),
        ),
        Some(found) if found < supported => (
            HealthStatus::Healthy,
            format!("on-disk state schema v{found} will auto-migrate forward to v{supported}"),
        ),
        Some(found) => (
            HealthStatus::Healthy,
            format!("state schema v{found} matches this binary"),
        ),
        None => (
            HealthStatus::Healthy,
            format!("no on-disk state schema (binary supports v{supported})"),
        ),
    }
}

/// Build a Critical `HealthCheck` for a check whose config could not be
/// loaded, and record a remediation suggestion.
///
/// Checks that need `rocky.toml` (`adapters`, `pipelines`, `state_sync`,
/// `state_rw`) previously swallowed a load error and emitted no check at
/// all, so `rocky doctor --check adapters` on a broken config reported
/// "healthy" with exit 0. Surfacing the failure as Critical makes those
/// scoped checks fail loudly and exit non-zero.
fn config_load_failed(
    check_name: &str,
    err: &impl std::fmt::Display,
    start: Instant,
    suggestions: &mut Vec<String>,
) -> HealthCheck {
    suggestions.push(format!(
        "{check_name}: could not load config — run `rocky doctor --check config` to diagnose"
    ));
    HealthCheck {
        name: check_name.into(),
        status: HealthStatus::Critical,
        message: format!("could not load config: {err} — run `rocky doctor --check config`"),
        duration_ms: start.elapsed().as_millis() as u64,
        details: Vec::new(),
    }
}

/// Best-effort label for the credential shape an adapter is configured to use.
///
/// Surfaced in `rocky doctor --verbose` to help diagnose adapters that look
/// healthy on a structural check but are wired to the wrong auth path. Order
/// matches the auth precedence each adapter actually applies at connect time.
fn credential_kind(adapter: &rocky_core::config::AdapterConfig) -> &'static str {
    if adapter.token.is_some() {
        "token"
    } else if adapter.oauth_token.is_some() {
        "oauth_token"
    } else if adapter.private_key_path.is_some() {
        "key_pair"
    } else if adapter.client_id.is_some() {
        "oauth_client"
    } else if adapter.api_key.is_some() {
        "api_key"
    } else if adapter.password.is_some() {
        "password"
    } else {
        "implicit"
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // -----------------------------------------------------------------------
    // should_run filter logic
    // -----------------------------------------------------------------------

    // -----------------------------------------------------------------------
    // Databricks statement timeout (#2774)
    // -----------------------------------------------------------------------

    #[test]
    fn statement_timeout_classification() {
        let status = |raw: Option<&str>| classify_statement_timeout(Ok(raw.map(str::to_owned))).0;
        for bounded in ["1", "3600", " 86400 ", "172800"] {
            assert!(
                matches!(status(Some(bounded)), HealthStatus::Healthy),
                "{bounded:?}"
            );
        }
        for warns in ["0", "", "  ", "172801", "-1", "48h", "<undefined>"] {
            assert!(
                matches!(status(Some(warns)), HealthStatus::Warning),
                "{warns:?}"
            );
        }
        assert!(matches!(status(None), HealthStatus::Warning));
        assert!(matches!(
            classify_statement_timeout(Err("boom".into())).0,
            HealthStatus::Warning
        ));
        // The system default says it is the default; a configured value does not.
        let details = |raw: &str| classify_statement_timeout(Ok(Some(raw.into()))).2;
        assert_eq!(details("172800").len(), 1);
        assert!(details("3600").is_empty());
    }

    /// The check against a mocked Statement Execution API that answers the
    /// submit of `SET STATEMENT_TIMEOUT` with `response`.
    async fn statement_timeout_against(
        response: wiremock::ResponseTemplate,
    ) -> (HealthCheck, Vec<String>) {
        use rocky_databricks::auth::{Auth, AuthConfig};
        use rocky_databricks::connector::{ConnectorConfig, DatabricksConnector};
        use wiremock::matchers::{body_partial_json, method, path};
        use wiremock::{Mock, MockServer};

        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/api/2.0/sql/statements"))
            .and(body_partial_json(
                serde_json::json!({ "statement": "SET STATEMENT_TIMEOUT" }),
            ))
            .respond_with(response)
            .expect(1)
            .mount(&server)
            .await;
        let auth = Auth::from_config(AuthConfig {
            host: "test.databricks.com".into(),
            token: Some("test-token".into()),
            client_id: None,
            client_secret: None,
        })
        .unwrap();
        let connector = DatabricksConnector::new(
            ConnectorConfig {
                host: "test.databricks.com".into(),
                warehouse_id: "wh-1".into(),
                timeout: std::time::Duration::from_secs(30),
                retry: rocky_core::config::RetryConfig {
                    max_retries: 0,
                    ..Default::default()
                },
            },
            auth,
        )
        .with_base_url(server.uri());

        let mut suggestions = Vec::new();
        let check = statement_timeout_check("dbx", &connector, &mut suggestions).await;
        server.verify().await;
        (check, suggestions)
    }

    fn set_result(columns: &[&str], rows: &serde_json::Value) -> wiremock::ResponseTemplate {
        let columns: Vec<_> = columns
            .iter()
            .enumerate()
            .map(|(position, name)| {
                serde_json::json!({ "name": name, "type_name": "STRING", "position": position })
            })
            .collect();
        wiremock::ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "statement_id": "stmt-1",
            "status": { "state": "SUCCEEDED" },
            "manifest": { "schema": { "columns": columns } },
            "result": { "data_array": rows }
        }))
    }

    #[tokio::test]
    async fn statement_timeout_reads_the_value_column() {
        let (check, suggestions) = statement_timeout_against(set_result(
            &["key", "value"],
            &serde_json::json!([["statement_timeout", "3600"]]),
        ))
        .await;
        assert_eq!(check.name, "statement_timeout/dbx");
        assert!(matches!(check.status, HealthStatus::Healthy), "{check:?}");
        assert_eq!(check.message, "Statement timeout: 3600s");
        assert!(suggestions.is_empty());
    }

    #[tokio::test]
    async fn an_unbounded_statement_timeout_warns_and_suggests_a_bound() {
        let (check, suggestions) = statement_timeout_against(set_result(
            &["key", "value"],
            &serde_json::json!([["statement_timeout", "0"]]),
        ))
        .await;
        assert!(matches!(check.status, HealthStatus::Warning), "{check:?}");
        assert!(check.message.starts_with("No statement timeout"));
        assert_eq!(suggestions.len(), 1);
    }

    #[tokio::test]
    async fn a_statement_timeout_that_cannot_be_read_warns() {
        for response in [
            wiremock::ResponseTemplate::new(403).set_body_string("denied"),
            set_result(&["key"], &serde_json::json!([["statement_timeout"]])),
            set_result(&["key", "value"], &serde_json::json!([])),
        ] {
            let (check, _) = statement_timeout_against(response).await;
            assert!(matches!(check.status, HealthStatus::Warning), "{check:?}");
            assert!(
                check
                    .message
                    .starts_with("Could not read the statement timeout"),
                "{check:?}"
            );
        }
    }

    #[tokio::test]
    async fn statement_timeout_is_silent_without_a_databricks_adapter() {
        let dir = tempfile::tempdir().unwrap();
        let (config, state) = local_project(dir.path());
        let (checks, _) =
            collect_health_checks(&config, &state, Some("statement_timeout"), false).await;
        assert!(checks.is_empty(), "{checks:?}");
    }

    #[tokio::test]
    async fn statement_timeout_with_a_broken_config_is_critical() {
        let dir = tempfile::tempdir().unwrap();
        let config = dir.path().join("rocky.toml");
        std::fs::write(&config, "not = [valid").unwrap();
        let state = dir.path().join("state.redb");
        let (checks, _) =
            collect_health_checks(&config, &state, Some("statement_timeout"), false).await;
        assert_eq!(checks.len(), 1);
        assert!(matches!(checks[0].status, HealthStatus::Critical));
    }

    // -----------------------------------------------------------------------
    // Check sets: `--check-set local` skips the remote and warehouse checks.
    // -----------------------------------------------------------------------

    fn local_project(dir: &Path) -> (std::path::PathBuf, std::path::PathBuf) {
        let config_path = dir.join("rocky.toml");
        std::fs::write(
            &config_path,
            "[adapter]\ntype = \"duckdb\"\npath = \":memory:\"\n",
        )
        .unwrap();
        (config_path, dir.join("state.redb"))
    }

    fn check_names(output: &DoctorOutput) -> Vec<&str> {
        output.checks.iter().map(|c| c.name.as_str()).collect()
    }

    /// The local set leaves out `state_rw`, `state_concurrency` and every
    /// `auth` check, and the full set has them: the first assertion alone would
    /// pass if those checks never ran for this config.
    #[tokio::test]
    async fn the_local_set_excludes_state_rw_and_auth() {
        let dir = tempfile::tempdir().unwrap();
        let (config_path, state_path) = local_project(dir.path());

        let all = doctor_output(&config_path, &state_path, None, DoctorCheckSet::All, false).await;
        let all_names = check_names(&all);
        assert!(all_names.contains(&"state_rw"), "{all_names:?}");
        assert!(
            all_names.iter().any(|n| n.starts_with("auth")),
            "{all_names:?}"
        );

        let local = doctor_output(
            &config_path,
            &state_path,
            None,
            DoctorCheckSet::Local,
            false,
        )
        .await;
        let names = check_names(&local);
        for expected in ["config", "state", "state_schema", "adapters", "pipelines"] {
            assert!(names.contains(&expected), "{expected} missing: {names:?}");
        }
        for skipped in ["state_rw", "state_concurrency"] {
            assert!(!names.contains(&skipped), "{skipped} ran: {names:?}");
        }
        assert!(
            names.iter().all(|n| !n.starts_with("auth")),
            "an auth check ran: {names:?}"
        );
    }

    /// Membership is an allow list: a name that is not listed is not local.
    #[test]
    fn a_check_missing_from_the_local_list_is_not_local() {
        for name in LOCAL_CHECKS {
            assert!(DoctorCheckSet::Local.includes(name), "{name}");
        }
        for name in [
            "state_rw",
            "state_concurrency",
            "auth",
            "auth/default",
            "new_check",
        ] {
            assert!(!DoctorCheckSet::Local.includes(name), "{name}");
            assert!(DoctorCheckSet::All.includes(name), "{name}");
        }
    }

    /// A store another handle holds is a warning, not a critical check, so
    /// `overall` is `warning`. The report comes back as a value: building it
    /// never exits the process.
    #[tokio::test]
    async fn a_busy_state_store_is_a_warning_in_the_local_set() {
        let dir = tempfile::tempdir().unwrap();
        let (config_path, state_path) = local_project(dir.path());
        let holder = rocky_core::state::StateStore::open(&state_path).unwrap();

        let output = doctor_output(
            &config_path,
            &state_path,
            None,
            DoctorCheckSet::Local,
            false,
        )
        .await;
        let state = output.checks.iter().find(|c| c.name == "state").unwrap();
        assert!(matches!(state.status, HealthStatus::Warning), "{state:?}");
        assert!(
            state.message.contains("Cannot open state store"),
            "{state:?}"
        );
        assert!(
            output
                .checks
                .iter()
                .all(|c| !matches!(c.status, HealthStatus::Critical)),
            "{:?}",
            output.checks
        );
        assert_eq!(output.overall, "warning");
        drop(holder);
    }

    /// A critical check comes back as `overall: critical`; only the CLI
    /// wrapper turns that into an exit code. Reaching the assertion proves the
    /// builder did not exit.
    #[tokio::test]
    async fn a_critical_report_is_returned_not_exited() {
        let dir = tempfile::tempdir().unwrap();
        let config_path = dir.path().join("rocky.toml");
        std::fs::write(&config_path, "this is = not [valid toml").unwrap();
        let state_path = dir.path().join("state.redb");
        let output = doctor_output(
            &config_path,
            &state_path,
            None,
            DoctorCheckSet::Local,
            false,
        )
        .await;
        assert_eq!(output.overall, "critical");
    }

    // -----------------------------------------------------------------------
    // #1712: quarantined webhook demands were invisible. `count_corrupt` had
    // no production caller, so a `.corrupt-*` file — payload the engine could
    // not parse and deliberately did not delete — showed up nowhere.
    // -----------------------------------------------------------------------

    /// A project that has never received a webhook has no spool, and a healthy
    /// "0 quarantined demands" line on every `rocky doctor` run would be noise.
    /// Silence is right here, and it is the ONLY case where it is right.
    #[test]
    fn spool_check_is_silent_when_no_spool_exists() {
        let dir = tempfile::tempdir().unwrap();
        let config_path = dir.path().join("rocky.toml");
        std::fs::write(&config_path, "").unwrap();

        let mut suggestions = Vec::new();
        assert!(super::spool_check(&config_path, &mut suggestions, DoctorCheckSet::All).is_none());
        assert!(suggestions.is_empty());
    }

    #[test]
    fn spool_check_reports_healthy_when_the_spool_holds_no_corrupt_demands() {
        let dir = tempfile::tempdir().unwrap();
        let config_path = dir.path().join("rocky.toml");
        std::fs::write(&config_path, "").unwrap();
        let spool = dir.path().join(".rocky").join("pending-demands");
        std::fs::create_dir_all(&spool).unwrap();
        // An ordinary queued demand is not a quarantined one.
        std::fs::write(spool.join("abc123"), "{}").unwrap();

        let mut suggestions = Vec::new();
        let check = super::spool_check(&config_path, &mut suggestions, DoctorCheckSet::All)
            .expect("spool exists");
        assert!(matches!(check.status, HealthStatus::Healthy), "{check:?}");
        assert!(suggestions.is_empty());
    }

    #[test]
    fn spool_check_warns_and_counts_quarantined_demands() {
        let dir = tempfile::tempdir().unwrap();
        let config_path = dir.path().join("rocky.toml");
        std::fs::write(&config_path, "").unwrap();
        let spool = dir.path().join(".rocky").join("pending-demands");
        std::fs::create_dir_all(&spool).unwrap();
        std::fs::write(spool.join("abc123"), "{}").unwrap();
        std::fs::write(spool.join("def456.corrupt-1757000000"), "not json").unwrap();
        std::fs::write(spool.join("ghi789.corrupt-1757000001"), "also not json").unwrap();

        let mut suggestions = Vec::new();
        let check = super::spool_check(&config_path, &mut suggestions, DoctorCheckSet::All)
            .expect("spool exists");
        assert!(matches!(check.status, HealthStatus::Warning), "{check:?}");
        assert!(check.message.contains('2'), "names the count: {check:?}");
        assert_eq!(suggestions.len(), 1, "{suggestions:?}");
        assert!(
            suggestions[0].contains("pending-demands"),
            "points at the directory: {suggestions:?}"
        );
    }

    /// The discriminator for the whole check. A spool that is a symlink to a
    /// deleted directory answers `false` to `Path::exists()`, because `exists`
    /// follows the link — so an `exists()`-based silence condition would report
    /// "this project has no webhooks" for a spool that is right there and
    /// broken. That is #1668 / #1707 / #1739, and this test is what stops it
    /// being written a fourth time.
    ///
    /// Present-but-unreadable is a WARNING, never silence: absence is unproven,
    /// and a spool nobody can read is exactly what this check exists to surface.
    #[cfg(unix)]
    #[test]
    fn spool_check_warns_on_a_dangling_symlink_rather_than_reading_it_as_absent() {
        let dir = tempfile::tempdir().unwrap();
        let config_path = dir.path().join("rocky.toml");
        std::fs::write(&config_path, "").unwrap();
        let rocky = dir.path().join(".rocky");
        std::fs::create_dir_all(&rocky).unwrap();

        let gone = dir.path().join("a-directory-that-was-deleted");
        std::os::unix::fs::symlink(&gone, rocky.join("pending-demands")).unwrap();
        assert!(
            !rocky.join("pending-demands").exists(),
            "the fixture must exhibit the condition: exists() follows the link \
             and answers false"
        );

        let mut suggestions = Vec::new();
        let check = super::spool_check(&config_path, &mut suggestions, DoctorCheckSet::All)
            .expect("a dangling spool is NOT absent");
        assert!(matches!(check.status, HealthStatus::Warning), "{check:?}");
        assert!(
            check.message.contains("cannot be read"),
            "says what is wrong: {check:?}"
        );
        assert_eq!(suggestions.len(), 1, "{suggestions:?}");
    }

    #[test]
    fn should_run_no_filter_always_matches() {
        assert!(should_run("auth", None));
        assert!(should_run("config", None));
        assert!(should_run("state", None));
    }

    #[test]
    fn should_run_exact_match() {
        assert!(should_run("auth", Some("auth")));
    }

    #[test]
    fn should_run_mismatch() {
        assert!(!should_run("auth", Some("config")));
        assert!(!should_run("config", Some("auth")));
    }

    // -----------------------------------------------------------------------
    // A broken rocky.toml under a config-dependent check must surface as
    // Critical, not silently report healthy (EF2).
    // -----------------------------------------------------------------------

    #[tokio::test]
    async fn broken_config_under_adapters_check_is_critical() {
        use std::io::Write;

        let dir = tempfile::tempdir().unwrap();
        let config_path = dir.path().join("rocky.toml");
        // Syntactically invalid TOML (unterminated string).
        let mut f = std::fs::File::create(&config_path).unwrap();
        write!(f, "[adapter.x]\ntype = \"duckdb\nbroken").unwrap();
        drop(f);
        let state_path = dir.path().join("state.redb");

        let (checks, _suggestions) =
            collect_health_checks(&config_path, &state_path, Some("adapters"), false).await;

        // The check ran and reported Critical (rather than emitting nothing
        // and letting the overall status default to healthy).
        let adapters = checks
            .iter()
            .find(|c| c.name == "adapters")
            .expect("adapters check must be emitted even when config fails to load");
        assert!(
            matches!(adapters.status, HealthStatus::Critical),
            "broken config must yield a Critical adapters check, got {:?}",
            adapters.status
        );
        assert!(
            checks
                .iter()
                .any(|c| matches!(c.status, HealthStatus::Critical)),
            "doctor must report at least one Critical so it exits non-zero"
        );
    }

    // -----------------------------------------------------------------------
    // state_concurrency — lost-update exposure of the remote state backend
    // -----------------------------------------------------------------------

    /// Write a `rocky.toml` with the given `[state]` body and collect the
    /// `state_concurrency` check for it, against a fresh in-memory object store
    /// (the check probes conditional writes and looks for the `cas-required`
    /// marker, so it does I/O).
    async fn state_concurrency_checks(state_block: &str) -> Vec<HealthCheck> {
        state_concurrency_checks_with(state_block, |_| {}, &[], false).await
    }

    /// As [`state_concurrency_checks`], with a hook that can arm faults on the
    /// in-memory store and a list of object keys to seed before the check runs.
    async fn state_concurrency_checks_with(
        state_block: &str,
        prepare: impl FnOnce(&rocky_core::fault_store::FaultHandle),
        seed: &[&str],
        verbose: bool,
    ) -> Vec<HealthCheck> {
        use rocky_core::state_sync::remote_testing::{install_global, serial_guard};
        let _serial = serial_guard();
        let (store, faults) = rocky_core::fault_store::FaultingStore::wrap(std::sync::Arc::new(
            object_store::memory::InMemory::new(),
        ));
        let provider =
            rocky_core::object_store::ObjectStoreProvider::from_store(store, "s3", "example", "");
        let _guard = install_global(provider.clone());
        for key in seed {
            provider
                .put(key, bytes::Bytes::from_static(b"{}"))
                .await
                .unwrap();
        }
        prepare(&faults);

        let dir = tempfile::tempdir().unwrap();
        let config_path = dir.path().join("rocky.toml");
        std::fs::write(
            &config_path,
            format!(
                "[adapter.db]\ntype = \"duckdb\"\n\
                 [pipeline.raw]\ntype = \"transformation\"\n\
                 [pipeline.raw.target]\nadapter = \"db\"\n\
                 [state]\n{state_block}"
            ),
        )
        .unwrap();
        let state_path = dir.path().join("state.redb");
        collect_health_checks(
            &config_path,
            &state_path,
            Some("state_concurrency"),
            verbose,
        )
        .await
        .0
    }

    fn the_check(checks: &[HealthCheck]) -> &HealthCheck {
        checks
            .iter()
            .find(|c| c.name == "state_concurrency")
            .expect("a remote backend must emit the check")
    }

    /// The marker key for the doctor fixture's state path (`state.redb` at the
    /// legacy, non-namespaced location).
    fn fixture_marker_key() -> String {
        rocky_core::state_sync::cas_required_marker_relative_key(std::path::Path::new(
            "/tmp/state.redb",
        ))
    }

    /// #1228: an unset `concurrency_control` on a conditional-write backend
    /// resolves to `cas` once the probe confirms support, and the check says
    /// so — resolved mode, where it came from, and the probe result.
    #[tokio::test]
    async fn unset_concurrency_control_on_s3_defaults_to_cas_and_reports_the_probe() {
        let checks = state_concurrency_checks("backend = \"s3\"\ns3_bucket = \"example\"\n").await;
        let check = the_check(&checks);
        assert!(
            matches!(check.status, HealthStatus::Healthy),
            "defaulted cas on a supporting store is protected, got {:?}: {}",
            check.status,
            check.message,
        );
        assert!(
            check
                .message
                .contains("Resolved mode: cas (requested cas, default)")
                && check.message.contains("conditional-write probe: supported"),
            "the message must report the resolved mode and the probe: {}",
            check.message,
        );
    }

    /// Verbose details carry the resolution and the marker state.
    #[tokio::test]
    async fn verbose_details_report_resolution_probe_and_marker() {
        let checks = state_concurrency_checks_with(
            "backend = \"s3\"\ns3_bucket = \"example\"\n",
            |_| {},
            &[],
            true,
        )
        .await;
        let details = &the_check(&checks).details;
        let get = |k: &str| {
            details
                .iter()
                .find(|(key, _)| key == k)
                .map(|(_, v)| v.as_str())
                .unwrap_or_else(|| panic!("missing detail {k}: {details:?}"))
        };
        assert_eq!(get("resolved"), "cas");
        assert_eq!(get("concurrency_control_source"), "backend default");
        assert_eq!(get("cas_probe"), "supported");
        assert!(get("cas_required_marker").starts_with("absent"));
    }

    /// #1228: the configured mode and the marker disagree — this writer is on
    /// `off` but a CAS writer has marked the state object. Every upload from
    /// this writer will be refused, and doctor must say so before a run does.
    #[tokio::test]
    async fn explicit_off_with_the_cas_required_marker_warns_that_they_disagree() {
        let marker = fixture_marker_key();
        let checks = state_concurrency_checks_with(
            "backend = \"s3\"\ns3_bucket = \"example\"\nconcurrency_control = \"off\"\n",
            |_| {},
            &[marker.as_str()],
            false,
        )
        .await;
        let check = the_check(&checks);
        assert!(
            matches!(check.status, HealthStatus::Warning),
            "got {:?}",
            check.status
        );
        assert!(
            check.message.contains("disagree") && check.message.contains(&marker),
            "the warning must name the disagreement and the marker: {}",
            check.message,
        );
    }

    /// Without the marker, explicit `off` keeps the ordinary opt-out warning —
    /// the disagreement wording is reserved for the marker case.
    #[tokio::test]
    async fn explicit_off_without_the_marker_does_not_claim_disagreement() {
        let checks = state_concurrency_checks(
            "backend = \"s3\"\ns3_bucket = \"example\"\nconcurrency_control = \"off\"\n",
        )
        .await;
        assert!(!the_check(&checks).message.contains("disagree"));
    }

    /// #1228: an unset mode on a store that ignores conditional writes falls
    /// back to `off`, and doctor reports the fallback rather than Healthy.
    #[tokio::test]
    async fn unset_mode_on_a_store_ignoring_conditional_writes_reports_the_fallback() {
        let checks = state_concurrency_checks_with(
            "backend = \"s3\"\ns3_bucket = \"example\"\n",
            |faults| faults.ignore_conditional_writes(true),
            &[],
            false,
        )
        .await;
        let check = the_check(&checks);
        assert!(
            matches!(check.status, HealthStatus::Warning),
            "got {:?}: {}",
            check.status,
            check.message
        );
        assert!(
            check.message.contains("fall back to \"off\"")
                && check.message.contains("Resolved mode: off"),
            "{}",
            check.message,
        );
    }

    /// #1228: an explicit `cas` on a store that ignores conditional writes is
    /// Critical — every writer refuses to start.
    #[tokio::test]
    async fn explicit_cas_on_a_store_ignoring_conditional_writes_is_critical() {
        let checks = state_concurrency_checks_with(
            "backend = \"s3\"\ns3_bucket = \"example\"\nconcurrency_control = \"cas\"\n",
            |faults| faults.ignore_conditional_writes(true),
            &[],
            false,
        )
        .await;
        let check = the_check(&checks);
        assert!(
            matches!(check.status, HealthStatus::Critical),
            "got {:?}: {}",
            check.status,
            check.message
        );
        assert!(
            check.message.contains("refuses to start"),
            "{}",
            check.message
        );
    }

    /// A local state file has one writer by construction, so `off` is correct
    /// and warning about it would be noise.
    #[tokio::test]
    async fn state_concurrency_is_silent_on_the_local_backend() {
        let checks = state_concurrency_checks("backend = \"local\"\n").await;
        assert!(
            !checks.iter().any(|c| c.name == "state_concurrency"),
            "local ⇒ the check stays silent, got {checks:?}",
        );
    }

    /// The dangerous direction: a remote backend explicitly running
    /// last-writer-wins.
    #[tokio::test]
    async fn remote_backend_with_explicit_off_warns() {
        let checks = state_concurrency_checks(
            "backend = \"s3\"\ns3_bucket = \"example\"\nconcurrency_control = \"off\"\n",
        )
        .await;
        let check = checks
            .iter()
            .find(|c| c.name == "state_concurrency")
            .expect("a remote backend must emit the check");
        assert!(
            matches!(check.status, HealthStatus::Warning),
            "remote + off is a lost-update exposure, got {:?}",
            check.status,
        );
        assert!(
            check.message.contains("concurrency_control = \"cas\""),
            "the warning must name the fix: {}",
            check.message,
        );
    }

    /// The sharper case: the operator asked for protection on a backend that
    /// cannot provide it, so the request silently downgrades. The message must
    /// say CAS is *unavailable*, not merely unconfigured.
    ///
    /// Deliberately pinned to a backend the engine reports as unsupported via
    /// `cas_supported_on` rather than a hardcoded name — see
    /// `cas_verdict_tracks_the_engine_capability_predicate`, which covers every
    /// backend so this stays honest when one gains support.
    #[tokio::test]
    async fn cas_on_a_backend_without_conditional_writes_warns() {
        assert!(
            !rocky_core::state_sync::cas_supported_on(rocky_core::config::StateBackend::Valkey),
            "fixture assumes valkey performs no compare-and-swap write",
        );
        let checks = state_concurrency_checks(
            "backend = \"valkey\"\nconcurrency_control = \"cas\"\nvalkey_url = \"redis://example\"\n",
        )
        .await;
        let check = checks
            .iter()
            .find(|c| c.name == "state_concurrency")
            .expect("a remote backend must emit the check");
        assert!(
            matches!(check.status, HealthStatus::Warning),
            "cas that cannot take effect is not healthy, got {:?}",
            check.status,
        );
        assert!(
            check.message.contains("no-op") && check.message.contains("unconditional upload"),
            "the message must say the setting cannot take effect: {}",
            check.message,
        );
    }

    /// `cas` on a conditional-write backend is Healthy since #1242: every
    /// writer of the shared object, the ledger seams included, commits by
    /// compare-and-swap. The message must still name the one condition the
    /// check cannot see — a writer left on `off`.
    #[tokio::test]
    async fn cas_on_an_object_store_backend_is_healthy_once_every_seam_is_cas() {
        let checks = state_concurrency_checks(
            "backend = \"s3\"\nconcurrency_control = \"cas\"\ns3_bucket = \"example\"\n",
        )
        .await;
        let check = checks
            .iter()
            .find(|c| c.name == "state_concurrency")
            .expect("a remote backend must emit the check");
        assert!(
            matches!(check.status, HealthStatus::Healthy),
            "every writer commits by CAS, so this must be Healthy, got {:?}",
            check.status,
        );
        for writer in [
            "end-of-run",
            "rocky policy",
            "rocky gc",
            "rocky restore",
            "rocky apply",
        ] {
            assert!(
                check.message.contains(writer),
                "the message must name `{writer}` as protected: {}",
                check.message,
            );
        }
        assert!(
            !check
                .message
                .contains("still uploads state unconditionally on every backend"),
            "no seam bypasses CAS any more: {}",
            check.message,
        );
        assert!(
            check
                .message
                .contains("concurrency_control = \"off\" still uploads unconditionally"),
            "the message must say the guarantee needs every writer on cas: {}",
            check.message,
        );
    }

    /// Each of the four remote combinations is distinguishable from its message
    /// alone — an operator has to be able to tell "not enabled" from "cannot be
    /// honoured" from "protected" without reading the source. Only effective
    /// CAS is Healthy.
    #[tokio::test]
    async fn every_remote_warning_is_distinguishable_from_its_message() {
        let cases = [
            // (state block, a phrase unique to this case)
            (
                "backend = \"s3\"\ns3_bucket = \"example\"\nconcurrency_control = \"off\"\n",
                "set concurrency_control = \"cas\"",
            ),
            (
                "backend = \"valkey\"\nvalkey_url = \"redis://example\"\n",
                "would not help either",
            ),
            (
                "backend = \"valkey\"\nvalkey_url = \"redis://example\"\nconcurrency_control = \"cas\"\n",
                "is a no-op",
            ),
            (
                "backend = \"s3\"\ns3_bucket = \"example\"\nconcurrency_control = \"cas\"\n",
                "all commit by compare-and-swap",
            ),
        ];

        let mut seen: Vec<String> = Vec::new();
        for (block, marker) in cases {
            let checks = state_concurrency_checks(block).await;
            let check = checks
                .iter()
                .find(|c| c.name == "state_concurrency")
                .expect("a remote backend must emit the check");
            let effective = block.contains("s3") && !block.contains("\"off\"");
            assert_eq!(
                matches!(check.status, HealthStatus::Healthy),
                effective,
                "only effective CAS is Healthy, got {:?} for {block}",
                check.status,
            );
            assert!(
                check.message.contains(marker),
                "message for {block} must contain {marker:?}: {}",
                check.message,
            );
            assert!(
                !seen.contains(&check.message),
                "two cases produced the identical message, so an operator cannot tell them \
                 apart: {}",
                check.message,
            );
            seen.push(check.message.clone());
        }
    }

    /// The verdict must be *derived* from the engine's capability predicate,
    /// never from a backend list copied into the check. Asserted across every
    /// remote backend and both settings: the check reports `cas` as taking
    /// effect exactly when `cas_effective` says compare-and-swap really happens.
    ///
    /// Both the status (Healthy exactly when CAS is effective) and the
    /// *message class* must track the predicate. This is what keeps the check correct
    /// when a backend gains compare-and-swap support: a stale hardcoded list
    /// would tell an operator their `cas` setting is a no-op when it is in fact
    /// working, pushing them off a correct configuration.
    #[tokio::test]
    async fn cas_verdict_tracks_the_engine_capability_predicate() {
        use rocky_core::config::{ConcurrencyControl, StateBackend, StateConfig};

        let remote = [
            (
                StateBackend::S3,
                "backend = \"s3\"\ns3_bucket = \"example\"\n",
            ),
            (
                StateBackend::Gcs,
                "backend = \"gcs\"\ngcs_bucket = \"example\"\n",
            ),
            (
                StateBackend::Valkey,
                "backend = \"valkey\"\nvalkey_url = \"redis://example\"\n",
            ),
            (
                StateBackend::Tiered,
                "backend = \"tiered\"\ns3_bucket = \"example\"\nvalkey_url = \"redis://example\"\n",
            ),
        ];

        for (backend, base) in remote {
            for control in [
                None,
                Some(ConcurrencyControl::Off),
                Some(ConcurrencyControl::Cas),
            ] {
                let block = match control {
                    None => base.to_string(),
                    Some(mode) => format!("{base}concurrency_control = \"{mode}\"\n"),
                };
                let label = control.map_or_else(|| "unset".to_string(), |m| m.to_string());
                let checks = state_concurrency_checks(&block).await;
                let check = checks
                    .iter()
                    .find(|c| c.name == "state_concurrency")
                    .unwrap_or_else(|| panic!("{backend} must emit the check"));
                let control_label = &label;

                let effective = rocky_core::state_sync::cas_effective(&StateConfig {
                    backend,
                    concurrency_control: control,
                    ..StateConfig::default()
                });
                // Healthy exactly when every write commits by CAS (#1242).
                assert_eq!(
                    matches!(check.status, HealthStatus::Healthy),
                    effective,
                    "{backend} + {control_label}: Healthy must track cas_effective \
                     (effective={effective}), got {:?}",
                    check.status,
                );
                // "is a no-op" is the phrase reserved for a `cas` request the
                // backend cannot honour. It must appear exactly when the engine
                // says compare-and-swap does NOT take effect — that equivalence
                // is what proves the check reads the engine's predicate rather
                // than a copied backend list.
                let says_no_op = check.message.contains("is a no-op");
                assert_eq!(
                    says_no_op,
                    control == Some(ConcurrencyControl::Cas) && !effective,
                    "{backend} + {control_label}: the no-op wording must track cas_effective \
                     (effective={effective}) — {}",
                    check.message,
                );
                if effective {
                    assert!(
                        check.message.contains("still uploads unconditionally"),
                        "{backend} + {control_label}: an effective-CAS writer must be told the \
                         guarantee needs every writer on cas — {}",
                        check.message,
                    );
                }
            }
        }
    }

    /// Fail-closed: a config we cannot read is not evidence of a `local`
    /// backend, and must not let `--check state_concurrency` exit 0 green.
    #[tokio::test]
    async fn state_concurrency_fails_loudly_on_unreadable_config() {
        let dir = tempfile::tempdir().unwrap();
        let config_path = dir.path().join("rocky.toml");
        std::fs::write(&config_path, "this is not valid toml : : :").unwrap();
        let state_path = dir.path().join("state.redb");

        let (checks, _) =
            collect_health_checks(&config_path, &state_path, Some("state_concurrency"), false)
                .await;

        let check = checks
            .iter()
            .find(|c| c.name == "state_concurrency")
            .expect("an unreadable config must still emit the check");
        assert!(
            matches!(check.status, HealthStatus::Critical),
            "a config we cannot read must not report healthy, got {:?}",
            check.status,
        );
    }

    // -----------------------------------------------------------------------
    // scheduler check — silent unless scheduled; emitted (healthy) otherwise
    // -----------------------------------------------------------------------

    /// A config that cannot be parsed is NOT "no schedules": swallowing the load
    /// error emitted no check at all, so `rocky doctor --check scheduler` on a
    /// broken `rocky.toml` reported healthy with exit 0 while a resident
    /// scheduler was skipping every iteration.
    #[tokio::test]
    async fn scheduler_check_fails_loudly_on_unreadable_config() {
        let dir = tempfile::tempdir().unwrap();
        let config_path = dir.path().join("rocky.toml");
        std::fs::write(&config_path, "this is not valid toml : : :").unwrap();
        let state_path = dir.path().join("state.redb");

        let (checks, _) =
            collect_health_checks(&config_path, &state_path, Some("scheduler"), false).await;

        let check = checks
            .iter()
            .find(|c| c.name == "scheduler")
            .expect("an unreadable config must still emit a scheduler check");
        assert!(
            !matches!(check.status, HealthStatus::Healthy),
            "a config we cannot read must not report healthy, got {:?}",
            check.status,
        );
    }

    #[tokio::test]
    async fn scheduler_check_is_silent_without_a_schedule() {
        let dir = tempfile::tempdir().unwrap();
        let config_path = dir.path().join("rocky.toml");
        std::fs::write(
            &config_path,
            "[adapter.db]\ntype = \"duckdb\"\n[pipeline.raw]\ntype = \"transformation\"\n[pipeline.raw.target]\nadapter = \"db\"\n",
        )
        .unwrap();
        let state_path = dir.path().join("state.redb");

        let (checks, _) =
            collect_health_checks(&config_path, &state_path, Some("scheduler"), false).await;
        assert!(
            !checks.iter().any(|c| c.name == "scheduler"),
            "no [schedule] anywhere ⇒ the scheduler check stays silent",
        );
    }

    #[tokio::test]
    async fn scheduler_check_healthy_for_a_scheduled_pipeline_with_no_reconciler() {
        let dir = tempfile::tempdir().unwrap();
        let config_path = dir.path().join("rocky.toml");
        std::fs::write(
            &config_path,
            "[adapter.db]\ntype = \"duckdb\"\n[pipeline.raw]\ntype = \"transformation\"\n[pipeline.raw.target]\nadapter = \"db\"\n[pipeline.raw.schedule]\ncron = \"0 3 * * *\"\n",
        )
        .unwrap();
        let state_path = dir.path().join("state.redb");

        let (checks, _) =
            collect_health_checks(&config_path, &state_path, Some("scheduler"), false).await;
        let scheduler = checks
            .iter()
            .find(|c| c.name == "scheduler")
            .expect("a scheduled pipeline ⇒ the scheduler check is emitted");
        // No tick lock has ever been taken and no tick has run — nothing is
        // wedged and there is no stale timer to warn about yet.
        assert!(
            matches!(scheduler.status, HealthStatus::Healthy),
            "no reconciler running is not itself unhealthy, got {:?}",
            scheduler.status
        );
    }

    // -----------------------------------------------------------------------
    // state_schema check — forward-incompat is Critical, everything else OK
    // -----------------------------------------------------------------------

    #[test]
    fn classify_state_schema_forward_incompat_is_critical() {
        // On-disk NEWER than supported → Critical, with both versions named.
        let (status, msg) = classify_state_schema(Some(9), 7);
        assert!(matches!(status, HealthStatus::Critical));
        assert!(msg.contains("v9") && msg.contains("v7"), "got: {msg}");
    }

    #[test]
    fn classify_state_schema_older_equal_or_absent_is_healthy() {
        // Older auto-migrates forward; equal matches; absent is fine.
        assert!(matches!(
            classify_state_schema(Some(6), 9).0,
            HealthStatus::Healthy
        ));
        assert!(matches!(
            classify_state_schema(Some(9), 9).0,
            HealthStatus::Healthy
        ));
        assert!(matches!(
            classify_state_schema(None, 9).0,
            HealthStatus::Healthy
        ));
    }

    #[tokio::test]
    async fn state_schema_check_healthy_when_no_state_file() {
        // A fresh pod (no state file yet) is healthy under `state_schema` — the
        // check must not fail a pod merely because state hasn't been written.
        let dir = tempfile::tempdir().unwrap();
        let config_path = dir.path().join("rocky.toml");
        let state_path = dir.path().join("state.redb"); // does not exist
        let (checks, _suggestions) =
            collect_health_checks(&config_path, &state_path, Some("state_schema"), false).await;
        let check = checks
            .iter()
            .find(|c| c.name == "state_schema")
            .expect("state_schema check must be emitted");
        assert!(
            matches!(check.status, HealthStatus::Healthy),
            "missing state file must be healthy, got {:?}",
            check.status
        );
    }

    #[tokio::test]
    async fn state_schema_check_healthy_on_current_version_store() {
        // A freshly-created store stamped at the current version is healthy.
        let dir = tempfile::tempdir().unwrap();
        let config_path = dir.path().join("rocky.toml");
        let state_path = dir.path().join("state.redb");
        drop(rocky_core::state::StateStore::open(&state_path).unwrap());
        let (checks, _suggestions) =
            collect_health_checks(&config_path, &state_path, Some("state_schema"), true).await;
        let check = checks
            .iter()
            .find(|c| c.name == "state_schema")
            .expect("state_schema check must be emitted");
        assert!(matches!(check.status, HealthStatus::Healthy));
    }

    #[test]
    fn doctor_critical_exit_code_is_not_run_partial_success() {
        // Doctor-critical and run-partial-success are different conditions
        // and must not share exit code 2.
        assert_eq!(DOCTOR_CRITICAL_EXIT_CODE, 3);
        assert_ne!(DOCTOR_CRITICAL_EXIT_CODE, 2);
    }

    // -----------------------------------------------------------------------
    // DuckDB adapter ping succeeds (real adapter, exercises WarehouseAdapter::ping)
    // -----------------------------------------------------------------------

    #[cfg(feature = "duckdb")]
    #[tokio::test]
    async fn duckdb_warehouse_ping_healthy() {
        use rocky_core::traits::WarehouseAdapter;
        use rocky_duckdb::adapter::DuckDbWarehouseAdapter;

        let adapter = DuckDbWarehouseAdapter::in_memory().expect("in-memory DuckDB");
        // Default ping runs `SELECT 1`.
        adapter.ping().await.expect("DuckDB ping should succeed");
    }

    #[cfg(feature = "duckdb")]
    #[tokio::test]
    async fn duckdb_discovery_ping_healthy() {
        use rocky_core::traits::DiscoveryAdapter;
        use rocky_duckdb::adapter::DuckDbWarehouseAdapter;
        use rocky_duckdb::discovery::DuckDbDiscoveryAdapter;

        let wh = DuckDbWarehouseAdapter::in_memory().expect("in-memory DuckDB");
        let discovery = DuckDbDiscoveryAdapter::new(wh.shared_connector());
        // Default ping runs `discover("")` — should succeed on empty DB.
        discovery
            .ping()
            .await
            .expect("DuckDB discovery ping should succeed");
    }

    // -----------------------------------------------------------------------
    // Mock adapter whose ping fails -> produces Critical health check
    // -----------------------------------------------------------------------

    /// Minimal warehouse adapter whose `ping` always fails.
    struct FailingWarehouseAdapter;

    #[async_trait::async_trait]
    impl rocky_core::traits::WarehouseAdapter for FailingWarehouseAdapter {
        fn dialect(&self) -> &dyn rocky_core::traits::SqlDialect {
            unimplemented!("not needed for ping test")
        }

        async fn execute_statement(&self, _sql: &str) -> rocky_core::traits::AdapterResult<()> {
            Err(rocky_core::traits::AdapterError::msg("connection refused"))
        }

        async fn execute_query(
            &self,
            _sql: &str,
        ) -> rocky_core::traits::AdapterResult<rocky_core::traits::QueryResult> {
            Err(rocky_core::traits::AdapterError::msg("connection refused"))
        }

        async fn describe_table(
            &self,
            _table: &rocky_ir::TableRef,
        ) -> rocky_core::traits::AdapterResult<Vec<rocky_ir::ColumnInfo>> {
            Err(rocky_core::traits::AdapterError::msg("connection refused"))
        }
    }

    /// Minimal discovery adapter whose `ping` always fails.
    struct FailingDiscoveryAdapter;

    #[async_trait::async_trait]
    impl rocky_core::traits::DiscoveryAdapter for FailingDiscoveryAdapter {
        async fn discover(
            &self,
            _schema_prefix: &str,
        ) -> rocky_core::traits::AdapterResult<rocky_core::source::DiscoveryResult> {
            Err(rocky_core::traits::AdapterError::msg("unauthorized"))
        }
    }

    #[tokio::test]
    async fn mock_warehouse_ping_failure_produces_critical() {
        use rocky_core::traits::WarehouseAdapter;

        let adapter = FailingWarehouseAdapter;
        let err = adapter.ping().await.unwrap_err();

        // Simulate what the auth check does: map the error to a Critical HealthCheck.
        let check = HealthCheck {
            name: "auth/failing".into(),
            status: HealthStatus::Critical,
            message: format!("Ping failed: {err}"),
            duration_ms: 0,
            details: Vec::new(),
        };

        assert!(matches!(check.status, HealthStatus::Critical));
        assert!(check.message.contains("connection refused"));
    }

    #[tokio::test]
    async fn mock_discovery_ping_failure_produces_critical() {
        use rocky_core::traits::DiscoveryAdapter;

        let adapter = FailingDiscoveryAdapter;
        let err = adapter.ping().await.unwrap_err();

        let check = HealthCheck {
            name: "auth/failing_discovery".into(),
            status: HealthStatus::Critical,
            message: format!("Discovery ping failed: {err}"),
            duration_ms: 0,
            details: Vec::new(),
        };

        assert!(matches!(check.status, HealthStatus::Critical));
        assert!(check.message.contains("unauthorized"));
    }

    // -----------------------------------------------------------------------
    // credential_kind — verbose adapter detail heuristic
    // -----------------------------------------------------------------------

    fn empty_adapter(adapter_type: &str) -> rocky_core::config::AdapterConfig {
        rocky_core::config::AdapterConfig {
            adapter_type: adapter_type.into(),
            kind: None,
            host: None,
            http_path: None,
            token: None,
            client_id: None,
            client_secret: None,
            timeout_secs: None,
            destination_id: None,
            api_key: None,
            api_secret: None,
            account: None,
            warehouse: None,
            username: None,
            password: None,
            oauth_token: None,
            private_key_path: None,
            pat: None,
            role: None,
            database: None,
            project_id: None,
            location: None,
            path: None,
            extension_directory: None,
            attach: Vec::new(),
            offline: false,
            allow_sync_trigger: false,
            schemas: Vec::new(),
            retry: rocky_core::config::RetryConfig::default(),
            cache: None,
            ratelimit: None,
            stampede: None,
            circuit_breaker: None,
            extra: rocky_core::env_string::ExtraMap::new(),
        }
    }

    #[test]
    fn credential_kind_databricks_pat() {
        let mut a = empty_adapter("databricks");
        a.token = Some(rocky_core::redacted::RedactedString::new("dapi_x".into()));
        assert_eq!(credential_kind(&a), "token");
    }

    #[test]
    fn credential_kind_databricks_oauth_m2m() {
        let mut a = empty_adapter("databricks");
        a.client_id = Some("client_123".into());
        a.client_secret = Some(rocky_core::redacted::RedactedString::new("secret".into()));
        assert_eq!(credential_kind(&a), "oauth_client");
    }

    #[test]
    fn credential_kind_snowflake_oauth() {
        let mut a = empty_adapter("snowflake");
        a.oauth_token = Some(rocky_core::redacted::RedactedString::new("oauth_x".into()));
        assert_eq!(credential_kind(&a), "oauth_token");
    }

    #[test]
    fn credential_kind_snowflake_keypair() {
        let mut a = empty_adapter("snowflake");
        a.private_key_path = Some("/etc/rocky/snowflake.pem".into());
        assert_eq!(credential_kind(&a), "key_pair");
    }

    #[test]
    fn credential_kind_snowflake_password() {
        let mut a = empty_adapter("snowflake");
        a.password = Some(rocky_core::redacted::RedactedString::new("pw".into()));
        assert_eq!(credential_kind(&a), "password");
    }

    #[test]
    fn credential_kind_fivetran_api_key() {
        let mut a = empty_adapter("fivetran");
        a.api_key = Some(rocky_core::redacted::RedactedString::new("key".into()));
        assert_eq!(credential_kind(&a), "api_key");
    }

    /// BigQuery and DuckDB don't carry credentials in [adapter.*] — auth is
    /// resolved from the environment (ADC, in-memory). "implicit" (rather
    /// than "none") signals "not misconfigured, just env-based" and avoids
    /// alarming a user whose adapter is actually fine.
    #[test]
    fn credential_kind_bigquery_implicit() {
        let mut a = empty_adapter("bigquery");
        a.project_id = Some("my-gcp-project".into());
        a.location = Some("US".into());
        assert_eq!(credential_kind(&a), "implicit");
    }

    /// Token wins when more than one credential field is set — matches the
    /// auth precedence the Databricks adapter applies at connect time.
    #[test]
    fn credential_kind_token_precedence() {
        let mut a = empty_adapter("databricks");
        a.token = Some(rocky_core::redacted::RedactedString::new("t".into()));
        a.client_id = Some("c".into());
        a.password = Some(rocky_core::redacted::RedactedString::new("p".into()));
        assert_eq!(credential_kind(&a), "token");
    }

    // -----------------------------------------------------------------------
    // HealthCheck JSON contract — empty `details` must not appear in payloads
    // (existing dagster fixtures depend on this; the field only materializes
    // under `--verbose`).
    // -----------------------------------------------------------------------

    #[test]
    fn health_check_json_omits_empty_details() {
        let check = HealthCheck {
            name: "config".into(),
            status: HealthStatus::Healthy,
            message: "ok".into(),
            duration_ms: 0,
            details: Vec::new(),
        };
        let json = serde_json::to_string(&check).unwrap();
        assert!(!json.contains("details"), "empty details leaked: {json}");
    }

    #[test]
    fn health_check_json_emits_populated_details() {
        let check = HealthCheck {
            name: "config".into(),
            status: HealthStatus::Healthy,
            message: "ok".into(),
            duration_ms: 0,
            details: vec![("path".into(), "/etc/rocky.toml".into())],
        };
        let json = serde_json::to_string(&check).unwrap();
        assert!(
            json.contains("\"details\":[[\"path\",\"/etc/rocky.toml\"]]"),
            "{json}"
        );
    }
}
