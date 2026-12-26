//! HTTP API routes for `rocky serve`.
//!
//! Exposes the compiler's semantic graph and the run/quality state store as
//! a REST API:
//! ```text
//! GET  /api/v1/health                          → liveness (auth-exempt)
//! GET  /api/v1/meta                             → engine + config fingerprint
//! GET  /api/v1/project                          → the project served (typed, no CLI twin)
//! GET  /api/v1/models                           → list all models (dashboard-only)
//! GET  /api/v1/models/:name                     → model details (dashboard-only)
//! GET  /api/v1/models/:name/lineage             → column-level lineage
//! GET  /api/v1/models/:name/lineage/:column     → trace single column
//! GET  /api/v1/models/:name/history             → per-model run history
//! GET  /api/v1/models/:name/metrics             → per-model quality snapshots
//! GET  /api/v1/runs                             → project run history
//! GET  /api/v1/products                         → every product (= rocky product list)
//! GET  /api/v1/products/:name                   → one product (= rocky product status)
//! GET  /api/v1/review/queue                     → pending escalations (= rocky review --queue)
//! GET  /api/v1/review/:plan_id/status           → one plan's sign-off (= rocky review --status)
//! GET  /api/v1/compile                          → full compile result
//! GET  /api/v1/dag                              → full unified DAG
//! GET  /api/v1/dag/layers                       → execution layers (typed, no CLI twin)
//! GET  /api/v1/dag/status                       → latest DAG run status (typed, no CLI twin)
//! POST /api/v1/compile                          → trigger recompilation
//! POST /api/v1/jobs/run                         → submit a run job    → 202 {job_id}
//! POST /api/v1/jobs/plan                        → submit a plan job   → 202 {job_id}
//! POST /api/v1/jobs/apply                       → submit an apply job → 202 {job_id}
//! POST /api/v1/jobs/approve                     → approve a plan (= rocky review --approve) → 202 {job_id}
//! POST /api/v1/jobs/test                        → submit a test job   → 202 {job_id}
//! POST /api/v1/jobs/ci                          → submit a ci job     → 202 {job_id}
//! POST /api/v1/jobs/freeze                      → submit a freeze job → 202 {job_id}
//! POST /api/v1/jobs/unfreeze                    → submit an unfreeze  → 202 {job_id}
//! POST /api/v1/jobs/preview                     → submit a preview create → 202 {job_id}
//! POST /api/v1/jobs/promote                     → plan a branch promote (= rocky plan promote) → 202 {job_id}
//! GET  /api/v1/branches                         → the branch list (= rocky branch list)
//! POST /api/v1/jobs/product_approve             → approve a product spec (= rocky product approve) → 202 {job_id}
//! POST /api/v1/jobs/compact                     → plan a compaction (= rocky compact) → 202 {job_id}
//! POST /api/v1/jobs/diff                        → structural model diff (= rocky ci-diff) → 202 {job_id}
//! POST /api/v1/jobs/lineage_diff                → model diff + downstream impact (= rocky lineage-diff) → 202 {job_id}
//! GET  /api/v1/jobs                             → jobs in flight + the newest finished, newest first
//! GET  /api/v1/jobs/:id                          → job status (+ embedded result when done)
//! POST /api/v1/jobs/:id/cancel                   → stop a job this process started → 202 {job_id, signal, terminates_delivered}
//! ```
//!
//! ## Contract (`/api/v1`)
//!
//! The refitted read routes — `compile`, `lineage` (+ column), `dag`,
//! `runs`, `models/:name/history`, `models/:name/metrics` — serve the
//! **canonical typed output cores** (`compile_output`, `lineage_output`,
//! `dag_output`, …). Their response bytes are byte-for-byte identical to
//! `rocky <verb> --output json` (pretty-printed, trailing newline) so an
//! embedder on the HTTP API and a consumer on the SDK/MCP see the same data.
//! (`compile`'s wall-clock `compile_timings` are the one non-deterministic
//! field; everything else is deterministic given the same project + state.)
//!
//! `health`, `models`, `models/:name`, `dag/layers` and `dag/status` have
//! **no CLI counterpart** — no verb lists compiled models with their graph
//! edges, and the DAG status is populated by the in-process executor only.
//! They still serve typed payloads (`HealthOutput`, `ModelListOutput`,
//! `ModelDetailOutput`, `DagLayersOutput`, `DagStatusOutput`) exported
//! through the same schema registry as every CLI output, so the OpenAPI
//! document and the generated bindings describe them; `/meta` advertises
//! the `estate` capability for them. Only `POST /compile` is still an
//! ad-hoc server-lifecycle body.
//!
//! All routes except `/api/v1/health` require a Bearer token when one is
//! configured on [`ServerState`]; see [`rocky_server::auth`]. A token
//! configured with `--token-scope read-only` authenticates the same way but
//! is refused `403 forbidden_read_only_token` on every request whose HTTP
//! method is not safe (`GET`, `HEAD`, `OPTIONS`) — so every route below that
//! serves `POST` (or any method added later) is unreachable with one. Error
//! responses carry the [`ErrorEnvelope`] body (`{code, message,
//! remediation_hint}`), never an empty body — including the router-level
//! fallbacks (`404 route_not_found` for an unmatched path,
//! `405 method_not_allowed` for a known path hit with the wrong method), the
//! scope refusal above, and malformed path parameters (`400 bad_request`).
//! The one exception: a
//! request the HTTP stack rejects before it reaches the router (e.g.
//! malformed HTTP or an aborted body read) is answered below this layer and
//! carries no envelope.

use std::sync::Arc;

use axum::body::Bytes;
use axum::extract::{FromRequestParts, Path, State};
use axum::http::header::{CACHE_CONTROL, CONTENT_TYPE, RETRY_AFTER};
use axum::http::request::Parts;
use axum::http::{HeaderMap, HeaderValue, Method, StatusCode, Uri};
use axum::middleware;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::{Deserialize, Serialize};

use rocky_core::config::PolicyPrincipal;
use rocky_core::state::PersistedJob;
use rocky_server::auth::{build_cors_layer, require_bearer_token};
use rocky_server::state::ServerState;

use crate::commands::audit::{
    compute_audit, compute_audit_for, compute_audit_scorecard, parse_window, plan_file_path,
    resolve_product_scope,
};
use crate::commands::product::{
    ProductJournalOutput, ProductListOutput, ProductStatusOutput, product_journal_in,
    product_list_in, product_names_in, product_status_in,
};
use crate::commands::review::{
    ReviewMarkerState, compute_review_queue, compute_review_status_with_approver,
    review_marker_state,
};
use crate::commands::{BriefSince, compute_brief};
use crate::commands::{
    PolicyShowMarkers, assemble_policy_show, load_policy_show_markers, policy_show_config,
    policy_show_remote_backend, policy_show_unconsulted_ledger, read_policy_show_ledger,
};
use crate::commands::{
    ScheduleStatusError, column_lineage_output, compile_output_scoped, dag_output,
    history_runs_output, lineage_output, metrics_output, model_history_output,
    schedule_status_output, schemas_hash,
};
use crate::output::{
    AuditForOutput, AuditOutput, AuditScorecardOutput, BranchListOutput, BriefOutput,
    PolicyRulesOutput, ProductMonthCostOutput, ProjectOutput, ReviewOutput, ReviewQueueOutput,
    ReviewStatusOutput, ScorecardDimension,
};
use crate::output::{
    ColumnLineageOutput, CompileOutput, DagExecutionOutput, DagLayersOutput, DagNodeResultOutput,
    DagNodeStatusOutput, DagOutput, DagStatusOutput, ErrorEnvelope, HealthOutput, HistoryOutput,
    JOB_LIST_FINISHED_LIMIT, JobActor, JobKind, JobListOutput, JobState, JobStatus, LineageOutput,
    MetaOutput, MetricsOutput, ModelColumnOutput, ModelDetailOutput, ModelHistoryOutput,
    ModelListEntry, ModelListOutput, ScheduleSpoolOutput, ScheduleStatusOutput, SettingsOutput,
    TokenScopeLabel, TokenSettings, TypedColumnOutput, WebhookSecretStatus, cap_model_sql,
};
use rocky_core::config_error_text::{
    REASON_NOT_SHOWN, redacted_error_chain, with_config_errors_redacted,
};

use crate::commands::package::PackageListOutput;
use crate::output::ConfigStatus;
use crate::output::{CatalogOutput, GcReportOutput, HooksListOutput, LintOutput};
use crate::output::{ComplianceOutput, RecipeHistoryOutput, ReplayCheckOutput};
use rocky_core::process::GroupSignal;
use rocky_server::auth::{ServeAuth, TokenScope};
use rocky_server::jobs::{CancelMessage, CancelRequest, DeliveryRecorder};
use rocky_server::token_file::Caller;

/// Bind config for [`serve`].
///
/// Defaults bind to `127.0.0.1:8080` (loopback only) — the LAN-leak class
/// of bug doesn't reproduce unless the operator opts into a non-loopback
/// host *and* configures a Bearer token.
#[derive(Debug, Clone)]
pub struct ServeConfig {
    /// Bind host. Defaults to `127.0.0.1`. A non-loopback host (e.g.
    /// `0.0.0.0`) requires `ServerState::auth` to be `Some`.
    pub host: String,
    /// Listen port.
    pub port: u16,
}

impl Default for ServeConfig {
    fn default() -> Self {
        Self {
            host: "127.0.0.1".to_string(),
            port: 8080,
        }
    }
}

/// Build the axum router with all API routes.
///
/// ## Adding a route? Two rules, both load-bearing
///
/// 1. Register it **before** the `.layer(require_bearer_token)` call below.
///    `Router::layer` only wraps what is already in the router, so a route
///    (or fallback) appended after that call would silently **dodge auth**.
///    The probe test `every_declared_route_is_auth_wrapped_except_health`
///    fails on such a route — do not weaken it.
/// 2. Mirror it in [`api_v1_routes`]. That table anchors `/meta.routes` and
///    the generated OpenAPI paths; the probe test
///    `every_declared_route_is_registered_on_the_router` fails when the two
///    drift.
///
/// A route registered with any method is additionally counted by
/// `router_registers_no_undeclared_route`,
/// so it cannot land without appearing in [`api_v1_routes`] — which is what
/// the read-scope test enumerates. The read-scope *guarantee* does not depend
/// on either table: `rocky_server::auth` refuses on the HTTP method before
/// routing, so a new mutating route is covered with no edit there — provided
/// it is registered above the layer (rule 1) and its method is genuinely not
/// safe. A mutating `GET` would pass; see `rocky_server::auth::is_safe_method`
/// for the two stated limits.
pub fn router(state: Arc<ServerState>) -> Router {
    let cors = build_cors_layer(&state.allowed_origins);

    let api = Router::new()
        .route("/api/v1/health", get(health))
        .route("/api/v1/meta", get(meta))
        .route("/api/v1/project", get(project))
        .route("/api/v1/models", get(list_models))
        .route("/api/v1/models/{name}", get(get_model))
        .route("/api/v1/models/{name}/lineage", get(model_lineage))
        .route("/api/v1/models/{name}/lineage/{column}", get(trace_column))
        .route("/api/v1/models/{name}/history", get(model_history))
        .route("/api/v1/models/{name}/metrics", get(model_metrics))
        .route("/api/v1/runs", get(list_runs))
        .route("/api/v1/compile", get(compile_status))
        .route("/api/v1/compile", post(trigger_compile))
        .route("/api/v1/dag", get(full_dag))
        .route("/api/v1/dag/layers", get(dag_layers))
        .route("/api/v1/dag/status", get(dag_status))
        .route("/api/v1/jobs/run", post(submit_run))
        .route("/api/v1/jobs/plan", post(submit_plan))
        .route("/api/v1/jobs/apply", post(submit_apply))
        .route("/api/v1/jobs/approve", post(submit_approve))
        .route("/api/v1/jobs/test", post(submit_test))
        .route("/api/v1/jobs/ci", post(submit_ci))
        .route("/api/v1/jobs/freeze", post(submit_freeze))
        .route("/api/v1/jobs/unfreeze", post(submit_unfreeze))
        .route("/api/v1/jobs/preview", post(submit_preview))
        .route("/api/v1/jobs/promote", post(submit_promote))
        .route("/api/v1/jobs/product_approve", post(submit_product_approve))
        .route("/api/v1/jobs/compact", post(submit_compact))
        .route("/api/v1/jobs/diff", post(submit_diff))
        .route("/api/v1/jobs/lineage_diff", post(submit_lineage_diff))
        .route("/api/v1/branches", get(list_branches))
        .route("/api/v1/jobs", get(list_jobs))
        .route("/api/v1/jobs/{id}", get(get_job))
        .route("/api/v1/jobs/{id}/cancel", post(cancel_job))
        .route("/api/v1/schedule", get(schedule_status))
        .route("/api/v1/schedule/spool", get(schedule_spool))
        .route("/api/v1/settings", get(settings))
        .route("/api/v1/policy", get(policy_show))
        .route("/api/v1/products", get(list_products))
        .route("/api/v1/products/{name}", get(get_product))
        .route("/api/v1/products/{name}/journal", get(product_journal))
        .route("/api/v1/cost/month", get(cost_month))
        .route("/api/v1/review/queue", get(review_queue))
        .route("/api/v1/review/{plan_id}", get(review_diff))
        .route("/api/v1/review/{plan_id}/status", get(review_status))
        .route("/api/v1/models/{name}/rows", get(model_rows))
        .route("/api/v1/brief", get(governor_brief))
        .route("/api/v1/audit", get(audit_ledger))
        .route("/api/v1/audit/scorecard", get(audit_scorecard))
        .route("/api/v1/custody/{subject}", get(custody_chain))
        .route("/api/v1/compliance", get(compliance))
        .route("/api/v1/runs/{id}/replay-check", get(replay_check))
        .route("/api/v1/recipes/{hash}/history", get(recipe_history))
        .route("/api/v1/catalog", get(catalog))
        .route("/api/v1/packages", get(packages))
        .route("/api/v1/hooks", get(hooks_list))
        .route("/api/v1/retention", get(retention))
        .route("/api/v1/gc/derivable", get(gc_derivable))
        .route("/api/v1/lint", get(lint))
        .route("/api/v1/doctor", get(doctor_local))
        .route("/api/v1/estimate", get(estimate))
        .route("/api/v1/freshness", get(freshness))
        // Webhook ingress. Registered BEFORE the auth layer like every route, but
        // the middleware PREFIX-exempts `/api/v1/hooks/trigger/{pipeline}` from
        // the Bearer token (see `rocky_server::auth`): the handler authenticates
        // with its own `X-Rocky-Signature` HMAC instead. The exemption is scoped
        // to a single segment so it can never widen to another route.
        .route("/api/v1/hooks/trigger/{pipeline}", post(webhook_trigger))
        // Envelope fallbacks (see the module doc's error contract). Both are
        // registered BEFORE the auth layer so they are auth-wrapped like every
        // route: with a token configured, an unauthenticated probe of an
        // unknown path is a 401, not a route-existence oracle.
        .fallback(fallback_route_not_found)
        // Applies to the method routers registered ABOVE this line.
        .method_not_allowed_fallback(fallback_method_not_allowed)
        .layer(middleware::from_fn_with_state(
            state.clone(),
            require_bearer_token,
        ))
        .layer(cors)
        .with_state(state.clone());

    // The browser UI's files are public (they carry no data, and the page
    // must load before it has a token to send), so they sit OUTSIDE the
    // bearer layer above. They exist only with `--ui`; without it there is
    // no `/ui` path, and the API fallback answers as before.
    let app = if state.ui.is_some() {
        api.merge(crate::ui::ui_router(state.clone()))
    } else {
        api
    };

    app
        // The `Host`/`Origin` guard is outermost so it precedes routing for
        // every request, UI files included. It runs on every loopback bind,
        // every `--ui` bind and with `--tls-terminated`; it is a no-op only
        // on a non-loopback bind with neither flag.
        .layer(middleware::from_fn_with_state(
            state,
            rocky_server::auth::require_known_host,
        ))
        // A body over the limit is refused by the extractors with a bare
        // `413`; this rewrites it into the envelope. Every mode, but only
        // routes whose handler reads a body: `DefaultBodyLimit` is enforced
        // by the body extractors, so a handler with none (`health`) is not
        // limited here.
        .layer(middleware::map_response(
            crate::ui::envelope_payload_too_large,
        ))
        .layer(axum::extract::DefaultBodyLimit::max(
            crate::ui::MAX_REQUEST_BODY_BYTES,
        ))
        // OUTERMOST, and it must stay last: on the response path a layer runs
        // after everything applied before it, so this sees the 413 envelope,
        // the 421 host refusal, the 401, the 404/405 fallbacks and every
        // handler that builds its own Response — including `trigger_compile`,
        // which hand-builds a body carrying `config_error`. A filter installed
        // at a responder type would miss those while looking correct (#1897).
        .layer(middleware::from_fn(
            crate::secret_filter::redact_response_secrets,
        ))
}

/// Start the HTTP server.
///
/// Before the router serves, persisted jobs left IN FLIGHT — `running` or
/// `queued` — by a previous sidecar process are swept to `failed` (see
/// [`sweep_interrupted_jobs`]).
///
/// A record in any other non-terminal state is deliberately left alone. It was
/// written by a version this one does not know, and rewriting it would destroy
/// a payload this version cannot reproduce. Nothing is stranded either way:
/// `job_status_from` renders an unrecognized state as terminal `failed`, so a
/// poller on `GET /api/v1/jobs/{id}` sees a terminal state whether or not the
/// sweep touched the record.
///
/// # Errors
///
/// Returns an error when:
/// - the bind host is non-loopback (e.g. `0.0.0.0`) and no Bearer token
///   is configured on `state` — exposing the API on the LAN without
///   auth would leak model SQL, file paths, and run history;
/// - the listener fails to bind (port in use, permissions, etc.);
/// - the axum runtime returns an error.
pub async fn serve(
    state: Arc<ServerState>,
    config: ServeConfig,
    shutdown: rocky_core::schedule::Drain,
    ready: rocky_core::schedule::Drain,
) -> anyhow::Result<()> {
    if !is_loopback(&config.host) && state.auth.is_open() {
        anyhow::bail!(
            "rocky serve refuses to bind {host} without a Bearer token. \
             Pass --token <secret> (or set ROCKY_SERVE_TOKEN), pass \
             --token-file <path>, or bind to 127.0.0.1 (the default).",
            host = config.host,
        );
    }

    // Startup reconciliation, ONCE, before the router serves: any job this
    // process submits from here on can never be swept. Best-effort — a locked
    // state store (e.g. a concurrent CLI run) only defers the sweep to the
    // next restart, it never blocks serving.
    let sweep_path = state_path_for(&state);
    match tokio::task::spawn_blocking(move || sweep_interrupted_jobs(&sweep_path)).await {
        Ok(Ok(0)) => {}
        Ok(Ok(swept)) => {
            tracing::warn!(
                swept,
                "marked jobs interrupted by a previous engine shutdown as failed"
            );
        }
        Ok(Err(e)) => {
            tracing::warn!(error = %e, "job-record sweep failed; stale `running` records may linger");
        }
        Err(e) => {
            tracing::warn!(error = %e, "job-record sweep task failed");
        }
    }

    // Each job child leads its own process group (`run_job_child`), so the
    // Ctrl-C that stops this server no longer reaches a running job by
    // itself. Forward it: on shutdown every job this process started gets
    // the same terminate signal a Cancel sends. Only a job's own task can
    // signal its child, so the forward is awaited below, before this function
    // returns and the runtime with it.
    let forward = {
        let cancels = state.job_cancels.clone();
        let shutdown = shutdown.clone();
        tokio::spawn(async move {
            shutdown.signalled().await;
            let answers = cancels.terminate_all();
            let _ = tokio::time::timeout(SHUTDOWN_TERMINATE_TIMEOUT, async {
                for answer in answers {
                    let _ = answer.await;
                }
            })
            .await;
        })
    };

    let app = router(state);
    let bind_addr = format!("{}:{}", config.host, config.port);
    let listener = tokio::net::TcpListener::bind(&bind_addr).await?;
    tracing::info!(addr = %bind_addr, "rocky serve listening");
    // Readiness: the startup job sweep has completed and the listener is bound, so
    // it is now safe for the resident scheduler (if any) to take its first tick —
    // any job it submits from here on is past the sweep and cannot be clobbered,
    // and no scheduled child runs before the server is actually up. A bind failure
    // returns above via `?` without raising this, so the scheduler — which awaits
    // readiness against shutdown — exits without ticking.
    ready.signal();
    // Graceful shutdown: on `shutdown` (SIGTERM/ctrl-c, shared with the scheduler
    // loop) axum stops accepting and drains in-flight requests before returning.
    let raise = shutdown.clone();
    let served = axum::serve(listener, app)
        .with_graceful_shutdown(async move { shutdown.signalled().await })
        .await;
    // A clean return means `shutdown` was raised. An error return may not
    // have raised it, and the jobs must still be stopped: their children no
    // longer share this process's group. Raising it twice is harmless.
    raise.signal();
    let _ = forward.await;
    served?;
    Ok(())
}

/// Returns `true` when `host` resolves to loopback only.
///
/// Accepts the textual forms we actually emit / accept on the CLI:
/// `127.0.0.1`, `::1`, `localhost`. Anything else (including `0.0.0.0`
/// and external addresses) is treated as non-loopback.
pub(crate) fn is_loopback(host: &str) -> bool {
    matches!(host, "127.0.0.1" | "::1" | "localhost")
}

// --- Response + error plumbing ---

/// A JSON response body serialized with the SAME formatting that
/// `rocky <verb> --output json` emits — pretty-printed (2-space indent)
/// with a trailing newline — so `GET /api/v1/*` response bytes are
/// byte-for-byte identical to the CLI's stdout. See
/// [`crate::output::print_json`], whose default (non-compact) branch this
/// mirrors.
struct PrettyJson<T>(T);

impl<T: Serialize> IntoResponse for PrettyJson<T> {
    fn into_response(self) -> Response {
        match serde_json::to_string_pretty(&self.0) {
            Ok(mut body) => {
                body.push('\n');
                let mut resp = body.into_response();
                resp.headers_mut()
                    .insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
                resp
            }
            Err(e) => ApiError::internal(format!("serializing response: {e}")).into_response(),
        }
    }
}

/// A structured API error: an HTTP status *class* plus the [`ErrorEnvelope`]
/// body carrying a stable `code`, a human `message`, and an optional
/// `remediation_hint`. Replaces the bare, empty-bodied `StatusCode` errors so
/// embedders get an actionable, machine-switchable failure on every route.
struct ApiError {
    status: StatusCode,
    envelope: ErrorEnvelope,
    /// Seconds for a `Retry-After` header, on the refusals where the caller
    /// should come back rather than give up. `None` on every other error, so
    /// the header appears only where it means something.
    retry_after_seconds: Option<u32>,
}

impl ApiError {
    fn new(status: StatusCode, code: &str, message: impl Into<String>, hint: Option<&str>) -> Self {
        Self {
            status,
            envelope: ErrorEnvelope {
                code: code.to_string(),
                message: message.into(),
                remediation_hint: hint.map(str::to_string),
                running_job_id: None,
            },
            retry_after_seconds: None,
        }
    }

    /// Attach a `Retry-After`, in seconds, to a refusal the caller should
    /// retry.
    fn retry_after(mut self, seconds: u32) -> Self {
        self.retry_after_seconds = Some(seconds);
        self
    }

    /// `503` — no compile result is available yet (the initial compile
    /// hasn't finished, or it failed). Distinct from [`ApiError::engine_busy`],
    /// which means "a run is holding the state lock".
    fn engine_not_ready() -> Self {
        Self::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "engine_not_ready",
            "the engine has no compile result available yet",
            Some("retry after the initial compile completes, or POST /api/v1/compile"),
        )
    }

    /// `503` — the state store is locked by a running job (retryable). A
    /// concurrent `rocky run` (or an API mutation job) holds the redb flock
    /// for the duration of the run; the three state-backed read routes are
    /// unavailable until it finishes.
    ///
    /// When the lock holder is a mutation job submitted through THIS sidecar,
    /// `running_job_id` carries its id so the embedder can poll
    /// `GET /api/v1/jobs/{id}` instead of blind-retrying. An external writer
    /// (e.g. a concurrent CLI `rocky run`) has no job id, so it stays `None`.
    /// `500` — a `rocky.toml` the engine could not read or parse. Deliberately
    /// not the retryable `503`: retrying will not make an invalid config parse.
    ///
    /// `message` must already be redacted ([`ConfigError::redacted_message`]
    /// or [`redacted_error_chain`]): it holds no value from the config file.
    /// The CLI's report is unchanged.
    ///
    /// [`ConfigError::redacted_message`]: rocky_core::config::ConfigError::redacted_message
    fn config_invalid(message: &str) -> Self {
        Self::new(
            StatusCode::INTERNAL_SERVER_ERROR,
            "config_invalid",
            message.to_string(),
            Some("fix the config and retry; `rocky validate` reports the specific error"),
        )
    }

    fn engine_busy(running_job_id: Option<String>) -> Self {
        let mut err = Self::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "engine_busy",
            "the state store is locked by a running job",
            Some("state locked by a running job; retry"),
        );
        err.envelope.running_job_id = running_job_id;
        err
    }

    /// `409` — the state store on disk lacks tables this server reads, and a
    /// read never creates them (`StateStore::open_read_only` takes no write
    /// transaction against a store that holds anything, #1978). Only a store
    /// written by a Rocky older than schema v22 can be in this state.
    ///
    /// On a real `rocky serve` this is rare: the startup job sweep
    /// ([`sweep_interrupted_jobs`]) opens the store read-write before the
    /// router serves, and a read-write open creates every missing table and
    /// re-stamps. So a store that is old at startup is migrated before the
    /// first read. What reaches this arm is a store that CHANGED under a
    /// running server (a file copied or restored over it), or a startup sweep
    /// that could not open the store (it is best-effort under lock
    /// contention). Either way one read-write open fixes it — restarting
    /// `rocky serve`, or any read-write command such as `rocky run`.
    ///
    /// Deliberately not the retryable `503`: no amount of retrying migrates a
    /// store, so a client must not back off and try again; it must tell an
    /// operator.
    fn state_needs_migration(found: Option<u32>, expected: u32, missing: &[String]) -> Self {
        let stamp = found.map_or_else(|| "unversioned".to_string(), |v| format!("v{v}"));
        let hint = format!(
            "restart `rocky serve`, or run any read-write command such as `rocky run` \
             against this project once, to migrate the store to v{expected}; reads never \
             migrate it"
        );
        Self::new(
            StatusCode::CONFLICT,
            "state_needs_migration",
            format!(
                "the state store is stamped {stamp} and lacks tables this server reads ({})",
                missing.join(", ")
            ),
            Some(hint.as_str()),
        )
    }

    /// `404` — the named model is not in the compiled graph.
    fn model_not_found(name: &str) -> Self {
        Self::new(
            StatusCode::NOT_FOUND,
            "model_not_found",
            format!("model '{name}' not found"),
            Some("check the model name against GET /api/v1/models"),
        )
    }

    /// `404` — no spec file and no state record under this product name.
    fn product_not_found(name: &str) -> Self {
        Self::new(
            StatusCode::NOT_FOUND,
            "product_not_found",
            format!("product '{name}' not found"),
            Some("list the products this project knows at GET /api/v1/products"),
        )
    }

    /// `404` — no run with this id (or, for `latest`, no run at all).
    fn run_not_found(message: String) -> Self {
        Self::new(
            StatusCode::NOT_FOUND,
            "run_not_found",
            message,
            Some("list the recorded runs at GET /api/v1/runs"),
        )
    }

    /// `404` — no persisted plan file under this id.
    fn plan_not_found(plan_id: &str) -> Self {
        Self::new(
            StatusCode::NOT_FOUND,
            "plan_not_found",
            format!("plan '{plan_id}' not found"),
            Some("list the pending plans at GET /api/v1/review/queue"),
        )
    }

    /// `409` — a review marker exists for the plan but is malformed, or
    /// names another plan. An integrity fault of custody files, not a server
    /// fault; the CLI refuses the same way.
    fn review_marker_malformed(plan_id: &str, reason: &str) -> Self {
        Self::new(
            StatusCode::CONFLICT,
            "review_marker_malformed",
            format!("review marker for plan '{plan_id}' is invalid: {reason}"),
            Some("re-approve with `rocky review <plan-id> --approve` to rewrite it atomically"),
        )
    }

    /// `404` — no job with this id (neither in-memory nor persisted).
    fn job_not_found(id: &str) -> Self {
        Self::new(
            StatusCode::NOT_FOUND,
            "job_not_found",
            format!("job '{id}' not found"),
            Some("use the job_id returned by POST /api/v1/jobs/{run|plan|apply}"),
        )
    }

    /// `409` — a cancel named a job that has already finished, or whose
    /// child has exited and is writing its terminal record.
    fn job_not_running(id: &str) -> Self {
        Self::new(
            StatusCode::CONFLICT,
            "job_not_running",
            format!("job '{id}' is not running"),
            Some("read the job's final state at GET /api/v1/jobs/{id}"),
        )
    }

    /// `409` — a cancel named an in-flight job this server process did not
    /// start: a scheduled run, or a record left by another process. This
    /// process holds no child for it, so it cannot signal one.
    fn job_not_cancellable(id: &str) -> Self {
        Self::new(
            StatusCode::CONFLICT,
            "job_not_cancellable",
            format!("job '{id}' was not started by this server process, so it cannot cancel it"),
            Some(
                "a scheduled run stops when `rocky serve` shuts down; a record from an \
                 earlier server is marked failed when the server restarts",
            ),
        )
    }

    /// `409` — a `run`/`apply` job already holds the single-mutating-job permit.
    /// Carries the holder's `job_id` in `running_job_id` so the embedder can
    /// poll it. Distinct from `503 engine_busy` (redb lock contention), which is
    /// the cross-process backstop, not this app-level guard.
    fn mutation_in_progress(running_job_id: &str) -> Self {
        // The resident scheduler holds the permit for a whole tick under a
        // SENTINEL id, not a job id — its runs are recorded per-demand under
        // generated submission ids, so `GET /api/v1/jobs/scheduler` would 404.
        // Hand those clients a truthful message and NO pollable id rather than
        // pointing them at a route that cannot resolve.
        if running_job_id == crate::commands::scheduler::SCHEDULER_PERMIT_HOLDER {
            return Self::new(
                StatusCode::CONFLICT,
                "mutation_in_progress",
                "a scheduled run is in progress on this project",
                Some("wait for the scheduler tick to finish, then resubmit"),
            );
        }
        let mut err = Self::new(
            StatusCode::CONFLICT,
            "mutation_in_progress",
            "another run, apply, approve, freeze, unfreeze, preview or product approval job is already in progress on this project",
            Some("wait for the running job to finish (poll GET /api/v1/jobs/{id}), then resubmit"),
        );
        err.envelope.running_job_id = Some(running_job_id.to_string());
        err
    }

    /// `409` — a `diff` or `lineage_diff` job is already running. Same code and `running_job_id`
    /// as [`Self::mutation_in_progress`], so an embedder handles one refusal.
    fn diff_in_progress(running_job_id: &str) -> Self {
        let mut err = Self::new(
            StatusCode::CONFLICT,
            "mutation_in_progress",
            "another diff job is already in progress on this project",
            Some("wait for the running job to finish (poll GET /api/v1/jobs/{id}), then resubmit"),
        );
        err.envelope.running_job_id = Some(running_job_id.to_string());
        err
    }

    /// `400` — an `apply` or `approve` job named no plan, or a `plan_id` that
    /// is not the 64 lowercase hex characters of a plan digest. Refused
    /// before the permit is taken and before any argv is built, so a value
    /// that looks like a flag never reaches the child's command line.
    fn invalid_plan_id(kind: JobKind) -> Self {
        Self::new(
            StatusCode::BAD_REQUEST,
            "invalid_plan_id",
            format!(
                "a {} job needs `plan_id`: exactly 64 lowercase hex characters",
                kind.verb()
            ),
            Some("use a plan_id from GET /api/v1/review/queue or from a plan job's result"),
        )
    }

    /// `400` — the request body could not be parsed.
    fn bad_request(message: impl Into<String>) -> Self {
        Self::new(StatusCode::BAD_REQUEST, "bad_request", message, None)
    }

    /// `413` — a job request body over [`crate::ui::MAX_REQUEST_BODY_BYTES`].
    /// The same code, message and hint as the router's own `413` envelope
    /// ([`crate::ui::envelope_payload_too_large`]).
    fn job_request_too_large() -> Self {
        Self::new(
            StatusCode::PAYLOAD_TOO_LARGE,
            "payload_too_large",
            format!(
                "the request body exceeds the {}-byte limit",
                crate::ui::MAX_REQUEST_BODY_BYTES
            ),
            Some("send a smaller body; a job request is a few hundred bytes"),
        )
    }

    /// `409` — `products/<name>.toml` exists but the spec loader rejects it,
    /// so the product's output model cannot be resolved. An integrity fault of
    /// a custody file, like a malformed review marker, not a server fault.
    fn product_spec_invalid(name: &str, code: &str, reason: &str) -> Self {
        Self::new(
            StatusCode::CONFLICT,
            "product_spec_invalid",
            format!("product '{name}' has a spec the loader rejects ({code}): {reason}"),
            Some("fix products/<name>.toml until `rocky product verify <name>` accepts it"),
        )
    }

    /// `404` — no route matches the request path. Deliberately distinct from
    /// the resource-level 404s (`model_not_found`, `job_not_found`) so a
    /// client — and the route-registration probe test — can tell "no such
    /// route" from "route exists, resource doesn't".
    fn route_not_found(path: &str) -> Self {
        Self::new(
            StatusCode::NOT_FOUND,
            "route_not_found",
            format!("no route matches '{path}'"),
            Some("list the routes this build serves via GET /api/v1/meta"),
        )
    }

    /// `405` — the path exists, but not for this method.
    fn method_not_allowed(method: &Method, path: &str) -> Self {
        Self::new(
            StatusCode::METHOD_NOT_ALLOWED,
            "method_not_allowed",
            format!("method {method} is not supported for '{path}'"),
            Some("check the method against the route list at GET /api/v1/meta"),
        )
    }

    /// `500` — an unexpected internal error.
    fn internal(message: impl Into<String>) -> Self {
        Self::new(
            StatusCode::INTERNAL_SERVER_ERROR,
            "internal_error",
            message,
            None,
        )
    }

    /// `404` — webhook ingress is not available: either `serve` is running
    /// without `--scheduler` (nothing would consume a demand), or no
    /// `ROCKY_WEBHOOK_SECRET` is configured on a non-loopback bind (fail-closed).
    /// A distinct code from `route_not_found` so the route-registration probe
    /// still recognizes the route as served, and so callers do not treat it as a
    /// generic missing route.
    fn webhook_disabled() -> Self {
        Self::new(
            StatusCode::NOT_FOUND,
            "webhook_disabled",
            "webhook ingress is not enabled on this server",
            Some(
                "run `rocky serve --scheduler` and set ROCKY_WEBHOOK_SECRET \
                 (required unless bound to loopback)",
            ),
        )
    }

    /// `401` — the `X-Rocky-Signature` HMAC did not verify (missing, malformed,
    /// or wrong). Distinct code from the Bearer middleware's `unauthorized` so a
    /// caller — and the auth-wrapping probe — can tell the webhook's own HMAC
    /// rejection from a Bearer-token rejection.
    fn webhook_bad_signature() -> Self {
        Self::new(
            StatusCode::UNAUTHORIZED,
            "invalid_signature",
            "the X-Rocky-Signature HMAC did not verify",
            Some("sign the raw request body: HMAC-SHA256 hex, header `X-Rocky-Signature`"),
        )
    }

    /// `404` — the target pipeline is not defined in the resolved config.
    /// Returned only after the HMAC verifies, so an unauthenticated caller
    /// cannot use it to enumerate pipeline names.
    fn pipeline_not_found(name: &str) -> Self {
        Self::new(
            StatusCode::NOT_FOUND,
            "pipeline_not_found",
            format!("pipeline '{name}' is not defined in the project config"),
            Some("check the pipeline name against the project's rocky.toml"),
        )
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let retry_after = self.retry_after_seconds;
        let mut response = (self.status, PrettyJson(self.envelope)).into_response();
        if let Some(seconds) = retry_after
            && let Ok(value) = HeaderValue::from_str(&seconds.to_string())
        {
            response.headers_mut().insert(RETRY_AFTER, value);
        }
        response
    }
}

/// Map an error from a state-backed read core onto the API error surface.
///
/// A redb lock contention ([`StateError::Busy`] / [`StateError::LockHeldByOther`]),
/// which happens when a concurrent `rocky run` (or an API mutation job) holds
/// the state flock, becomes a **retryable `503 engine_busy`** — never a `500`.
/// A store that lacks tables this server reads
/// ([`StateError::ReadOnlyNeedsInit`]) becomes a **`409 state_needs_migration`**
/// naming the tables — not retryable, and not a `500`. An embedder must be
/// able to tell "the engine broke" from "retry in a moment" from "an operator
/// has to run something once". Everything else is a genuine `500`.
///
/// `running_job_id` is the mutation permit's current holder
/// ([`MutationPermit::running_job`]); when this sidecar's own mutation job is
/// what holds the lock, the `503` carries its id so the embedder can poll the
/// job instead of blind-retrying. Only the busy arm forwards it.
///
/// [`StateError::Busy`]: rocky_core::state::StateError::Busy
/// [`StateError::LockHeldByOther`]: rocky_core::state::StateError::LockHeldByOther
/// [`MutationPermit::running_job`]: rocky_server::jobs::MutationPermit::running_job
/// Map a schedule-status failure to its honest status.
///
/// A `rocky.toml` the engine cannot read is **not** a transient busy condition,
/// so it must not borrow the retryable `503` — a client would back off and
/// retry forever against a config that will never parse on its own. Nor is it a
/// `200` with an empty pipeline list: that asserts "nothing is scheduled" when
/// the truth is "we cannot tell what is scheduled". State-store failures keep
/// the existing mapping, including `503` on flock contention.
fn map_schedule_err(err: ScheduleStatusError, state: &ServerState) -> ApiError {
    match err {
        ScheduleStatusError::ConfigInvalid(error) => {
            ApiError::config_invalid(&route_text(&error.redacted_message(), state))
        }
        ScheduleStatusError::State(e) => map_state_err(e, state),
    }
}

/// [`map_state_err_with`] for a route of `state`: the busy arm names the
/// permit's current holder, and a `500` message passes through
/// [`route_text`], so it names neither the project's nor the state store's
/// absolute path, even one with a space in it.
fn map_state_err(err: anyhow::Error, state: &ServerState) -> ApiError {
    map_state_err_with(err, state.mutation_permit.running_job(), &|message| {
        route_text(message, state)
    })
}

/// The mapping of [`map_state_err`], with the `500` message passed through
/// `scrub`.
fn map_state_err_with(
    err: anyhow::Error,
    running_job_id: Option<String>,
    scrub: &dyn Fn(&str) -> String,
) -> ApiError {
    use rocky_core::state::StateError;
    match err.downcast::<StateError>() {
        Ok(StateError::Busy { .. } | StateError::LockHeldByOther { .. }) => {
            ApiError::engine_busy(running_job_id)
        }
        // A store a read cannot serve until a write-open migrates it: a
        // `409`, not a `503` — retrying never migrates a store — and not a
        // `500`, because nothing broke (#1978, C1-P1b).
        Ok(StateError::ReadOnlyNeedsInit {
            found,
            expected,
            missing,
            ..
        }) => ApiError::state_needs_migration(found, expected, &missing),
        // A state-store error names the store's absolute path, so a `500`
        // passes on only the scrubbed text.
        Ok(other) => ApiError::internal(scrub(&other.to_string())),
        Err(other) => ApiError::internal(scrub(&other.to_string())),
    }
}

/// Run a request-local read of the state store off the async runtime, one at
/// a time per process.
///
/// Every state-backed read opens the store for the request and drops it with
/// the response, and redb takes an exclusive `flock` on the file for the life
/// of a handle. Two requests opening at once therefore race: the loser polls
/// the lock five times, 50 ms apart (`StateStore::open_redb_with_retry`), and
/// answers `503 engine_busy` when it loses every poll. Two browser tabs
/// refreshing together manage that routinely — measured with
/// `scripts/serve-ceiling.py`: 76 of 1,982 requests at two clients, none at
/// one — so the ceiling of one process was one viewer. A poll cannot tell "a
/// `rocky run` holds the store" from "the request next to me is reading it";
/// this process can. Its own reads queue on one permit and never contend with
/// each other, so the only `503 engine_busy` left is the one that status is
/// for: another process holding the store.
///
/// The permit is taken inside the blocking task, not in the handler: a client
/// that disconnects drops the handler's future, not the running read, and the
/// next read must not start until this one has closed the store.
async fn store_read<T, F>(state: &ServerState, read: F) -> Result<T, ApiError>
where
    F: FnOnce() -> T + Send + 'static,
    T: Send + 'static,
{
    let permit = Arc::clone(&state.store_access)
        .acquire_owned()
        .await
        .map_err(|_| ApiError::internal("the state-store read queue is closed".to_string()))?;
    tokio::task::spawn_blocking(move || {
        let _held = permit;
        read()
    })
    .await
    .map_err(|e| map_join_err(&e))
}

/// Router-level fallback: an unmatched path answers the enveloped
/// `404 route_not_found` instead of axum's default empty body. Registered
/// before the auth layer in [`router`], so it is auth-wrapped like every
/// route.
async fn fallback_route_not_found(uri: Uri) -> ApiError {
    ApiError::route_not_found(uri.path())
}

/// Method-router fallback: a known path hit with an unsupported method
/// answers the enveloped `405 method_not_allowed` instead of axum's default
/// empty body.
async fn fallback_method_not_allowed(method: Method, uri: Uri) -> ApiError {
    ApiError::method_not_allowed(&method, uri.path())
}

/// [`Path`] wrapper whose rejection is the [`ErrorEnvelope`]: a malformed path
/// parameter (e.g. an invalid percent-encoded UTF-8 sequence) answers the
/// enveloped `400 bad_request` instead of axum's plain-text default, keeping
/// the module-level "every error carries the envelope" contract. Use this —
/// not bare [`Path`] — in `/api/v1` handlers.
struct ApiPath<T>(T);

impl<S, T> FromRequestParts<S> for ApiPath<T>
where
    T: serde::de::DeserializeOwned + Send,
    S: Send + Sync,
{
    type Rejection = ApiError;

    async fn from_request_parts(parts: &mut Parts, state: &S) -> Result<Self, Self::Rejection> {
        match Path::<T>::from_request_parts(parts, state).await {
            Ok(Path(value)) => Ok(Self(value)),
            Err(rejection) => {
                // Preserve axum's status class (deserialization → 400,
                // missing-params wiring bug → 500); only the body changes
                // shape, from plain text to the envelope.
                let code = if rejection.status() == StatusCode::BAD_REQUEST {
                    "bad_request"
                } else {
                    "internal_error"
                };
                Err(ApiError::new(
                    rejection.status(),
                    code,
                    rejection.body_text(),
                    None,
                ))
            }
        }
    }
}

/// Query-string extractor whose rejection is the error envelope (`400
/// bad_request`) rather than axum's plain-text body, so a malformed query
/// string fails the same way a malformed path parameter does.
struct ApiQuery<T>(T);

impl<S, T> FromRequestParts<S> for ApiQuery<T>
where
    T: serde::de::DeserializeOwned + Send,
    S: Send + Sync,
{
    type Rejection = ApiError;

    async fn from_request_parts(parts: &mut Parts, state: &S) -> Result<Self, Self::Rejection> {
        match axum::extract::Query::<T>::from_request_parts(parts, state).await {
            Ok(axum::extract::Query(value)) => Ok(Self(value)),
            Err(rejection) => Err(ApiError::new(
                StatusCode::BAD_REQUEST,
                "bad_request",
                rejection.body_text(),
                None,
            )),
        }
    }
}

/// Map a blocking-task join failure (panic / cancel) onto a `500`.
fn map_join_err(err: &tokio::task::JoinError) -> ApiError {
    ApiError::internal(format!("blocking task failed: {err}"))
}

/// Resolve the state-store path for a read route the same way the CLI does.
pub(crate) fn state_path_for(state: &ServerState) -> std::path::PathBuf {
    // An explicit `--state-path` is a hard override — honor it verbatim. Without
    // this, a `rocky --state-path <p> serve --scheduler` resolved the default
    // instead, so the scheduler's cursors, claims, and child run history landed
    // in a different file than the one the operator selected (and than a
    // `rocky tick` on the same project would use), silently re-firing occurrences.
    state.resolved_state_path()
}

/// The `/api/v1` routes this build serves — the feature-detection surface
/// exposed via `GET /api/v1/meta`.
///
/// Exposed to the crate so the OpenAPI generator ([`crate::commands::export_openapi`])
/// can assert its `paths` table covers exactly this route set — the anti-drift
/// guard that keeps the generated document honest when a route is added here.
pub(crate) fn api_v1_routes() -> Vec<String> {
    [
        "GET /api/v1/health",
        "GET /api/v1/meta",
        "GET /api/v1/project",
        "GET /api/v1/models",
        "GET /api/v1/models/{name}",
        "GET /api/v1/models/{name}/lineage",
        "GET /api/v1/models/{name}/lineage/{column}",
        "GET /api/v1/models/{name}/history",
        "GET /api/v1/models/{name}/metrics",
        "GET /api/v1/models/{name}/rows",
        "GET /api/v1/runs",
        "GET /api/v1/compile",
        "POST /api/v1/compile",
        "GET /api/v1/dag",
        "GET /api/v1/dag/layers",
        "GET /api/v1/dag/status",
        "POST /api/v1/jobs/run",
        "POST /api/v1/jobs/plan",
        "POST /api/v1/jobs/apply",
        "POST /api/v1/jobs/approve",
        "POST /api/v1/jobs/test",
        "POST /api/v1/jobs/ci",
        "POST /api/v1/jobs/freeze",
        "POST /api/v1/jobs/unfreeze",
        "POST /api/v1/jobs/preview",
        "POST /api/v1/jobs/promote",
        "POST /api/v1/jobs/product_approve",
        "POST /api/v1/jobs/compact",
        "POST /api/v1/jobs/diff",
        "POST /api/v1/jobs/lineage_diff",
        "GET /api/v1/branches",
        "GET /api/v1/jobs",
        "GET /api/v1/jobs/{id}",
        "POST /api/v1/jobs/{id}/cancel",
        "GET /api/v1/schedule",
        "GET /api/v1/schedule/spool",
        "GET /api/v1/settings",
        "GET /api/v1/policy",
        "GET /api/v1/products",
        "GET /api/v1/products/{name}",
        "GET /api/v1/products/{name}/journal",
        "GET /api/v1/cost/month",
        "GET /api/v1/review/queue",
        "GET /api/v1/review/{plan_id}",
        "GET /api/v1/review/{plan_id}/status",
        "GET /api/v1/brief",
        "GET /api/v1/audit",
        "GET /api/v1/audit/scorecard",
        "GET /api/v1/custody/{subject}",
        "GET /api/v1/compliance",
        "GET /api/v1/runs/{id}/replay-check",
        "GET /api/v1/recipes/{hash}/history",
        "GET /api/v1/catalog",
        "GET /api/v1/packages",
        "GET /api/v1/hooks",
        "GET /api/v1/retention",
        "GET /api/v1/gc/derivable",
        "GET /api/v1/lint",
        "GET /api/v1/doctor",
        "GET /api/v1/estimate",
        "GET /api/v1/freshness",
        "POST /api/v1/hooks/trigger/{pipeline}",
    ]
    .into_iter()
    .map(String::from)
    .collect()
}

/// Coarse capability tokens so embedders feature-detect a build's surface
/// without version-sniffing. The canonical read routes carry the same
/// `*Output` shapes the CLI `--output json` emits. `estate` says the five
/// server-only routes (`/health`, `/models`, `/models/{name}`, `/dag/layers`,
/// `/dag/status`) answer with their typed, schema-exported payloads.
fn capabilities() -> Vec<String> {
    [
        "compile",
        "lineage",
        "column_lineage",
        "dag",
        "history",
        "metrics",
        "meta",
        "error_envelope",
        "jobs",
        "schedule",
        "policy",
        "webhooks",
        "estate",
        "products",
        "review",
        "governor",
        "audit",
        "journal",
        "review_diff",
        "samples",
        "cost",
    ]
    .into_iter()
    .map(String::from)
    .collect()
}

// --- Route handlers ---

/// `GET /api/v1/health` — auth-exempt liveness probe, typed [`HealthOutput`].
async fn health() -> PrettyJson<HealthOutput> {
    PrettyJson(HealthOutput {
        status: "ok".to_string(),
        version: env!("CARGO_PKG_VERSION").to_string(),
    })
}

/// `GET /api/v1/project` — canonical [`ProjectOutput`]: the project this
/// sidecar serves, as the retired dashboard at `/` used to show it.
///
/// Config-derived fields come from the bound `rocky.toml` (empty lists and
/// `config_error` when it does not load; `config_path: null` when none is
/// bound), the counts from the in-memory compile result, and `last_run`
/// from the state store the server resolved, namespace included. Bounded by
/// construction: no model names, one run. Reads only.
///
/// A compile that produced no result is its own state (#1823):
/// `compile_error` carries the reason, `models_compiled` is absent, and
/// `diagnostics.has_errors` is `true`. Before this, a background compile
/// that failed was logged and the route read the absent result as a clean
/// project — no diagnostics, `has_errors: false` — which is what the SPA
/// then showed for a project whose models could not be read at all.
async fn project(
    State(state): State<Arc<ServerState>>,
) -> Result<PrettyJson<ProjectOutput>, ApiError> {
    let read_failure = state.config_read_failure.read().await.clone();
    let config = ProjectConfigPart::load(state.config_path.as_deref(), read_failure);

    // The failure guard is held across the result read, in the writers'
    // order (failure, then result), so this route sees the pair a single
    // recompile published — never an earlier failure beside a newer result.
    let compile = {
        let failure = state.compile_failure.read().await;
        let result = state.compile_result.read().await;
        ProjectCompilePart::of(failure.clone(), result.as_ref())
    };

    let state_path = state_path_for(&state);
    let output = store_read(&state, move || {
        compute_project(config, compile, &state_path)
    })
    .await?
    .map_err(|e| map_state_err(e, &state))?;
    Ok(PrettyJson(output))
}

/// The [`ProjectOutput`] fields that come from the bound config.
struct ProjectConfigPart {
    name: String,
    config_path: Option<String>,
    config_error: Option<String>,
    pipelines: Vec<crate::output::ProjectPipelineOutput>,
    adapters: Vec<crate::output::ProjectAdapterOutput>,
    branch_approval_required: Option<bool>,
}

impl ProjectConfigPart {
    /// Loads the bound config. A recorded `read_failure` is reported as
    /// `config_error` and the file is not read again.
    fn load(config_path: Option<&std::path::Path>, read_failure: Option<String>) -> Self {
        let mut part = Self {
            name: "rocky".to_string(),
            config_path: None,
            config_error: None,
            pipelines: Vec::new(),
            adapters: Vec::new(),
            branch_approval_required: None,
        };
        let Some(path) = config_path else {
            return part;
        };
        if let Some(dir) = path.parent().and_then(|dir| dir.file_name()) {
            part.name = dir.to_string_lossy().to_string();
        }
        part.config_path = Some(path.display().to_string());
        if read_failure.is_some() {
            part.config_error = read_failure;
            return part;
        }
        match rocky_core::config::load_rocky_config(path) {
            Ok(config) => {
                part.pipelines = config
                    .pipelines
                    .iter()
                    .map(|(pipeline, cfg)| crate::output::ProjectPipelineOutput {
                        name: pipeline.clone(),
                        pipeline_type: pipeline_type_label(cfg).to_string(),
                    })
                    .collect();
                part.adapters = config
                    .adapters
                    .iter()
                    .map(|(adapter, cfg)| crate::output::ProjectAdapterOutput {
                        name: adapter.clone(),
                        adapter_type: cfg.adapter_type.clone(),
                    })
                    .collect();
                part.branch_approval_required = Some(config.branch.approval.required);
            }
            Err(e) => part.config_error = Some(e.redacted_message()),
        }
        part
    }
}

/// The [`ProjectOutput`] fields that come from the last compile.
struct ProjectCompilePart {
    compile_error: Option<String>,
    models_compiled: Option<u64>,
    diagnostics: crate::output::ProjectDiagnosticsOutput,
}

impl ProjectCompilePart {
    fn of(
        compile_error: Option<String>,
        result: Option<&rocky_compiler::compile::CompileResult>,
    ) -> Self {
        // A failed compile produced no result, and `publish_failure` dropped
        // the previous one with it, so there are no counts to show. Zero
        // counts, and `has_errors` true: this is not a clean project.
        let result = result.filter(|_| compile_error.is_none());
        let diagnostics = match result {
            Some(result) => crate::output::ProjectDiagnosticsOutput {
                total: result.diagnostics.len() as u64,
                warnings: result
                    .diagnostics
                    .iter()
                    .filter(|d| d.severity == rocky_compiler::diagnostic::Severity::Warning)
                    .count() as u64,
                has_errors: result.has_errors,
            },
            None => crate::output::ProjectDiagnosticsOutput {
                total: 0,
                warnings: 0,
                has_errors: compile_error.is_some(),
            },
        };
        Self {
            models_compiled: result.map(|r| r.semantic_graph.models.len() as u64),
            compile_error,
            diagnostics,
        }
    }
}

/// The body of `GET /api/v1/project`: the two parts above plus the last run
/// read from the state store at `state_path`. A missing store is no run.
fn compute_project(
    config: ProjectConfigPart,
    compile: ProjectCompilePart,
    state_path: &std::path::Path,
) -> anyhow::Result<ProjectOutput> {
    let last_run = if state_path.exists() {
        let store = rocky_core::state::StateStore::open_read_only_or_empty(state_path)?;
        // The project's last PRODUCTION run (#2201); a run recorded
        // before runs carried a scope is eligible and says so.
        let latest = store.list_runs_matching(1, |r| {
            r.counts_as_production(rocky_core::state::UnrecordedScope::Count)
        })?;
        latest
            .into_iter()
            .next()
            .map(|run| crate::output::ProjectRunOutput {
                run_scope: crate::output::RunScopeKind::of(&run),
                run_id: run.run_id,
                started_at: run.started_at.to_rfc3339(),
                finished_at: run.finished_at.to_rfc3339(),
                status: format!("{:?}", run.status),
                models_executed: run.models_executed.len() as u64,
                trigger: format!("{:?}", run.trigger),
            })
    } else {
        None
    };
    Ok(ProjectOutput {
        name: config.name,
        config_path: config.config_path,
        config_error: config.config_error,
        pipelines: config.pipelines,
        adapters: config.adapters,
        compile_error: compile.compile_error,
        models_compiled: compile.models_compiled,
        diagnostics: compile.diagnostics,
        last_run,
        branch_approval_required: config.branch_approval_required,
    })
}

/// A pipeline's kind by its config variant, without exposing the enum.
fn pipeline_type_label(cfg: &rocky_core::config::PipelineConfig) -> &'static str {
    match cfg {
        rocky_core::config::PipelineConfig::Replication(_) => "replication",
        rocky_core::config::PipelineConfig::Transformation(_) => "transformation",
        rocky_core::config::PipelineConfig::Quality(_) => "quality",
        rocky_core::config::PipelineConfig::Snapshot(_) => "snapshot",
        rocky_core::config::PipelineConfig::Load(_) => "load",
    }
}

/// `GET /api/v1/meta` — engine + config fingerprint for feature detection.
///
/// Every field is computed at request time — never a baked literal — so the
/// schema version, the schema-set hash, and the config hash track the live
/// engine and the on-disk config even across a long-running sidecar.
async fn meta(
    State(state): State<Arc<ServerState>>,
    RequestCaller(caller): RequestCaller,
) -> PrettyJson<MetaOutput> {
    // Per-request hash of the resolved `rocky.toml` (contents + path). Reveals
    // a config that drifted out from under a running sidecar; `None` when no
    // config was resolved at bind time.
    let config_hash = state.config_path.as_deref().and_then(|path| {
        std::fs::read(path).ok().map(|contents| {
            let mut hasher = blake3::Hasher::new();
            hasher.update(path.to_string_lossy().as_bytes());
            hasher.update(b"\0");
            hasher.update(&contents);
            hasher.finalize().to_hex().to_string()
        })
    });

    PrettyJson(MetaOutput {
        engine_version: env!("CARGO_PKG_VERSION").to_string(),
        state_schema_version: rocky_core::state::current_schema_version(),
        schemas_hash: schemas_hash(),
        config_hash,
        capabilities: capabilities(),
        routes: api_v1_routes(),
        token_scope: meta_token_scope(&state.auth, caller.as_ref()),
        can_approve: caller.as_ref().is_some_and(|caller| {
            caller.scope == TokenScope::Full
                && refuse_approval_without_a_person(JobKind::Approve, Some(caller)).is_ok()
        }),
    })
}

/// The scope `GET /api/v1/meta` reports: what the credential on THIS request
/// may do, or `None` when the server asks for none. With a token file the
/// scope differs per caller, and the UI enables its write controls from it.
/// Reads the scope only, never a secret.
fn meta_token_scope(
    auth: &ServeAuth,
    caller: Option<&Caller>,
) -> Option<crate::output::MetaTokenScope> {
    let scope = match auth {
        ServeAuth::Open => return None,
        ServeAuth::Shared(token) => token.scope,
        ServeAuth::Named(_) => caller?.scope,
    };
    Some(match scope {
        TokenScope::Full => crate::output::MetaTokenScope::Full,
        TokenScope::ReadOnly => crate::output::MetaTokenScope::ReadOnly,
    })
}

/// `GET /api/v1/models` — the compiled model list, typed [`ModelListOutput`].
///
/// No CLI counterpart: no verb lists compiled models with their graph edges.
/// Sorted by model name; bounded by the project's model count.
async fn list_models(
    State(state): State<Arc<ServerState>>,
) -> Result<PrettyJson<ModelListOutput>, ApiError> {
    let lock = state.compile_result.read().await;
    let result = lock.as_ref().ok_or_else(ApiError::engine_not_ready)?;

    let mut models: Vec<ModelListEntry> = result
        .semantic_graph
        .models
        .iter()
        .map(|(name, schema)| ModelListEntry {
            name: name.clone(),
            columns: schema.columns.len(),
            has_star: schema.has_star,
            upstream: schema.upstream.clone(),
            downstream: schema.downstream.clone(),
        })
        .collect();
    // The graph iterates in topological order; the list contract is by name.
    models.sort_by(|a, b| a.name.cmp(&b.name));

    let count = models.len();
    Ok(PrettyJson(ModelListOutput { models, count }))
}

/// `GET /api/v1/models/:name` — one model's detail, typed [`ModelDetailOutput`].
///
/// No CLI counterpart. The SQL text is capped at
/// [`crate::output::MODEL_DETAIL_SQL_CAP_BYTES`]; a cut is reported, never
/// silent.
async fn get_model(
    State(state): State<Arc<ServerState>>,
    ApiPath(name): ApiPath<String>,
) -> Result<PrettyJson<ModelDetailOutput>, ApiError> {
    let lock = state.compile_result.read().await;
    let result = lock.as_ref().ok_or_else(ApiError::engine_not_ready)?;

    let schema = result
        .semantic_graph
        .model_schema(&name)
        .ok_or_else(|| ApiError::model_not_found(&name))?;

    let typed_columns = result.type_check.typed_models.get(&name).map(|cols| {
        cols.iter()
            .map(TypedColumnOutput::from_typed_column)
            .collect()
    });

    let model = result
        .project
        .model(&name)
        .ok_or_else(|| ApiError::model_not_found(&name))?;

    let (sql, sql_truncated) = cap_model_sql(&model.sql);

    Ok(PrettyJson(ModelDetailOutput {
        name,
        sql,
        sql_truncated,
        sql_bytes: model.sql.len(),
        file_path: model.file_path.display().to_string(),
        columns: schema
            .columns
            .iter()
            .map(|c| ModelColumnOutput {
                name: c.name.clone(),
            })
            .collect(),
        typed_columns,
        has_star: schema.has_star,
        upstream: schema.upstream.clone(),
        downstream: schema.downstream.clone(),
    }))
}

/// `GET /api/v1/models/:name/lineage` — canonical [`LineageOutput`].
///
/// Serves the in-process `compile_result` through the same `lineage_output`
/// core the CLI's `rocky lineage <name> --output json` calls, so the bytes
/// match (including the normalized `transform: "direct"`, not the raw
/// `"Direct"` the ad-hoc handler used to leak).
async fn model_lineage(
    State(state): State<Arc<ServerState>>,
    ApiPath(name): ApiPath<String>,
) -> Result<PrettyJson<LineageOutput>, ApiError> {
    let lock = state.compile_result.read().await;
    let result = lock.as_ref().ok_or_else(ApiError::engine_not_ready)?;
    let output = lineage_output(result, &name).map_err(|_| ApiError::model_not_found(&name))?;
    Ok(PrettyJson(output))
}

/// `GET /api/v1/models/:name/lineage/:column` — canonical [`ColumnLineageOutput`].
///
/// Mirrors `rocky lineage <name> --column <column>` (the default upstream
/// trace, `downstream = false`).
async fn trace_column(
    State(state): State<Arc<ServerState>>,
    ApiPath((name, column)): ApiPath<(String, String)>,
) -> Result<PrettyJson<ColumnLineageOutput>, ApiError> {
    let lock = state.compile_result.read().await;
    let result = lock.as_ref().ok_or_else(ApiError::engine_not_ready)?;
    let output = column_lineage_output(result, &name, &column, false)
        .map_err(|_| ApiError::model_not_found(&name))?;
    Ok(PrettyJson(output))
}

/// `GET /api/v1/compile` — canonical [`CompileOutput`].
///
/// Recompiles from disk through the same `compile_output` core the CLI's
/// `rocky compile --output json` calls (with default flags: no `--model`,
/// `--expand-macros`, `--target-dialect`, or `--with-seed`). The only
/// non-deterministic field is the wall-clock `compile_timings`.
async fn compile_status(
    State(state): State<Arc<ServerState>>,
) -> Result<PrettyJson<CompileOutput>, ApiError> {
    let config_path = state.config_path.clone();
    let models_dir = state.models_dir.clone();
    let contracts_dir = state.contracts_dir.clone();
    let state_path = state_path_for(&state);
    // No `--models`: every transformation pipeline's folder, as the server's
    // own compile and `GET /api/v1/lint` read them. One folder would let a
    // clean `models/` hide an error in another pipeline's folder.
    let scope = if state.models_dir_is_explicit {
        crate::commands::ModelScope::Dir
    } else {
        crate::commands::ModelScope::WholeProject
    };

    let output = store_read(&state, move || {
        compile_output_scoped(
            config_path.as_deref(),
            &state_path,
            &models_dir,
            scope,
            contracts_dir.as_deref(),
            None,  // model_filter
            false, // do_expand_macros
            None,  // target_dialect
            false, // with_seed
            None,  // cache_ttl_override
        )
    })
    .await?
    .map_err(|e| ApiError::internal(read_error_text(&e, &state)))?;

    // Project-relative file paths, as `GET /api/v1/lint` gives them. A config
    // named by an absolute path makes the compiler's paths absolute.
    let mut output = output;
    if let Ok(root) = std::path::absolute(served_project_root(&state)) {
        for diagnostic in &mut output.diagnostics {
            if let Some(span) = diagnostic.span.as_mut()
                && let Some(relative) = project_relative(&span.file, &root)
            {
                span.file = relative;
            }
        }
    }

    Ok(PrettyJson(output))
}

/// `file` relative to `root`, with `./` taken off, when it lies under `root`.
/// A relative `file` is read against the working directory.
fn project_relative(file: &str, root: &std::path::Path) -> Option<String> {
    let absolute = std::path::absolute(file).ok()?;
    let relative = absolute.strip_prefix(root).ok()?;
    Some(relative.to_string_lossy().into_owned())
}

/// `POST /api/v1/compile` — recompile in place.
///
/// Reports `status: "recompiled"` when the compile produced a result and the
/// project config loaded or is absent; `status: "recompiled_degraded"` with
/// `config_error` when a `rocky.toml` is present and could not be read; and
/// `status: "compile_failed"` with `compile_error` when the compile produced
/// no result at all (#1823) — with `config_error` beside it when both hold.
///
/// It used to answer `"recompiled"` unconditionally, so an SDK caller could
/// not distinguish a project that declares no masks and no freshness from
/// one whose config failed to parse — the compile silently ran with empty
/// project inputs and the route still said success (#1625). And it still
/// said `"recompiled"` when the compile itself failed: `recompile` returns
/// only the config's reason, and a failed compile was logged and dropped,
/// so the caller that asked for a compile was told it had one (#1823).
/// `serve` still compiles rather than refusing (a resident server must not
/// go dark mid-edit), but it no longer calls either outcome the same thing.
async fn trigger_compile(State(state): State<Arc<ServerState>>) -> impl IntoResponse {
    // This invocation's own outcome, not a re-read of the shared fields: a
    // concurrent recompile (the watcher, another request) could otherwise
    // publish its result between this compile and the read, and the caller
    // would be told the other compile's outcome.
    let rocky_server::state::RecompileOutcome {
        config_error,
        compile_error,
    } = state.recompile().await;
    let mut body = serde_json::Map::new();
    let status = match (&compile_error, &config_error) {
        (Some(_), _) => "compile_failed",
        (None, Some(_)) => "recompiled_degraded",
        (None, None) => "recompiled",
    };
    body.insert("status".into(), serde_json::Value::String(status.into()));
    if let Some(reason) = compile_error {
        body.insert("compile_error".into(), serde_json::Value::String(reason));
    }
    if let Some(reason) = config_error {
        body.insert("config_error".into(), serde_json::Value::String(reason));
    }
    (StatusCode::OK, Json(serde_json::Value::Object(body)))
}

/// `GET /api/v1/dag` — canonical [`DagOutput`].
///
/// Builds the unified DAG from disk through the same `dag_output` core the
/// CLI's `rocky dag --output json` calls (no column lineage). Requires a
/// resolved config; `engine_not_ready` when none was bound.
async fn full_dag(
    State(state): State<Arc<ServerState>>,
) -> Result<PrettyJson<DagOutput>, ApiError> {
    let Some(config_path) = state.config_path.clone() else {
        return Err(ApiError::engine_not_ready());
    };
    // Only a models dir the operator actually named is a whole-project
    // override, the API analogue of `rocky dag --models`. `serve` without
    // `--models` falls back to `models` internally, and passing that default on
    // as an override replaced every transformation pipeline's own directory —
    // reproducing #1261 over HTTP on projects `rocky dag` handled correctly.
    let models_dir = state
        .models_dir_is_explicit
        .then(|| state.models_dir.clone());
    let contracts_dir = state.contracts_dir.clone();
    let state_path = state_path_for(&state);

    let output = store_read(&state, move || {
        dag_output(
            &config_path,
            &state_path,
            models_dir.as_deref(),
            None, // seeds_dir → falls back to <config_dir>/seeds, matching `rocky dag`
            contracts_dir.as_deref(),
            false, // include_column_lineage
            None,  // cache_ttl_override
        )
    })
    .await?
    .map_err(|e| ApiError::internal(read_error_text(&e, &state)))?;

    let compile = state.compile_result.read().await;
    Ok(PrettyJson(mark_compiled_nodes(output, compile.as_ref())))
}

/// Mark each `transformation` node with whether `compile` covers it (#2011).
///
/// The graph walks every transformation pipeline's own models directory, and
/// so does the server's compile unless `--models` named one directory. The two
/// can still differ: an explicit `--models`, a compile that failed, or a file
/// changed between the compile and this request. `GET /api/v1/models/{name}`
/// reads the compile, so without the mark the DAG offered nodes the detail
/// route answers 404 for, and nothing on either route said so. The lookup is the
/// one `get_model` makes, so the mark and the route agree by construction.
/// No compile result means no node is servable: `false`, never omitted.
fn mark_compiled_nodes(
    mut output: DagOutput,
    compile: Option<&rocky_compiler::compile::CompileResult>,
) -> DagOutput {
    for node in &mut output.nodes {
        if node.kind == rocky_core::unified_dag::NodeKind::Transformation.to_string() {
            // Both lookups `get_model` makes before it answers 200.
            node.compiled = Some(compile.is_some_and(|result| {
                result.semantic_graph.model_schema(&node.label).is_some()
                    && result.project.model(&node.label).is_some()
            }));
        }
    }
    output
}

/// `GET /api/v1/runs` — canonical [`HistoryOutput`] (project run history).
///
/// Mirrors `rocky history --output json` (no `--model`, `--since`, or
/// `--audit`). A lock-held state read surfaces as `503 engine_busy`.
async fn list_runs(
    State(state): State<Arc<ServerState>>,
) -> Result<PrettyJson<HistoryOutput>, ApiError> {
    // The redb open + scan are sync work that can sleep on the state flock
    // (see `StateStore::open_redb_with_retry`); move it off the async runtime.
    let state_path = state_path_for(&state);
    let mut output = store_read(&state, move || {
        history_runs_output(&state_path, None, false)
    })
    .await?
    .map_err(|e| map_state_err(e, &state))?;
    withhold_test_errors(&mut output);
    Ok(PrettyJson(output))
}

/// The detail `GET /api/v1/runs` serves for a test that could not run. The
/// stored detail is the warehouse's error text, which quotes SQL, data values
/// and local paths.
const TEST_COULD_NOT_RUN: &str =
    "the test could not run; run `rocky history --output json` on the server for the error";

/// Replace the detail of every test that did not reach a verdict. A `pass` or
/// `fail` detail is a count Rocky wrote and is kept; any other status is
/// withheld.
fn withhold_test_errors(output: &mut HistoryOutput) {
    for test in output.runs.iter_mut().flat_map(|run| &mut run.test_results) {
        if test.status != "pass" && test.status != "fail" && test.detail.is_some() {
            test.detail = Some(TEST_COULD_NOT_RUN.to_string());
        }
    }
}

/// `GET /api/v1/models/:name/history` — canonical [`ModelHistoryOutput`].
///
/// Mirrors `rocky history --model <name> --output json` (no rolling stats).
async fn model_history(
    State(state): State<Arc<ServerState>>,
    ApiPath(name): ApiPath<String>,
) -> Result<PrettyJson<ModelHistoryOutput>, ApiError> {
    let state_path = state_path_for(&state);
    let output = store_read(&state, move || {
        // `window` (20) is the CLI default; it is unused when rolling_stats
        // is false, so the output matches `rocky history --model <name>`.
        model_history_output(&state_path, &name, None, false, 20)
    })
    .await?
    .map_err(|e| map_state_err(e, &state))?;
    Ok(PrettyJson(output))
}

/// `GET /api/v1/models/:name/metrics` — canonical [`MetricsOutput`].
///
/// Mirrors `rocky metrics <name> --output json` (no `--trend`, `--column`,
/// or `--alerts`).
async fn model_metrics(
    State(state): State<Arc<ServerState>>,
    ApiPath(name): ApiPath<String>,
) -> Result<PrettyJson<MetricsOutput>, ApiError> {
    let state_path = state_path_for(&state);
    let output = store_read(&state, move || {
        metrics_output(&state_path, &name, false, None, false)
    })
    .await?
    .map_err(|e| map_state_err(e, &state))?;
    Ok(PrettyJson(output))
}

/// `GET /api/v1/dag/layers` — the execution layers, typed [`DagLayersOutput`].
///
/// No CLI counterpart. Bounded by the project's model count.
async fn dag_layers(
    State(state): State<Arc<ServerState>>,
) -> Result<PrettyJson<DagLayersOutput>, ApiError> {
    let lock = state.compile_result.read().await;
    let result = lock.as_ref().ok_or_else(ApiError::engine_not_ready)?;

    Ok(PrettyJson(DagLayersOutput {
        layers: result.project.layers.clone(),
        total_models: result.project.model_count(),
    }))
}

/// `GET /api/v1/dag/status` — latest DAG execution status, typed
/// [`DagStatusOutput`].
///
/// Returns `503 engine_not_ready` when no DAG run has been recorded yet.
/// Projects the [`DagStatus`][rocky_core::dag_status::DagStatus] the
/// in-process executor records; there is no CLI counterpart.
async fn dag_status(
    State(state): State<Arc<ServerState>>,
) -> Result<PrettyJson<DagStatusOutput>, ApiError> {
    match state.dag_status.get().await {
        Some(status) => Ok(PrettyJson(dag_status_output(&status))),
        None => Err(ApiError::engine_not_ready()),
    }
}

/// Project the executor's [`DagStatus`][rocky_core::dag_status::DagStatus]
/// onto the served [`DagStatusOutput`], field for field.
fn dag_status_output(status: &rocky_core::dag_status::DagStatus) -> DagStatusOutput {
    use rocky_core::dag_executor::NodeStatus;

    let result = &status.result;
    DagStatusOutput {
        completed_at: status.completed_at,
        result: DagExecutionOutput {
            nodes: result
                .nodes
                .iter()
                .map(|n| DagNodeResultOutput {
                    id: n.id.clone(),
                    kind: n.kind.clone(),
                    label: n.label.clone(),
                    // Exhaustive on purpose: a new executor status must be
                    // given a served rendering here, not fall through.
                    status: match n.status {
                        NodeStatus::Pending => DagNodeStatusOutput::Pending,
                        NodeStatus::Running => DagNodeStatusOutput::Running,
                        NodeStatus::Completed => DagNodeStatusOutput::Completed,
                        NodeStatus::Failed => DagNodeStatusOutput::Failed,
                        NodeStatus::Skipped => DagNodeStatusOutput::Skipped,
                    },
                    layer: n.layer,
                    duration_ms: n.duration_ms,
                    error: n.error.clone(),
                })
                .collect(),
            total_layers: result.total_layers,
            total_nodes: result.total_nodes,
            completed: result.completed,
            failed: result.failed,
            skipped: result.skipped,
            duration_ms: result.duration_ms,
        },
    }
}

/// The project root the product routes read `products/` under: the directory
/// of the bound `rocky.toml`. `503 engine_not_ready` when no config is bound —
/// a models-only sidecar has no product surface.
fn project_root_for(state: &ServerState) -> Result<std::path::PathBuf, ApiError> {
    let config = state
        .config_path
        .as_deref()
        .ok_or_else(ApiError::engine_not_ready)?;
    Ok(crate::commands::product::product_command_root(config))
}

/// `GET /api/v1/products` — canonical [`ProductListOutput`].
///
/// The same bytes as `rocky product list --output json` for the project the
/// bound config names. Reads `products/` and the state store; never writes.
async fn list_products(
    State(state): State<Arc<ServerState>>,
) -> Result<PrettyJson<ProductListOutput>, ApiError> {
    let root = project_root_for(&state)?;
    let state_path = state_path_for(&state);
    let output = store_read(&state, move || product_list_in(&root, Some(&state_path)))
        .await?
        .map_err(|e| map_state_err(e, &state))?;
    Ok(PrettyJson(output))
}

/// Fixed text for a monthly cost that cannot be computed, when the config loads.
const COST_MONTH_ERROR_TEXT: &str = "the monthly cost could not be computed; \
run `rocky product status` for the reason";

/// Fixed text for a `[schedule].timezone` that is not an IANA name.
const SCHEDULE_TIMEZONE_ERROR_TEXT: &str =
    "[schedule].timezone is not an IANA time zone name; check it in rocky.toml";

/// `GET /api/v1/products/:name` — canonical [`ProductStatusOutput`].
///
/// The same bytes as `rocky product status <name> --output json`, except that a
/// `cost_month_error` is fixed text (the CLI prints the full error). A name
/// with neither a spec file nor a state record is `404 product_not_found`;
/// a spec that exists but does not parse is `200` with `spec_error` set,
/// exactly as the CLI reports it.
async fn get_product(
    State(state): State<Arc<ServerState>>,
    ApiPath(name): ApiPath<String>,
) -> Result<PrettyJson<ProductStatusOutput>, ApiError> {
    // A name is only ever looked up in the computed product set before any
    // path is built from it, so a traversal cannot reach the filesystem.
    // This guard refuses anything that is not a bare identifier before
    // opening anything: a spec's own `product.name` must be one to exist.
    if !is_bare_product_name(&name) {
        return Err(ApiError::product_not_found(&name));
    }
    let root = project_root_for(&state)?;
    let state_path = state_path_for(&state);
    let config_path = state.config_path.clone();
    let lookup = name.clone();
    let output = store_read(&state, move || -> anyhow::Result<Option<_>> {
        let known = product_names_in(&root, Some(&state_path))?;
        if !known.iter().any(|known| known == &lookup) {
            return Ok(None);
        }
        let mut status = product_status_in(&root, Some(&state_path), &lookup)?;
        // The same `cost_month` as `rocky product status`.
        if let Some(config_path) = config_path.as_deref() {
            crate::commands::product::attach_cost_month(
                &mut status,
                config_path,
                &state_path,
                chrono::Utc::now(),
            );
            // `cost_month_error` can quote a config value: the load error, or
            // a `[schedule].timezone` that is not an IANA name (the loader
            // accepts it). A config that does not load gets the redacted
            // report. Any other error gets fixed text, as
            // `GET /api/v1/schedule` does.
            if status.cost_month_error.is_some() {
                status.cost_month_error = Some(
                    match rocky_core::config::load_optional_project_config(Some(config_path)) {
                        Err(error) => error.redacted_message(),
                        Ok(_) => COST_MONTH_ERROR_TEXT.to_string(),
                    },
                );
            }
        }
        Ok(Some(status))
    })
    .await?
    .map_err(|e| map_state_err(e, &state))?;
    match output {
        Some(status) => Ok(PrettyJson(status)),
        None => Err(ApiError::product_not_found(&name)),
    }
}

/// `GET /api/v1/products/{name}/journal` — canonical [`ProductJournalOutput`].
///
/// The same bytes as `rocky product journal <name> --output json`: the
/// product's fulfillment journal rows in append order, read through the
/// store function the loop reads through. A name that is not a bare
/// identifier, or that neither a spec file nor a store record knows, is
/// `404 product_not_found`. A known product with no rows is an empty
/// journal, not a refusal.
async fn product_journal(
    State(state): State<Arc<ServerState>>,
    ApiPath(name): ApiPath<String>,
) -> Result<PrettyJson<ProductJournalOutput>, ApiError> {
    if !is_bare_product_name(&name) {
        return Err(ApiError::product_not_found(&name));
    }
    let root = project_root_for(&state)?;
    let state_path = state_path_for(&state);
    let lookup = name.clone();
    let output = store_read(&state, move || {
        product_journal_in(&root, Some(&state_path), &lookup)
    })
    .await?
    .map_err(|e| map_state_err(e, &state))?;
    match output {
        Some(journal) => Ok(PrettyJson(journal)),
        None => Err(ApiError::product_not_found(&name)),
    }
}

/// Query string of `GET /api/v1/cost/month`.
#[derive(Debug, Deserialize)]
struct CostMonthQuery {
    /// The month, `YYYY-MM`, in the project's `[schedule].timezone`. Absent
    /// means the month that contains the request instant.
    month: Option<String>,
}

/// `GET /api/v1/cost/month` — canonical [`ProductMonthCostOutput`].
///
/// The same bytes as `rocky cost --month <month> --by product --output json`
/// for the project the bound config names, modulo the clock: `as_of` is the
/// request instant, and storage of the current month accrues to it. Without
/// `month`, the month that contains the request instant in the project's
/// `[schedule].timezone`, the month `rocky product status` reports as
/// `cost_month`. A malformed `month` is `400 bad_request` before the store
/// is opened. Reads run history only; never writes.
async fn cost_month(
    State(state): State<Arc<ServerState>>,
    ApiQuery(query): ApiQuery<CostMonthQuery>,
) -> Result<PrettyJson<ProductMonthCostOutput>, ApiError> {
    if let Some(month) = query.month.as_deref() {
        crate::commands::cost::parse_month(month).map_err(|_| {
            ApiError::bad_request(format!(
                "query parameter `month` '{month}' is not a month: expected YYYY-MM, e.g. 2026-10"
            ))
        })?;
    }
    let Some(config_path) = state.config_path.clone() else {
        return Err(ApiError::engine_not_ready());
    };
    let state_path = state_path_for(&state);
    let mut output = store_read(&state, move || -> anyhow::Result<ProductMonthCostOutput> {
        let now = chrono::Utc::now();
        let month = match query.month {
            Some(month) => month,
            None => crate::commands::cost::current_month(&config_path, now)?,
        };
        crate::commands::compute_month_cost(&state_path, &config_path, &month, now)
    })
    .await?
    .map_err(|e| {
        // The error quotes `[schedule].timezone`, which the loader accepts as
        // any string: serve fixed text, as `GET /api/v1/schedule` does.
        if e.downcast_ref::<crate::commands::cost::ScheduleTimeZoneError>()
            .is_some()
        {
            ApiError::internal(SCHEDULE_TIMEZONE_ERROR_TEXT.to_string())
        } else {
            map_state_err(e, &state)
        }
    })?;
    // A warning can carry the reason a model file did not load.
    for warning in &mut output.warnings {
        *warning = with_config_errors_redacted(warning);
    }
    Ok(PrettyJson(output))
}

/// `GET /api/v1/review/queue` — canonical [`ReviewQueueOutput`].
///
/// The same bytes as `rocky review --queue --output json` for the project the
/// bound config names, modulo the clock: `staleness_seconds` and the `score`
/// it feeds derive from the request instant. Compiles the project once per
/// call to rank by blast radius, exactly as the CLI does. Reads only.
async fn review_queue(
    State(state): State<Arc<ServerState>>,
) -> Result<PrettyJson<ReviewQueueOutput>, ApiError> {
    let root = project_root_for(&state)?;
    let config = state
        .config_path
        .clone()
        .ok_or_else(ApiError::engine_not_ready)?;
    let state_path = state_path_for(&state);
    let models_dir = state.models_dir.clone();
    let output = store_read(&state, move || {
        compute_review_queue(&root, &config, &state_path, &models_dir)
    })
    .await?
    .map_err(|e| map_state_err(e, &state))?;
    Ok(PrettyJson(output))
}

/// `GET /api/v1/review/:plan_id/status` — canonical [`ReviewStatusOutput`].
///
/// The same bytes as `rocky review <plan-id> --status --output json`. A plan
/// id that is not 64 lower-case hex characters, or has no plan file, is
/// `404 plan_not_found`. A marker that exists but is malformed or names
/// another plan is `409 review_marker_malformed`, with the CLI's own reason.
async fn review_status(
    State(state): State<Arc<ServerState>>,
    ApiPath(plan_id): ApiPath<String>,
) -> Result<PrettyJson<ReviewStatusOutput>, ApiError> {
    if !is_plan_id(&plan_id) {
        return Err(ApiError::plan_not_found(&plan_id));
    }
    let root = project_root_for(&state)?;
    let state_path = state_path_for(&state);
    let lookup = plan_id.clone();
    let output = store_read(&state, move || -> anyhow::Result<ReviewStatusLookup> {
        if !plan_file_path(&root, &lookup).is_file() {
            return Ok(ReviewStatusLookup::NoPlan);
        }
        if let ReviewMarkerState::Invalid { reason } = review_marker_state(&root, &lookup) {
            return Ok(ReviewStatusLookup::MalformedMarker { reason });
        }
        compute_review_status_with_approver(&root, &state_path, &lookup)
            .map(|status| ReviewStatusLookup::Found(Box::new(status)))
    })
    .await?
    .map_err(|e| map_state_err(e, &state))?;
    match output {
        ReviewStatusLookup::Found(status) => Ok(PrettyJson(*status)),
        ReviewStatusLookup::NoPlan => Err(ApiError::plan_not_found(&plan_id)),
        ReviewStatusLookup::MalformedMarker { reason } => {
            Err(ApiError::review_marker_malformed(&plan_id, &reason))
        }
    }
}

/// The three ways a status lookup can end, decided on the blocking side so
/// the handler maps each to its documented status code.
enum ReviewStatusLookup {
    /// Boxed: the payload dwarfs the two refusal arms.
    Found(Box<ReviewStatusOutput>),
    NoPlan,
    MalformedMarker {
        reason: String,
    },
}

/// A plan id is the 64 lower-case hex characters of a blake3 digest. Anything
/// else names no plan file, so the route answers 404 without touching disk.
fn is_plan_id(candidate: &str) -> bool {
    candidate.len() == 64
        && candidate
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

// --- The live-compute routes: the review diff and the samples endpoint ---

/// How long `GET /api/v1/review/{plan_id}` waits for the diff permit before
/// refusing. A diff is local and ends in hundreds of milliseconds, so a short
/// wait beats a refusal the caller would only retry into.
const REVIEW_DIFF_WAIT: std::time::Duration = std::time::Duration::from_secs(2);

/// Largest `limit` the samples route accepts. The CLI takes any `u32`; a
/// browser-reachable route does not, because the rows cross the wire and sit
/// in a page.
const MAX_SAMPLE_LIMIT: u32 = 500;

/// Default `limit` when the caller names none — the CLI's own default.
const DEFAULT_SAMPLE_LIMIT: u32 = 20;

/// The per-request consent header for a warehouse-executing read.
///
/// A header, never a query parameter. The danger of a money-spending `GET` is
/// that a `GET` is issued by things that are not the user: a browser prefetch,
/// a link scanner, an `<img src>`, a restored tab. None of those can set a
/// custom request header, and cross-origin script cannot either without a
/// preflight this server does not grant. The header is what makes `GET` the
/// right method here, not a ritual on top of it.
const CONSENT_HEADER: &str = "x-rocky-allow-warehouse";

/// Query string of `GET /api/v1/models/{name}/rows`.
#[derive(Debug, Deserialize)]
struct SampleQuery {
    /// Rows to return, `1..=500`. Defaults to 20, the CLI's default.
    limit: Option<u32>,
    /// Preview one named CTE of the model instead of its output.
    cte: Option<String>,
    /// Which pipeline's adapter to run against; required only when the project
    /// declares more than one.
    pipeline: Option<String>,
}

/// `GET /api/v1/review/{plan_id}` — the review diff, canonical [`ReviewOutput`].
///
/// The same bytes as `rocky review <plan-id> --output json`: the plan's kind,
/// the breaking-change findings against `HEAD`, and `approved: false`. It never
/// writes the review marker — approving stays in the terminal, and `approve` is
/// hard-coded `false` here rather than exposed.
///
/// The base is `HEAD` and is not a parameter. The CLI's `--base <ref>` reaches
/// `git` as a subprocess argument, and refusing a ref from a query string is
/// cheaper than validating one. A plan records no base of its own
/// (`PersistedPlan` carries no such field), so there is nothing else this could
/// resolve to today.
///
/// Refusals: an id that is not 64 lower-case hex, or that names no plan file,
/// is `404 plan_not_found` before anything is read — which also keeps the
/// `404` path from creating `.rocky/plans/`, as `read_plan` would on a miss. A
/// plan the CLI refuses to review is `409 plan_not_reviewable`.
async fn review_diff(
    State(state): State<Arc<ServerState>>,
    ApiPath(plan_id): ApiPath<String>,
) -> Result<PrettyJson<ReviewOutput>, ApiError> {
    if !is_plan_id(&plan_id) {
        return Err(ApiError::plan_not_found(&plan_id));
    }
    let root = project_root_for(&state)?;
    let config = state
        .config_path
        .clone()
        .ok_or_else(ApiError::engine_not_ready)?;
    if !plan_file_path(&root, &plan_id).is_file() {
        return Err(ApiError::plan_not_found(&plan_id));
    }

    // Whether the plan is review-gated at all, asked of the same predicate the
    // CLI's own guard asks — never read out of its error message, which would
    // drift the moment the wording changed.
    // `read_plan` names the plan file's absolute path.
    let plan = crate::plan_store::read_plan(&root, &plan_id)
        .map_err(|e| ApiError::internal(route_text(&format!("{e:#}"), &state)))?;
    if !crate::commands::plan_is_reviewable(&plan) {
        return Err(ApiError::new(
            StatusCode::CONFLICT,
            "plan_not_reviewable",
            format!(
                "plan '{plan_id}' is a {} plan; review applies to AI-authored plans, \
                 agent-authored run plans, backfills, and gc / restore / compact / archive plans",
                plan.kind
            ),
            Some("a human-authored run plan is not review-gated, so there is no sign-off to take"),
        ));
    }

    // Admission: one diff at a time, with a short wait. A caller that waits out
    // the window is refused with `Retry-After` rather than queueing further.
    let _permit = match tokio::time::timeout(
        REVIEW_DIFF_WAIT,
        Arc::clone(&state.review_diffs).acquire_owned(),
    )
    .await
    {
        Ok(Ok(permit)) => permit,
        _ => {
            return Err(ApiError::new(
                StatusCode::SERVICE_UNAVAILABLE,
                "engine_busy",
                "another review diff is in flight",
                Some("retry in a moment; one diff runs at a time"),
            )
            .retry_after(2));
        }
    };

    // The store gate, for the state read `compute_review` does internally, so
    // this compile does not race the queue's. Held across the compile, the same
    // trade `GET /api/v1/review/queue` already makes.
    let _store = Arc::clone(&state.store_access)
        .acquire_owned()
        .await
        .map_err(|_| ApiError::internal("the state-store read queue is closed".to_string()))?;

    // `compute_review` is `async` for its marker-writing path, which
    // `approve = false` never enters; its compiles are synchronous work on this
    // thread, which the permit above bounds to one worker at a time.
    let state_path = state_path_for(&state);
    match crate::commands::compute_review_with_state_path(
        &root,
        &config,
        Some(&state_path),
        &plan_id,
        "HEAD",
        None,
    )
    .await
    {
        Ok(output) => Ok(PrettyJson(output)),
        // The reviewability refusal is already handled above, so anything left
        // here is a genuine failure of this server.
        Err(e) => Err(ApiError::internal(read_error_text(&e, &state))),
    }
}

/// `GET /api/v1/models/{name}/rows` — a bounded, masked sample, canonical
/// [`PreviewRowsOutput`].
///
/// The same bytes as `rocky preview rows <model> --limit <n> [--cte <c>]
/// [--pipeline <p>] --output json`, through the same `compute_preview_rows`
/// core, so the gate, the masking refusal and the executed SQL cannot differ
/// between the two callers.
///
/// Three bounds a browser-reachable route needs and the CLI does not:
///
/// * **Consent.** A remote adapter needs [`CONSENT_HEADER`] on every request. A
///   local DuckDB adapter needs none, exactly as the CLI needs no
///   `--allow-warehouse` there.
/// * **A row cap.** `limit` is `1..=500`; anything else is `400`.
/// * **A timeout.** The whole call is bounded by the state's sample timeout
///   ([`rocky_server::state::DEFAULT_SAMPLE_TIMEOUT`], 30 seconds), the
///   compile included: the blocking stage of the sample runs on the blocking
///   pool, so the deadline is observed while it runs (#1816). Only one sample
///   runs at a time — a second is refused at once rather than queued behind
///   a call that may take the whole 30 seconds — and the permit rides with
///   the work, so a compile or a query the route stopped waiting for keeps
///   the lane until it returns (#2987).
///
/// The response carries `Cache-Control: no-store`: the body is warehouse rows,
/// and `GET` is the one method a browser, a proxy or a service worker caches
/// without being asked.
///
/// Ad-hoc SQL (`--sql-file`) is not exposed. A compiled model's `SELECT` is a
/// different threat model from arbitrary SQL over HTTP, whatever the token.
async fn model_rows(
    State(state): State<Arc<ServerState>>,
    ApiPath(name): ApiPath<String>,
    ApiQuery(query): ApiQuery<SampleQuery>,
    headers: HeaderMap,
) -> Result<Response, ApiError> {
    let config = state
        .config_path
        .clone()
        .ok_or_else(ApiError::engine_not_ready)?;

    let limit = query.limit.unwrap_or(DEFAULT_SAMPLE_LIMIT);
    if limit == 0 || limit > MAX_SAMPLE_LIMIT {
        return Err(ApiError::new(
            StatusCode::BAD_REQUEST,
            "bad_request",
            format!("limit must be between 1 and {MAX_SAMPLE_LIMIT}, got {limit}"),
            Some("pass a smaller `limit`, or omit it for the default of 20"),
        ));
    }

    let consented = warehouse_consent(&headers);

    // One sample at a time, refused immediately rather than queued: waiting
    // behind a call that may run the full timeout is worse for the caller than
    // a refusal it can retry.
    let Ok(permit) = Arc::clone(&state.warehouse_samples).try_acquire_owned() else {
        return Err(ApiError::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "engine_busy",
            "another sample is in flight",
            Some("retry in a moment; one sample runs at a time"),
        )
        .retry_after(5));
    };

    let timeout = state.sample_timeout();
    let models_dir = state.models_dir.clone();
    let run_config = config.clone();
    let runtime = tokio::runtime::Handle::current();
    // The whole sample runs on the blocking pool and the permit rides with it,
    // as in `bounded_warehouse_read`: a compile or a query that outlives the
    // deadline keeps the lane until it ends (#1816). A query left running
    // still holds its DuckDB lease, so freeing the lane early would let the
    // next read collide with it (#2987).
    let task = tokio::task::spawn_blocking(move || {
        runtime.block_on(crate::commands::compute_preview_rows(
            &run_config,
            &name,
            query.cte.as_deref(),
            limit,
            consented,
            query.pipeline.as_deref(),
            &models_dir,
            // Ad-hoc SQL is never reachable over HTTP.
            None,
            Some(permit),
        ))
    });
    let sample = match tokio::time::timeout(timeout, task).await {
        Ok(Ok(result)) => Ok(result),
        Ok(Err(join)) => return Err(map_join_err(&join)),
        Err(elapsed) => Err(elapsed),
    };

    match sample {
        Ok(Ok(output)) => {
            let mut response = PrettyJson(output).into_response();
            response
                .headers_mut()
                .insert(CACHE_CONTROL, HeaderValue::from_static("no-store"));
            Ok(response)
        }
        Ok(Err(mut failure)) => {
            if failure.kind == "config_error" {
                failure.message = redact_config_load_error(&failure.message, config.clone()).await;
            }
            Err(sample_failure_to_api_error(failure))
        }
        Err(_) => Err(ApiError::new(
            StatusCode::GATEWAY_TIMEOUT,
            "sample_timeout",
            format!("the sample did not finish within {timeout:?}"),
            Some("the warehouse may still be running the query; narrow the model or lower `limit`"),
        )),
    }
}

/// Whether the request carries the per-request warehouse consent: the literal
/// `true`, case-insensitively.
fn warehouse_consent(headers: &HeaderMap) -> bool {
    headers
        .get(CONSENT_HEADER)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.eq_ignore_ascii_case("true"))
}

/// Run a warehouse read under the bounds of `GET /api/v1/models/{name}/rows`:
/// one at a time across all four routes, the sample deadline, never a partial
/// result, and `Cache-Control: no-store`.
///
/// The whole read runs on the blocking pool and the permit rides with it, so
/// the deadline fires even during synchronous work, and a read the route
/// stopped waiting for keeps the lane until it really ends (#1816).
async fn bounded_warehouse_read<T, F, Fut>(
    state: &ServerState,
    timeout_code: &str,
    work: F,
) -> Result<Response, ApiError>
where
    T: Serialize + Send + 'static,
    F: FnOnce() -> Fut + Send + 'static,
    Fut: std::future::Future<Output = Result<T, ApiError>>,
{
    let Ok(permit) = Arc::clone(&state.warehouse_samples).try_acquire_owned() else {
        return Err(ApiError::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "engine_busy",
            "another warehouse read is in flight",
            Some("retry in a moment; one warehouse read runs at a time"),
        )
        .retry_after(5));
    };
    let timeout = state.sample_timeout();
    let runtime = tokio::runtime::Handle::current();
    let task = tokio::task::spawn_blocking(move || {
        let _held = permit;
        runtime.block_on(work())
    });
    match tokio::time::timeout(timeout, task).await {
        Ok(Ok(Ok(output))) => {
            let mut response = PrettyJson(output).into_response();
            response
                .headers_mut()
                .insert(CACHE_CONTROL, HeaderValue::from_static("no-store"));
            Ok(response)
        }
        Ok(Ok(Err(error))) => Err(error),
        Ok(Err(join)) => Err(map_join_err(&join)),
        Err(_) => Err(read_timed_out(timeout_code, timeout)),
    }
}

/// The `504` of a warehouse read that passed its time limit, whether the
/// route's timer fired or the read itself stopped at its deadline.
fn read_timed_out(timeout_code: &str, timeout: std::time::Duration) -> ApiError {
    ApiError::new(
        StatusCode::GATEWAY_TIMEOUT,
        timeout_code,
        format!("the read did not finish within {timeout:?}"),
        Some("the warehouse may still be running the query; retry once it has finished"),
    )
}

/// One line of a read route's message: no absolute path, no registered secret.
fn route_text(text: &str, state: &ServerState) -> String {
    sanitize_job_text(&scrubbed_message(text, state))
}

/// Map an error of the estimate or freshness read, with the statuses and codes
/// of [`sample_failure_to_api_error`]. A read that stopped at its deadline is
/// the same `504` as the route's timer, `timeout_code` included.
fn map_warehouse_read_err(
    error: anyhow::Error,
    state: &ServerState,
    timeout_code: &str,
) -> ApiError {
    use crate::commands::{PreviewFailure, ReadRouteError};
    let failure = |kind: &str, message: String| {
        sample_failure_to_api_error(PreviewFailure {
            kind: kind.to_string(),
            message,
            extra: None,
        })
    };
    let error = match error.downcast::<ReadRouteError>() {
        Ok(ReadRouteError::Consent(refusal)) => return sample_failure_to_api_error(refusal),
        Ok(ReadRouteError::Adapter(message)) => {
            return failure("adapter_error", route_text(&message, state));
        }
        Ok(ReadRouteError::Pipeline(message)) => {
            return failure("pipeline_error", route_text(&message, state));
        }
        // The read can see its deadline pass before the route's timer
        // fires, so it answers the same `504`, never a `500`.
        Ok(ReadRouteError::Deadline) => {
            return read_timed_out(timeout_code, state.sample_timeout());
        }
        Err(other) => other,
    };
    if let Some(unavailable) = error.downcast_ref::<crate::registry::WarehouseUnavailable>() {
        return ApiError::new(
            StatusCode::CONFLICT,
            "warehouse_unavailable",
            route_text(&unavailable.0, state),
            None,
        );
    }
    if let Some(unknown) = error.downcast_ref::<crate::commands::ModelNotFound>() {
        return failure("model_not_found", unknown.to_string());
    }
    if error
        .downcast_ref::<rocky_core::state::StateError>()
        .is_some()
    {
        return map_state_err(error, state);
    }
    // A chain with no config error in it is not rebuilt. A model or adapter
    // error can still quote a value from a file, so its quoted spans are
    // hidden, as before.
    let message = redacted_error_chain(error.as_ref())
        .unwrap_or_else(|| with_quoted_spans_hidden(&format!("{error:#}")));
    if error
        .downcast_ref::<rocky_core::config::ConfigError>()
        .is_some()
    {
        return ApiError::config_invalid(&route_text(&message, state));
    }
    ApiError::internal(route_text(&message, state))
}

/// For an error of a warehouse read route that is not a config error: every
/// quoted span becomes `<value>`, except one that names a key, field or table.
/// It cannot tell a value from a name, so it hides both; a config error goes
/// through [`redacted_error_chain`] instead.
///
/// `serde` and the config loader quote the offending value in the reason
/// (``invalid type: integer `99887766` ``, ``unknown variant `X` ``,
/// `unsupported pipeline type: 'X'`). This drops the TOML source snippet, then
/// replaces every quoted span with `<value>`, except a span that names a key,
/// field or table (``for key `adapter.default.token` ``).
fn with_quoted_spans_hidden(message: &str) -> String {
    let message = without_toml_source_snippet(message);
    let chars: Vec<char> = message.chars().collect();
    let mut out = String::with_capacity(message.len());
    let mut i = 0;
    while i < chars.len() {
        let c = chars[i];
        let starts_span = matches!(c, '`' | '\'' | '"')
            && (i == 0 || chars[i - 1].is_whitespace() || matches!(chars[i - 1], ':' | '(' | '['));
        let close = starts_span.then(|| closing_quote(&chars, i)).flatten();
        let Some(close) = close else {
            out.push(c);
            i += 1;
            continue;
        };
        let before = out.trim_end().to_ascii_lowercase();
        let names_a_key = ["key", "field", "table", "section"]
            .iter()
            .any(|word| before.ends_with(word));
        if names_a_key {
            out.extend(&chars[i..=close]);
        } else {
            out.push_str("`<value>`");
        }
        i = close + 1;
    }
    out
}

/// The index of the quote that closes the one at `open`.
///
/// `serde` prints a string value in its `Debug` form, so a double quote inside
/// the value arrives as `\"` and does not close the span.
fn closing_quote(chars: &[char], open: usize) -> Option<usize> {
    let quote = chars[open];
    let mut k = open + 1;
    while k < chars.len() {
        if quote == '"' && chars[k] == '\\' {
            k += 2;
            continue;
        }
        if chars[k] == quote {
            return Some(k);
        }
        k += 1;
    }
    None
}

/// Drop the source lines a TOML parse error quotes.
///
/// `toml` renders `TOML parse error at line L, column C`, then a gutter line
/// (`  |`), the source line (`L | text`), a caret line (`  |   ^`) and the
/// reason. Only the source line quotes the file, but the whole snippet goes:
/// the header already gives the line and column.
fn without_toml_source_snippet(message: &str) -> String {
    let is_snippet = |line: &str| {
        let rest = line
            .trim_start()
            .trim_start_matches(|c: char| c.is_ascii_digit());
        rest.trim_start().starts_with('|')
    };
    message
        .lines()
        .filter(|line| !is_snippet(line))
        .collect::<Vec<_>>()
        .join("\n")
}

/// Query string of `GET /api/v1/estimate`.
#[derive(Debug, Deserialize)]
struct EstimateQuery {
    /// Estimate this model only.
    model: Option<String>,
    /// The pipeline whose target adapter runs the `EXPLAIN`.
    pipeline: Option<String>,
}

/// `GET /api/v1/estimate` — canonical [`EstimateOutput`].
///
/// `rocky estimate --output json` with `raw_explain` empty and fixed text for
/// a failed `EXPLAIN`. `EXPLAIN` receives one statement per model or none, and
/// a DuckDB database is opened read-only, never created. Bounded by
/// [`bounded_warehouse_read`].
async fn estimate(
    State(state): State<Arc<ServerState>>,
    ApiQuery(query): ApiQuery<EstimateQuery>,
    headers: HeaderMap,
) -> Result<Response, ApiError> {
    let config = state
        .config_path
        .clone()
        .ok_or_else(ApiError::engine_not_ready)?;
    let access = crate::commands::WarehouseAccess::ReadRoute {
        allow_warehouse: warehouse_consent(&headers),
        deadline: Some(std::time::Instant::now() + state.sample_timeout()),
    };
    let shared = Arc::clone(&state);
    bounded_warehouse_read(&state, "estimate_timeout", move || async move {
        #[cfg(test)]
        crate::commands::hold_read_for_test(&config).await;
        let mut output = crate::commands::compute_estimate_as(
            access,
            &config,
            &shared.models_dir,
            query.pipeline.as_deref(),
            query.model.as_deref(),
        )
        .await
        .map_err(|e| map_warehouse_read_err(e, &shared, "estimate_timeout"))?
        .output;
        for gap in output.skipped.iter_mut().chain(&mut output.explain_failed) {
            gap.reason = route_text(&gap.reason, &shared);
        }
        Ok(output)
    })
    .await
}

/// Query string of `GET /api/v1/freshness`.
#[derive(Debug, Deserialize)]
struct FreshnessQuery {
    /// Check this transformation pipeline only.
    pipeline: Option<String>,
}

/// `GET /api/v1/freshness` — canonical [`FreshnessOutput`].
///
/// `rocky freshness --output json` with fixed text for a warehouse error. It
/// reads run history and drops the state store before the first warehouse
/// query, and opens DuckDB read-only. A failing check is a `200` report, not an
/// HTTP error. Bounded by [`bounded_warehouse_read`].
async fn freshness(
    State(state): State<Arc<ServerState>>,
    ApiQuery(query): ApiQuery<FreshnessQuery>,
    headers: HeaderMap,
) -> Result<Response, ApiError> {
    let config = state
        .config_path
        .clone()
        .ok_or_else(ApiError::engine_not_ready)?;
    let access = crate::commands::WarehouseAccess::ReadRoute {
        allow_warehouse: warehouse_consent(&headers),
        deadline: Some(std::time::Instant::now() + state.sample_timeout()),
    };
    let shared = Arc::clone(&state);
    bounded_warehouse_read(&state, "freshness_timeout", move || async move {
        #[cfg(test)]
        crate::commands::hold_read_for_test(&config).await;
        let mut output = crate::commands::freshness_read(
            access,
            &config,
            &state_path_for(&shared),
            query.pipeline.as_deref(),
            Arc::clone(&shared.store_access),
            chrono::Utc::now(),
        )
        .await
        .map_err(|e| map_warehouse_read_err(e, &shared, "freshness_timeout"))?;
        for check in output.sources.iter_mut().chain(&mut output.models) {
            if let Some(message) = &mut check.message {
                *message = route_text(message, &shared);
            }
        }
        for warning in &mut output.warnings {
            *warning = route_text(warning, &shared);
        }
        Ok(output)
    })
    .await
}

/// Map a `PreviewFailure` onto the API error surface, one `error_kind` at a
/// time.
///
/// The masking refusal is renamed here, which the CLI's single
/// `unmaskable_column` kind does not do: `inline_mask_expr` can express a mask
/// only on `databricks`, `snowflake` and `duckdb`, so on any other adapter
/// **every** sample of a model with a masked column is refused, permanently.
/// That caller needs to be told the adapter cannot express the strategy, which
/// they can act on, rather than a bare "unmaskable column" they will read as a
/// bug. The refusal itself is unchanged and stays fail-closed: nothing is ever
/// served unmasked.
fn sample_failure_to_api_error(mut failure: crate::commands::PreviewFailure) -> ApiError {
    failure.message = with_config_errors_redacted(&failure.message);
    let status = match failure.kind.as_str() {
        "model_not_found" => StatusCode::NOT_FOUND,
        "warehouse_gated" => StatusCode::FORBIDDEN,
        "invalid_model_name" | "invalid_cte_name" | "invalid_arguments" => StatusCode::BAD_REQUEST,
        "unsupported_model_kind"
        | "compile_error"
        | "cte_error"
        | "cte_masking_unverified"
        | "adhoc_masking_blocked"
        | "masking_unresolved"
        | "unmaskable_column" => StatusCode::UNPROCESSABLE_ENTITY,
        "upstream_not_materialized" | "missing_catalog" => StatusCode::CONFLICT,
        "config_error" | "pipeline_error" => StatusCode::SERVICE_UNAVAILABLE,
        // The blocking stage of the sample did not complete (a panic on the
        // blocking pool): this server's fault, not the adapter's.
        "internal_error" => StatusCode::INTERNAL_SERVER_ERROR,
        // An adapter that would not connect, or would not answer, failed
        // upstream of this server.
        _ => StatusCode::BAD_GATEWAY,
    };
    let hint = match failure.kind.as_str() {
        "warehouse_gated" => {
            Some("set the `X-Rocky-Allow-Warehouse: true` header to run this against the warehouse")
        }
        "unmaskable_column" => Some(
            "this adapter cannot express the column's mask strategy; change the strategy, or sample from an adapter that can",
        ),
        "masking_unresolved" => Some(
            "give the classification tag a strategy under `[mask]` — an entry under `[mask.<env>]` alone does not apply to a preview — or list it in `[classifications.allow_unmasked]` to return it unmasked on purpose",
        ),
        "upstream_not_materialized" => Some("run the pipeline first, then sample"),
        _ => None,
    };
    let code = match failure.kind.as_str() {
        // The one rename: the CLI's kind names the column, the route's names
        // what the caller can do about it.
        "unmaskable_column" => "masking_unsupported_by_adapter",
        other => other,
    };
    ApiError::new(status, code, failure.message, hint)
}

// --- The governor routes: brief, scorecard, custody ---

/// Query string of `GET /api/v1/brief`.
#[derive(Debug, Deserialize)]
struct BriefQuery {
    /// `last` | `24h` | `7d`. Defaults to `7d`.
    since: Option<String>,
}

/// Query string of `GET /api/v1/audit/scorecard`.
#[derive(Debug, Deserialize)]
struct ScorecardQuery {
    /// `principal` | `rule` | `scope`. Defaults to `principal`.
    by: Option<String>,
    /// `all`, or a `<N>d` / `<N>h` duration. Defaults to `all`.
    window: Option<String>,
}

/// Longest custody subject the route reads. Model names are short
/// identifiers, run ids and plan ids are fixed-width, and a decision-only
/// custody id (`freeze:…`, `draft:…`, `autoapply:…`) is one of those with a
/// prefix; anything longer is not a subject the ledger can hold.
const MAX_CUSTODY_SUBJECT_BYTES: usize = 512;

/// `GET /api/v1/brief` — canonical [`BriefOutput`].
///
/// The same bytes as `rocky brief --since <since> --output json`, except
/// `generated_at` and, for the relative windows, `since_timestamp`, which
/// derive from the request instant. The route never advances the digest
/// cursor: `since=last` reads the cursor as it stands, so a screen that
/// refreshes does not consume a Slack hook's `--since last` window. The
/// default is `7d`, the MCP tool's default rather than the CLI's `last`,
/// because a route that cannot advance the cursor has no window of its own
/// under `last`, and a first-ever `last` spans all of recorded history.
async fn governor_brief(
    State(state): State<Arc<ServerState>>,
    ApiQuery(query): ApiQuery<BriefQuery>,
) -> Result<PrettyJson<BriefOutput>, ApiError> {
    let since = match query.since.as_deref().unwrap_or("7d") {
        "last" => BriefSince::Last,
        "24h" => BriefSince::Hours24,
        "7d" => BriefSince::Days7,
        other => {
            return Err(ApiError::new(
                StatusCode::BAD_REQUEST,
                "bad_request",
                format!("unknown since window '{other}'"),
                Some("pass since=last, since=24h or since=7d"),
            ));
        }
    };
    let root = project_root_for(&state)?;
    let config = state
        .config_path
        .clone()
        .ok_or_else(ApiError::engine_not_ready)?;
    let state_path = state_path_for(&state);
    let output = store_read(&state, move || {
        compute_brief(&root, &state_path, &config, since, chrono::Utc::now())
            .map(|output| without_brief_config_values(output, &config))
    })
    .await?
    .map_err(|e| map_state_err(e, &state))?;
    Ok(PrettyJson(output))
}

/// The brief carries a config load error in `config_error` and again as the
/// note of each section that needs the config. Both are replaced by the
/// redacted report of the same load `rocky brief` runs; `rocky brief` prints
/// them unchanged.
fn without_brief_config_values(
    mut output: BriefOutput,
    config_path: &std::path::Path,
) -> BriefOutput {
    let Some(raw) = output.config_error.take() else {
        return output;
    };
    // `config_error` is set only when the config did not load. If it loads
    // now, the old text is still not shown.
    let clean = match rocky_core::config::load_optional_project_config(Some(config_path)) {
        Err(error) => config_error_field(&raw, &error),
        Ok(_) => format!("the config did not load; {REASON_NOT_SHOWN}"),
    };
    for note in [
        &mut output.cost.note,
        &mut output.autonomy.note,
        &mut output.scheduler.note,
    ] {
        if note.as_deref() == Some(raw.as_str()) {
            *note = Some(clean.clone());
        }
    }
    output.config_error = Some(clean);
    output
}

/// `GET /api/v1/audit/scorecard` — canonical [`AuditScorecardOutput`].
///
/// The same bytes as `rocky audit --scorecard --by <by> --window <window>
/// --output json`, except `window_start` for a duration window, which derives
/// from the request instant. Reads the state store only, so it needs no bound
/// config. A malformed `window` is `400` with the CLI's own message; a ledger
/// that cannot be read is `200` with `availability: unavailable`, because the
/// core fails closed inside the payload and the CLI prints exactly that.
async fn audit_scorecard(
    State(state): State<Arc<ServerState>>,
    ApiQuery(query): ApiQuery<ScorecardQuery>,
) -> Result<PrettyJson<AuditScorecardOutput>, ApiError> {
    let by = match query.by.as_deref().unwrap_or("principal") {
        "principal" => ScorecardDimension::Principal,
        "rule" => ScorecardDimension::Rule,
        "scope" => ScorecardDimension::Scope,
        other => {
            return Err(ApiError::new(
                StatusCode::BAD_REQUEST,
                "bad_request",
                format!("unknown scorecard dimension '{other}'"),
                Some("pass by=principal, by=rule or by=scope"),
            ));
        }
    };
    // Validated here so a usage error is a 400; the only other failure the
    // core can return is then a read failure, which stays a 500.
    parse_window(query.window.as_deref(), chrono::Utc::now()).map_err(|e| {
        ApiError::new(
            StatusCode::BAD_REQUEST,
            "bad_request",
            format!("{e:#}"),
            Some("pass window=all or a <N>d / <N>h duration such as window=30d"),
        )
    })?;
    let state_path = state_path_for(&state);
    let window = query.window;
    let output = store_read(&state, move || {
        compute_audit_scorecard(&state_path, by, window.as_deref())
    })
    .await?
    .map_err(|e| map_state_err(e, &state))?;
    Ok(PrettyJson(output))
}

/// `GET /api/v1/custody/{subject}` — canonical [`AuditForOutput`].
///
/// The same bytes as `rocky audit --for <subject> --output json`: the custody
/// chain for a model name, a run id, a plan id, or a decision-only custody id
/// such as `freeze:global`. A subject nothing references is `200` with
/// `resolved: false`, as the CLI. Compiles the project once per request for
/// the blast radius, as the CLI does. The subject touches disk only when it is
/// 64 hex characters, through the non-creating plan-path probe.
async fn custody_chain(
    State(state): State<Arc<ServerState>>,
    ApiPath(subject): ApiPath<String>,
) -> Result<PrettyJson<AuditForOutput>, ApiError> {
    if subject.len() > MAX_CUSTODY_SUBJECT_BYTES {
        return Err(ApiError::new(
            StatusCode::BAD_REQUEST,
            "bad_request",
            format!(
                "subject is {} bytes; the limit is {MAX_CUSTODY_SUBJECT_BYTES}",
                subject.len()
            ),
            Some("pass a model name, a run id, a plan id or a custody id"),
        ));
    }
    let root = project_root_for(&state)?;
    let config = state
        .config_path
        .clone()
        .ok_or_else(ApiError::engine_not_ready)?;
    let state_path = state_path_for(&state);
    let models_dir = state.models_dir.clone();
    let product = subject.strip_prefix("product:").map(str::to_string);
    let output = store_read(&state, move || {
        compute_audit_for(&root, &config, &state_path, &models_dir, &subject)
    })
    .await?
    .map_err(|e| {
        // A `product:<name>` subject whose spec exists but does not load
        // (#2003): the same `409` `GET /api/v1/audit?product=` answers.
        match (
            e.downcast_ref::<rocky_core::product::spec::SpecRejected>(),
            &product,
        ) {
            (Some(reject), Some(name)) => {
                ApiError::product_spec_invalid(name, reject.code, &reject.message)
            }
            _ => map_state_err(e, &state),
        }
    })?;
    Ok(PrettyJson(output))
}

/// Query string of `GET /api/v1/audit`.
#[derive(Debug, Deserialize)]
struct AuditQuery {
    /// A product name: list only the rows about its output model.
    product: Option<String>,
    /// A principal id: list only that actor's rows (`unrecorded` lists the
    /// rows with no id). Same grammar as `rocky audit --actor`.
    actor: Option<String>,
    /// An inclusive lower bound, in any shape `rocky audit --since` accepts.
    since: Option<String>,
}

/// The three ways a ledger lookup can end, decided on the blocking side so
/// the handler maps each to its documented status code.
enum AuditLookup {
    /// Boxed: the payload dwarfs the two refusal arms.
    Found(Box<AuditOutput>),
    NoProduct,
    SpecInvalid {
        code: String,
        reason: String,
    },
}

/// `GET /api/v1/audit` — canonical [`AuditOutput`].
///
/// The same bytes as `rocky audit --output json`: every recorded policy
/// decision, oldest first. With `?product=<name>`, the same bytes as
/// `rocky audit --product <name> --output json`: only the rows about that
/// product's output model, resolved from `products/<name>.toml` through the
/// loader `rocky product status` uses. Unfiltered, it reads the state store
/// only and needs no bound config. A name that is not a bare identifier, or
/// has no spec file, is `404 product_not_found`; a spec the loader rejects is
/// `409 product_spec_invalid` with the loader's code and reason.
///
/// `?actor=<id>&since=<when>` filter exactly as `rocky audit --actor --since`
/// do, and compose with `?product`. A malformed value is `400 bad_request`.
async fn audit_ledger(
    State(state): State<Arc<ServerState>>,
    ApiQuery(query): ApiQuery<AuditQuery>,
) -> Result<PrettyJson<AuditOutput>, ApiError> {
    let filter = crate::commands::audit::AuditQuery::parse(
        query.actor.as_deref(),
        query.since.as_deref(),
        chrono::Utc::now(),
    )
    .map_err(|e| ApiError::bad_request(format!("{e:#}")))?;
    let product_name = query.product.clone().unwrap_or_default();
    let scope = match query.product {
        None => None,
        Some(name) => {
            // The spec path is built only from a bare identifier, the same
            // guard the product routes apply before opening anything.
            if !is_bare_product_name(&name) {
                return Err(ApiError::product_not_found(&name));
            }
            Some((project_root_for(&state)?, name))
        }
    };
    let state_path = state_path_for(&state);
    let output = store_read(&state, move || -> anyhow::Result<AuditLookup> {
        let product = match scope {
            None => None,
            Some((root, name)) => match resolve_product_scope(&root, &name) {
                Ok(scope) => Some(scope),
                Err(reject) if reject.code == "spec-file-missing" => {
                    return Ok(AuditLookup::NoProduct);
                }
                Err(reject) => {
                    return Ok(AuditLookup::SpecInvalid {
                        code: reject.code.to_string(),
                        reason: reject.message,
                    });
                }
            },
        };
        compute_audit(&state_path, product, &filter)
            .map(|output| AuditLookup::Found(Box::new(output)))
    })
    .await?
    .map_err(|e| map_state_err(e, &state))?;
    match output {
        AuditLookup::Found(output) => Ok(PrettyJson(*output)),
        AuditLookup::NoProduct => Err(ApiError::product_not_found(&product_name)),
        AuditLookup::SpecInvalid { code, reason } => Err(ApiError::product_spec_invalid(
            &product_name,
            &code,
            &reason,
        )),
    }
}

/// The rule a product name must satisfy to exist at all: a bare identifier,
/// ASCII letter or `_` first, then ASCII letters, digits or `_`. It is the
/// spec parser's `product-name-invalid` rule, so a name that fails it can
/// name no spec file and no state record, and the route can answer 404
/// without touching the filesystem or the store.
fn is_bare_product_name(name: &str) -> bool {
    crate::commands::audit::is_bare_product_name(name)
}

/// Query string of `GET /api/v1/compliance`.
#[derive(Debug, Deserialize)]
struct ComplianceQuery {
    /// Evaluate one environment only (`rocky compliance --env`).
    env: Option<String>,
    /// List only the exceptions (`rocky compliance --exceptions-only`).
    #[serde(default)]
    exceptions_only: bool,
}

/// `GET /api/v1/compliance` — canonical [`ComplianceOutput`].
///
/// The same bytes as `rocky compliance --output json` for the project the
/// bound config names. Reads the config (credential-tolerant, like the rest
/// of `rocky serve`) and the models directory; opens no state store and no
/// warehouse. A config the engine cannot read is `500 config_invalid`; a
/// models directory it cannot read is `500 internal_error`.
async fn compliance(
    State(state): State<Arc<ServerState>>,
    ApiQuery(query): ApiQuery<ComplianceQuery>,
) -> Result<PrettyJson<ComplianceOutput>, ApiError> {
    let Some(config_path) = state.config_path.clone() else {
        return Err(ApiError::engine_not_ready());
    };
    let models_dir = state.models_dir.clone();
    let output = tokio::task::spawn_blocking(move || {
        crate::commands::compute_compliance_credential_tolerant(
            &config_path,
            &models_dir,
            query.env.as_deref(),
            query.exceptions_only,
        )
    })
    .await
    .map_err(|e| map_join_err(&e))?
    .map_err(|e| match e {
        crate::commands::ComplianceRouteError::Config { .. } => {
            let message = redacted_error_chain(&e).unwrap_or_else(|| e.to_string());
            ApiError::config_invalid(&route_text(&message, &state))
        }
        crate::commands::ComplianceRouteError::Models(_) => {
            ApiError::internal(route_text(&e.to_string(), &state))
        }
    })?;
    Ok(PrettyJson(output))
}

/// Query string of `GET /api/v1/runs/{id}/replay-check`.
#[derive(Debug, Deserialize)]
struct ReplayCheckQuery {
    /// Check one model of the run only.
    model: Option<String>,
}

/// `GET /api/v1/runs/{id}/replay-check` — canonical [`ReplayCheckOutput`].
///
/// The same bytes as `rocky replay <id> --check --output json`; `id` may be
/// `latest`. Nothing is executed or written. An unknown run (or a `model`
/// the run did not execute) is `404`.
async fn replay_check(
    State(state): State<Arc<ServerState>>,
    ApiPath(id): ApiPath<String>,
    ApiQuery(query): ApiQuery<ReplayCheckQuery>,
) -> Result<PrettyJson<ReplayCheckOutput>, ApiError> {
    let state_path = state_path_for(&state);
    // Two steps, so the process-wide store permit covers only the reads: the
    // funnel reads run under it, and IR parsing, SQL parsing and
    // classification run after it is released.
    let facts = store_read(&state, move || {
        crate::commands::read_replay_facts_request_scoped(&state_path, &id, query.model.as_deref())
    })
    .await?
    .map_err(|e| {
        use crate::commands::ReplayLookupError;
        match e.downcast_ref::<ReplayLookupError>() {
            Some(lookup @ (ReplayLookupError::NoRuns | ReplayLookupError::RunNotFound { .. })) => {
                ApiError::run_not_found(lookup.to_string())
            }
            Some(lookup @ ReplayLookupError::ModelNotInRun { .. }) => ApiError::new(
                StatusCode::NOT_FOUND,
                "model_not_found",
                lookup.to_string(),
                Some("list the run's models at GET /api/v1/runs"),
            ),
            None => map_state_err(e, &state),
        }
    })?;
    let output = tokio::task::spawn_blocking(move || crate::commands::classify_replay_facts(facts))
        .await
        .map_err(|e| map_join_err(&e))?;
    Ok(PrettyJson(output))
}

/// Query string of `GET /api/v1/recipes/{hash}/history`.
#[derive(Debug, Deserialize)]
struct RecipeHistoryQuery {
    /// Lower bound on run start: RFC 3339 or `YYYY-MM-DD`.
    since: Option<String>,
}

/// `GET /api/v1/recipes/{hash}/history` — canonical [`RecipeHistoryOutput`].
///
/// The same bytes as `rocky history --recipe <hash> --output json`: every
/// recorded execution of one exact program, newest run first. An unknown hash
/// is `200` with no executions, not a `404`. A malformed `since` is
/// `400 bad_request` before the store is opened.
async fn recipe_history(
    State(state): State<Arc<ServerState>>,
    ApiPath(hash): ApiPath<String>,
    ApiQuery(query): ApiQuery<RecipeHistoryQuery>,
) -> Result<PrettyJson<RecipeHistoryOutput>, ApiError> {
    if let Err(e) = crate::commands::parse_since(query.since.as_deref()) {
        return Err(ApiError::bad_request(format!("{e:#}")));
    }
    let state_path = state_path_for(&state);
    let output = store_read(&state, move || {
        crate::commands::recipe_history_output_request_scoped(
            &state_path,
            &hash,
            query.since.as_deref(),
        )
    })
    .await?
    .map_err(|e| map_state_err(e, &state))?;
    Ok(PrettyJson(output))
}

/// The project root a pure read route reads from: the config's directory, or
/// with no bound config the directory that holds the models directory.
fn served_project_root(state: &ServerState) -> std::path::PathBuf {
    match state.config_path.as_deref() {
        Some(config) => crate::commands::product::product_command_root(config),
        None => state
            .models_dir
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
            .map_or_else(
                || std::path::PathBuf::from("."),
                std::path::Path::to_path_buf,
            ),
    }
}

/// A field that reports `error`, the config load error the same loader gives
/// now, with no config value in it.
///
/// The raw report is replaced by the redacted one where the field quotes it.
/// A field that reports it some other way is replaced whole, so its text can
/// never pass through.
fn config_error_field(text: &str, error: &rocky_core::config::ConfigError) -> String {
    let raw = error.to_string();
    let redacted = error.redacted_message();
    if text.contains(&raw) {
        text.replace(&raw, &redacted)
    } else {
        redacted
    }
}

/// [`config_error_field`] for a field that reports the error of
/// [`rocky_core::config::load_rocky_config`]. When the config loads now, the
/// field reports an adapter refusal and is replaced by fixed text.
async fn redact_config_load_error(text: &str, config_path: std::path::PathBuf) -> String {
    let error = tokio::task::spawn_blocking(move || {
        rocky_core::config::load_rocky_config(&config_path).err()
    })
    .await
    .ok()
    .flatten();
    match error {
        Some(error) => config_error_field(text, &error),
        // The config loads, so the adapters refused it. That reason can quote
        // what the file sets, such as a path.
        None => format!("the adapter configuration was refused; {REASON_NOT_SHOWN}"),
    }
}

/// [`route_text`] of an error chain. A chain that holds a config error also
/// loses every value it quotes.
fn read_error_text(err: &anyhow::Error, state: &ServerState) -> String {
    let message = redacted_error_chain(err.as_ref()).unwrap_or_else(|| format!("{err:#}"));
    route_text(&message, state)
}

/// The message of an error that reached a read route's response, with the
/// absolute project root, models directory and working directory replaced by
/// `.`, so the body names no absolute local path.
///
/// Only absolute forms are replaced. A relative root such as `models` is a
/// word that ordinary text uses, and it names no local path by itself.
fn scrubbed_message(message: &str, state: &ServerState) -> String {
    let mut roots: Vec<String> = Vec::new();
    let mut add = |path: &std::path::Path| {
        if let Ok(absolute) = std::path::absolute(path) {
            let absolute = absolute.display().to_string();
            // `<root>/.` first, so the dot is not left behind.
            roots.push(format!("{absolute}/."));
            roots.push(absolute);
        }
    };
    add(&served_project_root(state));
    add(&state.models_dir);
    // The state store may live outside the project. Its directory is
    // replaced as a whole, so a space in it does not cut the path short of
    // the generic redactor.
    let state_path = state_path_for(state);
    add(&state_path);
    if let Some(parent) = state_path.parent().filter(|p| !p.as_os_str().is_empty()) {
        add(parent);
    }
    if let Ok(cwd) = std::env::current_dir() {
        add(&cwd);
    }
    // Longest first, so `/p/models` is replaced before `/p`.
    roots.sort_by_key(|root| std::cmp::Reverse(root.len()));
    let mut message = message.to_string();
    for root in roots {
        if root.len() > 1 {
            message = message.replace(&root, ".");
        }
    }
    with_config_errors_redacted(&message)
}

/// Map an error from a pure, config-reading route. A `rocky.toml` the engine
/// cannot read is `500 config_invalid`; anything else is `500 internal_error`.
/// Both messages are scrubbed of absolute paths.
fn map_pure_read_err(err: &anyhow::Error, state: &ServerState) -> ApiError {
    let lint = err.downcast_ref::<crate::commands::LintConfigError>();
    let message = scrubbed_message(
        &lint
            .map(crate::commands::LintConfigError::redacted_message)
            .or_else(|| redacted_error_chain(err.as_ref()))
            .unwrap_or_else(|| format!("{err:#}")),
        state,
    );
    if err
        .downcast_ref::<rocky_core::config::ConfigError>()
        .is_some()
        || lint.is_some()
    {
        ApiError::config_invalid(&message)
    } else {
        ApiError::internal(message)
    }
}

/// `GET /api/v1/catalog` — canonical [`CatalogOutput`].
///
/// The column-level lineage snapshot `rocky catalog --output json` prints,
/// built from the project the server already compiled, with the descriptions
/// of every model root. It compiles nothing, reads no warehouse and writes
/// none of the CLI's `.rocky/catalog` files. Run history comes from the state
/// store: a busy store is `503 engine_busy`, never a catalog with unknown run
/// fields. A store that does not exist yet reads as empty and is not created.
/// Before the first compile finishes it is `503 engine_not_ready`. With no
/// bound config it still answers, as the CLI does.
async fn catalog(
    State(state): State<Arc<ServerState>>,
) -> Result<PrettyJson<CatalogOutput>, ApiError> {
    if state.compile_result.read().await.is_none() {
        return Err(ApiError::engine_not_ready());
    }
    let state_path = state_path_for(&state);
    // The permit covers the run-history read only. The catalog is built after
    // it is released.
    let facts = store_read(&state, move || {
        crate::commands::read_run_facts_request_scoped(&state_path)
    })
    .await?
    .map_err(|e| map_state_err(e, &state))?;
    let shared = Arc::clone(&state);
    let output = tokio::task::spawn_blocking(move || {
        let lock = shared.compile_result.blocking_read();
        let result = lock.as_ref()?;
        Some(crate::commands::catalog_output_from_compiled(
            result,
            shared.config_path.as_deref(),
            &shared.models_dir,
            shared.models_dir_is_explicit,
            &facts,
        ))
    })
    .await
    .map_err(|e| map_join_err(&e))?
    .ok_or_else(ApiError::engine_not_ready)?
    .map_err(|e| map_pure_read_err(&e, &state))?;
    Ok(PrettyJson(output))
}

/// `GET /api/v1/packages` — canonical [`PackageListOutput`].
///
/// What `rocky package list --output json` prints: the vendored packages in
/// `rocky-packages.lock` and how each one's files compare with the lockfile
/// hashes. It reads the lockfile and the files it names and writes nothing.
/// `lockfile` is the lockfile's name relative to the project root, where the
/// CLI prints its resolved path.
async fn packages(
    State(state): State<Arc<ServerState>>,
) -> Result<PrettyJson<PackageListOutput>, ApiError> {
    let root = served_project_root(&state);
    let output =
        tokio::task::spawn_blocking(move || crate::commands::package::compute_package_list(&root))
            .await
            .map_err(|e| map_join_err(&e))?
            .map_err(|e| map_pure_read_err(&e, &state))?;
    Ok(PrettyJson(output))
}

/// `GET /api/v1/hooks` — canonical [`HooksListOutput`].
///
/// What `rocky hooks list --output json` prints, plus the `[hook.webhooks]`
/// endpoints. Runs no hook and calls no endpoint. Each command is cut to its
/// program name, followed by ` …` when arguments were dropped (`curl …`), or
/// `…` alone when no plain program name can be told. An argument is never
/// served. A webhook URL is cut to its scheme and host. The config loads the
/// way the rest of `rocky serve` loads it: an unset adapter credential stays
/// literal text. With no config the list is empty. A config that does not
/// parse is `500 config_invalid`, without the quoted source line.
async fn hooks_list(
    State(state): State<Arc<ServerState>>,
) -> Result<PrettyJson<HooksListOutput>, ApiError> {
    let config_path = state.config_path.clone();
    let output = tokio::task::spawn_blocking(move || -> anyhow::Result<HooksListOutput> {
        let hooks = rocky_core::config::load_optional_project_config(config_path.as_deref())?
            .map(|config| config.hooks)
            .unwrap_or_default();
        let registry = rocky_core::hooks::HookRegistry::from_config(&hooks);
        Ok(crate::commands::hooks_list_output_program_only(&registry))
    })
    .await
    .map_err(|e| map_join_err(&e))?
    .map_err(|e| map_pure_read_err(&e, &state))?;
    Ok(PrettyJson(output))
}

/// Query string of `GET /api/v1/retention`.
#[derive(Debug, Deserialize)]
struct RetentionQuery {
    /// Report one model only (`rocky retention-status --model`).
    model: Option<String>,
    /// Read each declared retention back from the warehouse
    /// (`rocky retention-status --drift`). Needs [`CONSENT_HEADER`] on a remote
    /// adapter. Absent or `false`: no warehouse is probed.
    #[serde(default)]
    drift: bool,
}

/// `GET /api/v1/retention` — canonical `RetentionStatusOutput`.
///
/// Without `drift`, what `rocky retention-status --output json` prints without
/// `--drift`: each model's declared retention, from the server's compiled
/// project, through the function the CLI calls. It probes no warehouse. An
/// unknown `model` is `404 model_not_found`.
///
/// With `drift=true`, what `--drift` prints: only the models that declare a
/// retention policy, each read back from the warehouse. It runs only on that
/// request, needs the consent header on a remote adapter, and is bounded by
/// [`bounded_warehouse_read`] (`retention_timeout`).
async fn retention(
    State(state): State<Arc<ServerState>>,
    ApiQuery(query): ApiQuery<RetentionQuery>,
    headers: HeaderMap,
) -> Result<Response, ApiError> {
    if state.compile_result.read().await.is_none() {
        return Err(ApiError::engine_not_ready());
    }
    if query.drift {
        let config = state
            .config_path
            .clone()
            .ok_or_else(ApiError::engine_not_ready)?;
        let targets = {
            let lock = state.compile_result.read().await;
            let result = lock.as_ref().ok_or_else(ApiError::engine_not_ready)?;
            crate::commands::retention_probe_targets(&result.project.models, query.model.as_deref())
        }
        .map_err(
            |e| match e.downcast_ref::<crate::commands::ModelNotFound>() {
                Some(missing) => ApiError::model_not_found(&missing.0),
                None => ApiError::internal(scrubbed_message(&format!("{e:#}"), &state)),
            },
        )?;
        let access = crate::commands::WarehouseAccess::ReadRoute {
            allow_warehouse: warehouse_consent(&headers),
            deadline: Some(std::time::Instant::now() + state.sample_timeout()),
        };
        let shared = Arc::clone(&state);
        let model = query.model.clone();
        return bounded_warehouse_read(&state, "retention_timeout", move || async move {
            #[cfg(test)]
            crate::commands::hold_read_for_test(&config).await;
            crate::commands::retention_drift_read(access, &config, targets, model.as_deref())
                .await
                .map_err(|e| map_warehouse_read_err(e, &shared, "retention_timeout"))
        })
        .await;
    }
    let shared = Arc::clone(&state);
    let output = tokio::task::spawn_blocking(move || {
        let lock = shared.compile_result.blocking_read();
        let result = lock.as_ref()?;
        Some(crate::commands::retention_declared_output(
            &result.project.models,
            query.model.as_deref(),
        ))
    })
    .await
    .map_err(|e| map_join_err(&e))?
    .ok_or_else(ApiError::engine_not_ready)?
    .map_err(
        |e| match e.downcast_ref::<crate::commands::ModelNotFound>() {
            Some(missing) => ApiError::model_not_found(&missing.0),
            None => ApiError::internal(scrubbed_message(&format!("{e:#}"), &state)),
        },
    )?;
    Ok(PrettyJson(output).into_response())
}

/// Query string of `GET /api/v1/gc/derivable`.
#[derive(Debug, Deserialize)]
struct GcDerivableQuery {
    /// Minimum written-age in days (`rocky gc --min-age-days`, default 7).
    #[serde(default = "default_gc_min_age_days")]
    min_age_days: i64,
}

fn default_gc_min_age_days() -> i64 {
    7
}

/// `GET /api/v1/gc/derivable` — canonical [`GcReportOutput`].
///
/// The report `rocky gc --derivable --dry-run --output json` prints. It reads
/// the artifact ledger and writes nothing: no plan file, no review row, no
/// eviction. The plan and apply paths are not reachable from this route. The
/// store permit covers the ledger reads only; the verdicts (IR and SQL
/// parsing) are computed after it is released.
async fn gc_derivable(
    State(state): State<Arc<ServerState>>,
    ApiQuery(query): ApiQuery<GcDerivableQuery>,
) -> Result<PrettyJson<GcReportOutput>, ApiError> {
    // The rebuild-cost inputs come from the config. Like the CLI, a project
    // with no `rocky.toml` just omits the USD estimates; one that does not
    // parse is `config_invalid`.
    let config_path = state.config_path.clone();
    let adapter = tokio::task::spawn_blocking(
        move || -> anyhow::Result<Option<crate::commands::AdapterCost>> {
            let Some(config_path) = config_path else {
                return Ok(None);
            };
            match rocky_core::config::load_optional_project_config(Some(&config_path))? {
                Some(config) => Ok(crate::commands::adapter_cost_from_config(&config)),
                None => Ok(None),
            }
        },
    )
    .await
    .map_err(|e| map_join_err(&e))?
    .map_err(|e| map_pure_read_err(&e, &state))?;
    let state_path = state_path_for(&state);
    let facts = store_read(&state, move || {
        crate::commands::read_gc_facts_request_scoped(&state_path)
    })
    .await?
    .map_err(|e| map_state_err(e, &state))?;
    let output = tokio::task::spawn_blocking(move || {
        crate::commands::gc_report_from_facts(
            facts,
            adapter.as_ref(),
            chrono::Utc::now(),
            query.min_age_days,
        )
    })
    .await
    .map_err(|e| map_join_err(&e))?;
    Ok(PrettyJson(output))
}

/// `GET /api/v1/lint` — canonical [`LintOutput`].
///
/// What `rocky lint --output json` prints without `--fix`: the style findings
/// for every `.sql` file under every pipeline's models directory (the models
/// directory itself with no pipeline), with the `[lint]` section of
/// `rocky.toml` applied. It rewrites nothing. File paths are relative to the
/// project root.
async fn lint(State(state): State<Arc<ServerState>>) -> Result<PrettyJson<LintOutput>, ApiError> {
    let config_path = state.config_path.clone();
    let models_dir = state.models_dir.clone();
    let explicit = state.models_dir_is_explicit;
    let root = served_project_root(&state);
    let output = tokio::task::spawn_blocking(move || -> anyhow::Result<LintOutput> {
        let config = rocky_core::config::load_optional_project_config(config_path.as_deref())?;
        let roots = crate::commands::served_model_roots(
            config.as_ref(),
            config_path.as_deref(),
            &models_dir,
            explicit,
        );
        let lint_config = config.map(|config| config.lint).unwrap_or_default();
        // Absolute, so every file maps to a project-relative path.
        let root = std::path::absolute(&root)?;
        crate::commands::lint_report(&lint_config, &roots, &root)
    })
    .await
    .map_err(|e| map_join_err(&e))?
    .map_err(|e| map_pure_read_err(&e, &state))?;
    Ok(PrettyJson(output))
}

/// `GET /api/v1/doctor` — canonical [`DoctorOutput`], the local checks only.
///
/// What `rocky doctor --check-set local --output json` prints: config, state
/// store, state schema, adapter and pipeline configuration, state backend type,
/// scheduler and webhook spool. It skips `state_rw`, `state_concurrency`,
/// `auth` and `statement_timeout`, so it makes no network call, no warehouse call and no write to a
/// remote state backend.
///
/// A plain route, not a job: every check reads a local file, so it answers in
/// well under a second. Kept read-only, so a read-scoped token can call it.
///
/// A store another process holds is a `warning` check in the report, never an
/// error response. A critical check (an invalid `rocky.toml`) is still `200`:
/// the report carries it in `overall`. The route never exits the process.
async fn doctor_local(
    State(state): State<Arc<ServerState>>,
) -> Result<PrettyJson<crate::commands::DoctorOutput>, ApiError> {
    let config_path = state
        .config_path
        .clone()
        .unwrap_or_else(|| std::path::PathBuf::from("rocky.toml"));
    let state_path = state_path_for(&state);
    let config_path_for_scrub = config_path.clone();
    let state_path_for_scrub = state_path.clone();
    // The local checks await nothing that blocks, so the report is built on the
    // store's blocking thread, behind the same gate every store read takes.
    let output = store_read(&state, move || {
        let output = tokio::runtime::Handle::current().block_on(crate::commands::doctor_output(
            &config_path,
            &state_path,
            None,
            crate::commands::DoctorCheckSet::Local,
            false,
        ));
        scrub_doctor_output(output, &config_path_for_scrub, &state_path_for_scrub)
    })
    .await?;
    Ok(PrettyJson(output))
}

/// Make a doctor report safe to serve: the config error the checks quote is
/// replaced by its redacted report, every other quoted value is hidden, and
/// the config path and the project root it sits in become relative to the
/// project root.
///
/// The checks print the error of [`rocky_core::config::load_rocky_config`];
/// this loads the config the same way to find that text. It reads the file,
/// so it runs on a blocking thread.
fn scrub_doctor_output(
    mut output: crate::commands::DoctorOutput,
    config_path: &std::path::Path,
    state_path: &std::path::Path,
) -> crate::commands::DoctorOutput {
    let config = absolute_path(config_path);
    let root = config
        .parent()
        .map(std::path::Path::to_path_buf)
        .unwrap_or_default();
    let config_name = config.file_name().map_or_else(
        || "rocky.toml".to_string(),
        |n| n.to_string_lossy().into_owned(),
    );
    // The state store path: relative to the project root when inside it, else
    // only the file name.
    let state = absolute_path(state_path);
    let state_shown = match state.strip_prefix(&root) {
        Ok(relative) => relative.to_string_lossy().into_owned(),
        Err(_) => state
            .file_name()
            .map_or_else(String::new, |n| n.to_string_lossy().into_owned()),
    };
    let config_error = rocky_core::config::load_rocky_config(config_path)
        .err()
        .map(|error| (error.to_string(), error.redacted_message()));
    // Text outside the config error can quote a value too: another check's
    // reason, or the config error itself when a check prints it in a form
    // other than its `Display`. That text gets the general scrub: a config
    // error in it is rebuilt, then every quoted span that does not name a key
    // is hidden. The redacted report is left as it is, so the scrub cannot
    // take its key names away.
    let hide_values = |text: &str| with_quoted_spans_hidden(&with_config_errors_redacted(text));
    let scrub = |text: &str| -> String {
        let text = match &config_error {
            Some((raw, redacted)) if !raw.is_empty() && text.contains(raw.as_str()) => text
                .split(raw.as_str())
                .map(hide_values)
                .collect::<Vec<_>>()
                .join(redacted),
            Some(_) | None => hide_values(text),
        };
        let text = text.replace(&state.to_string_lossy().into_owned(), &state_shown);
        let text = text.replace(&state_path.to_string_lossy().into_owned(), &state_shown);
        let text = text.replace(&config.to_string_lossy().into_owned(), &config_name);
        let text = text.replace(&config_path.to_string_lossy().into_owned(), &config_name);
        let prefix = format!("{}/", root.to_string_lossy());
        text.replace(&prefix, "")
            .replace(root.to_string_lossy().as_ref(), ".")
    };
    for check in &mut output.checks {
        check.message = scrub(&check.message);
        for (key, value) in &mut check.details {
            *key = scrub(key);
            *value = scrub(value);
        }
    }
    for suggestion in &mut output.suggestions {
        *suggestion = scrub(suggestion);
    }
    output
}

/// `GET /api/v1/schedule` — a read-only scheduler snapshot.
///
/// Reports stored cursors, claims and tick-lock state. It deliberately does
/// **not** evaluate demand — `rocky tick --dry-run` is the evaluation — so it
/// stays side-effect free. With no product declaring `deliver_by` it is
/// `O(pipelines)`. With one, each pipeline's delivery state reads run history:
/// the ordering-key walk is `O(pipelines × runs)`, but full-record decoding is
/// capped at a fixed window of the newest runs per pipeline; see
/// `commands::schedule_status`.
async fn schedule_status(
    State(state): State<Arc<ServerState>>,
) -> Result<PrettyJson<ScheduleStatusOutput>, ApiError> {
    let Some(config_path) = state.config_path.clone() else {
        return Err(ApiError::engine_not_ready());
    };
    let state_path = state_path_for(&state);
    // Anchor `.rocky` to the config's directory (the project root), not the
    // process cwd — the same derivation the reconciler uses, so a `serve
    // --scheduler` and a cron `rocky tick` are reported against one tick lock.
    let rocky_dir = crate::commands::scheduler::rocky_dir_for_config(&config_path);

    let mut output = store_read(&state, move || {
        schedule_status_output(&config_path, &state_path, &rocky_dir, chrono::Utc::now())
    })
    .await?
    .map_err(|e| map_schedule_err(e, &state))?;
    for pipeline in &mut output.pipelines {
        if let Some(reason) = &mut pipeline.config_error {
            *reason = rocky_core::schedule::demand::ScheduleConfigError::redacted_text(reason);
        }
    }
    Ok(PrettyJson(output))
}

/// `GET /api/v1/settings`: the running server's posture — how it is bound, what
/// it will accept, and whether the pieces an operator is about to turn on are
/// configured.
///
/// **The allowlist lives in [`settings_output`]**, which builds the document
/// field by field from primitives. Nothing here serialises a `RockyConfig`, so
/// no adapter `.extra` map and no resolved `${VAR}` can reach the response.
/// `settings_never_discloses_a_configured_secret` greps every route's body for
/// three real secrets, and `settings_reports_exactly_the_allowlisted_fields`
/// fails when a field is *added* — an allowlist, not a denylist.
///
/// Almost every value was resolved at startup and cannot fail here. The two
/// `[state]` labels are the exception: they need one `rocky.toml` read, which
/// is why this route can answer `503 engine_busy` (that read is already in
/// flight, or missed its deadline) or `500` (it panicked). See
/// [`resolve_config_labels`].
async fn settings(
    State(state): State<Arc<ServerState>>,
    RequestCaller(caller): RequestCaller,
) -> Result<PrettyJson<SettingsOutput>, ApiError> {
    let labels = resolve_config_labels(&state).await?;
    Ok(PrettyJson(settings_output(&state, labels, caller.as_ref())))
}

/// How long the one `rocky.toml` read behind this route may take before the
/// caller is told to retry. Generous for a local file; the point is that it
/// ends, not that it is tight.
const SETTINGS_CONFIG_READ_TIMEOUT: std::time::Duration = rocky_server::state::CONFIG_READ_TIMEOUT;

/// The `[state]` labels, read from `rocky.toml` once and then fixed.
///
/// # Why this is not read at startup
///
/// Every other field in the document is a flag or an env var. These come from a
/// file, and on a plain `rocky serve` nothing on the path to
/// `TcpListener::bind` reads one: `build_serve_state` does env and path work
/// only, and `serve` does a state-store sweep. (The initial compile reads the
/// config, but on its own spawned task, so it does not gate the listener.)
/// Reading it eagerly in `build_serve_state` would put a blocking full-file
/// read *on* that path, so a `rocky.toml` that is a FIFO or sits on a stalled
/// mount would stop the server binding at all. Loader *errors* are already
/// tolerated; a read that never returns is not something tolerance catches.
///
/// The exception, which this does not fix and did not introduce: `--scheduler`
/// without an explicit `--poll-interval` calls `resolved_poll_interval` before
/// `api::serve`, and that loads the config synchronously. On that path a stuck
/// `rocky.toml` already blocks the bind.
///
/// # Why it is bounded
///
/// Moving the read here must not simply move the hang. `spawn_blocking` cannot
/// be cancelled, so a stuck read holds its worker for the life of the process,
/// and `OnceLock::get_or_init` makes every concurrent caller wait on the one
/// initializer. Unbounded, enough authenticated requests would starve unrelated
/// `spawn_blocking` work — the state-store reads especially.
///
/// So it takes the same shape as the sample route: one permit, refused
/// immediately rather than queued, and a deadline. The permit travels into the
/// blocking stage so a read that outlives the deadline keeps the lane until it
/// returns (#1816). At most one worker can ever be stuck on this.
///
/// Once the cell is set every later caller takes the fast path and touches
/// neither the permit nor the disk.
async fn resolve_config_labels(
    state: &Arc<ServerState>,
) -> Result<rocky_server::state::ConfigLabels, ApiError> {
    if let Some(labels) = state.settings.config_labels.get() {
        return Ok(*labels);
    }

    let Ok(permit) = Arc::clone(&state.settings_reads).try_acquire_owned() else {
        return Err(ApiError::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "engine_busy",
            "another settings read is in flight",
            Some("retry in a moment; rocky.toml is read once per server"),
        )
        .retry_after(5));
    };

    let for_read = state.clone();
    let read = tokio::task::spawn_blocking(move || {
        // Held for the life of the read, not just the spawn. Dropping this
        // early is exactly the mutation that removes the bound, so
        // `the_permit_is_held_for_the_whole_read` pins it.
        let _permit = permit;

        *for_read
            .settings
            .config_labels
            .get_or_init(|| crate::commands::serve::config_posture(for_read.config_path.as_deref()))
    });

    match tokio::time::timeout(SETTINGS_CONFIG_READ_TIMEOUT, read).await {
        Ok(Ok(labels)) => Ok(labels),
        // A panicked read is a task failure, not a verdict about the config —
        // reporting it as `config_status: unreadable` would claim we read the
        // file and found it bad. `internal_error` is the stable token for this.
        Ok(Err(e)) => Err(ApiError::internal(format!(
            "the settings config read panicked: {e}"
        ))),
        // OUR deadline, not contention — and deliberately not `engine_busy`
        // with a `Retry-After`. A read that blew the deadline is usually a
        // `rocky.toml` that will never return, so telling the caller to retry
        // in five seconds promises something that cannot happen. Same split the
        // sample route makes: contention is `503 engine_busy`, its own deadline
        // is a `504` with no retry hint.
        Err(_) => Err(ApiError::new(
            StatusCode::GATEWAY_TIMEOUT,
            "settings_config_timeout",
            format!("reading rocky.toml did not finish within {SETTINGS_CONFIG_READ_TIMEOUT:?}"),
            Some(
                "check that rocky.toml is a regular file on responsive storage; \
                 every other field on this route is unaffected",
            ),
        )),
    }
}

/// Project [`ServerState`] onto the settings document.
///
/// Split out of the handler so a test can cross the SAME mapping production
/// serves — the lesson `build_serve_state` records one level up. This function
/// IS the allowlist: every field is named here, and each `match` is exhaustive,
/// so a new posture variant fails to compile rather than serialising silently.
pub(crate) fn settings_output(
    state: &ServerState,
    labels: rocky_server::state::ConfigLabels,
    caller: Option<&Caller>,
) -> SettingsOutput {
    use rocky_server::state::{ConfigStatus as SnapStatus, WebhookSecret};

    let snapshot = &state.settings;
    SettingsOutput {
        bind_host: snapshot.bind_host.clone(),
        // What the guard ENFORCES. `--allowed-host` is only wired into a guard
        // on a loopback, `--ui` or `--tls-terminated` server, so with no guard there is no list --
        // reporting the flags anyway would claim a check that is not running.
        allowed_hosts: state
            .host_guard
            .as_ref()
            .map(|guard| guard.allowed_hosts.clone())
            .unwrap_or_default(),
        // The ENFORCED allowlist, not the typed one: `build_cors_layer` drops
        // an origin that is not a valid header value, so the raw list can name
        // an origin the browser will never be granted.
        allowed_origins: rocky_server::auth::enforced_cors_origins(&state.allowed_origins),
        scheduler: snapshot.scheduler,
        ui: state.ui.is_some(),
        webhook_secret: match snapshot.webhook_secret {
            WebhookSecret::Present => WebhookSecretStatus::Present,
            WebhookSecret::Absent => WebhookSecretStatus::Absent,
            WebhookSecret::SetButUnusable => WebhookSecretStatus::SetButUnusable,
        },
        // `.secret` is deliberately not read. Only a name and a scope cross.
        token: match &state.auth {
            ServeAuth::Open => None,
            ServeAuth::Shared(token) => Some(token_settings("default", token.scope)),
            ServeAuth::Named(_) => {
                caller.map(|caller| token_settings(caller.name.as_str(), caller.scope))
            }
        },
        state_backend: labels.state_backend,
        concurrency_control: labels.concurrency_control,
        config_status: match labels.config_status {
            SnapStatus::Loaded => ConfigStatus::Loaded,
            SnapStatus::Absent => ConfigStatus::Absent,
            SnapStatus::Unreadable => ConfigStatus::Unreadable,
        },
    }
}

fn token_settings(name: &str, scope: TokenScope) -> TokenSettings {
    TokenSettings {
        name: name.to_string(),
        scope: match scope {
            TokenScope::Full => TokenScopeLabel::Full,
            TokenScope::ReadOnly => TokenScopeLabel::ReadOnly,
        },
    }
}

/// `GET /api/v1/schedule/spool`: the webhook demands accepted but not yet
/// consumed — the same bytes as `rocky state schedule spool --output json`.
///
/// [`schedule_status`] reports claims, which exist only once a tick has picked
/// a demand up, so a queued demand appears nowhere in `GET /api/v1/schedule`.
/// This is the other half.
///
/// Fail-closed: a spool directory that is present but unreadable is a `500`,
/// never an empty list. An absent spool is `200` with nothing pending — no
/// webhook has ever been accepted for this project.
///
/// Takes no state-store permit. The spool is plain files under `.rocky`, so
/// this read never touches redb and cannot be blocked by a running job; the
/// filesystem work runs on a blocking thread.
async fn schedule_spool(
    State(state): State<Arc<ServerState>>,
) -> Result<PrettyJson<ScheduleSpoolOutput>, ApiError> {
    let Some(config_path) = state.config_path.clone() else {
        return Err(ApiError::engine_not_ready());
    };

    let output =
        tokio::task::spawn_blocking(move || crate::commands::compute_schedule_spool(&config_path))
            .await
            .map_err(|e| {
                ApiError::new(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "internal",
                    format!("the spool read panicked: {e}"),
                    None,
                )
            })?
            .map_err(|e| {
                ApiError::new(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "spool_unreadable",
                    e.to_string(),
                    Some(
                        "inspect the spool directory's permissions — queued webhook \
                 demands cannot be counted while it is unreadable",
                    ),
                )
            })?;

    Ok(PrettyJson(output))
}

/// `GET /api/v1/policy`: the policy plane, the same bytes as
/// `rocky policy show --output json`.
///
/// Three reads, each fail-closed: `rocky.toml` (a file that does not parse is
/// `500 config_invalid`; a missing one is the default posture), the decision
/// ledger under the store permit, and the durable freeze markers when
/// `[state]` keeps them. A source that exists but cannot be read is a `500`,
/// never an empty list.
async fn policy_show(
    State(state): State<Arc<ServerState>>,
) -> Result<PrettyJson<PolicyRulesOutput>, ApiError> {
    let Some(config_path) = state.config_path.clone() else {
        return Err(ApiError::engine_not_ready());
    };
    let (policy, state_cfg) = policy_show_config(&config_path).map_err(|e| {
        let message = redacted_error_chain(e.as_ref()).unwrap_or_else(|| format!("{e:#}"));
        ApiError::config_invalid(&route_text(&message, &state))
    })?;
    // With no `[policy]` block the enforcement gate returns NotConfigured
    // before it reads a freeze source. The route reads neither too, so it
    // cannot list a freeze the engine would not honour. Same branch the CLI
    // takes in `compute_policy_show`, so the two cannot answer differently.
    let (ledger, markers) = if policy.is_some() {
        let state_path = state_path_for(&state);
        let remote = policy_show_remote_backend(&state_cfg);
        let running_job_id = state.mutation_permit.running_job();
        let ledger = store_read(&state, move || read_policy_show_ledger(&state_path, remote))
            .await?
            .map_err(|e| map_state_err_with(e, running_job_id, &|m| route_text(m, &state)))?;
        let markers = load_policy_show_markers(&state_cfg)
            .await
            .map_err(|e| ApiError::internal(route_text(&format!("{e:#}"), &state)))?;
        (ledger, markers)
    } else {
        (
            policy_show_unconsulted_ledger(),
            PolicyShowMarkers::NotConsulted,
        )
    };
    Ok(PrettyJson(assemble_policy_show(
        policy.as_ref(),
        ledger,
        markers,
    )))
}

// --- Webhook ingress (POST /api/v1/hooks/trigger/{pipeline}) ---

/// The hex HMAC-SHA256 of the raw body, keyed on `ROCKY_WEBHOOK_SECRET`.
const WEBHOOK_SIGNATURE_HEADER: &str = "x-rocky-signature";
/// An optional caller-supplied delivery id. When present the demand deduplicates
/// on the id (with a 24h consumed-tombstone); when absent it deduplicates on the
/// body hash (no tombstone — an identical body after consumption fires again).
const WEBHOOK_DELIVERY_HEADER: &str = "x-rocky-delivery";

/// The result of the blocking pipeline-validate + spool-accept.
enum WebhookAccept {
    Accepted(String),
    Duplicate,
    PipelineNotFound,
    Failed(String),
}

/// `POST /api/v1/hooks/trigger/{pipeline}` — accept a webhook demand.
///
/// This route is **prefix-exempt** from the Bearer middleware and authenticates
/// with its own `X-Rocky-Signature` HMAC over the raw body. The demand is
/// written durably (`fsync`'d) before the `202`, so an accepted webhook is never
/// lost across a crash; the resident reconciler consumes it *at most once* on a
/// later tick. Fail-closed: the route is dark when `--scheduler` is off or when
/// no secret is set on a non-loopback bind.
async fn webhook_trigger(
    State(state): State<Arc<ServerState>>,
    Path(pipeline): Path<String>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Response, ApiError> {
    let Some(ingress) = state.webhook.as_ref() else {
        // `serve` without `--scheduler`: no reconciler to consume a demand.
        return Err(ApiError::webhook_disabled());
    };
    // Fail-closed: a non-loopback bind with no secret must not accept unsigned
    // webhooks. Loopback with no secret is the dev convenience path (no HMAC).
    if ingress.secret.is_none() && !ingress.bind_is_loopback {
        return Err(ApiError::webhook_disabled());
    }

    // 1. HMAC FIRST — before revealing anything about the target — so an
    //    unauthenticated caller can neither enumerate pipelines nor exhaust the
    //    rate limiter for legitimate senders.
    if let Some(secret) = ingress.secret.as_deref() {
        let provided = headers
            .get(WEBHOOK_SIGNATURE_HEADER)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        if !rocky_core::hooks::webhook::verify_signature(secret, &body, provided) {
            return Err(ApiError::webhook_bad_signature());
        }
    }

    // 2. Rate limit — a flood guard on authenticated traffic, BEFORE any spool
    //    write so an over-limit request never yields a `202` without a file.
    if let rocky_server::webhook_ingress::RateDecision::Limited { retry_after } =
        ingress.rate_limiter.check(std::time::Instant::now())
    {
        return Ok(too_many_requests_response(retry_after));
    }

    // 3. Determine dedup kind + token from the delivery header, and hash the body.
    let body_hash = blake3::hash(&body).to_hex().to_string();
    let (kind, token) = match headers
        .get(WEBHOOK_DELIVERY_HEADER)
        .and_then(|v| v.to_str().ok())
        .filter(|s| !s.is_empty())
    {
        Some(delivery) => (rocky_core::schedule::WebhookKind::Id, delivery.to_string()),
        None => (rocky_core::schedule::WebhookKind::Body, body_hash.clone()),
    };

    // 4. Validate the pipeline + durably spool — both are blocking FS/parse work.
    let config_path = state.config_path.clone();
    let rocky_dir = ingress.rocky_dir.clone();
    let pipeline_for_task = pipeline.clone();
    let now = chrono::Utc::now();
    let outcome = tokio::task::spawn_blocking(move || {
        let Some(config_path) = config_path.as_deref() else {
            return WebhookAccept::Failed("no project config is bound to this server".to_string());
        };
        let config = match rocky_core::config::load_rocky_config(config_path) {
            Ok(c) => c,
            Err(e) => {
                let reason = e.redacted_message();
                return WebhookAccept::Failed(format!("config load failed: {reason}"));
            }
        };
        if !config.pipelines.contains_key(&pipeline_for_task) {
            return WebhookAccept::PipelineNotFound;
        }
        match rocky_core::schedule::accept(
            &rocky_dir,
            &pipeline_for_task,
            kind,
            &token,
            &body_hash,
            now,
        ) {
            Ok(rocky_core::schedule::AcceptOutcome::Created(uid)) => WebhookAccept::Accepted(uid),
            Ok(rocky_core::schedule::AcceptOutcome::Duplicate) => WebhookAccept::Duplicate,
            Err(e) => WebhookAccept::Failed(format!("spooling the demand failed: {e}")),
        }
    })
    .await
    .map_err(|e| map_join_err(&e))?;

    match outcome {
        WebhookAccept::Accepted(uid) => {
            tracing::info!(pipeline = %pipeline, demand_uid = %uid, "webhook demand accepted");
            Ok((
                StatusCode::ACCEPTED,
                PrettyJson(serde_json::json!({ "demand": "accepted", "demand_uid": uid })),
            )
                .into_response())
        }
        WebhookAccept::Duplicate => Ok((
            StatusCode::ACCEPTED,
            PrettyJson(serde_json::json!({ "demand": "duplicate" })),
        )
            .into_response()),
        WebhookAccept::PipelineNotFound => Err(ApiError::pipeline_not_found(&pipeline)),
        WebhookAccept::Failed(message) => Err(ApiError::internal(message)),
    }
}

/// Build a `429` with the `Retry-After` header and the standard error envelope.
fn too_many_requests_response(retry_after: std::time::Duration) -> Response {
    let secs = retry_after.as_secs().max(1);
    let envelope = ErrorEnvelope {
        code: "rate_limited".to_string(),
        message: "too many webhook requests; retry after the indicated delay".to_string(),
        remediation_hint: Some("respect the Retry-After header".to_string()),
        running_job_id: None,
    };
    let mut resp = (StatusCode::TOO_MANY_REQUESTS, PrettyJson(envelope)).into_response();
    if let Ok(value) = HeaderValue::from_str(&secs.to_string()) {
        resp.headers_mut()
            .insert(axum::http::header::RETRY_AFTER, value);
    }
    resp
}

// --- Job model (POST /api/v1/jobs/{run|plan|apply}, GET /api/v1/jobs/{id}) ---

/// Optional JSON body for a job submission. Every field is optional; an empty
/// body runs the verb with its defaults (all pipelines, no filter). A field the
/// body does not name here is refused `400 bad_request` for every job kind, so
/// a typo never runs the job with its defaults. A `diff` job takes only `base`
/// and `semantic`; any other field is `400` too.
///
/// Derives `JsonSchema` (crate-visible) so the OpenAPI generator can emit the
/// `POST /api/v1/jobs/{run|plan|apply}` request-body schema from this single
/// source of truth rather than a hand-copied duplicate. It is deliberately not
/// registered in [`super::commands::export_schemas`], so it stays out of the
/// Pydantic/TypeScript codegen cascade.
#[derive(Debug, Default, Deserialize, schemars::JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct JobRequest {
    /// `--filter <component=value>` for `run`/`plan`.
    filter: Option<String>,
    /// `--pipeline <name>` for `run`/`plan`/`promote`.
    pipeline: Option<String>,
    /// `--model <name>` for `run`/`plan` (single-model execution) and `test`.
    model: Option<String>,
    /// The positional `<plan_id>` for `apply` and `approve`: required there,
    /// and exactly 64 lowercase hex characters. Ignored by `run` and `plan`.
    plan_id: Option<String>,
    /// `--expect-spec-digest <hex>` for `apply` — the approved-spec digest
    /// the caller expects the plan to be bound to. The engine's gate is
    /// fail-closed both ways: a product-bound plan REFUSES an apply without
    /// this, and passing it against an unbound plan refuses too. The value
    /// must come from the caller's independently approved product-spec
    /// snapshot, never read back from the plan itself. For `product_approve`
    /// it is required: `--expect-digest <digest>`, the digest of the working
    /// spec the caller confirmed. The command refuses, writing nothing, when
    /// the spec on disk has a different digest.
    expect_spec_digest: Option<String>,
    /// `--principal <agent|human>` for `freeze` and `unfreeze`. Absent means
    /// both principals. Ignored by every other kind.
    principal: Option<String>,
    /// `--scope <selector>` for `freeze` and `unfreeze`: `any` (the default),
    /// `layer=<n>`, `model=<glob>`, `classification=<v>` or
    /// `tag=<key>[=<value>]`. Ignored by every other kind.
    scope: Option<String>,
    /// `--reason <text>` for `freeze` and `unfreeze`, recorded with the
    /// decision. Ignored by every other kind.
    reason: Option<String>,
    /// `--name <branch>` for `preview`: the branch to register, `[A-Za-z0-9_]`,
    /// 1 to 64 characters. Absent means a name derived from the project's git
    /// branch. For `promote`: the branch to promote (required). For
    /// `product_approve`: the product to approve (required). Ignored by every
    /// other kind.
    name: Option<String>,
    /// `<table>` for `compact`: the table to compact, `catalog.schema.table`.
    /// Exactly one of `table` and `catalog`. Ignored by every other kind.
    table: Option<String>,
    /// `--catalog <name>` for `compact`: compact every Rocky-managed table in
    /// the catalog. Exactly one of `table` and `catalog`. Ignored by every
    /// other kind.
    catalog: Option<String>,
    /// `--base <git ref>` for `preview` and `promote`, and the positional ref
    /// for `diff`: the ref the change set is computed against. Absent means
    /// `main`. Ignored by every other kind.
    base: Option<String>,
    /// `--semantic` for `diff`: also run the breaking-change classifier.
    /// Ignored by every other kind.
    semantic: Option<bool>,
}

/// Parse a job submission body into a [`JobRequest`].
///
/// An empty body is the default request. The body is untrusted, so the parse
/// is bounded here and does not rely on the router's layers alone:
///
/// - A body over [`crate::ui::MAX_REQUEST_BODY_BYTES`] is refused `413
///   payload_too_large` before any parse. The router's `DefaultBodyLimit`
///   refuses it first in every mode; this check keeps the bound when the
///   handler is reached some other way.
/// - [`JobRequest`] is a flat struct of optional strings and one optional
///   boolean, with `deny_unknown_fields`: no nested, polymorphic or
///   collection field to grow.
/// - Trailing bytes after the JSON value are refused (`end()`), and serde_json's
///   recursion limit applies.
///
/// Any parse error is `400 bad_request`, `invalid job request body: <error>`.
fn parse_job_request(body: &[u8]) -> Result<JobRequest, ApiError> {
    if body.is_empty() {
        return Ok(JobRequest::default());
    }
    if body.len() > crate::ui::MAX_REQUEST_BODY_BYTES {
        return Err(ApiError::job_request_too_large());
    }
    let invalid =
        |e: serde_json::Error| ApiError::bad_request(format!("invalid job request body: {e}"));
    let mut deserializer = serde_json::Deserializer::from_slice(body);
    let request = JobRequest::deserialize(&mut deserializer).map_err(invalid)?;
    deserializer.end().map_err(invalid)?;
    Ok(request)
}

/// Mint an opaque, collision-resistant job id for this sidecar.
fn new_job_id() -> String {
    use std::sync::atomic::{AtomicU64, Ordering};
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let seq = COUNTER.fetch_add(1, Ordering::Relaxed);
    let nanos = chrono::Utc::now().timestamp_nanos_opt().unwrap_or_default();
    let mut hasher = blake3::Hasher::new();
    hasher.update(&nanos.to_le_bytes());
    hasher.update(&seq.to_le_bytes());
    hasher.update(&std::process::id().to_le_bytes());
    format!("job_{}", &hasher.finalize().to_hex()[..24])
}

/// The persisted string form of a lifecycle state.
pub(crate) fn job_state_str(state: JobState) -> &'static str {
    match state {
        JobState::Queued => "queued",
        JobState::Running => "running",
        JobState::Succeeded => "succeeded",
        JobState::Failed => "failed",
        JobState::Cancelled => "cancelled",
    }
}

/// Strip resolved `${VAR}` values from a job's terminal outcome, before it is
/// cached or written (#1897).
///
/// A pure function on purpose. The alternative is scrubbing inside the spawn
/// path, and nothing in `cargo test -p rocky-cli --lib` can reach that: the
/// subprocess is `current_exe`, which is the test harness. Here the seam is
/// callable directly, so the behaviour is pinned by unit test rather than by
/// an end-to-end run nobody can drive.
///
/// Both API and scheduler completion use this outcome scrub. The whole-record
/// cache and durable write checks below also cover other fields.
///
/// `result` is the child's stdout verbatim — a whole `RunOutput` carrying
/// targets, model names and attempt trails. It is rewritten as text and
/// re-parsed; if the rewrite breaks the JSON (a registered value in a
/// non-string position), the payload is REPLACED rather than stored, because
/// an unparseable blob on disk is worse than a named absence.
pub(crate) fn scrub_job_outcome(
    result: Option<serde_json::Value>,
    error: Option<String>,
) -> (Option<serde_json::Value>, Option<String>, u32) {
    let scrub = |text: &str| {
        crate::secret_filter::redact_truncated_tail(&crate::secret_filter::redact(text))
    };

    let withheld =
        || serde_json::json!({ "redaction": "result_withheld_unparseable_after_redaction" });

    let result = result.map(|value| {
        // A registered value inside an object KEY cannot be rewritten safely.
        // Two distinct keys whose names both carry one collapse to the same
        // replacement, and re-parsing then keeps only one of them — a silently
        // truncated record that still looks complete. Withhold instead.
        if crate::secret_filter::any_key_carries_a_value(&value) {
            return withheld();
        }
        let Ok(text) = serde_json::to_string(&value) else {
            return serde_json::json!({ "redaction": "result_unserializable" });
        };
        match serde_json::from_str::<serde_json::Value>(&scrub(&text)) {
            Ok(scrubbed) => scrubbed,
            Err(_) => withheld(),
        }
    });
    let error = error.map(|text| scrub(&text));

    // THE FINAL CHECK, and its absence was a defect. Everything above is
    // replacement GENERATION, and #1920 established that no generator can be
    // trusted: a fallback marker can itself be a registered value, and two
    // overlapping replacements can concatenate into one. The response filter
    // ends with this check for exactly that reason; the durable path had no
    // equivalent, so a surviving value was stamped trusted and written to
    // disk (#1897).
    let survives = result
        .as_ref()
        .and_then(|v| serde_json::to_string(v).ok())
        .is_some_and(|t| crate::secret_filter::any_value_survives(&t))
        || error
            .as_deref()
            .is_some_and(crate::secret_filter::any_value_survives);
    if survives {
        // The fallback must not be the thing that leaked. Both the marker and
        // this message are fixed text an operator can register, and this is
        // the LAST step — nothing scans what it returns — so each is checked
        // and dropped entirely if it would carry a value. Storing nothing is
        // always available and cannot leak, which is what makes this
        // terminate (#1897).
        let safe = |v: &serde_json::Value| {
            serde_json::to_string(v)
                .ok()
                .is_some_and(|t| !crate::secret_filter::any_value_survives(&t))
        };

        // Prefer the descriptive marker. If its own text is registered, fall
        // back to one whose SERIALIZED form is shorter than the floor.
        //
        // The invariant is about the serialized bytes, not about tokens.
        // `any_value_survives` scans a string; token boundaries do not exist
        // at that layer, so a short-token marker can still contain a
        // registerable substring spanning them — the same concatenation
        // fallacy the comment above warns about. `{"h":1}` is SEVEN bytes, so
        // every substring of it is shorter than the eight-byte floor and the
        // registry cannot hold any of them. True by construction, not by odds.
        //
        // `SHORT_MARKER_IS_UNREGISTERABLE` in the tests pins the length, so
        // changing the marker or lowering the floor fails there rather than
        // silently making this claim false.
        let short = serde_json::json!({ "h": 1 });
        let marker = withheld();
        let result = Some(if safe(&marker) { marker } else { short });

        // Same rule for the note: `held` is four bytes raw and six quoted,
        // both under the floor.
        const NOTE: &str = "withheld: a resolved value survived redaction";
        let error = Some(if crate::secret_filter::any_value_survives(NOTE) {
            "held".to_string()
        } else {
            NOTE.to_string()
        });
        return (result, error, rocky_core::state::CURRENT_REDACTION_VERSION);
    }

    (result, error, rocky_core::state::CURRENT_REDACTION_VERSION)
}

pub(crate) fn job_status_from(job: PersistedJob) -> JobStatus {
    // A record written before the scrub existed may hold an unredacted result
    // or error, and nothing distinguishes a safe legacy string from one
    // carrying a resolved value. Lifecycle fields still answer — a poller
    // waiting for a terminal state is not left hanging — but the two payload
    // fields are withheld (#1897).
    let legacy = job.redaction_is_legacy();
    JobStatus {
        kind: JobKind::parse(&job.kind).unwrap_or(JobKind::Run),
        state: JobState::parse(&job.state).unwrap_or(JobState::Failed),
        job_id: job.job_id,
        submitted_at: job.submitted_at,
        started_at: job.started_at,
        finished_at: job.finished_at,
        from_scheduler: job.from_scheduler,
        actor: job.actor.map(JobActor::from),
        cancelled_by: job.cancelled_by.map(JobActor::from),
        error: if legacy { None } else { job.error },
        result: if legacy { None } else { job.result },
        terminates_delivered: None,
    }
}

/// [`job_status_from`], plus how many terminates this process delivered to
/// the job while it still runs it ([`JobStatus::terminates_delivered`]).
fn job_status_for(state: &ServerState, job: PersistedJob) -> JobStatus {
    let (terminates_delivered, cancelled_by) = if job.is_in_flight() {
        (
            state.job_cancels.terminates(&job.job_id),
            state.job_cancels.cancelled_by(&job.job_id),
        )
    } else {
        (None, None)
    };
    let status = job_status_from(job);
    JobStatus {
        terminates_delivered,
        // The record gets the name when the job settles; until then the live
        // cancel registration holds it.
        cancelled_by: status
            .cancelled_by
            .clone()
            .or_else(|| cancelled_by.map(JobActor::from)),
        ..status
    }
}

impl From<rocky_core::state::PersistedJobActor> for JobActor {
    fn from(actor: rocky_core::state::PersistedJobActor) -> Self {
        Self {
            name: actor.name,
            token_id: Some(actor.token_id).filter(|t| !t.is_empty()),
        }
    }
}

/// The checked caller of this request: `None` unless the server runs with a
/// token file.
///
/// With one, a request that carries no caller is refused. The auth middleware
/// attaches it to every request it lets through, so that means a route sits
/// outside the middleware, and it must not run as nobody.
struct RequestCaller(Option<Caller>);

impl FromRequestParts<Arc<ServerState>> for RequestCaller {
    type Rejection = ApiError;

    async fn from_request_parts(
        parts: &mut Parts,
        state: &Arc<ServerState>,
    ) -> Result<Self, Self::Rejection> {
        let caller = parts.extensions.get::<Caller>().cloned();
        match (&state.auth, caller) {
            (ServeAuth::Named(_), None) => Err(ApiError::new(
                StatusCode::UNAUTHORIZED,
                "unauthorized",
                "missing or invalid bearer token",
                Some("supply `Authorization: Bearer <token>`"),
            )),
            (ServeAuth::Named(_), Some(caller)) => Ok(Self(Some(caller))),
            (ServeAuth::Open | ServeAuth::Shared(_), _) => Ok(Self(None)),
        }
    }
}

/// Only a person's named token may approve (ADR-IDENTITY-WRITES, R2 and R11).
///
/// With no named token the server cannot say who approved, on loopback
/// included. An `agent`-class token is refused because an agent's approval
/// needs a proof that a token is not. Every other kind is open to both, an
/// agent's under agent rules ([`job_subprocess_command`]).
fn refuse_approval_without_a_person(
    kind: JobKind,
    caller: Option<&Caller>,
) -> Result<(), ApiError> {
    match kind {
        JobKind::Approve | JobKind::ProductApprove => {}
        JobKind::Run
        | JobKind::Plan
        | JobKind::Apply
        | JobKind::Test
        | JobKind::Ci
        | JobKind::Freeze
        | JobKind::Unfreeze
        | JobKind::Preview
        | JobKind::Promote
        | JobKind::Compact
        | JobKind::Diff
        | JobKind::LineageDiff => return Ok(()),
    }
    match caller.map(|caller| caller.class) {
        Some(PolicyPrincipal::Human) => Ok(()),
        Some(PolicyPrincipal::Agent) => Err(ApiError::new(
            StatusCode::FORBIDDEN,
            "agent_token_cannot_approve",
            "this token has class `agent`; only a person's token may approve",
            Some("ask a person to approve, with a token of class `human` or in a terminal"),
        )),
        None => Err(ApiError::new(
            StatusCode::FORBIDDEN,
            "approval_needs_named_token",
            "an approval over HTTP needs a named token, so that the record says who approved",
            Some(
                "start the server with `rocky serve --token-file` and use your own token, or \
                 approve in a terminal",
            ),
        )),
    }
}

/// Mark every persisted job stranded [in flight](rocky_core::state::PersistedJob::is_in_flight)
/// — `running` or `queued` — as `failed` with the error
/// `"interrupted by engine restart"`, returning how many records were
/// reconciled.
///
/// A record in any OTHER non-terminal state is left untouched; see the loop for
/// why that is both safe and necessary.
///
/// A job's terminal-state write lives in the background task of the process
/// that accepted the submission (see [`submit_job`]); when a sidecar dies
/// mid-job, nothing will ever finish the persisted record — even if the
/// orphaned subprocess completes, its outcome is never recorded — so an
/// embedder following the documented poll-until-terminal contract would poll
/// forever. [`serve`] runs this sweep **once, before the router serves**,
/// which is what makes it safe: a job submitted by the current process cannot
/// exist yet, so only records from a previous process are ever swept.
///
/// A missing state file is a no-op (nothing was ever persisted).
pub(crate) fn sweep_interrupted_jobs(state_path: &std::path::Path) -> anyhow::Result<usize> {
    if !state_path.exists() {
        return Ok(0);
    }
    let store = rocky_core::state::StateStore::open(state_path)?;
    let mut swept = 0;
    for job in store.list_jobs()? {
        // IN FLIGHT, not "not terminal". The two are deliberately not
        // complements: an unrecognized `state` is neither. Sweeping those was a
        // DOWNGRADE DATA-LOSS path — `state` is a plain string precisely so a
        // newer sidecar can add a state, so a newer binary's terminal record in
        // a state this one does not know, carrying a real result, reads as
        // non-terminal here and the clear below would delete that result.
        // (`"cancelled"` was that case before this binary learned it.) That contradicts
        // the preservation contract on `MIN_TRUSTED_REDACTION_VERSION`.
        //
        // Skipping them costs nothing ON THE HTTP SURFACE: `job_status_from`
        // renders `JobState::parse(&job.state).unwrap_or(JobState::Failed)`,
        // the only parse site in the workspace, and every route renders
        // through it. So an unrecognized state ALREADY reads as terminal
        // `failed` to a polling embedder whether or not this sweep runs.
        //
        // NOT "nothing observable anywhere", which is a claim this cannot
        // support: `StateStore::{get_job,list_jobs}` and `JobRegistry::get`
        // return the raw record, so an in-process Rust consumer sees the
        // stored string itself. That is the intended outcome. The state
        // belongs to the version that wrote it, and leaving it verbatim is
        // the only answer this version can give honestly.
        if !job.is_in_flight() {
            continue;
        }
        // Through the scrub, and RE-STAMPED. This is a terminal writer: it
        // mutates `error` and persists, so without the scrub it wrote an
        // unchecked string while inheriting the record's existing trusted
        // stamp — a durable record claiming current redaction while holding a
        // registered value. The message is a fixed literal, but an operator
        // can register any string, including this one (#1897).
        //
        // The inherited `result` goes too, and the reason is stronger than
        // "a previous process wrote it":
        //
        // **AT THIS POINT IN STARTUP THE VERIFIER IS NOT TRUSTWORTHY.** The
        // registry is populated by `substitute_env_vars_inner`, which runs
        // only on a config LOAD. `build_serve_state` does not load — it
        // derives paths — so in plain `rocky serve` this sweep is the first
        // thing after the bind check and the registry may be EMPTY, or
        // partially filled by the watcher's initial compile, which is a race
        // rather than an ordering. Scheduler mode is NOT reliably better:
        // `resolved_poll_interval` returns without loading config when an
        // explicit interval is supplied (`serve.rs`), so that path can reach
        // here with an empty registry too.
        //
        // `any_value_survives` against an empty registry answers "nothing
        // survived" and would stamp the record current — a false assertion
        // produced by the check meant to prevent one.
        //
        // **WHAT THE STAMP SPEAKS FOR IS `result` AND `error`** — that is the
        // pair `job_status_from` withholds on a legacy record, and the pair
        // this sweep replaces with process-local values. It does NOT speak for
        // `actor` and `cancelled_by`, which are inherited here: names from the
        // token file, served unconditionally and redacted on the wire by the
        // response filter.
        //
        // The literal below is EXPLICIT on every field rather than
        // `..job`/`let mut done = job`, so adding a field to `PersistedJob`
        // stops compiling here instead of being inherited silently.
        let (_, error, version) =
            scrub_job_outcome(None, Some("interrupted by engine restart".to_string()));
        let done = rocky_core::state::PersistedJob {
            state: job_state_str(JobState::Failed).to_string(),
            finished_at: Some(chrono::Utc::now().to_rfc3339()),
            result: None,
            error,
            redaction_version: Some(version),
            job_id: job.job_id,
            kind: job.kind,
            submitted_at: job.submitted_at,
            started_at: job.started_at,
            from_scheduler: job.from_scheduler,
            // Names from the token file, checked when the job was submitted.
            actor: job.actor,
            cancelled_by: job.cancelled_by,
        };
        // The sweep writes directly rather than through `persist_job`, so it
        // needs the same sink check.
        store.record_job(&sanitize_for_storage(done))?;
        swept += 1;
    }
    Ok(swept)
}

/// Persist a job record (brief open-write-close on the blocking pool).
///
/// Remote `[state]` integrity (S1, #1089): unlike the governance ledgers
/// (`policy_decisions`, `tombstones`) — whose non-run write seams bracket
/// themselves with a download-before / upload-after remote sync — the `jobs`
/// table is deliberately **not** synced here. `serve` is long-running, so a
/// per-job remote round-trip would be impractical, and a job launched on one
/// pod is meaningless to another. `jobs` is therefore listed in
/// [`rocky_core::state::LOCAL_ONLY_TABLE_NAMES`], which keeps it node-local on
/// BOTH sync legs: the end-of-run/periodic upload strips it from the remote
/// snapshot, and the run-start download (`state_sync::download_state`)
/// explicitly PRESERVES the local-only tables across the wholesale file replace
/// — snapshotting them before the download and splicing them back afterward.
/// So this write stays node-local and is not reverted by another pod's
/// run-download. (Merely being stripped on upload would NOT be enough on its
/// own: without the download-side preservation, a run-download's wholesale file
/// replace would still wipe the local `jobs` rows.)
/// Check the record that is actually about to be WRITTEN, and withhold its
/// payload if a registered value survives in it.
///
/// **The layer is the point.** `scrub_job_outcome` checks the `result` and
/// `error` FIELDS; what reaches disk is the SERIALIZED RECORD, produced later
/// by `serde_json::to_vec` inside `record_job`. Three things slip through that
/// gap, and the first two were reported against the field-level check:
///
/// ```text
/// escaping     register `ABCDEFGH\"`; return the raw error `ABCDEFGH"`.
///              The raw scan misses it; serializing the record escapes the
///              quote and writes exactly the registered bytes.
///
/// other fields `actor` is text from the token file, which the field scrub
///              never scans. Nor is any field added to this struct in future.
///
/// field seams  a value can span two fields — `null,"result":null` sits
///              across the `error` value and the `result` key that follows
///              it. No single field contains it; the record does.
/// ```
///
/// Checking the serialized record catches those three ways a value from the
/// token file or the job can survive the field scrub.
///
/// **Withholding replaces the record, it does not patch it.** Blanking
/// `result` and `error` would not help when the survivor is in `actor`, so
/// the fields that are kept are named explicitly and everything else is
/// dropped. That is also why this is a full literal rather than `..job`: a
/// field added to `PersistedJob` stops compiling here instead of being
/// forwarded into a record this function claims to have cleaned.
///
/// **Why it terminates.** The withheld record can itself contain a registered
/// value, including the generated `redaction_version` key or a fixed state.
/// It is not re-scanned: every retained field is generated by this process
/// (`new_job_id`, fixed kind and state, timestamps, and fixed replacements).
/// The guarantee is that token-file and job-derived fields are dropped
/// when the serialized record matches, not that no registered value survives
/// in generated fields. Both the cache and durable writers use this scrub.
pub(crate) fn sanitize_for_storage(job: PersistedJob) -> PersistedJob {
    let Ok(serialized) = serde_json::to_string(&job) else {
        // Unserializable here means `record_job` would fail too; leave it for
        // that to report rather than silently altering the record.
        return job;
    };
    if !crate::secret_filter::any_value_survives(&serialized) {
        return job;
    }
    // A legacy record stays legacy: the rewrite does not make it trusted, so
    // `job_status_from` still withholds its payload rather than serving the
    // `held` markers below (#1919).
    let redaction_version = if job.redaction_is_legacy() {
        job.redaction_version
    } else {
        Some(rocky_core::state::CURRENT_REDACTION_VERSION)
    };

    PersistedJob {
        // Kept: generated by this process, never by a caller.
        job_id: job.job_id,
        kind: job.kind,
        state: job.state,
        submitted_at: job.submitted_at,
        started_at: job.started_at,
        finished_at: job.finished_at,
        from_scheduler: job.from_scheduler,
        // Dropped: they are text from a file, not generated here, and a
        // record that names nobody is better than one that holds a secret.
        actor: None,
        cancelled_by: None,
        // The same fallbacks `scrub_job_outcome` uses, and safe for the same
        // reason: `{"h":1}` serializes to seven bytes, below the eight-byte
        // floor, so it has no substring the registry could hold.
        error: Some("held".to_string()),
        result: Some(serde_json::json!({ "h": 1 })),
        redaction_version,
    }
}

/// The only CLI entry point for writing a job to the live cache. Sanitize the
/// full record here so a new producer cannot omit the check at its call site.
pub(crate) async fn cache_job(state: &ServerState, job: PersistedJob) {
    state.jobs.upsert(sanitize_for_storage(job)).await;
}

/// Persist a job after the same whole-record check used by [`cache_job`].
pub(crate) async fn persist_job(
    state: &ServerState,
    state_path: std::path::PathBuf,
    job: PersistedJob,
) -> anyhow::Result<()> {
    // The write takes its turn at the process's store gate like every other
    // open in this process; see `store_read`.
    let permit = Arc::clone(&state.store_access).acquire_owned().await?;
    tokio::task::spawn_blocking(move || -> anyhow::Result<()> {
        let _held = permit;
        let store = rocky_core::state::StateStore::open(&state_path)?;
        // Checked HERE, on the record about to be serialized, not on the
        // fields that composed it.
        store.record_job(&sanitize_for_storage(job))?;
        Ok(())
    })
    .await?
}

/// `POST /api/v1/jobs/run` — submit a run job (mutating; takes the permit).
async fn submit_run(
    State(state): State<Arc<ServerState>>,
    RequestCaller(caller): RequestCaller,
    body: Bytes,
) -> Result<Response, ApiError> {
    submit_job(JobKind::Run, state, caller.as_ref(), &body).await
}

/// `POST /api/v1/jobs/plan` — submit a plan job (non-mutating; no permit).
async fn submit_plan(
    State(state): State<Arc<ServerState>>,
    RequestCaller(caller): RequestCaller,
    body: Bytes,
) -> Result<Response, ApiError> {
    submit_job(JobKind::Plan, state, caller.as_ref(), &body).await
}

/// `POST /api/v1/jobs/apply` — submit an apply job (mutating; takes the permit).
async fn submit_apply(
    State(state): State<Arc<ServerState>>,
    RequestCaller(caller): RequestCaller,
    body: Bytes,
) -> Result<Response, ApiError> {
    submit_job(JobKind::Apply, state, caller.as_ref(), &body).await
}

/// `POST /api/v1/jobs/approve` — approve a plan: `rocky review <plan_id>
/// --approve` as a job (takes the permit). Body `{"plan_id": "<64 hex>"}`.
///
/// The child runs with `ROCKY_SESSION_SOURCE=http_api`, so the marker records
/// `ApproverSource::HttpApi` and the server's git identity, and the child
/// refuses (`approver_identity_unresolved`) when that identity cannot be read.
async fn submit_approve(
    State(state): State<Arc<ServerState>>,
    RequestCaller(caller): RequestCaller,
    body: Bytes,
) -> Result<Response, ApiError> {
    submit_job(JobKind::Approve, state, caller.as_ref(), &body).await
}

/// `POST /api/v1/jobs/test` — submit a test job: `rocky test` in local
/// DuckDB (non-mutating; no permit). Body `{"model": "<name>"}` is optional.
async fn submit_test(
    State(state): State<Arc<ServerState>>,
    RequestCaller(caller): RequestCaller,
    body: Bytes,
) -> Result<Response, ApiError> {
    submit_job(JobKind::Test, state, caller.as_ref(), &body).await
}

/// `POST /api/v1/jobs/ci` — submit a ci job: `rocky ci`, compile + test with
/// no warehouse credentials (non-mutating; no permit). The body is ignored.
async fn submit_ci(
    State(state): State<Arc<ServerState>>,
    RequestCaller(caller): RequestCaller,
    body: Bytes,
) -> Result<Response, ApiError> {
    submit_job(JobKind::Ci, state, caller.as_ref(), &body).await
}

/// `POST /api/v1/jobs/freeze` — submit a freeze job: `rocky policy freeze`,
/// the kill switch (mutating; takes the permit). Body
/// `{"principal": "agent"|"human", "scope": "<selector>", "reason": "<text>"}`,
/// every field optional: no principal freezes both, no scope freezes every model.
async fn submit_freeze(
    State(state): State<Arc<ServerState>>,
    RequestCaller(caller): RequestCaller,
    body: Bytes,
) -> Result<Response, ApiError> {
    submit_job(JobKind::Freeze, state, caller.as_ref(), &body).await
}

/// `POST /api/v1/jobs/unfreeze` — submit an unfreeze job: `rocky policy
/// unfreeze` (mutating; takes the permit). Same body as freeze; the principal
/// and scope must match the freeze being lifted.
async fn submit_unfreeze(
    State(state): State<Arc<ServerState>>,
    RequestCaller(caller): RequestCaller,
    body: Bytes,
) -> Result<Response, ApiError> {
    submit_job(JobKind::Unfreeze, state, caller.as_ref(), &body).await
}

/// `POST /api/v1/jobs/preview` — submit a preview job: `rocky preview create`
/// (mutating; takes the permit). Registers a branch in the state store and
/// copies the unchanged models from their production schema into the warehouse
/// schema `branch__<name>`. Body `{"name": "<branch>", "base": "<git ref>"}`,
/// both optional.
async fn submit_preview(
    State(state): State<Arc<ServerState>>,
    RequestCaller(caller): RequestCaller,
    body: Bytes,
) -> Result<Response, ApiError> {
    submit_job(JobKind::Preview, state, caller.as_ref(), &body).await
}

/// `POST /api/v1/jobs/promote` — plan a branch promote: `rocky plan promote
/// <branch>` (non-mutating; no permit). Runs the branch's approval and
/// breaking-change gates and writes a promote plan; it replaces no production
/// table. Body `{"name": "<branch>", "base": "<git ref>", "pipeline": "<name>"}`;
/// `name` is required. Refused `409 branch_approval_not_required` unless
/// `[branch.approval] required = true`. Applying the plan is a separate
/// `POST /api/v1/jobs/apply`, behind the same check.
async fn submit_promote(
    State(state): State<Arc<ServerState>>,
    RequestCaller(caller): RequestCaller,
    body: Bytes,
) -> Result<Response, ApiError> {
    submit_job(JobKind::Promote, state, caller.as_ref(), &body).await
}

/// `POST /api/v1/jobs/product_approve` — approve a product's working spec:
/// `rocky product approve <name>` (mutating; takes the permit). Body
/// `{"name": "<product>"}`; `name` is required. The child runs with
/// `ROCKY_SESSION_SOURCE=http_api`, so the approval records
/// `"<server git email> (http_api)"` and the child refuses
/// (`approver_identity_unresolved`) when that identity cannot be read. The
/// approval covers the spec as it is on disk when the job runs.
async fn submit_product_approve(
    State(state): State<Arc<ServerState>>,
    RequestCaller(caller): RequestCaller,
    body: Bytes,
) -> Result<Response, ApiError> {
    submit_job(JobKind::ProductApprove, state, caller.as_ref(), &body).await
}

/// `POST /api/v1/jobs/compact` — plan a compaction: `rocky compact <table>` or
/// `rocky compact --catalog <name>` (non-mutating; no permit). Writes a plan
/// and runs no statement. Body `{"table": "<catalog.schema.table>"}` or
/// `{"catalog": "<name>"}`, exactly one. Applying the plan is a separate
/// `POST /api/v1/jobs/apply` with the returned `plan_id`.
async fn submit_compact(
    State(state): State<Arc<ServerState>>,
    RequestCaller(caller): RequestCaller,
    body: Bytes,
) -> Result<Response, ApiError> {
    submit_job(JobKind::Compact, state, caller.as_ref(), &body).await
}

/// `POST /api/v1/jobs/diff` — the structural model diff: `rocky ci-diff`
/// (read-only; no mutation permit). Body `{"base": "<git ref>",
/// "semantic": <bool>}`, both optional: `base` defaults to `main` and
/// `semantic` to `false`. Any other field is `400 bad_request`. It diffs the
/// `HEAD` commit; uncommitted edits are not compared. The result is the command's `CiDiffOutput`. At most one diff
/// runs at a time: a second submission is refused `409 mutation_in_progress`
/// with the running job's id. The job writes nothing itself, except its job
/// record (in the server's state store). It reads the seed from `HEAD`, and its
/// git commands never take the index lock or fetch from a partial clone's
/// remote (a missing object fails the job and names the partial clone).
async fn submit_diff(
    State(state): State<Arc<ServerState>>,
    RequestCaller(caller): RequestCaller,
    body: Bytes,
) -> Result<Response, ApiError> {
    submit_job(JobKind::Diff, state, caller.as_ref(), &body).await
}

/// `POST /api/v1/jobs/lineage_diff` — the model diff with its downstream
/// impact: `rocky lineage-diff` (read-only; no mutation permit). It takes the
/// same body as `diff` except `semantic`: `{"base": "<git ref>"}`, optional,
/// default `main`. Any other field is `400 bad_request`. It compares the
/// merge base of `base` and `HEAD` with the `HEAD` commit; uncommitted edits
/// are not compared. The result is the command's `LineageDiffOutput`: each
/// changed column's downstream consumers on `HEAD`, `consumer_impact` for a
/// removed column, and both refs (`base_ref`, `head_ref`, `base_commit`). It
/// shares the diff's single-flight slot: while a `diff` or a `lineage_diff`
/// runs, a second submission of either is refused `409 mutation_in_progress`
/// with the running job's id. Seed, git and trace rules are those of `diff`.
async fn submit_lineage_diff(
    State(state): State<Arc<ServerState>>,
    RequestCaller(caller): RequestCaller,
    body: Bytes,
) -> Result<Response, ApiError> {
    submit_job(JobKind::LineageDiff, state, caller.as_ref(), &body).await
}

/// `GET /api/v1/branches` — canonical [`BranchListOutput`].
///
/// The same bytes as `rocky branch list --output json` against the state
/// store the server resolved. Read-only.
async fn list_branches(
    State(state): State<Arc<ServerState>>,
) -> Result<PrettyJson<BranchListOutput>, ApiError> {
    let state_path = state_path_for(&state);
    let output = store_read(&state, move || {
        crate::commands::compute_branch_list(&state_path)
    })
    .await?
    .map_err(|e| map_state_err(e, &state))?;
    Ok(PrettyJson(output))
}

/// Shared submission path for all job kinds.
///
/// Returns `202 {job_id}` after (1) taking the mutation permit for `run`/`apply`
/// — a second attempt while one is held is a `409 mutation_in_progress` — and
/// (2) persisting the `running` record **before** spawning the subprocess, so a
/// crash immediately after submission still reports honest status on restart.
/// The actual `rocky <kind>` runs as a subprocess in a background task so the
/// server never holds a long-lived write handle.
async fn submit_job(
    kind: JobKind,
    state: Arc<ServerState>,
    caller: Option<&Caller>,
    body: &Bytes,
) -> Result<Response, ApiError> {
    refuse_approval_without_a_person(kind, caller)?;
    let request = parse_job_request(body)?;
    validate_job_plan_id(kind, &request)?;
    validate_freeze_fields(kind, &request)?;
    validate_preview_fields(kind, &request)?;
    validate_apply_digest(kind, &request)?;
    validate_promote_fields(kind, &request)?;
    validate_product_approve_fields(kind, &request)?;
    validate_compact_fields(kind, &request)?;
    validate_diff_fields(kind, &request)?;
    // Project-state gates that need a read of the config or the plan: they run
    // before the permit, so a refused job never holds it.
    gate_job_against_project(kind, &state, &request).await?;
    let job_id = new_job_id();

    // Layer 1: the app-level single-mutating-job guard. `plan` never takes it.
    // A second `run`/`apply` while one is held returns the holder's id as a
    // `409 mutation_in_progress` rather than colliding on the redb flock.
    // `diff` and `lineage_diff` are read-only but single-flight: they share
    // their own slot, never the mutation permit, so they cannot block a run.
    let permit = if kind.is_diff() {
        match state.diff_permit.try_acquire(&job_id) {
            Ok(guard) => Some(guard),
            Err(running_job_id) => return Err(ApiError::diff_in_progress(&running_job_id)),
        }
    } else if kind.mutates() {
        match state.mutation_permit.try_acquire(&job_id) {
            Ok(guard) => Some(guard),
            Err(running_job_id) => return Err(ApiError::mutation_in_progress(&running_job_id)),
        }
    } else {
        None
    };

    let now = chrono::Utc::now().to_rfc3339();
    let record = PersistedJob {
        job_id: job_id.clone(),
        kind: kind.verb().to_string(),
        state: job_state_str(JobState::Running).to_string(),
        submitted_at: now.clone(),
        started_at: Some(now),
        finished_at: None,
        from_scheduler: false,
        actor: caller.map(Caller::job_actor),
        cancelled_by: None,
        error: None,
        result: None,
        // Stamped at creation; the terminal write re-stamps after scrubbing.
        redaction_version: Some(rocky_core::state::CURRENT_REDACTION_VERSION),
    };

    let state_path = state_path_for(&state);
    let config_path = state.config_path.clone();
    let dirs = JobProjectDirs::of(&state);
    let job_caller = caller.cloned();

    // Register + persist the `running` record BEFORE spawning the subprocess and
    // BEFORE returning 202, so a crash immediately after submission still reports
    // honest status on restart (the durability done-criterion). Persistence is
    // best-effort under lock contention — the in-memory registry is authoritative
    // for the live session, and embedders reconcile via /runs.
    //
    // Order matters for cancellation, not just durability. Axum drops this future
    // if the client disconnects, so every `.await` here is a point the handler can
    // simply stop at. The job cache never evicts an in-flight record, so caching
    // `running` before an await that might not return would strand a slot for the
    // life of the process — and a client that disconnects mid-submission in a loop
    // would rebuild the unbounded growth the cache bound exists to stop. Persisting
    // first and caching last leaves no await between the cache write and the spawn
    // below, so the record is cached only once its terminal owner is guaranteed:
    // either both happen or neither does. (A durable record briefly visible with no
    // cache entry is fine — a concurrent read serves it and declines to cache it,
    // exactly as it would for any in-flight record it did not launch.)
    if let Err(e) = persist_job(&state, state_path.clone(), record.clone()).await {
        tracing::warn!(error = %e, job_id = %job_id,
            "could not persist initial job record; in-memory only until it settles");
    }

    // Background task: run the subprocess, then record the terminal state. The
    // permit is moved in and released when the task ends. Nothing between the
    // cache write and `tokio::spawn` may await.
    //
    // The cancel registration rides with the task too. It is dropped only
    // after `finish_job`, so a cancel that lands while the terminal record is
    // being written is answered `409 job_not_running`, not a `202` for a
    // child that is already gone.
    let (cancel_guard, cancel_rx) = state.job_cancels.register(&job_id);
    let recorder = state.job_cancels.recorder(&job_id);
    cache_job(&state, record.clone()).await;
    let task_state = state.clone();
    tokio::spawn(async move {
        let (final_state, result, error) = execute_job_subprocess(
            kind,
            config_path,
            dirs,
            state_path.clone(),
            request,
            job_caller,
            cancel_rx,
            recorder,
        )
        .await;

        // The registration is still held, so this reads every cancel the
        // child could have been sent.
        let record = PersistedJob {
            cancelled_by: task_state.job_cancels.cancelled_by(&record.job_id),
            ..record
        };

        finish_job(
            task_state,
            state_path,
            record,
            final_state,
            result,
            error,
            permit,
        )
        .await;
        drop(cancel_guard);
    });

    Ok((
        StatusCode::ACCEPTED,
        PrettyJson(serde_json::json!({ "job_id": job_id })),
    )
        .into_response())
}

/// `apply` and `approve` name a plan; refuse any `plan_id` that is not a plan
/// digest before the permit is taken or an argv is built. `run` and `plan`
/// ignore the field, as before.
fn validate_job_plan_id(kind: JobKind, request: &JobRequest) -> Result<(), ApiError> {
    match kind {
        JobKind::Run
        | JobKind::Plan
        | JobKind::Test
        | JobKind::Ci
        | JobKind::Freeze
        | JobKind::Unfreeze
        | JobKind::Preview
        | JobKind::Promote
        | JobKind::ProductApprove
        | JobKind::Compact
        | JobKind::Diff
        | JobKind::LineageDiff => Ok(()),
        JobKind::Apply | JobKind::Approve => match request.plan_id.as_deref() {
            Some(plan_id) if is_plan_id(plan_id) => Ok(()),
            Some(_) | None => Err(ApiError::invalid_plan_id(kind)),
        },
    }
}

/// The most characters a freeze `scope` or `reason` may carry.
const FREEZE_SCOPE_MAX_CHARS: usize = 200;
const FREEZE_REASON_MAX_CHARS: usize = 500;

/// Refuse a `freeze` or `unfreeze` body the CLI would not take, before the
/// permit is taken or an argv is built. The fields become argv entries, so
/// each is checked against what its flag accepts: a principal is `agent` or
/// `human`, a scope is a selector `rocky policy` recognises (no surrounding
/// space, so an unfreeze can name it again exactly), and a reason is plain text
/// that does not start with `-`, which the CLI would read as a flag. Other
/// kinds ignore these fields.
fn validate_freeze_fields(kind: JobKind, request: &JobRequest) -> Result<(), ApiError> {
    if !matches!(kind, JobKind::Freeze | JobKind::Unfreeze) {
        return Ok(());
    }
    if let Some(principal) = request.principal.as_deref()
        && !matches!(principal, "agent" | "human")
    {
        return Err(ApiError::bad_request(
            "invalid principal: expected \"agent\" or \"human\", or omit it for both",
        ));
    }
    if let Some(scope) = request.scope.as_deref() {
        if scope.is_empty() || scope != scope.trim() || scope.chars().any(char::is_control) {
            return Err(ApiError::bad_request(
                "invalid scope: it must not be empty, padded with spaces or hold control characters",
            ));
        }
        if scope.chars().count() > FREEZE_SCOPE_MAX_CHARS {
            return Err(ApiError::bad_request(format!(
                "invalid scope: at most {FREEZE_SCOPE_MAX_CHARS} characters"
            )));
        }
        if rocky_core::policy::validate_scope_selector(scope).is_err() {
            return Err(ApiError::bad_request(
                "invalid scope: use 'any', 'layer=<n>', 'model=<glob>', 'classification=<v>', or 'tag=<key>[=<value>]'",
            ));
        }
    }
    if let Some(reason) = request.reason.as_deref() {
        if reason.trim().is_empty()
            || reason.starts_with('-')
            || reason.chars().any(char::is_control)
        {
            return Err(ApiError::bad_request(
                "invalid reason: it must be plain text that does not start with '-'",
            ));
        }
        if reason.chars().count() > FREEZE_REASON_MAX_CHARS {
            return Err(ApiError::bad_request(format!(
                "invalid reason: at most {FREEZE_REASON_MAX_CHARS} characters"
            )));
        }
    }
    Ok(())
}

/// The most characters a preview `base` may carry.
const PREVIEW_BASE_MAX_CHARS: usize = 200;

/// Refuse a `preview` body the CLI would not take, before the permit is taken
/// or an argv is built. `name` becomes part of a warehouse schema name
/// (`branch__<name>`), so it is held to the CLI's own alphabet: `[A-Za-z0-9_]`,
/// 1 to 64 characters. `base` is passed to `git` as a revision, so it must be
/// plain text that does not start with `-`, which git would read as an option.
/// Other kinds ignore these fields.
fn validate_preview_fields(kind: JobKind, request: &JobRequest) -> Result<(), ApiError> {
    if kind != JobKind::Preview {
        return Ok(());
    }
    if let Some(name) = request.name.as_deref()
        && (name.is_empty()
            || name.len() > 64
            || !name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_'))
    {
        return Err(ApiError::bad_request(
            "invalid name: use 1 to 64 letters, digits or underscores (for example pr_preview_x), or omit it",
        ));
    }
    validate_base_field(request)
}

/// Refuse a `base` that is not a plain git ref (see [`validate_preview_fields`]).
fn validate_base_field(request: &JobRequest) -> Result<(), ApiError> {
    if let Some(base) = request.base.as_deref() {
        if base.is_empty()
            || base.starts_with('-')
            || base.chars().any(|c| c.is_control() || c.is_whitespace())
        {
            return Err(ApiError::bad_request(
                "invalid base: it must be a git ref with no spaces or control characters, and must not start with '-'",
            ));
        }
        if base.chars().count() > PREVIEW_BASE_MAX_CHARS {
            return Err(ApiError::bad_request(format!(
                "invalid base: at most {PREVIEW_BASE_MAX_CHARS} characters"
            )));
        }
    }
    Ok(())
}

/// Refuse a `diff` or `lineage_diff` body the CLI would not take, before the
/// permit is taken or an argv is built. `base` is passed to `git` as a
/// revision, so it is held to the same rule as the `preview` and `promote`
/// base. `semantic` is a `diff` field only: `rocky lineage-diff` has no
/// `--semantic`. Other kinds ignore the diff fields.
fn validate_diff_fields(kind: JobKind, request: &JobRequest) -> Result<(), ApiError> {
    if !kind.is_diff() {
        return Ok(());
    }
    // Destructured without `..`, so a field added to `JobRequest` cannot pass
    // here until someone decides whether the diff takes it.
    let JobRequest {
        filter,
        pipeline,
        model,
        plan_id,
        expect_spec_digest,
        principal,
        scope,
        reason,
        name,
        table,
        catalog,
        base: _,
        semantic,
    } = request;
    let takes = if kind == JobKind::Diff {
        "a diff job does not take `{field}`: it takes only `base` and `semantic`"
    } else {
        "a lineage_diff job does not take `{field}`: it takes only `base`"
    };
    let semantic_refused = kind == JobKind::LineageDiff && semantic.is_some();
    for (field, given) in [
        ("filter", filter.is_some()),
        ("pipeline", pipeline.is_some()),
        ("model", model.is_some()),
        ("plan_id", plan_id.is_some()),
        ("expect_spec_digest", expect_spec_digest.is_some()),
        ("principal", principal.is_some()),
        ("scope", scope.is_some()),
        ("reason", reason.is_some()),
        ("name", name.is_some()),
        ("table", table.is_some()),
        ("catalog", catalog.is_some()),
        ("semantic", semantic_refused),
    ] {
        if given {
            return Err(ApiError::bad_request(takes.replace("{field}", field)));
        }
    }
    validate_base_field(request)
}

/// The most characters a compact `table` or `catalog` may carry.
const COMPACT_TARGET_MAX_CHARS: usize = 300;

/// Refuse a `compact` body the CLI would not plan, before the argv. Exactly
/// one of `table` and `catalog` is given. A `table` is `catalog.schema.table`:
/// three parts, each a SQL identifier (`[A-Za-z0-9_]+`, the rule the SQL
/// generator applies to every part). A `catalog` is one such identifier. Both
/// become argv entries, so neither can start with `-`; the identifier rule
/// already rules that out. Other kinds ignore these fields.
fn validate_compact_fields(kind: JobKind, request: &JobRequest) -> Result<(), ApiError> {
    if kind != JobKind::Compact {
        return Ok(());
    }
    let ident = |part: &str| {
        !part.is_empty() && part.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
    };
    match (request.table.as_deref(), request.catalog.as_deref()) {
        (Some(table), None) => {
            let parts: Vec<&str> = table.split('.').collect();
            if table.chars().count() > COMPACT_TARGET_MAX_CHARS
                || parts.len() != 3
                || !parts.iter().all(|part| ident(part))
            {
                return Err(ApiError::bad_request(
                    "invalid table: use the full name catalog.schema.table, each part letters, digits or '_'",
                ));
            }
            Ok(())
        }
        (None, Some(catalog)) => {
            if catalog.chars().count() > COMPACT_TARGET_MAX_CHARS || !ident(catalog) {
                return Err(ApiError::bad_request(
                    "invalid catalog: use a catalog name of letters, digits or '_'",
                ));
            }
            Ok(())
        }
        _ => Err(ApiError::bad_request(
            "a compact job needs exactly one of `table` (catalog.schema.table) or `catalog`",
        )),
    }
}

/// Refuse a `product_approve` body without a product name the CLI would take,
/// before the permit and the argv. The name must be a bare identifier, the
/// spec parser's own rule (an ASCII letter or `_`, then letters, digits or
/// `_`), so it cannot read as a flag or climb out of `products/`. Other kinds
/// ignore the field.
fn validate_product_approve_fields(kind: JobKind, request: &JobRequest) -> Result<(), ApiError> {
    if kind != JobKind::ProductApprove {
        return Ok(());
    }
    match request.name.as_deref() {
        Some(name) if is_bare_product_name(name) => Ok(()),
        _ => Err(ApiError::bad_request(
            "invalid name: a product_approve job needs the product name, an ASCII letter or '_' then letters, digits or '_'",
        )),
    }
}

/// The most characters a promote branch `name` or `pipeline` may carry.
const PROMOTE_NAME_MAX_CHARS: usize = 64;

/// Refuse a `promote` body the CLI would not take, before the permit and the
/// argv. `name` is required and is a branch name. A branch created before the
/// strict creation rule may hold `-` or `.`, so the shape here is the wider
/// `[A-Za-z0-9_.-]`, never starting with `-` (clap would read it as a flag);
/// the child checks that the branch exists. `base` is a git ref and `pipeline`
/// a pipeline name, each held to the same one-word shape. Other kinds ignore
/// these fields.
fn validate_promote_fields(kind: JobKind, request: &JobRequest) -> Result<(), ApiError> {
    if kind != JobKind::Promote {
        return Ok(());
    }
    let word = |value: &str| {
        !value.is_empty()
            && value.chars().count() <= PROMOTE_NAME_MAX_CHARS
            && !value.starts_with('-')
            && value
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '.' | '-'))
    };
    match request.name.as_deref() {
        Some(name) if word(name) => {}
        _ => {
            return Err(ApiError::bad_request(
                "invalid name: a promote job needs the branch name, 1 to 64 letters, digits, '_', '.' or '-', not starting with '-'",
            ));
        }
    }
    if let Some(pipeline) = request.pipeline.as_deref()
        && !word(pipeline)
    {
        return Err(ApiError::bad_request(
            "invalid pipeline: use 1 to 64 letters, digits, '_', '.' or '-', not starting with '-', or omit it",
        ));
    }
    if let Some(base) = request.base.as_deref() {
        if base.is_empty()
            || base.starts_with('-')
            || base.chars().any(|c| c.is_control() || c.is_whitespace())
        {
            return Err(ApiError::bad_request(
                "invalid base: it must be a git ref with no spaces or control characters, and must not start with '-'",
            ));
        }
        if base.chars().count() > PREVIEW_BASE_MAX_CHARS {
            return Err(ApiError::bad_request(format!(
                "invalid base: at most {PREVIEW_BASE_MAX_CHARS} characters"
            )));
        }
    }
    Ok(())
}

impl ApiError {
    /// `409` — a branch promote was asked for, but the bound config does not
    /// require a branch approval. Production tables are replaced only behind a
    /// signed sign-off, and `[branch.approval] required = true` is what makes
    /// the engine ask for one.
    fn branch_approval_not_required() -> Self {
        Self::new(
            StatusCode::CONFLICT,
            "branch_approval_not_required",
            "a branch promote from the HTTP API needs `[branch.approval] required = true` in rocky.toml",
            Some(
                "set `required = true` under `[branch.approval]`, approve the branch with \
                 `rocky branch approve <branch>` in a terminal, or promote in a terminal",
            ),
        )
    }

    /// `409` — the promote plan was not built behind an approval.
    fn promote_plan_not_approved(reason: &str) -> Self {
        Self::new(
            StatusCode::CONFLICT,
            "promote_plan_not_approved",
            format!("this promote plan was not built behind the branch approval gate: {reason}"),
            Some(
                "approve the branch with `rocky branch approve <branch>`, then plan the promote \
                 again; or apply the plan in a terminal with `rocky apply <plan-id>`",
            ),
        )
    }

    /// `409` — an archive plan was submitted to the HTTP API. Archive runs a
    /// `DELETE` and then a `VACUUM` with no retention window, which cannot be
    /// undone, so it is applied in a terminal only.
    fn archive_apply_terminal_only() -> Self {
        Self::new(
            StatusCode::CONFLICT,
            "archive_apply_terminal_only",
            "an archive plan cannot be applied over the HTTP API: it deletes rows and vacuums with no retention window",
            Some("apply it in a terminal with `rocky apply <plan-id>`"),
        )
    }

    /// `500` — the config or the plan could not be read for a gate.
    fn project_read_failed(what: &str, error: &str) -> Self {
        Self::new(
            StatusCode::INTERNAL_SERVER_ERROR,
            "project_read_failed",
            format!("could not read {what} to check this job: {error}"),
            Some("fix rocky.toml, then resubmit"),
        )
    }
}

/// What the gate on an `apply` learns from the plan and the config.
#[derive(Debug, PartialEq, Eq)]
enum ApplyGateVerdict {
    Allowed,
    ArchivePlan,
    PromoteWithoutApprovalRequired,
    PromotePlanNotApproved(String),
}

/// The directory and config a job child runs against, resolved the way
/// [`job_subprocess_command`] resolves them: the directory of the bound
/// `rocky.toml`, and with none bound the server's own directory and the CLI's
/// default `rocky.toml`. A gate that read anywhere else could clear a plan the
/// child then applies from somewhere it never looked.
fn job_project_paths(state: &ServerState) -> (std::path::PathBuf, std::path::PathBuf) {
    match state.config_path.as_deref().map(absolute_path) {
        Some(config) => {
            let root = match config.parent() {
                Some(parent) if !parent.as_os_str().is_empty() => parent.to_path_buf(),
                _ => std::path::PathBuf::from("."),
            };
            (root, config)
        }
        None => (
            std::path::PathBuf::from("."),
            std::path::PathBuf::from("rocky.toml"),
        ),
    }
}

/// Decide an `apply` from the plan it names, as a plain function of the plan
/// and the config so a test can drive every arm. A plan that cannot be read is
/// allowed through: the child reads the same plan first and fails on it
/// before it does anything, so there is nothing to clear.
fn judge_apply(
    plan: Option<&crate::plan_store::PersistedPlan>,
    config: &dyn Fn() -> anyhow::Result<rocky_core::config::RockyConfig>,
) -> anyhow::Result<ApplyGateVerdict> {
    use crate::plan_store::PlanKind;
    let Some(plan) = plan else {
        return Ok(ApplyGateVerdict::Allowed);
    };
    // Rocky-owned enum: every kind is named, so a new kind has to choose.
    match plan.kind {
        PlanKind::Archive => Ok(ApplyGateVerdict::ArchivePlan),
        PlanKind::Promote => {
            let config = config()?;
            let approval = &config.branch.approval;
            if !approval.required {
                return Ok(ApplyGateVerdict::PromoteWithoutApprovalRequired);
            }
            // The approval gate runs when the plan is built, and apply does not
            // run it again. A plan built while `required` was off, or with the
            // gate bypassed, holds no approvals; turning `required` on later
            // must not clear it.
            let promote: crate::output::PromotePlan =
                match serde_json::from_value(plan.payload.clone()) {
                    Ok(promote) => promote,
                    Err(e) => {
                        return Ok(ApplyGateVerdict::PromotePlanNotApproved(format!(
                            "its payload does not read as a promote plan ({e})"
                        )));
                    }
                };
            if promote
                .plan_audit
                .iter()
                .any(|event| event.kind == crate::output::AuditEventKind::ApprovalSkipped)
            {
                return Ok(ApplyGateVerdict::PromotePlanNotApproved(
                    "the approval gate was skipped when it was built".to_string(),
                ));
            }
            let needed = approval.min_approvers.max(1) as usize;
            if promote.approvals_used.len() < needed {
                return Ok(ApplyGateVerdict::PromotePlanNotApproved(format!(
                    "it records {} valid approval(s) and the config needs {needed}",
                    promote.approvals_used.len()
                )));
            }
            Ok(ApplyGateVerdict::Allowed)
        }
        PlanKind::Compact
        | PlanKind::Run
        | PlanKind::Replication
        | PlanKind::AiAuthored
        | PlanKind::Backfill
        | PlanKind::Gc
        | PlanKind::Restore => Ok(ApplyGateVerdict::Allowed),
    }
}

/// Gates a job on the project it would run against. Runs after the request is
/// validated and before the permit is taken.
///
/// * `promote` — `[branch.approval] required = true` in the config, read now.
/// * `apply` — reads the plan it names (see [`judge_apply`]): an archive plan
///   is refused, and a promote plan only passes when the config requires a
///   branch approval and the plan was built behind one.
///
/// Every other kind passes. The match names every kind so a new one has to
/// choose.
async fn gate_job_against_project(
    kind: JobKind,
    state: &ServerState,
    request: &JobRequest,
) -> Result<(), ApiError> {
    let (root, config_path) = job_project_paths(state);
    match kind {
        JobKind::Promote => {
            let required = tokio::task::spawn_blocking(move || {
                rocky_core::config::load_rocky_config(&config_path)
                    .map(|config| config.branch.approval.required)
                    .map_err(|e| e.redacted_message())
            })
            .await
            .map_err(|e| map_join_err(&e))?
            .map_err(|e| ApiError::project_read_failed("rocky.toml", &e))?;
            if required {
                Ok(())
            } else {
                Err(ApiError::branch_approval_not_required())
            }
        }
        JobKind::Apply => {
            let Some(plan_id) = request.plan_id.clone() else {
                return Ok(());
            };
            let verdict = tokio::task::spawn_blocking(move || {
                let plan = crate::plan_store::read_plan(&root, &plan_id).ok();
                judge_apply(plan.as_ref(), &|| {
                    rocky_core::config::load_rocky_config(&config_path).map_err(Into::into)
                })
                .map_err(|e| redacted_error_chain(e.as_ref()).unwrap_or_else(|| format!("{e:#}")))
            })
            .await
            .map_err(|e| map_join_err(&e))?
            .map_err(|e| ApiError::project_read_failed("rocky.toml", &e))?;
            match verdict {
                ApplyGateVerdict::Allowed => Ok(()),
                ApplyGateVerdict::ArchivePlan => Err(ApiError::archive_apply_terminal_only()),
                ApplyGateVerdict::PromoteWithoutApprovalRequired => {
                    Err(ApiError::branch_approval_not_required())
                }
                ApplyGateVerdict::PromotePlanNotApproved(reason) => {
                    Err(ApiError::promote_plan_not_approved(&reason))
                }
            }
        }
        JobKind::Run
        | JobKind::Plan
        | JobKind::Approve
        | JobKind::Test
        | JobKind::Ci
        | JobKind::Freeze
        | JobKind::Unfreeze
        | JobKind::Preview
        | JobKind::ProductApprove
        | JobKind::Compact
        | JobKind::Diff
        | JobKind::LineageDiff => Ok(()),
    }
}

/// The most characters an `expect_spec_digest` may carry.
const SPEC_DIGEST_MAX_CHARS: usize = 200;

/// Refuse an `apply` `expect_spec_digest` the CLI could not take as a value,
/// before the permit is taken or an argv is built. The digest is opaque to the
/// engine (it compares equality only), so this checks shape, not content: not
/// empty, no whitespace or control characters, no leading `-` (clap would read
/// it as a flag), and a length cap. A `product_approve` job must carry one
/// (`400` without), because the approval has to cover exactly the spec the
/// person confirmed. Other kinds ignore the field.
fn validate_apply_digest(kind: JobKind, request: &JobRequest) -> Result<(), ApiError> {
    if !matches!(kind, JobKind::Apply | JobKind::ProductApprove) {
        return Ok(());
    }
    let Some(digest) = request.expect_spec_digest.as_deref() else {
        // An apply may go without one (the engine decides). A product approval
        // may not: it must say which spec it covers.
        return if kind == JobKind::ProductApprove {
            Err(ApiError::bad_request(
                "a product_approve job needs `expect_spec_digest`: the digest of the spec you confirmed",
            ))
        } else {
            Ok(())
        };
    };
    if digest.is_empty()
        || digest.starts_with('-')
        || digest.chars().any(|c| c.is_control() || c.is_whitespace())
    {
        return Err(ApiError::bad_request(
            "invalid expect_spec_digest: it must be the spec digest as one word, with no spaces or control characters, not starting with '-'",
        ));
    }
    if digest.chars().count() > SPEC_DIGEST_MAX_CHARS {
        return Err(ApiError::bad_request(format!(
            "invalid expect_spec_digest: at most {SPEC_DIGEST_MAX_CHARS} characters"
        )));
    }
    Ok(())
}

async fn finish_job<P>(
    state: Arc<ServerState>,
    state_path: std::path::PathBuf,
    mut done: PersistedJob,
    final_state: JobState,
    result: Option<serde_json::Value>,
    error: Option<String>,
    // The mutation permit the job holds (`None` for `plan`), released once
    // the terminal record is durable and before it is visible.
    permit: P,
) {
    done.state = job_state_str(final_state).to_string();
    done.finished_at = Some(chrono::Utc::now().to_rfc3339());
    let (result, error, version) = scrub_job_outcome(result, error);
    done.result = result;
    done.error = error;
    done.redaction_version = Some(version);
    // The outcome scrub checks its two fields. Check the whole record before
    // either sink so a cache hit and a restart serve the same held payload.
    //
    // Order: persist, release the mutation permit, THEN cache the terminal
    // record. `GET /jobs/{id}` reads the cache first, so a client that sees
    // the job settle can submit the next run, apply or approve at once
    // without a `409 mutation_in_progress` from a permit still held.
    if let Err(e) = persist_job(&state, state_path, done.clone()).await {
        tracing::warn!(error = %e, job_id = %done.job_id,
            "could not persist terminal job record; /runs is the reconcile surface");
    }
    drop(permit);
    cache_job(&state, done).await;
}

/// Build the full `rocky` argv (minus the binary path) for a job subprocess.
///
/// Pure function extracted from [`execute_job_subprocess`] so the flag
/// threading is unit-testable without spawning anything — in a cargo test
/// `std::env::current_exe()` is the test harness, so the spawn itself is
/// proven by the live reachability transcript, while THIS seam pins exactly
/// which request fields become which flags (notably `expect_spec_digest` →
/// `--expect-spec-digest` on `apply`).
/// The server's own `--models` and `--contracts`. A `test` or `ci` child
/// reads the project from these, not from its cwd, so it checks the same
/// models and contracts the UI shows.
#[derive(Debug, Clone, Default)]
struct JobProjectDirs {
    /// Set only when `rocky serve` got an explicit `--models`. Otherwise the
    /// child resolves models the same way the CLI does with no flag.
    models: Option<std::path::PathBuf>,
    contracts: Option<std::path::PathBuf>,
}

impl JobProjectDirs {
    fn of(state: &ServerState) -> Self {
        Self {
            models: state
                .models_dir_is_explicit
                .then(|| state.models_dir.clone()),
            contracts: state.contracts_dir.clone(),
        }
    }

    /// Resolve against the server's cwd, before the child moves to the
    /// project root.
    fn absolute(&self) -> Self {
        Self {
            models: self.models.as_deref().map(absolute_path),
            contracts: self.contracts.as_deref().map(absolute_path),
        }
    }
}

fn job_subprocess_args(
    kind: JobKind,
    config_path: Option<&std::path::Path>,
    dirs: &JobProjectDirs,
    state_path: &std::path::Path,
    request: &JobRequest,
) -> Vec<std::ffi::OsString> {
    use std::ffi::OsString;
    let mut args: Vec<OsString> = vec!["--output".into(), "json".into()];
    if let Some(config) = config_path {
        args.push("--config".into());
        args.push(config.into());
    }
    args.push("--state-path".into());
    args.push(state_path.into());
    args.push(kind.subcommand().into());
    match kind {
        JobKind::Run | JobKind::Plan => {
            if let Some(filter) = &request.filter {
                args.push("--filter".into());
                args.push(filter.into());
            }
            if let Some(pipeline) = &request.pipeline {
                args.push("--pipeline".into());
                args.push(pipeline.into());
            }
            if let Some(model) = &request.model {
                args.push("--model".into());
                args.push(model.into());
            }
        }
        JobKind::Apply => {
            if let Some(plan_id) = &request.plan_id {
                args.push(plan_id.into());
            }
            // FF-WP1 (finding 5): the HTTP apply surface carries the caller's
            // spec-digest expectation through to the engine's fail-closed
            // gate. Without it, a product-bound plan is refused by the engine
            // (the fail-safe); with it, the subprocess crosses the same
            // generic gate a CLI apply does.
            if let Some(digest) = &request.expect_spec_digest {
                args.push("--expect-spec-digest".into());
                args.push(digest.into());
            }
        }
        JobKind::Approve => {
            if let Some(plan_id) = &request.plan_id {
                args.push(plan_id.into());
            }
            args.push("--approve".into());
        }
        JobKind::Freeze | JobKind::Unfreeze => {
            // `rocky policy <freeze|unfreeze>`: the verb follows `policy`.
            // Each value is its own entry, so it can never read as a flag.
            args.push(kind.verb().into());
            if let Some(principal) = &request.principal {
                args.push("--principal".into());
                args.push(principal.into());
            }
            if let Some(scope) = &request.scope {
                args.push("--scope".into());
                args.push(scope.into());
            }
            if let Some(reason) = &request.reason {
                args.push("--reason".into());
                args.push(reason.into());
            }
        }
        JobKind::Preview => {
            // `rocky preview create`. Each value is its own entry, so it can
            // never read as a flag. The child reads the models to build the
            // dependency graph, so it gets the server's `--models` when one
            // was given; it reads no contracts. `--config` and `--state-path`
            // are already in the head.
            args.push("create".into());
            if let Some(base) = &request.base {
                args.push("--base".into());
                args.push(base.into());
            }
            if let Some(name) = &request.name {
                args.push("--name".into());
                args.push(name.into());
            }
            if let Some(models) = &dirs.models {
                args.push("--models".into());
                args.push(models.into());
            }
        }
        JobKind::Promote => {
            // `rocky plan promote <branch>`: the verb and the branch follow
            // `plan`. Each value is its own entry, so it can never read as a
            // flag. The child's `--models` default is relative to the project
            // root it runs in, so the server's own `--models` is passed when
            // one was given.
            args.push("promote".into());
            if let Some(name) = &request.name {
                args.push(name.into());
            }
            if let Some(base) = &request.base {
                args.push("--base".into());
                args.push(base.into());
            }
            if let Some(pipeline) = &request.pipeline {
                args.push("--pipeline".into());
                args.push(pipeline.into());
            }
            if let Some(models) = &dirs.models {
                args.push("--models".into());
                args.push(models.into());
            }
        }
        JobKind::ProductApprove => {
            // `rocky product approve <name>`: the verb and the product follow
            // `product`. The name is its own entry, so it can never read as a
            // flag. The child reads `products/` under its working directory,
            // the project root.
            args.push("approve".into());
            if let Some(name) = &request.name {
                args.push(name.into());
            }
            // The approval covers exactly the spec the person confirmed; the
            // command refuses, writing nothing, if the spec on disk differs.
            if let Some(digest) = &request.expect_spec_digest {
                args.push("--expect-digest".into());
                args.push(digest.into());
            }
        }
        JobKind::Compact => {
            // `rocky compact <table>` or `rocky compact --catalog <name>`. The
            // plan flags are left out on purpose: the command's `--dry-run`
            // still writes an applicable plan, and the page offers no size
            // option. Each value is its own entry, so it can never read as a
            // flag.
            if let Some(table) = &request.table {
                args.push(table.into());
            } else if let Some(catalog) = &request.catalog {
                args.push("--catalog".into());
                args.push(catalog.into());
            }
        }
        JobKind::Diff => {
            // `rocky ci-diff [<base>]`. The job reads the seed from `HEAD`,
            // never from the working tree, so an uncommitted seed cannot run.
            // The ref is positional and its own entry, after `--` so git-style
            // flag parsing never sees it.
            if let Some(models) = &dirs.models {
                args.push("--models".into());
                args.push(models.into());
            }
            if request.semantic == Some(true) {
                args.push("--semantic".into());
            }
            args.push("--seed-from-head".into());
            if let Some(base) = &request.base {
                args.push("--".into());
                args.push(base.into());
            }
        }
        JobKind::LineageDiff => {
            // `rocky lineage-diff [<base>]`, under the `diff` rules: the seed
            // comes from `HEAD`, and the ref is its own entry after `--`.
            // `validate_diff_fields` refused `semantic`, which this command
            // does not take.
            if let Some(models) = &dirs.models {
                args.push("--models".into());
                args.push(models.into());
            }
            args.push("--seed-from-head".into());
            if let Some(base) = &request.base {
                args.push("--".into());
                args.push(base.into());
            }
        }
        JobKind::Test | JobKind::Ci => {
            if let Some(models) = &dirs.models {
                args.push("--models".into());
                args.push(models.into());
            }
            if let Some(contracts) = &dirs.contracts {
                args.push("--contracts".into());
                args.push(contracts.into());
            }
            if kind == JobKind::Test
                && let Some(model) = &request.model
            {
                args.push("--model".into());
                args.push(model.into());
            }
        }
    }
    args
}

/// Spawn `rocky <kind> --output json` as a subprocess and collect its outcome.
///
/// Runs as a subprocess (matching the SDK's pattern) so the server never holds
/// a long-lived redb write handle for the job's duration. The subprocess
/// acquires the state flock for the run; the server's own reads/writes stay
/// brief. The verbatim stdout JSON becomes the embedded `result`.
#[allow(clippy::too_many_arguments)]
async fn execute_job_subprocess(
    kind: JobKind,
    config_path: Option<std::path::PathBuf>,
    dirs: JobProjectDirs,
    state_path: std::path::PathBuf,
    request: JobRequest,
    caller: Option<Caller>,
    cancel: tokio::sync::mpsc::UnboundedReceiver<CancelMessage>,
    recorder: DeliveryRecorder,
) -> (JobState, Option<serde_json::Value>, Option<String>) {
    let exe = match std::env::current_exe() {
        Ok(path) => path,
        Err(e) => {
            return (
                JobState::Failed,
                None,
                Some(format!("could not resolve the rocky binary: {e}")),
            );
        }
    };

    let cmd = job_subprocess_command(
        exe,
        kind,
        config_path.as_deref(),
        &dirs,
        &state_path,
        &request,
        caller.as_ref(),
    );
    let stdin = match job_stdin(caller.as_ref()) {
        Ok(stdin) => stdin,
        Err(e) => {
            return (
                JobState::Failed,
                None,
                Some(format!("could not hand the caller to the job: {e}")),
            );
        }
    };

    let output = match run_job_child(cmd, stdin, cancel, FORCED_EXIT_KILL_AFTER, |signal, by| {
        recorder.record(signal, by)
    })
    .await
    {
        Ok(output) => output,
        Err(e) => {
            return (
                JobState::Failed,
                None,
                Some(format!("failed to spawn `rocky {}`: {e}", kind.verb())),
            );
        }
    };

    // The canonical output is emitted on stdout; embed it verbatim when parseable.
    // A `rocky run` stopped by a terminate signal still prints its partial
    // `RunOutput` (`interrupted: true`), so a cancelled job keeps it too.
    let stdout = String::from_utf8_lossy(&output.stdout);
    let mut result = serde_json::from_str::<serde_json::Value>(stdout.trim()).ok();
    // The UI shows each `errors[].error` as a failure line. Clean them here,
    // like `error`, so the response never carries a secret, an absolute path
    // or a backtrace the browser would display.
    if let Some(result) = result.as_mut() {
        sanitize_result_errors(result);
        // A freeze or unfreeze result carries `notes` that the UI shows (the
        // "recorded but NOT enforced" warning names the config path), so they
        // get the same cleaning.
        if matches!(kind, JobKind::Freeze | JobKind::Unfreeze) {
            sanitize_result_notes(result);
        }
    }

    let state = settled_job_state(output.status.success(), output.signalled);
    match state {
        JobState::Succeeded => (state, result, None),
        JobState::Cancelled => {
            let how = match output.signalled {
                Some(GroupSignal::Kill) => "a forced stop (SIGKILL)",
                Some(GroupSignal::Terminate) | None => "a terminate signal (SIGTERM)",
            };
            let msg = format!(
                "cancelled: `rocky {}` was sent {how} and exited with {}",
                kind.verb(),
                output.status
            );
            (state, result, Some(msg))
        }
        JobState::Queued | JobState::Running | JobState::Failed => {
            // Surface the actionable part of stderr as the error: the final
            // `Error:` / `Caused by:` block, never the child's tracing lines.
            let stderr = String::from_utf8_lossy(&output.stderr);
            let config_error = job_config_error(config_path).await;
            let msg = failed_job_message(kind.verb(), &output.status, &stderr, config_error);
            (JobState::Failed, result, Some(msg))
        }
    }
}

/// The `error` of a failed job. `config_error` is [`job_config_error`]: when
/// the config does not load, the job reports that, not its stderr.
fn failed_job_message(
    verb: &str,
    status: &impl std::fmt::Display,
    stderr: &str,
    config_error: Option<String>,
) -> String {
    match config_error {
        Some(redacted) => {
            sanitize_job_text(&format!("`rocky {verb}` exited with {status}: {redacted}"))
        }
        None => failed_job_error(verb, status, stderr),
    }
}

/// The redacted report of the config load error, when the project config
/// does not load. A failed job's stderr then reports that error, with the
/// values the file holds, so the job's `error` is this report instead.
///
/// The config is loaded when the job fails, with the loader that relaxes only
/// unset credential variables. An error only the child's loader gives, such
/// as an unset placeholder, stays in the child's stderr, which
/// [`sanitize_job_text`] cleans. `None` when the config loads or there is none.
async fn job_config_error(config_path: Option<std::path::PathBuf>) -> Option<String> {
    tokio::task::spawn_blocking(move || {
        rocky_core::config::load_optional_project_config(config_path.as_deref())
            .err()
            .map(|error| error.redacted_message())
    })
    .await
    .ok()
    .flatten()
}

/// The terminal state of a job child that exited.
///
/// A job is `cancelled` only when this server signalled it AND it then failed.
/// A child that exits 0 after the signal finished its work first, so it is
/// `succeeded`: saying otherwise would hide work that landed.
fn settled_job_state(success: bool, signalled: Option<GroupSignal>) -> JobState {
    match (success, signalled) {
        (true, _) => JobState::Succeeded,
        (false, Some(_)) => JobState::Cancelled,
        (false, None) => JobState::Failed,
    }
}

/// What a job child left when it exited.
struct JobChildOutput {
    status: std::process::ExitStatus,
    stdout: Vec<u8>,
    stderr: Vec<u8>,
    /// The strongest signal this server delivered to the child's group.
    signalled: Option<GroupSignal>,
}

/// Run a job child to its exit, acting on cancel requests on the way.
///
/// On unix the child leads its own process group (`process_group(0)`), so a
/// cancel reaches everything it started, such as a hook command, and never
/// this server. A cancel request is acted on only while this function still
/// holds the child UNREAPED: until it is reaped, its id cannot be handed to
/// another process, so the signal cannot land on a stranger.
///
/// Elsewhere there is no process group and no terminate signal: a cancel kills the
/// child alone (`Child::start_kill`).
///
/// A second delivered terminate is the child's forced exit: `rocky run`
/// cancels the warehouse statements it still waits on, then exits. If the
/// child is still running `kill_after` later, this sends the kill itself.
/// That keeps a child that ignores the terminate (or never reaches its
/// settle step) from running on, without skipping the cancel hook.
///
/// `stdin` is empty, or holds the caller ([`job_stdin`]). stdout and stderr are read to the end in parallel with
/// the wait, as `Command::output` did, so a child that writes more than a pipe
/// buffer never blocks.
async fn run_job_child(
    mut cmd: tokio::process::Command,
    stdin: std::process::Stdio,
    mut cancel: tokio::sync::mpsc::UnboundedReceiver<CancelMessage>,
    kill_after: std::time::Duration,
    on_delivered: impl Fn(GroupSignal, Option<rocky_core::state::PersistedJobActor>) + Send,
) -> std::io::Result<JobChildOutput> {
    use std::process::Stdio;
    use tokio::io::AsyncReadExt;

    cmd.stdin(stdin)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    #[cfg(unix)]
    cmd.process_group(0);
    let mut child = cmd.spawn()?;

    let stdout = child.stdout.take();
    let stderr = child.stderr.take();
    let stdout = tokio::spawn(async move {
        let mut buf = Vec::new();
        if let Some(mut pipe) = stdout {
            let _ = pipe.read_to_end(&mut buf).await;
        }
        buf
    });
    let stderr = tokio::spawn(async move {
        let mut buf = Vec::new();
        if let Some(mut pipe) = stderr {
            let _ = pipe.read_to_end(&mut buf).await;
        }
        buf
    });

    let mut signalled = None;
    let mut cancel_open = true;
    let mut terminates_delivered = 0u32;
    // Armed by the second delivered terminate: when the child must be gone.
    let mut kill_at: Option<tokio::time::Instant> = None;
    let status = loop {
        tokio::select! {
            status = child.wait() => break status,
            request = cancel.recv(), if cancel_open => match request {
                Some(CancelMessage { signal, by, reply }) => {
                    let delivered = signal_job_child(&mut child, signal);
                    if delivered {
                        // Counted here, where it was sent, before the answer:
                        // the cancel route may never read the answer.
                        on_delivered(signal, by);
                        signalled = Some(strongest(signalled, signal));
                        match signal {
                            GroupSignal::Terminate => {
                                terminates_delivered += 1;
                                if terminates_delivered >= 2 && kill_at.is_none() {
                                    kill_at = Some(tokio::time::Instant::now() + kill_after);
                                }
                            }
                            GroupSignal::Kill => kill_at = None,
                        }
                    }
                    let _ = reply.send(delivered);
                }
                None => cancel_open = false,
            },
            () = async {
                if let Some(at) = kill_at {
                    tokio::time::sleep_until(at).await;
                }
            }, if kill_at.is_some() => {
                kill_at = None;
                tracing::warn!(
                    kill_after_secs = kill_after.as_secs(),
                    "a job child did not exit after its forced-exit terminate; killing it"
                );
                if signal_job_child(&mut child, GroupSignal::Kill) {
                    on_delivered(GroupSignal::Kill, None);
                    signalled = Some(GroupSignal::Kill);
                }
            }
        }
    };
    // The child has exited, so nothing is left to signal. Close the channel
    // now, not when the pipes reach EOF: a process the child left behind can
    // hold a pipe open, and a cancel sent meanwhile must be answered
    // `job_not_running`, not accepted and then never acted on. Pending
    // requests are dropped with it, which answers each one "not delivered".
    drop(cancel);
    let status = status?;

    Ok(JobChildOutput {
        status,
        stdout: stdout.await.unwrap_or_default(),
        stderr: stderr.await.unwrap_or_default(),
        signalled,
    })
}

/// The stronger of the signal already delivered and the new one.
fn strongest(signalled: Option<GroupSignal>, signal: GroupSignal) -> GroupSignal {
    match (signalled, signal) {
        (Some(GroupSignal::Kill), _) | (_, GroupSignal::Kill) => GroupSignal::Kill,
        (Some(GroupSignal::Terminate) | None, GroupSignal::Terminate) => GroupSignal::Terminate,
    }
}

/// Deliver `signal` to a job child that has not been reaped. `false` when
/// nothing was delivered: the child had already exited, or the OS refused.
fn signal_job_child(child: &mut tokio::process::Child, signal: GroupSignal) -> bool {
    // `try_wait` reaps a child that has exited. From then on its id may name
    // another process, so an exited child is never signalled.
    match child.try_wait() {
        Ok(None) => {}
        Ok(Some(_)) | Err(_) => return false,
    }
    #[cfg(unix)]
    {
        let Some(pgid) = child.id() else {
            return false;
        };
        match rocky_core::process::signal_process_group(pgid, signal) {
            Ok(()) => true,
            Err(error) => {
                tracing::warn!(%error, ?signal, "could not signal a job's process group");
                false
            }
        }
    }
    #[cfg(not(unix))]
    {
        let _ = signal;
        child.start_kill().is_ok()
    }
}

/// How long the cancel route waits for a job's task to say whether it
/// delivered the signal. The task answers within one turn of its select
/// loop, so this bounds only a wedged runtime.
const CANCEL_REPLY_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);

/// How long a job child may run after its second terminate (its forced
/// exit) before its task kills it. Longer than the child's own cancel step
/// (`CANCEL_ON_EXIT_BUDGET`, 3 s), so the warehouse statements it still waits
/// on get their cancel requests first.
const FORCED_EXIT_KILL_AFTER: std::time::Duration = std::time::Duration::from_secs(15);

/// How long `rocky serve` waits at shutdown for its jobs' tasks to deliver
/// the terminate signal before the process exits.
const SHUTDOWN_TERMINATE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);

/// `POST /api/v1/jobs/{id}/cancel` — stop a job this server process started.
///
/// The first request sends the child's process group `SIGTERM`, which
/// `rocky run` handles like Ctrl-C. The second sends `SIGTERM` again, which
/// `rocky run` takes as a forced exit: it cancels the warehouse statements it
/// still waits on, then exits. If the child has not exited
/// [`FORCED_EXIT_KILL_AFTER`] later, its task sends `SIGKILL`. A third
/// request sends `SIGKILL` at once. Returns `202 {job_id, signal}` only after the
/// job's task reports the signal delivered; a child that exited first is a
/// `409 job_not_running`. The job's final state, read at
/// `GET /api/v1/jobs/{id}`, says what happened: `cancelled` when the child
/// then failed, `succeeded` when it finished first.
///
/// Takes no mutation permit: the job being cancelled holds it, and keeps it
/// until its child has exited and its terminal record is written. So the
/// next run cannot start while a cancelled one is still stopping.
///
/// `404 job_not_found` for an unknown id, `409 job_not_running` for a job
/// that has finished, `409 job_not_cancellable` for an in-flight job this
/// process holds no child for (a scheduled run, or another process's
/// record).
async fn cancel_job(
    State(state): State<Arc<ServerState>>,
    RequestCaller(caller): RequestCaller,
    ApiPath(id): ApiPath<String>,
) -> Result<Response, ApiError> {
    // The state file is the server's own, never derived from the request.
    // Resolve it before the request id is handed to `job_cancels`.
    let state_path = state_path_for(&state);
    let prior_terminates = state.job_cancels.terminates(&id).unwrap_or(0);
    match state
        .job_cancels
        .request(&id, caller.as_ref().map(Caller::job_actor))
    {
        CancelRequest::Sent(signal, answer) => {
            // The job's task answers as soon as its select loop takes the
            // request; it never blocks between the two. A dropped reply means
            // the child exited before the request was read.
            let delivered = matches!(
                tokio::time::timeout(CANCEL_REPLY_TIMEOUT, answer).await,
                Ok(Ok(true))
            );
            if !delivered {
                return Err(ApiError::job_not_running(&id));
            }
            // The job's task recorded the delivery before it answered. The job
            // can settle and unregister after that; its count is then the one
            // it had before plus this signal.
            let terminates = state
                .job_cancels
                .terminates(&id)
                .unwrap_or(prior_terminates + u32::from(signal == GroupSignal::Terminate));
            tracing::info!(job_id = %id, ?signal, terminates, "job cancel delivered");
            let signal = match signal {
                GroupSignal::Terminate => "terminate",
                GroupSignal::Kill => "kill",
            };
            return Ok((
                StatusCode::ACCEPTED,
                PrettyJson(serde_json::json!({
                    "job_id": id,
                    "signal": signal,
                    "terminates_delivered": terminates,
                })),
            )
                .into_response());
        }
        CancelRequest::Settling => return Err(ApiError::job_not_running(&id)),
        CancelRequest::NotRegistered => {}
    }

    // Not ours. Say why from the record, read the same way `GET` reads it.
    let record = match state.jobs.get(&id).await {
        Some(record) => Some(record),
        None => {
            if !state_path.exists() {
                None
            } else {
                let lookup_id = id.clone();
                store_read(&state, move || {
                    let store =
                        rocky_core::state::StateStore::open_read_only_or_empty(&state_path)?;
                    store.get_job(&lookup_id)
                })
                .await?
                .map_err(|e| map_state_err(anyhow::Error::from(e), &state))?
            }
        }
    };
    match record {
        None => Err(ApiError::job_not_found(&id)),
        Some(record) if record.is_in_flight() => Err(ApiError::job_not_cancellable(&id)),
        Some(_) => Err(ApiError::job_not_running(&id)),
    }
}

/// The most a failed job's `error` (and each `errors[].error`) carries, in
/// bytes, before the trailing `…`.
const JOB_ERROR_MAX_BYTES: usize = 1_500;

/// What a failed job's `error` says when cleaning leaves nothing of stderr.
const JOB_FAILED_SEE_LOG: &str = "the job failed; see the server log";

/// The `error` of a failed job: the actionable part of its stderr, or, when
/// nothing is left, [`JOB_FAILED_SEE_LOG`] with the exit status. Never empty.
fn failed_job_error(verb: &str, status: &impl std::fmt::Display, stderr: &str) -> String {
    concise_job_error(stderr)
        .unwrap_or_else(|| format!("{JOB_FAILED_SEE_LOG} (`rocky {verb}` exited with {status})"))
}

/// The part of a failed child's stderr a reader acts on.
///
/// A child run with `RUST_LOG` set writes tracing lines to stderr: JSON
/// objects, or `fmt` lines that start with a timestamp or a level. Those can
/// carry SQL and local file paths, and they bury the error. They are dropped,
/// and so are indented backtrace frames (`  at <file>:<line>`). Of what is
/// left, the error is the final `Error:` line and what follows it (anyhow's
/// `Caused by:` chain); without one, the last ten lines that name no
/// absolute path. The text then goes through [`sanitize_job_text`]. `None`
/// when nothing is left.
fn concise_job_error(stderr: &str) -> Option<String> {
    let lines: Vec<&str> = stderr
        .lines()
        .filter(|line| !is_tracing_line(line) && !is_backtrace_line(line))
        .collect();
    let text = match lines.iter().rposition(|line| line.starts_with("Error:")) {
        Some(start) => lines[start..].join("\n"),
        None => {
            let kept: Vec<&str> = lines
                .iter()
                .copied()
                .filter(|line| !contains_absolute_path(line))
                .collect();
            kept[kept.len().saturating_sub(10)..].join("\n")
        }
    };
    let text = sanitize_job_text(&text);
    (!text.is_empty()).then_some(text)
}

/// Clean one job message for the browser: drop backtrace lines, drop the
/// source location from a panic line, redact registered secrets and absolute
/// filesystem paths, and cap the length at [`JOB_ERROR_MAX_BYTES`].
fn sanitize_job_text(text: &str) -> String {
    let lines: Vec<String> = text
        .lines()
        .filter(|line| !is_backtrace_line(line))
        .map(strip_panic_location)
        .collect();
    let text = with_config_errors_redacted(&lines.join("\n"));
    let text = redact_absolute_paths(&crate::secret_filter::redact(text.trim()));
    let text = text.trim();
    if text.len() <= JOB_ERROR_MAX_BYTES {
        return text.to_string();
    }
    let mut cut = JOB_ERROR_MAX_BYTES;
    while !text.is_char_boundary(cut) {
        cut -= 1;
    }
    crate::secret_filter::redact_truncated_tail(&format!("{}…", &text[..cut]))
}

/// Run every `errors[].error` string of a job result through
/// [`sanitize_job_text`]. Other fields are left as they are. An error that
/// cleans to nothing becomes [`JOB_FAILED_SEE_LOG`], never an empty string.
fn sanitize_result_errors(result: &mut serde_json::Value) {
    let Some(errors) = result
        .get_mut("errors")
        .and_then(serde_json::Value::as_array_mut)
    else {
        return;
    };
    for entry in errors {
        if let Some(error) = entry.get_mut("error")
            && let Some(text) = error.as_str()
        {
            let text = sanitize_job_text(text);
            let text = if text.is_empty() {
                JOB_FAILED_SEE_LOG.to_string()
            } else {
                text
            };
            *error = serde_json::Value::String(text);
        }
    }
}

/// Run every string in a job result's `notes` through [`sanitize_job_text`].
/// Entries that are not strings are left as they are; the UI shows strings only.
fn sanitize_result_notes(result: &mut serde_json::Value) {
    let Some(notes) = result
        .get_mut("notes")
        .and_then(serde_json::Value::as_array_mut)
    else {
        return;
    };
    for note in notes {
        if let Some(text) = note.as_str() {
            *note = serde_json::Value::String(sanitize_job_text(text));
        }
    }
}

/// An indented backtrace frame: `  at <location>`, where the location ends
/// in `:<line>` (or `:<line>:<column>`), or is a single token that names a
/// path (`crates/x/src/y.rs`). Other indented lines, such as SQL that opens
/// `    with cte as (` or `    at time zone 'UTC'`, are kept.
fn is_backtrace_line(line: &str) -> bool {
    let trimmed = line.trim_start();
    if trimmed.len() == line.len() {
        return false;
    }
    let Some(location) = trimmed.strip_prefix("at ") else {
        return false;
    };
    let location = location.trim();
    let mut rest = location;
    let mut numbers = 0;
    while numbers < 2 {
        match rest.rsplit_once(':') {
            Some((head, number))
                if !number.is_empty() && number.bytes().all(|b| b.is_ascii_digit()) =>
            {
                rest = head;
                numbers += 1;
            }
            _ => break,
        }
    }
    if numbers > 0 {
        return !rest.trim().is_empty();
    }
    // Without a line number, only a single path-like token is a frame.
    !rest.is_empty() && !rest.contains(char::is_whitespace) && rest.contains(['/', '\\'])
}

/// `thread 'main' panicked at src/x.rs:1:2:` keeps `thread 'main' panicked:`.
/// The location names a source file, which tells the reader nothing.
fn strip_panic_location(line: &str) -> String {
    match line.find(" panicked at ") {
        Some(at) => format!("{} panicked:", &line[..at]),
        None => line.to_string(),
    }
}

/// Characters a path token may follow and still count as absolute.
fn opens_path_token(prev: Option<char>) -> bool {
    prev.is_none_or(|c| c.is_whitespace() || "'\"`([{<=,;:".contains(c))
}

/// Characters that end a path token. A path with a space in it is cut at
/// the space, so its tail can survive.
fn closes_path_token(c: char) -> bool {
    c.is_whitespace() || "'\"`)]}>,;".contains(c)
}

/// The leading URL-path segments of API routes. A token whose first segment
/// is exactly one of these names a REST endpoint (`/api/2.0/sql/statements`,
/// `/v1/statements`), not a file on the server, and is kept. Every other
/// absolute path is redacted (`/apis/x` and `/oauthx/y` are).
const API_ROUTE_SEGMENTS: &[&str] = &[
    "api", "v1", "v2", "v3", "v4", "v5", "v6", "v7", "v8", "v9", "2.0", "1.2", "rest", "sql",
    "oauth", "oauth2",
];

/// Whether `rest` opens a Unix path with at least two segments (`/etc/passwd`,
/// not `/etc/` or `//host`) that is not an API route.
fn opens_filesystem_path(rest: &str) -> bool {
    let token = &rest[..rest.find(closes_path_token).unwrap_or(rest.len())];
    let Some(tail) = token.strip_prefix('/') else {
        return false;
    };
    let Some((first, second)) = tail.split_once('/') else {
        return false;
    };
    !first.is_empty()
        && !second.is_empty()
        && !second.starts_with('/')
        && !API_ROUTE_SEGMENTS.contains(&first)
}

/// The byte length of a local filesystem path starting at `rest`, or
/// `None`. Fails closed: any Unix path of two or more segments that is not
/// an API route (see [`API_ROUTE_SEGMENTS`]), a `file://` URL, a home path
/// (`~/x…`), a Windows path (`C:\x…` or `C:/x…`), a UNC path (`\\host\x…`)
/// or an extended-length path (`\\?\C:\x…`).
/// A path inside another URL (`https://host/a/b`) is not reached here: its
/// slashes follow a host character, which opens no token.
fn absolute_path_at(rest: &str) -> Option<usize> {
    let bytes = rest.as_bytes();
    let starts = match bytes {
        _ if bytes.len() >= 7 && bytes[..7].eq_ignore_ascii_case(b"file://") => true,
        [b'\\', b'\\', b'?', b'\\', ..] => true,
        [b'\\', b'\\', next, ..] => next.is_ascii_alphanumeric(),
        [letter, b':', b'/', next, ..] => letter.is_ascii_alphabetic() && *next != b'/',
        [b'/', ..] => opens_filesystem_path(rest),
        [b'~', b'/', ..] => true,
        [letter, b':', b'\\', ..] => letter.is_ascii_alphabetic(),
        _ => false,
    };
    starts.then(|| rest.find(closes_path_token).unwrap_or(rest.len()))
}

fn contains_absolute_path(line: &str) -> bool {
    redact_absolute_paths(line) != line
}

/// The length of a `sqlite://` or `duckdb://` prefix at `rest` when the URL
/// names an absolute file (`sqlite:///abs/x`), or `None`.
fn database_url_prefix(rest: &str) -> Option<usize> {
    ["sqlite://", "duckdb://"].iter().find_map(|scheme| {
        let head = rest.as_bytes().get(..scheme.len() + 2)?;
        (head[..scheme.len()].eq_ignore_ascii_case(scheme.as_bytes())
            && head[scheme.len()] == b'/'
            && !closes_path_token(char::from(head[scheme.len() + 1])))
        .then_some(scheme.len())
    })
}

/// Replace every local filesystem path in `text` with `<path>`. A URL's
/// `//host/x` is not a path: its slashes follow `:` or a host character. An
/// API route is not one either (see [`API_ROUTE_SEGMENTS`]). The absolute
/// file of a `sqlite:///abs` or `duckdb:///abs` URL is a path: the scheme is
/// kept and the rest is redacted. A relative path is not redacted.
fn redact_absolute_paths(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut prev: Option<char> = None;
    let mut i = 0;
    while i < text.len() {
        let rest = &text[i..];
        if opens_path_token(prev)
            && let Some(scheme) = database_url_prefix(rest)
        {
            out.push_str(&rest[..scheme]);
            out.push_str("<path>");
            let path = &rest[scheme..];
            i += scheme + path.find(closes_path_token).unwrap_or(path.len());
            prev = Some('>');
            continue;
        }
        if opens_path_token(prev)
            && let Some(len) = absolute_path_at(rest)
        {
            out.push_str("<path>");
            i += len;
            prev = Some('>');
            continue;
        }
        let c = rest.chars().next().expect("i is on a char boundary");
        out.push(c);
        prev = Some(c);
        i += c.len_utf8();
    }
    out
}

/// A line a `tracing` subscriber wrote: a JSON event (an object with a
/// `level`), an ANSI-coloured line, or a `fmt` line that opens with an RFC
/// 3339 timestamp or a level. Any other JSON, such as a warehouse error body
/// in a `Caused by:` chain, is kept.
fn is_tracing_line(line: &str) -> bool {
    let trimmed = line.trim_start();
    if trimmed.starts_with('{') {
        return serde_json::from_str::<serde_json::Value>(trimmed)
            .is_ok_and(|v| v.get("level").is_some());
    }
    if trimmed.starts_with('\u{1b}') {
        return true;
    }
    let bytes = trimmed.as_bytes();
    let timestamp = bytes.len() >= 11
        && bytes[..4].iter().all(u8::is_ascii_digit)
        && bytes[4] == b'-'
        && bytes[5..7].iter().all(u8::is_ascii_digit)
        && bytes[7] == b'-'
        && bytes[8..10].iter().all(u8::is_ascii_digit)
        && bytes[10] == b'T';
    timestamp
        || ["TRACE ", "DEBUG ", "INFO ", "WARN ", "ERROR "]
            .iter()
            .any(|level| trimmed.starts_with(level))
}

/// The variable a job child reads to learn it was started by the HTTP API.
const HTTP_API_SESSION_SOURCE_ENV: &str = "ROCKY_SESSION_SOURCE";
/// The value `run_audit::detect_session_source` maps to `SessionSource::HttpApi`.
const HTTP_API_SESSION_SOURCE: &str = "http_api";

/// Git's switch that stops it fetching a missing object from a promisor remote.
const DIFF_NO_LAZY_FETCH_ENV: &str = "GIT_NO_LAZY_FETCH";

/// The stdin of a job child: the holder of the named token that submitted the
/// job, as the one line [`rocky_core::serve_caller`] reads, or nothing.
///
/// The line is written, and the pipe's writing end closed, before the child
/// exists. It always fits the pipe's buffer. So the child never waits for it,
/// and a child that dies early never breaks a write here: this process dies on
/// `SIGPIPE`.
fn job_stdin(caller: Option<&Caller>) -> Result<std::process::Stdio, JobStdinError> {
    use std::io::Write as _;
    let Some(caller) = caller else {
        return Ok(std::process::Stdio::null());
    };
    let line = rocky_core::serve_caller::encode(&caller.name, &caller.token_id)?;
    let (reader, mut writer) = std::io::pipe()?;
    writer.write_all(&line)?;
    Ok(reader.into())
}

/// Why [`job_stdin`] could not hand the caller over.
#[derive(Debug, thiserror::Error)]
enum JobStdinError {
    #[error(transparent)]
    Caller(#[from] rocky_core::serve_caller::ServeCallerError),
    #[error(transparent)]
    Io(#[from] std::io::Error),
}

fn job_subprocess_command(
    exe: std::path::PathBuf,
    kind: JobKind,
    config_path: Option<&std::path::Path>,
    dirs: &JobProjectDirs,
    state_path: &std::path::Path,
    request: &JobRequest,
    // The holder of the named token that submitted the job, if one did.
    caller: Option<&Caller>,
) -> tokio::process::Command {
    let mut cmd = tokio::process::Command::new(exe);
    rocky_core::process::strip_dagster_pipes_env(cmd.as_std_mut());
    // Every child the HTTP API starts says so. The run record then shows
    // `session_source: http_api` instead of `cli`, and `rocky review
    // --approve` stamps `ApproverSource::HttpApi` and refuses to fall back
    // to an `unknown` approver. It labels the channel, not the person.
    cmd.env(HTTP_API_SESSION_SOURCE_ENV, HTTP_API_SESSION_SOURCE);
    // The bypass for the branch approval gate is an env var, and a child
    // inherits the server's. A promote plan built from the HTTP API never
    // takes it, whatever the server was started with.
    if kind == JobKind::Promote {
        cmd.env_remove(crate::commands::APPROVAL_SKIP_ENV);
    }
    // A diff only reads. `ci-diff` sets `GIT_OPTIONAL_LOCKS` on each git
    // command it starts; setting it on the child as well covers any git call
    // added later. `GIT_NO_LAZY_FETCH` stops git fetching a missing object
    // from a partial clone's remote, which would write into the repository.
    // `ROCKY_TRACE_DISABLE` stops the child writing `.rocky/traces`. None of
    // these is ever set on this server process.
    if kind.is_diff() {
        cmd.env(
            crate::commands::GIT_OPTIONAL_LOCKS_ENV,
            crate::commands::GIT_OPTIONAL_LOCKS_VALUE,
        );
        cmd.env(DIFF_NO_LAZY_FETCH_ENV, "1");
        cmd.env(rocky_observe::traces::TRACE_DISABLE_ENV, "1");
    }
    // The server's own `ROCKY_PRINCIPAL_ID` names whoever started
    // `rocky serve`, not the caller of this request, so no job child inherits
    // it. The holder of a named token is handed over on stdin instead
    // (`job_stdin`); with no named token, the rows read `unnamed`, which is
    // true. Scheduled and webhook runs are not HTTP jobs and still inherit the
    // variable (`rocky_core::schedule::spawn`).
    cmd.env_remove("ROCKY_PRINCIPAL_ID");
    if caller.is_some() {
        cmd.arg(rocky_core::serve_caller::CALLER_FROM_STDIN_FLAG);
    }
    // `ROCKY_PRINCIPAL` is the class that policy evaluates, so removing it
    // can change what a job may do. Only the approve job drops it.
    if kind == JobKind::Approve {
        cmd.env_remove("ROCKY_PRINCIPAL");
    }
    // The stricter of the token's class and the server's. An `agent` token
    // makes the job an agent's. A `human` token changes nothing: it must not
    // lift a server started with `ROCKY_PRINCIPAL=agent` to human.
    match caller.map(|caller| caller.class) {
        Some(PolicyPrincipal::Agent) => {
            cmd.env("ROCKY_PRINCIPAL", "agent");
        }
        Some(PolicyPrincipal::Human) | None => {}
    }
    // The child runs in the project root: the directory of the bound
    // `rocky.toml`, the same root the review and product GET routes read
    // (`project_root_for`). `plan`, `review --approve` and `apply` keep their
    // plans and markers under `<cwd>/.rocky/plans`, so a server started from
    // another directory would otherwise write a marker where its own routes
    // never look. The paths are made absolute first, so moving the child's
    // cwd cannot change what a relative `--config` or `--state-path` names.
    let config_path = config_path.map(absolute_path);
    let state_path = absolute_path(state_path);
    let dirs = dirs.absolute();
    if let Some(root) = config_path.as_deref().and_then(std::path::Path::parent) {
        cmd.current_dir(root);
    }
    for arg in job_subprocess_args(kind, config_path.as_deref(), &dirs, &state_path, request) {
        cmd.arg(arg);
    }
    cmd
}

/// `path` made absolute against this process's cwd, or `path` as given when
/// that cannot be read (the child then resolves it as before).
fn absolute_path(path: &std::path::Path) -> std::path::PathBuf {
    std::path::absolute(path).unwrap_or_else(|_| path.to_path_buf())
}

/// `GET /api/v1/jobs/{id}` — job status, with the embedded canonical result once
/// terminal.
///
/// Reads the in-memory registry first; on a miss (e.g. after a sidecar restart)
/// it falls back to the durable `jobs` state table, so a job launched before a
/// crash still reports its last-persisted status instead of a spurious `404`.
async fn get_job(
    State(state): State<Arc<ServerState>>,
    ApiPath(id): ApiPath<String>,
) -> Result<PrettyJson<JobStatus>, ApiError> {
    // A cache hit returns the record as it was stored. A value registered
    // after that write is not scrubbed from the cached or durable copy here;
    // that known limit is tracked by #1919 and #1920.
    if let Some(record) = state.jobs.get(&id).await {
        return Ok(PrettyJson(job_status_for(&state, record)));
    }

    let state_path = state_path_for(&state);
    if !state_path.exists() {
        return Err(ApiError::job_not_found(&id));
    }

    let lookup_id = id.clone();
    let record = store_read(&state, move || {
        let store = rocky_core::state::StateStore::open_read_only_or_empty(&state_path)?;
        store.get_job(&lookup_id)
    })
    .await?
    .map_err(|e| map_state_err(anyhow::Error::from(e), &state))?;

    match record {
        Some(record) => {
            let record = sanitize_for_storage(record);
            // Warm the cache so subsequent reads are hot — but only for a
            // finished record.
            //
            // Reaching here with a record that still reads as in flight means it
            // is not one this process is running: every job launched here is
            // cached from submission until it finishes, so a live job's read is
            // a cache hit and never falls through. Whatever else it is — most
            // likely a terminal write that lost to lock contention, since
            // persistence is best-effort — this process will never observe it
            // transition. That is the decisive part, and it holds whether the
            // record is stale or genuinely live somewhere else: the job cache
            // never evicts an in-flight record, so caching one whose completion
            // we will never see parks a slot for the life of the process, and
            // repeating that rebuilds the unbounded growth the capacity bound
            // exists to stop. Re-reading instead also lets the answer improve if
            // a later write settles, rather than pinning `running` in memory.
            if !record.is_in_flight() {
                cache_job(&state, record.clone()).await;
            }
            Ok(PrettyJson(job_status_for(&state, record)))
        }
        None => Err(ApiError::job_not_found(&id)),
    }
}

/// `GET /api/v1/jobs` — the jobs this server knows, newest first: every job
/// in flight and the [`JOB_LIST_FINISHED_LIMIT`] newest finished ones.
///
/// Each entry is what `GET /api/v1/jobs/{id}` serves for that id. A record
/// this process caches wins over its durable copy, by id, for every listed
/// job, as on that route. A durable-only record passes through
/// [`sanitize_for_storage`] first, and [`job_status_for`] withholds a legacy
/// record's payload. The list never warms the cache.
///
/// A store another process holds (a `rocky run` holds it for its whole run)
/// answers from this process's cache alone, with `complete: false`. Every job
/// this process can cancel is in the cache from submission, so it is never
/// missing. Only a durable read that succeeded and skipped no unreadable row
/// makes `complete: true`, so an unread store or a damaged row never reads as
/// "no other jobs". An absent store is read as empty: the open tells an
/// absent file from an unreadable one (`classify_not_found`), so no
/// `exists()` probe decides it here.
///
/// The store opens through the request-scoped funnel (`with_store`), with
/// the same small cache budget as the run history: the `JOBS` table is never
/// pruned, and its scan must not grow the page cache to redb's default.
async fn list_jobs(
    State(state): State<Arc<ServerState>>,
) -> Result<PrettyJson<JobListOutput>, ApiError> {
    use rocky_core::state::StateError;

    let state_path = state_path_for(&state);
    let read = store_read(&state, move || {
        crate::commands::with_request_scoped_store(&state_path, |store| {
            Ok(store.list_recent_jobs(JOB_LIST_FINISHED_LIMIT)?)
        })
    })
    .await?;
    let (durable, complete) = match read {
        Ok(recent) => (recent.jobs, recent.skipped == 0),
        Err(e) => match e.downcast_ref::<StateError>() {
            Some(StateError::Busy { .. } | StateError::LockHeldByOther { .. }) => {
                (Vec::new(), false)
            }
            _ => return Err(map_state_err(e, &state)),
        },
    };

    let mut records: std::collections::HashMap<String, PersistedJob> =
        std::collections::HashMap::with_capacity(durable.len());
    for record in durable {
        let record = match state.jobs.get(&record.job_id).await {
            Some(cached) => cached,
            None => sanitize_for_storage(record),
        };
        records.insert(record.job_id.clone(), record);
    }
    for record in state.jobs.recent(JOB_LIST_FINISHED_LIMIT).await {
        records.insert(record.job_id.clone(), record);
    }
    let records = rocky_core::state::select_recent_jobs(
        records.into_values().collect(),
        |job| {
            (
                rocky_core::state::job_order_time(&job.submitted_at),
                job.is_in_flight(),
            )
        },
        JOB_LIST_FINISHED_LIMIT,
    );
    let jobs = records
        .into_iter()
        .map(|record| job_status_for(&state, record))
        .collect();
    Ok(PrettyJson(JobListOutput { jobs, complete }))
}

/// Stop a probe of `POST /api/v1/jobs/*` before it starts work.
///
/// The body is not JSON, so the route answers `400` before the permit, the
/// record and the subprocess. Requests to other routes are unchanged.
#[cfg(test)]
pub(crate) fn without_submitting_a_job(
    request: reqwest::RequestBuilder,
    method: &reqwest::Method,
    path: &str,
) -> reqwest::RequestBuilder {
    if *method == reqwest::Method::POST && path.starts_with("/api/v1/jobs/") {
        request.body("not json")
    } else {
        request
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::commands::compile_output;
    use std::io::Write;
    use std::path::PathBuf;
    use tower::ServiceExt;

    /// The job body parse keeps every refusal `serde_json::from_slice` gave:
    /// an unknown field, a wrong type and trailing bytes are `400`. A body
    /// over the request limit is `413` before any parse.
    #[test]
    fn parse_job_request_bounds_and_refusals() {
        let Ok(request) = parse_job_request(b"") else {
            panic!("an empty body parses");
        };
        assert_eq!(request.plan_id, None);

        let Ok(request) = parse_job_request(br#"{"pipeline": "p", "semantic": true}"#) else {
            panic!("a valid body parses");
        };
        assert_eq!(request.pipeline.as_deref(), Some("p"));
        assert_eq!(request.semantic, Some(true));

        for (body, needle) in [
            (&br#"{"pipelin": "p"}"#[..], "unknown field"),
            (&br#"{"semantic": "yes"}"#[..], "invalid type"),
            (&br#"{"pipeline": "p"} {}"#[..], "trailing characters"),
            (&br#"{"pipeline": "p"}x"#[..], "trailing characters"),
            (&b"not json"[..], "expected"),
        ] {
            let err = parse_job_request(body).unwrap_err();
            assert_eq!(err.status, StatusCode::BAD_REQUEST, "{needle}");
            assert_eq!(err.envelope.code, "bad_request", "{needle}");
            assert!(
                err.envelope
                    .message
                    .starts_with("invalid job request body: ")
                    && err.envelope.message.contains(needle),
                "{needle}: {}",
                err.envelope.message
            );
        }

        // Trailing whitespace is not trailing characters, as before.
        assert!(parse_job_request(b"{}\n  ").is_ok());

        let mut big = br#"{"reason": ""#.to_vec();
        big.resize(crate::ui::MAX_REQUEST_BODY_BYTES, b'a');
        big.extend_from_slice(br#""}"#);
        let err = parse_job_request(&big).unwrap_err();
        assert_eq!(err.status, StatusCode::PAYLOAD_TOO_LARGE);
        assert_eq!(err.envelope.code, "payload_too_large");
        assert!(err.envelope.remediation_hint.is_some());

        let mut at_limit = br#"{"reason": ""#.to_vec();
        at_limit.resize(crate::ui::MAX_REQUEST_BODY_BYTES - 2, b'a');
        at_limit.extend_from_slice(br#""}"#);
        assert_eq!(at_limit.len(), crate::ui::MAX_REQUEST_BODY_BYTES);
        assert!(parse_job_request(&at_limit).is_ok());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn serve_job_child_does_not_inherit_pipes_environment() {
        use std::os::unix::fs::PermissionsExt;
        const KEY: &str = "DAGSTER_PIPES_SERVE_PROBE";
        struct Restore(Option<std::ffi::OsString>);
        impl Drop for Restore {
            fn drop(&mut self) {
                // SAFETY: restore this test's unique environment variable.
                unsafe {
                    match self.0.take() {
                        Some(value) => std::env::set_var(KEY, value),
                        None => std::env::remove_var(KEY),
                    }
                }
            }
        }
        let _restore = Restore(std::env::var_os(KEY));
        // SAFETY: no other test reads this probe variable.
        unsafe { std::env::set_var(KEY, "outer") };
        let dir = tempfile::tempdir().expect("tempdir");
        let probe = dir.path().join("probe.sh");
        std::fs::write(
            &probe,
            "#!/bin/sh\nprintf '%s' \"$DAGSTER_PIPES_SERVE_PROBE\"\n",
        )
        .expect("write probe");
        std::fs::set_permissions(&probe, std::fs::Permissions::from_mode(0o700))
            .expect("chmod probe");
        let mut command = job_subprocess_command(
            probe,
            JobKind::Run,
            None,
            &JobProjectDirs::default(),
            &dir.path().join("state.redb"),
            &JobRequest::default(),
            None,
        );
        let output = command.output().await.expect("spawn serve job child");
        assert!(output.status.success());
        assert!(output.stdout.is_empty(), "serve child inherited Pipes");
    }

    use rocky_server::auth::{ServeToken, is_safe_method};

    fn simple_project_models() -> PathBuf {
        PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../rocky-compiler/tests/fixtures/simple_project/models")
    }

    fn test_state() -> Arc<ServerState> {
        // No config. `ServerState::new` still spawns the initial compile, so
        // a test that needs "no compile yet" must wait for it and clear
        // `compile_result`; one that needs a warmed graph waits for it.
        ServerState::new(simple_project_models(), None, None)
    }

    /// Spawn the router on an ephemeral loopback port and return its base URL.
    async fn spawn_router(state: Arc<ServerState>) -> String {
        let app = router(state);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        format!("http://{addr}")
    }

    /// #1897. The secret filter must be the LAST layer `router()` applies.
    ///
    /// On the response path a tower layer runs after everything applied
    /// before it, so "last applied" is what makes the filter outermost —
    /// and outermost is the whole claim. A layer added after it would see
    /// the response *after* filtering and could reintroduce anything, and a
    /// filter moved earlier would stop covering the 413 envelope, the 421
    /// host refusal, the auth failures and the fallbacks.
    ///
    /// Scanned from the source for the same reason
    /// [`router_registers_no_undeclared_route`] is: there is no runtime API
    /// that reports a tower stack's order, and the invariant is about the
    /// code someone will edit.
    #[test]
    fn the_secret_filter_is_the_outermost_layer() {
        let source = include_str!("api.rs");
        let start = source
            .find("pub fn router(state: Arc<ServerState>) -> Router {")
            .expect("router() must be findable by its exact signature");
        let body = &source[start..];
        let end = body.find("\n}\n").expect("router() must end at column 0");
        let body: String = body[..end]
            .lines()
            .filter(|l| !l.trim_start().starts_with("//"))
            .collect::<Vec<_>>()
            .join("\n");

        let filter = "crate::secret_filter::redact_response_secrets";
        let at = body
            .rfind(filter)
            .expect("router() must apply the secret filter");
        let last_layer = body
            .rfind(".layer(")
            .expect("router() must apply at least one layer");

        assert!(
            at > last_layer,
            "the secret filter must be inside the LAST `.layer(` call in \
             router(). A layer applied after it wraps OUTSIDE it on the \
             response path, so its output would never be filtered."
        );
    }

    /// #1897. A reported defect — HEAD requests turned into manufactured
    /// `500`s — **did not reproduce**, and this is the test that says so.
    ///
    /// The claim was that axum strips the HEAD body inside the router, leaving
    /// the outermost filter to parse `""` and fail closed. It strips at the
    /// top-level `RouteFuture`, outside the layer stack, so the filter sees
    /// the full body and answers normally. With the guard reverted this test
    /// still passes, which is why the guard is documented as precautionary
    /// rather than as a fix.
    ///
    /// Only the STATUS is asserted. `reqwest` strips a HEAD response body
    /// client-side, so asserting the body is empty would say nothing about
    /// what the server sent.
    #[tokio::test]
    async fn a_head_request_is_not_turned_into_a_manufactured_error() {
        rocky_core::secret_registry::register_substitution(
            "ROCKY_HEAD_PROBE",
            "HEAD-PROBE-VALUE-8e26660e",
        );

        let dir = tempfile::tempdir().unwrap();
        let state_path = dir.path().join("state.redb");
        let base = spawn_router(pinned_server(dir.path().join("models"), None, &state_path)).await;

        // PRECONDITIONS, asserted rather than assumed. Codex reported this
        // defect as firing "whenever a secret has been registered", and the
        // filter returns early on an empty registry — so a green result with
        // an empty registry would be vacuous. `spawn_router` builds the fully
        // composed `router(state)`, with the filter as its last layer
        // (pinned by `the_secret_filter_is_the_outermost_layer`).
        assert!(
            !rocky_core::secret_registry::is_empty(),
            "PRECONDITION: the registry must be non-empty, or the filter \
             returns before it can see this response"
        );

        let response = reqwest::Client::new()
            .head(format!("{base}/api/v1/meta"))
            .send()
            .await
            .expect("request");

        assert!(
            response.status().is_success(),
            "HEAD must answer as the GET would, not with a manufactured \
             error: {}",
            response.status()
        );
    }

    /// #1897. The filter covers a handler that does not use `PrettyJson`.
    ///
    /// `trigger_compile` hand-builds its body with axum's `Json` and inserts
    /// `config_error`, which names the config path. This is the
    /// route a filter installed at the `PrettyJson` responder would have
    /// missed while looking correct, so it is pinned end to end through the
    /// real router rather than by calling `redact` directly.
    #[tokio::test]
    async fn a_hand_built_response_body_is_filtered_too() {
        let secret = "OUTERMOST-PROBE-SECRET-8e26660e";
        rocky_core::secret_registry::register_substitution("ROCKY_OUTERMOST_PROBE", secret);

        let dir = tempfile::tempdir().unwrap();
        // The registered value is a directory name, so `config_error` carries
        // it in the config path.
        let project = dir.path().join(secret);
        std::fs::create_dir(&project).unwrap();
        let config = project.join("rocky.toml");
        std::fs::write(&config, "[adapter]\ntype = \"duckdb\"\npath = \n").unwrap();
        let state_path = dir.path().join("state.redb");
        let base = spawn_router(pinned_server(
            dir.path().join("models"),
            Some(config),
            &state_path,
        ))
        .await;

        let body = reqwest::Client::new()
            .post(format!("{base}/api/v1/compile"))
            .send()
            .await
            .expect("request")
            .text()
            .await
            .expect("body");

        assert!(
            !body.contains(secret),
            "POST /api/v1/compile hand-builds its body with axum::Json, so it \
             bypasses PrettyJson entirely. The resolved value must still be \
             gone. Body length: {} bytes",
            body.len()
        );
        assert!(
            body.contains("${ROCKY_OUTERMOST_PROBE}"),
            "and the variable must be named, or the operator cannot tell what \
             failed. Body length: {} bytes",
            body.len()
        );
    }

    /// #1897 PR2. The child's stdout is scrubbed before it is cached or
    /// written, so neither the in-memory record nor the durable one holds a
    /// resolved value.
    #[test]
    fn a_job_result_is_scrubbed_before_it_is_stored() {
        let secret = "JOBSCRUB-PROBE-8e26660e-VALUE";
        rocky_core::secret_registry::register_substitution("ROCKY_JOBSCRUB", secret);

        let child_stdout = serde_json::json!({
            "version": "1",
            "command": "run",
            "materializations": [{ "target": format!("{secret}.marts.orders") }],
        });
        let (result, error, version) =
            scrub_job_outcome(Some(child_stdout), Some(format!("failed at {secret}")));

        let rendered = serde_json::to_string(&result.expect("a result")).expect("serializes");
        assert!(
            !rendered.contains(secret),
            "the stored result still holds the secret"
        );
        assert!(
            rendered.contains("${ROCKY_JOBSCRUB}"),
            "the stored result lacks the placeholder"
        );

        let error = error.expect("an error");
        assert!(
            !error.contains(secret),
            "the stored error still holds the secret"
        );
        assert_eq!(version, rocky_core::state::CURRENT_REDACTION_VERSION);
    }

    /// A result the rewrite would break is REPLACED, not stored. An
    /// unparseable blob on disk is worse than a named absence, and it would
    /// fail every later read rather than this one write.
    #[test]
    fn a_result_that_cannot_survive_the_rewrite_is_withheld_not_corrupted() {
        // 10 digits: above the floor, and it lands in a NUMERIC position.
        let numeric = "1234509876";
        rocky_core::secret_registry::register_substitution("ROCKY_JOBSCRUB_NUM", numeric);

        let child_stdout = serde_json::json!({ "max_downstreams": 1234509876u64 });
        let (result, _, _) = scrub_job_outcome(Some(child_stdout), None);

        // Withheld as the marker, or as nothing at all when the marker's own
        // text is registered by another test — the registry is process-global,
        // so the exact fallback depends on ordering. The property is that the
        // original payload is gone and nothing registered survived.
        let stored = serde_json::to_string(&result).expect("serializes");
        assert!(
            !stored.contains("1234509876"),
            "the numeric value survived into the stored result"
        );
        assert!(!crate::secret_filter::any_value_survives(&stored));
    }

    /// Codex E, the regression this PR introduced and the worst of the round.
    ///
    /// `state` is a plain string so a newer sidecar can add a state. Such a
    /// state reads as non-terminal here, so the sweep used to claim it — and
    /// once the sweep started clearing `result`, claiming it DELETED a newer
    /// binary's data on a downgrade.
    ///
    /// The record must come back byte-for-byte, and the sweep must not count it.
    #[test]
    fn the_sweep_leaves_an_unrecognized_state_untouched() {
        let dir = tempfile::tempdir().unwrap();
        let state_path = dir.path().join("state.redb");

        // Terminal in a NEWER binary, unrecognized here, and carrying a real
        // result — exactly the downgrade case.
        let mut newer = persisted_job("from-a-newer-binary", "paused");
        newer.finished_at = Some("2026-07-07T00:00:10Z".to_string());
        newer.result = Some(serde_json::json!({ "tables_copied": 3 }));
        assert!(
            !newer.is_terminal() && !newer.is_in_flight(),
            "PRECONDITION: the state must fall in the gap between the two \
             predicates, or this test is not exercising the downgrade case"
        );
        {
            let store = rocky_core::state::StateStore::open(&state_path).unwrap();
            store.record_job(&newer).unwrap();
        }

        assert_eq!(
            sweep_interrupted_jobs(&state_path).expect("sweep"),
            0,
            "a state this version does not recognise must not be swept"
        );

        let store = rocky_core::state::StateStore::open(&state_path).unwrap();
        let after = store
            .get_job("from-a-newer-binary")
            .unwrap()
            .expect("record");
        assert_eq!(
            after, newer,
            "the record must survive the sweep unchanged — the result above is \
             the newer binary's data and this version cannot reproduce it"
        );
    }

    /// Codex A, the layer above the field check. A value that only appears
    /// once the RECORD is serialized.
    ///
    /// Register the ESCAPED form. The raw error does not contain it, so the
    /// field-level scan passes — and then `serde_json` escapes the quote while
    /// serializing the record, writing exactly the registered bytes.
    #[test]
    fn a_value_that_appears_only_after_record_serialization_is_caught() {
        let escaped = "SINKESC-8e26660e\\\"";
        rocky_core::secret_registry::register_substitution("ROCKY_SINK_ESCAPED", escaped);

        let raw = "SINKESC-8e26660e\"";
        assert!(
            !raw.contains(escaped),
            "PRECONDITION: the raw text must NOT contain the registered form, \
             or the field-level scan would already catch it"
        );

        let mut job = persisted_job("sink-esc", "failed");
        job.error = Some(raw.to_string());
        assert!(
            serde_json::to_string(&job)
                .expect("serializes")
                .contains(escaped),
            "PRECONDITION: serializing the record must produce the registered \
             form, or this test proves nothing"
        );

        let held = sanitize_for_storage(job);
        let after = serde_json::to_string(&held).expect("serializes");
        assert!(
            !crate::secret_filter::any_value_survives(&after),
            "a value appearing only in the serialized record must be caught"
        );
    }

    /// Codex A, second instance. `actor` is text from the token file, which the
    /// field scrub never scans. Withholding the PAYLOAD does not help
    /// here, which is why the sink replaces the record instead of blanking two
    /// fields.
    #[test]
    fn a_value_in_a_non_outcome_field_is_caught_at_the_sink() {
        // Inside the name grammar, so this is a value a token file can hold.
        let secret = "sinkactor-8e26660e";
        rocky_core::secret_registry::register_substitution("ROCKY_SINK_ACTOR", secret);

        let mut job = persisted_job("sink-actor", "running");
        job.actor = Some(actor_named(secret));

        // **The survivor must be the actor and nothing else.** The registry
        // is process-global and monotonic, so a value registered by any other
        // test in this binary could trip the sink instead and this test would
        // still pass — it would just be proving something else. Ordering
        // experiments cannot close that; this can. The same record with
        // `actor` cleared must be clean.
        let mut without = job.clone();
        without.actor = None;
        assert!(
            !crate::secret_filter::any_value_survives(
                &serde_json::to_string(&without).expect("serializes")
            ),
            "PRECONDITION: this record must trip the sink ONLY through \
             `actor`. Something else registered in this process is \
             matching it, so this test is no longer testing actor."
        );

        let held = sanitize_for_storage(job);
        assert_eq!(held.actor, None, "a field the scrub never scans is dropped");
        let after = serde_json::to_string(&held).expect("serializes");
        assert!(
            !crate::secret_filter::any_value_survives(&after),
            "a registered value in ANY field must not reach the store"
        );
    }

    /// Codex B. A value that no single field contains and the RECORD does,
    /// because serialization composes them.
    ///
    /// `actor` and `error` are adjacent, so the span below sits across the
    /// END of the actor value and the `error` key that follows it. A
    /// field-level check cannot see it: it is in neither field, nor in the
    /// `(result, error)` tuple the earlier test serializes, which carries
    /// neither field names nor order.
    ///
    /// **The span carries its own entropy on purpose.** A structural span like
    /// `null,"result":null` would also work here and would be far worse: the
    /// registry is process-global and monotonic, so registering a generic
    /// structural string permanently changes every later test whose record has
    /// those fields empty — including the actor test above, whose sink
    /// would then fire for the wrong reason while still passing.
    #[test]
    fn a_value_spanning_two_record_fields_is_caught_at_the_sink() {
        let token_id = "SPANBOUNDARY-4f1a77c3";
        let span = "4f1a77c3\"},\"error\":null";
        assert!(
            span.len() >= rocky_core::secret_registry::SECRET_LENGTH_FLOOR,
            "PRECONDITION: the span must be registerable"
        );
        rocky_core::secret_registry::register_substitution("ROCKY_SINK_SPAN", span);

        let mut job = persisted_job("sink-span", "failed");
        job.actor = Some(rocky_core::state::PersistedJobActor {
            name: "an-operator".to_string(),
            token_id: token_id.to_string(),
        });
        job.error = None;
        assert!(
            !token_id.contains(span),
            "PRECONDITION: no single field may contain the span, or this is \
             not testing the seam"
        );
        let serialized = serde_json::to_string(&job).expect("serializes");
        assert!(
            serialized.contains(span),
            "PRECONDITION: the record must actually compose the span, or the \
             field order this test depends on has changed"
        );

        let held = sanitize_for_storage(job);
        let after = serde_json::to_string(&held).expect("serializes");
        assert!(
            !crate::secret_filter::any_value_survives(&after),
            "a value spanning two fields must be caught at the record level"
        );
    }

    /// The ordinary case passes through untouched, or every record would be
    /// withheld and the tests above would pass vacuously.
    #[test]
    fn a_clean_record_is_stored_unchanged() {
        let mut job = persisted_job("sink-clean", "succeeded");
        job.actor = Some(actor_named("an-operator"));
        job.result = Some(serde_json::json!({ "tables_copied": 3 }));

        assert_eq!(
            sanitize_for_storage(job.clone()),
            job,
            "a clean record must not be altered at the sink"
        );
    }

    /// A generated JSON key may equal a registered value. The storage rule
    /// still withholds token-file and job-derived fields. Run this in a
    /// child test process: the registry is monotonic, and registering a common
    /// key in the main test process would change unrelated tests.
    #[tokio::test]
    async fn generated_redaction_key_can_survive_without_payload() {
        const CHILD: &str = "ROCKY_GENERATED_KEY_COLLISION_CHILD";
        if std::env::var_os(CHILD).is_none() {
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .arg("generated_redaction_key_can_survive_without_payload")
                .arg("--nocapture")
                .env(CHILD, "1")
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "isolated collision test failed: {}",
                String::from_utf8_lossy(&output.stdout)
            );
            let stdout = String::from_utf8_lossy(&output.stdout);
            assert!(
                stdout.contains("1 passed; 0 failed;"),
                "child must run exactly this test: {stdout}"
            );
            return;
        }

        rocky_core::secret_registry::register_substitution(
            "ROCKY_GENERATED_KEY",
            "redaction_version",
        );
        let supplied = "COLLISION-SUPPLIED-6b4f82d1";
        rocky_core::secret_registry::register_substitution("ROCKY_SUPPLIED", supplied);
        let dir = tempfile::tempdir().unwrap();
        let models_dir = dir.path().join("models");
        std::fs::create_dir_all(&models_dir).unwrap();
        let path = pinned_state_path(&models_dir);
        let state = pinned_server(models_dir, None, &path);
        let mut raw = persisted_job("collision-record", "failed");
        raw.actor = Some(actor_named(supplied));
        raw.error = Some(supplied.to_string());
        raw.result = Some(serde_json::json!({ "detail": supplied }));
        persist_job(&state, path.clone(), raw).await.unwrap();

        let stored = rocky_core::state::StateStore::open(&path)
            .unwrap()
            .get_job("collision-record")
            .unwrap()
            .unwrap();
        let bytes = serde_json::to_string(&stored).unwrap();
        assert!(bytes.contains("redaction_version"), "generated key remains");
        assert!(
            !bytes.contains(supplied),
            "supplied payload must be withheld"
        );
        assert!(stored.actor.is_none());
        assert_eq!(stored.result, Some(serde_json::json!({ "h": 1 })));
        assert_eq!(stored.state, "failed", "polling must still terminate");
        let redacted = crate::secret_filter::redact(&bytes);
        let parsed: serde_json::Value = serde_json::from_str(&redacted).unwrap();
        assert!(parsed.get("redaction_version").is_none());
        assert_eq!(
            parsed["${ROCKY_GENERATED_KEY}"],
            rocky_core::state::CURRENT_REDACTION_VERSION
        );
        assert!(!crate::secret_filter::any_value_survives(&redacted));
    }

    /// #1897. The last-resort marker is unregisterable BY LENGTH.
    ///
    /// `any_value_survives` scans serialized bytes, so the property has to be
    /// about those bytes and not about token boundaries — a marker of short
    /// tokens can still contain a registerable substring spanning them. A
    /// marker whose whole serialized form is shorter than the floor has no
    /// substring the registry could hold.
    ///
    /// This fails if the marker grows or the floor shrinks, which is the point:
    /// the claim in `scrub_job_outcome` stops being true at exactly that moment.
    #[test]
    fn the_last_resort_marker_is_shorter_than_the_secret_floor() {
        let short = serde_json::json!({ "h": 1 });
        let serialized = serde_json::to_string(&short).expect("serializes");
        assert_eq!(serialized, r#"{"h":1}"#);
        assert!(
            serialized.len() < rocky_core::secret_registry::SECRET_LENGTH_FLOOR,
            "the last-resort marker serializes to {} bytes, which is not below \
             the {}-byte floor — it can therefore contain a registered value",
            serialized.len(),
            rocky_core::secret_registry::SECRET_LENGTH_FLOOR
        );
        // The note's fallback, quoted as it appears in a JSON body.
        assert!(
            serde_json::to_string("held").expect("serializes").len()
                < rocky_core::secret_registry::SECRET_LENGTH_FLOOR
        );
    }

    /// Codex C, the blocking one. `scrub_job_outcome` stamped without ever
    /// checking whether a value survived its own rewriting.
    ///
    /// The trigger is the fallback marker: register the marker's own text and
    /// a value that forces the marker to be produced. The marker is
    /// constructed AFTER all rewriting, so nothing scanned it — it was
    /// stamped current and written to disk carrying a registered value.
    #[test]
    fn a_value_surviving_the_scrub_is_withheld_rather_than_stamped() {
        // Forces the unparseable path: 10 digits in a numeric position.
        rocky_core::secret_registry::register_substitution("ROCKY_SURV_NUM", "1029384756");
        // And the marker's own text is registerable.
        rocky_core::secret_registry::register_substitution(
            "ROCKY_SURV_MARKER",
            "result_withheld_unparseable_after_redaction",
        );

        let child = serde_json::json!({ "duration_ms": 1029384756u64 });
        let (result, error, _) = scrub_job_outcome(Some(child), None);

        // The marker's own text is registered, so the descriptive marker
        // cannot be used — but the reader still gets a POSITIVE signal, not a
        // bare null. The fallback is safe because its WHOLE SERIALIZED FORM is
        // shorter than SECRET_LENGTH_FLOOR, so it has no substring the
        // registry could hold. Not because its tokens are short: the check
        // scans serialized bytes, where token boundaries do not exist.
        let result = result.expect("a withheld result is still a signal, never null");
        assert_eq!(
            result,
            serde_json::json!({ "h": 1 }),
            "when the descriptive marker is unusable, the one that is shorter \
             than the floor is used"
        );
        let result = Some(result);
        let stored = serde_json::to_string(&(result, error)).expect("serializes");
        assert!(
            !crate::secret_filter::any_value_survives(&stored),
            "a registered value survived into the stored record"
        );
    }

    /// Codex C, non-blocking. Two distinct object KEYS whose names both carry
    /// a registered value rewrite to the SAME replacement; re-parsing then
    /// keeps only one, so the record silently loses a field while still
    /// parsing cleanly.
    #[test]
    fn a_result_whose_keys_carry_a_value_is_withheld_not_silently_truncated() {
        let shared = "KEYCOLLIDE-8e26660e";
        rocky_core::secret_registry::register_substitution("ROCKY_KEYCOLLIDE", shared);

        let child = serde_json::json!({
            format!("{shared}_copied"): 1,
            format!("{shared}_failed"): 2,
        });
        let (result, _, _) = scrub_job_outcome(Some(child), None);

        // Withheld either as the marker or, if the marker text is itself
        // registered by another test in this process, as nothing at all. The
        // property is that the ORIGINAL keys are gone, not which fallback was
        // chosen — the registry is process-global, so asserting the exact
        // shape would depend on test ordering.
        let stored = serde_json::to_string(&result).expect("serializes");
        assert!(
            !stored.contains("_copied") && !stored.contains("_failed"),
            "a key collision must withhold, not store a record missing a field"
        );
        assert!(!crate::secret_filter::any_value_survives(&stored));
    }

    /// Codex A/D. The restart sweep mutates `error` and persists. Before this
    /// it kept the record's existing trusted stamp, so a durable record could
    /// claim current redaction while holding an unchecked string.
    #[test]
    fn the_restart_sweep_scrubs_and_restamps() {
        let dir = tempfile::tempdir().unwrap();
        let state_path = dir.path().join("state.redb");
        {
            let store = rocky_core::state::StateStore::open(&state_path).unwrap();
            let mut running = persisted_job("swept-1", "running");
            // A pre-existing result this process cannot re-verify.
            running.result = Some(serde_json::json!({ "from": "a previous process" }));
            store.record_job(&running).unwrap();
        }

        let swept = sweep_interrupted_jobs(&state_path).expect("sweep");
        assert_eq!(swept, 1);

        let store = rocky_core::state::StateStore::open(&state_path).unwrap();
        let done = store.get_job("swept-1").unwrap().expect("record");
        assert_eq!(
            done.redaction_version,
            Some(rocky_core::state::CURRENT_REDACTION_VERSION),
            "the sweep must RE-STAMP, not inherit"
        );
        assert!(
            done.result.is_none(),
            "an inherited result cannot be re-verified by this process, so it \
             must not be carried forward under a current stamp"
        );
        assert!(!done.redaction_is_legacy());
    }

    /// #1897 PR2. A record written before the scrub existed serves its
    /// lifecycle fields and withholds both payload fields — nothing
    /// distinguishes a safe legacy string from one carrying a resolved value.
    ///
    /// Legacy is ABSENT **or** BELOW the floor. Pinning both means the
    /// comparison is live from the start, instead of the first tightening
    /// needing a second marker.
    #[test]
    fn a_legacy_job_record_serves_status_and_withholds_its_payload() {
        let base = PersistedJob {
            job_id: "job-legacy".to_string(),
            kind: "run".to_string(),
            state: "failed".to_string(),
            submitted_at: "2026-09-11T00:00:00Z".to_string(),
            started_at: Some("2026-09-11T00:00:01Z".to_string()),
            finished_at: Some("2026-09-11T00:00:02Z".to_string()),
            from_scheduler: false,
            actor: None,
            cancelled_by: None,
            error: Some("PRE-FIX-ERROR-TEXT".to_string()),
            result: Some(serde_json::json!({ "pre": "fix" })),
            redaction_version: None,
        };

        for version in [None, Some(0)] {
            let job = PersistedJob {
                redaction_version: version,
                ..base.clone()
            };
            let status = job_status_from(job);
            assert!(
                status.result.is_none(),
                "legacy {version:?} served a result"
            );
            assert!(status.error.is_none(), "legacy {version:?} served an error");
            // The lifecycle half still answers, so a poller waiting for a
            // terminal state is not left hanging.
            assert_eq!(status.job_id, "job-legacy");
            assert!(status.finished_at.is_some());
        }

        // At or above the floor, INCLUDING a version this binary does not know:
        // the monotonic-strictness contract says a newer rule redacts at least
        // as hard, so refusing it would lose data that is not at risk.
        for version in [
            Some(rocky_core::state::MIN_TRUSTED_REDACTION_VERSION),
            Some(999),
        ] {
            let job = PersistedJob {
                redaction_version: version,
                ..base.clone()
            };
            let status = job_status_from(job);
            assert!(
                status.result.is_some(),
                "trusted {version:?} withheld a result"
            );
            assert!(
                status.error.is_some(),
                "trusted {version:?} withheld an error"
            );
        }
    }

    /// Reference bytes for a canonical output: exactly what
    /// `crate::output::print_json` emits by default (pretty + trailing `\n`).
    fn reference_bytes<T: Serialize>(output: &T) -> String {
        serde_json::to_string_pretty(output).unwrap() + "\n"
    }

    /// `text` without the lines that start with any of `prefixes`, joined by
    /// `\n`. For comparing a served body with its reference modulo a
    /// clock-derived key, as text: no response body goes through a
    /// deserializer. Give the prefix with its exact pretty-print indent so
    /// only the intended key matches.
    fn without_lines(text: &str, prefixes: &[&str]) -> String {
        text.lines()
            .filter(|line| !prefixes.iter().any(|prefix| line.starts_with(prefix)))
            .collect::<Vec<_>>()
            .join("\n")
    }

    /// `text` without the top-level object or array `key`: from its opening
    /// line (`  "key": {`) through the closing line at the same indent
    /// (`  }` or `  },`), joined by `\n`. For pretty-printed bodies only.
    fn without_top_level_block(text: &str, key: &str) -> String {
        let open = format!("  \"{key}\": ");
        let mut skipping = false;
        let mut kept = Vec::new();
        for line in text.lines() {
            if skipping {
                if matches!(line, "  }" | "  }," | "  ]" | "  ],") {
                    skipping = false;
                }
                continue;
            }
            if line.starts_with(&open) {
                skipping = line.ends_with('{') || line.ends_with('[');
                continue;
            }
            kept.push(line);
        }
        assert!(!skipping, "`{key}` is never closed in {text}");
        kept.join("\n")
    }

    /// The model list the `/models` route builds, from the state's own
    /// compile result. Lets a test compare the served text against typed
    /// output instead of parsing the body.
    async fn expected_model_list(state: &ServerState) -> ModelListOutput {
        let lock = state.compile_result.read().await;
        let result = lock.as_ref().expect("the state has compiled");
        let mut models: Vec<ModelListEntry> = result
            .semantic_graph
            .models
            .iter()
            .map(|(name, schema)| ModelListEntry {
                name: name.clone(),
                columns: schema.columns.len(),
                has_star: schema.has_star,
                upstream: schema.upstream.clone(),
                downstream: schema.downstream.clone(),
            })
            .collect();
        models.sort_by(|a, b| a.name.cmp(&b.name));
        let count = models.len();
        ModelListOutput { models, count }
    }

    /// The detail the `/models/:name` route builds, from the state's own
    /// compile result.
    async fn expected_model_detail(state: &ServerState, name: &str) -> ModelDetailOutput {
        let lock = state.compile_result.read().await;
        let result = lock.as_ref().expect("the state has compiled");
        let schema = result.semantic_graph.model_schema(name).unwrap();
        let typed_columns = result.type_check.typed_models.get(name).map(|cols| {
            cols.iter()
                .map(TypedColumnOutput::from_typed_column)
                .collect()
        });
        let model = result.project.model(name).unwrap();
        let (sql, sql_truncated) = cap_model_sql(&model.sql);
        ModelDetailOutput {
            name: name.to_string(),
            sql,
            sql_truncated,
            sql_bytes: model.sql.len(),
            file_path: model.file_path.display().to_string(),
            columns: schema
                .columns
                .iter()
                .map(|c| ModelColumnOutput {
                    name: c.name.clone(),
                })
                .collect(),
            typed_columns,
            has_star: schema.has_star,
            upstream: schema.upstream.clone(),
            downstream: schema.downstream.clone(),
        }
    }

    /// The state path a test should pin, computed **directly**.
    ///
    /// Deliberately not `resolve_state_path`: that resolver prefers a
    /// CWD-relative `.rocky-state.redb` whenever one exists, and the cwd is
    /// global to this whole test binary, so calling it from a test is exactly
    /// what makes a test repointable by its neighbours.
    fn pinned_state_path(models_dir: &std::path::Path) -> PathBuf {
        models_dir.join(rocky_core::state::STATE_FILE_NAME)
    }

    /// A `ServerState` whose state path is **pinned** to `state_path`.
    ///
    /// `ServerState::new` hardcodes the override to `None`, and
    /// `state_path_for` then re-resolves through `resolve_state_path(None, ..)`
    /// at *request* time — so an unpinned test server reads whatever the cwd
    /// probe finds when the request lands, not what the test set up.
    ///
    /// Takes the path rather than deriving it so the caller controls ordering:
    /// tests that must populate or sweep the store *before* the server exists
    /// (the spawned `recompile()` contends for the same file) need the path
    /// first and the server last.
    fn pinned_server(
        models_dir: PathBuf,
        config_path: Option<PathBuf>,
        state_path: &std::path::Path,
    ) -> Arc<ServerState> {
        ServerState::with_auth(
            models_dir,
            None,
            config_path,
            None,
            Vec::new(),
            Some(state_path.to_path_buf()),
        )
    }

    /// The server's own store gate, taken for a test's DIRECT read of the
    /// state file.
    ///
    /// `ServerState::with_auth` spawns an initial `recompile()`, which opens
    /// the state file for the schema cache under `store_access`. A test that
    /// opens the same file straight after a route answers races that
    /// background open for redb's exclusive lock and can lose with `is busy`
    /// (#2409). Taking the gate the server itself takes serialises the two.
    ///
    /// Hold it only around the direct read, and never across a request: a
    /// request takes the same gate, so waiting on one while holding it
    /// deadlocks.
    async fn store_gate(state: &ServerState) -> tokio::sync::OwnedSemaphorePermit {
        Arc::clone(&state.store_access)
            .acquire_owned()
            .await
            .expect("the store gate is open")
    }

    /// Pins [`store_gate`] to the gate the background compile takes (#2409).
    ///
    /// The race itself has a microsecond window and cannot be forced, so this
    /// pins the mechanism that closes it. The initial `recompile()` reads the
    /// state file under `store_access` BEFORE it publishes a compile result.
    /// So while a test holds the gate, no result may appear (the compile is
    /// queued, not holding the file) and a direct open of the file cannot
    /// meet the server's. Once the gate is released, the compile finishes.
    /// A `store_gate` that did not take the server's permit fails the first
    /// assertion, because the compile would run and publish while it was
    /// "held".
    #[tokio::test]
    async fn store_gate_holds_the_background_compile_off_the_state_file() {
        let dir = tempfile::tempdir().unwrap();
        let state_path = dir.path().join("state.redb");
        drop(rocky_core::state::StateStore::open(&state_path).unwrap());

        let state = pinned_server(simple_project_models(), None, &state_path);
        let gate = store_gate(&state).await;
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        assert!(
            state.compile_result.read().await.is_none(),
            "the background compile read the state file while the gate was held"
        );
        // Nothing else holds the file, so the direct open succeeds.
        drop(rocky_core::state::StateStore::open(&state_path).unwrap());
        drop(gate);

        tokio::time::timeout(std::time::Duration::from_secs(20), async {
            while state.compile_result.read().await.is_none() {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the compile finishes once the gate is released");
    }

    #[tokio::test]
    async fn test_health_endpoint() {
        let base = spawn_router(test_state()).await;
        let resp = reqwest::get(format!("{base}/api/v1/health")).await.unwrap();
        assert_eq!(resp.status(), 200);
        let body: HealthOutput = resp.json().await.unwrap();
        assert_eq!(body.status, "ok");
        assert_eq!(body.version, env!("CARGO_PKG_VERSION"));
    }

    #[tokio::test]
    async fn test_compile_and_list_models() {
        let state = test_state();
        state.recompile().await;
        let state_for_list = state.clone();
        let base = spawn_router(state).await;

        let resp = reqwest::get(format!("{base}/api/v1/models")).await.unwrap();
        assert_eq!(resp.status(), 200);
        let text = resp.text().await.unwrap();
        let body = expected_model_list(&state_for_list).await;
        assert_eq!(body.count, 3);
        assert_eq!(
            body.models.len(),
            body.count,
            "count must equal the list length"
        );
        // Pretty-printed like every canonical route.
        assert_eq!(text, reference_bytes(&body));
        let customer_orders = body
            .models
            .iter()
            .find(|m| m.name == "customer_orders")
            .expect("the fixture's customer_orders model is listed");
        assert!(customer_orders.upstream.contains(&"raw_orders".to_string()));
        assert!(!customer_orders.has_star);
    }

    #[tokio::test]
    async fn test_get_model_detail() {
        let state = test_state();
        state.recompile().await;
        let state_for_detail = state.clone();
        let base = spawn_router(state).await;

        let resp = reqwest::get(format!("{base}/api/v1/models/raw_orders"))
            .await
            .unwrap();
        assert_eq!(resp.status(), 200);
        let text = resp.text().await.unwrap();
        let body = expected_model_detail(&state_for_detail, "raw_orders").await;
        assert_eq!(body.name, "raw_orders");
        assert!(body.sql.contains("SELECT"));
        assert!(!body.sql_truncated, "a fixture-sized model is never cut");
        assert_eq!(body.sql_bytes, body.sql.len());
        assert!(body.file_path.ends_with("raw_orders.sql"));
        assert!(
            body.columns.iter().any(|c| c.name == "order_id"),
            "inferred columns carry the projection: {:?}",
            body.columns
        );
        // Pretty-printed like every canonical route.
        assert_eq!(text, reference_bytes(&body));
        // The typed columns carry the structured type and its label together,
        // and the label is exactly the type's own rendering.
        let typed = body
            .typed_columns
            .as_ref()
            .expect("the type checker produces columns for a fixture model");
        assert!(!typed.is_empty());
        for column in typed {
            assert_eq!(column.data_type_display, column.data_type.to_string());
        }
        // The served type is the checker's own, field for field.
        let state_cols: Vec<TypedColumnOutput> = {
            let lock = state_for_detail.compile_result.read().await;
            lock.as_ref().unwrap().type_check.typed_models["raw_orders"]
                .iter()
                .map(TypedColumnOutput::from_typed_column)
                .collect()
        };
        assert_eq!(
            serde_json::to_value(typed).unwrap(),
            serde_json::to_value(&state_cols).unwrap()
        );
    }

    /// #2342: `rocky serve` types a `CAST` for the warehouse the model runs
    /// on, as `rocky compile` does. Its pipeline writes to Snowflake, where
    /// `FLOAT` is 64-bit; the served type used to be `Unknown`.
    #[tokio::test]
    async fn model_detail_types_a_cast_for_the_models_warehouse() {
        let tmp = tempfile::tempdir().unwrap();
        let models = tmp.path().join("models");
        std::fs::create_dir_all(&models).unwrap();
        let config = tmp.path().join("rocky.toml");
        std::fs::write(
            &config,
            "[adapter.snow]\ntype = \"snowflake\"\naccount = \"example\"\nwarehouse = \"wh\"\n\
             username = \"u\"\npassword = \"p\"\n\
             [pipeline.prod]\ntype = \"transformation\"\nmodels = \"models/**\"\n\
             [pipeline.prod.target]\nadapter = \"snow\"\n",
        )
        .unwrap();
        std::fs::write(models.join("b.sql"), "SELECT CAST(1.5 AS FLOAT) AS f").unwrap();
        std::fs::write(
            models.join("b.toml"),
            "name = \"b\"\n[strategy]\ntype = \"full_refresh\"\n\
             [target]\ncatalog = \"c\"\nschema = \"s\"\ntable = \"b\"\n",
        )
        .unwrap();

        let state = ServerState::new(models, None, Some(config));
        state.recompile().await;
        let state_for_detail = state.clone();
        let base = spawn_router(state).await;
        let resp = reqwest::get(format!("{base}/api/v1/models/b"))
            .await
            .unwrap();
        assert_eq!(resp.status(), 200);
        let text = resp.text().await.unwrap();
        let body = expected_model_detail(&state_for_detail, "b").await;
        assert_eq!(text, reference_bytes(&body));
        let typed = body.typed_columns.expect("b has typed columns");
        let f = typed.iter().find(|c| c.name == "f").expect("column f");
        assert_eq!(f.data_type, rocky_ir::types::RockyType::Float64);
    }

    /// The one estate route whose size is not bounded by the model count
    /// carries an explicit cap, and a cut is reported, never silent.
    #[tokio::test]
    async fn model_detail_caps_long_sql_and_says_so() {
        use crate::output::MODEL_DETAIL_SQL_CAP_BYTES;

        // A copy of the fixture project with one model padded past the cap.
        // The padding is a SQL comment that ends on a multi-byte character,
        // so the cut also has to land on a char boundary.
        let tmp = tempfile::tempdir().unwrap();
        let models = tmp.path().join("models");
        std::fs::create_dir_all(&models).unwrap();
        for entry in std::fs::read_dir(simple_project_models()).unwrap() {
            let entry = entry.unwrap();
            std::fs::copy(entry.path(), models.join(entry.file_name())).unwrap();
        }
        let padded = models.join("raw_orders.sql");
        let mut sql = std::fs::read_to_string(&padded).unwrap();
        let line = "-- ééééééééééééééééééééééééééééééééééééééééééééé\n";
        while sql.len() <= MODEL_DETAIL_SQL_CAP_BYTES + 4096 {
            sql.push_str(line);
        }
        std::fs::write(&padded, &sql).unwrap();

        let state = ServerState::new(models, None, None);
        state.recompile().await;
        let base = spawn_router(state).await;

        let resp = reqwest::get(format!("{base}/api/v1/models/raw_orders"))
            .await
            .unwrap();
        assert_eq!(resp.status(), 200);
        let body: ModelDetailOutput = resp.json().await.unwrap();
        assert!(
            body.sql_truncated,
            "a model past the cap must say it was cut"
        );
        // The loader trims the file's surrounding whitespace before it stores
        // the SQL, so the reported length is the trimmed source's.
        let stored = sql.trim();
        assert_eq!(body.sql_bytes, stored.len(), "the full length is reported");
        assert!(body.sql_bytes > MODEL_DETAIL_SQL_CAP_BYTES);
        assert!(body.sql.len() <= MODEL_DETAIL_SQL_CAP_BYTES);
        assert!(
            stored.starts_with(&body.sql),
            "the served text is a prefix of the source"
        );
    }

    #[tokio::test]
    async fn test_model_not_found_returns_error_envelope() {
        let state = test_state();
        state.recompile().await;
        let base = spawn_router(state).await;

        let resp = reqwest::get(format!("{base}/api/v1/models/nonexistent"))
            .await
            .unwrap();
        assert_eq!(resp.status(), 404);
        let body: ErrorEnvelope = resp.json().await.unwrap();
        assert_eq!(body.code, "model_not_found");
        assert!(body.remediation_hint.is_some());
    }

    #[tokio::test]
    async fn test_dag_layers() {
        let state = test_state();
        state.recompile().await;
        let base = spawn_router(state).await;

        let resp = reqwest::get(format!("{base}/api/v1/dag/layers"))
            .await
            .unwrap();
        assert_eq!(resp.status(), 200);
        let body: DagLayersOutput = resp.json().await.unwrap();
        assert_eq!(body.total_models, 3);
        assert_eq!(body.layers.len(), 3);
        let listed: usize = body.layers.iter().map(Vec::len).sum();
        assert_eq!(
            listed, body.total_models,
            "every model sits in exactly one layer"
        );
    }

    /// The model list is sorted by name, whatever order the graph iterates in.
    #[tokio::test]
    async fn model_list_is_sorted_by_name() {
        let state = test_state();
        state.recompile().await;
        let base = spawn_router(state).await;

        let resp = reqwest::get(format!("{base}/api/v1/models")).await.unwrap();
        let body: ModelListOutput = resp.json().await.unwrap();
        let names: Vec<&str> = body.models.iter().map(|m| m.name.as_str()).collect();
        let mut sorted = names.clone();
        sorted.sort_unstable();
        assert_eq!(names, sorted, "{names:?}");
    }

    /// `/dag/status` projects the executor's record field for field: the
    /// served JSON equals the executor's own serialization of the same
    /// record, across every node status.
    #[test]
    fn dag_status_projection_equals_the_executor_serialization() {
        use rocky_core::dag_executor::{DagExecutionResult, NodeResult, NodeStatus};
        use rocky_core::dag_status::DagStatus;

        let statuses = [
            NodeStatus::Pending,
            NodeStatus::Running,
            NodeStatus::Completed,
            NodeStatus::Failed,
            NodeStatus::Skipped,
        ];
        let nodes = statuses
            .iter()
            .enumerate()
            .map(|(i, status)| NodeResult {
                id: format!("n{i}"),
                kind: "model".into(),
                label: format!("node {i}"),
                status: status.clone(),
                layer: i,
                duration_ms: i as u64 * 7,
                error: matches!(status, NodeStatus::Failed).then(|| "boom".to_string()),
            })
            .collect();
        let status = DagStatus {
            completed_at: chrono::Utc::now(),
            result: DagExecutionResult {
                nodes,
                total_layers: 5,
                total_nodes: 5,
                completed: 1,
                failed: 1,
                skipped: 1,
                duration_ms: 70,
            },
        };

        assert_eq!(
            serde_json::to_value(dag_status_output(&status)).unwrap(),
            serde_json::to_value(&status).unwrap()
        );
    }

    // --- /products ---

    /// Both product routes answer with the CLI's bytes for the same project:
    /// `rocky product list --output json` and `rocky product status <name>
    /// --output json`, pretty-printed. An unknown name is the documented 404.
    #[tokio::test]
    async fn product_routes_match_the_cli_bytes() {
        let dir = tempfile::tempdir().unwrap();
        let (root, config, state_path) =
            crate::commands::product::tests::api_fixture_project(dir.path());
        // Approve once so the store holds records beside the spec file.
        crate::commands::product::product_approve_in(&root, &state_path, "revenue_daily")
            .expect("approves");
        let state = pinned_server(root.join("models"), Some(config), &state_path);
        let base = spawn_router(Arc::clone(&state)).await;

        let resp = reqwest::get(format!("{base}/api/v1/products"))
            .await
            .unwrap();
        assert_eq!(resp.status(), 200);
        let text = resp.text().await.unwrap();
        let expected = {
            let _gate = store_gate(&state).await;
            product_list_in(&root, Some(&state_path)).unwrap()
        };
        assert_eq!(text, reference_bytes(&expected));
        let list = expected;
        assert_eq!(list.count, 1);
        assert_eq!(list.products[0].name, "revenue_daily");
        assert_eq!(
            list.products[0].fulfill_state.as_deref(),
            Some("spec_approved")
        );

        let resp = reqwest::get(format!("{base}/api/v1/products/revenue_daily"))
            .await
            .unwrap();
        assert_eq!(resp.status(), 200);
        let text = resp.text().await.unwrap();
        let expected = {
            let _gate = store_gate(&state).await;
            product_status_in(&root, Some(&state_path), "revenue_daily").unwrap()
        };
        assert_eq!(text, reference_bytes(&expected));

        let resp = reqwest::get(format!("{base}/api/v1/products/nope"))
            .await
            .unwrap();
        assert_eq!(resp.status(), 404);
        let err: ErrorEnvelope = resp.json().await.unwrap();
        assert_eq!(err.code, "product_not_found");
        assert!(err.remediation_hint.is_some());

        // A traversal-shaped or non-identifier name is a 404 before any path
        // is built from it: the router refuses shapes that do not match one
        // segment (`route_not_found`), and the handler's identifier guard
        // refuses the rest (`product_not_found`). Either way nothing on
        // disk is touched.
        for shape in [
            "..",
            "..%2F..%2Fetc%2Fpasswd",
            "a%5Cb",
            "a.b",
            "-x",
            "a%23b",
        ] {
            let resp = reqwest::get(format!("{base}/api/v1/products/{shape}"))
                .await
                .unwrap();
            assert_eq!(resp.status(), 404, "{shape}");
            let err: ErrorEnvelope = resp.json().await.unwrap();
            assert!(
                err.code == "product_not_found" || err.code == "route_not_found",
                "{shape}: {}",
                err.code
            );
        }
    }

    /// A product the store knows but whose spec file is gone is still a
    /// product: listed, and served, with `spec_present = false`.
    #[tokio::test]
    async fn product_routes_serve_a_product_only_the_store_knows() {
        let dir = tempfile::tempdir().unwrap();
        let (root, config, state_path) =
            crate::commands::product::tests::api_fixture_project(dir.path());
        crate::commands::product::product_approve_in(&root, &state_path, "revenue_daily")
            .expect("approves");
        std::fs::remove_file(root.join("products/revenue_daily.toml")).unwrap();
        let base = spawn_router(pinned_server(
            root.join("models"),
            Some(config),
            &state_path,
        ))
        .await;

        let list: ProductListOutput = reqwest::get(format!("{base}/api/v1/products"))
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(list.count, 1);
        assert!(!list.products[0].spec_present);

        let resp = reqwest::get(format!("{base}/api/v1/products/revenue_daily"))
            .await
            .unwrap();
        assert_eq!(resp.status(), 200);
        let status: ProductStatusOutput = resp.json().await.unwrap();
        assert!(!status.spec_present);
        assert!(status.approval.is_some());
    }

    /// A store that cannot be opened for reading — here, a file that is not
    /// a redb database at all — is the documented 500, with the envelope, on
    /// both routes. Nothing is repaired or rewritten on the way.
    #[tokio::test]
    async fn product_routes_report_an_unreadable_store_as_500() {
        let dir = tempfile::tempdir().unwrap();
        let (root, config, state_path) =
            crate::commands::product::tests::api_fixture_project(dir.path());
        std::fs::write(&state_path, b"this is not a redb database").unwrap();
        let before = std::fs::read(&state_path).unwrap();
        let base = spawn_router(pinned_server(
            root.join("models"),
            Some(config),
            &state_path,
        ))
        .await;

        for path in ["/api/v1/products", "/api/v1/products/revenue_daily"] {
            let resp = reqwest::get(format!("{base}{path}")).await.unwrap();
            assert_eq!(resp.status(), 500, "{path}");
            let err: ErrorEnvelope = resp.json().await.unwrap();
            assert_eq!(err.code, "internal_error", "{path}");
        }
        assert_eq!(
            std::fs::read(&state_path).unwrap(),
            before,
            "the file is left alone"
        );
    }

    /// A models-only sidecar has no bound config, so it has no product
    /// surface: the documented 503, with the envelope.
    #[tokio::test]
    async fn product_routes_need_a_bound_config() {
        let base = spawn_router(test_state()).await;
        for path in ["/api/v1/products", "/api/v1/products/anything"] {
            let resp = reqwest::get(format!("{base}{path}")).await.unwrap();
            assert_eq!(resp.status(), 503, "{path}");
            let err: ErrorEnvelope = resp.json().await.unwrap();
            assert_eq!(err.code, "engine_not_ready", "{path}");
        }
    }

    // --- /cost/month ---

    /// `GET /api/v1/cost/month` answers with the bytes of `rocky cost
    /// --month <month> --by product --output json` for the same project,
    /// modulo `as_of` (the request instant), budget verdict and breach events
    /// included. Without `month` it reports the current month. A malformed
    /// month is a 400 before the store is opened, and a models-only server
    /// has no cost surface.
    #[tokio::test]
    async fn cost_month_matches_the_cli_bytes_modulo_the_clock() {
        let dir = tempfile::tempdir().unwrap();
        // A budget the one run breaches, so the payload carries `budget` and
        // `breach_events`, the fields the browser UI renders.
        let (config, state_path) = crate::commands::cost::tests::budget_project(
            dir.path(),
            "[product_budget.revenue_daily]\nmax_compute_hours = 0.0001\n",
        );
        crate::commands::cost::tests::one_charged_run(&state_path);
        let root = config.parent().unwrap().to_path_buf();
        let state = pinned_server(root.join("models"), Some(config.clone()), &state_path);
        let base = spawn_router(Arc::clone(&state)).await;

        let resp = reqwest::get(format!("{base}/api/v1/cost/month?month=2026-10"))
            .await
            .unwrap();
        assert_eq!(resp.status(), 200);
        let text = resp.text().await.unwrap();
        let expected = {
            let _gate = store_gate(&state).await;
            crate::commands::compute_month_cost(&state_path, &config, "2026-10", chrono::Utc::now())
                .unwrap()
        };
        // Byte equality modulo `as_of` (the request instant), as text.
        assert_eq!(
            text.lines()
                .filter(|l| l.starts_with("  \"as_of\":"))
                .count(),
            1,
            "{text}"
        );
        assert_eq!(
            without_lines(&text, &["  \"as_of\":"]),
            without_lines(&reference_bytes(&expected), &["  \"as_of\":"])
        );
        let served = expected;
        assert_eq!(served.command, "cost_by_product");
        let product = served
            .products
            .iter()
            .find(|p| p.product == "revenue_daily")
            .expect("the budgeted product has a row");
        assert_eq!(
            product.budget.as_ref().map(|b| b.verdict),
            Some(crate::output::ProductBudgetVerdict::Breached)
        );
        assert_eq!(product.breach_events.len(), 1);
        assert_eq!(product.breach_events[0].run_id, "run-1");

        // No `month`: the month that holds the request instant.
        let resp = reqwest::get(format!("{base}/api/v1/cost/month"))
            .await
            .unwrap();
        assert_eq!(resp.status(), 200);
        let current: ProductMonthCostOutput = resp.json().await.unwrap();
        assert_eq!(
            current.month,
            crate::commands::cost::current_month(&config, chrono::Utc::now()).unwrap()
        );

        for bad in ["2026-13", "26-10", "2026-1", "october", "2026-10-01"] {
            let resp = reqwest::get(format!("{base}/api/v1/cost/month?month={bad}"))
                .await
                .unwrap();
            assert_eq!(resp.status(), 400, "{bad}");
            let err: ErrorEnvelope = resp.json().await.unwrap();
            assert_eq!(err.code, "bad_request", "{bad}");
            assert!(err.message.contains("`month`"), "{bad}: {}", err.message);
        }

        let base = spawn_router(test_state()).await;
        let resp = reqwest::get(format!("{base}/api/v1/cost/month"))
            .await
            .unwrap();
        assert_eq!(resp.status(), 503);
        let err: ErrorEnvelope = resp.json().await.unwrap();
        assert_eq!(err.code, "engine_not_ready");
    }

    // --- /compliance, /runs/{id}/replay-check, /recipes/{hash}/history ---

    /// A project with one recorded run (`run-1`: `raw`, `revenue_daily`), the
    /// second model stamped with a recipe hash. Returns the server state.
    fn read_routes_fixture(dir: &std::path::Path) -> (Arc<ServerState>, PathBuf) {
        let (config, state_path) = crate::commands::cost::tests::budget_project(dir, "");
        crate::commands::cost::tests::one_charged_run(&state_path);
        let store = rocky_core::state::StateStore::open(&state_path).unwrap();
        let mut run = store.get_run("run-1").unwrap().expect("run-1 recorded");
        for exec in &mut run.models_executed {
            if exec.model_name == "revenue_daily" {
                exec.recipe_hash = Some("recipe-abc".to_string());
                exec.stored_bytes = Some(rocky_core::state::StoredBytes {
                    bytes: 4096,
                    basis: rocky_core::state::StoredBytesBasis::DataFiles,
                });
                exec.output_target = Some(rocky_core::state::RecordedTarget {
                    model: "revenue_daily".to_string(),
                    catalog: "acme".to_string(),
                    schema: "sales".to_string(),
                    table: "revenue_daily".to_string(),
                });
            }
        }
        store.record_run(&run).unwrap();
        drop(store);
        let root = config.parent().unwrap().to_path_buf();
        let state = pinned_server(root.join("models"), Some(config), &state_path);
        (state, state_path)
    }

    /// The read routes answer 200 with the CLI command's bytes, and the
    /// models-only server (no bound config) refuses the config-backed one.
    #[tokio::test]
    async fn ui_read_routes_match_the_command_bytes() {
        let dir = tempfile::tempdir().unwrap();
        let (state, state_path) = read_routes_fixture(dir.path());
        let config = state.config_path.clone().unwrap();
        let models_dir = state.models_dir.clone();
        let base = spawn_router(Arc::clone(&state)).await;

        let resp = reqwest::get(format!("{base}/api/v1/compliance"))
            .await
            .unwrap();
        assert_eq!(resp.status(), 200);
        let text = resp.text().await.unwrap();
        let expected =
            crate::commands::compute_compliance(&config, &models_dir, None, false).unwrap();
        assert_eq!(text, reference_bytes(&expected));
        let resp = reqwest::get(format!(
            "{base}/api/v1/compliance?env=prod&exceptions_only=true"
        ))
        .await
        .unwrap();
        assert_eq!(resp.status(), 200);
        let resp = reqwest::get(format!("{base}/api/v1/compliance?exceptions_only=maybe"))
            .await
            .unwrap();
        assert_eq!(resp.status(), 400);

        for target in ["run-1", "latest"] {
            let resp = reqwest::get(format!("{base}/api/v1/runs/{target}/replay-check"))
                .await
                .unwrap();
            assert_eq!(resp.status(), 200, "{target}");
            let text = resp.text().await.unwrap();
            let expected = {
                let _gate = store_gate(&state).await;
                crate::commands::compute_replay_check(&state_path, target, None).unwrap()
            };
            assert_eq!(text, reference_bytes(&expected), "{target}");
            assert_eq!(expected.run_id, "run-1");
            assert_eq!(expected.model_count, 2);
        }
        let resp = reqwest::get(format!(
            "{base}/api/v1/runs/run-1/replay-check?model=revenue_daily"
        ))
        .await
        .unwrap();
        assert_eq!(resp.status(), 200);
        let one: serde_json::Value = resp.json().await.unwrap();
        assert_eq!(one["model_count"], 1);

        let resp = reqwest::get(format!("{base}/api/v1/recipes/recipe-abc/history"))
            .await
            .unwrap();
        assert_eq!(resp.status(), 200);
        let text = resp.text().await.unwrap();
        let expected = {
            let _gate = store_gate(&state).await;
            crate::commands::recipe_history_output(&state_path, "recipe-abc", None).unwrap()
        };
        assert_eq!(text, reference_bytes(&expected));
        assert_eq!(expected.count, 1);

        let resp = reqwest::get(format!("{base}/api/v1/models/revenue_daily/history"))
            .await
            .unwrap();
        assert_eq!(resp.status(), 200);
        let text = resp.text().await.unwrap();
        let expected = {
            let _gate = store_gate(&state).await;
            model_history_output(&state_path, "revenue_daily", None, false, 20).unwrap()
        };
        assert_eq!(text, reference_bytes(&expected));
        let history: serde_json::Value = serde_json::from_str(&text).unwrap();
        let entry = &history["executions"][0];
        assert_eq!(entry["run_id"], "run-1");
        assert!(entry["finished_at"].is_string(), "{entry}");
        assert_eq!(entry["target"], "acme.sales.revenue_daily");
        assert_eq!(entry["stored_bytes"], 4096);
        assert_eq!(entry["stored_bytes_basis"], "data_files");

        let resp = reqwest::get(format!(
            "{base}/api/v1/recipes/unknown/history?since=2026-01-01"
        ))
        .await
        .unwrap();
        assert_eq!(resp.status(), 200);
        let none: serde_json::Value = resp.json().await.unwrap();
        assert_eq!(none["count"], 0);
        let resp = reqwest::get(format!(
            "{base}/api/v1/recipes/recipe-abc/history?since=soon"
        ))
        .await
        .unwrap();
        assert_eq!(resp.status(), 400);
        let err: ErrorEnvelope = resp.json().await.unwrap();
        assert_eq!(err.code, "bad_request");

        let bare = spawn_router(test_state()).await;
        let resp = reqwest::get(format!("{bare}/api/v1/compliance"))
            .await
            .unwrap();
        assert_eq!(resp.status(), 503);
        let err: ErrorEnvelope = resp.json().await.unwrap();
        assert_eq!(err.code, "engine_not_ready");
    }

    /// An unknown run id, an unknown model of a known run, and `latest` on an
    /// empty store are `404`, not a `500` from the command's `bail!`.
    #[tokio::test]
    async fn replay_check_unknown_run_is_404() {
        let dir = tempfile::tempdir().unwrap();
        let (state, _state_path) = read_routes_fixture(dir.path());
        let base = spawn_router(Arc::clone(&state)).await;

        let resp = reqwest::get(format!("{base}/api/v1/runs/no-such-run/replay-check"))
            .await
            .unwrap();
        assert_eq!(resp.status(), 404);
        let err: ErrorEnvelope = resp.json().await.unwrap();
        assert_eq!(err.code, "run_not_found");

        let resp = reqwest::get(format!(
            "{base}/api/v1/runs/run-1/replay-check?model=no_such_model"
        ))
        .await
        .unwrap();
        assert_eq!(resp.status(), 404);
        let err: ErrorEnvelope = resp.json().await.unwrap();
        assert_eq!(err.code, "model_not_found");

        let empty = dir.path().join("empty-state.redb");
        drop(rocky_core::state::StateStore::open(&empty).unwrap());
        let other = pinned_server(state.models_dir.clone(), state.config_path.clone(), &empty);
        let base = spawn_router(other).await;
        let resp = reqwest::get(format!("{base}/api/v1/runs/latest/replay-check"))
            .await
            .unwrap();
        assert_eq!(resp.status(), 404);
        let err: ErrorEnvelope = resp.json().await.unwrap();
        assert_eq!(err.code, "run_not_found");
    }

    /// A store another handle holds is `503 engine_busy` on every store-backed
    /// read route, never an empty result.
    #[tokio::test]
    async fn ui_store_read_routes_answer_503_on_a_busy_store() {
        let dir = tempfile::tempdir().unwrap();
        let (state, state_path) = read_routes_fixture(dir.path());
        let held = rocky_core::state::StateStore::open(&state_path).unwrap();
        let base = spawn_router(state).await;
        for path in [
            "/api/v1/runs/run-1/replay-check",
            "/api/v1/recipes/recipe-abc/history",
        ] {
            let resp = reqwest::get(format!("{base}{path}")).await.unwrap();
            assert_eq!(resp.status(), 503, "{path}");
            let err: ErrorEnvelope = resp.json().await.unwrap();
            assert_eq!(err.code, "engine_busy", "{path}");
        }
        drop(held);
    }

    /// A state path that does not exist is `200` on every store-backed read
    /// route, and the request creates no file.
    #[tokio::test]
    async fn ui_store_read_routes_do_not_create_an_absent_state_file() {
        let dir = tempfile::tempdir().unwrap();
        let (state, _state_path) = read_routes_fixture(dir.path());
        let absent = dir.path().join("absent-state.redb");
        let other = pinned_server(state.models_dir.clone(), state.config_path.clone(), &absent);
        let base = spawn_router(other).await;
        for path in [
            "/api/v1/runs/latest/replay-check",
            "/api/v1/recipes/recipe-abc/history",
        ] {
            let resp = reqwest::get(format!("{base}{path}")).await.unwrap();
            // `latest` on an empty store is a 404; the others are 200.
            let want = if path.contains("replay-check") {
                404
            } else {
                200
            };
            assert_eq!(resp.status(), want, "{path}");
            assert!(!absent.exists(), "{path} created the state file");
        }
        let resp = reqwest::get(format!("{base}/api/v1/recipes/recipe-abc/history"))
            .await
            .unwrap();
        assert_eq!(resp.status(), 200);
        assert!(!absent.exists());
    }

    /// `/compliance` loads the config the way the rest of `rocky serve` does:
    /// an unset adapter `${VAR}` credential is `200`. A config that does not
    /// parse is `config_invalid`. A models directory that cannot be read is
    /// `internal_error`, never `config_invalid`.
    #[cfg(unix)]
    #[tokio::test]
    async fn compliance_route_error_wiring() {
        let dir = tempfile::tempdir().unwrap();
        let (state, state_path) = read_routes_fixture(dir.path());
        let config = state.config_path.clone().unwrap();
        std::fs::write(
            &config,
            "[adapter]\ntype = \"duckdb\"\npath = \"x.duckdb\"\n\
             token = \"${ROCKY_TEST_UNSET_CREDENTIAL_7C1}\"\n\n\
             [pipeline.p]\ntype = \"transformation\"\nmodels = \"models/**\"\n\n\
             [pipeline.p.target.governance]\nauto_create_schemas = true\n",
        )
        .unwrap();
        let models = dir.path().join("models-dir");
        std::fs::create_dir_all(&models).unwrap();

        let ok = pinned_server(models.clone(), Some(config.clone()), &state_path);
        let base = spawn_router(ok).await;
        let resp = reqwest::get(format!("{base}/api/v1/compliance"))
            .await
            .unwrap();
        assert_eq!(resp.status(), 200, "an unset credential must not 500");

        let dangling = dir.path().join("dangling");
        std::os::unix::fs::symlink(dir.path().join("gone"), &dangling).unwrap();
        let broken_models = pinned_server(dangling, Some(config.clone()), &state_path);
        let base = spawn_router(broken_models).await;
        let resp = reqwest::get(format!("{base}/api/v1/compliance"))
            .await
            .unwrap();
        assert_eq!(resp.status(), 500);
        let err: ErrorEnvelope = resp.json().await.unwrap();
        assert_eq!(err.code, "internal_error");

        std::fs::write(&config, "this is [not valid toml").unwrap();
        let broken_config = pinned_server(models, Some(config), &state_path);
        let base = spawn_router(broken_config).await;
        let resp = reqwest::get(format!("{base}/api/v1/compliance"))
            .await
            .unwrap();
        assert_eq!(resp.status(), 500);
        let err: ErrorEnvelope = resp.json().await.unwrap();
        assert_eq!(err.code, "config_invalid");
    }

    // --- /catalog, /packages, /hooks, /retention, /gc/derivable, /lint ---

    const PURE_HOOK_VAR: &str = "ROCKY_UI_PURE_ROUTES_HOOK_TOKEN";
    const PURE_HOOK_SECRET: &str = "rocky-ui-hook-secret-3d91c7";
    const PURE_WEBHOOK_URL: &str =
        "https://hooks.example.com:8443/services/T000/B000/WEBHOOKPATHTOKEN?key=QUERYTOKEN";

    /// A project that compiles: the three `simple_project` models (one with a
    /// 90-day retention, one with a style finding), a config with a shell
    /// hook and a webhook, one derivable artifact in the state store.
    /// Returns the server (pinned to that store), the project root, the
    /// config path and the state path.
    fn pure_routes_fixture(dir: &std::path::Path) -> (Arc<ServerState>, PathBuf, PathBuf, PathBuf) {
        let root = dir.join("project");
        let models = root.join("models");
        std::fs::create_dir_all(&models).unwrap();
        for entry in std::fs::read_dir(simple_project_models()).unwrap() {
            let entry = entry.unwrap();
            std::fs::copy(entry.path(), models.join(entry.file_name())).unwrap();
        }
        let sidecar = models.join("raw_orders.toml");
        let text = std::fs::read_to_string(&sidecar).unwrap();
        std::fs::write(&sidecar, format!("retention = \"90d\"\n{text}")).unwrap();
        let sql = models.join("customer_orders.sql");
        let text = std::fs::read_to_string(&sql).unwrap();
        std::fs::write(&sql, format!("{}  \n", text.trim_end())).unwrap();

        // SAFETY: test-only; the variable name is unique to these tests and
        // is never removed, so no concurrent test sees it change.
        unsafe { std::env::set_var(PURE_HOOK_VAR, PURE_HOOK_SECRET) };
        let config = root.join("rocky.toml");
        std::fs::write(
            &config,
            format!(
                "[adapter]\ntype = \"duckdb\"\npath = \"x.duckdb\"\n\n\
                 [pipeline.p]\ntype = \"transformation\"\nmodels = \"models/**\"\n\n\
                 [pipeline.p.target.governance]\nauto_create_schemas = true\n\n\
                 [[hook.on_pipeline_start]]\n\
                 command = \"notify.sh --token ${{{PURE_HOOK_VAR}}}\"\n\n\
                 [hook.webhooks.on_pipeline_complete]\nurl = \"{PURE_WEBHOOK_URL}\"\n\
                 [hook.webhooks.on_pipeline_complete.headers]\nAuthorization = \"Bearer WEBHOOKHEADERTOKEN\"\n"
            ),
        )
        .unwrap();

        let state_path = dir.join("state.redb");
        crate::commands::seed_one_derivable_for_route_test(&state_path);
        let state = pinned_server(models, Some(config.clone()), &state_path);
        (state, root, config, state_path)
    }

    async fn wait_compiled(state: &ServerState) {
        tokio::time::timeout(std::time::Duration::from_secs(30), async {
            while state.compile_result.read().await.is_none() {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the project compiles");
    }

    /// Every file under `dir` with its bytes, so a test can prove a request
    /// changed nothing.
    fn tree_snapshot(dir: &std::path::Path) -> std::collections::BTreeMap<PathBuf, Vec<u8>> {
        fn walk(dir: &std::path::Path, out: &mut std::collections::BTreeMap<PathBuf, Vec<u8>>) {
            for entry in std::fs::read_dir(dir).unwrap() {
                let path = entry.unwrap().path();
                if path.is_dir() {
                    walk(&path, out);
                } else {
                    out.insert(path.clone(), std::fs::read(&path).unwrap());
                }
            }
        }
        let mut out = std::collections::BTreeMap::new();
        walk(dir, &mut out);
        out
    }

    /// `body` with the clock-derived catalog lines removed: the top-level
    /// `generated_at` and `stats.duration_ms`. It works on the pretty-printed
    /// text, so no response body goes through a deserializer.
    fn catalog_without_clock(text: &str) -> String {
        text.lines()
            .filter(|line| {
                !line.starts_with("  \"generated_at\":")
                    && !line.starts_with("    \"duration_ms\":")
            })
            .collect::<Vec<_>>()
            .join("\n")
    }

    /// No hook command argument reaches the `/hooks` body, whatever form the
    /// secret takes.
    #[tokio::test]
    async fn hooks_route_serves_the_program_and_no_argument() {
        let dir = tempfile::tempdir().unwrap();
        let (state, _root, config, _state_path) = pure_routes_fixture(dir.path());
        let secrets = [
            "BearerSECRET1",
            "PASSWORDSECRET2",
            "USERSECRET3",
            "PWSECRET3",
            "QUOTEDSECRET4",
            "TOKENSECRET5",
            "APIKEYSECRET6",
            "HEADERSECRET7",
            "QUOTEDASSIGNS8",
            "ESCAPEDASSIGNS9",
            "SUBSHELLS10",
            "BACKTICKS11",
        ];
        let mut text = std::fs::read_to_string(&config).unwrap();
        for command in [
            "curl -H 'Authorization: Bearer BearerSECRET1' https://api.example.com/x",
            "deploy.sh --password=PASSWORDSECRET2",
            "curl -u USERSECRET3:PWSECRET3 https://h.example/x",
            "echo \u{201c}https://h.example/QUOTEDSECRET4",
            "notify.sh token=TOKENSECRET5 https://h.example/y",
            "notify.sh apikey=APIKEYSECRET6",
            "curl -H 'X-Api-Key: HEADERSECRET7' https://h.example/z",
            "AUTH='Bearer QUOTEDASSIGNS8' curl x",
            "FOO=bar\\ ESCAPEDASSIGNS9 cmd",
            "A=$(echo SUBSHELLS10 x) cmd",
            "A=`BACKTICKS11` cmd",
        ] {
            text.push_str(&format!(
                "\n[[hook.on_pipeline_error]]\ncommand = {command:?}\n"
            ));
        }
        std::fs::write(&config, &text).unwrap();
        let base = spawn_router(state).await;
        let resp = reqwest::get(format!("{base}/api/v1/hooks")).await.unwrap();
        assert_eq!(resp.status(), 200);
        let body = resp.text().await.unwrap();
        // Do not print the secret or the body in the failure message: the
        // assertion text would then write the test secret to the log.
        for (index, secret) in secrets.iter().enumerate() {
            assert!(
                !body.contains(secret),
                "hook secret #{index} leaked into /api/v1/hooks response"
            );
        }
        for (index, fragment) in [
            "Bearer",
            "--password",
            "-u ",
            "token=",
            "apikey=",
            "X-Api-Key",
        ]
        .iter()
        .enumerate()
        {
            assert!(
                !body.contains(fragment),
                "hook secret marker #{index} leaked into /api/v1/hooks response"
            );
        }
        assert!(body.contains("\"command\": \"curl …\""), "{body}");
    }

    /// A syntax error on a line that holds a literal token reports the line
    /// and column, never the line's text, on every config-reading route.
    #[tokio::test]
    async fn config_invalid_bodies_carry_no_toml_source_line() {
        let dir = tempfile::tempdir().unwrap();
        let (state, _root, config, _state_path) = pure_routes_fixture(dir.path());
        std::fs::write(
            &config,
            "[adapter]\ntype = \"duckdb\"\n\n[[hook.on_pipeline_start]]\n\
             command = \"curl -H 'Bearer ERRSECRET1'\n",
        )
        .unwrap();
        let base = spawn_router(state).await;
        for path in ["/api/v1/hooks", "/api/v1/compliance"] {
            let resp = reqwest::get(format!("{base}{path}")).await.unwrap();
            assert_eq!(resp.status(), 500, "{path}");
            let body = resp.text().await.unwrap();
            assert!(body.contains("config_invalid"), "{path}: {body}");
            assert!(body.contains("line 5"), "{path}: {body}");
            assert!(!body.contains("ERRSECRET1"), "{path}: {body}");
        }
    }

    /// Each route answers 200 with the command's payload, names no absolute
    /// path, leaks no secret, and writes nothing under the project or state.
    #[tokio::test]
    async fn pure_read_routes_match_the_command_and_write_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let (state, root, config, state_path) = pure_routes_fixture(dir.path());
        wait_compiled(&state).await;
        let models_dir = state.models_dir.clone();
        let base = spawn_router(Arc::clone(&state)).await;
        let before = tree_snapshot(dir.path());

        // /catalog
        let resp = reqwest::get(format!("{base}/api/v1/catalog"))
            .await
            .unwrap();
        assert_eq!(resp.status(), 200);
        let text = resp.text().await.unwrap();
        let expected = {
            let _gate = store_gate(&state).await;
            crate::commands::compute_catalog_output(&config, &state_path, &models_dir, None)
                .unwrap()
        };
        assert_eq!(
            catalog_without_clock(&text),
            catalog_without_clock(&reference_bytes(&expected))
        );
        assert_eq!(expected.assets.len(), 3);
        assert_eq!(expected.last_run_id.as_deref(), Some("r1"));
        assert!(!text.contains(dir.path().to_str().unwrap()), "{text}");

        // /packages: absent lockfile, then a lockfile naming one missing file.
        let resp = reqwest::get(format!("{base}/api/v1/packages"))
            .await
            .unwrap();
        assert_eq!(resp.status(), 200);
        let none: serde_json::Value = resp.json().await.unwrap();
        assert_eq!(none["count"], 0);
        assert_eq!(none["lockfile"], "rocky-packages.lock");
        let lock = rocky_compiler::import::dbt_package::PackagesLock {
            version: 1,
            packages: vec![rocky_compiler::import::dbt_package::LockedPackage {
                name: "stripe".into(),
                hub: "fivetran/stripe".into(),
                version: "1.0.0".into(),
                files: [("models/packages/stripe/a.sql".to_string(), "h".to_string())].into(),
                ..Default::default()
            }],
        };
        std::fs::write(
            root.join("rocky-packages.lock"),
            toml::to_string(&lock).unwrap(),
        )
        .unwrap();
        let resp = reqwest::get(format!("{base}/api/v1/packages"))
            .await
            .unwrap();
        assert_eq!(resp.status(), 200);
        let text = resp.text().await.unwrap();
        let expected = crate::commands::package::compute_package_list(&root).unwrap();
        assert_eq!(text, reference_bytes(&expected));
        assert_eq!(expected.count, 1);
        assert_eq!(
            expected.packages[0].files_missing,
            ["models/packages/stripe/a.sql"]
        );
        let before = {
            let mut snapshot = before;
            snapshot.insert(
                root.join("rocky-packages.lock"),
                std::fs::read(root.join("rocky-packages.lock")).unwrap(),
            );
            snapshot
        };

        // /hooks: `${NAME}` for the command, scheme and host for the webhook.
        let resp = reqwest::get(format!("{base}/api/v1/hooks")).await.unwrap();
        assert_eq!(resp.status(), 200);
        let text = resp.text().await.unwrap();
        let loaded = rocky_core::config::load_rocky_config(&config).unwrap();
        let registry = rocky_core::hooks::HookRegistry::from_config(&loaded.hooks);
        assert_eq!(
            text,
            reference_bytes(&crate::commands::hooks_list_output_program_only(&registry))
        );
        assert!(text.contains("\"command\": \"notify.sh …\""), "{text}");
        assert!(!text.contains("--token"), "no argument is served: {text}");
        assert!(
            text.contains("\"url\": \"https://hooks.example.com\""),
            "{text}"
        );
        for leaked in [
            PURE_HOOK_SECRET,
            "WEBHOOKPATHTOKEN",
            "QUERYTOKEN",
            "WEBHOOKHEADERTOKEN",
            "8443",
        ] {
            assert!(!text.contains(leaked), "{leaked} leaked: {text}");
        }
        assert!(
            text.contains("\"Authorization\""),
            "header NAMES are listed"
        );

        // /retention
        let resp = reqwest::get(format!("{base}/api/v1/retention"))
            .await
            .unwrap();
        assert_eq!(resp.status(), 200);
        let text = resp.text().await.unwrap();
        let compiled = rocky_compiler::compile::compile(&rocky_compiler::compile::CompilerConfig {
            models_dir: models_dir.clone(),
            contracts_dir: None,
            source_schemas: std::collections::HashMap::new(),
            ..Default::default()
        })
        .unwrap();
        let expected =
            crate::commands::retention_declared_output(&compiled.project.models, None).unwrap();
        assert_eq!(text, reference_bytes(&expected));
        let resp = reqwest::get(format!("{base}/api/v1/retention?model=raw_orders"))
            .await
            .unwrap();
        assert_eq!(resp.status(), 200);
        let one: serde_json::Value = resp.json().await.unwrap();
        assert_eq!(one["models"].as_array().unwrap().len(), 1);
        assert_eq!(one["models"][0]["configured_days"], 90);

        // /gc/derivable
        let resp = reqwest::get(format!("{base}/api/v1/gc/derivable"))
            .await
            .unwrap();
        assert_eq!(resp.status(), 200);
        let text = resp.text().await.unwrap();
        let adapter = crate::commands::adapter_cost_from_config(&loaded);
        let expected = {
            let _gate = store_gate(&state).await;
            // The CLI's own path: the live store, no request budget.
            let store =
                rocky_core::state::StateStore::open_read_only_or_empty(&state_path).unwrap();
            crate::commands::gather_gc_report(&store, adapter.as_ref(), chrono::Utc::now(), 7)
                .unwrap()
        };
        assert_eq!(text, reference_bytes(&expected));
        assert_eq!(expected.derivable_count, 1);
        let resp = reqwest::get(format!("{base}/api/v1/gc/derivable?min_age_days=60"))
            .await
            .unwrap();
        assert_eq!(resp.status(), 200);
        let young: serde_json::Value = resp.json().await.unwrap();
        assert_eq!(
            young["derivable_count"], 0,
            "a 30-day-old artifact is too young"
        );
        let resp = reqwest::get(format!("{base}/api/v1/gc/derivable?min_age_days=soon"))
            .await
            .unwrap();
        assert_eq!(resp.status(), 400);

        // /lint: project-relative paths.
        let resp = reqwest::get(format!("{base}/api/v1/lint")).await.unwrap();
        assert_eq!(resp.status(), 200);
        let text = resp.text().await.unwrap();
        let expected = crate::commands::lint_report(
            &rocky_core::config::LintConfig::default(),
            std::slice::from_ref(&models_dir),
            &root,
        )
        .unwrap();
        assert_eq!(text, reference_bytes(&expected));
        assert!(!expected.findings.is_empty(), "the fixture has a finding");
        assert!(
            expected
                .findings
                .iter()
                .all(|f| f.file.starts_with("models/") && !f.file.starts_with('/')),
            "{:?}",
            expected
                .findings
                .iter()
                .map(|f| &f.file)
                .collect::<Vec<_>>()
        );
        assert!(!text.contains(dir.path().to_str().unwrap()), "{text}");

        // Nothing under the project or the state store changed.
        assert_eq!(tree_snapshot(dir.path()), before);
    }

    /// An unknown model of `/retention` is `404 model_not_found`; a server
    /// with no bound config or no compile answers `503 engine_not_ready`.
    #[tokio::test]
    async fn pure_read_routes_404_and_not_ready() {
        let dir = tempfile::tempdir().unwrap();
        let (state, _root, _config, _state_path) = pure_routes_fixture(dir.path());
        wait_compiled(&state).await;
        let base = spawn_router(Arc::clone(&state)).await;
        let resp = reqwest::get(format!("{base}/api/v1/retention?model=no_such_model"))
            .await
            .unwrap();
        assert_eq!(resp.status(), 404);
        let err: ErrorEnvelope = resp.json().await.unwrap();
        assert_eq!(err.code, "model_not_found");

        // `ServerState::new` always spawns the initial compile, so a fresh
        // state can gain a compile while the requests run. Let that compile
        // land, then clear it, so "no compile yet" holds for every request.
        let bare_state = test_state();
        wait_compiled(&bare_state).await;
        *bare_state.compile_result.write().await = None;
        let bare = spawn_router(bare_state).await;
        // Both need the server's compile.
        for path in ["/api/v1/catalog", "/api/v1/retention"] {
            let resp = reqwest::get(format!("{bare}{path}")).await.unwrap();
            assert_eq!(resp.status(), 503, "{path}");
            let err: ErrorEnvelope = resp.json().await.unwrap();
            assert_eq!(err.code, "engine_not_ready", "{path}");
        }
        // Neither needs a config, as the CLI does not: no lockfile and no
        // hooks are an empty answer, not a retryable 503.
        for (path, empty_key) in [("/api/v1/packages", "packages"), ("/api/v1/hooks", "hooks")] {
            let resp = reqwest::get(format!("{bare}{path}")).await.unwrap();
            assert_eq!(resp.status(), 200, "{path}");
            let body: serde_json::Value = resp.json().await.unwrap();
            assert_eq!(body[empty_key], serde_json::json!([]), "{path}");
        }
    }

    /// A relative directory under the working directory, removed on drop, so
    /// a test can serve a project through relative paths without changing the
    /// process-wide working directory.
    struct RelativeDir(PathBuf);

    impl RelativeDir {
        fn new() -> Self {
            static NEXT: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
            let n = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let dir = PathBuf::from(format!(".ui-relative-{}-{n}", std::process::id()));
            std::fs::create_dir_all(&dir).unwrap();
            Self(dir)
        }
    }

    impl Drop for RelativeDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    /// Two pipelines (`models/` and `other/`), a model in each, the second
    /// with a documented column and a style finding. `base` may be relative.
    /// Returns the config path, models dir and state path as given.
    fn pipelines_project(
        base: &std::path::Path,
        with_config: bool,
    ) -> (Option<PathBuf>, PathBuf, PathBuf) {
        let project = base.join("project");
        let models = project.join("models");
        let other = project.join("other");
        std::fs::create_dir_all(&models).unwrap();
        std::fs::create_dir_all(&other).unwrap();
        for entry in std::fs::read_dir(simple_project_models()).unwrap() {
            let entry = entry.unwrap();
            std::fs::copy(entry.path(), models.join(entry.file_name())).unwrap();
        }
        std::fs::write(other.join("extra.sql"), "SELECT 1 AS id  \n").unwrap();
        std::fs::write(
            other.join("extra.toml"),
            "name = \"extra\"\n\n[strategy]\ntype = \"full_refresh\"\n\n\
             [target]\ncatalog = \"warehouse\"\nschema = \"silver\"\ntable = \"extra\"\n\n\
             [columns.id]\ndescription = \"the extra id\"\n",
        )
        .unwrap();
        let config = project.join("rocky.toml");
        if with_config {
            std::fs::write(
                &config,
                "[adapter]\ntype = \"duckdb\"\npath = \"x.duckdb\"\n\n\
                 [pipeline.p]\ntype = \"transformation\"\nmodels = \"models/**\"\n\n\
                 [pipeline.p.target.governance]\nauto_create_schemas = true\n\n\
                 [pipeline.q]\ntype = \"transformation\"\nmodels = \"other/**\"\n\n\
                 [pipeline.q.target.governance]\nauto_create_schemas = true\n",
            )
            .unwrap();
        }
        (
            with_config.then_some(config),
            models,
            base.join("state.redb"),
        )
    }

    /// Served through RELATIVE paths, with two pipeline roots: `/lint` and
    /// `/catalog` cover both roots, no body names the working directory, and
    /// every file path is project-relative.
    #[tokio::test]
    async fn pure_read_routes_serve_relative_paths_and_every_pipeline_root() {
        let rel = RelativeDir::new();
        let (config, models, state_path) = pipelines_project(&rel.0, true);
        let state = pinned_server(models, config, &state_path);
        wait_compiled(&state).await;
        let base = spawn_router(Arc::clone(&state)).await;
        let cwd = std::env::current_dir().unwrap().display().to_string();

        let resp = reqwest::get(format!("{base}/api/v1/lint")).await.unwrap();
        assert_eq!(resp.status(), 200);
        let text = resp.text().await.unwrap();
        assert!(!text.contains(&cwd), "{text}");
        // The served bytes must equal the same computation the route runs.
        // The body is compared as text and never deserialized.
        let expected = {
            let config =
                rocky_core::config::load_optional_project_config(state.config_path.as_deref())
                    .unwrap();
            let roots = crate::commands::served_model_roots(
                config.as_ref(),
                state.config_path.as_deref(),
                &state.models_dir,
                state.models_dir_is_explicit,
            );
            let lint_config = config.map(|config| config.lint).unwrap_or_default();
            let root = std::path::absolute(served_project_root(&state)).unwrap();
            crate::commands::lint_report(&lint_config, &roots, &root).unwrap()
        };
        assert_eq!(text, reference_bytes(&expected));
        let files: std::collections::BTreeSet<&str> =
            expected.findings.iter().map(|f| f.file.as_str()).collect();
        assert!(files.contains("other/extra.sql"), "{files:?}");
        assert!(expected.files_checked >= 4, "{expected:?}");
        assert!(
            files
                .iter()
                .all(|f| !f.starts_with('/') && !f.starts_with('.')),
            "{files:?}"
        );

        let resp = reqwest::get(format!("{base}/api/v1/catalog"))
            .await
            .unwrap();
        assert_eq!(resp.status(), 200);
        let text = resp.text().await.unwrap();
        assert!(!text.contains(&cwd), "{text}");
        assert!(text.contains("\"model_name\": \"extra\""), "{text}");
        assert!(text.contains("\"description\": \"the extra id\""), "{text}");

        for path in ["/api/v1/packages", "/api/v1/hooks", "/api/v1/retention"] {
            let resp = reqwest::get(format!("{base}{path}")).await.unwrap();
            assert_eq!(resp.status(), 200, "{path}");
            assert!(!resp.text().await.unwrap().contains(&cwd), "{path}");
        }

        // An error names no absolute path either.
        std::fs::write(
            state.config_path.as_ref().unwrap(),
            "this is [not valid toml",
        )
        .unwrap();
        let resp = reqwest::get(format!("{base}/api/v1/lint")).await.unwrap();
        assert_eq!(resp.status(), 500);
        let err: ErrorEnvelope = resp.json().await.unwrap();
        assert_eq!(err.code, "config_invalid");
        assert!(!err.message.contains(&cwd), "{}", err.message);
    }

    /// `GET /api/v1/compile` reads every transformation pipeline's folder
    /// when no `--models` was named, like the server's own compile and
    /// `GET /api/v1/lint`. One folder alone would let a clean `models/` hide
    /// an error in the second pipeline's folder (#2860).
    #[tokio::test]
    async fn compile_route_covers_every_pipeline_folder() {
        let rel = RelativeDir::new();
        let (config, models, state_path) = pipelines_project(&rel.0, true);
        let state = pinned_server(models, config, &state_path);
        wait_compiled(&state).await;
        let served = state
            .compile_result
            .read()
            .await
            .as_ref()
            .map(|r| r.project.models.len())
            .unwrap();
        let base = spawn_router(Arc::clone(&state)).await;

        let resp = reqwest::get(format!("{base}/api/v1/compile"))
            .await
            .unwrap();
        assert_eq!(resp.status(), 200);
        let out: serde_json::Value = resp.json().await.unwrap();
        let models = out["models"].as_u64().unwrap() as usize;
        assert_eq!(models, served, "{out}");
        // `other/` holds `extra`; `models/` alone would miss it.
        let only_models_dir = std::fs::read_dir(state.models_dir.clone())
            .unwrap()
            .filter(|e| {
                e.as_ref()
                    .unwrap()
                    .path()
                    .extension()
                    .is_some_and(|x| x == "sql")
            })
            .count();
        assert!(models > only_models_dir, "{models} vs {only_models_dir}");
    }

    /// With no `rocky.toml` the routes answer as the CLI does: the catalog
    /// has an `unknown` project and config hash, lint reads the models
    /// directory, hooks and packages are empty.
    #[tokio::test]
    async fn pure_read_routes_serve_a_project_with_no_config() {
        let rel = RelativeDir::new();
        let (_config, models, state_path) = pipelines_project(&rel.0, false);
        let state = pinned_server(models, None, &state_path);
        wait_compiled(&state).await;
        let base = spawn_router(Arc::clone(&state)).await;

        let resp = reqwest::get(format!("{base}/api/v1/lint")).await.unwrap();
        assert_eq!(resp.status(), 200);
        let lint: serde_json::Value = resp.json().await.unwrap();
        assert!(lint["files_checked"].as_u64().unwrap() >= 3);
        assert!(
            lint["findings"]
                .as_array()
                .unwrap()
                .iter()
                .all(|f| f["file"].as_str().unwrap().starts_with("models/")),
            "{lint}"
        );

        let resp = reqwest::get(format!("{base}/api/v1/catalog"))
            .await
            .unwrap();
        assert_eq!(resp.status(), 200);
        let catalog: serde_json::Value = resp.json().await.unwrap();
        assert_eq!(catalog["project_name"], "unknown");
        assert_eq!(catalog["config_hash"], "unknown");

        let resp = reqwest::get(format!("{base}/api/v1/hooks")).await.unwrap();
        assert_eq!(resp.status(), 200);
        let hooks: serde_json::Value = resp.json().await.unwrap();
        assert_eq!(hooks["total"], 0);
    }

    /// A models directory with no parent (`models`) has the working directory
    /// as its project root, and a relative root is never replaced inside a
    /// message: only absolute forms are scrubbed.
    #[tokio::test]
    async fn scrubbing_replaces_absolute_roots_only() {
        let state = ServerState::new(PathBuf::from("models"), None, None);
        assert_eq!(served_project_root(&state), PathBuf::from("."));
        let cwd = std::env::current_dir().unwrap().display().to_string();
        let message = format!("reading models/a.sql under {cwd}/. and {cwd}/models failed");
        assert_eq!(
            scrubbed_message(&message, &state),
            "reading models/a.sql under . and . failed"
        );
    }

    /// `/catalog` and `/gc/derivable` open the store through the funnel
    /// (`with_store`), once per request, with the request-scoped cache budget.
    /// This probes those two routes only. It does not count opens made
    /// outside the funnel.
    #[tokio::test]
    async fn catalog_and_gc_open_the_store_through_the_request_scoped_funnel() {
        let dir = tempfile::tempdir().unwrap();
        let (state, _root, _config, state_path) = pure_routes_fixture(dir.path());
        wait_compiled(&state).await;
        let base = spawn_router(state).await;
        for path in ["/api/v1/catalog", "/api/v1/gc/derivable"] {
            let before = crate::commands::open_probe::budgets_for(&state_path).len();
            let resp = reqwest::get(format!("{base}{path}")).await.unwrap();
            assert_eq!(resp.status(), 200, "{path}");
            let opens = crate::commands::open_probe::budgets_for(&state_path);
            assert_eq!(
                opens.len(),
                before + 1,
                "{path} opened the store off the funnel"
            );
            assert_eq!(
                opens.last(),
                Some(&crate::commands::StoreBudget::RequestScoped),
                "{path}"
            );
        }
    }

    /// A store another handle holds is `503 engine_busy` on `/catalog` and
    /// `/gc/derivable`, never a catalog with unknown run fields or an empty
    /// report.
    #[tokio::test]
    async fn catalog_and_gc_answer_503_on_a_busy_store() {
        let dir = tempfile::tempdir().unwrap();
        let (state, _root, _config, state_path) = pure_routes_fixture(dir.path());
        wait_compiled(&state).await;
        let held = {
            let _gate = store_gate(&state).await;
            rocky_core::state::StateStore::open(&state_path).unwrap()
        };
        let base = spawn_router(state).await;
        for path in ["/api/v1/catalog", "/api/v1/gc/derivable"] {
            let resp = reqwest::get(format!("{base}{path}")).await.unwrap();
            assert_eq!(resp.status(), 503, "{path}");
            let err: ErrorEnvelope = resp.json().await.unwrap();
            assert_eq!(err.code, "engine_busy", "{path}");
        }
        drop(held);
    }

    /// An absent state file is `200` on the two store-backed routes, and the
    /// request creates no file.
    #[tokio::test]
    async fn catalog_and_gc_do_not_create_an_absent_state_file() {
        let dir = tempfile::tempdir().unwrap();
        let (state, _root, config, _state_path) = pure_routes_fixture(dir.path());
        let absent = dir.path().join("absent-state.redb");
        let other = pinned_server(state.models_dir.clone(), Some(config), &absent);
        wait_compiled(&other).await;
        assert!(!absent.exists(), "the compile created the state file");
        let base = spawn_router(other).await;
        for path in ["/api/v1/catalog", "/api/v1/gc/derivable"] {
            let resp = reqwest::get(format!("{base}{path}")).await.unwrap();
            assert_eq!(resp.status(), 200, "{path}");
            assert!(!absent.exists(), "{path} created the state file");
        }
    }

    /// A config that does not parse is `config_invalid` on every route that
    /// reads it, an unknown `[lint]` rule too, and no message names an
    /// absolute path. A lockfile that does not parse is `internal_error`.
    #[tokio::test]
    async fn pure_read_routes_error_wiring() {
        let dir = tempfile::tempdir().unwrap();
        let (state, root, config, _state_path) = pure_routes_fixture(dir.path());
        wait_compiled(&state).await;
        let base = spawn_router(Arc::clone(&state)).await;

        std::fs::write(root.join("rocky-packages.lock"), "this is [not valid toml").unwrap();
        let resp = reqwest::get(format!("{base}/api/v1/packages"))
            .await
            .unwrap();
        assert_eq!(resp.status(), 500);
        let err: ErrorEnvelope = resp.json().await.unwrap();
        assert_eq!(err.code, "internal_error");
        assert!(
            !err.message.contains(dir.path().to_str().unwrap()),
            "{}",
            err.message
        );

        std::fs::write(&config, "this is [not valid toml").unwrap();
        for path in [
            "/api/v1/catalog",
            "/api/v1/hooks",
            "/api/v1/gc/derivable",
            "/api/v1/lint",
        ] {
            let resp = reqwest::get(format!("{base}{path}")).await.unwrap();
            assert_eq!(resp.status(), 500, "{path}");
            let err: ErrorEnvelope = resp.json().await.unwrap();
            assert_eq!(err.code, "config_invalid", "{path}");
            assert!(
                !err.message.contains(dir.path().to_str().unwrap()),
                "{path}: {}",
                err.message
            );
        }

        std::fs::write(
            &config,
            "[adapter]\ntype = \"duckdb\"\npath = \"x.duckdb\"\n\n\
             [pipeline.p]\ntype = \"transformation\"\nmodels = \"models/**\"\n\n\
             [pipeline.p.target.governance]\nauto_create_schemas = true\n\n\
             [lint]\ndisable = [\"S999\"]\n",
        )
        .unwrap();
        let resp = reqwest::get(format!("{base}/api/v1/lint")).await.unwrap();
        assert_eq!(resp.status(), 500);
        let err: ErrorEnvelope = resp.json().await.unwrap();
        assert_eq!(err.code, "config_invalid");
        // The value the config wrote is not echoed; the section still is.
        assert!(!err.message.contains("S999"), "{}", err.message);
        assert!(err.message.contains("lint"), "{}", err.message);
    }

    // --- /review ---

    /// A project with two pending escalations, one reviewed plan, and one
    /// decision-only ledger row (a plan id with no plan file). Returns the
    /// root, config, state path, and the three plan ids in that order:
    /// pending A, pending B, reviewed C.
    fn review_fixture(dir: &std::path::Path) -> (PathBuf, PathBuf, PathBuf, [String; 3]) {
        use crate::commands::review::{record_plan_review_escalation, write_test_review_marker};
        use crate::plan_store::{PlanKind, write_plan};
        use rocky_core::config::{PolicyCapability, PolicyPrincipal};

        let (root, config, state_path) = crate::commands::product::tests::api_fixture_project(dir);
        let plan = |tag: &str| {
            write_plan(
                &root,
                PlanKind::Run,
                &serde_json::json!({ "models": [tag] }),
            )
            .expect("plan written")
        };
        let a = plan("orders");
        let b = plan("customers");
        let c = plan("revenue");
        for (plan_id, model, capability) in [
            (&a, "orders", PolicyCapability::SchemaChangeAdditive),
            (&b, "customers", PolicyCapability::SchemaChangeBreaking),
            (&c, "revenue", PolicyCapability::SchemaChangeAdditive),
        ] {
            record_plan_review_escalation(
                &state_path,
                plan_id,
                PolicyPrincipal::Agent,
                &rocky_core::config::PrincipalRef::unnamed(),
                capability,
                model,
                // These fixtures model an ORDINARY row, whose `model` is
                // already the graph key — no separate model set.
                Vec::new(),
                "test escalation",
            );
        }
        // C is signed off, so it leaves the queue but keeps a status.
        write_test_review_marker(&root, &c);
        // A decision-only row: a plan id no file backs, counted, not listed.
        record_plan_review_escalation(
            &state_path,
            &"0".repeat(64),
            PolicyPrincipal::Agent,
            &rocky_core::config::PrincipalRef::unnamed(),
            PolicyCapability::Apply,
            "ghost",
            Vec::new(),
            "decision-only custody row",
        );
        (root, config, state_path, [a, b, c])
    }

    /// Strip the two clock-derived fields from every pending entry and return
    /// their `staleness_seconds` values, so two payloads taken a moment apart
    /// can be compared exactly on everything else.
    ///
    /// Works on the pretty-printed text, so no response body goes through a
    /// deserializer. A pending entry's fields sit at six spaces of indent.
    fn without_clock(text: &str) -> (String, Vec<i64>) {
        const STALENESS: &str = "      \"staleness_seconds\": ";
        let staleness = text
            .lines()
            .filter_map(|line| line.strip_prefix(STALENESS))
            .map(|rest| rest.trim_end_matches(',').parse::<i64>().expect("integer"))
            .collect();
        (
            without_lines(text, &[STALENESS, "      \"score\":"]),
            staleness,
        )
    }

    /// `/review/queue` answers with the CLI's bytes for the same project,
    /// modulo the clock: every field equal except `staleness_seconds` and
    /// `score`, and the staleness values within five seconds.
    #[tokio::test]
    async fn review_queue_matches_the_cli_modulo_the_clock() {
        let dir = tempfile::tempdir().unwrap();
        let (root, config, state_path, [a, b, c]) = review_fixture(dir.path());
        let state = pinned_server(root.join("models"), Some(config.clone()), &state_path);
        let base = spawn_router(Arc::clone(&state)).await;

        let resp = reqwest::get(format!("{base}/api/v1/review/queue"))
            .await
            .unwrap();
        assert_eq!(resp.status(), 200);
        let text = resp.text().await.unwrap();
        let expected = {
            let _gate = store_gate(&state).await;
            compute_review_queue(&root, &config, &state_path, &root.join("models")).unwrap()
        };
        assert_eq!(expected.total, 2, "{text}");
        assert_eq!(expected.excluded_non_plan_rows, 1);
        let listed: Vec<&str> = expected
            .pending
            .iter()
            .map(|e| e.plan_id.as_str())
            .collect();
        assert!(listed.contains(&a.as_str()) && listed.contains(&b.as_str()));
        assert!(
            !listed.contains(&c.as_str()),
            "a reviewed plan leaves the queue"
        );
        // Pretty-printed with a trailing newline, like every canonical route.
        assert!(text.ends_with("}\n"), "{text}");

        let (served_text, served_stale) = without_clock(&text);
        let (expected_text, expected_stale) = without_clock(&reference_bytes(&expected));
        assert_eq!(served_stale.len(), expected.pending.len(), "{text}");
        assert_eq!(served_text, expected_text);
        for (s, e) in served_stale.iter().zip(&expected_stale) {
            assert!((s - e).abs() <= 5, "staleness drifted: {s} vs {e}");
        }
    }

    /// `GET /retention?drift=true`: only models that declare a policy, never
    /// cached. DuckDB has no probe, so its database is never opened (a missing
    /// file is not created, not even refused) and `warehouse_days` stays absent.
    #[cfg(feature = "duckdb")]
    #[tokio::test]
    async fn retention_drift_lists_declared_models_and_never_opens_duckdb() {
        let dir = tempfile::tempdir().unwrap();
        let (state, root, config, _state_path) = pure_routes_fixture(dir.path());
        // The fixture's relative `x.duckdb` resolves against the process
        // working directory; pin it inside the temp project.
        let database = root.join("x.duckdb");
        let text = std::fs::read_to_string(&config).unwrap();
        std::fs::write(
            &config,
            text.replace(
                "path = \"x.duckdb\"",
                &format!("path = \"{}\"", database.display()),
            ),
        )
        .unwrap();
        wait_compiled(&state).await;
        let base = spawn_router(state).await;

        let resp = reqwest::get(format!("{base}/api/v1/retention?drift=true"))
            .await
            .unwrap();
        assert_eq!(resp.status(), 200);
        assert_eq!(resp.headers()["cache-control"], "no-store");
        assert!(!database.exists(), "a no-probe adapter was opened");
        let drift: serde_json::Value = resp.json().await.unwrap();
        let rows = drift["models"].as_array().unwrap();
        assert_eq!(rows.len(), 1, "{drift}");
        assert_eq!(rows[0]["model"], "raw_orders");
        assert_eq!(rows[0]["configured_days"], 90);
        assert!(rows[0].get("warehouse_days").is_none());
        let resp = reqwest::get(format!("{base}/api/v1/retention?drift=true&model=no_such"))
            .await
            .unwrap();
        assert_eq!(resp.status(), 404);
    }

    /// A project whose pipeline names a REMOTE adapter, so the samples route's
    /// consent gate is the thing under test rather than DuckDB's exemption.
    /// The gate runs before any compile and before the adapter is built, so
    /// this needs no credentials and reaches no warehouse.
    fn remote_adapter_project(dir: &std::path::Path) -> (PathBuf, PathBuf, PathBuf) {
        let root = dir.join("remote");
        std::fs::create_dir_all(root.join("models")).unwrap();
        let config = root.join("rocky.toml");
        std::fs::write(
            &config,
            "[adapter]\ntype = \"databricks\"\nhost = \"example.invalid\"\n\
             http_path = \"/sql/1.0/warehouses/x\"\ntoken = \"unused\"\n\n\
             [pipeline.main]\ntype = \"transformation\"\nmodels = \"models/**\"\n\n\
             [pipeline.main.target.governance]\nauto_create_schemas = true\n",
        )
        .unwrap();
        let state_path = root.join("models/.rocky-state.redb");
        (root, config, state_path)
    }

    /// The samples route's three refusals that need no warehouse: the row cap,
    /// the consent gate on a remote adapter, and an unknown model.
    #[tokio::test]
    async fn samples_refuses_a_bad_limit_a_missing_consent_and_an_unknown_model() {
        let dir = tempfile::tempdir().unwrap();
        let (root, config, state_path) = remote_adapter_project(dir.path());
        let base = spawn_router(pinned_server(
            root.join("models"),
            Some(config),
            &state_path,
        ))
        .await;
        let client = reqwest::Client::new();

        // The cap is checked before anything else, so it answers even on a
        // project whose adapter would refuse.
        for limit in ["0", "501", "100000"] {
            let resp = client
                .get(format!("{base}/api/v1/models/orders/rows?limit={limit}"))
                .send()
                .await
                .unwrap();
            assert_eq!(resp.status(), 400, "limit={limit}");
            let err: ErrorEnvelope = resp.json().await.unwrap();
            assert_eq!(err.code, "bad_request", "limit={limit}");
        }

        // A remote adapter without the consent header is refused BEFORE the
        // compile, so an unknown model still answers 403 rather than 404 —
        // which is the proof that the gate runs first.
        let resp = client
            .get(format!("{base}/api/v1/models/orders/rows"))
            .send()
            .await
            .unwrap();
        let status = resp.status();
        let err: ErrorEnvelope = resp.json().await.unwrap();
        assert_eq!(status, 403, "{}: {}", err.code, err.message);
        assert_eq!(err.code, "warehouse_gated");

        // Consent is exactly the literal `true`, case-insensitively. With it the
        // request gets past the gate and fails later, on the project; without
        // it the gate refuses first, whatever else is wrong.
        for (value, consents) in [
            ("true", true),
            ("TRUE", true),
            ("false", false),
            ("1", false),
        ] {
            let resp = client
                .get(format!("{base}/api/v1/models/orders/rows"))
                .header("x-rocky-allow-warehouse", value)
                .send()
                .await
                .unwrap();
            if consents {
                assert_ne!(resp.status(), 403, "consent header {value:?} was ignored");
            } else {
                assert_eq!(resp.status(), 403, "consent header {value:?} was accepted");
            }
        }
    }

    /// #1816. The sample deadline could not fire during the compile. Config
    /// loading and the compiler run inside `compute_preview_rows` are
    /// synchronous, and a Tokio timeout is checked only between polls, so a
    /// compile that took a minute held the request, a runtime worker and the
    /// sample permit for the minute, and `504 sample_timeout` was never sent
    /// at 30 seconds. The blocking stage now runs on the blocking pool, where
    /// the deadline can be observed; the permit rides with it, so a compile
    /// the route stopped waiting for still keeps a second sample out until it
    /// returns.
    ///
    /// A test hook holds the blocking stage for longer than the deadline. The
    /// clock is the discriminator: on the pre-fix shape the answer arrives
    /// after the whole hold, not after the deadline.
    #[tokio::test]
    async fn the_sample_deadline_fires_during_a_slow_compile_and_the_permit_outlives_it() {
        use std::time::{Duration, Instant};

        let dir = tempfile::tempdir().unwrap();
        let (root, config, state_path) = remote_adapter_project(dir.path());
        let hold = Duration::from_millis(1500);
        *crate::commands::PREPARE_HOLD_FOR_TEST.lock().unwrap() = Some((config.clone(), hold));
        let state = pinned_server(root.join("models"), Some(config), &state_path);
        state.set_sample_timeout(Duration::from_millis(100));
        let base = spawn_router(Arc::clone(&state)).await;
        let client = reqwest::Client::new();

        let started = Instant::now();
        let resp = client
            .get(format!("{base}/api/v1/models/orders/rows"))
            .header("x-rocky-allow-warehouse", "true")
            .send()
            .await
            .unwrap();
        let elapsed = started.elapsed();
        assert_eq!(resp.status(), 504, "answered after {elapsed:?}");
        let err: ErrorEnvelope = resp.json().await.unwrap();
        assert_eq!(err.code, "sample_timeout");
        assert!(
            elapsed < hold,
            "the deadline waited for the compile: answered after {elapsed:?}, \
             and the compile holds for {hold:?}"
        );

        // The compile the route stopped waiting for still holds the permit,
        // so a second sample is refused rather than compiled beside it...
        let second = client
            .get(format!("{base}/api/v1/models/orders/rows"))
            .header("x-rocky-allow-warehouse", "true")
            .send()
            .await
            .unwrap();
        assert_eq!(second.status(), 503);
        let err: ErrorEnvelope = second.json().await.unwrap();
        assert_eq!(err.code, "engine_busy");

        // ...and releases it when the compile returns, not never.
        let deadline = Instant::now() + Duration::from_secs(10);
        while state.warehouse_samples.available_permits() == 0 {
            assert!(
                Instant::now() < deadline,
                "the permit never came back after the orphaned compile"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// #2987. A sample the route stopped waiting for leaves its query running,
    /// and the query holds the DuckDB lease. The permit stays with it, so the
    /// next read is told the engine is busy instead of colliding with the
    /// lease as `InUseInProcess`.
    #[cfg(feature = "duckdb")]
    #[tokio::test]
    async fn a_timed_out_sample_query_keeps_the_lane_until_it_releases_the_database() {
        use std::time::{Duration, Instant};

        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_path_buf();
        std::fs::create_dir_all(root.join("models")).unwrap();
        let database = root.join("w.duckdb");
        rocky_duckdb::DuckDbConnector::open(&database).unwrap();
        let config = root.join("rocky.toml");
        std::fs::write(
            &config,
            format!(
                "[adapter]\ntype = \"duckdb\"\npath = '{}'\n\n\
                 [pipeline.main]\ntype = \"transformation\"\nmodels = \"models/**\"\n\n\
                 [pipeline.main.target.governance]\nauto_create_schemas = true\n",
                database.display()
            ),
        )
        .unwrap();
        std::fs::write(root.join("models/orders.sql"), "SELECT 1 AS id\n").unwrap();
        std::fs::write(
            root.join("models/orders.toml"),
            "name = \"orders\"\n[target]\ncatalog = \"w\"\nschema = \"main\"\ntable = \"orders\"\n",
        )
        .unwrap();

        let hold = Duration::from_millis(3000);
        *crate::commands::QUERY_HOLD_FOR_TEST.lock().unwrap() = Some((config.clone(), hold));
        let state_path = root.join("models/.rocky-state.redb");
        let state = pinned_server(root.join("models"), Some(config), &state_path);
        state.set_sample_timeout(Duration::from_millis(1000));
        let base = spawn_router(Arc::clone(&state)).await;
        wait_compiled(&state).await;

        let (status, _, body) = get_text(format!("{base}/api/v1/models/orders/rows")).await;
        assert_eq!(status, 504, "{body}");

        let (status, _, body) = get_text(format!("{base}/api/v1/estimate")).await;
        assert_eq!(status, 503, "{body}");
        assert!(body.contains("\"engine_busy\""), "{body}");

        // The query ends, the lease goes, and the next read opens the file.
        let deadline = Instant::now() + Duration::from_secs(10);
        while state.warehouse_samples.available_permits() == 0 {
            assert!(Instant::now() < deadline, "the permit never came back");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        state.set_sample_timeout(Duration::from_secs(30));
        let (status, _, body) = get_text(format!("{base}/api/v1/estimate")).await;
        assert_eq!(status, 200, "{body}");
    }

    /// One sample at a time: the second is refused at once, with `Retry-After`,
    /// rather than queued behind a call that may run the full 30 seconds.
    #[tokio::test]
    async fn a_second_concurrent_sample_is_refused_immediately_with_retry_after() {
        let dir = tempfile::tempdir().unwrap();
        let (root, config, state_path) = remote_adapter_project(dir.path());
        let state = pinned_server(root.join("models"), Some(config), &state_path);
        let held = Arc::clone(&state.warehouse_samples)
            .try_acquire_owned()
            .expect("the permit starts free");
        let base = spawn_router(state).await;

        let resp = reqwest::Client::new()
            .get(format!("{base}/api/v1/models/orders/rows"))
            .header("x-rocky-allow-warehouse", "true")
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 503);
        assert_eq!(
            resp.headers()
                .get("retry-after")
                .and_then(|v| v.to_str().ok()),
            Some("5"),
            "a refusal the caller should retry carries how long to wait"
        );
        let err: ErrorEnvelope = resp.json().await.unwrap();
        assert_eq!(err.code, "engine_busy");
        drop(held);
    }

    /// The diff answers the bytes `compute_review` produces for the same plan,
    /// and refuses a plan whose kind is never review-gated with the CLI's own
    /// reason. The fixture is not a git repository, so the base compile finds
    /// no `HEAD` and the findings come back absent — which both sides report
    /// identically, and which is the parity under test.
    #[tokio::test]
    async fn review_diff_matches_the_core_and_refuses_an_ungated_kind() {
        use crate::plan_store::{PlanKind, write_plan};

        let dir = tempfile::tempdir().unwrap();
        let (root, config, state_path, [human_authored, ..]) = review_fixture(dir.path());
        // An AI-authored plan is review-gated by kind; the fixture's own plans
        // are `Run` with the default human principal, which is not.
        let gated = write_plan(
            &root,
            PlanKind::AiAuthored,
            &serde_json::json!({ "models": ["orders"] }),
        )
        .expect("plan written");
        let state = pinned_server(root.join("models"), Some(config.clone()), &state_path);
        let base = spawn_router(Arc::clone(&state)).await;

        let resp = reqwest::get(format!("{base}/api/v1/review/{gated}"))
            .await
            .unwrap();
        assert_eq!(resp.status(), 200);
        let text = resp.text().await.unwrap();
        let expected = {
            let _gate = store_gate(&state).await;
            crate::commands::compute_review(&root, &config, &gated, "HEAD", None)
                .await
                .expect("the core computes the same diff")
        };
        assert_eq!(text, reference_bytes(&expected));
        assert!(!expected.approved, "the route must never approve");

        // A kind the review flow does not gate: the CLI refuses it, so the
        // route answers 409 rather than pretending there is a diff.
        let resp = reqwest::get(format!("{base}/api/v1/review/{human_authored}"))
            .await
            .unwrap();
        assert_eq!(resp.status(), 409);
        let err: ErrorEnvelope = resp.json().await.unwrap();
        assert_eq!(err.code, "plan_not_reviewable");
    }

    /// The route's core must review an AI plan even when the fixture has no
    /// model sources, and report the conditional DROP set explicitly.
    #[tokio::test]
    async fn review_diff_core_accepts_an_empty_model_tree() -> anyhow::Result<()> {
        use crate::plan_store::{PlanKind, write_plan};

        let dir = tempfile::tempdir()?;
        let (root, config, _, _) = review_fixture(dir.path());
        let plan_id = write_plan(
            &root,
            PlanKind::AiAuthored,
            &serde_json::json!({ "models": ["orders"] }),
        )?;
        let review =
            crate::commands::compute_review(&root, &config, &plan_id, "HEAD", None).await?;
        assert!(!review.approved);
        assert_eq!(
            serde_json::to_value(&review)?["conditional_drops"],
            serde_json::json!([])
        );
        Ok(())
    }

    /// The review diff refuses the same two shapes the status route does, and
    /// a 404 must not create the plans directory — `read_plan` would.
    #[tokio::test]
    async fn review_diff_refuses_unknown_plans_without_creating_anything() {
        let dir = tempfile::tempdir().unwrap();
        let (root, config, state_path, _) = review_fixture(dir.path());
        let plans_dir = root.join(".rocky/plans");
        let before: Vec<_> = std::fs::read_dir(&plans_dir)
            .map(|entries| entries.filter_map(Result::ok).map(|e| e.path()).collect())
            .unwrap_or_default();
        let base = spawn_router(pinned_server(
            root.join("models"),
            Some(config),
            &state_path,
        ))
        .await;

        for shape in ["not-hex", &"f".repeat(64), &"A".repeat(64)] {
            let resp = reqwest::get(format!("{base}/api/v1/review/{shape}"))
                .await
                .unwrap();
            assert_eq!(resp.status(), 404, "{shape}");
            let err: ErrorEnvelope = resp.json().await.unwrap();
            assert_eq!(err.code, "plan_not_found", "{shape}");
        }

        let after: Vec<_> = std::fs::read_dir(&plans_dir)
            .map(|entries| entries.filter_map(Result::ok).map(|e| e.path()).collect())
            .unwrap_or_default();
        assert_eq!(before, after, "a 404 wrote to the plans directory");
    }

    /// A plan file that does not parse is a `500` whose message names no
    /// local path, even under a project directory with a space in it.
    #[tokio::test]
    async fn review_diff_of_a_corrupt_plan_names_no_local_path() {
        let dir = tempfile::tempdir().unwrap();
        let spaced = dir.path().join("with space");
        std::fs::create_dir_all(&spaced).unwrap();
        let (root, config, state_path, _) = review_fixture(&spaced);
        let plans_dir = root.join(".rocky/plans");
        std::fs::create_dir_all(&plans_dir).unwrap();
        let plan_id = "a".repeat(64);
        std::fs::write(plans_dir.join(format!("{plan_id}.json")), "{ not json").unwrap();
        let base = spawn_router(pinned_server(
            root.join("models"),
            Some(config),
            &state_path,
        ))
        .await;
        let resp = reqwest::get(format!("{base}/api/v1/review/{plan_id}"))
            .await
            .unwrap();
        assert_eq!(resp.status(), 500);
        let body = resp.text().await.unwrap();
        assert!(body.contains("is not valid JSON"), "{body}");
        let real = std::fs::canonicalize(dir.path()).unwrap();
        for local in [dir.path(), real.as_path()] {
            assert!(!body.contains(&local.display().to_string()), "{body}");
        }
        assert!(!body.contains("space"), "the path's tail leaked: {body}");
    }

    /// The diff permit admits one caller; a second waits and is then refused
    /// with `Retry-After`, never queued indefinitely.
    #[tokio::test]
    async fn a_second_concurrent_review_diff_is_refused_after_its_wait() {
        use crate::plan_store::{PlanKind, write_plan};

        let dir = tempfile::tempdir().unwrap();
        let (root, config, state_path, _) = review_fixture(dir.path());
        // A plan the route would otherwise answer 200 for, so the 503 below is
        // the permit refusing and not the reviewability guard.
        let a = write_plan(
            &root,
            PlanKind::AiAuthored,
            &serde_json::json!({ "models": ["orders"] }),
        )
        .expect("plan written");
        let state = pinned_server(root.join("models"), Some(config), &state_path);
        let held = Arc::clone(&state.review_diffs)
            .try_acquire_owned()
            .expect("the permit starts free");
        let base = spawn_router(state).await;

        let started = std::time::Instant::now();
        let resp = reqwest::get(format!("{base}/api/v1/review/{a}"))
            .await
            .unwrap();
        assert_eq!(resp.status(), 503);
        assert!(
            started.elapsed() >= REVIEW_DIFF_WAIT,
            "the caller was refused before its wait elapsed"
        );
        assert_eq!(
            resp.headers()
                .get("retry-after")
                .and_then(|v| v.to_str().ok()),
            Some("2"),
        );
        let err: ErrorEnvelope = resp.json().await.unwrap();
        assert_eq!(err.code, "engine_busy");
        drop(held);
    }

    /// Both live-compute routes are advertised, so an embedder can feature-
    /// detect them instead of probing.
    #[tokio::test]
    async fn meta_advertises_the_live_compute_capabilities() {
        let base = spawn_router(test_state()).await;
        let meta: serde_json::Value = reqwest::get(format!("{base}/api/v1/meta"))
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let caps = meta["capabilities"].as_array().unwrap();
        for capability in ["review_diff", "samples"] {
            assert!(
                caps.iter().any(|c| c == capability),
                "missing {capability}: {caps:?}"
            );
        }
    }

    /// `/review/{plan_id}/status` answers with the CLI's bytes for a pending
    /// and a reviewed plan, and the three refusals carry their codes.
    #[tokio::test]
    async fn review_status_matches_the_cli_and_refuses_with_its_codes() {
        let dir = tempfile::tempdir().unwrap();
        let (root, config, state_path, [a, _b, c]) = review_fixture(dir.path());
        let base = spawn_router(pinned_server(
            root.join("models"),
            Some(config),
            &state_path,
        ))
        .await;

        for (plan_id, reviewed) in [(&a, false), (&c, true)] {
            let resp = reqwest::get(format!("{base}/api/v1/review/{plan_id}/status"))
                .await
                .unwrap();
            assert_eq!(resp.status(), 200, "{plan_id}");
            let text = resp.text().await.unwrap();
            let expected =
                compute_review_status_with_approver(&root, &state_path, plan_id).unwrap();
            assert_eq!(text, reference_bytes(&expected));
            assert_eq!(expected.reviewed, reviewed, "{plan_id}");
        }

        // Not a plan id at all, and a well-formed id with no plan file.
        for shape in ["not-hex", "..%2F..", &"f".repeat(64)] {
            let resp = reqwest::get(format!("{base}/api/v1/review/{shape}/status"))
                .await
                .unwrap();
            assert_eq!(resp.status(), 404, "{shape}");
            let err: ErrorEnvelope = resp.json().await.unwrap();
            assert!(
                err.code == "plan_not_found" || err.code == "route_not_found",
                "{shape}: {}",
                err.code
            );
        }

        // A marker that is not a review marker: the documented 409, with the
        // CLI's own reason in the message.
        let marker = crate::commands::apply::review_marker_path(&root, &a);
        std::fs::create_dir_all(marker.parent().unwrap()).unwrap();
        std::fs::write(&marker, b"not json").unwrap();
        let resp = reqwest::get(format!("{base}/api/v1/review/{a}/status"))
            .await
            .unwrap();
        assert_eq!(resp.status(), 409);
        let err: ErrorEnvelope = resp.json().await.unwrap();
        assert_eq!(err.code, "review_marker_malformed");
        assert!(err.message.contains("does not parse"), "{}", err.message);
    }

    /// Without a bound config there is no project root: the documented 503
    /// on both review routes.
    #[tokio::test]
    async fn review_routes_need_a_bound_config() {
        let base = spawn_router(test_state()).await;
        let id = "a".repeat(64);
        for path in [
            "/api/v1/review/queue".to_string(),
            format!("/api/v1/review/{id}/status"),
        ] {
            let resp = reqwest::get(format!("{base}{path}")).await.unwrap();
            assert_eq!(resp.status(), 503, "{path}");
            let err: ErrorEnvelope = resp.json().await.unwrap();
            assert_eq!(err.code, "engine_not_ready", "{path}");
        }
    }

    // --- The governor routes: brief, scorecard, custody ---

    /// The review fixture plus what the governor projections need: one run
    /// an hour ago that executed `orders`, and a decision-only `freeze:global`
    /// row half an hour ago. Both sit well inside every relative window.
    fn governor_fixture(dir: &std::path::Path) -> (PathBuf, PathBuf, PathBuf, [String; 3]) {
        use rocky_core::config::{PolicyCapability, PolicyEffect, PolicyPrincipal};
        use rocky_core::state::{
            ModelExecution, PolicyDecisionRecord, RunRecord, RunStatus, RunTrigger, SessionSource,
            StateStore,
        };

        let (root, config, state_path, plans) = review_fixture(dir);
        let now = chrono::Utc::now();
        let started = now - chrono::Duration::hours(1);
        let store = StateStore::open(&state_path).expect("store");
        store
            .record_run(&RunRecord {
                actor: None,
                model_decisions: Vec::new(),
                run_id: "run-orders-1".to_string(),
                started_at: started,
                finished_at: started + chrono::Duration::minutes(1),
                status: RunStatus::Success,
                models_executed: vec![ModelExecution {
                    failure: None,
                    reused_from_run_id: None,
                    row_count: None,
                    model_name: "orders".to_string(),
                    started_at: started,
                    finished_at: started + chrono::Duration::seconds(10),
                    duration_ms: 10_000,
                    rows_affected: Some(10),
                    status: "success".to_string(),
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
                }],
                trigger: RunTrigger::Manual,
                config_hash: "c".to_string(),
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
            })
            .expect("run recorded");
        store
            .record_policy_decision(&PolicyDecisionRecord {
                approval: None,
                seq: 0,
                keys_recorded: false,
                fail_closed: false,
                models: Vec::new(),
                timestamp: now - chrono::Duration::minutes(30),
                plan_id: "freeze:global".to_string(),
                principal: PolicyPrincipal::Human,
                capability: PolicyCapability::Apply,
                model: "*".to_string(),
                effect: PolicyEffect::Deny,
                rule_id: Some(0),
                reason: "test freeze".to_string(),
                verify_after: Vec::new(),
                auto_apply: None,
                principal_ref: None,
            })
            .expect("decision recorded");
        drop(store);
        (root, config, state_path, plans)
    }

    /// Strip the clock-derived fields of a digest and return its
    /// `generated_at` instant, so two digests a moment apart compare exactly
    /// on everything else.
    ///
    /// Works on the pretty-printed text: both keys are top-level.
    fn brief_without_clock(text: &str) -> (String, chrono::DateTime<chrono::Utc>) {
        let at = top_level_timestamp(text, "generated_at");
        (
            without_lines(text, &["  \"generated_at\":", "  \"since_timestamp\":"]),
            at,
        )
    }

    /// The instant in the top-level string field `key` of a pretty-printed
    /// body, read from its line. Panics when the key is absent.
    fn top_level_timestamp(text: &str, key: &str) -> chrono::DateTime<chrono::Utc> {
        let prefix = format!("  \"{key}\": \"");
        let raw = text
            .lines()
            .find_map(|line| line.strip_prefix(prefix.as_str()))
            .unwrap_or_else(|| panic!("no top-level `{key}` in {text}"))
            .trim_end_matches(',')
            .trim_end_matches('"');
        chrono::DateTime::parse_from_rfc3339(raw)
            .expect("rfc3339")
            .with_timezone(&chrono::Utc)
    }

    /// `/brief` answers with the CLI's bytes for each window, modulo the two
    /// clock fields, defaults to `7d`, never advances the cursor, and refuses
    /// an unknown window with the envelope.
    /// Sixty-four concurrent reads of the store-backed routes all answer
    /// `200`. Every one of them opens the store for the request, and redb's
    /// exclusive flock made two of this process's own reads race for it: the
    /// loser polled five times and answered `503 engine_busy`. The load test
    /// (`scripts/serve-ceiling.py`) measured that at two clients, so the
    /// in-process read queue exists; this pins it. Without the queue this
    /// test fails on the first run.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_store_reads_never_answer_busy() {
        let dir = tempfile::tempdir().unwrap();
        let (root, config, state_path, _) = governor_fixture(dir.path());
        let base = spawn_router(pinned_server(
            root.join("models"),
            Some(config),
            &state_path,
        ))
        .await;
        let routes = [
            "/api/v1/runs",
            "/api/v1/schedule",
            "/api/v1/audit",
            "/api/v1/products",
            "/api/v1/brief",
            "/api/v1/audit/scorecard",
        ];
        let client = reqwest::Client::new();
        let tasks: Vec<_> = (0..64)
            .map(|n| {
                let client = client.clone();
                let url = format!("{base}{}", routes[n % routes.len()]);
                tokio::spawn(async move {
                    let status = client.get(&url).send().await.unwrap().status().as_u16();
                    (url, status)
                })
            })
            .collect();
        let mut failed = Vec::new();
        for task in tasks {
            let (url, status) = task.await.unwrap();
            if status != 200 {
                failed.push((url, status));
            }
        }
        assert!(
            failed.is_empty(),
            "concurrent reads answered non-200: {failed:?}"
        );
    }

    #[tokio::test]
    async fn brief_matches_the_cli_modulo_the_clock_and_never_moves_the_cursor() {
        let dir = tempfile::tempdir().unwrap();
        let (root, config, state_path, _) = governor_fixture(dir.path());
        let state = pinned_server(root.join("models"), Some(config.clone()), &state_path);
        let base = spawn_router(Arc::clone(&state)).await;

        for (since, mode) in [
            ("last", BriefSince::Last),
            ("24h", BriefSince::Hours24),
            ("7d", BriefSince::Days7),
        ] {
            let resp = reqwest::get(format!("{base}/api/v1/brief?since={since}"))
                .await
                .unwrap();
            assert_eq!(resp.status(), 200, "{since}");
            let text = resp.text().await.unwrap();
            assert!(text.ends_with("}\n"), "{text}");
            assert!(
                text.lines()
                    .any(|l| l == format!("  \"since_mode\": \"{since}\",")),
                "{since}: {text}"
            );
            let expected = {
                let _gate = store_gate(&state).await;
                compute_brief(&root, &state_path, &config, mode, chrono::Utc::now()).unwrap()
            };
            assert_eq!(
                expected.runs.availability,
                crate::output::SectionAvailability::Available,
                "{since}"
            );
            assert_eq!(
                expected.escalations.availability,
                crate::output::SectionAvailability::Available,
                "{since}"
            );
            let (served_text, served_at) = brief_without_clock(&text);
            let (expected_text, expected_at) = brief_without_clock(&reference_bytes(&expected));
            assert_eq!(served_text, expected_text, "{since}");
            assert!(
                (expected_at - served_at).num_seconds().abs() <= 5,
                "{since}: generated_at drifted"
            );
        }

        // No query at all is the MCP tool's `7d`, not the CLI's `last`.
        let served = reqwest::get(format!("{base}/api/v1/brief"))
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        assert!(
            served.lines().any(|l| l == "  \"since_mode\": \"7d\","),
            "{served}"
        );

        // Three reads, one of them `last`: the cursor is still unset.
        let cursor = {
            let _gate = store_gate(&state).await;
            let store = rocky_core::state::StateStore::open_read_only(&state_path).unwrap();
            let cursor = store.get_last_brief_at().unwrap();
            drop(store);
            cursor
        };
        assert!(
            cursor.is_none(),
            "a read must never advance the brief cursor: {cursor:?}"
        );

        let resp = reqwest::get(format!("{base}/api/v1/brief?since=yesterday"))
            .await
            .unwrap();
        assert_eq!(resp.status(), 400);
        let err: ErrorEnvelope = resp.json().await.unwrap();
        assert_eq!(err.code, "bad_request");
        assert!(err.message.contains("yesterday"), "{}", err.message);
        assert!(err.remediation_hint.is_some());
    }

    /// `/audit/scorecard` answers with the CLI's bytes for every grouping,
    /// defaults to `principal` over `all`, differs only in `window_start` for
    /// a duration window, and refuses the two usage errors with the envelope.
    #[tokio::test]
    async fn scorecard_matches_the_cli_bytes_and_refuses_bad_queries() {
        let dir = tempfile::tempdir().unwrap();
        let (root, config, state_path, _) = governor_fixture(dir.path());
        let state = pinned_server(root.join("models"), Some(config), &state_path);
        let base = spawn_router(Arc::clone(&state)).await;

        for (by, dimension) in [
            ("principal", ScorecardDimension::Principal),
            ("rule", ScorecardDimension::Rule),
            ("scope", ScorecardDimension::Scope),
        ] {
            let resp = reqwest::get(format!("{base}/api/v1/audit/scorecard?by={by}&window=all"))
                .await
                .unwrap();
            assert_eq!(resp.status(), 200, "{by}");
            let text = resp.text().await.unwrap();
            let expected = {
                let _gate = store_gate(&state).await;
                compute_audit_scorecard(&state_path, dimension, Some("all")).unwrap()
            };
            assert_eq!(text, reference_bytes(&expected), "{by}");
            assert!(
                text.lines().any(|l| l == format!("  \"by\": \"{by}\",")),
                "{by}: {text}"
            );
            assert_eq!(
                expected.availability,
                crate::output::SectionAvailability::Available,
                "{by}"
            );
        }

        let text = reqwest::get(format!("{base}/api/v1/audit/scorecard"))
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        let expected = {
            let _gate = store_gate(&state).await;
            compute_audit_scorecard(&state_path, ScorecardDimension::Principal, None).unwrap()
        };
        assert_eq!(text, reference_bytes(&expected));

        let resp = reqwest::get(format!("{base}/api/v1/audit/scorecard?window=30d"))
            .await
            .unwrap();
        assert_eq!(resp.status(), 200);
        let served = resp.text().await.unwrap();
        let expected = {
            let _gate = store_gate(&state).await;
            compute_audit_scorecard(&state_path, ScorecardDimension::Principal, Some("30d"))
                .unwrap()
        };
        let expected_text = reference_bytes(&expected);
        let served_start = top_level_timestamp(&served, "window_start");
        let expected_start = top_level_timestamp(&expected_text, "window_start");
        assert_eq!(
            without_lines(&served, &["  \"window_start\":"]),
            without_lines(&expected_text, &["  \"window_start\":"])
        );
        assert!((expected_start - served_start).num_seconds().abs() <= 5);

        for query in ["by=team", "window=fortnight"] {
            let resp = reqwest::get(format!("{base}/api/v1/audit/scorecard?{query}"))
                .await
                .unwrap();
            assert_eq!(resp.status(), 400, "{query}");
            let err: ErrorEnvelope = resp.json().await.unwrap();
            assert_eq!(err.code, "bad_request", "{query}");
            assert!(err.remediation_hint.is_some(), "{query}");
        }
        // The window refusal carries the CLI's own message.
        let err: ErrorEnvelope =
            reqwest::get(format!("{base}/api/v1/audit/scorecard?window=fortnight"))
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
        assert!(err.message.contains("fortnight"), "{}", err.message);
    }

    /// `/custody/{subject}` answers with the CLI's bytes for a model, a run,
    /// a plan on disk, a decision-only custody id and a subject nothing
    /// references; an over-long subject is refused before anything is read.
    #[tokio::test]
    async fn custody_matches_the_cli_bytes_for_every_subject_kind() {
        let dir = tempfile::tempdir().unwrap();
        let (root, config, state_path, [a, _b, _c]) = governor_fixture(dir.path());
        let state = pinned_server(root.join("models"), Some(config.clone()), &state_path);
        let base = spawn_router(Arc::clone(&state)).await;
        let models = root.join("models");

        for (subject, kind, resolved) in [
            ("orders", "model", true),
            ("run-orders-1", "run", true),
            (a.as_str(), "plan", true),
            ("freeze:global", "plan", true),
            ("nothing_here", "model", false),
            // #2003: a product resolves through its spec's output model; one
            // with no spec is the unresolved model chain it always was.
            ("product:revenue_daily", "product", true),
            ("product:nope", "model", false),
        ] {
            let resp = reqwest::get(format!("{base}/api/v1/custody/{subject}"))
                .await
                .unwrap();
            assert_eq!(resp.status(), 200, "{subject}");
            let text = resp.text().await.unwrap();
            let expected = {
                let _gate = store_gate(&state).await;
                compute_audit_for(&root, &config, &state_path, &models, subject).unwrap()
            };
            assert_eq!(text, reference_bytes(&expected), "{subject}");
            assert!(
                text.lines()
                    .any(|l| l == format!("  \"subject_kind\": \"{kind}\",")),
                "{subject}: {text}"
            );
            assert_eq!(expected.resolved, resolved, "{subject}");
        }

        // #2003: a spec that exists but does not load is the audit route's
        // `409 product_spec_invalid`, not a 500.
        std::fs::write(root.join("products/broken.toml"), b"not = [toml").unwrap();
        let resp = reqwest::get(format!("{base}/api/v1/custody/product:broken"))
            .await
            .unwrap();
        assert_eq!(resp.status(), 409);
        let err: ErrorEnvelope = resp.json().await.unwrap();
        assert_eq!(err.code, "product_spec_invalid");

        let long = "m".repeat(MAX_CUSTODY_SUBJECT_BYTES + 1);
        let resp = reqwest::get(format!("{base}/api/v1/custody/{long}"))
            .await
            .unwrap();
        assert_eq!(resp.status(), 400);
        let err: ErrorEnvelope = resp.json().await.unwrap();
        assert_eq!(err.code, "bad_request");

        // No subject at all is no route.
        let resp = reqwest::get(format!("{base}/api/v1/custody/"))
            .await
            .unwrap();
        assert_eq!(resp.status(), 404);
    }

    /// `/audit` answers with the CLI's bytes, whole and scoped to a product,
    /// and the product refusals carry their codes.
    #[tokio::test]
    async fn audit_ledger_matches_the_cli_bytes_whole_and_scoped() {
        use rocky_core::config::{PolicyCapability, PolicyEffect, PolicyPrincipal};
        use rocky_core::state::{PolicyDecisionRecord, StateStore};

        let dir = tempfile::tempdir().unwrap();
        let (root, config, state_path, _) = governor_fixture(dir.path());
        // One row about the fixture product's output model, `revenue_daily`.
        StateStore::open(&state_path)
            .unwrap()
            .record_policy_decision(&PolicyDecisionRecord {
                approval: None,
                seq: 0,
                keys_recorded: false,
                fail_closed: false,
                models: Vec::new(),
                timestamp: chrono::Utc::now() - chrono::Duration::minutes(5),
                plan_id: "plan-revenue-daily".to_string(),
                principal: PolicyPrincipal::Agent,
                capability: PolicyCapability::Apply,
                model: "revenue_daily".to_string(),
                effect: PolicyEffect::Allow,
                rule_id: None,
                reason: "test".to_string(),
                verify_after: Vec::new(),
                auto_apply: None,
                principal_ref: None,
            })
            .unwrap();
        // A spec the loader rejects, beside the fixture's valid one.
        std::fs::write(root.join("products/broken.toml"), b"not = [toml").unwrap();
        let state = pinned_server(root.join("models"), Some(config), &state_path);
        let base = spawn_router(Arc::clone(&state)).await;

        let resp = reqwest::get(format!("{base}/api/v1/audit")).await.unwrap();
        assert_eq!(resp.status(), 200);
        let text = resp.text().await.unwrap();
        let expected = {
            let _gate = store_gate(&state).await;
            compute_audit(
                &state_path,
                None,
                &crate::commands::audit::AuditQuery::default(),
            )
            .unwrap()
        };
        assert_eq!(text, reference_bytes(&expected));
        let whole = &expected;
        assert!(whole.product.is_none(), "{text}");
        assert!(whole.decisions.len() >= 6, "{text}");

        let resp = reqwest::get(format!("{base}/api/v1/audit?product=revenue_daily"))
            .await
            .unwrap();
        assert_eq!(resp.status(), 200);
        let text = resp.text().await.unwrap();
        let scope = resolve_product_scope(&root, "revenue_daily").unwrap();
        let expected = {
            let _gate = store_gate(&state).await;
            compute_audit(
                &state_path,
                Some(scope),
                &crate::commands::audit::AuditQuery::default(),
            )
            .unwrap()
        };
        assert_eq!(text, reference_bytes(&expected));
        let scoped = &expected;
        assert_eq!(
            scoped.product.as_ref().unwrap().output_model,
            "revenue_daily"
        );
        assert_eq!(scoped.decisions.len(), 1, "{text}");
        assert_eq!(scoped.decisions[0].plan_id, "plan-revenue-daily");

        // No spec, a traversal shape, and a name with a space: 404 each,
        // the last two before any path is built.
        for name in ["nope", "..%2Fx", "not%20a%20name"] {
            let resp = reqwest::get(format!("{base}/api/v1/audit?product={name}"))
                .await
                .unwrap();
            assert_eq!(resp.status(), 404, "{name}");
            let err: ErrorEnvelope = resp.json().await.unwrap();
            assert_eq!(err.code, "product_not_found", "{name}");
        }
        let resp = reqwest::get(format!("{base}/api/v1/audit?product=broken"))
            .await
            .unwrap();
        assert_eq!(resp.status(), 409);
        let err: ErrorEnvelope = resp.json().await.unwrap();
        assert_eq!(err.code, "product_spec_invalid");
        assert!(err.message.contains("broken"), "{}", err.message);
    }

    /// RV4-P1 serve parity: `/audit?actor=&since=` answers with the bytes
    /// `rocky audit --actor --since` prints for the same query, and a
    /// malformed `actor` or `since` is a 400.
    #[tokio::test]
    async fn audit_ledger_actor_since_match_the_cli_bytes_and_refuse_bad_values() {
        use chrono::TimeZone;
        use rocky_core::config::{
            PolicyCapability, PolicyEffect, PolicyPrincipal, PrincipalIdSource, PrincipalRef,
        };
        use rocky_core::state::{PolicyDecisionRecord, StateStore};

        let dir = tempfile::tempdir().unwrap();
        let (root, config, state_path, _) = governor_fixture(dir.path());
        let row = |plan: &str, day: u32, month: u32, who: Option<&str>| PolicyDecisionRecord {
            approval: None,
            seq: 0,
            keys_recorded: false,
            fail_closed: false,
            models: Vec::new(),
            timestamp: chrono::Utc
                .with_ymd_and_hms(2026, month, day, 9, 0, 0)
                .unwrap(),
            plan_id: plan.to_string(),
            principal: PolicyPrincipal::Agent,
            capability: PolicyCapability::Apply,
            model: "revenue_daily".to_string(),
            effect: PolicyEffect::Allow,
            rule_id: None,
            reason: "test".to_string(),
            verify_after: Vec::new(),
            auto_apply: None,
            principal_ref: who.map(|id| PrincipalRef {
                token_id: None,
                id: rocky_core::config::PrincipalId::parse_asserted(id).unwrap(),
                source: PrincipalIdSource::Flag,
            }),
        };
        {
            let store = StateStore::open(&state_path).unwrap();
            for r in [
                row("p-alice-old", 1, 9, Some("alice")),
                row("p-alice", 2, 10, Some("alice")),
                row("p-bob", 2, 10, Some("bob")),
                row("p-unrecorded", 2, 10, None),
            ] {
                store.record_policy_decision(&r).unwrap();
            }
        }
        let state = pinned_server(root.join("models"), Some(config), &state_path);
        let base = spawn_router(Arc::clone(&state)).await;

        let resp = reqwest::get(format!("{base}/api/v1/audit?actor=alice&since=2026-10-01"))
            .await
            .unwrap();
        assert_eq!(resp.status(), 200);
        let text = resp.text().await.unwrap();
        let query = crate::commands::audit::AuditQuery::parse(
            Some("alice"),
            Some("2026-10-01"),
            chrono::Utc::now(),
        )
        .unwrap();
        let expected = {
            let _gate = store_gate(&state).await;
            compute_audit(&state_path, None, &query).unwrap()
        };
        assert_eq!(text, reference_bytes(&expected));
        let out = &expected;
        let plans: Vec<&str> = out.decisions.iter().map(|d| d.plan_id.as_str()).collect();
        assert_eq!(plans, vec!["p-alice"], "{text}");
        // The fixture's own id-less rows are recent too, so at least ours.
        assert!(out.unattributed_skipped >= 1, "{text}");
        let filter = out.filter.as_ref().unwrap();
        assert_eq!(filter.actor.as_deref(), Some("alice"));
        assert_eq!(filter.since.as_deref(), Some("2026-10-01T00:00:00Z"));

        for bad in ["actor=Bad", "actor=a%40b", "since=garbage", "since=all"] {
            let resp = reqwest::get(format!("{base}/api/v1/audit?{bad}"))
                .await
                .unwrap();
            assert_eq!(resp.status(), 400, "{bad}");
            let err: ErrorEnvelope = resp.json().await.unwrap();
            assert_eq!(err.code, "bad_request", "{bad}");
        }
    }

    /// `/products/{name}/journal` answers with the CLI's bytes: empty for a
    /// product known by its spec alone, one row after an approval; an
    /// unknown or traversal-shaped name is 404.
    #[tokio::test]
    async fn product_journal_matches_the_cli_bytes_and_refuses_unknown_names() {
        let dir = tempfile::tempdir().unwrap();
        let (root, config, state_path) =
            crate::commands::product::tests::api_fixture_project(dir.path());
        let state = pinned_server(root.join("models"), Some(config), &state_path);
        let base = spawn_router(Arc::clone(&state)).await;

        let resp = reqwest::get(format!("{base}/api/v1/products/revenue_daily/journal"))
            .await
            .unwrap();
        assert_eq!(resp.status(), 200);
        let text = resp.text().await.unwrap();
        let expected = {
            let _gate = store_gate(&state).await;
            product_journal_in(&root, Some(&state_path), "revenue_daily")
                .unwrap()
                .expect("known by its spec")
        };
        assert_eq!(text, reference_bytes(&expected));
        let empty = &expected;
        assert_eq!(empty.count, 0, "{text}");
        assert_eq!(empty.product_id, "product:revenue_daily");

        // One approval appends one row, which the route shows byte for byte.
        {
            let _gate = store_gate(&state).await;
            crate::commands::product::product_approve_in(&root, &state_path, "revenue_daily")
                .expect("approved");
        }
        let resp = reqwest::get(format!("{base}/api/v1/products/revenue_daily/journal"))
            .await
            .unwrap();
        assert_eq!(resp.status(), 200);
        let text = resp.text().await.unwrap();
        let expected = {
            let _gate = store_gate(&state).await;
            product_journal_in(&root, Some(&state_path), "revenue_daily")
                .unwrap()
                .expect("known")
        };
        assert_eq!(text, reference_bytes(&expected));
        let one = &expected;
        assert_eq!(one.count, 1, "{text}");
        assert_eq!(one.rows[0].seq, 1);
        assert_eq!(one.rows[0].to_state, "spec_approved");
        assert!(
            one.rows[0]
                .spec_digest
                .as_deref()
                .unwrap()
                .starts_with("sha256:"),
            "{text}"
        );

        for name in ["nope", "..%2F..", "not%20a%20name"] {
            let resp = reqwest::get(format!("{base}/api/v1/products/{name}/journal"))
                .await
                .unwrap();
            assert_eq!(resp.status(), 404, "{name}");
            let err: ErrorEnvelope = resp.json().await.unwrap();
            assert!(
                err.code == "product_not_found" || err.code == "route_not_found",
                "{name}: {}",
                err.code
            );
        }
    }

    /// Without a bound config there is no `products/` to know a name by.
    #[tokio::test]
    async fn product_journal_needs_a_bound_config() {
        let base = spawn_router(test_state()).await;
        let resp = reqwest::get(format!("{base}/api/v1/products/revenue_daily/journal"))
            .await
            .unwrap();
        assert_eq!(resp.status(), 503);
        let err: ErrorEnvelope = resp.json().await.unwrap();
        assert_eq!(err.code, "engine_not_ready");
    }

    /// Unfiltered, the ledger needs no config; a product filter needs the
    /// project root the config names.
    #[tokio::test]
    async fn audit_ledger_needs_a_bound_config_only_for_a_product() {
        let dir = tempfile::tempdir().unwrap();
        let (root, _config, state_path, _) = governor_fixture(dir.path());
        let state = pinned_server(root.join("models"), None, &state_path);
        let base = spawn_router(Arc::clone(&state)).await;

        let resp = reqwest::get(format!("{base}/api/v1/audit")).await.unwrap();
        assert_eq!(resp.status(), 200);
        let text = resp.text().await.unwrap();
        let expected = {
            let _gate = store_gate(&state).await;
            compute_audit(
                &state_path,
                None,
                &crate::commands::audit::AuditQuery::default(),
            )
            .unwrap()
        };
        assert_eq!(text, reference_bytes(&expected));

        let resp = reqwest::get(format!("{base}/api/v1/audit?product=revenue_daily"))
            .await
            .unwrap();
        assert_eq!(resp.status(), 503);
        let err: ErrorEnvelope = resp.json().await.unwrap();
        assert_eq!(err.code, "engine_not_ready");
    }

    /// The brief and the custody chain need a project root; the scorecard
    /// reads the state store only and answers without a config.
    #[tokio::test]
    async fn governor_routes_need_a_bound_config_except_the_scorecard() {
        let dir = tempfile::tempdir().unwrap();
        let (root, _config, state_path, _) = governor_fixture(dir.path());
        let state = pinned_server(root.join("models"), None, &state_path);
        let base = spawn_router(Arc::clone(&state)).await;

        for path in ["/api/v1/brief", "/api/v1/custody/orders"] {
            let resp = reqwest::get(format!("{base}{path}")).await.unwrap();
            assert_eq!(resp.status(), 503, "{path}");
            let err: ErrorEnvelope = resp.json().await.unwrap();
            assert_eq!(err.code, "engine_not_ready", "{path}");
        }

        let resp = reqwest::get(format!("{base}/api/v1/audit/scorecard"))
            .await
            .unwrap();
        assert_eq!(resp.status(), 200);
        let text = resp.text().await.unwrap();
        let expected = {
            let _gate = store_gate(&state).await;
            compute_audit_scorecard(&state_path, ScorecardDimension::Principal, None).unwrap()
        };
        assert_eq!(text, reference_bytes(&expected));
    }

    /// `/dag/status` projects the executor's record field for field, with
    /// the node status rendered in `snake_case` as the executor serializes it.
    #[tokio::test]
    async fn dag_status_is_typed_and_snake_case() {
        use rocky_core::dag_executor::{DagExecutionResult, NodeResult, NodeStatus};

        let state = test_state();
        let base = spawn_router(state.clone()).await;

        // Nothing recorded yet: the documented 503, with the envelope.
        let resp = reqwest::get(format!("{base}/api/v1/dag/status"))
            .await
            .unwrap();
        assert_eq!(resp.status(), 503);
        let err: ErrorEnvelope = resp.json().await.unwrap();
        assert_eq!(err.code, "engine_not_ready");

        state
            .dag_status
            .set(DagExecutionResult {
                nodes: vec![
                    NodeResult {
                        id: "raw_orders".into(),
                        kind: "model".into(),
                        label: "raw_orders".into(),
                        status: NodeStatus::Completed,
                        layer: 0,
                        duration_ms: 12,
                        error: None,
                    },
                    NodeResult {
                        id: "customer_orders".into(),
                        kind: "model".into(),
                        label: "customer_orders".into(),
                        status: NodeStatus::Failed,
                        layer: 1,
                        duration_ms: 3,
                        error: Some("boom".into()),
                    },
                ],
                total_layers: 2,
                total_nodes: 2,
                completed: 1,
                failed: 1,
                skipped: 0,
                duration_ms: 15,
            })
            .await;

        let resp = reqwest::get(format!("{base}/api/v1/dag/status"))
            .await
            .unwrap();
        assert_eq!(resp.status(), 200);
        let text = resp.text().await.unwrap();
        let recorded = state
            .dag_status
            .get()
            .await
            .expect("the executor's record is set");
        let body = dag_status_output(&recorded);
        assert_eq!(text, reference_bytes(&body));
        assert_eq!(body.result.total_nodes, 2);
        assert_eq!(body.result.failed, 1);
        assert_eq!(body.result.nodes[0].status, DagNodeStatusOutput::Completed);
        assert_eq!(body.result.nodes[1].status, DagNodeStatusOutput::Failed);
        assert_eq!(body.result.nodes[1].error.as_deref(), Some("boom"));
        assert!(body.result.nodes[0].error.is_none());
        // The wire rendering is the executor's `snake_case`, not the variant name.
        assert!(text.contains("\"status\": \"completed\""), "{text}");
        assert!(!text.contains("Completed"), "{text}");
    }

    // --- /meta ---

    #[tokio::test]
    async fn test_meta_is_computed_not_literal() {
        let base = spawn_router(test_state()).await;
        let resp = reqwest::get(format!("{base}/api/v1/meta")).await.unwrap();
        assert_eq!(resp.status(), 200);
        let body: MetaOutput = resp.json().await.unwrap();
        assert_eq!(body.engine_version, env!("CARGO_PKG_VERSION"));
        // Computed from the live getter, never a baked literal.
        assert_eq!(
            body.state_schema_version,
            rocky_core::state::current_schema_version()
        );
        // Derived from the live schema registry.
        assert_eq!(body.schemas_hash, schemas_hash());
        assert!(!body.schemas_hash.is_empty());
        assert!(body.routes.iter().any(|r| r == "GET /api/v1/meta"));
        // The five typed estate routes are advertised as one capability.
        assert!(
            body.capabilities.iter().any(|c| c == "estate"),
            "{:?}",
            body.capabilities
        );
        // So are the product, review and governor routes, and all seven are
        // registered.
        for capability in ["products", "review", "governor", "audit", "journal"] {
            assert!(
                body.capabilities.iter().any(|c| c == capability),
                "{capability}: {:?}",
                body.capabilities
            );
        }
        for route in [
            "GET /api/v1/products",
            "GET /api/v1/products/{name}",
            "GET /api/v1/products/{name}/journal",
            "GET /api/v1/review/queue",
            "GET /api/v1/review/{plan_id}/status",
            "GET /api/v1/brief",
            "GET /api/v1/audit/scorecard",
            "GET /api/v1/custody/{subject}",
            "GET /api/v1/audit",
            "GET /api/v1/project",
        ] {
            assert!(body.routes.iter().any(|r| r == route), "{route} missing");
        }
        // No config bound in this fixture (models-only ServerState).
        assert!(body.config_hash.is_none());
    }

    // --- The browser UI: `rocky serve --ui` ---

    /// A `--ui` server: a read-only token, an in-memory file set standing in
    /// for the embedded one, and the given allowed hosts and origins.
    fn ui_state(allowed_hosts: &[&str], allowed_origins: &[&str]) -> Arc<ServerState> {
        use rocky_server::auth::{ServeToken, TokenScope};
        use rocky_server::ui::{InMemoryAssets, UiConfig};

        let mut files = std::collections::BTreeMap::new();
        files.insert(
            "index.html".to_string(),
            b"<!doctype html><div id=root></div>".to_vec(),
        );
        files.insert(
            "assets/index-abc123.js".to_string(),
            b"console.log('rocky')".to_vec(),
        );
        ServerState::with_auth_and_webhook(
            simple_project_models(),
            false,
            None,
            None,
            Some(ServeToken {
                secret: "s3cret".to_string(),
                scope: TokenScope::ReadOnly,
            }),
            allowed_origins.iter().map(ToString::to_string).collect(),
            None,
            None,
            Some(UiConfig {
                assets: Arc::new(InMemoryAssets(files)),
            }),
            Some(rocky_server::ui::HostGuard {
                bind_host: "127.0.0.1".to_string(),
                allowed_hosts: allowed_hosts.iter().map(ToString::to_string).collect(),
                tls_terminated: false,
            }),
            rocky_server::state::SettingsSnapshot {
                bind_host: "127.0.0.1".to_string(),
                ..Default::default()
            },
        )
    }

    /// The UI files are public and carry every security header; a client
    /// route deep-links to the shell; the API behind them still needs the
    /// token, and the read-only token still cannot mutate.
    #[tokio::test]
    async fn ui_files_are_public_carry_the_headers_and_the_api_stays_behind_the_token() {
        let base = spawn_router(ui_state(&[], &[])).await;
        let client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .unwrap();

        let resp = client.get(format!("{base}/ui/")).send().await.unwrap();
        assert_eq!(resp.status(), 200);
        assert_eq!(resp.headers()["content-type"], "text/html; charset=utf-8");
        assert_eq!(resp.headers()["cache-control"], "no-cache");
        for (name, value) in rocky_server::ui::UI_SECURITY_HEADERS {
            assert_eq!(
                resp.headers().get(*name).and_then(|v| v.to_str().ok()),
                Some(*value),
                "{name}"
            );
        }
        assert!(resp.text().await.unwrap().contains("id=root"));

        let resp = client
            .get(format!("{base}/ui/assets/index-abc123.js"))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 200);
        assert_eq!(
            resp.headers()["content-type"],
            "text/javascript; charset=utf-8"
        );
        assert_eq!(
            resp.headers()["cache-control"],
            "public, max-age=31536000, immutable"
        );
        assert!(resp.headers().contains_key("content-security-policy"));

        let resp = client
            .get(format!("{base}/ui/estate"))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 200, "a client route gets the shell");
        assert_eq!(resp.headers()["content-type"], "text/html; charset=utf-8");

        // A deep link whose last segment carries a dot is still a client
        // route. The app produces two such links: custody for a dotted model
        // name, and custody for a freeze plan id, whose timestamp carries
        // fractional seconds. The old rule ("a dot means a file") answered
        // 404 to both (C3-P0). The shell comes with the same headers as `/ui/`.
        for route in [
            "/ui/governor/custody/corp.prod.orders",
            "/ui/governor/custody/freeze:global:2026-09-15T21:00:00.123Z",
        ] {
            let resp = client.get(format!("{base}{route}")).send().await.unwrap();
            assert_eq!(
                resp.status(),
                200,
                "{route}: a deep link with a dot gets the shell"
            );
            assert_eq!(
                resp.headers()["content-type"],
                "text/html; charset=utf-8",
                "{route}"
            );
            assert_eq!(resp.headers()["cache-control"], "no-cache", "{route}");
            assert!(
                resp.headers().contains_key("content-security-policy"),
                "{route}: the shell carries the security headers"
            );
        }

        // Under the asset namespace a miss is a stale bundle: 404, never the
        // shell — a page that got HTML for a script would fail less clearly.
        // With an extension and without: the namespace decides, not the dot,
        // so `assets/stale` is a 404 too (the old rule gave it the shell).
        for stale in ["/ui/assets/missing.js", "/ui/assets/stale"] {
            let resp = client.get(format!("{base}{stale}")).send().await.unwrap();
            assert_eq!(resp.status(), 404, "{stale}");
            let err: ErrorEnvelope = resp.json().await.unwrap();
            assert_eq!(err.code, "asset_not_found", "{stale}");
        }

        let resp = client.get(format!("{base}/ui")).send().await.unwrap();
        assert_eq!(resp.status(), 308);
        assert_eq!(resp.headers()["location"], "/ui/");

        let resp = client
            .get(format!("{base}/api/v1/meta"))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 401, "the API stays behind the token");
        let resp = client
            .get(format!("{base}/api/v1/meta"))
            .bearer_auth("s3cret")
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 200);
        let resp = client
            .post(format!("{base}/api/v1/jobs/run"))
            .bearer_auth("s3cret")
            .body("{}")
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 403, "the UI token never reaches a mutation");
    }

    /// `/api/v1/project` reads the bound config, the compile result and the
    /// state store the server resolved: the run recorded under the pinned
    /// store shows, and the lists carry the config's pipelines and adapters.
    #[tokio::test]
    async fn project_route_reads_the_config_the_compile_and_the_resolved_store() {
        let dir = tempfile::tempdir().unwrap();
        let (root, config, state_path, _) = governor_fixture(dir.path());
        // #2201: a newer shadow run is not the project's last run.
        {
            let store = rocky_core::state::StateStore::open(&state_path).unwrap();
            let mut shadow = store.get_run("run-orders-1").unwrap().expect("fixture run");
            shadow.run_id = "run-shadow-later".to_string();
            shadow.started_at += chrono::Duration::hours(1);
            shadow.finished_at += chrono::Duration::hours(1);
            shadow.run_scope = Some(rocky_core::state::RunScope::Shadow { schema: None });
            store.record_run(&shadow).unwrap();
        }
        // Let the initial compile settle first, so the served body and the
        // expected output below see the same compile result.
        let state = pinned_server(root.join("models"), Some(config.clone()), &state_path);
        wait_for_compile(&state).await;
        let base = spawn_router(Arc::clone(&state)).await;

        let resp = reqwest::get(format!("{base}/api/v1/project"))
            .await
            .unwrap();
        assert_eq!(resp.status(), 200);
        let text = resp.text().await.unwrap();
        assert!(text.ends_with("}\n"), "{text}");
        // The served bytes are the core function's output for the same inputs.
        let project = expected_project(&state, Some(&config), &state_path).await;
        assert_eq!(text, reference_bytes(&project));
        assert_eq!(
            project.name,
            root.file_name().unwrap().to_string_lossy().as_ref()
        );
        assert_eq!(
            project.config_path.as_deref(),
            Some(config.display().to_string().as_str())
        );
        assert!(project.config_error.is_none(), "{text}");
        assert!(
            !project.pipelines.is_empty(),
            "the fixture config declares a pipeline: {text}"
        );
        assert!(
            !project.adapters.is_empty(),
            "the fixture config declares an adapter: {text}"
        );
        let last_run = project.last_run.as_ref().expect("a last run");
        assert_eq!(last_run.run_id, "run-orders-1", "{text}");
        assert_eq!(last_run.status, "Success");
        assert_eq!(last_run.models_executed, 1);
        assert_eq!(last_run.run_scope, crate::output::RunScopeKind::Production);
        assert!(
            text.lines()
                .any(|l| l == "    \"run_scope\": \"production\""),
            "{text}"
        );
        assert!(
            text.contains("\"diagnostics\": {\n    \"total\": "),
            "{text}"
        );

        // No config bound: still 200, with nothing config-derived.
        let state = test_state();
        wait_for_compile(&state).await;
        let base = spawn_router(Arc::clone(&state)).await;
        let text = reqwest::get(format!("{base}/api/v1/project"))
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        let project = expected_project(&state, None, &state_path_for(&state)).await;
        assert_eq!(text, reference_bytes(&project));
        assert_eq!(project.name, "rocky");
        assert!(project.config_path.is_none());
        assert!(project.pipelines.is_empty());
        assert!(project.adapters.is_empty());
        assert!(text.contains("\"pipelines\": [],"), "{text}");
        assert!(text.contains("\"adapters\": [],"), "{text}");

        // A config that does not load: the reason, and empty lists.
        let bad = dir.path().join("broken").join("rocky.toml");
        std::fs::create_dir_all(bad.parent().unwrap()).unwrap();
        std::fs::write(&bad, "this = [is not toml").unwrap();
        let state = pinned_server(root.join("models"), Some(bad.clone()), &state_path);
        wait_for_compile(&state).await;
        let base = spawn_router(Arc::clone(&state)).await;
        let text = reqwest::get(format!("{base}/api/v1/project"))
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        let project = expected_project(&state, Some(&bad), &state_path).await;
        assert_eq!(text, reference_bytes(&project));
        assert_eq!(project.name, "broken");
        assert!(project.config_error.is_some(), "{text}");
        assert!(project.pipelines.is_empty());
        assert!(text.contains("\"pipelines\": [],"), "{text}");
    }

    /// Waits for the state's initial background compile to publish a result
    /// or a failure.
    async fn wait_for_compile(state: &ServerState) {
        tokio::time::timeout(std::time::Duration::from_secs(20), async {
            while state.compile_result.read().await.is_none()
                && state.compile_failure.read().await.is_none()
            {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the initial compile settles");
    }

    /// What `/project` should serve for `state`, built by the core function
    /// from a config path and a store path the test names itself.
    async fn expected_project(
        state: &ServerState,
        config: Option<&std::path::Path>,
        state_path: &std::path::Path,
    ) -> ProjectOutput {
        let compile = ProjectCompilePart::of(
            state.compile_failure.read().await.clone(),
            state.compile_result.read().await.as_ref(),
        );
        compute_project(ProjectConfigPart::load(config, None), compile, state_path)
            .expect("project output")
    }

    /// The project route must expose a skipped recompile without replacing
    /// the last successful compile or retrying the problematic config read.
    #[tokio::test]
    async fn project_route_shows_a_recorded_config_read_timeout() {
        let dir = tempfile::tempdir().unwrap();
        let state = ServerState::new(
            simple_project_models(),
            None,
            Some(dir.path().to_path_buf()),
        );
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            while state.compile_result.read().await.is_none() {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("initial compile finishes");
        let expected = "reading rocky.toml did not finish within 5s";
        *state.config_read_failure.write().await = Some(expected.to_string());

        let output = project(State(state))
            .await
            .ok()
            .expect("project response")
            .0;
        assert_eq!(output.config_error.as_deref(), Some(expected));
        assert!(
            output.models_compiled.is_some(),
            "the earlier compile remains available"
        );
    }

    /// #1823. The background compile failed — the project's `models` entry
    /// is a dangling symlink, which the walker refuses since #1817 — and the
    /// route read the absent result as a clean project: `diagnostics: []`,
    /// `has_errors: false`. Now the failure is its own state on the wire,
    /// with the reason, and it clears when a later compile produces a result.
    #[cfg(unix)]
    #[tokio::test]
    async fn the_project_route_reports_a_failed_compile_rather_than_a_clean_project() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("broken-models");
        std::fs::create_dir_all(&root).unwrap();
        let config = root.join("rocky.toml");
        std::fs::write(
            &config,
            "[adapter]\ntype = \"duckdb\"\npath = \"probe.duckdb\"\n\n\
             [pipeline.main]\ntype = \"transformation\"\nmodels = \"models/**\"\n\n\
             [pipeline.main.target]\nadapter = \"default\"\n",
        )
        .unwrap();
        let models = root.join("models");
        std::os::unix::fs::symlink(root.join("gone"), &models).unwrap();
        let state_path = root.join("state.redb");
        let state = pinned_server(models.clone(), Some(config), &state_path);
        let base = spawn_router(Arc::clone(&state)).await;

        // The initial compile runs in the background; wait for it to fail.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
        let project = loop {
            let project: serde_json::Value = reqwest::get(format!("{base}/api/v1/project"))
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            if project.get("compile_error").is_some() {
                break project;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "the failed compile never reached the route: {project}"
            );
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        };
        assert!(
            project.get("config_error").is_none(),
            "precondition: the config loads, so the only failure is the compile's: {project}"
        );
        let reason = project["compile_error"].as_str().expect("a string reason");
        assert!(
            reason.contains("models"),
            "the reason names what could not be read: {reason}"
        );
        assert_eq!(
            project["diagnostics"]["has_errors"],
            serde_json::json!(true),
            "a project that did not compile is not clean: {project}"
        );
        assert!(
            project.get("models_compiled").is_none(),
            "no count from a compile that produced no result: {project}"
        );
        assert_eq!(project["diagnostics"]["total"], 0, "{project}");

        // Asking for a compile says the compile failed, not "recompiled".
        let client = reqwest::Client::new();
        let triggered: serde_json::Value = client
            .post(format!("{base}/api/v1/compile"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(triggered["status"], "compile_failed", "{triggered}");
        assert!(
            triggered["compile_error"]
                .as_str()
                .is_some_and(|r| r.contains("models")),
            "{triggered}"
        );
        assert!(triggered.get("config_error").is_none(), "{triggered}");

        // Repair the project and recompile through the route: the state clears.
        std::fs::remove_file(&models).unwrap();
        std::fs::create_dir(&models).unwrap();
        std::fs::write(models.join("users.sql"), "SELECT 1 AS id").unwrap();
        std::fs::write(
            models.join("users.toml"),
            "name = \"users\"\n\n[target]\ncatalog = \"probe\"\nschema = \"main\"\ntable = \"users\"\n",
        )
        .unwrap();
        let triggered: serde_json::Value = client
            .post(format!("{base}/api/v1/compile"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(triggered["status"], "recompiled", "{triggered}");
        assert!(triggered.get("compile_error").is_none(), "{triggered}");
        let project: serde_json::Value = reqwest::get(format!("{base}/api/v1/project"))
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert!(
            project.get("compile_error").is_none(),
            "a compile that produced a result clears the failure: {project}"
        );
        assert_eq!(project["models_compiled"], 1, "{project}");
        assert_eq!(
            project["diagnostics"]["has_errors"],
            serde_json::json!(false)
        );
        let listed: serde_json::Value = reqwest::get(format!("{base}/api/v1/models"))
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(listed["models"][0]["name"], "users", "{listed}");

        // Break it again. The failure is recorded and the previous result is
        // dropped with it: the model routes answer "not ready" rather than
        // serve the users model as current.
        std::fs::remove_dir_all(&models).unwrap();
        std::os::unix::fs::symlink(root.join("gone"), &models).unwrap();
        let triggered: serde_json::Value = client
            .post(format!("{base}/api/v1/compile"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(triggered["status"], "compile_failed", "{triggered}");
        let resp = reqwest::get(format!("{base}/api/v1/models")).await.unwrap();
        assert_eq!(
            resp.status(),
            503,
            "the previous compile's models are not served as current"
        );
        let err: ErrorEnvelope = resp.json().await.unwrap();
        assert_eq!(err.code, "engine_not_ready");
        let project: serde_json::Value = reqwest::get(format!("{base}/api/v1/project"))
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert!(project["compile_error"].is_string(), "{project}");
        assert!(project.get("models_compiled").is_none(), "{project}");
    }

    /// The server-rendered dashboard is retired: `/dashboard` is no route in
    /// any mode, `/` redirects to the page with `--ui` and is no route
    /// without it.
    #[tokio::test]
    async fn the_dashboard_is_retired_and_root_redirects_only_with_ui() {
        let client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .unwrap();
        let base = spawn_router(test_state()).await;
        for path in ["/dashboard", "/"] {
            let resp = client.get(format!("{base}{path}")).send().await.unwrap();
            assert_eq!(resp.status(), 404, "{path}");
            let err: ErrorEnvelope = resp.json().await.unwrap();
            assert_eq!(err.code, "route_not_found", "{path}");
        }
        let base = spawn_router(ui_state(&[], &[])).await;
        let resp = client.get(format!("{base}/")).send().await.unwrap();
        assert_eq!(resp.status(), 308);
        assert_eq!(resp.headers()["location"], "/ui/");
        // `/dashboard` is no route in `--ui` mode either; this state holds a
        // token, so the auth-wrapped fallback answers 401 to a token-less
        // probe rather than confirming the path's absence.
        let resp = client
            .get(format!("{base}/dashboard"))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 401);
        let resp = client
            .get(format!("{base}/dashboard"))
            .bearer_auth("s3cret")
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 404);
        let err: ErrorEnvelope = resp.json().await.unwrap();
        assert_eq!(err.code, "route_not_found");
    }

    /// Without `--ui` there is no `/ui` path at all.
    #[tokio::test]
    async fn without_ui_there_is_no_ui_route() {
        let base = spawn_router(test_state()).await;
        let resp = reqwest::get(format!("{base}/ui/")).await.unwrap();
        assert_eq!(resp.status(), 404);
        let err: ErrorEnvelope = resp.json().await.unwrap();
        assert_eq!(err.code, "route_not_found");
    }

    /// The host guard: a foreign `Host` is 421 and a foreign or opaque
    /// `Origin` is 403, on UI files and API alike, before routing; the
    /// server's own names, an allowed host and an allowed origin pass; a
    /// request with no `Origin` passes; a state with no guard (what a
    /// non-loopback bind without `--ui` gets) checks no `Host`.
    #[tokio::test]
    async fn ui_mode_refuses_foreign_hosts_and_origins_before_routing() {
        let base = spawn_router(ui_state(&["ui.internal"], &["https://app.example"])).await;
        let client = reqwest::Client::new();
        // The liveness route is the one exemption: a kubelet probes it with
        // the pod IP as `Host`, which no `--allowed-host` can anticipate.
        for (name, value) in [
            ("host", "10.244.0.7:8080"),
            ("origin", "http://evil.example"),
        ] {
            let resp = client
                .get(format!("{base}/api/v1/health"))
                .header(name, value)
                .send()
                .await
                .unwrap();
            assert_eq!(resp.status(), 200, "health must answer any {name}");
        }
        // A request that names nobody is refused, not waved through: HTTP/1.0
        // without a Host header, sent by hand because every client adds one.
        {
            use tokio::io::{AsyncReadExt, AsyncWriteExt};
            let addr = base.trim_start_matches("http://").to_string();
            for (path, expected) in [("/ui/", "421"), ("/api/v1/health", "200")] {
                let mut stream = tokio::net::TcpStream::connect(&addr).await.unwrap();
                stream
                    .write_all(format!("GET {path} HTTP/1.0\r\n\r\n").as_bytes())
                    .await
                    .unwrap();
                let mut buf = Vec::new();
                stream.read_to_end(&mut buf).await.unwrap();
                let head = String::from_utf8_lossy(&buf);
                let status = head.split(' ').nth(1).unwrap_or("");
                assert_eq!(status, expected, "{path} without a Host header: {head}");
            }
        }
        for path in ["/ui/"] {
            let resp = client
                .get(format!("{base}{path}"))
                .header("host", "evil.example")
                .send()
                .await
                .unwrap();
            assert_eq!(resp.status(), 421, "{path}");
            let err: ErrorEnvelope = resp.json().await.unwrap();
            assert_eq!(err.code, "host_not_allowed", "{path}");

            let resp = client
                .get(format!("{base}{path}"))
                .header("origin", "http://evil.example")
                .send()
                .await
                .unwrap();
            assert_eq!(resp.status(), 403, "{path}");
            let err: ErrorEnvelope = resp.json().await.unwrap();
            assert_eq!(err.code, "origin_not_allowed", "{path}");

            let resp = client
                .get(format!("{base}{path}"))
                .header("origin", "null")
                .send()
                .await
                .unwrap();
            assert_eq!(resp.status(), 403, "{path}: the opaque origin never passes");
        }
        for (name, value) in [
            ("host", "localhost:9"),
            ("host", "127.0.0.1:9"),
            ("host", "ui.internal"),
            ("origin", "https://app.example"),
            ("origin", "http://127.0.0.1:9"),
            ("origin", "http://localhost:5173"),
        ] {
            let resp = client
                .get(format!("{base}/api/v1/health"))
                .header(name, value)
                .send()
                .await
                .unwrap();
            assert_eq!(resp.status(), 200, "{name}: {value}");
        }
        let resp = client
            .get(format!("{base}/api/v1/health"))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 200, "no Origin is an ordinary request");

        let base = spawn_router(test_state()).await;
        let resp = client
            .get(format!("{base}/api/v1/health"))
            .header("host", "evil.example")
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 200, "with no host guard, no Host is checked");
    }

    /// Raw HTTP requests exercise the parser and the outer Host/Origin guard
    /// together. A client library may reject or rewrite these authorities.
    #[tokio::test]
    async fn ui_mode_refuses_malformed_bracketed_hosts_and_origins_over_tcp() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let base = spawn_router(ui_state(&["rocky.internal"], &[])).await;
        let addr = base.trim_start_matches("http://");
        for (header, expected_status, expected_code) in [
            ("Host: [rocky.internal]evil", "421", "host_not_allowed"),
            ("Host: [::1]:x", "421", "host_not_allowed"),
            ("Host: [::1", "421", "host_not_allowed"),
            (
                "Host: 127.0.0.1\r\nOrigin: http://[rocky.internal]evil",
                "403",
                "origin_not_allowed",
            ),
            (
                "Host: 127.0.0.1\r\nOrigin: http://[::1]:x",
                "403",
                "origin_not_allowed",
            ),
            (
                "Host: 127.0.0.1\r\nOrigin: http://[::1",
                "403",
                "origin_not_allowed",
            ),
        ] {
            let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
            stream
                .write_all(format!("GET /ui/ HTTP/1.0\r\n{header}\r\n\r\n").as_bytes())
                .await
                .unwrap();
            let mut raw = Vec::new();
            stream.read_to_end(&mut raw).await.unwrap();
            let response = String::from_utf8(raw).unwrap();
            let (head, body) = response.split_once("\r\n\r\n").unwrap();
            assert_eq!(
                head.split_whitespace().nth(1),
                Some(expected_status),
                "{header}: {response}"
            );
            let envelope: ErrorEnvelope = serde_json::from_str(body).unwrap();
            assert_eq!(envelope.code, expected_code, "{header}: {response}");
        }

        let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
        stream
            .write_all(
                b"GET /ui/ HTTP/1.0\r\nHost: [::1]:8080\r\nOrigin: http://[::1]:8080\r\n\r\n",
            )
            .await
            .unwrap();
        let mut raw = Vec::new();
        stream.read_to_end(&mut raw).await.unwrap();
        let response = String::from_utf8(raw).unwrap();
        assert_eq!(
            response.split_whitespace().nth(1),
            Some("200"),
            "{response}"
        );
    }

    /// A body over the limit is refused with the envelope before any
    /// handler; a body under it reaches the handler. Every mode.
    #[tokio::test]
    async fn oversized_bodies_are_413_with_the_envelope() {
        let base = spawn_router(test_state_with_token("s3cret")).await;
        let client = reqwest::Client::new();
        let big = vec![b'x'; crate::ui::MAX_REQUEST_BODY_BYTES + 1];
        let resp = client
            .post(format!("{base}/api/v1/jobs/run"))
            .bearer_auth("s3cret")
            .body(big)
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 413);
        let err: ErrorEnvelope = resp.json().await.unwrap();
        assert_eq!(err.code, "payload_too_large");
        assert!(err.remediation_hint.is_some());

        let small = vec![b'x'; 100 * 1024];
        let resp = client
            .post(format!("{base}/api/v1/jobs/run"))
            .bearer_auth("s3cret")
            .body(small)
            .send()
            .await
            .unwrap();
        assert_ne!(
            resp.status(),
            413,
            "a body under the limit reaches the handler"
        );
    }

    // --- Golden API-vs-CLI parity (the load-bearing contract tests) ---
    //
    // Each asserts the API response bytes are byte-for-byte identical to what
    // the canonical core + `print_json` (pretty + trailing newline) produce —
    // i.e. identical to `rocky <verb> --output json`. Because `rocky <verb>`
    // and the handler call the SAME core, this pins the handler's core wiring,
    // its default args, and its serialization formatting against drift.

    #[tokio::test]
    async fn parity_lineage() {
        let state = test_state();
        state.recompile().await;
        // Reference from the in-process compile_result via the CLI core.
        let reference = {
            let lock = state.compile_result.read().await;
            let result = lock.as_ref().unwrap();
            reference_bytes(&lineage_output(result, "customer_orders").unwrap())
        };
        let base = spawn_router(state).await;
        let resp = reqwest::get(format!("{base}/api/v1/models/customer_orders/lineage"))
            .await
            .unwrap();
        assert_eq!(resp.status(), 200);
        let api = resp.text().await.unwrap();
        assert_eq!(api, reference, "GET /lineage must match `rocky lineage`");
        // Regression guard for the specific drift the refit fixes: the raw
        // enum `"Direct"` must never leak; the CLI core normalizes to `"direct"`.
        assert!(!api.contains("\"Direct\""));
    }

    #[tokio::test]
    async fn parity_column_lineage() {
        let state = test_state();
        state.recompile().await;
        let reference = {
            let lock = state.compile_result.read().await;
            let result = lock.as_ref().unwrap();
            reference_bytes(
                &column_lineage_output(result, "customer_orders", "customer_id", false).unwrap(),
            )
        };
        let base = spawn_router(state).await;
        let resp = reqwest::get(format!(
            "{base}/api/v1/models/customer_orders/lineage/customer_id"
        ))
        .await
        .unwrap();
        assert_eq!(resp.status(), 200);
        let api = resp.text().await.unwrap();
        assert_eq!(api, reference);
    }

    #[tokio::test]
    async fn parity_compile_modulo_timings() {
        let state = test_state();
        state.recompile().await;
        let base = spawn_router(state.clone()).await;
        let resp = reqwest::get(format!("{base}/api/v1/compile"))
            .await
            .unwrap();
        assert_eq!(resp.status(), 200);
        let api = resp.text().await.unwrap();

        let state_path = state_path_for(&state);
        let mut reference_output = compile_output(
            None,
            &state_path,
            &simple_project_models(),
            None,
            None,
            false,
            None,
            false,
            None,
        )
        .unwrap();
        // The route gives project-relative file paths; the CLI does not.
        let root = std::path::absolute(served_project_root(&state)).unwrap();
        for d in &mut reference_output.diagnostics {
            if let Some(span) = d.span.as_mut()
                && let Some(relative) = project_relative(&span.file, &root)
            {
                span.file = relative;
            }
        }
        let reference = reference_bytes(&reference_output);

        // `compile_timings` is wall-clock and inherently non-deterministic;
        // drop that top-level object from both texts, then require
        // byte-equality on everything else.
        assert!(api.contains("\n  \"compile_timings\": {\n"), "{api}");
        assert!(reference.contains("\n  \"compile_timings\": {\n"));
        assert_eq!(
            without_top_level_block(&api, "compile_timings"),
            without_top_level_block(&reference, "compile_timings")
        );
    }

    #[tokio::test]
    async fn parity_dag() {
        let (_dir, models_dir, config_path) = minimal_dag_project();
        let state_path = pinned_state_path(&models_dir);
        let state = pinned_server(models_dir.clone(), Some(config_path.clone()), &state_path);
        // Settle the compile first: `GET /dag` marks each node against it.
        state.recompile().await;
        let base = spawn_router(state.clone()).await;
        let resp = reqwest::get(format!("{base}/api/v1/dag")).await.unwrap();
        assert_eq!(resp.status(), 200);
        let api = resp.text().await.unwrap();

        let compile = state.compile_result.read().await;
        let reference = reference_bytes(&mark_compiled_nodes(
            dag_output(
                &config_path,
                &state_path,
                // `pinned_server` builds state the way `serve` without
                // `--models` does, so the reference is `rocky dag` without
                // `--models` too. Passing an explicit dir on this side only
                // would compare two different commands.
                None,
                None,
                None,
                false,
                None,
            )
            .unwrap(),
            compile.as_ref(),
        ));
        // Byte parity with `rocky dag`, plus the one field the route adds.
        assert_eq!(api, reference, "GET /dag must match `rocky dag`");
        assert!(api.contains("\"compiled\": true"), "{api}");
    }

    /// A project with two transformation pipelines: `core` reads `models/`,
    /// `reporting` reads `reporting/`. One model in each, `stg` and `rpt`.
    fn two_root_project() -> (tempfile::TempDir, PathBuf) {
        let dir = tempfile::tempdir().unwrap();
        for (sub, model) in [("models", "stg"), ("reporting", "rpt")] {
            write_root_model(&dir.path().join(sub), model);
        }
        let config_path = dir.path().join("rocky.toml");
        std::fs::write(
            &config_path,
            "[adapter]\ntype = \"duckdb\"\npath = \"test.duckdb\"\n\n\
             [pipeline.core]\ntype = \"transformation\"\nmodels = \"models/**\"\n\n\
             [pipeline.core.target.governance]\nauto_create_schemas = true\n\n\
             [pipeline.reporting]\ntype = \"transformation\"\nmodels = \"reporting/**\"\n\n\
             [pipeline.reporting.target.governance]\nauto_create_schemas = true\n",
        )
        .unwrap();
        (dir, config_path)
    }

    /// One full-refresh model named `model` in `root`.
    fn write_root_model(root: &std::path::Path, model: &str) {
        std::fs::create_dir_all(root).unwrap();
        std::fs::write(root.join(format!("{model}.sql")), "SELECT 1 AS id").unwrap();
        std::fs::write(
            root.join(format!("{model}.toml")),
            format!(
                "name = \"{model}\"\n\n[strategy]\ntype = \"full_refresh\"\n\n\
                 [target]\ncatalog = \"c\"\nschema = \"s\"\ntable = \"{model}\"\n"
            ),
        )
        .unwrap();
    }

    /// #2011: with `serve` holding the defaulted `models/` directory, the DAG
    /// walks every transformation pipeline's own root. The server compile now
    /// reads the same roots, so a model under `reporting/` is drawn, marked
    /// compiled, listed by `GET /api/v1/models`, and served by
    /// `GET /api/v1/models/{name}`. It used to answer 404.
    #[tokio::test]
    async fn the_server_compiles_every_pipelines_models_without_an_explicit_models_dir() {
        let (dir, config_path) = two_root_project();
        let models_dir = dir.path().join("models");
        let state_path = pinned_state_path(dir.path());
        let state = pinned_server(models_dir, Some(config_path), &state_path);
        let outcome = state.recompile().await;
        assert!(outcome.compile_error.is_none(), "{outcome:?}");
        let base = spawn_router(state.clone()).await;

        let resp = reqwest::get(format!("{base}/api/v1/dag")).await.unwrap();
        assert_eq!(resp.status(), 200);
        let dag: serde_json::Value = resp.json().await.unwrap();
        let mark = |label: &str| {
            dag["nodes"]
                .as_array()
                .unwrap()
                .iter()
                .find(|n| n["label"] == label && n["kind"] == "transformation")
                .unwrap_or_else(|| panic!("{label} must be in the served DAG: {dag}"))["compiled"]
                .clone()
        };
        assert_eq!(mark("stg"), serde_json::json!(true));
        assert_eq!(mark("rpt"), serde_json::json!(true));
        // Only transformation nodes carry the mark.
        for node in dag["nodes"].as_array().unwrap() {
            if node["kind"] != "transformation" {
                assert!(node.get("compiled").is_none(), "{node}");
            }
        }

        // The list and the detail route agree with the DAG.
        let list: serde_json::Value = reqwest::get(format!("{base}/api/v1/models"))
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(list["count"], 2, "{list}");
        for name in ["stg", "rpt"] {
            let served = reqwest::get(format!("{base}/api/v1/models/{name}"))
                .await
                .unwrap();
            assert_eq!(served.status(), 200, "{name}");
        }

        // No compile result: no node is servable, so every mark is false.
        let marked = mark_compiled_nodes(
            dag_output(
                &dir.path().join("rocky.toml"),
                &state_path,
                None,
                None,
                None,
                false,
                None,
            )
            .unwrap(),
            None,
        );
        let transformation: Vec<_> = marked
            .nodes
            .iter()
            .filter(|n| n.kind == "transformation")
            .collect();
        assert_eq!(transformation.len(), 2);
        assert!(transformation.iter().all(|n| n.compiled == Some(false)));
    }

    /// An explicit `--models` still compiles that one directory, and the DAG
    /// still reads it as a whole-project override (#1261). Here every
    /// pipeline then reads `models/`, so `rpt` is in neither the compile nor
    /// the graph.
    #[tokio::test]
    async fn an_explicit_models_dir_still_compiles_only_that_directory() {
        let (dir, config_path) = two_root_project();
        let state_path = pinned_state_path(dir.path());
        let state = ServerState::with_auth_and_webhook(
            dir.path().join("models"),
            true, // `serve --models models`
            None,
            Some(config_path),
            None,
            Vec::new(),
            Some(state_path),
            None,
            None,
            None,
            rocky_server::state::SettingsSnapshot::default(),
        );
        let outcome = state.recompile().await;
        assert!(outcome.compile_error.is_none(), "{outcome:?}");
        let base = spawn_router(state.clone()).await;
        let stg = reqwest::get(format!("{base}/api/v1/models/stg"))
            .await
            .unwrap();
        assert_eq!(stg.status(), 200);
        let rpt = reqwest::get(format!("{base}/api/v1/models/rpt"))
            .await
            .unwrap();
        assert_eq!(rpt.status(), 404);
    }

    /// A pipeline whose models folder is missing: `GET /api/v1/compile` gives
    /// the `W014` warning the server's own compile gives, so the Problems tab
    /// does not show green for a project `rocky run` refuses (#2860).
    #[tokio::test]
    async fn the_compile_route_warns_about_a_missing_pipeline_folder() {
        let (dir, config_path) = two_root_project();
        std::fs::remove_dir_all(dir.path().join("reporting")).unwrap();
        let state_path = pinned_state_path(dir.path());
        let state = pinned_server(dir.path().join("models"), Some(config_path), &state_path);
        state.recompile().await;
        let base = spawn_router(state.clone()).await;
        let out: serde_json::Value = reqwest::get(format!("{base}/api/v1/compile"))
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let w014: Vec<_> = out["diagnostics"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|d| d["code"] == "W014")
            .collect();
        assert_eq!(w014.len(), 1, "{out}");
        assert!(
            w014[0]["message"].as_str().unwrap().contains("reporting"),
            "{out}"
        );
        assert_eq!(out["has_errors"], false, "{out}");
    }

    /// `allow_empty_models = true` says the empty pipeline is on purpose: no
    /// warning, so the tab can be green.
    #[tokio::test]
    async fn the_compile_route_is_silent_for_an_allowed_empty_pipeline() {
        let (dir, config_path) = two_root_project();
        std::fs::remove_dir_all(dir.path().join("reporting")).unwrap();
        let toml = std::fs::read_to_string(&config_path).unwrap().replace(
            "models = \"reporting/**\"\n",
            "models = \"reporting/**\"\nallow_empty_models = true\n",
        );
        assert!(toml.contains("allow_empty_models"), "{toml}");
        std::fs::write(&config_path, toml).unwrap();
        let state_path = pinned_state_path(dir.path());
        let state = pinned_server(dir.path().join("models"), Some(config_path), &state_path);
        state.recompile().await;
        let base = spawn_router(state.clone()).await;
        let out: serde_json::Value = reqwest::get(format!("{base}/api/v1/compile"))
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(out["models"], 1, "{out}");
        assert!(
            out["diagnostics"]
                .as_array()
                .unwrap()
                .iter()
                .all(|d| d["code"] != "W014"),
            "{out}"
        );
    }

    /// With an explicit `--models`, `GET /api/v1/compile` reads only that
    /// folder, and does not warn about another pipeline's missing folder.
    #[tokio::test]
    async fn the_compile_route_reads_only_an_explicit_models_dir() {
        let (dir, config_path) = two_root_project();
        std::fs::remove_dir_all(dir.path().join("reporting")).unwrap();
        let state_path = pinned_state_path(dir.path());
        let state = ServerState::with_auth_and_webhook(
            dir.path().join("models"),
            true, // `serve --models models`
            None,
            Some(config_path),
            None,
            Vec::new(),
            Some(state_path),
            None,
            None,
            None,
            rocky_server::state::SettingsSnapshot::default(),
        );
        state.recompile().await;
        let base = spawn_router(state.clone()).await;
        let out: serde_json::Value = reqwest::get(format!("{base}/api/v1/compile"))
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(out["models"], 1, "{out}");
        assert!(
            out["diagnostics"]
                .as_array()
                .unwrap()
                .iter()
                .all(|d| d["code"] != "W014"),
            "{out}"
        );
    }

    #[test]
    fn project_relative_strips_the_project_root() {
        let root = std::path::Path::new("/p/proj");
        assert_eq!(
            project_relative("/p/proj/models/a.sql", root).as_deref(),
            Some("models/a.sql")
        );
        assert_eq!(project_relative("/elsewhere/a.sql", root), None);
    }

    /// The union applies each pipeline's `models` glob, as the DAG does: a
    /// model in `models/` that the glob does not match is not compiled.
    #[tokio::test]
    async fn the_server_compile_applies_each_pipelines_models_glob() {
        let dir = tempfile::tempdir().unwrap();
        write_root_model(&dir.path().join("models"), "apple");
        write_root_model(&dir.path().join("models"), "banana");
        let config_path = dir.path().join("rocky.toml");
        std::fs::write(
            &config_path,
            "[adapter]\ntype = \"duckdb\"\npath = \"test.duckdb\"\n\n\
             [pipeline.core]\ntype = \"transformation\"\nmodels = \"models/a*.sql\"\n\n\
             [pipeline.core.target.governance]\nauto_create_schemas = true\n",
        )
        .unwrap();
        let state_path = pinned_state_path(dir.path());
        let state = pinned_server(dir.path().join("models"), Some(config_path), &state_path);
        let outcome = state.recompile().await;
        assert!(outcome.compile_error.is_none(), "{outcome:?}");
        let base = spawn_router(state.clone()).await;
        let list: serde_json::Value = reqwest::get(format!("{base}/api/v1/models"))
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(list["count"], 1, "{list}");
        let banana = reqwest::get(format!("{base}/api/v1/models/banana"))
            .await
            .unwrap();
        assert_eq!(banana.status(), 404);
    }

    /// Two files sharing a model name in two pipelines' directories: `rocky
    /// dag` refuses the project, but the server keeps serving `models/` and
    /// reports the same error as a diagnostic (#2011).
    #[tokio::test]
    async fn a_duplicate_model_name_across_pipelines_falls_back_to_models_dir() {
        let (dir, config_path) = two_root_project();
        write_root_model(&dir.path().join("reporting"), "stg");
        let state_path = pinned_state_path(dir.path());
        let state = pinned_server(
            dir.path().join("models"),
            Some(config_path.clone()),
            &state_path,
        );
        let outcome = state.recompile().await;
        assert!(outcome.compile_error.is_none(), "{outcome:?}");
        let dag_error = dag_output(&config_path, &state_path, None, None, None, false, None)
            .expect_err("`rocky dag` refuses the same project");
        let dag_error = format!("{dag_error:#}");
        assert!(
            dag_error.contains("duplicate model name 'stg'"),
            "{dag_error}"
        );
        {
            let guard = state.compile_result.read().await;
            let result = guard.as_ref().expect("models/ is still compiled");
            assert!(
                result
                    .diagnostics
                    .iter()
                    .any(|d| d.message.contains(&dag_error)),
                "the dag error is reported: {:?}",
                result.diagnostics
            );
        }

        let base = spawn_router(state.clone()).await;
        let list = reqwest::get(format!("{base}/api/v1/models")).await.unwrap();
        assert_eq!(list.status(), 200);
    }

    /// A project whose transformation pipeline declares a **custom** model root,
    /// so the conventional `models/` directory does not exist at all.
    fn custom_root_dag_project() -> (tempfile::TempDir, PathBuf) {
        let dir = tempfile::tempdir().unwrap();
        let transforms = dir.path().join("transforms");
        std::fs::create_dir_all(&transforms).unwrap();

        std::fs::write(transforms.join("stg.sql"), "SELECT 1 AS id").unwrap();
        std::fs::write(
            transforms.join("stg.toml"),
            "name = \"stg\"\n\n[strategy]\ntype = \"full_refresh\"\n\n\
             [target]\ncatalog = \"c\"\nschema = \"s\"\ntable = \"stg\"\n",
        )
        .unwrap();
        // A real column dependency, so column lineage has an edge to assert on
        // rather than only a `Result::is_ok` to check.
        std::fs::write(transforms.join("fct.sql"), "SELECT id FROM stg").unwrap();
        std::fs::write(
            transforms.join("fct.toml"),
            "name = \"fct\"\ndepends_on = [\"stg\"]\n\n[strategy]\ntype = \"full_refresh\"\n\n\
             [target]\ncatalog = \"c\"\nschema = \"s\"\ntable = \"fct\"\n",
        )
        .unwrap();

        let config_path = dir.path().join("rocky.toml");
        std::fs::write(
            &config_path,
            "[adapter]\ntype = \"duckdb\"\npath = \"test.duckdb\"\n\n\
             [pipeline.p]\ntype = \"transformation\"\nmodels = \"transforms/**\"\n\n\
             [pipeline.p.target.governance]\nauto_create_schemas = true\n",
        )
        .unwrap();

        (dir, config_path)
    }

    /// `GET /api/v1/dag` must match `rocky dag` on a project whose models live
    /// somewhere other than `models/`.
    ///
    /// This is the case the original `parity_dag` structurally could not see. It
    /// passed `models = "models/**"` — the conventional root — so the server's
    /// "override every pipeline with my models dir" behavior picked the same
    /// directory the pipeline had declared anyway, and passing `true` on both
    /// sides of the comparison agreed on the same wrong thing. Here the override
    /// would point at a `models/` that does not exist, so it can only produce an
    /// empty graph (#1261).
    ///
    /// The non-emptiness assertion is load-bearing and comes first: parity
    /// between two empty DAGs is exactly the failure being tested for.
    #[tokio::test]
    async fn parity_dag_custom_models_root() {
        let (dir, config_path) = custom_root_dag_project();
        // What `serve` without `--models` holds: the conventional default,
        // which for this project is a directory that was never created.
        let default_models_dir = dir.path().join("models");
        let state_path = pinned_state_path(dir.path());
        let state = pinned_server(default_models_dir, Some(config_path.clone()), &state_path);
        // Settle the compile first: `GET /dag` marks each node against it.
        state.recompile().await;
        let base = spawn_router(state.clone()).await;
        let resp = reqwest::get(format!("{base}/api/v1/dag")).await.unwrap();
        assert_eq!(resp.status(), 200);
        let api = resp.text().await.unwrap();

        // The served body is never deserialized. The load-bearing check comes
        // first: the custom-root model must reach the served DAG at all.
        assert!(
            api.contains("\"label\": \"stg\""),
            "the custom-root model must reach the served DAG: {api}"
        );

        // The reference is built from the config and the compile, not from
        // anything the route served.
        let compile = state.compile_result.read().await;
        let expected = mark_compiled_nodes(
            dag_output(&config_path, &state_path, None, None, None, false, None).unwrap(),
            compile.as_ref(),
        );
        drop(compile);
        let stg = expected
            .nodes
            .iter()
            .find(|n| n.label == "stg")
            .expect("the custom-root model must reach the reference DAG");

        // Finding 1: the node existing is not enough. Enrichment reads a flat
        // name-keyed model list, and deriving that from the fallback `models/`
        // while building the graph per pipeline produced a correctly-shaped node
        // whose target and strategy were silently `null`.
        let target = stg.target.as_ref().expect("node must carry its target");
        assert_eq!(
            target.table, "stg",
            "node must carry its target, not just its name"
        );
        assert_eq!(target.schema, "s");
        assert!(
            stg.strategy.is_some(),
            "node must carry its materialization strategy"
        );

        assert_eq!(
            api,
            reference_bytes(&expected),
            "GET /dag must match `rocky dag`"
        );
        // #2011: the graph names `stg` from `transforms/`, and the server
        // compiles the pipeline's own root rather than the defaulted
        // `models/`, which does not exist here.
        assert_eq!(stg.compiled, Some(true), "{api}");

        // A single custom root is still a root the compiler can read, so
        // `--column-lineage` must keep working here. Asserting on the EDGES,
        // not on `is_ok`: an empty lineage list is also `Ok`, so a bare
        // success check would have passed against the pre-fix code that
        // compiled the wrong directory.
        let lineage = dag_output(&config_path, &state_path, None, None, None, true, None)
            .expect("one model root must still compile column lineage")
            .column_lineage;
        assert!(
            lineage
                .iter()
                .any(|e| e.source.model == "stg" && e.target.model == "fct"),
            "expected a stg->fct column edge, got {lineage:?}"
        );
    }

    /// Column lineage must be compiled from the same glob-selected model
    /// objects as the DAG, not by re-reading their whole base directory.
    ///
    /// Before #1293 the graph correctly excluded `customers` after full-glob
    /// matching was added, but the lineage path compiled `models/` again. A
    /// valid excluded model leaked an edge into the output; making that same
    /// sidecar malformed erased the selected `orders` lineage instead.
    #[tokio::test]
    async fn dag_column_lineage_uses_only_glob_selected_models() {
        let dir = tempfile::tempdir().unwrap();
        let models = dir.path().join("models");
        std::fs::create_dir_all(&models).unwrap();

        for (name, sql, depends) in [
            // A bare run variable must be substituted before dependency and
            // lineage parsing, just like the normal directory compiler does.
            ("orders", "SELECT @var(seed) AS id", ""),
            (
                "orders_rollup",
                "SELECT id FROM orders",
                "depends_on = [\"orders\"]\n",
            ),
            (
                "customers",
                "SELECT id FROM orders",
                "depends_on = [\"orders\"]\n",
            ),
        ] {
            std::fs::write(models.join(format!("{name}.sql")), sql).unwrap();
            std::fs::write(
                models.join(format!("{name}.toml")),
                format!(
                    "name = \"{name}\"\n{depends}\n[strategy]\ntype = \"full_refresh\"\n\n\
                     [target]\ncatalog = \"c\"\nschema = \"s\"\ntable = \"{name}\"\n"
                ),
            )
            .unwrap();
        }

        let config_path = dir.path().join("rocky.toml");
        std::fs::write(
            &config_path,
            "[adapter]\ntype = \"duckdb\"\npath = \"test.duckdb\"\n\n\
             [pipeline.p]\ntype = \"transformation\"\nmodels = \"models/ord*.sql\"\n\n\
             [pipeline.p.target.governance]\nauto_create_schemas = true\n",
        )
        .unwrap();
        let state_path = pinned_state_path(dir.path());

        let output = dag_output(&config_path, &state_path, None, None, None, true, None)
            .expect("glob-selected DAG lineage must compile");
        let transformation_models: std::collections::HashSet<&str> = output
            .nodes
            .iter()
            .filter(|node| node.kind == "transformation")
            .map(|node| node.label.as_str())
            .collect();
        assert_eq!(
            transformation_models,
            std::collections::HashSet::from(["orders", "orders_rollup"])
        );
        assert!(
            output.column_lineage.iter().any(|edge| {
                edge.source.model == "orders" && edge.target.model == "orders_rollup"
            }),
            "selected-model lineage must remain visible: {:?}",
            output.column_lineage
        );
        for edge in &output.column_lineage {
            assert!(
                transformation_models.contains(edge.source.model.as_str())
                    && transformation_models.contains(edge.target.model.as_str()),
                "lineage endpoint absent from DAG: {edge:?}"
            );
        }

        std::fs::write(models.join("customers.toml"), "name = [\n").unwrap();
        let after_malformed = dag_output(&config_path, &state_path, None, None, None, true, None)
            .expect("a malformed excluded sidecar must not erase selected lineage");
        assert!(
            after_malformed.column_lineage.iter().any(|edge| {
                edge.source.model == "orders" && edge.target.model == "orders_rollup"
            }),
            "selected lineage disappeared after excluded sidecar broke: {:?}",
            after_malformed.column_lineage
        );
    }

    /// A project with no transformation pipeline at all.
    fn replication_only_project() -> (tempfile::TempDir, PathBuf) {
        let dir = tempfile::tempdir().unwrap();
        let config_path = dir.path().join("rocky.toml");
        std::fs::write(
            &config_path,
            "[adapter.local]\ntype = \"duckdb\"\n\n\
             [pipeline.load]\ntype = \"replication\"\nstrategy = \"full_refresh\"\n\n\
             [pipeline.load.source]\nadapter = \"local\"\n\n\
             [pipeline.load.source.schema_pattern]\nprefix = \"raw__\"\n\
             separator = \"__\"\ncomponents = [\"source\"]\n\n\
             [pipeline.load.target]\nadapter = \"local\"\n\
             catalog_template = \"warehouse\"\nschema_template = \"analytics\"\n",
        )
        .unwrap();
        (dir, config_path)
    }

    /// Zero model roots is "no lineage exists", not "lineage is unavailable".
    ///
    /// Folding the zero case into the several-roots refusal made
    /// `rocky dag --column-lineage` fail on every replication-only project with
    /// a complaint about "different model directories" it does not have — a
    /// regression against a call that previously succeeded with an empty list.
    #[tokio::test]
    async fn dag_column_lineage_allows_project_with_no_models() {
        let (dir, config_path) = replication_only_project();
        let state_path = pinned_state_path(dir.path());

        let out = dag_output(&config_path, &state_path, None, None, None, true, None)
            .expect("a project with no transformation models must not refuse lineage");
        assert!(out.column_lineage.is_empty());
    }

    /// #1320: a compile failure must be distinguishable from "no lineage".
    ///
    /// The tolerance is deliberate and stays — a lineage-only problem must not
    /// break `rocky dag` itself. What it may not do is report the failure as
    /// an *answer*: a consumer reading zero edges off a project Rocky cannot
    /// parse would conclude there is nothing to trace.
    #[tokio::test]
    async fn dag_column_lineage_says_so_when_the_compile_failed() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("transforms");
        std::fs::create_dir_all(&root).unwrap();

        // Valid sidecar, SQL the parser cannot read.
        std::fs::write(root.join("broken.sql"), "this is not sql at all ;;; ((").unwrap();
        std::fs::write(
            root.join("broken.toml"),
            "name = \"broken\"\n\n[strategy]\ntype = \"full_refresh\"\n\n\
             [target]\ncatalog = \"c\"\nschema = \"s\"\ntable = \"broken\"\n",
        )
        .unwrap();

        let config_path = dir.path().join("rocky.toml");
        std::fs::write(
            &config_path,
            "[adapter]\ntype = \"duckdb\"\npath = \"test.duckdb\"\n\n\
             [pipeline.p]\ntype = \"transformation\"\nmodels = \"transforms/**\"\n\n\
             [pipeline.p.target.governance]\nauto_create_schemas = true\n",
        )
        .unwrap();
        let state_path = pinned_state_path(dir.path());

        let out = dag_output(&config_path, &state_path, None, None, None, true, None)
            .expect("a lineage-only compile failure must not fail `rocky dag`");

        assert!(out.column_lineage.is_empty());
        assert!(
            out.column_lineage_unavailable.is_some(),
            "an unparseable project must not report zero edges as an answer"
        );

        // And `rocky dag` without `--column-lineage` is untouched: the
        // tolerance this guards is that a lineage problem cannot break the DAG.
        let plain = dag_output(&config_path, &state_path, None, None, None, false, None)
            .expect("the DAG itself must still build");
        assert!(
            plain.column_lineage_unavailable.is_none(),
            "not asking for lineage is not the same as lineage being unavailable"
        );
    }

    /// The control: a project that genuinely has no lineage says nothing is
    /// wrong, so the flag above means what it claims.
    #[tokio::test]
    async fn dag_column_lineage_reports_available_when_it_really_is_empty() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("transforms");
        std::fs::create_dir_all(&root).unwrap();
        // One model, no upstream — compiles fine, produces no lineage edge.
        std::fs::write(root.join("solo.sql"), "SELECT 1 AS id").unwrap();
        std::fs::write(
            root.join("solo.toml"),
            "name = \"solo\"\n\n[strategy]\ntype = \"full_refresh\"\n\n\
             [target]\ncatalog = \"c\"\nschema = \"s\"\ntable = \"solo\"\n",
        )
        .unwrap();

        let config_path = dir.path().join("rocky.toml");
        std::fs::write(
            &config_path,
            "[adapter]\ntype = \"duckdb\"\npath = \"test.duckdb\"\n\n\
             [pipeline.p]\ntype = \"transformation\"\nmodels = \"transforms/**\"\n\n\
             [pipeline.p.target.governance]\nauto_create_schemas = true\n",
        )
        .unwrap();
        let state_path = pinned_state_path(dir.path());

        let out = dag_output(&config_path, &state_path, None, None, None, true, None)
            .expect("a healthy project must compile");
        assert!(
            out.column_lineage_unavailable.is_none(),
            "a compile that succeeded must report its empty lineage as an answer"
        );
    }

    /// `--column-lineage` must not fail on the ordinary nested layout: staging
    /// models one level down feeding marts at the root.
    ///
    /// The lineage compile now uses the DAG's OWN already-loaded model set
    /// (`compile_preloaded_models`) rather than re-reading the models
    /// directory, so `stg` is no longer invisible to it and the compiler no
    /// longer reports `unknown dependency 'stg'` for this shape.
    ///
    /// A previous revision surfaced that error instead of swallowing it and so
    /// turned this — the single most common project shape — into a hard
    /// failure. That tolerance is still asserted, but the edge itself is now
    /// pinned too: checking node labels alone would stay green if the lineage
    /// silently regressed to the old root-only read.
    #[tokio::test]
    async fn dag_column_lineage_tolerates_nested_model_layout() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("transforms");
        std::fs::create_dir_all(root.join("staging")).unwrap();

        std::fs::write(root.join("staging").join("stg.sql"), "SELECT 1 AS id").unwrap();
        std::fs::write(
            root.join("staging").join("stg.toml"),
            "name = \"stg\"\n\n[strategy]\ntype = \"full_refresh\"\n\n\
             [target]\ncatalog = \"c\"\nschema = \"s\"\ntable = \"stg\"\n",
        )
        .unwrap();
        std::fs::write(root.join("fct.sql"), "SELECT id FROM stg").unwrap();
        std::fs::write(
            root.join("fct.toml"),
            "name = \"fct\"\ndepends_on = [\"stg\"]\n\n[strategy]\ntype = \"full_refresh\"\n\n\
             [target]\ncatalog = \"c\"\nschema = \"s\"\ntable = \"fct\"\n",
        )
        .unwrap();

        let config_path = dir.path().join("rocky.toml");
        std::fs::write(
            &config_path,
            "[adapter]\ntype = \"duckdb\"\npath = \"test.duckdb\"\n\n\
             [pipeline.p]\ntype = \"transformation\"\nmodels = \"transforms/**\"\n\n\
             [pipeline.p.target.governance]\nauto_create_schemas = true\n",
        )
        .unwrap();
        let state_path = pinned_state_path(dir.path());

        let out = dag_output(&config_path, &state_path, None, None, None, true, None)
            .expect("the ordinary nested layout must not fail `--column-lineage`");
        // Both models are in the DAG even though the compile cannot see one.
        let labels: Vec<&str> = out.nodes.iter().map(|n| n.label.as_str()).collect();
        assert!(labels.contains(&"stg"), "nested model missing: {labels:?}");
        assert!(labels.contains(&"fct"), "root model missing: {labels:?}");

        // The point of compiling the DAG's own model set: the nested `stg` is
        // visible to lineage, so the `stg -> fct` edge exists. Labels alone
        // would not catch a regression to the old root-only read.
        let edges: Vec<(&str, &str)> = out
            .edges
            .iter()
            .map(|e| (e.from.as_str(), e.to.as_str()))
            .collect();
        assert!(
            edges
                .iter()
                .any(|(f, t)| f.contains("stg") && t.contains("fct")),
            "the nested model must contribute a lineage edge, not just a node: {edges:?}"
        );
    }

    /// A configured-but-empty root is not a second root.
    ///
    /// Counting roots by what *resolves* rather than by what actually yields
    /// models refuses a project whose only models live under one directory,
    /// merely because a sibling pipeline points at an empty one.
    #[tokio::test]
    async fn dag_column_lineage_ignores_roots_that_contribute_nothing() {
        let (dir, config_path) = custom_root_dag_project();
        // A second transformation pipeline whose directory exists but is empty.
        std::fs::create_dir_all(dir.path().join("unused")).unwrap();
        let mut cfg = std::fs::read_to_string(&config_path).unwrap();
        cfg.push_str(
            "\n[pipeline.empty]\ntype = \"transformation\"\nmodels = \"unused/**\"\n\n\
             [pipeline.empty.target.governance]\nauto_create_schemas = true\n",
        );
        std::fs::write(&config_path, cfg).unwrap();

        let state_path = pinned_state_path(dir.path());
        let out = dag_output(&config_path, &state_path, None, None, None, true, None)
            .expect("an empty root must not count as a second root");
        assert!(
            !out.column_lineage.is_empty(),
            "the contributing root's lineage must still be compiled"
        );
    }

    /// Two transformation pipelines whose model roots differ.
    fn split_root_dag_project() -> (tempfile::TempDir, PathBuf) {
        let dir = tempfile::tempdir().unwrap();
        // `fct` in the gold root reads `stg` from the silver root, so the
        // fixture exercises a cross-PIPELINE edge, not just two islands.
        for (sub, model, sql, depends) in [
            ("silver", "stg", "SELECT 1 AS id", ""),
            (
                "gold",
                "fct",
                "SELECT id FROM stg",
                "depends_on = [\"stg\"]\n",
            ),
        ] {
            let root = dir.path().join(sub);
            std::fs::create_dir_all(&root).unwrap();
            std::fs::write(root.join(format!("{model}.sql")), sql).unwrap();
            std::fs::write(
                root.join(format!("{model}.toml")),
                format!(
                    "name = \"{model}\"\n{depends}\n[strategy]\ntype = \"full_refresh\"\n\n\
                     [target]\ncatalog = \"c\"\nschema = \"s\"\ntable = \"{model}\"\n"
                ),
            )
            .unwrap();
        }

        let config_path = dir.path().join("rocky.toml");
        std::fs::write(
            &config_path,
            "[adapter]\ntype = \"duckdb\"\npath = \"test.duckdb\"\n\n\
             [pipeline.silver]\ntype = \"transformation\"\nmodels = \"silver/**\"\n\n\
             [pipeline.silver.target.governance]\nauto_create_schemas = true\n\n\
             [pipeline.gold]\ntype = \"transformation\"\nmodels = \"gold/**\"\n\n\
             [pipeline.gold.target.governance]\nauto_create_schemas = true\n",
        )
        .unwrap();

        (dir, config_path)
    }

    /// Split model roots now yield real column lineage.
    ///
    /// This used to assert *empty*, on the reasoning that the compiler reads
    /// one root and none covers both. That reasoning expired: lineage compiles
    /// the DAG's own model set rather than re-reading a directory, so a set
    /// spanning several roots is as compilable as one from a single root. The
    /// old behaviour deferred correctness to #1262, which has since closed —
    /// leaving cross-pipeline lineage silently dropped for no live reason.
    ///
    /// The fixture is built for exactly this: `fct` in the gold root reads
    /// `stg` from the silver root.
    #[tokio::test]
    async fn dag_column_lineage_spans_split_model_roots() {
        let (dir, config_path) = split_root_dag_project();
        let state_path = pinned_state_path(dir.path());

        let out = dag_output(&config_path, &state_path, None, None, None, true, None)
            .expect("split model roots must not fail `--column-lineage`");
        assert!(
            out.column_lineage_unavailable.is_none(),
            "several roots is no longer a reason lineage cannot be computed: {:?}",
            out.column_lineage_unavailable
        );
        assert!(
            out.column_lineage
                .iter()
                .any(|e| e.source.model == "stg" && e.target.model == "fct"),
            "the cross-ROOT column edge must be reported, not dropped: {:?}",
            out.column_lineage
        );

        // The DAG itself — the thing #1261 is actually about — is complete, with
        // a node from each root and the cross-pipeline edge between them.
        let labels: Vec<&str> = out.nodes.iter().map(|n| n.label.as_str()).collect();
        assert!(labels.contains(&"stg"), "silver root missing: {labels:?}");
        assert!(labels.contains(&"fct"), "gold root missing: {labels:?}");
        assert!(
            out.edges
                .iter()
                .any(|e| e.from.contains("stg") && e.to.contains("fct")),
            "the cross-pipeline edge must survive: {:?}",
            out.edges
        );
    }

    /// GET `url`, retrying while the endpoint returns a *documented-retryable*
    /// `503 engine_busy`. The three state-backed read routes open the redb
    /// store read-only, and redb takes an unconditional `flock` on open; the
    /// store's open-retry budget is only ~250ms (tuned for the LSP-vs-CLI
    /// keystroke race), which a loaded CI runner can exhaust — so the handler
    /// correctly returns the retryable 503 rather than blocking forever. Real
    /// embedders back off and retry on that 503; the parity assertion should
    /// too, instead of demanding 200 on the first request.
    ///
    /// The contender is not only an external process. `ServerState::with_auth`
    /// spawns `recompile()`, which opens the same store read-only via
    /// `load_cached_source_schemas`, and `open_redb_with_retry` calls
    /// `Database::create` for read-only opens too — so redb's in-process
    /// `DatabaseAlreadyOpen` guard fires between two read-only opens in a
    /// single test process. Rocky's own advisory lock is taken only for
    /// `OpenMode::ReadWrite`, so it does not mediate this.
    ///
    /// The rule: **any** api test whose request can fall through to a durable
    /// read must go through this helper. A test that pre-populates
    /// `state.jobs` and returns from the in-memory registry does not open the
    /// store and is exempt.
    async fn get_retrying_on_busy(url: &str) -> reqwest::Response {
        for _ in 0..40 {
            let resp = reqwest::get(url).await.unwrap();
            if resp.status() != reqwest::StatusCode::SERVICE_UNAVAILABLE {
                return resp;
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        panic!("{url} still returning 503 engine_busy after ~2s of retries");
    }

    #[tokio::test]
    async fn parity_runs_history_metrics_on_empty_state() {
        // A hermetic, empty state store. The API and the CLI core share ONE
        // pinned path, so they read identical bytes without either side
        // re-resolving.
        let dir = tempfile::tempdir().unwrap();
        let models_dir = dir.path().join("models");
        std::fs::create_dir_all(&models_dir).unwrap();
        let state_path = pinned_state_path(&models_dir);
        assert!(!state_path.exists(), "precondition: never-run project");

        let app = router(pinned_server(models_dir.clone(), None, &state_path));

        async fn get(app: &Router, path: &str) -> String {
            let response = app
                .clone()
                .oneshot(
                    axum::http::Request::builder()
                        .uri(path)
                        .body(axum::body::Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(response.status(), axum::http::StatusCode::OK);
            let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
                .await
                .unwrap();
            String::from_utf8(bytes.to_vec()).unwrap()
        }

        // /runs
        assert_eq!(
            get(&app, "/api/v1/runs").await,
            reference_bytes(&history_runs_output(&state_path, None, false).unwrap())
        );

        // /models/{name}/history
        assert_eq!(
            get(&app, "/api/v1/models/some_model/history").await,
            reference_bytes(
                &model_history_output(&state_path, "some_model", None, false, 20).unwrap()
            )
        );

        // /models/{name}/metrics
        assert_eq!(
            get(&app, "/api/v1/models/some_model/metrics").await,
            reference_bytes(
                &metrics_output(&state_path, "some_model", false, None, false).unwrap()
            )
        );
        assert!(!state_path.exists(), "GET routes must not create state");
    }

    /// Minimal on-disk transformation project (rocky.toml + one model) for the
    /// `/dag` parity test. Mirrors the playground's config shape.
    fn minimal_dag_project() -> (tempfile::TempDir, PathBuf, PathBuf) {
        let dir = tempfile::tempdir().unwrap();
        let models_dir = dir.path().join("models");
        std::fs::create_dir_all(&models_dir).unwrap();

        let mut sql = std::fs::File::create(models_dir.join("raw.sql")).unwrap();
        write!(sql, "SELECT 1 AS id").unwrap();
        let mut toml = std::fs::File::create(models_dir.join("raw.toml")).unwrap();
        write!(
            toml,
            "name = \"raw\"\n\n[strategy]\ntype = \"full_refresh\"\n\n\
             [target]\ncatalog = \"c\"\nschema = \"s\"\ntable = \"raw\"\n"
        )
        .unwrap();

        let config_path = dir.path().join("rocky.toml");
        let mut cfg = std::fs::File::create(&config_path).unwrap();
        write!(
            cfg,
            "[adapter]\ntype = \"duckdb\"\npath = \"test.duckdb\"\n\n\
             [pipeline.p]\ntype = \"transformation\"\nmodels = \"models/**\"\n\n\
             [pipeline.p.target.governance]\nauto_create_schemas = true\n"
        )
        .unwrap();

        (dir, models_dir, config_path)
    }

    /// A transformation project whose pipeline declares an every-minute cron
    /// schedule, plus a pinned state path and a `ServerState` bound to the
    /// config. The state store is created up front so the read path sees a real
    /// (empty) store rather than the missing-file branch.
    fn scheduled_project() -> (tempfile::TempDir, PathBuf, Arc<ServerState>) {
        let dir = tempfile::tempdir().unwrap();
        let models_dir = dir.path().join("models");
        std::fs::create_dir_all(&models_dir).unwrap();
        std::fs::write(models_dir.join("m.sql"), "SELECT 1 AS id").unwrap();
        std::fs::write(
            models_dir.join("m.toml"),
            "name = \"m\"\n\n[strategy]\ntype = \"full_refresh\"\n\n\
             [target]\ncatalog = \"c\"\nschema = \"s\"\ntable = \"m\"\n",
        )
        .unwrap();

        let config_path = dir.path().join("rocky.toml");
        std::fs::write(
            &config_path,
            "[adapter]\ntype = \"duckdb\"\npath = \"test.duckdb\"\n\n\
             [pipeline.sales]\ntype = \"transformation\"\nmodels = \"models/**\"\n\n\
             [pipeline.sales.target.governance]\nauto_create_schemas = true\n\n\
             [pipeline.sales.schedule]\ncron = \"* * * * *\"\ntimezone = \"UTC\"\n",
        )
        .unwrap();

        let state_path = pinned_state_path(&models_dir);
        drop(rocky_core::state::StateStore::open(&state_path).unwrap());
        let state = ServerState::with_auth(
            models_dir,
            None,
            Some(config_path.clone()),
            None,
            Vec::new(),
            Some(state_path),
        );
        (dir, config_path, state)
    }

    #[tokio::test]
    async fn schedule_status_reports_a_configured_cron() {
        let (_dir, _config, state) = scheduled_project();
        let base = spawn_router(state).await;

        let resp = get_retrying_on_busy(&format!("{base}/api/v1/schedule")).await;
        assert_eq!(resp.status(), 200);
        let body: ScheduleStatusOutput = resp.json().await.unwrap();

        assert_eq!(body.timezone, "UTC");
        assert_eq!(body.counts.scheduled, 1);
        assert_eq!(body.counts.enabled, 1);
        let p = &body.pipelines[0];
        assert_eq!(p.pipeline, "sales");
        assert_eq!(p.cron.as_deref(), Some("* * * * *"));
        // No tick has run, so the cron has no anchor yet — reported honestly
        // rather than as a fabricated next fire.
        assert!(p.awaiting_first_anchor);
        assert!(p.next_fire_at.is_none());
        assert!(p.last_evaluated_at.is_none());
        assert!(!p.paused);
        assert_eq!(body.counts.paused, 0);
    }

    /// The bytes the endpoint returns are exactly what the backing function
    /// produces — the endpoint adds no reshaping.
    #[tokio::test]
    async fn schedule_status_matches_the_backing_output() {
        let (_dir, config_path, state) = scheduled_project();
        let state_path = state_path_for(&state);
        let base = spawn_router(Arc::clone(&state)).await;

        let resp = get_retrying_on_busy(&format!("{base}/api/v1/schedule")).await;
        let api = resp.json::<ScheduleStatusOutput>().await.unwrap();

        let rocky_dir = config_path.parent().unwrap().join(".rocky");
        let reference = {
            let _gate = store_gate(&state).await;
            schedule_status_output(&config_path, &state_path, &rocky_dir, chrono::Utc::now())
                .unwrap()
        };
        // `now` differs by the request latency; compare the stable parts.
        assert_eq!(api.timezone, reference.timezone);
        assert_eq!(api.counts.scheduled, reference.counts.scheduled);
        assert_eq!(api.pipelines.len(), reference.pipelines.len());
        assert_eq!(api.pipelines[0].cron, reference.pipelines[0].cron);
    }

    // --- GET /api/v1/settings -------------------------------------------

    /// The three secrets the containment tests configure, each paired with a
    /// name to report INSTEAD of its value.
    const SECRETS: [(&str, &str); 3] = [
        ("the Bearer token", "BEARER_SECRET_ABC"),
        ("the webhook secret", "WEBHOOK_SECRET_DEF"),
        ("a credential from the config", "CONFIG_SECRET_XYZ"),
    ];

    /// A project whose config carries a credential, plus a Bearer token and a
    /// webhook secret — three real secrets, in the three places a settings
    /// route could leak one from.
    fn project_with_three_secrets() -> (tempfile::TempDir, Arc<ServerState>) {
        use rocky_server::auth::{ServeToken, TokenScope};

        let dir = tempfile::tempdir().unwrap();
        let models_dir = dir.path().join("models");
        std::fs::create_dir_all(&models_dir).unwrap();
        std::fs::write(models_dir.join("m.sql"), "SELECT 1 AS id").unwrap();
        std::fs::write(
            models_dir.join("m.toml"),
            "name = \"m\"\n\n[strategy]\ntype = \"full_refresh\"\n\n\
             [target]\ncatalog = \"c\"\nschema = \"s\"\ntable = \"m\"\n",
        )
        .unwrap();

        let config_path = dir.path().join("rocky.toml");
        std::fs::write(
            &config_path,
            "[adapter]\ntype = \"duckdb\"\npath = \"test.duckdb\"\n\n\
             [pipeline.sales]\ntype = \"transformation\"\nmodels = \"models/**\"\n\n\
             [pipeline.sales.target]\nadapter = \"default\"\n\n\
             [state]\nbackend = \"valkey\"\n\
             valkey_url = \"redis://user:CONFIG_SECRET_XYZ@localhost:6379\"\n",
        )
        .unwrap();

        let state = ServerState::with_auth_and_webhook(
            models_dir,
            false,
            None,
            Some(config_path),
            Some(ServeToken {
                secret: "BEARER_SECRET_ABC".to_string(),
                scope: TokenScope::ReadOnly,
            }),
            // One origin CORS can install and one it cannot. The invalid one is
            // what makes `allowed_origins` load-bearing: with a valid-only list
            // the raw and the enforced list are identical, so no assertion on
            // this fixture could tell a correct projection from a raw one.
            vec![
                "https://example.test".to_string(),
                "https://in\nvalid.test".to_string(),
            ],
            None,
            Some(rocky_server::webhook_ingress::WebhookIngress {
                secret: Some("WEBHOOK_SECRET_DEF".to_string()),
                bind_is_loopback: true,
                rocky_dir: dir.path().join(".rocky"),
                rate_limiter: rocky_server::webhook_ingress::WebhookRateLimiter::new(10.0),
            }),
            None,
            None,
            rocky_server::state::SettingsSnapshot {
                bind_host: "127.0.0.1".to_string(),
                scheduler: true,
                webhook_secret: rocky_server::state::WebhookSecret::Present,
                // Left unresolved, exactly as `build_serve_state` leaves it;
                // each test projects with the labels it wants.
                config_labels: std::sync::OnceLock::new(),
            },
        );
        (dir, state)
    }

    /// **Red team, round 2.** The one `rocky.toml` read behind this route is
    /// admission-controlled, so a stuck file cannot occupy blocking workers
    /// without bound.
    ///
    /// `spawn_blocking` cannot be cancelled and `OnceLock::get_or_init` makes
    /// every concurrent caller wait on the one initializer, so without a permit
    /// each concurrent request would hold another worker forever and starve
    /// unrelated blocking work — the state-store reads especially.
    ///
    /// Holding the permit stands in for a read that has not finished.
    #[tokio::test]
    async fn a_settings_read_already_in_flight_is_refused_not_queued() {
        let (_dir, state) = project_with_three_secrets();
        assert!(
            state.settings.config_labels.get().is_none(),
            "the fixture must start unresolved or this exercises the fast path"
        );

        // Stand in for a read still running.
        let _held = Arc::clone(&state.settings_reads)
            .try_acquire_owned()
            .expect("the lane starts free");

        let base = spawn_router(state).await;
        let resp = reqwest::Client::new()
            .get(format!("{base}/api/v1/settings"))
            .header("Authorization", "Bearer BEARER_SECRET_ABC")
            .send()
            .await
            .unwrap();

        assert_eq!(
            resp.status(),
            503,
            "a second read must be refused immediately, not queued behind the first"
        );
        assert!(resp.headers().contains_key("retry-after"));
    }

    /// The other half: once the labels are resolved, later callers take the
    /// fast path and touch neither the permit nor the disk.
    ///
    /// Without this, the refusal above could be satisfied by a route that is
    /// permanently broken after one slow read.
    #[tokio::test]
    async fn a_resolved_settings_read_needs_no_permit() {
        let (_dir, state) = project_with_three_secrets();
        // Resolve once, the way the first request would.
        let Ok(_) = resolve_config_labels(&state).await else {
            panic!("the first read must resolve");
        };
        assert!(state.settings.config_labels.get().is_some());

        // The lane is now irrelevant: hold it and the route still answers.
        let _held = Arc::clone(&state.settings_reads)
            .try_acquire_owned()
            .expect("the lane is free again once the read finished");

        let base = spawn_router(state).await;
        let resp = reqwest::Client::new()
            .get(format!("{base}/api/v1/settings"))
            .header("Authorization", "Bearer BEARER_SECRET_ABC")
            .send()
            .await
            .unwrap();

        assert_eq!(
            resp.status(),
            200,
            "a resolved read must not queue behind the admission lane"
        );
    }

    /// **Red team, round 3.** The whole lifecycle of the bounded config read,
    /// driven by the hazard it exists for: a `rocky.toml` that is a FIFO, so
    /// `read_to_string` genuinely never returns until this test lets it.
    ///
    /// The earlier admission tests could not see any of this. Holding the
    /// permit from outside shows that a held permit refuses a second caller; it
    /// does not show the production path holds one for the read's DURATION.
    /// Dropping the permit inside the blocking closure leaves those tests
    /// passing while every concurrent request goes back to occupying its own
    /// blocking worker — the entire bound, silently gone.
    ///
    /// ```text
    ///   request 1   -> parks in read_to_string on the FIFO, holding the permit
    ///   request 2   -> 503 engine_busy, at once (not queued behind it)
    ///   request 1   -> 504 settings_config_timeout after the deadline
    ///   writer @7s -> the parked read completes and releases the lane
    ///   request 3   -> 200, the route recovers
    /// ```
    ///
    /// # #2153 / #2133: outliving this test is not the same as failing it
    ///
    /// `spawn_blocking` cannot be cancelled, so request 1's read above is
    /// ABANDONED, not stopped, once its deadline fires: it keeps running on its
    /// own OS thread. Dropping a `tokio::Runtime` waits, with no timeout, for
    /// every such thread to finish. A one-shot writer (write once, then exit)
    /// only answers that first, abandoned read -- sampling the hung test
    /// binaries directly caught a SECOND read of this FIFO starting after this
    /// test's writer had already exited, from the server's background
    /// `recompile()`. That read found no writer, blocked forever, and the
    /// runtime's drop hung the whole test BINARY with it (#2153; #2133 is the
    /// duplicate that first hit it under load and killed the binary after it
    /// sat hung for about 53 minutes).
    ///
    /// So the fix has two independent parts:
    ///
    /// - The writer is PERSISTENT: it keeps answering opens of the FIFO, not
    ///   just the first one, for as long as this function lets it run.
    /// - The runtime is built and dropped EXPLICITLY here (not via
    ///   `#[tokio::test]`'s invisible epilogue), so this function -- not a
    ///   macro -- controls exactly when that unbounded wait happens, and keeps
    ///   the writer alive across it. Only once `drop(runtime)` has returned is
    ///   the writer released and joined.
    ///
    /// A wall-clock watchdog thread is the backstop: if this function does not
    /// finish within 60s regardless, it aborts the process so a regression here
    /// fails the `Test` job in about a minute instead of hanging it for hours.
    ///
    /// Unix-only: it needs a FIFO. The repo already guards filesystem-shape
    /// tests this way.
    #[cfg(unix)]
    #[test]
    fn a_stuck_config_read_is_bounded_refused_and_recovers() {
        use std::sync::atomic::{AtomicBool, Ordering};

        // THE WATCHDOG. Its own OS thread, independent of the tokio runtime
        // built below, so it can still act if THAT is what hangs.
        // `_cancel_watchdog`'s `Drop` sends "done" on every exit from this
        // function -- normal return, the re-raised panic at the bottom, or a
        // panic in the setup before `catch_unwind` -- because unwinding runs
        // local destructors. Only a genuine hang leaves it undropped, which is
        // exactly when the watchdog must fire.
        let (done_tx, done_rx) = std::sync::mpsc::channel::<()>();
        struct CancelWatchdog(Option<std::sync::mpsc::Sender<()>>);
        impl Drop for CancelWatchdog {
            fn drop(&mut self) {
                if let Some(tx) = self.0.take() {
                    let _ = tx.send(());
                }
            }
        }
        let _cancel_watchdog = CancelWatchdog(Some(done_tx));
        std::thread::spawn(move || {
            let bound = std::time::Duration::from_secs(60);
            if done_rx.recv_timeout(bound).is_err() {
                // libtest's output capture is inherited by a spawned thread,
                // so a captured `eprintln!` here would sit in a buffer that
                // only gets printed once the test function returns -- which,
                // on the abort below, never happens, so the message would be
                // lost with it. Writing the raw fd instead bypasses that
                // capture and lands in the log immediately.
                let _ = std::io::stderr().write_all(
                    format!(
                        "\nWATCHDOG: a_stuck_config_read_is_bounded_refused_and_recovers \
                         did not finish within {bound:?}; aborting so CI fails fast instead \
                         of hanging on Runtime::drop (#2153, #2133).\n"
                    )
                    .as_bytes(),
                );
                std::process::abort();
            }
        });

        // `keep()`, so the directory OUTLIVES A PANIC.
        //
        // With an ordinary `TempDir`, a failed assertion drops it during
        // unwinding and deletes the FIFO. The writer below then writes to a
        // path that no longer exists, silently, and the parked reader blocks
        // forever on a deleted FIFO — so the test hangs at exactly the moment
        // it is trying to report a failure. That is what happened: the first
        // version of this test detected its mutation correctly and then hung
        // for eight hours instead of saying so.
        //
        // A leaked temp directory on a failing run is the right trade against a
        // stuck job. The success path removes it at the end.
        let root = tempfile::tempdir().unwrap().keep();
        let models_dir = root.join("models");
        std::fs::create_dir_all(&models_dir).unwrap();

        // A `rocky.toml` that is a FIFO: `read_to_string` blocks until someone
        // writes and closes it. This is the hazard the bound exists for, not a
        // stand-in for it.
        let fifo = root.join("rocky.toml");
        assert!(
            std::process::Command::new("mkfifo")
                .arg(&fifo)
                .status()
                .expect("mkfifo runs")
                .success(),
            "could not create the FIFO this test needs"
        );

        // THE PERSISTENT WRITER. Answers every open of the FIFO for write, not
        // just the first -- see "outliving this test" above for why one-shot
        // was not enough: whatever reads the FIFO after this test's own body
        // finishes, including the abandoned request-1 read once its deadline
        // fires, still finds an answer, for as long as this thread runs. Only
        // the explicit release at the bottom of this function stops it, and
        // that happens after `drop(runtime)` -- the wait that used to be
        // unbounded AND invisible -- has already returned.
        //
        // The first write still waits 7s, same as before, so it does not
        // shorten the deadline under test; every write after that answers as
        // soon as a new reader shows up.
        let stop_writer = std::sync::Arc::new(AtomicBool::new(false));
        let writer_handle = {
            let stop_writer = std::sync::Arc::clone(&stop_writer);
            let writer_path = fifo.clone();
            std::thread::spawn(move || {
                std::thread::sleep(std::time::Duration::from_secs(7));
                loop {
                    if stop_writer.load(Ordering::Acquire) {
                        break;
                    }
                    // Opening a FIFO for write blocks until a reader is
                    // present -- including, at release time below, the
                    // read+write handle opened deliberately to unstick this
                    // call. This only works because `root` is kept: a deleted
                    // FIFO would make this a silent no-op and strand a reader.
                    let _ = std::fs::write(&writer_path, "[adapter]\ntype = \"duckdb\"\n");
                    // A real reader needs a moment to drain before the next
                    // writer reopens, or it can be handed the payload twice
                    // across two of its own read() calls.
                    std::thread::sleep(std::time::Duration::from_millis(100));
                }
            })
        };

        // The scenario itself runs on a runtime built here, not via
        // `#[tokio::test]` -- see the doc comment above. `catch_unwind` means
        // a failing assertion below still reaches the shutdown further down,
        // rather than skipping straight to an unguarded `Runtime::drop` inside
        // an invisible macro epilogue.
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .expect("test runtime");
        let body_fifo = fifo.clone();
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            runtime.block_on(async move {
                let fifo = body_fifo;
                // No token configured, so the requests below need no header.
                let state = ServerState::with_auth_and_webhook(
                    models_dir,
                    false,
                    None,
                    Some(fifo.clone()),
                    None,
                    Vec::new(),
                    None,
                    None,
                    None,
                    None,
                    rocky_server::state::SettingsSnapshot {
                        bind_host: "127.0.0.1".to_string(),
                        ..Default::default()
                    },
                );
                assert!(state.settings.config_labels.get().is_none());

                let base = spawn_router(state.clone()).await;
                let client = reqwest::Client::new();
                let url = format!("{base}/api/v1/settings");

                // Request 1 parks inside the read, holding the permit.
                let first = tokio::spawn({
                    let client = client.clone();
                    let url = url.clone();
                    async move { client.get(url).send().await.unwrap().status() }
                });

                // Wait for it to actually take the lane.
                let mut taken = false;
                for _ in 0..400 {
                    if Arc::clone(&state.settings_reads)
                        .try_acquire_owned()
                        .is_err()
                    {
                        taken = true;
                        break;
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                }
                assert!(taken, "the read never took the admission lane");

                // THE BOUND: a second caller is refused at once, not queued
                // behind a read that may never return.
                let second = client.get(&url).send().await.unwrap();
                assert_eq!(
                    second.status(),
                    503,
                    "a second read must be refused, not queued"
                );
                assert!(second.headers().contains_key("retry-after"));

                // The first caller gets its own deadline back -- 504, and
                // deliberately NOT 503 with a retry hint, because this read
                // will not finish on its own.
                assert_eq!(
                    first.await.unwrap(),
                    504,
                    "the parked caller must time out rather than hang forever"
                );

                // RECOVERY: once the writer above unblocks the read, it
                // completes, caches, frees the lane, and the route works
                // again.
                let mut recovered = 0;
                for _ in 0..600 {
                    let status = client.get(&url).send().await.unwrap().status();
                    if status == 200 {
                        recovered = 200;
                        break;
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(25)).await;
                }
                assert_eq!(
                    recovered, 200,
                    "the route must recover once the stuck read finally returns"
                );
            });
        }));

        // Drop the runtime EXPLICITLY, with the writer still answering opens
        // -- this is the wait that used to be unbounded and invisible, run via
        // an ordinary macro epilogue after a one-shot writer had already
        // exited. Whatever reads the FIFO after the body above, the writer is
        // still there to answer it, so this returns instead of hanging; the
        // watchdog is the backstop if it somehow doesn't.
        drop(runtime);

        // Only now release the writer: set the flag, then open the FIFO
        // read+write -- the one open mode a FIFO never blocks on, for either
        // side -- to unstick a writer parked in `open(O_WRONLY)` waiting for a
        // reader that will never come now. HOLD this handle across the join,
        // not just the open call: if the writer hasn't reached its own
        // `open(O_WRONLY)` yet, closing ours immediately would let it go back
        // to sleep and try again with no reader left, hanging `join()` below
        // (the watchdog would still catch that, but it would take down this
        // whole ~2000-test binary over a bug in the cleanup, not the fix).
        // Held open, it also gives the writer's last `write()` a reader, so
        // that call cannot return `EPIPE`.
        stop_writer.store(true, Ordering::Release);
        let unstick = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(&fifo);
        writer_handle.join().unwrap();
        drop(unstick);

        // Reached only when every assertion above passed; a failing run leaves
        // the directory behind on purpose (see `keep()` above) -- and, now
        // that the writer answers every read, it does so without stranding
        // anything.
        if result.is_ok() {
            let _ = std::fs::remove_dir_all(&root);
        }
        if let Err(panic) = result {
            std::panic::resume_unwind(panic);
        }
    }

    /// **Red team, round 1.** `build_cors_layer` drops an origin that is not a
    /// valid header value, so the raw `--allowed-origin` list and the list CORS
    /// enforces are not the same thing. Reporting the raw one would name an
    /// origin the browser is never granted — the same defect `allowed_hosts`
    /// already avoids, in the field next to it.
    ///
    /// Both now come from one derivation (`auth::accepted_origins`), so this
    /// pins the report to the layer rather than to a second copy of the filter.
    #[tokio::test]
    async fn allowed_origins_report_what_cors_enforces() {
        use rocky_server::auth::enforced_cors_origins;

        // A bare newline cannot be a header value, so CORS silently drops it.
        let typed = vec![
            "https://good.test".to_string(),
            "https://bad\n.test".to_string(),
        ];
        assert_eq!(
            enforced_cors_origins(&typed),
            ["https://good.test"],
            "the enforced list must exclude what the layer could not install"
        );

        let (_dir, state) = project_with_three_secrets();
        let output = settings_output(
            &state,
            crate::commands::serve::config_posture(state.config_path.as_deref()),
            None,
        );
        // The fixture configures one installable origin and one that is not.
        // The valid one survives (so the filter does not simply empty the
        // field) and the invalid one is absent (so the route is not echoing
        // what was typed).
        assert_eq!(output.allowed_origins, ["https://example.test"]);
        assert_eq!(
            enforced_cors_origins(&state.allowed_origins).len(),
            state.allowed_origins.len() - 1,
            "the fixture must hold exactly one origin CORS cannot install, or \
             the raw and enforced lists are identical and this proves nothing"
        );
    }

    /// **The containment contract, across every safe route.**
    ///
    /// `settings_never_discloses_a_configured_secret` proves one route is
    /// clean. The claim a token holder actually cares about is broader: nothing
    /// I can GET hands back a secret. So this walks the live route table with
    /// three real secrets configured and greps every response body.
    ///
    /// Non-200s are grepped, not skipped. An error envelope that echoes a
    /// config value back is the classic leak site, and a route that 404s on
    /// this fixture still proves its error path is clean.
    ///
    /// Safe methods only. The mutating routes would submit real jobs, and a
    /// containment test must not run a pipeline to make its point.
    ///
    /// **What it proves, precisely.** That every GET the route table declares
    /// answers without echoing a secret. It walks `api_v1_routes()`, and
    /// `paths_match_live_router_routes` is what pins that table to the live
    /// router — neither test proves router coverage alone. Many routes answer
    /// 4xx on this fixture; those bodies are still grepped, because an error
    /// envelope that echoes a config value is the classic leak site. It is not
    /// a claim that every SUCCESS path was exercised.
    #[tokio::test]
    async fn no_safe_route_discloses_a_configured_secret() {
        let (_dir, state) = project_with_three_secrets();
        let base = spawn_router(state).await;
        let client = reqwest::Client::new();

        let mut checked = 0;
        for route in api_v1_routes() {
            let Some(path) = route.strip_prefix("GET ") else {
                continue;
            };
            // Placeholders get values that exist in this fixture where one
            // does, and arbitrary ones otherwise -- a 404's body is still a
            // body worth grepping.
            let path = path
                .replace("{name}", "m")
                // A real plan-id SHAPE (64 lower-case hex). `p1` would be
                // rejected by `is_plan_id` and 404 without the handler ever
                // touching disk, so the review routes would contribute only a
                // rejection body.
                .replace("{plan_id}", &"a".repeat(64))
                .replace("{id}", "1")
                .replace("{subject}", "s1")
                .replace("{column}", "id")
                .replace("{pipeline}", "sales");

            let resp = client
                .get(format!("{base}{path}"))
                .header("Authorization", "Bearer BEARER_SECRET_ABC")
                .send()
                .await
                .unwrap_or_else(|e| panic!("{path} did not answer: {e}"));
            let status = resp.status();
            let body = resp.text().await.unwrap();

            for (label, secret) in SECRETS {
                assert!(
                    !body.contains(secret),
                    "GET {path} answered {status} and disclosed {label}; \
                     response body, {} bytes",
                    body.len()
                );
            }
            checked += 1;
        }

        // Without this the loop could cover nothing and still pass -- the
        // failure mode that makes a containment test look green while proving
        // nothing.
        assert!(
            checked >= 20,
            "only {checked} routes were exercised; the walk is not covering the router"
        );
    }

    /// **The allowlist.** Asserts the document's field list against a literal,
    /// so ADDING a field fails this test — a denylist would only catch fields
    /// someone already thought were dangerous.
    ///
    /// This is the half the secret grep cannot do: a grep passes for a field
    /// that happens to be empty in the fixture and populated in production.
    /// Same lesson as #1874's `conditions`.
    #[tokio::test]
    async fn settings_reports_exactly_the_allowlisted_fields() {
        let (_dir, state) = project_with_three_secrets();
        let value = serde_json::to_value(settings_output(
            &state,
            crate::commands::serve::config_posture(state.config_path.as_deref()),
            None,
        ))
        .unwrap();

        let mut fields: Vec<&str> = value
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect();
        fields.sort_unstable();

        assert_eq!(
            fields,
            [
                "allowed_hosts",
                "allowed_origins",
                "bind_host",
                "concurrency_control",
                "config_status",
                "scheduler",
                "state_backend",
                "token",
                "ui",
                "webhook_secret",
            ],
            "the settings document grew or lost a field. This is an ALLOWLIST: \
             a new field must be a deliberate act, reviewed for what it \
             discloses, not something that arrives because a struct changed."
        );

        // The nested token object is part of the same allowlist.
        let mut token_fields: Vec<&str> = value["token"]
            .as_object()
            .expect("the fixture configures a token")
            .keys()
            .map(String::as_str)
            .collect();
        token_fields.sort_unstable();
        assert_eq!(token_fields, ["name", "scope"]);
    }

    /// Three configured secrets, none of which may appear in the body.
    ///
    /// The fixture is asserted to actually HOLD each secret first. Without that
    /// the grep is worthless: it would pass just as happily against a state
    /// where nothing was configured, which is the failure mode that makes a
    /// containment test look green while proving nothing.
    #[tokio::test]
    async fn settings_never_discloses_a_configured_secret() {
        let (_dir, state) = project_with_three_secrets();

        // The fixture really does carry all three.
        assert_eq!(
            state.auth.shared().unwrap().secret,
            "BEARER_SECRET_ABC",
            "the fixture must hold a real Bearer secret or the grep proves nothing"
        );
        assert_eq!(
            state.webhook.as_ref().unwrap().secret.as_deref(),
            Some("WEBHOOK_SECRET_DEF"),
            "the fixture must hold a real webhook secret"
        );
        let config = rocky_core::config::load_optional_project_config(state.config_path.as_deref())
            .expect("fixture config parses")
            .expect("fixture has a config");
        assert!(
            config
                .state
                .valkey_url
                .as_ref()
                .is_some_and(|url| url.expose().contains("CONFIG_SECRET_XYZ")),
            "the fixture must hold a real credential inside the config"
        );

        let body = serde_json::to_string(&settings_output(
            &state,
            crate::commands::serve::config_posture(state.config_path.as_deref()),
            None,
        ))
        .unwrap();
        // Named, never printed. The obvious spelling interpolates the secret
        // AND the body into the failure message, so a containment test that
        // fails writes the value into the log it exists to keep it out of.
        // CodeQL flags it as cleartext logging, and is right to.
        //
        // The label and the length answer different halves, and both are safe
        // because each is fixed at the call site, never derived from the body.
        // The label says WHICH configured value got through, which is what
        // ends the hunt when three are registered; the length distinguishes an
        // empty result from a full one. Same shape as #1920's filter tests, so
        // two containment suites in one release fail the same way.
        for (label, secret) in SECRETS {
            assert!(
                !body.contains(secret),
                "the settings document disclosed {label}; body, {} bytes",
                body.len()
            );
        }
    }

    /// `--allowed-host` only becomes a guard on a loopback, `--ui` or
    /// `--tls-terminated` server.
    /// Reporting the flag list without a guard would name a check that is
    /// not running.
    #[tokio::test]
    async fn allowed_hosts_report_the_guard_not_the_flags() {
        let (_dir, state) = project_with_three_secrets();
        let output = settings_output(
            &state,
            crate::commands::serve::config_posture(state.config_path.as_deref()),
            None,
        );

        assert!(!output.ui, "this fixture has no UI");
        assert!(state.host_guard.is_none(), "this fixture has no host guard");
        assert!(
            output.allowed_hosts.is_empty(),
            "with no host guard there is no list to report"
        );
        // The CORS allowlist is a different mechanism and does apply.
        assert_eq!(output.allowed_origins, ["https://example.test"]);
    }

    /// No token configured is the single most exposure-relevant answer this
    /// route gives, so it is a distinguishable `null` rather than a token
    /// named "none" that a careless reader would take for a configured one.
    #[tokio::test]
    async fn no_configured_token_is_null_not_a_named_token() {
        let (_dir, _config_path, state) = scheduled_project();
        let value = serde_json::to_value(settings_output(
            &state,
            crate::commands::serve::config_posture(state.config_path.as_deref()),
            None,
        ))
        .unwrap();

        assert!(state.auth.is_open(), "this fixture configures no token");
        assert!(value["token"].is_null(), "{value}");
    }

    /// The route returns the projection's bytes.
    ///
    /// There is no CLI oracle to compare against — `/settings` describes a
    /// server that is running, which a one-shot CLI invocation would have to
    /// invent — so this pins the route to the mapping instead, byte for byte.
    #[tokio::test]
    async fn settings_route_returns_the_projections_bytes() {
        let (_dir, _config_path, state) = scheduled_project();
        let reference = reference_bytes(&settings_output(
            &state,
            crate::commands::serve::config_posture(state.config_path.as_deref()),
            None,
        ));

        let base = spawn_router(state).await;
        let resp = get_retrying_on_busy(&format!("{base}/api/v1/settings")).await;

        assert_eq!(resp.status(), 200);
        assert_eq!(resp.text().await.unwrap(), reference);
    }

    /// The route returns the producer's document, whole. Unlike
    /// `schedule_status`, this output carries no `now`, so every byte is
    /// comparable — a handler that reshaped, filtered or fabricated any part
    /// of it fails here.
    #[tokio::test]
    async fn schedule_spool_matches_the_backing_output() {
        let (dir, config_path, state) = scheduled_project();
        let rocky_dir = dir.path().join(".rocky");

        // Two queued demands and one file that will not parse, so the
        // comparison covers `pending`, `skipped` and `counts` at once.
        for (token, at) in [
            ("delivery-2", "2026-09-10T11:00:00Z"),
            ("delivery-1", "2026-09-10T10:00:00Z"),
        ] {
            rocky_core::schedule::spool::accept(
                &rocky_dir,
                "sales",
                rocky_core::schedule::spool::WebhookKind::Id,
                token,
                "deadbeef",
                chrono::DateTime::parse_from_rfc3339(at)
                    .unwrap()
                    .with_timezone(&chrono::Utc),
            )
            .unwrap();
        }
        std::fs::write(rocky_dir.join("pending-demands/notjson"), b"{ not json").unwrap();

        let base = spawn_router(state).await;
        let resp = get_retrying_on_busy(&format!("{base}/api/v1/schedule/spool")).await;
        assert_eq!(resp.status(), 200);
        // Raw bytes, not a parsed value: `PrettyJson` is `to_string_pretty`
        // plus a newline, so the response is byte-comparable with the
        // producer's own serialisation. Comparing parsed values would accept a
        // route that reordered or reformatted the document.
        let api = resp.text().await.unwrap();

        let reference = crate::commands::compute_schedule_spool(&config_path).unwrap();
        let reference_bytes = serde_json::to_string_pretty(&reference).unwrap() + "\n";

        assert_eq!(
            api, reference_bytes,
            "the route did not return the producer's bytes"
        );
        assert_eq!(reference.counts.pending, 2);
        assert_eq!(reference.counts.skipped, 1);
    }

    /// An unreadable spool is `500 spool_unreadable`, never `200` with an
    /// empty queue. The producer fails closed; this pins that the route does
    /// not undo it.
    #[cfg(unix)]
    #[tokio::test]
    async fn schedule_spool_reports_an_unreadable_spool_as_500() {
        let (dir, _config_path, state) = scheduled_project();
        let rocky_dir = dir.path().join(".rocky");
        std::fs::create_dir_all(&rocky_dir).unwrap();
        // Present (a dangling symlink), but impossible to enumerate.
        std::os::unix::fs::symlink(
            dir.path().join("nowhere"),
            rocky_dir.join("pending-demands"),
        )
        .unwrap();

        let base = spawn_router(state).await;
        let resp = reqwest::Client::new()
            .get(format!("{base}/api/v1/schedule/spool"))
            .send()
            .await
            .unwrap();

        assert_eq!(
            resp.status(),
            500,
            "an unreadable spool must not answer 200"
        );
        let body: serde_json::Value = resp.json().await.unwrap();
        assert_eq!(body["code"], "spool_unreadable");
    }

    const POLICY_PROJECT_CONFIG: &str = "[adapter]\ntype = \"duckdb\"\npath = \"x.duckdb\"\n\n\
         [pipeline.p]\ntype = \"transformation\"\nmodels = \"models/**\"\n\n\
         [pipeline.p.target.governance]\nauto_create_schemas = true\n\n\
         [policy]\nversion = 1\ndefault_agent_effect = \"require_review\"\n\n\
         [[policy.rules]]\nprincipal = \"agent\"\ncapability = \"apply\"\n\
         scope = { contracted = true }\neffect = \"deny\"\n";

    /// A project with a `[policy]` block and one freeze recorded through the
    /// real `rocky policy freeze` path.
    fn policy_project(dir: &std::path::Path) -> (PathBuf, PathBuf, PathBuf) {
        let root = dir.join("project");
        let models_dir = root.join("models");
        std::fs::create_dir_all(&models_dir).unwrap();
        let config_path = root.join("rocky.toml");
        std::fs::write(&config_path, POLICY_PROJECT_CONFIG).unwrap();
        let state_path = dir.join("state.redb");
        crate::commands::run_policy_freeze(
            &config_path,
            &state_path,
            Some(rocky_core::config::PolicyPrincipal::Agent),
            Some("model=fct_*".to_string()),
            Some("incident 42".to_string()),
            false,
            &rocky_core::config::PrincipalRef::unnamed(),
            true,
        )
        .unwrap();
        (models_dir, config_path, state_path)
    }

    /// `GET /api/v1/policy` answers with the CLI's bytes: the rule with its
    /// position, the default posture, the freeze in force, and which sources
    /// were read.
    #[tokio::test]
    async fn policy_show_matches_the_cli_bytes() {
        let dir = tempfile::tempdir().unwrap();
        let (models_dir, config_path, state_path) = policy_project(dir.path());
        let state = pinned_server(models_dir, Some(config_path.clone()), &state_path);
        let base = spawn_router(Arc::clone(&state)).await;

        let resp = get_retrying_on_busy(&format!("{base}/api/v1/policy")).await;
        assert_eq!(resp.status(), 200);
        let body = resp.text().await.unwrap();
        let expected = {
            let _gate = store_gate(&state).await;
            crate::commands::compute_policy_show(&config_path, &state_path)
                .await
                .unwrap()
        };
        assert_eq!(body, reference_bytes(&expected));
        assert!(body.contains("\"source\": \"ledger\""), "{body}");
        assert!(body.contains("incident 42"), "{body}");
        assert!(body.contains("\"id\": 0"), "{body}");
    }

    /// The same byte parity on the OTHER branch: a project with no `[policy]`
    /// block, where neither freeze source is consulted.
    ///
    /// That branch is written twice, once in `compute_policy_show` and once in
    /// this route, because the route reads the ledger under the store permit.
    /// Two copies can drift, and the configured-branch parity test above would
    /// not notice. This is the test that would.
    #[tokio::test]
    async fn policy_show_matches_the_cli_bytes_without_a_policy_block() {
        let dir = tempfile::tempdir().unwrap();
        // A freeze is recorded FIRST, against a config that has a [policy]
        // block, then the block is removed. So the ledger genuinely holds a
        // freeze that neither caller may report as in force.
        let (models_dir, config_path, state_path) = policy_project(dir.path());
        let no_policy = POLICY_PROJECT_CONFIG
            .split("[policy]")
            .next()
            .expect("the fixture has a [policy] block to cut at")
            .to_string();
        std::fs::write(&config_path, &no_policy).unwrap();

        let state = pinned_server(models_dir, Some(config_path.clone()), &state_path);
        let base = spawn_router(Arc::clone(&state)).await;

        let resp = get_retrying_on_busy(&format!("{base}/api/v1/policy")).await;
        assert_eq!(resp.status(), 200);
        let body = resp.text().await.unwrap();
        let expected = {
            let _gate = store_gate(&state).await;
            crate::commands::compute_policy_show(&config_path, &state_path)
                .await
                .unwrap()
        };
        assert_eq!(body, reference_bytes(&expected));
        assert!(
            body.contains("\"not_consulted\""),
            "neither source is consulted without a [policy] block: {body}"
        );
        assert!(
            !body.contains("incident 42"),
            "the recorded freeze must not be reported in force: {body}"
        );
    }

    /// A state store path that is there but cannot be read is a `500`, never
    /// a `200` with no freezes: an empty list would claim nothing is frozen
    /// for a plane whose freezes could not be read at all.
    #[cfg(unix)]
    #[tokio::test]
    async fn policy_show_refuses_an_unreadable_ledger() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("project");
        let models_dir = root.join("models");
        std::fs::create_dir_all(&models_dir).unwrap();
        let config_path = root.join("rocky.toml");
        std::fs::write(&config_path, POLICY_PROJECT_CONFIG).unwrap();
        let state_path = dir.path().join("state.redb");
        std::os::unix::fs::symlink(dir.path().join("gone.redb"), &state_path).unwrap();
        let state = pinned_server(models_dir, Some(config_path), &state_path);
        let base = spawn_router(state).await;

        let resp = get_retrying_on_busy(&format!("{base}/api/v1/policy")).await;
        assert_eq!(resp.status(), 500);
        let body: serde_json::Value = resp.json().await.unwrap();
        assert!(
            body["message"]
                .as_str()
                .unwrap_or("")
                .contains("cannot be read"),
            "{body}"
        );
    }

    /// A `rocky.toml` the engine cannot parse is a `500 config_invalid`, never a
    /// retryable `503` (retry will not fix a broken config) and never a `200`
    /// with an empty list (which would falsely claim "nothing is scheduled").
    #[tokio::test]
    async fn schedule_status_on_unparseable_config_is_config_invalid() {
        let (dir, config_path, _state) = scheduled_project();
        std::fs::write(&config_path, "this is not valid toml {{{").unwrap();
        // Rebuild the server AFTER corrupting the config so the bound path
        // points at the broken file.
        let models_dir = dir.path().join("models");
        let state_path = pinned_state_path(&models_dir);
        let state = ServerState::with_auth(
            models_dir,
            None,
            Some(config_path),
            None,
            Vec::new(),
            Some(state_path),
        );
        let base = spawn_router(state).await;

        let resp = reqwest::get(format!("{base}/api/v1/schedule"))
            .await
            .unwrap();
        assert_eq!(resp.status(), 500);
        let body: ErrorEnvelope = resp.json().await.unwrap();
        assert_eq!(body.code, "config_invalid");
    }

    /// The three state-backed read routes must remap a redb lock contention
    /// to the retryable `503 engine_busy`, never a bare `500`. A concurrent
    /// `rocky run` holds the flock for the whole run; an embedder needs the
    /// "retry" signal, not "engine broke". Everything else stays a `500`.
    #[test]
    fn engine_busy_remaps_lock_contention() {
        use rocky_core::state::StateError;

        let busy = anyhow::Error::from(StateError::Busy {
            path: "x".to_string(),
        });
        let mapped = map_state_err_with(busy, None, &sanitize_job_text);
        assert_eq!(mapped.status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(mapped.envelope.code, "engine_busy");
        assert_eq!(
            mapped.envelope.remediation_hint.as_deref(),
            Some("state locked by a running job; retry")
        );
        // No permit holder known → no job id on the envelope.
        assert!(mapped.envelope.running_job_id.is_none());

        let held = anyhow::Error::from(StateError::LockHeldByOther {
            path: "x".to_string(),
        });
        assert_eq!(
            map_state_err_with(held, None, &sanitize_job_text)
                .envelope
                .code,
            "engine_busy"
        );

        // A genuine, non-lock failure stays a 500.
        let other = map_state_err_with(anyhow::anyhow!("disk exploded"), None, &sanitize_job_text);
        assert_eq!(other.status, StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(other.envelope.code, "internal_error");
    }

    /// A store a read cannot serve is a `409 state_needs_migration` naming the
    /// stamp and the tables, with the migrating command in the hint — not the
    /// retryable `503`, not a `500`, and never with a `Retry-After`.
    #[test]
    fn a_store_that_needs_migration_is_a_409_naming_the_tables() {
        use rocky_core::state::StateError;

        let needs_init = anyhow::Error::from(StateError::ReadOnlyNeedsInit {
            path: "x".to_string(),
            found: Some(18),
            expected: 30,
            missing: vec!["tombstones".to_string(), "schedule_state".to_string()],
        });
        let mapped = map_state_err_with(needs_init, Some("job-1".to_string()), &sanitize_job_text);
        assert_eq!(mapped.status, StatusCode::CONFLICT);
        assert_eq!(mapped.envelope.code, "state_needs_migration");
        assert!(
            mapped.envelope.message.contains("v18")
                && mapped
                    .envelope
                    .message
                    .contains("tombstones, schedule_state"),
            "the message names the stamp and every missing table: {}",
            mapped.envelope.message
        );
        let hint = mapped.envelope.remediation_hint.as_deref().unwrap_or("");
        assert!(
            hint.contains("rocky run") && hint.contains("rocky serve") && hint.contains("v30"),
            "the hint names both remedies and the target version: {hint}"
        );

        // The read cores wrap the open in `.with_context(...)`; the funnel
        // must still see the inner `StateError` through that wrapper.
        let wrapped = anyhow::Error::from(StateError::ReadOnlyNeedsInit {
            path: "x".to_string(),
            found: Some(18),
            expected: 30,
            missing: vec!["tombstones".to_string()],
        })
        .context("opening the state store for the audit ledger");
        assert_eq!(
            map_state_err_with(wrapped, None, &sanitize_job_text)
                .envelope
                .code,
            "state_needs_migration",
            "a context-wrapped ReadOnlyNeedsInit must still map"
        );
        assert!(
            mapped.retry_after_seconds.is_none(),
            "a migration is not something a client retries into"
        );
        assert!(
            mapped.envelope.running_job_id.is_none(),
            "a running job has nothing to do with a store that needs a migration"
        );

        // Unversioned reads as such, not as "v0" or "None".
        let unversioned = anyhow::Error::from(StateError::ReadOnlyNeedsInit {
            path: "x".to_string(),
            found: None,
            expected: 30,
            missing: vec!["metadata".to_string()],
        });
        assert!(
            map_state_err_with(unversioned, None, &sanitize_job_text)
                .envelope
                .message
                .contains("stamped unversioned")
        );
    }

    /// End to end: a store written by an older Rocky, missing a table this
    /// server reads, answers `409 state_needs_migration` on a state-backed
    /// read — not `500` — and `200` once one read-write open has migrated
    /// it. The fixture is a real snapshot of a real store with one table left
    /// out, so the shape is the one `StateStore::open_read_only` refuses, not
    /// a hand-built error.
    #[tokio::test]
    async fn a_read_route_answers_409_until_a_write_open_migrates_the_store() {
        use rocky_core::state::{StateStore, force_schema_version};

        let dir = tempfile::tempdir().unwrap();
        let (root, config, state_path) =
            crate::commands::product::tests::api_fixture_project(dir.path());
        drop(StateStore::open(&state_path).expect("a current store"));
        // Stamp FIRST: the stamp helper opens read-write, which would recreate
        // the table the snapshot below leaves out.
        force_schema_version(&state_path, "18");
        let older = dir.path().join("older.redb");
        StateStore::open_read_only(&state_path)
            .expect("the stamped store still carries every table")
            .snapshot_to_excluding(&older, &["tombstones"])
            .expect("a snapshot without the tombstones table");
        std::fs::rename(&older, &state_path).expect("replace the store with the older shape");

        let state = pinned_server(root.join("models"), Some(config), &state_path);
        let base = spawn_router(Arc::clone(&state)).await;
        let resp = reqwest::get(format!("{base}/api/v1/runs")).await.unwrap();
        assert_eq!(
            resp.status(),
            409,
            "a store missing a table is a 409, not a 500"
        );
        let body: ErrorEnvelope = resp.json().await.unwrap();
        assert_eq!(body.code, "state_needs_migration");
        assert!(
            body.message.contains("tombstones"),
            "the envelope names the missing table: {}",
            body.message
        );
        assert!(
            body.remediation_hint
                .as_deref()
                .unwrap_or("")
                .contains("rocky run"),
            "the hint names the migrating command"
        );

        // What migrates it on a real server: the startup job sweep, which
        // `api::serve` runs before the router — a read-write open. This test
        // drives the router directly, so it calls the sweep itself; a server
        // started on this store would have migrated it before its first read.
        let swept = {
            // The gate only orders this open after the server's background
            // read-only open; the recompile never migrates, so the 409 -> 200
            // transition below is still the sweep's doing.
            let _gate = store_gate(&state).await;
            sweep_interrupted_jobs(&state_path)
                .expect("the startup sweep opens the store read-write and migrates it")
        };
        assert_eq!(swept, 0, "nothing to sweep, but the open migrated");
        let resp = reqwest::get(format!("{base}/api/v1/runs")).await.unwrap();
        assert_eq!(resp.status(), 200, "after the migration the read answers");
    }

    /// When this sidecar's own mutation job holds the permit, the `503
    /// engine_busy` carries its `running_job_id` (as the [`ErrorEnvelope`]
    /// field doc promises) so the embedder polls the job instead of
    /// blind-retrying. Only the busy arm forwards it — a genuine `500` never
    /// names a job even when one is running.
    #[test]
    fn engine_busy_names_the_permit_holding_job() {
        use rocky_core::state::StateError;

        // The handler wiring: the id comes from `mutation_permit.running_job()`.
        let permit = rocky_server::jobs::MutationPermit::new();
        let guard = permit.try_acquire("job_holder").expect("permit is free");

        let busy = anyhow::Error::from(StateError::Busy {
            path: "x".to_string(),
        });
        let mapped = map_state_err_with(busy, permit.running_job(), &sanitize_job_text);
        assert_eq!(mapped.status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(mapped.envelope.code, "engine_busy");
        assert_eq!(
            mapped.envelope.running_job_id.as_deref(),
            Some("job_holder")
        );

        // A non-lock failure ignores the holder entirely.
        let other = map_state_err_with(
            anyhow::anyhow!("disk exploded"),
            permit.running_job(),
            &sanitize_job_text,
        );
        assert_eq!(other.envelope.code, "internal_error");
        assert!(other.envelope.running_job_id.is_none());

        drop(guard);
        // Permit released → nothing to name.
        let busy = anyhow::Error::from(StateError::Busy {
            path: "x".to_string(),
        });
        assert!(
            map_state_err_with(busy, permit.running_job(), &sanitize_job_text)
                .envelope
                .running_job_id
                .is_none()
        );
    }

    // --- Auth (moved from rocky-server) ---

    /// An explicit `--state-path` must win over the conventional
    /// `<models>/.rocky-state.redb`. Without this, `rocky --state-path <p> serve
    /// --scheduler` put the scheduler's cursors, claims, and child run history in
    /// a different file than the operator selected — so switching to it from a
    /// `rocky tick` timer silently re-fired occurrences against fresh state.
    // `with_auth` spawns the initial compile, so this needs a runtime.
    #[tokio::test]
    async fn state_path_for_honors_an_explicit_override() {
        let models = simple_project_models();
        let explicit = std::path::PathBuf::from("/tmp/rocky-explicit-state.redb");

        let overridden = ServerState::with_auth(
            models.clone(),
            None,
            None,
            None,
            Vec::new(),
            Some(explicit.clone()),
        );
        assert_eq!(
            state_path_for(&overridden),
            explicit,
            "an explicit --state-path is a hard override",
        );

        // Without an override the conventional resolution is unchanged.
        let default_state =
            ServerState::with_auth(models.clone(), None, None, None, Vec::new(), None);
        assert_eq!(
            state_path_for(&default_state),
            rocky_core::state::resolve_state_path(None, &models).path,
            "no override ⇒ historical behavior",
        );
    }

    fn test_state_with_token(token: &str) -> Arc<ServerState> {
        test_state_with_scoped_token(ServeToken::full(token))
    }

    /// A server whose configured token carries an explicit
    /// [`rocky_server::auth::TokenScope`].
    fn test_state_with_scoped_token(token: ServeToken) -> Arc<ServerState> {
        ServerState::with_auth(
            simple_project_models(),
            None,
            None,
            Some(token),
            Vec::new(),
            None,
        )
    }

    #[tokio::test]
    async fn auth_rejects_request_without_token() {
        let base = spawn_router(test_state_with_token("s3cret")).await;
        let resp = reqwest::get(format!("{base}/api/v1/models")).await.unwrap();
        assert_eq!(resp.status(), 401);
        // The 401 carries the structured envelope, not an empty body.
        let body: ErrorEnvelope = resp.json().await.unwrap();
        assert_eq!(body.code, "unauthorized");
    }

    #[tokio::test]
    async fn auth_rejects_request_with_wrong_token() {
        let base = spawn_router(test_state_with_token("s3cret")).await;
        let client = reqwest::Client::new();
        let resp = client
            .get(format!("{base}/api/v1/models"))
            .bearer_auth("wrong")
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 401);
    }

    #[tokio::test]
    async fn auth_accepts_request_with_correct_token() {
        let state = test_state_with_token("s3cret");
        state.recompile().await;
        let base = spawn_router(state).await;
        let client = reqwest::Client::new();
        let resp = client
            .get(format!("{base}/api/v1/models"))
            .bearer_auth("s3cret")
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 200);
    }

    #[tokio::test]
    async fn health_endpoint_is_auth_exempt() {
        let base = spawn_router(test_state_with_token("s3cret")).await;
        // No bearer token — health must still respond 200 so liveness probes
        // work without provisioning the secret to the prober.
        let resp = reqwest::get(format!("{base}/api/v1/health")).await.unwrap();
        assert_eq!(resp.status(), 200);
    }

    #[tokio::test]
    async fn serve_refuses_non_loopback_without_token() {
        let state =
            ServerState::with_auth(simple_project_models(), None, None, None, Vec::new(), None);
        let result = serve(
            state,
            ServeConfig {
                host: "0.0.0.0".to_string(),
                port: 0,
            },
            rocky_core::schedule::Drain::new(),
            rocky_core::schedule::Drain::new(),
        )
        .await;
        let err = result.expect_err("expected 0.0.0.0 without token to be rejected");
        assert!(
            format!("{err}").contains("Bearer token"),
            "unexpected error: {err}"
        );
    }

    #[tokio::test]
    async fn serve_allows_loopback_without_token() {
        // The historical default (loopback, no token) must keep working.
        let state =
            ServerState::with_auth(simple_project_models(), None, None, None, Vec::new(), None);
        let task = tokio::spawn(async move {
            serve(
                state,
                ServeConfig {
                    host: "127.0.0.1".to_string(),
                    port: 0,
                },
                rocky_core::schedule::Drain::new(),
                // Pre-signal readiness so this smoke test starts serving without a
                // separate trigger; it asserts the loopback path keeps running.
                {
                    let r = rocky_core::schedule::Drain::new();
                    r.signal();
                    r
                },
            )
            .await
        });
        let early =
            tokio::time::timeout(std::time::Duration::from_millis(50), &mut Box::pin(task)).await;
        // Timeout = serve is happily running. An immediate Ok/Err would mean
        // the loopback check fired; that would be the bug.
        assert!(early.is_err(), "serve exited too quickly: {early:?}");
    }

    // --- Job model (POST /api/v1/jobs/*, GET /api/v1/jobs/{id}) ---
    //
    // The full happy path (a real `rocky plan` subprocess emitting a PlanOutput)
    // is proven by the live reachability transcript, not here: in a cargo test
    // `std::env::current_exe()` is the test harness, not the `rocky` binary, so
    // these tests exercise every deterministic API-layer guarantee that returns
    // *before* the subprocess spawns (the 409 permit guard, principal
    // validation, 404) plus the durable-restart read, which needs no subprocess.

    /// A second `run`/`apply` submission while the permit is held is a
    /// `409 mutation_in_progress` carrying the holder's `job_id` — never a redb
    /// collision, never a queue.
    #[cfg(unix)]
    #[tokio::test]
    async fn job_second_mutation_returns_409_with_running_job_id() {
        let server = named_server().await;
        let base = &server.base;
        // Simulate a run/apply already in flight by holding the permit.
        let held = server
            .state
            .mutation_permit
            .try_acquire("job_incumbent")
            .expect("permit is free");

        let client = reqwest::Client::new();
        let plan_id = "a".repeat(64);
        // `approve` takes the same permit: an approval cannot land while a
        // run or an apply is in flight.
        for route in ["apply", "approve"] {
            let resp = client
                .post(format!("{base}/api/v1/jobs/{route}"))
                .bearer_auth(named_secret('a'))
                .json(&serde_json::json!({ "plan_id": plan_id }))
                .send()
                .await
                .unwrap();
            assert_eq!(resp.status(), 409, "{route}");
            let body: ErrorEnvelope = resp.json().await.unwrap();
            assert_eq!(body.code, "mutation_in_progress", "{route}");
            assert_eq!(body.running_job_id.as_deref(), Some("job_incumbent"));
        }

        drop(held);
    }

    /// The permit-relevant contract for each kind: `run`/`apply` mutate (take
    /// the permit), `plan` does not (so a submitted plan is never blocked by a
    /// held permit). Asserted directly to avoid spawning the test harness as a
    /// bogus `rocky` subprocess.
    #[test]
    fn job_kind_mutation_and_verb_semantics() {
        assert!(JobKind::Run.mutates());
        assert!(JobKind::Apply.mutates());
        assert!(JobKind::Approve.mutates());
        assert!(!JobKind::Plan.mutates());
        assert!(!JobKind::Test.mutates());
        assert!(!JobKind::Ci.mutates());
        // A freeze writes the policy ledger in the state store, so it takes the
        // permit like a run: a freeze cannot land while a run holds the store.
        assert!(JobKind::Freeze.mutates());
        assert!(JobKind::Unfreeze.mutates());
        assert_eq!(JobKind::Freeze.verb(), "freeze");
        assert_eq!(JobKind::Unfreeze.verb(), "unfreeze");
        assert_eq!(JobKind::Freeze.subcommand(), "policy");
        assert_eq!(JobKind::Unfreeze.subcommand(), "policy");
        // A preview registers a branch in the state store and writes warehouse
        // objects, so it takes the permit.
        assert!(JobKind::Preview.mutates());
        assert_eq!(JobKind::Preview.verb(), "preview");
        assert_eq!(JobKind::Preview.subcommand(), "preview");
        assert_eq!(JobKind::Test.verb(), "test");
        assert_eq!(JobKind::Ci.verb(), "ci");
        assert_eq!(JobKind::Test.subcommand(), "test");
        assert_eq!(JobKind::Ci.subcommand(), "ci");
        assert_eq!(JobKind::Run.verb(), "run");
        assert_eq!(JobKind::Plan.verb(), "plan");
        assert_eq!(JobKind::Apply.verb(), "apply");
        assert_eq!(JobKind::Approve.verb(), "approve");
        assert_eq!(JobKind::Approve.subcommand(), "review");
        for kind in [
            JobKind::Run,
            JobKind::Plan,
            JobKind::Apply,
            JobKind::Approve,
            JobKind::Test,
            JobKind::Ci,
            JobKind::Freeze,
            JobKind::Unfreeze,
            JobKind::Preview,
            JobKind::Promote,
            JobKind::ProductApprove,
            JobKind::Compact,
        ] {
            assert_eq!(JobKind::parse(kind.verb()), Some(kind));
        }
    }

    /// `test` and `ci` jobs spawn `rocky test [--model m]` and `rocky ci`; only
    /// `test` carries `--model`, and neither carries run/plan flags.
    #[test]
    fn test_and_ci_job_argv() {
        let state = std::path::Path::new("/tmp/state.redb");
        let request = JobRequest {
            model: Some("dim_customers".to_string()),
            filter: Some("client=acme".to_string()),
            ..JobRequest::default()
        };
        let argv = |kind| -> Vec<String> {
            job_subprocess_args(kind, None, &JobProjectDirs::default(), state, &request)
                .iter()
                .map(|a| a.to_string_lossy().into_owned())
                .collect()
        };
        let head = ["--output", "json", "--state-path", "/tmp/state.redb"];
        let mut test = head.to_vec();
        test.extend(["test", "--model", "dim_customers"]);
        assert_eq!(argv(JobKind::Test), test);
        let mut ci = head.to_vec();
        ci.push("ci");
        assert_eq!(argv(JobKind::Ci), ci);
    }

    /// `freeze` and `unfreeze` spawn `rocky policy <verb>`; each validated
    /// field is its own `--flag value` pair, an absent field adds nothing, and
    /// no run/plan flag or project dir rides along. The same request under
    /// another kind adds none of the freeze flags.
    #[test]
    fn freeze_and_unfreeze_job_argv() {
        let state = std::path::Path::new("/tmp/state.redb");
        let full = JobRequest {
            principal: Some("agent".to_string()),
            scope: Some("model=orders_*".to_string()),
            reason: Some("incident 42: stop the agents".to_string()),
            model: Some("ignored".to_string()),
            filter: Some("client=acme".to_string()),
            ..JobRequest::default()
        };
        let dirs = JobProjectDirs {
            models: Some(PathBuf::from("/p/models")),
            contracts: Some(PathBuf::from("/p/contracts")),
        };
        let argv = |kind, request: &JobRequest| -> Vec<String> {
            job_subprocess_args(kind, None, &dirs, state, request)
                .iter()
                .map(|a| a.to_string_lossy().into_owned())
                .collect()
        };
        let head = [
            "--output",
            "json",
            "--state-path",
            "/tmp/state.redb",
            "policy",
        ];
        for verb in ["freeze", "unfreeze"] {
            let kind = JobKind::parse(verb).unwrap();
            let mut expected = head.to_vec();
            expected.push(verb);
            expected.extend([
                "--principal",
                "agent",
                "--scope",
                "model=orders_*",
                "--reason",
                "incident 42: stop the agents",
            ]);
            assert_eq!(argv(kind, &full), expected, "{verb}");
            let mut bare = head.to_vec();
            bare.push(verb);
            assert_eq!(
                argv(kind, &JobRequest::default()),
                bare,
                "{verb}: no fields"
            );
        }
        for kind in [JobKind::Run, JobKind::Plan, JobKind::Test, JobKind::Ci] {
            let args = argv(kind, &full);
            assert!(
                !args
                    .iter()
                    .any(|a| a == "--principal" || a == "--scope" || a == "--reason"),
                "{kind:?} must not carry the freeze flags: {args:?}"
            );
        }
    }

    /// The freeze fields are checked before the permit and the argv: a bad
    /// principal, scope or reason is a `400` that never spawns a child, and a
    /// good body takes the permit like a run (`409` while one is held).
    #[tokio::test]
    async fn freeze_routes_validate_their_fields_and_take_the_permit() {
        let state = test_state();
        let held = state
            .mutation_permit
            .try_acquire("job_incumbent")
            .expect("permit is free");
        let base = spawn_router(state).await;
        let client = reqwest::Client::new();
        let long_scope = format!("model={}", "x".repeat(300));
        let long_reason = "r".repeat(501);
        let bad = [
            serde_json::json!({ "principal": "root" }),
            serde_json::json!({ "principal": "Agent" }),
            serde_json::json!({ "scope": "" }),
            serde_json::json!({ "scope": " any" }),
            serde_json::json!({ "scope": "any " }),
            serde_json::json!({ "scope": "everything" }),
            serde_json::json!({ "scope": "model=" }),
            serde_json::json!({ "scope": "-any" }),
            serde_json::json!({ "scope": "model=a\nb" }),
            serde_json::json!({ "scope": long_scope }),
            serde_json::json!({ "reason": "" }),
            serde_json::json!({ "reason": "   " }),
            serde_json::json!({ "reason": "--principal human" }),
            serde_json::json!({ "reason": "line\nbreak" }),
            serde_json::json!({ "reason": long_reason }),
        ];
        let good = [
            serde_json::json!({}),
            serde_json::json!({ "principal": "human", "scope": "any", "reason": "freeze" }),
            serde_json::json!({ "scope": "tag=tier=gold" }),
            serde_json::json!({ "scope": "layer=gold", "reason": "a reason, with: punctuation" }),
        ];
        for route in ["freeze", "unfreeze"] {
            let url = format!("{base}/api/v1/jobs/{route}");
            for body in &bad {
                let resp = client.post(&url).json(body).send().await.unwrap();
                assert_eq!(resp.status(), 400, "{route}: {body}");
                let envelope: ErrorEnvelope = resp.json().await.unwrap();
                assert_eq!(envelope.code, "bad_request", "{route}: {body}");
            }
            // Valid bodies pass validation and reach the permit, which is held.
            for body in &good {
                let resp = client.post(&url).json(body).send().await.unwrap();
                assert_eq!(resp.status(), 409, "{route}: {body}");
                let envelope: ErrorEnvelope = resp.json().await.unwrap();
                assert_eq!(envelope.code, "mutation_in_progress", "{route}: {body}");
                assert_eq!(envelope.running_job_id.as_deref(), Some("job_incumbent"));
            }
        }
        drop(held);
    }

    /// `preview` spawns `rocky preview create`; each validated field is its own
    /// `--flag value` pair, an absent field adds nothing, the server's explicit
    /// `--models` rides along (a derived one does not), and no contracts dir is
    /// passed because the command reads none. The same request under another kind
    /// adds none of the preview flags.
    #[test]
    fn preview_job_argv() {
        let state = std::path::Path::new("/tmp/state.redb");
        let full = JobRequest {
            name: Some("pr_preview_x".to_string()),
            base: Some("origin/main".to_string()),
            reason: Some("ignored".to_string()),
            ..JobRequest::default()
        };
        let explicit = JobProjectDirs {
            models: Some(PathBuf::from("/p/src/models")),
            contracts: Some(PathBuf::from("/p/contracts")),
        };
        let derived = JobProjectDirs {
            models: None,
            contracts: Some(PathBuf::from("/p/contracts")),
        };
        let argv = |kind, dirs: &JobProjectDirs, request: &JobRequest| -> Vec<String> {
            job_subprocess_args(
                kind,
                Some(std::path::Path::new("/p/rocky.toml")),
                dirs,
                state,
                request,
            )
            .iter()
            .map(|a| a.to_string_lossy().into_owned())
            .collect()
        };
        let head = [
            "--output",
            "json",
            "--config",
            "/p/rocky.toml",
            "--state-path",
            "/tmp/state.redb",
            "preview",
            "create",
        ];
        let mut expected = head.to_vec();
        expected.extend([
            "--base",
            "origin/main",
            "--name",
            "pr_preview_x",
            "--models",
            "/p/src/models",
        ]);
        assert_eq!(argv(JobKind::Preview, &explicit, &full), expected);
        assert_eq!(
            argv(JobKind::Preview, &derived, &JobRequest::default()),
            head.to_vec(),
            "no fields, no explicit models dir"
        );
        for kind in [
            JobKind::Run,
            JobKind::Plan,
            JobKind::Test,
            JobKind::Ci,
            JobKind::Freeze,
        ] {
            let args = argv(kind, &explicit, &full);
            assert!(
                !args
                    .iter()
                    .any(|a| a == "create" || a == "--base" || a == "--name"),
                "{kind:?} must not carry the preview flags: {args:?}"
            );
        }
    }

    /// The preview fields are checked before the permit and the argv: a bad
    /// name or base is a `400` that never spawns a child, and a good body takes
    /// the permit like a run (`409` while one is held).
    #[tokio::test]
    async fn preview_route_validates_its_fields_and_takes_the_permit() {
        let state = test_state();
        let held = state
            .mutation_permit
            .try_acquire("job_incumbent")
            .expect("permit is free");
        let base = spawn_router(state).await;
        let client = reqwest::Client::new();
        let url = format!("{base}/api/v1/jobs/preview");
        let long_name = "n".repeat(65);
        let long_base = "b".repeat(201);
        let bad = [
            serde_json::json!({ "name": "" }),
            serde_json::json!({ "name": "-x" }),
            serde_json::json!({ "name": "my-branch" }),
            serde_json::json!({ "name": "a b" }),
            serde_json::json!({ "name": "a.b" }),
            serde_json::json!({ "name": "x\n" }),
            serde_json::json!({ "name": "é" }),
            serde_json::json!({ "name": long_name }),
            serde_json::json!({ "base": "" }),
            serde_json::json!({ "base": "--upload-pack=touch" }),
            serde_json::json!({ "base": "-x" }),
            serde_json::json!({ "base": "main branch" }),
            serde_json::json!({ "base": "main\n" }),
            serde_json::json!({ "base": long_base }),
        ];
        let good = [
            serde_json::json!({}),
            serde_json::json!({ "name": "pr_preview_x", "base": "origin/main" }),
            serde_json::json!({ "name": "A_1", "base": "HEAD~3" }),
            serde_json::json!({ "base": "abc1234" }),
        ];
        for body in &bad {
            let resp = client.post(&url).json(body).send().await.unwrap();
            assert_eq!(resp.status(), 400, "{body}");
            let envelope: ErrorEnvelope = resp.json().await.unwrap();
            assert_eq!(envelope.code, "bad_request", "{body}");
        }
        for body in &good {
            let resp = client.post(&url).json(body).send().await.unwrap();
            assert_eq!(resp.status(), 409, "{body}");
            let envelope: ErrorEnvelope = resp.json().await.unwrap();
            assert_eq!(envelope.code, "mutation_in_progress", "{body}");
            assert_eq!(envelope.running_job_id.as_deref(), Some("job_incumbent"));
        }
        // Another kind ignores the fields: a bad `name` on `freeze` is not a 400.
        let resp = client
            .post(format!("{base}/api/v1/jobs/freeze"))
            .json(&serde_json::json!({ "name": "my-branch", "base": "-x" }))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 409, "freeze ignores name and base");
        drop(held);
    }

    /// An `apply` body whose `expect_spec_digest` the CLI could not take is a
    /// `400` before the permit; a good one reaches the permit (`409`). Other
    /// kinds ignore the field.
    #[tokio::test]
    async fn apply_validates_its_spec_digest_before_the_permit() {
        let state = test_state();
        let held = state
            .mutation_permit
            .try_acquire("job_incumbent")
            .expect("permit is free");
        let base = spawn_router(state).await;
        let client = reqwest::Client::new();
        let url = format!("{base}/api/v1/jobs/apply");
        let plan_id = "a".repeat(64);
        let long = "d".repeat(201);
        let bad = [
            serde_json::json!({ "plan_id": plan_id, "expect_spec_digest": "" }),
            serde_json::json!({ "plan_id": plan_id, "expect_spec_digest": "-x" }),
            serde_json::json!({ "plan_id": plan_id, "expect_spec_digest": "--help" }),
            serde_json::json!({ "plan_id": plan_id, "expect_spec_digest": "sha256:ab cd" }),
            serde_json::json!({ "plan_id": plan_id, "expect_spec_digest": " sha256:abcd" }),
            serde_json::json!({ "plan_id": plan_id, "expect_spec_digest": "sha256:abcd\n" }),
            // A control character that is not whitespace (BEL), so only the control check refuses it.
            serde_json::json!({ "plan_id": plan_id, "expect_spec_digest": "sha256:ab\u{7}cd" }),
            serde_json::json!({ "plan_id": plan_id, "expect_spec_digest": long }),
        ];
        for body in &bad {
            let resp = client.post(&url).json(body).send().await.unwrap();
            assert_eq!(resp.status(), 400, "{body}");
            let envelope: ErrorEnvelope = resp.json().await.unwrap();
            assert_eq!(envelope.code, "bad_request", "{body}");
        }
        for body in [
            serde_json::json!({ "plan_id": plan_id }),
            serde_json::json!({ "plan_id": plan_id, "expect_spec_digest": "sha256:abcd" }),
        ] {
            let resp = client.post(&url).json(&body).send().await.unwrap();
            assert_eq!(resp.status(), 409, "{body}");
        }
        // Another kind ignores the field.
        let resp = client
            .post(format!("{base}/api/v1/jobs/freeze"))
            .json(&serde_json::json!({ "expect_spec_digest": "-x" }))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 409, "freeze ignores expect_spec_digest");
        drop(held);
    }

    /// A `test` or `ci` child reads the project from its flags, so it gets
    /// the server's own `--models` and `--contracts`. Without them, `rocky
    /// serve --ui --contracts c/` would show contract errors in the compile
    /// view while the Test job reported "done". The other kinds read models
    /// from the config's pipelines and never carry either flag.
    #[test]
    fn test_and_ci_jobs_carry_the_servers_models_and_contracts() {
        let state = std::path::Path::new("/tmp/state.redb");
        let dirs = JobProjectDirs {
            models: Some(PathBuf::from("/p/src/models")),
            contracts: Some(PathBuf::from("/p/contracts")),
        };
        let request = JobRequest {
            model: Some("dim_customers".to_string()),
            ..JobRequest::default()
        };
        let argv = |kind| -> Vec<String> {
            job_subprocess_args(kind, None, &dirs, state, &request)
                .iter()
                .map(|a| a.to_string_lossy().into_owned())
                .collect()
        };
        let head = ["--output", "json", "--state-path", "/tmp/state.redb"];
        let project = ["--models", "/p/src/models", "--contracts", "/p/contracts"];
        let mut test = head.to_vec();
        test.push("test");
        test.extend(project);
        test.extend(["--model", "dim_customers"]);
        assert_eq!(argv(JobKind::Test), test);
        let mut ci = head.to_vec();
        ci.push("ci");
        ci.extend(project);
        assert_eq!(argv(JobKind::Ci), ci);
        for kind in [
            JobKind::Run,
            JobKind::Plan,
            JobKind::Apply,
            JobKind::Approve,
            JobKind::Freeze,
            JobKind::Unfreeze,
        ] {
            let args = argv(kind);
            assert!(
                !args.iter().any(|a| a == "--models" || a == "--contracts"),
                "{kind:?} must not carry the project dirs: {args:?}"
            );
        }
    }

    /// A models dir the server derived (no explicit `--models`) stays off the
    /// child's argv, so `rocky ci` still compiles every pipeline's models. The
    /// contracts dir always rides along.
    #[tokio::test]
    async fn job_project_dirs_pass_models_only_when_the_server_was_given_them() {
        let derived = ServerState::with_auth(
            PathBuf::from("models"),
            Some(PathBuf::from("contracts")),
            None,
            None,
            Vec::new(),
            None,
        );
        let dirs = JobProjectDirs::of(&derived);
        assert_eq!(dirs.models, None);
        assert_eq!(dirs.contracts, Some(PathBuf::from("contracts")));

        let explicit = ServerState::with_auth_and_webhook(
            PathBuf::from("src/models"),
            true,
            None,
            None,
            None,
            Vec::new(),
            None,
            None,
            None,
            None,
            rocky_server::state::SettingsSnapshot::default(),
        );
        let dirs = JobProjectDirs::of(&explicit);
        assert_eq!(dirs.models, Some(PathBuf::from("src/models")));
        assert_eq!(dirs.contracts, None);
    }

    /// The child's cwd moves to the project root, so a relative `--models`
    /// or `--contracts` the server was started with must be made absolute
    /// first, against the server's own cwd.
    #[test]
    fn the_job_command_passes_absolute_project_dirs() {
        let dirs = JobProjectDirs {
            models: Some(PathBuf::from("rel-models")),
            contracts: Some(PathBuf::from("rel-contracts")),
        };
        let command = job_subprocess_command(
            PathBuf::from("rocky"),
            JobKind::Ci,
            Some(std::path::Path::new("sub/rocky.toml")),
            &dirs,
            std::path::Path::new("state.redb"),
            &JobRequest::default(),
            None,
        );
        let args: Vec<PathBuf> = command.as_std().get_args().map(PathBuf::from).collect();
        let cwd = std::env::current_dir().unwrap();
        for (flag, value) in [("--models", "rel-models"), ("--contracts", "rel-contracts")] {
            let at = args
                .iter()
                .position(|a| a.as_os_str() == flag)
                .unwrap_or_else(|| panic!("{flag} missing: {args:?}"));
            assert_eq!(args[at + 1], cwd.join(value), "{flag}");
        }
    }

    /// FF-WP1 (finding 5) — the apply job's argv threading, pinned at the
    /// extracted pure seam: `expect_spec_digest` becomes the trailing
    /// `--expect-spec-digest <hex>` pair after the positional plan id; without
    /// the field the flag is absent (so a product-bound plan is refused by
    /// the engine's fail-closed gate); run/plan jobs never carry it.
    #[test]
    fn job_apply_argv_threads_expect_spec_digest() {
        let state = std::path::Path::new("/tmp/state.redb");
        let with = JobRequest {
            plan_id: Some("abc123".to_string()),
            expect_spec_digest: Some("sha256:feed".to_string()),
            ..JobRequest::default()
        };
        let args = job_subprocess_args(
            JobKind::Apply,
            None,
            &JobProjectDirs::default(),
            state,
            &with,
        );
        let args: Vec<String> = args
            .iter()
            .map(|a| a.to_string_lossy().into_owned())
            .collect();
        let flag_pos = args
            .iter()
            .position(|a| a == "--expect-spec-digest")
            .expect("the flag is appended for apply");
        assert_eq!(args[flag_pos + 1], "sha256:feed");
        let plan_pos = args.iter().position(|a| a == "abc123").unwrap();
        assert!(
            plan_pos < flag_pos,
            "the positional plan id precedes the flag: {args:?}"
        );

        // Without the field: no flag — the engine gate stays the fail-safe.
        let without = JobRequest {
            plan_id: Some("abc123".to_string()),
            ..JobRequest::default()
        };
        let args = job_subprocess_args(
            JobKind::Apply,
            None,
            &JobProjectDirs::default(),
            state,
            &without,
        );
        assert!(
            !args
                .iter()
                .any(|a| a.to_string_lossy() == "--expect-spec-digest"),
            "no expectation, no flag: {args:?}"
        );

        // Run/plan jobs never thread the flag even if the field is set.
        let stray = JobRequest {
            expect_spec_digest: Some("sha256:feed".to_string()),
            ..JobRequest::default()
        };
        for kind in [JobKind::Run, JobKind::Plan] {
            let args = job_subprocess_args(kind, None, &JobProjectDirs::default(), state, &stray);
            assert!(
                !args
                    .iter()
                    .any(|a| a.to_string_lossy() == "--expect-spec-digest"),
                "{kind:?} must not thread the apply-only flag: {args:?}"
            );
        }
    }

    /// FF-WP1 (finding 5) — a malformed `expect_spec_digest` (non-string) in
    /// the HTTP body is a structured `400` REJECTED before any permit,
    /// subprocess, or job record — while a well-typed body is accepted past
    /// body parsing (here surfacing as the held-permit 409, which proves
    /// parsing succeeded).
    #[tokio::test]
    async fn job_apply_rejects_malformed_expect_spec_digest_body() {
        let state = test_state();
        let held = state
            .mutation_permit
            .try_acquire("job_incumbent")
            .expect("permit is free");
        let base = spawn_router(state).await;
        let client = reqwest::Client::new();

        // Non-string digest → 400 from body deserialization (before the
        // permit check — a 409 here would mean the malformed body parsed).
        let resp = client
            .post(format!("{base}/api/v1/jobs/apply"))
            .json(&serde_json::json!({ "plan_id": "abc", "expect_spec_digest": 123 }))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 400);
        let body: ErrorEnvelope = resp.json().await.unwrap();
        assert_eq!(body.code, "bad_request");
        assert!(
            body.message.contains("invalid job request body"),
            "the 400 names the body failure: {}",
            body.message
        );

        // Control: the well-typed body parses and reaches the permit guard.
        let resp = client
            .post(format!("{base}/api/v1/jobs/apply"))
            .json(&serde_json::json!({
                "plan_id": "a".repeat(64),
                "expect_spec_digest": "sha256:feed"
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(
            resp.status(),
            409,
            "a well-typed body parses and reaches the (held) permit guard"
        );

        drop(held);
    }

    /// An unknown job id is a structured `404 job_not_found`.
    #[tokio::test]
    async fn job_get_unknown_returns_404() {
        let base = spawn_router(test_state()).await;
        let resp = reqwest::get(format!("{base}/api/v1/jobs/does_not_exist"))
            .await
            .unwrap();
        assert_eq!(resp.status(), 404);
        let body: ErrorEnvelope = resp.json().await.unwrap();
        assert_eq!(body.code, "job_not_found");
    }

    /// The server does not read `X-Rocky-Principal` (#3119): a value it once
    /// refused is accepted, and no value reaches the job record.
    #[tokio::test]
    async fn a_principal_header_is_ignored() {
        let base = spawn_router(test_state()).await;
        let client = reqwest::Client::new();
        let resp = client
            .post(format!("{base}/api/v1/jobs/plan"))
            .header("X-Rocky-Principal", "bad/slash")
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 202);
        let body: serde_json::Value = resp.json().await.unwrap();
        let id = body["job_id"].as_str().unwrap();
        let status: serde_json::Value = reqwest::get(format!("{base}/api/v1/jobs/{id}"))
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert!(!status.to_string().contains("bad/slash"), "{status}");
        for absent in ["principal", "actor", "from_scheduler"] {
            assert!(status.get(absent).is_none(), "{absent}: {status}");
        }
    }

    /// A submitter with the given name, as a job record stores it.
    fn actor_named(name: &str) -> rocky_core::state::PersistedJobActor {
        rocky_core::state::PersistedJobActor {
            name: name.to_string(),
            token_id: "t-1".to_string(),
        }
    }

    /// A [`PersistedJob`] fixture in the given lifecycle `state`.
    fn persisted_job(id: &str, state: &str) -> rocky_core::state::PersistedJob {
        rocky_core::state::PersistedJob {
            job_id: id.to_string(),
            kind: "run".to_string(),
            state: state.to_string(),
            submitted_at: "2026-07-07T00:00:00Z".to_string(),
            started_at: Some("2026-07-07T00:00:00Z".to_string()),
            finished_at: None,
            from_scheduler: false,
            actor: None,
            cancelled_by: None,
            error: None,
            result: None,
            // A fixture for lifecycle tests, so it is stamped current: an
            // unstamped one would read as pre-redaction and have its payload
            // withheld, which is a different behaviour than these tests mean
            // to exercise.
            redaction_version: Some(rocky_core::state::CURRENT_REDACTION_VERSION),
        }
    }

    #[tokio::test]
    async fn submit_caches_the_scrubbed_running_record() {
        let supplied = "cache-running-62df184a";
        rocky_core::secret_registry::register_substitution("ROCKY_CACHE_RUNNING", supplied);
        let dir = tempfile::tempdir().unwrap();
        let models_dir = dir.path().join("models");
        std::fs::create_dir_all(&models_dir).unwrap();
        let path = pinned_state_path(&models_dir);
        let state = pinned_server(models_dir, None, &path);
        let caller = Caller {
            name: rocky_core::config::PrincipalId::parse_asserted(supplied).unwrap(),
            token_id: "t-1".to_string(),
            class: PolicyPrincipal::Human,
            scope: rocky_server::auth::TokenScope::Full,
        };

        // A current-thread runtime does not poll the spawned subprocess task
        // before this handler returns, so this observes the running write.
        let response = submit_job(JobKind::Plan, state.clone(), Some(&caller), &Bytes::new())
            .await
            .unwrap_or_else(|_| panic!("job submission failed"));
        assert_eq!(response.status(), StatusCode::ACCEPTED);
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let id = serde_json::from_slice::<serde_json::Value>(&bytes).unwrap()["job_id"]
            .as_str()
            .unwrap()
            .to_string();
        let cached = state.jobs.get(&id).await.unwrap();
        assert_eq!(cached.state, "running");
        assert!(
            cached.actor.is_none(),
            "token-file value reached running cache"
        );
        assert!(!serde_json::to_string(&cached).unwrap().contains(supplied));
    }

    #[tokio::test]
    async fn completion_caches_the_same_scrubbed_record_as_disk() {
        let supplied = "CACHE-FINISHED-86d439ab";
        rocky_core::secret_registry::register_substitution("ROCKY_CACHE_FINISHED", supplied);
        let dir = tempfile::tempdir().unwrap();
        let models_dir = dir.path().join("models");
        std::fs::create_dir_all(&models_dir).unwrap();
        let path = pinned_state_path(&models_dir);
        let state = pinned_server(models_dir, None, &path);
        let mut record = persisted_job("finished-scrub", "running");
        record.actor = Some(actor_named(supplied));

        finish_job(
            state.clone(),
            path.clone(),
            record,
            JobState::Failed,
            None,
            Some("ordinary failure".to_string()),
            (),
        )
        .await;
        let cached = state.jobs.get("finished-scrub").await.unwrap();
        let durable = {
            let _gate = store_gate(&state).await;
            let store = rocky_core::state::StateStore::open(&path).unwrap();
            let durable = store.get_job("finished-scrub").unwrap().unwrap();
            drop(store);
            durable
        };
        assert_eq!(
            cached, durable,
            "cache and restart must serve the same record"
        );
        assert!(
            cached.actor.is_none(),
            "token-file value reached terminal cache"
        );
        assert_eq!(cached.state, "failed");
        assert!(!serde_json::to_string(&cached).unwrap().contains(supplied));
    }

    #[tokio::test]
    async fn durable_read_scrubs_before_warming_the_cache() {
        let supplied = "CACHE-WARMING-82a1df56";
        rocky_core::secret_registry::register_substitution("ROCKY_CACHE_WARMING", supplied);
        let dir = tempfile::tempdir().unwrap();
        let models_dir = dir.path().join("models");
        std::fs::create_dir_all(&models_dir).unwrap();
        let path = pinned_state_path(&models_dir);
        let mut raw = persisted_job("cold-scrub", "failed");
        raw.actor = Some(actor_named(supplied));
        rocky_core::state::StateStore::open(&path)
            .unwrap()
            .record_job(&raw)
            .unwrap();
        let state = pinned_server(models_dir, None, &path);
        assert!(state.jobs.get("cold-scrub").await.is_none());

        let response = get_job(State(state.clone()), ApiPath("cold-scrub".to_string()))
            .await
            .unwrap_or_else(|_| panic!("job read failed"));
        assert!(response.0.actor.is_none(), "cold read must be presentable");
        let cached = state.jobs.get("cold-scrub").await.unwrap();
        assert!(cached.actor.is_none(), "durable read warmed raw cache");
        assert_eq!(cached.state, "failed");
        assert!(!serde_json::to_string(&cached).unwrap().contains(supplied));
    }

    /// `GET /api/v1/jobs` serves each durable-only record through the same
    /// scrub as `GET /api/v1/jobs/{id}`, lays the cache over the durable
    /// copy, never warms the cache, and lists newest first. Called on the
    /// handler, not through the router: the response filter would hide a
    /// missing scrub.
    #[tokio::test]
    async fn list_jobs_scrubs_durable_records_and_prefers_the_cache() {
        let supplied = "LIST-SCRUB-5c0e7a12";
        rocky_core::secret_registry::register_substitution("ROCKY_LIST_SCRUB", supplied);
        let dir = tempfile::tempdir().unwrap();
        let models_dir = dir.path().join("models");
        std::fs::create_dir_all(&models_dir).unwrap();
        let path = pinned_state_path(&models_dir);
        let mut raw = persisted_job("cold-list", "failed");
        raw.actor = Some(actor_named(supplied));
        raw.submitted_at = "2026-07-07T00:00:02Z".to_string();
        let mut stale = persisted_job("overlaid", "running");
        stale.submitted_at = "2026-07-07T00:00:01Z".to_string();
        {
            let store = rocky_core::state::StateStore::open(&path).unwrap();
            store.record_job(&raw).unwrap();
            store.record_job(&stale).unwrap();
        }
        let state = pinned_server(models_dir, None, &path);
        let mut fresh = stale.clone();
        fresh.state = "succeeded".to_string();
        cache_job(&state, fresh).await;
        let mut newest = persisted_job("cache-only", "running");
        newest.submitted_at = "2026-07-07T00:00:03Z".to_string();
        cache_job(&state, newest).await;
        let (_guard, _rx) = state.job_cancels.register("cache-only");
        let (_settling, _settling_rx) = state.job_cancels.register("overlaid");

        let PrettyJson(list) = list_jobs(State(state.clone()))
            .await
            .unwrap_or_else(|_| panic!("job list failed"));
        let ids: Vec<&str> = list.jobs.iter().map(|job| job.job_id.as_str()).collect();
        assert_eq!(ids, ["cache-only", "cold-list", "overlaid"]);
        assert!(list.complete, "the durable table was read");
        let cold = &list.jobs[1];
        assert!(cold.actor.is_none(), "a durable record listed unscrubbed");
        assert!(!serde_json::to_string(&list).unwrap().contains(supplied));
        assert!(
            matches!(list.jobs[2].state, JobState::Succeeded),
            "the cached record wins over its durable copy"
        );
        assert_eq!(list.jobs[0].terminates_delivered, Some(0));
        assert_eq!(cold.terminates_delivered, None);
        assert_eq!(
            list.jobs[2].terminates_delivered, None,
            "a finished job carries no count, even while still registered"
        );
        assert!(
            state.jobs.get("cold-list").await.is_none(),
            "the list must not warm the cache"
        );
    }

    /// The cache wins by id for every listed record, not only for the newest
    /// ones the cache would pick itself. A durable `running` copy whose cached
    /// record finished long ago must not list as running.
    #[tokio::test]
    async fn list_jobs_overlays_the_cache_on_every_listed_record() {
        let dir = tempfile::tempdir().unwrap();
        let models_dir = dir.path().join("models");
        std::fs::create_dir_all(&models_dir).unwrap();
        let path = pinned_state_path(&models_dir);
        let mut stuck = persisted_job("stuck", "running");
        stuck.submitted_at = "2026-01-01T00:00:00Z".to_string();
        rocky_core::state::StateStore::open(&path)
            .unwrap()
            .record_job(&stuck)
            .unwrap();
        let state = pinned_server(models_dir, None, &path);
        let mut done = stuck.clone();
        done.state = "succeeded".to_string();
        cache_job(&state, done).await;
        for i in 0..JOB_LIST_FINISHED_LIMIT {
            let mut newer = persisted_job(&format!("newer-{i:03}"), "succeeded");
            newer.submitted_at = format!("2026-07-07T00:{:02}:{:02}Z", i / 60, i % 60);
            cache_job(&state, newer).await;
        }

        let PrettyJson(list) = list_jobs(State(state.clone()))
            .await
            .unwrap_or_else(|_| panic!("job list failed"));
        assert!(
            list.jobs.iter().all(|job| job.job_id != "stuck"),
            "the stale durable `running` copy was listed over the cached finished record"
        );
        assert_eq!(list.jobs.len(), JOB_LIST_FINISHED_LIMIT);
    }

    /// A store another process holds (a `rocky run` holds it for its whole
    /// run) answers `200` from this process's cache with `complete: false`:
    /// every job this process can cancel is still listed, and the reader is
    /// told the rest are unknown. A free store answers `complete: true`.
    #[tokio::test]
    async fn list_jobs_under_a_held_store_lists_memory_and_says_incomplete() {
        use rocky_core::state::StateStore;

        let dir = tempfile::tempdir().unwrap();
        let models_dir = dir.path().join("models");
        std::fs::create_dir_all(&models_dir).unwrap();
        let path = pinned_state_path(&models_dir);
        {
            let store = StateStore::open(&path).unwrap();
            store
                .record_job(&persisted_job("job_durable", "succeeded"))
                .unwrap();
        }
        // Acquired before the server exists, so this open cannot lose a race.
        let held = StateStore::open(&path).unwrap();
        let state = pinned_server(models_dir, None, &path);
        cache_job(&state, persisted_job("job_cached", "running")).await;
        let (_guard, _rx) = state.job_cancels.register("job_cached");

        let PrettyJson(list) = list_jobs(State(state.clone()))
            .await
            .unwrap_or_else(|_| panic!("a held store must still answer from memory"));
        assert!(!list.complete, "an unread store must not read as complete");
        let ids: Vec<&str> = list.jobs.iter().map(|job| job.job_id.as_str()).collect();
        assert_eq!(ids, ["job_cached"]);
        assert_eq!(
            list.jobs[0].terminates_delivered,
            Some(0),
            "the cancellable job is listed with its count"
        );

        drop(held);
        let PrettyJson(list) = list_jobs(State(state.clone()))
            .await
            .unwrap_or_else(|_| panic!("the list must answer once the store is free"));
        assert!(list.complete);
        let mut ids: Vec<&str> = list.jobs.iter().map(|job| job.job_id.as_str()).collect();
        ids.sort_unstable();
        assert_eq!(ids, ["job_cached", "job_durable"]);
    }

    /// A durable row that does not decode is left out, and the list says it
    /// is partial: the skipped row may be a job the reader should see. The
    /// read goes through the request-scoped funnel, once.
    #[tokio::test]
    async fn list_jobs_with_an_unreadable_row_says_incomplete() {
        let dir = tempfile::tempdir().unwrap();
        let models_dir = dir.path().join("models");
        std::fs::create_dir_all(&models_dir).unwrap();
        let path = pinned_state_path(&models_dir);
        {
            let store = rocky_core::state::StateStore::open(&path).unwrap();
            store
                .record_job(&persisted_job("job_durable", "succeeded"))
                .unwrap();
            store.insert_corrupt_job_row("job_damaged").unwrap();
        }
        let state = pinned_server(models_dir, None, &path);

        let before = crate::commands::open_probe::budgets_for(&path).len();
        let PrettyJson(list) = list_jobs(State(state.clone()))
            .await
            .unwrap_or_else(|_| panic!("a damaged row must not fail the list"));
        let opens = crate::commands::open_probe::budgets_for(&path);
        assert_eq!(
            opens.len(),
            before + 1,
            "the list opened the store off the funnel"
        );
        assert_eq!(
            opens.last(),
            Some(&crate::commands::StoreBudget::RequestScoped)
        );
        assert!(!list.complete, "a skipped row must not read as complete");
        let ids: Vec<&str> = list.jobs.iter().map(|job| job.job_id.as_str()).collect();
        assert_eq!(ids, ["job_durable"]);
    }

    /// The restart contract: a job persisted as `running` by a sidecar that
    /// died mid-job can never reach a terminal state on its own (the terminal
    /// write lived in the dead process's background task), so the startup
    /// sweep marks it failed — and a **freshly restarted** server (empty
    /// in-memory registry, durable-table fallback) reports that honestly. An
    /// embedder following the poll-until-terminal contract now terminates
    /// instead of polling a permanent `running` forever.
    #[tokio::test]
    async fn job_interrupted_by_restart_is_swept_to_failed() {
        use rocky_core::state::StateStore;

        let dir = tempfile::tempdir().unwrap();
        let models_dir = dir.path().join("models");
        std::fs::create_dir_all(&models_dir).unwrap();
        let state_path = pinned_state_path(&models_dir);

        // A job that was "running" when the (previous) sidecar died.
        {
            let store = StateStore::open(&state_path).unwrap();
            store
                .record_job(&persisted_job("job_inflight", "running"))
                .unwrap();
        }

        // The "restart": `serve` runs the sweep once, before the router serves.
        // The server is built only AFTER the sweep — its spawned `recompile()`
        // opens the same store, and a concurrent open would make this
        // `unwrap()` a new flake.
        let swept = sweep_interrupted_jobs(&state_path).unwrap();
        assert_eq!(swept, 1);

        // A brand-new server (empty in-memory registry) reads the durable record.
        let state = pinned_server(models_dir, None, &state_path);
        assert!(
            state.jobs.get("job_inflight").await.is_none(),
            "the sweep is registry-independent: it reconciles the durable table, \
             and a restarted server starts with a cold cache"
        );
        let base = spawn_router(state).await;

        // This GET misses the in-memory registry and falls through to a durable
        // read, so it races the `recompile()` this server spawned — see
        // `get_retrying_on_busy`. Its sibling
        // `job_running_in_current_process_is_not_swept` upserts first, returns
        // from the registry, and never opens the store, which is why only this
        // one flaked.
        let resp = get_retrying_on_busy(&format!("{base}/api/v1/jobs/job_inflight")).await;
        assert_eq!(resp.status(), 200);
        let body: JobStatus = resp.json().await.unwrap();
        assert_eq!(body.job_id, "job_inflight");
        assert!(
            matches!(body.state, JobState::Failed),
            "a killed-mid-job record must be swept to terminal `failed` on restart, got {:?}",
            body.state
        );
        assert_eq!(body.error.as_deref(), Some("interrupted by engine restart"));
        assert!(
            body.finished_at.is_some(),
            "the sweep stamps the terminal timestamp"
        );
        assert!(body.result.is_none());
    }

    /// The mechanism behind the `job_interrupted_by_restart_is_swept_to_failed`
    /// flake, pinned deterministically.
    ///
    /// redb's `Database::create` is a single-open guard and
    /// `open_redb_with_retry` uses it for read-only opens too, while Rocky's
    /// advisory lock is taken only for `OpenMode::ReadWrite`. So two opens in
    /// **one process** contend, with no second process involved: a durable read
    /// blocked that way must surface as the retryable `503 engine_busy`, never
    /// as a hard failure. Under full-suite load the server's spawned
    /// `recompile()` plays the role the explicit `held` store plays here.
    #[tokio::test]
    async fn state_backed_read_under_held_store_is_retryable_503() {
        use rocky_core::state::StateStore;

        let dir = tempfile::tempdir().unwrap();
        let models_dir = dir.path().join("models");
        std::fs::create_dir_all(&models_dir).unwrap();
        let state_path = models_dir.join(".rocky-state.redb");

        {
            let store = StateStore::open(&state_path).unwrap();
            store
                .record_job(&persisted_job("job_held", "succeeded"))
                .unwrap();
        }

        // Acquire BEFORE the server exists: nothing else holds the store yet,
        // so this acquisition cannot itself lose the race.
        let held = StateStore::open(&state_path).unwrap();

        let state = ServerState::with_auth(
            models_dir,
            None,
            None,
            None,
            Vec::new(),
            Some(state_path.clone()),
        );
        let base = spawn_router(state).await;

        let resp = reqwest::get(format!("{base}/api/v1/jobs/job_held"))
            .await
            .unwrap();
        assert_eq!(
            resp.status(),
            503,
            "a durable read blocked by an in-process open must be retryable"
        );
        let body: ErrorEnvelope = resp.json().await.unwrap();
        assert_eq!(body.code, "engine_busy");

        drop(held);
        let resp = get_retrying_on_busy(&format!("{base}/api/v1/jobs/job_held")).await;
        assert_eq!(
            resp.status(),
            200,
            "the same read must succeed once the contender releases"
        );
    }

    /// The sweep reconciles ONLY in-flight records: `running` and `queued`
    /// flip to `failed` with the documented error, while terminal
    /// `succeeded`/`failed` history is untouched. An unrecognized state is
    /// neither, and `the_sweep_leaves_an_unrecognized_state_untouched` covers
    /// that third case. A missing state file is a
    /// no-op, not an error (fresh project, nothing ever persisted).
    #[test]
    fn sweep_marks_only_in_flight_jobs_failed() {
        use rocky_core::state::StateStore;

        let dir = tempfile::tempdir().unwrap();
        let state_path = dir.path().join(".rocky-state.redb");
        {
            let store = StateStore::open(&state_path).unwrap();
            store
                .record_job(&persisted_job("job_run", "running"))
                .unwrap();
            store.record_job(&persisted_job("job_q", "queued")).unwrap();
            store
                .record_job(&persisted_job("job_ok", "succeeded"))
                .unwrap();
            store
                .record_job(&persisted_job("job_bad", "failed"))
                .unwrap();
        }

        let swept = sweep_interrupted_jobs(&state_path).unwrap();
        assert_eq!(swept, 2, "exactly the running + queued records are swept");

        let store = StateStore::open(&state_path).unwrap();
        for id in ["job_run", "job_q"] {
            let job = store.get_job(id).unwrap().expect("record present");
            assert_eq!(job.state, "failed", "{id} must be terminal after sweep");
            assert_eq!(job.error.as_deref(), Some("interrupted by engine restart"));
            assert!(job.finished_at.is_some());
        }
        // Terminal history is preserved verbatim.
        let ok = store.get_job("job_ok").unwrap().unwrap();
        assert_eq!(ok.state, "succeeded");
        assert!(ok.error.is_none());
        let bad = store.get_job("job_bad").unwrap().unwrap();
        assert_eq!(bad.state, "failed");
        assert!(
            bad.error.is_none(),
            "an already-failed job keeps its own error"
        );
        drop(store);

        // Idempotent: a second sweep finds nothing in flight.
        assert_eq!(sweep_interrupted_jobs(&state_path).unwrap(), 0);
        // A state file that never existed is a clean no-op.
        assert_eq!(
            sweep_interrupted_jobs(&dir.path().join("nope.redb")).unwrap(),
            0
        );
    }

    /// A running job in the CURRENT process is never swept: the sweep runs
    /// once at startup, before the router serves, so any job submitted through
    /// this process's router postdates it by construction. Simulated here by
    /// sweeping first (the startup) and then registering a running job exactly
    /// the way `submit_job` does (registry + durable record) — it must still
    /// report `running`.
    #[tokio::test]
    async fn job_running_in_current_process_is_not_swept() {
        use rocky_core::state::StateStore;

        let dir = tempfile::tempdir().unwrap();
        let models_dir = dir.path().join("models");
        std::fs::create_dir_all(&models_dir).unwrap();
        let state_path = pinned_state_path(&models_dir);

        // Startup: nothing persisted yet, nothing to sweep.
        assert_eq!(sweep_interrupted_jobs(&state_path).unwrap(), 0);

        // A live submission in THIS process, after the sweep.
        let state = pinned_server(models_dir, None, &state_path);
        let record = persisted_job("job_live", "running");
        cache_job(&state, record.clone()).await;
        {
            let _gate = store_gate(&state).await;
            let store = StateStore::open(&state_path).unwrap();
            store.record_job(&record).unwrap();
            drop(store);
        }

        let base = spawn_router(state).await;
        let resp = reqwest::get(format!("{base}/api/v1/jobs/job_live"))
            .await
            .unwrap();
        assert_eq!(resp.status(), 200);
        let body: JobStatus = resp.json().await.unwrap();
        assert!(
            matches!(body.state, JobState::Running),
            "a job submitted after startup must stay honestly `running`, got {:?}",
            body.state
        );
        assert!(body.error.is_none());
    }

    /// The correctness leg of the job cache's capacity bound: a record the
    /// cache has evicted is still served, byte for byte, from the durable
    /// `jobs` table. Bounding the cache may cost a redb read — it must never
    /// cost an answer, and a miss must not answer differently from a hit.
    #[tokio::test]
    async fn evicted_job_is_served_identically_from_the_durable_table() {
        use rocky_core::state::StateStore;
        use rocky_server::jobs::DEFAULT_JOB_CACHE_CAPACITY;

        let dir = tempfile::tempdir().unwrap();
        let models_dir = dir.path().join("models");
        std::fs::create_dir_all(&models_dir).unwrap();
        let state_path = pinned_state_path(&models_dir);

        // A finished job recorded the way the job paths do it: durable record
        // first, then the in-memory cache.
        let mut record = persisted_job("job_evicted", "succeeded");
        record.finished_at = Some("2026-07-07T00:00:10Z".to_string());
        record.result = Some(serde_json::json!({ "status": "success" }));
        {
            let store = StateStore::open(&state_path).unwrap();
            store.record_job(&record).unwrap();
        }

        let state = pinned_server(models_dir, None, &state_path);
        cache_job(&state, record).await;
        let base = spawn_router(state.clone()).await;

        // The hot answer, straight from the cache.
        let hot = reqwest::get(format!("{base}/api/v1/jobs/job_evicted"))
            .await
            .unwrap();
        assert_eq!(hot.status(), 200);
        let hot = hot.text().await.unwrap();

        // Exactly one capacity's worth of newer finished jobs displaces it.
        for i in 0..DEFAULT_JOB_CACHE_CAPACITY {
            cache_job(&state, persisted_job(&format!("filler{i}"), "succeeded")).await;
        }
        assert!(
            state.jobs.get("job_evicted").await.is_none(),
            "the record under test must actually have been evicted"
        );

        // The cold answer, through the durable fallback. This read opens the
        // store and so races the server's spawned `recompile()` — the same
        // contention `job_interrupted_by_restart_is_swept_to_failed` documents.
        let cold = get_retrying_on_busy(&format!("{base}/api/v1/jobs/job_evicted")).await;
        assert_eq!(cold.status(), 200);
        assert_eq!(
            cold.text().await.unwrap(),
            hot,
            "a cache miss must return exactly what the hit returned"
        );
    }

    /// A submission abandoned mid-flight must leave nothing behind in the job
    /// cache.
    ///
    /// Axum drops the handler future when a client disconnects, so submission
    /// can stop at any `.await`. Because the cache never evicts an in-flight
    /// record, caching `running` before an await that may never return would
    /// strand a slot for the life of the process, and a client looping
    /// submit-then-disconnect would rebuild the unbounded growth the capacity
    /// bound exists to stop.
    ///
    /// Driven by polling the future directly and dropping it at its first
    /// suspension — which is the durable write, the same point a disconnect
    /// would realistically land on. Under the previous ordering (cache, then
    /// persist, then spawn) that first poll had already cached `running` and
    /// this assertion fails.
    #[tokio::test]
    async fn a_submission_abandoned_mid_flight_caches_nothing() {
        use std::task::{Context, Waker};

        let dir = tempfile::tempdir().unwrap();
        let models_dir = dir.path().join("models");
        std::fs::create_dir_all(&models_dir).unwrap();
        let state_path = pinned_state_path(&models_dir);
        let state = pinned_server(models_dir, None, &state_path);

        let body = Bytes::new();
        {
            let future = submit_job(JobKind::Plan, state.clone(), None, &body);
            let mut future = std::pin::pin!(future);
            let mut cx = Context::from_waker(Waker::noop());
            assert!(
                future.as_mut().poll(&mut cx).is_pending(),
                "submission must suspend on the durable write before it is cached"
            );
            // The disconnect: the handler future is dropped where it suspended.
        }

        assert_eq!(
            state.jobs.entry_count().await,
            0,
            "an abandoned submission must cache nothing: the cache never evicts \
             an in-flight record, so a `running` entry with no terminal owner \
             would hold a slot for the life of the process"
        );

        // The permit is released by the dropped guard, so the slot is reusable.
        assert_eq!(
            state.mutation_permit.running_job(),
            None,
            "an abandoned submission must not hold the mutation permit"
        );
    }

    /// The cross-crate stand-in for enum exhaustiveness.
    ///
    /// `rocky-core` classifies a job's lifecycle from the persisted **string**,
    /// because it cannot see this crate's [`JobState`]. So adding a variant
    /// there compiles cleanly while `is_in_flight` silently reads it as
    /// finished — and therefore evictable from the job cache, even if the new
    /// state means live work. This test can see both sides, and its exhaustive
    /// `match` stops compiling the moment a variant is added, forcing the new
    /// state to be classified deliberately on both predicates.
    ///
    /// It also pins the asymmetry: the two predicates are complements for the
    /// five known states and deliberately are NOT for anything else — an
    /// unrecognized string is neither in flight (so it can never defeat the
    /// cache's capacity bound) nor terminal (so this version never CLAIMS such
    /// a job finished). The gap between them is the set of records this version
    /// must not touch; `the_sweep_leaves_an_unrecognized_state_untouched` pins
    /// that the restart sweep honours it.
    #[test]
    fn every_job_state_is_classified_for_both_the_cache_and_the_sweep() {
        for state in [
            JobState::Queued,
            JobState::Running,
            JobState::Succeeded,
            JobState::Failed,
            JobState::Cancelled,
        ] {
            // Exhaustive on purpose: a new variant breaks compilation here.
            let (in_flight, terminal) = match state {
                JobState::Queued | JobState::Running => (true, false),
                JobState::Succeeded | JobState::Failed | JobState::Cancelled => (false, true),
            };
            let job = persisted_job("j", job_state_str(state));
            assert_eq!(
                job.is_in_flight(),
                in_flight,
                "{state:?} must classify as in_flight={in_flight}"
            );
            assert_eq!(
                job.is_terminal(),
                terminal,
                "{state:?} must classify as terminal={terminal}"
            );
        }

        // The deliberate asymmetry, which no `JobState` variant can express.
        let unknown = persisted_job("j", "paused");
        assert!(
            !unknown.is_in_flight(),
            "an unrecognized state must be evictable, or it could defeat the cache bound"
        );
        assert!(
            !unknown.is_terminal(),
            "an unrecognized state must not read as terminal TO THIS \
             PREDICATE, which classifies the stored string and makes no claim \
             about a state this version does not know. `job_status_from` \
             separately renders it as `failed` — a rendering fallback at the \
             API boundary, not this classification"
        );
    }

    /// A durable record that still reads as in flight must be served but NOT
    /// cached. Persisting is best-effort, so a job whose terminal write lost to
    /// lock contention leaves `running` behind durably; caching that on a miss
    /// would park a record the cache is never allowed to evict, and repeating it
    /// would rebuild the very unbounded growth the capacity bound exists to stop.
    #[tokio::test]
    async fn a_stale_in_flight_durable_record_is_served_but_not_cached() {
        use rocky_core::state::StateStore;

        let dir = tempfile::tempdir().unwrap();
        let models_dir = dir.path().join("models");
        std::fs::create_dir_all(&models_dir).unwrap();
        let state_path = pinned_state_path(&models_dir);

        {
            let store = StateStore::open(&state_path).unwrap();
            store
                .record_job(&persisted_job("job_zombie", "running"))
                .unwrap();
        }

        let state = pinned_server(models_dir, None, &state_path);
        let base = spawn_router(state.clone()).await;

        let resp = get_retrying_on_busy(&format!("{base}/api/v1/jobs/job_zombie")).await;
        assert_eq!(resp.status(), 200);
        let body: JobStatus = resp.json().await.unwrap();
        assert!(
            matches!(body.state, JobState::Running),
            "the durable record is still reported honestly, got {:?}",
            body.state
        );

        assert!(
            state.jobs.get("job_zombie").await.is_none(),
            "an in-flight record read from the durable table must not be cached: \
             the cache never evicts in-flight records, so caching it would strand \
             a slot for the life of the process"
        );
    }

    // --- Warehouse reads: estimate, freshness, and run test results ---

    /// A project with a DuckDB warehouse OUTSIDE the project root, so a leaked
    /// database path is not hidden by the project-root scrub.
    #[cfg(feature = "duckdb")]
    struct ReadProject {
        dir: tempfile::TempDir,
    }

    #[cfg(feature = "duckdb")]
    const PLAN_LITERAL: &str = "literal-only-a-plan-would-quote";

    #[cfg(feature = "duckdb")]
    impl ReadProject {
        /// `leaky` adds models whose warehouse errors name local paths and
        /// values.
        async fn new(leaky: bool) -> Self {
            use rocky_core::traits::WarehouseAdapter;

            let project = Self {
                dir: tempfile::tempdir().unwrap(),
            };
            std::fs::create_dir_all(project.root().join("models")).unwrap();
            std::fs::create_dir_all(project.outside()).unwrap();
            std::fs::write(
                project.config(),
                format!(
                    "[adapter]\ntype = \"duckdb\"\npath = '{}'\n\n\
                     [pipeline.p]\ntype = \"transformation\"\nmodels = \"models/**\"\n\n\
                     [[pipeline.p.sources]]\ncatalog = \"warehouse\"\nschema = \"main\"\n\
                     table = \"src\"\n\n\
                     [pipeline.p.sources.freshness]\nloaded_at_field = \"ts\"\n\
                     warn_after = \"1h\"\n\n\
                     [pipeline.p.target]\n",
                    project.database().display()
                ),
            )
            .unwrap();
            let from_source =
                format!("SELECT ts FROM warehouse.main.src WHERE 'x' <> '{PLAN_LITERAL}'");
            project.model("by_column", &from_source, "time_column = \"ts\"\n");
            project.model("by_state", &from_source, "");
            if leaky {
                project.model("bad_column", &from_source, "time_column = \"nope\"\n");
                project.model(
                    "reads_a_file",
                    &format!(
                        "SELECT * FROM read_csv('{}')",
                        project.outside().join("absent-input.csv").display()
                    ),
                    "",
                );
            }
            {
                let adapter =
                    rocky_duckdb::adapter::DuckDbWarehouseAdapter::open(&project.database())
                        .unwrap();
                adapter
                    .execute_statement(
                        "CREATE TABLE src AS SELECT TIMESTAMP '2026-01-01 00:00:00' AS ts;
                         CREATE TABLE by_column AS SELECT TIMESTAMP '2026-01-02 00:00:00' AS ts;
                         CREATE TABLE bad_column AS SELECT 1 AS a;",
                    )
                    .await
                    .unwrap();
            }
            let store = rocky_core::state::StateStore::open(&project.state_path()).unwrap();
            store.record_run(&tested_run("run-1", "by_state")).unwrap();
            project
        }

        fn model(&self, name: &str, sql: &str, freshness: &str) {
            let models = self.root().join("models");
            std::fs::write(models.join(format!("{name}.sql")), sql).unwrap();
            std::fs::write(
                models.join(format!("{name}.toml")),
                format!(
                    "[target]\ncatalog = \"warehouse\"\nschema = \"main\"\ntable = \"{name}\"\n\n\
                     [freshness]\nwarn_after = \"1d\"\n{freshness}"
                ),
            )
            .unwrap();
        }

        fn root(&self) -> PathBuf {
            self.dir.path().join("project")
        }

        fn outside(&self) -> PathBuf {
            self.dir.path().join("outside")
        }

        fn config(&self) -> PathBuf {
            self.root().join("rocky.toml")
        }

        fn database(&self) -> PathBuf {
            self.outside().join("warehouse.duckdb")
        }

        fn state_path(&self) -> PathBuf {
            self.dir.path().join("state.redb")
        }

        fn server(&self) -> Arc<ServerState> {
            pinned_server(
                self.root().join("models"),
                Some(self.config()),
                &self.state_path(),
            )
        }

        /// Every file beside the database, with its bytes.
        fn warehouse_files(&self) -> std::collections::BTreeMap<PathBuf, Vec<u8>> {
            std::fs::read_dir(self.outside())
                .unwrap()
                .map(|entry| entry.unwrap().path())
                .map(|path| (path.clone(), std::fs::read(&path).unwrap()))
                .collect()
        }

        /// `body` names neither this project's directory nor a temp path.
        fn assert_no_local_path(&self, body: &str) {
            let dir = self.dir.path().display().to_string();
            let real = std::fs::canonicalize(self.dir.path())
                .unwrap()
                .display()
                .to_string();
            assert!(
                !body.contains(&dir) && !body.contains(&real),
                "a response names a local path"
            );
        }
    }

    /// A run that evaluated one test that passed and one that could not run.
    fn tested_run(run_id: &str, model: &str) -> rocky_core::state::RunRecord {
        let at = "2026-01-03T00:00:00Z";
        serde_json::from_value(serde_json::json!({
            "run_id": run_id,
            "started_at": at,
            "finished_at": at,
            "status": "Success",
            "models_executed": [{
                "model_name": model,
                "started_at": at,
                "finished_at": at,
                "duration_ms": 1,
                "rows_affected": null,
                "status": "success",
                "sql_hash": "h",
            }],
            "trigger": "Manual",
            "config_hash": "h",
            "hostname": "test",
            "rocky_version": "0.0.0-test",
            "test_results": [
                {"model": model, "test_type": "not_null", "column": "ts",
                 "severity": "error", "status": "pass"},
                {"model": model, "test_type": "unique", "column": "ts",
                 "severity": "error", "status": "error",
                 "detail": "execution error: value 'warehouse-row-value' in /srv/data/x.db"},
            ],
        }))
        .expect("run record")
    }

    async fn get_text(url: String) -> (u16, Option<String>, String) {
        let resp = reqwest::get(url).await.unwrap();
        let status = resp.status().as_u16();
        let cache = resp
            .headers()
            .get("cache-control")
            .and_then(|v| v.to_str().ok())
            .map(str::to_string);
        (status, cache, resp.text().await.unwrap())
    }

    /// Both routes answer without changing the database or the state store,
    /// are never cached, and carry no plan text, warehouse error or path.
    #[cfg(feature = "duckdb")]
    #[tokio::test]
    async fn estimate_and_freshness_answer_without_writing_or_leaking() {
        let project = ReadProject::new(true).await;
        let database = project.warehouse_files();
        let state = project.server();
        let base = spawn_router(Arc::clone(&state)).await;

        let (status, cache, body) = get_text(format!("{base}/api/v1/estimate")).await;
        assert_eq!(status, 200, "{body}");
        assert_eq!(cache.as_deref(), Some("no-store"));
        assert!(body.contains("\"model_name\": \"by_column\""), "{body}");
        assert!(body.contains("\"raw_explain\": \"\""), "{body}");
        assert!(body.contains("\"explain_failed\""), "{body}");
        // A sealed read refuses the outside file, and says how to read it.
        assert!(
            body.contains("EXPLAIN failed: it reads a file or URL outside the DuckDB database"),
            "{body}"
        );
        for leaked in [PLAN_LITERAL, "absent-input"] {
            assert!(!body.contains(leaked), "estimate leaked a plan or error");
        }
        project.assert_no_local_path(&body);

        let (status, _, one) = get_text(format!("{base}/api/v1/estimate?model=by_column")).await;
        assert_eq!(status, 200, "{one}");
        assert!(one.contains("\"total_models\": 1"), "{one}");

        let (status, _, body) = get_text(format!("{base}/api/v1/estimate?model=ghost")).await;
        assert_eq!(status, 404, "{body}");
        assert!(body.contains("\"model_not_found\""), "{body}");

        let (status, cache, body) = get_text(format!("{base}/api/v1/freshness")).await;
        assert_eq!(status, 200, "{body}");
        assert_eq!(cache.as_deref(), Some("no-store"));
        assert!(body.contains("\"runtime_error\": 1"), "{body}");
        assert!(body.contains("the freshness query failed"), "{body}");
        assert!(!body.contains("nope\\\" not found"), "{body}");
        assert!(!body.contains("Binder Error"), "{body}");
        project.assert_no_local_path(&body);

        let (status, _, body) = get_text(format!("{base}/api/v1/freshness?pipeline=nope")).await;
        assert_eq!(status, 503, "{body}");
        assert!(body.contains("\"pipeline_error\""), "{body}");

        assert!(
            project.warehouse_files() == database,
            "a read route changed or added a warehouse file"
        );
    }

    /// The route's report is the CLI's report for the same instant, the state
    /// fallback included.
    #[cfg(feature = "duckdb")]
    #[tokio::test]
    async fn freshness_route_report_equals_the_cli_report() {
        let project = ReadProject::new(false).await;
        let now: chrono::DateTime<chrono::Utc> = "2026-01-04T00:00:00Z".parse().unwrap();
        let route = crate::commands::freshness_read(
            crate::commands::WarehouseAccess::ReadRoute {
                allow_warehouse: false,
                deadline: None,
            },
            &project.config(),
            &project.state_path(),
            None,
            Arc::new(tokio::sync::Semaphore::new(1)),
            now,
        )
        .await
        .unwrap();
        let cfg = rocky_core::config::load_rocky_config(&project.config()).unwrap();
        let cli = crate::commands::freshness_output(
            &cfg,
            &project.config(),
            &project.state_path(),
            None,
            now,
        )
        .await
        .unwrap();
        assert_eq!(reference_bytes(&route), reference_bytes(&cli));
        assert_eq!(route.sources.len(), 1);
        let by_state = route.models.iter().find(|m| m.name == "by_state").unwrap();
        assert_eq!(by_state.measured_from, "state_store");
        assert!(by_state.max_loaded_at.is_some());
        let by_column = route.models.iter().find(|m| m.name == "by_column").unwrap();
        assert_eq!(by_column.measured_from, "warehouse");
        assert!(by_column.max_loaded_at.is_some());
    }

    /// An absent DuckDB file is `409` on both routes and is not created.
    #[cfg(feature = "duckdb")]
    #[tokio::test]
    async fn warehouse_reads_never_create_the_database() {
        let project = ReadProject::new(false).await;
        std::fs::remove_file(project.database()).unwrap();
        let base = spawn_router(project.server()).await;
        for path in ["/api/v1/estimate", "/api/v1/freshness"] {
            let (status, _, body) = get_text(format!("{base}{path}")).await;
            assert_eq!(status, 409, "{path}: {body}");
            assert!(body.contains("\"warehouse_unavailable\""), "{body}");
            project.assert_no_local_path(&body);
        }
        assert!(!project.database().exists(), "a read created the database");
    }

    /// A busy state store is `503`, not a report of `runtime_error` rows.
    #[cfg(feature = "duckdb")]
    #[tokio::test]
    async fn freshness_answers_503_on_a_busy_store() {
        let project = ReadProject::new(false).await;
        let state = project.server();
        let base = spawn_router(Arc::clone(&state)).await;
        let held = {
            let _gate = store_gate(&state).await;
            rocky_core::state::StateStore::open(&project.state_path()).unwrap()
        };
        let (status, _, body) = get_text(format!("{base}/api/v1/freshness")).await;
        assert_eq!(status, 503, "{body}");
        assert!(body.contains("\"engine_busy\""), "{body}");
        drop(held);
    }

    /// Run `sql` on the project's database with a writable handle, then close it.
    #[cfg(feature = "duckdb")]
    async fn write_warehouse(project: &ReadProject, sql: &str) {
        use rocky_core::traits::WarehouseAdapter;
        rocky_duckdb::adapter::DuckDbWarehouseAdapter::open(&project.database())
            .unwrap()
            .execute_statement(sql)
            .await
            .unwrap();
    }

    /// GET `path` with or without the warehouse consent header.
    #[cfg(feature = "duckdb")]
    async fn get_with_consent(url: String, consent: bool) -> (u16, String) {
        let mut request = reqwest::Client::new().get(url);
        if consent {
            request = request.header("x-rocky-allow-warehouse", "true");
        }
        let resp = request.send().await.unwrap();
        (resp.status().as_u16(), resp.text().await.unwrap())
    }

    /// Without consent a DuckDB read is sealed: a view over a file outside
    /// the database is refused on both routes. With consent it is read, as
    /// on the command line.
    #[cfg(feature = "duckdb")]
    #[tokio::test]
    async fn a_view_over_an_outside_file_is_read_only_with_consent() {
        let project = ReadProject::new(false).await;
        let csv = project.dir.path().join("loaded.csv");
        std::fs::write(&csv, "ts\n2026-01-02 00:00:00\n").unwrap();
        write_warehouse(
            &project,
            &format!(
                "CREATE VIEW over_file AS SELECT CAST(ts AS TIMESTAMP) AS ts FROM read_csv('{}')",
                csv.display()
            ),
        )
        .await;
        project.model(
            "over_file",
            "SELECT ts FROM warehouse.main.over_file",
            "time_column = \"ts\"\n",
        );
        let base = spawn_router(project.server()).await;
        let over_file = |body: &str| -> serde_json::Value {
            let report: serde_json::Value = serde_json::from_str(body).unwrap();
            report["models"]
                .as_array()
                .unwrap()
                .iter()
                .find(|m| m["name"] == "over_file")
                .cloned()
                .unwrap()
        };

        let (status, body) = get_with_consent(format!("{base}/api/v1/freshness"), false).await;
        assert_eq!(status, 200, "{body}");
        let sealed = over_file(&body);
        assert_eq!(sealed["status"], "runtime_error", "{body}");
        let message = sealed["message"].as_str().unwrap();
        assert!(message.contains("outside the DuckDB database"), "{message}");
        assert!(
            message.contains("X-Rocky-Allow-Warehouse: true"),
            "{message}"
        );
        assert!(!message.contains("on the server"), "{message}");
        assert!(sealed["max_loaded_at"].is_null(), "{body}");
        project.assert_no_local_path(&body);

        let (status, body) = get_with_consent(format!("{base}/api/v1/freshness"), true).await;
        assert_eq!(status, 200, "{body}");
        let open = over_file(&body);
        assert!(open["max_loaded_at"].is_string(), "{body}");

        let estimate = format!("{base}/api/v1/estimate?model=over_file");
        let (status, body) = get_with_consent(estimate.clone(), false).await;
        assert_eq!(status, 200, "{body}");
        assert!(body.contains("\"explain_failed\""), "{body}");
        assert!(body.contains("\"model_name\": \"over_file\""), "{body}");
        assert!(body.contains("\"estimates\": []"), "{body}");
        assert!(
            body.contains("EXPLAIN failed: it reads a file or URL outside"),
            "{body}"
        );
        assert!(body.contains("X-Rocky-Allow-Warehouse: true"), "{body}");
        project.assert_no_local_path(&body);

        let (status, body) = get_with_consent(estimate, true).await;
        assert_eq!(status, 200, "{body}");
        assert!(!body.contains("\"explain_failed\""), "{body}");
        assert!(body.contains("\"total_models\": 1"), "{body}");
    }

    /// The freshness route reads run history through the request-scoped
    /// funnel, once per request.
    #[cfg(feature = "duckdb")]
    #[tokio::test]
    async fn freshness_opens_the_store_through_the_request_scoped_funnel() {
        let project = ReadProject::new(false).await;
        let base = spawn_router(project.server()).await;
        let before = crate::commands::open_probe::budgets_for(&project.state_path()).len();
        let (status, _, body) = get_text(format!("{base}/api/v1/freshness")).await;
        assert_eq!(status, 200, "{body}");
        assert!(body.contains("\"state_store\""), "{body}");
        let opens = crate::commands::open_probe::budgets_for(&project.state_path());
        assert_eq!(
            opens.len(),
            before + 1,
            "freshness opened the store off the funnel"
        );
        assert_eq!(
            opens.last(),
            Some(&crate::commands::StoreBudget::RequestScoped)
        );
    }

    /// A `time_column` value that is not a timestamp is not echoed by the
    /// route.
    #[cfg(feature = "duckdb")]
    #[tokio::test]
    async fn freshness_never_echoes_a_non_timestamp_value() {
        const SENTINEL: &str = "warehouse-text-not-a-time";
        let project = ReadProject::new(false).await;
        write_warehouse(
            &project,
            &format!("CREATE TABLE text_column AS SELECT '{SENTINEL}' AS ts"),
        )
        .await;
        project.model("text_column", "SELECT 1 AS a", "time_column = \"ts\"\n");
        let base = spawn_router(project.server()).await;
        let (status, _, body) = get_text(format!("{base}/api/v1/freshness")).await;
        assert_eq!(status, 200, "{body}");
        assert!(
            body.contains("could not read the newest value as a timestamp"),
            "{body}"
        );
        assert!(!body.contains(SENTINEL), "{body}");
    }

    /// A read that stops at its own deadline answers the timer's `504`, with
    /// the route's code, never a `500`.
    #[cfg(feature = "duckdb")]
    #[tokio::test]
    async fn a_read_past_its_deadline_is_the_timers_504() {
        let project = ReadProject::new(false).await;
        let state = project.server();
        for code in ["estimate_timeout", "freshness_timeout"] {
            let mapped = map_warehouse_read_err(
                anyhow::Error::new(crate::commands::ReadRouteError::Deadline),
                &state,
                code,
            );
            let timer = read_timed_out(code, state.sample_timeout());
            assert_eq!(mapped.status, StatusCode::GATEWAY_TIMEOUT);
            assert_eq!(mapped.status, timer.status);
            assert_eq!(mapped.envelope.code, code);
            assert_eq!(mapped.envelope.message, timer.envelope.message);
            assert_eq!(
                mapped.envelope.remediation_hint,
                timer.envelope.remediation_hint
            );
        }
    }

    /// A state store stamped by a newer Rocky is a `500` on every state
    /// route, and the message names no local path: the store's own error
    /// quotes its absolute path, and this store sits outside the project.
    #[cfg(feature = "duckdb")]
    #[tokio::test]
    async fn a_state_store_error_names_no_local_path_even_with_a_space() {
        let dir = tempfile::tempdir().unwrap();
        let store_dir = dir.path().join("state with space");
        let state_path = store_dir.join("state.redb");
        let state = pinned_server(dir.path().join("project/models"), None, &state_path);
        let message = format!(
            "failed to open state store {}: database has a newer schema",
            state_path.display()
        );
        for text in [
            map_state_err(anyhow::anyhow!(message.clone()), &state)
                .envelope
                .message,
            route_text(&message, &state),
        ] {
            assert!(!text.contains("space"), "the path's tail leaked: {text}");
            assert!(!text.contains(&dir.path().display().to_string()), "{text}");
            assert!(text.contains("newer schema"), "{text}");
        }
    }

    #[cfg(feature = "duckdb")]
    #[tokio::test]
    async fn a_state_store_error_names_no_local_path() {
        let project = ReadProject::new(false).await;
        rocky_core::state::force_schema_version(&project.state_path(), "9999");
        let base = spawn_router(project.server()).await;
        for path in ["/api/v1/freshness", "/api/v1/runs"] {
            let (status, _, body) = get_text(format!("{base}{path}")).await;
            assert_eq!(status, 500, "{path}: {body}");
            assert!(body.contains("\"internal_error\""), "{path}: {body}");
            assert!(body.contains("schema version"), "{path}: {body}");
            project.assert_no_local_path(&body);
        }
    }

    /// A project whose `[adapter.far]` is remote and cannot be built: it has
    /// no credentials. `403` therefore proves the consent gate ran first.
    fn unbuildable_remote_project(dir: &std::path::Path, as_override: bool) -> (PathBuf, PathBuf) {
        let root = dir.join("far");
        std::fs::create_dir_all(root.join("models")).unwrap();
        let config = root.join("rocky.toml");
        let far = "type = \"databricks\"\nhost = \"example.invalid\"\n\
                   http_path = \"/sql/1.0/warehouses/x\"\n";
        let adapters = if as_override {
            format!("[adapter.default]\ntype = \"duckdb\"\n\n[adapter.far]\n{far}")
        } else {
            format!("[adapter]\n{far}")
        };
        std::fs::write(
            &config,
            format!(
                "{adapters}\n[pipeline.p]\ntype = \"transformation\"\nmodels = \"models/**\"\n\n\
                 [pipeline.p.target]\n"
            ),
        )
        .unwrap();
        std::fs::write(root.join("models/m.sql"), "SELECT 1 AS a").unwrap();
        let adapter = if as_override {
            "adapter = \"far\"\n"
        } else {
            ""
        };
        std::fs::write(
            root.join("models/m.toml"),
            format!(
                "{adapter}retention = \"90d\"\n[target]\ncatalog = \"c\"\nschema = \"s\"\ntable = \"m\"\n\n\
                 [freshness]\nwarn_after = \"1d\"\ntime_column = \"a\"\n"
            ),
        )
        .unwrap();
        (root, config)
    }

    /// Without the consent header a remote adapter is `403` before any adapter
    /// is built, for the pipeline's adapter and for a model's override.
    #[tokio::test]
    async fn warehouse_reads_gate_a_remote_adapter_before_building_it() {
        for (as_override, paths) in [
            (
                false,
                &[
                    "/api/v1/estimate",
                    "/api/v1/freshness",
                    "/api/v1/retention?drift=true",
                ][..],
            ),
            (
                true,
                &["/api/v1/freshness", "/api/v1/retention?drift=true"][..],
            ),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let (root, config) = unbuildable_remote_project(dir.path(), as_override);
            let state_path = dir.path().join("state.redb");
            let state = pinned_server(root.join("models"), Some(config), &state_path);
            wait_compiled(&state).await;
            let base = spawn_router(state).await;
            let client = reqwest::Client::new();
            for path in paths {
                let resp = client.get(format!("{base}{path}")).send().await.unwrap();
                assert_eq!(resp.status(), 403, "{path} override={as_override}");
                let err: ErrorEnvelope = resp.json().await.unwrap();
                assert_eq!(err.code, "warehouse_gated", "{path}");

                // With consent the gate passes and construction is what fails.
                let resp = client
                    .get(format!("{base}{path}"))
                    .header("x-rocky-allow-warehouse", "true")
                    .send()
                    .await
                    .unwrap();
                assert_eq!(resp.status(), 502, "{path} override={as_override}");
                let err: ErrorEnvelope = resp.json().await.unwrap();
                assert_eq!(err.code, "adapter_error", "{path}: {}", err.message);
            }
        }
    }

    /// A read past the deadline is `504`, keeps the lane until it really ends,
    /// and a second read meanwhile is `503`.
    #[tokio::test]
    async fn a_slow_warehouse_read_times_out_and_keeps_the_lane() {
        use std::time::{Duration, Instant};

        let dir = tempfile::tempdir().unwrap();
        let (root, config) = unbuildable_remote_project(dir.path(), false);
        let hold = Duration::from_millis(1500);
        *crate::commands::READ_HOLD_FOR_TEST.lock().unwrap() = Some((config.clone(), hold));
        let state_path = dir.path().join("state.redb");
        let state = pinned_server(root.join("models"), Some(config), &state_path);
        state.set_sample_timeout(Duration::from_millis(100));
        let base = spawn_router(Arc::clone(&state)).await;

        wait_compiled(&state).await;
        for (path, code) in [
            ("/api/v1/estimate", "estimate_timeout"),
            ("/api/v1/freshness", "freshness_timeout"),
            ("/api/v1/retention?drift=true", "retention_timeout"),
        ] {
            let started = Instant::now();
            let (status, _, body) = get_text(format!("{base}{path}")).await;
            assert_eq!(status, 504, "{path}: {body}");
            assert!(body.contains(code), "{body}");
            assert!(started.elapsed() < hold, "the deadline waited for the read");

            let (status, _, body) = get_text(format!("{base}{path}")).await;
            assert_eq!(status, 503, "{path}: {body}");
            assert!(body.contains("\"engine_busy\""), "{body}");

            let deadline = Instant::now() + Duration::from_secs(10);
            while state.warehouse_samples.available_permits() == 0 {
                assert!(Instant::now() < deadline, "the permit never came back");
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }
    }

    /// `GET /api/v1/runs` carries each run's test results, and withholds the
    /// warehouse text of a test that could not run.
    #[tokio::test]
    async fn runs_carry_test_results_without_warehouse_text() {
        let dir = tempfile::tempdir().unwrap();
        let state_path = dir.path().join("state.redb");
        rocky_core::state::StateStore::open(&state_path)
            .unwrap()
            .record_run(&tested_run("run-1", "orders"))
            .unwrap();
        let state = pinned_server(dir.path().join("models"), None, &state_path);
        let base = spawn_router(state).await;

        let (status, _, body) = get_text(format!("{base}/api/v1/runs")).await;
        assert_eq!(status, 200, "{body}");
        assert!(body.contains("\"test_results\""), "{body}");
        assert!(body.contains("\"status\": \"pass\""), "{body}");
        assert!(body.contains(TEST_COULD_NOT_RUN), "{body}");
        assert!(!body.contains("warehouse-row-value"), "a value leaked");
        assert!(!body.contains("/srv/data"), "a path leaked");
    }

    // --- Route-table ↔ router anti-drift probes (FIX for silent drift) ---

    /// Substitute the `{param}` placeholders in an `api_v1_routes()` entry
    /// with probe values so the declared route can actually be requested.
    fn probe_url(base: &str, path: &str) -> String {
        let path = path
            .replace("{name}", "probe_model")
            .replace("{column}", "probe_column")
            .replace("{id}", "probe_job")
            .replace("{pipeline}", "probe_pipeline")
            .replace("{hash}", "probe_hash");
        format!("{base}{path}")
    }

    /// Every route `api_v1_routes()` declares must actually be served by
    /// `router()` — the two tables are maintained by hand side by side, and
    /// this probe is the only executable link between them. A
    /// declared-but-unregistered path would answer with the fallback's
    /// distinctive `route_not_found` code, and an unregistered method with a
    /// `405`; any other answer (2xx, resource-level 404, 400, 503) proves the
    /// route + method are registered. The canary at the end asserts an
    /// UNdeclared path really does hit the fallback, so the discriminator
    /// cannot silently rot.
    #[tokio::test]
    async fn every_declared_route_is_registered_on_the_router() {
        let dir = tempfile::tempdir().unwrap();
        let models_dir = dir.path().join("models");
        std::fs::create_dir_all(&models_dir).unwrap();
        // An initialized (empty) state store so the state-backed reads answer.
        let state_path = pinned_state_path(&models_dir);
        drop(rocky_core::state::StateStore::open(&state_path).unwrap());
        let state = pinned_server(models_dir, None, &state_path);
        state.recompile().await;
        let base = spawn_router(state).await;

        let client = reqwest::Client::new();
        for entry in api_v1_routes() {
            let (method, path) = entry.split_once(' ').expect("entries are 'METHOD /path'");
            let method = reqwest::Method::from_bytes(method.as_bytes()).unwrap();
            // The probe needs "the route answered", not a submitted job.
            let request = client.request(method.clone(), probe_url(&base, path));
            let resp = without_submitting_a_job(request, &method, path)
                .send()
                .await
                .unwrap();
            assert_ne!(resp.status(), 202, "{entry}: the probe started work");
            assert_ne!(
                resp.status(),
                405,
                "{entry}: declared method is not registered on the router"
            );
            if resp.status() == 404 {
                let body: ErrorEnvelope = resp.json().await.unwrap();
                assert_ne!(
                    body.code, "route_not_found",
                    "{entry}: declared path is not registered on the router"
                );
            }
        }

        // Canary: an undeclared path must hit the fallback discriminator.
        let resp = reqwest::get(format!("{base}/api/v1/definitely-not-a-route"))
            .await
            .unwrap();
        assert_eq!(resp.status(), 404);
        let body: ErrorEnvelope = resp.json().await.unwrap();
        assert_eq!(body.code, "route_not_found");
    }

    /// With a token configured, every declared route must reject a token-less
    /// request with a `401` from the Bearer middleware — EXCEPT the two known
    /// exemption classes, which carry their own auth (or none):
    ///
    /// - `GET /api/v1/health` — always exempt (liveness probes need no token).
    /// - `POST /api/v1/hooks/trigger/{pipeline}` — prefix-exempt because it
    ///   authenticates with an `X-Rocky-Signature` HMAC instead of the Bearer
    ///   token. A token-less probe must therefore NOT get the Bearer `401`; it
    ///   must reach the handler, which on this webhook-disabled test state
    ///   answers `404 webhook_disabled` — proving it bypassed the Bearer layer.
    ///
    /// This pins that routes are registered BEFORE the
    /// `.layer(require_bearer_token)` call (a route appended after it would
    /// silently dodge auth) and that the webhook exemption did not accidentally
    /// widen: every OTHER declared route still hard-`401`s. The fallback is
    /// wrapped too: an unknown path without a token is a `401`, never a
    /// route-existence oracle.
    #[tokio::test]
    async fn every_declared_route_is_auth_wrapped_except_health() {
        let base = spawn_router(test_state_with_token("s3cret")).await;
        let client = reqwest::Client::new();

        for entry in api_v1_routes() {
            let (method, path) = entry.split_once(' ').expect("entries are 'METHOD /path'");
            let method = reqwest::Method::from_bytes(method.as_bytes()).unwrap();
            let resp = client
                .request(method, probe_url(&base, path))
                .send()
                .await
                .unwrap();
            if entry == "GET /api/v1/health" {
                assert_eq!(resp.status(), 200, "{entry}: health is auth-exempt");
            } else if entry == "POST /api/v1/hooks/trigger/{pipeline}" {
                // HMAC-authed, so the Bearer layer must NOT reject it. On this
                // webhook-disabled state it reaches the handler → 404
                // webhook_disabled, never the Bearer 401.
                assert_eq!(
                    resp.status(),
                    404,
                    "{entry}: HMAC-exempt route must reach its handler, not the Bearer 401"
                );
                let body: ErrorEnvelope = resp.json().await.unwrap();
                assert_eq!(
                    body.code, "webhook_disabled",
                    "{entry}: exempt route reached the handler (not a Bearer or fallback answer)"
                );
            } else {
                assert_eq!(
                    resp.status(),
                    401,
                    "{entry}: must sit behind the auth layer"
                );
            }
        }

        let resp = reqwest::get(format!("{base}/api/v1/definitely-not-a-route"))
            .await
            .unwrap();
        assert_eq!(resp.status(), 401, "the 404 fallback sits behind auth too");

        // The exemption must not widen: a traversal under the webhook prefix is
        // NOT exempt (the post-prefix remainder has a `/`), so a token-less
        // request still hits the Bearer `401`, never the webhook handler.
        let resp = client
            .post(format!("{base}/api/v1/hooks/trigger/../jobs/run"))
            .send()
            .await
            .unwrap();
        assert_eq!(
            resp.status(),
            401,
            "a traversal under the webhook prefix must stay behind Bearer auth"
        );
    }

    // --- Read-scoped token: refused on every mutating route ---

    /// A `ServerState` with a scoped token AND a pinned state path, so a test
    /// can inspect the durable `jobs` table afterwards.
    fn pinned_scoped_server(
        token: ServeToken,
        models_dir: PathBuf,
        state_path: &std::path::Path,
    ) -> Arc<ServerState> {
        ServerState::with_auth(
            models_dir,
            None,
            None,
            Some(token),
            Vec::new(),
            Some(state_path.to_path_buf()),
        )
    }

    /// The declared routes a read-scoped token must be refused on: every
    /// `api_v1_routes()` entry whose method is not safe, minus the webhook
    /// ingress, which is Bearer-exempt (it carries its own HMAC) and has its
    /// own test below.
    ///
    /// The safe/unsafe split calls [`is_safe_method`] — the production
    /// predicate — rather than restating the method list, so a test can never
    /// pass by agreeing with a copy of the rule instead of the rule.
    fn declared_mutating_routes() -> Vec<String> {
        api_v1_routes()
            .into_iter()
            .filter(|entry| {
                let (method, _) = entry.split_once(' ').expect("entries are 'METHOD /path'");
                let method = Method::from_bytes(method.as_bytes()).expect("declared method");
                !is_safe_method(&method)
            })
            .filter(|entry| entry != "POST /api/v1/hooks/trigger/{pipeline}")
            .collect()
    }

    /// **Bar item 1.** A read-scoped token is refused `403` on every mutating
    /// route the router serves, and is refused *before* any side effect: no
    /// job record is persisted and the mutation permit is never taken.
    ///
    /// Honest scope of the enumeration: axum's `Router` exposes no route
    /// iterator, so this walks the hand-maintained `api_v1_routes()` table,
    /// not the router itself. Two other tests close the two directions that
    /// leaves open:
    ///
    /// - table → router: `every_declared_route_is_registered_on_the_router`
    ///   proves each declared entry is really served.
    /// - router → table: `router_registers_no_undeclared_route`
    ///   (below) narrows the other direction with a source-text count. It is
    ///   a heuristic, not a proof — its own doc lists what it cannot see.
    ///
    /// And the guarantee itself does not rest on any of the three: the
    /// middleware refuses on the HTTP **method**, before routing, without
    /// consulting the path. These tests are evidence, not the mechanism.
    #[tokio::test]
    async fn read_scoped_token_is_forbidden_on_every_declared_mutating_route() {
        let dir = tempfile::tempdir().unwrap();
        let models_dir = dir.path().join("models");
        std::fs::create_dir_all(&models_dir).unwrap();
        let state_path = pinned_state_path(&models_dir);
        drop(rocky_core::state::StateStore::open(&state_path).unwrap());
        let state = pinned_scoped_server(ServeToken::read_only("s3cret"), models_dir, &state_path);
        let base = spawn_router(state.clone()).await;
        let client = reqwest::Client::new();

        let mutating = declared_mutating_routes();
        assert!(
            mutating.len() >= 4,
            "the mutating surface should not have silently emptied; got {mutating:?}"
        );

        for entry in &mutating {
            let (method, path) = entry.split_once(' ').expect("entries are 'METHOD /path'");
            let method = reqwest::Method::from_bytes(method.as_bytes()).unwrap();
            let resp = client
                .request(method, probe_url(&base, path))
                .bearer_auth("s3cret")
                .send()
                .await
                .unwrap();
            assert_eq!(
                resp.status(),
                403,
                "{entry}: a read-scoped token must never reach a mutating route"
            );
            let body: ErrorEnvelope = resp.json().await.unwrap();
            assert_eq!(
                body.code, "forbidden_read_only_token",
                "{entry}: refusal must carry the scope envelope, not some other error"
            );
            assert!(body.remediation_hint.is_some(), "{entry}");
        }

        // Refused at a seam upstream of the handler, not merely answered 403:
        // no permit was taken and nothing was persisted. Without this the test
        // would still pass if a job were submitted and *then* rejected.
        assert_eq!(
            state.mutation_permit.running_job(),
            None,
            "a refused request must not have taken the mutation permit"
        );
        let store = rocky_core::state::StateStore::open(&state_path).unwrap();
        assert!(
            store.list_jobs().unwrap().is_empty(),
            "a refused request must not have persisted a job record"
        );
    }

    /// **Bar item 1, router→table direction.** No route of any method may be
    /// registered on `router()` without appearing in `api_v1_routes()` — the
    /// table the test above enumerates. Until this guard counted `get(` too, a
    /// new `GET` left out of the table failed no test.
    ///
    /// This is a **source-text guard, not a programmatic enumeration**: axum's
    /// `Router` has no public route iterator, so the honest thing to say is
    /// that this reads `router()`'s own source and counts. It fails when a new
    /// registration of any method lands without a matching declared entry,
    /// and separately when a new `post`/`put`/`patch`/`delete` does.
    ///
    /// It is deliberately count-based rather than a path parser: rustfmt is
    /// free to reflow `.route("...", post(handler))` across lines, which would
    /// break literal extraction, but not the count. The guard is kept honest
    /// from the other side by refusing the router-builder forms that could
    /// register a mutating method without one of those four words appearing.
    ///
    /// What it does NOT prove, stated so nobody leans on it further than it
    /// reaches. It counts text, so it can be defeated by a helper function
    /// that returns a `post(...)` router from outside `router()`, and it can
    /// miscount if an identifier such as `post_process(` appears in the body.
    /// It classifies methods, not effects, so a mutating `GET` reads as safe.
    /// Two named holes ARE closed: comment lines are stripped before counting,
    /// and the declaration table is asserted duplicate-free below — without
    /// that, a repeated declared entry could balance an undeclared
    /// registration and the counts would agree while a route went unprobed.
    ///
    /// The real enforcement is `rocky_server::auth`, which never reads this
    /// table or this file.
    #[test]
    fn router_registers_no_undeclared_route() {
        let source = include_str!("api.rs");
        let start = source
            .find("pub fn router(state: Arc<ServerState>) -> Router {")
            .expect("router() must be findable by its exact signature");
        let body = &source[start..];
        let end = body.find("\n}\n").expect("router() must end at column 0");
        // Comment lines are stripped so prose mentioning a verb can't inflate
        // the count — the count must reflect code.
        let body: String = body[..end]
            .lines()
            .filter(|l| !l.trim_start().starts_with("//"))
            .collect::<Vec<_>>()
            .join("\n");

        // Forms this counter cannot classify. Each could mount a mutating
        // method invisibly, so their presence fails the test rather than
        // silently weakening it — someone must come here and decide.
        let unclassifiable = [
            ".nest(",
            ".nest_service(",
            ".merge(",
            ".route_service(",
            ".fallback_service(",
            ".any(",
            ".on(",
            "MethodFilter",
        ];

        // The one merge this guard understands: the browser UI's router,
        // merged AFTER the bearer layer because its files are public. It is
        // counted below by the same rules, and its bar is stricter — zero
        // mutating registrations, because a `post(` there would be an
        // unauthenticated mutation, not merely an undeclared one.
        let ui_merge = ".merge(crate::ui::ui_router(state.clone()))";
        assert!(
            body.contains(ui_merge),
            "router() must merge the UI router by exactly `{ui_merge}` so this \
             guard can find and check it"
        );
        let body = body.replace(ui_merge, "");
        for form in unclassifiable {
            assert!(
                !body.contains(form),
                "router() uses `{form}`, which this guard cannot classify. \
                 Either express the route with a plain method combinator, or \
                 teach this test (and re-check the read-scope enumeration)."
            );
        }

        let ui_source = include_str!("ui.rs");
        let ui_start = ui_source
            .find("pub(crate) fn ui_router(state: Arc<ServerState>) -> Router {")
            .expect("ui_router() must be findable by its exact signature");
        let ui_body = &ui_source[ui_start..];
        let ui_end = ui_body
            .find("\n}\n")
            .expect("ui_router() must end at column 0");
        let ui_body: String = ui_body[..ui_end]
            .lines()
            .filter(|l| !l.trim_start().starts_with("//"))
            .collect::<Vec<_>>()
            .join("\n");
        for form in unclassifiable {
            assert!(
                !ui_body.contains(form),
                "ui_router() uses `{form}`, which this guard cannot classify"
            );
        }
        // The one exception, named exactly: `POST /login`, the token field on
        // the failed-login page. It changes no project state; it checks the
        // token (constant time) and sets the session cookie, and it refuses
        // a request without an allowed Origin. Anything else is refused.
        let login = r#".route("/login", get(login_link).post(login_form))"#;
        assert!(
            ui_body.contains(login),
            "ui_router() must register the login exchange by exactly `{login}`"
        );
        let ui_body = ui_body.replace(login, "");
        let ui_mutating: usize = ["post(", "put(", "patch(", "delete("]
            .iter()
            .map(|verb| ui_body.matches(verb).count())
            .sum();
        assert_eq!(
            ui_mutating, 0,
            "ui_router() is merged outside the bearer layer, so it may register \
             safe methods only (and the named `POST /login`)"
        );

        let registered: usize = ["post(", "put(", "patch(", "delete("]
            .iter()
            .map(|verb| body.matches(verb).count())
            .sum();

        // Counting only works against a table with no repeats: a duplicated
        // declared entry would inflate `declared` and let an undeclared
        // registration balance it out unnoticed.
        let all = api_v1_routes();
        let unique: std::collections::HashSet<&String> = all.iter().collect();
        assert_eq!(
            unique.len(),
            all.len(),
            "api_v1_routes() must not repeat an entry — a duplicate would let \
             an undeclared route hide inside the count"
        );

        // Every method, GET included. The read-scope test, the OpenAPI drift
        // test and the declared→served probe all walk `api_v1_routes()`, so
        // a GET registered here and not declared there is reached by none.
        let registered_any: usize = ["get(", "post(", "put(", "patch(", "delete("]
            .iter()
            .map(|verb| body.matches(verb).count())
            .sum();
        assert_eq!(
            registered_any,
            all.len(),
            "router() registers {registered_any} route(s) of any method but \
             api_v1_routes() declares {}. An undeclared route is one no probe \
             reaches — add it to api_v1_routes().",
            all.len()
        );

        // The mutating count stays separate: the all-method count would still
        // balance if a `get(` were swapped for a `post(` on the same path, and
        // that swap changes what a read-scoped token may reach.
        // `declared_mutating_routes()` drops the webhook route, which IS a
        // registered `post(`, so add it back for the comparison.
        let declared = declared_mutating_routes().len() + 1;
        assert_eq!(
            registered, declared,
            "router() registers {registered} non-safe-method route(s) but \
             api_v1_routes() declares {declared}. A mutating route that is not \
             declared is one the read-scope test never probes — add it to \
             api_v1_routes()."
        );
    }

    /// **Bar item 2.** A read-scoped token is *not* a broken token: every
    /// declared read route still answers normally. The discriminator is the
    /// same one the auth-wrapping probe uses — a `401` would mean the token
    /// stopped authenticating, a `403` would mean the scope check over-fired.
    /// Any other status proves the request reached its handler.
    #[tokio::test]
    async fn read_scoped_token_still_serves_every_declared_read_route() {
        let dir = tempfile::tempdir().unwrap();
        let models_dir = dir.path().join("models");
        std::fs::create_dir_all(&models_dir).unwrap();
        let state_path = pinned_state_path(&models_dir);
        drop(rocky_core::state::StateStore::open(&state_path).unwrap());
        let state = pinned_scoped_server(ServeToken::read_only("s3cret"), models_dir, &state_path);
        state.recompile().await;
        let base = spawn_router(state).await;
        let client = reqwest::Client::new();

        for entry in api_v1_routes() {
            let (method, path) = entry.split_once(' ').expect("entries are 'METHOD /path'");
            let probe_method = Method::from_bytes(method.as_bytes()).unwrap();
            if !is_safe_method(&probe_method) {
                continue;
            }
            let resp = client
                .request(
                    reqwest::Method::from_bytes(method.as_bytes()).unwrap(),
                    probe_url(&base, path),
                )
                .bearer_auth("s3cret")
                .send()
                .await
                .unwrap();
            assert_ne!(
                resp.status(),
                401,
                "{entry}: read scope must still authenticate"
            );
            assert_ne!(
                resp.status(),
                403,
                "{entry}: the scope check must not fire on a safe method"
            );
        }

        // A concrete 200 with the real body, so "not 401/403" can't be
        // satisfied by some unrelated failure on every route.
        let resp = client
            .get(format!("{base}/api/v1/meta"))
            .bearer_auth("s3cret")
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 200);
        let body: MetaOutput = resp.json().await.unwrap();
        assert!(!body.routes.is_empty());
    }

    /// **Bar item 3.** A full-scope token still reaches the mutating routes,
    /// except the two that approve.
    ///
    /// [`without_submitting_a_job`] stops `POST /jobs/*` with a `400` *before*
    /// the permit, the persist, and the subprocess spawn, so this asserts
    /// reachability without actually launching Rocky.
    #[tokio::test]
    async fn full_scope_token_still_reaches_every_mutating_route() {
        let state = test_state_with_scoped_token(ServeToken::full("s3cret"));
        state.recompile().await;
        let base = spawn_router(state).await;
        let client = reqwest::Client::new();

        for entry in declared_mutating_routes() {
            let (method, path) = entry.split_once(' ').expect("entries are 'METHOD /path'");
            let method = reqwest::Method::from_bytes(method.as_bytes()).unwrap();
            let request = client
                .request(method.clone(), probe_url(&base, path))
                .bearer_auth("s3cret");
            let resp = without_submitting_a_job(request, &method, path)
                .send()
                .await
                .unwrap();
            assert_ne!(resp.status(), 401, "{entry}: the token must authenticate");
            // The scope lets it through, but this token names nobody, and an
            // approval needs a person.
            if matches!(
                path,
                "/api/v1/jobs/approve" | "/api/v1/jobs/product_approve"
            ) {
                assert_eq!(resp.status(), 403, "{entry}");
                let envelope: ErrorEnvelope = resp.json().await.unwrap();
                assert_eq!(envelope.code, "approval_needs_named_token", "{entry}");
                continue;
            }
            assert_ne!(
                resp.status(),
                403,
                "{entry}: a full-scope token must keep reaching mutating routes"
            );
        }
    }

    /// **Bar item 4.** No token configured (the loopback-only default) is
    /// untouched: a mutating request still succeeds with no `Authorization`
    /// header at all. A scope only ever restricts a *configured* token.
    #[tokio::test]
    async fn no_token_configured_leaves_mutating_routes_open() {
        let state = test_state();
        state.recompile().await;
        let base = spawn_router(state).await;
        let client = reqwest::Client::new();

        let resp = client
            .post(format!("{base}/api/v1/compile"))
            .send()
            .await
            .unwrap();
        assert_eq!(
            resp.status(),
            200,
            "loopback-only mode must keep serving mutating routes without a token"
        );
    }

    /// **Bar item 5.** The webhook ingress is unaffected by scope. It is
    /// Bearer-exempt because it authenticates with its own `X-Rocky-Signature`
    /// HMAC, and the scope check sits *after* that exemption — so a
    /// read-scoped token must not turn a webhook `POST` into a `403`.
    ///
    /// On this webhook-disabled state the handler answers `404
    /// webhook_disabled`, which is the proof it was reached.
    #[tokio::test]
    async fn webhook_ingress_is_unaffected_by_token_scope() {
        let base = spawn_router(test_state_with_scoped_token(ServeToken::read_only(
            "s3cret",
        )))
        .await;
        let client = reqwest::Client::new();

        // With the token…
        let resp = client
            .post(format!("{base}/api/v1/hooks/trigger/orders"))
            .bearer_auth("s3cret")
            .send()
            .await
            .unwrap();
        assert_eq!(
            resp.status(),
            404,
            "the HMAC-exempt route must reach its handler"
        );
        let body: ErrorEnvelope = resp.json().await.unwrap();
        assert_eq!(body.code, "webhook_disabled");

        // …and without it, exactly as before this change.
        let resp = client
            .post(format!("{base}/api/v1/hooks/trigger/orders"))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 404);
        let body: ErrorEnvelope = resp.json().await.unwrap();
        assert_eq!(body.code, "webhook_disabled");
    }

    /// **Bar item 6.** Fail-closed on methods nobody enumerated. The refusal
    /// is an allowlist of three safe methods, so a verb the router does not
    /// serve, a WebDAV verb, and a bare extension token are all refused —
    /// refused for being absent from the allowlist, not for being present on
    /// some list of known-mutating verbs.
    ///
    /// `PUT`/`PATCH`/`DELETE` here are the important ones: they match no route,
    /// so without the scope check they would answer `405`/`404`. Getting `403`
    /// proves the middleware refused them ahead of the router.
    #[tokio::test]
    async fn odd_and_unknown_methods_are_refused_for_a_read_scoped_token() {
        let base = spawn_router(test_state_with_scoped_token(ServeToken::read_only(
            "s3cret",
        )))
        .await;
        let client = reqwest::Client::new();

        for verb in ["PUT", "PATCH", "DELETE", "TRACE", "PROPFIND", "FROB", "get"] {
            let method = reqwest::Method::from_bytes(verb.as_bytes()).unwrap();
            let resp = client
                .request(method, format!("{base}/api/v1/meta"))
                .bearer_auth("s3cret")
                .send()
                .await
                .unwrap();
            assert_eq!(
                resp.status(),
                403,
                "{verb}: an un-enumerated method must be refused, not routed"
            );
            let body: ErrorEnvelope = resp.json().await.unwrap();
            assert_eq!(body.code, "forbidden_read_only_token", "{verb}");
        }
    }

    /// A wrong token is `401`, never `403`, whatever the configured scope: the
    /// scope check runs only after authentication succeeds, so the `403` can
    /// never become an oracle telling an unauthenticated caller which routes
    /// mutate.
    #[tokio::test]
    async fn scope_check_never_precedes_authentication() {
        let base = spawn_router(test_state_with_scoped_token(ServeToken::read_only(
            "s3cret",
        )))
        .await;
        let client = reqwest::Client::new();

        for (label, req) in [
            ("no token", client.post(format!("{base}/api/v1/jobs/run"))),
            (
                "wrong token",
                client
                    .post(format!("{base}/api/v1/jobs/run"))
                    .bearer_auth("wrong"),
            ),
        ] {
            let resp = req.send().await.unwrap();
            assert_eq!(resp.status(), 401, "{label}: must be 401, not 403");
            let body: ErrorEnvelope = resp.json().await.unwrap();
            assert_eq!(body.code, "unauthorized", "{label}");
        }
    }

    /// The exempt path set bypasses the scope check as well as the token (it
    /// returns first), so it must stay safe-method-only. `/api/v1/health`
    /// serves `GET` alone, so a `POST` to it reaches the router's `405` — it
    /// never reaches a handler that could mutate. This pins that: a mutating
    /// handler mounted on an exempt path would answer 2xx here.
    #[tokio::test]
    async fn exempt_paths_expose_no_mutating_handler() {
        let base = spawn_router(test_state_with_scoped_token(ServeToken::read_only(
            "s3cret",
        )))
        .await;
        let client = reqwest::Client::new();
        let resp = client
            .post(format!("{base}/api/v1/health"))
            .bearer_auth("s3cret")
            .send()
            .await
            .unwrap();
        assert_eq!(
            resp.status(),
            405,
            "an auth-exempt path must serve no mutating method — it bypasses \
             the scope check too"
        );
    }

    // --- Envelope fallbacks (unknown path / wrong method / bad path param) ---

    /// An unmatched path answers the enveloped `404 route_not_found`, not
    /// axum's default empty body — the documented "every error carries the
    /// envelope" contract.
    #[tokio::test]
    async fn unknown_path_returns_enveloped_404() {
        let base = spawn_router(test_state()).await;
        let resp = reqwest::get(format!("{base}/api/v1/no-such-route"))
            .await
            .unwrap();
        assert_eq!(resp.status(), 404);
        let body: ErrorEnvelope = resp.json().await.unwrap();
        assert_eq!(body.code, "route_not_found");
        assert!(body.message.contains("/api/v1/no-such-route"));
        assert!(body.remediation_hint.is_some());
    }

    /// A known path hit with an unsupported method answers the enveloped
    /// `405 method_not_allowed`, not axum's default empty-body 405.
    #[tokio::test]
    async fn wrong_method_returns_enveloped_405() {
        let base = spawn_router(test_state()).await;
        let client = reqwest::Client::new();
        // /api/v1/meta only serves GET.
        let resp = client
            .post(format!("{base}/api/v1/meta"))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 405);
        let body: ErrorEnvelope = resp.json().await.unwrap();
        assert_eq!(body.code, "method_not_allowed");
        assert!(body.message.contains("POST"));
    }

    /// A malformed path parameter (invalid percent-encoded UTF-8) answers the
    /// enveloped `400 bad_request` through the [`ApiPath`] wrapper, not
    /// axum's plain-text rejection.
    #[tokio::test]
    async fn invalid_path_param_returns_enveloped_400() {
        let state = test_state();
        state.recompile().await;
        let base = spawn_router(state).await;
        // `%FF` percent-decodes to invalid UTF-8 → Path<String> rejection.
        let resp = reqwest::get(format!("{base}/api/v1/models/%FF"))
            .await
            .unwrap();
        assert_eq!(resp.status(), 400);
        let body: ErrorEnvelope = resp.json().await.unwrap();
        assert_eq!(body.code, "bad_request");
    }

    // --- Webhook ingress (POST /api/v1/hooks/trigger/{pipeline}) -------------

    const WEBHOOK_TEST_CONFIG: &str = r#"
[adapter.db]
type = "duckdb"

[pipeline.raw]
type = "transformation"
[pipeline.raw.target]
adapter = "db"
"#;

    /// A `ServerState` with webhook ingress configured. Returns the state and the
    /// temp dir whose `.rocky/pending-demands` the spool lands in (kept alive by
    /// the caller so it can inspect the spool).
    fn webhook_state(
        secret: Option<&str>,
        loopback: bool,
        rps: f64,
    ) -> (Arc<ServerState>, tempfile::TempDir) {
        webhook_state_with_token(secret, loopback, rps, None)
    }

    /// [`webhook_state`] with a configured Bearer token, so a test can show
    /// what the token's scope does — and does not — reach.
    fn webhook_state_with_token(
        secret: Option<&str>,
        loopback: bool,
        rps: f64,
        token: Option<ServeToken>,
    ) -> (Arc<ServerState>, tempfile::TempDir) {
        let dir = tempfile::tempdir().unwrap();
        let config_path = dir.path().join("rocky.toml");
        std::fs::write(&config_path, WEBHOOK_TEST_CONFIG).unwrap();
        let ingress = rocky_server::webhook_ingress::WebhookIngress {
            secret: secret.map(String::from),
            bind_is_loopback: loopback,
            rocky_dir: dir.path().join(".rocky"),
            rate_limiter: rocky_server::webhook_ingress::WebhookRateLimiter::new(rps),
        };
        let state = ServerState::with_auth_and_webhook(
            simple_project_models(),
            false, // models_dir_is_explicit — irrelevant to webhook ingress
            None,
            Some(config_path),
            token,
            Vec::new(),
            None,
            Some(ingress),
            None,
            None,
            rocky_server::state::SettingsSnapshot {
                bind_host: "127.0.0.1".to_string(),
                scheduler: true,
                ..Default::default()
            },
        );
        (state, dir)
    }

    fn sign(secret: &str, body: &[u8]) -> String {
        rocky_core::hooks::webhook::compute_signature_bytes(secret, body)
    }

    fn spool_file_count(dir: &tempfile::TempDir) -> usize {
        rocky_core::schedule::spool::list_pending_files(&dir.path().join(".rocky"))
            .map(|v| v.len())
            .unwrap_or(0)
    }

    #[tokio::test]
    async fn webhook_404_without_scheduler() {
        // `test_state` has `webhook: None` — ingress disabled.
        let base = spawn_router(test_state()).await;
        let resp = reqwest::Client::new()
            .post(format!("{base}/api/v1/hooks/trigger/raw"))
            .body("x")
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 404);
        let body: ErrorEnvelope = resp.json().await.unwrap();
        assert_eq!(body.code, "webhook_disabled");
    }

    #[tokio::test]
    async fn webhook_404_without_secret_on_non_loopback() {
        let (state, _dir) = webhook_state(None, false, 100.0);
        let base = spawn_router(state).await;
        let resp = reqwest::Client::new()
            .post(format!("{base}/api/v1/hooks/trigger/raw"))
            .body("x")
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 404);
        let body: ErrorEnvelope = resp.json().await.unwrap();
        assert_eq!(body.code, "webhook_disabled");
    }

    #[tokio::test]
    async fn webhook_loopback_without_secret_accepts_unsigned() {
        let (state, dir) = webhook_state(None, true, 100.0);
        let base = spawn_router(state).await;
        let resp = reqwest::Client::new()
            .post(format!("{base}/api/v1/hooks/trigger/raw"))
            .body("x")
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 202);
        let body: serde_json::Value = resp.json().await.unwrap();
        assert_eq!(body["demand"], "accepted");
        assert_eq!(spool_file_count(&dir), 1);
    }

    /// **The limit of the read-scoped token, pinned rather than described.**
    ///
    /// The webhook route is Bearer-exempt, so the token's scope has no say over
    /// it — and on `serve --scheduler` bound to loopback with no
    /// `ROCKY_WEBHOOK_SECRET`, the handler accepts an UNSIGNED `POST` (the
    /// documented dev convenience at `webhook_trigger`) and durably spools a
    /// demand the resident reconciler will run.
    ///
    /// So in that one configuration a read-scoped token is not, on its own, a
    /// browser-safety guarantee: same-origin script can spool work without any
    /// token at all. That is pre-existing behaviour, not something the scope
    /// changed — the same request succeeds identically with no token
    /// configured, which the assertion below shows. It is pinned here because
    /// the surrounding prose claims a read-scoped token keeps a browser off the
    /// warehouse, and this is the configuration where that claim needs its
    /// caveat. Setting `ROCKY_WEBHOOK_SECRET` closes it.
    #[tokio::test]
    async fn read_scope_does_not_reach_the_unsigned_loopback_webhook() {
        let (state, dir) =
            webhook_state_with_token(None, true, 100.0, Some(ServeToken::read_only("s3cret")));
        let base = spawn_router(state).await;
        let client = reqwest::Client::new();

        // No Authorization header at all: the route is Bearer-exempt, so the
        // scope check never runs and the unsigned POST is accepted.
        let resp = client
            .post(format!("{base}/api/v1/hooks/trigger/raw"))
            .body("x")
            .send()
            .await
            .unwrap();
        assert_eq!(
            resp.status(),
            202,
            "unsigned loopback webhook stays accepted — the scope does not gate it"
        );
        assert_eq!(spool_file_count(&dir), 1, "and it durably spooled work");

        // Identical with the read-scoped token presented, confirming the token
        // is simply not consulted here — this is not a scope refusal turning
        // into an acceptance.
        let resp = client
            .post(format!("{base}/api/v1/hooks/trigger/raw"))
            .bearer_auth("s3cret")
            .header("X-Rocky-Delivery", "second")
            .body("x")
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 202);
        assert_eq!(spool_file_count(&dir), 2);
    }

    #[tokio::test]
    async fn webhook_valid_hmac_accepts_without_bearer() {
        let (state, dir) = webhook_state(Some("s3cret"), false, 100.0);
        let base = spawn_router(state).await;
        let body = br#"{"event":"sync.done"}"#;
        let resp = reqwest::Client::new()
            .post(format!("{base}/api/v1/hooks/trigger/raw"))
            .header("X-Rocky-Signature", sign("s3cret", body))
            .body(body.to_vec())
            .send()
            .await
            .unwrap();
        assert_eq!(
            resp.status(),
            202,
            "a valid HMAC is accepted with no Bearer token"
        );
        assert_eq!(spool_file_count(&dir), 1);
    }

    #[tokio::test]
    async fn webhook_invalid_and_missing_hmac_are_401_and_write_nothing() {
        let (state, dir) = webhook_state(Some("s3cret"), false, 100.0);
        let base = spawn_router(state).await;
        let client = reqwest::Client::new();

        // Wrong signature.
        let resp = client
            .post(format!("{base}/api/v1/hooks/trigger/raw"))
            .header("X-Rocky-Signature", "deadbeef")
            .body("payload")
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 401);
        let env: ErrorEnvelope = resp.json().await.unwrap();
        assert_eq!(env.code, "invalid_signature");

        // Missing signature header entirely.
        let resp = client
            .post(format!("{base}/api/v1/hooks/trigger/raw"))
            .body("payload")
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 401);

        assert_eq!(
            spool_file_count(&dir),
            0,
            "a rejected webhook spools nothing"
        );
    }

    #[tokio::test]
    async fn webhook_unknown_pipeline_is_404_only_after_auth() {
        let (state, dir) = webhook_state(Some("s3cret"), false, 100.0);
        let base = spawn_router(state).await;
        let body = b"x";
        // A VALID signature but an unknown pipeline → 404 pipeline_not_found.
        let resp = reqwest::Client::new()
            .post(format!("{base}/api/v1/hooks/trigger/ghost"))
            .header("X-Rocky-Signature", sign("s3cret", body))
            .body(body.to_vec())
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 404);
        let env: ErrorEnvelope = resp.json().await.unwrap();
        assert_eq!(env.code, "pipeline_not_found");
        assert_eq!(spool_file_count(&dir), 0);

        // An UNAUTHENTICATED request to the same unknown pipeline gets 401, NOT
        // 404 — so the endpoint is not a pipeline-name enumeration oracle.
        let resp = reqwest::Client::new()
            .post(format!("{base}/api/v1/hooks/trigger/ghost"))
            .header("X-Rocky-Signature", "bad")
            .body(body.to_vec())
            .send()
            .await
            .unwrap();
        assert_eq!(
            resp.status(),
            401,
            "auth is checked before pipeline existence"
        );
    }

    #[tokio::test]
    async fn webhook_same_delivery_id_twice_is_duplicate() {
        let (state, dir) = webhook_state(Some("s3cret"), false, 100.0);
        let base = spawn_router(state).await;
        let body = b"x";
        let client = reqwest::Client::new();
        let send = || {
            client
                .post(format!("{base}/api/v1/hooks/trigger/raw"))
                .header("X-Rocky-Signature", sign("s3cret", body))
                .header("X-Rocky-Delivery", "evt-42")
                .body(body.to_vec())
                .send()
        };
        let first: serde_json::Value = send().await.unwrap().json().await.unwrap();
        assert_eq!(first["demand"], "accepted");
        let second: serde_json::Value = send().await.unwrap().json().await.unwrap();
        assert_eq!(second["demand"], "duplicate");
        assert_eq!(
            spool_file_count(&dir),
            1,
            "a redelivered id is a single file"
        );
    }

    #[tokio::test]
    async fn webhook_over_rate_limit_is_429_with_retry_after_and_no_spool() {
        // Capacity 1: the first request is allowed, the second is limited.
        let (state, dir) = webhook_state(Some("s3cret"), false, 1.0);
        let base = spawn_router(state).await;
        let body = b"x";
        let client = reqwest::Client::new();

        let ok = client
            .post(format!("{base}/api/v1/hooks/trigger/raw"))
            .header("X-Rocky-Signature", sign("s3cret", body))
            .header("X-Rocky-Delivery", "evt-a")
            .body(body.to_vec())
            .send()
            .await
            .unwrap();
        assert_eq!(ok.status(), 202);
        assert_eq!(spool_file_count(&dir), 1);

        let limited = client
            .post(format!("{base}/api/v1/hooks/trigger/raw"))
            .header("X-Rocky-Signature", sign("s3cret", body))
            .header("X-Rocky-Delivery", "evt-b")
            .body(body.to_vec())
            .send()
            .await
            .unwrap();
        assert_eq!(limited.status(), 429);
        assert!(
            limited.headers().contains_key("retry-after"),
            "a 429 must carry Retry-After"
        );
        assert_eq!(
            spool_file_count(&dir),
            1,
            "an over-limit request writes no spool file"
        );
    }

    // --- Operator mode and the UI session (`rocky serve --ui`) ---

    /// A `--ui` server whose token carries `scope`, with optional allowed
    /// origins, and optionally a webhook ingress with `webhook_secret`.
    fn ui_state_scoped(
        scope: rocky_server::auth::TokenScope,
        allowed_origins: &[&str],
        webhook: Option<(&str, &tempfile::TempDir)>,
    ) -> Arc<ServerState> {
        use rocky_server::ui::{InMemoryAssets, UiConfig};
        let mut files = std::collections::BTreeMap::new();
        files.insert(
            "index.html".to_string(),
            b"<!doctype html><div id=root></div>".to_vec(),
        );
        let (config_path, ingress) = match webhook {
            Some((secret, dir)) => {
                let config_path = dir.path().join("rocky.toml");
                std::fs::write(&config_path, WEBHOOK_TEST_CONFIG).unwrap();
                (
                    Some(config_path),
                    Some(rocky_server::webhook_ingress::WebhookIngress {
                        secret: Some(secret.to_string()),
                        bind_is_loopback: true,
                        rocky_dir: dir.path().join(".rocky"),
                        rate_limiter: rocky_server::webhook_ingress::WebhookRateLimiter::new(100.0),
                    }),
                )
            }
            None => (None, None),
        };
        ServerState::with_auth_and_webhook(
            simple_project_models(),
            false,
            None,
            config_path,
            Some(ServeToken {
                secret: "s3cret-operator-token".to_string(),
                scope,
            }),
            allowed_origins.iter().map(ToString::to_string).collect(),
            None,
            ingress,
            Some(UiConfig {
                assets: Arc::new(InMemoryAssets(files)),
            }),
            Some(rocky_server::ui::HostGuard {
                bind_host: "127.0.0.1".to_string(),
                allowed_hosts: Vec::new(),
                tls_terminated: false,
            }),
            rocky_server::state::SettingsSnapshot {
                bind_host: "127.0.0.1".to_string(),
                ..Default::default()
            },
        )
    }

    const OPERATOR_TOKEN: &str = "s3cret-operator-token";

    fn no_redirect_client() -> reqwest::Client {
        reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .unwrap()
    }

    /// Log in with the printed link and return the `name=value` cookie pair.
    async fn login_cookie(client: &reqwest::Client, base: &str) -> String {
        let resp = client
            .get(format!("{base}/login?t={OPERATOR_TOKEN}"))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 303);
        let set_cookie = resp.headers()["set-cookie"].to_str().unwrap().to_string();
        set_cookie.split(';').next().unwrap().to_string()
    }

    /// `GET /login?t=<token>`: `303 /ui/` with an `HttpOnly`,
    /// `SameSite=Strict`, session cookie whose value is not the token. Both
    /// answers carry `no-store` and `no-referrer`.
    #[tokio::test]
    async fn login_link_sets_the_session_cookie_and_redirects_to_the_page() {
        let base = spawn_router(ui_state_scoped(TokenScope::Full, &[], None)).await;
        let client = no_redirect_client();
        let resp = client
            .get(format!("{base}/login?t={OPERATOR_TOKEN}"))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 303);
        assert_eq!(resp.headers()["location"], "/ui/");
        assert_eq!(resp.headers()["cache-control"], "no-store");
        assert_eq!(resp.headers()["referrer-policy"], "no-referrer");
        let cookie = resp.headers()["set-cookie"].to_str().unwrap();
        assert!(cookie.starts_with("rocky_ui_"), "{cookie}");
        for attr in ["HttpOnly", "SameSite=Strict", "Path=/"] {
            assert!(cookie.contains(attr), "{cookie}");
        }
        assert!(
            !cookie.contains("Max-Age") && !cookie.contains("Secure"),
            "{cookie}"
        );
        assert!(
            !cookie.contains(OPERATOR_TOKEN),
            "the cookie is not the token"
        );

        // Behind a TLS proxy the cookie is `Secure`.
        let resp = client
            .get(format!("{base}/login?t={OPERATOR_TOKEN}"))
            .header("x-forwarded-proto", "https")
            .send()
            .await
            .unwrap();
        assert!(
            resp.headers()["set-cookie"]
                .to_str()
                .unwrap()
                .ends_with("; Secure")
        );
    }

    /// A wrong, stale or missing token: `401`, a small page with a token
    /// field, no cookie, and nothing from the request echoed back.
    #[tokio::test]
    async fn a_wrong_login_link_gets_the_page_without_a_cookie_or_an_echo() {
        let base = spawn_router(ui_state_scoped(TokenScope::Full, &[], None)).await;
        let client = no_redirect_client();
        for query in ["?t=stale-token-from-yesterday", "", "?other=1"] {
            let resp = client
                .get(format!("{base}/login{query}"))
                .send()
                .await
                .unwrap();
            assert_eq!(resp.status(), 401, "{query}");
            assert!(resp.headers().get("set-cookie").is_none(), "{query}");
            assert_eq!(resp.headers()["cache-control"], "no-store");
            assert_eq!(resp.headers()["referrer-policy"], "no-referrer");
            let body = resp.text().await.unwrap();
            assert!(body.contains(r#"action="/login""#), "{body}");
            assert!(body.contains("newest"), "{body}");
            assert!(!body.contains("stale-token-from-yesterday"), "{body}");
        }
    }

    /// `POST /login` (the page's token field) needs an Origin that is
    /// present AND allowed, and then answers like the link.
    #[tokio::test]
    async fn post_login_needs_an_allowed_origin() {
        let base = spawn_router(ui_state_scoped(TokenScope::Full, &[], None)).await;
        let client = no_redirect_client();
        let form = format!("t={OPERATOR_TOKEN}");
        let post = |origin: Option<&str>, body: String| {
            let mut req = client
                .post(format!("{base}/login"))
                .header("content-type", "application/x-www-form-urlencoded")
                .body(body);
            if let Some(origin) = origin {
                req = req.header("origin", origin);
            }
            req.send()
        };
        let resp = post(None, form.clone()).await.unwrap();
        assert_eq!(resp.status(), 403, "a missing Origin is refused");
        assert!(resp.headers().get("set-cookie").is_none());
        let resp = post(Some("https://evil.example"), form.clone())
            .await
            .unwrap();
        assert_eq!(resp.status(), 403, "a foreign Origin is refused");
        assert!(resp.headers().get("set-cookie").is_none());

        let resp = post(Some(&base), form).await.unwrap();
        assert_eq!(resp.status(), 303);
        assert!(
            resp.headers()["set-cookie"]
                .to_str()
                .unwrap()
                .starts_with("rocky_ui_")
        );
        let resp = post(Some(&base), "t=wrong".to_string()).await.unwrap();
        assert_eq!(resp.status(), 401);
        assert!(resp.headers().get("set-cookie").is_none());
    }

    /// The cookie authenticates reads. A write with it needs BOTH an allowed
    /// Origin and `X-Rocky-UI: 1`; then the token's scope decides, exactly as
    /// for a Bearer request. A Bearer write keeps today's rules.
    #[tokio::test]
    async fn cookie_session_reads_and_its_writes_need_origin_and_the_ui_header() {
        for (scope, write_status) in [(TokenScope::Full, 200), (TokenScope::ReadOnly, 403)] {
            let base = spawn_router(ui_state_scoped(scope, &[], None)).await;
            let client = no_redirect_client();
            let cookie = login_cookie(&client, &base).await;

            let resp = client
                .get(format!("{base}/api/v1/meta"))
                .header("cookie", &cookie)
                .send()
                .await
                .unwrap();
            assert_eq!(resp.status(), 200, "{scope:?}: a cookie GET works");

            let write = |origin: Option<&str>, marker: bool| {
                let mut req = client
                    .post(format!("{base}/api/v1/compile"))
                    .header("cookie", &cookie);
                if let Some(origin) = origin {
                    req = req.header("origin", origin);
                }
                if marker {
                    req = req.header("x-rocky-ui", "1");
                }
                req.send()
            };
            let resp = write(Some(&base), false).await.unwrap();
            assert_eq!(resp.status(), 403, "{scope:?}: no X-Rocky-UI");
            let body: ErrorEnvelope = resp.json().await.unwrap();
            assert_eq!(body.code, "ui_write_not_from_ui");
            let resp = write(None, true).await.unwrap();
            assert_eq!(resp.status(), 403, "{scope:?}: no Origin");
            let body: ErrorEnvelope = resp.json().await.unwrap();
            assert_eq!(body.code, "ui_write_not_from_ui");
            let resp = write(Some("https://evil.example"), true).await.unwrap();
            assert_eq!(resp.status(), 403, "{scope:?}: a foreign Origin");
            // Another local page: it passes the `--ui` Origin guard (any port
            // on a loopback host) and its browser sends the cookie (cookies do
            // not separate ports), but it is not this server's origin.
            let resp = write(Some("http://127.0.0.1:1"), true).await.unwrap();
            assert_eq!(resp.status(), 403, "{scope:?}: another local port");
            let body: ErrorEnvelope = resp.json().await.unwrap();
            assert_eq!(body.code, "ui_write_not_from_ui");

            let resp = write(Some(&base), true).await.unwrap();
            assert_eq!(resp.status(), write_status, "{scope:?}: both present");
            if scope == TokenScope::ReadOnly {
                let body: ErrorEnvelope = resp.json().await.unwrap();
                assert_eq!(body.code, "forbidden_read_only_token");
            }

            // Bearer: unchanged. No Origin and no marker needed.
            let resp = client
                .post(format!("{base}/api/v1/compile"))
                .bearer_auth(OPERATOR_TOKEN)
                .send()
                .await
                .unwrap();
            assert_eq!(resp.status(), write_status, "{scope:?}: Bearer write");
        }
    }

    /// A cookie that is not this process's: the raw token, garbage, or one
    /// minted by another server (another key) is `401`. So is a wrong Bearer
    /// beside a good cookie: one request never mixes credentials.
    #[tokio::test]
    async fn a_foreign_cookie_or_a_wrong_bearer_beside_one_is_unauthorized() {
        let other = spawn_router(ui_state_scoped(TokenScope::Full, &[], None)).await;
        let base = spawn_router(ui_state_scoped(TokenScope::Full, &[], None)).await;
        let client = no_redirect_client();
        let foreign = login_cookie(&client, &other).await;
        let good = login_cookie(&client, &base).await;
        let (name, _) = good.split_once('=').unwrap();
        let (foreign_name, foreign_value) = foreign.split_once('=').unwrap();
        assert_ne!(
            name, foreign_name,
            "two servers on one host use two cookie names"
        );
        // Both sessions can live in one browser: each server reads its own.
        let both = format!("{foreign}; {good}");
        let resp = client
            .get(format!("{base}/api/v1/meta"))
            .header("cookie", &both)
            .send()
            .await
            .unwrap();
        assert_eq!(
            resp.status(),
            200,
            "the other server's cookie does not get in the way"
        );
        for cookie in [
            foreign.as_str(),
            &format!("{name}={foreign_value}"),
            &format!("{name}={OPERATOR_TOKEN}"),
            &format!("{name}="),
        ] {
            let resp = client
                .get(format!("{base}/api/v1/meta"))
                .header("cookie", cookie)
                .send()
                .await
                .unwrap();
            assert_eq!(resp.status(), 401, "{cookie}");
        }
        let resp = client
            .get(format!("{base}/api/v1/meta"))
            .header("cookie", &good)
            .bearer_auth("wrong")
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 401);
    }

    /// Another page on this machine (a different localhost port) passes the
    /// Origin guard, but holds no credential: `401`. A foreign site WITH the
    /// token is still refused by the Origin guard: `403`.
    #[tokio::test]
    async fn a_local_page_without_the_token_is_401_and_a_foreign_origin_with_it_is_403() {
        let base = spawn_router(ui_state_scoped(TokenScope::Full, &[], None)).await;
        let client = no_redirect_client();
        let resp = client
            .post(format!("{base}/api/v1/compile"))
            .header("origin", "http://localhost:9999")
            .header("x-rocky-ui", "1")
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 401);
        let resp = client
            .post(format!("{base}/api/v1/compile"))
            .header("origin", "https://evil.example")
            .bearer_auth(OPERATOR_TOKEN)
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 403);
        let body: ErrorEnvelope = resp.json().await.unwrap();
        assert_eq!(body.code, "origin_not_allowed");
    }

    /// The webhook route is the one write route outside the token. Under a
    /// writable `--ui` it still answers only to its HMAC: neither the
    /// full-scope Bearer token nor the UI cookie gets an unsigned POST in.
    #[tokio::test]
    async fn the_webhook_still_needs_its_hmac_under_a_writable_ui() {
        let dir = tempfile::tempdir().unwrap();
        // A per-run secret: the temp dir's random name.
        let hook_secret = dir
            .path()
            .file_name()
            .expect("a temp dir has a name")
            .to_string_lossy()
            .into_owned();
        let state = ui_state_scoped(TokenScope::Full, &[], Some((&hook_secret, &dir)));
        let base = spawn_router(state).await;
        let client = no_redirect_client();
        let cookie = login_cookie(&client, &base).await;
        let url = format!("{base}/api/v1/hooks/trigger/raw");
        for req in [
            client.post(&url).bearer_auth(OPERATOR_TOKEN),
            client
                .post(&url)
                .header("cookie", &cookie)
                .header("origin", &base)
                .header("x-rocky-ui", "1"),
            client.post(&url),
        ] {
            let resp = req.body("{}").send().await.unwrap();
            assert_eq!(resp.status(), 401, "an unsigned webhook POST is refused");
        }
        let spooled = rocky_core::schedule::spool::list_pending_files(&dir.path().join(".rocky"))
            .map(|v| v.len())
            .unwrap_or(0);
        assert_eq!(spooled, 0, "nothing unsigned reached the spool");
        let body = b"{}";
        let resp = client
            .post(&url)
            .header(WEBHOOK_SIGNATURE_HEADER, sign(&hook_secret, body))
            .body(body.to_vec())
            .send()
            .await
            .unwrap();
        assert!(
            resp.status().is_success(),
            "a signed POST still works: {}",
            resp.status()
        );
    }

    /// The token reaches no log line: not the login link's query, not the
    /// form body, not a refusal. Every event this process emits at TRACE
    /// while serving the login paths is captured and searched.
    #[tokio::test]
    async fn the_token_never_reaches_a_log_line() {
        use std::io::Write as _;
        #[derive(Clone, Default)]
        struct Captured(Arc<std::sync::Mutex<Vec<u8>>>);
        impl std::io::Write for Captured {
            fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
                self.0.lock().unwrap().extend_from_slice(buf);
                Ok(buf.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        let captured = Captured::default();
        let writer = captured.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_max_level(tracing::Level::TRACE)
            .with_writer(move || writer.clone())
            .with_ansi(false)
            .finish();
        // Current-thread runtime: every task the server spawns runs on this
        // thread, under this subscriber.
        let _guard = tracing::subscriber::set_default(subscriber);
        tracing::info!("capture is live");

        let base = spawn_router(ui_state_scoped(TokenScope::Full, &[], None)).await;
        let client = no_redirect_client();
        let _ = client
            .get(format!("{base}/login?t={OPERATOR_TOKEN}"))
            .send()
            .await
            .unwrap();
        let _ = client
            .get(format!("{base}/login?t={OPERATOR_TOKEN}-stale"))
            .send()
            .await
            .unwrap();
        let _ = client
            .post(format!("{base}/login"))
            .header("origin", &base)
            .header("content-type", "application/x-www-form-urlencoded")
            .body(format!("t={OPERATOR_TOKEN}"))
            .send()
            .await
            .unwrap();
        let _ = client
            .get(format!("{base}/api/v1/meta"))
            .bearer_auth(OPERATOR_TOKEN)
            .send()
            .await
            .unwrap();
        let mut sink = captured.clone();
        sink.flush().unwrap();
        let logs = String::from_utf8(captured.0.lock().unwrap().clone()).unwrap();
        assert!(
            logs.contains("capture is live"),
            "the capture works: {logs}"
        );
        assert!(
            !logs.contains(OPERATOR_TOKEN),
            "the token was logged:\n{logs}"
        );
    }

    /// `GET /api/v1/meta` says what the token may do, and never the token.
    #[tokio::test]
    async fn meta_reports_the_token_scope_and_never_the_secret() {
        for (state, expected) in [
            (
                test_state_with_scoped_token(ServeToken::full("s3cret")),
                serde_json::json!("full"),
            ),
            (
                test_state_with_scoped_token(ServeToken::read_only("s3cret")),
                serde_json::json!("read_only"),
            ),
            (test_state(), serde_json::Value::Null),
        ] {
            let base = spawn_router(state).await;
            let resp = reqwest::Client::new()
                .get(format!("{base}/api/v1/meta"))
                .bearer_auth("s3cret")
                .send()
                .await
                .unwrap();
            assert_eq!(resp.status(), 200);
            let text = resp.text().await.unwrap();
            assert!(!text.contains("s3cret"), "{text}");
            let body: serde_json::Value = serde_json::from_str(&text).unwrap();
            assert_eq!(body["token_scope"], expected, "{text}");
        }
    }

    /// `apply` and `approve` refuse a `plan_id` that is not 64 lowercase hex
    /// characters, with `400 invalid_plan_id`, BEFORE the permit: a held
    /// permit would otherwise answer 409.
    #[cfg(unix)]
    #[tokio::test]
    async fn apply_and_approve_refuse_a_malformed_plan_id_before_the_permit() {
        let server = named_server().await;
        let base = &server.base;
        let _held = server
            .state
            .mutation_permit
            .try_acquire("job_incumbent")
            .unwrap();
        let client = reqwest::Client::new();
        let upper = "A".repeat(64);
        let short = "a".repeat(63);
        let long = "a".repeat(65);
        for route in ["apply", "approve"] {
            for body in [
                serde_json::json!({}),
                serde_json::json!({ "plan_id": "abc" }),
                serde_json::json!({ "plan_id": upper }),
                serde_json::json!({ "plan_id": short }),
                serde_json::json!({ "plan_id": long }),
                serde_json::json!({ "plan_id": "--approve" }),
            ] {
                let resp = client
                    .post(format!("{base}/api/v1/jobs/{route}"))
                    .bearer_auth(named_secret('a'))
                    .json(&body)
                    .send()
                    .await
                    .unwrap();
                assert_eq!(resp.status(), 400, "{route} {body}");
                let envelope: ErrorEnvelope = resp.json().await.unwrap();
                assert_eq!(envelope.code, "invalid_plan_id", "{route} {body}");
            }
        }
    }

    /// The approve job's argv: `review <plan_id> --approve`, with the same
    /// global `--config` / `--state-path` every job gets.
    #[test]
    fn approve_job_runs_review_approve_with_the_job_argv() {
        let plan_id = "b".repeat(64);
        let request = JobRequest {
            plan_id: Some(plan_id.clone()),
            ..JobRequest::default()
        };
        let args: Vec<String> = job_subprocess_args(
            JobKind::Approve,
            Some(std::path::Path::new("rocky.toml")),
            &JobProjectDirs::default(),
            std::path::Path::new("state.redb"),
            &request,
        )
        .into_iter()
        .map(|a| a.into_string().unwrap())
        .collect();
        assert_eq!(
            args,
            vec![
                "--output",
                "json",
                "--config",
                "rocky.toml",
                "--state-path",
                "state.redb",
                "review",
                plan_id.as_str(),
                "--approve",
            ]
        );
    }

    /// Every job child the HTTP API starts carries
    /// `ROCKY_SESSION_SOURCE=http_api`, over whatever the server inherited.
    #[cfg(unix)]
    #[tokio::test]
    async fn job_children_carry_the_http_api_session_source() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().expect("tempdir");
        let probe = dir.path().join("probe.sh");
        std::fs::write(&probe, "#!/bin/sh\nprintf '%s' \"$ROCKY_SESSION_SOURCE\"\n")
            .expect("write probe");
        std::fs::set_permissions(&probe, std::fs::Permissions::from_mode(0o700))
            .expect("chmod probe");
        for kind in [
            JobKind::Run,
            JobKind::Plan,
            JobKind::Apply,
            JobKind::Approve,
        ] {
            let built = job_subprocess_command(
                probe.clone(),
                kind,
                None,
                &JobProjectDirs::default(),
                &dir.path().join("state.redb"),
                &JobRequest::default(),
                None,
            );
            let envs: Vec<_> = built
                .as_std()
                .get_envs()
                .filter(|(k, _)| *k == "ROCKY_SESSION_SOURCE")
                .map(|(_, v)| v.map(std::ffi::OsStr::to_os_string))
                .collect();
            assert_eq!(
                envs,
                vec![Some(std::ffi::OsString::from("http_api"))],
                "{kind:?}"
            );
            let output = job_subprocess_command(
                probe.clone(),
                kind,
                None,
                &JobProjectDirs::default(),
                &dir.path().join("state.redb"),
                &JobRequest::default(),
                None,
            )
            .output()
            .await
            .expect("run probe");
            assert_eq!(
                String::from_utf8_lossy(&output.stdout),
                "http_api",
                "{kind:?}"
            );
        }
    }

    /// No HTTP job child inherits the server's `ROCKY_PRINCIPAL_ID`, whatever
    /// its kind. `ROCKY_PRINCIPAL` is the class policy evaluates: only the
    /// approve child drops it, and every other kind leaves it alone.
    #[test]
    fn no_job_child_inherits_the_server_principal_id() {
        // The exhaustive match makes a new kind fail to compile here until it
        // is added to the walk.
        let kinds = std::iter::successors(Some(JobKind::Run), |kind| match kind {
            JobKind::Run => Some(JobKind::Plan),
            JobKind::Plan => Some(JobKind::Apply),
            JobKind::Apply => Some(JobKind::Approve),
            JobKind::Approve => Some(JobKind::Test),
            JobKind::Test => Some(JobKind::Ci),
            JobKind::Ci => Some(JobKind::Freeze),
            JobKind::Freeze => Some(JobKind::Unfreeze),
            JobKind::Unfreeze => Some(JobKind::Preview),
            JobKind::Preview => Some(JobKind::Promote),
            JobKind::Promote => Some(JobKind::ProductApprove),
            JobKind::ProductApprove => Some(JobKind::Compact),
            JobKind::Compact => Some(JobKind::Diff),
            JobKind::Diff => Some(JobKind::LineageDiff),
            JobKind::LineageDiff => None,
        });
        for kind in kinds {
            let command = job_subprocess_command(
                PathBuf::from("rocky"),
                kind,
                None,
                &JobProjectDirs::default(),
                std::path::Path::new("state.redb"),
                &JobRequest::default(),
                None,
            );
            let env_of = |name: &str| {
                command
                    .as_std()
                    .get_envs()
                    .find(|(key, _)| *key == name)
                    .map(|(_, value)| value.map(std::ffi::OsStr::to_os_string))
            };
            // `Some(None)` is an explicit removal; `None` is "inherited".
            assert_eq!(env_of("ROCKY_PRINCIPAL_ID"), Some(None), "{kind:?}");
            let class = (kind == JobKind::Approve).then_some(None);
            assert_eq!(env_of("ROCKY_PRINCIPAL"), class, "{kind:?}");
        }
    }

    /// A job child runs in the project root (the bound config's directory),
    /// where the review GET routes read plans and markers, with absolute
    /// `--config` and `--state-path`, whatever the server's own cwd is.
    #[test]
    fn job_children_run_in_the_project_root_with_absolute_paths() {
        let dir = tempfile::tempdir().unwrap();
        let config = dir.path().join("proj").join("rocky.toml");
        let request = JobRequest {
            plan_id: Some("e".repeat(64)),
            ..JobRequest::default()
        };
        let command = job_subprocess_command(
            PathBuf::from("rocky"),
            JobKind::Approve,
            Some(&config),
            &JobProjectDirs::default(),
            std::path::Path::new("relative-state.redb"),
            &request,
            None,
        );
        let std = command.as_std();
        assert_eq!(
            std.get_current_dir(),
            Some(dir.path().join("proj").as_path())
        );
        let args: Vec<PathBuf> = std.get_args().map(PathBuf::from).collect();
        let cwd = std::env::current_dir().unwrap();
        assert!(args.contains(&config), "{args:?}");
        assert!(args.contains(&cwd.join("relative-state.redb")), "{args:?}");

        // A relative config is resolved against the server's cwd first.
        let command = job_subprocess_command(
            PathBuf::from("rocky"),
            JobKind::Run,
            Some(std::path::Path::new("sub/rocky.toml")),
            &JobProjectDirs::default(),
            std::path::Path::new("state.redb"),
            &JobRequest::default(),
            None,
        );
        assert_eq!(
            command.as_std().get_current_dir(),
            Some(cwd.join("sub").as_path())
        );

        // No config bound: the child keeps the server's cwd.
        let command = job_subprocess_command(
            PathBuf::from("rocky"),
            JobKind::Run,
            None,
            &JobProjectDirs::default(),
            std::path::Path::new("state.redb"),
            &JobRequest::default(),
            None,
        );
        assert_eq!(command.as_std().get_current_dir(), None);
    }

    /// A `--ui` server on a token file in a private directory of its own.
    #[cfg(unix)]
    struct NamedServer {
        _dir: tempfile::TempDir,
        file: std::path::PathBuf,
        state: Arc<ServerState>,
        base: String,
    }

    #[cfg(unix)]
    fn named_secret(fill: char) -> String {
        format!("rocky_{}", fill.to_string().repeat(64))
    }

    #[cfg(unix)]
    fn named_entry(name: &str, class: &str, scope: &str, secret: &str) -> String {
        use sha2::Digest as _;
        let digest: String = sha2::Sha256::digest(secret.as_bytes())
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect();
        format!(
            "[[token]]\ntoken_id = \"{name}-1\"\nname = \"{name}\"\nclass = \"{class}\"\n\
             scope = \"{scope}\"\ndigest = \"sha256:{digest}\"\nexpires = \"never\"\n\
             revoked = false\n"
        )
    }

    /// alice: human, full (`a…`). viewer: human, read-only (`b…`). bot: agent,
    /// full (`c…`).
    #[cfg(unix)]
    async fn named_server() -> NamedServer {
        named_server_behind(rocky_server::ui::HostGuard {
            bind_host: "127.0.0.1".to_string(),
            allowed_hosts: Vec::new(),
            tls_terminated: false,
        })
        .await
    }

    #[cfg(unix)]
    async fn named_server_behind(guard: rocky_server::ui::HostGuard) -> NamedServer {
        use std::os::unix::fs::PermissionsExt as _;
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("tokens.toml");
        std::fs::write(
            &file,
            named_entry("alice", "human", "full", &named_secret('a'))
                + &named_entry("viewer", "human", "read-only", &named_secret('b'))
                + &named_entry("bot", "agent", "full", &named_secret('c')),
        )
        .unwrap();
        std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o600)).unwrap();
        let mut files = std::collections::BTreeMap::new();
        files.insert("index.html".to_string(), b"<!doctype html>".to_vec());
        let state = ServerState::with_auth_and_webhook(
            simple_project_models(),
            false,
            None,
            None,
            ServeAuth::Named(rocky_server::token_file::TokenFile::new(
                file.clone(),
                vec![simple_project_models()],
                true,
            )),
            Vec::new(),
            Some(dir.path().join("state.redb")),
            None,
            Some(rocky_server::ui::UiConfig {
                assets: Arc::new(rocky_server::ui::InMemoryAssets(files)),
            }),
            Some(guard),
            rocky_server::state::SettingsSnapshot::default(),
        );
        let base = spawn_router(state.clone()).await;
        NamedServer {
            _dir: dir,
            file,
            state,
            base,
        }
    }

    /// Sign in through the form; the cookie pair, or the refusal's status.
    #[cfg(unix)]
    async fn named_sign_in(server: &NamedServer, secret: &str) -> Result<String, StatusCode> {
        let resp = no_redirect_client()
            .post(format!("{}/login", server.base))
            .header("Origin", &server.base)
            .body(format!("t={secret}"))
            .send()
            .await
            .unwrap();
        match resp.headers().get("set-cookie") {
            Some(cookie) => {
                assert_eq!(resp.status(), 303);
                let cookie = cookie.to_str().unwrap();
                assert!(!cookie.contains(secret), "the cookie is not the secret");
                Ok(cookie.split(';').next().unwrap().to_string())
            }
            None => Err(resp.status()),
        }
    }

    /// With a token file, a request is the person whose token it carries, on
    /// loopback too, and what it may do is that entry's scope.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_named_token_gives_its_own_name_and_scope() {
        let server = named_server().await;
        let client = reqwest::Client::new();
        let get = |path: &str, secret: Option<String>| {
            let request = client.get(format!("{}{path}", server.base));
            match secret {
                Some(secret) => request.bearer_auth(secret),
                None => request,
            }
            .send()
        };
        for secret in [None, Some(named_secret('d')), Some("s3cret".to_string())] {
            let resp = get("/api/v1/models", secret).await.unwrap();
            assert_eq!(resp.status(), 401);
        }
        for (fill, name, meta_scope, scope) in [
            ('a', "alice", "full", "full"),
            ('b', "viewer", "read_only", "read-only"),
        ] {
            let meta: serde_json::Value = get("/api/v1/meta", Some(named_secret(fill)))
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            assert_eq!(meta["token_scope"], meta_scope);
            let settings = get("/api/v1/settings", Some(named_secret(fill)))
                .await
                .unwrap()
                .text()
                .await
                .unwrap();
            assert!(!settings.contains("sha256") && !settings.contains("rocky_"));
            let settings: serde_json::Value = serde_json::from_str(&settings).unwrap();
            assert_eq!(settings["token"]["name"], name);
            assert_eq!(settings["token"]["scope"], scope);
        }
        let resp = client
            .post(format!("{}/api/v1/jobs/plan", server.base))
            .bearer_auth(named_secret('b'))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 403, "a read-only token cannot submit a job");
    }

    /// A job record names the person who submitted it, by bearer and by
    /// cookie, and an `agent` token may submit but not approve.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_job_names_its_submitter_and_an_agent_token_cannot_approve() {
        let server = named_server().await;
        let client = no_redirect_client();
        let post = |kind: &str, body: String| {
            client
                .post(format!("{}/api/v1/jobs/{kind}", server.base))
                .body(body)
        };
        let job = |resp: reqwest::Response| async {
            assert_eq!(resp.status(), 202);
            let body: serde_json::Value = resp.json().await.unwrap();
            let id = body["job_id"].as_str().unwrap().to_string();
            let status: serde_json::Value = client
                .get(format!("{}/api/v1/jobs/{id}", server.base))
                .bearer_auth(named_secret('b'))
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            status
        };

        let sent = post("plan", "{}".into()).bearer_auth(named_secret('a'));
        let status = job(sent.send().await.unwrap()).await;
        assert_eq!(status["actor"]["name"], "alice", "{status}");
        assert_eq!(status["actor"]["token_id"], "alice-1", "{status}");

        let cookie = named_sign_in(&server, &named_secret('c')).await.unwrap();
        let sent = post("plan", "{}".into())
            .header("Cookie", &cookie)
            .header("Origin", &server.base)
            .header("X-Rocky-UI", "1");
        let status = job(sent.send().await.unwrap()).await;
        assert_eq!(status["actor"]["name"], "bot", "{status}");

        let plan = format!(r#"{{"plan_id":"{}"}}"#, "0".repeat(64));
        let product = r#"{"product":"p","expect_spec_digest":"d"}"#.to_string();
        for (kind, body) in [("approve", plan), ("product_approve", product)] {
            let resp = post(kind, body.clone())
                .bearer_auth(named_secret('c'))
                .send()
                .await
                .unwrap();
            assert_eq!(resp.status(), 403, "{kind}");
            let envelope: ErrorEnvelope = resp.json().await.unwrap();
            assert_eq!(envelope.code, "agent_token_cannot_approve", "{kind}");
            let resp = post(kind, body)
                .bearer_auth(named_secret('a'))
                .send()
                .await
                .unwrap();
            let status = resp.status();
            assert_ne!(status, 403, "{kind}: a human token passes the class check");
            assert_ne!(status, 401, "{kind}");
        }
    }

    /// **A person writes through a TLS proxy.** The requests are what a proxy
    /// sends: its own name as `Host`, the page's `https` origin, and no
    /// `X-Forwarded-Proto`. The session is `Secure`, its write names the
    /// person, and a page that came over plain http gets neither.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_named_person_writes_through_a_tls_proxy() {
        let server = named_server_behind(rocky_server::ui::HostGuard {
            bind_host: "0.0.0.0".to_string(),
            allowed_hosts: vec!["rocky.example.test".to_string()],
            tls_terminated: true,
        })
        .await;
        let client = no_redirect_client();
        let post = |path: &str, host: &str, scheme: &str| {
            client
                .post(format!("{}{path}", server.base))
                .header("Host", host)
                .header("Origin", format!("{scheme}://{host}"))
        };
        let sign_in = |scheme: &str| {
            post("/login", "rocky.example.test", scheme)
                .body(format!("t={}", named_secret('a')))
                .send()
        };

        assert_eq!(sign_in("http").await.unwrap().status(), 403);
        let resp = sign_in("https").await.unwrap();
        assert_eq!(resp.status(), 303);
        let set = resp.headers()["set-cookie"].to_str().unwrap().to_string();
        assert!(set.ends_with("; Secure"), "{set}");
        let cookie = set.split(';').next().unwrap().to_string();

        let write = |host: &str, scheme: &str| {
            post("/api/v1/jobs/plan", host, scheme)
                .header("Cookie", &cookie)
                .header("X-Rocky-UI", "1")
                .body("{}")
                .send()
        };
        let resp = write("rocky.example.test", "http").await.unwrap();
        assert_eq!(resp.status(), 403);
        let envelope: ErrorEnvelope = resp.json().await.unwrap();
        assert_eq!(envelope.code, "ui_write_not_from_ui");
        assert_eq!(
            write("other.example.test", "https").await.unwrap().status(),
            421
        );

        let resp = write("rocky.example.test", "https").await.unwrap();
        assert_eq!(resp.status(), 202);
        let body: serde_json::Value = resp.json().await.unwrap();
        let status: serde_json::Value = client
            .get(format!(
                "{}/api/v1/jobs/{}",
                server.base,
                body["job_id"].as_str().unwrap()
            ))
            .header("Host", "rocky.example.test")
            .header("Cookie", &cookie)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(status["actor"]["name"], "alice", "{status}");
    }

    /// A server that cannot say who is calling refuses both approve routes,
    /// on loopback too, and before it reads the body. `can_approve` in `/meta`
    /// says the same thing in advance. Every other job stays open.
    #[cfg(unix)]
    #[tokio::test]
    async fn an_approval_needs_a_persons_named_token() {
        let can_approve = |base: String, secret: Option<String>| async move {
            let mut request = reqwest::Client::new().get(format!("{base}/api/v1/meta"));
            if let Some(secret) = secret {
                request = request.bearer_auth(secret);
            }
            let meta: serde_json::Value = request.send().await.unwrap().json().await.unwrap();
            meta["can_approve"].as_bool().unwrap()
        };
        let open = test_state();
        let shared = ui_state_scoped(TokenScope::Full, &[], None);
        for (state, secret) in [(open, None), (shared, Some(OPERATOR_TOKEN.to_string()))] {
            // Held, so the control below answers without spawning a job.
            let _held = state.mutation_permit.try_acquire("job_incumbent").unwrap();
            let base = spawn_router(state.clone()).await;
            for (kind, status, code) in [
                ("approve", 403, "approval_needs_named_token"),
                ("product_approve", 403, "approval_needs_named_token"),
                ("freeze", 409, "mutation_in_progress"),
            ] {
                let mut request = reqwest::Client::new()
                    .post(format!("{base}/api/v1/jobs/{kind}"))
                    .body("{}");
                if let Some(secret) = &secret {
                    request = request.bearer_auth(secret);
                }
                let resp = request.send().await.unwrap();
                assert_eq!(resp.status(), status, "{kind}");
                let envelope: ErrorEnvelope = resp.json().await.unwrap();
                assert_eq!(envelope.code, code, "{kind}");
            }
            assert!(!can_approve(base, secret).await);
        }

        let server = named_server().await;
        for (fill, expected) in [('a', true), ('b', false), ('c', false)] {
            let got = can_approve(server.base.clone(), Some(named_secret(fill))).await;
            assert_eq!(got, expected, "{fill}");
        }
    }

    /// A cookie write still needs this server's origin, and an edit of the
    /// file ends a session at the next request.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_named_session_needs_the_ui_origin_and_ends_with_its_entry() {
        let server = named_server().await;
        let client = no_redirect_client();
        let cookie = named_sign_in(&server, &named_secret('a')).await.unwrap();
        let read = || {
            client
                .get(format!("{}/api/v1/models", server.base))
                .header("Cookie", &cookie)
                .send()
        };
        assert_ne!(read().await.unwrap().status(), 401);
        let resp = client
            .post(format!("{}/api/v1/jobs/plan", server.base))
            .header("Cookie", &cookie)
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 403);
        let envelope: ErrorEnvelope = resp.json().await.unwrap();
        assert_eq!(envelope.code, "ui_write_not_from_ui");

        let text = std::fs::read_to_string(&server.file).unwrap();
        let revoked = text.replacen("revoked = false", "revoked = true", 1);
        std::fs::write(&server.file, revoked).unwrap();
        assert_eq!(read().await.unwrap().status(), 401);
        assert_eq!(
            named_sign_in(&server, &named_secret('a')).await,
            Err(StatusCode::UNAUTHORIZED)
        );
        assert!(named_sign_in(&server, &named_secret('b')).await.is_ok());
    }

    /// A personal secret is taken from the form only, never from a link.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_login_link_never_signs_in_with_a_named_token() {
        let server = named_server().await;
        let client = no_redirect_client();
        // In process, so the secret in the query never crosses a socket.
        let resp = router(server.state.clone())
            .oneshot(
                axum::http::Request::builder()
                    .uri(format!("/login?t={}", named_secret('a')))
                    .header("host", "127.0.0.1")
                    .body(axum::body::Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), 401);
        assert!(resp.headers().get("set-cookie").is_none());
        let page = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let page = String::from_utf8(page.to_vec()).unwrap();
        assert!(!page.contains(&named_secret('a')), "{page}");

        let resp = client
            .get(format!("{}/login", server.base))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 200, "the printed address is the form");
        assert!(resp.text().await.unwrap().contains("<form"));
    }

    /// The first named person whose cancel was delivered is on the job, while
    /// it still runs.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_cancel_names_the_person_who_sent_it() {
        let server = named_server().await;
        let (_guard, mut rx) = server.state.job_cancels.register("job_live");
        cache_job(&server.state, persisted_job("job_live", "running")).await;
        let recorder = server.state.job_cancels.recorder("job_live");
        tokio::spawn(async move {
            while let Some(CancelMessage { signal, by, reply }) = rx.recv().await {
                recorder.record(signal, by);
                let _ = reply.send(true);
            }
        });
        let client = reqwest::Client::new();
        for fill in ['c', 'a'] {
            let resp = client
                .post(format!("{}/api/v1/jobs/job_live/cancel", server.base))
                .bearer_auth(named_secret(fill))
                .send()
                .await
                .unwrap();
            assert_eq!(resp.status(), 202);
        }
        let job: serde_json::Value = client
            .get(format!("{}/api/v1/jobs/job_live", server.base))
            .bearer_auth(named_secret('b'))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(job["cancelled_by"]["name"], "bot", "{job}");
    }

    /// The holder of a named token travels on stdin only. The command line has
    /// the flag that says so and not the name, and neither does a variable, so
    /// a process the job starts inherits neither.
    #[test]
    fn the_caller_travels_on_stdin_and_nowhere_else() {
        use std::io::Read as _;
        let caller = Caller {
            name: rocky_core::config::PrincipalId::parse_asserted("alice").unwrap(),
            token_id: "alice-1".to_string(),
            class: PolicyPrincipal::Human,
            scope: rocky_server::auth::TokenScope::Full,
        };
        let command = |caller| {
            job_subprocess_command(
                PathBuf::from("rocky"),
                JobKind::Approve,
                None,
                &JobProjectDirs::default(),
                std::path::Path::new("state.redb"),
                &JobRequest::default(),
                caller,
            )
        };
        let flag = rocky_core::serve_caller::CALLER_FROM_STDIN_FLAG;
        let named = command(Some(&caller));
        assert_eq!(named.as_std().get_args().next(), Some(flag.as_ref()));
        assert!(!format!("{:?}", named.as_std()).contains("alice"));
        assert!(!command(None).as_std().get_args().any(|arg| arg == flag));

        // What a child would read: the one line, then the end.
        let mut child = std::process::Command::new("cat")
            .stdin(job_stdin(Some(&caller)).unwrap())
            .stdout(std::process::Stdio::piped())
            .spawn()
            .unwrap();
        let mut line = String::new();
        child
            .stdout
            .take()
            .unwrap()
            .read_to_string(&mut line)
            .unwrap();
        child.wait().unwrap();
        assert_eq!(line, "{\"name\":\"alice\",\"token_id\":\"alice-1\"}\n");
    }

    /// A job child's class is the stricter of the token's and the server's:
    /// an `agent` token sets it, and a `human` one leaves the server's alone.
    #[test]
    fn an_agent_token_makes_its_job_an_agents() {
        let caller = |class| Caller {
            name: rocky_core::config::PrincipalId::parse_asserted("alice").unwrap(),
            token_id: "alice-1".to_string(),
            class,
            scope: rocky_server::auth::TokenScope::Full,
        };
        let class_of = |kind, class| {
            let command = job_subprocess_command(
                PathBuf::from("rocky"),
                kind,
                None,
                &JobProjectDirs::default(),
                std::path::Path::new("state.redb"),
                &JobRequest::default(),
                Some(&caller(class)),
            );
            command
                .as_std()
                .get_envs()
                .find(|(key, _)| *key == "ROCKY_PRINCIPAL")
                .map(|(_, value)| value.map(std::ffi::OsStr::to_os_string))
        };
        for kind in [
            JobKind::Run,
            JobKind::Apply,
            JobKind::Freeze,
            JobKind::Promote,
        ] {
            assert_eq!(
                class_of(kind, PolicyPrincipal::Agent),
                Some(Some("agent".into())),
                "{kind:?}"
            );
            // `None` is "inherited from the server".
            assert_eq!(class_of(kind, PolicyPrincipal::Human), None, "{kind:?}");
        }
    }

    // --- Cancel (`POST /api/v1/jobs/{id}/cancel`) ---

    /// The cancel route sits behind the same write gate as every job route:
    /// no credential is 401, a read-only token 403, a foreign `Host` 421, a
    /// UI cookie without `X-Rocky-UI` (or without this server's Origin) 403.
    /// A request that passes the gate reaches the handler: an unknown id is
    /// a 404 there, not an auth error.
    #[tokio::test]
    async fn cancel_route_is_behind_the_write_gate() {
        let url = |base: &str| format!("{base}/api/v1/jobs/job_unknown/cancel");
        let client = no_redirect_client();

        let full = spawn_router(ui_state_scoped(TokenScope::Full, &[], None)).await;
        let resp = client.post(url(&full)).send().await.unwrap();
        assert_eq!(resp.status(), 401, "no credential");

        let resp = client
            .post(url(&full))
            .bearer_auth(OPERATOR_TOKEN)
            .header("host", "evil.example")
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 421, "a foreign Host");
        let body: ErrorEnvelope = resp.json().await.unwrap();
        assert_eq!(body.code, "host_not_allowed");

        let cookie = login_cookie(&client, &full).await;
        for (origin, marker, why) in [
            (Some(full.as_str()), false, "a cookie without X-Rocky-UI"),
            (None, true, "a cookie without Origin"),
            (
                Some("http://127.0.0.1:1"),
                true,
                "a cookie from another local page",
            ),
        ] {
            let mut req = client.post(url(&full)).header("cookie", &cookie);
            if let Some(origin) = origin {
                req = req.header("origin", origin);
            }
            if marker {
                req = req.header("x-rocky-ui", "1");
            }
            let resp = req.send().await.unwrap();
            assert_eq!(resp.status(), 403, "{why}");
            let body: ErrorEnvelope = resp.json().await.unwrap();
            assert_eq!(body.code, "ui_write_not_from_ui", "{why}");
        }

        // Through the gate: the handler answers.
        let resp = client
            .post(url(&full))
            .header("cookie", &cookie)
            .header("origin", &full)
            .header("x-rocky-ui", "1")
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 404, "the page's own cancel");
        let body: ErrorEnvelope = resp.json().await.unwrap();
        assert_eq!(body.code, "job_not_found");
        let resp = client
            .post(url(&full))
            .bearer_auth(OPERATOR_TOKEN)
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 404, "a full-scope Bearer");

        let read_only = spawn_router(ui_state_scoped(TokenScope::ReadOnly, &[], None)).await;
        let resp = client
            .post(url(&read_only))
            .bearer_auth(OPERATOR_TOKEN)
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 403, "a read-only token");
        let body: ErrorEnvelope = resp.json().await.unwrap();
        assert_eq!(body.code, "forbidden_read_only_token");
    }

    /// The `test` and `ci` job routes sit behind the same write gate as the
    /// run route: no credential is 401, a foreign `Host` 421, a UI cookie
    /// without `X-Rocky-UI` (or without this server's Origin) 403, and a
    /// read-only token (operator mode off) 403. A request that passes the gate
    /// reaches the handler: a malformed body is a 400 there, which never
    /// spawns a child.
    #[tokio::test]
    async fn test_and_ci_routes_are_behind_the_write_gate() {
        assert_routes_behind_the_write_gate(&["test", "ci"]).await;
    }

    /// `freeze` and `unfreeze` change policy, so they sit behind the same gate
    /// as `run`. Same probes as `test` and `ci`; the bad-body `400` also proves
    /// a request that passes the gate reaches the handler and spawns nothing.
    #[tokio::test]
    async fn freeze_and_unfreeze_routes_are_behind_the_write_gate() {
        assert_routes_behind_the_write_gate(&["freeze", "unfreeze"]).await;
    }

    /// `preview` creates warehouse objects, so it sits behind the same gate as
    /// `run`. Same probes as the other write routes.
    #[tokio::test]
    async fn preview_route_is_behind_the_write_gate() {
        assert_routes_behind_the_write_gate(&["preview"]).await;
    }

    async fn assert_routes_behind_the_write_gate(routes: &[&str]) {
        for route in routes {
            let url = |base: &str| format!("{base}/api/v1/jobs/{route}");
            let client = no_redirect_client();

            let full = spawn_router(ui_state_scoped(TokenScope::Full, &[], None)).await;
            let resp = client.post(url(&full)).send().await.unwrap();
            assert_eq!(resp.status(), 401, "{route}: no credential");

            let resp = client
                .post(url(&full))
                .bearer_auth(OPERATOR_TOKEN)
                .header("host", "evil.example")
                .send()
                .await
                .unwrap();
            assert_eq!(resp.status(), 421, "{route}: a foreign Host");
            let body: ErrorEnvelope = resp.json().await.unwrap();
            assert_eq!(body.code, "host_not_allowed", "{route}");

            let cookie = login_cookie(&client, &full).await;
            for (origin, marker, why) in [
                (Some(full.as_str()), false, "a cookie without X-Rocky-UI"),
                (None, true, "a cookie without Origin"),
                (
                    Some("http://127.0.0.1:1"),
                    true,
                    "a cookie from another local page",
                ),
            ] {
                let mut req = client.post(url(&full)).header("cookie", &cookie);
                if let Some(origin) = origin {
                    req = req.header("origin", origin);
                }
                if marker {
                    req = req.header("x-rocky-ui", "1");
                }
                let resp = req.send().await.unwrap();
                assert_eq!(resp.status(), 403, "{route}: {why}");
                let body: ErrorEnvelope = resp.json().await.unwrap();
                assert_eq!(body.code, "ui_write_not_from_ui", "{route}: {why}");
            }

            // Through the gate: the handler answers (a bad body, no spawn).
            let resp = client
                .post(url(&full))
                .header("cookie", &cookie)
                .header("origin", &full)
                .header("x-rocky-ui", "1")
                .body("{not json")
                .send()
                .await
                .unwrap();
            // An approve route answers a shared token with its own refusal.
            let answer = if *route == "product_approve" {
                (403, "approval_needs_named_token")
            } else {
                (400, "bad_request")
            };
            assert_eq!(resp.status(), answer.0, "{route}: the page's own submit");
            let body: ErrorEnvelope = resp.json().await.unwrap();
            assert_eq!(body.code, answer.1, "{route}: the page's own submit");
            let resp = client
                .post(url(&full))
                .bearer_auth(OPERATOR_TOKEN)
                .body("{not json")
                .send()
                .await
                .unwrap();
            assert_eq!(resp.status(), answer.0, "{route}: a full-scope Bearer");

            let read_only = spawn_router(ui_state_scoped(TokenScope::ReadOnly, &[], None)).await;
            let resp = client
                .post(url(&read_only))
                .bearer_auth(OPERATOR_TOKEN)
                .body("{not json")
                .send()
                .await
                .unwrap();
            assert_eq!(resp.status(), 403, "{route}: a read-only token");
            let body: ErrorEnvelope = resp.json().await.unwrap();
            assert_eq!(body.code, "forbidden_read_only_token", "{route}");
        }
    }

    /// The refusals: a finished job and a job whose child has exited are
    /// `409 job_not_running`; an in-flight job this process holds no child
    /// for (a scheduled run, another process's record) is
    /// `409 job_not_cancellable`; an unknown id is `404 job_not_found`.
    #[tokio::test]
    async fn cancel_refuses_finished_foreign_and_unknown_jobs() {
        let state = test_state();
        let mut done = persisted_job("job_done", "succeeded");
        done.finished_at = Some("2026-07-07T00:00:05Z".to_string());
        cache_job(&state, done).await;
        cache_job(&state, persisted_job("job_scheduled", "running")).await;
        let (_settling_guard, settling_rx) = state.job_cancels.register("job_settling");
        drop(settling_rx);
        cache_job(&state, persisted_job("job_settling", "running")).await;
        let base = spawn_router(state).await;
        let client = reqwest::Client::new();

        for (id, status, code) in [
            ("job_done", 409, "job_not_running"),
            ("job_settling", 409, "job_not_running"),
            ("job_scheduled", 409, "job_not_cancellable"),
            ("job_nobody", 404, "job_not_found"),
        ] {
            let resp = client
                .post(format!("{base}/api/v1/jobs/{id}/cancel"))
                .send()
                .await
                .unwrap();
            assert_eq!(resp.status(), status, "{id}");
            let body: ErrorEnvelope = resp.json().await.unwrap();
            assert_eq!(body.code, code, "{id}");
        }
    }

    /// `cancelled` only when the server signalled AND the child failed. A
    /// child that exits 0 after the signal finished first: `succeeded`.
    #[test]
    fn a_job_is_cancelled_only_when_signalled_and_failed() {
        assert_eq!(settled_job_state(true, None), JobState::Succeeded);
        assert_eq!(
            settled_job_state(true, Some(GroupSignal::Terminate)),
            JobState::Succeeded
        );
        assert_eq!(settled_job_state(false, None), JobState::Failed);
        assert_eq!(
            settled_job_state(false, Some(GroupSignal::Terminate)),
            JobState::Cancelled
        );
        assert_eq!(
            settled_job_state(false, Some(GroupSignal::Kill)),
            JobState::Cancelled
        );
    }

    /// One cancel request and the receiver its reply arrives on.
    fn cancel_message(
        signal: GroupSignal,
    ) -> (CancelMessage, tokio::sync::oneshot::Receiver<bool>) {
        let (reply, answer) = tokio::sync::oneshot::channel();
        (
            CancelMessage {
                signal,
                by: None,
                reply,
            },
            answer,
        )
    }

    /// A cancel actually stops a long-running child: `sleep 30` is gone in
    /// well under its 30 seconds, the task reports the signal delivered, and
    /// the outcome records it.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_cancel_terminates_a_long_running_child() {
        let mut cmd = tokio::process::Command::new("sleep");
        cmd.arg("30");
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        let (message, answer) = cancel_message(GroupSignal::Terminate);
        tx.send(message).unwrap();
        let output = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            run_job_child(
                cmd,
                std::process::Stdio::null(),
                rx,
                FORCED_EXIT_KILL_AFTER,
                |_, _| {},
            ),
        )
        .await
        .expect("the cancelled child must exit long before `sleep 30` would")
        .expect("spawn sleep");
        assert!(answer.await.unwrap(), "the task reports the delivery");
        assert!(!output.status.success());
        assert_eq!(output.signalled, Some(GroupSignal::Terminate));
        assert_eq!(
            settled_job_state(output.status.success(), output.signalled),
            JobState::Cancelled
        );
    }

    /// The job task records a delivered terminate where it sends it, so the
    /// count holds when nobody reads the answer: the cancel route's client
    /// disconnected, or its wait timed out.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_delivered_terminate_is_counted_when_nobody_reads_the_answer() {
        let cancels = rocky_server::jobs::JobCancels::new();
        let (_guard, _unused) = cancels.register("job_dropped");
        let recorder = cancels.recorder("job_dropped");
        let mut cmd = tokio::process::Command::new("sleep");
        cmd.arg("30");
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        let (message, answer) = cancel_message(GroupSignal::Terminate);
        drop(answer);
        tx.send(message).unwrap();
        tokio::time::timeout(
            std::time::Duration::from_secs(10),
            run_job_child(
                cmd,
                std::process::Stdio::null(),
                rx,
                FORCED_EXIT_KILL_AFTER,
                |signal, by| recorder.record(signal, by),
            ),
        )
        .await
        .expect("the cancelled child must exit")
        .expect("spawn sleep");
        assert_eq!(cancels.terminates("job_dropped"), Some(1));
    }

    /// A child that ignores SIGINT still stops on a cancel. A shell starts a
    /// background command with SIGINT ignored and `exec` keeps the ignore, so
    /// a `rocky serve` started that way passes it to every job; a cancel that
    /// sent SIGINT would then never stop a job with no handler of its own.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_cancel_stops_a_child_that_ignores_sigint() {
        let mut cmd = tokio::process::Command::new("sh");
        cmd.arg("-c").arg("trap '' INT; sleep 30 & wait");
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        let run = tokio::spawn(run_job_child(
            cmd,
            std::process::Stdio::null(),
            rx,
            FORCED_EXIT_KILL_AFTER,
            |_, _| {},
        ));
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        let (message, answer) = cancel_message(GroupSignal::Terminate);
        tx.send(message).unwrap();
        let output = tokio::time::timeout(std::time::Duration::from_secs(10), run)
            .await
            .expect("a child that ignores SIGINT must still stop on a cancel")
            .unwrap()
            .expect("spawn sh");
        assert!(answer.await.unwrap());
        assert!(!output.status.success());
        assert_eq!(output.signalled, Some(GroupSignal::Terminate));
    }

    /// A kill reaches the whole process group, not just the child. The shell
    /// leaves a `sleep 30` in the background holding the stdout pipe; killing
    /// only the shell would leave that pipe open, and reading it would wait
    /// the full 30 seconds.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_kill_reaches_the_childs_whole_process_group() {
        let mut cmd = tokio::process::Command::new("sh");
        cmd.arg("-c").arg("sleep 30 & wait");
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        let run = tokio::spawn(run_job_child(
            cmd,
            std::process::Stdio::null(),
            rx,
            FORCED_EXIT_KILL_AFTER,
            |_, _| {},
        ));
        // Let the shell start its background sleep before the kill lands.
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        let (message, answer) = cancel_message(GroupSignal::Kill);
        tx.send(message).unwrap();
        let output = tokio::time::timeout(std::time::Duration::from_secs(10), run)
            .await
            .expect("the whole group must be gone, or the stdout read would wait 30s")
            .unwrap()
            .expect("spawn sh");
        assert!(answer.await.unwrap());
        assert!(!output.status.success());
        assert_eq!(output.signalled, Some(GroupSignal::Kill));
    }

    /// #2768: the second terminate is the child's forced exit, so the task
    /// does not kill at once. It kills a child still running `kill_after`
    /// later. One terminate alone never arms the kill.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_child_still_running_after_its_second_terminate_is_killed_after_the_wait() {
        let mut cmd = tokio::process::Command::new("sh");
        // TERM ignored by the shell and, inherited, by the sleep.
        cmd.arg("-c").arg("trap '' TERM; sleep 30");
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        let kill_after = std::time::Duration::from_millis(300);
        let run = tokio::spawn(run_job_child(
            cmd,
            std::process::Stdio::null(),
            rx,
            kill_after,
            |_, _| {},
        ));
        // Let the shell install its trap before the first terminate lands.
        tokio::time::sleep(std::time::Duration::from_secs(1)).await;

        let (message, answer) = cancel_message(GroupSignal::Terminate);
        tx.send(message).unwrap();
        assert!(answer.await.unwrap());
        tokio::time::sleep(kill_after * 3).await;
        assert!(
            !run.is_finished(),
            "one terminate must not arm the kill: the child is still draining"
        );

        let (message, answer) = cancel_message(GroupSignal::Terminate);
        tx.send(message).unwrap();
        assert!(answer.await.unwrap());
        let output = tokio::time::timeout(std::time::Duration::from_secs(10), run)
            .await
            .expect("the task must kill the child after the wait")
            .unwrap()
            .expect("spawn sh");
        assert!(!output.status.success());
        assert_eq!(output.signalled, Some(GroupSignal::Kill));
    }

    /// Once the child has exited, its task stops taking cancel requests at
    /// once, even while a process the child left behind still holds its
    /// stdout open. A request then cannot be sent at all, which the route
    /// answers `409 job_not_running`, rather than accepted and never acted
    /// on.
    #[cfg(unix)]
    #[tokio::test]
    async fn after_the_child_exits_a_cancel_is_refused_not_swallowed() {
        let mut cmd = tokio::process::Command::new("sh");
        cmd.arg("-c").arg("sleep 3 & exit 0");
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        let run = tokio::spawn(run_job_child(
            cmd,
            std::process::Stdio::null(),
            rx,
            FORCED_EXIT_KILL_AFTER,
            |_, _| {},
        ));
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        assert!(
            !run.is_finished(),
            "PRECONDITION: the leftover sleep still holds the pipe"
        );
        let (message, _answer) = cancel_message(GroupSignal::Kill);
        assert!(
            tx.send(message).is_err(),
            "the channel must close when the child exits, not at pipe EOF"
        );
        let output = run.await.unwrap().expect("spawn sh");
        assert!(output.status.success());
        assert_eq!(output.signalled, None);
    }

    /// The route answers `202` only for a delivered signal. A request the
    /// task could not deliver (the child exited first) is
    /// `409 job_not_running` and does not escalate the next one; after two
    /// delivered terminates, the next request is a kill.
    #[tokio::test]
    async fn cancel_answers_202_only_for_a_delivered_signal() {
        let state = test_state();
        let (_guard, mut rx) = state.job_cancels.register("job_live");
        cache_job(&state, persisted_job("job_live", "running")).await;
        // The job's task, played by hand: refuse the first request, deliver
        // and record the rest, as `run_job_child` does.
        let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
        {
            let seen = Arc::clone(&seen);
            let recorder = state.job_cancels.recorder("job_live");
            tokio::spawn(async move {
                let mut first = true;
                while let Some(CancelMessage { signal, by, reply }) = rx.recv().await {
                    seen.lock().unwrap().push(signal);
                    if !first {
                        recorder.record(signal, by);
                    }
                    let _ = reply.send(!first);
                    first = false;
                }
            });
        }
        let base = spawn_router(state).await;
        let client = reqwest::Client::new();
        let cancel = || {
            client
                .post(format!("{base}/api/v1/jobs/job_live/cancel"))
                .send()
        };

        let resp = cancel().await.unwrap();
        assert_eq!(resp.status(), 409, "not delivered");
        let body: ErrorEnvelope = resp.json().await.unwrap();
        assert_eq!(body.code, "job_not_running");

        for (expected, terminates) in [("terminate", 1), ("terminate", 2), ("kill", 2)] {
            let resp = cancel().await.unwrap();
            assert_eq!(resp.status(), 202);
            let body: serde_json::Value = resp.json().await.unwrap();
            assert_eq!(body["job_id"], "job_live");
            assert_eq!(body["signal"], expected);
            assert_eq!(
                body["terminates_delivered"], terminates,
                "the engine's own count of delivered terminates"
            );
        }
        // The status read carries the same count while this process runs
        // the job.
        let status: JobStatus = client
            .get(format!("{base}/api/v1/jobs/job_live"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(status.terminates_delivered, Some(2));
        assert_eq!(
            *seen.lock().unwrap(),
            vec![
                GroupSignal::Terminate,
                GroupSignal::Terminate,
                GroupSignal::Terminate,
                GroupSignal::Kill
            ]
        );
    }

    // ----- Browser branch promote and the apply gate -----

    /// A project dir with a `rocky.toml` whose `[branch.approval]` block is
    /// `approval` (an empty string leaves the block out), a state path and a
    /// models dir. The adapter is DuckDB, so no credentials are involved.
    fn promote_gate_project(dir: &std::path::Path, approval: &str) -> (PathBuf, PathBuf, PathBuf) {
        let root = dir.join("promote_project");
        std::fs::create_dir_all(root.join("models")).unwrap();
        let config = root.join("rocky.toml");
        std::fs::write(
            &config,
            format!(
                "[adapter]\ntype = \"duckdb\"\n\n\
                 [pipeline.main]\ntype = \"transformation\"\nmodels = \"models/**\"\n\n\
                 [pipeline.main.target.governance]\nauto_create_schemas = true\n\n{approval}"
            ),
        )
        .unwrap();
        let state_path = root.join("models/.rocky-state.redb");
        (root, config, state_path)
    }

    const APPROVAL_REQUIRED: &str = "[branch.approval]\nrequired = true\n";

    fn promote_plan_payload(approvals: usize, skipped: bool) -> crate::output::PromotePlan {
        use crate::output::{
            ApprovalArtifact, ApprovalSignature, ApproverIdentity, ApproverSource, AuditEvent,
            AuditEventKind, PromoteTargetPlan, SignatureAlgorithm,
        };
        let who = ApproverIdentity {
            email: "dev@example.com".to_string(),
            name: None,
            host: "host".to_string(),
            source: ApproverSource::Local,
        };
        let approval = |n: usize| ApprovalArtifact {
            approval_id: format!("a{n}"),
            branch: "fix".to_string(),
            branch_state_hash: "hash".to_string(),
            approver: who.clone(),
            signed_at: chrono::Utc::now(),
            message: None,
            signature: ApprovalSignature {
                algorithm: SignatureAlgorithm::Blake3CanonicalJson,
                digest: "00".repeat(32),
            },
        };
        crate::output::PromotePlan {
            branch_name: "fix".to_string(),
            pipeline: None,
            base_ref: "main".to_string(),
            head_ref: "deadbeef".to_string(),
            branch_state_hash: "hash".to_string(),
            approvals_used: (0..approvals).map(approval).collect(),
            approvals_rejected: Vec::new(),
            breaking_changes: None,
            allow_breaking: false,
            allow_failing_tests: false,
            targets: vec![PromoteTargetPlan {
                target: "warehouse.main.orders".to_string(),
                source: "warehouse.branch__fix.orders".to_string(),
                target_catalog: "warehouse".to_string(),
                target_schema: "main".to_string(),
                target_table: "orders".to_string(),
                source_catalog: "warehouse".to_string(),
                source_schema: "branch__fix".to_string(),
                source_table: "orders".to_string(),
                strategy: "full_refresh".to_string(),
                statement: "CREATE OR REPLACE TABLE \"warehouse\".\"main\".\"orders\" AS SELECT 1"
                    .to_string(),
                pre_drop_statement: None,
                production_upstreams: Vec::new(),
            }],
            plan_audit: if skipped {
                vec![AuditEvent {
                    kind: AuditEventKind::ApprovalSkipped,
                    at: chrono::Utc::now(),
                    actor: who,
                    branch: "fix".to_string(),
                    branch_state_hash: "hash".to_string(),
                    reason: Some("ROCKY_BRANCH_APPROVAL_SKIP=1".to_string()),
                    breaking_changes: None,
                }]
            } else {
                Vec::new()
            },
            created_at: chrono::Utc::now(),
        }
    }

    fn read_persisted(root: &std::path::Path, plan_id: &str) -> crate::plan_store::PersistedPlan {
        crate::plan_store::read_plan(root, plan_id).expect("plan reads back")
    }

    /// `promote` spawns `rocky plan promote <branch>`: the branch is a
    /// positional entry, each validated flag is its own pair, an absent field
    /// adds nothing, the server's explicit `--models` rides along, and the same
    /// request under another kind carries none of it.
    #[test]
    fn promote_job_argv() {
        let state = std::path::Path::new("/tmp/state.redb");
        let full = JobRequest {
            name: Some("fix_price".to_string()),
            base: Some("origin/main".to_string()),
            pipeline: Some("main".to_string()),
            reason: Some("ignored".to_string()),
            ..JobRequest::default()
        };
        let explicit = JobProjectDirs {
            models: Some(PathBuf::from("/p/src/models")),
            contracts: None,
        };
        let derived = JobProjectDirs {
            models: None,
            contracts: None,
        };
        let argv = |kind, dirs: &JobProjectDirs, request: &JobRequest| -> Vec<String> {
            job_subprocess_args(
                kind,
                Some(std::path::Path::new("/p/rocky.toml")),
                dirs,
                state,
                request,
            )
            .iter()
            .map(|a| a.to_string_lossy().into_owned())
            .collect()
        };
        let head = [
            "--output",
            "json",
            "--config",
            "/p/rocky.toml",
            "--state-path",
            "/tmp/state.redb",
            "plan",
            "promote",
        ];
        let mut expected = head.to_vec();
        expected.extend([
            "fix_price",
            "--base",
            "origin/main",
            "--pipeline",
            "main",
            "--models",
            "/p/src/models",
        ]);
        assert_eq!(argv(JobKind::Promote, &explicit, &full), expected);
        let mut bare = head.to_vec();
        bare.push("fix_price");
        let only_name = JobRequest {
            name: Some("fix_price".to_string()),
            ..JobRequest::default()
        };
        assert_eq!(argv(JobKind::Promote, &derived, &only_name), bare);
        for kind in [
            JobKind::Preview,
            JobKind::Freeze,
            JobKind::Test,
            JobKind::Ci,
        ] {
            let args = argv(kind, &explicit, &full);
            assert!(
                !args.iter().any(|a| a == "promote"),
                "{kind:?} must not carry the promote verb: {args:?}"
            );
        }
        assert!(
            !JobKind::Promote.mutates(),
            "writing a plan takes no permit"
        );
        assert_eq!(JobKind::Promote.verb(), "promote");
        assert_eq!(JobKind::Promote.subcommand(), "plan");
        assert_eq!(JobKind::parse("promote"), Some(JobKind::Promote));
    }

    /// A promote child never inherits the approval-gate bypass from the
    /// server's environment, whatever it was started with; other kinds are left
    /// as they were.
    #[test]
    fn promote_child_strips_the_approval_skip_env() {
        let envs = |kind: JobKind| -> Vec<(String, Option<String>)> {
            let cmd = job_subprocess_command(
                PathBuf::from("/bin/true"),
                kind,
                None,
                &JobProjectDirs::default(),
                std::path::Path::new("/tmp/state.redb"),
                &JobRequest::default(),
                None,
            );
            cmd.as_std()
                .get_envs()
                .map(|(k, v)| {
                    (
                        k.to_string_lossy().into_owned(),
                        v.map(|v| v.to_string_lossy().into_owned()),
                    )
                })
                .collect()
        };
        assert!(
            envs(JobKind::Promote)
                .contains(&(crate::commands::APPROVAL_SKIP_ENV.to_string(), None)),
            "promote must remove {}",
            crate::commands::APPROVAL_SKIP_ENV
        );
        assert!(
            envs(JobKind::Plan)
                .iter()
                .all(|(k, _)| k != crate::commands::APPROVAL_SKIP_ENV),
            "other kinds leave the variable alone"
        );
    }

    /// The promote fields are checked before the gate and the argv: a missing
    /// or bad branch name, pipeline or base is a `400` that never spawns a
    /// child. Other kinds ignore the fields.
    #[tokio::test]
    async fn promote_route_validates_its_fields() {
        let base = spawn_router(test_state()).await;
        let client = reqwest::Client::new();
        let url = format!("{base}/api/v1/jobs/promote");
        let bad = [
            serde_json::json!({}),
            serde_json::json!({ "name": "" }),
            serde_json::json!({ "name": "-x" }),
            serde_json::json!({ "name": "a b" }),
            serde_json::json!({ "name": "x\n" }),
            serde_json::json!({ "name": "a/b" }),
            serde_json::json!({ "name": "n".repeat(65) }),
            serde_json::json!({ "name": "fix", "pipeline": "-p" }),
            serde_json::json!({ "name": "fix", "pipeline": "a b" }),
            serde_json::json!({ "name": "fix", "base": "" }),
            serde_json::json!({ "name": "fix", "base": "--upload-pack=touch" }),
            serde_json::json!({ "name": "fix", "base": "main branch" }),
            serde_json::json!({ "name": "fix", "base": "b".repeat(201) }),
        ];
        for body in &bad {
            let resp = client.post(&url).json(body).send().await.unwrap();
            assert_eq!(resp.status(), 400, "{body}");
            let envelope: ErrorEnvelope = resp.json().await.unwrap();
            assert_eq!(envelope.code, "bad_request", "{body}");
        }
        // A legacy branch name with `-` and `.` passes the shape check and
        // reaches the config gate (no config here, so that is what answers).
        let resp = client
            .post(&url)
            .json(&serde_json::json!({ "name": "pr-1.fix_x", "base": "origin/main" }))
            .send()
            .await
            .unwrap();
        assert_ne!(resp.status(), 400, "a legacy name is not a shape error");
    }

    /// The server refuses the promote job unless the loaded config says
    /// `[branch.approval] required = true`. Checked server-side: the request
    /// is valid and the UI is not involved.
    #[tokio::test]
    async fn promote_job_is_refused_unless_branch_approval_is_required() {
        let dir = tempfile::tempdir().unwrap();
        for (approval, why) in [
            ("", "no [branch.approval] block"),
            ("[branch.approval]\nrequired = false\n", "required = false"),
        ] {
            let (root, config, state_path) = promote_gate_project(&dir.path().join(why), approval);
            let base = spawn_router(pinned_server(
                root.join("models"),
                Some(config),
                &state_path,
            ))
            .await;
            let resp = reqwest::Client::new()
                .post(format!("{base}/api/v1/jobs/promote"))
                .json(&serde_json::json!({ "name": "fix" }))
                .send()
                .await
                .unwrap();
            assert_eq!(resp.status(), 409, "{why}");
            let envelope: ErrorEnvelope = resp.json().await.unwrap();
            assert_eq!(envelope.code, "branch_approval_not_required", "{why}");
            assert!(
                envelope
                    .remediation_hint
                    .as_deref()
                    .is_some_and(|hint| hint.contains("[branch.approval]")),
                "{why}: {envelope:?}"
            );
        }

        // With the block on, the same request clears the gate. Driven through
        // the gate itself, so no child is spawned.
        let (root, config, state_path) =
            promote_gate_project(&dir.path().join("on"), APPROVAL_REQUIRED);
        let state = pinned_server(root.join("models"), Some(config), &state_path);
        gate_job_against_project(
            JobKind::Promote,
            &state,
            &JobRequest {
                name: Some("fix".to_string()),
                ..JobRequest::default()
            },
        )
        .await
        .map_err(|e| e.envelope.code)
        .expect("required = true clears the promote gate");

        // The config is read per request: turning the block off again closes it.
        let config_path = state.config_path.clone().unwrap();
        let text = std::fs::read_to_string(&config_path).unwrap();
        std::fs::write(
            &config_path,
            text.replace("required = true", "required = false"),
        )
        .unwrap();
        let refused = gate_job_against_project(
            JobKind::Promote,
            &state,
            &JobRequest {
                name: Some("fix".to_string()),
                ..JobRequest::default()
            },
        )
        .await
        .expect_err("required = false closes it");
        assert_eq!(refused.envelope.code, "branch_approval_not_required");
    }

    /// An unreadable config closes the gate with a `500`; it does not read as
    /// "approval not required" and it does not open it.
    #[tokio::test]
    async fn promote_gate_fails_closed_on_an_unreadable_config() {
        let dir = tempfile::tempdir().unwrap();
        let (root, config, state_path) = promote_gate_project(dir.path(), APPROVAL_REQUIRED);
        std::fs::write(&config, "this is [not toml").unwrap();
        let state = pinned_server(root.join("models"), Some(config), &state_path);
        let refused = gate_job_against_project(
            JobKind::Promote,
            &state,
            &JobRequest {
                name: Some("fix".to_string()),
                ..JobRequest::default()
            },
        )
        .await
        .expect_err("an unreadable config refuses");
        assert_eq!(refused.envelope.code, "project_read_failed");
    }

    /// Every arm of the apply gate. Archive is never applied over the API;
    /// a promote plan needs the config flag AND approvals recorded in the plan
    /// (the gate runs when the plan is built, not at apply); every other kind
    /// passes.
    #[test]
    fn judge_apply_names_every_plan_kind() {
        use crate::plan_store::{PlanKind, write_plan};
        let dir = tempfile::tempdir().unwrap();
        let (root, config, _) = promote_gate_project(dir.path(), APPROVAL_REQUIRED);
        let load = |toml_block: &'static str| {
            let config = config.clone();
            move || -> anyhow::Result<rocky_core::config::RockyConfig> {
                let text = std::fs::read_to_string(&config)?;
                let text = text.replace(APPROVAL_REQUIRED, toml_block);
                let path = config.with_file_name("variant.toml");
                std::fs::write(&path, text)?;
                Ok(rocky_core::config::load_rocky_config(&path)?)
            }
        };
        let judge = |plan: &crate::plan_store::PersistedPlan, block: &'static str| {
            let load = load(block);
            judge_apply(Some(plan), &load).expect("judged")
        };
        let write = |kind: PlanKind, payload: serde_json::Value| {
            read_persisted(&root, &write_plan(&root, kind, &payload).unwrap())
        };

        // A plan that cannot be read is the child's to refuse.
        assert_eq!(
            judge_apply(None, &|| unreachable!("no plan, no config read")).unwrap(),
            ApplyGateVerdict::Allowed
        );

        let archive = write(
            PlanKind::Archive,
            serde_json::json!({ "tables": ["a.b.c"] }),
        );
        assert_eq!(
            judge(&archive, APPROVAL_REQUIRED),
            ApplyGateVerdict::ArchivePlan
        );
        for kind in [
            PlanKind::Compact,
            PlanKind::Run,
            PlanKind::Replication,
            PlanKind::AiAuthored,
            PlanKind::Backfill,
            PlanKind::Gc,
            PlanKind::Restore,
        ] {
            let plan = write(
                kind.clone(),
                serde_json::json!({ "tag": format!("{kind:?}") }),
            );
            assert_eq!(
                judge(&plan, ""),
                ApplyGateVerdict::Allowed,
                "{kind:?} is not decided by the branch gate"
            );
        }

        let promote = |approvals, skipped| {
            write(
                PlanKind::Promote,
                serde_json::to_value(promote_plan_payload(approvals, skipped)).unwrap(),
            )
        };
        let approved = promote(1, false);
        assert_eq!(
            judge(&approved, APPROVAL_REQUIRED),
            ApplyGateVerdict::Allowed
        );
        assert_eq!(
            judge(&approved, ""),
            ApplyGateVerdict::PromoteWithoutApprovalRequired,
            "no required = true: refused even with approvals in the plan"
        );
        assert_eq!(
            judge(&approved, "[branch.approval]\nrequired = false\n"),
            ApplyGateVerdict::PromoteWithoutApprovalRequired
        );
        assert!(matches!(
            judge(&promote(0, false), APPROVAL_REQUIRED),
            ApplyGateVerdict::PromotePlanNotApproved(reason) if reason.contains("0 valid approval")
        ));
        assert!(matches!(
            judge(&promote(1, true), APPROVAL_REQUIRED),
            ApplyGateVerdict::PromotePlanNotApproved(reason) if reason.contains("skipped")
        ));
        assert!(matches!(
            judge(&approved, "[branch.approval]\nrequired = true\nmin_approvers = 2\n"),
            ApplyGateVerdict::PromotePlanNotApproved(reason) if reason.contains("needs 2")
        ));
        let malformed = write(PlanKind::Promote, serde_json::json!({ "branch_name": "x" }));
        assert!(matches!(
            judge(&malformed, APPROVAL_REQUIRED),
            ApplyGateVerdict::PromotePlanNotApproved(_)
        ));
    }

    /// End to end over HTTP: an archive plan and an unapproved promote plan are
    /// refused before the permit (held here, so a gate that let them through
    /// would answer `mutation_in_progress` instead), and a compact plan is not
    /// decided by the gate.
    #[tokio::test]
    async fn apply_route_refuses_archive_and_unapproved_promote_plans() {
        use crate::plan_store::{PlanKind, write_plan};
        let dir = tempfile::tempdir().unwrap();
        let (root, config, state_path) = promote_gate_project(dir.path(), APPROVAL_REQUIRED);
        let archive = write_plan(&root, PlanKind::Archive, &serde_json::json!({ "t": 1 })).unwrap();
        let compact = write_plan(&root, PlanKind::Compact, &serde_json::json!({ "t": 2 })).unwrap();
        let unapproved = write_plan(
            &root,
            PlanKind::Promote,
            &serde_json::to_value(promote_plan_payload(0, false)).unwrap(),
        )
        .unwrap();
        let approved = write_plan(
            &root,
            PlanKind::Promote,
            &serde_json::to_value(promote_plan_payload(1, false)).unwrap(),
        )
        .unwrap();
        let state = pinned_server(root.join("models"), Some(config), &state_path);
        let held = state
            .mutation_permit
            .try_acquire("job_incumbent")
            .expect("permit is free");
        let base = spawn_router(state).await;
        let client = reqwest::Client::new();
        let apply = |plan_id: String| {
            let client = client.clone();
            let url = format!("{base}/api/v1/jobs/apply");
            async move {
                let resp = client
                    .post(url)
                    .json(&serde_json::json!({ "plan_id": plan_id }))
                    .send()
                    .await
                    .unwrap();
                let status = resp.status().as_u16();
                let envelope: ErrorEnvelope = resp.json().await.unwrap();
                (status, envelope.code)
            }
        };
        assert_eq!(
            apply(archive).await,
            (409, "archive_apply_terminal_only".to_string())
        );
        assert_eq!(
            apply(unapproved).await,
            (409, "promote_plan_not_approved".to_string())
        );
        // Past the gate, both reach the held permit.
        assert_eq!(
            apply(compact).await,
            (409, "mutation_in_progress".to_string())
        );
        assert_eq!(
            apply(approved).await,
            (409, "mutation_in_progress".to_string())
        );
        drop(held);
    }

    /// `promote` creates a plan only, but it sits behind the same write gate as
    /// every job route.
    #[tokio::test]
    async fn promote_route_is_behind_the_write_gate() {
        assert_routes_behind_the_write_gate(&["promote"]).await;
    }

    /// `GET /api/v1/branches` answers with `rocky branch list --output json`'s
    /// bytes.
    #[tokio::test]
    async fn branches_route_matches_the_cli() {
        let dir = tempfile::tempdir().unwrap();
        let (root, config, state_path) = promote_gate_project(dir.path(), APPROVAL_REQUIRED);
        {
            let store = rocky_core::state::StateStore::open(&state_path).unwrap();
            for name in ["fix_price", "pr-old.1"] {
                store
                    .put_branch(&rocky_core::state::BranchRecord {
                        name: name.to_string(),
                        schema_prefix: format!("branch__{name}"),
                        created_by: "dev".to_string(),
                        created_at: chrono::Utc::now(),
                        description: Some("a branch".to_string()),
                    })
                    .unwrap();
            }
        }
        let state = pinned_server(root.join("models"), Some(config), &state_path);
        let base = spawn_router(Arc::clone(&state)).await;
        let resp = reqwest::get(format!("{base}/api/v1/branches"))
            .await
            .unwrap();
        assert_eq!(resp.status(), 200);
        let text = resp.text().await.unwrap();
        let expected = {
            let _gate = store_gate(&state).await;
            crate::commands::compute_branch_list(&state_path).unwrap()
        };
        assert_eq!(text, reference_bytes(&expected));
        assert_eq!(expected.total, 2, "{text}");
    }

    /// `GET /api/v1/project` reports whether the config requires a branch
    /// approval, read per request. An unreadable config leaves it out: unknown
    /// is not `false`.
    #[tokio::test]
    async fn project_reports_whether_branch_approval_is_required() {
        let dir = tempfile::tempdir().unwrap();
        let read = |config: PathBuf, root: PathBuf, state_path: PathBuf| async move {
            let base = spawn_router(pinned_server(
                root.join("models"),
                Some(config),
                &state_path,
            ))
            .await;
            let project: serde_json::Value = reqwest::get(format!("{base}/api/v1/project"))
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            project
        };
        let (root, config, state_path) =
            promote_gate_project(&dir.path().join("on"), APPROVAL_REQUIRED);
        let project = read(config.clone(), root.clone(), state_path.clone()).await;
        assert_eq!(project["branch_approval_required"], true, "{project}");

        let (root_off, config_off, state_off) = promote_gate_project(&dir.path().join("off"), "");
        let project = read(config_off, root_off, state_off).await;
        assert_eq!(project["branch_approval_required"], false, "{project}");

        std::fs::write(&config, "this is [not toml").unwrap();
        let project = read(config, root, state_path).await;
        assert!(
            project.get("branch_approval_required").is_none(),
            "an unreadable config says nothing: {project}"
        );
    }

    // ----- Browser product approve -----

    /// `product_approve` spawns `rocky product approve <name>`: the product is
    /// a positional entry, nothing else rides along, and no other kind carries
    /// the verb. It takes the permit (it writes the state store) and its wire
    /// name is `product_approve`.
    #[test]
    fn product_approve_job_argv_and_kind() {
        let state = std::path::Path::new("/tmp/state.redb");
        let request = JobRequest {
            name: Some("revenue_daily".to_string()),
            base: Some("ignored".to_string()),
            expect_spec_digest: Some("sha256:abc".to_string()),
            ..JobRequest::default()
        };
        let dirs = JobProjectDirs {
            models: Some(PathBuf::from("/p/models")),
            contracts: Some(PathBuf::from("/p/contracts")),
        };
        let argv = |kind| -> Vec<String> {
            job_subprocess_args(
                kind,
                Some(std::path::Path::new("/p/rocky.toml")),
                &dirs,
                state,
                &request,
            )
            .iter()
            .map(|a| a.to_string_lossy().into_owned())
            .collect()
        };
        assert_eq!(
            argv(JobKind::ProductApprove),
            [
                "--output",
                "json",
                "--config",
                "/p/rocky.toml",
                "--state-path",
                "/tmp/state.redb",
                "product",
                "approve",
                "revenue_daily",
                "--expect-digest",
                "sha256:abc",
            ]
        );
        for kind in [
            JobKind::Preview,
            JobKind::Promote,
            JobKind::Freeze,
            JobKind::Test,
        ] {
            assert!(
                !argv(kind).iter().any(|a| a == "product" || a == "approve"),
                "{kind:?} must not carry the product approve verb"
            );
        }
        assert!(JobKind::ProductApprove.mutates());
        assert_eq!(JobKind::ProductApprove.verb(), "product_approve");
        assert_eq!(JobKind::ProductApprove.subcommand(), "product");
        assert_eq!(
            JobKind::parse("product_approve"),
            Some(JobKind::ProductApprove)
        );
        assert_eq!(
            serde_json::to_string(&JobKind::ProductApprove).unwrap(),
            "\"product_approve\"",
            "the wire name is the verb, which the UI posts to"
        );
    }

    /// The product name is checked before the permit and the argv: a missing
    /// or non-bare name is a `400` that never spawns a child, and a good name
    /// takes the permit like a run (`409` while one is held).
    #[cfg(unix)]
    #[tokio::test]
    async fn product_approve_route_validates_its_name_and_takes_the_permit() {
        let server = named_server().await;
        let base = &server.base;
        let held = server
            .state
            .mutation_permit
            .try_acquire("job_incumbent")
            .expect("permit is free");
        let client = reqwest::Client::new();
        let url = format!("{base}/api/v1/jobs/product_approve");
        let digest = format!("sha256:{}", "1".repeat(64));
        let named = |name: &str| serde_json::json!({ "name": name, "expect_spec_digest": digest });
        let bad = [
            serde_json::json!({}),
            serde_json::json!({ "expect_spec_digest": digest }),
            named(""),
            named("-x"),
            named("1abc"),
            named("a-b"),
            named("a b"),
            named("../x"),
            named("a/b"),
            named("x\n"),
            named("é"),
            // The digest is required, and held to the apply digest's shape.
            serde_json::json!({ "name": "revenue_daily" }),
            serde_json::json!({ "name": "revenue_daily", "expect_spec_digest": "" }),
            serde_json::json!({ "name": "revenue_daily", "expect_spec_digest": "--force" }),
            serde_json::json!({ "name": "revenue_daily", "expect_spec_digest": "a b" }),
            serde_json::json!({ "name": "revenue_daily", "expect_spec_digest": "a\nb" }),
            serde_json::json!({ "name": "revenue_daily", "expect_spec_digest": "d".repeat(201) }),
        ];
        for body in &bad {
            let resp = client
                .post(&url)
                .bearer_auth(named_secret('a'))
                .json(body)
                .send()
                .await
                .unwrap();
            assert_eq!(resp.status(), 400, "{body}");
            let envelope: ErrorEnvelope = resp.json().await.unwrap();
            assert_eq!(envelope.code, "bad_request", "{body}");
        }
        for name in ["revenue_daily", "_x", "A1"] {
            let resp = client
                .post(&url)
                .bearer_auth(named_secret('a'))
                .json(&named(name))
                .send()
                .await
                .unwrap();
            assert_eq!(resp.status(), 409, "{name}");
            let envelope: ErrorEnvelope = resp.json().await.unwrap();
            assert_eq!(envelope.code, "mutation_in_progress", "{name}");
            assert_eq!(envelope.running_job_id.as_deref(), Some("job_incumbent"));
        }
        // Another kind ignores the field: a bad `name` on `freeze` is not a 400.
        let resp = client
            .post(format!("{base}/api/v1/jobs/freeze"))
            .bearer_auth(named_secret('a'))
            .json(&serde_json::json!({ "name": "a-b" }))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 409, "freeze ignores name");
        drop(held);
    }

    /// Approving a spec writes the state store, so it sits behind the write
    /// gate like every job route.
    #[tokio::test]
    async fn product_approve_route_is_behind_the_write_gate() {
        assert_routes_behind_the_write_gate(&["product_approve"]).await;
    }

    // ----- Browser compact -----

    /// `compact` spawns `rocky compact <table>` or `rocky compact --catalog
    /// <name>` and nothing more: no `--dry-run`, no `--target-size`, because the
    /// command's dry run still writes an applicable plan and the page offers no
    /// size. It takes no permit (the command reads the config and writes a plan
    /// file) and no other kind carries the verb.
    #[test]
    fn compact_job_argv_and_kind() {
        let state = std::path::Path::new("/tmp/state.redb");
        let dirs = JobProjectDirs {
            models: Some(PathBuf::from("/p/models")),
            contracts: Some(PathBuf::from("/p/contracts")),
        };
        let argv = |kind, request: &JobRequest| -> Vec<String> {
            job_subprocess_args(
                kind,
                Some(std::path::Path::new("/p/rocky.toml")),
                &dirs,
                state,
                request,
            )
            .iter()
            .map(|a| a.to_string_lossy().into_owned())
            .collect()
        };
        let head = [
            "--output",
            "json",
            "--config",
            "/p/rocky.toml",
            "--state-path",
            "/tmp/state.redb",
            "compact",
        ];
        let table = JobRequest {
            table: Some("cat.sch.orders".to_string()),
            catalog: Some("ignored".to_string()),
            ..JobRequest::default()
        };
        let mut expected = head.to_vec();
        expected.push("cat.sch.orders");
        assert_eq!(argv(JobKind::Compact, &table), expected);
        let catalog = JobRequest {
            catalog: Some("cat".to_string()),
            ..JobRequest::default()
        };
        let mut expected = head.to_vec();
        expected.extend(["--catalog", "cat"]);
        assert_eq!(argv(JobKind::Compact, &catalog), expected);
        for kind in [
            JobKind::Plan,
            JobKind::Preview,
            JobKind::Promote,
            JobKind::Apply,
        ] {
            let args = argv(kind, &table);
            assert!(
                !args.iter().any(|a| a == "compact" || a == "cat.sch.orders"),
                "{kind:?} must not carry the compact target: {args:?}"
            );
        }
        assert!(!JobKind::Compact.mutates());
        assert_eq!(JobKind::Compact.verb(), "compact");
        assert_eq!(JobKind::Compact.subcommand(), "compact");
        assert_eq!(JobKind::parse("compact"), Some(JobKind::Compact));
    }

    /// The compact target is checked before the argv: none, both, a short or
    /// long dotted name, a part that is not an identifier, and a catalog that is
    /// not a bare name are each a `400` that spawns nothing. Other kinds ignore
    /// the fields.
    #[tokio::test]
    async fn compact_route_validates_its_target() {
        let base = spawn_router(test_state()).await;
        let client = reqwest::Client::new();
        let url = format!("{base}/api/v1/jobs/compact");
        let bad = [
            serde_json::json!({}),
            serde_json::json!({ "table": "a.b.c", "catalog": "a" }),
            serde_json::json!({ "table": "" }),
            serde_json::json!({ "table": "orders" }),
            serde_json::json!({ "table": "b.orders" }),
            serde_json::json!({ "table": "a.b.c.d" }),
            serde_json::json!({ "table": "a..c" }),
            serde_json::json!({ "table": ".b.c" }),
            serde_json::json!({ "table": "-a.b.c" }),
            serde_json::json!({ "table": "a.b.c --dry-run" }),
            serde_json::json!({ "table": "a.b.c\n" }),
            serde_json::json!({ "table": "a.b-x.c" }),
            serde_json::json!({ "table": "a.`b`.c" }),
            serde_json::json!({ "table": "é.b.c" }),
            serde_json::json!({ "table": format!("a.b.{}", "x".repeat(300)) }),
            serde_json::json!({ "catalog": "" }),
            serde_json::json!({ "catalog": "-c" }),
            serde_json::json!({ "catalog": "a.b" }),
            serde_json::json!({ "catalog": "a b" }),
            serde_json::json!({ "catalog": "x".repeat(301) }),
        ];
        for body in &bad {
            let resp = client.post(&url).json(body).send().await.unwrap();
            assert_eq!(resp.status(), 400, "{body}");
            let envelope: ErrorEnvelope = resp.json().await.unwrap();
            assert_eq!(envelope.code, "bad_request", "{body}");
        }
        // Another kind ignores the fields: a bad `table` on `freeze` is not a 400
        // (no permit is held here, so it would start; hold one to stop it).
        let state = test_state();
        let held = state
            .mutation_permit
            .try_acquire("job_incumbent")
            .expect("permit is free");
        let other = spawn_router(state).await;
        let resp = client
            .post(format!("{other}/api/v1/jobs/freeze"))
            .json(&serde_json::json!({ "table": "nope", "catalog": "-x" }))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 409, "freeze ignores table and catalog");
        drop(held);
    }

    /// A compact plan applies through the generic apply, by its id: the gate
    /// does not stop it (only an archive plan and an unapproved promote plan
    /// are stopped), so it reaches the held permit.
    #[tokio::test]
    async fn a_compact_plan_applies_through_the_generic_apply_gate() {
        use crate::plan_store::{PlanKind, write_plan};
        let dir = tempfile::tempdir().unwrap();
        let (root, config, state_path) = promote_gate_project(dir.path(), "");
        let compact = write_plan(
            &root,
            PlanKind::Compact,
            &serde_json::json!({ "plans": [{ "target_table": "a.b.c" }] }),
        )
        .unwrap();
        let archive = write_plan(
            &root,
            PlanKind::Archive,
            &serde_json::json!({ "plans": [{ "target_table": "a.b.c" }] }),
        )
        .unwrap();
        let state = pinned_server(root.join("models"), Some(config), &state_path);
        let held = state
            .mutation_permit
            .try_acquire("job_incumbent")
            .expect("permit is free");
        let base = spawn_router(state).await;
        let client = reqwest::Client::new();
        let code = |plan_id: String| {
            let client = client.clone();
            let url = format!("{base}/api/v1/jobs/apply");
            async move {
                let resp = client
                    .post(url)
                    .json(&serde_json::json!({ "plan_id": plan_id }))
                    .send()
                    .await
                    .unwrap();
                let envelope: ErrorEnvelope = resp.json().await.unwrap();
                envelope.code
            }
        };
        assert_eq!(code(compact).await, "mutation_in_progress");
        assert_eq!(code(archive).await, "archive_apply_terminal_only");
        drop(held);
    }

    /// Compact plans are planned from the browser but their job sits behind the
    /// same write gate as every job route.
    #[tokio::test]
    async fn compact_route_is_behind_the_write_gate() {
        assert_routes_behind_the_write_gate(&["compact"]).await;
    }

    /// `diff` is a read-only kind: it takes no mutation permit, so it never
    /// blocks a run. Its own single-flight slot is what refuses a second diff.
    #[test]
    fn diff_kind_is_read_only_and_named_ci_diff() {
        assert!(!JobKind::Diff.mutates());
        assert_eq!(JobKind::Diff.verb(), "diff");
        assert_eq!(JobKind::Diff.subcommand(), "ci-diff");
        assert_eq!(JobKind::parse("diff"), Some(JobKind::Diff));
        assert_eq!(
            serde_json::to_value(JobKind::Diff).unwrap(),
            serde_json::json!("diff")
        );
    }

    #[tokio::test]
    async fn diff_route_is_behind_the_write_gate() {
        assert_routes_behind_the_write_gate(&["diff"]).await;
    }

    /// `lineage_diff` is read-only and runs `rocky lineage-diff`. Its persisted
    /// name round-trips through `parse` and serde.
    #[test]
    fn lineage_diff_kind_is_read_only_and_named_lineage_diff() {
        assert!(!JobKind::LineageDiff.mutates());
        assert!(JobKind::LineageDiff.is_diff());
        assert!(JobKind::Diff.is_diff());
        assert!(!JobKind::Ci.is_diff());
        assert_eq!(JobKind::LineageDiff.verb(), "lineage_diff");
        assert_eq!(JobKind::LineageDiff.subcommand(), "lineage-diff");
        assert_eq!(JobKind::parse("lineage_diff"), Some(JobKind::LineageDiff));
        assert_eq!(
            serde_json::to_value(JobKind::LineageDiff).unwrap(),
            serde_json::json!("lineage_diff")
        );
        assert_eq!(
            serde_json::from_value::<JobKind>(serde_json::json!("lineage_diff")).unwrap(),
            JobKind::LineageDiff
        );
    }

    #[tokio::test]
    async fn lineage_diff_route_is_behind_the_write_gate() {
        assert_routes_behind_the_write_gate(&["lineage_diff"]).await;
    }

    /// `diff` and `lineage_diff` share one single-flight slot: each is refused
    /// while the other holds it, with the holder's id, and neither takes the
    /// mutation permit.
    #[tokio::test]
    async fn diff_and_lineage_diff_share_one_slot() {
        let dir = tempfile::tempdir().unwrap();
        let (root, config, state_path) = promote_gate_project(dir.path(), "");
        let state = pinned_server(root.join("models"), Some(config), &state_path);
        let held = state
            .diff_permit
            .try_acquire("job_incumbent")
            .expect("the diff slot is free");
        let base = spawn_router(state.clone()).await;
        for route in ["diff", "lineage_diff"] {
            let resp = reqwest::Client::new()
                .post(format!("{base}/api/v1/jobs/{route}"))
                .json(&serde_json::json!({ "base": "main" }))
                .send()
                .await
                .unwrap();
            assert_eq!(resp.status(), 409, "{route}");
            let envelope: ErrorEnvelope = resp.json().await.unwrap();
            assert_eq!(envelope.code, "mutation_in_progress", "{route}");
            assert_eq!(
                envelope.running_job_id.as_deref(),
                Some("job_incumbent"),
                "{route}"
            );
        }
        assert_eq!(state.mutation_permit.running_job(), None);
        drop(held);
    }

    /// The lineage diff takes only `base`. `semantic` is a `diff` field:
    /// `rocky lineage-diff` has no `--semantic`, so it is refused, not
    /// dropped. Any other field and a base git would read as an option are
    /// refused too, all before the slot is taken.
    #[tokio::test]
    async fn lineage_diff_route_refuses_semantic_and_unknown_fields() {
        let dir = tempfile::tempdir().unwrap();
        let (root, config, state_path) = promote_gate_project(dir.path(), "");
        let state = pinned_server(root.join("models"), Some(config), &state_path);
        let base = spawn_router(state.clone()).await;
        for (body, named) in [
            (serde_json::json!({ "semantic": true }), "semantic"),
            (serde_json::json!({ "semantic": false }), "semantic"),
            (serde_json::json!({ "model": "orders" }), "model"),
            (serde_json::json!({ "working_tree": true }), "working_tree"),
            (serde_json::json!({ "base": "-x" }), "base"),
        ] {
            let resp = reqwest::Client::new()
                .post(format!("{base}/api/v1/jobs/lineage_diff"))
                .json(&body)
                .send()
                .await
                .unwrap();
            assert_eq!(resp.status(), 400, "{body}");
            let envelope: ErrorEnvelope = resp.json().await.unwrap();
            assert_eq!(envelope.code, "bad_request", "{body}");
            assert!(
                envelope.message.contains(named),
                "{body}: {}",
                envelope.message
            );
        }
        assert_eq!(state.diff_permit.running_job(), None);
    }

    /// The argv a lineage-diff job runs: `lineage-diff`, the server's
    /// `--models`, `--seed-from-head` always, and the ref after `--`.
    #[test]
    fn lineage_diff_job_argv_carries_the_ref_models_and_seed_from_head() {
        let dirs = JobProjectDirs {
            models: Some("/p/models".into()),
            contracts: None,
        };
        let argv = |request: &JobRequest| -> Vec<String> {
            job_subprocess_args(
                JobKind::LineageDiff,
                Some(std::path::Path::new("/p/rocky.toml")),
                &dirs,
                std::path::Path::new("/p/state.redb"),
                request,
            )
            .into_iter()
            .map(|a| a.to_string_lossy().into_owned())
            .collect()
        };
        let head = [
            "--output",
            "json",
            "--config",
            "/p/rocky.toml",
            "--state-path",
            "/p/state.redb",
            "lineage-diff",
        ];
        let with_base: JobRequest =
            serde_json::from_value(serde_json::json!({ "base": "origin/main" })).unwrap();
        assert_eq!(
            argv(&with_base),
            [
                &head[..],
                &[
                    "--models",
                    "/p/models",
                    "--seed-from-head",
                    "--",
                    "origin/main"
                ]
            ]
            .concat()
        );
        assert_eq!(
            argv(&JobRequest::default()),
            [&head[..], &["--models", "/p/models", "--seed-from-head"]].concat()
        );
    }

    /// The lineage-diff child gets the diff's read-only environment.
    #[test]
    fn lineage_diff_job_child_carries_the_diff_environment() {
        let cmd = job_subprocess_command(
            std::path::PathBuf::from("/bin/rocky"),
            JobKind::LineageDiff,
            Some(std::path::Path::new("/p/rocky.toml")),
            &JobProjectDirs::default(),
            std::path::Path::new("/p/state.redb"),
            &JobRequest::default(),
            None,
        );
        let env = |name: &str| {
            cmd.as_std()
                .get_envs()
                .find(|(key, _)| *key == name)
                .and_then(|(_, value)| value.map(|v| v.to_string_lossy().into_owned()))
        };
        assert_eq!(env("GIT_OPTIONAL_LOCKS").as_deref(), Some("0"));
        assert_eq!(env("GIT_NO_LAZY_FETCH").as_deref(), Some("1"));
        assert_eq!(env("ROCKY_TRACE_DISABLE").as_deref(), Some("1"));
    }

    /// A second diff submitted while one runs is refused with the same
    /// `409 mutation_in_progress` the mutating kinds answer, carrying the
    /// running job's id. The refusal comes before any argv is built, so no
    /// child is started. The mutation permit stays free: a diff never holds it.
    #[tokio::test]
    async fn a_second_diff_job_is_refused_while_one_runs() {
        let dir = tempfile::tempdir().unwrap();
        let (root, config, state_path) = promote_gate_project(dir.path(), "");
        let state = pinned_server(root.join("models"), Some(config), &state_path);
        let held = state
            .diff_permit
            .try_acquire("job_incumbent")
            .expect("the diff slot is free");
        let base = spawn_router(state.clone()).await;
        let resp = reqwest::Client::new()
            .post(format!("{base}/api/v1/jobs/diff"))
            .json(&serde_json::json!({ "base": "main" }))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 409);
        let envelope: ErrorEnvelope = resp.json().await.unwrap();
        assert_eq!(envelope.code, "mutation_in_progress");
        assert_eq!(envelope.running_job_id.as_deref(), Some("job_incumbent"));
        assert_eq!(
            state.mutation_permit.running_job(),
            None,
            "a diff must not hold the mutation permit"
        );
        drop(held);
    }

    /// `base` becomes an argv entry for `git`, so a value git would read as an
    /// option is refused before the slot is taken.
    #[tokio::test]
    async fn diff_route_refuses_a_base_git_would_read_as_an_option() {
        let dir = tempfile::tempdir().unwrap();
        let (root, config, state_path) = promote_gate_project(dir.path(), "");
        let state = pinned_server(root.join("models"), Some(config), &state_path);
        let base = spawn_router(state.clone()).await;
        for bad in ["-x", "", "a b", "--output=json"] {
            let resp = reqwest::Client::new()
                .post(format!("{base}/api/v1/jobs/diff"))
                .json(&serde_json::json!({ "base": bad }))
                .send()
                .await
                .unwrap();
            assert_eq!(resp.status(), 400, "base {bad:?}");
            let envelope: ErrorEnvelope = resp.json().await.unwrap();
            assert_eq!(envelope.code, "bad_request", "base {bad:?}");
        }
        assert_eq!(state.diff_permit.running_job(), None);
    }

    /// The argv a diff job runs: the verb, then the ref as its own entry, then
    /// the server's `--models` and the opt-in `--semantic`. Without a body it is
    /// `ci-diff` and `--models`, and the CLI's own defaults apply.
    #[test]
    fn diff_job_argv_carries_the_ref_models_and_flags() {
        let dirs = JobProjectDirs {
            models: Some("/p/models".into()),
            contracts: None,
        };
        let argv = |request: &JobRequest| -> Vec<String> {
            job_subprocess_args(
                JobKind::Diff,
                Some(std::path::Path::new("/p/rocky.toml")),
                &dirs,
                std::path::Path::new("/p/state.redb"),
                request,
            )
            .into_iter()
            .map(|a| a.to_string_lossy().into_owned())
            .collect()
        };
        let head = [
            "--output",
            "json",
            "--config",
            "/p/rocky.toml",
            "--state-path",
            "/p/state.redb",
            "ci-diff",
        ];
        let full: JobRequest = serde_json::from_value(serde_json::json!({
            "base": "origin/main", "semantic": true
        }))
        .unwrap();
        assert_eq!(
            argv(&full),
            [
                &head[..],
                &[
                    "--models",
                    "/p/models",
                    "--semantic",
                    "--seed-from-head",
                    "--",
                    "origin/main"
                ]
            ]
            .concat()
        );
        let plain = JobRequest::default();
        assert_eq!(
            argv(&plain),
            [&head[..], &["--models", "/p/models", "--seed-from-head"]].concat()
        );
        let off: JobRequest =
            serde_json::from_value(serde_json::json!({ "semantic": false })).unwrap();
        assert_eq!(argv(&off), argv(&plain));
    }

    /// The diff child carries `GIT_OPTIONAL_LOCKS=0` on its own `Command`, so
    /// every git it starts inherits it. No other kind gets it, and this
    /// process does not.
    #[test]
    fn diff_job_child_carries_git_optional_locks_zero() {
        let env_named = |kind: JobKind, name: &'static str| {
            let cmd = job_subprocess_command(
                std::path::PathBuf::from("/bin/rocky"),
                kind,
                Some(std::path::Path::new("/p/rocky.toml")),
                &JobProjectDirs::default(),
                std::path::Path::new("/p/state.redb"),
                &JobRequest::default(),
                None,
            );
            cmd.as_std()
                .get_envs()
                .find(|(key, _)| *key == name)
                .and_then(|(_, value)| value.map(|v| v.to_string_lossy().into_owned()))
        };
        for name in ["GIT_NO_LAZY_FETCH", "ROCKY_TRACE_DISABLE"] {
            assert_eq!(
                env_named(JobKind::Diff, name).as_deref(),
                Some("1"),
                "{name}"
            );
            assert_eq!(env_named(JobKind::Ci, name), None, "{name}");
            assert!(std::env::var_os(name).is_none(), "{name} set process-wide");
        }
        let env_of = |kind: JobKind| {
            let cmd = job_subprocess_command(
                std::path::PathBuf::from("/bin/rocky"),
                kind,
                Some(std::path::Path::new("/p/rocky.toml")),
                &JobProjectDirs::default(),
                std::path::Path::new("/p/state.redb"),
                &JobRequest::default(),
                None,
            );
            cmd.as_std()
                .get_envs()
                .find(|(key, _)| *key == "GIT_OPTIONAL_LOCKS")
                .and_then(|(_, value)| value.map(|v| v.to_string_lossy().into_owned()))
        };
        assert_eq!(env_of(JobKind::Diff).as_deref(), Some("0"));
        assert_eq!(env_of(JobKind::Ci), None);
        assert_eq!(env_of(JobKind::Run), None);
        assert!(std::env::var_os("GIT_OPTIONAL_LOCKS").is_none());
    }

    /// A field the diff job does not take is refused, not ignored: a
    /// `working_tree` that answered `202` would run a `HEAD` diff in silence.
    #[tokio::test]
    async fn diff_route_refuses_a_field_it_does_not_take() {
        let dir = tempfile::tempdir().unwrap();
        let (root, config, state_path) = promote_gate_project(dir.path(), "");
        let state = pinned_server(root.join("models"), Some(config), &state_path);
        let base = spawn_router(state.clone()).await;
        let resp = reqwest::Client::new()
            .post(format!("{base}/api/v1/jobs/diff"))
            .json(&serde_json::json!({ "working_tree": true }))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 400);
        let envelope: ErrorEnvelope = resp.json().await.unwrap();
        assert_eq!(envelope.code, "bad_request");
        assert!(
            envelope.message.contains("working_tree"),
            "{}",
            envelope.message
        );
        assert_eq!(state.diff_permit.running_job(), None);
    }

    /// An invalid `rocky.toml` reports its line and column, never the quoted
    /// source line, and names no absolute path, in every check that repeats it.
    #[tokio::test]
    async fn doctor_route_drops_the_source_line_and_the_absolute_path() {
        let dir = tempfile::tempdir().unwrap();
        let (root, config, state_path) = promote_gate_project(dir.path(), "");
        std::fs::write(
            &config,
            "[adapter]\ntype = \"duckdb\"\n\n[[hook.on_pipeline_start]]\n\
             command = \"curl -H 'Bearer ERRSECRET1'\n",
        )
        .unwrap();
        let state = pinned_server(root.join("models"), Some(config), &state_path);
        let base = spawn_router(state).await;
        let resp = reqwest::get(format!("{base}/api/v1/doctor")).await.unwrap();
        assert_eq!(resp.status(), 200);
        let body = resp.text().await.unwrap();
        assert!(body.contains("line 5"), "{body}");
        assert!(!body.contains("ERRSECRET1"), "{body}");
        let root_text = root.to_string_lossy();
        assert!(!body.contains(root_text.as_ref()), "{body}");
        let canonical = std::fs::canonicalize(&root).unwrap();
        assert!(
            !body.contains(canonical.to_string_lossy().as_ref()),
            "{body}"
        );
    }

    /// The local doctor writes nothing: not the spool's sentinel, which
    /// `count_corrupt` would create, and not any other file.
    #[tokio::test]
    async fn doctor_route_writes_no_file() {
        let dir = tempfile::tempdir().unwrap();
        let (root, config, state_path) = promote_gate_project(dir.path(), "");
        let spool = root.join(".rocky").join("pending-demands");
        std::fs::create_dir_all(&spool).unwrap();
        let state = pinned_server(root.join("models"), Some(config), &state_path);
        wait_compiled(&state).await;
        let base = spawn_router(state).await;
        let before = tree_snapshot(dir.path());
        let resp = reqwest::get(format!("{base}/api/v1/doctor")).await.unwrap();
        assert_eq!(resp.status(), 200);
        let body: serde_json::Value = resp.json().await.unwrap();
        assert!(
            body["checks"]
                .as_array()
                .unwrap()
                .iter()
                .any(|c| c["name"] == "spool"),
            "the spool check must have run: {body}"
        );
        assert!(!spool.join(".spool-sentinel").exists());
        assert_eq!(
            before.keys().collect::<Vec<_>>(),
            tree_snapshot(dir.path()).keys().collect::<Vec<_>>(),
            "the doctor route created a file"
        );
    }

    /// The diff job takes `base` and `semantic` only. Every other `JobRequest`
    /// field is `400`, and the message names it, so a body meant for another
    /// job never runs a whole-project diff.
    #[tokio::test]
    async fn diff_route_refuses_every_field_but_base_and_semantic() {
        let dir = tempfile::tempdir().unwrap();
        let (root, config, state_path) = promote_gate_project(dir.path(), "");
        let state = pinned_server(root.join("models"), Some(config), &state_path);
        let base = spawn_router(state.clone()).await;
        for field in [
            "filter",
            "pipeline",
            "model",
            "plan_id",
            "expect_spec_digest",
            "principal",
            "scope",
            "reason",
            "name",
            "table",
            "catalog",
        ] {
            let resp = reqwest::Client::new()
                .post(format!("{base}/api/v1/jobs/diff"))
                .json(&serde_json::json!({ field: "x" }))
                .send()
                .await
                .unwrap();
            assert_eq!(resp.status(), 400, "{field}");
            let envelope: ErrorEnvelope = resp.json().await.unwrap();
            assert!(
                envelope.message.contains(field),
                "{field}: {}",
                envelope.message
            );
        }
        assert_eq!(state.diff_permit.running_job(), None);
    }

    /// A state store outside the project, held by another handle, is reported
    /// by file name only: the absolute path is not served.
    #[tokio::test]
    async fn doctor_route_hides_a_state_path_outside_the_project() {
        let dir = tempfile::tempdir().unwrap();
        let (root, config, _inside) = promote_gate_project(dir.path(), "");
        let outside_dir = dir.path().join("elsewhere");
        std::fs::create_dir_all(&outside_dir).unwrap();
        let outside = outside_dir.join("outside-state.redb");
        let state = pinned_server(root.join("models"), Some(config), &outside);
        let base = spawn_router(state).await;
        let holder = rocky_core::state::StateStore::open(&outside).expect("hold the store");
        let body = reqwest::get(format!("{base}/api/v1/doctor"))
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        assert!(body.contains("Cannot open state store"), "{body}");
        assert!(body.contains("outside-state.redb"), "{body}");
        assert!(!body.contains("elsewhere"), "{body}");
        let canonical = std::fs::canonicalize(&outside_dir).unwrap();
        assert!(
            !body.contains(canonical.to_string_lossy().as_ref()),
            "{body}"
        );
        drop(holder);
    }

    /// Doctor text outside the config error still loses its quoted values,
    /// and the redacted config error keeps the key path its own backticks
    /// quote (#2846 review 4).
    #[test]
    fn doctor_scrub_hides_quoted_values_outside_the_config_error() {
        use crate::commands::{DoctorOutput, HealthCheck, HealthStatus};
        const MARK: &str = "DOCVALMARK2846";
        let dir = tempfile::tempdir().unwrap();
        let (_root, config, state_path) = promote_gate_project(dir.path(), "");
        std::fs::write(
            &config,
            format!("[adapter]\ntype = \"duckdb\"\n\n[branch.approval]\nrequired = \"{MARK}\"\n"),
        )
        .unwrap();
        let error =
            rocky_core::config::load_rocky_config(&config).expect_err("a string is not a bool");
        assert!(error.to_string().contains(MARK), "control: {error}");
        let check = |name: &str, message: String| HealthCheck {
            name: name.into(),
            status: HealthStatus::Critical,
            message,
            duration_ms: 0,
            details: vec![("value".into(), format!("set to '{MARK}'"))],
        };
        let output = DoctorOutput {
            command: "doctor".into(),
            overall: "critical".into(),
            checks: vec![
                check("config", format!("Config invalid: {error} (was '{MARK}')")),
                check("adapters", format!("adapter refused \"{MARK}\"")),
            ],
            suggestions: vec![format!("check `{MARK}`")],
        };
        let output = scrub_doctor_output(output, &config, &state_path);
        let body = serde_json::to_string(&output).unwrap();
        assert!(!body.contains(MARK), "{body}");
        let message = &output.checks[0].message;
        assert!(
            message.starts_with(&format!("Config invalid: {}", error.redacted_message())),
            "{message}"
        );
        assert!(
            message.contains("in `branch.approval.required`"),
            "{message}"
        );
    }

    /// Three error shapes that echo a config value (a wrong type, an unknown
    /// variant, an unsupported pipeline type) reach neither the doctor route
    /// nor the `config_invalid` body with the planted value in it.
    #[tokio::test]
    async fn config_value_echoes_never_reach_an_http_body() {
        for (shape, text, token) in [
            (
                "invalid type",
                "[adapter]\ntype = \"databricks\"\nhost = \"h\"\ntoken = 99887766\n",
                "99887766",
            ),
            (
                "unknown variant",
                "[adapter]\ntype = \"duckdb\"\n\n[state]\nbackend = \"SECRETVARIANT7\"\n",
                "SECRETVARIANT7",
            ),
            (
                "unsupported type",
                "[adapter]\ntype = \"duckdb\"\n\n[pipeline.p]\ntype = \"SECRETTYPE7\"\n",
                "SECRETTYPE7",
            ),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let (root, config, state_path) = promote_gate_project(dir.path(), "");
            std::fs::write(&config, text).unwrap();
            let state = pinned_server(root.join("models"), Some(config), &state_path);
            let base = spawn_router(state).await;
            for path in ["/api/v1/doctor", "/api/v1/hooks"] {
                let body = reqwest::get(format!("{base}{path}"))
                    .await
                    .unwrap()
                    .text()
                    .await
                    .unwrap();
                assert!(!body.contains(token), "{shape} {path}: {body}");
            }
        }
    }

    const LOAD_MARKER: &str = "MARKERVALUE7731";

    /// A transformation project with one model, `m`, a product spec `m` and a
    /// state store.
    fn marker_project(dir: &std::path::Path) -> (PathBuf, PathBuf, PathBuf) {
        let (root, config, state_path) = promote_gate_project(dir, "");
        std::fs::create_dir_all(root.join("products")).unwrap();
        std::fs::write(
            root.join("products/m.toml"),
            "[product]\nname = \"m\"\nintent = \"one row\"\ndeliver_by = \"0 6 * * *\"\n\
             timezone = \"UTC\"\n\n[product.source]\ntables = [\"c.s.src\"]\n",
        )
        .unwrap();
        std::fs::write(root.join("models/m.sql"), "SELECT 1 AS id\n").unwrap();
        std::fs::write(
            root.join("models/m.toml"),
            "name = \"m\"\n\n[target]\ncatalog = \"c\"\nschema = \"s\"\ntable = \"m\"\n",
        )
        .unwrap();
        drop(rocky_core::state::StateStore::open(&state_path).unwrap());
        (root, config, state_path)
    }

    /// Every safe route and `POST /api/v1/compile` whose body holds the marker.
    async fn routes_quoting_the_marker(state: Arc<ServerState>, pipeline: &str) -> Vec<String> {
        state.recompile().await;
        let base = spawn_router(state).await;
        let client = reqwest::Client::new();
        let mut quoting = Vec::new();
        for route in api_v1_routes() {
            let Some(path) = route.strip_prefix("GET ") else {
                continue;
            };
            let path = path
                .replace("{name}", "m")
                .replace("{plan_id}", &"a".repeat(64))
                .replace("{id}", "1")
                .replace("{subject}", "s1")
                .replace("{column}", "id")
                .replace("{pipeline}", pipeline);
            // A route that needs a query value answers `400` before it loads
            // the config unless the sweep fills it in.
            let path = match path.as_str() {
                "/api/v1/estimate" => format!("{path}?model=m&pipeline={pipeline}"),
                "/api/v1/freshness" => format!("{path}?pipeline={pipeline}"),
                _ => path,
            };
            let body = client
                .get(format!("{base}{path}"))
                .send()
                .await
                .unwrap()
                .text()
                .await
                .unwrap();
            if body.contains(LOAD_MARKER) {
                quoting.push(format!("GET {path}: {body}"));
            }
        }
        let body = client
            .post(format!("{base}/api/v1/compile"))
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        if body.contains(LOAD_MARKER) {
            quoting.push(format!("POST /api/v1/compile: {body}"));
        }
        quoting
    }

    /// A config that does not load must not have its values quoted back, on
    /// any safe route or on `POST /api/v1/compile`. Each shape puts a marker
    /// where an error message would quote it.
    #[tokio::test]
    async fn load_errors_do_not_quote_config_values() {
        let marker = LOAD_MARKER;
        let duckdb = "[adapter]\ntype = \"duckdb\"\n\n";
        let mut quoting = Vec::new();
        for (shape, text) in [
            ("syntax", format!("{duckdb}token = \"{marker}\n")),
            (
                "invalid type",
                format!("{duckdb}[branch.approval]\nrequired = \"{marker}\"\n"),
            ),
            (
                "escaped quote",
                format!("{duckdb}[branch.approval]\nrequired = \"a\\\"{marker}\"\n"),
            ),
            (
                "unknown variant",
                format!("{duckdb}[state]\nbackend = \"{marker}\"\n"),
            ),
            (
                "unsupported type",
                format!("{duckdb}[pipeline.p]\ntype = \"{marker}\"\n"),
            ),
            (
                "multi-line value with an expected part",
                format!("{duckdb}[state]\nbackend = \"\"\"x, expected {marker}\nfoo\"\"\"\n"),
            ),
            (
                "placeholder that is not a name",
                format!("{duckdb}[state]\nbackend = \"${{{marker} x}}\"\n"),
            ),
            (
                "placeholder with a comma in the hint",
                format!(
                    "{duckdb}[branch.approval]\n\
                     required = \"${{KEYMARK_SET_2846:-qq}}${{PATH, {marker}:-zz}}\"\n"
                ),
            ),
            (
                "validation, single quote",
                format!("{duckdb}{}", attach_with(&format!("ab'{marker} host=db"))),
            ),
            (
                "validation, double quote",
                format!(
                    "{duckdb}{}",
                    attach_with(&format!("ab\\\"{marker} host=db"))
                ),
            ),
            (
                "validation, backtick",
                format!("{duckdb}{}", attach_with(&format!("ab`{marker} host=db"))),
            ),
            (
                "literal string with a double quote",
                format!(
                    "[adapter]\ntype = \"databricks\"\nhost = \"h\"\nhttp_path = \"p\"\n\
                     token = \"t\"\ntimeout_secs = 'ab\"{marker} tail'\n"
                ),
            ),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let (root, config, state_path) = marker_project(dir.path());
            std::fs::write(&config, &text).unwrap();
            assert!(
                rocky_core::config::load_rocky_config(&config).is_err(),
                "{shape}: the fixture must not load"
            );
            let state = pinned_server(root.join("models"), Some(config), &state_path);
            // The control: the error is still reported, with its position or
            // key path.
            state.recompile().await;
            let base = spawn_router(Arc::clone(&state)).await;
            let project: serde_json::Value = reqwest::get(format!("{base}/api/v1/project"))
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            let reason = project["config_error"].as_str().unwrap_or_default();
            assert!(!reason.is_empty(), "{shape}: {project}");
            if shape == "invalid type" {
                assert!(reason.contains("in `branch.approval.required`"), "{reason}");
                assert!(reason.contains("expected a boolean"), "{reason}");
            }
            if shape == "syntax" {
                assert!(reason.contains("line 4, column"), "{reason}");
            }
            if shape.starts_with("multi-line") {
                assert!(reason.contains("unknown variant"), "{reason}");
            }
            if shape.starts_with("validation") {
                assert!(reason.contains("adapter 'default': attach"), "{reason}");
            }
            for found in routes_quoting_the_marker(state, "p").await {
                quoting.push(format!("[{shape}] {found}"));
            }
        }
        assert!(quoting.is_empty(), "{}", quoting.join("\n\n"));
    }

    /// A product budget with a `[schedule].timezone` that is no IANA name: the
    /// config loads, and the cost error served for the product does not quote
    /// the value.
    #[tokio::test]
    async fn a_bad_timezone_is_not_quoted_in_the_product_cost_error() {
        let dir = tempfile::tempdir().unwrap();
        let (root, config, state_path) = marker_project(dir.path());
        std::fs::write(
            root.join("products/m.toml"),
            "[product]\nname = \"m\"\nintent = \"one row\"\ndeliver_by = \"0 6 * * *\"\n\
             timezone = \"UTC\"\n\n[product.source]\ntables = [\"c.s.src\"]\n\n\
             [product.output]\nmodel = \"m\"\ngrain = [\"id\"]\n\
             columns = [ { name = \"id\", type = \"Int64\", nullable = false } ]\n\n\
             [product.trust]\nagent = \"propose_only\"\n",
        )
        .unwrap();
        let mut text = std::fs::read_to_string(&config).unwrap();
        text.push_str(&format!(
            "\n[schedule]\ntimezone = \"{LOAD_MARKER}\"\n\n\
             [product_budget.m]\nmax_usd = 1\n"
        ));
        std::fs::write(&config, &text).unwrap();
        assert!(
            rocky_core::config::load_rocky_config(&config).is_ok(),
            "control: the config loads"
        );
        let state = pinned_server(root.join("models"), Some(config), &state_path);
        state.recompile().await;
        let base = spawn_router(state).await;
        let body = reqwest::get(format!("{base}/api/v1/products/m"))
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        assert!(body.contains(COST_MONTH_ERROR_TEXT), "control: {body}");
        assert!(!body.contains(LOAD_MARKER), "{body}");
    }

    /// The same bad timezone on `GET /api/v1/cost/month`, with and without
    /// `?month`: the `500` body does not quote it.
    #[tokio::test]
    async fn a_bad_timezone_is_not_quoted_by_the_cost_month_route() {
        let dir = tempfile::tempdir().unwrap();
        let (root, config, state_path) = marker_project(dir.path());
        let mut text = std::fs::read_to_string(&config).unwrap();
        text.push_str(&format!("\n[schedule]\ntimezone = \"{LOAD_MARKER}\"\n"));
        std::fs::write(&config, &text).unwrap();
        assert!(
            rocky_core::config::load_rocky_config(&config).is_ok(),
            "control: the config loads"
        );
        let state = pinned_server(root.join("models"), Some(config), &state_path);
        state.recompile().await;
        let base = spawn_router(state).await;
        for query in ["", "?month=2026-10"] {
            let resp = reqwest::get(format!("{base}/api/v1/cost/month{query}"))
                .await
                .unwrap();
            let status = resp.status();
            let body = resp.text().await.unwrap();
            assert_eq!(status, 500, "control {query}: {body}");
            assert!(
                body.contains("not an IANA time zone name"),
                "{query}: {body}"
            );
            assert!(!body.contains(LOAD_MARKER), "{query}: {body}");
        }
    }

    /// A config that loads but that the adapters refuse: the sample route's
    /// `config_error` names no value from it.
    #[tokio::test]
    async fn an_adapter_refusal_does_not_quote_config_values() {
        let dir = tempfile::tempdir().unwrap();
        let (root, config, state_path) = marker_project(dir.path());
        let text = std::fs::read_to_string(&config).unwrap().replacen(
            "type = \"duckdb\"\n",
            &format!("type = \"duckdb\"\npath = \"/nonexistent-dir/{LOAD_MARKER}/c.duckdb\"\n"),
            1,
        );
        std::fs::write(&config, &text).unwrap();
        assert!(
            rocky_core::config::load_rocky_config(&config).is_ok(),
            "control: the config loads"
        );
        let state = pinned_server(root.join("models"), Some(config), &state_path);
        state.recompile().await;
        let base = spawn_router(Arc::clone(&state)).await;
        let rows = reqwest::get(format!("{base}/api/v1/models/m/rows"))
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        assert!(rows.contains("config_error"), "control: {rows}");
        let quoting = routes_quoting_the_marker(state, "main").await;
        assert!(quoting.is_empty(), "{}", quoting.join("\n\n"));
    }

    /// A model error that is not a config error, on a warehouse read route,
    /// does not quote the value either.
    #[tokio::test]
    async fn a_model_error_on_a_read_route_does_not_quote_the_value() {
        let dir = tempfile::tempdir().unwrap();
        let (root, config, state_path) = marker_project(dir.path());
        std::fs::write(
            root.join("models/m.toml"),
            format!(
                "name = \"m\"\nretention = \"{LOAD_MARKER}\"\n\n\
                 [target]\ncatalog = \"c\"\nschema = \"s\"\ntable = \"m\"\n"
            ),
        )
        .unwrap();
        let state = pinned_server(root.join("models"), Some(config), &state_path);
        state.recompile().await;
        let base = spawn_router(state).await;
        for path in ["estimate?model=m", "freshness"] {
            let resp = reqwest::get(format!("{base}/api/v1/{path}")).await.unwrap();
            let status = resp.status();
            let body = resp.text().await.unwrap();
            assert!(!body.contains(LOAD_MARKER), "{path} [{status}]: {body}");
        }
    }

    /// A DuckLake attach block whose `metadata_path` is `value`.
    fn attach_with(value: &str) -> String {
        format!(
            "path = \"c.duckdb\"\n\n[[adapter.attach]]\ntype = \"ducklake\"\nalias = \"lake\"\n\
             metadata_path = \"postgres:dbname=meta {value}\"\n"
        )
    }

    /// The same rule for a model file that does not load, whose reason
    /// reaches `compile_error`.
    #[tokio::test]
    async fn model_load_errors_do_not_quote_config_values() {
        let marker = LOAD_MARKER;
        let mut quoting = Vec::new();
        for (file, text) in [
            ("m.toml", format!("name = \"{marker}\n")),
            (
                "m.toml",
                format!("name = \"m\"\ndepends_on = \"{marker}\"\n"),
            ),
            ("_defaults.toml", format!("name = \"{marker}\n")),
            (
                "m.toml",
                format!("name = \"m\"\ndescription = \"${{{marker} x}}\"\n"),
            ),
            (
                "m.toml",
                format!("name = \"m\"\n\n[strategy]\ntype = \"\"\"x, expected {marker}\ny\"\"\"\n"),
            ),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let (root, config, state_path) = marker_project(dir.path());
            std::fs::write(root.join("models").join(file), &text).unwrap();
            let state = pinned_server(root.join("models"), Some(config), &state_path);
            for found in routes_quoting_the_marker(state, "main").await {
                quoting.push(format!("[{file}: {text:?}] {found}"));
            }
        }
        assert!(quoting.is_empty(), "{}", quoting.join("\n\n"));
    }

    /// A schedule that does not resolve names no config value.
    #[tokio::test]
    async fn schedule_errors_do_not_quote_config_values() {
        let dir = tempfile::tempdir().unwrap();
        let (root, config, state_path) = marker_project(dir.path());
        let text = std::fs::read_to_string(&config).unwrap();
        std::fs::write(
            &config,
            format!("{text}\n[pipeline.main.schedule]\ncron = \"{LOAD_MARKER}\"\n"),
        )
        .unwrap();
        let state = pinned_server(root.join("models"), Some(config), &state_path);
        let base = spawn_router(state).await;
        let body = get_retrying_on_busy(&format!("{base}/api/v1/schedule"))
            .await
            .text()
            .await
            .unwrap();
        assert!(body.contains("cron"), "{body}");
        assert!(!body.contains(LOAD_MARKER), "{body}");
    }

    /// The webhook and the promote gate load the config on a request.
    #[tokio::test]
    async fn request_time_config_loads_do_not_quote_config_values() {
        let broken = format!("[adapter]\ntype = \"duckdb\"\ntoken = \"{LOAD_MARKER}\n");

        let (state, dir) = webhook_state(None, true, 100.0);
        std::fs::write(dir.path().join("rocky.toml"), &broken).unwrap();
        let base = spawn_router(state).await;
        let webhook = reqwest::Client::new()
            .post(format!("{base}/api/v1/hooks/trigger/raw"))
            .body("x")
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        assert!(webhook.contains("config load failed"), "{webhook}");

        let dir = tempfile::tempdir().unwrap();
        let (root, config, state_path) = marker_project(dir.path());
        std::fs::write(&config, &broken).unwrap();
        let state = pinned_server(root.join("models"), Some(config), &state_path);
        let gate = gate_job_against_project(
            JobKind::Promote,
            &state,
            &serde_json::from_value(serde_json::json!({})).unwrap(),
        )
        .await
        .expect_err("the config does not load");
        assert_eq!(gate.envelope.code, "project_read_failed");

        for body in [webhook, gate.envelope.message] {
            assert!(!body.contains(LOAD_MARKER), "{body}");
        }
    }

    /// A job that fails on a config that does not load reports the redacted
    /// load error, whatever its child printed. With a config that loads, the
    /// child's own error stays.
    #[tokio::test]
    async fn a_failed_job_error_does_not_quote_config_values() {
        let dir = tempfile::tempdir().unwrap();
        let (_root, config, _state) = marker_project(dir.path());
        for text in [
            format!(
                "[adapter]\ntype = \"duckdb\"\n\n[branch.approval]\nrequired = \"{LOAD_MARKER}\"\n"
            ),
            format!(
                "[adapter]\ntype = \"duckdb\"\n{}",
                attach_with(&format!("ab'{LOAD_MARKER}"))
            ),
        ] {
            std::fs::write(&config, &text).unwrap();
            let raw = rocky_core::config::load_rocky_config(&config)
                .expect_err("the fixture must not load")
                .to_string();
            assert!(raw.contains(LOAD_MARKER), "control: {raw}");
            let stderr = format!("Error: {raw}\n\nCaused by:\n    {raw}\n");
            let config_error = job_config_error(Some(config.clone())).await;
            let error = failed_job_message("run", &"exit status: 1", &stderr, config_error);
            assert!(!error.contains(LOAD_MARKER), "{error}");
            assert!(
                error.contains("`rocky run` exited with exit status: 1"),
                "{error}"
            );
        }

        // The server's loader forgives an unset placeholder and the child's
        // does not, so the child's stderr is the job's error. A placeholder
        // that is not a variable name is not shown there either.
        std::fs::write(
            &config,
            format!("[adapter]\ntype = \"duckdb\"\npath = \"${{{LOAD_MARKER} x}}\"\n"),
        )
        .unwrap();
        let raw = rocky_core::config::load_rocky_config(&config)
            .expect_err("the strict loader refuses an unset placeholder")
            .to_string();
        assert!(raw.contains(LOAD_MARKER), "control: {raw}");
        let stderr = format!("Error: failed to load config\n\nCaused by:\n    {raw}\n");
        let config_error = job_config_error(Some(config.clone())).await;
        let error = failed_job_message("run", &"exit status: 1", &stderr, config_error);
        assert!(!error.contains(LOAD_MARKER), "{error}");
        assert!(
            error.contains("an environment variable referenced in config is not set"),
            "{error}"
        );

        std::fs::write(&config, "[adapter]\ntype = \"duckdb\"\n").unwrap();
        assert_eq!(job_config_error(Some(config)).await, None);
        let stderr = "Error: the warehouse refused the query\n";
        assert_eq!(
            failed_job_message("run", &"exit status: 1", stderr, None),
            failed_job_error("run", &"exit status: 1", stderr)
        );
    }

    /// `GET /api/v1/doctor` runs the local set only: no `state_rw`,
    /// `state_concurrency` or `auth` check, and the ones it does run are there.
    #[tokio::test]
    async fn doctor_route_runs_only_the_local_checks() {
        let dir = tempfile::tempdir().unwrap();
        let (root, config, state_path) = promote_gate_project(dir.path(), "");
        let state = pinned_server(root.join("models"), Some(config), &state_path);
        let base = spawn_router(state).await;
        let resp = reqwest::get(format!("{base}/api/v1/doctor")).await.unwrap();
        assert_eq!(resp.status(), 200);
        let body: serde_json::Value = resp.json().await.unwrap();
        assert_eq!(body["command"], "doctor");
        let names: Vec<&str> = body["checks"]
            .as_array()
            .unwrap()
            .iter()
            .map(|c| c["name"].as_str().unwrap())
            .collect();
        for expected in ["config", "state", "state_schema", "adapters", "pipelines"] {
            assert!(names.contains(&expected), "{expected} missing: {names:?}");
        }
        for skipped in ["state_rw", "state_concurrency", "statement_timeout"] {
            assert!(!names.contains(&skipped), "{skipped} ran: {names:?}");
        }
        assert!(
            names.iter().all(|name| !name.starts_with("auth")),
            "an auth check ran: {names:?}"
        );
    }

    /// A state store another handle holds is a `warning` check in a `200`
    /// answer: never a `503`, never an error envelope.
    #[tokio::test]
    async fn doctor_route_reports_a_busy_state_store_as_a_warning() {
        let dir = tempfile::tempdir().unwrap();
        let (root, config, state_path) = promote_gate_project(dir.path(), "");
        let state = pinned_server(root.join("models"), Some(config), &state_path);
        let base = spawn_router(state).await;
        let holder = rocky_core::state::StateStore::open(&state_path).expect("hold the store");
        let resp = reqwest::get(format!("{base}/api/v1/doctor")).await.unwrap();
        assert_eq!(resp.status(), 200, "a busy store must not be a 503");
        let body: serde_json::Value = resp.json().await.unwrap();
        let check = body["checks"]
            .as_array()
            .unwrap()
            .iter()
            .find(|c| c["name"] == "state")
            .expect("the state check")
            .clone();
        assert_eq!(check["status"], "warning", "{body}");
        assert_ne!(body["overall"], "critical", "{body}");
        drop(holder);
    }

    /// A critical check is still a `200` report: the route returns the output
    /// struct and never exits the process, as `rocky doctor` does on exit `3`.
    #[tokio::test]
    async fn doctor_route_answers_200_with_a_critical_report_and_does_not_exit() {
        let dir = tempfile::tempdir().unwrap();
        let (root, config, state_path) = promote_gate_project(dir.path(), "");
        std::fs::write(&config, "this is = not [valid toml").unwrap();
        let state = pinned_server(root.join("models"), Some(config), &state_path);
        let base = spawn_router(state).await;
        let resp = reqwest::get(format!("{base}/api/v1/doctor")).await.unwrap();
        assert_eq!(resp.status(), 200);
        let body: serde_json::Value = resp.json().await.unwrap();
        assert_eq!(body["overall"], "critical", "{body}");
    }
}

#[cfg(test)]
mod concise_job_error_tests {
    use super::{JOB_ERROR_MAX_BYTES, concise_job_error};

    /// A child run with `RUST_LOG` writes tracing lines, JSON or `fmt`, with
    /// SQL and local paths in them. The job's `error` keeps only the final
    /// `Error:` block and its `Caused by:` chain.
    #[test]
    fn keeps_the_final_error_block_and_drops_tracing_lines() {
        let stderr = "\
{\"timestamp\":\"2026-10-08T10:00:00Z\",\"level\":\"DEBUG\",\"fields\":{\"sql\":\"SELECT 1\"}}
2026-10-08T10:00:00.000000Z DEBUG rocky_core: reading /home/me/.cargo/registry/src/x.rs
DEBUG rocky_core: SELECT * FROM secret_table
\u{1b}[2m2026-10-08T10:00:01Z\u{1b}[0m \u{1b}[34mINFO\u{1b}[0m compiled
Error: plan_models_changed: refusing to apply plan 'abc': models changed since this plan was made

Caused by:
    0: a model it runs was changed
{\"error_code\":\"TABLE_NOT_FOUND\",\"message\":\"no such table\"}
{\"level\":\"TRACE\",\"message\":\"shutdown\"}
";
        let error = concise_job_error(stderr).expect("an error");
        assert!(
            error.starts_with("Error: plan_models_changed"),
            "the error does not open with the final Error: line"
        );
        assert!(
            error.contains("Caused by:"),
            "the Caused by: chain was dropped"
        );
        assert!(
            error.contains("a model it runs was changed"),
            "the cause was dropped"
        );
        // A warehouse error body is JSON too, but not a tracing event: kept.
        assert!(
            error.contains("TABLE_NOT_FOUND"),
            "the warehouse error body was dropped"
        );
        for (i, leaked) in ["SELECT", ".cargo/registry", "DEBUG", "TRACE", "INFO"]
            .iter()
            .enumerate()
        {
            assert!(!error.contains(leaked), "probe {i} leaked into the error");
        }
    }

    /// Without an `Error:` line, the last ten non-tracing lines; with
    /// nothing at all, `None`; and the result is capped.
    #[test]
    fn falls_back_to_the_tail_and_caps_the_length() {
        let stderr: String = (0..15).map(|i| format!("line {i}\n")).collect();
        let error = concise_job_error(&stderr).unwrap();
        assert!(error.starts_with("line 5"), "{error}");
        assert!(error.ends_with("line 14"), "{error}");

        assert_eq!(concise_job_error("{\"level\":\"DEBUG\"}\n\n"), None);

        let long = format!("Error: {}", "é".repeat(JOB_ERROR_MAX_BYTES));
        let error = concise_job_error(&long).unwrap();
        assert!(
            error.len() <= JOB_ERROR_MAX_BYTES + '…'.len_utf8(),
            "{}",
            error.len()
        );
        assert!(error.ends_with('…'));
    }

    /// Backtrace lines, a panic's source location, absolute paths and
    /// registered secrets never reach the job's `error`.
    #[test]
    fn drops_backtraces_panic_locations_paths_and_secrets() {
        let secret = "CONCISE-PROBE-5d1c-SECRET-VALUE";
        rocky_core::secret_registry::register_substitution("ROCKY_CONCISE_PROBE", secret);
        let stderr = format!(
            "\
thread 'main' panicked at crates/rocky-cli/src/run.rs:12:5:
Error: failed to open '/Users/me/project/models/a.sql' with token {secret}

Caused by:
    0: C:\\Users\\me\\state.redb is locked
       at /rustc/abc/library/core/src/x.rs:1
       with ~/secret/thing
    1: see https://docs.example.com/a/b for help
"
        );
        let error = concise_job_error(&stderr).expect("an error");
        for (i, leaked) in [
            "/Users/me",
            "C:\\Users",
            "/rustc",
            "~/secret",
            "crates/rocky-cli",
            secret,
        ]
        .iter()
        .enumerate()
        {
            assert!(!error.contains(leaked), "probe {i} leaked into the error");
        }
        assert!(
            error.starts_with("Error: failed to open '<path>'"),
            "a quoted path is redacted"
        );
        assert!(
            error.contains("<path> is locked"),
            "a Windows path is redacted"
        );
        assert!(
            error.contains("https://docs.example.com/a/b"),
            "a URL is not a path"
        );

        // Other spellings of an absolute path.
        for (text, leaked) in [
            ("see file:///Users/me/x.sql", "/Users/me"),
            ("cwd:/home/me/project", "/home/me"),
            ("at C:/Users/me/x", "C:/Users"),
            ("share \\\\srv\\share\\x", "srv"),
        ] {
            let error = concise_job_error(&format!("Error: {text}")).expect("an error");
            assert!(!error.contains(leaked), "{leaked} leaked: {error}");
            assert!(error.contains("<path>"), "{error}");
        }
        for url in ["https://docs.example.com/a/b", "s3://bucket/key"] {
            let error = concise_job_error(&format!("Error: see {url}")).expect("an error");
            assert!(error.contains(url), "a URL is not a path: {error}");
        }

        // Without an `Error:` line, a line naming an absolute path is
        // dropped, and a panic keeps its message but not its location.
        let tail = "thread 'main' panicked at src/x.rs:1:2:\nboom\nreading /etc/passwd\n";
        let error = concise_job_error(tail).expect("an error");
        assert_eq!(error, "thread 'main' panicked:\nboom");
    }

    /// A REST path is not a file path, and an indented SQL line that opens
    /// with `with` is not a backtrace frame. Both are kept, so a failure
    /// without an `Error:` line still says what went wrong.
    #[test]
    fn keeps_rest_paths_and_indented_sql() {
        let stderr = "\
request to /api/2.0/sql/statements failed with 400
POST /v1/statements returned an error
    with cte as (
      select 1
    )
";
        let error = concise_job_error(stderr).expect("an error");
        for kept in [
            "/api/2.0/sql/statements",
            "/v1/statements",
            "    with cte as (",
        ] {
            assert!(error.contains(kept), "{kept} dropped: {error}");
        }
        assert!(!error.contains("<path>"), "{error}");
        let error = concise_job_error("Error: GET /api/2.1/jobs/list returned 403").unwrap();
        assert_eq!(error, "Error: GET /api/2.1/jobs/list returned 403");

        // A root alone, or a non-filesystem root, is not redacted. A container
        // working directory is.
        let error =
            concise_job_error("Error: /etc/ and /v2/x and /tmp/x and /app/rocky.toml").unwrap();
        assert_eq!(error, "Error: /etc/ and /v2/x and <path> and <path>");
    }

    /// Redaction fails closed: every absolute path of two or more segments
    /// is redacted, whatever directory it starts under, unless it is an API
    /// route or sits inside a non-`file` URL. Quoted paths are redacted. An
    /// indented `at <path>` frame is dropped with or without a line number;
    /// indented SQL is kept.
    #[test]
    fn redacts_every_absolute_path_but_api_routes_and_urls() {
        for (text, leaked) in [
            ("Error: open /work/x/y failed", "/work/x"),
            ("Error: open /scratch/a/b failed", "/scratch/a"),
            ("Error: open \"/home/u/x\" failed", "/home/u"),
            ("Error: open '/home/u/x' failed", "/home/u"),
            ("Error: open 'C:\\Users\\u\\x' failed", "Users"),
            ("Error: see file:///Users/u/x", "/Users/u"),
            ("Error: see FILE://host/share/x", "host/share"),
            ("Error: open \\\\?\\C:\\Users\\u\\x failed", "Users"),
            ("Error: open sqlite:///srv/u/x.db failed", "/srv/u"),
            ("Error: open DUCKDB:///srv/u/x.duckdb failed", "/srv/u"),
            ("Error: open /apis/u/x failed", "/apis/u"),
            ("Error: open /oauthx/u/x failed", "/oauthx/u"),
            ("Error: open /api2/u/x failed", "/api2/u"),
        ] {
            let error = concise_job_error(text).expect("an error");
            assert!(!error.contains(leaked), "{leaked:?} leaked: {error}");
            assert!(error.contains("<path>"), "{error}");
        }
        for kept in [
            "Error: POST /api/2.0/sql/statements returned 400",
            "Error: GET https://host/v1/x returned 500",
            "Error: GET https://host/home/u/x returned 500",
            "Error: GET /v3/jobs/run returned 500",
            "Error: GET /2.0/clusters/list returned 500",
            "Error: GET /1.2/contexts/create returned 500",
            "Error: GET /rest/api/latest returned 500",
            "Error: POST /oauth2/token returned 401",
            "Error: POST /sql/statements/x returned 400",
            "Error: POST /oauth/token returned 401",
            "Error: /etc/ alone is not a path",
            "Error: open sqlite://rel/x.db failed",
        ] {
            assert_eq!(concise_job_error(kept).as_deref(), Some(kept));
        }
        assert_eq!(
            concise_job_error("Error: open sqlite:///srv/u/x.db failed").as_deref(),
            Some("Error: open sqlite://<path> failed"),
            "the scheme is kept, the absolute file is redacted"
        );
        let stderr = "\
Error: boom
  at crates/x/src/y.rs
  at crates/x/src/y.rs:12
    with cte as (
    at time zone 'UTC'
";
        let error = concise_job_error(stderr).expect("an error");
        assert!(!error.contains("crates/x"), "{error}");
        assert!(error.contains("    with cte as ("), "{error}");
        assert!(error.contains("    at time zone 'UTC'"), "{error}");
    }

    /// A failed job's `error` is never empty: when cleaning leaves nothing,
    /// it says the job failed and to see the server log. So does an
    /// `errors[].error` that cleans to nothing.
    #[test]
    fn a_failed_job_error_is_never_empty() {
        let only_noise = "{\"level\":\"DEBUG\"}\n   at src/x.rs:1:2\n";
        let error = super::failed_job_error("apply", &"exit status: 1", only_noise);
        assert!(error.starts_with(super::JOB_FAILED_SEE_LOG), "{error}");
        assert!(
            error.contains("`rocky apply` exited with exit status: 1"),
            "{error}"
        );

        let error = super::failed_job_error("apply", &"exit status: 1", "Error: boom\n");
        assert_eq!(error, "Error: boom");

        let mut result = serde_json::json!({ "errors": [{ "error": "   at src/x.rs:1\n" }] });
        super::sanitize_result_errors(&mut result);
        assert_eq!(result["errors"][0]["error"], super::JOB_FAILED_SEE_LOG);
    }

    /// Each `errors[].error` in a job result goes through the same cleaning,
    /// so the UI's failure line carries no path or secret either.
    #[test]
    fn result_errors_are_sanitized_and_capped() {
        let secret = "RESULT-ERRORS-PROBE-77ab-VALUE";
        rocky_core::secret_registry::register_substitution("ROCKY_RESULT_ERRORS_PROBE", secret);
        let mut result = serde_json::json!({
            "errors": [
                { "asset_key": ["a"], "error": format!("bad {secret} at /home/me/x.sql\n   at src/y.rs:1") },
                { "asset_key": ["b"], "error": "x".repeat(5_000) },
                { "asset_key": ["c"] },
            ],
            "other": "/home/me/untouched",
        });
        super::sanitize_result_errors(&mut result);
        let first = result["errors"][0]["error"].as_str().unwrap();
        assert!(first.starts_with("bad "), "the message is kept");
        assert!(first.ends_with(" at <path>"), "the path is redacted");
        for (i, leaked) in [secret, "/home/me", "src/y.rs"].iter().enumerate() {
            assert!(!first.contains(leaked), "probe {i} leaked into the error");
        }
        let long = result["errors"][1]["error"].as_str().unwrap();
        assert!(long.len() <= JOB_ERROR_MAX_BYTES + '…'.len_utf8());
        assert_eq!(result["other"], "/home/me/untouched");
    }

    /// A freeze result's `notes` reach the browser, and the "NOT enforced"
    /// note names the config path, so they are cleaned like `errors`.
    #[test]
    fn freeze_result_notes_are_sanitized() {
        let mut result = serde_json::json!({
            "notes": [
                "freeze recorded but NOT enforced: no [policy] block configured in /home/me/proj/rocky.toml. Every seam short-circuits.",
                7,
            ],
            "scope": "/home/me/untouched",
        });
        super::sanitize_result_notes(&mut result);
        let note = result["notes"][0].as_str().unwrap();
        assert!(
            note.starts_with("freeze recorded but NOT enforced"),
            "{note}"
        );
        assert!(!note.contains("/home/me"), "the path is redacted: {note}");
        assert_eq!(result["notes"][1], 7);
        assert_eq!(result["scope"], "/home/me/untouched");
    }
}
