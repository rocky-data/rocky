//! Shared compiler state for the server and LSP.
//!
//! Holds the latest `CompileResult` behind a `RwLock`, recompiled
//! on file changes when watch mode is active.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;

use tokio::sync::RwLock;
use tracing::{debug, info, warn};

use rocky_compiler::compile::{CompileResult, CompilerConfig};
use rocky_core::dag_status::DagStatusStore;

use crate::auth::ServeToken;
use crate::redact::{without_config_values, without_parse_error_values};
use crate::schema_cache_throttle::SchemaCacheThrottle;

/// How long `GET /api/v1/models/{name}/rows` waits for a sample before
/// answering `504 sample_timeout`, unless [`ServerState::set_sample_timeout`]
/// changed it. The query itself may keep running past it: cancelling one is
/// adapter-specific and is not in this package, which the guide says plainly.
pub const DEFAULT_SAMPLE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

/// Shared deadline for reading `rocky.toml` on serve's background paths.
pub const CONFIG_READ_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);

/// What one [`ServerState::recompile`] invocation found: its own outcome,
/// not a re-read of the shared fields after the fact (#1823).
#[derive(Debug, Clone, Default)]
pub struct RecompileOutcome {
    /// Why the project config could not be read, when it could not. The
    /// compile still ran (#1625); the project-level checks were silent.
    pub config_error: Option<String>,
    /// Why the compile produced no result, when it did not. `None` means a
    /// result was published.
    pub compile_error: Option<String>,
}

/// Shared server state holding the latest compilation result.
pub struct ServerState {
    pub models_dir: PathBuf,
    /// Whether [`Self::models_dir`] was named explicitly (`serve --models`) or
    /// is just the conventional default.
    ///
    /// The compile and the DAG projection both read it. Without `--models`,
    /// [`Self::recompile`] compiles every transformation pipeline's own model
    /// set, the set the DAG draws (#2011); with it, that one directory.
    /// `GET /api/v1/dag` treats an explicit
    /// directory as a whole-project override, reading every transformation
    /// pipeline from it — the HTTP analogue of `rocky dag --models`. Applying
    /// that override to a *defaulted* path is what reproduced #1261 over HTTP:
    /// pipelines that declare their own model directories had them silently
    /// replaced by `models`, collapsing the graph. Defaults to `false`, so a
    /// state built by any constructor that does not name it keeps each
    /// pipeline's own directory — the non-overriding, more conservative read.
    pub models_dir_is_explicit: bool,
    pub contracts_dir: Option<PathBuf>,
    pub config_path: Option<PathBuf>,
    pub compile_result: RwLock<Option<CompileResult>>,
    /// Why the LAST compile produced no result, when it did not (#1823).
    ///
    /// `recompile` runs in the background and used to log a failed compile
    /// and carry on; `compile_result` then held either nothing or an earlier
    /// compile's result, and every reader of "no result" — `GET
    /// /api/v1/project`, the SPA — presented a project whose models cannot
    /// be read as clean: no diagnostics, `has_errors: false`. This is the
    /// third state beside "compiled clean" and "compiled with errors":
    /// "the compile did not complete", with its reason. Set by every
    /// failing exit of `recompile` (a compile error, a panicked compile
    /// task); cleared by a compile that produces a result.
    ///
    /// `compile_result` is cleared WITH it. A failed compile used to leave
    /// the previous compile's result in place, so the model, lineage and
    /// DAG routes went on serving models the project no longer has as
    /// current while the project route said the compile failed. "No
    /// result" now means no result: those routes answer `engine_not_ready`
    /// until a compile succeeds again. (The LSP is not a reason to keep it:
    /// it has its own compile state.)
    ///
    /// Written under [`Self::compile_gate`] and always in the order failure
    /// lock, then result lock. A reader that wants the pair one recompile
    /// published takes the failure read guard and HOLDS it while reading the
    /// result (the project route does): the writer needs the failure write
    /// lock first, so it waits, and the reader sees both old or both new.
    /// Reading the failure, releasing it, and then reading the result can
    /// pair an earlier failure with a newer result.
    pub compile_failure: RwLock<Option<String>>,
    /// A timed-out config read leaves the last compiled models intact, but
    /// the project route must still report why this recompile was skipped.
    pub config_read_failure: RwLock<Option<String>>,
    /// The permit lives in the blocking task, even after its caller times out.
    config_reads: Arc<tokio::sync::Semaphore>,
    /// Serialises [`Self::recompile`]: the constructor's background compile,
    /// the file watcher and concurrent `POST /api/v1/compile` requests all
    /// call it, and two compiles in flight at once could publish each
    /// other's outcome — one's failure recorded after the other's success
    /// cleared it, or the reverse. One at a time, and each returns its own
    /// [`RecompileOutcome`] rather than re-reading the shared fields.
    compile_gate: tokio::sync::Mutex<()>,
    /// Test hook: the first `recompile` on THIS state that finds it set
    /// signals `reached` and then waits on `hold` before publishing, so a
    /// test can have a second recompile queue behind the gate and observe
    /// the shared pair while a compile has finished but not yet published
    /// (#1823, round two). Taken on first use, so one invocation holds; per
    /// state, so no other test's compile can be caught by it.
    #[cfg(test)]
    pub(crate) publish_hold:
        std::sync::Mutex<Option<(Arc<tokio::sync::Notify>, Arc<tokio::sync::Notify>)>>,
    /// Latest DAG execution status, exposed at `GET /api/v1/dag/status`.
    pub dag_status: DagStatusStore,
    /// App-level single-mutating-job guard for the HTTP job model. A second
    /// `run`/`apply` submission while one holds it is rejected with
    /// `409 mutation_in_progress`. In-memory only — does not survive a restart
    /// (the redb advisory lock is the correctness backstop).
    pub mutation_permit: crate::jobs::MutationPermit,
    /// Single-flight slot for the read-only `diff` job. Separate from
    /// [`mutation_permit`](Self::mutation_permit) so a diff never blocks a run,
    /// and a run never blocks a diff.
    pub diff_permit: crate::jobs::MutationPermit,
    /// Fast in-memory cache of job records fronting the durable `jobs` state
    /// table, serving `GET /api/v1/jobs/{id}` without touching redb on the hot
    /// path. Repopulated lazily from redb after a restart.
    pub jobs: crate::jobs::JobRegistry,
    /// Cancel channels of the jobs this process launched and has not settled,
    /// read by `POST /api/v1/jobs/{id}/cancel` and by the shutdown path.
    pub job_cancels: crate::jobs::JobCancels,
    /// Bearer token required by the HTTP API auth middleware, together with
    /// the [`crate::auth::TokenScope`] it grants. `None` means "no auth"; in
    /// that mode `rocky_cli::api::serve` refuses to bind a non-loopback host.
    /// See [`crate::auth::require_bearer_token`].
    ///
    /// Secret and scope travel as one value so a scope can never be set
    /// without a token to attach it to.
    pub auth: Option<ServeToken>,
    /// The per-process key the `--ui` session cookie is derived with
    /// ([`crate::ui_session`]). Random at every start, never written
    /// anywhere, so a restart ends every browser session.
    pub ui_session_key: crate::ui_session::UiSessionKey,
    /// CORS allowlist passed to [`crate::auth::build_cors_layer`]. An
    /// empty list means same-origin only.
    pub allowed_origins: Vec<String>,
    /// An explicit `--state-path` override for this process, when one was given.
    /// `None` means "derive the conventional path from `models_dir`" — the
    /// historical behavior. Callers that resolve a state path themselves (the
    /// CLI's global flag) pass it here so every state-backed surface of the
    /// server — the job records AND the resident scheduler's cursors, claims,
    /// and child run history — agrees on one file instead of silently splitting
    /// across two.
    pub state_path: Option<PathBuf>,
    /// Webhook-ingress configuration, present only when `serve --scheduler` is
    /// active. `None` means the ingress route (`POST /api/v1/hooks/trigger/…`)
    /// answers `404` — a webhook can only be consumed by a resident reconciler,
    /// so ingress without one is disabled.
    pub webhook: Option<crate::webhook_ingress::WebhookIngress>,
    /// The browser UI (`rocky serve --ui`): its files. `None` means no UI
    /// routes.
    pub ui: Option<crate::ui::UiConfig>,
    /// The `Host`/`Origin` guard ([`crate::auth::require_known_host`]).
    /// `rocky serve` sets it on every loopback bind and on every `--ui` bind
    /// (#2322). `None` means no guard, which `rocky serve` leaves only on a
    /// non-loopback bind without `--ui`, where a token is required.
    pub host_guard: Option<crate::ui::HostGuard>,
    /// Server posture frozen at startup, served by `GET /api/v1/settings`.
    ///
    /// Carries only what is not already on this struct; `ui`, `allowed_origins`
    /// and the token scope are projected from the fields above instead, so
    /// there is no second copy of them to drift.
    pub settings: SettingsSnapshot,
    /// Per-session throttle for the "N sources hit" info log so it
    /// emits once per server start, not once per recompile. Keyed on
    /// `models_dir`, which stays constant.
    schema_cache_throttle: SchemaCacheThrottle,
    /// The one permit every state-store open in this process takes: the
    /// request-local reads, the job records, and the resident scheduler's tick.
    ///
    /// redb holds an exclusive `flock` on the store file for the life of a
    /// handle, and a concurrent open polls that lock a few times before it
    /// gives up with a busy error. Two of this process's own reads racing for
    /// the file therefore turned into `503 engine_busy` at two concurrent
    /// clients, and a scheduler tick under sustained reads gave up as
    /// `state_busy` (43 of 67 ticks at eight polling clients), before any
    /// other process was involved. Opens that go through this permit take
    /// turns instead of racing; the busy error is left to mean what it says,
    /// another process holding the store.
    pub store_access: Arc<tokio::sync::Semaphore>,
    /// Admission for `GET /api/v1/review/{plan_id}`: one review diff at a time.
    ///
    /// A diff is two compiles and a git read — local, bounded work, hundreds of
    /// milliseconds on a large project. A caller that finds it busy waits
    /// briefly rather than being refused, because a refusal for work that short
    /// is noise.
    pub review_diffs: Arc<tokio::sync::Semaphore>,
    /// Admission for `GET /api/v1/models/{name}/rows`: one warehouse sample at
    /// a time.
    ///
    /// Deliberately **separate** from [`Self::review_diffs`]. A sample is a
    /// warehouse round trip bounded only by a 30 second timeout; a diff is
    /// local and ends in milliseconds. Sharing one permit would let the slow
    /// class block the fast one — the shape that starved the scheduler behind
    /// the store queue. A caller that finds this one busy is refused at once
    /// with `Retry-After`, because queueing behind a possible 30 seconds is
    /// worse for it than a fast refusal.
    pub warehouse_samples: Arc<tokio::sync::Semaphore>,
    /// Admission for the single `rocky.toml` read behind
    /// `GET /api/v1/settings`: one at a time, and only until it succeeds once.
    ///
    /// Deliberately its own lane, like the two above. The read is normally
    /// microseconds, but `rocky.toml` is a path an operator controls: a FIFO or
    /// a stalled mount makes `read_to_string` never return, and `spawn_blocking`
    /// cannot be cancelled. Without admission control every concurrent settings
    /// request would occupy another blocking worker forever and starve
    /// unrelated `spawn_blocking` work — the state-store reads especially.
    /// One permit bounds that to a single stuck worker.
    pub settings_reads: Arc<tokio::sync::Semaphore>,
    /// The sample deadline, in milliseconds: [`DEFAULT_SAMPLE_TIMEOUT`]
    /// unless [`ServerState::set_sample_timeout`] changed it. An atomic
    /// rather than a constructor argument because the state is handed out as
    /// an `Arc` (and cloned into the initial compile) before a test can reach
    /// it (#1816).
    sample_timeout_ms: std::sync::atomic::AtomicU64,
}

/// A duration as whole milliseconds, saturating rather than truncating.
fn millis(duration: std::time::Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

/// Whether `ROCKY_WEBHOOK_SECRET` can actually sign a webhook, decided once at
/// server start.
///
/// The three values are chosen by **operator consequence**, not by error kind,
/// because that is the question the settings route answers: what happens if I
/// turn the scheduler on?
///
/// ```text
///   Present         -> scheduler starts; webhooks must carry a signature
///   Absent          -> scheduler starts; a loopback bind accepts UNSIGNED
///                      requests, a non-loopback bind answers 404
///   SetButUnusable  -> scheduler REFUSES to start (blank, or not valid UTF-8)
/// ```
///
/// `SetButUnusable` exists because the startup gate is two reads deep:
/// `webhook_secret_fail_closed` bails on a blank value, and the
/// `env_var_fail_closed` beneath it bails on `NotUnicode`. A probe written as
/// `std::env::var(..).ok()` would report a non-UTF-8 secret as `Absent` — the
/// display contradicting the gate it describes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum WebhookSecret {
    /// Set, non-blank, and valid UTF-8.
    Present,
    /// Not set at all.
    #[default]
    Absent,
    /// Set, but blank or not valid UTF-8 — `--scheduler` will refuse to start.
    SetButUnusable,
}

/// What happened when `rocky.toml` was read at server start.
///
/// Kept as its own field so a `null` `state_backend` is explainable: an absent
/// config and an unparsable one are different facts, and only the LSP
/// diagnostic surface distinguishes them today.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ConfigStatus {
    /// Read and parsed.
    Loaded,
    /// No `rocky.toml` — an ordinary fact about the project, not a failure.
    #[default]
    Absent,
    /// Present but could not be read or parsed.
    Unreadable,
}

/// The server-posture facts `GET /api/v1/settings` reports, frozen when the
/// process started.
///
/// Deliberately **plain primitives**, and deliberately NOT a `RockyConfig`.
/// `AdapterConfig`'s `Debug` prints its `.extra` map, which is unbounded
/// caller-supplied TOML, so anything that reaches this struct must be projected
/// field by field. Two fieldless enum labels are projected out of the config and
/// the config itself is dropped.
///
/// Only fields that are NOT already on [`ServerState`] live here. `ui`,
/// `allowed_hosts`, `allowed_origins` and the token's scope are read back off
/// the state itself, so there is no second copy to drift.
#[derive(Debug, Clone, Default)]
pub struct SettingsSnapshot {
    /// The host the listener binds. The same `String` `ServeConfig` carries, so
    /// the reported value cannot disagree with the bound one.
    pub bind_host: String,
    /// Whether `--scheduler` stood up a resident reconciler.
    ///
    /// Stored rather than derived from `webhook.is_some()`: those agree today
    /// only incidentally.
    pub scheduler: bool,
    /// Whether `ROCKY_WEBHOOK_SECRET` can sign a webhook. Captured even when the
    /// scheduler is off, via a probe that never bails.
    pub webhook_secret: WebhookSecret,
    /// The two `[state]` labels, resolved the FIRST time the settings route is
    /// asked and then fixed for the life of the process.
    ///
    /// Deliberately not resolved in `build_serve_state`. Everything else here
    /// is a flag or an env var, but these come from reading `rocky.toml`, and on
    /// a plain `rocky serve` nothing on the path to `TcpListener::bind` reads a
    /// file. (The initial compile reads the config, but on its own spawned
    /// task, so it does not gate the listener; and `--scheduler` without an
    /// explicit poll interval already reads it before binding.) Doing the read
    /// eagerly would put a blocking
    /// full-file read *on* that path, so a `rocky.toml` that is a FIFO or sits
    /// on a stalled mount would hang startup — a read-only settings route
    /// turning into the reason the server never binds. Ordinary loader errors
    /// are already tolerated; a read that never returns is not something
    /// tolerance can catch.
    ///
    /// Once resolved it never changes, so the document stays a snapshot rather
    /// than a live view.
    pub config_labels: std::sync::OnceLock<ConfigLabels>,
}

/// The `[state]` labels a settings document reports, and why they may be absent.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ConfigLabels {
    /// `[state] backend`. `None` when there was no readable config.
    pub state_backend: Option<rocky_core::config::StateBackend>,
    /// `[state] concurrency_control`. `None` on the same condition.
    pub concurrency_control: Option<rocky_core::config::ConcurrencyControl>,
    /// Why the two above may be `None`.
    pub config_status: ConfigStatus,
}

impl ServerState {
    /// The state store this server reads and writes: the explicit
    /// `--state-path` when one was given, else the conventional path derived
    /// from `models_dir`. Every state-backed surface goes through this one
    /// resolver, so the routes and the resident compile's schema cache cannot
    /// read two different files (#2279).
    pub fn resolved_state_path(&self) -> PathBuf {
        match &self.state_path {
            Some(explicit) => explicit.clone(),
            None => {
                let resolved = rocky_core::state::resolve_state_path(None, &self.models_dir);
                if let Some(ref w) = resolved.warning {
                    debug!(target: "rocky::state_path", "{w}");
                }
                resolved.path
            }
        }
    }

    /// How long the samples route waits before answering `504 sample_timeout`.
    pub fn sample_timeout(&self) -> std::time::Duration {
        std::time::Duration::from_millis(
            self.sample_timeout_ms
                .load(std::sync::atomic::Ordering::Relaxed),
        )
    }

    /// Change the sample deadline for every later request. Tests shorten it
    /// to watch the deadline fire; nothing in the server itself calls this.
    pub fn set_sample_timeout(&self, timeout: std::time::Duration) {
        self.sample_timeout_ms
            .store(millis(timeout), std::sync::atomic::Ordering::Relaxed);
    }

    /// Create new server state and perform initial compilation.
    ///
    /// Defaults to the LSP-style configuration (no token, empty CORS
    /// allowlist). Use [`ServerState::with_auth`] to attach a Bearer
    /// token + CORS allowlist before starting the HTTP server.
    pub fn new(
        models_dir: PathBuf,
        contracts_dir: Option<PathBuf>,
        config_path: Option<PathBuf>,
    ) -> Arc<Self> {
        Self::with_auth(
            models_dir,
            contracts_dir,
            config_path,
            None,
            Vec::new(),
            None,
        )
    }

    /// Create new server state with explicit auth + CORS configuration.
    ///
    /// `state_path` is an explicit `--state-path` override; `None` derives the
    /// conventional path from `models_dir` (see [`ServerState::state_path`]).
    pub fn with_auth(
        models_dir: PathBuf,
        contracts_dir: Option<PathBuf>,
        config_path: Option<PathBuf>,
        auth: Option<ServeToken>,
        allowed_origins: Vec<String>,
        state_path: Option<PathBuf>,
    ) -> Arc<Self> {
        Self::with_auth_and_webhook(
            models_dir,
            // Not an explicit `--models`: this constructor's callers (the LSP,
            // the scheduler, tests) point at a directory they derived, not one
            // a user named, so pipelines keep their own model directories.
            false,
            contracts_dir,
            config_path,
            auth,
            allowed_origins,
            state_path,
            None,
            None,
            None,
            // This constructor backs the LSP, the scheduler and tests — none of
            // which binds the HTTP server, so there is no posture to report.
            // `rocky serve` goes through `build_serve_state`, which always
            // builds a real snapshot.
            SettingsSnapshot::default(),
        )
    }

    /// [`ServerState::with_auth`] plus webhook-ingress configuration.
    ///
    /// `webhook` is `Some` only when `serve --scheduler` is active; without a
    /// resident reconciler there is nothing to consume a spooled demand, so the
    /// ingress route stays disabled (`404`).
    #[allow(clippy::too_many_arguments)]
    pub fn with_auth_and_webhook(
        models_dir: PathBuf,
        models_dir_is_explicit: bool,
        contracts_dir: Option<PathBuf>,
        config_path: Option<PathBuf>,
        auth: Option<ServeToken>,
        allowed_origins: Vec<String>,
        state_path: Option<PathBuf>,
        webhook: Option<crate::webhook_ingress::WebhookIngress>,
        ui: Option<crate::ui::UiConfig>,
        host_guard: Option<crate::ui::HostGuard>,
        settings: SettingsSnapshot,
    ) -> Arc<Self> {
        let state = Arc::new(Self {
            models_dir,
            models_dir_is_explicit,
            contracts_dir,
            config_path,
            state_path,
            webhook,
            ui,
            host_guard,
            settings,
            compile_result: RwLock::new(None),
            compile_failure: RwLock::new(None),
            config_read_failure: RwLock::new(None),
            config_reads: Arc::new(tokio::sync::Semaphore::new(1)),
            compile_gate: tokio::sync::Mutex::new(()),
            #[cfg(test)]
            publish_hold: std::sync::Mutex::new(None),
            dag_status: DagStatusStore::new(),
            mutation_permit: crate::jobs::MutationPermit::new(),
            diff_permit: crate::jobs::MutationPermit::new(),
            jobs: crate::jobs::JobRegistry::new(),
            job_cancels: crate::jobs::JobCancels::new(),
            auth,
            ui_session_key: crate::ui_session::UiSessionKey::generate(),
            allowed_origins,
            schema_cache_throttle: SchemaCacheThrottle::new(),
            store_access: Arc::new(tokio::sync::Semaphore::new(1)),
            review_diffs: Arc::new(tokio::sync::Semaphore::new(1)),
            warehouse_samples: Arc::new(tokio::sync::Semaphore::new(1)),
            settings_reads: Arc::new(tokio::sync::Semaphore::new(1)),
            sample_timeout_ms: std::sync::atomic::AtomicU64::new(millis(DEFAULT_SAMPLE_TIMEOUT)),
        });

        // Initial compile
        let rt_state = state.clone();
        tokio::spawn(async move {
            rt_state.recompile().await;
        });

        state
    }

    /// Recompile the project and update the stored result.
    ///
    /// Returns this invocation's own [`RecompileOutcome`]: the reason the
    /// project config could not be READ, when that is what happened (`None`
    /// covers both "it loaded" and "there is none" — a project with no
    /// `rocky.toml` is an ordinary project, not a failure), and the reason
    /// the compile produced no result, when it did not (#1823). Invocations
    /// are serialised on [`Self::compile_gate`], so the outcome a caller gets
    /// is the outcome of the compile it asked for, never a concurrent one's.
    ///
    /// `serve` keeps compiling on an unreadable config, which is a contract
    /// rather than an accident (#1625): a resident server watching a
    /// directory should not go dark because someone is mid-edit in
    /// `rocky.toml`. What it must not do is what it did — carry on silently,
    /// so a caller cannot tell "this project declares no masks" from "the
    /// file that declares them could not be parsed". The reason now rides
    /// out on a W013 diagnostic and on this return value.
    pub async fn recompile(&self) -> RecompileOutcome {
        let _one_at_a_time = self.compile_gate.lock().await;
        info!(models_dir = %self.models_dir.display(), "compiling project");

        // ONE read of `rocky.toml` for the whole recompile. It used to be
        // loaded twice — here and again inside the schema-cache loader —
        // and each copy decided independently what a broken config meant.
        // That per-caller decision is the defect #1625 is about, so there
        // is now one snapshot and one decision.
        let permit = match Arc::clone(&self.config_reads).try_acquire_owned() {
            Ok(permit) => permit,
            Err(_) => {
                let reason = "another rocky.toml read is still in progress".to_string();
                *self.config_read_failure.write().await = Some(reason.clone());
                return RecompileOutcome {
                    config_error: Some(reason.clone()),
                    compile_error: Some(reason),
                };
            }
        };
        let config_path = self.config_path.clone();
        let read = tokio::task::spawn_blocking(move || {
            let _permit = permit;
            rocky_core::config::load_optional_project_config(config_path.as_deref())
        });
        let project_config = match tokio::time::timeout(CONFIG_READ_TIMEOUT, read).await {
            Ok(Ok(config)) => {
                *self.config_read_failure.write().await = None;
                config
            }
            Ok(Err(e)) => {
                let reason = format!("the rocky.toml read task did not complete: {e}");
                warn!(error = %reason, "rocky.toml read failed");
                *self.config_read_failure.write().await = Some(reason.clone());
                return RecompileOutcome {
                    config_error: Some(reason.clone()),
                    compile_error: Some(reason),
                };
            }
            Err(_) => {
                let reason =
                    format!("reading rocky.toml did not finish within {CONFIG_READ_TIMEOUT:?}");
                warn!(error = %reason, "rocky.toml read failed");
                *self.config_read_failure.write().await = Some(reason.clone());
                return RecompileOutcome {
                    config_error: Some(reason.clone()),
                    compile_error: Some(reason),
                };
            }
        };

        let config_unreadable = match &project_config {
            // `Ok(None)` is "no rocky.toml", which is an ordinary fact
            // about the project rather than a failure to read one.
            Ok(_) => None,
            Err(e) => {
                let path = self
                    .config_path
                    .as_ref()
                    .map(|p| p.display().to_string())
                    .unwrap_or_else(|| "rocky.toml".to_string());
                warn!(error = %e, config = %path, "rocky.toml could not be read");
                // The reason is served over HTTP; the log line above keeps
                // the full report.
                let detail = without_config_values(&e.to_string());
                Some(format!("{path} could not be read: {detail}"))
            }
        };
        let project_config = project_config.ok().flatten();

        // Load cached source schemas so the server's hover/inlay-hint
        // surfaces typecheck against real warehouse types when the cache
        // is warm. Degrades to empty on cold cache, missing state.redb,
        // or `[cache.schemas] enabled = false`. See
        // `rocky-cli::source_schemas` for the CLI equivalent.
        let schema_cache_config = project_config
            .as_ref()
            .map(|c| c.cache.schemas.clone())
            .unwrap_or_default();
        let source_schemas = self.load_cached_source_schemas(schema_cache_config).await;

        // `[mask]` + `[classifications.allow_unmasked]` (W004) and the
        // `[freshness]` default bit (W005), mirroring the CLI compile path.
        // With no rocky.toml these come through empty and the checks stay
        // silent — matching standalone `rocky compile --models models/`.
        // With an UNREADABLE one they also come through empty, but that is
        // now reported rather than assumed equivalent.
        let (mask, allow_unmasked, project_freshness) = match &project_config {
            Some(cfg) => (
                cfg.mask.clone(),
                cfg.classifications.allow_unmasked.clone(),
                cfg.freshness.clone(),
            ),
            None => (Default::default(), Vec::new(), Default::default()),
        };

        let mut config = CompilerConfig {
            models_dir: self.models_dir.clone(),
            contracts_dir: self.contracts_dir.clone(),
            required_explicit_contract_model: None,
            source_schemas,
            mask,
            allow_unmasked,
            project_freshness,
            run_vars: rocky_core::run_vars::RunVars::new(),
            source_provenance: Default::default(),
            strict_contracts: false,
            preserve_authored_sql: false,
            external_dependencies: Default::default(),
            project: None,
            // Set in the compile task below: resolving reads every
            // pipeline's models from disk.
            target_dialects: Default::default(),
        };

        // The compile pass walks the model directory, parses every
        // `.rocky` / `.sql` file, and runs type-checking. On a non-trivial
        // project this is hundreds of milliseconds of CPU-bound work; if
        // we run it directly on the async runtime it stalls every other
        // task on this worker thread (HTTP handlers, the file watcher,
        // the LSP). Move it to the blocking pool. Mirrors the pattern at
        // `lsp.rs:468` (PR #263).
        //
        // The per-model-target checks of `rocky compile` run in the same
        // task: they load each pipeline's model set from disk.
        let gate_config = project_config.clone();
        let gate_config_path = self
            .config_path
            .clone()
            .unwrap_or_else(|| PathBuf::from("rocky.toml"));
        //
        // Which models: without an explicit `--models`, every transformation
        // pipeline's own model set, joined by name — the set `GET
        // /api/v1/dag` draws and `rocky dag` / `rocky run --dag` load (#2011).
        // Compiling only `models/` left a pipeline with `models =
        // "reporting/**"` drawn in the DAG and answered 404 by
        // `/api/v1/models/{name}`. It is ONE compile over the union, not one
        // per pipeline: a `depends_on` across pipelines only resolves to the
        // upstream model when both are in the same compile. An explicit
        // `--models`, or a project with no transformation pipeline, compiles
        // that one directory as before.
        let union_of_pipelines = !self.models_dir_is_explicit;
        let compile_result = match tokio::task::spawn_blocking(move || {
            // A loader refusal (a name shared across pipelines, a malformed
            // sidecar, a dangling models directory) must not take every model
            // route down: fall back to compiling `models_dir` alone, as
            // before the union, and carry the refusal out as a diagnostic.
            let mut load_error: Option<String> = None;
            // Each model's warehouse, from the resolver `rocky compile`
            // uses, so a `CAST` whose width differs between warehouses is
            // typed as the CLI types it (#2342).
            config.target_dialects = rocky_compiler::model_targets::target_dialects(
                gate_config.as_ref(),
                &gate_config_path,
            );
            let mut result = match gate_config
                .as_ref()
                .filter(|project| union_of_pipelines && has_transformation_pipeline(project))
                .map(|project| {
                    rocky_compiler::models_loader::load_transformation_models(
                        &gate_config_path,
                        project,
                    )
                }) {
                Some(Ok(loaded)) => {
                    let models =
                        rocky_compiler::models_loader::union_by_model_name(&loaded.by_pipeline);
                    let mut result =
                        rocky_compiler::compile::compile_preloaded_models(models, &config)
                            .map_err(|e| e.to_string())?;
                    if let Some(project) = &gate_config {
                        result.diagnostics.extend(missing_models_dir_diagnostics(
                            project,
                            &loaded.missing_roots,
                        ));
                    }
                    result
                }
                Some(Err(e)) => {
                    let reason = without_parse_error_values(&format!("{e:#}"));
                    // The fallback fails outright when `models/` is absent or
                    // holds no model ("no models found"). Serving nothing with
                    // the loader error buried in diagnostics would be a `200`
                    // with `count: 0`, so the loader error fails the compile
                    // (`engine_not_ready`) instead.
                    let fallback =
                        rocky_compiler::compile::compile(&config).map_err(|_| reason.clone())?;
                    load_error = Some(reason);
                    fallback
                }
                None => rocky_compiler::compile::compile(&config).map_err(|e| e.to_string())?,
            };
            if let Some(project) = &gate_config {
                crate::project_gates::apply_project_gates(
                    &mut result,
                    project,
                    &gate_config_path,
                    crate::project_gates::ModelSqlForm::Inlined,
                );
            }
            Ok::<_, String>((result, load_error))
        })
        .await
        {
            Ok(r) => r,
            Err(join_err) => {
                warn!(error = %join_err, "compile task join failed");
                let reason = format!("the compile task did not complete: {join_err}");
                self.publish_failure(reason.clone()).await;
                return RecompileOutcome {
                    config_error: config_unreadable,
                    compile_error: Some(reason),
                };
            }
        };

        #[cfg(test)]
        {
            let hold = self
                .publish_hold
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .take();
            if let Some((reached, hold)) = hold {
                reached.notify_one();
                hold.notified().await;
            }
        }

        match compile_result {
            Ok((mut result, load_error)) => {
                if let Some(reason) = load_error {
                    warn!(error = %reason, "pipeline models could not be loaded; compiling models/ alone");
                    result
                        .diagnostics
                        .push(rocky_compiler::diagnostic::Diagnostic::warning(
                            rocky_compiler::diagnostic::W014,
                            "rocky.toml",
                            format!(
                                "the transformation pipelines' models could not be loaded \
                                 ({reason}). /models shows only the models/ directory and /dag \
                                 answers an error until this is fixed."
                            ),
                        ));
                }
                // The compiler never saw the config, so it cannot raise
                // this itself. Attach W013 to the stored result so every
                // reader of `compile_result` — the diagnostics counts on
                // `GET /api/v1/meta`, the browser UI — sees that the
                // project-level checks were silent because the file could
                // not be parsed, not because the project declares nothing.
                if let Some(ref reason) = config_unreadable {
                    result
                        .diagnostics
                        .push(rocky_compiler::diagnostic::Diagnostic::warning(
                            rocky_compiler::diagnostic::W013,
                            "rocky.toml",
                            format!(
                                "{reason}. The models still compile, but the project-level \
                                 checks are silent: masking (W004), the project [freshness] \
                                 default (W005), and the cached warehouse schemas all came \
                                 through empty."
                            ),
                        ));
                }
                let model_count = result.project.model_count();
                let diag_count = result.diagnostics.len();
                let has_errors = result.has_errors;
                {
                    // Failure lock first, then result: the order every
                    // two-lock reader uses, so it sees both old or both new.
                    let mut failure = self.compile_failure.write().await;
                    *self.compile_result.write().await = Some(result);
                    *failure = None;
                }
                info!(
                    models = model_count,
                    diagnostics = diag_count,
                    has_errors,
                    "compilation complete"
                );
                RecompileOutcome {
                    config_error: config_unreadable,
                    compile_error: None,
                }
            }
            Err(e) => {
                // Logged, as before — and RECORDED (#1823), so a reader of
                // the state can tell "the compile failed" from "nothing to
                // report". The warning alone left `GET /api/v1/project` and
                // the SPA describing a project whose models cannot be read as
                // clean.
                warn!(error = %e, "compilation failed");
                let reason = without_parse_error_values(&e);
                self.publish_failure(reason.clone()).await;
                RecompileOutcome {
                    config_error: config_unreadable,
                    compile_error: Some(reason),
                }
            }
        }
    }

    /// Record that the compile produced no result, and drop the previous
    /// result with it (#1823): "no result" means no result, so the routes
    /// that read one answer `engine_not_ready` rather than serve models the
    /// project no longer has. Lock order as in [`Self::compile_failure`].
    async fn publish_failure(&self, reason: String) {
        let mut failure = self.compile_failure.write().await;
        *self.compile_result.write().await = None;
        *failure = Some(reason);
    }

    /// Load the schema-cache-backed `source_schemas` map for this
    /// server's project. Gated on `[cache.schemas] enabled`; reads the
    /// store from [`Self::resolved_state_path`], so an explicit
    /// `--state-path` wins, and without one the server observes the same
    /// file that `rocky run` writes to (unified default —
    /// `<models>/.rocky-state.redb` — with the legacy CWD fallback).
    ///
    /// `schema_cache_config` comes from the caller's single `rocky.toml`
    /// snapshot rather than a second read of the file. This used to load the
    /// config again and `unwrap_or_default()` the error, making it the second
    /// place in one function that independently decided a broken config meant
    /// "defaults" (#1625). Absent a config it still falls back to the
    /// defaults (enabled + 24h TTL), so zero-config projects mirror the CLI.
    async fn load_cached_source_schemas(
        &self,
        schema_cache_config: rocky_core::config::SchemaCacheConfig,
    ) -> HashMap<String, Vec<rocky_compiler::types::TypedColumn>> {
        if !schema_cache_config.enabled {
            return HashMap::new();
        }

        let state_path = self.resolved_state_path();
        if !state_path.exists() {
            return HashMap::new();
        }

        // Mirror the LSP path at `lsp.rs:468` (PR #263): the redb open +
        // scan are sync work that can sleep up to ~250ms when contending
        // with a CLI process for the state-file flock (see
        // `StateStore::open_redb_with_retry`). Doing that on a Tokio
        // worker would intermittently starve HTTP handlers; move it to
        // the blocking pool.
        let ttl = schema_cache_config.ttl();
        // Take the process's store gate like every other open here. Without
        // it this read raced the HTTP reads and the scheduler's tick for
        // redb's file lock, and a loss returns an empty map below — a compile
        // that silently drops its cached warehouse types, at `debug!`, under
        // load. A closed gate (shutdown) is treated as no gate: the read then
        // contends exactly as it did before, which is the safe direction.
        let permit = Arc::clone(&self.store_access).acquire_owned().await.ok();
        let map = match tokio::task::spawn_blocking(move || {
            let _held = permit;
            let store = rocky_core::state::StateStore::open_read_only(&state_path)
                .map_err(|e| ("state open", e.to_string()))?;
            rocky_compiler::schema_cache::load_source_schemas_from_cache(
                &store,
                chrono::Utc::now(),
                ttl,
            )
            .map_err(|e| ("scan", e.to_string()))
        })
        .await
        {
            Ok(Ok(m)) => m,
            Ok(Err((stage, e))) => {
                debug!(error = %e, stage, "schema cache: {stage} failed in server path");
                return HashMap::new();
            }
            Err(join_err) => {
                debug!(error = %join_err, "schema cache: blocking task join failed");
                return HashMap::new();
            }
        };

        if !map.is_empty()
            && self
                .schema_cache_throttle
                .mark_logged(&self.models_dir.display().to_string())
                .await
        {
            info!(
                target: "rocky::schema_cache",
                sources_hit = map.len(),
                "schema cache: {} source(s) hit — run `rocky run` (write tap in PR 2) or \
                 `rocky discover --with-schemas` (PR 3) to warm-cache more sources",
                map.len(),
            );
        }

        map
    }
}

/// Whether `project` declares a transformation pipeline: the pipelines whose
/// models `recompile` compiles when no `--models` was named.
fn has_transformation_pipeline(project: &rocky_core::config::RockyConfig) -> bool {
    project
        .pipelines
        .values()
        .any(|pipeline| pipeline.as_transformation().is_some())
}

/// A `W014` warning for each transformation pipeline whose models directory
/// does not exist and that does not set `allow_empty_models = true`.
/// `rocky run` fails on such a pipeline, so the served project must not show
/// it as one with no models without saying why.
fn missing_models_dir_diagnostics(
    project: &rocky_core::config::RockyConfig,
    missing_roots: &[(String, PathBuf)],
) -> Vec<rocky_compiler::diagnostic::Diagnostic> {
    missing_roots
        .iter()
        .filter(|(pipeline, _)| {
            project
                .pipelines
                .get(pipeline)
                .and_then(|p| p.as_transformation())
                .is_some_and(|tx| !tx.allow_empty_models)
        })
        .map(|(pipeline, dir)| {
            rocky_compiler::diagnostic::Diagnostic::warning(
                rocky_compiler::diagnostic::W014,
                "rocky.toml",
                rocky_compiler::models_loader::missing_models_dir_warning(
                    dir,
                    pipeline,
                    "/models and /dag show none of its models",
                ),
            )
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    /// Write a one-model project whose only column carries a `pii`
    /// classification tag. Returns the temp dir (kept alive by the caller)
    /// and the models dir + rocky.toml path.
    fn pii_project(rocky_toml: &str) -> (tempfile::TempDir, PathBuf, PathBuf) {
        let dir = tempfile::tempdir().unwrap();
        let models_dir = dir.path().join("models");
        std::fs::create_dir(&models_dir).unwrap();

        let mut sql = std::fs::File::create(models_dir.join("users.sql")).unwrap();
        write!(sql, "SELECT 'a@b.com' AS email").unwrap();

        let mut toml = std::fs::File::create(models_dir.join("users.toml")).unwrap();
        write!(
            toml,
            "name = \"users\"\n\n[target]\ncatalog = \"demo\"\nschema = \"main\"\ntable = \"users\"\n\n[classification]\nemail = \"pii\"\n"
        )
        .unwrap();

        let config_path = dir.path().join("rocky.toml");
        let mut cfg = std::fs::File::create(&config_path).unwrap();
        write!(cfg, "{rocky_toml}").unwrap();

        (dir, models_dir, config_path)
    }

    fn w004_count(result: &CompileResult) -> usize {
        result
            .diagnostics
            .iter()
            .filter(|d| &*d.code == "W004")
            .count()
    }

    /// A FIFO with no writer must not hold the compile gate past the config
    /// deadline. The old graph remains available until a readable config
    /// allows the next recompile to publish a new result.
    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn stuck_config_read_times_out_releases_gate_and_recovers() {
        let (_dir, models_dir, config_path) = pii_project("");
        let state = ServerState::new(models_dir.clone(), None, Some(config_path.clone()));
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            while state.compile_result.read().await.is_none() {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("initial compile finishes");
        let before = state
            .compile_result
            .read()
            .await
            .as_ref()
            .unwrap()
            .project
            .model_count();
        std::fs::write(models_dir.join("extra.sql"), "SELECT 42 AS id").unwrap();
        std::fs::write(models_dir.join("extra.toml"), "name = \"extra\"\n\n[target]\ncatalog = \"demo\"\nschema = \"main\"\ntable = \"extra\"\n").unwrap();

        std::fs::remove_file(&config_path).unwrap();
        assert!(
            std::process::Command::new("mkfifo")
                .arg(&config_path)
                .status()
                .unwrap()
                .success()
        );

        let timed = tokio::time::timeout(
            CONFIG_READ_TIMEOUT + std::time::Duration::from_secs(2),
            state.recompile(),
        )
        .await;
        // The abandoned blocking reader must be answered before runtime drop,
        // including when the assertion below detects a regression.
        std::fs::write(&config_path, "[adapter]\ntype = \"duckdb\"\n").unwrap();
        std::fs::remove_file(&config_path).unwrap();
        std::fs::write(&config_path, "").unwrap();

        let outcome = timed.expect("recompile must return by the deadline");
        assert!(
            outcome
                .config_error
                .as_deref()
                .unwrap_or_default()
                .contains("did not finish"),
            "{outcome:?}"
        );
        assert!(
            state.compile_gate.try_lock().is_ok(),
            "compile gate remains held"
        );
        assert_eq!(
            state
                .compile_result
                .read()
                .await
                .as_ref()
                .unwrap()
                .project
                .model_count(),
            before
        );
        assert!(
            state
                .config_read_failure
                .read()
                .await
                .as_deref()
                .unwrap_or_default()
                .contains("did not finish")
        );

        let drained = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            Arc::clone(&state.config_reads).acquire_owned(),
        )
        .await
        .expect("abandoned read finishes")
        .unwrap();
        drop(drained);
        let recovered = state.recompile().await;
        assert!(recovered.config_error.is_none(), "{recovered:?}");
        assert!(state.config_read_failure.read().await.is_none());
        assert_eq!(
            state
                .compile_result
                .read()
                .await
                .as_ref()
                .unwrap()
                .project
                .model_count(),
            before + 1
        );
    }

    /// The server compile path must consult rocky.toml: an
    /// `allow_unmasked = ["pii"]` entry suppresses W004, which only
    /// happens if `[classifications]` was actually loaded (previously the
    /// server passed `..Default::default()` and the check was a no-op).
    #[tokio::test]
    async fn server_compile_honours_allow_unmasked_from_config() {
        // No mask, but pii is explicitly allowed unmasked → W004 suppressed.
        let (_dir, models_dir, config_path) =
            pii_project("[classifications]\nallow_unmasked = [\"pii\"]\n");
        let state = ServerState::new(models_dir, None, Some(config_path));
        state.recompile().await;
        let guard = state.compile_result.read().await;
        let result = guard.as_ref().expect("compile result");
        assert_eq!(
            w004_count(result),
            0,
            "allow_unmasked must suppress W004 in the server compile path"
        );
    }

    /// #1823. A compile that FAILS — here the `models` entry is a dangling
    /// symlink, which the walker refuses since #1817 — was logged and
    /// dropped: `compile_result` stayed `None`, and every reader of `None`
    /// took it for "nothing to report". The failure is recorded now, with
    /// its reason, and a compile that produces a result clears it.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_failed_compile_is_recorded_and_a_later_success_clears_it() {
        let dir = tempfile::tempdir().unwrap();
        let models_dir = dir.path().join("models");
        std::os::unix::fs::symlink(dir.path().join("gone"), &models_dir).unwrap();
        let state = ServerState::new(models_dir.clone(), None, None);

        let outcome = state.recompile().await;
        assert!(
            outcome.compile_error.is_some(),
            "the invocation reports its own failure: {outcome:?}"
        );
        let failure = state
            .compile_failure
            .read()
            .await
            .clone()
            .expect("a compile that produced no result is recorded, not just logged");
        assert!(
            failure.contains("models"),
            "the reason names what could not be read: {failure}"
        );
        assert!(
            state.compile_result.read().await.is_none(),
            "precondition: there is no result to read"
        );

        // Repair the project: the link becomes a directory with one model.
        std::fs::remove_file(&models_dir).unwrap();
        std::fs::create_dir(&models_dir).unwrap();
        std::fs::write(models_dir.join("users.sql"), "SELECT 1 AS id").unwrap();
        std::fs::write(
            models_dir.join("users.toml"),
            "name = \"users\"\n\n[target]\ncatalog = \"demo\"\nschema = \"main\"\ntable = \"users\"\n",
        )
        .unwrap();
        let outcome = state.recompile().await;
        assert!(outcome.compile_error.is_none(), "{outcome:?}");
        assert!(
            state.compile_failure.read().await.is_none(),
            "a compile that produced a result clears the recorded failure"
        );
        assert!(state.compile_result.read().await.is_some());

        // Break it again: the failure is recorded AND the previous result is
        // dropped with it, so no reader serves the old models as current.
        std::fs::remove_dir_all(&models_dir).unwrap();
        std::os::unix::fs::symlink(dir.path().join("gone"), &models_dir).unwrap();
        let outcome = state.recompile().await;
        assert!(outcome.compile_error.is_some(), "{outcome:?}");
        assert!(
            state.compile_result.read().await.is_none(),
            "a failed compile does not leave the previous compile's result in place"
        );
    }

    /// #1823, round two. Two recompiles in flight at once used to publish
    /// each other's outcome: B's success could clear A's failure before A
    /// recorded it, or A's failure could land after B's success and describe
    /// a project B had just compiled. Recompiles are serialised on
    /// `compile_gate` now, and each returns its own outcome.
    ///
    /// The hook holds A after its compile finished and before it publishes;
    /// B, asked for while A is held, must queue behind the gate rather than
    /// run beside it. While A is held the shared pair is untouched, A's
    /// outcome is A's, B's is B's, and the state that stands at the end is
    /// the outcome of the LAST compile asked for.
    ///
    /// The deterministic proof is the gate itself: while A is held, the gate
    /// is locked, so `try_lock` fails; with the gate gone it succeeds. The
    /// pair check while A is held is a second observation, not a proof: a
    /// B that ran beside A would usually have published within the wait,
    /// but a slow B could still be compiling. Without the gate the ordinary
    /// schedule is B publishing first and A's stale failure landing on top.
    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn overlapping_recompiles_are_serialised_and_each_reports_its_own_outcome() {
        use std::time::Duration;

        let dir = tempfile::tempdir().unwrap();
        let models_dir = dir.path().join("models");
        std::os::unix::fs::symlink(dir.path().join("gone"), &models_dir).unwrap();
        let state = ServerState::new(models_dir.clone(), None, None);

        // The constructor spawns a background compile of its own. Let it
        // finish and record its failure before arming the hold, so the hold
        // catches A and not that compile.
        let deadline = std::time::Instant::now() + Duration::from_secs(20);
        while state.compile_failure.read().await.is_none() {
            assert!(
                std::time::Instant::now() < deadline,
                "the constructor's compile never finished"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }

        // A: the broken project. Held after its compile, before publication.
        let reached = Arc::new(tokio::sync::Notify::new());
        let hold = Arc::new(tokio::sync::Notify::new());
        *state.publish_hold.lock().unwrap() = Some((Arc::clone(&reached), Arc::clone(&hold)));
        let a = {
            let state = Arc::clone(&state);
            tokio::spawn(async move { state.recompile().await })
        };
        tokio::time::timeout(Duration::from_secs(20), reached.notified())
            .await
            .expect("A reaches the publish point");

        // Repair the project under A, and ask for B. B must wait for A.
        std::fs::remove_file(&models_dir).unwrap();
        std::fs::create_dir(&models_dir).unwrap();
        std::fs::write(models_dir.join("users.sql"), "SELECT 1 AS id").unwrap();
        std::fs::write(
            models_dir.join("users.toml"),
            "name = \"users\"\n\n[target]\ncatalog = \"demo\"\nschema = \"main\"\ntable = \"users\"\n",
        )
        .unwrap();
        let b = {
            let state = Arc::clone(&state);
            tokio::spawn(async move { state.recompile().await })
        };
        tokio::time::sleep(Duration::from_millis(300)).await;

        // The proof that B is queued behind A and not running beside it: A
        // holds the gate for the whole of its compile, including this hold,
        // so nobody else can take it. Deterministic, whatever B's timing.
        assert!(
            state.compile_gate.try_lock().is_err(),
            "the gate is not held while A compiles, so B can run beside it"
        );

        // A second observation, timing-dependent: nothing has changed since
        // A started. The pair is still the constructor's failure, and B's
        // success is not there. Read the pair the way the project route
        // does: failure guard held across the result.
        {
            let failure = state.compile_failure.read().await;
            let result = state.compile_result.read().await;
            assert!(
                failure.is_some() && result.is_none(),
                "B ran beside A instead of queueing behind it: its success is already published"
            );
        }

        // Release A. A publishes its failure; B then compiles the repaired
        // project and publishes its success.
        hold.notify_one();
        let a = tokio::time::timeout(Duration::from_secs(20), a)
            .await
            .expect("A finishes")
            .unwrap();
        let b = tokio::time::timeout(Duration::from_secs(20), b)
            .await
            .expect("B finishes")
            .unwrap();
        assert!(a.compile_error.is_some(), "A's outcome is A's: {a:?}");
        assert!(b.compile_error.is_none(), "B's outcome is B's: {b:?}");

        // The last compile asked for was B's, and B's is what stands.
        let failure = state.compile_failure.read().await;
        let result = state.compile_result.read().await;
        assert!(
            failure.is_none() && result.is_some(),
            "the state that stands is the last compile's, not a stale failure landing on it"
        );
    }

    /// The case #1625 is about, on the `serve` side.
    ///
    /// A `rocky.toml` that is present and unparseable used to be swallowed
    /// by `debug!` + defaults. The compile then ran with an empty `[mask]`,
    /// an empty `allow_unmasked` and no project `[freshness]`, and every
    /// reader — `POST /api/v1/compile`, the diagnostics counts, the UI —
    /// was told the same thing as a project that genuinely declares none of
    /// those. `serve` still compiles (a resident server must not go dark
    /// mid-edit), but it now says WHY the project-level checks are silent.
    #[tokio::test]
    async fn an_unreadable_config_is_reported_rather_than_treated_as_absent() {
        // Valid enough to exist, invalid as TOML.
        let (_dir, models_dir, config_path) = pii_project("[classifications\nnot = toml\n");
        let state = ServerState::new(models_dir, None, Some(config_path.clone()));

        let reason = state.recompile().await.config_error.expect(
            "a present-but-unparseable rocky.toml must be reported; returning None would \
             make POST /api/v1/compile answer plain success after degrading",
        );
        assert!(
            reason.contains(&config_path.display().to_string()),
            "the reason must name the file to fix, got: {reason}"
        );

        let guard = state.compile_result.read().await;
        let result = guard.as_ref().expect("compile result");

        // The contract: still usable. Serve does not refuse.
        assert!(
            result.project.model_count() > 0,
            "serve must keep compiling the models on a broken config"
        );

        // And the silence is visible to every reader of `compile_result`.
        let w013: Vec<&str> = result
            .diagnostics
            .iter()
            .filter(|d| &*d.code == "W013")
            .map(|d| &*d.message)
            .collect();
        assert_eq!(
            w013.len(),
            1,
            "exactly one W013 must reach the stored result; without it the compile \
             is indistinguishable from a project that declares nothing"
        );
    }

    /// The other half, and the reason W013 cannot simply fire whenever the
    /// project inputs are empty: a project with NO `rocky.toml` is an
    /// ordinary project. Squiggling it would make the warning noise.
    #[tokio::test]
    async fn a_project_with_no_config_is_not_reported_as_unreadable() {
        let dir = tempfile::tempdir().unwrap();
        let models_dir = dir.path().join("models");
        std::fs::create_dir(&models_dir).unwrap();
        let mut sql = std::fs::File::create(models_dir.join("users.sql")).unwrap();
        write!(sql, "SELECT 1 AS id").unwrap();
        let mut sidecar = std::fs::File::create(models_dir.join("users.toml")).unwrap();
        write!(
            sidecar,
            "name = \"users\"\n\n[target]\ncatalog = \"demo\"\nschema = \"main\"\ntable = \"users\"\n"
        )
        .unwrap();

        // No `rocky.toml` written at this path.
        let state = ServerState::new(models_dir, None, Some(dir.path().join("rocky.toml")));
        assert!(
            state.recompile().await.config_error.is_none(),
            "an ABSENT rocky.toml is a fact about the project, not a failure to read one"
        );

        let guard = state.compile_result.read().await;
        let result = guard.as_ref().expect("compile result");
        assert!(
            !result.diagnostics.iter().any(|d| &*d.code == "W013"),
            "W013 must not fire on a project that simply has no config"
        );
    }

    /// Conversely, with a config that does not mask or allow the `pii`
    /// tag, W004 fires — confirming the check is live (not just always
    /// silent) once the config is wired.
    #[tokio::test]
    async fn server_compile_fires_w004_when_tag_unmasked() {
        let (_dir, models_dir, config_path) = pii_project("# empty config\n");
        let state = ServerState::new(models_dir, None, Some(config_path));
        state.recompile().await;
        let guard = state.compile_result.read().await;
        let result = guard.as_ref().expect("compile result");
        assert_eq!(
            w004_count(result),
            1,
            "an unmasked, unallowed classification tag must raise W004"
        );
    }

    /// #2279: with an explicit `--state-path`, the resident compile reads its
    /// cached source schemas from that store, not from the default
    /// `<models>/.rocky-state.redb`.
    #[tokio::test]
    async fn the_schema_cache_reads_the_explicit_state_path() {
        use rocky_core::schema_cache::{SchemaCacheEntry, StoredColumn, schema_cache_key};
        use rocky_core::state::StateStore;

        let (dir, models_dir, config_path) = pii_project("[adapter]\ntype = \"duckdb\"\n");
        let explicit = dir.path().join(".rocky").join("state.redb");
        std::fs::create_dir_all(explicit.parent().unwrap()).unwrap();
        {
            let store = StateStore::open(&explicit).unwrap();
            store
                .write_schema_cache_entry(
                    &schema_cache_key("cat", "staging", "orders"),
                    &SchemaCacheEntry {
                        columns: vec![StoredColumn {
                            name: "id".into(),
                            data_type: "BIGINT".into(),
                            nullable: false,
                        }],
                        cached_at: chrono::Utc::now(),
                    },
                )
                .unwrap();
        }

        let state = ServerState::with_auth(
            models_dir.clone(),
            None,
            Some(config_path),
            None,
            Vec::new(),
            Some(explicit.clone()),
        );
        assert_eq!(state.resolved_state_path(), explicit);
        let map = state
            .load_cached_source_schemas(rocky_core::config::SchemaCacheConfig::default())
            .await;
        assert!(
            !map.is_empty(),
            "the cache loader ignored --state-path {} and read the default store",
            explicit.display()
        );
        assert!(
            !models_dir.join(".rocky-state.redb").exists(),
            "nothing should create the default store when --state-path is set"
        );
    }

    /// Two pipelines, `models/` and `other/`. Returns the project root.
    fn two_pipeline_project(other_files: &[(&str, &str)]) -> tempfile::TempDir {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        let sidecar = |name: &str| {
            format!(
                "[strategy]\ntype = \"full_refresh\"\n\n\
                 [target]\ncatalog = \"c\"\nschema = \"s\"\ntable = \"{name}\"\n"
            )
        };
        std::fs::create_dir_all(root.join("models")).unwrap();
        std::fs::write(root.join("models/stg.sql"), "SELECT 1 AS a").unwrap();
        std::fs::write(root.join("models/stg.toml"), sidecar("stg")).unwrap();
        std::fs::create_dir_all(root.join("other")).unwrap();
        for (file, body) in other_files {
            let body = body.replace("{SIDECAR}", &sidecar("x"));
            std::fs::write(root.join("other").join(file), body).unwrap();
        }
        std::fs::write(
            root.join("rocky.toml"),
            "[adapter]\ntype = \"duckdb\"\npath = \"test.duckdb\"\n\n\
             [pipeline.core]\ntype = \"transformation\"\nmodels = \"models/**\"\n\n\
             [pipeline.core.target.governance]\nauto_create_schemas = true\n\n\
             [pipeline.other]\ntype = \"transformation\"\nmodels = \"other/**\"\n\n\
             [pipeline.other.target.governance]\nauto_create_schemas = true\n",
        )
        .unwrap();
        tmp
    }

    async fn assert_models_dir_still_served(tmp: &tempfile::TempDir, needle: &str) {
        let root = tmp.path().canonicalize().unwrap();
        let state = ServerState::new(root.join("models"), None, Some(root.join("rocky.toml")));
        let outcome = state.recompile().await;
        assert!(
            outcome.compile_error.is_none(),
            "a loader refusal must not drop the result: {outcome:?}"
        );
        let guard = state.compile_result.read().await;
        let result = guard.as_ref().expect("models/ is still served");
        assert!(result.project.model("stg").is_some());
        let warning = result
            .diagnostics
            .iter()
            .find(|d| d.message.contains(needle) && d.message.contains("other"))
            .unwrap_or_else(|| {
                panic!(
                    "the loader error is reported, naming the pipeline and file ({needle}): {:?}",
                    result.diagnostics
                )
            });
        assert_eq!(
            &*warning.code, "W014",
            "W013 means rocky.toml is unreadable"
        );
        assert_eq!(
            warning.severity,
            rocky_compiler::diagnostic::Severity::Warning
        );
        assert!(
            warning.message.contains("only the models/ directory"),
            "the message says what is served: {}",
            warning.message
        );
        assert!(
            !result.diagnostics.iter().any(|d| &*d.code == "W013"),
            "the config reads fine, so no W013"
        );
    }

    /// #2011 review: the same model name in two pipelines is refused by the
    /// loader; `models/` must keep serving while the project is broken.
    #[tokio::test]
    async fn a_duplicate_name_across_pipelines_keeps_models_dir_served() {
        let tmp = two_pipeline_project(&[("stg.sql", "SELECT 2 AS a"), ("stg.toml", "{SIDECAR}")]);
        assert_models_dir_still_served(&tmp, "stg").await;
    }

    /// A malformed sidecar in another pipeline's directory, same contract.
    #[tokio::test]
    async fn a_malformed_sidecar_in_another_pipeline_keeps_models_dir_served() {
        let tmp = two_pipeline_project(&[
            ("bad.sql", "SELECT 2 AS a"),
            ("bad.toml", "this is = = not toml"),
        ]);
        assert_models_dir_still_served(&tmp, "bad.toml").await;
    }

    /// A pipeline whose models directory does not exist gets a `W014`
    /// warning naming it, and the other pipeline's models are still served.
    /// `allow_empty_models = true` keeps it silent.
    #[tokio::test]
    async fn a_missing_models_dir_is_a_warning_unless_allowed() {
        for allow in [false, true] {
            let tmp = two_pipeline_project(&[]);
            let root = tmp.path().canonicalize().unwrap();
            std::fs::remove_dir_all(root.join("other")).unwrap();
            if allow {
                let toml = std::fs::read_to_string(root.join("rocky.toml"))
                    .unwrap()
                    .replace(
                        "models = \"other/**\"\n",
                        "models = \"other/**\"\nallow_empty_models = true\n",
                    );
                std::fs::write(root.join("rocky.toml"), toml).unwrap();
            }
            let state = ServerState::new(root.join("models"), None, Some(root.join("rocky.toml")));
            let outcome = state.recompile().await;
            assert!(outcome.compile_error.is_none(), "{outcome:?}");
            let guard = state.compile_result.read().await;
            let result = guard.as_ref().unwrap();
            assert!(result.project.model("stg").is_some());
            let w014: Vec<_> = result
                .diagnostics
                .iter()
                .filter(|d| &*d.code == "W014")
                .collect();
            if allow {
                assert!(w014.is_empty(), "{w014:?}");
            } else {
                assert_eq!(w014.len(), 1, "{:?}", result.diagnostics);
                let message = &w014[0].message;
                assert!(message.contains("does not exist"), "{message}");
                assert!(message.contains("pipeline 'other'"), "{message}");
                assert!(message.contains("allow_empty_models = true"), "{message}");
            }
        }
    }

    /// Fixing the error and recompiling drops the warning and serves the
    /// union again.
    #[tokio::test]
    async fn fixing_the_duplicate_serves_the_union_again() {
        let tmp = two_pipeline_project(&[("stg.sql", "SELECT 2 AS a"), ("stg.toml", "{SIDECAR}")]);
        let root = tmp.path().canonicalize().unwrap();
        let state = ServerState::new(root.join("models"), None, Some(root.join("rocky.toml")));
        state.recompile().await;
        {
            let guard = state.compile_result.read().await;
            let result = guard.as_ref().unwrap();
            assert!(result.diagnostics.iter().any(|d| &*d.code == "W014"));
            assert!(result.project.model("renamed").is_none());
        }

        std::fs::remove_file(root.join("other/stg.sql")).unwrap();
        std::fs::remove_file(root.join("other/stg.toml")).unwrap();
        std::fs::write(root.join("other/renamed.sql"), "SELECT 2 AS a").unwrap();
        std::fs::write(
            root.join("other/renamed.toml"),
            "[strategy]\ntype = \"full_refresh\"\n\n\
             [target]\ncatalog = \"c\"\nschema = \"s\"\ntable = \"renamed\"\n",
        )
        .unwrap();
        let outcome = state.recompile().await;
        assert!(outcome.compile_error.is_none(), "{outcome:?}");
        let guard = state.compile_result.read().await;
        let result = guard.as_ref().unwrap();
        assert!(
            !result.diagnostics.iter().any(|d| &*d.code == "W014"),
            "the warning is gone: {:?}",
            result.diagnostics
        );
        assert!(result.project.model("stg").is_some());
        assert!(
            result.project.model("renamed").is_some(),
            "the union is served"
        );
    }

    /// F1: with no `models/` to fall back to, the loader error must not hide
    /// behind an empty `200`; the server reports `engine_not_ready` with it.
    #[tokio::test]
    async fn a_loader_error_with_no_models_dir_fails_the_compile() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().canonicalize().unwrap();
        let sidecar = "[strategy]\ntype = \"full_refresh\"\n\n\
             [target]\ncatalog = \"c\"\nschema = \"s\"\ntable = \"dup\"\n";
        for dir in ["transforms", "extra"] {
            std::fs::create_dir_all(root.join(dir)).unwrap();
            std::fs::write(root.join(dir).join("dup.sql"), "SELECT 1 AS a").unwrap();
            std::fs::write(root.join(dir).join("dup.toml"), sidecar).unwrap();
        }
        std::fs::write(
            root.join("rocky.toml"),
            "[adapter]\ntype = \"duckdb\"\npath = \"test.duckdb\"\n\n\
             [pipeline.a]\ntype = \"transformation\"\nmodels = \"transforms/**\"\n\n\
             [pipeline.a.target.governance]\nauto_create_schemas = true\n\n\
             [pipeline.b]\ntype = \"transformation\"\nmodels = \"extra/**\"\n\n\
             [pipeline.b.target.governance]\nauto_create_schemas = true\n",
        )
        .unwrap();
        // Once with `models/` absent, once present but empty.
        for create_empty_models in [false, true] {
            if create_empty_models {
                std::fs::create_dir_all(root.join("models")).unwrap();
            }
            let state = ServerState::new(root.join("models"), None, Some(root.join("rocky.toml")));
            assert_loader_error_fails_compile(&state).await;
        }
    }

    async fn assert_loader_error_fails_compile(state: &ServerState) {
        let outcome = state.recompile().await;
        let reason = outcome
            .compile_error
            .expect("the loader error fails the compile");
        assert!(reason.contains("dup"), "names the duplicate: {reason}");
        assert!(state.compile_result.read().await.is_none());
        let failure = state.compile_failure.read().await;
        assert!(
            failure.as_deref().is_some_and(|f| f.contains("dup")),
            "{failure:?}"
        );
    }
}
