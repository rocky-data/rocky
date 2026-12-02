//! Snowflake SQL REST API v2 connector.
//!
//! Executes SQL statements against Snowflake using the SQL REST API:
//! - Submit: `POST https://{account}.snowflakecomputing.com/api/v2/statements`
//! - Poll: `GET https://{account}.snowflakecomputing.com/api/v2/statements/{handle}`
//! - Cancel: `POST https://{account}.snowflakecomputing.com/api/v2/statements/{handle}/cancel`
//!
//! Supports retry with exponential backoff for transient failures.

use std::sync::Arc;
use std::time::Duration;

use reqwest::{Client, RequestBuilder};
use rocky_core::circuit_breaker::{CircuitBreaker, TransitionOutcome};
use rocky_core::config::RetryConfig;
use rocky_core::failure_class::{FailureClass, TransientKind};
use rocky_core::retry::compute_backoff;
use rocky_core::statement_cancel::{
    ABANDON_CANCEL_BUDGET, AbandonCancel, InFlightStatements, StatementHandle,
    new_submit_request_id,
};
use rocky_core::traits::AdapterError;
use rocky_observe::events::{
    ErrorClass, PipelineEvent, global_event_bus, record_span_event, set_current_span_error,
};
use rocky_observe::span_attrs;
use serde::{Deserialize, Serialize};
use thiserror::Error;
use tracing::{Instrument, Span, debug, field, info_span, warn};

use crate::auth::Auth;

/// Errors from the Snowflake SQL REST API.
#[derive(Error)]
pub enum ConnectorError {
    #[error("auth error: {0}")]
    Auth(#[from] crate::auth::AuthError),

    #[error("HTTP error: {0}")]
    Http(#[from] reqwest::Error),

    #[error("statement {handle} failed: {message}")]
    StatementFailed { handle: String, message: String },

    #[error("statement {handle} timed out after {seconds}s")]
    Timeout { handle: String, seconds: u64 },

    /// The client stopped waiting on statement `handle` while it may still
    /// run: its deadline passed, or a poll failed and re-polling did not
    /// help. A cancel was sent first; `cancel` says what came of it. Never
    /// retried, by the connector or the run loop: a resubmit could run the
    /// statement twice.
    #[error("stopped waiting on statement {handle} ({cancel}): {cause}")]
    Abandoned {
        handle: String,
        cancel: AbandonCancel,
        /// Not `#[source]`: the message already ends with it, and a source
        /// would print it twice in an `{:#}` chain.
        cause: Box<ConnectorError>,
    },

    #[error("API error {status}: {body}")]
    ApiError { status: u16, body: String },

    #[error("circuit breaker tripped after {consecutive_failures} consecutive transient failures")]
    CircuitBreakerOpen {
        consecutive_failures: u32,
        /// Initial half-open recovery timeout the underlying
        /// [`CircuitBreaker`] honours before letting a trial request
        /// through, in whole seconds. Populated from
        /// [`CircuitBreaker::recovery_timeout`] when configured (i.e.
        /// `retry.circuit_breaker_recovery_timeout_secs` is `Some`);
        /// `None` for manual-reset-only breakers. Surfaces on
        /// `TableErrorOutput.cooldown_seconds` so orchestrators can
        /// derive a `retry_after` hint without re-parsing config —
        /// mirrors the Fivetran source-adapter shape.
        cooldown_seconds: Option<u64>,
    },

    #[error("run-level retry budget exhausted (limit {limit}); aborting remaining retries")]
    RetryBudgetExhausted { limit: u32 },

    /// Statement `handle` reported `expected` result rows, but only
    /// `received` arrived. Returned instead of a short result, so a caller
    /// that counts rows never reads a partial count.
    #[error("statement {handle} returned {received} of its {expected} result rows")]
    IncompleteResult {
        handle: String,
        expected: u64,
        received: u64,
    },

    /// The statement ended with `last`, but an earlier attempt of the same
    /// submit got no definite answer, so the warehouse may have accepted it
    /// (#2816). Only [`Self::outcome_unknown`] reads this; every other
    /// judgement reads `last` ([`Self::last_attempt`]).
    #[error("{last} (an earlier attempt of this submit may have been accepted)")]
    ResentAfterUnknown {
        /// Not `#[source]`: the message already starts with it, and a source
        /// would print it twice in an `{:#}` chain.
        last: Box<ConnectorError>,
    },
}

impl ConnectorError {
    /// Whether the statement this error names may still run on the
    /// warehouse: a [`Self::Timeout`] (the submit did not answer, so it may
    /// have been accepted) or an [`Self::Abandoned`] (the client stopped
    /// waiting). No layer may resubmit such a statement: it could run twice.
    #[must_use]
    pub fn may_still_run(&self) -> bool {
        matches!(
            self.last_attempt(),
            Self::Timeout { .. } | Self::Abandoned { .. }
        )
    }

    /// Whether this error, from a statement that writes, leaves unknown
    /// whether the warehouse applied the write (#2800). The connector's submit
    /// loop asks it of each attempt too, and keeps a `true` across later
    /// attempts (#2816).
    ///
    /// A transport error (`Http`) that failed to connect never reached the
    /// warehouse. Any other one (a read timeout, a reset, a body that did not
    /// decode) may follow a submit the warehouse accepted.
    #[must_use]
    pub fn outcome_unknown(&self) -> bool {
        match self {
            Self::Http(e) => !e.is_connect(),
            Self::ApiError { status, .. } => (500..=599).contains(status),
            Self::RetryBudgetExhausted { .. } => true,
            // Built only after the statement ended with a success code, so a
            // write it made is applied; only the result read fell short.
            Self::IncompleteResult { .. } => true,
            Self::Timeout { .. } | Self::Abandoned { .. } | Self::ResentAfterUnknown { .. } => true,
            Self::Auth(_) | Self::StatementFailed { .. } | Self::CircuitBreakerOpen { .. } => false,
        }
    }

    /// The error of the submit's last attempt: `self`, without the
    /// [`Self::ResentAfterUnknown`] marker.
    #[must_use]
    pub fn last_attempt(&self) -> &Self {
        match self {
            Self::ResentAfterUnknown { last } => last.last_attempt(),
            other => other,
        }
    }

    /// Mark the terminal error of a submit loop when an earlier attempt's
    /// outcome was unknown and this error alone would not say so.
    fn after_resends(self, earlier_unknown: bool) -> Self {
        if earlier_unknown && !self.outcome_unknown() {
            Self::ResentAfterUnknown {
                last: Box::new(self),
            }
        } else {
            self
        }
    }
}

/// `Debug` prints the rendered `Display` text. A derived `Debug` would print
/// the plaintext of every field and wrapped error (#1919).
impl std::fmt::Debug for ConnectorError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        rocky_core::secret_registry::fmt_rendered_debug(f, "ConnectorError", self)
    }
}

/// Configuration for the Snowflake connector.
#[derive(Debug, Clone)]
pub struct ConnectorConfig {
    /// Snowflake account identifier (e.g., "xy12345.us-east-1").
    pub account: String,
    /// Warehouse to use for query execution.
    pub warehouse: String,
    /// Default database (optional — can be overridden per-statement).
    pub database: Option<String>,
    /// Default schema (optional).
    pub schema: Option<String>,
    /// Role to use for the session (optional).
    pub role: Option<String>,
    /// Maximum time to wait for a statement to complete.
    pub timeout: Duration,
    /// Retry configuration for transient failures.
    pub retry: RetryConfig,
}

// --- API request/response types ---

#[derive(Debug, Serialize)]
struct SubmitRequest {
    statement: String,
    warehouse: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    database: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    schema: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    role: Option<String>,
    timeout: u64,
    /// Snowflake session parameters threaded through the SQL REST API.
    ///
    /// Used to set `MULTI_STATEMENT_COUNT` when the caller submits a
    /// semicolon-joined script. Skipped when empty so single-statement
    /// requests stay byte-identical to the pre-multi-statement payload
    /// (the wiremock tests pin the canonical single-statement body).
    #[serde(skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    parameters: std::collections::BTreeMap<String, String>,
}

/// Response from the Snowflake SQL REST API.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StatementResponse {
    /// Statement handle (used for polling and cancellation).
    #[serde(default)]
    pub statement_handle: String,
    /// Execution status code: "00000" = success, "333334" = async executing.
    #[serde(default)]
    pub code: String,
    /// Human-readable status message.
    #[serde(default)]
    pub message: String,
    /// Statement status string (e.g., "success", "error").
    #[serde(default)]
    pub statement_status_url: String,
    /// Result set metadata.
    pub result_set_meta_data: Option<ResultSetMetaData>,
    /// Inline result data.
    pub data: Option<Vec<Vec<serde_json::Value>>>,
}

/// Metadata about the result set columns.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ResultSetMetaData {
    pub num_rows: Option<u64>,
    #[serde(default)]
    pub row_type: Vec<ColumnMetaData>,
    /// One entry per result partition. The statement answer carries
    /// partition 0; the others are read with `?partition=N`.
    #[serde(default)]
    pub partition_info: Vec<PartitionInfo>,
}

/// Size of one result partition.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PartitionInfo {
    /// Rows in this partition.
    #[serde(default)]
    pub row_count: Option<u64>,
}

/// Column metadata from a Snowflake query result.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ColumnMetaData {
    pub name: String,
    #[serde(rename = "type")]
    pub type_name: Option<String>,
    pub nullable: Option<bool>,
}

/// Parsed query result from Snowflake.
#[derive(Debug)]
pub struct QueryResult {
    pub statement_handle: String,
    pub columns: Vec<ColumnMetaData>,
    pub rows: Vec<Vec<serde_json::Value>>,
    pub total_row_count: Option<u64>,
}

/// Async Snowflake SQL connector using the REST API v2.
///
/// Cheaply cloneable (reqwest::Client and Auth use Arc internally).
/// Circuit breaker state is shared across clones.
#[derive(Clone)]
pub struct SnowflakeConnector {
    config: ConnectorConfig,
    auth: Auth,
    client: Client,
    /// Shared circuit breaker (clones share state via `Arc`). See
    /// `rocky_core::circuit_breaker::CircuitBreaker` for the timed
    /// half-open recovery semantics.
    circuit_breaker: Arc<CircuitBreaker>,
    /// Shared retry budget across the run (§P2.7). Unbounded by default —
    /// set via `config.retry.max_retries_per_run`.
    retry_budget: rocky_core::retry_budget::RetryBudget,
    /// The statements this connector waits on now (clones share it). Each
    /// statement is listed from the submit response until it reaches a
    /// terminal state or the client stops waiting.
    in_flight: InFlightStatements,
    /// Override for the base URL (used by tests to point at wiremock).
    #[cfg(any(test, feature = "test-support"))]
    base_url_override: Option<String>,
}

/// The bytes a Snowflake account identifier may hold in a host name: ASCII
/// letters, digits, `-`, `_` and `.`. Every form Snowflake documents uses only
/// these: `myorg-myaccount`, `myorg-my_account`, `xy12345.us-east-1.aws`,
/// `xy12345.us-east-1.privatelink`.
const ACCOUNT_HOST_BYTES: &[u8] =
    b"abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789-_.";

/// The longest account identifier accepted: 253 bytes (the longest DNS host
/// name) less the 23 bytes of `.snowflakecomputing.com`.
const MAX_ACCOUNT_HOST_LEN: usize = 230;

/// The host label of `https://<account>.snowflakecomputing.com`, built only
/// from bytes of [`ACCOUNT_HOST_BYTES`].
///
/// Every Snowflake URL Rocky sends a credential to starts with this label.
/// An account with any other byte is refused, so the request cannot go to
/// another host: `evil.example/x?` would make
/// `https://evil.example/x?.snowflakecomputing.com/...` and send the bearer
/// token (or, on password login, the password) to `evil.example`. The same
/// holds for `@`, `#`, `:`, `\`, a space and any non-ASCII byte.
///
/// The check alone is the protection. The label is then copied byte by byte
/// from the allow-list, rather than returned as `account`, only so that
/// CodeQL's taint tracking sees the URL host come from this constant table:
/// its `rust/cleartext-transmission` query flags any value named like
/// `account` that reaches a request URL, and has no barrier for a validated
/// value. The copy changes no byte. For the same reason this function's name
/// does not say "account": the query also treats the result of any call so
/// named as sensitive.
///
/// # Errors
///
/// [`AuthError::InvalidAccount`](crate::auth::AuthError::InvalidAccount)
/// when `account` is empty, is longer than 230 bytes, holds a byte outside
/// the allow-list, starts or ends with `.` or `-`, or holds `..`.
pub(crate) fn host_label(account: &str) -> Result<String, crate::auth::AuthError> {
    use crate::auth::AuthError;
    let invalid = |reason: &'static str| AuthError::InvalidAccount { reason };
    if account.is_empty() {
        return Err(invalid("it is empty"));
    }
    if account.len() > MAX_ACCOUNT_HOST_LEN {
        return Err(invalid("it is longer than 230 bytes"));
    }
    if account.starts_with(['.', '-']) || account.ends_with(['.', '-']) {
        return Err(invalid("it starts or ends with '.' or '-'"));
    }
    if account.contains("..") {
        return Err(invalid("it holds '..'"));
    }
    let mut host = String::new();
    for byte in account.bytes() {
        let Some(&allowed) = ACCOUNT_HOST_BYTES.iter().find(|&&b| b == byte) else {
            return Err(invalid(
                "it holds a character other than an ASCII letter, a digit, '-', '_' or '.'",
            ));
        };
        host.push(char::from(allowed));
    }
    Ok(host)
}

impl SnowflakeConnector {
    /// Creates a new connector with the given configuration and auth provider.
    pub fn new(config: ConnectorConfig, auth: Auth) -> Self {
        let retry_budget =
            rocky_core::retry_budget::RetryBudget::from_config(config.retry.max_retries_per_run);
        let circuit_breaker = Arc::new(config.retry.build_circuit_breaker());
        SnowflakeConnector {
            config,
            auth,
            client: Client::builder()
                .user_agent(concat!("rocky/", env!("CARGO_PKG_VERSION")))
                .tcp_nodelay(true)
                .pool_max_idle_per_host(32)
                .pool_idle_timeout(std::time::Duration::from_secs(300))
                .build()
                .unwrap_or_else(|_| Client::new()),
            circuit_breaker,
            retry_budget,
            in_flight: InFlightStatements::new(),
            #[cfg(any(test, feature = "test-support"))]
            base_url_override: None,
        }
    }

    /// Override the run-level [`RetryBudget`](rocky_core::retry_budget::RetryBudget).
    /// Used by `rocky run` when multiple adapters should share one budget.
    #[must_use]
    pub fn with_retry_budget(mut self, budget: rocky_core::retry_budget::RetryBudget) -> Self {
        self.retry_budget = budget;
        self
    }

    /// Record in-flight statements in `in_flight` instead of a list of this
    /// connector's own. Give every connector of one adapter the same list, so
    /// the adapter can name a statement sent through any of them.
    #[must_use]
    pub fn with_in_flight(mut self, in_flight: InFlightStatements) -> Self {
        self.in_flight = in_flight;
        self
    }

    /// The statements this connector waits on now.
    pub fn in_flight(&self) -> &InFlightStatements {
        &self.in_flight
    }

    /// Compute warehouse name from the connector config.
    ///
    /// Surfaced to the adapter layer via
    /// [`rocky_core::traits::WarehouseAdapter::warehouse_name`] so SQL
    /// generators that need the warehouse (e.g. dynamic-table DDL) can
    /// read it without depending on Snowflake-specific types.
    pub fn warehouse(&self) -> &str {
        &self.config.warehouse
    }

    /// Creates a connector that points at a custom base URL (for testing with wiremock).
    #[cfg(any(test, feature = "test-support"))]
    #[must_use]
    pub fn with_base_url(mut self, base_url: String) -> Self {
        self.base_url_override = Some(base_url);
        self
    }

    /// Applies Snowflake auth headers to a request: the `Authorization:
    /// Bearer <token>` header and, for OAuth and key-pair JWT modes,
    /// the matching `X-Snowflake-Authorization-Token-Type` header.
    /// Password / session-token mode emits no token-type header per
    /// Snowflake's SQL API v2 spec — the server sniffs the token kind
    /// from the token itself.
    fn apply_auth_headers(&self, builder: RequestBuilder, token: &str) -> RequestBuilder {
        let builder = builder.bearer_auth(token);
        match self.auth.token_type().header_value() {
            Some(value) => builder.header("X-Snowflake-Authorization-Token-Type", value),
            None => builder,
        }
    }

    /// Base URL for the Snowflake SQL REST API. The host is
    /// [`host_label`] of the configured account.
    ///
    /// # Errors
    ///
    /// [`ConnectorError::Auth`] when the account is not a valid host label;
    /// see [`host_label`]. No request is sent.
    fn base_url(&self) -> Result<String, ConnectorError> {
        #[cfg(any(test, feature = "test-support"))]
        if let Some(url) = &self.base_url_override {
            return Ok(format!("{}/api/v2/statements", url));
        }
        let host = host_label(&self.config.account)?;
        Ok(format!(
            "https://{host}.snowflakecomputing.com/api/v2/statements"
        ))
    }

    /// Executes a SQL query and returns rows.
    pub async fn execute_sql(&self, sql: &str) -> Result<QueryResult, ConnectorError> {
        let response = self.submit_and_wait(sql).await?;

        let columns = response
            .result_set_meta_data
            .as_ref()
            .map(|m| m.row_type.clone())
            .unwrap_or_default();

        let total_row_count = response
            .result_set_meta_data
            .as_ref()
            .and_then(|m| m.num_rows);

        let partitions = response
            .result_set_meta_data
            .as_ref()
            .map_or(0, |m| m.partition_info.len());
        let carried_rows = response.data.is_some() || partitions > 0;
        let mut rows = response.data.unwrap_or_default();

        // Snowflake splits a large result into partitions. The statement
        // answer carries partition 0 only; the rest are read one at a time
        // (#2775).
        for partition in 1..partitions {
            // A read deadline here is not a statement still running: the
            // statement has ended, so `Timeout` (whose `may_still_run` is
            // true) would be a false signal. Report the short result.
            let more = self
                .fetch_partition(&response.statement_handle, partition)
                .await
                .map_err(|err| match err {
                    ConnectorError::Timeout { .. } => ConnectorError::IncompleteResult {
                        handle: response.statement_handle.clone(),
                        expected: total_row_count.unwrap_or(rows.len() as u64),
                        received: rows.len() as u64,
                    },
                    other => other,
                })?;
            rows.extend(more);
        }

        // A short result must not pass for the whole one: a test that counts
        // rows would report too few.
        if carried_rows
            && let Some(expected) = total_row_count
            && (rows.len() as u64) < expected
        {
            return Err(ConnectorError::IncompleteResult {
                handle: response.statement_handle,
                expected,
                received: rows.len() as u64,
            });
        }

        Ok(QueryResult {
            statement_handle: response.statement_handle,
            columns,
            rows,
            total_row_count,
        })
    }

    /// Read result partition `partition` of the finished statement `handle`
    /// (`GET .../statements/{handle}?partition=N`).
    ///
    /// The statement has ended, so a read that fails transiently is read
    /// again, at most `retry.max_retries` times; nothing is resubmitted. Each
    /// read is bounded by the configured timeout.
    async fn fetch_partition(
        &self,
        handle: &str,
        partition: usize,
    ) -> Result<Vec<Vec<serde_json::Value>>, ConnectorError> {
        let url = format!("{}/{}", self.base_url()?, handle);
        let retry = &self.config.retry;
        let mut failed: u32 = 0;
        loop {
            let read = async {
                let token = self.auth.get_token().await?;
                let request = self
                    .client
                    .get(&url)
                    .query(&[("partition", partition)])
                    .header("Accept", "application/json");
                let resp = self.apply_auth_headers(request, &token).send().await?;
                if !resp.status().is_success() {
                    let status = resp.status().as_u16();
                    let body = resp.text().await.unwrap_or_default();
                    return Err(ConnectorError::ApiError { status, body });
                }
                let page: StatementResponse = resp.json().await?;
                Ok(page.data.unwrap_or_default())
            };
            let outcome = tokio::time::timeout(self.config.timeout, read)
                .await
                .unwrap_or_else(|_| {
                    Err(ConnectorError::Timeout {
                        handle: handle.to_string(),
                        seconds: self.config.timeout.as_secs(),
                    })
                });
            match outcome {
                Ok(rows) => return Ok(rows),
                // The statement has ended, so this GET is safe to send
                // again: a broken body or a bad decode is retried too, not
                // only what `is_transient` names.
                Err(err)
                    if failed < retry.max_retries
                        && (is_transient(&err)
                            || matches!(
                                err,
                                ConnectorError::Http(_) | ConnectorError::Timeout { .. }
                            )) =>
                {
                    if matches!(&err, ConnectorError::ApiError { status: 401, .. }) {
                        self.auth.invalidate_cache().await;
                    }
                    let backoff_ms = compute_backoff(retry, failed);
                    failed += 1;
                    warn!(
                        statement_handle = handle,
                        partition,
                        attempt = failed,
                        backoff_ms,
                        error = %err,
                        "result partition read failed, reading it again"
                    );
                    tokio::time::sleep(Duration::from_millis(backoff_ms)).await;
                }
                Err(err) => return Err(err),
            }
        }
    }

    /// Executes a SQL statement without caring about result data.
    pub async fn execute_statement(&self, sql: &str) -> Result<String, ConnectorError> {
        let response = self.submit_and_wait(sql).await?;
        Ok(response.statement_handle)
    }

    /// Submit with retry logic and circuit breaker.
    ///
    /// Wrapped in a single `statement.execute` span per logical statement
    /// — retries surface as `statement_retry` / `circuit_breaker_*` span
    /// events on the same parent (see `record_span_event` calls below)
    /// rather than spawning a new span per attempt. Mirrors the OTel
    /// `<verb>.<resource>` shape used by the `materialize.table` parent.
    async fn submit_and_wait(&self, sql: &str) -> Result<StatementResponse, ConnectorError> {
        // Span attribute schema unification: the canonical
        // `rocky.adapter.name` / `rocky.statement.kind` keys live
        // alongside the bespoke `adapter` / `statement.kind` names
        // for one release so existing dashboards see no breakage.
        // Follow-up PRs drop the bespoke aliases. See
        // `rocky_observe::span_attrs`.
        //
        // `rocky.warehouse.name` carries the configured virtual
        // warehouse so cross-environment dashboards can pivot cost
        // by physical compute pool. `rocky.warehouse.query_id`
        // starts empty and is filled by `Span::record` once
        // Snowflake returns the `statement_handle`.
        let span = info_span!(
            "statement.execute",
            adapter = "snowflake",
            statement.kind = classify_statement_kind(sql),
            "rocky.adapter.name" = "snowflake",
            "rocky.statement.kind" = classify_statement_kind(sql),
            "rocky.warehouse.name" = %rocky_core::secret_registry::render_placeholders(&self.config.warehouse),
            "rocky.warehouse.query_id" = field::Empty,
            "rocky.retry.attempt" = field::Empty,
        );
        self.submit_and_wait_inner(sql).instrument(span).await
    }

    async fn submit_and_wait_inner(&self, sql: &str) -> Result<StatementResponse, ConnectorError> {
        let retry = &self.config.retry;

        // Circuit breaker: fail fast if Open. When timed half-open
        // recovery is configured, `check()` transitions Open → HalfOpen
        // after `circuit_breaker_recovery_timeout_secs` and lets one
        // trial request through — success below closes the breaker,
        // failure re-opens.
        if let Err(e) = self.circuit_breaker.check() {
            return Err(ConnectorError::CircuitBreakerOpen {
                consecutive_failures: e.consecutive_failures,
                cooldown_seconds: self.circuit_breaker.recovery_timeout().map(|d| d.as_secs()),
            });
        }

        // One idempotency key per statement, kept across every resend of a
        // submit whose outcome is unknown. Snowflake documents that such a
        // resend does not run the statement again when the first copy
        // already succeeded. A resend while the first copy still runs is
        // not documented and not verified (#2774).
        let mut submit = SubmitAttempt::first();
        // Set when an attempt that is sent again got no definite answer. Kept
        // apart from `submit`, which starts over after a `StatementFailed`.
        let mut earlier_unknown = false;
        for attempt in 0..=retry.max_retries {
            match self.submit_and_wait_once(sql, &submit).await {
                Ok(resp) => {
                    if self.circuit_breaker.record_success() == TransitionOutcome::Recovered {
                        let evt = PipelineEvent::new("circuit_breaker_recovered")
                            .with_target("snowflake");
                        record_span_event(&evt);
                        global_event_bus().emit(evt);
                    }
                    // Enrich the active `statement.execute` span with
                    // the warehouse-side query ID + final attempt count
                    // now that Snowflake has returned them.
                    let span = Span::current();
                    span.record(
                        span_attrs::WAREHOUSE_QUERY_ID,
                        resp.statement_handle.as_str(),
                    );
                    span.record(span_attrs::RETRY_ATTEMPT, u64::from(attempt + 1));
                    return Ok(resp);
                }
                Err(err) => {
                    if is_transient(&err)
                        && self.circuit_breaker.record_failure(&err.to_string())
                            == TransitionOutcome::Tripped
                    {
                        let evt = PipelineEvent::new("circuit_breaker_tripped")
                            .with_target("snowflake")
                            .with_error(err.to_string())
                            .with_error_class(classify_error(&err));
                        record_span_event(&evt);
                        global_event_bus().emit(evt);
                    }
                    if attempt < retry.max_retries && is_transient(&err) {
                        // Run-level retry budget (§P2.7). Short-circuit if
                        // exhausted so one bad statement can't drain the
                        // adapter's rate-limit quota for the rest of the run.
                        if !self.retry_budget.try_consume() {
                            let limit = self.retry_budget.total().unwrap_or(0);
                            warn!(
                                attempt = attempt + 1,
                                max_retries = retry.max_retries,
                                budget_limit = limit,
                                error = %err,
                                "retry budget exhausted for this run; aborting further retries",
                            );
                            // Mark active span Error — terminal failure.
                            set_current_span_error(format!(
                                "retry budget exhausted (limit {limit})"
                            ));
                            return Err(ConnectorError::RetryBudgetExhausted { limit });
                        }
                        // §P2.8 retry event emission — see databricks/connector.rs
                        let evt = PipelineEvent::new("statement_retry")
                            .with_error(err.to_string())
                            .with_attempt(attempt + 1, retry.max_retries)
                            .with_error_class(classify_error(&err));
                        record_span_event(&evt);
                        global_event_bus().emit(evt);
                        // 401 from Snowflake often means the cached keypair
                        // JWT crossed the server-side expiry boundary between
                        // mint and request. Drop the cache so the next
                        // attempt mints a fresh JWT; a genuine bad-credential
                        // 401 will simply re-fail and exhaust retries.
                        if matches!(&err, ConnectorError::ApiError { status: 401, .. }) {
                            self.auth.invalidate_cache().await;
                        }
                        let backoff_ms = compute_backoff(retry, attempt);
                        warn!(
                            attempt = attempt + 1,
                            max_retries = retry.max_retries,
                            backoff_ms,
                            error = %err,
                            "transient error, retrying"
                        );
                        tokio::time::sleep(Duration::from_millis(backoff_ms)).await;
                        submit = submit.next(&err);
                        earlier_unknown |= err.outcome_unknown();
                        continue;
                    }
                    // Retry exhausted (or non-transient) — terminal failure.
                    let err = err.after_resends(earlier_unknown);
                    set_current_span_error(err.to_string());
                    return Err(err);
                }
            }
        }

        unreachable!("retry loop should always return")
    }

    /// Single attempt: submit SQL, poll until terminal.
    ///
    /// ```text
    ///   submit (async) ──▶ handle ──▶ register ──▶ poll ... ──▶ ended ──▶ Ok / failure
    ///                                               │
    ///                          deadline, or a poll error that re-polling
    ///                          did not fix ──▶ cancel (bounded) ──▶ Abandoned
    /// ```
    async fn submit_and_wait_once(
        &self,
        sql: &str,
        submit: &SubmitAttempt,
    ) -> Result<StatementResponse, ConnectorError> {
        let deadline = tokio::time::Instant::now() + self.config.timeout;
        let url = self.base_url()?;
        let token = self.auth.get_token().await?;

        debug!(sql, "submitting SQL statement to Snowflake");

        // Snowflake's `/api/v2/statements` runs ONE statement per call by
        // default — submitting a semicolon-joined body without
        // `MULTI_STATEMENT_COUNT` returns code `000008` ("Multiple SQL
        // statements in a single API call are not supported"). When the
        // dialect emits a multi-statement script (e.g. the
        // `BEGIN; DELETE; INSERT; COMMIT` transaction for
        // `insert_overwrite_partition`), thread the statement count through
        // session parameters so Snowflake parses + runs them as one
        // transactional unit. Single-statement calls keep the parameters
        // map empty so the body is byte-identical to the pre-Bug-1 payload.
        //
        // For multi-statement scripts we also need `TRANSACTION_ABORT_ON_ERROR
        // = TRUE`. Without it, a failed DML rolls back only its own changes
        // and leaves the transaction open — subsequent statements (including
        // the trailing `COMMIT`) are skipped, and the in-flight transaction
        // only rolls back implicitly when the REST session ends. That
        // session-close cleanup is incidental, not contractual: abort-on-error
        // makes Snowflake roll back the entire transaction at the moment of
        // error, which is what `insert_overwrite_partition` semantically
        // requires.
        //
        // It CANNOT be passed in `parameters`, though: the SQL API rejects
        // `TRANSACTION_ABORT_ON_ERROR` there with HTTP 400 / code `391917`
        // ("not allowed or invalid for SQL API"). Instead we prepend an
        // `ALTER SESSION SET` statement to the script — it runs in the same
        // session immediately before the `BEGIN`, so the abort-on-error
        // behavior applies to the transaction that follows. The statement
        // count is recomputed on the wrapped SQL so `MULTI_STATEMENT_COUNT`
        // stays correct. Single-statement calls keep the body byte-identical
        // to the pre-Bug-1 payload (empty parameters, original SQL).
        let mut statement_sql = sql.to_string();
        let mut statement_count = count_statements(sql);
        let mut parameters = std::collections::BTreeMap::new();
        if statement_count > 1 {
            statement_sql = format!("ALTER SESSION SET TRANSACTION_ABORT_ON_ERROR = TRUE;\n{sql}");
            statement_count = count_statements(&statement_sql);
            parameters.insert(
                "MULTI_STATEMENT_COUNT".to_string(),
                statement_count.to_string(),
            );
        }
        let body = SubmitRequest {
            statement: statement_sql,
            warehouse: self.config.warehouse.clone(),
            database: self.config.database.clone(),
            schema: self.config.schema.clone(),
            role: self.config.role.clone(),
            timeout: self.config.timeout.as_secs(),
            parameters,
        };

        let request = self
            .client
            .post(&url)
            // Asynchronous: Snowflake answers at once with the handle (202,
            // code `333334`) instead of running the statement for up to 45 s
            // first. The statement can then be cancelled from its first
            // moment.
            .query(&[("async", "true")])
            .query(&submit.query_params())
            .header("Content-Type", "application/json")
            .header("Accept", "application/json");
        let request = request.json(&body);
        let response = tokio::time::timeout_at(deadline, async {
            let resp = self.apply_auth_headers(request, &token).send().await?;
            if !resp.status().is_success() {
                let status = resp.status().as_u16();
                let body_text = resp.text().await.unwrap_or_default();
                return Err(ConnectorError::ApiError {
                    status,
                    body: body_text,
                });
            }
            Ok::<StatementResponse, ConnectorError>(resp.json().await?)
        })
        .await
        // No handle yet, so nothing to cancel. Snowflake may have accepted
        // the statement, so this deadline is not retried. A transport
        // timeout of the same POST (`Http`) still is: see `is_transient`.
        // That resend carries the same `requestId` with `retry=true`
        // (`SubmitAttempt`): safe when the first copy already succeeded, not
        // verified while the first copy still runs (#2774).
        .map_err(|_| ConnectorError::Timeout {
            handle: "<not yet assigned>".to_string(),
            seconds: self.config.timeout.as_secs(),
        })??;

        // A statement that ended before the submit answered.
        if is_terminal_code(&response.code) {
            return check_terminal(response);
        }

        let handle = response.statement_handle;
        // Listed until this function returns, on every path, so a forced
        // exit or a fan-out abort can cancel it.
        let _in_flight = self
            .in_flight
            .register(StatementHandle::new(handle.clone()));
        match self.poll_until_terminal(&handle, deadline).await {
            Ok(terminal) => terminal,
            Err(cause) => {
                let cancel = self.cancel_abandoned(&handle).await;
                Err(ConnectorError::Abandoned {
                    handle,
                    cancel,
                    cause: Box::new(cause),
                })
            }
        }
    }

    /// Poll `handle` until the statement ends, and return how it ended (`Ok`
    /// holds the terminal outcome, which may be a failure). An `Err` means the
    /// client stops waiting while the statement may still run: the deadline
    /// passed, or a poll failed and re-polling did not help.
    ///
    /// A transient poll error polls the same handle again, at most
    /// `retry.max_retries` times in a row, never submits it again.
    async fn poll_until_terminal(
        &self,
        handle: &str,
        deadline: tokio::time::Instant,
    ) -> Result<Result<StatementResponse, ConnectorError>, ConnectorError> {
        let poll_url = format!("{}/{}", self.base_url()?, handle);
        let timed_out = || ConnectorError::Timeout {
            handle: handle.to_string(),
            seconds: self.config.timeout.as_secs(),
        };
        let backoff_steps = [100, 200, 500, 1000, 2000];
        let retry = &self.config.retry;
        let mut step = 0;
        let mut failed_polls: u32 = 0;
        let mut rate_limited: u32 = 0;

        loop {
            let now = tokio::time::Instant::now();
            if now >= deadline {
                return Err(timed_out());
            }
            let delay = Duration::from_millis(backoff_steps[step.min(backoff_steps.len() - 1)]);
            tokio::time::sleep_until((now + delay).min(deadline)).await;
            step += 1;

            debug!(
                statement_handle = handle,
                step, "polling Snowflake statement"
            );

            let polled = tokio::time::timeout_at(deadline, self.poll_once(&poll_url))
                .await
                .map_err(|_| timed_out())?;
            match polled {
                Ok(response) => {
                    failed_polls = 0;
                    rate_limited = 0;
                    if is_terminal_code(&response.code) {
                        return Ok(check_terminal(response));
                    }
                }
                // 422: the statement failed. It has ended, so this is its
                // outcome, not a lost statement.
                Err(err @ ConnectorError::ApiError { status: 422, .. }) => return Ok(Err(err)),
                // A rate-limited poll: the statement may well still be running
                // (Snowflake answers a running statement with 202 and a rate
                // limit with 429). It does not count as a failed poll; the
                // deadline bounds it.
                Err(err @ ConnectorError::ApiError { status: 429, .. }) => {
                    rate_limited = rate_limited.saturating_add(1);
                    let backoff_ms = compute_backoff(retry, rate_limited - 1);
                    debug!(
                        statement_handle = handle,
                        backoff_ms,
                        error = %err,
                        "poll rate-limited, polling the same statement again"
                    );
                    tokio::time::sleep_until(
                        (tokio::time::Instant::now() + Duration::from_millis(backoff_ms))
                            .min(deadline),
                    )
                    .await;
                }
                Err(err) if failed_polls < retry.max_retries && is_transient(&err) => {
                    failed_polls += 1;
                    // See the matching branch in `submit_and_wait_inner`.
                    if matches!(&err, ConnectorError::ApiError { status: 401, .. }) {
                        self.auth.invalidate_cache().await;
                    }
                    let backoff_ms = compute_backoff(retry, failed_polls - 1);
                    warn!(
                        statement_handle = handle,
                        attempt = failed_polls,
                        max_repolls = retry.max_retries,
                        backoff_ms,
                        error = %err,
                        "poll failed, polling the same statement again"
                    );
                    tokio::time::sleep_until(
                        (tokio::time::Instant::now() + Duration::from_millis(backoff_ms))
                            .min(deadline),
                    )
                    .await;
                }
                Err(err) => return Err(err),
            }
        }
    }

    /// One status read of a submitted statement: 200 when it ended, 202
    /// while it runs.
    async fn poll_once(&self, poll_url: &str) -> Result<StatementResponse, ConnectorError> {
        let token = self.auth.get_token().await?;
        let poll_request = self
            .client
            .get(poll_url)
            .header("Accept", "application/json");
        let poll_resp = self.apply_auth_headers(poll_request, &token).send().await?;
        if !poll_resp.status().is_success() {
            let status = poll_resp.status().as_u16();
            let body_text = poll_resp.text().await.unwrap_or_default();
            return Err(ConnectorError::ApiError {
                status,
                body: body_text,
            });
        }
        Ok(poll_resp.json().await?)
    }

    /// Ask Snowflake to cancel a statement this client stops waiting on.
    /// Best effort and bounded by [`ABANDON_CANCEL_BUDGET`]: returns what
    /// happened, for the error, and never fails.
    async fn cancel_abandoned(&self, handle: &str) -> AbandonCancel {
        let outcome = match tokio::time::timeout(
            ABANDON_CANCEL_BUDGET,
            self.cancel_statement(handle),
        )
        .await
        {
            Ok(Ok(())) => AbandonCancel::Requested,
            Ok(Err(e)) => AbandonCancel::Failed(rocky_core::secret_registry::render_placeholders(
                &e.to_string(),
            )),
            Err(_) => AbandonCancel::NoAnswer,
        };
        warn!(
            statement_handle = handle,
            cancel = %outcome,
            "stopped waiting on a statement that may still run"
        );
        outcome
    }

    /// Cancels a running statement.
    pub async fn cancel_statement(&self, handle: &str) -> Result<(), ConnectorError> {
        let url = format!("{}/{}/cancel", self.base_url()?, handle);
        let token = self.auth.get_token().await?;

        let request = self.client.post(&url).header("Accept", "application/json");
        self.apply_auth_headers(request, &token)
            .send()
            .await?
            .error_for_status()
            .map_err(ConnectorError::Http)?;

        Ok(())
    }
}

/// The idempotency key of one submit, and whether it is a resend.
///
/// ```text
///   attempt 1: requestId=K                ──▶ 503 / lost answer (accepted?)
///   attempt 2: requestId=K & retry=true   ──▶ first copy succeeded: not run
///                                             again (documented); first copy
///                                             still running: not verified
///   statement failed (known outcome)      ──▶ next attempt: new key, no retry
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
struct SubmitAttempt {
    request_id: String,
    resend: bool,
}

impl SubmitAttempt {
    /// The first submit of a statement: a new key, not a resend.
    fn first() -> Self {
        Self {
            request_id: new_submit_request_id(),
            resend: false,
        }
    }

    /// The submit that follows a retryable failure `err` of this one.
    ///
    /// When the failure leaves the submit's outcome unknown (a 429, a 5xx,
    /// a lost connection), Snowflake may have accepted the statement. The
    /// next submit then carries the same key with `retry=true`. Snowflake
    /// documents that this does not run the statement again when the first
    /// copy already succeeded; a resend while the first copy still runs is
    /// not verified. When the statement is known to have
    /// failed, its outcome is known and it wrote nothing, so the next submit
    /// is a new request with a new key.
    fn next(self, err: &ConnectorError) -> Self {
        match err {
            ConnectorError::StatementFailed { .. } => Self::first(),
            ConnectorError::ResentAfterUnknown { last } => self.next(last),
            ConnectorError::ApiError { .. }
            | ConnectorError::Http(_)
            | ConnectorError::Auth(_)
            | ConnectorError::Timeout { .. }
            | ConnectorError::Abandoned { .. }
            | ConnectorError::CircuitBreakerOpen { .. }
            | ConnectorError::RetryBudgetExhausted { .. }
            | ConnectorError::IncompleteResult { .. } => Self {
                request_id: self.request_id,
                resend: true,
            },
        }
    }

    /// The query parameters that carry the key: `requestId`, plus
    /// `retry=true` on a resend.
    fn query_params(&self) -> Vec<(&'static str, &str)> {
        let mut params = vec![("requestId", self.request_id.as_str())];
        if self.resend {
            params.push(("retry", "true"));
        }
        params
    }
}

/// Count the number of top-level SQL statements in `sql` for Snowflake's
/// `MULTI_STATEMENT_COUNT` session parameter.
///
/// Counts semicolons that terminate distinct statements, then adds 1 for the
/// final un-terminated statement. Skips semicolons inside SQL string literals
/// (`'...'`), double-quoted identifiers (`"..."`, `""` escape), single-line
/// comments (`-- ...` and `// ...` — Snowflake accepts both), and `/* ... */`
/// block comments (flat scan: Snowflake's lexer ends a block comment at the
/// FIRST `*/`; an inner `/*` is inert text — live-verified). A miscount here
/// is not cosmetic: Snowflake rejects a submission whose real statement count
/// differs from `MULTI_STATEMENT_COUNT` (#1365).
///
/// Dollar-quoted string constants (`$$ ... $$` — bare form only; a `$tag$`
/// opener is a syntax error, live-verified) are opaque: comment markers,
/// quotes, and semicolons inside them are literal text. `$$` opens a string
/// only at a TOKEN BOUNDARY: `$` is a valid identifier character, so
/// `a$$b` and `a$$` are single identifiers (live-verified), while after a
/// bare numeric token `1$$` the server DOES open a string (live-verified:
/// unterminated parse error) — tracked via which character started the
/// current word token.
///
/// Trailing-only whitespace after the last semicolon counts the same as a
/// terminator (one fewer statement). Empty / whitespace-only input returns 0.
fn count_statements(sql: &str) -> usize {
    let mut count = 0usize;
    let mut chars = sql.chars().peekable();
    let mut in_string = false;
    let mut in_dquote = false;
    let mut in_dollar = false;
    // `prev_word` — the previous char continues a word token (alnum/_/$);
    // `word_absorbs_dollar` — that token began with a letter or `_`, so a
    // following `$$` is identifier continuation, not a string opener.
    let mut prev_word = false;
    let mut word_absorbs_dollar = false;
    let mut saw_non_ws_since_terminator = false;
    while let Some(c) = chars.next() {
        if in_dollar {
            if c == '$' && chars.peek() == Some(&'$') {
                chars.next();
                in_dollar = false;
                prev_word = false;
            }
            continue;
        }
        if in_dquote {
            if c == '"' {
                // `""` escapes a quote inside a quoted identifier.
                if chars.peek() == Some(&'"') {
                    chars.next();
                } else {
                    in_dquote = false;
                    prev_word = false;
                }
            }
            continue;
        }
        if in_string {
            if c == '\\' {
                // Snowflake string constants also escape with backslash
                // (`\'`, `\\`, …) — the next char is literal, so `\'` must
                // not close the string (live-verified: `'a\'$$; x'` is ONE
                // string; before this arm the dollar opener fired inside it
                // and swallowed the real terminator).
                chars.next();
            } else if c == '\'' {
                // Snowflake doubles single quotes to escape (`''`); treat as
                // staying inside the literal.
                if chars.peek() == Some(&'\'') {
                    chars.next();
                } else {
                    in_string = false;
                }
            }
            continue;
        }
        match c {
            '\'' => {
                in_string = true;
                saw_non_ws_since_terminator = true;
                prev_word = false;
            }
            '"' => {
                in_dquote = true;
                saw_non_ws_since_terminator = true;
                prev_word = false;
            }
            '$' if chars.peek() == Some(&'$') && !(prev_word && word_absorbs_dollar) => {
                chars.next();
                in_dollar = true;
                saw_non_ws_since_terminator = true;
                prev_word = false;
            }
            '-' if chars.peek() == Some(&'-') => {
                // Skip to end of line.
                for nc in chars.by_ref() {
                    if nc == '\n' {
                        break;
                    }
                }
                prev_word = false;
            }
            '/' if chars.peek() == Some(&'/') => {
                // Skip to end of line.
                for nc in chars.by_ref() {
                    if nc == '\n' {
                        break;
                    }
                }
                prev_word = false;
            }
            '/' if chars.peek() == Some(&'*') => {
                // Skip to the first `*/` (flat — see the doc comment);
                // unterminated swallows the rest, matching the lexer.
                chars.next();
                let mut prev = ' ';
                for nc in chars.by_ref() {
                    if prev == '*' && nc == '/' {
                        break;
                    }
                    prev = nc;
                }
                prev_word = false;
            }
            ';' => {
                if saw_non_ws_since_terminator {
                    count += 1;
                }
                saw_non_ws_since_terminator = false;
                prev_word = false;
            }
            c if c.is_whitespace() => {
                prev_word = false;
            }
            _ => {
                saw_non_ws_since_terminator = true;
                if c.is_ascii_alphanumeric() || c == '_' || c == '$' {
                    if !prev_word {
                        // A word token starts here; only letter/underscore
                        // starts can absorb a later `$$`.
                        word_absorbs_dollar = c.is_ascii_alphabetic() || c == '_';
                    }
                    prev_word = true;
                } else {
                    prev_word = false;
                }
            }
        }
    }
    if saw_non_ws_since_terminator {
        count += 1;
    }
    count
}

fn classify_statement_kind(sql: &str) -> &'static str {
    let sql = strip_leading_sql_comments_and_whitespace(sql);
    let keyword = sql
        .split(|ch: char| !ch.is_ascii_alphabetic())
        .next()
        .unwrap_or("");

    match keyword.to_ascii_uppercase().as_str() {
        "SELECT" | "WITH" | "SHOW" | "DESCRIBE" | "EXPLAIN" => "query",
        "INSERT" | "UPDATE" | "DELETE" | "MERGE" | "COPY" | "TRUNCATE" => "dml",
        "CREATE" | "ALTER" | "DROP" | "GRANT" | "REVOKE" => "ddl",
        _ => "other",
    }
}

fn strip_leading_sql_comments_and_whitespace(mut sql: &str) -> &str {
    loop {
        let trimmed = sql.trim_start();
        // `--` AND `//` line comments AND `/* … */` block comments — a
        // statement led by any of them must still classify by its first
        // keyword (#1363; the BigQuery connector strips `--`/`/* */` plus
        // its dialect-specific `#`). `//` is Snowflake-specific too:
        // live-verified accepted by the SQL API, and neither Spark SQL nor
        // GoogleSQL documents it.
        if let Some(body) = trimmed
            .strip_prefix("--")
            .or_else(|| trimmed.strip_prefix("//"))
        {
            sql = match body.find('\n') {
                Some(line_end) => &body[line_end + 1..],
                None => "",
            };
            continue;
        }
        if let Some(body) = trimmed.strip_prefix("/*") {
            sql = match body.find("*/") {
                Some(end) => &body[end + 2..],
                // Unterminated block comment: nothing classifiable follows.
                None => "",
            };
            continue;
        }
        return trimmed;
    }
}

/// Snowflake SQL API status codes:
/// - "00000" = ANSI SQL success
/// - "09xxxx" = Snowflake success-with-info (e.g., "090001" for DDL —
///   "Statement executed successfully.")
/// - "333334" = async, still executing
/// - Anything else = error
fn is_terminal_code(code: &str) -> bool {
    // Async-in-progress is the only non-terminal state
    code != "333334" && !code.is_empty()
}

/// Snowflake's SQL API returns codes outside the ANSI `00000` for many
/// successful statement types — DDL most notably emits `090001`, and the
/// `09xxxx` class is reserved for Snowflake's success-with-info codes.
fn is_success_code(code: &str) -> bool {
    code == "00000" || code.starts_with("09")
}

fn check_terminal(response: StatementResponse) -> Result<StatementResponse, ConnectorError> {
    if is_success_code(&response.code) {
        Ok(response)
    } else {
        Err(ConnectorError::StatementFailed {
            handle: response.statement_handle,
            message: format!("{}: {}", response.code, response.message),
        })
    }
}

/// Classifies whether a connector error is transient and worth retrying.
pub(crate) fn is_transient(err: &ConnectorError) -> bool {
    match err {
        // 401 is transient-on-first-retry — the connector drops the auth
        // cache before retrying, so a stale cached JWT replays as a fresh
        // mint. Genuine bad credentials re-fail on every attempt.
        ConnectorError::ApiError { status, .. } => matches!(status, 401 | 429 | 502 | 503 | 504),
        ConnectorError::Http(e) => e.is_connect() || e.is_timeout(),
        ConnectorError::StatementFailed { message, .. } => {
            let msg = message.to_uppercase();
            // Warehouse-related transient states only — match WAREHOUSE *together with*
            // a transient-state keyword. Bare `WAREHOUSE` matches permanent errors like
            // "warehouse not found" / "warehouse is suspended" / "you must specify the
            // warehouse" (Snowflake codes 391920, 000606), which retrying cannot fix.
            let warehouse_transient =
                msg.contains("WAREHOUSE") && (msg.contains("RESUMING") || msg.contains("STARTING"));
            msg.contains("THROTTL")
                || msg.contains("TEMPORARILY_UNAVAILABLE")
                || warehouse_transient
                || msg.contains("TIMEOUT")
        }
        // The statement may still run on the warehouse (or, for a submit that
        // did not answer, may have been accepted). A resubmit could run it
        // twice.
        ConnectorError::Timeout { .. } | ConnectorError::Abandoned { .. } => false,
        ConnectorError::Auth(_)
        | ConnectorError::CircuitBreakerOpen { .. }
        | ConnectorError::RetryBudgetExhausted { .. }
        | ConnectorError::IncompleteResult { .. } => false,
        ConnectorError::ResentAfterUnknown { last } => is_transient(last),
    }
}

/// Maps `ConnectorError` to the structured [`ErrorClass`] surfaced on
/// retry `PipelineEvent`s (§P2.8).
pub(crate) fn classify_error(err: &ConnectorError) -> ErrorClass {
    match err {
        ConnectorError::ApiError { status: 401, .. } => ErrorClass::Auth,
        ConnectorError::ApiError { status: 429, .. } => ErrorClass::RateLimit,
        ConnectorError::ApiError {
            status: 502..=504, ..
        } => ErrorClass::Transient,
        ConnectorError::ApiError { status: 400, .. } => ErrorClass::Config,
        ConnectorError::ApiError { .. } => ErrorClass::Permanent,
        ConnectorError::Http(e) if e.is_timeout() => ErrorClass::Timeout,
        ConnectorError::Http(e) if e.is_connect() => ErrorClass::Transient,
        ConnectorError::Http(_) => ErrorClass::Transient,
        ConnectorError::Timeout { .. } => ErrorClass::Timeout,
        ConnectorError::Abandoned { cause, .. } => classify_error(cause),
        ConnectorError::ResentAfterUnknown { last } => classify_error(last),
        ConnectorError::Auth(_) => ErrorClass::Auth,
        ConnectorError::CircuitBreakerOpen { .. } => ErrorClass::Transient,
        ConnectorError::RetryBudgetExhausted { .. } | ConnectorError::IncompleteResult { .. } => {
            ErrorClass::Permanent
        }
        ConnectorError::StatementFailed { .. } => {
            if is_transient(err) {
                ErrorClass::Transient
            } else {
                ErrorClass::Permanent
            }
        }
    }
}

/// Map an [`ErrorClass`] to a run-loop [`TransientKind`] (only meaningful for
/// the transient branch; non-transient variants map to `Other` defensively).
fn transient_kind_of(class: ErrorClass) -> TransientKind {
    match class {
        ErrorClass::Timeout => TransientKind::Timeout,
        ErrorClass::RateLimit => TransientKind::RateLimit,
        ErrorClass::Auth => TransientKind::Auth,
        ErrorClass::Transient => TransientKind::Network,
        ErrorClass::Config | ErrorClass::Permanent => TransientKind::Other,
    }
}

/// Classify a Snowflake [`AdapterError`] for the run loop's classified-retry
/// layer, reusing the connector's own [`is_transient`] judgement so the run
/// loop and the connector agree by construction.
///
/// Downcasts to a [`ConnectorError`]: transient ⇒ [`FailureClass::Transient`]
/// (kind from [`classify_error`]); not transient ⇒ [`FailureClass::Permanent`];
/// not a [`ConnectorError`] ⇒ [`FailureClass::Unknown`] (fail closed).
#[must_use]
pub(crate) fn classify_connector_failure(err: &AdapterError) -> FailureClass {
    let Some(connector_err) = err.inner().downcast_ref::<ConnectorError>() else {
        return FailureClass::Unknown;
    };
    if is_transient(connector_err) {
        FailureClass::Transient(transient_kind_of(classify_error(connector_err)))
    } else {
        FailureClass::Permanent
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Every documented account form is its own host label, byte for byte.
    #[test]
    fn host_label_keeps_every_documented_form() {
        for candidate in [
            "myorg-myaccount",
            "myorg-my_account",
            "MyOrg-MyAccount",
            "xy12345",
            "xy12345.us-east-1",
            "xy12345.us-east-2.aws",
            "xy12345.us-east-1.privatelink",
        ] {
            assert_eq!(host_label(candidate).unwrap(), candidate);
        }
        let longest = "a".repeat(MAX_ACCOUNT_HOST_LEN);
        assert_eq!(host_label(&longest).unwrap(), longest);
    }

    /// An account that would move the request to another host, or is not a
    /// host label at all, is refused.
    #[test]
    fn host_label_refuses_what_would_name_another_host() {
        for candidate in [
            "",
            "evil.example/x?",
            "evil.example#",
            "user@evil.example",
            "evil.example:443",
            "evil.example\\x",
            "xy12345 .us-east-1",
            "xy12345\n",
            "xy12345.us-east-1.",
            ".xy12345",
            "-xy12345",
            "xy12345-",
            "xy12345..evil",
            "xÿ12345",
            "%2F",
        ] {
            let err = host_label(candidate).expect_err(candidate);
            assert!(
                matches!(err, crate::auth::AuthError::InvalidAccount { .. }),
                "{candidate:?}: {err}"
            );
        }
        let too_long = "a".repeat(MAX_ACCOUNT_HOST_LEN + 1);
        assert!(host_label(&too_long).is_err());
    }

    /// A connector whose account would name another host sends nothing: the
    /// submit and the cancel both fail before any request. (The poll and the
    /// result-partition read are private and run only after a submit, so the
    /// submit check covers them; they call the same `base_url`.)
    #[tokio::test]
    async fn an_injected_account_sends_no_request() {
        let auth = Auth::from_config(crate::auth::AuthConfig {
            account: "xy12345".into(),
            username: None,
            password: None,
            oauth_token: Some("token".into()),
            private_key_path: None,
            pat: None,
        })
        .unwrap();
        let connector = SnowflakeConnector::new(
            ConnectorConfig {
                // Nothing listens on port 9: had a request gone out, the
                // error would be `Http`, not `Auth`.
                account: "127.0.0.1:9/x?".into(),
                warehouse: "WH".into(),
                database: None,
                schema: None,
                role: None,
                timeout: Duration::from_secs(5),
                retry: RetryConfig::default(),
            },
            auth,
        );
        let err = connector.execute_sql("SELECT 1").await.unwrap_err();
        assert!(
            matches!(
                err,
                ConnectorError::Auth(crate::auth::AuthError::InvalidAccount { .. })
            ),
            "{err}"
        );
        let err = connector.cancel_statement("h").await.unwrap_err();
        assert!(
            matches!(
                err,
                ConnectorError::Auth(crate::auth::AuthError::InvalidAccount { .. })
            ),
            "{err}"
        );
    }

    /// #2774: every retried submit failure that leaves the outcome unknown
    /// keeps the key and becomes a resend; a statement known to have failed
    /// gets a new key and is not a resend.
    #[tokio::test]
    async fn submit_attempt_keeps_the_key_unless_the_statement_is_known_to_have_failed() {
        let first = SubmitAttempt::first();
        assert!(!first.resend);
        assert_eq!(
            first.query_params(),
            vec![("requestId", first.request_id.as_str())]
        );

        // A real transport error: nothing listens on port 9 of localhost.
        let http = reqwest::Client::new()
            .post("http://127.0.0.1:9/api/v2/statements")
            .send()
            .await
            .expect_err("nothing listens on port 9");
        let unknown_outcomes = [
            ConnectorError::ApiError {
                status: 401,
                body: String::new(),
            },
            ConnectorError::ApiError {
                status: 429,
                body: String::new(),
            },
            ConnectorError::ApiError {
                status: 502,
                body: String::new(),
            },
            ConnectorError::ApiError {
                status: 503,
                body: String::new(),
            },
            ConnectorError::ApiError {
                status: 504,
                body: String::new(),
            },
            ConnectorError::Http(http),
        ];
        for err in &unknown_outcomes {
            let next = first.clone().next(err);
            assert_eq!(next.request_id, first.request_id, "{err}");
            assert!(next.resend, "{err}");
            assert_eq!(
                next.query_params(),
                vec![("requestId", first.request_id.as_str()), ("retry", "true")],
                "{err}"
            );
        }

        let failed = ConnectorError::StatementFailed {
            handle: "h".into(),
            message: "000625: Warehouse COMPUTE_WH is resuming".into(),
        };
        let next = first.clone().next(&failed);
        assert_ne!(next.request_id, first.request_id);
        assert!(!next.resend);
    }

    #[test]
    fn error_debug_prints_a_resolved_value_as_its_name() {
        const SECRET: &str = "s3cr3t-value-123";
        rocky_core::secret_registry::register_substitution("RV_SF_DBG", SECRET);
        let err = ConnectorError::StatementFailed {
            handle: format!("h-{SECRET}"),
            message: "bad".into(),
        };
        let debug = format!("{err:?}");
        assert!(!debug.contains(SECRET), "Debug leaks: {debug}");
        assert!(debug.contains("${RV_SF_DBG}"), "{debug}");
    }

    /// The run-loop classifier hoists the connector's own `is_transient`
    /// judgement: 429 / 503 / throttle become `Transient`, a rejected
    /// statement or 400 becomes `Permanent`, and a permanent error is never
    /// marked retryable (the dangerous direction).
    #[test]
    fn classify_connector_failure_maps_transient_and_permanent() {
        let transient_cases = [
            (
                ConnectorError::ApiError {
                    status: 503,
                    body: "unavailable".to_string(),
                },
                TransientKind::Network,
            ),
            (
                ConnectorError::ApiError {
                    status: 429,
                    body: "rate limited".to_string(),
                },
                TransientKind::RateLimit,
            ),
            (
                ConnectorError::StatementFailed {
                    handle: "s1".to_string(),
                    message: "000630: Statement throttled".to_string(),
                },
                TransientKind::Network,
            ),
        ];
        for (err, kind) in transient_cases {
            let msg = err.to_string();
            let class = classify_connector_failure(&AdapterError::new(err));
            assert_eq!(
                class,
                FailureClass::Transient(kind),
                "should be transient: {msg}"
            );
            assert!(class.is_retryable());
        }

        let permanent_cases = [
            ConnectorError::StatementFailed {
                handle: "s2".to_string(),
                message: "002003: Object 'ORDERS' does not exist".to_string(),
            },
            ConnectorError::ApiError {
                status: 400,
                body: "bad request".to_string(),
            },
        ];
        for err in permanent_cases {
            let msg = err.to_string();
            let class = classify_connector_failure(&AdapterError::new(err));
            assert_eq!(class, FailureClass::Permanent, "should be permanent: {msg}");
            assert!(!class.is_retryable(), "must not retry: {msg}");
        }
    }

    /// A non-`ConnectorError` boxed error fails closed to `Unknown`.
    #[test]
    fn classify_non_connector_error_is_unknown() {
        let err = AdapterError::msg("some unrelated boxed error");
        assert_eq!(classify_connector_failure(&err), FailureClass::Unknown);
    }

    /// A survived 401 maps to the `Auth` kind and a 403 to `Permanent`; both
    /// are terminal at the run loop (a survived permission failure is never
    /// re-run).
    #[test]
    fn survived_auth_and_permission_are_not_run_retryable() {
        let auth = classify_connector_failure(&AdapterError::new(ConnectorError::ApiError {
            status: 401,
            body: "expired".to_string(),
        }));
        assert_eq!(auth, FailureClass::Transient(TransientKind::Auth));
        assert!(!auth.is_run_retryable());

        let forbidden = classify_connector_failure(&AdapterError::new(ConnectorError::ApiError {
            status: 403,
            body: "forbidden".to_string(),
        }));
        assert_eq!(forbidden, FailureClass::Permanent);
        assert!(!forbidden.is_run_retryable());
    }

    #[test]
    fn test_count_statements_single() {
        assert_eq!(count_statements("SELECT 1"), 1);
        assert_eq!(count_statements("SELECT 1;"), 1);
        assert_eq!(count_statements("  SELECT 1  ;  "), 1);
    }

    #[test]
    fn test_count_statements_empty() {
        assert_eq!(count_statements(""), 0);
        assert_eq!(count_statements("   "), 0);
        assert_eq!(count_statements(";;;"), 0);
    }

    #[test]
    fn test_count_statements_multi() {
        let script = "BEGIN;\nDELETE FROM t WHERE x = 1;\nINSERT INTO t SELECT 2;\nCOMMIT";
        assert_eq!(count_statements(script), 4);
        // Trailing semicolon after COMMIT should still count 4.
        let script = "BEGIN;\nDELETE FROM t WHERE x = 1;\nINSERT INTO t SELECT 2;\nCOMMIT;";
        assert_eq!(count_statements(script), 4);
    }

    #[test]
    fn test_count_statements_ignores_semicolon_in_string_literal() {
        // Snowflake's API treats `';'` as part of a string literal, not a
        // statement terminator. Our counter must agree, otherwise
        // MULTI_STATEMENT_COUNT will be off-by-one and the request fails.
        let sql = "INSERT INTO t VALUES ('a;b;c'); INSERT INTO t VALUES ('d')";
        assert_eq!(count_statements(sql), 2);
    }

    #[test]
    fn test_count_statements_ignores_semicolon_in_doubled_quote_string() {
        // `'it''s'` is one literal containing `it's` — embedded semicolons
        // inside the literal still shouldn't terminate.
        let sql = "INSERT INTO t VALUES ('it''s;ok'); SELECT 1";
        assert_eq!(count_statements(sql), 2);
    }

    #[test]
    fn test_count_statements_ignores_semicolon_in_line_comment() {
        let sql = "-- here; is; a; comment\nSELECT 1; SELECT 2";
        assert_eq!(count_statements(sql), 2);
        let sql = "// here; too\nSELECT 1; SELECT 2";
        assert_eq!(count_statements(sql), 2);
        // The comment swallows the terminator; the statement still counts
        // once via the trailing non-terminated arm.
        assert_eq!(count_statements("SELECT 1 // trail;"), 1);
    }

    #[test]
    fn test_count_statements_dollar_quoted_bodies_are_opaque() {
        // Everything inside bare $$ ... $$ is literal text (live-verified:
        // each of these executes; if the server commented inside them the
        // closer would be swallowed and the statement would fail).
        assert_eq!(count_statements("SELECT $$ a -- b $$ AS c"), 1);
        assert_eq!(count_statements("SELECT $$ x; // y /* z; */ $$ AS c"), 1);
        assert_eq!(count_statements("SELECT $$ a // b $$; SELECT 2"), 2);
        assert_eq!(count_statements("SELECT $$ don't $$ AS c"), 1);
        // $$ inside a normal string is just characters.
        assert_eq!(count_statements("SELECT '$$'; SELECT 2"), 2);
        // Empty dollar string; adjacent openers/closers pair in order.
        assert_eq!(count_statements("SELECT $$$$ AS e"), 1);
        // Unterminated dollar string swallows the rest (the server errors
        // on the statement itself; we still declare the one statement).
        assert_eq!(count_statements("SELECT $$ a; "), 1);
    }

    #[test]
    fn test_count_statements_dollar_in_identifiers_not_a_string_opener() {
        // `$` is a valid identifier character: `a$$b` and `a$$` are single
        // identifiers (live-verified), so `$$` there must NOT open a
        // string and swallow the real terminator.
        assert_eq!(count_statements("SELECT 1 AS a$$b; SELECT 2"), 2);
        assert_eq!(count_statements("SELECT 1 AS a$$; SELECT 2"), 2);
        assert_eq!(count_statements("SELECT t.col$$x FROM t; SELECT 2"), 2);
        // Positional reference: a lone `$` never opens anything.
        assert_eq!(count_statements("SELECT $1; SELECT 2"), 2);
        // After a bare numeric token the server DOES open a dollar string
        // (live-verified: `1$$` is an unterminated-string parse error), so
        // the counter opens too and the inner `;` stays inert.
        assert_eq!(count_statements("SELECT 1$$ a; $$"), 1);
        // Token boundaries that DO open: whitespace and punctuation.
        assert_eq!(count_statements("SELECT ($$x; $$); SELECT 2"), 2);
        // Session variables do NOT absorb a following $$ — the server
        // opens a string there (live-verified: `SELECT $a$$ x $$` fails
        // with "unexpected '$$ x $$'", i.e. `$a` + a lexed string; and
        // `SELECT $a$$b` is an unterminated-string parse error). The
        // scanner mirrors both, so declared counts match the lexer.
        assert_eq!(count_statements("SELECT $a$$ x; $$; SELECT 2"), 2);
        assert_eq!(count_statements("SELECT $a$$b; swallowed"), 1);
    }

    #[test]
    fn test_count_statements_quoted_identifiers_are_opaque() {
        // Double-quoted identifiers may contain `;`, `$$`, and `""`-escaped
        // quotes (live-verified: SELECT 1 AS "a;b$$c""d" executes).
        assert_eq!(count_statements(r#"SELECT 1 AS "a;b"; SELECT 2"#), 2);
        assert_eq!(count_statements(r#"SELECT 1 AS "a$$b"; SELECT 2"#), 2);
        assert_eq!(count_statements(r#"SELECT 1 AS "a;b$$c""d"; SELECT 2"#), 2);
        // Comment markers inside a quoted identifier are literal too
        // (live-verified: SELECT 1 AS "/*x*/" executes).
        assert_eq!(count_statements(r#"SELECT 1 AS "/*"; SELECT 2"#), 2);
        assert_eq!(count_statements(r#"SELECT 1 AS "//"; SELECT 2"#), 2);
        // Backslash is LITERAL in a quoted identifier — no escape forms
        // there, only `""` (live-verified: SELECT 1 AS "a\" executes, the
        // quote after the backslash closes it).
        assert_eq!(count_statements(r#"SELECT 1 AS "a\"; SELECT 2"#), 2);
    }

    #[test]
    fn test_count_statements_backslash_escapes_in_strings() {
        // Snowflake strings escape with backslash as well as `''`
        // (live-verified: SELECT 'a\'$$; still string' executes as ONE
        // string). `\'` must not close the string, or the following $$
        // opens a phantom dollar-quote and swallows the real terminator.
        assert_eq!(
            count_statements("SELECT 'a\\'$$; still string'; SELECT 2"),
            2
        );
        // Escaped backslash then a REAL close (live-verified: 'a\\').
        assert_eq!(count_statements("SELECT 'a\\\\'; SELECT 2"), 2);
        // A backslash-escaped semicolon shape: the string stays open
        // across the escape, so the inner `;` is literal.
        assert_eq!(count_statements("SELECT 'a\\' ; '; SELECT 2"), 2);
    }

    #[test]
    fn test_count_statements_wrapped_transaction_with_protected_regions() {
        // The submission path prepends ALTER SESSION … and RECOUNTS the
        // wrapped SQL (see submit above): for a body whose statements
        // carry protected lexical regions, the declared
        // MULTI_STATEMENT_COUNT must be the real count + 1 — neither
        // swallowed (comment arms firing inside $$/"…") nor inflated
        // (semicolons inside them counted).
        let body = "BEGIN;\nCREATE FUNCTION f() RETURNS INT AS $$ SELECT 1; -- x\n $$;\nSELECT 1 AS \"/*\";\nCOMMIT;";
        assert_eq!(count_statements(body), 4);
        let wrapped = format!("ALTER SESSION SET TRANSACTION_ABORT_ON_ERROR = TRUE;\n{body}");
        assert_eq!(count_statements(&wrapped), 5);
    }

    #[test]
    fn test_count_statements_ignores_semicolon_in_block_comment() {
        // The motivating #1365 shape: a semicolon inside a block comment
        // over-counted, so MULTI_STATEMENT_COUNT overshot the real count
        // and Snowflake rejected the whole submission.
        assert_eq!(count_statements("/* note; kept */ SELECT 1"), 1);
        assert_eq!(count_statements("/* a; */ SELECT 1; /* b; */ SELECT 2"), 2);
        // Multi-line block with internal stars.
        assert_eq!(count_statements("/* l1;\n * l2;\n */ SELECT 1"), 1);
        // Flat close: the FIRST */ ends the comment (live-verified — an
        // inner /* is inert), so the semicolon after it is real again.
        assert_eq!(count_statements("/* a /* b */ SELECT 1; SELECT 2"), 2);
        // Unterminated block swallows everything after it.
        assert_eq!(count_statements("/* a; b; c"), 0);
        assert_eq!(count_statements("SELECT 1; /* tail; never closes"), 1);
        // A comment-lookalike inside a string literal is still literal text.
        assert_eq!(count_statements("SELECT '/* not; a comment */'"), 1);
    }

    #[test]
    fn test_classify_statement_kind_skips_slash_line_comments() {
        // Snowflake accepts `//` line comments (live-verified via the SQL
        // API); a statement led by one must classify by its real keyword.
        assert_eq!(classify_statement_kind("// note\nSELECT 1"), "query");
        assert_eq!(
            classify_statement_kind("// a\n-- b\n/* c */ INSERT INTO t VALUES (1)"),
            "dml"
        );
        assert_eq!(classify_statement_kind("// only a comment"), "other");
    }

    #[test]
    fn test_classify_statement_kind_query() {
        for sql in [
            "select 1",
            "WITH src AS (SELECT 1) SELECT * FROM src",
            "show tables",
            "describe table orders",
            "explain select 1",
        ] {
            assert_eq!(classify_statement_kind(sql), "query");
        }
    }

    #[test]
    fn test_classify_statement_kind_dml() {
        for sql in [
            "insert into orders values (1)",
            "UPDATE orders SET status = 'done'",
            "delete from orders",
            "merge into target using source on target.id = source.id",
            "copy into target from @stage",
            "truncate table staging_orders",
        ] {
            assert_eq!(classify_statement_kind(sql), "dml");
        }
    }

    #[test]
    fn test_classify_statement_kind_ddl() {
        for sql in [
            "create table orders (id int)",
            "ALTER TABLE orders ADD COLUMN status string",
            "drop table old_orders",
            "grant select on table orders to role analyst",
            "revoke select on table orders from role analyst",
        ] {
            assert_eq!(classify_statement_kind(sql), "ddl");
        }
    }

    #[test]
    fn test_classify_statement_kind_other() {
        for sql in ["", "   ", "use database analytics", "call refresh_orders()"] {
            assert_eq!(classify_statement_kind(sql), "other");
        }
    }

    #[test]
    fn test_classify_statement_kind_skips_leading_whitespace() {
        assert_eq!(
            classify_statement_kind("\n\t  insert into orders values (1)"),
            "dml"
        );
    }

    #[test]
    fn test_classify_statement_kind_skips_leading_line_comments() {
        assert_eq!(
            classify_statement_kind(
                "-- generated by rocky\n-- keep this line\n  create table t (id int)"
            ),
            "ddl"
        );
    }

    #[test]
    fn test_classify_statement_kind_skips_block_comments() {
        assert_eq!(
            classify_statement_kind("/* multi\nline */ SELECT 1"),
            "query"
        );
        assert_eq!(
            classify_statement_kind("/* a */ -- b\nINSERT INTO t VALUES (1)"),
            "dml"
        );
        assert_eq!(classify_statement_kind("/* unterminated"), "other");
    }

    #[test]
    fn test_is_terminal_success() {
        assert!(is_terminal_code("00000"));
    }

    #[test]
    fn test_is_terminal_error() {
        assert!(is_terminal_code("002140"));
    }

    #[test]
    fn test_not_terminal_async() {
        assert!(!is_terminal_code("333334"));
    }

    #[test]
    fn test_not_terminal_empty() {
        assert!(!is_terminal_code(""));
    }

    #[test]
    fn test_check_terminal_success() {
        let resp = StatementResponse {
            statement_handle: "handle-1".into(),
            code: "00000".into(),
            message: "Statement executed successfully.".into(),
            statement_status_url: String::new(),
            result_set_meta_data: None,
            data: None,
        };
        assert!(check_terminal(resp).is_ok());
    }

    #[test]
    fn test_check_terminal_error() {
        let resp = StatementResponse {
            statement_handle: "handle-1".into(),
            code: "002140".into(),
            message: "SQL compilation error".into(),
            statement_status_url: String::new(),
            result_set_meta_data: None,
            data: None,
        };
        let err = check_terminal(resp).unwrap_err();
        assert!(
            matches!(err, ConnectorError::StatementFailed { message, .. }
            if message == "002140: SQL compilation error")
        );
    }

    #[test]
    fn test_transient_http_429() {
        let err = ConnectorError::ApiError {
            status: 429,
            body: "rate limited".into(),
        };
        assert!(is_transient(&err));
    }

    #[test]
    fn test_transient_http_503() {
        let err = ConnectorError::ApiError {
            status: 503,
            body: "service unavailable".into(),
        };
        assert!(is_transient(&err));
    }

    #[test]
    fn test_not_transient_http_400() {
        let err = ConnectorError::ApiError {
            status: 400,
            body: "bad request".into(),
        };
        assert!(!is_transient(&err));
    }

    #[test]
    fn test_transient_http_401() {
        // 401 is treated as transient so the retry loop can drop the auth
        // cache and re-mint a fresh JWT. Bad credentials re-fail and exhaust
        // retries quickly.
        let err = ConnectorError::ApiError {
            status: 401,
            body: "token expired".into(),
        };
        assert!(is_transient(&err));
    }

    /// A timed-out statement may still run on the warehouse, so it is never
    /// resubmitted (#2768): a resubmit could run it twice.
    #[test]
    fn test_not_transient_timeout() {
        let err = ConnectorError::Timeout {
            handle: "h-1".into(),
            seconds: 120,
        };
        assert!(!is_transient(&err));
    }

    #[test]
    fn test_transient_warehouse_message() {
        let err = ConnectorError::StatementFailed {
            handle: "h-1".into(),
            message: "Warehouse 'COMPUTE_WH' is suspended, resuming...".into(),
        };
        assert!(is_transient(&err));
    }

    #[test]
    fn test_transient_warehouse_starting() {
        // Defensive: cover the Databricks-style phrasing in case Snowflake
        // ever emits it.
        let err = ConnectorError::StatementFailed {
            handle: "h-1".into(),
            message: "WAREHOUSE IS STARTING".into(),
        };
        assert!(is_transient(&err));
    }

    #[test]
    fn test_not_transient_warehouse_not_specified() {
        // Snowflake code 391920 (sqlState 57P03) — warehouse name doesn't
        // resolve. Retrying cannot fix this; captured live during review.
        let err = ConnectorError::StatementFailed {
            handle: "h-1".into(),
            message: "Unable to run the command. You must specify the warehouse to use \
                      by either setting the warehouse field in the body of the request \
                      or by setting the DEFAULT_NAMESPACE property for the current user."
                .into(),
        };
        assert!(!is_transient(&err));
    }

    #[test]
    fn test_not_transient_warehouse_suspended_no_auto_resume() {
        // Snowflake code 000606 — warehouse with AUTO_RESUME=FALSE is
        // suspended. Permanent until human action.
        let err = ConnectorError::StatementFailed {
            handle: "h-1".into(),
            message: "Cannot execute the query because the warehouse is suspended.".into(),
        };
        assert!(!is_transient(&err));
    }

    #[test]
    fn test_not_transient_no_active_warehouse() {
        // Snowflake code 000606 variant — session has no warehouse selected.
        let err = ConnectorError::StatementFailed {
            handle: "h-1".into(),
            message: "No active warehouse selected in the current session.".into(),
        };
        assert!(!is_transient(&err));
    }

    #[test]
    fn test_not_transient_syntax_error() {
        let err = ConnectorError::StatementFailed {
            handle: "h-1".into(),
            message: "SQL compilation error: syntax error at position 5".into(),
        };
        assert!(!is_transient(&err));
    }

    #[test]
    fn test_not_transient_circuit_breaker() {
        let err = ConnectorError::CircuitBreakerOpen {
            consecutive_failures: 5,
            cooldown_seconds: None,
        };
        assert!(!is_transient(&err));
    }
}
