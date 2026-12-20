//! Authentication and CORS configuration for the HTTP API.
//!
//! `rocky serve` ships behind a Bearer-token auth middleware and a
//! configurable CORS allowlist. The defaults are deliberately tight:
//!
//! - When `auth` is `Some`, every request to `/api/v1/*`, `/`, or
//!   `/dashboard` must carry an `Authorization: Bearer <token>` header
//!   that matches via constant-time comparison. `/api/v1/health` is
//!   always auth-exempt so liveness probes work.
//! - When `auth` is `None`, the server refuses to start unless the
//!   bind host is `127.0.0.1` / `localhost` (loopback only). This keeps
//!   the LAN-leak class of bug from regressing on a forgotten `--host`
//!   override. A loopback bind also runs the `Host`/`Origin` guard
//!   ([`require_known_host`]), so a web page that rebinds its own name to
//!   `127.0.0.1` cannot use the token-less server (#2322).
//! - A configured token also carries a [`TokenScope`]. `Full` is the
//!   historical all-or-nothing token. `ReadOnly` authenticates exactly the
//!   same way but is refused `403` on any request whose HTTP method is not
//!   safe — see [`is_safe_method`]. A browser UI can hold a `ReadOnly`
//!   token without one leak of that token reaching a warehouse mutation
//!   *through the token*.
//!
//! One limit worth stating, because the scope does not cover it: the webhook
//! ingress is Bearer-exempt, so a `ReadOnly` token has no say over it. On
//! `serve --scheduler` bound to loopback with no `ROCKY_WEBHOOK_SECRET`, that
//! route accepts an unsigned `POST` and spools work for the resident
//! reconciler — reachable by same-origin script with no token at all. That is
//! pre-existing behaviour the scope neither adds nor removes, but it means a
//! read-scoped token is not by itself a browser-safety guarantee in that one
//! configuration. Setting `ROCKY_WEBHOOK_SECRET` closes it. Pinned by
//! `rocky_cli::api::tests::read_scope_does_not_reach_the_unsigned_loopback_webhook`.
//!
//! CORS defaults mirror the auth posture: an empty allowlist means
//! same-origin only (no `Access-Control-Allow-Origin` header). Origins
//! are configured via `--allowed-origin` on the CLI or `[serve]
//! allowed_origins = [...]` in `rocky.toml` (Phase 2 — the CLI flag is
//! the source of truth today).

use std::sync::Arc;

use axum::Json;
use axum::extract::{Request, State};
use axum::http::{HeaderName, HeaderValue, Method, StatusCode, header};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use tower_http::cors::{AllowOrigin, CorsLayer};

use crate::state::ServerState;
use crate::token_file::TokenFile;

/// What a configured `rocky serve` Bearer token is allowed to do.
///
/// Deliberately an enum rather than an `is_readonly: bool`: a new privilege
/// tier has to come to the `match` in [`require_bearer_token`], which has no
/// `_ =>` arm, so it cannot be added without deciding what it may mutate.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum TokenScope {
    /// Every route the router serves, mutating included. The historical
    /// (and default) behaviour of a configured token.
    #[default]
    Full,
    /// Safe HTTP methods only. Authenticates normally; any other method is
    /// refused `403` before it reaches the router.
    ReadOnly,
}

impl TokenScope {
    /// The spellings accepted on `--token-scope` and in
    /// `ROCKY_SERVE_TOKEN_SCOPE`, in CLI-flag order.
    pub const VALUE_NAMES: &'static [&'static str] = &["full", "read-only"];
}

impl std::str::FromStr for TokenScope {
    type Err = UnknownTokenScope;

    /// Exact, lowercase, hyphenated — one spelling per scope. Anything else
    /// is an error rather than a silent fall back to [`TokenScope::Full`]:
    /// the flag is validated by clap, but `ROCKY_SERVE_TOKEN_SCOPE` is not,
    /// and a typo there must not quietly hand out a full-scope token.
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "full" => Ok(Self::Full),
            "read-only" => Ok(Self::ReadOnly),
            other => Err(UnknownTokenScope(other.to_string())),
        }
    }
}

/// A `--token-scope` / `ROCKY_SERVE_TOKEN_SCOPE` value that names no scope.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error(
    "unknown token scope `{0}` (expected one of: {expected})",
    expected = TokenScope::VALUE_NAMES.join(", ")
)]
pub struct UnknownTokenScope(pub String);

/// The Bearer token `rocky serve` was configured with, and the scope it grants.
///
/// The secret and its scope are one value, not two fields on [`ServerState`],
/// so a scope can never be configured without a token to attach it to. That
/// shape is what makes "the operator asked for read-only but no token was set,
/// so everything stayed mutable" unrepresentable rather than a silent
/// fail-open.
#[derive(Clone)]
pub struct ServeToken {
    /// The expected Bearer secret. Compared in constant time.
    pub secret: String,
    /// What this token may do.
    pub scope: TokenScope,
}

impl ServeToken {
    /// A full-scope token — the historical all-or-nothing behaviour.
    pub fn full(secret: impl Into<String>) -> Self {
        Self {
            secret: secret.into(),
            scope: TokenScope::Full,
        }
    }

    /// A read-scoped token: authenticates, but only safe methods pass.
    pub fn read_only(secret: impl Into<String>) -> Self {
        Self {
            secret: secret.into(),
            scope: TokenScope::ReadOnly,
        }
    }
}

/// Hand-written so the secret never reaches a log line, a panic message, or a
/// `#[derive(Debug)]` on any struct that comes to hold a `ServeToken`.
impl std::fmt::Debug for ServeToken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ServeToken")
            .field("secret", &"<redacted>")
            .field("scope", &self.scope)
            .finish()
    }
}

/// How `rocky serve` authenticates a request.
///
/// One enum, matched with no `_ =>` arm, so a server cannot hold a token file
/// and be read as "no token" by code that only knows the shared token.
#[derive(Debug, Clone)]
pub enum ServeAuth {
    /// No credential is asked for: a loopback server with no token.
    Open,
    /// One secret with one scope. It says what a caller may do, not who it is.
    Shared(ServeToken),
    /// Named tokens, one entry per token (`--token-file`).
    Named(TokenFile),
}

impl ServeAuth {
    /// Whether no credential is asked for.
    pub fn is_open(&self) -> bool {
        match self {
            Self::Open => true,
            Self::Shared(_) | Self::Named(_) => false,
        }
    }

    /// The shared token. `None` for [`Self::Open`] **and** [`Self::Named`], so
    /// it never answers "is a token required?"; [`Self::is_open`] does.
    pub fn shared(&self) -> Option<&ServeToken> {
        match self {
            Self::Shared(token) => Some(token),
            Self::Open | Self::Named(_) => None,
        }
    }
}

impl From<Option<ServeToken>> for ServeAuth {
    fn from(token: Option<ServeToken>) -> Self {
        token.map_or(Self::Open, Self::Shared)
    }
}

/// Whether `method` is an HTTP *safe* method — one defined to be read-only.
///
/// This is the whole derivation behind [`TokenScope::ReadOnly`]. It is an
/// explicit allowlist of three methods, so it is fail-closed by construction:
/// a method nobody anticipated — `PROPFIND`, a future verb, an arbitrary
/// extension token hyper hands through — is refused because it is not on the
/// list, not permitted because it is not on a list of known-mutating verbs.
///
/// Deriving the refusal from the method rather than from the path is what
/// makes a route added tomorrow safe with no edit here: `POST /api/v1/<new>`
/// is refused for a read-scoped token the moment it exists, because the
/// middleware runs before the router and never consults the path.
///
/// State that precisely, because it has two real limits and neither is
/// covered by the method check:
///
/// 1. It holds only for routes **inside** the wrapped router. A route
///    registered after `Router::layer` in `rocky_cli::api::router` is outside
///    this middleware entirely — that is why the router's own doc makes
///    registration order rule 1, and why
///    `every_declared_route_is_auth_wrapped_except_health` probes it.
/// 2. It classifies the **method**, not the handler. A `GET` handler with a
///    mutating effect would pass, and one class of write already does.
///
///    **Corrected 2026-08-29** — the earlier note here claimed "no `GET`
///    handler performs a durable write, only `get_job`'s in-memory cache
///    upsert". That was false, and it was false because the audit read
///    handler bodies and stopped there. The write is one call deeper:
///    `StateStore::open_inner` (`rocky-core/src/state.rs`) begins a redb
///    write transaction and commits it on EVERY open — the `OpenMode`
///    argument gates the migration/stamp logic *inside* the transaction, not
///    whether one is opened. So `open_read_only` commits a write transaction
///    too, and every `GET` that reads the state store does likewise.
///
///    **Corrected again, C1-P1b (#1978)** — the paragraph above describes
///    behaviour that no longer exists. `open_read_only` now judges a store by
///    its table set in a READ transaction and takes no write transaction
///    against a store that holds anything: no stamp, no upgrade, no table
///    creation; a store missing a table is refused
///    (`StateError::ReadOnlyNeedsInit`). #1545 had fixed only the case where
///    the stamp read exactly the current version. What is left:
///    - A read-only open of a path with NO state file still creates the file
///      and its tables, unstamped — the pre-existing first-run bootstrap.
///      Tracked as #1980.
///    - redb's own open-time recovery of an uncleanly closed file is not a
///      Rocky transaction and is unchanged.
///
///    Do not restate the old claim. Adding a genuinely mutating `GET` would
///    still break this silently, so don't.
///
/// `TRACE` is deliberately absent even though RFC 9110 classifies it as safe:
/// nothing routes it, and refusing it keeps the cross-site-tracing shape off
/// the list entirely.
pub fn is_safe_method(method: &Method) -> bool {
    *method == Method::GET || *method == Method::HEAD || *method == Method::OPTIONS
}

/// Exact paths that bypass the Bearer-token middleware. `/api/v1/health` is
/// the canonical liveness probe — orchestrators and load balancers need
/// to hit it without a token.
///
/// This is an exact-match set. The one *class* of prefix exemption is the
/// webhook ingress (see [`is_webhook_trigger_path`]), which carries its own
/// HMAC authentication instead of the Bearer token.
///
/// **An entry here bypasses the [`TokenScope`] check as well as the token**,
/// because the exemption returns before either runs. The method-derived
/// refusal therefore does not cover these paths. Keep this set to routes that
/// serve safe methods only — a mutating route added here would be reachable by
/// a read-scoped token (and by no token at all). The webhook prefix is the
/// deliberate exception: it is a `POST`, and it is expected to authenticate
/// itself with an `X-Rocky-Signature` HMAC over the raw body instead of the
/// Bearer token.
///
/// "Expected to" is exact. The handler verifies an HMAC **only when a secret
/// is configured** (`ROCKY_WEBHOOK_SECRET`). On a loopback bind with no
/// secret it accepts unsigned `POST`s as a documented dev convenience, and
/// this exemption means the Bearer token and its scope have no say over that
/// — so in that one configuration the webhook is a mutating route reachable
/// with no credential. Pre-existing, unchanged here, and pinned by
/// `rocky_cli::api::tests::read_scope_does_not_reach_the_unsigned_loopback_webhook`.
const AUTH_EXEMPT_PATHS: &[&str] = &["/api/v1/health"];

/// The single-segment prefix under which webhook ingress routes live. A request
/// to `<PREFIX><pipeline>` is exempt from the Bearer token because the handler
/// verifies an `X-Rocky-Signature` HMAC over the raw body instead.
const WEBHOOK_TRIGGER_PREFIX: &str = "/api/v1/hooks/trigger/";

/// Whether `path` is a webhook-ingress route eligible for the HMAC-auth
/// exemption from the Bearer middleware.
///
/// Path shape only — this says nothing about whether the handler will
/// actually check an HMAC. See [`AUTH_EXEMPT_PATHS`] for when it does not.
///
/// The exemption is deliberately the **tightest** possible: the path must be a
/// single non-empty segment directly under [`WEBHOOK_TRIGGER_PREFIX`] — the
/// remainder after the prefix must be non-empty and contain no `/`. This means
/// none of the classic bypass shapes are ever exempted, because each contains a
/// `/` in the post-prefix remainder:
///
/// - traversal: `/api/v1/hooks/trigger/../jobs` → remainder `../jobs`
/// - percent-encoded traversal: `/api/v1/hooks/trigger/%2e%2e/jobs`
/// - a trailing/extra segment: `/api/v1/hooks/trigger/x/y`
/// - a bare/double slash: `/api/v1/hooks/trigger/` or `//`
///
/// axum's router matches these against the same raw `uri().path()` this checks
/// (matchit does not collapse `..`), so a path that is not exempted here is also
/// not routed to the single-segment `{pipeline}` handler — the middleware view
/// and the router view cannot diverge into a bypass.
fn is_webhook_trigger_path(path: &str) -> bool {
    match path.strip_prefix(WEBHOOK_TRIGGER_PREFIX) {
        Some(rest) => !rest.is_empty() && !rest.contains('/'),
        None => false,
    }
}

/// Bearer-token auth middleware.
///
/// Extracts the configured token from [`ServerState`] and requires every
/// non-exempt request to carry `Authorization: Bearer <token>`. Token
/// comparison is constant-time so timing oracles can't be used to leak
/// the token byte-by-byte.
///
/// When no token is configured (loopback-only deployments) the middleware
/// is a no-op — but `rocky serve` refuses to bind a non-loopback host
/// without one, and on a loopback bind [`require_known_host`] refuses a
/// request that does not name this server, so the no-op path is safe.
///
/// With a token file ([`ServeAuth::Named`]) the same steps run against the
/// file's entries, and the request carries the [`crate::token_file::Caller`]
/// on to the handlers.
///
/// An authenticated request is then checked against the token's
/// [`TokenScope`]. A [`TokenScope::ReadOnly`] token is refused `403` unless
/// its method is safe ([`is_safe_method`]). The order matters: authenticate
/// first, so a wrong token is always `401` and the `403` never becomes an
/// oracle for which routes exist or mutate.
///
/// ```text
/// request
///   ├─ exempt path? ────────────────► handler   (health, HMAC webhook)
///   ├─ no token configured? ────────► handler   (loopback-only mode)
///   ├─ Bearer header present
///   │    └─ wrong? ─────────────────► 401 unauthorized
///   ├─ no Bearer header (--ui only): the session cookie
///   │    ├─ missing / wrong? ───────► 401 unauthorized
///   │    └─ unsafe method without an allowed Origin
///   │       AND `X-Rocky-UI: 1`? ───► 403 ui_write_not_from_ui
///   ├─ scope Full ──────────────────► handler
///   └─ scope ReadOnly
///        ├─ GET / HEAD / OPTIONS ───► handler
///        └─ anything else ──────────► 403 forbidden_read_only_token
/// ```
///
/// A rejected request carries the same `{code, message, remediation_hint}`
/// error envelope shape the `/api/v1` handlers use — never an empty body.
pub async fn require_bearer_token(
    State(state): State<Arc<ServerState>>,
    mut request: Request,
    next: Next,
) -> Response {
    let path = request.uri().path();
    // Health is exact-exempt; webhook ingress is prefix-exempt because it
    // carries its own HMAC auth. Both bypass the Bearer token here — and, by
    // returning first, the scope check below too. See `AUTH_EXEMPT_PATHS`.
    if AUTH_EXEMPT_PATHS.contains(&path) || is_webhook_trigger_path(path) {
        return next.run(request).await;
    }

    // `Some` scope: authenticated. The arms own what they read from the
    // request, because it cannot be borrowed across the token-file read.
    let (scope, caller) = match &state.auth {
        // No token configured → loopback-only mode.
        ServeAuth::Open => return next.run(request).await,
        ServeAuth::Shared(token) => {
            let matched = match Credential::of(&state, &request) {
                Credential::Bearer(secret) => {
                    constant_time_eq(secret.as_bytes(), token.secret.as_bytes())
                }
                Credential::Cookies(cookies) => {
                    let cookies: Vec<&str> = cookies.iter().map(String::as_str).collect();
                    crate::ui_session::cookie_authenticates(&state.ui_session_key, token, &cookies)
                }
                Credential::Absent => false,
            };
            if !matched {
                return unauthorized_response();
            }
            (token.scope, None)
        }
        ServeAuth::Named(file) => {
            let caller = match Credential::of(&state, &request) {
                Credential::Bearer(secret) => file.authenticate_secret(&secret).await,
                Credential::Cookies(cookies) => {
                    file.authenticate_cookie(&state.ui_session_key, &cookies)
                        .await
                }
                Credential::Absent => None,
            };
            let Some(caller) = caller else {
                return unauthorized_response();
            };
            (caller.scope, Some(caller))
        }
    };

    // A browser adds a cookie by itself, so a cookie-authenticated write must
    // also prove it came from this server's own page.
    if request.headers().get(header::AUTHORIZATION).is_none()
        && !is_safe_method(request.method())
        && !cookie_write_is_from_this_ui(&state, &request)
    {
        return envelope_response(
            StatusCode::FORBIDDEN,
            "ui_write_not_from_ui",
            "a write with the UI session cookie must carry this server's Origin \
             and `X-Rocky-UI: 1`",
            "make changes from the page this server serves, or send \
             `Authorization: Bearer <token>` instead of the cookie",
        );
    }

    // Authenticated. Now: is this token allowed to do what it is asking?
    // Exhaustive on purpose — no `_ =>` arm, so a future scope variant fails
    // to compile here until someone decides what it may mutate.
    match scope {
        TokenScope::Full => {}
        TokenScope::ReadOnly => {
            if !is_safe_method(request.method()) {
                return forbidden_read_only_response();
            }
        }
    }

    // The one place a request gets its caller. Handlers read it back; with a
    // token file, a request without one is refused there too.
    if let Some(caller) = caller {
        request.extensions_mut().insert(caller);
    }
    next.run(request).await
}

/// The credential a request presents.
enum Credential {
    /// `Authorization: Bearer <secret>`.
    Bearer(String),
    /// No `Authorization` header, on a server with a UI: its `Cookie` headers.
    Cookies(Vec<String>),
    /// Nothing this server reads, or an `Authorization` header that is not a
    /// Bearer one.
    Absent,
}

impl Credential {
    /// An `Authorization` header decides on its own: a wrong one is a 401 even
    /// when a valid cookie rides along, so one request never mixes credentials.
    fn of(state: &ServerState, request: &Request) -> Self {
        if let Some(value) = request.headers().get(header::AUTHORIZATION) {
            return match value.to_str().ok().and_then(|h| h.strip_prefix("Bearer ")) {
                Some(secret) => Self::Bearer(secret.to_string()),
                None => Self::Absent,
            };
        }
        if state.ui.is_none() {
            return Self::Absent;
        }
        Self::Cookies(
            request
                .headers()
                .get_all(header::COOKIE)
                .iter()
                .filter_map(|v| v.to_str().ok().map(str::to_owned))
                .collect(),
        )
    }
}

/// Whether a cookie-authenticated write names this server's own origin and
/// carries `X-Rocky-UI: 1`.
///
/// The origin must be present AND this server's own: a missing one is refused
/// too. Stricter than the `--ui` Origin guard, which accepts any port on a
/// loopback host: a page served by another local app shares this cookie
/// (cookies do not separate ports), so only the exact `scheme://Host` the
/// request names, or an `--allowed-origin` entry, may write. With
/// `--tls-terminated` the page must also have come over `https`
/// ([`crate::ui::HostGuard::write_origin_allowed`]).
fn cookie_write_is_from_this_ui(state: &ServerState, request: &Request) -> bool {
    let host = request
        .headers()
        .get(header::HOST)
        .and_then(|h| h.to_str().ok())
        .map(str::to_owned)
        .or_else(|| request.uri().authority().map(|a| a.as_str().to_owned()));
    // A `--ui` server always carries a host guard; a state built with a UI but
    // none names no host, so the write is refused.
    let origin = request
        .headers()
        .get(header::ORIGIN)
        .and_then(|o| o.to_str().ok());
    let origin_ok = state.host_guard.as_ref().is_some_and(|guard| {
        guard.host_allowed(host.as_deref().unwrap_or(""))
            && origin.is_some_and(|o| {
                guard.write_origin_allowed(o, host.as_deref(), &state.allowed_origins)
            })
    });
    let marker_ok = request
        .headers()
        .get(crate::ui_session::UI_WRITE_HEADER)
        .is_some_and(|v| v.as_bytes() == b"1");
    origin_ok && marker_ok
}

/// Build a `401` response carrying the structured `unauthorized` error
/// envelope + a `WWW-Authenticate: Bearer` challenge.
///
/// The body mirrors `rocky_cli::output::ErrorEnvelope`'s shape by hand: the
/// typed struct lives downstream in `rocky-cli` (the router's crate), so the
/// middleware — which must reject before any handler runs — emits the same
/// `{code, message, remediation_hint}` JSON directly.
fn unauthorized_response() -> Response {
    let body = serde_json::json!({
        "code": "unauthorized",
        "message": "missing or invalid bearer token",
        "remediation_hint": "supply `Authorization: Bearer <token>`",
    });
    (
        StatusCode::UNAUTHORIZED,
        [(header::WWW_AUTHENTICATE, HeaderValue::from_static("Bearer"))],
        Json(body),
    )
        .into_response()
}

/// Build a `403` response for a read-scoped token that tried to mutate.
///
/// `403`, not `401`: the credential was accepted, so re-authenticating with
/// the same token will never help, and no `WWW-Authenticate` challenge is
/// sent. Body shape mirrors [`unauthorized_response`] (and, through it,
/// `rocky_cli::output::ErrorEnvelope`) so every error on this API carries the
/// same `{code, message, remediation_hint}` envelope.
fn forbidden_read_only_response() -> Response {
    let body = serde_json::json!({
        "code": "forbidden_read_only_token",
        "message": "this bearer token is read-only; only GET, HEAD, and OPTIONS are permitted",
        "remediation_hint": "use a full-scope token for mutating routes (`rocky serve --token-scope full`, the default; or `scope = \"full\"` in the token file)",
    });
    (StatusCode::FORBIDDEN, Json(body)).into_response()
}

/// The `Host` and `Origin` guard of `rocky serve`, applied before routing to
/// every request, UI files and API alike.
///
/// A browser reaches a loopback server by a name, and a name can be made to
/// point at `127.0.0.1` by an attacker's DNS (rebinding). A loopback server
/// with no token answers every route, writes included, so without this guard
/// a web page could rebind its own name and `POST /api/v1/jobs/run` on the
/// visitor's machine (#2322). So a `Host` that is not one of this server's
/// names is answered `421`, and a present `Origin` that is neither the
/// server's own nor an `--allowed-origin` entry is answered `403`. Both carry
/// the envelope.
///
/// It runs wherever [`ServerState::host_guard`] is set: `rocky serve` sets it
/// on every loopback bind, on every `--ui` bind and with `--tls-terminated`. A
/// non-loopback bind with neither flag has no guard: it is reached by names the
/// server cannot know (a container's service name, a pod IP), and it must carry
/// a token. A state with a UI but no guard is refused outright, so the UI never
/// runs unguarded.
///
/// Two edges the first version got wrong. The liveness route
/// (`AUTH_EXEMPT_PATHS`) is exempt: a kubelet probes it with the pod IP as
/// `Host`, a name the server cannot know, and the route carries no token and
/// no data. And a request with no `Host` at all (HTTP/1.0, or HTTP/2 where
/// the name travels as `:authority`) is checked against the URI's authority
/// and refused when that is absent too, so the guard never waves through the
/// absence of the header it exists to check.
pub async fn require_known_host(
    State(state): State<Arc<ServerState>>,
    request: Request,
    next: Next,
) -> Response {
    let guard = match (state.host_guard.as_ref(), state.ui.is_some()) {
        (Some(guard), _) => Some(guard),
        (None, false) => return next.run(request).await,
        (None, true) => None,
    };
    // The liveness route is exempt. A kubelet or a load balancer probes it
    // with the pod's IP as `Host`, a name this server cannot know in advance,
    // and the route carries no token and no data: refusing it would only turn
    // a healthy pod unready. Everything else must name this server.
    if AUTH_EXEMPT_PATHS.contains(&request.uri().path()) {
        return next.run(request).await;
    }
    // HTTP/1.1 carries the name in `Host`; HTTP/2 carries it in `:authority`,
    // which hyper exposes on the URI. A request with neither names nobody
    // and is refused: the guard fails closed, it does not wave through the
    // absence of the one header it exists to check.
    let host = request
        .headers()
        .get(header::HOST)
        .and_then(|h| h.to_str().ok())
        .map(str::to_owned)
        .or_else(|| request.uri().authority().map(|a| a.as_str().to_owned()));
    let accepted =
        guard.is_some_and(|guard| host.as_deref().is_some_and(|h| guard.host_allowed(h)));
    if !accepted {
        return envelope_response(
            StatusCode::MISDIRECTED_REQUEST,
            "host_not_allowed",
            "the request's Host header does not name this server",
            "reach the server by a loopback name (localhost, 127.0.0.1, [::1]), the bind host, \
             or a name passed with --allowed-host",
        );
    }
    if let Some(origin) = request.headers().get(header::ORIGIN) {
        let accepted = origin.to_str().is_ok_and(|o| {
            guard.is_some_and(|guard| guard.origin_allowed(o, &state.allowed_origins))
        });
        if !accepted {
            return envelope_response(
                StatusCode::FORBIDDEN,
                "origin_not_allowed",
                "the request's Origin is neither this server's own nor an allowed origin",
                "use the address the server printed, or pass the origin with --allowed-origin",
            );
        }
    }
    next.run(request).await
}

/// A refusal in the `{code, message, remediation_hint}` envelope shape the
/// `/api/v1` handlers use, for middleware that must answer before a handler.
fn envelope_response(status: StatusCode, code: &str, message: &str, hint: &str) -> Response {
    let body = serde_json::json!({
        "code": code,
        "message": message,
        "remediation_hint": hint,
    });
    (status, Json(body)).into_response()
}

/// Constant-time byte comparison. Returns `true` only if both slices have
/// the same length *and* every byte matches; runtime is independent of
/// the position of the first mismatch.
pub(crate) fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (x, y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

/// The origins CORS will actually enforce, paired with the header value it
/// enforces them as.
///
/// An origin that is not a valid header value is dropped with a warning — it
/// cannot be installed, so it allows nothing. That silent narrowing is why this
/// is a function rather than a `filter_map` inside [`build_cors_layer`]:
/// `GET /api/v1/settings` reports the CORS allowlist, and a report built from
/// the RAW `--allowed-origin` list would name an origin the browser will never
/// be granted. One derivation, two readers, so the report cannot drift from the
/// layer.
fn accepted_origins(allowed_origins: &[String]) -> Vec<(String, HeaderValue)> {
    allowed_origins
        .iter()
        .filter_map(|o| match HeaderValue::from_str(o) {
            Ok(v) => Some((o.clone(), v)),
            Err(e) => {
                tracing::warn!(origin = %o, error = %e, "invalid CORS origin, ignoring");
                None
            }
        })
        .collect()
}

/// The subset of `--allowed-origin` that [`build_cors_layer`] installs.
///
/// What a settings route must report: the enforced allowlist, not the typed
/// one.
pub fn enforced_cors_origins(allowed_origins: &[String]) -> Vec<String> {
    accepted_origins(allowed_origins)
        .into_iter()
        .map(|(origin, _)| origin)
        .collect()
}

/// Build the CORS layer from a configured allowlist.
///
/// - Empty allowlist → no `Access-Control-Allow-Origin` header is sent
///   (same-origin only). The dashboard at `/` is server-rendered HTML
///   and doesn't need cross-origin XHR, so this is the safe default.
/// - Non-empty allowlist → only the listed origins are accepted. We
///   restrict methods to `GET, POST, OPTIONS` and headers to
///   `Authorization, Content-Type` so the surface stays minimal.
///
/// Origins must be valid `Origin`-header values (e.g.
/// `http://localhost:5173`). Invalid entries are dropped with a
/// `tracing::warn`.
///
/// The advertised method list is deliberately **not** scope-aware. It says
/// `GET, POST, OPTIONS` whatever [`TokenScope`] the token carries, and omits
/// `HEAD`. That is a capability mismatch, not a bypass: this layer sits
/// outside [`require_bearer_token`], so it answers the preflight `OPTIONS`
/// itself and never reaches a handler, and the browser's subsequent real
/// `POST` still passes through the scope check and earns its `403`. Narrowing
/// the advertisement per scope would only move the refusal earlier, at the
/// cost of a second place where the safe-method list is written down — and a
/// second place is how the two drift.
pub fn build_cors_layer(allowed_origins: &[String]) -> CorsLayer {
    if allowed_origins.is_empty() {
        return CorsLayer::new();
    }

    let parsed: Vec<HeaderValue> = accepted_origins(allowed_origins)
        .into_iter()
        .map(|(_, value)| value)
        .collect();

    CorsLayer::new()
        .allow_origin(AllowOrigin::list(parsed))
        .allow_methods([Method::GET, Method::POST, Method::OPTIONS])
        .allow_headers([
            HeaderName::from_static("authorization"),
            HeaderName::from_static("content-type"),
        ])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn webhook_exemption_matches_a_single_pipeline_segment() {
        assert!(is_webhook_trigger_path("/api/v1/hooks/trigger/orders"));
        assert!(is_webhook_trigger_path(
            "/api/v1/hooks/trigger/my-pipeline.v2"
        ));
        // A percent-encoded slash in the pipeline name is one segment at the
        // raw-path level (axum decodes it only when extracting the param), and
        // still routes solely to the webhook handler — so exempting it is safe.
        assert!(is_webhook_trigger_path(
            "/api/v1/hooks/trigger/my%2fpipeline"
        ));
    }

    #[test]
    fn webhook_exemption_never_widens_to_another_route() {
        // Every classic bypass shape has a `/` in the post-prefix remainder, so
        // none is exempted — they fall through to the Bearer middleware.
        assert!(!is_webhook_trigger_path("/api/v1/hooks/trigger/../jobs"));
        assert!(!is_webhook_trigger_path(
            "/api/v1/hooks/trigger/../../jobs/run"
        ));
        assert!(!is_webhook_trigger_path(
            "/api/v1/hooks/trigger/%2e%2e/jobs"
        ));
        assert!(!is_webhook_trigger_path("/api/v1/hooks/trigger/x/y"));
        assert!(!is_webhook_trigger_path("/api/v1/hooks/trigger//"));
        // Empty pipeline segment and the bare prefix are not exempt.
        assert!(!is_webhook_trigger_path("/api/v1/hooks/trigger/"));
        assert!(!is_webhook_trigger_path("/api/v1/hooks/trigger"));
        // Unrelated routes are never exempt.
        assert!(!is_webhook_trigger_path("/api/v1/jobs/run"));
        assert!(!is_webhook_trigger_path("/api/v1/health"));
        // A path that merely embeds the prefix later is not exempt.
        assert!(!is_webhook_trigger_path(
            "/api/v1/jobs/../hooks/trigger/orders"
        ));
    }

    /// The safe-method allowlist, stated as an allowlist: three methods pass,
    /// and everything else — mutating verbs, RFC-safe-but-unrouted `TRACE`,
    /// a WebDAV verb, a bare extension token, and a lowercase `get` (HTTP
    /// methods are case-sensitive) — does not. The failures matter more than
    /// the passes: they are what "fail-closed on an unknown method" means.
    #[test]
    fn safe_methods_are_an_allowlist_not_a_denylist() {
        for m in [Method::GET, Method::HEAD, Method::OPTIONS] {
            assert!(is_safe_method(&m), "{m} is a safe method");
        }
        for m in [
            Method::POST,
            Method::PUT,
            Method::PATCH,
            Method::DELETE,
            Method::TRACE,
            Method::CONNECT,
        ] {
            assert!(!is_safe_method(&m), "{m} must not pass a read-only scope");
        }
        for raw in [b"PROPFIND".as_slice(), b"FROB", b"get", b"Get", b"MKCOL"] {
            let m = Method::from_bytes(raw).unwrap();
            assert!(
                !is_safe_method(&m),
                "{m}: a method nobody enumerated must be refused, not permitted"
            );
        }
    }

    /// Scope parsing is exact and fails closed. `--token-scope` is validated by
    /// clap, but `ROCKY_SERVE_TOKEN_SCOPE` is not — a typo there must be an
    /// error, never a quiet fall back to `Full`.
    #[test]
    fn token_scope_parses_exactly_two_spellings() {
        assert_eq!("full".parse::<TokenScope>().unwrap(), TokenScope::Full);
        assert_eq!(
            "read-only".parse::<TokenScope>().unwrap(),
            TokenScope::ReadOnly
        );
        for bad in ["readonly", "read_only", "Read-Only", "FULL", "", "ro"] {
            assert!(
                bad.parse::<TokenScope>().is_err(),
                "`{bad}` must not resolve to a scope"
            );
        }
        // Every spelling the CLI advertises must actually parse.
        for name in TokenScope::VALUE_NAMES {
            assert!(name.parse::<TokenScope>().is_ok(), "{name}");
        }
    }

    /// The historical behaviour is the default: a token with no scope named is
    /// a full-scope token, so existing deployments are unchanged.
    #[test]
    fn default_scope_is_full() {
        assert_eq!(TokenScope::default(), TokenScope::Full);
        assert_eq!(ServeToken::full("s").scope, TokenScope::Full);
        assert_eq!(ServeToken::read_only("s").scope, TokenScope::ReadOnly);
    }

    /// `ServeToken`'s hand-written `Debug` must never print the secret — it is
    /// one `tracing::debug!` away from a log file otherwise.
    #[test]
    fn serve_token_debug_redacts_the_secret() {
        let rendered = format!("{:?}", ServeToken::read_only("hunter2"));
        assert!(!rendered.contains("hunter2"), "secret leaked: {rendered}");
        assert!(rendered.contains("ReadOnly"), "scope should be visible");
    }

    /// The `403` body carries the same `{code, message, remediation_hint}`
    /// envelope every other error on this API uses.
    #[tokio::test]
    async fn forbidden_response_carries_the_error_envelope() {
        let resp = forbidden_read_only_response();
        assert_eq!(resp.status(), StatusCode::FORBIDDEN);
        // A rejected credential earns a challenge; an accepted-but-insufficient
        // one does not — re-sending the same token cannot help.
        assert!(resp.headers().get(header::WWW_AUTHENTICATE).is_none());
        let bytes = axum::body::to_bytes(resp.into_body(), 4096).await.unwrap();
        let body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(body["code"], "forbidden_read_only_token");
        assert!(body["message"].is_string());
        assert!(body["remediation_hint"].is_string());
    }

    /// The auth-exempt set bypasses the scope check as well as the token,
    /// because the exemption returns before either runs. Nothing enforces that
    /// its entries are read-only — so pin the set itself: it must stay at the
    /// liveness probe, and the one prefix exemption must stay the HMAC-authed
    /// webhook. A new entry here is a decision, not a detail.
    #[test]
    fn auth_exempt_set_is_pinned() {
        assert_eq!(AUTH_EXEMPT_PATHS, &["/api/v1/health"]);
        assert_eq!(WEBHOOK_TRIGGER_PREFIX, "/api/v1/hooks/trigger/");
    }

    #[test]
    fn constant_time_eq_matches_strings() {
        assert!(constant_time_eq(b"hello", b"hello"));
        assert!(!constant_time_eq(b"hello", b"world"));
        assert!(!constant_time_eq(b"hello", b"hello!"));
        assert!(!constant_time_eq(b"", b"x"));
        assert!(constant_time_eq(b"", b""));
    }

    #[test]
    fn cors_layer_empty_allowlist_is_minimal() {
        // Doesn't panic; the layer rejects cross-origin without an
        // explicit allow_origin call.
        let _layer = build_cors_layer(&[]);
    }

    /// Send a CORS preflight asking to send `X-Rocky-UI` from `origin`
    /// through [`build_cors_layer`], and return the response headers.
    async fn preflight_for_x_rocky_ui(allowed: &[String], origin: &str) -> axum::http::HeaderMap {
        use tower::ServiceExt as _;
        let app = axum::Router::new()
            .route("/api/v1/jobs/apply", axum::routing::post(|| async { "ok" }))
            .layer(build_cors_layer(allowed));
        let request = axum::http::Request::builder()
            .method(Method::OPTIONS)
            .uri("/api/v1/jobs/apply")
            .header(header::ORIGIN, origin)
            .header(header::ACCESS_CONTROL_REQUEST_METHOD, "POST")
            .header(header::ACCESS_CONTROL_REQUEST_HEADERS, "x-rocky-ui")
            .body(axum::body::Body::empty())
            .unwrap();
        app.oneshot(request).await.unwrap().headers().clone()
    }

    /// **A cross-origin page cannot preflight `X-Rocky-UI`.** A cookie write
    /// needs that header, and a browser sends a custom header cross-origin
    /// only after a preflight that allows it. So the preflight must never
    /// allow it:
    ///
    /// - no `--allowed-origin`: no `Access-Control-Allow-Origin` and no
    ///   `Access-Control-Allow-Headers` at all;
    /// - one allowed origin, asked from another origin: no
    ///   `Access-Control-Allow-Origin` (so the browser refuses);
    /// - one allowed origin, asked from that origin: the origin is allowed
    ///   (that is what the flag is for), but the allowed headers stay
    ///   `authorization, content-type`, without `x-rocky-ui`, so the browser
    ///   still refuses to send it. tower-http answers the configured header
    ///   list whatever is asked, so the list itself is what is pinned.
    #[tokio::test]
    async fn cors_preflight_never_allows_x_rocky_ui() {
        let headers = preflight_for_x_rocky_ui(&[], "https://evil.example").await;
        assert!(
            headers.get(header::ACCESS_CONTROL_ALLOW_ORIGIN).is_none(),
            "{headers:?}"
        );
        assert!(
            headers.get(header::ACCESS_CONTROL_ALLOW_HEADERS).is_none(),
            "{headers:?}"
        );

        let allowed = ["https://portal.example.test".to_string()];
        let headers = preflight_for_x_rocky_ui(&allowed, "https://evil.example").await;
        assert!(
            headers.get(header::ACCESS_CONTROL_ALLOW_ORIGIN).is_none(),
            "{headers:?}"
        );

        let headers = preflight_for_x_rocky_ui(&allowed, "https://portal.example.test").await;
        assert_eq!(
            headers
                .get(header::ACCESS_CONTROL_ALLOW_ORIGIN)
                .and_then(|v| v.to_str().ok()),
            Some("https://portal.example.test"),
            "{headers:?}"
        );
        let allow_headers: Vec<String> = headers
            .get_all(header::ACCESS_CONTROL_ALLOW_HEADERS)
            .iter()
            .flat_map(|v| v.to_str().unwrap_or("").split(','))
            .map(|h| h.trim().to_ascii_lowercase())
            .collect();
        assert!(
            !allow_headers.iter().any(|h| h == "x-rocky-ui" || h == "*"),
            "{allow_headers:?}"
        );
        assert!(
            allow_headers.contains(&"authorization".to_string()),
            "{allow_headers:?}"
        );
    }

    #[test]
    fn cors_layer_drops_invalid_origins() {
        // Invalid origin strings (those containing control chars) should
        // be filtered out without panicking.
        let _layer = build_cors_layer(&[
            "http://localhost:5173".to_string(),
            "bad\norigin".to_string(),
        ]);
    }
}
