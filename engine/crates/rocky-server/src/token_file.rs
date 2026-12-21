//! The named-token file behind `rocky serve --token-file`.
//!
//! One entry per token. An entry names the person who holds the token, so the
//! server can say who sent a request (`docs/adr/ADR-IDENTITY-WRITES.md`):
//!
//! ```toml
//! [[token]]
//! token_id = "alice-laptop"
//! name = "alice"
//! class = "human"
//! scope = "full"
//! digest = "sha256:<64 hex>"
//! expires = "2027-06-30T00:00:00Z"   # or "never"
//! revoked = false
//! ```
//!
//! ```text
//!   request ─▶ well-formed credential? ─▶ read + validate the file ─▶ match ─▶ live? ─▶ Caller
//!                   │ no                        │ any failure          │ no      │ no
//!                   └────────────▶ 401 ◀────────┴──────────────────────┴─────────┘
//! ```
//!
//! **The file is read and fully validated on every request that carries a
//! well-formed credential.** There is no cache and no watcher, so a revoked,
//! removed or expired token stops working on the next request, and every rule
//! that holds at start-up holds for a later edit too. A file that fails any
//! rule refuses every token: it is never partly applied.
//!
//! What a match proves is that the caller holds that token. It is the
//! server's word. A process on the same host that can write the state store
//! can write the same name, so no gate reads the name.

use std::collections::{BTreeSet, HashMap};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use chrono::{DateTime, SecondsFormat, Utc};
use rocky_core::config::{PolicyPrincipal, PrincipalId};
use serde::Deserialize;
use sha2::{Digest as _, Sha256};

use crate::auth::{TokenScope, constant_time_eq};
use crate::ui_session::UiSessionKey;

/// The prefix every named token's secret starts with, so a secret scanner can
/// find a leaked one.
pub const SECRET_PREFIX: &str = "rocky_";

/// The hex digits after [`SECRET_PREFIX`]: 256 random bits.
const SECRET_HEX_LEN: usize = 64;

/// The only digest form an entry may carry.
const DIGEST_PREFIX: &str = "sha256:";

/// The `expires` value of a token with no end.
const NEVER: &str = "never";

/// The largest token file the server reads.
const MAX_FILE_BYTES: u64 = 1024 * 1024;

/// How long one read of the file may take before the request is refused.
const READ_TIMEOUT: Duration = Duration::from_secs(5);

/// How many reads of the file run at once. A read that never returns (a
/// stalled mount) holds its lane, so it can block at most this many workers.
const READ_LANES: usize = 4;

/// How often the same refusal is logged again. Anyone who can reach the server
/// can send a well-formed credential, so one line per request would let them
/// fill the log.
const REFUSAL_LOG_INTERVAL: Duration = Duration::from_secs(60);

/// The shortest run of hex digits [`redact_hex`] hides: half a digest, so one
/// cut short by a bad edit is hidden too.
const REDACT_HEX_LEN: usize = 32;

/// The person behind a request, as a checked token named them.
///
/// The auth middleware attaches it to the request. Nothing else builds one
/// from a request, so a handler that holds a `Caller` holds a checked one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Caller {
    /// The person ([`PrincipalId`] grammar).
    pub name: PrincipalId,
    /// Which of the person's tokens was used.
    pub token_id: String,
    /// Whether the holder is a person or an agent.
    pub class: PolicyPrincipal,
    /// What the token may do.
    pub scope: TokenScope,
}

impl Caller {
    /// The actor a job record stores for this caller.
    pub fn job_actor(&self) -> rocky_core::state::PersistedJobActor {
        rocky_core::state::PersistedJobActor {
            name: self.name.to_string(),
            token_id: self.token_id.clone(),
        }
    }
}

/// Why the token file was refused. Text from the file passes [`redact_hex`]
/// first, so no message carries a digest, even one written in the wrong field.
#[derive(Debug, thiserror::Error)]
pub enum TokenFileError {
    /// The platform gives no file mode to check.
    #[error(
        "--token-file is supported on Unix only: on this platform the server cannot check who \
         may write the file"
    )]
    UnsupportedPlatform,
    /// The file, or a directory on the way to it, could not be read.
    #[error("cannot read {path}: {source}", path = path.display())]
    Io {
        /// What could not be read.
        path: PathBuf,
        /// The OS error.
        source: std::io::Error,
    },
    /// The path is, or goes through, the project.
    #[error(
        "{path} is inside the project ({root}). Keep the token file outside it: anything that can \
         edit the project could add a token",
        path = path.display(),
        root = root.display()
    )]
    InsideProject {
        /// The token file path as given.
        path: PathBuf,
        /// The project directory it is in.
        root: PathBuf,
    },
    /// Someone other than this user or root can change the file.
    #[error(
        "{path} can be changed by other local users. It must belong to the user running the \
         server (or root) and must not be writable by group or others (`chmod go-w`)",
        path = path.display()
    )]
    WritableByOthers {
        /// The file or directory.
        path: PathBuf,
    },
    /// The path does not end at a regular file.
    #[error("{path} is not a regular file", path = path.display())]
    NotAFile {
        /// The path.
        path: PathBuf,
    },
    /// More symlinks than a path may have.
    #[error("{path} goes through too many symlinks", path = path.display())]
    TooManyLinks {
        /// The token file path as given.
        path: PathBuf,
    },
    /// The file is larger than the server reads.
    #[error("the token file is larger than {MAX_FILE_BYTES} bytes")]
    TooLarge,
    /// Not the expected TOML. Names the line, never the text.
    #[error("the token file is not valid{}: {message}", line.map(|l| format!(" (line {l})")).unwrap_or_default())]
    Parse {
        /// The 1-based line, when the parser gives one.
        line: Option<usize>,
        /// The parser's message, without the source text.
        message: String,
    },
    /// An entry breaks a rule.
    #[error("token entry {entry}: {reason}")]
    Entry {
        /// The 1-based position of the entry in the file.
        entry: usize,
        /// What is wrong.
        reason: String,
    },
    /// A shared server's file holds a live full-scope token.
    #[error(
        "token entry {entry} (`{token_id}`) has scope `full`. A server on a non-loopback --host, \
         or one started with --allowed-host or --allowed-origin, takes only `read-only` named \
         tokens: this server cannot protect a personal write secret on the network. If a proxy in \
         front terminates TLS, restart with --tls-terminated and the proxy's name as \
         --allowed-host"
    )]
    FullScopeOnSharedServer {
        /// The 1-based position of the entry in the file.
        entry: usize,
        /// Its `token_id`.
        token_id: String,
    },
    /// The read did not finish in time, or its task failed.
    #[error("reading the token file did not finish")]
    ReadUnfinished,
}

impl TokenFileError {
    /// Whether the cause comes and goes with load, not with the file: a read
    /// that timed out, or an I/O error such as too many open files. A caller
    /// with no valid token can bring these on, so they stay rate limited
    /// across good reads. A missing file or a refused permission is a real
    /// break of the file.
    fn is_temporary(&self) -> bool {
        match self {
            Self::ReadUnfinished => true,
            Self::Io { source, .. } => !matches!(
                source.kind(),
                std::io::ErrorKind::NotFound | std::io::ErrorKind::PermissionDenied
            ),
            _ => false,
        }
    }
}

/// One entry as written. Every field is required, so an entry cut off by a
/// partial write does not parse.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawEntry {
    token_id: String,
    name: String,
    class: PolicyPrincipal,
    scope: String,
    digest: String,
    expires: String,
    revoked: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawFile {
    /// Required, so a file truncated to nothing is an error, not "no tokens".
    token: Vec<RawEntry>,
}

/// One validated entry.
#[derive(Clone)]
struct Entry {
    caller: Caller,
    digest: [u8; 32],
    /// `None` is `never`.
    expires: Option<DateTime<Utc>>,
    revoked: bool,
}

impl Entry {
    fn live(&self, now: DateTime<Utc>) -> bool {
        !self.revoked && self.expires.is_none_or(|at| now < at)
    }
}

/// Every entry of one read of the file.
pub struct TokenSet {
    entries: Vec<Entry>,
}

impl TokenSet {
    /// Parse and validate the file's text. `allow_full` is false on a shared
    /// server, where a live `full` entry refuses the whole file.
    fn parse(text: &str, allow_full: bool, now: DateTime<Utc>) -> Result<Self, TokenFileError> {
        let raw: RawFile = toml::from_str(text).map_err(|e| TokenFileError::Parse {
            line: e
                .span()
                .and_then(|span| text.get(..span.start))
                .map(|before| before.matches('\n').count() + 1),
            // Serde quotes a value of the wrong type.
            message: redact_hex(e.message()),
        })?;
        let mut ids = BTreeSet::new();
        let mut digests = BTreeSet::new();
        let mut entries = Vec::with_capacity(raw.token.len());
        for (index, raw) in raw.token.into_iter().enumerate() {
            let entry = index + 1;
            let bad = |reason: String| TokenFileError::Entry {
                entry,
                reason: redact_hex(&reason),
            };
            // The same grammar as a name: no separator, no case variants.
            let token_id: String = PrincipalId::try_from(raw.token_id)
                .map_err(|e| bad(format!("token_id: {e}")))?
                .into();
            let name =
                PrincipalId::parse_asserted(&raw.name).map_err(|e| bad(format!("name: {e}")))?;
            let scope: TokenScope = raw.scope.parse().map_err(|e| bad(format!("{e}")))?;
            let digest = parse_digest(&raw.digest).ok_or_else(|| {
                bad(format!(
                    "digest must be `{DIGEST_PREFIX}` and 64 lowercase hex characters"
                ))
            })?;
            let expires =
                parse_expires(&raw.expires).map_err(|reason| bad(format!("expires {reason}")))?;
            if !ids.insert(token_id.clone()) {
                return Err(bad(format!("token_id `{token_id}` is used twice")));
            }
            if !digests.insert(digest) {
                return Err(bad("its digest is used by an earlier entry".to_string()));
            }
            let parsed = Entry {
                caller: Caller {
                    name,
                    token_id,
                    class: raw.class,
                    scope,
                },
                digest,
                expires,
                revoked: raw.revoked,
            };
            if !allow_full && scope == TokenScope::Full && parsed.live(now) {
                return Err(TokenFileError::FullScopeOnSharedServer {
                    entry,
                    token_id: redact_hex(&parsed.caller.token_id),
                });
            }
            entries.push(parsed);
        }
        Ok(Self { entries })
    }

    /// How many entries authenticate at `now`.
    pub fn live_count(&self, now: DateTime<Utc>) -> usize {
        self.entries.iter().filter(|e| e.live(now)).count()
    }

    /// The live entry `matches` picks. Every entry is compared, so the time
    /// taken does not say which one matched.
    fn find(&self, now: DateTime<Utc>, matches: impl Fn(&Entry) -> bool) -> Option<Caller> {
        let mut found = None;
        for entry in &self.entries {
            if matches(entry) {
                found = Some(entry);
            }
        }
        found
            .filter(|entry| entry.live(now))
            .map(|entry| entry.caller.clone())
    }

    /// The caller whose secret is `secret`, if its entry is live.
    fn by_secret(&self, secret: &str, now: DateTime<Utc>) -> Option<Caller> {
        let presented: [u8; 32] = Sha256::digest(secret.as_bytes()).into();
        self.find(now, |entry| constant_time_eq(&presented, &entry.digest))
    }

    /// The caller whose session cookie is among `cookie_values`, if its entry
    /// is live. The value binds `token_id` and digest, so removing the entry
    /// or changing its digest ends the session.
    fn by_cookie(
        &self,
        key: &UiSessionKey,
        cookie_values: &[String],
        now: DateTime<Utc>,
    ) -> Option<Caller> {
        self.find(now, |entry| {
            let expected = cookie_value(key, entry);
            cookie_values.iter().fold(false, |hit, value| {
                constant_time_eq(value.as_bytes(), expected.as_bytes()) | hit
            })
        })
    }
}

fn cookie_value(key: &UiSessionKey, entry: &Entry) -> String {
    crate::ui_session::named_session_value(key, &entry.caller.token_id, &entry.digest)
}

/// `never` is `None`; anything else must be an RFC 3339 time.
fn parse_expires(text: &str) -> Result<Option<DateTime<Utc>>, &'static str> {
    if text == NEVER {
        return Ok(None);
    }
    DateTime::parse_from_rfc3339(text)
        .map(|at| Some(at.with_timezone(&Utc)))
        .map_err(|_| "must be `never` or an RFC 3339 time")
}

fn parse_digest(text: &str) -> Option<[u8; 32]> {
    let hex = text.strip_prefix(DIGEST_PREFIX)?;
    if !is_lower_hex_64(hex) {
        return None;
    }
    let mut out = [0u8; 32];
    for (byte, pair) in out.iter_mut().zip(hex.as_bytes().as_chunks::<2>().0) {
        *byte = u8::from_str_radix(std::str::from_utf8(pair).ok()?, 16).ok()?;
    }
    Some(out)
}

fn is_lower_hex_64(text: &str) -> bool {
    text.len() == SECRET_HEX_LEN
        && text
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

/// `text` with every run of [`REDACT_HEX_LEN`] or more hex digits replaced.
fn redact_hex(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(start) = rest.find(|c: char| c.is_ascii_hexdigit()) {
        let (before, tail) = rest.split_at(start);
        let end = tail
            .find(|c: char| !c.is_ascii_hexdigit())
            .unwrap_or(tail.len());
        let (run, after) = tail.split_at(end);
        out.push_str(before);
        out.push_str(if run.len() >= REDACT_HEX_LEN {
            "<redacted>"
        } else {
            run
        });
        rest = after;
    }
    out.push_str(rest);
    out
}

/// Whether `secret` has the shape of a named token. Checked before the file is
/// read, so a request with any other credential costs no read. It also keeps a
/// short, guessable secret out: a fast digest is safe only for random bits.
fn is_well_formed_secret(secret: &str) -> bool {
    secret
        .strip_prefix(SECRET_PREFIX)
        .is_some_and(is_lower_hex_64)
}

/// What a new token is for: the fields of its entry, as the operator gave them.
#[derive(Debug, Clone)]
pub struct NewToken {
    /// This token's own id.
    pub token_id: String,
    /// The person.
    pub name: String,
    /// Whether the holder is a person or an agent.
    pub class: PolicyPrincipal,
    /// What the token may do.
    pub scope: TokenScope,
    /// `never`, or an RFC 3339 time.
    pub expires: String,
}

/// A new secret and the file entry for it. It has no `Debug` and no
/// `Serialize`, so the secret cannot reach a log or a record by accident.
pub struct MintedToken {
    /// The secret, for the token's owner. Nothing else holds it.
    pub secret: String,
    /// The `[[token]]` entry as TOML. It holds the digest, not the secret.
    pub entry: String,
}

/// Why no token was made. No message carries the secret.
#[derive(Debug, thiserror::Error)]
pub enum MintError {
    /// A field breaks a rule of the token file.
    #[error("{field} {reason}")]
    Field {
        /// The field's name in the entry.
        field: &'static str,
        /// What is wrong.
        reason: String,
    },
    /// The operating system gave no random bits.
    #[error("the operating system gave no random bits: {0}")]
    Random(getrandom::Error),
    /// The server's own reader refused the entry.
    #[error("the new entry does not read back: {0}")]
    Unreadable(TokenFileError),
    /// The entry reads back, but the secret does not match it.
    #[error("the new entry does not match its secret")]
    Mismatch,
}

impl NewToken {
    /// Make a 256-bit secret and the entry for it. Nothing is stored.
    ///
    /// Every field is checked first, by the rules the server applies to the
    /// file. An `expires` that is not after `now` is refused too: the server
    /// accepts one, but a new token that is already dead is a mistake.
    ///
    /// # Errors
    ///
    /// [`MintError`]: no token was made.
    pub fn mint(&self, now: DateTime<Utc>) -> Result<MintedToken, MintError> {
        let bad = |field: &'static str, reason: String| MintError::Field {
            field,
            reason: redact_hex(&reason),
        };
        let token_id = PrincipalId::try_from(self.token_id.clone())
            .map_err(|e| bad("token_id:", e.to_string()))?;
        let name =
            PrincipalId::parse_asserted(&self.name).map_err(|e| bad("name:", e.to_string()))?;
        let expires = match parse_expires(&self.expires).map_err(|e| bad("expires", e.into()))? {
            None => NEVER.to_string(),
            Some(at) if at <= now => {
                return Err(bad("expires", "must be in the future".to_string()));
            }
            Some(at) => at.to_rfc3339_opts(SecondsFormat::AutoSi, true),
        };
        let class = match self.class {
            PolicyPrincipal::Human => "human",
            PolicyPrincipal::Agent => "agent",
        };
        let scope = match self.scope {
            TokenScope::Full => "full",
            TokenScope::ReadOnly => "read-only",
        };

        let mut bits = [0u8; SECRET_HEX_LEN / 2];
        getrandom::fill(&mut bits).map_err(MintError::Random)?;
        let secret = format!("{SECRET_PREFIX}{}", lower_hex(&bits));
        let digest = lower_hex(&Sha256::digest(secret.as_bytes()));
        // Every value is checked or fixed above, so none needs escaping.
        let entry = format!(
            "[[token]]\n\
             token_id = \"{token_id}\"\n\
             name = \"{name}\"\n\
             class = \"{class}\"\n\
             scope = \"{scope}\"\n\
             digest = \"{DIGEST_PREFIX}{digest}\"\n\
             expires = \"{expires}\"\n\
             revoked = false\n"
        );

        // The server's reader has the last word, before anyone sees either.
        let read = TokenSet::parse(&entry, true, now).map_err(MintError::Unreadable)?;
        let wanted = Caller {
            name,
            token_id: token_id.into(),
            class: self.class,
            scope: self.scope,
        };
        if !is_well_formed_secret(&secret) || read.by_secret(&secret, now) != Some(wanted) {
            return Err(MintError::Mismatch);
        }
        Ok(MintedToken { secret, entry })
    }
}

fn lower_hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// The token file of one server: where it is, and what it may hold.
#[derive(Clone)]
pub struct TokenFile {
    source: Arc<Source>,
    lanes: Arc<tokio::sync::Semaphore>,
    refusals: Arc<RefusalLog>,
}

/// Each refusal reason logged within [`REFUSAL_LOG_INTERVAL`], and when.
#[derive(Default)]
struct RefusalLog(Mutex<HashMap<String, (Instant, bool)>>);

impl RefusalLog {
    /// Whether to log `message` at `now`: it was not logged within the last
    /// [`REFUSAL_LOG_INTERVAL`]. A `true` records it as logged.
    ///
    /// Each reason is tracked on its own, so two reasons that alternate are
    /// each logged once per interval. A good read in between does not reset a
    /// reason with `lasts` set (a temporary error, see
    /// [`TokenFileError::is_temporary`]): reads that fail under load, between
    /// reads that work, must not log each time. It does reset every other
    /// reason (see [`Self::recovered`]).
    fn is_due(&self, message: &str, lasts: bool, now: Instant) -> bool {
        let mut seen = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        // Drop expired reasons so the map stays small.
        seen.retain(|_, (at, _)| now.saturating_duration_since(*at) < REFUSAL_LOG_INTERVAL);
        if seen.contains_key(message) {
            return false;
        }
        seen.insert(message.to_string(), (now, lasts));
        true
    }
}

impl RefusalLog {
    /// A good read happened. Forget every reason except a temporary error, so
    /// a file that breaks the same way again within the interval is logged
    /// again.
    fn recovered(&self) {
        let mut seen = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        seen.retain(|_, (_, lasts)| *lasts);
    }
}

struct Source {
    path: PathBuf,
    /// Directories the file must not be in or under.
    project_roots: Vec<PathBuf>,
    /// Whether a live `full` entry is accepted: a loopback server with no
    /// `--allowed-host` and no `--allowed-origin`.
    allow_full: bool,
}

impl std::fmt::Debug for TokenFile {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TokenFile")
            .field("path", &self.source.path)
            .field("allow_full", &self.source.allow_full)
            .finish()
    }
}

impl TokenFile {
    /// Name the file. Nothing is read: call [`Self::load_now`] at start-up.
    pub fn new(path: PathBuf, project_roots: Vec<PathBuf>, allow_full: bool) -> Self {
        Self {
            source: Arc::new(Source {
                path,
                project_roots,
                allow_full,
            }),
            lanes: Arc::new(tokio::sync::Semaphore::new(READ_LANES)),
            refusals: Arc::default(),
        }
    }

    /// Read and validate the file on this thread.
    ///
    /// # Errors
    ///
    /// Any [`TokenFileError`]: the file is refused as a whole.
    pub fn load_now(&self) -> Result<TokenSet, TokenFileError> {
        self.source.load(Utc::now())
    }

    /// [`Self::load_now`] off the runtime, bounded in time and in number.
    async fn load(&self) -> Result<TokenSet, TokenFileError> {
        let read = async {
            let lane = Arc::clone(&self.lanes)
                .acquire_owned()
                .await
                .map_err(|_| TokenFileError::ReadUnfinished)?;
            let source = Arc::clone(&self.source);
            tokio::task::spawn_blocking(move || {
                // Held for the read, not the wait: a read that outlives the
                // timeout keeps its lane until it returns.
                let _lane = lane;
                source.load(Utc::now())
            })
            .await
            .map_err(|_| TokenFileError::ReadUnfinished)?
        };
        tokio::time::timeout(READ_TIMEOUT, read)
            .await
            .unwrap_or(Err(TokenFileError::ReadUnfinished))
    }

    /// [`Self::load`], with a refused file logged and answered as "no token
    /// matches". The caller gets the same `401` as for a wrong token; the
    /// reason goes to the operator's log, at once when it is new and then at
    /// most once per [`REFUSAL_LOG_INTERVAL`]. A good read in between lets a
    /// new break be logged at once, except a temporary error (see
    /// [`TokenFileError::is_temporary`]).
    async fn load_or_refuse(&self) -> Option<TokenSet> {
        match self.load().await {
            Ok(set) => {
                self.refusals.recovered();
                Some(set)
            }
            Err(error) => {
                if self
                    .refusals
                    .is_due(&error.to_string(), error.is_temporary(), Instant::now())
                {
                    tracing::error!(
                        %error,
                        "the token file was refused; every named token is refused"
                    );
                }
                None
            }
        }
    }

    /// The caller who holds `secret`.
    pub async fn authenticate_secret(&self, secret: &str) -> Option<Caller> {
        if !is_well_formed_secret(secret) {
            return None;
        }
        self.load_or_refuse().await?.by_secret(secret, Utc::now())
    }

    /// The caller whose session cookie is in `cookie_headers`.
    pub async fn authenticate_cookie(
        &self,
        key: &UiSessionKey,
        cookie_headers: &[String],
    ) -> Option<Caller> {
        let values = crate::ui_session::session_cookie_values(key, cookie_headers);
        if values.is_empty() {
            return None;
        }
        self.load_or_refuse()
            .await?
            .by_cookie(key, &values, Utc::now())
    }

    /// Sign in with `secret`: the `Set-Cookie` value of the new session.
    pub async fn sign_in(&self, key: &UiSessionKey, secret: &str, secure: bool) -> Option<String> {
        if !is_well_formed_secret(secret) {
            return None;
        }
        let set = self.load_or_refuse().await?;
        let caller = set.by_secret(secret, Utc::now())?;
        let entry = set
            .entries
            .iter()
            .find(|entry| entry.caller.token_id == caller.token_id)?;
        Some(crate::ui_session::cookie_header(
            key,
            &cookie_value(key, entry),
            secure,
        ))
    }
}

impl Source {
    fn load(&self, now: DateTime<Utc>) -> Result<TokenSet, TokenFileError> {
        let text = self.read_checked()?;
        TokenSet::parse(&text, self.allow_full, now)
    }

    #[cfg(not(unix))]
    fn read_checked(&self) -> Result<String, TokenFileError> {
        Err(TokenFileError::UnsupportedPlatform)
    }

    /// Resolve the path one component at a time, check every directory and
    /// symlink on the way, then read the file through one handle.
    ///
    /// The walk is the point. A Kubernetes secret volume is a chain of
    /// symlinks (`token.toml` → `..data/token.toml` → `..2027_…/token.toml`),
    /// and whoever can replace any link, or any directory on the way, chooses
    /// the file. ACLs are not read: only the owner and the mode bits are.
    #[cfg(unix)]
    fn read_checked(&self) -> Result<String, TokenFileError> {
        use std::collections::VecDeque;
        use std::io::Read as _;
        use std::os::unix::fs::{MetadataExt as _, OpenOptionsExt as _};
        use std::path::Component;

        let io = |path: &Path| {
            let path = path.to_path_buf();
            move |source| TokenFileError::Io { path, source }
        };

        // A project directory is known by device and inode, so another
        // spelling, a symlink or a bind mount of it is still the project.
        let mut roots = Vec::new();
        for root in &self.project_roots {
            match std::fs::metadata(root) {
                Ok(meta) => roots.push((meta.dev(), meta.ino(), root)),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => return Err(io(root)(e)),
            }
        }

        let absolute = std::path::absolute(&self.path).map_err(io(&self.path))?;
        let mut pending: VecDeque<std::ffi::OsString> =
            absolute.components().filter_map(path_step).collect();
        let mut dir = PathBuf::from("/");
        let mut links = 0;
        let file_path = loop {
            let Some(step) = pending.pop_front() else {
                return Err(TokenFileError::NotAFile {
                    path: self.path.clone(),
                });
            };
            if step == ".." {
                dir.pop();
                continue;
            }
            let dir_meta = std::fs::metadata(&dir).map_err(io(&dir))?;
            if let Some((_, _, root)) = roots
                .iter()
                .find(|(dev, ino, _)| (*dev, *ino) == (dir_meta.dev(), dir_meta.ino()))
            {
                return Err(TokenFileError::InsideProject {
                    path: self.path.clone(),
                    root: root.to_path_buf(),
                });
            }
            let entry_path = dir.join(&step);
            let entry = std::fs::symlink_metadata(&entry_path).map_err(io(&entry_path))?;
            // In a sticky directory (`/tmp`, a Kubernetes volume mount) others
            // may add entries, but only an entry's owner may replace it.
            let sticky_protects = dir_meta.mode() & 0o1000 != 0 && is_trusted_owner(entry.uid());
            if !is_trusted_owner(dir_meta.uid())
                || (dir_meta.mode() & 0o022 != 0 && !sticky_protects)
            {
                return Err(TokenFileError::WritableByOthers { path: dir });
            }
            if entry.file_type().is_symlink() {
                links += 1;
                if links > 40 {
                    return Err(TokenFileError::TooManyLinks {
                        path: self.path.clone(),
                    });
                }
                let target = std::fs::read_link(&entry_path).map_err(io(&entry_path))?;
                if target.components().next() == Some(Component::RootDir) {
                    dir = PathBuf::from("/");
                }
                for step in target.components().filter_map(path_step).rev() {
                    pending.push_front(step);
                }
            } else if pending.is_empty() {
                break entry_path;
            } else {
                dir = entry_path;
            }
        };

        // `O_NONBLOCK` so a FIFO cannot hold the open, `O_NOFOLLOW` so the
        // file is the one the walk reached. The checks then read the handle.
        let file = std::fs::OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NONBLOCK | libc::O_NOFOLLOW | libc::O_CLOEXEC)
            .open(&file_path)
            .map_err(io(&file_path))?;
        let meta = file.metadata().map_err(io(&file_path))?;
        if !meta.is_file() {
            return Err(TokenFileError::NotAFile { path: file_path });
        }
        if !is_trusted_owner(meta.uid()) || meta.mode() & 0o022 != 0 {
            return Err(TokenFileError::WritableByOthers { path: file_path });
        }
        let mut text = String::new();
        file.take(MAX_FILE_BYTES + 1)
            .read_to_string(&mut text)
            .map_err(io(&file_path))?;
        if text.len() as u64 > MAX_FILE_BYTES {
            return Err(TokenFileError::TooLarge);
        }
        Ok(text)
    }
}

/// A path component as a step of the walk; the root and `.` are no step.
#[cfg(unix)]
fn path_step(component: std::path::Component<'_>) -> Option<std::ffi::OsString> {
    use std::path::Component;
    match component {
        Component::Normal(name) => Some(name.to_os_string()),
        Component::ParentDir => Some("..".into()),
        Component::RootDir | Component::CurDir | Component::Prefix(_) => None,
    }
}

/// This process's user, or root. Any other owner could change the mode and
/// then the content.
#[cfg(unix)]
fn is_trusted_owner(uid: u32) -> bool {
    // SAFETY: `geteuid` has no preconditions and cannot fail.
    uid == 0 || uid == unsafe { libc::geteuid() }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn secret(fill: char) -> String {
        format!("{SECRET_PREFIX}{}", fill.to_string().repeat(SECRET_HEX_LEN))
    }

    fn digest_of(secret: &str) -> String {
        let digest = Sha256::digest(secret.as_bytes());
        let hex: String = digest.iter().map(|b| format!("{b:02x}")).collect();
        format!("{DIGEST_PREFIX}{hex}")
    }

    fn entry(token_id: &str, name: &str, secret: &str) -> String {
        format!(
            "[[token]]\ntoken_id = \"{token_id}\"\nname = \"{name}\"\nclass = \"human\"\n\
             scope = \"full\"\ndigest = \"{}\"\nexpires = \"never\"\nrevoked = false\n",
            digest_of(secret)
        )
    }

    fn parse(text: &str) -> Result<TokenSet, TokenFileError> {
        TokenSet::parse(text, true, Utc::now())
    }

    fn refusal(text: &str) -> String {
        parse(text).map(|_| ()).expect_err("refused").to_string()
    }

    #[test]
    fn a_secret_names_its_own_entry() {
        let (a, b) = (secret('a'), secret('b'));
        let set =
            parse(&(entry("alice-laptop", "alice", &a) + &entry("bob-1", "bob", &b))).unwrap();
        let alice = set.by_secret(&a, Utc::now()).unwrap();
        assert_eq!(
            (alice.name.as_str(), alice.token_id.as_str()),
            ("alice", "alice-laptop")
        );
        assert_eq!(set.by_secret(&b, Utc::now()).unwrap().name.as_str(), "bob");
        assert!(set.by_secret(&secret('c'), Utc::now()).is_none());
    }

    /// The documented `openssl` recipe hashes the secret's bytes with SHA-256.
    #[test]
    fn the_digest_is_plain_sha256_of_the_secret() {
        assert_eq!(
            digest_of("abc"),
            "sha256:ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
    }

    fn new_token() -> NewToken {
        NewToken {
            token_id: "alice-laptop".to_string(),
            name: "alice".to_string(),
            class: PolicyPrincipal::Human,
            scope: TokenScope::Full,
            expires: "never".to_string(),
        }
    }

    /// The secret opens the entry printed with it, and each field arrives.
    #[test]
    fn a_minted_secret_matches_its_entry() {
        for (class, scope) in [
            (PolicyPrincipal::Human, TokenScope::Full),
            (PolicyPrincipal::Agent, TokenScope::ReadOnly),
        ] {
            let request = NewToken {
                class,
                scope,
                ..new_token()
            };
            let minted = request.mint(Utc::now()).unwrap();
            assert!(is_well_formed_secret(&minted.secret));
            assert!(!minted.entry.contains(&minted.secret[SECRET_PREFIX.len()..]));
            assert!(minted.entry.contains(&digest_of(&minted.secret)));
            let caller = parse(&minted.entry)
                .unwrap()
                .by_secret(&minted.secret, Utc::now())
                .unwrap();
            assert_eq!(caller.name.as_str(), "alice");
            assert_eq!(caller.token_id, "alice-laptop");
            assert_eq!((caller.class, caller.scope), (class, scope));
        }
    }

    #[test]
    fn two_minted_secrets_differ() {
        let mint = || new_token().mint(Utc::now()).unwrap().secret;
        assert_ne!(mint(), mint());
    }

    /// A time with an offset is written in UTC and means the same instant.
    #[test]
    fn a_minted_expiry_is_written_in_utc() {
        let now: DateTime<Utc> = "2026-12-31T00:00:00Z".parse().unwrap();
        let request = NewToken {
            expires: "2027-01-01T02:00:00+02:00".to_string(),
            ..new_token()
        };
        let entry = request.mint(now).unwrap().entry;
        assert!(
            entry.contains("expires = \"2027-01-01T00:00:00Z\""),
            "{entry}"
        );
    }

    #[test]
    fn a_bad_field_makes_no_token() {
        let now: DateTime<Utc> = "2027-01-01T00:00:00Z".parse().unwrap();
        let digest = "a".repeat(64);
        type Spoil<'a> = Box<dyn Fn(&mut NewToken) + 'a>;
        let cases: Vec<(&str, Spoil)> = vec![
            ("name", Box::new(|t| t.name = "Alice".into())),
            ("name", Box::new(|t| t.name = String::new())),
            ("name", Box::new(|t| t.name = "unnamed".into())),
            ("name", Box::new(|t| t.name = "mcp-worker".into())),
            ("name", Box::new(|t| t.name = "a\"\nrevoked = true".into())),
            ("name", Box::new(|t| t.name = digest.clone())),
            ("token_id", Box::new(|t| t.token_id = "a b".into())),
            ("expires", Box::new(|t| t.expires = "tomorrow".into())),
            ("expires", Box::new(|t| t.expires = "2027-06-30".into())),
            (
                "expires",
                Box::new(|t| t.expires = "2027-01-01T00:00:00Z".into()),
            ),
        ];
        for (field, spoil) in cases {
            let mut request = new_token();
            spoil(&mut request);
            let error = request.mint(now).map(|_| ()).expect_err("refused");
            assert!(
                matches!(&error, MintError::Field { .. }) && error.to_string().starts_with(field),
                "{request:?}: {error}"
            );
            assert!(!error.to_string().contains(&digest), "{error}");
        }
    }

    #[test]
    fn a_revoked_or_expired_entry_does_not_authenticate() {
        let s = secret('a');
        let live = entry("a", "alice", &s);
        let revoked = live.replace("revoked = false", "revoked = true");
        assert!(parse(&revoked).unwrap().by_secret(&s, Utc::now()).is_none());

        let expiring = live.replace("\"never\"", "\"2027-01-01T00:00:00Z\"");
        let set = parse(&expiring).unwrap();
        let at: DateTime<Utc> = "2027-01-01T00:00:00Z".parse().unwrap();
        assert!(
            set.by_secret(&s, at - chrono::Duration::seconds(1))
                .is_some()
        );
        assert!(
            set.by_secret(&s, at).is_none(),
            "expired at the instant it names"
        );
    }

    #[test]
    fn a_file_that_breaks_a_rule_is_refused_whole() {
        let good = entry("a", "alice", &secret('a'));
        let same_id = good.clone() + &entry("a", "bob", &secret('b'));
        assert!(refusal(&same_id).contains("used twice"));
        let same_digest = good.clone() + &entry("b", "bob", &secret('a'));
        assert!(refusal(&same_digest).contains("digest is used"));

        for (from, to) in [
            ("name = \"alice\"", "name = \"unnamed\""),
            ("name = \"alice\"", "name = \"mcp-approver\""),
            ("name = \"alice\"", "name = \"Alice\""),
            ("token_id = \"a\"", "token_id = \"a b\""),
            ("class = \"human\"", "class = \"robot\""),
            ("scope = \"full\"", "scope = \"Full\""),
            ("\"sha256:", "\"md5:"),
            ("\"never\"", "\"tomorrow\""),
            ("revoked = false", "revoked = \"no\""),
            ("revoked = false", "revoked = false\nnote = \"x\""),
        ] {
            let bad = good.replace(from, to);
            assert_ne!(bad, good, "{from} must occur");
            assert!(parse(&bad).is_err(), "{to} must be refused");
        }
        assert!(
            parse("").is_err(),
            "a file cut to nothing is not `no tokens`"
        );
    }

    /// A partial write never yields an entry with fewer rules than it had.
    #[test]
    fn a_truncated_entry_is_refused_at_every_cut() {
        let text = entry("a", "alice", &secret('a')).replace("revoked = false", "revoked = true");
        let full = text.trim_end().len();
        for cut in 0..full {
            assert!(
                parse(&text[..cut]).is_err(),
                "cut at {cut}: {:?}",
                &text[..cut]
            );
        }
        assert!(parse(&text[..full]).is_ok());
    }

    #[test]
    fn a_shared_server_refuses_a_live_full_entry_and_ignores_a_retired_one() {
        let full = entry("a", "alice", &secret('a'));
        let read_only = full.replace("\"full\"", "\"read-only\"");
        let retired = full.replace("revoked = false", "revoked = true");
        let shared = |text: &str| TokenSet::parse(text, false, Utc::now());
        assert!(matches!(
            shared(&full),
            Err(TokenFileError::FullScopeOnSharedServer { .. })
        ));
        assert!(shared(&read_only).is_ok());
        assert!(shared(&retired).is_ok());
    }

    #[test]
    fn a_refusal_never_shows_the_digest_or_the_source_text() {
        let digest = digest_of(&secret('a'));
        let hex = digest.trim_start_matches(DIGEST_PREFIX);
        let good = entry("a", "alice", &secret('a'));
        for bad in [
            good.replace(&digest, &format!("{digest}00")),
            good.replace(&format!("\"{digest}\""), &format!("\"{digest}")),
            good.clone() + &good,
            // The digest in the wrong field: each of these errors quotes it.
            good.replace("revoked = false", &format!("revoked = \"{digest}\"")),
            good.replace("\"human\"", &format!("\"{digest}\"")),
            good.replace("\"full\"", &format!("\"{digest}\"")),
            good.replace("\"alice\"", &format!("\"{digest}\"")),
            good.replace("token_id = \"a\"", &format!("token_id = \"{digest}\"")),
            good.replace("revoked = false", &format!("revoked = false\n{hex} = 1")),
        ] {
            assert_ne!(bad, good);
            let message = refusal(&bad);
            assert!(!message.contains(hex), "{message}");
        }

        // A digest without its prefix is a valid `token_id`.
        let named = good.replace(
            "token_id = \"a\"",
            &format!("token_id = \"{}\"", &hex[..63]),
        );
        let error = TokenSet::parse(&named, false, Utc::now())
            .map(|_| ())
            .expect_err("a live full entry on a shared server");
        assert!(!error.to_string().contains(&hex[..63]), "{error}");
    }

    #[test]
    fn only_a_long_run_of_hex_is_redacted() {
        let long = "aB3".repeat(11);
        assert_eq!(
            redact_hex(&format!("é `{long}`, sha256:{long}é")),
            "é `<redacted>`, sha256:<redacted>é"
        );
        let short = "expected a boolean, got `deadbeef`";
        assert_eq!(redact_hex(short), short);
        assert_eq!(redact_hex(&long[..31]), long[..31]);
        assert_eq!(redact_hex(&long[..32]), "<redacted>");
    }

    #[test]
    fn a_refusal_is_logged_when_it_is_new_or_a_minute_old() {
        let log = RefusalLog::default();
        let start = Instant::now();
        let at = |secs| start + Duration::from_secs(secs);
        assert!(log.is_due("a", false, at(0)));
        assert!(!log.is_due("a", false, at(59)));
        assert!(log.is_due("a", false, at(60)), "a repeat is logged again");
        assert!(
            log.is_due("b", false, at(61)),
            "a new reason is logged at once"
        );
        assert!(!log.is_due("b", false, at(62)));
    }

    #[test]
    fn a_good_read_lets_the_same_refusal_log_again_but_not_a_temporary_error() {
        let log = RefusalLog::default();
        let at = Instant::now();
        let io = |kind| TokenFileError::Io {
            path: PathBuf::from("tokens.toml"),
            source: std::io::Error::from(kind),
        };
        // EMFILE has no `ErrorKind` of its own: it is `Uncategorized`/`Other`.
        let emfile = TokenFileError::Io {
            path: PathBuf::from("tokens.toml"),
            source: std::io::Error::from_raw_os_error(24),
        };
        let temporary = [
            TokenFileError::ReadUnfinished,
            emfile,
            io(std::io::ErrorKind::TimedOut),
        ];
        let real = [
            io(std::io::ErrorKind::NotFound),
            io(std::io::ErrorKind::PermissionDenied),
            TokenFileError::WritableByOthers {
                path: PathBuf::from("tokens.toml"),
            },
        ];
        for e in temporary.iter().chain(&real) {
            assert!(log.is_due(&e.to_string(), e.is_temporary(), at));
        }
        log.recovered();
        for e in &real {
            assert!(!e.is_temporary(), "{e}");
            assert!(log.is_due(&e.to_string(), false, at), "{e}: logged again");
        }
        for e in &temporary {
            assert!(e.is_temporary(), "{e}");
            assert!(!log.is_due(&e.to_string(), true, at), "{e}: rate limited");
        }
    }

    #[test]
    fn only_a_random_looking_secret_is_tried() {
        assert!(is_well_formed_secret(&secret('a')));
        for bad in ["", "rocky_", "hunter2", "rocky_hunter2"] {
            assert!(!is_well_formed_secret(bad), "{bad}");
        }
        assert!(!is_well_formed_secret(&secret('A')));
        assert!(!is_well_formed_secret(&format!("{}0", secret('a'))));
    }

    #[cfg(unix)]
    mod on_disk {
        use super::*;
        use std::os::unix::fs::{PermissionsExt as _, symlink};

        struct Fixture {
            _dir: tempfile::TempDir,
            base: PathBuf,
        }

        impl Fixture {
            /// `<base>/project` and `<base>/secrets`, all private.
            fn new() -> Self {
                let dir = tempfile::tempdir().unwrap();
                let base = dir.path().canonicalize().unwrap();
                for sub in ["project", "secrets"] {
                    std::fs::create_dir(base.join(sub)).unwrap();
                    chmod(&base.join(sub), 0o700);
                }
                Self { _dir: dir, base }
            }

            fn write(&self, path: &str, text: &str) -> PathBuf {
                let path = self.base.join(path);
                std::fs::write(&path, text).unwrap();
                chmod(&path, 0o600);
                path
            }

            fn file(&self, path: &Path) -> TokenFile {
                TokenFile::new(path.to_path_buf(), vec![self.base.join("project")], true)
            }

            fn refusal(&self, path: &Path) -> TokenFileError {
                match self.file(path).load_now() {
                    Ok(_) => panic!("{} must be refused", path.display()),
                    Err(e) => e,
                }
            }
        }

        fn chmod(path: &Path, mode: u32) {
            std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).unwrap();
        }

        #[test]
        fn a_private_file_outside_the_project_loads() {
            let fx = Fixture::new();
            let path = fx.write("secrets/t.toml", &entry("a", "alice", &secret('a')));
            assert_eq!(fx.file(&path).load_now().unwrap().live_count(Utc::now()), 1);
            chmod(&path, 0o444);
            assert!(
                fx.file(&path).load_now().is_ok(),
                "readable by others is fine"
            );
        }

        #[test]
        fn a_file_in_the_project_is_refused_under_any_spelling() {
            let fx = Fixture::new();
            let text = entry("a", "alice", &secret('a'));
            let inside = fx.write("project/t.toml", &text);
            std::fs::create_dir(fx.base.join("project/sub")).unwrap();
            chmod(&fx.base.join("project/sub"), 0o700);
            let nested = fx.write("project/sub/t.toml", &text);
            // A link outside the project to a file inside it.
            let link = fx.base.join("secrets/link.toml");
            symlink(&inside, &link).unwrap();
            // A link inside the project to a file outside it: the project
            // chooses the target, so it is refused too.
            let outside = fx.write("secrets/t.toml", &text);
            let project_link = fx.base.join("project/link.toml");
            symlink(&outside, &project_link).unwrap();
            let dotted = fx.base.join("secrets/../project/t.toml");
            for path in [inside, nested, link, project_link, dotted] {
                assert!(
                    matches!(fx.refusal(&path), TokenFileError::InsideProject { .. }),
                    "{}",
                    path.display()
                );
            }
        }

        #[test]
        fn a_file_or_directory_others_can_write_is_refused() {
            let fx = Fixture::new();
            let path = fx.write("secrets/t.toml", &entry("a", "alice", &secret('a')));
            for mode in [0o620, 0o602, 0o666] {
                chmod(&path, mode);
                assert!(
                    matches!(fx.refusal(&path), TokenFileError::WritableByOthers { .. }),
                    "file mode {mode:o}"
                );
            }
            chmod(&path, 0o600);
            for mode in [0o720, 0o702, 0o777] {
                chmod(&fx.base.join("secrets"), mode);
                assert!(
                    matches!(fx.refusal(&path), TokenFileError::WritableByOthers { .. }),
                    "directory mode {mode:o}"
                );
            }
            // Sticky: others may add an entry but not replace this one.
            chmod(&fx.base.join("secrets"), 0o1777);
            assert!(fx.file(&path).load_now().is_ok());
        }

        /// A link through a directory others can write is refused, although
        /// the file it reaches is private.
        #[test]
        fn a_link_others_could_replace_is_refused() {
            let fx = Fixture::new();
            let path = fx.write("secrets/t.toml", &entry("a", "alice", &secret('a')));
            let open = fx.base.join("open");
            std::fs::create_dir(&open).unwrap();
            symlink(&path, open.join("hop.toml")).unwrap();
            let first = fx.base.join("first.toml");
            symlink(open.join("hop.toml"), &first).unwrap();
            chmod(&open, 0o700);
            assert!(fx.file(&first).load_now().is_ok());
            chmod(&open, 0o777);
            assert!(matches!(
                fx.refusal(&first),
                TokenFileError::WritableByOthers { .. }
            ));
        }

        #[test]
        fn a_path_that_is_no_regular_file_is_refused_without_blocking() {
            let fx = Fixture::new();
            assert!(matches!(
                fx.refusal(&fx.base.join("secrets")),
                TokenFileError::NotAFile { .. } | TokenFileError::Io { .. }
            ));
            assert!(matches!(
                fx.refusal(&fx.base.join("secrets/missing.toml")),
                TokenFileError::Io { .. }
            ));
            let fifo = fx.base.join("secrets/fifo");
            let name = std::ffi::CString::new(fifo.to_str().unwrap()).unwrap();
            // SAFETY: `name` is a valid NUL-terminated path.
            assert_eq!(unsafe { libc::mkfifo(name.as_ptr(), 0o600) }, 0);
            assert!(matches!(fx.refusal(&fifo), TokenFileError::NotAFile { .. }));
            let a = fx.base.join("secrets/a");
            let b = fx.base.join("secrets/b");
            symlink(&b, &a).unwrap();
            symlink(&a, &b).unwrap();
            assert!(matches!(
                fx.refusal(&a),
                TokenFileError::TooManyLinks { .. }
            ));
        }

        /// Counts the error events of its thread.
        struct CountErrors(Arc<std::sync::atomic::AtomicUsize>);

        impl tracing::Subscriber for CountErrors {
            fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
                *metadata.level() == tracing::Level::ERROR
            }
            fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
                tracing::span::Id::from_u64(1)
            }
            fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
            fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
            fn event(&self, _: &tracing::Event<'_>) {
                self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            }
            fn enter(&self, _: &tracing::span::Id) {}
            fn exit(&self, _: &tracing::span::Id) {}
        }

        #[tokio::test]
        async fn requests_against_a_broken_file_do_not_flood_the_log() {
            let fx = Fixture::new();
            let path = fx.write("secrets/tokens.toml", "not a token file");
            let file = fx.file(&path);
            let errors = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let _guard = tracing::subscriber::set_default(CountErrors(Arc::clone(&errors)));
            let logged = || errors.load(std::sync::atomic::Ordering::SeqCst);
            for _ in 0..5 {
                assert!(
                    file.clone()
                        .authenticate_secret(&secret('a'))
                        .await
                        .is_none()
                );
            }
            assert_eq!(logged(), 1);
            fx.write("secrets/tokens.toml", "");
            assert!(file.authenticate_secret(&secret('a')).await.is_none());
            assert_eq!(logged(), 2, "another reason is logged at once");
            fx.write("secrets/tokens.toml", "not a token file");
            assert!(file.authenticate_secret(&secret('a')).await.is_none());
            assert_eq!(logged(), 2, "an alternating reason is not logged again");
        }

        /// The Kubernetes layout: `t.toml` → `..data/t.toml`, `..data` → a
        /// dated directory. An update swaps `..data` with a rename.
        #[tokio::test]
        async fn a_symlink_swap_takes_effect_on_the_next_request() {
            let fx = Fixture::new();
            let (a, b) = (secret('a'), secret('b'));
            let mount = fx.base.join("secrets");
            for (dir, text) in [
                ("secrets/..v1", entry("a", "alice", &a)),
                ("secrets/..v2", entry("b", "bob", &b)),
            ] {
                std::fs::create_dir(fx.base.join(dir)).unwrap();
                chmod(&fx.base.join(dir), 0o755);
                fx.write(&format!("{dir}/t.toml"), &text);
            }
            symlink("..v1", mount.join("..data")).unwrap();
            symlink("..data/t.toml", mount.join("t.toml")).unwrap();
            chmod(&mount, 0o1777);

            let file = fx.file(&mount.join("t.toml"));
            assert!(file.authenticate_secret(&a).await.is_some());
            assert!(file.authenticate_secret(&b).await.is_none());

            symlink("..v2", mount.join("..tmp")).unwrap();
            std::fs::rename(mount.join("..tmp"), mount.join("..data")).unwrap();
            assert!(file.authenticate_secret(&a).await.is_none());
            assert_eq!(
                file.authenticate_secret(&b).await.unwrap().name.as_str(),
                "bob"
            );
        }

        #[tokio::test]
        async fn a_session_ends_when_its_entry_changes() {
            let fx = Fixture::new();
            let (a, b) = (secret('a'), secret('b'));
            let text = entry("alice-laptop", "alice", &a);
            let path = fx.write("secrets/t.toml", &text);
            let file = fx.file(&path);
            let key = UiSessionKey::generate();
            let cookie = file.sign_in(&key, &a, false).await.expect("signs in");
            let cookie = vec![cookie.split(';').next().unwrap().to_string()];
            assert!(!cookie[0].contains(&a), "the cookie is not the secret");
            assert_eq!(
                file.authenticate_cookie(&key, &cookie)
                    .await
                    .unwrap()
                    .name
                    .as_str(),
                "alice"
            );
            for (why, changed) in [
                ("revoked", text.replace("revoked = false", "revoked = true")),
                (
                    "expired",
                    text.replace("\"never\"", "\"2020-01-01T00:00:00Z\""),
                ),
                ("new digest", entry("alice-laptop", "alice", &b)),
                ("new token_id", entry("alice-2", "alice", &a)),
                ("removed", entry("bob", "bob", &b)),
                ("unreadable", "[[token]]".to_string()),
            ] {
                // An atomic replacement, as a writer must make it.
                let next = fx.write("secrets/next.toml", &changed);
                std::fs::rename(next, &path).unwrap();
                assert!(
                    file.authenticate_cookie(&key, &cookie).await.is_none(),
                    "{why}"
                );
            }
            fx.write("secrets/t.toml", &text);
            assert!(file.authenticate_cookie(&key, &cookie).await.is_some());
        }
    }
}
