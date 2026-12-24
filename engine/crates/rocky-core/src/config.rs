use std::path::{Path, PathBuf};
use std::sync::LazyLock;

use indexmap::IndexMap;
use regex::Regex;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use thiserror::Error;
use tracing::warn;

use crate::credential_url::CredentialUrl;
use crate::env_string::{EnvString, ExposeOpt};
use crate::hooks::HooksConfig;
use crate::path_presence::{PathPresence, classify_not_found};
use crate::redacted::RedactedString;
use crate::schema::SchemaPattern;

// ===========================================================================
// Config key deprecation framework
// ===========================================================================

/// A mapping from an old (deprecated) config key to its replacement.
///
/// Used to provide a migration path for post-1.0 config key renames without
/// breaking existing user configs. When a deprecated key is found during
/// config loading, the value is remapped to the new key and a warning is
/// emitted.
#[derive(Debug, Clone)]
pub struct DeprecatedKey {
    /// Dot-delimited path to the old key (e.g., `"state.type"`).
    pub old_key: &'static str,
    /// Dot-delimited path to the new key (e.g., `"state.backend"`).
    pub new_key: &'static str,
    /// The version in which the key was deprecated (e.g., `"1.1.0"`).
    pub since_version: &'static str,
    /// Human-readable migration hint appended to the warning.
    pub message: &'static str,
}

/// A deprecation warning emitted when a deprecated config key is encountered.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeprecationWarning {
    /// The old key path that was found.
    pub old_key: String,
    /// The new key path the value was remapped to.
    pub new_key: String,
    /// The version in which the key was deprecated.
    pub since_version: String,
    /// Human-readable migration hint.
    pub message: String,
}

/// Registry of all deprecated config keys.
///
/// Add entries here when renaming a config key post-1.0. The deprecation
/// framework will automatically warn and remap during config loading.
///
/// Each entry's `old_key` and `new_key` are dot-delimited paths relative
/// to the top-level TOML table (e.g., `"state.type"` → `"state.backend"`).
/// Only simple renames within the same parent table are supported.
const DEPRECATED_KEYS: &[DeprecatedKey] = &[
    // Example (commented out — uncomment when an actual rename happens):
    // DeprecatedKey {
    //     old_key: "state.type",
    //     new_key: "state.backend",
    //     since_version: "1.1.0",
    //     message: "Rename 'type' to 'backend' in the [state] section.",
    // },
];

/// Walks the TOML value tree and remaps deprecated keys to their new names.
///
/// Returns a list of [`DeprecationWarning`]s for every deprecated key that
/// was found and remapped. If the new key already exists in the table, the
/// old key is removed but the new key's value takes precedence.
fn apply_deprecations(value: &mut toml::Value) -> Vec<DeprecationWarning> {
    let mut warnings = Vec::new();

    let Some(root) = value.as_table_mut() else {
        return warnings;
    };

    for dep in DEPRECATED_KEYS {
        let old_segments: Vec<&str> = dep.old_key.split('.').collect();
        let new_segments: Vec<&str> = dep.new_key.split('.').collect();

        // Both old and new must have at least one segment, and the parent
        // path (all segments except the last) must be identical — we only
        // support renames within the same parent table.
        if old_segments.is_empty() || new_segments.is_empty() {
            continue;
        }

        let old_leaf = old_segments[old_segments.len() - 1];
        let new_leaf = new_segments[new_segments.len() - 1];
        let parent_path = &old_segments[..old_segments.len() - 1];

        // Navigate to the parent table.
        let Some(parent) = navigate_to_table_mut(root, parent_path) else {
            continue;
        };

        // Check if the old key exists.
        let Some(old_value) = parent.remove(old_leaf) else {
            continue;
        };

        let warning = DeprecationWarning {
            old_key: dep.old_key.to_string(),
            new_key: dep.new_key.to_string(),
            since_version: dep.since_version.to_string(),
            message: dep.message.to_string(),
        };

        warn!(
            old_key = dep.old_key,
            new_key = dep.new_key,
            since = dep.since_version,
            "Deprecated config key '{}': {}. Use '{}' instead (deprecated since v{}).",
            dep.old_key,
            dep.message,
            dep.new_key,
            dep.since_version,
        );

        // Only remap if the new key doesn't already exist — new key takes precedence.
        if !parent.contains_key(new_leaf) {
            parent.insert(new_leaf.to_string(), old_value);
        }

        warnings.push(warning);
    }

    warnings
}

/// Navigates into nested TOML tables following the given path segments.
///
/// Returns `None` if any segment along the path is missing or not a table.
fn navigate_to_table_mut<'a>(
    root: &'a mut toml::map::Map<String, toml::Value>,
    path: &[&str],
) -> Option<&'a mut toml::map::Map<String, toml::Value>> {
    let mut current = root;
    for &segment in path {
        current = current.get_mut(segment)?.as_table_mut()?;
    }
    Some(current)
}

/// Errors from loading and parsing pipeline configuration.
#[derive(Error)]
pub enum ConfigError {
    #[error("No rocky.toml found at '{}'", .path.display())]
    FileNotFound { path: PathBuf },

    #[error("failed to read config file: {0}")]
    ReadFile(#[from] std::io::Error),

    /// Reading the config reported "not found", but an entry IS still present
    /// at the path — most often a `rocky.toml` symlink whose target is gone.
    ///
    /// Deliberately NOT [`ConfigError::FileNotFound`]. The project has a
    /// config; it just cannot be read. Reporting absence here would let every
    /// caller carry on against defaults (#1668). `detail` says what was found,
    /// so the refusal is diagnosable without a second look at the disk.
    #[error("config file at '{}' cannot be read: {detail}", .path.display())]
    UnreadableFile { path: PathBuf, detail: EnvString },

    #[error("failed to parse TOML: {0}")]
    ParseToml(#[from] toml::de::Error),

    /// TOML parse/deserialize error after env-var substitution, naming the
    /// substituted env vars so the operator can narrow the cause (e.g. a
    /// negative `timeout_secs` that came from `${TIMEOUT}`).
    ///
    /// Carries a pre-rendered, REDACTED message rather than the
    /// `toml::de::Error` itself, and deliberately has no `#[source]`.
    /// Substitution happens before the parse, so by the time toml renders the
    /// offending line that line holds the RESOLVED value — and every route
    /// that reports a config failure renders the whole chain with
    /// `format!("{e:#}")`. Keeping the raw error reachable, in the source
    /// chain or anywhere else, would put a live credential in an HTTP body.
    /// See the redaction in `redact_substituted_values`.
    #[error("failed to parse TOML: {rendered}{env_var_hint}")]
    ParseTomlWithEnvContext {
        rendered: String,
        env_var_hint: String,
    },

    #[error("environment variable '{name}' not set (referenced in config)")]
    MissingEnvVar {
        name: String,
        /// Byte range of the `${VAR}` placeholder in the raw config file.
        /// Used by the CLI error reporter to render source spans.
        span: Option<std::ops::Range<usize>>,
    },

    #[error("invalid schema pattern: {0}")]
    InvalidPattern(#[from] crate::schema::SchemaError),

    #[error(
        "adapter '{name}' (type '{adapter_type}') is discovery-only; \
         add `kind = \"discovery\"` to the [adapter.{name}] block"
    )]
    AdapterMissingDiscoveryKind {
        name: EnvString,
        adapter_type: EnvString,
    },

    #[error(
        "adapter '{name}' has `kind = \"{declared}\"` but type '{adapter_type}' only supports {supported}"
    )]
    AdapterKindUnsupported {
        name: EnvString,
        adapter_type: EnvString,
        declared: EnvString,
        supported: EnvString,
    },

    #[error(
        "adapter '{name}' has type 'manual' but lists no schemas; a manual discovery adapter \
         discovers only what it lists. Add at least one [[adapter.{name}.schemas]] block with \
         `name` and `tables`"
    )]
    ManualAdapterNoSchemas { name: EnvString },

    #[error("adapter '{name}' (type 'manual'): {detail}")]
    ManualAdapterInvalidSchema { name: EnvString, detail: EnvString },

    #[error("adapter '{name}': attach: {detail}")]
    DuckDbAttachInvalid { name: EnvString, detail: EnvString },

    #[error(
        "adapter '{name}' (type '{adapter_type}') sets `schemas`, which only a type = \"manual\" \
         discovery adapter reads; remove the [[adapter.{name}.schemas]] blocks"
    )]
    AdapterSchemasNotManual {
        name: EnvString,
        adapter_type: EnvString,
    },

    #[error(
        "pipeline '{pipeline}' source.adapter = '{adapter}' points to an adapter whose `kind` excludes data movement"
    )]
    PipelineSourceAdapterNotData {
        pipeline: EnvString,
        adapter: EnvString,
    },

    #[error(
        "pipeline '{pipeline}' source.discovery.adapter = '{adapter}' points to an adapter whose `kind` excludes discovery"
    )]
    PipelineDiscoveryAdapterNotDiscovery {
        pipeline: EnvString,
        adapter: EnvString,
    },

    #[error(
        "pipeline '{pipeline}' uses strategy = \"merge\" but neither merge_keys nor merge_keys_fallback is configured. \
         Set [pipeline.{pipeline}.merge_keys = [\"col1\", \"col2\"]] in your rocky.toml."
    )]
    ReplicationMergeMissingKeys { pipeline: EnvString },

    #[error(
        "pipeline '{pipeline}' table_overrides[{rule_index}] has an empty `match` block. \
         Set at least one of `match.connector` or `match.table`, or remove the rule and \
         change pipeline-level defaults instead."
    )]
    TableOverrideEmptyMatch {
        pipeline: EnvString,
        rule_index: usize,
    },

    #[error(
        "pipeline '{pipeline}' table_overrides have two duplicate fully-specific rules \
         (connector = {connector:?}, table = {table:?}) at indices {first_index} and \
         {second_index}. Combine them or narrow one further."
    )]
    TableOverrideDuplicate {
        pipeline: EnvString,
        first_index: usize,
        second_index: usize,
        connector: EnvString,
        table: EnvString,
    },

    #[error(
        "pipeline '{pipeline}' table_overrides[{rule_index}] has an invalid glob pattern \
         in `match.table`: {reason}"
    )]
    TableOverrideInvalidGlob {
        pipeline: EnvString,
        rule_index: usize,
        reason: EnvString,
    },

    #[error(
        "pipeline '{pipeline}' table_overrides[{rule_index}] sets strategy = \"merge\" \
         but no merge_keys (or merge_keys_fallback) are reachable for the matched tables — \
         neither the override nor the pipeline default supplies any."
    )]
    TableOverrideMergeMissingKeys {
        pipeline: EnvString,
        rule_index: usize,
    },

    #[error(
        "pipeline '{pipeline}' source.schema_pattern.components contains the reserved \
         name {component:?} — rename it (e.g. `source_{component}`). \
         `table` and `id` are reserved for `--filter` and `[[table_overrides]]`."
    )]
    SchemaPatternReservedComponent {
        pipeline: EnvString,
        component: EnvString,
    },

    #[error(
        "pipeline '{pipeline}' {field} is {separator:?}, which is outside the allowed set \
         [A-Za-z0-9_.-]. A separator is spliced into generated SQL between the parts of a \
         multi-valued component, so it may not contain a character that ends a string literal \
         or begins new SQL."
    )]
    UnsafeSeparator {
        pipeline: EnvString,
        field: EnvString,
        separator: EnvString,
    },

    #[error(
        "[adapter.{adapter}.cache] backend = \"{backend}\" requires `{field}` — set the field \
         under [adapter.{adapter}.cache] or change `backend`"
    )]
    FivetranCacheMissingField {
        adapter: EnvString,
        backend: EnvString,
        field: EnvString,
    },

    #[error(
        "[adapter.{adapter}.ratelimit] backend = \"{backend}\" requires `{field}` — set the field \
         under [adapter.{adapter}.ratelimit] or change `backend`"
    )]
    FivetranRatelimitMissingField {
        adapter: EnvString,
        backend: EnvString,
        field: EnvString,
    },

    #[error(
        "[adapter.{adapter}.stampede] backend = \"{backend}\" requires `{field}` — set the field \
         under [adapter.{adapter}.stampede] or change `backend`"
    )]
    FivetranStampedeMissingField {
        adapter: EnvString,
        backend: EnvString,
        field: EnvString,
    },

    #[error(
        "[adapter.{adapter}.circuit_breaker] backend = \"{backend}\" requires `{field}` — set the \
         field under [adapter.{adapter}.circuit_breaker] or change `backend`"
    )]
    FivetranCircuitBreakerMissingField {
        adapter: EnvString,
        backend: EnvString,
        field: EnvString,
    },

    #[error("[policy] version = {version} is unsupported; the only supported version is 1")]
    PolicyUnsupportedVersion { version: u32 },

    #[error(
        "[policy] rules[{rule_index}] sets scope.any = true alongside other scope keys — \
         `any` is mutually exclusive with `models`/`tags`/`classifications`/… \
         (remove `any`, or drop the other keys)"
    )]
    PolicyScopeAnyConflict { rule_index: usize },

    #[error(
        "[policy] rules[{rule_index}] has an empty scope — set `scope.any = true` to match \
         every model, or add at least one predicate (`models`, `tags`, `classifications`, \
         `contracted`, `layer`, …)"
    )]
    PolicyScopeEmpty { rule_index: usize },

    #[error(
        "[policy] rules[{rule_index}] sets verify_after on a `run` rule — a one-step \
         `rocky run` has no post-apply verification seam, so the checks would never \
         run. Gate the two-step path with an `apply` rule instead"
    )]
    PolicyRunVerifyAfter { rule_index: usize },

    #[error(
        "[policy] rules[{rule_index}] autonomy_budget.window = {window:?} is not a valid \
         duration — use a `<N>d` / `<N>h` span (e.g. \"7d\", \"24h\")"
    )]
    PolicyBudgetInvalidWindow {
        rule_index: usize,
        window: EnvString,
    },
    #[error("[cost] {key} = {value} is not a valid price: it must be a finite number, 0 or more")]
    CostPriceInvalid { key: &'static str, value: f64 },
    #[error(
        "[product_budget.{product}] {key} = {value} is not a valid limit: it must be a finite \
         number, 0 or more"
    )]
    ProductBudgetLimitInvalid {
        product: String,
        key: &'static str,
        value: f64,
    },
    #[error("[pipeline.{pipeline}.source.discovery.sync] {reason}")]
    SourceSyncInvalid { pipeline: String, reason: String },
    #[error(
        "[checks] assertion name {name:?} on table {table:?} is reserved: it \
         collides with the engine's own {reserved:?} result. Dagster maps \
         every non-alphanumeric character to `_`, so {name:?} and \
         {reserved:?} become the same check and one would be lost. Rename \
         the assertion."
    )]
    ReservedAssertionName {
        table: EnvString,
        name: EnvString,
        reserved: EnvString,
    },

    /// Two DIFFERENT check-name producers (a custom check, a `null_rate`
    /// column, or an assertion — named or unnamed) resolve to names that
    /// sanitize onto the same Dagster check name (#1941). Unlike
    /// [`ConfigError::ReservedAssertionName`], neither side has to be a
    /// fixed reserved word — the collision is between two pieces of user
    /// input, and only exists once both are sanitized the same way Dagster
    /// sanitizes them.
    #[error(
        "[checks] {source_a} and {source_b} {scope} both sanitize to the Dagster check name \
         {sanitized:?}. Dagster keys check results by (asset_key, sanitized_name); the \
         first spec wins and the second is silently dropped. Rename one of them."
    )]
    DuplicateCheckName {
        /// The pipeline the collision was found in.
        pipeline: EnvString,
        /// `"<kind> \"<name>\""`, e.g. `custom "null rate id"` — kind and
        /// name folded into one field (rather than two) to keep this
        /// variant's size down; `ConfigError` is returned by value on
        /// every config-load path (`Result::Err`), and clippy's
        /// `result_large_err` flags a variant this wide.
        source_a: EnvString,
        source_b: EnvString,
        /// Where the collision applies, already naming `pipeline` in
        /// prose: `"on table \"orders\" in pipeline \"p\""` for a
        /// single-table pair (an assertion is involved), or `"on every
        /// table pipeline \"p\" copies"` for two table-independent
        /// producers (custom checks and `null_rate` columns run on EVERY
        /// materialized table).
        scope: EnvString,
        sanitized: EnvString,
    },

    #[error(
        "[policy] rules[{rule_index}] autonomy_budget.failures = 0 is invalid — a budget must \
         allow at least one failure before it degrades the rule (use `failures = 1` or higher)"
    )]
    PolicyBudgetZeroFailures { rule_index: usize },

    #[error(
        "[state] freeze_marker_writes = true requires a backend with a durable object tier \
         (s3, gcs, or tiered); backend = \"{backend}\" cannot store durable freeze markers — \
         a silent no-op would report the kill switch as engaged without durably engaging it. \
         Disable the flag or switch the [state] backend."
    )]
    StateFreezeMarkerWritesUnsupportedBackend { backend: EnvString },

    /// `[residency] enforce = true`, and a source, target or `[ai]` block
    /// has no `region` (or an empty one). `field` is the dotted key path,
    /// e.g. `pipeline.bronze.target.region`.
    #[error(
        "V060: [residency] enforce = true requires a region label, but `{field}` is not set. \
         Set it to the region where that data lives (e.g. \"eu-west-1\"), \
         or set `[residency] enforce = false`."
    )]
    ResidencyRegionMissing { field: String },

    /// A `[connector.<name>]` block breaks a rule. `detail` says which, in
    /// plain words.
    #[error("[connector.{name}]: {detail}")]
    ConnectorInvalid { name: String, detail: String },

    /// A `region` label is set but is not lowercase letters, digits and
    /// hyphens, starting with a letter or digit. Checked whether or not
    /// `[residency] enforce` is on: labels compare as exact text, so `"EU"`
    /// and `" eu"` would otherwise count as regions other than `"eu"`.
    #[error(
        "V060: `{field}` = {value:?} is not a valid region label. \
         A region label uses only lowercase letters, digits and hyphens, \
         and starts with a letter or digit (e.g. \"eu-west-1\")."
    )]
    ResidencyRegionMalformed { field: String, value: String },

    /// A pipeline's source and target both carry a region label, the labels
    /// differ, and `[residency] allow` has no `{ from, to }` entry for that
    /// direction. Checked whether or not `enforce` is on: two labels that
    /// disagree declare a cross-region move.
    #[error(
        "V061: pipeline `{pipeline}` reads from region {from:?} \
         (`pipeline.{pipeline}.source.region`) and writes to region {to:?} \
         (`pipeline.{pipeline}.target.region`). Rocky refuses a plan that moves \
         data from one region to another. If the move is deliberate, add \
         `{{ from = {from:?}, to = {to:?} }}` to `[residency] allow`."
    )]
    ResidencyCrossRegion {
        pipeline: String,
        from: String,
        to: String,
    },

    /// An AI request would carry data from region `from` to an AI endpoint
    /// whose `[ai] region` is `to`, and `[residency] allow` has no
    /// `{ from, to }` entry. Raised at call time, before any request is sent,
    /// by [`check_ai_residency`]; `rocky validate` reports the same pairs as
    /// warnings. `data` names what the request carries, e.g. "model `orders`".
    #[error(
        "V062: the AI request carries {data}, which is in region {from:?}, and the AI \
         endpoint is in region {to:?} (`ai.region`). Rocky refuses to send data from one \
         region to an AI endpoint in another. If this is deliberate, add \
         `{{ from = {from:?}, to = {to:?} }}` to `[residency] allow`."
    )]
    ResidencyAiCrossRegion {
        data: String,
        from: String,
        to: String,
    },

    /// `[residency] enforce = true`, and an AI request would carry data that
    /// has no region label, so Rocky cannot show that the data may go to the
    /// AI endpoint. Raised at call time by [`check_ai_residency`].
    #[error(
        "V062: [residency] enforce = true, and the AI request carries {data}, which has no \
         known region. Rocky refuses to send data of unknown region to the AI endpoint. \
         A model takes the `region` of the target of each pipeline that loads it. A table \
         that is not a Rocky model takes the regions of the replication, snapshot or \
         load pipeline that writes it, and has no region when no pipeline does."
    )]
    ResidencyAiRegionUnknown { data: String },

    /// `[pipeline.<name>.checks] anomaly_threshold_pct` is `nan` or
    /// infinite. Detection compares a deviation against the threshold, and
    /// every comparison with NaN is false, so a NaN threshold flagged nothing
    /// and called every row count normal (#1816). `0` disables detection and
    /// says so; a value that cannot be compared is refused instead.
    #[error(
        "pipeline '{pipeline}': checks.anomaly_threshold_pct must be a finite number, got {value}; \
         set it to 0 to disable anomaly detection"
    )]
    ChecksAnomalyThresholdNotFinite {
        pipeline: EnvString,
        value: EnvString,
    },

    /// A `metadata_columns[].value` is not one parseable SQL expression over
    /// allowlisted scalar functions. The value is spliced raw into the
    /// SELECT by each dialect's `select_clause` (#1874).
    #[error(
        "pipeline '{pipeline}': metadata_columns entry '{column}' has a value that cannot be \
         used: {reason}"
    )]
    MetadataColumnValueRefused {
        pipeline: EnvString,
        column: EnvString,
        reason: EnvString,
    },
}

/// `Debug` prints the rendered `Display` text. A derived `Debug` would print
/// the plaintext of every field and wrapped error (#1919).
impl std::fmt::Debug for ConfigError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        crate::secret_registry::fmt_rendered_debug(f, "ConfigError", self)
    }
}

/// Concurrency strategy for table processing.
///
/// Controls how many tables Rocky processes in parallel. Accepts either
/// `"adaptive"` (AIMD throttle that adjusts based on rate-limit signals)
/// or a fixed integer (e.g. `8`).
///
/// # TOML examples
///
/// ```toml
/// # Use adaptive concurrency (default) — starts at max, adjusts on 429s
/// concurrency = "adaptive"
///
/// # Fixed concurrency — always 8 in-flight tables
/// concurrency = 8
///
/// # Serial execution
/// concurrency = 1
/// ```
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum ConcurrencyMode {
    /// AIMD-based adaptive concurrency. Starts at `max` (default 32) and
    /// dynamically adjusts based on warehouse rate-limit signals (HTTP 429,
    /// `UC_REQUEST_LIMIT_EXCEEDED`). On sustained success, concurrency
    /// slowly increases; on rate limits, it halves.
    #[default]
    Adaptive,
    /// Fixed concurrency — always exactly this many in-flight tables.
    /// Clamped to at least 1.
    Fixed(usize),
}

/// Default adaptive max when no explicit cap is given.
const ADAPTIVE_MAX_CONCURRENCY: usize = 32;

impl ConcurrencyMode {
    /// Whether this mode uses the AIMD adaptive throttle.
    pub fn is_adaptive(&self) -> bool {
        matches!(self, Self::Adaptive)
    }

    /// The maximum number of in-flight tables this mode allows.
    ///
    /// - `Adaptive` → [`ADAPTIVE_MAX_CONCURRENCY`] (32)
    /// - `Fixed(n)` → `n` (clamped to at least 1)
    pub fn max_concurrency(&self) -> usize {
        match self {
            Self::Adaptive => ADAPTIVE_MAX_CONCURRENCY,
            Self::Fixed(n) => (*n).max(1),
        }
    }
}

impl std::fmt::Display for ConcurrencyMode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Adaptive => write!(f, "adaptive"),
            Self::Fixed(n) => write!(f, "{n}"),
        }
    }
}

impl Serialize for ConcurrencyMode {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::Adaptive => serializer.serialize_str("adaptive"),
            Self::Fixed(n) => serializer.serialize_u64(*n as u64),
        }
    }
}

impl<'de> Deserialize<'de> for ConcurrencyMode {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum Raw {
            Str(String),
            Num(usize),
        }
        match Raw::deserialize(deserializer)? {
            Raw::Str(s) if s.eq_ignore_ascii_case("adaptive") => Ok(ConcurrencyMode::Adaptive),
            Raw::Str(s) => Err(serde::de::Error::custom(format!(
                "invalid concurrency mode '{s}': expected \"adaptive\" or an integer"
            ))),
            Raw::Num(n) => Ok(ConcurrencyMode::Fixed(n.max(1))),
        }
    }
}

impl JsonSchema for ConcurrencyMode {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        "ConcurrencyMode".into()
    }

    fn json_schema(_: &mut schemars::SchemaGenerator) -> schemars::Schema {
        // Mirrors the custom Deserialize: either the literal "adaptive" or
        // a positive integer. Schemars can't derive this — `ConcurrencyMode`
        // doesn't have `Serialize`/`Deserialize` derive flags it can read.
        schemars::json_schema!({
            "description": "Concurrency strategy: the literal `\"adaptive\"` for AIMD-based throttling, or a positive integer for fixed concurrency.",
            "anyOf": [
                { "type": "string", "enum": ["adaptive"] },
                { "type": "integer", "minimum": 1.0 }
            ]
        })
    }
}

/// Controls parallelism and error handling for table processing.
///
/// Rocky processes tables within a run concurrently using async tasks.
/// Tune `concurrency` based on your warehouse capacity.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ExecutionConfig {
    /// Concurrency strategy (default: `"adaptive"`).
    ///
    /// - `"adaptive"` — AIMD throttle that starts at 32 and adjusts based on
    ///   rate-limit signals. Best for remote warehouses (Databricks, Snowflake).
    /// - An integer (e.g. `8`) — fixed concurrency, always this many in-flight
    ///   tables. Use for local adapters (DuckDB) or when you know the limit.
    /// - `1` — serial execution.
    #[serde(default)]
    pub concurrency: ConcurrencyMode,
    /// If true, abort all remaining tables on first error.
    /// If false, process all tables and report errors at the end (partial success).
    #[serde(default)]
    pub fail_fast: bool,
    /// Abort remaining tables if error rate exceeds this percentage (0-100).
    /// Prevents wasting compute when the warehouse is unhealthy.
    /// Default: 50 (abort if more than half of completed tables failed). Set to 0 to disable.
    #[serde(default = "default_error_rate_abort_pct")]
    pub error_rate_abort_pct: u32,
    /// Number of times to retry failed tables after the initial parallel phase.
    /// Default: 1. Set to 0 to disable auto-retry.
    #[serde(default = "default_table_retries")]
    pub table_retries: u32,
}

impl Default for ExecutionConfig {
    fn default() -> Self {
        Self {
            concurrency: ConcurrencyMode::default(),
            fail_fast: false,
            error_rate_abort_pct: default_error_rate_abort_pct(),
            table_retries: default_table_retries(),
        }
    }
}

fn default_error_rate_abort_pct() -> u32 {
    50
}

fn default_table_retries() -> u32 {
    1
}

/// State storage backend variants.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum StateBackend {
    /// State stored on local disk (default). No sync needed.
    #[default]
    Local,
    /// State synced to/from an S3 bucket via the `object_store` crate.
    S3,
    /// State synced to/from a Google Cloud Storage bucket.
    Gcs,
    /// State synced to/from a Valkey/Redis instance.
    Valkey,
    /// Tiered: Valkey (fast) with S3 fallback (durable).
    Tiered,
}

impl std::fmt::Display for StateBackend {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            StateBackend::Local => write!(f, "local"),
            StateBackend::S3 => write!(f, "s3"),
            StateBackend::Gcs => write!(f, "gcs"),
            StateBackend::Valkey => write!(f, "valkey"),
            StateBackend::Tiered => write!(f, "tiered"),
        }
    }
}

/// Concurrency control for remote `[state]` object writes.
///
/// Guards the cross-process lost update where two writers sharing one `[state]`
/// location race: one reads the state, the other commits, and the first's
/// upload silently overwrites the second (last-writer-wins). See
/// [`StateConfig::concurrency_control`].
///
/// **Scope:** `docs/adr/ADR-CONCURRENCY.md` governs. It *requires* every write
/// of the shared state object to compare-and-swap, split by writer class (runs
/// refuse on conflict; single-record ledger seams retry). That requirement
/// covers the shared object only: the sibling objects written under their own
/// keys — freeze markers, idempotency records, the doctor read/write probe —
/// are create-once or self-keyed, cannot lose an update, and stay outside
/// compare-and-swap by design rather than as a gap.
///
/// `cas` satisfies that requirement for every writer of the shared object: the
/// end-of-run upload, and the ledger seams — `rocky policy` freeze/unfreeze
/// (whose markers are create-once and must never be replayed, so they stay
/// outside the retry), `rocky gc`, `rocky restore`, and `rocky apply`'s
/// governed rule decision and verify-after custody (#1242). The guarantee
/// holds only when every writer sharing the `[state]` location runs with
/// `cas`. To keep one writer left on `off` from overwriting the others, the
/// first compare-and-swap upload creates a `cas-required` marker beside the
/// state object, and an unconditional upload that finds the marker refuses
/// (#1228).
//
// Kept free of rustdoc intra-doc links on purpose: `schemars` exports this
// comment verbatim as the JSON Schema `description`, which surfaces in editor
// tooltips and the OpenAPI document, where `[text][path]` renders as noise.
//
// Deliberately no `Default` impl: the default is per backend (see
// `StateConfig::concurrency_control`), so a context-free default would be
// the wrong answer on every backend that supports compare-and-swap.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum ConcurrencyControl {
    /// Unconditional last-writer-wins upload — byte-identical to the pre-CAS
    /// behaviour. The default on `local` and `valkey`, and an explicit opt-out
    /// elsewhere. Correct for single-writer-per-prefix deployments (one run at
    /// a time, orchestrator-serialized). An `off` writer refuses to upload
    /// once a `cas-required` marker exists beside the state object.
    Off,
    /// Compare-and-swap: every write of the shared state object is conditional
    /// on the remote object still carrying the generation the writer
    /// downloaded. A run that lost a cross-pod race fail-closes (nonzero exit)
    /// instead of erasing the winner; a ledger seam replays its transition onto
    /// the winner. The default on `s3`, `gcs`, and `tiered`. Requires a backend
    /// with a durable conditional-write object tier; auto-downgrades to `off`
    /// (with a warn) on `local` and `valkey`, which have no such tier. When set
    /// explicitly, a startup probe that finds the store does not honour
    /// conditional writes is an error rather than a silent downgrade.
    ///
    /// On `tiered` the compare-and-swap runs against the durable S3 leg and the
    /// Valkey tier is kept coherent with it: a cached copy is stored together
    /// with the generation it was committed at, and a read may only use it
    /// after that generation is confirmed to still be the durable object's.
    /// Enabling `cas` also disables the mid-run periodic state uploader, on
    /// every backend.
    Cas,
}

impl std::fmt::Display for ConcurrencyControl {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ConcurrencyControl::Off => write!(f, "off"),
            ConcurrencyControl::Cas => write!(f, "cas"),
        }
    }
}

/// Policy applied when state upload fails after retries + circuit-breaker
/// are exhausted. See [`StateConfig::on_upload_failure`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum StateUploadFailureMode {
    /// Log a warning and continue the run successfully. State becomes
    /// stale until the next healthy upload; the next run's `discover`
    /// re-derives watermarks from target-table metadata. Trades state
    /// durability for run liveness — matches the de-facto behaviour of
    /// the pre-retry callers in `rocky run`, which already `warn + continue`
    /// on a failed upload.
    #[default]
    Skip,
    /// Propagate the error to the caller. Appropriate for strict
    /// environments where state durability matters more than liveness
    /// (e.g. long-running backfills where re-deriving watermarks is
    /// prohibitively expensive).
    Fail,
}

/// Policy applied when the engine opens a state store whose schema version is
/// **newer** than the binary supports (a *forward*-incompatibility).
///
/// This is the deploy-safety knob for a binary that meets a state file written
/// by a newer one, for example after a rollback across a redb schema version.
/// Remote state keys are qualified by schema version (see
/// `state_sync::schema_version_segment`), so an old pod never downloads state
/// that upgraded pods uploaded. On a remote backend the open meets a newer
/// local file only when that file is left on disk: the start-of-run download
/// failed and kept it, or an open ran before the download (the
/// `--idempotency-key` claim opens the store before the session acquires).
/// [`Recreate`][Self::Recreate] degrades that case instead of breaking it: the
/// old pod does one full-refresh run and succeeds, rather than stranding the
/// orchestrated run in a retry spiral.
///
/// The policy has no fixed default. When `[state] on_schema_mismatch` is
/// unset, [`StateConfig::schema_mismatch_policy`] picks one from the backend:
/// [`Fail`][Self::Fail] on `local`, where the state file is the only copy,
/// and [`Recreate`][Self::Recreate] on the remote and tiered backends.
///
/// Neither policy deletes the newer file. `Recreate` renames it to
/// `<file>.v{found}.bak` first, and refuses if that backup already exists.
///
/// Only the *forward* case (on-disk newer than binary) is governed here.
/// *Backward*-compatibility — a newer binary reading older state — always
/// auto-migrates forward as before; there is no knob for it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum SchemaMismatchPolicy {
    /// Treat a forward-incompatible store as cold: rename the newer file to
    /// `<file>.v{found}.bak`, log a single `WARN` that names the backup,
    /// bootstrap a fresh local state, and **never write the downgraded state
    /// back** to the shared tier (so the newer state upgraded pods depend on is
    /// left intact). The run proceeds as a full refresh. If the backup path
    /// already exists, the open refuses as [`Fail`][Self::Fail] does, so a
    /// second recreate never overwrites the first backup. The unset default
    /// on the remote and tiered backends.
    Recreate,
    /// Abort the open with a clear error and leave the file untouched.
    /// Appropriate when an operator would rather an incompatible pod fail
    /// loudly than do a full refresh against newer shared state. The unset
    /// default on the `local` backend.
    Fail,
}

impl std::fmt::Display for SchemaMismatchPolicy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            SchemaMismatchPolicy::Recreate => write!(f, "recreate"),
            SchemaMismatchPolicy::Fail => write!(f, "fail"),
        }
    }
}

/// Per-pipeline / per-client state-file namespacing policy.
///
/// redb permits one writer per file, so fanning out one `rocky run` process
/// per pipeline or client against the single global state file forces those
/// independent runs to serialize on one advisory lock. Namespacing gives each
/// namespace its own `<models>/.rocky-state/<namespace>.redb` file (its own
/// lock, its own redb handle, its own remote object key), so runs on distinct
/// namespaces proceed concurrently with zero shared corruption surface.
///
/// Default is [`StateNamespacing::None`] — behavior is **byte-identical** to a
/// project that never sets this key. Namespacing is purely opt-in.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum StateNamespacing {
    /// One global `<models>/.rocky-state.redb` for the whole project (default).
    /// Identical to today's behavior.
    #[default]
    None,
    /// One state file per pipeline, under `<models>/.rocky-state/<pipeline>.redb`.
    /// The per-invocation `--state-namespace <key>` flag takes precedence over
    /// this config and is the explicit way to fan out by client/tenant rather
    /// than by pipeline name. An explicit `--state-path` disables namespacing
    /// entirely for that invocation.
    Pipeline,
}

/// State persistence configuration.
///
/// Controls where Rocky stores watermarks and anomaly history between runs.
/// On ephemeral environments (EKS pods), use S3, GCS, or Valkey for persistence.
///
/// When both S3 and Valkey are configured (`backend = "tiered"`):
/// - Download: Valkey first (fast), S3 fallback (durable)
/// - Upload: write to both Valkey + S3
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct StateConfig {
    /// Storage backend: local (default), s3, gcs, valkey, or tiered (valkey + s3 fallback)
    #[serde(default)]
    pub backend: StateBackend,
    /// S3 bucket for state persistence
    pub s3_bucket: Option<String>,
    /// S3 key prefix (default: "rocky/state/")
    pub s3_prefix: Option<String>,
    /// GCS bucket for state persistence
    pub gcs_bucket: Option<String>,
    /// GCS key prefix (default: "rocky/state/")
    pub gcs_prefix: Option<String>,
    // Wrapped in `RedactedString`: serializes to "***" (e.g. in the plan
    // config snapshot) and prints as `***` in Debug/logs, so the embedded
    // credential never lands in the on-disk plan or a trace. Call `.expose()`
    // at the point of use (state sync / idempotency) for the real URL.
    /// Valkey/Redis URL for state persistence. May embed credentials, so the
    /// value is redacted in serialized config and logs.
    pub valkey_url: Option<RedactedString>,
    /// Valkey key prefix (default: "rocky:state:")
    pub valkey_prefix: Option<String>,
    /// Wall-clock budget (seconds) for each state transfer operation
    /// (download or upload). Catches stuck SDK retry loops, DNS, TLS, and
    /// hung endpoints that the per-request HTTP timeout does not see.
    /// Defaults to 300s; raise for large state or slow networks.
    #[serde(default = "default_state_transfer_timeout_secs")]
    pub transfer_timeout_seconds: u64,
    /// Retry policy applied to transient state-transfer failures (network
    /// hiccups, hung endpoints that hit the per-request HTTP timeout,
    /// transient 5xx, etc.). Shares the same shape as the adapter retry
    /// config so operators can reason about both with a single mental
    /// model. Retries share the outer `transfer_timeout_seconds` budget,
    /// so the total wall-clock ceiling is unchanged.
    #[serde(default)]
    pub retry: RetryConfig,
    /// What to do when state upload exhausts retries + circuit-breaker.
    /// Defaults to `skip` — rocky continues the run and the next run
    /// re-derives state from target-table metadata. See
    /// [`StateUploadFailureMode`].
    #[serde(default)]
    pub on_upload_failure: StateUploadFailureMode,
    /// Per-run idempotency-key policy (`rocky run --idempotency-key`).
    /// Controls retention of stamped keys, what terminal statuses count as
    /// "deduplicated", and how long an `InFlight` entry survives before it's
    /// treated as a crashed-pod corpse and adopted by a fresh caller. See
    /// [`IdempotencyConfig`].
    #[serde(default)]
    pub idempotency: IdempotencyConfig,
    /// Retention policy applied to Rocky's own `state.redb` tables (run
    /// history, DAG snapshots, quality snapshots). Bounds the size of the
    /// control-plane store; operational tables (schema cache, watermarks,
    /// partition records) are never swept by this policy. See
    /// [`crate::retention::StateRetentionConfig`].
    #[serde(default)]
    pub retention: crate::retention::StateRetentionConfig,
    /// Per-pipeline / per-client state-file namespacing. Defaults to
    /// [`StateNamespacing::None`] (one global state file — byte-identical to a
    /// project that omits this key). Set `namespacing = "pipeline"` to give
    /// each pipeline its own `<models>/.rocky-state/<pipeline>.redb` so
    /// independent fan-out runs don't serialize on one advisory lock. The
    /// per-invocation `--state-namespace <key>` flag overrides this; an
    /// explicit `--state-path` disables namespacing for that run.
    #[serde(default)]
    pub namespacing: StateNamespacing,
    /// What to do when the engine opens a state store whose schema version is
    /// **newer** than this binary supports (a forward-incompatibility, which
    /// happens during a rolling upgrade that crosses a redb schema version).
    ///
    /// Unset means the backend default, resolved by
    /// [`StateConfig::schema_mismatch_policy`]: `fail` on `local` (the state
    /// file is the only copy, so the open refuses and leaves it untouched),
    /// and `recreate` on `s3`, `gcs`, `valkey` and `tiered` (the old pod
    /// renames the newer file to `<file>.v{found}.bak`, bootstraps fresh, does
    /// one full-refresh run, and never uploads over the newer shared state).
    /// An explicit value applies on every backend, so `recreate` on `local`
    /// also renames to the `.bak`. Only the run and load paths honour this;
    /// inspection/branch commands still hard-fail on a forward-incompatible
    /// store. See [`SchemaMismatchPolicy`].
    #[serde(default)]
    pub on_schema_mismatch: Option<SchemaMismatchPolicy>,
    /// Enable writing durable freeze/unfreeze marker objects (under
    /// `<prefix>/freeze/` and `<prefix>/unfreeze/`, beside the remote state
    /// file) when `rocky policy freeze` / `unfreeze` run against an
    /// object-store backend. Marker reading and enforcement are always on
    /// wherever a durable object tier exists; this flag gates only the write
    /// side, so a fleet can be upgraded to marker readers everywhere before
    /// any marker is written. Default `false`. Requires a backend with a
    /// durable object tier (`s3`, `gcs`, or `tiered`).
    #[serde(default)]
    pub freeze_marker_writes: bool,

    /// Concurrency control for remote state writes: `"cas"` or `"off"`.
    /// Unset means the backend default, resolved at startup: `cas` on
    /// backends with a durable conditional-write object tier (`s3`, `gcs`,
    /// `tiered`), `off` on `local` and `valkey`. On the `cas` backends a cheap
    /// startup probe confirms the store really honours conditional writes
    /// (some S3-compatible stores do not); an unset mode falls back to `off`
    /// with a warning when it does not, and an explicit `"cas"` fails with an
    /// error. Under `cas` a writer that lost a cross-pod race is reconciled by
    /// writer class instead of silently overwriting the winner: the end-of-run
    /// upload fail-closes, and the ledger seams — `rocky policy`
    /// freeze/unfreeze, `rocky gc`, `rocky restore`, and `rocky apply`'s
    /// governed rule decision and verify-after custody — replay their
    /// transition onto the winner (#1242). The first `cas` upload creates a
    /// `cas-required` marker beside the state object; an `off` writer that
    /// finds it refuses its unconditional upload (#1228). On `tiered` `cas`
    /// additionally makes the Valkey tier coherent with the durable object.
    #[serde(default)]
    pub concurrency_control: Option<ConcurrencyControl>,
}

impl Default for StateConfig {
    fn default() -> Self {
        Self {
            backend: StateBackend::default(),
            s3_bucket: None,
            s3_prefix: None,
            gcs_bucket: None,
            gcs_prefix: None,
            valkey_url: None,
            valkey_prefix: None,
            transfer_timeout_seconds: default_state_transfer_timeout_secs(),
            retry: RetryConfig::default(),
            on_upload_failure: StateUploadFailureMode::default(),
            idempotency: IdempotencyConfig::default(),
            retention: crate::retention::StateRetentionConfig::default(),
            namespacing: StateNamespacing::default(),
            on_schema_mismatch: None,
            freeze_marker_writes: false,
            concurrency_control: None,
        }
    }
}

impl StateConfig {
    /// The forward-incompatibility policy this config resolves to.
    ///
    /// An explicit `on_schema_mismatch` wins on every backend. When it is
    /// unset, `local` resolves to [`SchemaMismatchPolicy::Fail`], because the
    /// local file is the only copy of the state. The remote and tiered
    /// backends resolve to [`SchemaMismatchPolicy::Recreate`], which keeps the
    /// newer file as a `.bak` and never uploads the fresh store.
    ///
    /// Every caller of [`crate::state::StateStore::open_with_policy`] that
    /// reads `[state]` must go through this method.
    pub fn schema_mismatch_policy(&self) -> SchemaMismatchPolicy {
        if let Some(policy) = self.on_schema_mismatch {
            return policy;
        }
        match self.backend {
            StateBackend::Local => SchemaMismatchPolicy::Fail,
            StateBackend::S3 | StateBackend::Gcs | StateBackend::Valkey | StateBackend::Tiered => {
                SchemaMismatchPolicy::Recreate
            }
        }
    }
}

fn default_state_transfer_timeout_secs() -> u64 {
    300
}

/// Policy controlling which terminal outcomes count for
/// [`IdempotencyConfig::dedup_on`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum DedupPolicy {
    /// Only successful runs stamp a persistent dedup entry; failed runs
    /// leave the key claimable for a retry. Default — matches the common
    /// "dedup successful notifications, allow retries" use case.
    #[default]
    Success,
    /// Any terminal status stamps a persistent entry — subsequent calls
    /// with the same key always skip, regardless of whether the prior run
    /// succeeded. Use when replays are expensive even for failures.
    Any,
}

/// Config for `rocky run --idempotency-key` dedup.
///
/// All fields are optional with sensible defaults. Block is present even
/// when the user doesn't set `--idempotency-key`; it's a no-op in that case.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct IdempotencyConfig {
    /// Number of days a `Succeeded` (or `Failed`-under-`any`) stamp is kept
    /// before GC. Default 30. `rocky run` sweeps the local `state.redb` copy
    /// after each run. Expired object-store entries are not swept today.
    #[serde(default = "default_idempotency_retention_days")]
    pub retention_days: u32,
    /// Which terminal statuses count as "already processed" for dedup. See
    /// [`DedupPolicy`]. Default [`DedupPolicy::Success`].
    #[serde(default)]
    pub dedup_on: DedupPolicy,
    /// Hours after which an `InFlight` entry is treated as a crashed-pod
    /// corpse and adopted by a fresh caller. Default 24. On `valkey` and
    /// `tiered` it sets the key's expiry on the server (`EX`), and the server
    /// decides when the claim is gone. On the other backends Rocky compares the
    /// claim's own expiry with the clock. Read when a run claims the key and
    /// stamped on that claim: changing it later does not change a claim
    /// already made.
    #[serde(default = "default_idempotency_in_flight_ttl_hours")]
    pub in_flight_ttl_hours: u32,
}

impl Default for IdempotencyConfig {
    fn default() -> Self {
        Self {
            retention_days: default_idempotency_retention_days(),
            dedup_on: DedupPolicy::default(),
            in_flight_ttl_hours: default_idempotency_in_flight_ttl_hours(),
        }
    }
}

fn default_idempotency_retention_days() -> u32 {
    30
}

fn default_idempotency_in_flight_ttl_hours() -> u32 {
    24
}

/// Retry policy for transient warehouse errors (HTTP 429/503, rate limits, timeouts).
///
/// Rocky retries transient errors with exponential backoff and optional jitter
/// to prevent thundering herd across concurrent runs.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct RetryConfig {
    /// Maximum number of retry attempts. Set to 0 to disable retries (e.g. for CI).
    ///
    /// When the Fivetran shared circuit breaker is enabled (`[adapter.fivetran.circuit_breaker]`
    /// with a non-default backend), keep `max_retries` ≤ 4 so a single 429-storm bursts
    /// at most ~5 attempts (`max_retries + 1`) per envelope-fetch before voting `Remote`
    /// to the breaker. Higher values lengthen the storm without changing the outcome —
    /// the breaker still trips after `failure_threshold` envelope-fetches exhaust their
    /// retry budget, and the orchestrator only sees the result after that.
    #[serde(default = "default_max_retries")]
    pub max_retries: u32,
    /// Initial backoff duration in milliseconds before the first retry.
    #[serde(default = "default_initial_backoff_ms")]
    pub initial_backoff_ms: u64,
    /// Maximum backoff duration in milliseconds (caps exponential growth).
    #[serde(default = "default_max_backoff_ms")]
    pub max_backoff_ms: u64,
    /// Backoff multiplier applied after each retry (e.g. 2.0 = double each time).
    #[serde(default = "default_backoff_multiplier")]
    pub backoff_multiplier: f64,
    /// Add random jitter to prevent concurrent runs from retrying in lockstep.
    #[serde(default = "default_jitter")]
    pub jitter: bool,
    /// Circuit breaker: trip after this many consecutive transient failures across statements.
    /// Once tripped, all subsequent statements fail immediately without attempting execution.
    /// Default: 5. Set to 0 to disable.
    #[serde(default = "default_circuit_breaker_threshold")]
    pub circuit_breaker_threshold: u32,
    /// Seconds the breaker will stay `Open` before a single trial
    /// request is allowed through (half-open state). On trial success
    /// the breaker closes and resumes normal traffic; on trial failure
    /// it re-opens immediately. `None` preserves the pre-Arc-3
    /// "manual-reset-only" behaviour — a tripped breaker stays tripped
    /// for the rest of the run.
    #[serde(default)]
    pub circuit_breaker_recovery_timeout_secs: Option<u64>,
    /// Cross-statement retry budget for a single run (§P2.7). When set,
    /// adapters construct a [`crate::retry_budget::RetryBudget`] from this
    /// value and decrement it on every retry; once exhausted, remaining
    /// statements fail fast with adapter-specific `RetryBudgetExhausted`
    /// errors instead of burning the warehouse's rate-limit quota.
    ///
    /// `None` (default) keeps legacy behaviour — per-statement
    /// [`RetryConfig::max_retries`] is the only bound. `Some(0)` means no
    /// retries are allowed for the whole run.
    #[serde(default)]
    pub max_retries_per_run: Option<u32>,
}

impl RetryConfig {
    /// Build a [`crate::circuit_breaker::CircuitBreaker`] shaped by
    /// this retry config. When `circuit_breaker_recovery_timeout_secs`
    /// is set, the breaker is created with timed half-open recovery;
    /// otherwise it is manual-reset only.
    #[must_use]
    pub fn build_circuit_breaker(&self) -> crate::circuit_breaker::CircuitBreaker {
        match self.circuit_breaker_recovery_timeout_secs {
            Some(secs) => crate::circuit_breaker::CircuitBreaker::with_recovery_timeout(
                self.circuit_breaker_threshold,
                std::time::Duration::from_secs(secs),
            ),
            None => crate::circuit_breaker::CircuitBreaker::new(self.circuit_breaker_threshold),
        }
    }
}

impl Default for RetryConfig {
    fn default() -> Self {
        Self {
            max_retries: default_max_retries(),
            initial_backoff_ms: default_initial_backoff_ms(),
            max_backoff_ms: default_max_backoff_ms(),
            backoff_multiplier: default_backoff_multiplier(),
            jitter: default_jitter(),
            circuit_breaker_threshold: default_circuit_breaker_threshold(),
            circuit_breaker_recovery_timeout_secs: None,
            max_retries_per_run: None,
        }
    }
}

fn default_circuit_breaker_threshold() -> u32 {
    5
}

fn default_max_retries() -> u32 {
    3
}
fn default_initial_backoff_ms() -> u64 {
    1000
}
fn default_max_backoff_ms() -> u64 {
    30000
}
fn default_backoff_multiplier() -> f64 {
    2.0
}
fn default_jitter() -> bool {
    true
}

/// `[resilience]` — the run loop's classified-retry policy.
///
/// This is a **distinct layer** from the per-adapter `[adapter.*.retry]`
/// (which retries individual statements inside a connector) and from the
/// run-level `[retry]` budget ([`RunRetryConfig`], which caps connector
/// retries). `[resilience]` governs whether the run loop re-runs a whole
/// *model* whose materialization failed, classifying the failure via
/// [`crate::failure_class::FailureClass`] and retrying only a *proven*
/// transient one.
///
/// # Not default-OFF, but conservative
///
/// Unlike the skip / reuse gates, this layer is **on by default** — a model
/// that fails transiently today *will* be retried once this ships. The lever
/// that keeps that safe is [`Self::transient_max_retries`] (default `2`): a
/// small, bounded budget with capped exponential backoff. Set
/// `transient_max_retries = 0` (or `enabled = false`) to restore the prior
/// single-attempt behaviour, e.g. in CI where a fast-fail is preferred.
///
/// Permanent and Unknown failures are **never** retried regardless of these
/// settings — that is a property of the classifier, not of this config.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ResilienceConfig {
    /// Master switch for run-loop classified retry. Default `true`. When
    /// `false`, every model is attempted exactly once (no classification, no
    /// backoff) — the behaviour before this layer existed.
    #[serde(default = "default_resilience_enabled")]
    pub enabled: bool,
    /// Maximum re-runs of a model that failed with a *transient* class.
    /// Conservative default: `2` (so at most three attempts total). `0`
    /// disables retry while leaving the classifier active for observability.
    #[serde(default = "default_transient_max_retries")]
    pub transient_max_retries: u32,
    /// Initial backoff (ms) before the first retry.
    #[serde(default = "default_resilience_initial_backoff_ms")]
    pub initial_backoff_ms: u64,
    /// Maximum backoff (ms) — caps the exponential growth.
    #[serde(default = "default_resilience_max_backoff_ms")]
    pub max_backoff_ms: u64,
    /// Multiplier applied to the backoff after each retry.
    #[serde(default = "default_backoff_multiplier")]
    pub backoff_multiplier: f64,
    /// Add ±25 % jitter so concurrent runs don't retry in lockstep.
    #[serde(default = "default_jitter")]
    pub jitter: bool,
    /// Trip the run-loop breaker after this many *consecutive* transient
    /// model failures; once tripped, no further model is retried for the rest
    /// of the run (they still get their one attempt). Default: `3`. `0`
    /// disables the breaker.
    #[serde(default = "default_resilience_breaker_threshold")]
    pub circuit_breaker_threshold: u32,
    /// Optional ceiling on the *total* number of retries across all models in
    /// one run — a global budget separate from the per-adapter one. Default
    /// `Some(8)`: a conservative cap so one flaky layer can't spin the whole
    /// run. `None` removes the ceiling (per-model `transient_max_retries` is
    /// then the only bound); `Some(0)` forbids all retries.
    #[serde(default = "default_resilience_max_retries_per_run")]
    pub max_retries_per_run: Option<u32>,
    /// Continue disjoint subgraphs when a model fails, instead of aborting the
    /// whole run at the first failure. Default `true`. Set `false` to restore
    /// fail-fast: the run stops at the first failing model.
    ///
    /// When `true`, a failed model and its downstream closure are *withheld*
    /// (never built on the failure's stale/missing output), while unrelated
    /// subtrees still materialize; the run reports `PartialFailure` with a
    /// containment manifest naming what failed and its blast radius. This
    /// changes no data semantics — everything withheld is already withheld by
    /// today's fail-fast run; it only *narrows* the withholding to the actual
    /// blast radius. The closure is conservative (computed from the resolved
    /// dependency graph, contain-more on any doubt).
    #[serde(default = "default_contain_failures")]
    pub contain_failures: bool,
    /// Opt in to policy-governed auto-apply of **additive** source drift.
    /// Default `false` — a run detecting a new nullable upstream column
    /// evolves the target exactly as it does today (unconditionally), with no
    /// policy gate. When `true`, any drift mutation must first clear the
    /// policy plane: only a *provably additive* change with an `allow` verdict
    /// for the `schema_change.additive` capability is auto-applied; anything
    /// else (a drop, retype, narrowing, or a scope without the grant) is
    /// refused and left for review rather than mutated. Has no effect unless a
    /// `[policy]` block grants the capability, so both the opt-in **and** a
    /// policy rule are required to change behaviour.
    #[serde(default = "default_auto_apply_additive_drift")]
    pub auto_apply_additive_drift: bool,
}

impl ResilienceConfig {
    /// Project this policy's backoff knobs onto a [`RetryConfig`] so the run
    /// loop can reuse the shared [`crate::retry::compute_backoff`] helper —
    /// one backoff implementation across adapters and the run loop.
    #[must_use]
    pub fn backoff_config(&self) -> RetryConfig {
        RetryConfig {
            max_retries: self.transient_max_retries,
            initial_backoff_ms: self.initial_backoff_ms,
            max_backoff_ms: self.max_backoff_ms,
            backoff_multiplier: self.backoff_multiplier,
            jitter: self.jitter,
            circuit_breaker_threshold: self.circuit_breaker_threshold,
            circuit_breaker_recovery_timeout_secs: None,
            max_retries_per_run: self.max_retries_per_run,
        }
    }
}

impl Default for ResilienceConfig {
    fn default() -> Self {
        Self {
            enabled: default_resilience_enabled(),
            transient_max_retries: default_transient_max_retries(),
            initial_backoff_ms: default_resilience_initial_backoff_ms(),
            max_backoff_ms: default_resilience_max_backoff_ms(),
            backoff_multiplier: default_backoff_multiplier(),
            jitter: default_jitter(),
            circuit_breaker_threshold: default_resilience_breaker_threshold(),
            max_retries_per_run: default_resilience_max_retries_per_run(),
            contain_failures: default_contain_failures(),
            auto_apply_additive_drift: default_auto_apply_additive_drift(),
        }
    }
}

fn default_resilience_enabled() -> bool {
    true
}
fn default_transient_max_retries() -> u32 {
    2
}
fn default_resilience_initial_backoff_ms() -> u64 {
    500
}
fn default_resilience_max_backoff_ms() -> u64 {
    30_000
}
fn default_resilience_breaker_threshold() -> u32 {
    3
}
fn default_resilience_max_retries_per_run() -> Option<u32> {
    Some(8)
}
fn default_contain_failures() -> bool {
    true
}
fn default_auto_apply_additive_drift() -> bool {
    false
}

/// Schema pattern configuration from TOML, converted to [`SchemaPattern`] at runtime.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SchemaPatternConfig {
    pub prefix: String,
    pub separator: String,
    pub components: Vec<String>,
}

impl SchemaPatternConfig {
    /// Converts the config representation into a usable SchemaPattern.
    pub fn to_schema_pattern(&self) -> Result<SchemaPattern, crate::schema::SchemaError> {
        let components = SchemaPattern::parse_components(&self.components)?;
        Ok(SchemaPattern {
            prefix: self.prefix.clone(),
            separator: self.separator.clone(),
            components,
        })
    }
}

/// A metadata column added during replication (e.g., `_loaded_by`).
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct MetadataColumnConfig {
    pub name: String,
    #[serde(rename = "type")]
    pub data_type: String,
    pub value: String,
}

/// Data quality checks configuration (row count, column match, freshness, null rate, custom).
//
// `Default` is implemented by hand below, NOT derived, and the distinction is
// load-bearing. A derived `Default` cannot see `#[serde(default = "...")]`, so
// it returned the Rust zero value for every field — and because the `checks`
// field is `#[serde(default)]` on FOUR of the five pipeline variants
// (replication, transformation, snapshot, load — NOT quality, where the table
// is required), an ABSENT `[checks]` table went through that derive while an
// EMPTY one went through the field attributes. The two disagreed: absent gave
// `fail_on_error = false`, empty gave `true` (#1924).
//
// This is a plain comment, not a doc comment, on purpose: `JsonSchema` exports
// the doc comment into `schemas/rocky_project.schema.json`, and from there into
// the vscode interface and the SDK docstring. A config author reading a tooltip
// has no use for a note about Rust derive macros.
//
// The parity guard is
// `manual_default_matches_serde_default_for_every_config_with_field_defaults`.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ChecksConfig {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default)]
    pub row_count: AggregateCheckToggle,
    #[serde(default)]
    pub column_match: AggregateCheckToggle,
    #[serde(default)]
    pub freshness: Option<FreshnessConfig>,
    #[serde(default)]
    pub null_rate: Option<NullRateConfig>,
    #[serde(default)]
    pub custom: Vec<CustomCheckConfig>,
    /// Cross-source overlap check — flags the same business key appearing in
    /// more than one sibling source feeding a shared consolidation target.
    /// Disabled when unset. See [`CrossSourceOverlapConfig`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cross_source_overlap: Option<CrossSourceOverlapConfig>,
    /// Row-level assertions (`not_null`, `unique`, `accepted_values`,
    /// `relationships`, `expression`, `row_count_range`) executed against
    /// specific tables in the quality pipeline. Each entry targets a single
    /// table by name and reuses the `TestDecl` surface from declarative
    /// model tests.
    #[serde(default)]
    pub assertions: Vec<QualityAssertion>,
    /// Row quarantine — split/tag/drop rows that violate error-severity
    /// row-level assertions. Disabled when unset. See [`QuarantineConfig`].
    #[serde(default)]
    pub quarantine: Option<QuarantineConfig>,
    /// Row count anomaly detection threshold (percentage deviation from baseline).
    /// Default: 50.0 (50% deviation triggers anomaly).
    ///
    /// `0` disables detection. It used to do the opposite — the comparison is
    /// `deviation_pct > threshold_pct`, so `0` flagged every table whose count
    /// moved at all, and an operator following this sentence to turn detection
    /// off turned it maximally on. A negative value disables it too.
    ///
    /// Must be a finite number. TOML accepts `nan` and `inf`, and a NaN
    /// threshold disabled detection silently: every comparison with NaN is
    /// false, so nothing was flagged and every count was called "within
    /// normal range" (#1816). A non-finite value is refused when the config
    /// loads; `0` is the way to turn detection off, and it says so in the
    /// result.
    #[serde(default = "default_anomaly_threshold_pct")]
    pub anomaly_threshold_pct: f64,
    /// When `true` (default), the quality run exits non-zero if any
    /// error-severity check fails. Set `false` to force the pipeline to
    /// always succeed and leave failure handling to downstream consumers
    /// of the JSON output.
    #[serde(default = "default_fail_on_error")]
    pub fail_on_error: bool,
}

fn default_anomaly_threshold_pct() -> f64 {
    50.0
}

fn default_fail_on_error() -> bool {
    true
}

impl Default for ChecksConfig {
    /// Calls the same `default_*` functions the serde attributes name, so an
    /// absent `[checks]` table and an empty one agree (#1924).
    fn default() -> Self {
        Self {
            enabled: false,
            row_count: AggregateCheckToggle::default(),
            column_match: AggregateCheckToggle::default(),
            freshness: None,
            null_rate: None,
            custom: Vec::new(),
            cross_source_overlap: None,
            assertions: Vec::new(),
            quarantine: None,
            anomaly_threshold_pct: default_anomaly_threshold_pct(),
            fail_on_error: default_fail_on_error(),
        }
    }
}

/// Replication `strategy` values the runner recognizes. Anything else parses
/// cleanly but silently falls back to `full_refresh` at run time, so the
/// `rocky validate` lint warns on unrecognized values (V035).
///
/// Keep this in lockstep with `build_replication_strategy_with_override` in
/// `rocky-cli` (`commands/run.rs`) — a drift test there pins the relationship.
pub const RECOGNIZED_REPLICATION_STRATEGIES: &[&str] = &[
    "incremental",
    "merge",
    "view",
    "materialized_view",
    "dynamic_table",
    "full_refresh",
];

impl ChecksConfig {
    /// The check kinds a user has *explicitly opted into* — an `Option` is
    /// `Some` or a `Vec` is non-empty. Toggle-style checks (`row_count`,
    /// `column_match`) and the always-defaulted `anomaly_threshold_pct` are
    /// deliberately excluded so the inert-config lint never fires on a default.
    pub fn configured_explicit_kinds(&self) -> Vec<crate::checks::CheckKind> {
        use crate::checks::CheckKind;
        let mut kinds = Vec::new();
        if self.freshness.is_some() {
            kinds.push(CheckKind::Freshness);
        }
        if self.null_rate.is_some() {
            kinds.push(CheckKind::NullRate);
        }
        if !self.custom.is_empty() {
            kinds.push(CheckKind::Custom);
        }
        if self.cross_source_overlap.is_some() {
            kinds.push(CheckKind::CrossSourceOverlap);
        }
        if !self.assertions.is_empty() {
            kinds.push(CheckKind::Assertions);
        }
        kinds
    }
}

/// Per-check-kind toggle that accepts either a plain boolean (legacy form)
/// or a struct with `enabled` + `severity`.
///
/// ```toml
/// # Legacy — still supported
/// row_count = true
///
/// # New — per-check severity
/// [pipeline.x.checks.row_count]
/// enabled  = true
/// severity = "warning"
/// ```
#[derive(Debug, Clone, Copy, Serialize, Deserialize, JsonSchema)]
#[serde(untagged)]
pub enum AggregateCheckToggle {
    /// Legacy boolean toggle. Severity defaults to `error`.
    Bool(bool),
    /// Explicit struct form with per-check severity.
    Detailed {
        #[serde(default)]
        enabled: bool,
        #[serde(default)]
        severity: crate::tests::TestSeverity,
    },
}

impl Default for AggregateCheckToggle {
    fn default() -> Self {
        AggregateCheckToggle::Bool(false)
    }
}

impl AggregateCheckToggle {
    /// Whether this check is enabled.
    pub fn enabled(&self) -> bool {
        match self {
            AggregateCheckToggle::Bool(b) => *b,
            AggregateCheckToggle::Detailed { enabled, .. } => *enabled,
        }
    }

    /// Severity reported when this check fails. Defaults to `error`.
    pub fn severity(&self) -> crate::tests::TestSeverity {
        match self {
            AggregateCheckToggle::Bool(_) => crate::tests::TestSeverity::Error,
            AggregateCheckToggle::Detailed { severity, .. } => *severity,
        }
    }
}

/// A single row-level assertion attached to a quality pipeline, scoped to
/// one table in the pipeline's `tables` list.
///
/// ```toml
/// [[pipeline.nightly_dq.checks.assertions]]
/// name     = "orders_customer_id_not_null"  # optional
/// table    = "orders"
/// type     = "not_null"
/// column   = "customer_id"
/// severity = "error"
/// ```
///
/// The `type`-specific fields (and `column`, `severity`) are flattened
/// from `TestDecl` — the same surface used by declarative model tests.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct QualityAssertion {
    /// Table name this assertion applies to. Must match a table discovered
    /// from one of the pipeline's `[[tables]]` entries (by unqualified
    /// table name).
    pub table: String,
    /// Optional identifier used as the `CheckResult.name` in the JSON
    /// output. When unset, a synthesized `"{kind}:{column}"` name is
    /// used — which can collide if multiple assertions share the same
    /// table, kind, and column. Set `name` explicitly to disambiguate.
    #[serde(default)]
    pub name: Option<String>,
    /// The declarative test (flattened: `type`, `column`, severity, and
    /// type-specific fields like `values` / `to_table`).
    #[serde(flatten)]
    pub test: crate::tests::TestDecl,
}

impl QualityAssertion {
    /// The `CheckResult.name` this assertion emits — the explicit `name` if
    /// set, else a synthesized `"{kind}:{column}"`. Shared by the runners (via
    /// `run_table_assertions`) and the `rocky discover` check-name projection
    /// so the declared name byte-matches the emitted one.
    pub fn resolved_name(&self) -> String {
        self.name.clone().unwrap_or_else(|| {
            format!(
                "{}:{}",
                crate::tests::test_type_kind(&self.test.test_type),
                self.test.column.as_deref().unwrap_or("-")
            )
        })
    }
}

/// How to handle rows that fail error-severity row-level assertions.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum QuarantineMode {
    /// Write a `<table>__valid` table with passing rows and a
    /// `<table>__quarantine` table with failing rows (plus per-assertion
    /// `_error_<name>` label columns). Original table untouched. Default.
    #[default]
    Split,
    /// Replace `<table>` in place with a copy that has per-assertion
    /// `_error_<name>` label columns set for failing rows. Rewrites the
    /// source — use with care; not recommended when the source is a raw
    /// replication target.
    Tag,
    /// Write only the `<table>__valid` half. Failing rows are discarded.
    /// Irreversible at run-time.
    Drop,
}

/// Row quarantine configuration. When enabled, error-severity row-level
/// assertions (`not_null`, `accepted_values`, `expression`) on a given
/// table are compiled into a single boolean row predicate. Rows matching
/// the predicate go to the `__valid` table; rows that don't go to the
/// `__quarantine` table (or are dropped / tagged, per `mode`).
///
/// Aggregate / set-based assertions (`unique`, `relationships`,
/// `row_count_range`) are **not** lowered — they stay observational and
/// produce `CheckResult` entries as before.
///
/// ```toml
/// [pipeline.nightly_dq.checks.quarantine]
/// enabled = true
/// mode    = "split"          # "split" (default) | "tag" | "drop"
/// # suffix_valid       = "__valid"
/// # suffix_quarantine  = "__quarantine"
/// ```
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct QuarantineConfig {
    /// Enable quarantine. Default: `false`.
    #[serde(default)]
    pub enabled: bool,
    /// How to split rows — see [`QuarantineMode`].
    #[serde(default)]
    pub mode: QuarantineMode,
    /// Table-name suffix for the passing-rows table. Default `"__valid"`.
    #[serde(default = "default_suffix_valid")]
    pub suffix_valid: String,
    /// Table-name suffix for the failing-rows table. Default `"__quarantine"`.
    #[serde(default = "default_suffix_quarantine")]
    pub suffix_quarantine: String,
}

impl Default for QuarantineConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            mode: QuarantineMode::default(),
            suffix_valid: default_suffix_valid(),
            suffix_quarantine: default_suffix_quarantine(),
        }
    }
}

fn default_suffix_valid() -> String {
    "__valid".to_string()
}

fn default_suffix_quarantine() -> String {
    "__quarantine".to_string()
}

/// Project-level freshness defaults.
///
/// Top-level `[freshness]` block on `rocky.toml`. A model that declares
/// no [`crate::models::ModelFreshnessConfig`] of its own, and sits under
/// no `_defaults.toml` that declares one, inherits this block **whole**
/// (see [`crate::models::ModelFreshnessConfig::from_project_default`]).
/// Inheritance is not field-by-field: a model that declares its own
/// block keeps exactly what it wrote. Independent of the
/// [`ChecksConfig::freshness`](FreshnessConfig) check (which lives
/// under `[checks.freshness]` and feeds the data-quality test pipeline).
///
/// All fields are optional. A project-level `[freshness]` with neither
/// `warn_after` nor `error_after` (nor the deprecated
/// `expected_lag_seconds`) supplies nothing at all: it is "no project
/// default" for the W005 soft-warn, and it is not inherited, because a
/// model freshness block needs a concrete threshold.
///
/// `expected_lag_seconds` and `severity` are the deprecated spelling. They
/// still parse and behave as before (`rocky validate` reports W058): the one
/// value is the error level under `severity = "error"`, else the warn
/// level. A block that mixes them with `warn_after` / `error_after` is
/// refused.
#[derive(Debug, Clone, Default, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ProjectFreshnessConfig {
    /// Deprecated: write `warn_after` / `error_after`. Default maximum lag in
    /// seconds before models are considered stale. When set, every model
    /// without its own `freshness` block inherits this value and the other
    /// fields alongside it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_lag_seconds: Option<u64>,
    /// Default timestamp column used to evaluate freshness at runtime.
    /// Carried into a model that declares no `[freshness]` block of its
    /// own; a model that declares one keeps its own value, or none. Only
    /// inherited alongside an `expected_lag_seconds`. `rocky freshness`
    /// reads `MAX(time_column)` from each inheriting model's target; when a
    /// model does not have the column it measures the last successful build
    /// instead.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub time_column: Option<String>,
    /// Deprecated, only with `expected_lag_seconds`: severity reported when
    /// the freshness check trips. Under `error`, a stale model makes
    /// `rocky freshness` exit 1.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub severity: Option<crate::tests::TestSeverity>,
    /// Default age above which a model reports `warn` (`"12h"`, `"7d"`).
    /// Inherited, with `error_after` and `time_column`, by every model with
    /// no `[freshness]` block of its own.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub warn_after: Option<String>,
    /// Default age above which a model reports `error` and `rocky
    /// freshness` exits 1. Must not be shorter than `warn_after`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error_after: Option<String>,
}

impl<'de> Deserialize<'de> for ProjectFreshnessConfig {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Raw {
            #[serde(default)]
            expected_lag_seconds: Option<u64>,
            #[serde(default)]
            time_column: Option<String>,
            #[serde(default)]
            severity: Option<crate::tests::TestSeverity>,
            #[serde(default)]
            warn_after: Option<String>,
            #[serde(default)]
            error_after: Option<String>,
        }
        let raw = Raw::deserialize(deserializer)?;
        let mut old = Vec::new();
        if raw.expected_lag_seconds.is_some() {
            old.push("expected_lag_seconds");
        }
        if raw.severity.is_some() {
            old.push("severity");
        }
        let new_form = raw.warn_after.is_some() || raw.error_after.is_some();
        if new_form && !old.is_empty() {
            return Err(serde::de::Error::custom(
                crate::source_freshness::mixed_spelling_message(&old),
            ));
        }
        // A project block with no level stays valid: it supplies nothing,
        // exactly as a block without `expected_lag_seconds` always did.
        if new_form
            && let Err(problems) = crate::source_freshness::parse_levels(
                raw.warn_after.as_deref(),
                raw.error_after.as_deref(),
            )
        {
            return Err(serde::de::Error::custom(
                crate::source_freshness::problems_message(&problems),
            ));
        }
        Ok(ProjectFreshnessConfig {
            expected_lag_seconds: raw.expected_lag_seconds,
            time_column: raw.time_column,
            severity: raw.severity,
            warn_after: raw.warn_after,
            error_after: raw.error_after,
        })
    }
}

impl ProjectFreshnessConfig {
    /// The default thresholds this block hands an inheriting model.
    ///
    /// The deprecated `expected_lag_seconds` maps through
    /// [`crate::source_freshness::FreshnessThresholds::from_single`] with
    /// the severity it is inherited with (`warning` when unset), which is
    /// how `rocky freshness` graded an inheriting model before.
    pub fn thresholds(&self) -> crate::source_freshness::FreshnessThresholds {
        match self.expected_lag_seconds {
            Some(seconds) => crate::source_freshness::FreshnessThresholds::from_single(
                seconds,
                self.severity.unwrap_or(crate::tests::TestSeverity::Warning),
            ),
            None => crate::source_freshness::levels_of(
                self.warn_after.as_deref(),
                self.error_after.as_deref(),
            ),
        }
    }

    /// The project schedule budget: the smaller level present.
    pub fn budget_seconds(&self) -> Option<u64> {
        self.thresholds().budget_seconds()
    }

    /// True when the project carries an actionable freshness default
    /// (a level, or the deprecated `expected_lag_seconds`). The W005
    /// compile-time soft warn treats a model as covered if either the
    /// model itself or the project supplies one.
    pub fn has_default(&self) -> bool {
        self.budget_seconds().is_some()
    }

    /// The deprecated keys this block uses, in the order they are reported.
    pub fn legacy_keys(&self) -> Vec<&'static str> {
        let mut keys = Vec::new();
        if self.expected_lag_seconds.is_some() {
            keys.push("expected_lag_seconds");
        }
        if self.severity.is_some() {
            keys.push("severity");
        }
        keys
    }
}

/// Freshness check configuration.
///
/// `warn_after` / `error_after` apply to every checked table: a table older
/// than `error_after` fails the check at error severity, one older than
/// `warn_after` fails it at warning severity.
///
/// `threshold_seconds` + `severity` is the deprecated spelling. It still
/// parses and behaves as before (`rocky validate` reports W058): the one
/// value is the error level, or the warn level under `severity =
/// "warning"`. Mixing it with `warn_after` / `error_after` is refused.
///
/// There used to be an `overrides` key for per-schema thresholds; it parsed
/// and validated but nothing on the check path ever read it, so it is now
/// refused with a message naming the remedy (#1620).
///
/// Serialization is hand-written so a deprecated block serializes exactly
/// as it did before the new keys existed (plan ids hash it), and a new one
/// carries no `severity` it never had.
#[derive(Debug, Clone, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct FreshnessConfig {
    /// Deprecated: write `warn_after` / `error_after`. Maximum lag in
    /// seconds before the check fails.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub threshold_seconds: Option<u64>,
    /// Deprecated, only with `threshold_seconds`: severity reported when
    /// freshness lag exceeds the threshold. Defaults to `error`.
    #[serde(default)]
    pub severity: crate::tests::TestSeverity,
    /// Age above which the check fails at warning severity (`"12h"`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub warn_after: Option<String>,
    /// Age above which the check fails at error severity (`"24h"`). Must
    /// not be shorter than `warn_after`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error_after: Option<String>,
}

impl Serialize for FreshnessConfig {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeStruct;
        match self.threshold_seconds {
            Some(threshold_seconds) => {
                let mut s = serializer.serialize_struct("FreshnessConfig", 2)?;
                s.serialize_field("threshold_seconds", &threshold_seconds)?;
                s.serialize_field("severity", &self.severity)?;
                s.end()
            }
            None => {
                let len = usize::from(self.warn_after.is_some())
                    + usize::from(self.error_after.is_some());
                let mut s = serializer.serialize_struct("FreshnessConfig", len)?;
                if let Some(warn_after) = &self.warn_after {
                    s.serialize_field("warn_after", warn_after)?;
                }
                if let Some(error_after) = &self.error_after {
                    s.serialize_field("error_after", error_after)?;
                }
                s.end()
            }
        }
    }
}

impl FreshnessConfig {
    /// The levels the check grades against — the one shape `rocky run`
    /// reads, whichever spelling the block used.
    pub fn thresholds(&self) -> crate::source_freshness::FreshnessThresholds {
        match self.threshold_seconds {
            Some(seconds) => {
                crate::source_freshness::FreshnessThresholds::from_single(seconds, self.severity)
            }
            None => crate::source_freshness::levels_of(
                self.warn_after.as_deref(),
                self.error_after.as_deref(),
            ),
        }
    }

    /// Build a block in the current grammar.
    pub fn levels(warn_after: Option<&str>, error_after: Option<&str>) -> Self {
        Self {
            threshold_seconds: None,
            severity: crate::tests::TestSeverity::default(),
            warn_after: warn_after.map(str::to_string),
            error_after: error_after.map(str::to_string),
        }
    }

    /// The deprecated keys this block was written with. `severity` counts
    /// only when the file wrote it, which the parsed struct cannot tell from
    /// the default, so it is reported alongside `threshold_seconds`.
    pub fn legacy_keys(&self) -> Vec<&'static str> {
        if self.threshold_seconds.is_some() {
            vec!["threshold_seconds"]
        } else {
            Vec::new()
        }
    }
}

/// Message returned when a config still declares the removed
/// `[checks.freshness] overrides` key.
///
/// Says what was removed, why it never did anything, and what to do about
/// it. Kept as a constant so the parse test asserts the exact text a user
/// sees.
pub const FRESHNESS_OVERRIDES_REMOVED: &str = "the `overrides` key under `[checks.freshness]` was removed because nothing ever read it: \
     the freshness check only ever applied the single `threshold_seconds` scalar, and no \
     per-schema lookup existed on the check path. Delete `overrides` from this `[checks.freshness]` \
     block; removing it changes no behaviour. Whether a per-schema override should key on the \
     target or the source schema was never decided, so the key stops parsing instead of promising \
     a contract; re-add it once that question is answered. See \
     https://github.com/rocky-data/rocky/issues/1620";

impl<'de> Deserialize<'de> for FreshnessConfig {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Raw {
            #[serde(default)]
            threshold_seconds: Option<u64>,
            #[serde(default)]
            overrides: Option<serde::de::IgnoredAny>,
            #[serde(default)]
            severity: Option<crate::tests::TestSeverity>,
            #[serde(default)]
            warn_after: Option<String>,
            #[serde(default)]
            error_after: Option<String>,
        }
        let raw = Raw::deserialize(deserializer)?;
        if raw.overrides.is_some() {
            return Err(serde::de::Error::custom(FRESHNESS_OVERRIDES_REMOVED));
        }
        let mut old = Vec::new();
        if raw.threshold_seconds.is_some() {
            old.push("threshold_seconds");
        }
        if raw.severity.is_some() {
            old.push("severity");
        }
        let new_form = raw.warn_after.is_some() || raw.error_after.is_some();
        if new_form && !old.is_empty() {
            return Err(serde::de::Error::custom(
                crate::source_freshness::mixed_spelling_message(&old),
            ));
        }
        if let Some(threshold_seconds) = raw.threshold_seconds {
            return Ok(FreshnessConfig {
                threshold_seconds: Some(threshold_seconds),
                severity: raw.severity.unwrap_or_default(),
                warn_after: None,
                error_after: None,
            });
        }
        if raw.severity.is_some() {
            return Err(serde::de::Error::custom(
                "`[checks.freshness] severity` needs the deprecated `threshold_seconds`; \
                 write `warn_after` and/or `error_after` instead, which carry their own level",
            ));
        }
        if let Err(problems) = crate::source_freshness::parse_levels(
            raw.warn_after.as_deref(),
            raw.error_after.as_deref(),
        ) {
            return Err(serde::de::Error::custom(format!(
                "[checks.freshness]: {}",
                crate::source_freshness::problems_message(&problems)
            )));
        }
        Ok(FreshnessConfig::levels(
            raw.warn_after.as_deref(),
            raw.error_after.as_deref(),
        ))
    }
}

/// Null rate check configuration: columns to check, threshold, and sample size.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct NullRateConfig {
    pub columns: Vec<String>,
    pub threshold: f64,
    #[serde(default = "default_sample_percent")]
    pub sample_percent: u32,
    /// Severity reported when a column's null rate exceeds the threshold.
    #[serde(default)]
    pub severity: crate::tests::TestSeverity,
}

fn default_sample_percent() -> u32 {
    10
}

/// A user-defined SQL check with a name, query template, and pass/fail threshold.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct CustomCheckConfig {
    pub name: String,
    pub sql: String,
    #[serde(default)]
    pub threshold: u64,
    /// Severity reported when this check fails.
    #[serde(default)]
    pub severity: crate::tests::TestSeverity,
}

/// Cross-source overlap check: flags the same business key appearing in more
/// than one *sibling* source feeding a shared consolidation target (the
/// "same account onboarded twice under two paths" case). Siblings are grouped
/// by the runner; this config carries only the key + thresholds.
///
/// `keys` (a column tuple) and `key_expr` (a derived SQL expression) are
/// mutually exclusive — exactly one must be set, mirroring `unique` /
/// `unique_expr`.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct CrossSourceOverlapConfig {
    /// Business-key columns whose shared value across sibling tables signals a
    /// duplicate. Mutually exclusive with `key_expr`.
    #[serde(default)]
    pub keys: Vec<String>,
    /// Derived business-key expression (e.g. `md5(a || '-' || b)`), for sources
    /// without a single natural key. Mutually exclusive with `keys`. Spliced
    /// into the overlap query as written (like `unique_expr`); SQL generation
    /// refuses a statement terminator and any construct the target dialects lex
    /// differently, but does not bound the expression otherwise.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key_expr: Option<String>,
    /// Severity reported when the overlap-key count exceeds `max_overlap_rows`.
    #[serde(default)]
    pub severity: crate::tests::TestSeverity,
    /// Overlap-key count above which the check fails. Default 0 — any overlap
    /// fails.
    #[serde(default)]
    pub max_overlap_rows: u64,
    /// Maximum overlapping keys attached to the result for triage.
    #[serde(default = "default_overlap_sample")]
    pub sample: usize,
}

fn default_overlap_sample() -> usize {
    20
}

impl CrossSourceOverlapConfig {
    /// Resolve the configured key into a list of SQL key-expressions: the
    /// `keys` column list, or a single-element list holding `key_expr`.
    ///
    /// Enforces the mutual-exclusion invariant: exactly one of `keys` /
    /// `key_expr` must be set (both-set or neither-set is an error). Column
    /// names in `keys` are validated as SQL identifiers; `key_expr` is passed
    /// through, and `generate_cross_source_overlap_sql` refuses a statement
    /// terminator or an ambiguously-lexed construct in it.
    pub fn resolved_key_exprs(&self) -> Result<Vec<String>, String> {
        let has_keys = !self.keys.is_empty();
        let has_expr = self
            .key_expr
            .as_deref()
            .is_some_and(|e| !e.trim().is_empty());
        match (has_keys, has_expr) {
            (true, true) => Err(
                "cross_source_overlap: set exactly one of `keys` or `key_expr`, not both".into(),
            ),
            (false, false) => {
                Err("cross_source_overlap: one of `keys` or `key_expr` is required".into())
            }
            (true, false) => {
                for c in &self.keys {
                    rocky_sql::validation::validate_identifier(c)
                        .map_err(|e| format!("cross_source_overlap key column '{c}': {e}"))?;
                }
                Ok(self.keys.clone())
            }
            (false, true) => Ok(vec![self.key_expr.clone().unwrap()]),
        }
    }
}

/// Governance settings: auto-creation of catalogs/schemas, tags, isolation, and grants.
#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct GovernanceConfig {
    #[serde(default)]
    pub auto_create_catalogs: bool,
    #[serde(default)]
    pub auto_create_schemas: bool,
    /// Optional prefix prepended to auto-generated component tag keys
    /// (e.g., `"ge_"` turns `client` → `ge_client`). Does not affect
    /// keys in `[governance.tags]` — those are used verbatim.
    #[serde(default)]
    pub tag_prefix: Option<String>,
    /// Tags applied to every managed catalog and schema.
    #[serde(default)]
    pub tags: std::collections::BTreeMap<String, String>,
    /// Workspace isolation settings.
    #[serde(default)]
    pub isolation: Option<IsolationConfig>,
    /// Permissions granted on every managed catalog.
    #[serde(default)]
    pub grants: Vec<GrantConfig>,
    /// Permissions granted on every managed schema.
    #[serde(default)]
    pub schema_grants: Vec<GrantConfig>,
}

impl GovernanceConfig {
    /// Build the full tag map for a catalog, schema, or table.
    ///
    /// Component-derived keys are prefixed with `tag_prefix` (if set),
    /// then merged with the static `[governance.tags]` entries (used verbatim).
    pub fn build_tags(
        &self,
        components: &indexmap::IndexMap<String, serde_json::Value>,
    ) -> std::collections::BTreeMap<String, String> {
        let prefix = self.tag_prefix.as_deref().unwrap_or("");
        let mut tags: std::collections::BTreeMap<String, String> = components
            .iter()
            .filter_map(|(k, v)| v.as_str().map(|s| (format!("{prefix}{k}"), s.to_string())))
            .collect();
        tags.extend(self.tags.clone());
        tags
    }
}

/// Workspace binding access level.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum BindingType {
    #[default]
    ReadWrite,
    ReadOnly,
}

impl std::fmt::Display for BindingType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_api_str())
    }
}

impl BindingType {
    /// Returns the Databricks API string representation.
    pub fn as_api_str(&self) -> &'static str {
        match self {
            Self::ReadWrite => "BINDING_TYPE_READ_WRITE",
            Self::ReadOnly => "BINDING_TYPE_READ_ONLY",
        }
    }
}

/// A workspace binding with ID and access level.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct WorkspaceBindingConfig {
    pub id: u64,
    #[serde(default)]
    pub binding_type: BindingType,
}

/// Workspace isolation configuration (Databricks-specific).
///
/// ```toml
/// [governance.isolation]
/// enabled = true
///
/// [[governance.isolation.workspace_ids]]
/// id = 7474656540609532
/// binding_type = "READ_WRITE"
///
/// [[governance.isolation.workspace_ids]]
/// id = 7474647537929812
/// binding_type = "READ_ONLY"
/// ```
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct IsolationConfig {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default)]
    pub workspace_ids: Vec<WorkspaceBindingConfig>,
}

/// A permission grant to apply to catalogs or schemas.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct GrantConfig {
    pub principal: String,
    pub permissions: Vec<String>,
}

/// A single entry in the top-level `[role.*]` block, declaring a
/// hierarchical role with optional inheritance and a list of
/// permissions.
///
/// ```toml
/// [role.reader]
/// permissions = ["SELECT", "USE CATALOG", "USE SCHEMA"]
///
/// [role.analytics_engineer]
/// inherits = ["reader"]
/// permissions = ["MODIFY"]
///
/// [role.admin]
/// inherits = ["analytics_engineer"]
/// permissions = ["MANAGE"]
/// ```
///
/// Resolution happens at reconcile time via
/// [`crate::role_graph::flatten_role_graph`], which walks the
/// `inherits` DAG and unions permissions from the role and every
/// transitive ancestor. Cycles and unknown parents are caught as
/// structured [`crate::role_graph::RoleGraphError`] values.
///
/// Permission strings must match the canonical uppercase spellings of
/// [`rocky_ir::Permission`] (`"SELECT"`, `"USE CATALOG"`, ...).
#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct RoleConfig {
    /// Immediate parent role names. Rocky walks these transitively at
    /// reconcile time; cycles are rejected. Defaults to `[]` when
    /// omitted.
    #[serde(default)]
    pub inherits: Vec<String>,
    /// Permissions this role grants. Rocky unions these with every
    /// ancestor's permissions before passing the flattened set to the
    /// governance adapter. Defaults to `[]` (permissionless grouping
    /// roles are legal — they exist only for inheritance).
    #[serde(default)]
    pub permissions: Vec<String>,
}

/// One entry in the top-level `[mask]` block. A scalar value (`pii =
/// "hash"`) binds a classification tag to a default masking strategy; a
/// nested table (`[mask.prod] pii = "none"`) overrides strategies for a
/// specific environment.
///
/// Serde deserializes the outer `[mask]` map as `BTreeMap<String,
/// MaskEntry>`; scalars are tried first, then the nested table shape.
/// Unknown strategy spellings (e.g., `"mask"`) hard-fail at config load
/// time — Rocky never silently accepts something it can't emit SQL for.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(untagged)]
pub enum MaskEntry {
    /// Default masking strategy for a classification tag.
    Strategy(rocky_ir::MaskStrategy),
    /// Per-env override map: `[mask.<env>]` section with
    /// `<classification> = "<strategy>"` pairs.
    EnvOverride(std::collections::BTreeMap<String, rocky_ir::MaskStrategy>),
}

/// Advisory settings for column classification.
///
/// ```toml
/// [classifications]
/// allow_unmasked = ["internal"]
/// ```
///
/// Any classification tag listed in `allow_unmasked` suppresses the W004
/// "tag has no masking strategy" compiler warning. This is the escape
/// hatch for teams that want to tag columns for discovery/lineage without
/// requiring a matching `[mask]` strategy for every tag.
#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ClassificationsConfig {
    /// Classification tags that are allowed to appear in a model's
    /// `[classification]` block without a corresponding `[mask]` strategy.
    #[serde(default)]
    pub allow_unmasked: Vec<String>,
}

/// Per-run governance override, merged additively on top of rocky.toml defaults.
///
/// Passed via `--governance-override` CLI flag as JSON string or `@file.json`.
/// Used for per-client workspace bindings and grants from external sources.
///
/// # `workspace_ids` semantics
///
/// `workspace_ids` is `Option<Vec<_>>` rather than `Vec<_>` so the engine
/// can distinguish "key absent" from "empty list":
///
/// | Payload | Meaning |
/// |---|---|
/// | key absent (`None`) | Skip workspace-binding reconciliation for this run |
/// | `Some(vec![])` without `allow_empty_workspace_ids` | Error — refuses to revoke every binding |
/// | `Some(vec![])` with `allow_empty_workspace_ids = true` | Explicit full revoke |
/// | `Some(non-empty)` | Reconcile bindings to exactly this set |
///
/// The empty-list guard protects callers from a footgun where a
/// misconfigured permission store or off-by-one serializer silently
/// strips every workspace binding from the target catalog.
#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
pub struct GovernanceOverride {
    /// Desired workspace-binding set for this run.
    ///
    /// See the struct-level docs for the `None` vs `Some(empty)` vs
    /// `Some(non-empty)` behaviour. The `rocky run` reconciler rejects
    /// `Some(empty)` unless [`Self::allow_empty_workspace_ids`] is
    /// `true`.
    #[serde(default)]
    pub workspace_ids: Option<Vec<WorkspaceBindingConfig>>,
    /// Opt-in consent for a full workspace-binding revoke.
    ///
    /// Defaults to `false`. Set to `true` when `workspace_ids` is
    /// intentionally `[]` — e.g. decommissioning a catalog. Kept on the
    /// override (not as a CLI flag) so the intent is auditable per-run
    /// via the `RunRecord` audit trail.
    #[serde(default)]
    pub allow_empty_workspace_ids: bool,
    #[serde(default)]
    pub grants: Vec<GrantConfig>,
    #[serde(default)]
    pub schema_grants: Vec<GrantConfig>,
}

/// Reasons why a [`GovernanceOverride`] fails the pre-run safety check.
///
/// Currently only fires for the empty-`workspace_ids` footgun; new
/// variants are expected when FR-009's sibling checks ship (e.g. an
/// empty `grants` list on a catalog that has existing grants).
#[derive(Debug, thiserror::Error)]
pub enum GovernanceOverrideError {
    /// `workspace_ids = []` without `allow_empty_workspace_ids = true`.
    ///
    /// `catalogs` is the list of target catalogs the current run would
    /// have reconciled; surfaced in the error message so operators
    /// know which catalog the (accidental) full revoke would have hit.
    #[error(
        "governance_override.workspace_ids is empty — rocky run would revoke every workspace \
         binding on {catalogs}. Set `allow_empty_workspace_ids = true` in the override to \
         intentionally revoke all bindings, or omit the `workspace_ids` key entirely to skip \
         binding reconciliation for this run."
    )]
    EmptyWorkspaceIds {
        /// Comma-separated target catalogs, surfaced for operator
        /// diagnostics. Empty string when the caller can't enumerate
        /// catalogs up front (validators that run before config
        /// resolution).
        catalogs: String,
    },
}

impl GovernanceOverride {
    /// Fail fast when the override encodes a silent full-revoke.
    ///
    /// Called from `rocky run` before the reconciler fires. Returns
    /// `Ok(())` for every safe shape (including `workspace_ids` absent
    /// and `workspace_ids` non-empty); only `Some(vec![])` without the
    /// opt-in flag errors out.
    ///
    /// # Errors
    ///
    /// Returns [`GovernanceOverrideError::EmptyWorkspaceIds`] when
    /// `workspace_ids = Some(empty)` and
    /// `allow_empty_workspace_ids = false`.
    pub fn validate_workspace_ids(&self, catalogs: &str) -> Result<(), GovernanceOverrideError> {
        let Some(ws_ids) = self.workspace_ids.as_ref() else {
            return Ok(());
        };
        if ws_ids.is_empty() && !self.allow_empty_workspace_ids {
            return Err(GovernanceOverrideError::EmptyWorkspaceIds {
                catalogs: catalogs.to_string(),
            });
        }
        Ok(())
    }
}

/// Message returned when a config still declares the removed
/// `[schema_evolution]` section.
///
/// Says what was removed, why it never did anything, and what to do about
/// it. Kept as a constant so the parse test asserts the exact text a user
/// sees.
pub const SCHEMA_EVOLUTION_REMOVED: &str = "the `[schema_evolution]` section was removed because nothing ever read it: \
     drift detection never reported a column that disappeared from the source, so Rocky never dropped one and \
     `grace_period_days` never took effect. Delete the `[schema_evolution]` section from this config; \
     removing it changes no behaviour. A source-side column removal alone never schedules a DROP COLUMN, \
     and there is no opt-in for that; a full refresh or a drift-driven table recreation can still discard \
     a target-only column. See https://github.com/rocky-data/rocky/issues/1616.";

/// The removed `[schema_evolution]` section.
///
/// This type exists only to refuse the section loudly. Its
/// [`Deserialize`] impl always fails with [`SCHEMA_EVOLUTION_REMOVED`], so
/// [`RockyConfig::schema_evolution`] is `None` on every config that loads.
/// It is hidden from the generated JSON schema (`#[schemars(skip)]` on the
/// field), so no binding advertises a key that can only error.
///
/// Silently ignoring the section is what produced issue #1435 in the first
/// place; refusing it is one edit for the user to fix and it names the
/// edit.
#[derive(Debug, Clone, Serialize)]
pub struct RemovedSchemaEvolution(());

impl<'de> Deserialize<'de> for RemovedSchemaEvolution {
    fn deserialize<D: serde::Deserializer<'de>>(_deserializer: D) -> Result<Self, D::Error> {
        Err(serde::de::Error::custom(SCHEMA_EVOLUTION_REMOVED))
    }
}

/// Cost estimation configuration.
///
/// Controls pricing assumptions used by [`crate::optimize::recommend_strategy`]
/// when analyzing materialization costs and generating recommendations.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct CostSection {
    /// Price of one GB of storage for one month, in USD per GB-month. Unset
    /// by default. When unset, estimates such as `rocky optimize` use
    /// $0.023; the monthly product view (`rocky cost --month`) uses only a
    /// price set here.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub storage_cost_per_gb_month: Option<f64>,
    /// Price of one DBU-hour, in USD. Unset by default. When unset, run cost
    /// estimates and `rocky optimize` use $0.40. The monthly product view
    /// does not read it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub compute_cost_per_dbu: Option<f64>,
    /// Warehouse size for cost estimation (e.g., "Small", "Medium", "Large").
    #[serde(default = "default_warehouse_size")]
    pub warehouse_size: String,
    /// Minimum runs before making cost recommendations.
    #[serde(default = "default_min_history_runs")]
    pub min_history_runs: usize,
    /// Price of one machine-hour of compute, in USD per hour. For engines
    /// that bill by machine time instead of DBUs. Unset by default. The
    /// monthly product view (`rocky cost --month`) prices model time with it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub compute_cost_per_machine_hour: Option<f64>,
    /// Price of moving one GB (2^30 bytes) of data across regions, in USD
    /// per GB. Unset by default. The monthly product view
    /// (`rocky cost --month`) prices reported egress with it. No adapter
    /// reports egress yet, so it prices nothing today.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cross_region_transfer_cost_per_gb: Option<f64>,
    /// Price of one million AI tokens, in USD per 1,000,000 tokens. One
    /// blended price: input and output tokens are priced alike. Unset by
    /// default. The monthly product view (`rocky cost --month`) prices the
    /// AI calls this state store recorded with it; a month with recorded
    /// calls and no price here has no money total. `0` is a valid explicit
    /// price.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ai_cost_per_million_tokens: Option<f64>,
}

/// The storage price an estimate uses when `[cost]` sets none.
pub const DEFAULT_STORAGE_COST_PER_GB_MONTH: f64 = 0.023;
/// The DBU-hour price an estimate uses when `[cost]` sets none.
pub const DEFAULT_COMPUTE_COST_PER_DBU: f64 = 0.40;

impl CostSection {
    /// The storage price for an estimate: the user's
    /// `storage_cost_per_gb_month`, or [`DEFAULT_STORAGE_COST_PER_GB_MONTH`]
    /// when it is unset. Never use it where a figure must come from a price
    /// the user set.
    #[must_use]
    pub fn storage_cost_per_gb_month_or_default(&self) -> f64 {
        self.storage_cost_per_gb_month
            .unwrap_or(DEFAULT_STORAGE_COST_PER_GB_MONTH)
    }

    /// The DBU-hour price for an estimate: the user's `compute_cost_per_dbu`,
    /// or [`DEFAULT_COMPUTE_COST_PER_DBU`] when it is unset. Never use it
    /// where a figure must come from a price the user set.
    #[must_use]
    pub fn compute_cost_per_dbu_or_default(&self) -> f64 {
        self.compute_cost_per_dbu
            .unwrap_or(DEFAULT_COMPUTE_COST_PER_DBU)
    }
}

fn default_warehouse_size() -> String {
    "Medium".to_string()
}
fn default_min_history_runs() -> usize {
    5
}

impl Default for CostSection {
    fn default() -> Self {
        CostSection {
            storage_cost_per_gb_month: None,
            compute_cost_per_dbu: None,
            warehouse_size: default_warehouse_size(),
            min_history_runs: default_min_history_runs(),
            compute_cost_per_machine_hour: None,
            cross_region_transfer_cost_per_gb: None,
            ai_cost_per_million_tokens: None,
        }
    }
}

/// What to do when a [`BudgetConfig`] limit is exceeded by an actual run.
///
/// `Warn` always fires the `budget_breach` event; `Error` additionally
/// causes `rocky run` to exit with a non-zero status so orchestrators
/// can gate downstream work on the breach.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema, Default)]
#[serde(rename_all = "snake_case")]
pub enum BudgetBreachAction {
    #[default]
    Warn,
    Error,
}

/// Declarative run-level budget for cost, duration, and data volume.
/// All limits are optional; when unset the dimension is not enforced.
///
/// A breach is detected at end of run by comparing [`BudgetConfig`]
/// against the observed [`crate::cost::compute_observed_cost_usd`]
/// total, the run wall clock, and the aggregate `bytes_scanned` summed
/// across every materialization. Limits are independent and composed
/// with all-OR — any single dimension breach trips the
/// `budget_breach` event. Per-model budgets are deferred to a later
/// wave; the first iteration enforces run-level totals only.
#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct BudgetConfig {
    /// Maximum allowed run cost in USD. When set and exceeded, emits
    /// `budget_breach` on the event bus; when paired with
    /// `on_breach = "error"`, also fails the run.
    #[serde(default)]
    pub max_usd: Option<f64>,

    /// Maximum allowed run wall-clock duration in milliseconds.
    #[serde(default)]
    pub max_duration_ms: Option<u64>,

    /// Maximum allowed total bytes scanned across every materialization
    /// in the run. Useful for CI gates that want to fail when a
    /// regression bloats scan volume even if the dollar cost stays
    /// within `max_usd` (e.g. a BigQuery query that suddenly stops
    /// pruning partitions).
    ///
    /// Aggregated from per-model `bytes_scanned` figures the adapter
    /// reports — today that's BigQuery's `totalBytesBilled`; Databricks
    /// / Snowflake / DuckDB still inherit `None`, in which case the
    /// dimension is skipped rather than treated as zero (matching
    /// `max_usd`).
    #[serde(default)]
    pub max_bytes_scanned: Option<u64>,

    /// What to do when a limit is breached. Defaults to `warn` — fire the
    /// event, keep the run successful. Set to `error` to fail the run.
    #[serde(default)]
    pub on_breach: BudgetBreachAction,
}

impl BudgetConfig {
    /// True when no limit is configured — skip budget checking entirely.
    #[must_use]
    pub fn is_unset(&self) -> bool {
        self.max_usd.is_none() && self.max_duration_ms.is_none() && self.max_bytes_scanned.is_none()
    }

    /// Compare observed totals against each configured limit.
    ///
    /// Returns one [`BudgetBreach`] per breached dimension; an empty
    /// vector when within budget or when no limits are configured.
    /// `observed_cost_usd` is `None` when the adapters didn't produce
    /// enough data to compute a cost (e.g. BigQuery with no bytes
    /// reported); in that case the cost dimension is skipped rather
    /// than treated as zero. `observed_bytes_scanned` follows the same
    /// rule — `None` when no materialization reported a byte count.
    #[must_use]
    pub fn check_breaches(
        &self,
        observed_cost_usd: Option<f64>,
        observed_duration_ms: u64,
        observed_bytes_scanned: Option<u64>,
    ) -> Vec<BudgetBreach> {
        let mut breaches = Vec::new();

        if let (Some(limit), Some(actual)) = (self.max_usd, observed_cost_usd)
            && actual > limit
        {
            breaches.push(BudgetBreach {
                limit_type: BudgetLimitType::MaxUsd,
                limit,
                actual,
            });
        }

        if let Some(limit) = self.max_duration_ms
            && observed_duration_ms > limit
        {
            breaches.push(BudgetBreach {
                limit_type: BudgetLimitType::MaxDurationMs,
                limit: limit as f64,
                actual: observed_duration_ms as f64,
            });
        }

        if let (Some(limit), Some(actual)) = (self.max_bytes_scanned, observed_bytes_scanned)
            && actual > limit
        {
            breaches.push(BudgetBreach {
                limit_type: BudgetLimitType::MaxBytesScanned,
                limit: limit as f64,
                actual: actual as f64,
            });
        }

        breaches
    }
}

/// Which budget limit was breached. Surfaced on [`BudgetBreach`] so
/// subscribers can filter on a stable tag rather than string-match.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum BudgetLimitType {
    MaxUsd,
    MaxDurationMs,
    MaxBytesScanned,
}

impl BudgetLimitType {
    /// String tag used in `budget_breach` [`crate::hooks`] / event
    /// payload `limit_type` fields.
    #[must_use]
    pub fn as_str(&self) -> &'static str {
        match self {
            BudgetLimitType::MaxUsd => "max_usd",
            BudgetLimitType::MaxDurationMs => "max_duration_ms",
            BudgetLimitType::MaxBytesScanned => "max_bytes_scanned",
        }
    }
}

/// One breached budget dimension from [`BudgetConfig::check_breaches`].
///
/// `limit` and `actual` are stored as `f64` so a single struct carries
/// both the USD dimension (naturally `f64`) and the duration dimension
/// (originally `u64` milliseconds, widened without loss up to 2^53).
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct BudgetBreach {
    pub limit_type: BudgetLimitType,
    pub limit: f64,
    pub actual: f64,
}

/// What to do when a [`ProductBudgetConfig`] limit is crossed. Only `warn`
/// exists: the breach is reported and the `on_budget_breach` hook fires, and
/// the run's exit code does not change.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema, Default)]
#[serde(rename_all = "snake_case")]
pub enum ProductBudgetBreachAction {
    #[default]
    Warn,
}

/// One `[product_budget.<name>]` table: a month-to-date budget for one data
/// product, checked at the end of every production `rocky run`.
///
/// Each limit tests what the product is charged this month (`kept` plus
/// `allocated_upstream` in `rocky cost --month --by product`), in the month
/// of the project's `[schedule].timezone`. A limit left unset is not checked.
///
/// ```toml
/// [product_budget.orders]
/// max_compute_hours = 40
/// max_storage_gb_month = 200
/// max_usd = 120.0
/// on_breach = "warn"
/// ```
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ProductBudgetConfig {
    /// Most model time the product may be charged this month, in hours.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_compute_hours: Option<f64>,

    /// Most stored data the product may be charged this month, in GB-months
    /// (1 GB = 2^30 bytes). Each storage basis is checked on its own.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_storage_gb_month: Option<f64>,

    /// Most USD the product may be charged this month. Needs the matching
    /// `[cost]` prices (`compute_cost_per_machine_hour`,
    /// `storage_cost_per_gb_month`); without them it is not evaluated.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_usd: Option<f64>,

    /// What a breach does. Only `warn`.
    #[serde(default)]
    pub on_breach: ProductBudgetBreachAction,
}

impl ProductBudgetConfig {
    /// True when no limit is set: nothing is checked.
    #[must_use]
    pub fn is_unset(&self) -> bool {
        self.max_compute_hours.is_none()
            && self.max_storage_gb_month.is_none()
            && self.max_usd.is_none()
    }
}

/// Per-model `[budget]` overrides declared in a model sidecar.
///
/// Same field set as [`BudgetConfig`], but every field — including
/// `on_breach` — is `Option`. Absence vs. explicit value matters so a
/// partial sidecar block (e.g. only `max_usd`) inherits the missing
/// fields from the project-level `[budget]`. Resolved against the
/// project-level config via [`ModelBudgetConfig::resolve`] before any
/// breach check runs.
///
/// Precedence is "per-model is the local authority": when a field is
/// explicitly set on the sidecar it wins, even when the project-level
/// has its own value. A per-model `on_breach = "warn"` overrides a
/// project-level `on_breach = "error"` for that one model.
#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ModelBudgetConfig {
    /// Maximum allowed branch cost in USD for this single model. Inherits
    /// the project-level value when unset.
    #[serde(default)]
    pub max_usd: Option<f64>,

    /// Maximum allowed branch wall-clock duration in milliseconds for this
    /// single model. Inherits the project-level value when unset.
    #[serde(default)]
    pub max_duration_ms: Option<u64>,

    /// Maximum allowed branch bytes scanned for this single model.
    /// Inherits the project-level value when unset. Today this dimension
    /// only fires for BigQuery (the only adapter that populates
    /// `bytes_scanned`); other adapters skip it rather than treat it as
    /// zero. Mirrors [`BudgetConfig::max_bytes_scanned`] semantics.
    #[serde(default)]
    pub max_bytes_scanned: Option<u64>,

    /// Action to take when a per-model limit is breached. When unset,
    /// inherits the project-level [`BudgetConfig::on_breach`]. When set
    /// explicitly it takes precedence over the project-level value for
    /// this one model — a sidecar `on_breach = "warn"` keeps a local
    /// breach advisory even when the project enforces with
    /// `on_breach = "error"`.
    #[serde(default)]
    pub on_breach: Option<BudgetBreachAction>,
}

impl ModelBudgetConfig {
    /// True when no field is set — caller should fall back to the
    /// project-level config rather than building a degenerate
    /// [`BudgetConfig`].
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.max_usd.is_none()
            && self.max_duration_ms.is_none()
            && self.max_bytes_scanned.is_none()
            && self.on_breach.is_none()
    }

    /// Compose this per-model override against a project-level
    /// [`BudgetConfig`] into a fully-resolved [`BudgetConfig`].
    ///
    /// Field-level inheritance: each field on the returned config is
    /// the per-model value when explicitly set, otherwise the
    /// project-level value. The result feeds directly into
    /// [`BudgetConfig::check_breaches`].
    #[must_use]
    pub fn resolve(&self, project: &BudgetConfig) -> BudgetConfig {
        BudgetConfig {
            max_usd: self.max_usd.or(project.max_usd),
            max_duration_ms: self.max_duration_ms.or(project.max_duration_ms),
            max_bytes_scanned: self.max_bytes_scanned.or(project.max_bytes_scanned),
            on_breach: self.on_breach.unwrap_or(project.on_breach),
        }
    }
}

/// Valkey/Redis cache configuration for distributed caching.
///
/// Note: this type has existed since the early cache experiments and is
/// currently not wired into [`RockyConfig`] — see `CHANGELOG.md` for the
/// history. Kept `pub` because downstream tooling may still reference it,
/// but the top-level `[cache]` config surface is now [`CacheConfig`]
/// (schemas section).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ValkeyCacheConfig {
    /// Valkey/Redis URL. May embed a password, so it prints without its
    /// password, query and fragment (#2339).
    pub valkey_url: CredentialUrl,
}

/// Top-level `[cache]` configuration.
///
/// Holds every cache surface that lives at the project level (i.e. has a
/// `rocky.toml` knob). Today that's only the schema cache, but the shape
/// is deliberately extensible: if a future `[cache.query]` or
/// `[cache.plan]` surfaces, it lands as a new field on this struct with a
/// `#[serde(default)]` attribute and its own `*Config` type — no breaking
/// change to existing `rocky.toml` files.
#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub struct CacheConfig {
    /// Schema cache. Stores `DESCRIBE TABLE` results in `state.redb` so
    /// leaf models typecheck against real warehouse types without a live
    /// round-trip on every compile.
    pub schemas: SchemaCacheConfig,
}

/// `[cache.schemas]` — schema cache configuration.
///
/// Controls the DESCRIBE-result cache. Defaults are chosen so the
/// feature is useful out of the box: the cache is on, entries live for
/// 24 hours, and nothing replicates off-machine until the user opts in.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub struct SchemaCacheConfig {
    /// Enable schema cache reads + writes. Defaults to `true`. Set to
    /// `false` for strict CI where every typecheck should resolve against
    /// the current warehouse and never fall back to a cached entry.
    pub enabled: bool,
    /// TTL for cache entries in seconds. Defaults to 86400 (24 hours).
    /// Lower it for high-DDL-churn teams; raise it for projects whose
    /// sources change on a weekly or slower cadence.
    pub ttl_seconds: u64,
    /// Replicate the schema cache via `state_sync` to the remote backend.
    /// Defaults to `false`: a dev on a fresh clone should not inherit
    /// another machine's stale type stamps. Opt in to `true` for teams
    /// that want cross-machine cache warm-up via a shared state backend.
    pub replicate: bool,
    /// Treat every source schema the compiler knows as authoritative for
    /// missing-column checks. Defaults to `false`.
    ///
    /// A direct reference to a column a known source schema lacks is a
    /// `W041` warning when that schema came from a seed file
    /// (`rocky compile --with-seed`) or from a cache entry older than
    /// `trusted_max_age_seconds`: a stale schema must not fail a
    /// valid build. Set this to `true` to escalate those warnings to the
    /// `E041` error, matching a strict "refuse what you cannot prove"
    /// posture. It also escalates `W045` (a read of a table missing from a
    /// known schema's seed or cache table list) to the `E045` error.
    /// `rocky compile --strict-sources` sets it for one invocation.
    pub strict_sources: bool,
    /// Age, in seconds, under which a cached source schema is trusted as
    /// current. Defaults to unset: no cache entry is trusted, so a missing
    /// source column found against the cache is a `W041` warning.
    ///
    /// When set, a missing source column found against a cache entry
    /// younger than this is the `E041` error instead. Only entries that
    /// survive `ttl_seconds` are read at all, so a value above the
    /// TTL trusts every cached entry.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trusted_max_age_seconds: Option<u64>,
}

/// `[contracts]` — project-level contract settings.
///
/// ```toml
/// [contracts]
/// strict = true
/// ```
#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub struct ContractsConfig {
    /// Refuse a contract column whose declared type Rocky cannot check.
    /// Defaults to `false`.
    ///
    /// A contract that declares a column `type` is checked against the type
    /// the compiler infers. When the compiler cannot infer the column's type
    /// (a source with no known schema, an expression whose result type
    /// depends on the warehouse), the declared type goes unchecked and the
    /// compile reports the `I003` info note. With `strict = true` that is the
    /// `E059` error instead. `rocky compile --strict-contracts` sets it for
    /// one invocation, as does `rocky ci --strict-contracts`; `rocky run` and
    /// `rocky test` read this key.
    pub strict: bool,
}

impl Default for SchemaCacheConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            ttl_seconds: 86_400,
            replicate: false,
            strict_sources: false,
            trusted_max_age_seconds: None,
        }
    }
}

impl SchemaCacheConfig {
    /// Convenience: TTL as a `chrono::Duration` for the read path.
    pub fn ttl(&self) -> chrono::Duration {
        chrono::Duration::seconds(self.ttl_seconds as i64)
    }

    /// Convenience: [`Self::trusted_max_age_seconds`] as a
    /// `chrono::Duration`, saturating at `i64::MAX` seconds.
    pub fn trusted_max_age(&self) -> Option<chrono::Duration> {
        self.trusted_max_age_seconds
            .map(|secs| chrono::Duration::seconds(i64::try_from(secs).unwrap_or(i64::MAX)))
    }

    /// Apply an optional `--cache-ttl <seconds>` CLI override.
    ///
    /// Precedence: CLI flag > env var (future) > `[cache.schemas]
    /// ttl_seconds` > default (86400s).
    ///
    /// `override_seconds = Some(0)` is deliberately meaningful: every
    /// cached entry reports as expired on read, so the typecheck path
    /// degrades to an empty map. To fully disable the cache set
    /// `[cache.schemas] enabled = false` — `--cache-ttl 0` is the
    /// "everything is stale" knob, not the "off" knob.
    pub fn with_ttl_override(self, override_seconds: Option<u64>) -> Self {
        match override_seconds {
            Some(secs) => Self {
                ttl_seconds: secs,
                ..self
            },
            None => self,
        }
    }
}

/// Matches `${VAR}` and `${VAR:-default}` env-var substitution placeholders.
static ENV_VAR_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"\$\{([^}]+)\}").expect("valid regex"));

/// Record of a single environment variable substitution performed during
/// config loading. Returned by [`substitute_env_vars_with_report`] so
/// post-substitution diagnostics (§P2.9) can cite the env var that supplied
/// a bogus value instead of leaving the operator to guess.
#[derive(Debug, Clone)]
pub struct EnvVarSubstitution {
    /// Name of the env var as it appeared in `${NAME}` / `${NAME:-default}`.
    pub name: String,
    /// Value that was actually substituted (either `$NAME` or its default).
    /// Prints only as `${NAME}`, so a `{:?}` of a report cannot leak it
    /// (#1919). Use [`crate::env_string::EnvString::expose`] for the bytes.
    pub value: crate::env_string::EnvString,
}

/// Substitutes `${VAR_NAME}` and `${VAR_NAME:-default}` patterns with environment variable values.
///
/// - `${VAR}` — required, errors if not set
/// - `${VAR:-fallback}` — uses `fallback` if VAR is not set or empty
pub fn substitute_env_vars(input: &str) -> Result<String, ConfigError> {
    substitute_env_vars_with_report(input).map(|(text, _)| text)
}

/// Like [`substitute_env_vars`], but also returns a report of every
/// substitution performed. Used by the config loader to attach env-var
/// origin context to post-substitution parse errors (§P2.9).
pub fn substitute_env_vars_with_report(
    input: &str,
) -> Result<(String, Vec<EnvVarSubstitution>), ConfigError> {
    let expanded = substitute_env_vars_inner(input);
    // The FIRST missing variable, with its span — the historical error, byte
    // for byte. `missing` is ordered by position, so `first()` is that one.
    if let Some((name, span)) = expanded.missing.first() {
        return Err(ConfigError::MissingEnvVar {
            name: name.clone(),
            span: Some(span.clone()),
        });
    }
    Ok((expanded.text, expanded.substitutions))
}

/// The result of expanding `${VAR}` references, with no policy attached.
struct EnvExpansion {
    /// The expanded text. An unset `${VAR}` is left in it verbatim.
    text: String,
    /// Every substitution actually performed, for error context.
    substitutions: Vec<EnvVarSubstitution>,
    /// Every variable that was referenced and not set, in the order they
    /// appear, each with the byte span of its `${...}`.
    missing: Vec<(String, std::ops::Range<usize>)>,
}

/// Register an environment value, and every form TOML escape processing can
/// turn it into.
///
/// The value is pasted into the config text before the TOML is parsed. Inside
/// a basic string (`"..."` or `"""..."""`) the parser then processes escapes,
/// so a value holding `\u0041` or `\t` is stored in the parsed field as `A`
/// or a tab. That stored form is what an output struct copies, and it is not
/// the registered bytes, so it would print as itself (#1919).
///
/// So each unescaped form that differs from the raw value is registered too,
/// under the same name. A value that is not a valid basic-string body (for
/// example one holding a bare `"`) yields no extra form here; the raw form
/// is still registered. Escapes that span the boundary between the value and
/// the text around it are not modelled.
fn register_env_value(name: &str, value: &str) {
    crate::secret_registry::register_substitution(name, value);
    if !value.contains('\\') {
        return;
    }
    for wrapped in [
        format!("v = \"{value}\""),
        format!("v = \"\"\"{value}\"\"\""),
    ] {
        let Ok(table) = toml::from_str::<toml::Table>(&wrapped) else {
            continue;
        };
        if let Some(toml::Value::String(unescaped)) = table.get("v")
            && unescaped != value
        {
            crate::secret_registry::register_substitution(name, unescaped);
        }
    }
}

/// Register every `${VAR}` value `rocky.toml` at `path` references, without
/// parsing or validating it.
///
/// A command that reads only the state store never loads the config, so its
/// registry is empty and it cannot render a stored value as `${NAME}`. Calling
/// this first gives it the same registry a config-loading command has
/// (#1919). It never fails: an unreadable file or an unset variable registers
/// nothing more.
pub fn prime_secret_registry(path: &Path) {
    if let Ok(text) = std::fs::read_to_string(path) {
        let _ = substitute_env_vars_inner(&text);
    }
}

/// The expansion itself, with no policy attached.
///
/// An unset `${VAR}` is left in the text verbatim either way. Whether that is
/// an error is the caller's decision — [`substitute_env_vars_with_report`]
/// refuses on the first one, the credential-tolerant loader decides per field.
/// Both read the same expansion, so the two can never disagree about what a
/// config says.
fn substitute_env_vars_inner(input: &str) -> EnvExpansion {
    let re = &*ENV_VAR_RE;
    let mut result = String::with_capacity(input.len());
    let mut last_end = 0;
    // Every missing env var and its byte span. The refusing caller reports the
    // first; the tolerant caller needs them all, to tell an unresolved
    // placeholder apart from a string that merely looks like one.
    let mut missing: Vec<(String, std::ops::Range<usize>)> = Vec::new();
    let mut substitutions: Vec<EnvVarSubstitution> = Vec::new();

    for cap in re.captures_iter(input) {
        let full_match = cap.get(0).expect("capture group 0 always exists");
        let match_start = full_match.start();
        let match_end = full_match.end();

        // Check if this match is inside a TOML comment line — find the line
        // containing this match and skip if it starts with '#'.
        let line_start = input[..match_start].rfind('\n').map_or(0, |p| p + 1);
        if input[line_start..].trim_start().starts_with('#') {
            // Inside a comment — copy verbatim and skip substitution.
            result.push_str(&input[last_end..match_end]);
            last_end = match_end;
            continue;
        }

        // Copy everything between the last match and this one.
        result.push_str(&input[last_end..match_start]);

        let expr = &cap[1];
        if let Some(sep_pos) = expr.find(":-") {
            let var_name = &expr[..sep_pos];
            let default_value = &expr[sep_pos + 2..];
            let from_env = std::env::var(var_name).ok().filter(|v| !v.is_empty());
            // Registered only when it came from the ENVIRONMENT. The literal
            // in `${VAR:-default}` is written in the config in cleartext, so
            // anyone who can read the file can already read it; redacting it
            // would mangle diagnostics for no secrecy gain (#1897).
            if let Some(value) = &from_env {
                register_env_value(var_name, value);
            }
            let value = from_env.unwrap_or_else(|| default_value.to_string());
            result.push_str(&value);
            substitutions.push(EnvVarSubstitution {
                name: var_name.to_string(),
                value: crate::env_string::EnvString::substituted(var_name, value),
            });
        } else {
            match std::env::var(expr) {
                Ok(value) => {
                    register_env_value(expr, &value);
                    result.push_str(&value);
                    substitutions.push(EnvVarSubstitution {
                        name: expr.to_string(),
                        value: crate::env_string::EnvString::substituted(expr, value),
                    });
                }
                Err(_) => {
                    missing.push((expr.to_string(), match_start..match_end));
                    // Keep the placeholder verbatim so the rest of the string
                    // stays intact for context.
                    result.push_str(&input[match_start..match_end]);
                }
            }
        }
        last_end = match_end;
    }

    // Copy the tail of the input after the last match. Unconditional: the
    // refusing wrapper discards this text, but the tolerant caller parses it,
    // and a truncated config would fail for the wrong reason.
    result.push_str(&input[last_end..]);
    EnvExpansion {
        text: result,
        substitutions,
        missing,
    }
}

/// Formats the env-var context into a one-line human-readable hint appended
/// to post-substitution parse errors. Values are truncated to avoid dumping
/// secrets / multi-KB strings into a log line; the operator just needs enough
/// context to find the misbehaving env var.
///
/// `unresolved` matters only under
/// [`CredentialPolicy::TolerateAdapterCredentials`], and it is the whole
/// reason that policy does not degrade diagnostics. Under
/// [`CredentialPolicy::Require`] an unset `${PORT}` is a `MissingEnvVar`
/// naming `PORT`. Under the tolerant policy the text `${PORT}` survives into
/// the TOML,
/// and a BARE `port = ${PORT}` then fails to parse — for a reason the parse
/// error itself cannot express. Listing the unresolved names here keeps that
/// error pointing at `PORT` instead of at a stray `$`.
/// Replace every substituted env-var VALUE in `text` with `${NAME}`, the
/// placeholder the operator actually wrote.
///
/// Substitution happens before the TOML is parsed, so a parse error renders
/// the offending line with the resolved value already in it. `toml` gives no
/// way to ask which byte ranges came from a substitution, and
/// [`EnvVarSubstitution`] records only name and value, so this searches for
/// each value and puts the placeholder back.
///
/// Longest value first, so a value that contains another value cannot leave a
/// fragment of the longer one behind. Empty values are skipped: they match
/// everywhere and would replace nothing useful.
///
/// This is a belt-and-braces pass over a rendering, not a parser. It is here
/// because the alternative is a live credential in an HTTP error body, and a
/// redaction that occasionally over-redacts a coincidentally identical string
/// is the safe direction to be wrong in.
pub fn redact_substituted_values(text: &str, substitutions: &[EnvVarSubstitution]) -> String {
    let mut ordered: Vec<&EnvVarSubstitution> = substitutions
        .iter()
        .filter(|sub| !sub.value.is_empty())
        .collect();
    ordered.sort_by_key(|sub| std::cmp::Reverse(sub.value.expose().len()));

    let mut out = text.to_string();
    for sub in ordered {
        out = out.replace(sub.value.expose(), &format!("${{{}}}", sub.name));
    }
    out
}

fn format_env_var_hint(substitutions: &[EnvVarSubstitution], unresolved: &[String]) -> String {
    if substitutions.is_empty() && unresolved.is_empty() {
        return String::new();
    }
    // De-dup by name, keeping first occurrence.
    let mut seen = std::collections::HashSet::new();
    // Only names that are environment variable names: a `${...}` placeholder
    // can hold any text, and the names are joined with `, `, so a name that
    // holds `, ` would read as two (`redacted_env_var_hint` splits on it).
    let is_name = |name: &str| crate::config_error_text::is_env_var_name(name);
    let parts: Vec<String> = substitutions
        .iter()
        .filter(|sub| is_name(&sub.name))
        .filter(|sub| seen.insert(&sub.name))
        .map(|sub| sub.name.clone())
        .collect();
    let mut hint = String::new();
    if !parts.is_empty() {
        hint.push_str(&format!(
            "\n  hint: config had these env var substitutions — check one is the culprit: {}",
            parts.join(", ")
        ));
    }
    if !unresolved.is_empty() {
        let mut seen_unresolved = std::collections::HashSet::new();
        let names: Vec<&str> = unresolved
            .iter()
            .filter(|name| is_name(name))
            .filter(|name| seen_unresolved.insert(*name))
            .map(String::as_str)
            .collect();
        if !names.is_empty() {
            hint.push_str(&format!(
                "\n  hint: these env vars are not set, so their ${{...}} placeholders were left \
             in the config text: {}",
                names.join(", ")
            ));
        }
    }
    hint
}

// ===========================================================================
// Config v2: Named adapters + named pipelines
// ===========================================================================

/// A single imported producer-project snapshot.
///
/// Declared as `[imports.<name>]` in `rocky.toml`. A producer project
/// publishes a serialized snapshot of its compiled project (via
/// `rocky publish-ir`); a consumer project vendors that snapshot file and
/// references it here so `rocky compile` can verify that the columns the
/// consumer reads still exist in the producer's output.
///
/// ```toml
/// [imports.orders]
/// path = "vendor/orders"        # directory holding the vendored snapshots
/// snapshot = "current.json"     # the producer's current published snapshot
/// baseline = "baseline.json"    # optional prior snapshot used for diffing
/// pin = "*"                     # optional recipe-hash pin ("*" = trust any)
/// ```
///
/// `pin` and `baseline` answer different questions and are complementary, not
/// redundant. `pin` is a whole-project drift tripwire: a concrete recipe hash
/// that, when set, makes `rocky compile` fail (E033) if the vendored snapshot
/// differs at all. `baseline` is the column-level "before" image: the only
/// input that lets the breaking-change diff emit the column codes
/// (E030/E031/E032/W030/W031) for changes the consumer actually reads. Leave
/// `pin` at `"*"` (or unset) to fail only on changes that touch your reads;
/// set a concrete pin to fail on any drift. Run `rocky imports update` after
/// reviewing a producer change to advance `baseline` to the current snapshot
/// (the explicit accept) — nothing advances it automatically.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ImportEntry {
    /// Directory (relative to `rocky.toml`) holding the vendored snapshot
    /// files.
    pub path: String,

    /// Filename of the producer's current published snapshot, relative to
    /// `path`.
    pub snapshot: String,

    /// Optional filename of a prior/pinned snapshot used as the diff
    /// baseline, relative to `path`. When set, `rocky compile` diffs
    /// `baseline` against `snapshot` to detect columns the producer
    /// dropped.
    #[serde(default)]
    pub baseline: Option<String>,

    /// Optional recipe-hash pin (hex). When set to a concrete hash, the
    /// snapshot's recipe hash must match or compilation fails. `"*"` (or
    /// absent) trusts whatever snapshot is vendored.
    #[serde(default)]
    pub pin: Option<String>,
}

/// Top-level Rocky configuration (v2 format).
///
/// Uses named adapters and named pipelines:
/// ```toml
/// [adapter.databricks_prod]
/// type = "databricks"
/// ...
///
/// [pipeline.raw_replication]
/// type = "replication"
/// ...
/// ```
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct RockyConfig {
    /// Global state persistence configuration.
    #[serde(default)]
    pub state: StateConfig,

    /// Named adapter configurations (keyed by adapter name).
    #[serde(default, rename = "adapter", alias = "adapters")]
    #[schemars(with = "AdaptersFieldSchema")]
    pub adapters: IndexMap<String, AdapterConfig>,

    /// Named pipeline configurations (keyed by pipeline name).
    #[serde(default, rename = "pipeline", alias = "pipelines")]
    #[schemars(with = "PipelinesFieldSchema")]
    pub pipelines: IndexMap<String, PipelineConfig>,

    /// Shell hooks configuration.
    #[serde(default, rename = "hook", alias = "hooks")]
    pub hooks: HooksConfig,

    /// Cost estimation configuration.
    #[serde(default)]
    pub cost: CostSection,

    /// Declarative run-level budget. See [`BudgetConfig`] for the
    /// semantics of each limit and the breach action.
    #[serde(default)]
    pub budget: BudgetConfig,

    /// Monthly budgets per data product, keyed by product name. See
    /// [`ProductBudgetConfig`]. Absent means empty, and the key is not
    /// serialized, so a project without it keeps its config snapshot
    /// byte-identical.
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub product_budget: std::collections::BTreeMap<String, ProductBudgetConfig>,

    /// The removed `[schema_evolution]` section.
    ///
    /// Always `None` on a config that loads: declaring the section is a
    /// hard error carrying [`SCHEMA_EVOLUTION_REMOVED`]. See
    /// [`RemovedSchemaEvolution`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(skip)]
    pub schema_evolution: Option<RemovedSchemaEvolution>,

    /// Run-level retry budget shared across every adapter for this run.
    ///
    /// When set, `rocky run` builds a single
    /// [`crate::retry_budget::RetryBudget`] from
    /// [`RunRetryConfig::max_retries_per_run`] and passes it to every
    /// connector via `with_retry_budget(...)`. One bad table that burns
    /// through retries on adapter A then has less budget available for
    /// adapter B's retries — the protection §P2.7 added within a single
    /// adapter now extends across the whole run.
    ///
    /// Unset (the default) preserves per-adapter semantics: each adapter
    /// still honours its own `retry.max_retries_per_run` independently.
    /// That's the backward-compatible path and stays the right choice
    /// when adapters have wildly different rate limits.
    #[serde(default)]
    pub retry: Option<RunRetryConfig>,

    /// Dialect-portability lint configuration. Consumed by `rocky compile`
    /// to drive P001 (and, when wired, future) diagnostics. The CLI's
    /// `--target-dialect` flag, when set, takes precedence over
    /// [`PortabilityConfig::target_dialect`].
    #[serde(default)]
    pub portability: PortabilityConfig,

    /// Style-lint configuration for `rocky lint`: rules to switch off and
    /// per-rule severity overrides.
    #[serde(default)]
    pub lint: LintConfig,

    /// Project-level cache configuration. Today this is just
    /// `[cache.schemas]` (schema cache for `DESCRIBE TABLE` results);
    /// future cache surfaces live as sibling fields under
    /// [`CacheConfig`].
    #[serde(default)]
    pub cache: CacheConfig,

    /// Workspace-default column-masking strategies plus optional per-env
    /// overrides. See [`MaskEntry`] for the TOML shape:
    ///
    /// ```toml
    /// [mask]
    /// pii = "hash"            # default strategy for "pii" classification
    /// confidential = "redact" # default strategy for "confidential"
    ///
    /// [mask.prod]
    /// pii = "none"            # prod override: do not mask pii
    /// confidential = "partial"
    /// ```
    ///
    /// Resolved per model at apply time via
    /// [`RockyConfig::resolve_mask_for_env`].
    #[serde(default)]
    pub mask: std::collections::BTreeMap<String, MaskEntry>,

    /// Advisory settings for column classification — currently just the
    /// `allow_unmasked` list that suppresses W004 warnings.
    #[serde(default)]
    pub classifications: ClassificationsConfig,

    /// Hierarchical role declarations reconciled against the warehouse's
    /// native role/group system.
    ///
    /// See [`RoleConfig`] for the TOML shape and
    /// [`crate::role_graph::flatten_role_graph`] for the inheritance
    /// resolution semantics (DAG walk with cycle detection).
    #[serde(default, rename = "role", alias = "roles")]
    pub roles: std::collections::BTreeMap<String, RoleConfig>,

    /// AI intent layer configuration. Currently scopes the per-request and
    /// cumulative-retry token budget for `rocky ai` / `ai-explain` /
    /// `ai-sync` / `ai-test`. See [`AiSection`].
    #[serde(default)]
    pub ai: AiSection,

    /// Branch-level configuration. Currently scopes the optional approval
    /// gate consumed by `rocky branch promote`. See [`BranchSection`].
    #[serde(default)]
    pub branch: BranchSection,

    /// Project-level freshness defaults. See [`ProjectFreshnessConfig`]
    /// for the TOML shape:
    ///
    /// ```toml
    /// [freshness]
    /// warn_after = "1h"
    /// time_column = "updated_at"
    /// ```
    ///
    /// Precedence, first match wins: a model's own `[freshness]`
    /// sidecar table, then its directory `_defaults.toml`, then this
    /// block. Inheritance is **whole-block**: a model that declares its
    /// own table keeps exactly what it wrote and picks up nothing from
    /// here. This block is inherited only when it carries a level
    /// (`warn_after`, `error_after`, or the deprecated
    /// `expected_lag_seconds`).
    #[serde(default)]
    pub freshness: ProjectFreshnessConfig,

    /// Project-level contract settings (`[contracts]`). Today this is
    /// `strict`: refuse a contract column whose declared type Rocky cannot
    /// check. See [`ContractsConfig`].
    #[serde(default)]
    pub contracts: ContractsConfig,

    /// Project-level schedule defaults for native demand reconciliation.
    /// Supplies the fallback timezone for per-pipeline `[…schedule]` cron
    /// blocks and the resident-loop poll cadence. See
    /// [`ScheduleDefaultsConfig`].
    #[serde(default)]
    pub schedule: ScheduleDefaultsConfig,

    /// Imported producer-project snapshots, keyed by import name.
    ///
    /// Each `[imports.<name>]` block points at a vendored snapshot of a
    /// producer project's compiled IR. During `rocky compile`, the
    /// consumer's column references are checked against the producer's
    /// published schema: a column the producer dropped but the consumer
    /// still reads surfaces as an error (E030), and a recipe-hash mismatch
    /// against a configured `pin` surfaces as E033. Empty by default — a
    /// project with no imports incurs no extra work.
    #[serde(default)]
    pub imports: IndexMap<String, ImportEntry>,

    /// Opt-in run-execution tuning for the `--skip-unchanged` model-skip
    /// gate. Default-OFF: an absent `[run]` block (or one that leaves every
    /// field at its default) keeps `rocky run`'s behavior byte-identical to
    /// before the gate existed. See [`RunConfig`].
    #[serde(default)]
    pub run: RunConfig,

    /// Saved selectors: a name mapped to a `--select` expression. Use one
    /// with `--select selector:<name>` on any command that takes `--select`
    /// (or `--exclude selector:<name>`). A saved selector may use graph
    /// operators, `state:` and other `selector:` terms; a loop is an error.
    ///
    /// ```toml
    /// [selectors]
    /// nightly = "tag:nightly+ config.materialized:incremental"
    /// finance = "path:marts/finance,tag:certified"
    /// ```
    #[serde(default)]
    pub selectors: std::collections::BTreeMap<String, String>,

    /// Auditable reuse for content-addressed models — two orthogonal knobs.
    /// `enabled` (byte-level point-to reuse) is **default-OFF**: an absent
    /// `[reuse]` block writes no input-match spine and pays no per-model hashing
    /// for it. `column_level` (column-level skip) is **default-ON** but engages
    /// only on the content-addressed path, so on the common
    /// non-content-addressed run it is inert. When `enabled`, an eligible
    /// content-addressed model whose inputs match a prior strong run may
    /// **point-to** that run's parquet (zero-copy) instead of re-executing its
    /// SQL — fail-closed to BUILD on any doubt. See [`ReuseConfig`].
    #[serde(default)]
    pub reuse: ReuseConfig,

    /// `[gc]` — storage-reclamation settings for `rocky gc` / `rocky apply
    /// <gc-plan>`. Default: physical byte-deletion stays disarmed; an applied
    /// eviction is recorded as tombstone + retired ledger row only. See
    /// [`GcConfig`].
    #[serde(default)]
    pub gc: GcConfig,

    /// Agent-authority policy plane. Declares, per
    /// `(principal, capability, scope)`, whether an action is allowed,
    /// requires human review, or is denied; enforced at `apply`, `promote`,
    /// and the MCP write tools, with every decision recorded to the
    /// ledger. Absent `[policy]` block ⇒ no rules and no enforcement: the
    /// `apply` / `promote` / MCP-write gate returns `NotConfigured` and allows
    /// the action regardless of principal, so an absent block leaves behavior
    /// unchanged (it does NOT gate agents to review). One surface diverges:
    /// `rocky policy check` *predicts* against
    /// [`PolicyConfig::default_posture`] (agents on mutating actions →
    /// `require_review`, humans never gated), so with no `[policy]` block its
    /// prediction is stricter than what enforcement actually does. See
    /// [`PolicyConfig`] and [`crate::policy`] for the evaluator.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub policy: Option<PolicyConfig>,

    /// `[fulfill]` — the fulfillment loop's driver + brief overrides.
    /// Read only by `rocky fulfill`; see [`FulfillConfig`].
    #[serde(default)]
    pub fulfill: FulfillConfig,

    /// `[resilience]` — the run loop's classified-retry policy. Governs
    /// whether a model whose materialization fails *transiently* is re-run,
    /// with a conservative bounded budget and capped backoff. On by default
    /// (a transient failure is retried), but every knob is small and explicit;
    /// see [`ResilienceConfig`]. Permanent / Unknown failures never retry.
    #[serde(default)]
    pub resilience: ResilienceConfig,

    /// `[residency]` — require region labels. Absent ⇒ no requirement, and
    /// the key is not serialized, so a project without the block keeps its
    /// config snapshot byte-identical. See [`ResidencyConfig`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub residency: Option<ResidencyConfig>,

    /// `[connector.<name>]` — child connectors run by `rocky load
    /// --connector <name>`. Empty by default, and the key is not serialized
    /// when empty, so a project without connectors keeps its config
    /// snapshot byte-identical. See [`crate::connector::ConnectorConfig`].
    #[serde(
        default,
        rename = "connector",
        skip_serializing_if = "IndexMap::is_empty"
    )]
    pub connectors: IndexMap<String, crate::connector::ConnectorConfig>,
}

/// `[run]` — opt-in tuning for the model-skip gate.
///
/// The gate lets `rocky run` skip re-materializing a model whose logic and
/// upstream data both *appear* unchanged since the last successful build.
/// It is a best-effort optimization, **not** a guarantee of result-
/// equivalence: non-deterministic SQL is excluded, and any ambiguity rebuilds.
/// Every field defaults to the safe (no-skip) choice — the whole feature is
/// off unless `skip_unchanged = true` (or the `--skip-unchanged` flag) is set.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct RunConfig {
    /// Master switch for the model-skip gate. `false` (default) ⇒ every
    /// selected model always builds, exactly as before. The `--skip-unchanged`
    /// CLI flag turns the gate on for a single invocation regardless of this
    /// value.
    #[serde(default)]
    pub skip_unchanged: bool,

    /// Allow a rowcount-only data-stability signal (`COUNT(*)`) when an
    /// upstream has no tracked timestamp column. Default `false`: without an
    /// explicit opt-in, a model whose upstreams are not watermarkable is not
    /// skip-eligible. Rowcount equality is weaker than a watermark: it can miss
    /// a same-size in-place `UPDATE` (or a matched insert+delete) that mutates
    /// values without changing the row count, so it stays behind this switch.
    #[serde(default)]
    pub skip_rowcount_fallback: bool,

    /// Turn physical-read scheduling warnings into a run refusal.
    ///
    /// `false` (default) keeps today's behaviour: #1352 derives ordering edges
    /// from physical `schema.table` reads and reports what it could NOT safely
    /// resolve — contradicting bare-read pairs, models whose reference
    /// extraction failed, colliding targets — as advisory warnings, and the run
    /// still exits 0. A consumer that ignores them can read a stale physical
    /// target and report success.
    ///
    /// `true` refuses instead, for estates that want fail-closed ordering. Opt
    /// in rather than default, because making warnings fatal changes run
    /// semantics for every existing project (#1355).
    ///
    /// Lives on `[run]` rather than `[execution]` deliberately: `[execution]`
    /// is per-pipeline, and `rocky run --dag` derives ordering ACROSS pipelines,
    /// so a per-pipeline switch would have no single answer on the path that
    /// most needs one.
    #[serde(default)]
    pub strict_scheduling: bool,

    /// Treat an upstream `MAX(ts)` that moved by at most this many seconds
    /// as unchanged for the B3 freshness comparison — the late-arriving-but-
    /// irrelevant micro-update analog of a freshness SLA threshold. Default
    /// `0`: any movement at all forces a rebuild. A `MAX(ts)` that went
    /// backwards forces a rebuild whatever this value is.
    #[serde(default)]
    pub lag_tolerance_seconds: u64,

    /// Run each model's sidecar `[[tests]]` against the table the run just
    /// built (#2611).
    ///
    /// - `"off"`: no test query runs and the run output is unchanged.
    ///   `rocky test --declarative` is then the only runner.
    /// - `"report"`: after each successful build, and before the model's
    ///   downstream builds, the model's tests run and their results are
    ///   recorded on the run (`test_results`). A failing test never fails the
    ///   model.
    /// - `"enforce"` (default): as `report`, and an error-severity test that fails, or
    ///   whose query cannot run, fails the model. Downstream models do not
    ///   build, exactly as for a failed build. The table the model wrote stays
    ///   in place: nothing is rolled back.
    ///
    /// A `severity = "warning"` test is reported in every mode and never
    /// fails a model. `rocky run --tests <off|report|enforce>` overrides this
    /// key for one invocation.
    #[serde(default)]
    pub tests_on_run: TestsOnRun,
}

/// `[run] tests_on_run` — whether a run evaluates the `[[tests]]` of the
/// models it builds, and whether a failing one fails the model.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum TestsOnRun {
    /// No test runs during `rocky run`.
    Off,
    /// Run the tests and record the results; never fail a model.
    Report,
    /// Run the tests; an error-severity failure fails the model. The default.
    #[default]
    Enforce,
}

impl TestsOnRun {
    /// Whether any test query runs.
    pub fn is_on(self) -> bool {
        !matches!(self, Self::Off)
    }
}

/// `[reuse]` — auditable reuse for content-addressed models.
///
/// When `enabled = true`, a successful run records, per model, an input-match
/// index entry and an offline-verifiable provenance record (the model's logic
/// key, upstream input identities, output blake3(s), and proof class). That
/// spine is the *input* side; on a later run, an eligible model whose
/// recomputed `input_hash` hits the index for a prior **strong** run may
/// **point-to** that run's already-written parquet — a zero-copy commit that
/// skips the SQL — provided every clause of the runner's fail-closed reuse
/// decision holds. Any doubt builds.
///
/// **`enabled` is default-OFF.** `enabled = false` (the default) writes no
/// input-match spine: no extra normalize+hash work, no extra state write, no
/// point-to decision. The point-to path is strong (byte-identical) only on the
/// content-addressed/UniForm write path. Column-level skip is a separate,
/// orthogonal knob — [`ReuseConfig::column_level`], **default-ON** — that
/// engages only on that same content-addressed path.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ReuseConfig {
    /// Master switch for auditable reuse: populates the input-match spine and
    /// arms the point-to decision. `false` (default) ⇒ the spine is never
    /// written, no per-model hashing cost is paid, and no model reuses.
    #[serde(default)]
    pub enabled: bool,

    /// **Column-level skip** for content-addressed models. When `true`, an
    /// unpartitioned content-addressed model whose logic, environment, and
    /// every provably-consumed upstream column are unchanged since its last
    /// successful build is **skipped** — its SQL does not run and no new commit
    /// is written; the prior output stays authoritative. Skipping on a value
    /// change to a consumed column is precisely the silent-staleness bug this
    /// gate is built to avoid, so the decision is fail-closed: any unproven
    /// input (a non-deterministic model, a changed recipe/env, an
    /// un-enumerable consumed set, a missing or moved column hash) forces a
    /// build.
    ///
    /// **Default-ON.** `true` (the default) lets a content-addressed model skip
    /// when its consumed inputs are provably unchanged; set
    /// `column_level = false` to restore the always-build behavior. Independent
    /// of [`Self::enabled`] (byte-level point-to reuse) — the two are orthogonal
    /// on the content-addressed path, and off that path the feature does not
    /// apply (so on the common non-content-addressed run this default is inert).
    #[serde(default = "default_reuse_column_level")]
    pub column_level: bool,
}

/// The default for [`ReuseConfig::column_level`] — **on**. Content-addressed
/// column-level skip is enabled by default; it only engages on the
/// content-addressed path and fails closed on any unproven input.
fn default_reuse_column_level() -> bool {
    true
}

impl Default for ReuseConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            column_level: default_reuse_column_level(),
        }
    }
}

/// `[gc]` — storage-reclamation settings for `rocky gc` and its
/// review-gated `rocky apply <gc-plan>`.
///
/// Eviction is **ledger-only**: an approved apply writes the durable tombstone
/// and retires the artifact's ledger row (the eviction of record; the recipe
/// itself stays in the provenance the tombstone references). Physical
/// byte-deletion is not performed — reclaiming bytes safely requires a
/// protocol-aware VACUUM (retention windows + TOCTOU-safe deletion), which is
/// future work.
///
/// `rocky restore` attempts to rebuild an evicted artifact only when the
/// recorded recipe is non-partitioned, content-addressed, and reads no
/// recorded upstreams. That shape is necessary, not sufficient: a supported
/// recipe can still refuse on a missing tombstone/provenance binding,
/// canonical IR that will not deserialize, unreachable object store or table
/// state, a re-derivation whose blake3 differs from the tombstoned hash, a
/// path outside the storage prefix, or a lost race on ledger reinstatement. A
/// recipe with ANY recorded upstream cannot be restored today (multi-input DAG
/// re-derivation is a later phase). Re-running the pipeline is not an
/// equivalent: it recomputes the model from *current* upstreams and need not
/// reproduce the evicted bytes, so if those upstreams have moved on the exact
/// bytes are unrecoverable until multi-input restore lands. What is durably
/// retained is the eviction record plus the referenced provenance, not a
/// guarantee that the exact bytes remain recoverable.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct GcConfig {
    /// Reserved for a future protocol-aware VACUUM.
    ///
    /// `false` (the default): `rocky apply <gc-plan>` tombstones + retires the
    /// ledger row and leaves the bytes in place. `true` is currently a **hard
    /// error** at apply time — physical reclamation of content-addressed bytes
    /// requires a protocol-aware VACUUM (Delta tombstone-retention windows +
    /// TOCTOU-safe deletion against concurrent re-adds) that is not yet
    /// implemented, so the flag fails loudly rather than silently deleting or
    /// silently no-op'ing.
    #[serde(default)]
    pub physical_delete: bool,
}

/// Who is attempting an action.
///
/// `agent` is a non-human caller (an AI harness authoring, applying, or
/// remediating). `human` is a person. In v0 the principal is supplied
/// explicitly (`rocky policy check --principal …`); auto-detection is a
/// later phase.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum PolicyPrincipal {
    /// A person.
    Human,
    /// A non-human caller (AI agent / automation).
    Agent,
}

// ---------------------------------------------------------------------------
// Principal ids (RV4-P1)
// ---------------------------------------------------------------------------

/// The longest principal id, in bytes. The grammar is ASCII-only, so bytes
/// and characters agree.
pub const PRINCIPAL_ID_MAX_LEN: usize = 63;

/// The id every decision carries when nobody named the actor.
///
/// It is reserved: an operator cannot assert it with `--principal-id` or
/// `ROCKY_PRINCIPAL_ID`, so a row that says `unnamed` always means "the
/// default applied", never "someone chose this name".
pub const PRINCIPAL_ID_UNNAMED: &str = "unnamed";

/// The word `rocky audit --actor` uses for a row that carries no id at all — a
/// row written before ids existed. Reserved so that no real actor can share
/// it.
pub const PRINCIPAL_ID_UNRECORDED: &str = "unrecorded";

/// Why a string is not a valid [`PrincipalId`].
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum PrincipalIdError {
    /// The string is empty.
    #[error("a principal id cannot be empty")]
    Empty,
    /// The string is longer than [`PRINCIPAL_ID_MAX_LEN`] bytes.
    #[error("principal id '{id}' is {len} bytes; the limit is {PRINCIPAL_ID_MAX_LEN}")]
    TooLong {
        /// The rejected id.
        id: String,
        /// Its length in bytes.
        len: usize,
    },
    /// The string breaks the grammar `^[a-z0-9][a-z0-9._-]{0,62}$`.
    #[error(
        "principal id '{id}' is not valid: use lowercase letters, digits, '.', '_' and '-', \
         starting with a letter or a digit (no '@', ':', '/', '|' or uppercase)"
    )]
    Grammar {
        /// The rejected id.
        id: String,
    },
    /// The string is a reserved word.
    #[error("principal id '{id}' is reserved and cannot be asserted")]
    Reserved {
        /// The rejected id.
        id: String,
    },
}

/// A stable, self-asserted name for the actor behind a policy decision.
///
/// The grammar is `^[a-z0-9][a-z0-9._-]{0,62}$`. Uppercase is refused, not
/// lowercased, so one actor has one spelling. `@` is refused, so an email
/// cannot be stored by accident. `:`, `/` and `|` are refused, so the id never
/// collides with the separators that state keys and plan ids use.
///
/// The class ([`PolicyPrincipal`]) stays the enforcement axis. The id is a
/// label in P1: no gate reads it, and nothing verifies it. Every output that
/// shows it says `verified: false`.
///
/// Deserialization checks the grammar only. The reserved-word check applies
/// when an operator asserts an id ([`Self::parse_asserted`]), because the
/// default [`PRINCIPAL_ID_UNNAMED`] must round-trip through the ledger.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct PrincipalId(String);

impl PrincipalId {
    /// Check the grammar only. The reserved words pass.
    fn parse_grammar(s: &str) -> Result<Self, PrincipalIdError> {
        if s.is_empty() {
            return Err(PrincipalIdError::Empty);
        }
        if s.len() > PRINCIPAL_ID_MAX_LEN {
            return Err(PrincipalIdError::TooLong {
                id: s.to_string(),
                len: s.len(),
            });
        }
        let bytes = s.as_bytes();
        let lead_ok = bytes[0].is_ascii_lowercase() || bytes[0].is_ascii_digit();
        let rest_ok = bytes[1..].iter().all(|b| {
            b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'.' | b'_' | b'-')
        });
        if !lead_ok || !rest_ok {
            return Err(PrincipalIdError::Grammar { id: s.to_string() });
        }
        Ok(Self(s.to_string()))
    }

    /// Parse an id that an operator asserts (a flag or an env var).
    ///
    /// Refuses a grammar violation, the reserved words
    /// [`PRINCIPAL_ID_UNNAMED`] and [`PRINCIPAL_ID_UNRECORDED`], and any id
    /// starting with [`PRINCIPAL_ID_MCP_PREFIX`], which only the MCP server's
    /// own profile default may carry.
    pub fn parse_asserted(s: &str) -> Result<Self, PrincipalIdError> {
        let id = Self::parse_grammar(s)?;
        if is_reserved_principal_id(&id.0) {
            return Err(PrincipalIdError::Reserved { id: id.0 });
        }
        Ok(id)
    }

    /// The default id, [`PRINCIPAL_ID_UNNAMED`].
    #[must_use]
    pub fn unnamed() -> Self {
        Self(PRINCIPAL_ID_UNNAMED.to_string())
    }

    /// The id as a string.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// The prefix of the ids `rocky mcp` derives from its profile
/// (`mcp-default`, `mcp-approver`, `mcp-worker`). Reserved for source
/// `mcp_profile`, so a person cannot record decisions as the MCP server.
pub const PRINCIPAL_ID_MCP_PREFIX: &str = "mcp-";

/// Whether `s` is a reserved principal id that no operator may assert: the
/// two reserved words, or any id in the `mcp-` namespace.
#[must_use]
pub fn is_reserved_principal_id(s: &str) -> bool {
    s == PRINCIPAL_ID_UNNAMED
        || s == PRINCIPAL_ID_UNRECORDED
        || s.starts_with(PRINCIPAL_ID_MCP_PREFIX)
}

impl TryFrom<String> for PrincipalId {
    type Error = PrincipalIdError;
    fn try_from(s: String) -> Result<Self, Self::Error> {
        Self::parse_grammar(&s)
    }
}

impl From<PrincipalId> for String {
    fn from(id: PrincipalId) -> Self {
        id.0
    }
}

impl std::fmt::Display for PrincipalId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

/// Where a [`PrincipalId`] came from.
///
/// `flag`, `env`, `mcp_profile` and `default` are self-asserted. `serve_token`
/// is what `rocky serve` read from a checked named token; a process on the
/// server's host can write the same row, so no gate may read it
/// (`docs/adr/ADR-IDENTITY-WRITES.md`). RV4-P2 adds signed sources (a local
/// key, CI OIDC).
/// A new variant is a change in meaning for an older binary, so the phase that
/// adds one bumps the state schema.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum PrincipalIdSource {
    /// The global `--principal-id` flag.
    Flag,
    /// The `ROCKY_PRINCIPAL_ID` environment variable.
    Env,
    /// Derived from the `rocky mcp --profile` the server runs under
    /// (`mcp-default`, `mcp-approver`, `mcp-worker`).
    McpProfile,
    /// Nobody named the actor; the id is [`PRINCIPAL_ID_UNNAMED`].
    Default,
    /// `rocky serve --token-file` checked a named token and handed its holder's
    /// name to the job. No flag and no environment variable gives this source.
    ServeToken,
}

/// The actor behind a decision: its id and where the id came from.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PrincipalRef {
    /// The actor's id.
    pub id: PrincipalId,
    /// Where the id came from.
    pub source: PrincipalIdSource,
    /// Which of the person's tokens was used. Set only with source
    /// [`PrincipalIdSource::ServeToken`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token_id: Option<String>,
}

impl PrincipalRef {
    /// The default actor: `unnamed`, source `default`.
    #[must_use]
    pub fn unnamed() -> Self {
        Self {
            id: PrincipalId::unnamed(),
            source: PrincipalIdSource::Default,
            token_id: None,
        }
    }

    /// The actor for an MCP server running `profile` (`default`, `approver`,
    /// `worker`): `mcp-<profile>`, source `mcp_profile`.
    ///
    /// # Errors
    ///
    /// Refuses a profile name that does not make a valid id. The three real
    /// profile names always do.
    pub fn for_mcp_profile(profile: &str) -> Result<Self, PrincipalIdError> {
        Ok(Self {
            id: PrincipalId::parse_grammar(&format!("mcp-{profile}"))?,
            source: PrincipalIdSource::McpProfile,
            token_id: None,
        })
    }

    /// Resolve the acting principal id from its inputs, highest first:
    ///
    /// 1. `flag` — the `--principal-id` value;
    /// 2. `env` — the `ROCKY_PRINCIPAL_ID` value, when set and not blank (an
    ///    empty or whitespace-only value counts as unset, so a CI variable
    ///    that expands to nothing does not abort every command);
    /// 3. `mcp_profile` — only `rocky mcp` passes it;
    /// 4. the default, `unnamed`.
    ///
    /// The function reads no environment itself, so it is pure and testable.
    /// It never consults `$USER`, `$USERNAME` or a CI variable: a personal
    /// account name does not belong in a shared ledger by default.
    ///
    /// # Errors
    ///
    /// An invalid or reserved `flag` or `env` value is an error, never a
    /// silent fallback to a lower source. This fails closed, as
    /// `ROCKY_PRINCIPAL` does.
    pub fn resolve(
        flag: Option<&str>,
        env: Option<&str>,
        mcp_profile: Option<&str>,
    ) -> Result<Self, ResolvePrincipalIdError> {
        if let Some(flag) = flag {
            let id = PrincipalId::parse_asserted(flag).map_err(ResolvePrincipalIdError::Flag)?;
            return Ok(Self {
                id,
                source: PrincipalIdSource::Flag,
                token_id: None,
            });
        }
        if let Some(env) = env.filter(|v| !v.trim().is_empty()) {
            let id = PrincipalId::parse_asserted(env).map_err(ResolvePrincipalIdError::Env)?;
            return Ok(Self {
                id,
                source: PrincipalIdSource::Env,
                token_id: None,
            });
        }
        if let Some(profile) = mcp_profile {
            return Self::for_mcp_profile(profile).map_err(ResolvePrincipalIdError::McpProfile);
        }
        Ok(Self::unnamed())
    }
}

/// Why [`PrincipalRef::resolve`] refused.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum ResolvePrincipalIdError {
    /// The `--principal-id` value is invalid.
    #[error("invalid --principal-id: {0}")]
    Flag(PrincipalIdError),
    /// The `ROCKY_PRINCIPAL_ID` value is invalid.
    #[error("invalid ROCKY_PRINCIPAL_ID: {0}")]
    Env(PrincipalIdError),
    /// The MCP profile name does not make a valid id.
    #[error("invalid MCP profile id: {0}")]
    McpProfile(PrincipalIdError),
}

#[cfg(test)]
mod principal_id_tests {
    use super::*;

    /// The grammar table: what an operator may assert, and what is refused.
    #[test]
    fn principal_id_grammar_table() {
        let ok_63 = format!("a{}", "b".repeat(62));
        let too_long_64 = format!("a{}", "b".repeat(63));
        assert_eq!(ok_63.len(), 63);
        assert_eq!(too_long_64.len(), 64);

        let accepted = [
            "alice",
            "a",
            "0",
            "ci-bot.v2",
            "svc_ingest-01",
            "9lives",
            "mcpbot",
            ok_63.as_str(),
        ];
        for s in accepted {
            let id = PrincipalId::parse_asserted(s)
                .unwrap_or_else(|e| panic!("'{s}' should be accepted: {e}"));
            assert_eq!(id.as_str(), s);
        }

        type Expect = fn(&PrincipalIdError) -> bool;
        let refused: [(&str, Expect); 15] = [
            ("mcp-worker", |e| {
                matches!(e, PrincipalIdError::Reserved { .. })
            }),
            ("mcp-", |e| matches!(e, PrincipalIdError::Reserved { .. })),
            ("", |e| matches!(e, PrincipalIdError::Empty)),
            (too_long_64.as_str(), |e| {
                matches!(e, PrincipalIdError::TooLong { len: 64, .. })
            }),
            ("Alice", |e| matches!(e, PrincipalIdError::Grammar { .. })),
            ("alice@example.com", |e| {
                matches!(e, PrincipalIdError::Grammar { .. })
            }),
            ("team:alice", |e| {
                matches!(e, PrincipalIdError::Grammar { .. })
            }),
            ("team/alice", |e| {
                matches!(e, PrincipalIdError::Grammar { .. })
            }),
            ("a|b", |e| matches!(e, PrincipalIdError::Grammar { .. })),
            ("-alice", |e| matches!(e, PrincipalIdError::Grammar { .. })),
            (".alice", |e| matches!(e, PrincipalIdError::Grammar { .. })),
            ("al ice", |e| matches!(e, PrincipalIdError::Grammar { .. })),
            ("ålice", |e| matches!(e, PrincipalIdError::Grammar { .. })),
            ("unnamed", |e| {
                matches!(e, PrincipalIdError::Reserved { .. })
            }),
            ("unrecorded", |e| {
                matches!(e, PrincipalIdError::Reserved { .. })
            }),
        ];
        for (s, expect) in refused {
            let err =
                PrincipalId::parse_asserted(s).expect_err(&format!("'{s}' should be refused"));
            assert!(expect(&err), "'{s}' refused with the wrong reason: {err:?}");
        }
    }

    /// The reserved default round-trips through serde (the ledger stores it),
    /// but a grammar violation does not deserialize.
    #[test]
    fn principal_id_serde_checks_grammar_but_allows_the_default() {
        let unnamed: PrincipalId = serde_json::from_str("\"unnamed\"").unwrap();
        assert_eq!(unnamed, PrincipalId::unnamed());
        assert_eq!(serde_json::to_string(&unnamed).unwrap(), "\"unnamed\"");
        assert!(serde_json::from_str::<PrincipalId>("\"Bob@x\"").is_err());
        assert!(serde_json::from_str::<PrincipalId>("\"\"").is_err());
    }

    /// Precedence: flag > env > mcp profile > default.
    #[test]
    fn principal_ref_resolution_precedence() {
        let r = PrincipalRef::resolve(Some("alice"), Some("bob"), Some("worker")).unwrap();
        assert_eq!(r.id.as_str(), "alice");
        assert_eq!(r.source, PrincipalIdSource::Flag);

        let r = PrincipalRef::resolve(None, Some("bob"), Some("worker")).unwrap();
        assert_eq!(r.id.as_str(), "bob");
        assert_eq!(r.source, PrincipalIdSource::Env);

        let r = PrincipalRef::resolve(None, None, Some("worker")).unwrap();
        assert_eq!(r.id.as_str(), "mcp-worker");
        assert_eq!(r.source, PrincipalIdSource::McpProfile);

        let r = PrincipalRef::resolve(None, None, None).unwrap();
        assert_eq!(r, PrincipalRef::unnamed());
        assert_eq!(r.id.as_str(), "unnamed");
        assert_eq!(r.source, PrincipalIdSource::Default);

        for profile in ["default", "approver", "worker"] {
            let r = PrincipalRef::for_mcp_profile(profile).unwrap();
            assert_eq!(r.id.as_str(), format!("mcp-{profile}"));
        }
    }

    /// An invalid env value is an error, never a fall-through to the MCP
    /// profile or the default. Same for the flag, even when env is valid.
    #[test]
    fn principal_ref_invalid_inputs_fail_closed() {
        assert!(matches!(
            PrincipalRef::resolve(None, Some("Bob"), Some("worker")),
            Err(ResolvePrincipalIdError::Env(
                PrincipalIdError::Grammar { .. }
            ))
        ));
        // A blank env value counts as unset and falls through.
        for blank in ["", "   ", "\t"] {
            assert_eq!(
                PrincipalRef::resolve(None, Some(blank), Some("worker"))
                    .unwrap()
                    .id
                    .as_str(),
                "mcp-worker",
                "{blank:?}"
            );
            assert_eq!(
                PrincipalRef::resolve(None, Some(blank), None).unwrap(),
                PrincipalRef::unnamed(),
                "{blank:?}"
            );
        }
        // A blank FLAG is still an error: the operator typed it.
        assert!(matches!(
            PrincipalRef::resolve(Some(""), None, None),
            Err(ResolvePrincipalIdError::Flag(PrincipalIdError::Empty))
        ));
        // A non-blank invalid env value is still an error.
        assert!(matches!(
            PrincipalRef::resolve(None, Some(" bob "), None),
            Err(ResolvePrincipalIdError::Env(
                PrincipalIdError::Grammar { .. }
            ))
        ));
        // The `mcp-` namespace is the MCP server's: refused from flag and env.
        assert!(matches!(
            PrincipalRef::resolve(Some("mcp-worker"), None, None),
            Err(ResolvePrincipalIdError::Flag(
                PrincipalIdError::Reserved { .. }
            ))
        ));
        assert!(matches!(
            PrincipalRef::resolve(None, Some("mcp-default"), Some("worker")),
            Err(ResolvePrincipalIdError::Env(
                PrincipalIdError::Reserved { .. }
            ))
        ));
        assert!(matches!(
            PrincipalRef::resolve(None, Some("unnamed"), None),
            Err(ResolvePrincipalIdError::Env(
                PrincipalIdError::Reserved { .. }
            ))
        ));
        assert!(matches!(
            PrincipalRef::resolve(Some("x@y"), Some("bob"), None),
            Err(ResolvePrincipalIdError::Flag(
                PrincipalIdError::Grammar { .. }
            ))
        ));
    }

    /// The source enum's wire spelling is snake_case.
    #[test]
    fn principal_id_source_wire_spelling() {
        let all = [
            (PrincipalIdSource::Flag, "\"flag\""),
            (PrincipalIdSource::Env, "\"env\""),
            (PrincipalIdSource::McpProfile, "\"mcp_profile\""),
            (PrincipalIdSource::Default, "\"default\""),
            (PrincipalIdSource::ServeToken, "\"serve_token\""),
        ];
        for (src, wire) in all {
            assert_eq!(serde_json::to_string(&src).unwrap(), wire);
        }
    }
}

/// The class of action a policy rule governs.
///
/// `read` is always allowed (short-circuit). The mutating verbs (`propose`
/// … `quarantine`) name coarse operations; `schema_change.additive`,
/// `schema_change.breaking`, and `value_change` are *refinements* of the
/// apply/promote verbs — a rule naming a bare verb (`apply`/`promote`)
/// matches those refinements too, but a rule naming a refinement matches
/// only that exact refinement.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum PolicyCapability {
    /// Read model output / metadata. Always allowed.
    Read,
    /// Draft a plan for later review.
    Propose,
    /// Apply a plan against the warehouse.
    Apply,
    /// Promote a branch / environment.
    Promote,
    /// Backfill historical partitions.
    Backfill,
    /// Garbage-collect / reclaim storage.
    Gc,
    /// Restore a gc-evicted artifact from its tombstone (*attempts* a rebuild,
    /// then verifies hash-exact — supported only for a recipe that reads no
    /// recorded upstreams; a multi-input recipe is refused).
    Restore,
    /// Retry a failed run.
    Retry,
    /// Build models in one step with `rocky run` (plan and apply fused, no
    /// persisted plan). A sibling verb, not a refinement: only a rule naming
    /// `run` matches it, so an `apply` rule never grants a one-step write.
    Run,
    /// Quarantine a partition / model.
    Quarantine,
    /// An additive schema change (refinement of apply/promote).
    #[serde(rename = "schema_change.additive")]
    SchemaChangeAdditive,
    /// A breaking schema change (refinement of apply/promote).
    #[serde(rename = "schema_change.breaking")]
    SchemaChangeBreaking,
    /// A value-only data change (refinement of apply/promote).
    #[serde(rename = "value_change")]
    ValueChange,
}

impl PolicyCapability {
    /// `true` when this capability is a refinement of a bare mutation verb
    /// (`schema_change.*` / `value_change`). A rule naming a refinement
    /// carries one extra "capability" constraint over a rule naming the
    /// bare verb, and only matches its exact refinement input.
    pub fn is_refinement(self) -> bool {
        matches!(
            self,
            PolicyCapability::SchemaChangeAdditive
                | PolicyCapability::SchemaChangeBreaking
                | PolicyCapability::ValueChange
        )
    }

    /// Whether a rule naming `self` matches an input capability `input`.
    ///
    /// Exact match always holds. Additionally, a rule naming the bare
    /// `apply` or `promote` verb matches any of the refinement inputs
    /// (`schema_change.*` / `value_change`) — the refinements happen *at*
    /// apply/promote time, so a policy on the bare verb governs them too.
    /// A rule naming a refinement matches only that exact refinement.
    pub fn matches_input(self, input: PolicyCapability) -> bool {
        if self == input {
            return true;
        }
        matches!(self, PolicyCapability::Apply | PolicyCapability::Promote) && input.is_refinement()
    }
}

/// The verdict a policy rule (or the default posture) yields.
///
/// Ordered by restrictiveness for incomparable-rule tie-breaking:
/// `Deny` is a hard override (handled separately), and among non-deny
/// verdicts `RequireReview` is more restrictive than `Allow`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum PolicyEffect {
    /// Permit the action outright.
    Allow,
    /// Permit only after human review. The safe default posture.
    #[default]
    RequireReview,
    /// Refuse the action. A hard override — no `allow` overturns it.
    Deny,
}

/// Scope of a policy rule — the AND of every present predicate. A model
/// matches the scope only when it satisfies *all* set keys.
///
/// `any = true` is the empty scope (matches every model, zero
/// constraints) and is mutually exclusive with every other key.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct PolicyScope {
    /// Match every model. Mutually exclusive with all other keys; carries
    /// zero constraints, so any rule with a real predicate outranks it.
    #[serde(default)]
    pub any: bool,

    /// Glob selectors over the model name (`*`/`?`). Satisfied when the
    /// model name matches at least one pattern.
    #[serde(default)]
    pub models: Vec<EnvString>,

    /// Required model tags (AND of `key = value` pairs). Satisfied when the
    /// model carries every listed tag with the exact value.
    #[serde(default)]
    pub tags: std::collections::BTreeMap<EnvString, EnvString>,

    /// Classification guard (positive). Satisfied when the model has at
    /// least one column classified with any listed value (e.g. `["pii"]`).
    #[serde(default)]
    pub classifications: Vec<EnvString>,

    /// Classification guard (negative). Satisfied when the model has *no*
    /// column classified with any listed value — e.g.
    /// `exclude_classifications = ["pii"]` matches only non-PII models.
    #[serde(default)]
    pub exclude_classifications: Vec<EnvString>,

    /// Contract-boundary guard. Satisfied when the model's contracted
    /// status equals this value. (v0 reads contracted status best-effort
    /// from a sibling `.contract.toml`; see [`crate::policy`].)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub contracted: Option<bool>,

    /// Medallion/semantic layer guard. Satisfied when the model's `layer`
    /// tag equals this value (v0 reads layer from the model's `layer` tag).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub layer: Option<EnvString>,

    /// Blast-radius guard: maximum transitive downstream count. Enforced as a
    /// **post-match ceiling on `allow`**, not a scope predicate: the rule
    /// still matches, and when its effect is `allow` and the target's
    /// transitive downstream reachability exceeds the ceiling — or cannot be
    /// computed — the effect degrades to `require_review` (fail-closed).
    /// `deny` / `require_review` rules are unaffected.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_downstreams: Option<u64>,
}

impl PolicyScope {
    /// `true` when any key other than `any` is set.
    fn has_real_predicate(&self) -> bool {
        !self.models.is_empty()
            || !self.tags.is_empty()
            || !self.classifications.is_empty()
            || !self.exclude_classifications.is_empty()
            || self.contracted.is_some()
            || self.layer.is_some()
            || self.max_downstreams.is_some()
    }
}

/// An autonomy budget on a policy rule — the SRE error-budget move applied to
/// agent authority.
///
/// A rule that carries `autonomy_budget = { failures = 3, window = "7d" }`
/// tolerates at most `failures - 1` post-apply verification failures inside a
/// rolling `window`. The moment the count reaches `failures`, the budget is
/// exhausted and the rule **automatically degrades to `require_review`** at
/// enforcement time (an `allow` can no longer stand un-reviewed). This is a
/// one-directional breaker: it only ever tightens the rule, never widens it.
/// Widening autonomy remains a deliberate human act on scorecard evidence.
///
/// The failure count is a *projection over the existing decision ledger* — it
/// is never a persisted counter, so recovery is automatic: once the failing
/// applies age out of the window the count falls below the limit and the rule
/// returns to its authored effect. The rule is never made more permissive than
/// the effect the author wrote.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct AutonomyBudget {
    /// Verify-after failures within `window` that exhaust the budget. The
    /// `failures`-th failure trips the breaker (must be `>= 1`).
    pub failures: u64,
    /// Rolling window over which failures are counted, as a `<N>d` / `<N>h`
    /// duration (e.g. `"7d"`, `"24h"`). Failures older than this do not count.
    pub window: EnvString,
}

/// Parse a `<N>d` / `<N>h` budget/window duration string into a [`Duration`].
///
/// Accepts a positive integer followed by a `d` (days) or `h` (hours) unit,
/// case-insensitive — `"7d"`, `"24h"`, `"30D"`. Returns `None` for anything
/// malformed or out of `chrono`'s representable range, so callers can fail
/// closed (a budget whose window will not parse never degrades a rule, and
/// config validation rejects it up front).
pub fn parse_window_duration(raw: &str) -> Option<chrono::Duration> {
    let raw = raw.trim();
    let unit = raw.chars().next_back()?;
    let digits = &raw[..raw.len() - unit.len_utf8()];
    let n: i64 = digits.parse().ok()?;
    if n <= 0 {
        return None;
    }
    match unit {
        'd' | 'D' => chrono::Duration::try_days(n),
        'h' | 'H' => chrono::Duration::try_hours(n),
        _ => None,
    }
}

/// One `[[policy.rules]]` entry: `(principal, capability, scope) → effect`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct PolicyRule {
    /// Who this rule applies to.
    pub principal: PolicyPrincipal,
    /// Which capability this rule governs.
    pub capability: PolicyCapability,
    /// The models this rule covers. Defaults to the empty scope, which is
    /// *not* `any` — an all-default scope with no `any = true` matches
    /// nothing and is rejected at validation.
    #[serde(default)]
    pub scope: PolicyScope,
    /// The verdict when this rule matches.
    pub effect: PolicyEffect,
    /// Post-apply verification: named checks that must pass after a mutation
    /// governed by this rule lands. Once the apply's run completes, each named
    /// check is confirmed against the run's executed checks; a failing **or
    /// absent** named check halts the apply (fail closed) and raises an alert.
    /// Auto-rollback runs only where a rollback substrate exists; today none
    /// does, so a failure is halt-only and the mutation stands until a human
    /// reverts it. Empty ⇒ no post-apply gate.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub verify_after: Vec<EnvString>,
    /// Optional v1 conditional refinements not yet promoted to typed fields.
    /// **Parsed and ignored** — captured as opaque JSON so a config authored
    /// against a later version still loads.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub conditions: Option<serde_json::Value>,
    /// Optional autonomy budget: a rolling failure ceiling that degrades this
    /// rule to `require_review` when its verify-after failures exhaust it. See
    /// [`AutonomyBudget`]. Absent ⇒ the rule's effect is never budget-degraded.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub autonomy_budget: Option<AutonomyBudget>,
}

/// One `[[policy.tests]]` scenario: a self-contained assertion over the
/// policy evaluator.
///
/// A scenario names a `principal`, a `capability`, a synthetic target model
/// (its attributes spelled out inline), and the `expect`ed effect. The
/// `rocky policy test` runner constructs a
/// [`crate::policy::ModelAttributes`] from these fields *verbatim* — the same
/// value the evaluator receives at a real enforcement seam — feeds it to
/// [`crate::policy::evaluate`], and asserts the resolved effect equals
/// `expect`. Because the attributes are declared, not compiled, a scenario is
/// stable regardless of the current project graph: it pins the *policy's*
/// behaviour, which is exactly what a policy edit must not silently change.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct PolicyTest {
    /// Human-readable name for the scenario, echoed in the pass/fail report.
    pub name: String,
    /// The principal attempting the action.
    pub principal: PolicyPrincipal,
    /// The capability being attempted.
    pub capability: PolicyCapability,
    /// The effect the evaluator must resolve for this scenario. A mismatch
    /// fails the scenario (and the `rocky policy test` run).
    pub expect: PolicyEffect,
    /// Synthetic model name, matched against rule `scope.models` globs.
    /// Empty (the default) matches no name-scoped rule — only `any`/attribute
    /// rules apply.
    #[serde(default)]
    pub model: String,
    /// Synthetic model-level tags (matched against rule `scope.tags`).
    #[serde(default)]
    pub tags: std::collections::BTreeMap<String, String>,
    /// Synthetic column classifications present on the model (matched against
    /// `scope.classifications` / `scope.exclude_classifications`).
    #[serde(default)]
    pub classifications: Vec<String>,
    /// Whether the synthetic model sits behind a contract (matched against
    /// `scope.contracted`).
    #[serde(default)]
    pub contracted: bool,
    /// Synthetic medallion/semantic layer (matched against `scope.layer`).
    /// When omitted, the runner derives it from `tags["layer"]`, mirroring how
    /// a real enforcement seam reads the model's `layer` tag — so a
    /// `tags = { layer = ... }` scenario matches a `scope.layer` rule without
    /// restating the value. An explicit value here always wins.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub layer: Option<String>,
    /// Synthetic direct downstream count. Informational — the
    /// `max_downstreams` ceiling reads `reachable_downstreams`.
    #[serde(default)]
    pub downstreams: u64,
    /// Synthetic transitive blast radius, compared against a rule's
    /// `max_downstreams` ceiling. Omit (the default `null`) to model an
    /// **uncomputable** blast radius — the ceiling then fails closed, exactly
    /// as at a real seam where the graph did not compile.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reachable_downstreams: Option<u64>,
}

/// The `[fulfill]` block: the fulfillment loop's driver and briefs.
///
/// Consumed by `rocky fulfill` (the `rocky-fulfill` crate). The engine's
/// deterministic verbs never read it.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct FulfillConfig {
    /// Directory of brief overrides (`elicitation.md`, `drafting.md`,
    /// `repair.md`, `data-repair.md`). A file present there replaces the
    /// compiled default
    /// of the same name; absent files fall back. Must be a plain
    /// RELATIVE path inside the project — the loop resolves it through
    /// the staged commit's containment primitive, so an absolute path,
    /// a `..` traversal, or a symlinked-ancestor escape is refused, and
    /// every loaded brief is validated before any dispatch: an override
    /// may not name ANY tool outside the worker profile (nor the word
    /// `apply`), with no quoting exception — the compiled defaults
    /// carry the sanctioned prohibition wording.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub briefs_dir: Option<PathBuf>,
    /// The agent driver. `rocky fulfill` refuses to dispatch worker
    /// tasks until one is configured.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub driver: Option<FulfillDriverConfig>,
    /// Refuse, instead of running on DuckDB, each fixture `[[test]]` of the
    /// product's model when the model's target warehouse is not DuckDB
    /// alone. A refused test fails verification. Same rule as
    /// `rocky test --strict-dialect`. Off by default.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub strict_dialect: bool,
}

/// `[fulfill.driver]` — one frozen tagged shape.
///
/// ```toml
/// [fulfill.driver]
/// type = "subprocess"                       # | "replay"
/// command = ["claude", "-p", "{brief}"]     # subprocess only
/// env_allow = ["ANTHROPIC_API_KEY"]
/// timeout_seconds = 900
/// kill_grace_seconds = 30
/// # type = "replay":
/// # session = "replay/session.json"
/// ```
///
/// Bring-your-own-model: the command template is the whole integration —
/// no LLM SDK enters the workspace.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum FulfillDriverConfig {
    /// Spawn the configured agent command in its own process group; the
    /// whole group is killed at task end (and on timeout).
    Subprocess {
        /// The agent command template. Exactly one argument must carry
        /// the `{brief}` placeholder, replaced with the rendered brief.
        command: Vec<String>,
        /// Environment variables the worker may inherit. Everything else
        /// is cleared. Empty = the worker gets an empty environment.
        #[serde(default)]
        env_allow: Vec<String>,
        /// Wall-clock budget for one task; on elapse the group receives
        /// SIGTERM, then SIGKILL after the kill grace.
        #[serde(default = "default_fulfill_timeout_seconds")]
        timeout_seconds: u64,
        /// Grace between the group SIGTERM and the group SIGKILL.
        #[serde(default = "default_fulfill_kill_grace_seconds")]
        kill_grace_seconds: u64,
    },
    /// Execute a recorded session against the worker-profile MCP server —
    /// deterministic and credential-free (the CI lane).
    Replay {
        /// The recorded session file, relative to the project root.
        session: PathBuf,
    },
}

/// Default `[fulfill.driver] timeout_seconds`.
fn default_fulfill_timeout_seconds() -> u64 {
    900
}

/// Default `[fulfill.driver] kill_grace_seconds`.
fn default_fulfill_kill_grace_seconds() -> u64 {
    30
}

/// The `[policy]` block: agent-authority policy for this project.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct PolicyConfig {
    /// Schema version. Must be `1`.
    pub version: u32,
    /// Effect for an `agent` on a mutating capability when no rule matches.
    /// Defaults to `require_review` (the safe posture).
    #[serde(default)]
    pub default_agent_effect: PolicyEffect,
    /// Ordered list of rules. Evaluated as a set (order only breaks final
    /// ties); see [`crate::policy::evaluate`].
    #[serde(default, rename = "rules")]
    pub rules: Vec<PolicyRule>,
    /// Scenario assertions run by `rocky policy test`. Each pins the effect
    /// the evaluator must resolve for a `(principal, capability, target)`
    /// triple, so a policy edit that would silently open a hole fails CI.
    /// Never read by any enforcement path — purely a testing surface.
    #[serde(default, rename = "tests", skip_serializing_if = "Vec::is_empty")]
    pub tests: Vec<PolicyTest>,
    /// Set only by the `rocky run --branch` gate, never by config: an agent
    /// with no matching rule is allowed instead of falling to
    /// `default_agent_effect`, so only an explicit rule governs a run that
    /// writes branch schemas (#2610). Not part of the `[policy]` surface.
    #[serde(skip)]
    #[schemars(skip)]
    pub waive_default_posture: bool,
}

impl PolicyConfig {
    /// The default posture applied when no `[policy]` block is present:
    /// version 1, agents on mutating actions require review, no rules.
    pub fn default_posture() -> Self {
        PolicyConfig {
            version: 1,
            default_agent_effect: PolicyEffect::RequireReview,
            rules: Vec::new(),
            tests: Vec::new(),
            waive_default_posture: false,
        }
    }
}

/// Validates the `[policy]` block: `version` must be 1, and every rule's
/// scope must be well-formed (`any = true` is mutually exclusive with all
/// other scope keys; a scope with neither `any` nor any real predicate is
/// rejected). Returns every problem found.
pub fn validate_policy(config: &RockyConfig) -> Vec<ConfigError> {
    let mut errors = Vec::new();
    let Some(policy) = &config.policy else {
        return errors;
    };
    if policy.version != 1 {
        errors.push(ConfigError::PolicyUnsupportedVersion {
            version: policy.version,
        });
    }
    for (idx, rule) in policy.rules.iter().enumerate() {
        let has_real = rule.scope.has_real_predicate();
        if rule.scope.any && has_real {
            errors.push(ConfigError::PolicyScopeAnyConflict { rule_index: idx });
        }
        if !rule.scope.any && !has_real {
            errors.push(ConfigError::PolicyScopeEmpty { rule_index: idx });
        }
        if rule.capability == PolicyCapability::Run && !rule.verify_after.is_empty() {
            errors.push(ConfigError::PolicyRunVerifyAfter { rule_index: idx });
        }
        if let Some(budget) = &rule.autonomy_budget {
            if budget.failures == 0 {
                errors.push(ConfigError::PolicyBudgetZeroFailures { rule_index: idx });
            }
            if parse_window_duration(budget.window.expose()).is_none() {
                errors.push(ConfigError::PolicyBudgetInvalidWindow {
                    rule_index: idx,
                    window: budget.window.clone(),
                });
            }
        }
    }
    errors
}

/// Is `label` a well-formed region label: `^[a-z0-9][a-z0-9-]*$`?
fn is_well_formed_region(label: &str) -> bool {
    let mut chars = label.chars();
    let Some(first) = chars.next() else {
        return false;
    };
    let ok = |c: char| c.is_ascii_lowercase() || c.is_ascii_digit();
    ok(first) && chars.all(|c| ok(c) || c == '-')
}

/// Every `region` slot in the config, with its dotted key path:
/// `(field, label)`. Pipeline sources and targets first, then `[ai]`.
fn region_slots(config: &RockyConfig) -> Vec<(String, Option<&str>)> {
    let mut slots = Vec::new();
    for (name, pipeline) in &config.pipelines {
        if let Some(source) = pipeline.source_region() {
            slots.push((format!("pipeline.{name}.source.region"), source));
        }
        slots.push((
            format!("pipeline.{name}.target.region"),
            pipeline.target_region(),
        ));
    }
    slots.push(("ai.region".to_string(), config.ai.region.as_deref()));
    slots
}

/// Validates every `region` label and `[residency]`.
///
/// - A set label must be well-formed (`^[a-z0-9][a-z0-9-]*$`), whether or not
///   `enforce` is on: [`ConfigError::ResidencyRegionMalformed`]. Rocky does
///   not normalize labels, so `"EU"` is refused rather than read as `"eu"`.
/// - With `[residency] enforce = true`, every pipeline source block, every
///   pipeline target block and `[ai]` must carry a non-empty label:
///   [`ConfigError::ResidencyRegionMissing`]. A blank label under `enforce`
///   is reported as missing, not malformed.
///
/// - A replication or snapshot pipeline whose source and target labels are
///   both set and differ is refused, whether or not `enforce` is on, unless
///   `[residency] allow` lists that `{ from, to }` direction:
///   [`ConfigError::ResidencyCrossRegion`] (V061).
///
/// A load pipeline has no source block (it reads `source_dir`), so only its
/// target is checked.
///
/// Errors come in this order: label shape and missing labels, then the
/// `allow` labels, then cross-region pipelines. The fail-fast load reports
/// the first one.
pub fn validate_residency(config: &RockyConfig) -> Vec<ConfigError> {
    let enforce = config.residency.as_ref().is_some_and(|r| r.enforce);
    let mut errors = Vec::new();
    for (field, label) in region_slots(config) {
        match label {
            Some(label) if enforce && label.trim().is_empty() => {
                errors.push(ConfigError::ResidencyRegionMissing { field });
            }
            Some(label) if !is_well_formed_region(label) => {
                errors.push(ConfigError::ResidencyRegionMalformed {
                    field,
                    value: label.to_string(),
                });
            }
            Some(_) => {}
            None if enforce => errors.push(ConfigError::ResidencyRegionMissing { field }),
            None => {}
        }
    }
    let allow = config
        .residency
        .as_ref()
        .map_or(&[][..], |r| r.allow.as_slice());
    for (i, entry) in allow.iter().enumerate() {
        for (end, label) in [("from", &entry.from), ("to", &entry.to)] {
            if !is_well_formed_region(label) {
                errors.push(ConfigError::ResidencyRegionMalformed {
                    field: format!("residency.allow[{i}].{end}"),
                    value: label.clone(),
                });
            }
        }
    }
    errors.extend(
        cross_region_edges(config)
            .into_iter()
            .filter_map(|(pipeline, from, to)| {
                let allowed = allow.iter().any(|a| a.from == from && a.to == to);
                (!allowed).then(|| ConfigError::ResidencyCrossRegion {
                    pipeline: pipeline.clone(),
                    from: from.to_string(),
                    to: to.to_string(),
                })
            }),
    );
    errors
}

/// One item an AI request carries from the warehouse, and its region.
///
/// Built by the AI callers and judged by [`check_ai_residency`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AiDataRegion {
    /// What the item is, for the refusal message, e.g. "model `orders`".
    pub data: String,
    /// Its region label. `None` when Rocky knows no region for it.
    pub region: Option<String>,
}

/// May an AI request that carries `data` go to the `[ai]` endpoint?
///
/// The same rule as V061, with the AI endpoint as the target:
///
/// ```text
///   data region   ai.region   enforce   result
///   "eu"          "eu"        any       ok
///   "eu"          "us"        any       V062 unless allow { from = "eu", to = "us" }
///   none          any         true      V062 (unknown region)
///   any           none        true      V060 (ai.region missing)
///   none or any   none / any  false     ok when either side has no label
/// ```
///
/// `config` is `None` for a project with no `rocky.toml`: nothing carries a
/// label, so nothing is refused. Returns the first refusal, in `data` order.
/// Call it before any request is sent.
pub fn check_ai_residency(
    config: Option<&RockyConfig>,
    data: &[AiDataRegion],
) -> Result<(), ConfigError> {
    let Some(config) = config else {
        return Ok(());
    };
    let enforce = config.residency.as_ref().is_some_and(|r| r.enforce);
    let allow = config
        .residency
        .as_ref()
        .map_or(&[][..], |r| r.allow.as_slice());
    let ai_region = config.ai.region.as_deref().filter(|r| !r.trim().is_empty());
    for item in data {
        let region = item.region.as_deref().filter(|r| !r.trim().is_empty());
        match (region, ai_region) {
            (Some(from), Some(to)) => {
                let allowed = from == to || allow.iter().any(|a| a.from == from && a.to == to);
                if !allowed {
                    return Err(ConfigError::ResidencyAiCrossRegion {
                        data: item.data.clone(),
                        from: from.to_string(),
                        to: to.to_string(),
                    });
                }
            }
            (None, _) if enforce => {
                return Err(ConfigError::ResidencyAiRegionUnknown {
                    data: item.data.clone(),
                });
            }
            (_, None) if enforce => {
                return Err(ConfigError::ResidencyRegionMissing {
                    field: "ai.region".to_string(),
                });
            }
            (None, _) | (_, None) => {}
        }
    }
    Ok(())
}

/// Every pipeline region label that an AI request could not carry to the
/// `[ai]` endpoint: the label differs from `[ai] region` and `[residency]
/// allow` lists no such direction. One [`ConfigError::ResidencyAiCrossRegion`]
/// per pipeline source or target block.
///
/// `rocky validate` reports these as warnings, a hint and not a load error.
/// An AI request that carried data with such a label would be refused, but
/// this does not check that any AI feature carries that data, or that the
/// project ever makes an AI request. The refusal itself is
/// [`check_ai_residency`], when the AI client is built.
pub fn ai_cross_region_labels(config: &RockyConfig) -> Vec<ConfigError> {
    let mut out = Vec::new();
    for (name, pipeline) in &config.pipelines {
        let mut slots = Vec::new();
        if let Some(source) = pipeline.source_region() {
            slots.push(("source", source));
        }
        slots.push(("target", pipeline.target_region()));
        for (end, region) in slots {
            let Some(region) = region.filter(|r| is_well_formed_region(r)) else {
                continue;
            };
            let item = AiDataRegion {
                data: format!("data of `pipeline.{name}.{end}`"),
                region: Some(region.to_string()),
            };
            // Only the cross-region case: an unknown region under `enforce`
            // is already a V060 load error.
            if let Err(e @ ConfigError::ResidencyAiCrossRegion { .. }) =
                check_ai_residency(Some(config), std::slice::from_ref(&item))
            {
                out.push(e);
            }
        }
    }
    out
}

/// Every pipeline whose source and target both carry a well-formed region
/// label, and the labels differ: `(pipeline, source region, target region)`.
///
/// Only replication and snapshot pipelines have a source block. The SQL
/// inputs of a transformation, the `tables` of a quality pipeline, a load
/// pipeline's `source_dir` and a Fivetran `source.discovery` carry no region,
/// so they form no edge here. Neither does a pipeline-level `depends_on`: it
/// orders pipelines and does not say what one reads from another. A
/// malformed label forms no edge; it is already a V060 error.
fn cross_region_edges(config: &RockyConfig) -> Vec<(&String, &str, &str)> {
    config
        .pipelines
        .iter()
        .filter_map(|(name, pipeline)| {
            let from = pipeline
                .source_region()?
                .filter(|r| is_well_formed_region(r))?;
            let to = pipeline
                .target_region()
                .filter(|r| is_well_formed_region(r))?;
            (from != to).then_some((name, from, to))
        })
        .collect()
}

/// Validate that every `[cost]` price is finite and not negative.
pub fn validate_cost_prices(config: &RockyConfig) -> Vec<ConfigError> {
    let cost = &config.cost;
    let prices = [
        ("storage_cost_per_gb_month", cost.storage_cost_per_gb_month),
        ("compute_cost_per_dbu", cost.compute_cost_per_dbu),
        (
            "compute_cost_per_machine_hour",
            cost.compute_cost_per_machine_hour,
        ),
        (
            "cross_region_transfer_cost_per_gb",
            cost.cross_region_transfer_cost_per_gb,
        ),
        (
            "ai_cost_per_million_tokens",
            cost.ai_cost_per_million_tokens,
        ),
    ];
    prices
        .into_iter()
        .filter_map(|(key, value)| Some((key, value?)))
        .filter(|(_, value)| !value.is_finite() || *value < 0.0)
        .map(|(key, value)| ConfigError::CostPriceInvalid { key, value })
        .collect()
}

/// Validate that every `[product_budget.<name>]` limit is finite and not
/// negative.
pub fn validate_product_budget_limits(config: &RockyConfig) -> Vec<ConfigError> {
    let mut errors = Vec::new();
    for (product, budget) in &config.product_budget {
        for (key, value) in [
            ("max_compute_hours", budget.max_compute_hours),
            ("max_storage_gb_month", budget.max_storage_gb_month),
            ("max_usd", budget.max_usd),
        ] {
            if let Some(value) = value
                && (!value.is_finite() || value < 0.0)
            {
                errors.push(ConfigError::ProductBudgetLimitInvalid {
                    product: product.clone(),
                    key,
                    value,
                });
            }
        }
    }
    errors
}

/// Discovery adapter types that report sync state and can start a sync:
/// `[...discovery.sync] wait = true` and `trigger = true` work only on these.
pub const SYNC_STATE_ADAPTER_TYPES: &[&str] = &["fivetran", "airbyte"];

/// Product name for an adapter type in a validation message.
fn sync_vendor_name(adapter_type: &str) -> &str {
    match adapter_type {
        "fivetran" => "Fivetran",
        "airbyte" => "Airbyte",
        other => other,
    }
}

/// Validate every `[pipeline.<name>.source.discovery.sync]` table.
///
/// - `poll_interval_secs` is at least [`MIN_SYNC_POLL_INTERVAL_SECS`].
/// - `wait_timeout_secs` is above zero and at most half of
///   `[state.idempotency] in_flight_ttl_hours`. Past that, another run's
///   sweep could reap this run's idempotency claim while it still waits.
/// - `wait = true` needs a Fivetran or Airbyte discovery adapter
///   ([`SYNC_STATE_ADAPTER_TYPES`]). No other known adapter reports sync
///   state, so the key would do nothing.
///
/// - `trigger = true` needs `wait = true` (Rocky starts a sync only to wait
///   for it) and `allow_sync_trigger = true` on the discovery adapter (the
///   credential owner's opt-in).
///
/// Apart from the `trigger` rules, only a table with `wait = true` is checked:
/// with `wait = false` the other keys are inert.
pub fn validate_source_sync(config: &RockyConfig) -> Vec<ConfigError> {
    let mut errors = Vec::new();
    let ttl_secs = u64::from(config.state.idempotency.in_flight_ttl_hours) * 3600;
    for (name, pipeline) in &config.pipelines {
        let PipelineConfig::Replication(replication) = pipeline else {
            continue;
        };
        let Some(disc) = &replication.source.discovery else {
            continue;
        };
        let Some(table) = disc.sync.as_ref() else {
            continue;
        };
        let mut refuse = |reason: String| {
            errors.push(ConfigError::SourceSyncInvalid {
                pipeline: name.clone(),
                reason,
            });
        };
        if table.trigger {
            if !table.wait {
                refuse(
                    "trigger = true needs wait = true: Rocky starts a sync only to wait for it"
                        .to_string(),
                );
            }
            if let Some(adapter) = config.adapters.get(&disc.adapter)
                && SYNC_STATE_ADAPTER_TYPES.contains(&adapter.adapter_type.as_str())
                && !adapter.allow_sync_trigger
            {
                refuse(format!(
                    "trigger = true needs allow_sync_trigger = true on [adapter.{}]: the owner \
                     of the {} key has to allow Rocky to start syncs",
                    disc.adapter,
                    sync_vendor_name(&adapter.adapter_type)
                ));
            }
        }
        if !table.wait {
            continue;
        }
        let sync = table;
        if sync.poll_interval_secs < MIN_SYNC_POLL_INTERVAL_SECS {
            refuse(format!(
                "poll_interval_secs = {} is too low: use {MIN_SYNC_POLL_INTERVAL_SECS} or more",
                sync.poll_interval_secs
            ));
        }
        if sync.wait_timeout_secs == 0 {
            refuse("wait_timeout_secs = 0 would fail every run: use 1 or more".to_string());
        }
        if sync.wait_timeout_secs > ttl_secs / 2 {
            refuse(format!(
                "wait_timeout_secs = {} is more than half of [state.idempotency] \
                 in_flight_ttl_hours = {} ({} s). Another run could reap this run's \
                 idempotency claim while it waits. Lower wait_timeout_secs to {} or less, \
                 or raise in_flight_ttl_hours",
                sync.wait_timeout_secs,
                config.state.idempotency.in_flight_ttl_hours,
                ttl_secs,
                ttl_secs / 2
            ));
        }
        // A known adapter type outside SYNC_STATE_ADAPTER_TYPES never reports
        // sync state, so the key would do nothing. An unknown type is left to
        // `validate_adapter_kinds` and the registry, which refuse it already.
        if let Some(adapter) = config.adapters.get(&disc.adapter)
            && !SYNC_STATE_ADAPTER_TYPES.contains(&adapter.adapter_type.as_str())
            && crate::adapter_capability::capability_for(&adapter.adapter_type).is_some()
        {
            refuse(format!(
                "wait = true needs a fivetran or airbyte discovery adapter, but adapter '{}' \
                 is type '{}'",
                disc.adapter, adapter.adapter_type
            ));
        }
    }
    errors
}

/// Validate the `[state] freeze_marker_writes` flag against the backend.
///
/// Enabling marker writes on a backend with no durable object tier (`local`,
/// `valkey`-only) is a **hard error**, not a silent no-op: the flag promises
/// kill-switch durability those backends cannot deliver, and a freeze that
/// reports success without writing a durable marker would be a false sense of
/// engagement. Mirrors the `[gc] physical_delete` fail-loud posture.
pub fn validate_freeze_marker_writes(config: &RockyConfig) -> Vec<ConfigError> {
    let mut errors = Vec::new();
    if config.state.freeze_marker_writes
        && matches!(
            config.state.backend,
            StateBackend::Local | StateBackend::Valkey
        )
    {
        errors.push(ConfigError::StateFreezeMarkerWritesUnsupportedBackend {
            backend: config.state.backend.to_string().into(),
        });
    }
    errors
}

/// Check names that are ALWAYS taken, which a user assertion or custom check
/// may not use.
///
/// Dagster maps every character outside `[A-Za-z0-9_]` to `_`
/// (`sanitize_check_name`), then keys results by
/// `(asset_key, sanitized_name)`. On collision the FIRST spec wins and the
/// later one is dropped with only a log line (`component.py::_add`), so the
/// user-visible symptom is a check that silently vanishes rather than an
/// error.
///
/// Compared AFTER the same sanitization, so `quarantine:compile`,
/// `quarantine_compile` and `quarantine.compile` are all refused — checking
/// the raw string would miss the spellings that collide only once mapped.
///
/// **Only unconditional names belong here.** Dagster declares several check
/// specs conditionally, and reserving one of those refuses a name the user
/// could legitimately have used:
///
/// | name | declared when | so |
/// |---|---|---|
/// | `row_count`, `column_match`, `row_count_anomaly` | always | reserved here |
/// | `freshness` | the pipeline declares `[checks.freshness]` | reserved per-pipeline below, not here |
/// | `compliance_exception` | the component opts into `surface_compliance` | NOT reserved — the engine cannot see that flag |
/// | the three `contract_*` names | a matching contract rule kind is declared | NOT reserved — ownership is per-asset, see #1941 |
///
/// A first version of this list reserved all nine unconditionally. That was a
/// FALSE REFUSAL: a project not using contracts or compliance would have been
/// refused a name nothing else was using. Refusing a legitimate name breaks a
/// working project, which is worse than the collision it was guarding.
const RESERVED_CHECK_NAMES: &[&str] = &[
    // engine
    "quarantine:compile",
    "quarantine:execute",
    // dagster checks declared on every asset, unconditionally
    // (`component.py::DEFAULT_CHECK_NAMES`, minus the conditional freshness)
    "row_count",
    "column_match",
    "row_count_anomaly",
];

/// Reserved only for a pipeline that declares `[checks.freshness]`.
///
/// Dagster skips the `freshness` spec when the pipeline has no freshness
/// config (`component.py`, the `declare_freshness` guard), so the name is
/// free in a project that does not use it.
const FRESHNESS_CHECK_NAME: &str = "freshness";

/// Every non-alphanumeric character mapped to `_` — the same shape
/// `dagster_rocky.contracts.sanitize_check_name` produces. Case is
/// PRESERVED, matching the Python side.
fn sanitized_check_name(name: &str) -> String {
    name.chars()
        .map(|c| if c.is_ascii_alphanumeric() { c } else { '_' })
        .collect()
}

/// Which check-name producer resolved a [`ResolvedCheckName`]. Mirrors the
/// `kind` tag `rocky_cli::output::ResolvedCheckNameOutput` puts on the wire
/// (`"custom" | "null_rate" | "assertion" | "cross_source_overlap"`) — kept
/// as a typed enum here so the two collision guards below can match on it
/// without re-parsing a string.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CheckNameKind {
    Custom,
    NullRate,
    Assertion,
    CrossSourceOverlap,
}

impl CheckNameKind {
    /// The wire-format tag. Must byte-match `ResolvedCheckNameOutput.kind`
    /// in `rocky-cli/src/output.rs` — that projection now builds its list
    /// by mapping over [`resolved_check_names_for_table`]'s output.
    pub fn as_str(self) -> &'static str {
        match self {
            CheckNameKind::Custom => "custom",
            CheckNameKind::NullRate => "null_rate",
            CheckNameKind::Assertion => "assertion",
            CheckNameKind::CrossSourceOverlap => "cross_source_overlap",
        }
    }
}

/// A single check name a pipeline will emit as `CheckResult.name`, plus the
/// producer that resolved it. The un-sanitized, byte-exact name — sanitizing
/// is [`resolved_check_name_collisions`]'s job, not this one's, so a caller
/// that wants the raw resolved set (e.g. `rocky discover`'s projection) gets
/// it untouched.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedCheckName {
    pub name: String,
    pub kind: CheckNameKind,
    /// `true` for a name whose existence depends on runtime-discovered
    /// siblings (`cross_source_overlap`) and so may not be emitted on every
    /// run. Mirrors `ResolvedCheckNameOutput.candidate`.
    pub candidate: bool,
    /// Disambiguates two entries whose `name` is byte-identical — chiefly
    /// two UNNAMED assertions on the same table, same test kind, same (or
    /// absent) column: `resolved_name()` synthesizes the same
    /// `"{kind}:{column}"` for both (e.g. two unnamed `expression`
    /// assertions both produce `"expression:-"`), so without this a
    /// collision message naming both sides would print the identical
    /// string twice, telling the author nothing about WHICH two assertions
    /// collide. Populated only for [`CheckNameKind::Assertion`] — its
    /// 1-based position among the table's own `[[checks.assertions]]`
    /// entries, e.g. `"assertion #2 for table"`. Internal only; not part
    /// of any JSON output — `rocky-cli`'s `ResolvedCheckNameOutput`
    /// projection reads only `name`/`kind`/`candidate` and ignores this
    /// field, so adding it here does not touch the wire schema.
    pub detail: Option<String>,
}

/// Custom-check and `null_rate` names, independent of any specific table.
///
/// `[[checks.custom]]` has no `table` field — `run.rs` runs every custom
/// check against every materialized table — and `NullRateConfig.columns` is
/// a flat, un-scoped list, not chosen per table. A collision between two
/// names drawn from these two producers therefore collides on EVERY table
/// the pipeline touches, which is what lets [`validate_checks`] catch it at
/// config load, before discovery has run and before anything is
/// materialized (#1941).
fn table_independent_check_names(
    cfg: &ChecksConfig,
    executed_kinds: &[crate::checks::CheckKind],
) -> Vec<ResolvedCheckName> {
    use crate::checks::CheckKind;
    let runs = |k: CheckKind| executed_kinds.contains(&k);
    let mut names = Vec::new();

    if runs(CheckKind::Custom) {
        for custom in &cfg.custom {
            names.push(ResolvedCheckName {
                name: custom.name.clone(),
                kind: CheckNameKind::Custom,
                candidate: false,
                detail: None,
            });
        }
    }

    if runs(CheckKind::NullRate)
        && let Some(nr) = cfg.null_rate.as_ref()
    {
        for col in &nr.columns {
            names.push(ResolvedCheckName {
                name: crate::checks::null_rate_check_name(col),
                kind: CheckNameKind::NullRate,
                candidate: false,
                detail: None,
            });
        }
    }

    names
}

/// Every check name a single `table` will emit under `cfg`, given the check
/// kinds this pipeline type actually executes (see
/// [`PipelineConfig::executed_check_kinds`]) and the `source_type` this
/// table was discovered under — one entry per occurrence, so a table
/// discovered under the same source type twice (a sibling pair) has that
/// source type twice in `sibling_source_types`.
///
/// This is the single derivation `rocky discover`'s `ChecksConfigOutput`
/// projection (`rocky-cli/src/output.rs`) and the pre-run collision guards
/// (here and in `rocky-cli/src/commands/run.rs`) all call, so none of them
/// can enumerate a different set of names for the same config (#1941). It
/// covers all four producers: every custom check (table-independent),
/// `null_rate_check_name(col)` per configured `null_rate` column
/// (table-independent), `assertion.resolved_name()` for every assertion
/// targeting `table` (covers UNNAMED assertions — their synthesized name is
/// exactly as collision-prone as an explicit one), and the
/// `cross_source_overlap` name when `table` has ≥2 siblings under the same
/// source type.
///
/// Returns the RAW resolved names — no sanitizing, no deduplication. A
/// caller that wants to know whether two of them collide calls
/// [`resolved_check_name_collisions`] on the result; silently deduplicating
/// here would hide the exact collision this function exists to make
/// visible (#1941).
pub fn resolved_check_names_for_table(
    cfg: &ChecksConfig,
    executed_kinds: &[crate::checks::CheckKind],
    table: &str,
    sibling_source_types: &[String],
) -> Vec<ResolvedCheckName> {
    use crate::checks::CheckKind;
    let runs = |k: CheckKind| executed_kinds.contains(&k);
    let mut names = table_independent_check_names(cfg, executed_kinds);

    if runs(CheckKind::Assertions) {
        for (idx, assertion) in cfg
            .assertions
            .iter()
            .filter(|a| a.table == table)
            .enumerate()
        {
            names.push(ResolvedCheckName {
                name: assertion.resolved_name(),
                kind: CheckNameKind::Assertion,
                candidate: false,
                // 1-based, and scoped to THIS table's own assertions (not
                // a global index into `cfg.assertions`) — see the doc
                // comment on `ResolvedCheckName::detail`.
                detail: Some(format!("assertion #{} for table {table:?}", idx + 1)),
            });
        }
    }

    if runs(CheckKind::CrossSourceOverlap) && cfg.cross_source_overlap.is_some() {
        let mut counts: std::collections::BTreeMap<&str, usize> = std::collections::BTreeMap::new();
        for source_type in sibling_source_types {
            *counts.entry(source_type.as_str()).or_default() += 1;
        }
        for (source_type, n) in counts {
            if n >= 2 {
                names.push(ResolvedCheckName {
                    name: crate::checks::cross_source_overlap_name(source_type, table),
                    kind: CheckNameKind::CrossSourceOverlap,
                    candidate: true,
                    detail: None,
                });
            }
        }
    }

    names
}

/// Every pair in `names` whose entries sanitize to the same Dagster check
/// name, alongside that shared sanitized name — in encounter order, first
/// occurrence kept as the "earlier" side of each pair. Reports EVERY
/// collision, including a raw exact-name duplicate: the previous resolver
/// (`ChecksConfigOutput::from_engine`, before #1941) silently deduplicated
/// those away, which is the bug this function exists to stop repeating.
pub fn resolved_check_name_collisions(
    names: &[ResolvedCheckName],
) -> Vec<(ResolvedCheckName, ResolvedCheckName, String)> {
    let mut seen: std::collections::BTreeMap<String, ResolvedCheckName> =
        std::collections::BTreeMap::new();
    let mut collisions = Vec::new();
    for n in names {
        let sanitized = sanitized_check_name(&n.name);
        if let Some(existing) = seen.get(&sanitized) {
            collisions.push((existing.clone(), n.clone(), sanitized));
        } else {
            seen.insert(sanitized, n.clone());
        }
    }
    collisions
}

/// `"<kind> \"<name>\""` — one side of a [`ConfigError::DuplicateCheckName`],
/// naming both the resolved name and the producer that resolved it. When
/// `detail` is set (currently only for [`CheckNameKind::Assertion`]) it is
/// appended in parentheses, so two unnamed assertions that synthesize the
/// SAME name (e.g. two unnamed `expression` assertions both producing
/// `"expression:-"`) still read as two distinguishable sides rather than
/// the identical string twice.
fn describe_resolved_check_name(n: &ResolvedCheckName) -> String {
    match &n.detail {
        Some(detail) => format!("{} {:?} ({detail})", n.kind.as_str(), n.name),
        None => format!("{} {:?}", n.kind.as_str(), n.name),
    }
}

/// Refuse a `metadata_columns[].value` that is not one parseable SQL
/// expression calling only allowlisted scalar functions.
///
/// The value is spliced raw into the SELECT by each dialect's
/// `select_clause`, behind only a statement-terminator scan. Five dialects
/// render it, and not identically — Snowflake uses `value::TYPE` where the
/// others use `CAST(value AS TYPE)`.
///
/// Checked here, at config load, rather than at the three splice sites:
/// `rocky-ir` has no dialect, so the check cannot live with the
/// `MetadataColumn` constructor, and three dialect-side copies would drift.
///
/// The dialect is the one for the pipeline's TARGET adapter, since that is
/// the warehouse the expression is sent to. An adapter this config does not
/// declare is skipped — `validate_adapter_kinds` reports that — and an
/// adapter type with no specific dialect falls back to generic.
pub fn validate_metadata_columns(config: &RockyConfig) -> Vec<ConfigError> {
    let mut errors = Vec::new();
    for (pipeline_name, pipeline) in &config.pipelines {
        let PipelineConfig::Replication(replication) = pipeline else {
            continue;
        };
        if replication.metadata_columns.is_empty() {
            continue;
        }
        let adapter_type = config
            .adapters
            .get(&replication.target.adapter)
            .map_or("generic", |a| a.adapter_type.as_str());
        let dialect = rocky_sql::check_expression::dialect_for(adapter_type);
        for mc in &replication.metadata_columns {
            if let Err(e) = rocky_sql::check_expression::validate_check_expression(
                "metadata_columns[].value",
                &mc.value,
                dialect.as_ref(),
                // A value projected into the SELECT list, rendered once per
                // statement. Volatile is the ordinary case here —
                // `_loaded_at = current_timestamp()` is the reason metadata
                // columns exist.
                rocky_sql::check_expression::ExpressionUse::ScalarProjection,
            ) {
                errors.push(ConfigError::MetadataColumnValueRefused {
                    pipeline: pipeline_name.clone().into(),
                    column: mc.name.clone().into(),
                    reason: e.to_string().into(),
                });
            }
        }
    }
    errors
}

/// Every pipeline's `checks.anomaly_threshold_pct` must be a finite number
/// (#1816). TOML parses `nan`, `inf` and `-inf` into an `f64` without
/// complaint, and `detect_anomaly` cannot compare against any of them: NaN
/// fails both `> 0` and `<= 0`, so it fell through to "within normal range"
/// with detection silently off; `inf` is never exceeded. Rejected here, at
/// load, so the run never starts with detection off by accident. Zero and
/// negative values are the documented off switch and stay accepted.
pub fn validate_checks(config: &RockyConfig) -> Vec<ConfigError> {
    let mut errors = Vec::new();
    for (name, pipeline) in &config.pipelines {
        let threshold = pipeline.checks().anomaly_threshold_pct;
        if !threshold.is_finite() {
            errors.push(ConfigError::ChecksAnomalyThresholdNotFinite {
                pipeline: name.clone().into(),
                value: threshold.to_string().into(),
            });
        }
        // EVERY user-nameable check, not just assertions. A custom check
        // carries an arbitrary name too, and it reaches the same dagster
        // keying — the first version of this guard walked assertions alone
        // and left the collision it exists to stop wide open.
        let named: Vec<(String, String)> = pipeline
            .checks()
            .assertions
            .iter()
            .filter_map(|a| a.name.as_deref().map(|n| (a.table.clone(), n.to_string())))
            .chain(
                pipeline
                    .checks()
                    .custom
                    .iter()
                    .map(|c| (name.clone(), c.name.clone())),
            )
            .collect();
        for (table, declared) in named {
            let declared = declared.as_str();
            let sanitized = sanitized_check_name(declared);
            let conditional: &[&str] = if pipeline.checks().freshness.is_some() {
                &[FRESHNESS_CHECK_NAME]
            } else {
                &[]
            };
            if let Some(reserved) = RESERVED_CHECK_NAMES
                .iter()
                .chain(conditional.iter())
                .find(|r| sanitized_check_name(r) == sanitized)
            {
                errors.push(ConfigError::ReservedAssertionName {
                    table: table.into(),
                    name: declared.to_string().into(),
                    reserved: (*reserved).to_string().into(),
                });
            }
        }

        // #1941: two check names that sanitize alike collide in Dagster even
        // when NEITHER is a reserved word — the loop above only catches a
        // collision against the fixed list. This is the static half of that
        // guard; the complete per-table check (every producer, on every
        // ACTUALLY discovered table) runs at run start once discovery has
        // run — see `refuse_check_name_collisions` in `rocky-cli`'s
        // `run.rs`.
        let checks = pipeline.checks();
        let executed_kinds = pipeline.executed_check_kinds();

        // Custom checks and `null_rate` columns are table-independent (both
        // run on EVERY materialized table), so a collision between them is
        // real regardless of which tables discovery eventually finds. Caught
        // here, once per pipeline, before discovery has ever run.
        let table_independent = table_independent_check_names(checks, executed_kinds);
        for (a, b, sanitized) in resolved_check_name_collisions(&table_independent) {
            errors.push(ConfigError::DuplicateCheckName {
                pipeline: name.clone().into(),
                source_a: describe_resolved_check_name(&a).into(),
                source_b: describe_resolved_check_name(&b).into(),
                // "checks", not "copies": a quality pipeline runs custom
                // and null_rate checks against tables it never copies —
                // "copies" was replication-specific wording on a sentence
                // that applies to every pipeline type.
                scope: format!("on every table pipeline {name:?} checks").into(),
                sanitized: sanitized.into(),
            });
        }

        // Every table an assertion names is known statically. Custom checks
        // and `null_rate` columns are folded back in here too (via
        // `resolved_check_names_for_table`) so a collision between an
        // assertion and either of them is caught on the tables config
        // already names — only the table-independent pair (both sides
        // custom/null_rate) is skipped, since that pair was already reported
        // once, above, without needing a table at all.
        let mut tables: Vec<&str> = checks.assertions.iter().map(|a| a.table.as_str()).collect();
        tables.sort_unstable();
        tables.dedup();
        for &table in &tables {
            let names = resolved_check_names_for_table(checks, executed_kinds, table, &[]);
            for (a, b, sanitized) in resolved_check_name_collisions(&names) {
                let both_table_independent =
                    matches!(a.kind, CheckNameKind::Custom | CheckNameKind::NullRate)
                        && matches!(b.kind, CheckNameKind::Custom | CheckNameKind::NullRate);
                if both_table_independent {
                    continue;
                }
                errors.push(ConfigError::DuplicateCheckName {
                    pipeline: name.clone().into(),
                    source_a: describe_resolved_check_name(&a).into(),
                    source_b: describe_resolved_check_name(&b).into(),
                    scope: format!("on table {table:?} in pipeline {name:?}").into(),
                    sanitized: sanitized.into(),
                });
            }
        }
    }
    errors
}

impl RockyConfig {
    /// The state namespace `[state] namespacing = "pipeline"` asks for: the
    /// name of the project's only pipeline, when it is a valid namespace.
    /// `None` when namespacing is off, when there is not exactly one
    /// pipeline, or when the name cannot be a file segment. Then the global
    /// state file is used.
    ///
    /// The CLI, `rocky mcp` and `rocky lsp` all derive the config-driven
    /// namespace here, so an AI call recorded by a server lands in the spool
    /// of the store the CLI reads (#2587).
    pub fn state_namespace(&self) -> Option<&str> {
        if self.state.namespacing != StateNamespacing::Pipeline || self.pipelines.len() != 1 {
            return None;
        }
        let name = self.pipelines.keys().next()?.as_str();
        crate::state::validate_namespace(name).ok()
    }

    /// Resolve `[mask]` + `[mask.<env>]` into a flat `classification → strategy`
    /// map for the active environment.
    ///
    /// Resolution order:
    /// 1. All top-level scalar entries (`pii = "hash"`) become defaults.
    /// 2. If `env` is `Some(name)` and a matching `[mask.<name>]` override
    ///    table exists, its entries overlay the defaults (same-key wins).
    ///
    /// When `env` is `None` or no matching override table exists, the
    /// returned map contains only the top-level defaults. Non-matching
    /// override tables are ignored for this env (they may apply to other
    /// envs in the same config).
    pub fn resolve_mask_for_env(
        &self,
        env: Option<&str>,
    ) -> std::collections::BTreeMap<String, rocky_ir::MaskStrategy> {
        let mut out = std::collections::BTreeMap::new();

        // Pass 1: every scalar entry is a workspace-default.
        for (key, entry) in &self.mask {
            if let MaskEntry::Strategy(s) = entry {
                out.insert(key.clone(), *s);
            }
        }

        // Pass 2: if env matches a nested override table, overlay.
        if let Some(env_name) = env
            && let Some(MaskEntry::EnvOverride(overrides)) = self.mask.get(env_name)
        {
            for (k, v) in overrides {
                out.insert(k.clone(), *v);
            }
        }

        out
    }

    /// Flatten the `[role.*]` config into a deterministic `name →
    /// ResolvedRole` map, ready to pass to
    /// [`crate::traits::GovernanceAdapter::reconcile_role_graph`].
    ///
    /// # Errors
    ///
    /// Returns [`crate::role_graph::RoleGraphError`] on cycles, unknown
    /// parents, or unknown permission spellings.
    pub fn role_graph(
        &self,
    ) -> Result<
        std::collections::BTreeMap<String, rocky_ir::ResolvedRole>,
        crate::role_graph::RoleGraphError,
    > {
        crate::role_graph::flatten_role_graph(&self.roles)
    }
}

/// Project-wide dialect portability configuration.
///
/// Lives at the top level because a Rocky project targets one warehouse;
/// per-pipeline overrides aren't supported yet (no demand signal). The
/// `allow` list applies to every model — a per-model override is the
/// `-- rocky-allow: <constructs>` pragma in the model SQL itself, parsed
/// by [`rocky_sql::pragma`].
#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct PortabilityConfig {
    /// Target dialect for the portability lint. When unset, no lint runs
    /// (matches the wave-1 "flag opt-in" behavior). The CLI flag overrides
    /// this if both are present.
    #[serde(default)]
    pub target_dialect: Option<rocky_sql::transpile::Dialect>,

    /// Project-wide allow-list of construct labels (case-insensitive,
    /// matched against `PortabilityIssue::construct`). Useful for blanket
    /// exemptions like `allow = ["QUALIFY"]` when a project standardizes on
    /// a specific extension. For per-model exemptions prefer the
    /// `-- rocky-allow: <construct>` pragma over expanding this list.
    #[serde(default)]
    pub allow: Vec<String>,
}

/// Severity of a `rocky lint` finding. `rocky lint` exits non-zero when it
/// reports at least one `error`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum LintSeverity {
    /// Fails the run (non-zero exit).
    Error,
    /// Reported; does not fail the run.
    Warning,
    /// Reported; does not fail the run.
    Info,
}

/// `[lint]` — style-lint settings for `rocky lint`.
///
/// ```toml
/// [lint]
/// disable = ["S003"]
///
/// [lint.severity]
/// S001 = "error"
/// ```
#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct LintConfig {
    /// Rule codes that do not run, e.g. `["S003", "S004"]`.
    #[serde(default)]
    pub disable: Vec<String>,

    /// Per-rule severity overrides, keyed by rule code. A rule without an
    /// entry keeps its default severity.
    #[serde(default)]
    pub severity: std::collections::BTreeMap<String, LintSeverity>,
}

/// Top-level retry configuration applied across every adapter for this
/// run. See [`RockyConfig::retry`] for the cross-adapter semantics this
/// unlocks.
#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct RunRetryConfig {
    /// Total number of retries allowed across every adapter for this run.
    /// `None` means no cross-adapter cap (each adapter's own
    /// `retry.max_retries_per_run` still applies in isolation).
    #[serde(default)]
    pub max_retries_per_run: Option<u32>,
}

/// Configuration for the AI intent layer (`rocky ai`, `rocky ai-explain`,
/// `rocky ai-sync`, `rocky ai-test`).
///
/// `max_tokens` doubles as:
/// 1. The per-request `max_tokens` cap on the Anthropic Messages API.
/// 2. The cumulative output-token budget across the compile-verify retry
///    loop — when the running total exceeds this value, the loop fail-stops
///    instead of issuing another retry. This bounds the worst-case spend
///    when the LLM produces runaway responses that fail validation.
///
/// The default ([`DEFAULT_AI_MAX_TOKENS`]) preserves Rocky's pre-1.x
/// hard-coded behaviour. Increase for projects that legitimately need
/// longer generations (large model surfaces, verbose tests).
///
/// ```toml
/// [ai]
/// max_tokens = 8192
/// ```
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct AiSection {
    /// Per-request `max_tokens` and cumulative output-token budget across
    /// retries. Default [`DEFAULT_AI_MAX_TOKENS`].
    #[serde(default = "default_ai_max_tokens")]
    pub max_tokens: u32,
    /// Base URL of the Anthropic-compatible API. Default
    /// `https://api.anthropic.com`; the request goes to
    /// `{base_url}/v1/messages`. Must be `https`, except for loopback hosts
    /// (`localhost`, `127.0.0.1`, `::1`). The `ROCKY_AI_BASE_URL`
    /// environment variable is the fallback when this key is unset.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base_url: Option<String>,
    /// Region label of the AI endpoint. See [`ResidencyConfig`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub region: Option<String>,
}

impl Default for AiSection {
    fn default() -> Self {
        Self {
            max_tokens: DEFAULT_AI_MAX_TOKENS,
            base_url: None,
            region: None,
        }
    }
}

/// `[residency]` — data-residency settings.
///
/// A region is a label (`"eu-west-1"`, `"eu"`) set on pipeline sources,
/// pipeline targets and `[ai]`: lowercase letters, digits and hyphens.
///
/// ```toml
/// [residency]
/// enforce = true
/// ```
///
/// With `enforce = true`, [`validate_residency`] requires a non-empty
/// `region` on every pipeline source block, every pipeline target block and
/// `[ai]`.
///
/// Whether or not `enforce` is on, a pipeline whose source and target labels
/// differ is refused (V061) unless `allow` lists that direction.
#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ResidencyConfig {
    /// Require a `region` label on every source, target and `[ai]`.
    #[serde(default)]
    pub enforce: bool,

    /// Cross-region moves that are deliberate. Each entry permits one
    /// direction, from a source region to a target region. Labels compare as
    /// exact text.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub allow: Vec<ResidencyAllow>,
}

/// One permitted cross-region direction in `[residency] allow`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ResidencyAllow {
    /// Region label of the source.
    pub from: String,
    /// Region label of the target.
    pub to: String,
}

/// Default value for [`AiSection::max_tokens`]. Mirrors
/// `rocky_ai::client::DEFAULT_MAX_TOKENS`; duplicated as a `const` here so
/// the schema generator and TOML parser don't need to depend on the AI
/// crate (which would invert the dependency graph).
pub const DEFAULT_AI_MAX_TOKENS: u32 = 4096;

/// Default `max_age_seconds` for [`BranchApprovalConfig`]. 24 hours — long
/// enough for a same-day approve/promote cycle, short enough that an
/// abandoned approval doesn't sit on a stale branch indefinitely.
pub const DEFAULT_APPROVAL_MAX_AGE_SECONDS: u64 = 86400;

/// Default minimum number of valid approvals required when the gate is
/// enabled.
pub const DEFAULT_APPROVAL_MIN_APPROVERS: u32 = 1;

/// Top-level `[branch]` configuration section.
///
/// Currently scopes the optional approval gate consumed by
/// `rocky branch promote`. Default-constructed (no `[branch]` block in
/// `rocky.toml`) leaves the gate disabled — `branch promote` skips the
/// approval loop and behaves like the unguarded baseline.
#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct BranchSection {
    #[serde(default)]
    pub approval: BranchApprovalConfig,
}

/// `[branch.approval]` configuration block.
///
/// Defaults are deliberately permissive — a project that doesn't add the
/// section keeps the v0 `branch promote` behaviour. Flipping
/// `required = true` opts in to the gate; the rest of the knobs tune the
/// strictness once the gate is on.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct BranchApprovalConfig {
    /// When true, `branch promote` refuses to run unless at least
    /// `min_approvers` valid approval artifacts are on disk for the branch.
    /// When false (default), the gate is bypassed silently.
    #[serde(default)]
    pub required: bool,

    /// Minimum number of valid approvals required when `required = true`.
    /// "Valid" means: signature verifies, branch_state_hash matches the
    /// current state, signed within `max_age_seconds`, and (when
    /// `allowed_signers` is non-empty) the signer's email is in the list.
    #[serde(default = "default_approval_min_approvers")]
    pub min_approvers: u32,

    /// When non-empty, only approvals from these signer emails count toward
    /// `min_approvers`. Empty (default) accepts any signer.
    #[serde(default)]
    pub allowed_signers: Vec<String>,

    /// Approvals older than this many seconds are rejected even if their
    /// branch_state_hash still matches. Default 86400 (24h).
    #[serde(default = "default_approval_max_age_seconds")]
    pub max_age_seconds: u64,
}

impl Default for BranchApprovalConfig {
    fn default() -> Self {
        Self {
            required: false,
            min_approvers: DEFAULT_APPROVAL_MIN_APPROVERS,
            allowed_signers: Vec::new(),
            max_age_seconds: DEFAULT_APPROVAL_MAX_AGE_SECONDS,
        }
    }
}

fn default_approval_min_approvers() -> u32 {
    DEFAULT_APPROVAL_MIN_APPROVERS
}

fn default_approval_max_age_seconds() -> u64 {
    DEFAULT_APPROVAL_MAX_AGE_SECONDS
}

fn default_ai_max_tokens() -> u32 {
    DEFAULT_AI_MAX_TOKENS
}

/// Schema-only helper that mirrors the deserializer's acceptance of both
/// flat (`[adapter] type = "..."`) and named (`[adapter.foo] type = "..."`)
/// adapter shapes.
///
/// [`normalize_toml_shorthands`] rewrites the flat form into
/// `adapter.default` before [`RockyConfig`] is deserialized, so the Rust
/// type only sees the named form. The IDE schema, however, validates the
/// raw TOML — so it must accept both shapes directly. 38 of 46 committed
/// POC `rocky.toml` files use the flat form; the schema would reject all
/// of them without this anyOf.
#[doc(hidden)]
#[derive(serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
#[serde(untagged)]
pub enum AdaptersFieldSchema {
    /// Flat `[adapter]` block with `type` directly under it (single adapter).
    Flat(Box<AdapterConfig>),
    /// Named `[adapter.<name>]` blocks (one or more adapters keyed by name).
    Nested(IndexMap<String, AdapterConfig>),
}

/// Schema-only helper mirroring [`AdaptersFieldSchema`] for `[pipeline.*]`.
///
/// The flat-pipeline shorthand exists in [`normalize_toml_shorthands`] but
/// is unused across all committed POCs; including it in the schema is
/// defensive — a user typing `[pipeline] source = ...` shouldn't see a
/// false IDE error. The pipeline payload references [`PipelineConfig`]
/// directly, whose hand-written `JsonSchema` impl emits an `anyOf` of the
/// five pipeline variants.
#[doc(hidden)]
#[derive(serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
#[serde(untagged)]
pub enum PipelinesFieldSchema {
    /// Flat `[pipeline]` block (single pipeline, auto-named `default`).
    Flat(Box<PipelineConfig>),
    /// Named `[pipeline.<name>]` blocks.
    Nested(IndexMap<String, PipelineConfig>),
}

/// Role an adapter block plays in the pipeline.
///
/// Set via `kind = "data"` or `kind = "discovery"` in an `[adapter.*]`
/// block. Required on discovery-only adapter types (`fivetran`,
/// `airbyte`, `iceberg`, `manual`) so the adapter's role is self-evident
/// in the raw config file — a reader shouldn't have to know the Rust
/// trait surface of each adapter to tell whether it moves data.
///
/// Optional on single-role warehouse types (defaults to `Data`) and on
/// the dual-capable DuckDB adapter (absent means "register both roles").
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum AdapterKind {
    /// Warehouse data movement (reads / writes table bytes).
    Data,
    /// Metadata-only discovery (enumerates source schemas / connectors).
    Discovery,
}

/// One `[[adapter.<name>.attach]]` entry: a catalog a `type = "duckdb"`
/// adapter attaches to its connection under `alias`. `type` picks the kind.
///
/// An Iceberg REST catalog (`docs/adr/ADR-ICEBERG-DUCKDB.md`):
///
/// ```toml
/// [[adapter.lake.attach]]
/// alias = "lk"
/// type = "iceberg"
/// warehouse = "demo"
/// endpoint = "${ICEBERG_ENDPOINT}"
///
/// [adapter.lake.attach.s3]
/// key_id = "${S3_KEY_ID}"
/// secret = "${S3_SECRET}"
/// endpoint = "localhost:8333"
/// url_style = "path"
/// use_ssl = false
/// ```
///
/// A DuckLake catalog with DuckDB-file metadata (`docs/adr/ADR-DUCKLAKE.md`):
///
/// ```toml
/// [[adapter.lake.attach]]
/// alias = "dl"
/// type = "ducklake"
/// metadata_path = "lake/metadata.ducklake"
/// data_path = "lake/data/"
/// ```
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "type", rename_all = "lowercase")]
pub enum DuckDbAttach {
    /// An Apache Iceberg REST catalog, through DuckDB's `iceberg` extension.
    Iceberg(DuckDbIcebergAttach),
    /// A DuckLake catalog, through DuckDB's `ducklake` extension.
    #[serde(rename = "ducklake")]
    DuckLake(DuckDbDuckLakeAttach),
}

impl DuckDbAttach {
    /// The catalog name models use to target this attachment.
    #[must_use]
    pub fn alias(&self) -> &str {
        match self {
            Self::Iceberg(a) => &a.alias,
            Self::DuckLake(a) => &a.alias,
        }
    }

    /// The kind of catalog this entry attaches.
    #[must_use]
    pub const fn kind(&self) -> crate::traits::CatalogKind {
        match self {
            Self::Iceberg(_) => crate::traits::CatalogKind::IcebergRest,
            Self::DuckLake(_) => crate::traits::CatalogKind::DuckLake,
        }
    }

    /// The entry's S3 settings, if any.
    #[must_use]
    pub const fn s3(&self) -> Option<&DuckDbAttachS3> {
        match self {
            Self::Iceberg(a) => a.s3.as_ref(),
            Self::DuckLake(a) => a.s3.as_ref(),
        }
    }
}

/// A `type = "iceberg"` attachment: an Iceberg REST catalog.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct DuckDbIcebergAttach {
    /// The catalog name models use to target this attachment. A SQL
    /// identifier. It must not be `memory`, `main`, `temp`, `system`, the
    /// database file's own catalog name or another entry's alias.
    pub alias: String,
    /// The warehouse name the REST catalog knows.
    pub warehouse: EnvString,
    /// The REST catalog's base URL, for example `http://localhost:8181/catalog`.
    pub endpoint: EnvString,
    /// How Rocky authenticates to the REST catalog. Only `"none"` today.
    #[serde(default)]
    pub authorization: DuckDbAttachAuthorization,
    /// Object-store credentials for the table files. Rocky turns them into
    /// a temporary DuckDB secret scoped to this attachment.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub s3: Option<DuckDbAttachS3>,
}

/// A `type = "ducklake"` attachment: a DuckLake catalog whose metadata is a
/// DuckDB file. Data files go to `data_path`.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct DuckDbDuckLakeAttach {
    /// The catalog name models use to target this attachment. The same rules
    /// as an Iceberg alias, and it must not start with
    /// `__ducklake_metadata_` (DuckLake's own metadata catalog).
    pub alias: String,
    /// The DuckDB file that holds the DuckLake metadata. A relative path is
    /// made absolute against the working directory when Rocky connects, as
    /// the adapter's own `path` is. It must not be the adapter's own `path`,
    /// and it must not hold a `:` (v1 supports a local DuckDB file only).
    pub metadata_path: EnvString,
    /// Where DuckLake writes the Parquet data files: a local directory (an
    /// `s3://` prefix is refused until it has a conformance case). A
    /// relative path is made absolute when Rocky
    /// connects, because DuckLake stores it verbatim and would resolve it
    /// against each later process's working directory. When unset, DuckLake
    /// uses the path it stored when the catalog was created
    /// (`<metadata_path>.files/` for a new catalog).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data_path: Option<EnvString>,
    /// Object-store credentials for a future `s3://` `data_path`. Refused by
    /// `rocky validate` today; the attach step would scope its secret to
    /// `data_path`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub s3: Option<DuckDbAttachS3>,
}

/// How a [`DuckDbAttach`] entry authenticates to its catalog.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum DuckDbAttachAuthorization {
    /// No catalog authentication (`AUTHORIZATION_TYPE 'none'`).
    #[default]
    None,
}

/// The S3 settings of a [`DuckDbAttach`] entry. Every field is optional;
/// an unset one leaves DuckDB's default.
#[derive(Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct DuckDbAttachS3 {
    /// Access key id.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key_id: Option<EnvString>,
    /// Secret access key.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub secret: Option<RedactedString>,
    /// The S3 endpoint as `host[:port]`, for an S3-compatible store.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub endpoint: Option<EnvString>,
    /// `"path"` or `"vhost"`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub url_style: Option<S3UrlStyle>,
    /// Whether to use HTTPS. DuckDB's default is `true`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub use_ssl: Option<bool>,
    /// The bucket region.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub region: Option<EnvString>,
    /// The path prefix the secret applies to, for example `s3://warehouse`.
    /// When unset the secret applies to every `s3://` path of the
    /// connection.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scope: Option<EnvString>,
}

impl std::fmt::Debug for DuckDbAttachS3 {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DuckDbAttachS3")
            .field("key_id", &self.key_id)
            .field("secret", &self.secret.as_ref().map(|_| "***"))
            .field("endpoint", &self.endpoint)
            .field("url_style", &self.url_style)
            .field("use_ssl", &self.use_ssl)
            .field("region", &self.region)
            .field("scope", &self.scope)
            .finish()
    }
}

/// S3 addressing style.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum S3UrlStyle {
    /// `https://host/bucket/key`.
    Path,
    /// `https://bucket.host/key`.
    Vhost,
}

/// The database a ClickHouse session reads a bare table name from: the
/// adapter's `database`, or ClickHouse's own `default` when it is unset.
///
/// The adapter sends it with every request, and the compiler types a bare
/// read by it (#3059), so both take it from here.
#[must_use]
pub fn clickhouse_default_database(configured: Option<&str>) -> &str {
    configured
        .map(str::trim)
        .filter(|database| !database.is_empty())
        .unwrap_or("default")
}

/// Configuration for a named adapter instance.
///
/// The `type` field determines which adapter crate handles this config.
/// Adapter-specific fields are captured via `serde(flatten)`.
///
/// Credential fields (`token`, `client_secret`, `api_key`, `api_secret`,
/// `password`, `oauth_token`) are wrapped in [`RedactedString`] so that
/// `Debug` output never leaks secrets.
///
/// The DuckDB, Databricks and Snowflake connection fields (`path`, `host`,
/// `http_path`, `client_id`, `account`, `warehouse`, `username`,
/// `private_key_path`, `role`, `database`) are [`EnvString`]s. A resolved
/// `${VAR}` value in one of them prints only as `${NAME}` (#1919). The
/// adapter connect path reads the plaintext with [`EnvString::expose`].
#[derive(Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct AdapterConfig {
    /// Adapter type: "databricks", "fivetran", "duckdb", etc.
    #[serde(rename = "type")]
    pub adapter_type: String,

    /// Role this adapter block plays. See [`AdapterKind`] for the
    /// required-vs-optional rules per adapter type.
    #[serde(default)]
    pub kind: Option<AdapterKind>,

    // -- Databricks fields --
    pub host: Option<EnvString>,
    pub http_path: Option<EnvString>,
    pub token: Option<RedactedString>,
    pub client_id: Option<EnvString>,
    pub client_secret: Option<RedactedString>,
    pub timeout_secs: Option<u64>,

    // -- Fivetran fields --
    pub destination_id: Option<EnvString>,
    pub api_key: Option<RedactedString>,
    pub api_secret: Option<RedactedString>,

    // -- Snowflake fields --
    /// Snowflake account identifier (e.g., "xy12345.us-east-1").
    pub account: Option<EnvString>,
    /// Snowflake warehouse to use for query execution.
    pub warehouse: Option<EnvString>,
    /// Snowflake username (for password or key-pair auth).
    pub username: Option<EnvString>,
    /// Snowflake password (for password auth).
    pub password: Option<RedactedString>,
    /// OAuth access token (pre-obtained from an IdP).
    pub oauth_token: Option<RedactedString>,
    /// Path to RSA private key file (PEM) for key-pair auth.
    pub private_key_path: Option<EnvString>,
    /// Programmatic Access Token (issued via Snowsight User Profile).
    /// Sent as a Bearer token with the `PROGRAMMATIC_ACCESS_TOKEN`
    /// token-type header — distinct from `oauth_token`.
    pub pat: Option<RedactedString>,
    /// Snowflake role to use for the session.
    pub role: Option<EnvString>,
    /// Default database for the session.
    pub database: Option<EnvString>,

    // -- BigQuery fields --
    /// Google Cloud project ID.
    pub project_id: Option<EnvString>,
    /// BigQuery processing location (e.g., "US", "EU", "us-central1").
    pub location: Option<EnvString>,

    // -- DuckDB fields --
    /// Optional file path for a persistent DuckDB database.
    /// When unset, the adapter uses an in-memory database.
    /// A persistent path is required when the same DuckDB adapter is also used
    /// as a discovery source — discovery and warehouse share the same database.
    pub path: Option<EnvString>,
    /// Directory DuckDB keeps its extensions in. Rocky sets it as the only
    /// entry of DuckDB's `extension_directories` setting. When unset or
    /// empty, DuckDB uses its own default under the home directory. Every
    /// extension Rocky loads reads
    /// from, and installs into, this one directory.
    // Skipped when unset, so the config digest a plan records stays the same
    // for a project that does not use it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub extension_directory: Option<EnvString>,
    /// When `true`, Rocky never runs `INSTALL` for a DuckDB extension and
    /// turns DuckDB's extension auto-install off. It loads `icu` from the
    /// extension directory only, and refuses to connect if `icu` is missing
    /// there. For `rocky compile`, a missing extension only logs a warning.
    /// A model's own SQL can still install an extension. Default
    /// `false`.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub offline: bool,
    /// Other catalogs this DuckDB connection attaches when `rocky run`
    /// connects. Each entry is an Iceberg REST catalog that models target by
    /// its `alias` (`[target] catalog = "<alias>"`). `rocky compile` and
    /// `rocky plan` never attach. Refused on every other adapter type; see
    /// [`validate_duckdb_attachments`] and `docs/adr/ADR-ICEBERG-DUCKDB.md`.
    // Skipped when empty, so the config digest a plan records stays the same
    // for a project that does not use it.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub attach: Vec<DuckDbAttach>,

    // -- Sync trigger (fivetran, airbyte) --
    /// The credential owner's opt-in to let Rocky start a sync with this
    /// adapter's key. On Fivetran that is `POST /v1/connections/{id}/sync`,
    /// never `force`. On Airbyte it is `POST /v1/jobs` with
    /// `jobType = "sync"`, never a reset. A pipeline also has to ask for it
    /// with `[pipeline.<name>.source.discovery.sync] trigger = true`. Without
    /// this key the adapter sends no `POST`, and `rocky validate` refuses a
    /// pipeline that sets `trigger = true`. Ignored on every other adapter
    /// type. Default `false`.
    // Skipped when false, so the config digest a plan records stays the same
    // for a project that does not use it.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub allow_sync_trigger: bool,

    // -- Manual discovery fields --
    /// The source schemas and tables a `type = "manual"` discovery adapter
    /// returns, listed in config instead of fetched from an API.
    ///
    /// ```toml
    /// [adapter.local_discovery]
    /// type = "manual"
    /// kind = "discovery"
    ///
    /// [[adapter.local_discovery.schemas]]
    /// name = "raw__orders"
    /// tables = ["orders", "order_items"]
    /// ```
    ///
    /// Required (non-empty) on a `manual` adapter and refused on every other
    /// type; see [`validate_manual_adapters`].
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub schemas: Vec<crate::source::ManualSchemaConfig>,

    /// Retry policy for this adapter.
    #[serde(default)]
    pub retry: RetryConfig,

    /// Optional cache backend for the Fivetran state envelope.
    ///
    /// When set on a `type = "fivetran"` adapter, the resolved
    /// envelope is read from and written to the configured cache
    /// backend so concurrent `rocky` processes share one fetcher per
    /// org. Ignored on every other adapter type. When absent the
    /// adapter behaves as if `backend = "none"` — every fetch goes
    /// straight to the Fivetran API.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache: Option<FivetranCacheConfig>,

    /// Optional cross-pod rate-limit budget backend (Fivetran-only).
    ///
    /// Phase 1 ratelimit coordination is per-host (file in
    /// `${TMPDIR}/rocky-fivetran-ratelimit/`). Setting `backend = "valkey"`
    /// here lifts the budget into a shared store so several pods on
    /// different hosts observe the same `wake_at` window after one of
    /// them is throttled. Ignored on non-fivetran adapters. When absent
    /// the adapter falls back to the per-host file backend.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ratelimit: Option<FivetranRatelimitConfig>,

    /// Optional distributed cache-stampede lock (Fivetran-only).
    ///
    /// On a cold-start herd, N processes simultaneously miss the cache,
    /// fan out N API calls, and write back N times. The stampede lock
    /// elects a single leader to issue the API call; followers poll the
    /// cache until the leader publishes the envelope. Ignored on
    /// non-fivetran adapters. When absent the adapter behaves as if
    /// every process is the leader (the pre-stampede behavior).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stampede: Option<FivetranStampedeConfig>,

    /// Optional per-account circuit breaker (Fivetran-only).
    ///
    /// Trips after `failure_threshold` consecutive remote failures and
    /// short-circuits subsequent HTTP attempts with a `CircuitOpen`
    /// error until a cooldown elapses. Coordinated across processes
    /// via the configured backend (Valkey). Ignored on non-fivetran
    /// adapters; absent block defaults to `AlwaysClosed` (no breaker).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub circuit_breaker: Option<FivetranCircuitBreakerConfig>,

    /// Escape hatch for adapter-specific keys this struct doesn't model.
    ///
    /// `AdapterConfig` is `#[serde(deny_unknown_fields)]` so typos at the
    /// top level (`tooken` for `token`) surface as parse errors rather
    /// than silent ignores. That guard, however, also blocks legitimate
    /// adapter-specific settings — an out-of-tree Trino adapter wanting
    /// a `default_schema` slot, a Postgres adapter wanting a non-standard
    /// `application_name`, etc. — from ever reaching the adapter.
    ///
    /// Authors of such adapters declare the keys under a nested `[extra]`
    /// table:
    ///
    /// ```toml
    /// [adapter.my_trino]
    /// type = "trino"
    /// host = "https://trino.example.com"
    /// token = "${TRINO_JWT}"
    ///
    /// [adapter.my_trino.extra]
    /// default_schema = "analytics"
    /// x_trino_user = "service-account"
    /// ```
    ///
    /// Top-level typos still error (`tooken = "..."` is still rejected);
    /// only keys nested under `[adapter.<name>.extra]` flow through to the
    /// adapter unchanged. Adapters read these via `.extra.expose().get("...")` and
    /// validate them themselves — Rocky doesn't schema-check the contents.
    ///
    /// Values are `serde_json::Value` so the field survives `just codegen`
    /// (`toml::Value` doesn't derive `JsonSchema`); TOML scalars / tables /
    /// arrays still round-trip through serde because they all map to the
    /// JSON shape.
    #[serde(default, skip_serializing_if = "crate::env_string::ExtraMap::is_empty")]
    pub extra: crate::env_string::ExtraMap,
}

impl std::fmt::Debug for AdapterConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AdapterConfig")
            .field("adapter_type", &self.adapter_type)
            .field("kind", &self.kind)
            .field("host", &self.host)
            .field("http_path", &self.http_path)
            .field("token", &self.token.as_ref().map(|_| "***"))
            .field("client_id", &self.client_id)
            .field("client_secret", &self.client_secret.as_ref().map(|_| "***"))
            .field("timeout_secs", &self.timeout_secs)
            .field("destination_id", &self.destination_id)
            .field("api_key", &self.api_key.as_ref().map(|_| "***"))
            .field("api_secret", &self.api_secret.as_ref().map(|_| "***"))
            .field("account", &self.account)
            .field("warehouse", &self.warehouse)
            .field("username", &self.username)
            .field("password", &self.password.as_ref().map(|_| "***"))
            .field("oauth_token", &self.oauth_token.as_ref().map(|_| "***"))
            .field("private_key_path", &self.private_key_path)
            .field("role", &self.role)
            .field("database", &self.database)
            .field("project_id", &self.project_id)
            .field("location", &self.location)
            .field("path", &self.path)
            .field("extension_directory", &self.extension_directory)
            .field("offline", &self.offline)
            .field("attach", &self.attach)
            .field("schemas", &self.schemas)
            .field("retry", &self.retry)
            .field("cache", &self.cache)
            .field("ratelimit", &self.ratelimit)
            .field("stampede", &self.stampede)
            .field("circuit_breaker", &self.circuit_breaker)
            .field("extra", &self.extra)
            .finish()
    }
}

/// Where the data behind an adapter block lives: the adapter type plus the
/// locator fields that name the data location, as ordered key/value pairs.
///
/// Built by [`AdapterConfig::endpoint_identity`]; persisted inside a resume
/// checkpoint's scope and compared field-wise there (`==`), never parsed
/// from its rendered form. The [`std::fmt::Display`] rendering
/// (`snowflake account=xy12345 database=ANALYTICS`) is for messages only.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EndpointIdentity {
    /// The adapter type (`duckdb`, `snowflake`, ...).
    pub adapter_type: String,
    /// Locator fields by name, in name order. Every value is a data
    /// location (a host, a path, an account, a database); never a
    /// principal or a secret.
    ///
    /// A `host` contributes two entries: `host` is the shown
    /// `scheme://host[:port]`, and `host_route_digest` is
    /// `blake3:<hex>` over the whole route behind it (path, query and
    /// fragment included). The digest is what makes two gateway paths two
    /// endpoints; a path that carries a token never appears in either.
    #[serde(default)]
    pub locators: std::collections::BTreeMap<String, String>,
}

/// Prints each locator value in its `${NAME}` form (#1919). The stored
/// `locators` keep the resolved text, because a resume compares them
/// field-wise and two values behind one variable name are two endpoints.
impl std::fmt::Display for EndpointIdentity {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.adapter_type)?;
        for (key, value) in &self.locators {
            write!(
                f,
                " {key}={}",
                crate::secret_registry::render_placeholders(value)
            )?;
        }
        Ok(())
    }
}

impl std::fmt::Debug for EndpointIdentity {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let rendered: std::collections::BTreeMap<&String, String> = self
            .locators
            .iter()
            .map(|(k, v)| (k, crate::secret_registry::render_placeholders(v)))
            .collect();
        f.debug_struct("EndpointIdentity")
            .field("adapter_type", &self.adapter_type)
            .field("locators", &rendered)
            .finish()
    }
}

impl AdapterConfig {
    /// A stable, secret-free identity for the data location this block
    /// points at.
    ///
    /// The adapter *name* is a config alias: two `rocky.toml` files can call
    /// different warehouses `default`, and one file can be re-pointed between
    /// runs. Anything that must not cross warehouses — a resume checkpoint,
    /// for one — needs the endpoint, not the alias.
    ///
    /// **Contract: the identity is where the data lives, never who connects
    /// to it.** It is the adapter type plus the locator fields below, each
    /// only when set:
    ///
    /// Every `host` below contributes a second locator,
    /// `host_route_digest` — see the paragraph on hosts.
    ///
    /// | type         | locators                                                   |
    /// |--------------|------------------------------------------------------------|
    /// | `duckdb`     | `path`: the canonical file path, or `:memory: pid=<pid>`   |
    /// | `databricks` | `host`, `http_path`                                        |
    /// | `snowflake`  | `account`, `host` (when configured), `database`            |
    /// | `bigquery`   | `project_id`                                               |
    /// | `trino`      | `host`, `catalog` (the `database` slot)                    |
    /// | `postgres`, `redshift` | `host`, `database`, `port` (from `[extra]`, when set) |
    /// | `clickhouse` | `host`, `port` (from `[extra]`, when set)                  |
    /// | `sqlserver`  | `host`, `database`, `port` (from `[extra]`, when set)     |
    /// | `spark`      | `host`, `port` (from `[extra]`, when set)                  |
    /// | `fivetran`   | `destination_id`                                           |
    /// | `airbyte`, `iceberg` | `host`                                             |
    /// | `manual`     | the type alone                                             |
    /// | anything else | `host`, `http_path`, `account`, `database`, `project_id`, `destination_id`, `path` |
    ///
    /// `AdapterConfig` has no `schema` or `dataset` slot, so neither can
    /// join the identity today; a pipeline's schema routing is carried
    /// beside the endpoint by the checkpoint scope instead.
    ///
    /// Never in the identity: `username`, `password`, `token`, `oauth_token`,
    /// `pat`, `private_key_path`, `client_id`, `client_secret`, `api_key`,
    /// `api_secret`, `role`, and the `[extra]` table (except a PostgreSQL /
    /// Redshift / ClickHouse / SQL Server / Spark `port`, which is a
    /// locator). A
    /// Snowflake session
    /// with no `database` (a PAT or OAuth session, say) writes into the
    /// session's default database, and the identity does **not** stand a
    /// user name in for it: two such sessions on one account are one
    /// endpoint to Rocky.
    ///
    /// The Snowflake `warehouse` is out too, for the other half of the
    /// contract: it is compute, not location (#1584). It rides in the SQL
    /// API request beside `database` and `schema` but selects the virtual
    /// warehouse that runs the statement — it resolves no name, so it
    /// cannot decide which `catalog.schema.table` a write lands in. The
    /// one place it reaches emitted SQL is a *transformation* model's
    /// Snowflake dynamic-table DDL (`WAREHOUSE = <wh>`, the refresh
    /// compute stored on the object), whose target is formatted
    /// separately from the model's own catalog/schema/table; a
    /// replication pipeline refuses `dynamic_table` before any DDL is
    /// generated, and resume is replication-only, so no resumable path
    /// emits it at all. Keeping it in the identity refused a resume after
    /// a compute resize that moved nothing; the catch-all arm below has
    /// never treated it as a locator.
    ///
    /// A `host` is split in two, because what routes and what is safe to
    /// show are not the same string. The `host` locator is the shown form,
    /// reduced to `scheme://host[:port]`: a proxy path is where operators
    /// put tokens, and neither a checkpoint nor an error message may carry
    /// one. The `host_route_digest` locator is a `blake3:<hex>` digest over
    /// the whole route — path, query and fragment included — so a gateway
    /// that routes by path
    /// (`https://gw/tenant/a` vs `https://gw/tenant/b`) still yields two
    /// endpoints. Only the `user:password@` userinfo is dropped from both:
    /// it is who connects, not where the data lives. `location`,
    /// `timeout_secs` and the retry policy do not move the data and are
    /// left out. `http_path` and the DuckDB `path` are kept whole and
    /// compared whole, so they need no digest.
    ///
    /// The DuckDB path is canonicalized when the file exists, so `./wh.duckdb`
    /// and its absolute spelling agree; an in-memory database is process-
    /// local, so its identity carries the process id and can only match
    /// from the same process. The identity describes the configured
    /// locator, not the file behind it: a DuckDB file replaced by another at
    /// the same path keeps the same identity.
    pub fn endpoint_identity(&self) -> EndpointIdentity {
        let mut locators = std::collections::BTreeMap::new();
        let mut push = |key: &str, value: Option<&str>| {
            let Some(value) = value else {
                return;
            };
            if key == "host" {
                // The shown host names the machine; the digest carries the
                // whole route, so a gateway path still separates endpoints
                // without landing in state or in an error message.
                locators.insert("host_route_digest".to_string(), host_route_digest(value));
                locators.insert(key.to_string(), sanitize_host_locator(value));
                return;
            }
            locators.insert(key.to_string(), value.to_string());
        };
        match self.adapter_type.as_str() {
            "duckdb" => {
                let path = self
                    .path
                    .expose_opt()
                    .map_or_else(in_memory_duckdb_locator, canonical_path_string);
                push("path", Some(&path));
            }
            "databricks" => {
                push("host", self.host.expose_opt());
                push("http_path", self.http_path.expose_opt());
            }
            "snowflake" => {
                push("account", self.account.expose_opt());
                push("host", self.host.expose_opt());
                push("database", self.database.expose_opt());
            }
            "bigquery" => push("project_id", self.project_id.expose_opt()),
            "trino" => {
                push("host", self.host.expose_opt());
                push("catalog", self.database.expose_opt());
            }
            "postgres" | "redshift" => {
                push("host", self.host.expose_opt());
                push("database", self.database.expose_opt());
                // A port in `[extra]` moves the endpoint as much as one
                // written `host:port` (which the host locator keeps).
                let port = self.extra.expose().get("port").map(|p| match p {
                    serde_json::Value::String(s) => s.trim().to_string(),
                    other => other.to_string(),
                });
                push("port", port.as_deref());
            }
            "clickhouse" => {
                // Every target names its database, so the session's default
                // `database` does not locate them; host and port do.
                push("host", self.host.expose_opt());
                let port = self.extra.expose().get("port").map(|p| match p {
                    serde_json::Value::String(s) => s.trim().to_string(),
                    other => other.to_string(),
                });
                push("port", port.as_deref());
            }
            "spark" => {
                // Every target names its catalog and schema, and a Spark
                // Connect server is one endpoint: host and port locate it.
                push("host", self.host.expose_opt());
                let port = self.extra.expose().get("port").map(|p| match p {
                    serde_json::Value::String(s) => s.trim().to_string(),
                    other => other.to_string(),
                });
                push("port", port.as_deref());
            }
            "sqlserver" => {
                push("host", self.host.expose_opt());
                push("database", self.database.expose_opt());
                let port = self.extra.expose().get("port").map(|p| match p {
                    serde_json::Value::String(s) => s.trim().to_string(),
                    other => other.to_string(),
                });
                push("port", port.as_deref());
            }
            "fivetran" => push("destination_id", self.destination_id.expose_opt()),
            "airbyte" | "iceberg" => push("host", self.host.expose_opt()),
            "manual" => {}
            _ => {
                push("host", self.host.expose_opt());
                push("http_path", self.http_path.expose_opt());
                push("account", self.account.expose_opt());
                push("database", self.database.expose_opt());
                push("project_id", self.project_id.expose_opt());
                push("destination_id", self.destination_id.expose_opt());
                push(
                    "path",
                    self.path.expose_opt().map(canonical_path_string).as_deref(),
                );
            }
        }
        EndpointIdentity {
            adapter_type: self.adapter_type.clone(),
            locators,
        }
    }
}

/// Splits a `host` locator once, into the three parts both the shown form
/// and the compared digest are built from: the scheme (`https://`, empty
/// when there is none), the authority with any `user:password@` userinfo
/// removed, and the route tail — the path, `?query` and `#fragment` — with
/// a trailing `/` trimmed, so `https://gw/` and `https://gw` agree.
///
/// **The delimiter order is the whole safety property.** A scheme ends at
/// the *first* `://` in the locator, and only when that `://` arrives before
/// any `/`, `?` or `#` — its own `/` must be the first one in the string:
///
/// ```text
///   https://gw/tenant/a      ://  at 5, first / ? # at 6  ->  scheme
///   alice:pw@gw/x://tail     ://  at 12, first / ? # at 11 ->  no scheme
///   alice:pw@gw?k=v://tail   ://  at 15, first / ? # at 11 ->  no scheme
/// ```
///
/// A `://` reached after any of those three is inside the path, the query or
/// the fragment, never a scheme. Reading it as one ends the authority at the
/// far right and puts the whole credential-bearing prefix into the shown
/// host.
///
/// The split is textual, never a URL parse. The `url` crate cannot stand in
/// here for two reasons: it requires a scheme, so the `host:port` and
/// `user:pw@host` forms Rocky accepts would parse as a scheme plus a path;
/// and it normalises (default ports dropped, a `/` path added, host case
/// folded), which would silently move the digested route this function
/// pins. The comparison downstream is exact, so two spellings of one URL
/// that are not character-identical — an IPv6 literal written out in full,
/// a `/` added before `?` — are two identities and a resume refuses instead
/// of resuming. That is the safe direction: it never crosses two endpoints,
/// it only asks for a fresh run.
///
/// One parse, two forms: deriving the shown host and the digested route
/// separately is how they would drift apart.
fn split_host_locator(locator: &str) -> (&str, &str, &str) {
    // The first `/`, `?` or `#` closes the authority wherever it is. A
    // scheme delimiter is the one `://` whose own `/` IS that character.
    let route_start = locator.find(['/', '?', '#']);
    let (scheme, rest) = match locator.find("://") {
        Some(index) if route_start == Some(index + 1) => locator.split_at(index + 3),
        _ => ("", locator),
    };
    let authority_end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
    let (authority, tail) = rest.split_at(authority_end);
    let authority = authority
        .rsplit_once('@')
        .map_or(authority, |(_, host)| host);
    (scheme, authority, tail.trim_end_matches('/'))
}

/// Reduces a `host` locator to the part that names the machine: the scheme
/// (when present), the host and the port. Everything else is dropped — the
/// `user:password@` userinfo, the path, any `?query` or `#fragment`
/// (`https://alice:s3cret@host:8443/tenant/x/token/T/?k=v` →
/// `https://host:8443`). A bare `user:pw@host/path` is handled the same way.
///
/// This is the **shown** form only: a path is where operators put tokens, so
/// neither a checkpoint nor an error message carries one. The path still
/// routes, so what a checkpoint *compares* is [`host_route_digest`].
fn sanitize_host_locator(locator: &str) -> String {
    let (scheme, authority, _) = split_host_locator(locator);
    format!("{scheme}{authority}")
}

/// The digest a checkpoint compares a `host` locator by: `blake3:<hex>` over
/// everything in the host that routes — scheme, host, port, path, query and
/// fragment.
///
/// A gateway can route by path (`https://gw/tenant/a` and
/// `https://gw/tenant/b` are two warehouses behind one host name), so the
/// path must move the identity. It must not be *readable* in state or in an
/// error, hence a digest: it separates two routes without republishing
/// either. The `user:password@` userinfo is dropped first — it is who
/// connects, not where the data lives, so rotating a password does not
/// change the endpoint.
///
/// **A digest hides a route; it cannot hide a guessable one.** Telling two
/// routes apart and confirming a guess at one are the same operation, so
/// anyone holding the state file or a mismatch message can hash candidate
/// routes and see which one matches. A high-entropy token in a path
/// survives that; a short or enumerable one does not. Credentials belong
/// in the redacted `token` / `password` fields, never in a host URL.
fn host_route_digest(locator: &str) -> String {
    let (scheme, authority, tail) = split_host_locator(locator);
    let route = format!("{scheme}{authority}{tail}");
    format!("blake3:{}", blake3::hash(route.as_bytes()).to_hex())
}

/// An in-memory DuckDB database lives inside one process and dies with it,
/// so its identity carries the process id: a checkpoint written against it
/// can only ever match from the same process.
fn in_memory_duckdb_locator() -> String {
    format!(":memory: pid={}", std::process::id())
}

/// The canonical spelling of a file path: symlinks resolved when the file
/// exists, otherwise the absolute form, otherwise the input unchanged.
fn canonical_path_string(path: &str) -> String {
    let path = std::path::Path::new(path);
    std::fs::canonicalize(path)
        .or_else(|_| std::path::absolute(path))
        .map_or_else(|_| path.display().to_string(), |p| p.display().to_string())
}

/// Persistent state cache configuration for the Fivetran adapter (FR-A).
///
/// Cache backends shared across processes let several `rocky` invocations
/// against one Fivetran org dedupe their discover fetches — the first
/// process pays the API cost, every subsequent process within the TTL
/// window reads the canonical envelope from the cache. See
/// `engine/crates/rocky-fivetran/src/state_cache/` for the implementation
/// details.
///
/// ## TOML shape
///
/// ```toml
/// [adapter.fivetran.cache]
/// backend = "tiered"                              # "none" | "file" | "object_store" | "valkey" | "tiered"
/// file_root = ".rocky/fivetran-state/"            # required for backend = "file"
/// object_store_url = "s3://my-bucket/rocky/fv/"   # required for backend = "object_store" / "tiered"
/// valkey_url = "rediss://valkey:6379/"            # required for backend = "valkey" / "tiered"
/// valkey_ttl_seconds = 600                        # default 600
/// ```
///
/// ## Backend selection
///
/// - `none` — disable the cache; default when the block is absent.
/// - `file` — local-filesystem JSON files under `file_root`.
/// - `object_store` — S3 / GCS / Azure / `file://`; URL parsed by
///   `object_store::parse_url`. Credentials come from the SDK default
///   chain (`AWS_*` env vars, IAM role, `GOOGLE_APPLICATION_CREDENTIALS`,
///   etc.) — Rocky doesn't introduce its own credential surface.
/// - `valkey` — Redis / Valkey; requires building rocky-fivetran with
///   the `valkey` Cargo feature. URL accepts `redis://` and `rediss://`
///   (TLS).
/// - `tiered` — composes Valkey (primary, fast) + object-store
///   (secondary, durable). Requires both URLs.
#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct FivetranCacheConfig {
    /// Which backend to instantiate. Defaults to
    /// [`FivetranCacheBackend::None`] so a stub `[adapter.fivetran.cache]`
    /// block with no `backend` key is well-defined.
    #[serde(default)]
    pub backend: FivetranCacheBackend,

    /// Root directory for `backend = "file"`. Required for that
    /// backend; ignored otherwise. May contain `${VAR}` / `${VAR:-default}`
    /// env-var references; resolved at config-load time.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub file_root: Option<String>,

    /// URL passed to `object_store::parse_url` for `backend = "object_store"`
    /// or `backend = "tiered"` (secondary layer). Examples:
    /// `s3://bucket/prefix/`, `gs://bucket/prefix/`, `az://container/prefix/`,
    /// `file:///path/`.
    ///
    /// A [`CredentialUrl`], like `valkey_url`: a password or a query (an
    /// Azure SAS token, say) is dropped from every printed form (#2339).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub object_store_url: Option<CredentialUrl>,

    /// Connection URL for `backend = "valkey"` or `backend = "tiered"`
    /// (primary layer). Standard `redis://` (plain) or `rediss://` (TLS).
    ///
    /// It may embed a password (`redis://:password@host`), so it is a
    /// [`CredentialUrl`]: it prints without its password, query and
    /// fragment, and the config identity ignores a rotated password (#2339).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub valkey_url: Option<CredentialUrl>,

    /// TTL applied to every `SET` against the Valkey backend. Defaults
    /// to 600s when unset. Ignored for non-Valkey backends.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub valkey_ttl_seconds: Option<u64>,
}

/// Cache backend selector for [`FivetranCacheConfig`]. See the parent
/// struct for the TOML shape and per-backend semantics.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum FivetranCacheBackend {
    /// No-op backend; every fetch goes to the Fivetran API. Default
    /// when `[adapter.fivetran.cache]` is absent.
    #[default]
    None,
    /// Local-filesystem JSON files. Cheapest, no external dependency.
    File,
    /// S3 / GCS / Azure / `file://` via the `object_store` crate.
    ObjectStore,
    /// Valkey / Redis. Requires the `valkey` Cargo feature.
    Valkey,
    /// Valkey (primary) + object_store (secondary). Requires the
    /// `valkey` Cargo feature.
    Tiered,
}

impl FivetranCacheBackend {
    /// Stable wire-form string used in error messages and OTLP attrs.
    /// Pinned so a refactor can't silently re-tag the backend tags
    /// dashboards filter on.
    pub fn as_str(self) -> &'static str {
        match self {
            FivetranCacheBackend::None => "none",
            FivetranCacheBackend::File => "file",
            FivetranCacheBackend::ObjectStore => "object_store",
            FivetranCacheBackend::Valkey => "valkey",
            FivetranCacheBackend::Tiered => "tiered",
        }
    }
}

impl FivetranCacheConfig {
    /// Validate the cross-field requirements (which fields are
    /// required for which backend). Returns the first error
    /// encountered so the caller can surface it at config-load time
    /// rather than at first cache touch.
    pub fn validate(&self, adapter_name: &str) -> Result<(), ConfigError> {
        let backend = self.backend;
        let need = |field: &str, value: Option<&str>| -> Result<(), ConfigError> {
            if value.is_none_or(str::is_empty) {
                Err(ConfigError::FivetranCacheMissingField {
                    adapter: adapter_name.to_string().into(),
                    backend: backend.as_str().to_string().into(),
                    field: field.to_string().into(),
                })
            } else {
                Ok(())
            }
        };
        match self.backend {
            FivetranCacheBackend::None => Ok(()),
            FivetranCacheBackend::File => need("file_root", self.file_root.as_deref()),
            FivetranCacheBackend::ObjectStore => need(
                "object_store_url",
                self.object_store_url.as_ref().map(CredentialUrl::expose),
            ),
            FivetranCacheBackend::Valkey => need(
                "valkey_url",
                self.valkey_url.as_ref().map(CredentialUrl::expose),
            ),
            FivetranCacheBackend::Tiered => {
                need(
                    "object_store_url",
                    self.object_store_url.as_ref().map(CredentialUrl::expose),
                )?;
                need(
                    "valkey_url",
                    self.valkey_url.as_ref().map(CredentialUrl::expose),
                )
            }
        }
    }
}

/// Cross-pod rate-limit budget backend selector for the Fivetran adapter
/// (FR-B Phase 2). See [`FivetranRatelimitConfig`] for the TOML shape.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum FivetranRatelimitBackend {
    /// Per-host file lock (Phase 1 behavior). Default when the block is
    /// absent.
    #[default]
    File,
    /// Shared Valkey key. Requires the `valkey` Cargo feature.
    Valkey,
}

impl FivetranRatelimitBackend {
    /// Stable wire-form string for log messages and OTLP attrs.
    pub fn as_str(self) -> &'static str {
        match self {
            FivetranRatelimitBackend::File => "file",
            FivetranRatelimitBackend::Valkey => "valkey",
        }
    }
}

/// Cross-pod rate-limit budget config for the Fivetran adapter
/// (FR-B Phase 2).
///
/// Phase 1 (shipped in v1.37) writes `wake_at_epoch_ms` to a per-host
/// file under `${TMPDIR}/rocky-fivetran-ratelimit/<account_hash>.json`.
/// That works when several `rocky` processes share a host, but a
/// Kubernetes deployment with one rocky-cli per pod sees N independent
/// budgets even though every pod talks to the same Fivetran org. Lifting
/// the budget into Valkey makes a 429 on one pod throttle every other
/// pod for the same `Retry-After` window.
///
/// ## TOML shape
///
/// ```toml
/// [adapter.fivetran.ratelimit]
/// backend = "valkey"
/// valkey_url = "rediss://valkey:6379/"
/// ```
///
/// ## Fail-open
///
/// When the configured backend is unreachable the client falls back to
/// the per-host file backend. The cluster regresses to Phase 1 behavior
/// (each host enforces its own budget) rather than blocking traffic.
#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct FivetranRatelimitConfig {
    /// Which backend to instantiate. Defaults to
    /// [`FivetranRatelimitBackend::File`] so a stub block with no
    /// `backend` key is well-defined.
    #[serde(default)]
    pub backend: FivetranRatelimitBackend,

    /// Connection URL for `backend = "valkey"`. Standard `redis://`
    /// (plain) or `rediss://` (TLS).
    ///
    /// It may embed a password (`redis://:password@host`), so it is a
    /// [`CredentialUrl`]: it prints without its password, query and
    /// fragment, and the config identity ignores a rotated password (#2339).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub valkey_url: Option<CredentialUrl>,

    /// Cap (seconds) applied to the Valkey key's `EXPIRE` so an
    /// abandoned `wake_at` value never outlives its useful window.
    /// Defaults to 600s when unset; ignored for the file backend.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_wake_seconds: Option<u64>,
}

impl FivetranRatelimitConfig {
    /// Validate that the configured backend has all the fields it needs.
    /// Surfaces errors at config-load time via
    /// [`validate_fivetran_resilience`] so a misconfigured backend
    /// doesn't silently degrade to fail-open at first request.
    pub fn validate(&self, adapter_name: &str) -> Result<(), ConfigError> {
        match self.backend {
            FivetranRatelimitBackend::File => Ok(()),
            FivetranRatelimitBackend::Valkey => {
                if self.valkey_url.as_ref().is_none_or(CredentialUrl::is_empty) {
                    Err(ConfigError::FivetranRatelimitMissingField {
                        adapter: adapter_name.to_string().into(),
                        backend: self.backend.as_str().to_string().into(),
                        field: "valkey_url".into(),
                    })
                } else {
                    Ok(())
                }
            }
        }
    }
}

/// Distributed cache-stampede lock backend selector for the Fivetran
/// adapter (Layer 1). See [`FivetranStampedeConfig`] for the TOML
/// shape.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum FivetranStampedeBackend {
    /// No-op lock; every caller is treated as the leader. Default when
    /// the block is absent.
    #[default]
    None,
    /// Distributed lock via Valkey `SET NX EX`. Requires the `valkey`
    /// Cargo feature.
    Valkey,
}

impl FivetranStampedeBackend {
    /// Stable wire-form string for log messages and OTLP attrs.
    pub fn as_str(self) -> &'static str {
        match self {
            FivetranStampedeBackend::None => "none",
            FivetranStampedeBackend::Valkey => "valkey",
        }
    }
}

/// Distributed cache-stampede protection config for the Fivetran
/// adapter (Layer 1).
///
/// On a cold-start burst, N processes can simultaneously observe the
/// cache miss, fan out N API calls, and write back N copies of the
/// same envelope. The stampede lock elects a single leader (via
/// `SET <key>:lock <id> NX EX <ttl>` against Valkey) to do the API
/// call; followers wait on the cache key with bounded polling until
/// the leader's write becomes visible, then return.
///
/// ## TOML shape
///
/// ```toml
/// [adapter.fivetran.stampede]
/// backend = "valkey"
/// valkey_url = "rediss://valkey:6379/"
/// lock_ttl_seconds = 60
/// poll_timeout_seconds = 30
/// ```
///
/// ## Fail-open
///
/// When the lock backend is unreachable the client falls through to
/// the direct HTTP path (no stampede protection, but no block).
#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct FivetranStampedeConfig {
    /// Which backend to instantiate. Defaults to
    /// [`FivetranStampedeBackend::None`] so a stub block with no
    /// `backend` key is well-defined.
    #[serde(default)]
    pub backend: FivetranStampedeBackend,

    /// Connection URL for `backend = "valkey"`. Standard `redis://`
    /// (plain) or `rediss://` (TLS).
    ///
    /// It may embed a password (`redis://:password@host`), so it is a
    /// [`CredentialUrl`]: it prints without its password, query and
    /// fragment, and the config identity ignores a rotated password (#2339).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub valkey_url: Option<CredentialUrl>,

    /// Lock TTL applied to the `SET NX EX <ttl>` call. The lock
    /// auto-expires after this many seconds so a crashed leader
    /// doesn't park every follower forever. Defaults to 60s.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lock_ttl_seconds: Option<u64>,

    /// Hard cap on how long a follower will poll the cache before
    /// falling through to a direct HTTP fetch. Defaults to 30s.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub poll_timeout_seconds: Option<u64>,
}

impl FivetranStampedeConfig {
    /// Validate that the configured backend has all the fields it
    /// needs. Surfaces errors at config-load time via
    /// [`validate_fivetran_resilience`].
    pub fn validate(&self, adapter_name: &str) -> Result<(), ConfigError> {
        match self.backend {
            FivetranStampedeBackend::None => Ok(()),
            FivetranStampedeBackend::Valkey => {
                if self.valkey_url.as_ref().is_none_or(CredentialUrl::is_empty) {
                    Err(ConfigError::FivetranStampedeMissingField {
                        adapter: adapter_name.to_string().into(),
                        backend: self.backend.as_str().to_string().into(),
                        field: "valkey_url".into(),
                    })
                } else {
                    Ok(())
                }
            }
        }
    }
}

/// Circuit-breaker backend selector for the Fivetran adapter (Layer
/// 3). See [`FivetranCircuitBreakerConfig`] for the TOML shape.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum FivetranCircuitBreakerBackend {
    /// No-op breaker; state is always `Closed`. Default when the
    /// block is absent.
    #[default]
    None,
    /// Shared per-account state machine in Valkey. Requires the
    /// `valkey` Cargo feature.
    Valkey,
}

impl FivetranCircuitBreakerBackend {
    /// Stable wire-form string for log messages and OTLP attrs.
    pub fn as_str(self) -> &'static str {
        match self {
            FivetranCircuitBreakerBackend::None => "none",
            FivetranCircuitBreakerBackend::Valkey => "valkey",
        }
    }
}

/// Circuit-breaker config for the Fivetran adapter (Layer 3).
///
/// Trips after `failure_threshold` consecutive remote failures (5xx,
/// network errors, exhausted retries) and short-circuits subsequent
/// HTTP attempts with `FivetranError::CircuitOpen` until
/// `cooldown_seconds` elapses. State transitions follow the standard
/// `Closed → Open → HalfOpen → Closed` pattern, with exponentially
/// extended cooldown on repeated half-open failures (capped at
/// `cooldown_max_seconds`).
///
/// State is shared across processes via Valkey so a Fivetran outage
/// trips one breaker for the entire org rather than each process
/// independently tripping its own.
///
/// ## TOML shape
///
/// ```toml
/// [adapter.fivetran.circuit_breaker]
/// backend = "valkey"
/// valkey_url = "rediss://valkey:6379/"
/// failure_threshold = 5
/// window_seconds = 60
/// cooldown_seconds = 300
/// cooldown_max_seconds = 3600
/// ```
///
/// ## Fail-open
///
/// When the state store is unreachable the client behaves as if the
/// breaker is `Closed` — coordination failure must not refuse live
/// traffic.
#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct FivetranCircuitBreakerConfig {
    /// Which backend to instantiate. Defaults to
    /// [`FivetranCircuitBreakerBackend::None`] so a stub block with
    /// no `backend` key is well-defined.
    #[serde(default)]
    pub backend: FivetranCircuitBreakerBackend,

    /// Connection URL for `backend = "valkey"`. Standard `redis://`
    /// (plain) or `rediss://` (TLS).
    ///
    /// It may embed a password (`redis://:password@host`), so it is a
    /// [`CredentialUrl`]: it prints without its password, query and
    /// fragment, and the config identity ignores a rotated password (#2339).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub valkey_url: Option<CredentialUrl>,

    /// Consecutive failures required to transition `Closed → Open`.
    /// Defaults to 5 when unset.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failure_threshold: Option<u32>,

    /// Failure-counting window in seconds. Failures older than the
    /// window are not counted toward `failure_threshold`. Defaults
    /// to 60s when unset.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub window_seconds: Option<u64>,

    /// Initial cooldown (seconds) before the breaker transitions
    /// `Open → HalfOpen` for a probe. Defaults to 300s.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cooldown_seconds: Option<u64>,

    /// Upper bound on the exponentially-extended cooldown after
    /// repeated half-open failures. Defaults to 3600s.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cooldown_max_seconds: Option<u64>,
}

impl FivetranCircuitBreakerConfig {
    /// Validate that the configured backend has all the fields it
    /// needs. Surfaces errors at config-load time via
    /// [`validate_fivetran_resilience`].
    pub fn validate(&self, adapter_name: &str) -> Result<(), ConfigError> {
        match self.backend {
            FivetranCircuitBreakerBackend::None => Ok(()),
            FivetranCircuitBreakerBackend::Valkey => {
                if self.valkey_url.as_ref().is_none_or(CredentialUrl::is_empty) {
                    Err(ConfigError::FivetranCircuitBreakerMissingField {
                        adapter: adapter_name.to_string().into(),
                        backend: self.backend.as_str().to_string().into(),
                        field: "valkey_url".into(),
                    })
                } else {
                    Ok(())
                }
            }
        }
    }
}

/// Pipeline configuration — discriminated by the `type` field in TOML.
///
/// Defaults to [`Replication`](PipelineConfig::Replication) when `type` is
/// absent, preserving backward compatibility with existing configs.
///
/// ```toml
/// [pipeline.raw_replication]
/// # type = "replication"  # optional, this is the default
/// strategy = "incremental"
/// ...
/// ```
#[derive(Debug, Clone, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum PipelineConfig {
    Replication(Box<ReplicationPipelineConfig>),
    Transformation(Box<TransformationPipelineConfig>),
    Quality(Box<QualityPipelineConfig>),
    Snapshot(Box<SnapshotPipelineConfig>),
    Load(Box<LoadPipelineConfig>),
}

impl<'de> Deserialize<'de> for PipelineConfig {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        use serde::de::Error;

        // Deserialize into a generic TOML table to inspect the "type" field.
        let mut table = toml::Table::deserialize(deserializer)?;

        let pipeline_type = table
            .remove("type")
            .and_then(|v| v.as_str().map(String::from))
            .unwrap_or_else(|| "replication".into());

        let remaining = toml::Value::Table(table);

        match pipeline_type.as_str() {
            "replication" => remaining
                .try_into::<ReplicationPipelineConfig>()
                .map(|r| PipelineConfig::Replication(Box::new(r)))
                .map_err(D::Error::custom),
            "transformation" => remaining
                .try_into::<TransformationPipelineConfig>()
                .map(|t| PipelineConfig::Transformation(Box::new(t)))
                .map_err(D::Error::custom),
            "quality" => remaining
                .try_into::<QualityPipelineConfig>()
                .map(|q| PipelineConfig::Quality(Box::new(q)))
                .map_err(D::Error::custom),
            "snapshot" => remaining
                .try_into::<SnapshotPipelineConfig>()
                .map(|s| PipelineConfig::Snapshot(Box::new(s)))
                .map_err(D::Error::custom),
            "load" => remaining
                .try_into::<LoadPipelineConfig>()
                .map(|l| PipelineConfig::Load(Box::new(l)))
                .map_err(D::Error::custom),
            other => Err(D::Error::custom(format!(
                "unsupported pipeline type: '{other}'. Supported types: replication, transformation, quality, snapshot, load"
            ))),
        }
    }
}

impl JsonSchema for PipelineConfig {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        "PipelineConfig".into()
    }

    fn json_schema(generator: &mut schemars::SchemaGenerator) -> schemars::Schema {
        // Hand-written to mirror the custom `Deserialize` impl. A
        // `#[derive(JsonSchema)]` would derive from the struct shape and
        // miss two things: (a) the back-compat default that lets a
        // `[pipeline.x]` block omit `type` and parse as Replication, and
        // (b) the lowercased-on-disk discriminator value. Both are
        // empirically required: 43 of 47 committed POC pipelines omit
        // `type` (back-compat replication); the schema must accept that.
        //
        // Each arm composes the variant subschema with a `type` property
        // constraint via `allOf`. The variant structs deliberately omit
        // `serde(deny_unknown_fields)` — see the comment on
        // [`ReplicationPipelineConfig`] for the JSON Schema evaluation
        // detail that forces that choice. We use `anyOf` rather than
        // `oneOf` (which requires exactly-one match) because variant
        // shapes can overlap once `type` is omitted from the back-compat
        // arm; `anyOf` is the standard shape for tagged unions.
        fn arm(
            variant_schema: &schemars::Schema,
            type_name: &'static str,
            type_required: bool,
        ) -> schemars::Schema {
            let mut constraint = serde_json::json!({
                "type": "object",
                "properties": { "type": { "type": "string", "enum": [type_name] } }
            });
            if type_required {
                constraint["required"] = serde_json::json!(["type"]);
            }
            schemars::json_schema!({ "allOf": [variant_schema, constraint] })
        }

        let replication = generator.subschema_for::<ReplicationPipelineConfig>();
        let transformation = generator.subschema_for::<TransformationPipelineConfig>();
        let quality = generator.subschema_for::<QualityPipelineConfig>();
        let snapshot = generator.subschema_for::<SnapshotPipelineConfig>();
        let load = generator.subschema_for::<LoadPipelineConfig>();

        let arms = vec![
            arm(&replication, "replication", false),
            arm(&transformation, "transformation", true),
            arm(&quality, "quality", true),
            arm(&snapshot, "snapshot", true),
            arm(&load, "load", true),
        ];

        schemars::json_schema!({
            "description": "Pipeline configuration. The `type` field selects one of five variants — `replication` (default when omitted), `transformation`, `quality`, `snapshot`, or `load`. Each variant has its own field set; see the per-variant subschemas in `definitions`.",
            "anyOf": arms
        })
    }
}

impl PipelineConfig {
    /// Returns the pipeline type as a display string.
    pub fn pipeline_type_str(&self) -> &'static str {
        match self {
            Self::Replication(_) => "replication",
            Self::Transformation(_) => "transformation",
            Self::Quality(_) => "quality",
            Self::Snapshot(_) => "snapshot",
            Self::Load(_) => "load",
        }
    }

    /// Returns the execution config regardless of variant.
    pub fn execution(&self) -> &ExecutionConfig {
        match self {
            Self::Replication(r) => &r.execution,
            Self::Transformation(t) => &t.execution,
            Self::Quality(q) => &q.execution,
            Self::Snapshot(s) => &s.execution,
            Self::Load(l) => &l.execution,
        }
    }

    /// Returns the checks config regardless of variant.
    pub fn checks(&self) -> &ChecksConfig {
        match self {
            Self::Replication(r) => &r.checks,
            Self::Transformation(t) => &t.checks,
            Self::Quality(q) => &q.checks,
            Self::Snapshot(s) => &s.checks,
            Self::Load(l) => &l.checks,
        }
    }

    /// The check kinds the `rocky run` runner for this pipeline type actually
    /// executes — the single source of truth shared by the `rocky validate`
    /// inert-config lint and the `rocky discover` check-name projection.
    ///
    /// Keep this in lockstep with the runners in `rocky-cli`: `commands/run.rs`
    /// (replication) and `commands/run_local.rs` (`run_quality`).
    /// Transformation, snapshot, and load pipelines run no pipeline-level
    /// checks today, so they report an empty set.
    pub fn executed_check_kinds(&self) -> &'static [crate::checks::CheckKind] {
        use crate::checks::CheckKind::{Assertions, Custom, RowCount};
        match self {
            Self::Replication(_) => ReplicationPipelineConfig::EXECUTED_CHECK_KINDS,
            Self::Quality(_) => &[RowCount, Custom, Assertions],
            Self::Transformation(_) | Self::Snapshot(_) | Self::Load(_) => &[],
        }
    }

    /// The target block's `region` label, regardless of variant.
    pub fn target_region(&self) -> Option<&str> {
        match self {
            Self::Replication(r) => r.target.region.as_deref(),
            Self::Transformation(t) => t.target.region.as_deref(),
            Self::Quality(q) => q.target.region.as_deref(),
            Self::Snapshot(s) => s.target.region.as_deref(),
            Self::Load(l) => l.target.region.as_deref(),
        }
    }

    /// The source block's `region` label. The outer `None` means the
    /// pipeline type has no source block (transformation, quality, load);
    /// `Some(None)` means it has one with no label.
    pub fn source_region(&self) -> Option<Option<&str>> {
        match self {
            Self::Replication(r) => Some(r.source.region.as_deref()),
            Self::Snapshot(s) => Some(s.source.region.as_deref()),
            Self::Transformation(_) | Self::Quality(_) | Self::Load(_) => None,
        }
    }

    /// Returns the target adapter name regardless of variant.
    pub fn target_adapter(&self) -> &str {
        match self {
            Self::Replication(r) => &r.target.adapter,
            Self::Transformation(t) => &t.target.adapter,
            Self::Quality(q) => &q.target.adapter,
            Self::Snapshot(s) => &s.target.adapter,
            Self::Load(l) => &l.target.adapter,
        }
    }

    /// Returns the `depends_on` list for pipeline chaining.
    pub fn depends_on(&self) -> &[String] {
        match self {
            Self::Replication(r) => &r.depends_on,
            Self::Transformation(t) => &t.depends_on,
            Self::Quality(q) => &q.depends_on,
            Self::Snapshot(s) => &s.depends_on,
            Self::Load(l) => &l.depends_on,
        }
    }

    /// Returns the optional `[schedule]` block for native demand
    /// reconciliation, or `None` when the pipeline declares no schedule.
    pub fn schedule(&self) -> Option<&ScheduleConfig> {
        match self {
            Self::Replication(r) => r.schedule.as_ref(),
            Self::Transformation(t) => t.schedule.as_ref(),
            Self::Quality(q) => q.schedule.as_ref(),
            Self::Snapshot(s) => s.schedule.as_ref(),
            Self::Load(l) => l.schedule.as_ref(),
        }
    }

    /// Unwraps the replication config, returning `None` for other types.
    pub fn as_replication(&self) -> Option<&ReplicationPipelineConfig> {
        match self {
            Self::Replication(r) => Some(r.as_ref()),
            _ => None,
        }
    }

    /// Unwraps the transformation config, returning `None` for other types.
    pub fn as_transformation(&self) -> Option<&TransformationPipelineConfig> {
        match self {
            Self::Transformation(t) => Some(t.as_ref()),
            _ => None,
        }
    }

    /// Unwraps the quality config, returning `None` for other types.
    pub fn as_quality(&self) -> Option<&QualityPipelineConfig> {
        match self {
            Self::Quality(q) => Some(q.as_ref()),
            _ => None,
        }
    }

    /// Unwraps the snapshot config, returning `None` for other types.
    pub fn as_snapshot(&self) -> Option<&SnapshotPipelineConfig> {
        match self {
            Self::Snapshot(s) => Some(s.as_ref()),
            _ => None,
        }
    }

    /// Unwraps the load config, returning `None` for other types.
    pub fn as_load(&self) -> Option<&LoadPipelineConfig> {
        match self {
            Self::Load(l) => Some(l.as_ref()),
            _ => None,
        }
    }
}

/// Per-pipeline schedule declaration for native demand reconciliation.
///
/// Every field is optional; an absent `[pipeline.<name>.schedule]` block leaves
/// the pipeline with today's behavior (it runs only when invoked directly). A
/// pipeline may combine demand sources — `cron`, `after`, and `freshness` union,
/// so any one of them makes the pipeline due.
///
/// Unlike the five pipeline variant structs (which deliberately omit
/// `deny_unknown_fields` so the IDE schema can inject the `type` discriminator),
/// this struct **denies unknown fields**: a typo inside `[…schedule]` is a
/// silent scheduling bug — a misspelled `corn` key would leave a pipeline
/// unscheduled with no error — so the deserializer rejects it outright.
#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ScheduleConfig {
    /// Standard 5-field cron expression (minute hour day-of-month month
    /// day-of-week). When set, the pipeline is due at each occurrence.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cron: Option<String>,

    /// IANA timezone name (e.g. `"Europe/Lisbon"`) the `cron` occurrences are
    /// evaluated in. Falls back to the project `[schedule].timezone`, which
    /// itself defaults to `"UTC"`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timezone: Option<String>,

    /// Upstream pipelines this one runs after. The pipeline is due once every
    /// listed pipeline has a successful run that completed after this
    /// pipeline's own latest success started (a partial-success run does not
    /// count as an upstream success).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub after: Vec<String>,

    /// When `true`, the pipeline is due once its own run-staleness exceeds its
    /// freshness budget (resolved from per-model `max_lag_seconds`, falling
    /// back to the project `[freshness].expected_lag_seconds`). This is
    /// run-staleness only — the reconciler never queries the warehouse.
    #[serde(default)]
    pub freshness: bool,

    /// Catch-up policy when more than one cron occurrence elapsed since the
    /// last fire: `"latest"` (default) fires one demand at the most recent
    /// missed occurrence; `"skip"` advances the anchor and runs nothing.
    /// `"all"` is rejected at validation — runs are watermark-driven, not
    /// windowed, so replaying every missed occurrence is pure cost.
    #[serde(default = "default_catchup")]
    pub catchup: String,

    /// In-tick immediate re-submissions on failure. The reconciler never
    /// sleeps between attempts; minutes-scale spacing is the always-on
    /// cross-tick throttle, not this knob. Default `0` (off).
    #[serde(default)]
    pub retry: ScheduleRetryConfig,

    /// Scheduler-level timeout in minutes for a launched run. `0` (default)
    /// means no scheduler-level timeout — the run's own limits apply.
    #[serde(default)]
    pub timeout_minutes: u64,

    /// When `false`, demand is suppressed but the config is kept. Default
    /// `true`.
    #[serde(default = "default_true_config")]
    pub enabled: bool,
}

/// In-tick retry budget for a scheduled pipeline.
#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ScheduleRetryConfig {
    /// Maximum number of *additional* immediate re-submissions after the first
    /// attempt fails. `0` means the first attempt is the only one.
    #[serde(default)]
    pub max: u32,
}

/// Project-level schedule defaults (`[schedule]`).
///
/// Supplies the fallback timezone for per-pipeline `cron` blocks that omit
/// their own, plus the resident-loop poll cadence consumed by a later phase.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ScheduleDefaultsConfig {
    /// Default IANA timezone for per-pipeline cron evaluation. Default `"UTC"`.
    #[serde(default = "default_schedule_timezone")]
    pub timezone: String,

    /// Poll cadence in seconds for the resident scheduler loop. Not consumed
    /// by the one-shot tick; reserved for the resident-loop phase. Default
    /// `15`.
    #[serde(default = "default_poll_interval_seconds")]
    pub poll_interval_seconds: u64,
}

impl Default for ScheduleDefaultsConfig {
    fn default() -> Self {
        Self {
            timezone: default_schedule_timezone(),
            poll_interval_seconds: default_poll_interval_seconds(),
        }
    }
}

fn default_catchup() -> String {
    "latest".to_string()
}

fn default_schedule_timezone() -> String {
    "UTC".to_string()
}

fn default_poll_interval_seconds() -> u64 {
    15
}

/// Replication pipeline configuration.
///
/// Copies tables from a source to a target using schema pattern discovery,
/// with optional incremental strategy, metadata columns, governance, and
/// data quality checks.
// `deny_unknown_fields` is intentionally absent from the 5 pipeline variant
// structs: the IDE schema's `PipelineConfig::json_schema` impl injects the
// `type` discriminator via an `allOf` branch, which under JSON Schema's
// Draft-07 evaluation model is rejected by the variant struct's
// `additionalProperties: false`. The deserializer for `PipelineConfig`
// strips `type` before delegating to the variant — runtime parsing is
// unaffected — but the IDE validates raw TOML, so the schema must permit
// `type` as an explicit property without falling back to declaring it on
// every variant struct. Net: pipeline-block typos slip past the IDE
// schema; everything outside the pipeline section stays strict.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct ReplicationPipelineConfig {
    /// Replication strategy. Accepted values:
    ///
    /// - `"incremental"` — append rows past the source-side watermark.
    /// - `"full_refresh"` — `CREATE OR REPLACE TABLE … AS SELECT …`.
    /// - `"merge"` — upserts the whole source table into the target via
    ///   `MERGE INTO … USING (SELECT … FROM source) ON merge_keys WHEN MATCHED
    ///   UPDATE SET … WHEN NOT MATCHED INSERT …`. It applies no watermark
    ///   filter, so every run reads all source rows. Requires `merge_keys` (or
    ///   `merge_keys_fallback`) to be set.
    /// - `"view"` — emits a `CREATE OR REPLACE VIEW` over the source. Every
    ///   read against the target re-runs the SELECT; no row movement.
    /// - `"materialized_view"` — warehouse-managed materialized view.
    ///   Supported on Databricks, Snowflake, and BigQuery; DuckDB/Trino
    ///   surface an unsupported-dialect error.
    /// - `"dynamic_table"` — Snowflake-only. Not configurable at the
    ///   pipeline level today (the strategy needs a `target_lag` specifier
    ///   that the pipeline block doesn't expose); declare it on a
    ///   transformation model's sidecar TOML instead.
    #[serde(default = "default_strategy")]
    pub strategy: String,

    /// Timestamp column for incremental strategy.
    #[serde(default = "default_timestamp_column")]
    pub timestamp_column: String,

    /// Unique-key columns for `strategy = "merge"`. The `MERGE` statement
    /// joins source rows onto the target on these columns; matched rows are
    /// updated, unmatched rows are inserted.
    ///
    /// Required when `strategy = "merge"` and `merge_keys_fallback` is
    /// absent. Ignored for other strategies.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub merge_keys: Option<Vec<String>>,

    /// Fallback unique-key columns used when `merge_keys` is not configured.
    /// Provides a single source of merge-key defaults for callers that
    /// derive keys from another source (e.g. the discovery adapter) but
    /// still want pipeline-level control.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub merge_keys_fallback: Option<Vec<String>>,

    /// Metadata columns added during replication.
    #[serde(default)]
    pub metadata_columns: Vec<MetadataColumnConfig>,

    /// Source configuration.
    pub source: PipelineSourceConfig,

    /// Target configuration.
    pub target: PipelineTargetConfig,

    /// Data quality checks.
    #[serde(default)]
    pub checks: ChecksConfig,

    /// Execution settings (concurrency, retries, etc.).
    #[serde(default)]
    pub execution: ExecutionConfig,

    /// Pipeline dependencies for chaining.
    #[serde(default)]
    pub depends_on: Vec<String>,

    /// Optional native-schedule declaration. See [`ScheduleConfig`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schedule: Option<ScheduleConfig>,

    /// Per-`(connector, table)` overrides applied on top of the pipeline
    /// defaults. Each rule matches against a discovered connector +
    /// table pair and, when matched, replaces selected pipeline-level
    /// fields with override-supplied values.
    ///
    /// Resolution is **per-field most-specific-match-wins**: for each
    /// overrideable field, the most specific matching rule that
    /// explicitly sets that field wins; less-specific rules contribute
    /// values only for fields they actually set. Specificity ranking
    /// (highest to lowest):
    ///
    /// 1. Both `match.connector` AND `match.table` set, with
    ///    `match.table` a literal (no glob).
    /// 2. Both set, with `match.table` containing a `*` or `?` glob.
    /// 3. Only `match.connector` set.
    /// 4. Only `match.table` set.
    ///
    /// Ties at the same specificity tier for a `(connector, table)`
    /// pair are rejected at parse time as ambiguous.
    ///
    /// Empty by default — projects that don't need per-table tweaking
    /// pay nothing in JSON output, schema surface area, or runtime
    /// cost.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub table_overrides: Vec<TableOverride>,

    /// When `true`, the replication runner skips ("prunes") any table whose
    /// source is provably unchanged since the last successful copy — detected
    /// via the adapter's `source_change_marker` (a `DESCRIBE DETAIL`-derived
    /// marker on Databricks; adapters without a cheap change signal always
    /// copy). A pruned table runs no copy and no data checks: the runner emits
    /// no materialization and records it under `excluded_tables` with reason
    /// `"unchanged_since_last_copy"`.
    ///
    /// Downstream continuity — and preserving the table's prior check results —
    /// is then the orchestrator's job. The Dagster integration treats a pruned,
    /// unmaterialized key as unchanged via `satisfy_empty_outputs`; enabling
    /// pruning without an orchestrator that handles unmaterialized keys drops
    /// the table from the run.
    ///
    /// Defaults to `false` — opt in per pipeline, since silently skipping
    /// copies is a behavior change. The marker is compared against the
    /// target's recorded last-copied value (never wall-clock), so a failed
    /// prior run cannot cause a false skip. Pass `--no-prune` to `rocky run`
    /// to force a full pass (e.g. after a manual target-side mutation).
    ///
    /// An `incremental` table is never pruned until it has a
    /// recorded watermark: its first run always copies, even when the marker
    /// matches, because a table with no watermark has nothing recorded for
    /// the next incremental run to append from. A `full_refresh` table has no
    /// such condition.
    #[serde(default)]
    pub prune_unchanged: bool,
}

/// Backward-compatible alias for [`ReplicationPipelineConfig`].
pub type PipelineConfigV2 = ReplicationPipelineConfig;

/// A per-`(connector, table)` override rule on a replication pipeline.
///
/// Authored as one TOML array entry under
/// `[[pipeline.<name>.table_overrides]]`. Each field except `match_` is
/// optional — `None` means "inherit from the pipeline-level default."
/// The resolver applies overrides with per-field most-specific-wins
/// semantics; see [`ReplicationPipelineConfig::table_overrides`] for the
/// ranking.
///
/// # Example
///
/// ```toml
/// [[pipeline.raw.table_overrides]]
/// match.connector = "stripe_main"
/// match.table     = "pii_users"
/// merge_keys      = ["user_id", "tenant_id"]
/// ```
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct TableOverride {
    /// Match criteria — at least one of `connector` or `table` must be
    /// set. A rule with neither (or a `match` block omitted entirely)
    /// is rejected at parse time (use pipeline-level fields to change
    /// defaults for all tables). `default` lets serde deserialize an
    /// override missing the whole `match` block; the validator catches
    /// the resulting empty match.
    #[serde(rename = "match", default)]
    pub match_: TableMatch,

    /// Override for [`ReplicationPipelineConfig::strategy`]. `None`
    /// inherits the pipeline default.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub strategy: Option<String>,

    /// Override for [`ReplicationPipelineConfig::merge_keys`]. `None`
    /// inherits the pipeline default.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub merge_keys: Option<Vec<String>>,

    /// Override for
    /// [`ReplicationPipelineConfig::merge_keys_fallback`]. `None`
    /// inherits the pipeline default.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub merge_keys_fallback: Option<Vec<String>>,

    /// Override for [`ReplicationPipelineConfig::timestamp_column`].
    /// `None` inherits the pipeline default.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timestamp_column: Option<String>,

    /// When `Some(false)`, the matched `(connector, table)` pairs are
    /// dropped from the run and surfaced under
    /// `RunOutput.excluded_tables` with
    /// `reason = "table_override_disabled"`. Net-new field with no
    /// pipeline-level counterpart — disabling a whole pipeline is
    /// already covered by removing the pipeline block.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub enabled: Option<bool>,
}

/// Match criteria for a [`TableOverride`].
///
/// At least one of `connector` or `table` must be set (`None` for both
/// is rejected at parse time as redundant — use pipeline-level fields
/// to change defaults globally).
///
/// `connector` matches against either
/// [`crate::source::DiscoveredConnector::id`] (the stable
/// adapter-side identifier — e.g. a Fivetran connector_id) **or**
/// [`crate::source::DiscoveredConnector::schema`] (the human-meaningful
/// source schema name — e.g. `src__acme__shopify`). String equality on
/// either match wins.
///
/// `table` matches against
/// [`crate::source::DiscoveredTable::name`]. Supports `*` (zero or more
/// characters) and `?` (exactly one character) glob wildcards; presence
/// of either character switches the value from literal to glob.
///
/// # Reserved
///
/// `table` and `id` are reserved as schema-pattern component names —
/// configs that use either as a component in
/// [`SchemaPatternConfig::components`] are rejected at parse time to
/// avoid colliding with `--filter table=` and `--filter id=`.
#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct TableMatch {
    /// Connector match — equals either `DiscoveredConnector.id` or
    /// `DiscoveredConnector.schema`. `None` matches every connector.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub connector: Option<String>,

    /// Table-name match. Literal when no `*`/`?`; glob otherwise.
    /// `None` matches every table.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub table: Option<String>,
}

/// The set of fields a [`TableOverride`] can change, after the
/// per-field most-specific-match-wins resolver has merged the matching
/// rules for a given `(connector, table)` pair.
///
/// Fields that no matching rule set remain `None` so callers can
/// distinguish "use pipeline default" from "explicitly cleared."
/// Construct via [`resolve_table_override`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ResolvedTableOverride {
    pub strategy: Option<String>,
    pub merge_keys: Option<Vec<String>>,
    pub merge_keys_fallback: Option<Vec<String>>,
    pub timestamp_column: Option<String>,
    pub enabled: Option<bool>,
}

impl ResolvedTableOverride {
    /// Returns `true` when this override carries no field overrides at
    /// all — equivalent to "no rule matched."
    pub fn is_empty(&self) -> bool {
        self.strategy.is_none()
            && self.merge_keys.is_none()
            && self.merge_keys_fallback.is_none()
            && self.timestamp_column.is_none()
            && self.enabled.is_none()
    }
}

/// Specificity tier of a [`TableMatch`] for a given `(connector,
/// table)` pair, used by [`resolve_table_override`] to break per-field
/// ties.
///
/// Variants are ordered from most-specific to least-specific so the
/// resolver can sort by `(rule_tier, declaration_order)` and pick the
/// first rule that sets each field.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum MatchSpecificity {
    /// Both `connector` and `table` set, with a literal table.
    BothLiteralTable = 0,
    /// Both `connector` and `table` set, with a glob table.
    BothGlobTable = 1,
    /// Only `connector` set.
    ConnectorOnly = 2,
    /// Only `table` set.
    TableOnly = 3,
}

impl TableMatch {
    /// Returns `true` when the rule's connector half (if any) matches
    /// the given discovered connector. A rule with no `connector`
    /// constraint matches everything.
    ///
    /// `connector_schema` is `DiscoveredConnector.schema`. Both the id
    /// and schema axes are checked — OR semantics — so users can write
    /// `match.connector = "stripe_main"` against either identity.
    pub fn matches_connector(&self, connector_id: &str, connector_schema: &str) -> bool {
        let Some(pattern) = self.connector.as_deref() else {
            return true;
        };
        pattern == connector_id || pattern == connector_schema
    }

    /// Returns `true` when the rule's table half (if any) matches the
    /// given discovered table name. A rule with no `table` constraint
    /// matches every table; a value containing `*` or `?` is treated
    /// as a glob, otherwise literal equality.
    pub fn matches_table(&self, table_name: &str) -> bool {
        let Some(pattern) = self.table.as_deref() else {
            return true;
        };
        if pattern_is_glob(pattern) {
            glob_match(pattern, table_name)
        } else {
            pattern == table_name
        }
    }

    /// Returns `true` when both halves match. The full match predicate
    /// used by [`resolve_table_override`].
    pub fn matches(&self, connector_id: &str, connector_schema: &str, table_name: &str) -> bool {
        self.matches_connector(connector_id, connector_schema) && self.matches_table(table_name)
    }

    /// Specificity tier — see [`MatchSpecificity`]. Panics if both
    /// halves are `None` (parse-time validation must reject that case
    /// via [`validate_replication_overrides`]).
    fn specificity(&self) -> MatchSpecificity {
        match (self.connector.as_deref(), self.table.as_deref()) {
            (Some(_), Some(t)) if pattern_is_glob(t) => MatchSpecificity::BothGlobTable,
            (Some(_), Some(_)) => MatchSpecificity::BothLiteralTable,
            (Some(_), None) => MatchSpecificity::ConnectorOnly,
            (None, Some(_)) => MatchSpecificity::TableOnly,
            (None, None) => unreachable!(
                "empty TableMatch should be rejected by validate_replication_overrides"
            ),
        }
    }
}

/// Returns `true` when `pattern` contains a glob metacharacter
/// (`*` or `?`).
fn pattern_is_glob(pattern: &str) -> bool {
    pattern.contains('*') || pattern.contains('?')
}

/// Hand-rolled `*`/`?` glob matcher. `*` matches zero or more
/// characters; `?` matches exactly one. No character classes, no
/// alternation. Returns `true` when `pattern` matches `text` against
/// the entire input.
///
/// Implementation is a straightforward backtracking matcher over byte
/// slices. Table names are ASCII (warehouse identifier conventions),
/// so byte-level comparison is correct.
pub(crate) fn glob_match(pattern: &str, text: &str) -> bool {
    let pat = pattern.as_bytes();
    let txt = text.as_bytes();
    let mut pi = 0usize;
    let mut ti = 0usize;
    // Snapshots used to back up after a failed `*` consumption.
    let mut star_pi: Option<usize> = None;
    let mut star_ti: usize = 0;

    while ti < txt.len() {
        if pi < pat.len() && pat[pi] == b'*' {
            star_pi = Some(pi);
            star_ti = ti;
            pi += 1;
        } else if pi < pat.len() && (pat[pi] == b'?' || pat[pi] == txt[ti]) {
            pi += 1;
            ti += 1;
        } else if let Some(sp) = star_pi {
            pi = sp + 1;
            star_ti += 1;
            ti = star_ti;
        } else {
            return false;
        }
    }

    // Consume any trailing `*`s.
    while pi < pat.len() && pat[pi] == b'*' {
        pi += 1;
    }

    pi == pat.len()
}

/// Validates a glob pattern. Today the only invalid forms are an empty
/// pattern (`""`) — every other byte sequence is a valid `*`/`?` glob.
/// Returns the offending pattern string when invalid.
fn validate_glob_pattern(pattern: &str) -> Result<(), String> {
    if pattern.is_empty() {
        return Err("empty glob pattern".to_string());
    }
    Ok(())
}

/// Resolves the effective per-field override for a `(connector_id,
/// connector_schema, table_name)` triple against an ordered list of
/// [`TableOverride`] rules.
///
/// Walks every matching rule in increasing specificity order
/// (most-specific first; ties broken by declaration order). For each
/// overrideable field, the first rule that explicitly sets it wins;
/// less-specific rules contribute values only for fields they actually
/// set. Returns an empty [`ResolvedTableOverride`] when no rule
/// matches.
///
/// # Example
///
/// Given:
///
/// ```toml
/// [[pipeline.raw.table_overrides]]
/// match.connector  = "stripe_main"
/// timestamp_column = "_stripe_synced"
///
/// [[pipeline.raw.table_overrides]]
/// match.connector = "stripe_main"
/// match.table     = "pii_users"
/// merge_keys      = ["user_id", "tenant_id"]
/// ```
///
/// For `("conn_xyz", "stripe_main", "pii_users")` the resolver
/// returns `merge_keys = ["user_id", "tenant_id"]` (from the
/// more-specific rule) **and** `timestamp_column = "_stripe_synced"`
/// (from the less-specific rule). Both are applied — per-field, not
/// whole-rule.
pub fn resolve_table_override(
    rules: &[TableOverride],
    connector_id: &str,
    connector_schema: &str,
    table_name: &str,
) -> ResolvedTableOverride {
    // Collect matching rules paired with their specificity tier.
    let mut matched: Vec<(MatchSpecificity, usize, &TableOverride)> = rules
        .iter()
        .enumerate()
        .filter(|(_, rule)| {
            rule.match_
                .matches(connector_id, connector_schema, table_name)
        })
        .map(|(idx, rule)| (rule.match_.specificity(), idx, rule))
        .collect();

    // Sort by (specificity, declaration index) — most specific first.
    matched.sort_by_key(|(spec, idx, _)| (*spec, *idx));

    let mut resolved = ResolvedTableOverride::default();
    for (_, _, rule) in &matched {
        if resolved.strategy.is_none() && rule.strategy.is_some() {
            resolved.strategy = rule.strategy.clone();
        }
        if resolved.merge_keys.is_none() && rule.merge_keys.is_some() {
            resolved.merge_keys = rule.merge_keys.clone();
        }
        if resolved.merge_keys_fallback.is_none() && rule.merge_keys_fallback.is_some() {
            resolved.merge_keys_fallback = rule.merge_keys_fallback.clone();
        }
        if resolved.timestamp_column.is_none() && rule.timestamp_column.is_some() {
            resolved.timestamp_column = rule.timestamp_column.clone();
        }
        if resolved.enabled.is_none() && rule.enabled.is_some() {
            resolved.enabled = rule.enabled;
        }
    }
    resolved
}

/// Transformation pipeline configuration.
///
/// Orchestrates `.sql` / `.rocky` model compilation and execution as a
/// first-class pipeline, with its own execution, checks, and governance
/// settings. Model-level strategy (incremental, merge, time_interval, etc.)
/// is defined in each model's sidecar TOML, not at the pipeline level.
///
/// ```toml
/// [pipeline.silver]
/// type = "transformation"
/// models = "models/**"
///
/// [pipeline.silver.target]
/// adapter = "databricks_prod"
/// [pipeline.silver.target.governance]
/// auto_create_schemas = true
///
/// [pipeline.silver.execution]
/// concurrency = 8
/// ```
// See note on [`ReplicationPipelineConfig`] for why no `deny_unknown_fields`.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct TransformationPipelineConfig {
    /// Glob pattern for model files, relative to the config file directory.
    /// Default: `"models/**"`.
    #[serde(default = "default_models_glob")]
    pub models: String,

    /// Allow `rocky run` to succeed when the models directory does not exist.
    /// Default `false`: a missing models directory fails the run and is a
    /// `rocky validate` error, so a moved or mistyped directory is not a
    /// silent no-op. Set `true` for a pipeline that has no models on
    /// purpose, for example one that only loads seeds. An existing directory
    /// with no models still fails either way.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub allow_empty_models: bool,

    /// Target configuration (adapter + governance).
    pub target: TransformationTargetConfig,

    /// Data quality checks. A transformation run does not execute them, and
    /// `rocky validate` warns (V034) about each one that is set.
    #[serde(default)]
    pub checks: ChecksConfig,

    /// Execution settings (concurrency, retries, etc.).
    #[serde(default)]
    pub execution: ExecutionConfig,

    /// Pipeline dependencies for chaining.
    #[serde(default)]
    pub depends_on: Vec<String>,

    /// Optional native-schedule declaration. See [`ScheduleConfig`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schedule: Option<ScheduleConfig>,

    /// External sources the pipeline's models read, with optional freshness
    /// expectations checked by `rocky freshness`. Declared as
    /// `[[pipeline.<name>.sources]]`. See
    /// [`crate::source_freshness::PipelineSourceConfig`].
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub sources: Vec<crate::source_freshness::PipelineSourceConfig>,
}

fn default_models_glob() -> String {
    "models/**".to_string()
}

/// Target configuration for transformation pipelines.
///
/// Unlike replication targets (which use `catalog_template` / `schema_template`
/// for dynamic routing), transformation targets only need an adapter reference
/// and optional governance — the actual catalog/schema/table is defined per-model
/// in sidecar TOML files.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct TransformationTargetConfig {
    /// Name of the adapter to use (references a key in `[adapter.*]`).
    /// Defaults to `"default"`.
    #[serde(default = "default_adapter_name")]
    pub adapter: String,

    /// Governance settings for the target.
    #[serde(default)]
    pub governance: GovernanceConfig,

    /// Region label where the target stores the data. See
    /// [`ResidencyConfig`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub region: Option<String>,
}

// ---- Quality pipeline ----

/// Quality pipeline configuration — standalone data quality checks.
///
/// Runs checks against existing tables without any data movement.
///
/// ```toml
/// [pipeline.nightly_dq]
/// type = "quality"
///
/// [pipeline.nightly_dq.target]
/// adapter = "databricks_prod"
///
/// [[pipeline.nightly_dq.tables]]
/// catalog = "acme_warehouse"
/// schema = "raw__us_west__shopify"
///
/// [pipeline.nightly_dq.checks]
/// enabled = true
/// freshness = { threshold_seconds = 86400 }
/// ```
// See note on [`ReplicationPipelineConfig`] for why no `deny_unknown_fields`.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct QualityPipelineConfig {
    /// Target adapter for running check queries.
    pub target: QualityTargetConfig,

    /// Tables to check. Each entry specifies catalog + schema, and
    /// optionally a specific table (omit for all tables in the schema).
    #[serde(default)]
    pub tables: Vec<TableRef>,

    /// Data quality checks to run.
    pub checks: ChecksConfig,

    /// Execution settings (concurrency, retries, etc.).
    #[serde(default)]
    pub execution: ExecutionConfig,

    /// Pipeline dependencies for chaining.
    #[serde(default)]
    pub depends_on: Vec<String>,

    /// Optional native-schedule declaration. See [`ScheduleConfig`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schedule: Option<ScheduleConfig>,
}

/// Target configuration for quality pipelines (adapter reference only).
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct QualityTargetConfig {
    /// Name of the adapter to use (references a key in `[adapter.*]`).
    #[serde(default = "default_adapter_name")]
    pub adapter: String,

    /// Region label where the checked data lives. See
    /// [`ResidencyConfig`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub region: Option<String>,
}

/// A reference to a specific catalog/schema/table for quality checks
/// and snapshot pipelines.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct TableRef {
    pub catalog: String,
    pub schema: String,
    /// Specific table name. When `None`, all tables in the schema are checked.
    #[serde(default)]
    pub table: Option<String>,
}

// ---- Snapshot pipeline (SCD Type 2) ----

/// Snapshot pipeline configuration — SCD Type 2 slowly-changing dimension capture.
///
/// Tracks historical changes to a source table by maintaining `valid_from` /
/// `valid_to` columns in the target history table.
///
/// ```toml
/// [pipeline.customer_history]
/// type = "snapshot"
/// unique_key = ["customer_id"]
/// updated_at = "updated_at"
///
/// [pipeline.customer_history.source]
/// adapter = "databricks_prod"
/// catalog = "raw_catalog"
/// schema = "raw__us_west__shopify"
/// table = "customers"
///
/// [pipeline.customer_history.target]
/// adapter = "databricks_prod"
/// catalog = "acme_warehouse"
/// schema = "silver__scd"
/// table = "customers_history"
/// ```
// See note on [`ReplicationPipelineConfig`] for why no `deny_unknown_fields`.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct SnapshotPipelineConfig {
    /// Column(s) that uniquely identify a row in the source table.
    pub unique_key: Vec<String>,

    /// Column used to detect changes (compared between runs).
    pub updated_at: String,

    /// When true, rows deleted from the source get their `valid_to` set
    /// to the current timestamp in the target. Default: false.
    #[serde(default)]
    pub invalidate_hard_deletes: bool,

    /// Source table reference (single table, not pattern-based discovery).
    pub source: SnapshotSourceConfig,

    /// Target history table.
    pub target: SnapshotTargetConfig,

    /// Data quality checks run after snapshot.
    #[serde(default)]
    pub checks: ChecksConfig,

    /// Execution settings.
    #[serde(default)]
    pub execution: ExecutionConfig,

    /// Pipeline dependencies for chaining.
    #[serde(default)]
    pub depends_on: Vec<String>,

    /// Optional native-schedule declaration. See [`ScheduleConfig`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schedule: Option<ScheduleConfig>,
}

/// Source table for a snapshot pipeline (explicit single-table reference).
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SnapshotSourceConfig {
    /// Name of the adapter to use (references a key in `[adapter.*]`).
    #[serde(default = "default_adapter_name")]
    pub adapter: String,
    pub catalog: String,
    pub schema: String,
    pub table: String,
    /// Region label where the source data lives. See [`ResidencyConfig`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub region: Option<String>,
}

/// Target table for a snapshot pipeline (explicit single-table reference + governance).
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SnapshotTargetConfig {
    /// Name of the adapter to use (references a key in `[adapter.*]`).
    #[serde(default = "default_adapter_name")]
    pub adapter: String,
    pub catalog: String,
    pub schema: String,
    pub table: String,
    #[serde(default)]
    pub governance: GovernanceConfig,
    /// Region label where the target stores the data. See
    /// [`ResidencyConfig`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub region: Option<String>,
}

// ---- Load pipeline (file ingestion) ----

/// Load pipeline configuration -- ingest files (CSV, Parquet, JSONL) into a warehouse.
///
/// Loads data from a local directory into a target catalog/schema. The format
/// can be auto-detected from file extensions or set explicitly.
///
/// ```toml
/// [pipeline.load_data]
/// type = "load"
/// source_dir = "data/"
/// format = "csv"
///
/// [pipeline.load_data.target]
/// adapter = "prod"
/// catalog = "warehouse"
/// schema = "raw"
///
/// [pipeline.load_data.options]
/// batch_size = 5000
/// create_table = true
/// truncate_first = false
/// csv_delimiter = ","
/// csv_has_header = true
/// ```
// See note on [`ReplicationPipelineConfig`] for why no `deny_unknown_fields`.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct LoadPipelineConfig {
    /// Directory or glob pattern for source files, relative to the config file.
    pub source_dir: String,

    /// Explicit file format. When omitted, auto-detected from file extensions.
    #[serde(default)]
    pub format: Option<LoadFileFormat>,

    /// Target table location.
    pub target: LoadTargetConfig,

    /// Load options (batch size, create/truncate behavior, CSV settings).
    #[serde(default)]
    pub options: LoadOptionsConfig,

    /// Optional data contract that gates the load. When set, each file is
    /// loaded into a staging table, validated against the contract, and
    /// promoted to the target only if validation passes. On failure the
    /// staging table is dropped and the target is left untouched.
    #[serde(default)]
    pub contract: Option<crate::contracts::ContractConfig>,

    /// Data quality checks run after loading.
    #[serde(default)]
    pub checks: ChecksConfig,

    /// Execution settings (concurrency, retries, etc.).
    #[serde(default)]
    pub execution: ExecutionConfig,

    /// Pipeline dependencies for chaining.
    #[serde(default)]
    pub depends_on: Vec<String>,

    /// Optional native-schedule declaration. See [`ScheduleConfig`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schedule: Option<ScheduleConfig>,
}

/// File format for load pipelines, parsed from TOML.
///
/// Mirrors `rocky_adapter_sdk::FileFormat` but lives in rocky-core to
/// avoid a hard dependency from config parsing to the adapter SDK.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum LoadFileFormat {
    Csv,
    Parquet,
    #[serde(alias = "json_lines")]
    JsonLines,
}

impl std::fmt::Display for LoadFileFormat {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Csv => write!(f, "csv"),
            Self::Parquet => write!(f, "parquet"),
            Self::JsonLines => write!(f, "json_lines"),
        }
    }
}

/// Target configuration for load pipelines.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct LoadTargetConfig {
    /// Name of the adapter to use (references a key in `[adapter.*]`).
    #[serde(default = "default_adapter_name")]
    pub adapter: String,

    /// Target catalog name.
    pub catalog: String,

    /// Target schema name.
    pub schema: String,

    /// Optional explicit table name. When omitted, derives from the file name
    /// (e.g., `orders.csv` -> table `orders`).
    #[serde(default)]
    pub table: Option<String>,

    /// Governance settings for the target.
    #[serde(default)]
    pub governance: GovernanceConfig,

    /// Region label where the target stores the data. See
    /// [`ResidencyConfig`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub region: Option<String>,
}

/// Load-specific options parsed from TOML.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct LoadOptionsConfig {
    /// Number of rows per INSERT batch. Default: 10,000.
    #[serde(default = "default_load_batch_size")]
    pub batch_size: usize,

    /// Create the target table if it does not exist. Default: true.
    #[serde(default = "default_true_config")]
    pub create_table: bool,

    /// Truncate the target table before loading. Default: false.
    #[serde(default)]
    pub truncate_first: bool,

    /// CSV-specific: field delimiter character. Default: `,`.
    #[serde(default = "default_csv_delimiter_config")]
    pub csv_delimiter: String,

    /// CSV-specific: whether the first row is a header. Default: true.
    #[serde(default = "default_true_config")]
    pub csv_has_header: bool,
}

fn default_load_batch_size() -> usize {
    10_000
}

fn default_true_config() -> bool {
    true
}

fn default_csv_delimiter_config() -> String {
    ",".to_string()
}

impl Default for LoadOptionsConfig {
    fn default() -> Self {
        Self {
            batch_size: default_load_batch_size(),
            create_table: true,
            truncate_first: false,
            csv_delimiter: default_csv_delimiter_config(),
            csv_has_header: true,
        }
    }
}

fn default_adapter_name() -> String {
    "default".to_string()
}

fn default_strategy() -> String {
    "incremental".to_string()
}

/// Default watermark column used by Fivetran-sourced pipelines.
pub const DEFAULT_TIMESTAMP_COLUMN: &str = "_fivetran_synced";

/// Common watermark column names used in compaction dedup detection.
pub const WATERMARK_COLUMNS: &[&str] = &[DEFAULT_TIMESTAMP_COLUMN, "_loaded_at", "_synced_at"];

fn default_timestamp_column() -> String {
    DEFAULT_TIMESTAMP_COLUMN.to_string()
}

/// Pipeline source configuration.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct PipelineSourceConfig {
    /// Name of the adapter to use (references a key in `[adapter.*]`).
    /// Defaults to `"default"` — resolved against the adapter map in
    /// [`normalize_rocky_config`].
    #[serde(default = "default_adapter_name")]
    pub adapter: String,

    /// Source catalog name.
    pub catalog: Option<String>,

    /// Schema pattern for parsing source schema names.
    pub schema_pattern: SchemaPatternConfig,

    /// Optional discovery configuration.
    #[serde(default)]
    pub discovery: Option<DiscoveryConfig>,

    /// Region label where the source data lives. See [`ResidencyConfig`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub region: Option<String>,
}

/// Action when `rocky discover` detects a cross-source collision — the same
/// external object id mapped to more than one target path.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum OnCollision {
    /// Collision detection disabled (default — fully backwards compatible).
    #[default]
    Off,
    /// Report collisions in `collision_candidates` and emit an event, but do
    /// not fail the discover.
    Warn,
    /// Report collisions and fail the discover, so a colliding onboard cannot
    /// silently create a catalog/table.
    Error,
}

/// Discovery configuration within a pipeline source.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct DiscoveryConfig {
    /// Name of the adapter to use for discovery (references a key in `[adapter.*]`).
    /// Defaults to `"default"`.
    #[serde(default = "default_adapter_name")]
    pub adapter: String,

    /// When `true`, `rocky discover` diffs the discovered source inventory
    /// against the prior persisted snapshot and reports first-seen sources in
    /// `new_sources`. Off by default — the diff and its state write only happen
    /// when opted in, so existing projects pay nothing.
    #[serde(default)]
    pub report_new_sources: bool,

    /// What to do when discover finds the same external object id mapped to
    /// more than one target path (likely the same object onboarded twice).
    /// `off` (default) skips detection entirely; `warn` reports
    /// `collision_candidates` + emits an event; `error` additionally fails the
    /// discover. Only adapters that supply `external_object_id` (e.g. Fivetran)
    /// participate; others are silently skipped.
    #[serde(default)]
    pub on_collision: OnCollision,

    /// Optional `[pipeline.<name>.source.discovery.sync]` table. When it sets
    /// `wait = true`, `rocky run` waits for a running source sync to finish
    /// before it reads the source. Absent means no wait and no extra requests.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sync: Option<DiscoverySyncConfig>,
}

/// What `rocky run` does when a source sync it waited for ends in failure,
/// or does not end before `wait_timeout_secs`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum OnSyncFailure {
    /// Stop the run before any warehouse write (default).
    #[default]
    Fail,
    /// Log a warning and run on the data the source already landed.
    Warn,
}

/// Smallest accepted `poll_interval_secs`. Each poll is one paged request to
/// the source vendor, so a lower value spends rate limit for no gain.
pub const MIN_SYNC_POLL_INTERVAL_SECS: u64 = 10;

fn default_sync_wait_timeout_secs() -> u64 {
    3600
}

fn default_sync_poll_interval_secs() -> u64 {
    30
}

/// `[pipeline.<name>.source.discovery.sync]`: wait for a running source sync
/// to end before `rocky run` reads the source, and optionally start one.
///
/// With `wait = true` alone Rocky only reads the vendor API (GET). A
/// connector that is not syncing when the run starts is not waited for. With
/// `trigger = true` as well, and `allow_sync_trigger = true` on the adapter,
/// Rocky starts one sync per connector and waits for it. It never moves data
/// itself.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct DiscoverySyncConfig {
    /// Wait for a running sync to finish before the run starts. Default `false`.
    #[serde(default)]
    pub wait: bool,

    /// Start a sync on each selected connector before the run, then wait for
    /// it. Needs `wait = true` and `allow_sync_trigger = true` on the
    /// discovery adapter (fivetran or airbyte). One `POST` per connector:
    /// never a Fivetran `force`, never an Airbyte reset. A paused
    /// connector is not started. `rocky run --no-sync-trigger` turns this off
    /// for one run. Default `false`.
    // Skipped when false, so the config digest stays the same for a project
    // that waits but never triggers.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub trigger: bool,

    /// Longest wait for the whole phase, in seconds. Must be at most half of
    /// `[state.idempotency] in_flight_ttl_hours`. Default 3600.
    #[serde(default = "default_sync_wait_timeout_secs")]
    pub wait_timeout_secs: u64,

    /// Seconds between status polls. At least 10. Default 30.
    #[serde(default = "default_sync_poll_interval_secs")]
    pub poll_interval_secs: u64,

    /// `fail` (default) stops the run when a waited sync fails or does not end
    /// in time. `warn` logs it and runs on the last landed data.
    #[serde(default)]
    pub on_sync_failure: OnSyncFailure,
}

impl Default for DiscoverySyncConfig {
    fn default() -> Self {
        Self {
            wait: false,
            trigger: false,
            wait_timeout_secs: default_sync_wait_timeout_secs(),
            poll_interval_secs: default_sync_poll_interval_secs(),
            on_sync_failure: OnSyncFailure::default(),
        }
    }
}

/// Pipeline target configuration.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct PipelineTargetConfig {
    /// Name of the adapter to use (references a key in `[adapter.*]`).
    /// Defaults to `"default"`.
    #[serde(default = "default_adapter_name")]
    pub adapter: String,

    /// Template for the target catalog name.
    pub catalog_template: String,

    /// Template for the target schema name.
    pub schema_template: String,

    /// Separator for joining variadic components in target templates.
    ///
    /// When a source pattern uses `"__"` as its separator but the target
    /// templates use `"_"` between placeholders, set this to `"_"` so that
    /// multi-valued components (e.g., `{hierarchies}`) are joined correctly.
    ///
    /// Defaults to the source pattern separator when not set.
    #[serde(default)]
    pub separator: Option<String>,

    /// Governance settings for the target.
    #[serde(default)]
    pub governance: GovernanceConfig,

    /// Region label where the target stores the data. See
    /// [`ResidencyConfig`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub region: Option<String>,
}

/// Collects every `kind`-field and pipeline-role issue in a parsed
/// `RockyConfig`.
///
/// Runs after deserialization so errors point readers at the exact
/// config fix (e.g. "add `kind = \"discovery\"` to
/// [adapter.fivetran_main]") rather than failing deep inside the CLI
/// adapter registry at runtime.
///
/// Returns all issues, not just the first, so `rocky validate` can
/// surface each one as its own structured diagnostic. Production load
/// paths use [`load_rocky_config`], which fails fast on the first
/// returned error.
///
/// Orthogonal to [`crate::config`]-level issues like unknown adapter
/// types or missing pipeline adapter references — those are surfaced
/// by the `rocky validate` command as rich diagnostics (V017 / V022)
/// and by the CLI registry at instantiation time. This function
/// narrows its focus to the `kind` invariants so the two error paths
/// don't double-report.
pub fn validate_adapter_kinds(config: &RockyConfig) -> Vec<ConfigError> {
    use crate::adapter_capability::capability_for;

    let mut errors = Vec::new();

    for (name, adapter) in &config.adapters {
        let Some(cap) = capability_for(&adapter.adapter_type) else {
            continue;
        };

        match (adapter.kind, cap.supports_data, cap.supports_discovery) {
            // Discovery-only type — `kind = "discovery"` is required so
            // the role is self-evident in the raw config file.
            (None, false, true) => {
                errors.push(ConfigError::AdapterMissingDiscoveryKind {
                    name: name.clone().into(),
                    adapter_type: adapter.adapter_type.clone().into(),
                });
            }
            // Declared `kind` must be a role the adapter actually supports.
            (Some(AdapterKind::Data), false, _) => {
                errors.push(ConfigError::AdapterKindUnsupported {
                    name: name.clone().into(),
                    adapter_type: adapter.adapter_type.clone().into(),
                    declared: "data".to_owned().into(),
                    supported: "discovery".to_owned().into(),
                });
            }
            (Some(AdapterKind::Discovery), _, false) => {
                errors.push(ConfigError::AdapterKindUnsupported {
                    name: name.clone().into(),
                    adapter_type: adapter.adapter_type.clone().into(),
                    declared: "discovery".to_owned().into(),
                    supported: "data".to_owned().into(),
                });
            }
            _ => {}
        }
    }

    for (pipeline_name, pipeline) in &config.pipelines {
        let PipelineConfig::Replication(replication) = pipeline else {
            continue;
        };

        // Skip missing / unknown-type references — those are reported by
        // `rocky validate` (V022 / V017) or by the registry at runtime.
        if let Some(source_cfg) = config.adapters.get(&replication.source.adapter)
            && capability_for(&source_cfg.adapter_type).is_some()
            && !adapter_role_active(source_cfg, AdapterKind::Data)
        {
            errors.push(ConfigError::PipelineSourceAdapterNotData {
                pipeline: pipeline_name.clone().into(),
                adapter: replication.source.adapter.clone().into(),
            });
        }

        if let Some(discovery) = &replication.source.discovery
            && let Some(disc_cfg) = config.adapters.get(&discovery.adapter)
            && capability_for(&disc_cfg.adapter_type).is_some()
            && !adapter_role_active(disc_cfg, AdapterKind::Discovery)
        {
            errors.push(ConfigError::PipelineDiscoveryAdapterNotDiscovery {
                pipeline: pipeline_name.clone().into(),
                adapter: discovery.adapter.clone().into(),
            });
        }
    }

    errors
}

/// Collects strategy-level issues on replication pipelines.
///
/// Today this checks one rule: `strategy = "merge"` requires
/// `merge_keys` (or `merge_keys_fallback`). Surfacing it here means
/// `rocky validate` can emit the issue as a structured diagnostic, and
/// production load paths (via [`load_rocky_config`]) fail fast before
/// any network call.
///
/// Returns one error per offending pipeline. Other strategy strings
/// (`"incremental"`, `"full_refresh"`, anything else) pass through
/// unchanged — unknown values still fall back to `FullRefresh` at
/// dispatch time. Tightening that fallback into a typed error is a
/// follow-up.
pub fn validate_replication_strategies(config: &RockyConfig) -> Vec<ConfigError> {
    let mut errors = Vec::new();
    for (pipeline_name, pipeline) in &config.pipelines {
        let PipelineConfig::Replication(replication) = pipeline else {
            continue;
        };
        if replication.strategy == "merge" && replication.resolved_merge_keys().is_none() {
            errors.push(ConfigError::ReplicationMergeMissingKeys {
                pipeline: pipeline_name.clone().into(),
            });
        }
    }
    errors
}

/// Parse-time validation for `[[table_overrides]]` blocks.
///
/// Catches the structural classes the resolver and runner can't
/// recover from gracefully:
///
/// - **T1.1** Duplicate fully-specific rules — two entries with the
///   same `(match.connector, match.table)` literal pair. The resolver
///   would otherwise have to break the tie by declaration order,
///   which is the trust-failure mode the rest of `rocky.toml` avoids.
/// - **T1.2** Empty `match` block — both `connector` and `table` are
///   `None`. Use pipeline-level fields to change defaults globally.
/// - **T1.4** Unreachable merge keys — an override sets
///   `strategy = "merge"` and supplies no `merge_keys` /
///   `merge_keys_fallback`, **and** the pipeline default supplies
///   neither either. The effective config would crash at run time.
/// - **T1.6** Malformed glob in `match.table` — an empty pattern
///   today; the surface is intentionally narrow to keep future
///   `globset`-style extensions backwards-compatible.
///
/// Zero-match rules are intentionally **not** caught here — connectors
/// come and go in real production environments, and a rule that
/// doesn't match today may match tomorrow. The runner emits a soft
/// warning via `RunOutput.override_warnings` instead.
pub fn validate_replication_overrides(config: &RockyConfig) -> Vec<ConfigError> {
    let mut errors = Vec::new();
    for (pipeline_name, pipeline) in &config.pipelines {
        let PipelineConfig::Replication(replication) = pipeline else {
            continue;
        };
        let overrides = &replication.table_overrides;

        // T1.2 + T1.6 — per-rule structural checks.
        for (idx, rule) in overrides.iter().enumerate() {
            if rule.match_.connector.is_none() && rule.match_.table.is_none() {
                errors.push(ConfigError::TableOverrideEmptyMatch {
                    pipeline: pipeline_name.clone().into(),
                    rule_index: idx,
                });
            }
            if let Some(table_pat) = rule.match_.table.as_deref() {
                if pattern_is_glob(table_pat) {
                    if let Err(reason) = validate_glob_pattern(table_pat) {
                        errors.push(ConfigError::TableOverrideInvalidGlob {
                            pipeline: pipeline_name.clone().into(),
                            rule_index: idx,
                            reason: reason.into(),
                        });
                    }
                } else if table_pat.is_empty() {
                    errors.push(ConfigError::TableOverrideInvalidGlob {
                        pipeline: pipeline_name.clone().into(),
                        rule_index: idx,
                        reason: "empty table pattern".to_string().into(),
                    });
                }
            }

            // T1.4 — strategy="merge" with no reachable merge keys.
            if rule.strategy.as_deref() == Some("merge") {
                let override_has_keys =
                    rule.merge_keys.is_some() || rule.merge_keys_fallback.is_some();
                let pipeline_has_keys = replication.resolved_merge_keys().is_some();
                if !override_has_keys && !pipeline_has_keys {
                    errors.push(ConfigError::TableOverrideMergeMissingKeys {
                        pipeline: pipeline_name.clone().into(),
                        rule_index: idx,
                    });
                }
            }
        }

        // T1.1 — duplicate fully-specific (connector, table) literal
        // pairs. We compare by the raw strings; two glob patterns that
        // happen to overlap (e.g. `_x_*` vs `*_y`) are not a duplicate
        // — same-tier ambiguity for an actual `(connector, table)` is
        // a per-resolution concern surfaced at run time below if any
        // such pair is ever discovered (see T1.3 note).
        for (i, a) in overrides.iter().enumerate() {
            if a.match_.connector.is_none() || a.match_.table.is_none() {
                continue;
            }
            let a_table = a.match_.table.as_deref().unwrap_or_default();
            if pattern_is_glob(a_table) {
                continue;
            }
            for (j, b) in overrides.iter().enumerate().skip(i + 1) {
                if b.match_.connector.is_none() || b.match_.table.is_none() {
                    continue;
                }
                let b_table = b.match_.table.as_deref().unwrap_or_default();
                if pattern_is_glob(b_table) {
                    continue;
                }
                if a.match_.connector == b.match_.connector && a.match_.table == b.match_.table {
                    errors.push(ConfigError::TableOverrideDuplicate {
                        pipeline: pipeline_name.clone().into(),
                        first_index: i,
                        second_index: j,
                        connector: a.match_.connector.clone().unwrap_or_default().into(),
                        table: a_table.to_string().into(),
                    });
                }
            }
        }
    }
    errors
}

/// Parse-time validation that schema-pattern components don't use the
/// reserved names `table` or `id`. Both are reserved for
/// [`--filter`-style keys](crate::source::DiscoveredConnector::id) and
/// the new `[[table_overrides]]` match grammar — a schema pattern
/// component that shadows either would create ambiguity that no
/// runtime resolver can untangle.
///
/// Returns one error per reserved component. Rename the component in
/// `[pipeline.x.source.schema_pattern]` (e.g. `source_table` instead
/// of `table`) to resolve.
pub fn validate_schema_pattern_reserved_components(config: &RockyConfig) -> Vec<ConfigError> {
    const RESERVED: &[&str] = &["table", "id"];
    let mut errors = Vec::new();
    for (pipeline_name, pipeline) in &config.pipelines {
        let PipelineConfig::Replication(replication) = pipeline else {
            continue;
        };
        for component in &replication.source.schema_pattern.components {
            // `regions...` style variadic components — strip the
            // suffix before comparing.
            let name = component.trim_end_matches("...");
            if RESERVED.contains(&name) {
                errors.push(ConfigError::SchemaPatternReservedComponent {
                    pipeline: pipeline_name.clone().into(),
                    component: name.to_string().into(),
                });
            }
        }
    }
    errors
}

/// Refuse a separator outside `[A-Za-z0-9_.-]` (#1934).
///
/// A separator joins the parts of a multi-valued component, and the joined
/// text is spliced into generated SQL. Three config fields reach that splice:
///
/// ```text
/// source.schema_pattern.separator   the default
/// target.separator                  overrides it for the target templates
/// {name:SEP} inside a template      overrides both, for that placeholder
/// ```
///
/// [`crate::schema::separator_is_safe`] is the rule; this only finds the
/// strings. The same rule runs again at the splice, because a config built in
/// code never passes through here.
pub fn validate_separators(config: &RockyConfig) -> Vec<ConfigError> {
    let mut errors = Vec::new();
    for (pipeline_name, pipeline) in &config.pipelines {
        let PipelineConfig::Replication(replication) = pipeline else {
            continue;
        };
        let mut check = |field: &str, separator: &str| {
            if !crate::schema::separator_is_safe(separator) {
                errors.push(ConfigError::UnsafeSeparator {
                    pipeline: pipeline_name.clone().into(),
                    field: field.to_string().into(),
                    separator: separator.to_string().into(),
                });
            }
        };
        check(
            "source.schema_pattern.separator",
            &replication.source.schema_pattern.separator,
        );
        if let Some(sep) = &replication.target.separator {
            check("target.separator", sep);
        }
        let templates = [
            (
                "target.catalog_template",
                &replication.target.catalog_template,
            ),
            (
                "target.schema_template",
                &replication.target.schema_template,
            ),
        ];
        for (field, template) in templates {
            for sep in crate::schema::inline_separators(template) {
                check(field, &sep);
            }
        }
        for mc in &replication.metadata_columns {
            for sep in crate::schema::inline_separators(&mc.value) {
                check("metadata_columns[].value", &sep);
            }
        }
    }
    errors
}

/// Does this adapter actively serve `role`?
///
/// An adapter block actively serves a role when:
/// - its type supports that role, AND
/// - the user hasn't narrowed `kind` to a *different* role.
///
/// `kind = None` on a dual-role type (DuckDB) means both roles are active.
fn adapter_role_active(adapter: &AdapterConfig, role: AdapterKind) -> bool {
    let Some(cap) = crate::adapter_capability::capability_for(&adapter.adapter_type) else {
        return false;
    };

    let supports = match role {
        AdapterKind::Data => cap.supports_data,
        AdapterKind::Discovery => cap.supports_discovery,
    };
    if !supports {
        return false;
    }

    match adapter.kind {
        None => true,
        Some(declared) => declared == role,
    }
}

/// Parses a Rocky configuration from a TOML file **without** running
/// [`validate_adapter_kinds`].
///
/// Env var substitution, deprecation remapping, and shorthand
/// normalization still run — the only thing skipped is the `kind`-field
/// invariant check. Intended for `rocky validate`, which wants to
/// collect `kind` issues as structured diagnostics (V032 / V033)
/// instead of bailing on the first one. Production code paths should
/// use [`load_rocky_config`] so misuse fails fast.
pub fn parse_rocky_config(path: &Path) -> Result<RockyConfig, ConfigError> {
    let raw = read_config_file(path)?;
    parse_rocky_config_str(&raw)
}

/// Parses `path` into the same normalized raw TOML document
/// [`parse_rocky_config`] deserializes from — after env-var substitution,
/// deprecation remapping, and bare-`[adapter]`/`[pipeline]` shorthand
/// normalization — but stops short of building a [`RockyConfig`].
///
/// `rocky validate`'s L004/L006 lints need this: whether a key like
/// `[state] backend` or `pipeline.*.target.governance.auto_create_catalogs`
/// was actually written in the file, not what the defaulted struct resolved
/// it to. A deserialized `RockyConfig` cannot answer that — `#[serde(default)]`
/// makes an absent key and an explicitly-written default value
/// indistinguishable. Because this document ran through the same
/// normalization `parse_rocky_config` does, a bare `[pipeline]` (single,
/// unnamed) is already keyed as `pipeline.default` here too, so a caller can
/// index it by the exact same names `RockyConfig::pipelines` reports.
///
/// Presence of a key does not depend on what an env-var placeholder resolves
/// to — only on the document's structure — so this does not need the
/// credential-tolerance policy `parse_rocky_config` applies; an unresolved
/// `${VAR}` left verbatim inside a quoted string parses as an ordinary raw
/// string either way. It is still an error, not a silent skip, so the caller
/// gets one clear signal (`Err`) rather than a document that just doesn't
/// have keys it should.
pub fn parse_rocky_config_raw(path: &Path) -> Result<toml::Value, ConfigError> {
    let raw = read_config_file(path)?;
    let expanded = substitute_env_vars_inner(&raw);
    let mut value: toml::Value = toml::from_str(&expanded.text)?;
    apply_deprecations(&mut value);
    normalize_toml_shorthands(&mut value);
    Ok(value)
}

/// Read the raw config file bytes.
///
/// A path with nothing at it maps to [`ConfigError::FileNotFound`] — the one
/// signal every caller reads as "this project has no `rocky.toml`". A path
/// that HAS an entry but still fails the read maps to
/// [`ConfigError::UnreadableFile`], so a config the project plainly has can
/// never walk through as absent (#1668).
///
/// The single read site for every loader in this module — the fingerprinted
/// loader hashes exactly this string's bytes.
fn read_config_file(path: &Path) -> Result<String, ConfigError> {
    std::fs::read_to_string(path).map_err(|e| {
        if e.kind() == std::io::ErrorKind::NotFound {
            classify_read_not_found(path)
        } else {
            ConfigError::ReadFile(e)
        }
    })
}

/// Decide what a `NotFound` from reading `path` actually means.
///
/// `std::io::ErrorKind::NotFound` covers two different worlds, and only one of
/// them is "this project has no config". [`crate::path_presence`] holds the
/// discriminator — [`std::fs::symlink_metadata`], which still stats a
/// `rocky.toml` symlink whose target is missing — and the scheduler spool scan
/// shares it (#1707). This function only names the two answers in config
/// terms: an absence every caller reads as "no config", and a refusal.
///
/// Without it a project whose config symlink is broken looks configless and
/// runs on defaults (#1668).
///
/// A directory at the path never reaches here: reading a directory fails with
/// `IsADirectory` (Windows: `PermissionDenied`), so it was already a
/// [`ConfigError::ReadFile`] refusal and stays one.
fn classify_read_not_found(path: &Path) -> ConfigError {
    match classify_not_found(path) {
        PathPresence::Absent => ConfigError::FileNotFound {
            path: path.to_path_buf(),
        },
        PathPresence::Present { detail } => ConfigError::UnreadableFile {
            path: path.to_path_buf(),
            detail: detail.into(),
        },
    }
}

/// Parse an already-read raw config string — env-var substitution,
/// deprecation remapping, and shorthand normalization included; `kind`
/// validation excluded (see [`parse_rocky_config`]).
fn parse_rocky_config_str(raw: &str) -> Result<RockyConfig, ConfigError> {
    parse_rocky_config_str_with(raw, CredentialPolicy::Require)
}

/// What an unset `${VAR}` means to this load.
///
/// Compiling and previewing SQL never touch a warehouse, so they must not
/// require warehouse credentials to be present (#1536). Everything else about
/// the config is still checked either way: `Tolerate` relaxes ONLY the
/// unresolved-placeholder rule, never parsing or the validator chain.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CredentialPolicy {
    /// An unset `${VAR}` is an error, wherever it appears. Every executing path.
    Require,
    /// An unset `${VAR}` may stay as literal text, but ONLY in an adapter's
    /// connection fields. Anywhere else it is still an error — see
    /// [`tolerated_placeholder_path`].
    TolerateAdapterCredentials,
}

/// May an unresolved `${VAR}` survive at this key path?
///
/// Only inside `[adapters.<name>]`, and not on `type` or `kind`.
///
/// The scope matters more than it looks. Tolerating EVERY unset variable —
/// which is what "credential tolerant" turned into on the first attempt —
/// silently disarms things that are not credentials at all:
///
/// - `[imports] path` / `snapshot` become literal, the snapshot read fails, and
///   the failure is a W012 *warning* — so E030-E033 pin and compatibility
///   enforcement is skipped and the compile still reports success. A pin that
///   looks enforced and checks nothing.
/// - `type = "${ADAPTER_TYPE}"` is accepted, because the validator chain skips
///   adapter types it does not recognise.
///
/// Both are refused here. `type` and `kind` are excluded even inside an adapter
/// because they select behaviour rather than describe an endpoint.
///
/// BOTH spellings are matched. `normalize_toml_shorthands` only wraps a bare
/// `[adapter]` into `adapter.default` — it does NOT rename the key to
/// `adapters`; that happens later, in serde, on a tree this check never sees.
/// A test for the shorthand caught that assumption.
fn tolerated_placeholder_path(path: &[String]) -> bool {
    matches!(path, [table, _name, field]
        if (table == "adapters" || table == "adapter")
            && field != "type"
            && field != "kind")
}

/// Walk a normalized config tree and report the first unresolved placeholder
/// sitting somewhere [`tolerated_placeholder_path`] does not allow.
fn first_untolerated_placeholder(
    value: &toml::Value,
    missing: &[(String, std::ops::Range<usize>)],
    path: &mut Vec<String>,
) -> Option<String> {
    match value {
        toml::Value::Table(table) => {
            for (key, child) in table {
                path.push(key.clone());
                let found = first_untolerated_placeholder(child, missing, path);
                path.pop();
                if found.is_some() {
                    return found;
                }
            }
            None
        }
        toml::Value::Array(items) => {
            for child in items {
                if let Some(found) = first_untolerated_placeholder(child, missing, path) {
                    return Some(found);
                }
            }
            None
        }
        toml::Value::String(text) => {
            if tolerated_placeholder_path(path) {
                return None;
            }
            // Matched against the names we KNOW went unresolved, so a config
            // that legitimately contains the literal text `${...}` — one that
            // was never a reference to an unset variable — is not refused.
            missing
                .iter()
                .find(|(name, _)| text.contains(&format!("${{{name}}}")))
                .map(|(name, _)| name.clone())
        }
        _ => None,
    }
}

fn parse_rocky_config_str_with(
    raw: &str,
    policy: CredentialPolicy,
) -> Result<RockyConfig, ConfigError> {
    let expanded = substitute_env_vars_inner(raw);
    if policy == CredentialPolicy::Require
        && let Some((name, span)) = expanded.missing.first()
    {
        return Err(ConfigError::MissingEnvVar {
            name: name.clone(),
            span: Some(span.clone()),
        });
    }
    // The names the parse-error hint lists. Under `Require` this is empty —
    // the first missing variable already returned above — so every executing
    // path keeps the hint it always had. Under the tolerant policy a surviving
    // placeholder can still break the PARSE (a bare `port = ${PORT}` was never
    // valid TOML), and the parse error cannot say why the `$` is there; the
    // hint names the variable instead.
    let missing_names: Vec<String> = expanded
        .missing
        .iter()
        .map(|(name, _)| name.clone())
        .collect();
    let expanded_missing = expanded.missing;
    let (substituted, substitutions) = (expanded.text, expanded.substitutions);
    let env_var_hint = format_env_var_hint(&substitutions, &missing_names);
    let had_placeholders = !substitutions.is_empty() || !missing_names.is_empty();
    let to_parse_err = |source: toml::de::Error| -> ConfigError {
        if !had_placeholders {
            // No substitutions AND no unresolved vars: the rendered line is
            // what the operator wrote, and there is nothing to say about it.
            // Keyed on the placeholders, not on substitutions alone: an
            // UNRESOLVED var produces a hint with no substitution, and an
            // existing test caught this dropping that hint on the floor.
            //
            // Not keyed on the hint either. The hint names only placeholders
            // that hold a variable name, so a `${MY-VAR}` that resolved leaves
            // it empty. Plain `ParseToml` would then quote the source line
            // with the resolved value in it.
            ConfigError::ParseToml(source)
        } else {
            // Render ONCE, here, where the substitutions are still in scope,
            // and redact before the error exists. A caller cannot leak what
            // the error never carried.
            ConfigError::ParseTomlWithEnvContext {
                rendered: redact_substituted_values(&source.to_string(), &substitutions),
                env_var_hint: env_var_hint.clone(),
            }
        }
    };
    let mut value: toml::Value = toml::from_str(&substituted).map_err(to_parse_err)?;
    apply_deprecations(&mut value);
    normalize_toml_shorthands(&mut value);
    // AFTER normalization: the `[adapter]` shorthand has become `adapters.<name>`
    // by now, so one rule covers both spellings.
    if policy == CredentialPolicy::TolerateAdapterCredentials
        && let Some(name) =
            first_untolerated_placeholder(&value, &expanded_missing, &mut Vec::new())
    {
        return Err(ConfigError::MissingEnvVar { name, span: None });
    }
    let mut config: RockyConfig = value.try_into().map_err(to_parse_err)?;
    apply_single_adapter_discovery_default(&mut config);
    for deprecated in deprecated_freshness_spellings(&config) {
        tracing::debug!(
            field = %deprecated.field,
            keys = %deprecated.keys.join(", "),
            replacement = %deprecated.replacement,
            "deprecated freshness spelling in rocky.toml (W058); it still works, write warn_after / error_after instead"
        );
    }
    Ok(config)
}

/// One freshness block written in a deprecated spelling.
///
/// `rocky validate` reports each as W058; loading the config logs it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeprecatedFreshness {
    /// Dotted path of the block, e.g. `pipeline.raw.checks.freshness`.
    pub field: String,
    /// The deprecated keys the block uses.
    pub keys: Vec<&'static str>,
    /// The `warn_after` / `error_after` text that replaces them.
    pub replacement: String,
    /// The key of a level that is zero seconds, which the new grammar
    /// cannot spell.
    pub zero_level: Option<&'static str>,
}

/// Every freshness block in `config` that uses a deprecated spelling: the
/// project `[freshness]` and each pipeline's `checks.freshness`.
///
/// Model sidecars, `_defaults.toml` and product specs are checked where
/// they load; this covers `rocky.toml` only.
pub fn deprecated_freshness_spellings(config: &RockyConfig) -> Vec<DeprecatedFreshness> {
    let mut out = Vec::new();
    let project_keys = config.freshness.legacy_keys();
    if !project_keys.is_empty() {
        out.push(DeprecatedFreshness {
            field: "freshness".to_string(),
            keys: project_keys,
            replacement: crate::source_freshness::replacement_for(&config.freshness.thresholds()),
            zero_level: config.freshness.thresholds().zero_level(),
        });
    }
    for (name, pipeline) in &config.pipelines {
        let Some(freshness) = &pipeline.checks().freshness else {
            continue;
        };
        let keys = freshness.legacy_keys();
        if keys.is_empty() {
            continue;
        }
        out.push(DeprecatedFreshness {
            field: format!("pipeline.{name}.checks.freshness"),
            keys,
            replacement: crate::source_freshness::replacement_for(&freshness.thresholds()),
            zero_level: freshness.thresholds().zero_level(),
        });
    }
    out
}

/// When exactly one `[adapter]` is defined and a replication pipeline
/// omits `[source.discovery]` entirely, materialize the discovery block
/// pointing at that one adapter so callers downstream (e.g. `rocky
/// compact --catalog`) don't have to special-case "no discovery
/// configured".
///
/// Mirrors what serde already does for `source.adapter` and
/// `target.adapter` via `#[serde(default = "default_adapter_name")]`,
/// except the auto-wire uses the *actual* adapter name (which may be
/// `"default"` under the canonical `[adapter]` shorthand, or any name
/// when written as `[adapter.<name>]`) rather than the hardcoded
/// `"default"` literal — otherwise a single-adapter project named
/// `[adapter.local]` would wire discovery at `"default"` and fail the
/// existing `V022` "no adapter named 'default'" diagnostic.
///
/// Multi-adapter configs are left alone — the existing "no discovery
/// configured" path keeps emitting its warning and the user has to wire
/// it explicitly.
fn apply_single_adapter_discovery_default(config: &mut RockyConfig) {
    let sole_adapter = match config.adapters.len() {
        1 => config
            .adapters
            .keys()
            .next()
            .expect("len == 1 guarantees one key")
            .clone(),
        _ => return,
    };
    for pipeline in config.pipelines.values_mut() {
        let PipelineConfig::Replication(replication) = pipeline else {
            continue;
        };
        if replication.source.discovery.is_none() {
            replication.source.discovery = Some(DiscoveryConfig {
                adapter: sole_adapter.clone(),
                report_new_sources: false,
                on_collision: OnCollision::Off,
                sync: None,
            });
        }
    }
}

/// Loads, parses, and validates a Rocky configuration (v2 format only).
///
/// Environment variables are substituted before parsing. Supports both named
/// adapter form (`[adapter.foo]`) and unnamed shorthand (`[adapter]` with a
/// `type` key) for single-adapter projects. Same for `[pipeline]` vs
/// `[pipeline.name]`.
///
/// Deprecated config keys are automatically remapped to their new names and
/// a `tracing::warn!` is emitted for each one. Callers that need to surface
/// deprecation warnings programmatically (e.g., `rocky doctor`, `rocky
/// validate`) can use [`check_config_deprecations`] on the raw TOML string.
///
/// Also runs the whole [`CONFIG_VALIDATORS`] chain — adapter `kind` fields,
/// pipeline adapter references, replication strategies and overrides,
/// Fivetran cache/resilience blocks, `[policy]`, and `[state]` marker
/// writes. Fails fast on the first issue; `rocky validate` uses
/// [`parse_rocky_config`] + [`collect_loaded_config_errors`] over the same
/// chain so it can emit every issue as its own diagnostic.
pub fn load_rocky_config(path: &Path) -> Result<RockyConfig, ConfigError> {
    let config = parse_rocky_config(path)?;
    validate_loaded_config(&config)?;
    Ok(config)
}

/// [`load_rocky_config`], but an unset `${VAR}` in an adapter's connection
/// fields is kept as literal text instead of refusing the load.
///
/// For OFFLINE operations only — compiling and previewing SQL. A project whose
/// `${DATABRICKS_HOST}` is unset could not be compiled at all, while
/// `rocky emit-sql` on the same project rendered SQL and exited 0 (#1536).
///
/// # What this does NOT relax
///
/// The tolerance is scoped to adapter connection fields, and nothing else:
///
/// ```text
///  [adapters.wh] host/token/password/...   unset ${VAR} tolerated
///  [adapters.wh] type / kind               REFUSED — selects behaviour
///  [imports] path / snapshot / pin         REFUSED
///  [state], [policy], [cache], everything  REFUSED
/// ```
///
/// Scoping it is the whole point. Tolerating every unset variable disarms
/// things that are not credentials: an unresolved `[imports] snapshot` makes
/// the snapshot read fail, and that failure is a W012 *warning*, so E030-E033
/// pin enforcement is skipped while the compile still reports success. An
/// unresolved adapter `type` is accepted because the validator chain skips
/// adapter types it does not recognise. Both are refused here.
///
/// Beyond that one rule the load is unchanged: the TOML must parse, and the
/// whole [`CONFIG_VALIDATORS`] chain still runs, so a malformed or semantically
/// invalid config is refused exactly as before. `rocky validate` keeps
/// [`load_rocky_config`] and remains the command that requires every variable
/// to resolve.
///
/// A placeholder written as a BARE value (`port = ${PORT}`) is not tolerated
/// either, and never could be: it was not valid TOML before substitution, so
/// it fails as a parse error — one whose hint names `PORT`, so the operator
/// is not left decoding a stray `$` (see [`format_env_var_hint`]).
///
/// Never use this on a path that connects to anything: a literal
/// `"${DATABRICKS_HOST}"` reaching an adapter is a confusing failure at best.
pub fn load_rocky_config_credential_tolerant(path: &Path) -> Result<RockyConfig, ConfigError> {
    let raw = read_config_file(path)?;
    let config = parse_rocky_config_str_with(&raw, CredentialPolicy::TolerateAdapterCredentials)?;
    validate_loaded_config(&config)?;
    Ok(config)
}

/// Load the project config for an **offline** path, or `None` when there is
/// no `rocky.toml` to load.
///
/// This is the one answer to "what does an unloadable `rocky.toml` mean?" for
/// every command that compiles, previews, or renders SQL without opening a
/// warehouse connection. Absent is `None`; **present but broken refuses**,
/// carrying the loader's own error so the message matches what a plain
/// `rocky run` prints.
///
/// ```text
///   no rocky.toml at `path`      -> Ok(None)      standalone models/ dir
///   loads                        -> Ok(Some(cfg))
///   unset ${VAR} in adapter creds-> Ok(Some(cfg)) kept literal (#1536)
///   anything else                -> Err(ConfigError)
/// ```
///
/// # Why the refusal is the point
///
/// Each caller used to decide this for itself, and most of them swallowed the
/// error with `.ok()` or `Err(_) =>` and carried on against defaults. A
/// Snowflake project with one invalid section therefore got **DuckDB SQL** out
/// of `rocky mcp`'s `plan_preview`, with nothing said (#1625). One malformed
/// file also produced an empty mask, no portability lint, no imports check and
/// a cold schema cache in `rocky compile` (#1521). A new entry point inherited
/// none of the answer because there was no shared answer to inherit.
///
/// # Credential tolerance, and what it does NOT relax
///
/// Loading is credential-TOLERANT (see
/// [`load_rocky_config_credential_tolerant`]): an unset `${VAR}` in an adapter's
/// connection fields stays literal text rather than refusing. Compiling and
/// previewing never open a connection, so they must not require warehouse
/// credentials — a fresh Databricks project with `${DATABRICKS_HOST}` unset
/// could not be compiled at all (#1536).
///
/// Only that one rule is relaxed. A parse error, a permission denial, a
/// directory sitting where the file should be, a `rocky.toml` symlink whose
/// target is gone (#1668), an unresolved `${VAR}` anywhere
/// else, or any validator failure still refuses — we cannot tell what that
/// config would have changed, and proceeding without it silently answers a
/// different question. **Do not relax this to a tolerant match.**
///
/// `rocky validate` keeps [`load_rocky_config`] and stays the command that
/// insists every variable resolves. Executing paths (`rocky run`) keep the
/// strict loader too.
pub fn load_optional_project_config(
    path: Option<&Path>,
) -> Result<Option<RockyConfig>, ConfigError> {
    let Some(path) = path else {
        return Ok(None);
    };
    match load_rocky_config_credential_tolerant(path) {
        Ok(config) => Ok(Some(config)),
        Err(ConfigError::FileNotFound { .. }) => Ok(None),
        Err(error) => Err(error),
    }
}

/// Decide whether a project HAS a `rocky.toml` at `path`, without reading or
/// parsing it.
///
/// ```text
///   nothing at `path`                -> Ok(None)        no config (ordinary)
///   an entry that stats              -> Ok(Some(path))  a config is here
///   an entry that cannot be stat-ed  -> Err(UnreadableFile)  refuse
/// ```
///
/// # Why this exists, and why [`Path::exists`] is not it
///
/// [`Path::exists`] is `std::fs::metadata(..).is_ok()`, and `metadata`
/// **follows** symlinks. A `rocky.toml` symlink whose target is gone therefore
/// answers `false` — the project plainly has a config, and the probe reports
/// none. A caller that gates its config load on that probe never reaches
/// [`ConfigError::UnreadableFile`] at all, so #1668's refusal is unreachable
/// and the command runs on defaults (#1729).
///
/// The discriminator is the one [`crate::path_presence`] already holds:
/// [`std::fs::symlink_metadata`] stats the link instead of following it, so it
/// still succeeds for a dangling link.
///
/// # Use the loader instead where you can
///
/// This is for the callers that must NOT parse — `rocky serve` binds a config
/// path and starts even when the file is malformed, because the server reloads
/// it per compile. Every caller that is about to load the config anyway should
/// call the loader and read [`ConfigError::FileNotFound`] as "absent" instead:
/// that leaves one source of truth rather than two that can disagree.
///
/// Presence is proven at the instant of the call, and nothing holds the path
/// afterwards. A caller that loads later still has to handle a config that
/// went away in between.
pub fn config_path_if_present(path: &Path) -> Result<Option<&Path>, ConfigError> {
    match std::fs::metadata(path) {
        // An entry is here and resolves. Unchanged from `Path::exists()`.
        Ok(_) => Ok(Some(path)),
        // The read said "not found", which covers two different worlds.
        // `classify_not_found` is the one place that tells them apart.
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => match classify_not_found(path) {
            PathPresence::Absent => Ok(None),
            PathPresence::Present { detail } => Err(ConfigError::UnreadableFile {
                path: path.to_path_buf(),
                detail: detail.into(),
            }),
        },
        // Could not even stat the path — most often the parent directory is
        // not traversable. Absence is unproven, so refuse. `Path::exists()`
        // reported `false` here and let the caller run on defaults.
        Err(e) => Err(ConfigError::UnreadableFile {
            path: path.to_path_buf(),
            detail: format!("the path could not be inspected: {e}").into(),
        }),
    }
}

/// Validate every `[connector.<name>]` block.
///
/// A block is refused when: the name is not a plain identifier; `output_uri`
/// is not `file://` (`s3://` and `gs://` are named as not supported yet);
/// `retries` is above 10; a limit is 0; a `secrets` entry is not an
/// environment variable name, is one Rocky sets itself, or repeats; the
/// target schema or table is not a plain identifier; the target adapter is
/// not declared; or the target adapter is BigQuery, which refuses local
/// Parquet files.
///
/// Part of [`CONFIG_VALIDATORS`], so `rocky validate` and every command that
/// loads the config agree. A secret whose variable is unset is NOT checked
/// here: that is an error at run time.
pub fn validate_connectors(config: &RockyConfig) -> Vec<ConfigError> {
    let mut errors = Vec::new();
    for (name, connector) in &config.connectors {
        let mut push = |detail: String| {
            errors.push(ConfigError::ConnectorInvalid {
                name: name.clone(),
                detail,
            });
        };
        for problem in crate::connector::check_connector_block(name, connector, Path::new(".")) {
            push(problem);
        }
        let adapter_name = &connector.target.adapter;
        match config.adapters.get(adapter_name) {
            None => push(format!(
                "target.adapter `{adapter_name}` is not declared under [adapter.*]"
            )),
            Some(adapter) if adapter.adapter_type == "bigquery" => push(format!(
                "target.adapter `{adapter_name}` is BigQuery, which does not accept local \
                 Parquet files; point the connector at another warehouse"
            )),
            Some(_) => {}
        }
    }
    errors
}

/// A validator in the [`CONFIG_VALIDATORS`] chain: pure, panic-free, and
/// independent of every other validator's outcome.
type ConfigValidator = fn(&RockyConfig) -> Vec<ConfigError>;

/// The ordered post-parse validation chain, in one place so the fail-fast
/// consumer ([`validate_loaded_config`], behind `rocky run` and every other
/// executing path) and the collect-all consumer
/// ([`collect_loaded_config_errors`], behind `rocky validate`) can never
/// disagree about which rules a config has to satisfy.
///
/// Sharing the list is the point: `rocky validate` used to run only
/// [`validate_adapter_kinds`], so a config rejected by a later validator —
/// e.g. `[state] freeze_marker_writes` on a backend with no durable object
/// tier — reported "valid" and exit 0 while every `rocky run` hard-errored.
///
/// Every entry must stay pure and panic-free: the collect-all consumer runs
/// each one even when an earlier validator already found problems, so a
/// validator that assumed a predecessor had passed would fault on input the
/// fail-fast consumer never reaches.
const CONFIG_VALIDATORS: &[ConfigValidator] = &[
    validate_adapter_kinds,
    validate_manual_adapters,
    validate_duckdb_attachments,
    validate_replication_strategies,
    validate_schema_pattern_reserved_components,
    validate_separators,
    validate_replication_overrides,
    validate_fivetran_cache,
    validate_fivetran_resilience,
    validate_policy,
    validate_freeze_marker_writes,
    validate_checks,
    validate_metadata_columns,
    validate_residency,
    validate_cost_prices,
    validate_product_budget_limits,
    validate_source_sync,
    validate_connectors,
];

/// The fail-fast validation chain shared by [`load_rocky_config`] and
/// [`load_rocky_config_fingerprinted`]. Returns the first issue, matching
/// `load_rocky_config`'s historical behavior: validators run in
/// [`CONFIG_VALIDATORS`] order and the chain stops at the first one that
/// reports anything.
fn validate_loaded_config(config: &RockyConfig) -> Result<(), ConfigError> {
    for validate in CONFIG_VALIDATORS {
        if let Some(first) = validate(config).into_iter().next() {
            return Err(first);
        }
    }
    Ok(())
}

/// Runs the whole [`CONFIG_VALIDATORS`] chain and returns **every** issue,
/// in chain order, instead of stopping at the first.
///
/// The diagnostic counterpart to [`validate_loaded_config`]: `rocky validate`
/// reports all of a config's problems in one pass rather than making the
/// author fix them one run at a time. A parsed config that yields an empty
/// `Vec` here is exactly a config [`load_rocky_config`] accepts, so `rocky
/// validate` and the executing paths agree on what is loadable.
///
/// Callers that need to *load* a config should use [`load_rocky_config`] —
/// this function neither reads nor parses, and returning `Vec` rather than
/// `Result` makes it unusable as a gate by accident.
pub fn collect_loaded_config_errors(config: &RockyConfig) -> Vec<ConfigError> {
    CONFIG_VALIDATORS
        .iter()
        .flat_map(|validate| validate(config))
        .collect()
}

/// A parsed [`RockyConfig`] paired with the fingerprint of the exact raw
/// bytes it was loaded from.
///
/// The execute-from-owned unit for config-snapshot threading (#1120): a
/// decision gate loads ONE `LoadedConfig` and threads it (usually as an
/// `Arc<LoadedConfig>`) through every downstream read and into execution, so
/// a `rocky.toml` swap timed between the gate and execution can neither
/// redirect what runs nor desynchronize the recorded `config_hash` from the
/// config that actually executed.
#[derive(Debug, Clone)]
pub struct LoadedConfig {
    /// The parsed, validated configuration.
    pub config: RockyConfig,
    /// 16-hex-char fingerprint of the raw file bytes captured at load time —
    /// see [`config_fingerprint_bytes`].
    pub fingerprint: String,
}

/// Stable 16-char hex fingerprint of a config file's raw bytes.
///
/// Uses [`std::hash::DefaultHasher`] (SipHash with fixed keys), so the value
/// is deterministic across processes for the same bytes — intra-release
/// stable, not cross-release stable. Deliberately hashes the RAW bytes, never
/// a serde serialization of the parsed config: nothing in [`RockyConfig`]
/// promises every field will avoid an unordered collection like
/// `std::collections::HashMap`, whose iteration order a serialized form
/// would expose as nondeterministic ordering across processes.
///
/// This is the single hashing implementation behind both the CLI's
/// path-based `config_fingerprint` (rocky-cli `output.rs`) and
/// [`load_rocky_config_fingerprinted`], so fingerprints of an unswapped file
/// are byte-identical wherever they are computed (`RunRecord::config_hash`
/// history stays comparable).
pub fn config_fingerprint_bytes(raw: &[u8]) -> String {
    use std::hash::{DefaultHasher, Hasher};
    let mut hasher = DefaultHasher::new();
    hasher.write(raw);
    format!("{:016x}", hasher.finish())
}

/// Loads, parses, and validates a Rocky configuration (like
/// [`load_rocky_config`]), additionally capturing the fingerprint of the
/// exact raw bytes read — hashed BEFORE env-var substitution and parsing, so
/// the fingerprint describes the on-disk snapshot this config came from.
///
/// # Errors
///
/// Same error surface as [`load_rocky_config`]: read, parse, and the
/// fail-fast validation chain.
pub fn load_rocky_config_fingerprinted(path: &Path) -> Result<LoadedConfig, ConfigError> {
    let raw = read_config_file(path)?;
    let fingerprint = config_fingerprint_bytes(raw.as_bytes());
    let config = parse_rocky_config_str(&raw)?;
    validate_loaded_config(&config)?;
    Ok(LoadedConfig {
        config,
        fingerprint,
    })
}

/// Validate the inline `schemas` list of every `type = "manual"` discovery
/// adapter (#1994), and refuse `schemas` on any other type.
///
/// A manual adapter discovers exactly what it lists, so:
///
/// - an empty list is refused — it could never plan a table;
/// - every schema and table name must be a plain SQL identifier
///   (`[a-zA-Z0-9_]+`), because the names are interpolated into the SQL the
///   replication plan generates;
/// - a schema listed twice, a schema with no tables, and a table listed twice
///   in one schema are refused. Duplicates compare case-insensitively, since
///   the warehouses behind these sources (Databricks, Snowflake) fold case.
///
/// `schemas` on a non-manual adapter would be silently ignored, so it is
/// refused instead.
///
/// Part of [`CONFIG_VALIDATORS`], so `rocky validate` and every command that
/// loads the config (`plan`, `run`, `discover`) agree.
/// Catalog names a `[[adapter.<name>.attach]]` alias may never take: the
/// in-memory database's name and DuckDB's built-in catalogs. The database
/// file's own catalog name is checked where the path is known (the DuckDB
/// adapter's connect step), because it depends on how DuckDB names a file.
pub const DUCKDB_RESERVED_ATTACH_ALIASES: &[&str] = &["memory", "main", "temp", "system"];

/// The catalog-name prefix DuckLake gives its hidden metadata catalog
/// (`__ducklake_metadata_<alias>`). No alias may start with it.
pub const DUCKLAKE_METADATA_CATALOG_PREFIX: &str = "__ducklake_metadata_";

/// `C:\\…` or `C:/…`: a Windows drive path, whose colon is not a scheme.
fn is_windows_drive(path: &str) -> bool {
    let b = path.as_bytes();
    b.len() >= 3 && b[0].is_ascii_alphabetic() && b[1] == b':' && (b[2] == b'\\' || b[2] == b'/')
}

/// Whether two local paths name the same file, compared lexically after
/// making both absolute against the working directory. A symlink is not
/// followed: the adapter's connect step compares canonical paths again.
fn same_local_path(a: &str, b: &str) -> bool {
    let abs = |p: &str| {
        let p = std::path::Path::new(p);
        if p.is_absolute() {
            p.to_path_buf()
        } else {
            std::env::current_dir().unwrap_or_default().join(p)
        }
    };
    let norm = |p: std::path::PathBuf| -> std::path::PathBuf { p.components().collect() };
    norm(abs(a)) == norm(abs(b))
}

/// `[[adapter.<name>.attach]]` is a DuckDB setting: refuse it on any other
/// adapter type, and refuse an alias that is not an identifier, is reserved,
/// or repeats another alias of the same adapter (case-insensitively, as
/// DuckDB compares catalog names).
pub fn validate_duckdb_attachments(config: &RockyConfig) -> Vec<ConfigError> {
    let mut errors = Vec::new();
    for (name, adapter) in &config.adapters {
        if adapter.attach.is_empty() {
            continue;
        }
        let mut invalid = |detail: String| {
            errors.push(ConfigError::DuckDbAttachInvalid {
                name: name.clone().into(),
                detail: detail.into(),
            });
        };
        if adapter.adapter_type != "duckdb" {
            invalid(format!(
                "only a type = \"duckdb\" adapter attaches catalogs, not type '{}'; \
                 remove the [[adapter.{name}.attach]] blocks",
                adapter.adapter_type
            ));
            continue;
        }
        let mut seen = std::collections::HashSet::new();
        for (index, entry) in adapter.attach.iter().enumerate() {
            let alias = entry.alias();
            if let Err(e) = rocky_sql::validation::validate_identifier(alias) {
                invalid(format!("attach[{index}].alias: {e}"));
                continue;
            }
            let lower = alias.to_ascii_lowercase();
            if DUCKDB_RESERVED_ATTACH_ALIASES.contains(&lower.as_str()) {
                invalid(format!(
                    "attach[{index}].alias '{alias}' is a DuckDB built-in catalog name; choose another"
                ));
                continue;
            }
            if lower.starts_with(DUCKLAKE_METADATA_CATALOG_PREFIX) {
                invalid(format!(
                    "attach[{index}].alias '{alias}' starts with \
                     '{DUCKLAKE_METADATA_CATALOG_PREFIX}', the prefix of DuckLake's own \
                     metadata catalogs; choose another"
                ));
                continue;
            }
            if !seen.insert(lower) {
                invalid(format!(
                    "attach[{index}].alias '{alias}' is used by another attachment"
                ));
            }
            match entry {
                DuckDbAttach::Iceberg(a) => {
                    if a.warehouse.expose().is_empty() {
                        invalid(format!("attach[{index}].warehouse is empty"));
                    }
                    if a.endpoint.expose().is_empty() {
                        invalid(format!("attach[{index}].endpoint is empty"));
                    }
                }
                DuckDbAttach::DuckLake(a) => {
                    let metadata = a.metadata_path.expose();
                    if metadata.is_empty() {
                        invalid(format!("attach[{index}].metadata_path is empty"));
                    } else if metadata.contains(':') && !is_windows_drive(metadata) {
                        invalid(format!(
                            "attach[{index}].metadata_path '{metadata}' is not a local file; \
                             v1 keeps DuckLake metadata in a local DuckDB file only (a ':' \
                             would name another metadata kind, such as sqlite: or postgres:)"
                        ));
                    } else if adapter
                        .path
                        .as_ref()
                        .is_some_and(|own| same_local_path(own.expose(), metadata))
                    {
                        invalid(format!(
                            "attach[{index}].metadata_path is the adapter's own `path`; \
                             DuckLake metadata needs a file of its own"
                        ));
                    }
                    // v1 writes a local data directory only: an object-store data
                    // path has no conformance case yet (ADR-DUCKLAKE D1).
                    match a.data_path.as_ref().map(EnvString::expose) {
                        Some("") => invalid(format!("attach[{index}].data_path is empty")),
                        Some(data) if data.contains("://") => {
                            invalid(format!(
                                "attach[{index}].data_path '{data}': only a local directory is \
                                 supported for a DuckLake catalog today"
                            ));
                        }
                        _ => {}
                    }
                    if a.s3.is_some() {
                        invalid(format!(
                            "attach[{index}].s3: a DuckLake catalog takes a local data_path \
                             only today, so it has no S3 secret"
                        ));
                    }
                }
            }
        }
        // An unscoped S3 secret covers every `s3://` path. With two, DuckDB
        // could read one catalog's files with the other's key. A DuckLake
        // secret is scoped to its `data_path` by default, so it counts as
        // scoped.
        let with_s3 = adapter.attach.iter().filter(|e| e.s3().is_some()).count();
        if with_s3 > 1 {
            for (index, entry) in adapter.attach.iter().enumerate() {
                let unscoped = match entry {
                    DuckDbAttach::Iceberg(a) => a.s3.as_ref().is_some_and(|s3| s3.scope.is_none()),
                    // Its scope defaults to its data_path.
                    DuckDbAttach::DuckLake(_) => false,
                };
                if unscoped {
                    invalid(format!(
                        "attach[{index}].s3 has no `scope`; with more than one attachment, \
                         each S3 secret needs one (for example scope = \"s3://<bucket>\")"
                    ));
                }
            }
        }
    }
    errors
}

pub fn validate_manual_adapters(config: &RockyConfig) -> Vec<ConfigError> {
    let mut errors = Vec::new();
    for (name, adapter) in &config.adapters {
        if adapter.adapter_type != "manual" {
            if !adapter.schemas.is_empty() {
                errors.push(ConfigError::AdapterSchemasNotManual {
                    name: name.clone().into(),
                    adapter_type: adapter.adapter_type.clone().into(),
                });
            }
            continue;
        }
        if adapter.schemas.is_empty() {
            errors.push(ConfigError::ManualAdapterNoSchemas {
                name: name.clone().into(),
            });
            continue;
        }
        let mut seen_schemas = std::collections::HashSet::new();
        for (index, schema) in adapter.schemas.iter().enumerate() {
            let mut invalid = |detail: String| {
                errors.push(ConfigError::ManualAdapterInvalidSchema {
                    name: name.clone().into(),
                    detail: detail.into(),
                });
            };
            if let Err(e) = rocky_sql::validation::validate_identifier(&schema.name) {
                invalid(format!("schemas[{index}].name: {e}"));
                continue;
            }
            if !seen_schemas.insert(schema.name.to_ascii_lowercase()) {
                invalid(format!("schema '{}' is listed more than once", schema.name));
                continue;
            }
            if schema.tables.is_empty() {
                invalid(format!(
                    "schema '{}' lists no tables; list at least one in `tables`",
                    schema.name
                ));
                continue;
            }
            let mut seen_tables = std::collections::HashSet::new();
            for table in &schema.tables {
                if let Err(e) = rocky_sql::validation::validate_identifier(table) {
                    invalid(format!("schema '{}' tables: {e}", schema.name));
                } else if !seen_tables.insert(table.to_ascii_lowercase()) {
                    invalid(format!(
                        "schema '{}' lists table '{table}' more than once",
                        schema.name
                    ));
                }
            }
        }
    }
    errors
}

/// Validate every `[adapter.<name>.cache]` block's cross-field
/// requirements at config-load time so a misconfigured backend errors
/// up front rather than at the first cache touch. Skips non-Fivetran
/// adapter blocks even if they accidentally carry a `cache` key — the
/// shape is fivetran-specific and a future change can lift that gate
/// without breaking the call shape here.
pub fn validate_fivetran_cache(config: &RockyConfig) -> Vec<ConfigError> {
    let mut errors = Vec::new();
    for (name, adapter_cfg) in &config.adapters {
        if adapter_cfg.adapter_type != "fivetran" {
            continue;
        }
        if let Some(cache_cfg) = &adapter_cfg.cache
            && let Err(e) = cache_cfg.validate(name)
        {
            errors.push(e);
        }
    }
    errors
}

/// Validate every `[adapter.<name>.{ratelimit,stampede,circuit_breaker}]`
/// block's cross-field requirements at config-load time so a
/// misconfigured backend errors up front rather than at first request.
/// Skips non-Fivetran adapter blocks; the shape is fivetran-specific.
pub fn validate_fivetran_resilience(config: &RockyConfig) -> Vec<ConfigError> {
    let mut errors = Vec::new();
    for (name, adapter_cfg) in &config.adapters {
        if adapter_cfg.adapter_type != "fivetran" {
            continue;
        }
        if let Some(rl) = &adapter_cfg.ratelimit
            && let Err(e) = rl.validate(name)
        {
            errors.push(e);
        }
        if let Some(st) = &adapter_cfg.stampede
            && let Err(e) = st.validate(name)
        {
            errors.push(e);
        }
        if let Some(cb) = &adapter_cfg.circuit_breaker
            && let Err(e) = cb.validate(name)
        {
            errors.push(e);
        }
    }
    errors
}

/// Checks a raw TOML string for deprecated config keys without loading
/// the full config.
///
/// Returns a list of [`DeprecationWarning`]s for each deprecated key found.
/// This is useful for diagnostic commands (`rocky doctor`, `rocky validate`)
/// that want to report deprecation warnings to the user without modifying
/// the TOML in place.
pub fn check_config_deprecations(toml_str: &str) -> Result<Vec<DeprecationWarning>, ConfigError> {
    let mut value: toml::Value = toml::from_str(toml_str)?;
    Ok(apply_deprecations(&mut value))
}

/// Pre-pass on the raw TOML value tree to support shorthand forms:
///
/// - `[adapter]` with a `type` key → wrapped as `[adapter.default]`
/// - `[pipeline]` with a `source` key → wrapped as `[pipeline.default]`
///
/// This runs before serde deserialization so the rest of the code only
/// sees the canonical named form.
fn normalize_toml_shorthands(value: &mut toml::Value) {
    if let Some(table) = value.as_table_mut() {
        // Handle bare [adapter] → [adapter.default]
        if let Some(adapter_val) = table.get("adapter")
            && is_bare_adapter(adapter_val)
        {
            let adapter = table.remove("adapter").expect("key was just found above");
            let mut wrapper = toml::map::Map::new();
            wrapper.insert("default".to_string(), adapter);
            table.insert("adapter".to_string(), toml::Value::Table(wrapper));
        }

        // Handle bare [pipeline] → [pipeline.default]
        if let Some(pipeline_val) = table.get("pipeline")
            && is_bare_pipeline(pipeline_val)
        {
            let pipeline = table.remove("pipeline").expect("key was just found above");
            let mut wrapper = toml::map::Map::new();
            wrapper.insert("default".to_string(), pipeline);
            table.insert("pipeline".to_string(), toml::Value::Table(wrapper));
        }
    }
}

/// Detect a bare `[adapter]` table (has a `type` key directly, meaning it's
/// an `AdapterConfig` rather than a map of named adapters).
fn is_bare_adapter(val: &toml::Value) -> bool {
    val.as_table().is_some_and(|t| t.contains_key("type"))
}

/// Detect a bare `[pipeline]` table (a single pipeline config rather than a map
/// of named pipelines). Checks for keys that indicate a pipeline config:
/// `source` (replication), `models` (transformation), `tables` (quality),
/// `unique_key` (snapshot), `source_dir` (load), or an explicit `type` field.
fn is_bare_pipeline(val: &toml::Value) -> bool {
    val.as_table().is_some_and(|t| {
        t.contains_key("source")
            || t.contains_key("type")
            || t.contains_key("models")
            || t.contains_key("tables")
            || t.contains_key("unique_key")
            || t.contains_key("source_dir")
    })
}

impl ReplicationPipelineConfig {
    /// Check kinds the replication runner (`rocky-cli` `run.rs`) executes — the
    /// single source of truth shared by [`PipelineConfig::executed_check_kinds`],
    /// the `rocky validate` inert-config lint, and the `rocky discover`
    /// check-name projection (`rocky discover` is replication-only). Keep in
    /// lockstep with the check-execution blocks in `run.rs`.
    pub const EXECUTED_CHECK_KINDS: &'static [crate::checks::CheckKind] = &[
        crate::checks::CheckKind::RowCount,
        crate::checks::CheckKind::ColumnMatch,
        crate::checks::CheckKind::Freshness,
        crate::checks::CheckKind::NullRate,
        crate::checks::CheckKind::Custom,
        crate::checks::CheckKind::CrossSourceOverlap,
        crate::checks::CheckKind::Assertions,
        crate::checks::CheckKind::Anomaly,
    ];

    /// Builds a SchemaPattern from the source configuration.
    pub fn schema_pattern(&self) -> Result<SchemaPattern, crate::schema::SchemaError> {
        self.source.schema_pattern.to_schema_pattern()
    }

    /// Returns the resolved merge keys, preferring `merge_keys` over
    /// `merge_keys_fallback`. `None` when neither is set.
    pub fn resolved_merge_keys(&self) -> Option<&Vec<String>> {
        self.merge_keys
            .as_ref()
            .or(self.merge_keys_fallback.as_ref())
    }
}

#[cfg(test)]
mod tests {
    /// `[run] tests_on_run` defaults to `enforce`, parses its three values
    /// and refuses anything else (#2611).
    #[test]
    fn tests_on_run_defaults_enforce_and_parses_three_modes() {
        let run = |toml: &str| toml::from_str::<RunConfig>(toml);
        assert_eq!(run("").unwrap().tests_on_run, TestsOnRun::Enforce);
        assert_eq!(TestsOnRun::default(), TestsOnRun::Enforce);
        for (word, mode) in [
            ("off", TestsOnRun::Off),
            ("report", TestsOnRun::Report),
            ("enforce", TestsOnRun::Enforce),
        ] {
            let cfg = run(&format!("tests_on_run = \"{word}\"")).unwrap();
            assert_eq!(cfg.tests_on_run, mode);
        }
        assert!(run("tests_on_run = \"always\"").is_err());
    }

    /// `[resilience] contain_failures` defaults to `true` (#2617): in code and
    /// for an empty `[resilience]` table.
    #[test]
    fn contain_failures_defaults_to_true() {
        assert!(ResilienceConfig::default().contain_failures);
        let parsed: ResilienceConfig = toml::from_str("").unwrap();
        assert!(parsed.contain_failures);
        let off: ResilienceConfig = toml::from_str("contain_failures = false").unwrap();
        assert!(!off.contain_failures);
    }

    /// The `Debug` output prints a resolved `${VAR}` value as `${NAME}` (#1919).
    #[test]
    fn config_error_debug_prints_a_resolved_value_as_its_name() {
        const SECRET: &str = "cfg-prefix-1919-a7f3";
        crate::secret_registry::register_substitution("RV_CFG_DBG", SECRET);
        let err = ConfigError::InvalidPattern(crate::schema::SchemaError::MissingPrefix {
            schema: "raw_orders".into(),
            prefix: SECRET.into(),
        });
        let debug = format!("{err:?}");
        assert!(!debug.contains(SECRET), "Debug leaks: {debug}");
        assert!(debug.contains("${RV_CFG_DBG}"), "{debug}");

        // The two variants #1934 added interpolate config-derived values.
        let later = [
            ConfigError::UnsafeSeparator {
                pipeline: "raw".into(),
                field: "schema_separator".into(),
                separator: format!("x{SECRET}").into(),
            },
            ConfigError::MetadataColumnValueRefused {
                pipeline: "raw".into(),
                column: format!("col_{SECRET}").into(),
                reason: format!("holds {SECRET}").into(),
            },
        ];
        for err in later {
            for shown in [err.to_string(), format!("{err:?}")] {
                assert!(!shown.contains(SECRET), "leaks: {shown}");
                assert!(shown.contains("${RV_CFG_DBG}"), "{shown}");
            }
        }

        // A wrapped foreign error does not render by itself: the TOML error
        // quotes the offending line. This case fails under a derived `Debug`.
        let toml_err = toml::from_str::<toml::Table>(&format!("host = \"{SECRET}\" ]"))
            .expect_err("malformed TOML");
        assert!(
            format!("{toml_err:?}").contains(SECRET),
            "fixture quotes it"
        );
        let debug = format!("{:?}", ConfigError::ParseToml(toml_err));
        assert!(!debug.contains(SECRET), "Debug leaks: {debug}");
        assert!(debug.contains("${RV_CFG_DBG}"), "{debug}");
    }

    // ---- credential-tolerant loading (#1536) ----

    fn write_cfg(body: &str) -> (tempfile::TempDir, std::path::PathBuf) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("rocky.toml");
        std::fs::write(&path, body).unwrap();
        (dir, path)
    }

    // ---- the shared offline project loader (#1625) ----

    /// No `rocky.toml` at the path is `Ok(None)`, NOT an error. This is the
    /// standalone case (`rocky compile --models models/`), and it must keep
    /// behaving exactly as it did before the refusal landed: absent is not
    /// invalid.
    #[test]
    fn optional_project_config_absent_file_is_none() {
        let dir = tempfile::tempdir().unwrap();
        let missing = dir.path().join("rocky.toml");
        assert!(
            load_optional_project_config(Some(&missing))
                .expect("a missing rocky.toml is not an error")
                .is_none(),
            "absent must resolve to None, not an error"
        );
    }

    /// No path at all (the caller has no config to offer) is `Ok(None)` too.
    #[test]
    fn optional_project_config_no_path_is_none() {
        assert!(
            load_optional_project_config(None)
                .expect("no path is not an error")
                .is_none()
        );
    }

    /// A config that loads comes back as `Some`.
    #[test]
    fn optional_project_config_healthy_loads() {
        let (_d, path) = write_cfg("[adapters.wh]\ntype = \"duckdb\"\ndatabase = \":memory:\"\n");
        let cfg = load_optional_project_config(Some(&path))
            .expect("a healthy config loads")
            .expect("a present config is Some");
        assert!(cfg.adapters.contains_key("wh"));
    }

    /// The whole point: a present-but-broken config REFUSES, and the error is
    /// the loader's own so the message matches what `rocky run` prints. Before
    /// #1625 every offline caller turned this into "no config".
    #[test]
    fn optional_project_config_invalid_toml_refuses() {
        let (_d, path) = write_cfg("[adapters.wh\ntype = \"duckdb\"\n");
        let err = load_optional_project_config(Some(&path))
            .expect_err("a present but unparseable config must refuse");
        assert!(
            matches!(
                err,
                ConfigError::ParseToml(_) | ConfigError::ParseTomlWithEnvContext { .. }
            ),
            "the loader's own parse error must survive, got: {err:?}"
        );
    }

    /// A semantically invalid config — one that parses but fails the validator
    /// chain — refuses as well. The parse error is the easy half; this is the
    /// half a `.ok()` caller also used to erase.
    #[test]
    fn optional_project_config_validator_failure_refuses() {
        // `fivetran` is discovery-only, so omitting `kind = "discovery"` is
        // refused by `validate_adapter_kinds`.
        let (_d, path) =
            write_cfg("[adapters.ft]\ntype = \"fivetran\"\napi_key = \"k\"\napi_secret = \"s\"\n");
        let err = load_optional_project_config(Some(&path))
            .expect_err("a config the validator chain rejects must refuse");
        assert!(
            matches!(err, ConfigError::AdapterMissingDiscoveryKind { .. }),
            "the validator's own error must survive, got: {err:?}"
        );
    }

    // ---- a rocky.toml that EXISTS but cannot be read is not absent (#1668) ----
    //
    // The symlink cases are `#[cfg(unix)]`: creating a symlink on Windows
    // needs Developer Mode or SeCreateSymbolicLinkPrivilege, so the test would
    // fail for a reason that has nothing to do with the discriminator. The
    // non-symlink cases below run everywhere.

    /// The defect. `read_to_string` returns `ErrorKind::NotFound` for a
    /// symlink whose target is gone, exactly as it does for a path with
    /// nothing at it. Before #1668 both became `FileNotFound`, so a project
    /// whose config symlink was broken compiled against defaults.
    #[cfg(unix)]
    #[test]
    fn a_dangling_config_symlink_refuses_instead_of_reading_as_absent() {
        let dir = tempfile::tempdir().unwrap();
        let target = dir.path().join("shared-prod.toml");
        let link = dir.path().join("rocky.toml");
        std::os::unix::fs::symlink(&target, &link).unwrap();

        let err = read_config_file(&link).expect_err("a dangling symlink must not read");
        assert!(
            !matches!(err, ConfigError::FileNotFound { .. }),
            "a config that is present must never be reported as absent, got: {err:?}"
        );
        let rendered = err.to_string();
        assert!(
            rendered.contains(&link.display().to_string()),
            "the refusal must name the config path, got: {rendered}"
        );
        assert!(
            rendered.contains(&target.display().to_string()),
            "the refusal must name the target it could not resolve, got: {rendered}"
        );
        assert!(
            rendered.contains("symlink"),
            "the refusal must say what was found, got: {rendered}"
        );
    }

    /// The honest-failure control: a plain missing `rocky.toml` is STILL
    /// `FileNotFound`. Dozens of callers read that variant as "standalone
    /// project, no config"; narrowing it would break every one of them.
    #[test]
    fn an_absent_config_path_is_still_file_not_found() {
        let dir = tempfile::tempdir().unwrap();
        let missing = dir.path().join("rocky.toml");
        assert!(
            matches!(
                read_config_file(&missing),
                Err(ConfigError::FileNotFound { .. })
            ),
            "absence must keep its own variant"
        );
    }

    /// A path whose PARENT directory does not exist is absent too: the read
    /// and the stat both report `NotFound`, so nothing changes for it.
    #[test]
    fn a_config_path_under_a_missing_directory_is_file_not_found() {
        let dir = tempfile::tempdir().unwrap();
        let missing = dir.path().join("no-such-dir").join("rocky.toml");
        assert!(
            matches!(
                read_config_file(&missing),
                Err(ConfigError::FileNotFound { .. })
            ),
            "a missing parent directory is still absence, not a broken config"
        );
    }

    /// A symlink that RESOLVES is an ordinary config and keeps loading. The
    /// refusal is about the dangling case only — sharing one `rocky.toml`
    /// across checkouts by symlink is a normal setup.
    #[cfg(unix)]
    #[test]
    fn a_symlink_to_a_real_config_loads_normally() {
        let dir = tempfile::tempdir().unwrap();
        let target = dir.path().join("shared-prod.toml");
        std::fs::write(
            &target,
            "[adapters.wh]\ntype = \"duckdb\"\ndatabase = \":memory:\"\n",
        )
        .unwrap();
        let link = dir.path().join("rocky.toml");
        std::os::unix::fs::symlink(&target, &link).unwrap();

        let cfg = load_optional_project_config(Some(&link))
            .expect("a resolvable symlink is an ordinary config")
            .expect("it is present, so Some");
        assert!(cfg.adapters.contains_key("wh"));
    }

    /// A chain of symlinks broken at the far end refuses as well. `read_link`
    /// names the immediate hop, and that hop exists — which is why the message
    /// says the target cannot be RESOLVED instead of claiming it is missing.
    #[cfg(unix)]
    #[test]
    fn a_broken_symlink_chain_refuses_and_names_the_immediate_hop() {
        let dir = tempfile::tempdir().unwrap();
        let head = dir.path().join("rocky.toml");
        let middle = dir.path().join("middle.toml");
        std::os::unix::fs::symlink(&middle, &head).unwrap();
        std::os::unix::fs::symlink(dir.path().join("gone.toml"), &middle).unwrap();

        let err = read_config_file(&head).expect_err("a broken chain must not read");
        assert!(
            matches!(err, ConfigError::UnreadableFile { .. }),
            "a broken chain is a present config, got: {err:?}"
        );
        let rendered = err.to_string();
        assert!(
            rendered.contains(&middle.display().to_string()),
            "the message names the hop the operator wrote, got: {rendered}"
        );
    }

    /// A directory sitting where `rocky.toml` should be already refused before
    /// #1668: reading a directory fails with `IsADirectory`, never
    /// `NotFound`, so it never reached the absent branch. Behaviour is
    /// unchanged and now pinned — the shared loader's doc comment claims it
    /// and nothing tested it.
    #[test]
    fn a_directory_at_the_config_path_refuses_as_a_read_error() {
        let dir = tempfile::tempdir().unwrap();
        let as_dir = dir.path().join("rocky.toml");
        std::fs::create_dir(&as_dir).unwrap();
        assert!(
            matches!(read_config_file(&as_dir), Err(ConfigError::ReadFile(_))),
            "a directory must refuse as a read error, never as absence"
        );
        assert!(
            load_optional_project_config(Some(&as_dir)).is_err(),
            "and the shared offline loader must refuse it too"
        );
    }

    /// The caller-level shape, both halves in one directory: the shared
    /// offline loader turns absence into `Ok(None)` and a dangling symlink
    /// into an error. Every offline entry point routed through this loader
    /// inherits that answer.
    #[cfg(unix)]
    #[test]
    fn optional_project_config_refuses_a_dangling_symlink_but_not_absence() {
        let dir = tempfile::tempdir().unwrap();

        let absent = dir.path().join("absent.toml");
        assert!(
            load_optional_project_config(Some(&absent))
                .expect("absent is not an error")
                .is_none(),
            "absent must still resolve to None"
        );

        let link = dir.path().join("rocky.toml");
        std::os::unix::fs::symlink(dir.path().join("gone.toml"), &link).unwrap();
        let err = load_optional_project_config(Some(&link))
            .expect_err("a dangling config symlink must refuse");
        assert!(
            matches!(err, ConfigError::UnreadableFile { .. }),
            "the refusal must be the present-but-unreadable variant, got: {err:?}"
        );
    }

    // ---- the presence probe, for the callers that must not parse (#1729) ----

    /// The #1729 defect, at the primitive. `Path::exists()` is
    /// `metadata(..).is_ok()`, and `metadata` follows the link, so a dangling
    /// `rocky.toml` answered `false` and every caller gated on it ran against
    /// defaults. The probe must refuse and name both the config path and the
    /// link target, so the refusal is fixable without a second look at disk.
    #[cfg(unix)]
    #[test]
    fn presence_probe_refuses_a_dangling_config_symlink() {
        let dir = tempfile::tempdir().unwrap();
        let target = dir.path().join("shared-prod.toml");
        let link = dir.path().join("rocky.toml");
        std::os::unix::fs::symlink(&target, &link).unwrap();

        // The probe this replaces. Pinned so the test states the defect it
        // closes rather than describing it.
        assert!(
            !link.exists(),
            "precondition: Path::exists follows the link"
        );

        let err = config_path_if_present(&link).expect_err("a dangling config must refuse");
        assert!(
            matches!(err, ConfigError::UnreadableFile { .. }),
            "a present-but-unreadable config, not absence, got: {err:?}"
        );
        let rendered = err.to_string();
        assert!(
            rendered.contains(&link.display().to_string())
                && rendered.contains(&target.display().to_string()),
            "the refusal must name the config path and the link target, got: {rendered}"
        );
    }

    /// The ordinary cases, which must not change: nothing at the path is still
    /// "this project has no config", and a real file is still present. These
    /// are the two answers `Path::exists()` got right.
    #[test]
    fn presence_probe_keeps_absence_and_a_real_file_unchanged() {
        let dir = tempfile::tempdir().unwrap();

        let absent = dir.path().join("rocky.toml");
        assert!(
            config_path_if_present(&absent)
                .expect("absence is not an error")
                .is_none(),
            "nothing at the path must still be the config-less answer"
        );

        std::fs::write(
            &absent,
            "[adapter]\ntype = \"duckdb\"\npath = \"x.duckdb\"\n",
        )
        .unwrap();
        assert_eq!(
            config_path_if_present(&absent).expect("a real config is present"),
            Some(absent.as_path()),
            "a readable config must resolve to its own path"
        );
    }

    /// A symlink that resolves — including a chain of them — is present, and a
    /// malformed config is present too. The probe answers presence only; it
    /// never parses, so `serve` still binds a config it cannot parse.
    #[cfg(unix)]
    #[test]
    fn presence_probe_follows_a_resolvable_chain_and_never_parses() {
        let dir = tempfile::tempdir().unwrap();
        let real = dir.path().join("real.toml");
        std::fs::write(&real, "this is not valid toml = = =\n").unwrap();
        let middle = dir.path().join("middle.toml");
        std::os::unix::fs::symlink(&real, &middle).unwrap();
        let head = dir.path().join("rocky.toml");
        std::os::unix::fs::symlink(&middle, &head).unwrap();

        assert_eq!(
            config_path_if_present(&head).expect("a resolvable chain is present"),
            Some(head.as_path()),
            "symlink -> symlink -> real file must read as present"
        );
        assert!(
            parse_rocky_config(&head).is_err(),
            "precondition: the file it points at does not parse, and the probe did not care"
        );
    }

    /// A path whose PARENT does not exist is still absence, not a refusal —
    /// both the read and the stat report `NotFound`, which is the healthy
    /// "not created yet" case a `--config` under a fresh directory hits.
    #[test]
    fn presence_probe_treats_a_missing_parent_as_absence() {
        let dir = tempfile::tempdir().unwrap();
        let nested = dir.path().join("no-such-dir").join("rocky.toml");
        assert!(
            config_path_if_present(&nested)
                .expect("a missing parent is not an error")
                .is_none(),
            "a missing parent directory must stay absent"
        );
    }

    /// Offline paths must not require warehouse credentials: an unset `${VAR}`
    /// in an adapter's connection fields still loads (#1536). Without this the
    /// refusal would break every project that resolves its host from the
    /// environment.
    #[test]
    fn optional_project_config_tolerates_unset_credential_var() {
        let (_d, path) =
            write_cfg("[adapters.wh]\ntype = \"databricks\"\nhost = \"${ROCKY_T_1625_UNSET}\"\n");
        assert!(
            load_optional_project_config(Some(&path))
                .expect("an unset credential var must not refuse an offline load")
                .is_some()
        );
    }

    /// ...but an unset `${VAR}` outside adapter connection fields still
    /// refuses. Tolerance is scoped, and the shared loader does not widen it.
    #[test]
    fn optional_project_config_refuses_unset_var_outside_credentials() {
        let (_d, path) = write_cfg(
            "[adapters.wh]\ntype = \"duckdb\"\ndatabase = \":memory:\"\n\n[imports]\npath = \"${ROCKY_T_1625_UNSET}\"\n",
        );
        assert!(
            load_optional_project_config(Some(&path)).is_err(),
            "an unset var outside adapter credentials must still refuse"
        );
    }

    /// The scope rule, both directions, in one place. Tolerance covers an
    /// adapter's CONNECTION fields and nothing else — found by independent
    /// review after the first attempt tolerated every unset variable anywhere.
    #[test]
    fn tolerance_is_scoped_to_adapter_connection_fields() {
        // Tolerated: a credential field.
        let (_d, path) =
            write_cfg("[adapters.wh]\ntype = \"databricks\"\nhost = \"${ROCKY_T_1536}\"\n");
        assert!(
            load_rocky_config_credential_tolerant(&path).is_ok(),
            "an unset credential field is the case this exists for"
        );

        // Refused: `type` selects behaviour, and the validator chain skips
        // adapter types it does not recognise — so a literal would sail past.
        let (_d, path) = write_cfg("[adapters.wh]\ntype = \"${ROCKY_T_1536}\"\n");
        assert!(
            matches!(
                load_rocky_config_credential_tolerant(&path),
                Err(ConfigError::MissingEnvVar { .. })
            ),
            "an unresolved adapter `type` must be refused"
        );

        // Refused: an unresolved import path makes the snapshot read fail, and
        // that failure is a W012 WARNING — so E030-E033 pin enforcement would
        // be skipped while the compile still reported success.
        let (_d, path) = write_cfg(
            "[adapters.wh]\ntype = \"duckdb\"\n\
             \n[imports.orders]\npath = \"${ROCKY_T_1536}\"\n\
             snapshot = \"snap.json\"\n",
        );
        assert!(
            matches!(
                load_rocky_config_credential_tolerant(&path),
                Err(ConfigError::MissingEnvVar { .. })
            ),
            "an unresolved [imports] path must be refused — a pin that looks \
             enforced and checks nothing is worse than no pin"
        );
    }

    /// The `[adapter]` shorthand must get the same treatment as
    /// `[adapters.<name>]`. The scope check runs after normalization precisely
    /// so one rule covers both spellings.
    #[test]
    fn tolerance_covers_the_adapter_shorthand() {
        let (_d, path) =
            write_cfg("[adapter]\ntype = \"databricks\"\nhost = \"${ROCKY_T_1536}\"\n");
        assert!(
            load_rocky_config_credential_tolerant(&path).is_ok(),
            "the [adapter] shorthand normalizes to adapters.<name> before the \
             scope check, so it must behave identically"
        );
    }

    /// A config that contains the literal text `${...}` for a variable that was
    /// never referenced-and-unset must not be refused. The check matches the
    /// names that actually went unresolved, not the `${` shape.
    #[test]
    fn a_literal_that_is_not_an_unresolved_reference_is_not_refused() {
        // SAFETY: single-threaded test, name unique to it.
        unsafe { std::env::set_var("ROCKY_T_SET_1536", "${NOT_A_REFERENCE}") };
        let (_d, path) = write_cfg(
            "[adapters.wh]\ntype = \"duckdb\"\n\
             \n[imports.orders]\npath = \"${ROCKY_T_SET_1536}\"\n\
             snapshot = \"snap.json\"\n",
        );
        let got = load_rocky_config_credential_tolerant(&path);
        unsafe { std::env::remove_var("ROCKY_T_SET_1536") };
        assert!(
            got.is_ok(),
            "the variable WAS set; that its value looks like a placeholder is \
             not this check's business: {got:?}"
        );
    }

    /// Compiling never opens a warehouse connection, so an unset credential
    /// placeholder must not stop the load. The placeholder survives as literal
    /// text rather than becoming an empty string — an empty host would look
    /// like a configured value.
    #[test]
    fn tolerant_load_keeps_an_unset_placeholder_as_literal_text() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("rocky.toml");
        std::fs::write(
            &path,
            "[adapters.wh]\ntype = \"databricks\"\n\
             host = \"${ROCKY_TEST_UNSET_HOST_1536}\"\ntoken = \"t\"\n",
        )
        .unwrap();

        // Strict refuses — that is the behaviour every executing path keeps.
        let strict = load_rocky_config(&path);
        assert!(
            matches!(strict, Err(ConfigError::MissingEnvVar { .. })),
            "strict load must still refuse an unset placeholder: {strict:?}"
        );

        let cfg = load_rocky_config_credential_tolerant(&path)
            .expect("tolerant load must accept an unset placeholder");
        assert_eq!(
            cfg.adapters.get("wh").map(|a| a.host.expose_opt()),
            Some(Some("${ROCKY_TEST_UNSET_HOST_1536}")),
            "the placeholder must survive verbatim, not collapse to empty"
        );
    }

    /// Tolerance is scoped to the unresolved placeholder and nothing else. A
    /// config that does not parse is still refused.
    #[test]
    fn tolerant_load_still_refuses_malformed_toml() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("rocky.toml");
        std::fs::write(&path, "this is not = = valid toml [[[\n").unwrap();

        assert!(
            load_rocky_config_credential_tolerant(&path).is_err(),
            "a config that cannot parse must still be refused"
        );
    }

    /// And a config that parses but fails the validator chain is still refused,
    /// so "tolerant" cannot be read as "unchecked".
    #[test]
    fn tolerant_load_still_runs_the_validator_chain() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("rocky.toml");
        // `freeze_marker_writes` on the `local` backend has no durable object
        // tier to write to — a semantic failure the validator chain catches,
        // not a parse error. An unknown adapter `type` would NOT work here: a
        // type nothing references trips no validator, which is how the first
        // version of this test passed for the wrong reason.
        std::fs::write(
            &path,
            "[adapters.wh]\ntype = \"databricks\"\n\
             host = \"${ROCKY_TEST_UNSET_HOST_1536}\"\n\
             \n[state]\nfreeze_marker_writes = true\n",
        )
        .unwrap();

        let err = load_rocky_config_credential_tolerant(&path)
            .expect_err("an invalid adapter type must still be refused");
        // Must fail in the VALIDATOR chain, not at parse — otherwise this test
        // would pass on a typo in the fixture and prove nothing about
        // tolerance leaving validation intact.
        assert!(
            !matches!(
                err,
                ConfigError::ParseToml(_) | ConfigError::ParseTomlWithEnvContext { .. }
            ),
            "expected a validator refusal, got a parse error: {err:?}"
        );
    }

    /// A SET variable behaves identically under both policies — the tolerant
    /// path must not become a second, subtly different expansion.
    #[test]
    fn tolerant_load_substitutes_a_set_variable_normally() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("rocky.toml");
        std::fs::write(
            &path,
            "[adapters.wh]\ntype = \"databricks\"\n\
             host = \"${ROCKY_TEST_SET_HOST_1536}\"\ntoken = \"t\"\n",
        )
        .unwrap();

        // SAFETY: single-threaded test, and the variable name is unique to it.
        unsafe { std::env::set_var("ROCKY_TEST_SET_HOST_1536", "https://example.invalid") };
        let tolerant = load_rocky_config_credential_tolerant(&path).expect("tolerant");
        let strict = load_rocky_config(&path).expect("strict");
        unsafe { std::env::remove_var("ROCKY_TEST_SET_HOST_1536") };

        assert_eq!(
            tolerant.adapters.get("wh").map(|a| a.host.clone()),
            strict.adapters.get("wh").map(|a| a.host.clone()),
            "a set variable must expand the same way under both policies"
        );
    }

    /// The tail after the last `${...}` match must survive. The refusing path
    /// used to return before copying it; the tolerant path parses that text, so
    /// a truncated config would fail for the wrong reason.
    #[test]
    fn tolerant_load_keeps_config_after_the_unset_placeholder() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("rocky.toml");
        std::fs::write(
            &path,
            "[adapters.wh]\ntype = \"databricks\"\n\
             host = \"${ROCKY_TEST_UNSET_HOST_1536}\"\ntoken = \"t\"\n\
             \n[adapters.after]\ntype = \"duckdb\"\n",
        )
        .unwrap();

        let cfg = load_rocky_config_credential_tolerant(&path).expect("tolerant load");
        assert!(
            cfg.adapters.contains_key("after"),
            "config after the unset placeholder must not be truncated; got adapters: {:?}",
            cfg.adapters.keys().collect::<Vec<_>>()
        );
    }
    use super::*;

    /// The hint names the env vars and never prints their values.
    ///
    /// It used to print `NAME="VALUE"`, truncated to 40 bytes, which is longer
    /// than most tokens. That is a good affordance in a terminal the operator
    /// already owns and a disclosure the moment the error is rendered over
    /// HTTP, which every route does with `format!("{e:#}")`. The name alone
    /// preserves what makes it useful: which var to go and look at.
    #[test]
    fn the_env_var_hint_names_vars_without_printing_their_values() {
        let subs = vec![
            EnvVarSubstitution {
                name: "DATABRICKS_TOKEN".to_string(),
                value: crate::env_string::EnvString::substituted(
                    "DATABRICKS_TOKEN",
                    "dapi-SUPERSECRET-abc123",
                ),
            },
            EnvVarSubstitution {
                name: "WAREHOUSE".to_string(),
                value: crate::env_string::EnvString::substituted("WAREHOUSE", "analytics"),
            },
        ];
        let hint = format_env_var_hint(&subs, &[]);

        assert!(hint.contains("DATABRICKS_TOKEN"), "{hint}");
        assert!(hint.contains("WAREHOUSE"), "{hint}");
        assert!(
            !hint.contains("dapi-SUPERSECRET-abc123"),
            "the hint must not carry a resolved value: {hint}"
        );
        assert!(
            !hint.contains("analytics"),
            "not only the secret-looking ones; the hint cannot tell them apart: {hint}"
        );
    }

    /// A multibyte value must not panic the redactor or the hint.
    ///
    /// The hint previously truncated on a byte index and needed a char-boundary
    /// search to avoid panicking. It no longer truncates, but the redactor now
    /// does the string work, so the same input is worth keeping.
    #[test]
    fn multibyte_values_are_redacted_without_panicking() {
        let subs = vec![EnvVarSubstitution {
            name: "MOTTO".to_string(),
            value: crate::env_string::EnvString::substituted(
                "MOTTO",
                "日本語のテキストがここにあります",
            ),
        }];
        let _ = format_env_var_hint(&subs, &[]);
        let out = redact_substituted_values("path = 日本語のテキストがここにあります", &subs);
        assert_eq!(out, "path = ${MOTTO}");
    }

    /// The redactor puts back the placeholder the operator wrote.
    #[test]
    fn redaction_replaces_a_resolved_value_with_its_placeholder() {
        let subs = vec![EnvVarSubstitution {
            name: "TOKEN".to_string(),
            value: crate::env_string::EnvString::substituted("TOKEN", "dapi-abc123"),
        }];
        let rendered =
            "TOML parse error at line 3\n  |\n3 | path = dapi-abc123\n  |        ^^^^^^^^^^^";
        let out = redact_substituted_values(rendered, &subs);

        assert!(!out.contains("dapi-abc123"), "{out}");
        assert!(out.contains("${TOKEN}"), "{out}");
        assert!(
            out.contains("TOML parse error at line 3"),
            "the diagnosis survives: {out}"
        );
    }

    /// A value that contains another value must not leave a fragment behind.
    ///
    /// Redacting the shorter one first would rewrite the inside of the longer
    /// one and leave its outer characters exposed, so the pass goes longest
    /// first. This is the case that makes the ordering load-bearing.
    #[test]
    fn a_value_containing_another_value_is_fully_redacted() {
        let subs = vec![
            EnvVarSubstitution {
                name: "SHORT".to_string(),
                value: crate::env_string::EnvString::substituted("SHORT", "abc"),
            },
            EnvVarSubstitution {
                name: "LONG".to_string(),
                value: crate::env_string::EnvString::substituted("LONG", "xxabcxx"),
            },
        ];
        let out = redact_substituted_values("a = xxabcxx", &subs);
        assert!(
            !out.contains("xxabcxx") && !out.contains("xx${SHORT}xx"),
            "the longer value must be redacted whole, not have its middle rewritten: {out}"
        );
        assert_eq!(out, "a = ${LONG}");
    }

    /// An empty substitution must not match everywhere.
    #[test]
    fn an_empty_value_redacts_nothing() {
        let subs = vec![EnvVarSubstitution {
            name: "EMPTY".to_string(),
            value: crate::env_string::EnvString::substituted("EMPTY", ""),
        }];
        assert_eq!(redact_substituted_values("a = 1", &subs), "a = 1");
    }

    /// End to end, through the real loader: a resolved value that breaks the
    /// parse must not appear anywhere in the error a route would render.
    ///
    /// This asserts the VALUE is absent rather than that the message has some
    /// shape, because a reworded hint that still interpolated would pass a
    /// wording assertion and leak just the same.
    #[test]
    fn a_parse_failure_never_renders_the_resolved_value() {
        const SECRET: &str = "SUPERSECRET-abc123-DO-NOT-LEAK";
        // SAFETY: single-threaded test process; the var is removed below.
        unsafe { std::env::set_var("ROCKY_TEST_LEAK_PROBE", SECRET) };

        // Valid TOML before substitution, broken after: the value is bare.
        let (_d, path) =
            write_cfg("[adapter]\ntype = \"duckdb\"\npath = ${ROCKY_TEST_LEAK_PROBE}\n");
        let err = load_rocky_config(&path).expect_err("a bare resolved value is not valid TOML");

        let full = format!("{err:#}");
        let display = format!("{err}");
        unsafe { std::env::remove_var("ROCKY_TEST_LEAK_PROBE") };

        assert!(
            !full.contains(SECRET),
            "the resolved value reached the rendered chain a route serves: {full}"
        );
        assert!(
            !display.contains(SECRET),
            "the resolved value reached the Display a route serves: {display}"
        );
        assert!(
            full.contains("ROCKY_TEST_LEAK_PROBE"),
            "the operator still needs to know which var to look at: {full}"
        );
    }

    /// WP-01 PR-B: `load_rocky_config_fingerprinted` is deterministic across
    /// repeated loads. The fingerprint hashes the RAW file bytes, never a
    /// serde serialization of the parsed config, so it is independent of any
    /// collection field's iteration order — a serialization-based
    /// fingerprint would flake across processes/seeds the moment such a
    /// field existed.
    #[test]
    fn fingerprinted_load_is_deterministic_across_repeated_loads() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("rocky.toml");
        std::fs::write(
            &path,
            r#"
[adapter.db]
type = "duckdb"
path = "wh.duckdb"

[pipeline.silver]
type = "transformation"
models = "models/**"

[pipeline.silver.target]
adapter = "db"

[pipeline.silver.checks]
enabled = true

[pipeline.silver.checks.freshness]
threshold_seconds = 3600
"#,
        )
        .unwrap();

        let first = load_rocky_config_fingerprinted(&path).unwrap();
        assert_eq!(
            first.config.pipelines["silver"]
                .as_transformation()
                .unwrap()
                .checks
                .freshness
                .as_ref()
                .unwrap()
                .threshold_seconds,
            Some(3600)
        );
        assert_eq!(
            first.fingerprint,
            config_fingerprint_bytes(&std::fs::read(&path).unwrap()),
            "the captured fingerprint is the raw-bytes fingerprint of the file"
        );
        for _ in 0..50 {
            let again = load_rocky_config_fingerprinted(&path).unwrap();
            assert_eq!(again.fingerprint, first.fingerprint);
        }

        // A single-byte change to the raw file moves the fingerprint.
        let mut bytes = std::fs::read(&path).unwrap();
        bytes.push(b'\n');
        std::fs::write(&path, &bytes).unwrap();
        let swapped = load_rocky_config_fingerprinted(&path).unwrap();
        assert_ne!(swapped.fingerprint, first.fingerprint);
    }

    #[test]
    fn test_imports_block_parses() {
        let toml_str = r#"
[imports.orders]
path = "vendor/orders"
snapshot = "current.json"
baseline = "baseline.json"
pin = "*"
"#;
        let config: RockyConfig = toml::from_str(toml_str).unwrap();
        assert_eq!(config.imports.len(), 1);
        let entry = &config.imports["orders"];
        assert_eq!(entry.path, "vendor/orders");
        assert_eq!(entry.snapshot, "current.json");
        assert_eq!(entry.baseline.as_deref(), Some("baseline.json"));
        assert_eq!(entry.pin.as_deref(), Some("*"));
    }

    #[test]
    fn reuse_column_level_defaults_on_via_both_paths() {
        // `[reuse]` block absent entirely ⇒ `ReuseConfig::default()`.
        let d = ReuseConfig::default();
        assert!(d.column_level, "column_level defaults ON");
        assert!(!d.enabled, "point-to reuse (enabled) stays default-OFF");

        // The whole parent config with no `[reuse]` block resolves the same.
        let parent: RockyConfig = toml::from_str("").unwrap();
        assert!(parent.reuse.column_level);
        assert!(!parent.reuse.enabled);

        // `[reuse]` present but `column_level` omitted ⇒ serde field default.
        let present: ReuseConfig = toml::from_str("").unwrap();
        assert!(present.column_level, "omitted column_level defaults ON");

        // Explicit override is honored — proves the default is real, not a
        // hardcoded value (non-vacuous: fails on the old default-OFF too).
        let off: ReuseConfig = toml::from_str("column_level = false").unwrap();
        assert!(
            !off.column_level,
            "explicit `column_level = false` is honored"
        );
        let on: ReuseConfig = toml::from_str("column_level = true").unwrap();
        assert!(on.column_level);
    }

    #[test]
    fn gc_physical_delete_defaults_off_via_both_paths() {
        // `[gc]` block absent entirely ⇒ `GcConfig::default()`.
        let d = GcConfig::default();
        assert!(!d.physical_delete, "physical_delete defaults OFF");

        // The whole parent config with no `[gc]` block resolves the same.
        let parent: RockyConfig = toml::from_str("").unwrap();
        assert!(!parent.gc.physical_delete);

        // `[gc]` present but `physical_delete` omitted ⇒ serde field default.
        let present: GcConfig = toml::from_str("").unwrap();
        assert!(!present.physical_delete);

        // Explicit opt-in is honored — proves the default is real, not a
        // hardcoded value (non-vacuous: fails if the flag were ignored).
        let armed: RockyConfig = toml::from_str("[gc]\nphysical_delete = true").unwrap();
        assert!(armed.gc.physical_delete);

        // Unknown keys under `[gc]` are rejected (deny_unknown_fields), so a
        // typo can never silently arm or disarm deletion.
        assert!(toml::from_str::<GcConfig>("physical_deletes = true").is_err());
    }

    #[test]
    fn test_imports_block_absent_is_empty() {
        let config: RockyConfig = toml::from_str("").unwrap();
        assert!(config.imports.is_empty());
    }

    #[test]
    fn test_imports_minimal_entry() {
        let toml_str = r#"
[imports.shipments]
path = "vendor/shipments"
snapshot = "snap.json"
"#;
        let config: RockyConfig = toml::from_str(toml_str).unwrap();
        let entry = &config.imports["shipments"];
        assert!(entry.baseline.is_none());
        assert!(entry.pin.is_none());
    }

    #[test]
    fn test_env_var_substitution() {
        // SAFETY: test-only, no concurrent reads of this variable
        unsafe { std::env::set_var("ROCKY_TEST_VAR", "hello_world") };
        let result = substitute_env_vars("prefix_${ROCKY_TEST_VAR}_suffix").unwrap();
        assert_eq!(result, "prefix_hello_world_suffix");
        unsafe { std::env::remove_var("ROCKY_TEST_VAR") };
    }

    #[test]
    fn test_env_var_missing() {
        // SAFETY: test-only, no concurrent reads of this variable
        unsafe { std::env::remove_var("ROCKY_DEFINITELY_NOT_SET") };
        let result = substitute_env_vars("${ROCKY_DEFINITELY_NOT_SET}");
        assert!(result.is_err());
        assert!(matches!(
            result.unwrap_err(),
            ConfigError::MissingEnvVar { .. }
        ));
    }

    #[test]
    fn test_no_env_vars() {
        let result = substitute_env_vars("no variables here").unwrap();
        assert_eq!(result, "no variables here");
    }

    // -----------------------------------------------------------------
    // SEVENTEENTH ROUND, finding 1 — the tolerant loader. The branch
    // shipped it as `load_rocky_config_env_tolerant` (every unset `${VAR}`
    // tolerated); `main` shipped `load_rocky_config_credential_tolerant`
    // (#1558, adapter connection fields only). The merge kept main's,
    // and these fixtures all place the placeholder in a connection field,
    // so they pin the same behaviour on the surviving API.
    //
    // These use a variable that is never set by construction rather than
    // `set_var`/`remove_var`: the process environment is global, `cargo
    // test` runs these threads in parallel, and a pin that flakes is worse
    // than no pin at all.
    // -----------------------------------------------------------------

    /// An unset credential placeholder loads, and the placeholder survives as
    /// literal text — so the caller sees exactly what it would have to
    /// resolve before connecting.
    #[test]
    fn credential_tolerant_load_keeps_an_unset_credential_placeholder() {
        assert!(
            std::env::var("ROCKY_DEFINITELY_NOT_SET_TOLERANT_HOST").is_err(),
            "premise: the variable is unset"
        );
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("rocky.toml");
        std::fs::write(
            &path,
            r#"
[adapter.default]
type = "databricks"
host = "${ROCKY_DEFINITELY_NOT_SET_TOLERANT_HOST}"
http_path = "/sql/1.0/warehouses/abc"
token = "pat"
"#,
        )
        .unwrap();

        // The strict loader refuses — that behaviour is unchanged and is the
        // baseline this test is a delta against.
        assert!(matches!(
            load_rocky_config(&path),
            Err(ConfigError::MissingEnvVar { .. })
        ));

        let config = load_rocky_config_credential_tolerant(&path)
            .expect("an offline reader needs no credential to learn the adapter type");
        let adapter = config.adapters.get("default").expect("adapter parsed");
        assert_eq!(adapter.adapter_type, "databricks");
        assert_eq!(
            adapter.host.expose_opt(),
            Some("${ROCKY_DEFINITELY_NOT_SET_TOLERANT_HOST}"),
            "the placeholder must survive verbatim, never silently blank"
        );
    }

    /// Tolerating an unset variable must not tolerate a BROKEN file. Both
    /// halves, because "it loaded" is only good news if the things that
    /// should still fail still fail.
    #[test]
    fn credential_tolerant_load_still_refuses_malformed_and_invalid_configs() {
        let tmp = tempfile::tempdir().unwrap();

        // Malformed: unterminated table header.
        let malformed = tmp.path().join("malformed.toml");
        std::fs::write(&malformed, "[adapter.default\ntype = \"snowflake\"\n").unwrap();
        assert!(
            load_rocky_config_credential_tolerant(&malformed).is_err(),
            "malformed TOML stays fatal"
        );

        // Semantically invalid: parses, then fails the validator chain —
        // snowflake has no discovery role, so `kind = "discovery"` is
        // rejected by `validate_adapter_kinds`.
        let invalid = tmp.path().join("invalid.toml");
        std::fs::write(
            &invalid,
            "[adapter.default]\ntype = \"snowflake\"\nkind = \"discovery\"\naccount = \"a\"\n",
        )
        .unwrap();
        assert!(
            matches!(
                load_rocky_config_credential_tolerant(&invalid),
                Err(ConfigError::AdapterKindUnsupported { .. })
            ),
            "the whole CONFIG_VALIDATORS chain still runs"
        );
    }

    /// The one shape the tolerant policy cannot save, pinned so the
    /// diagnostic stays useful: a placeholder written as a BARE TOML value
    /// was never valid TOML, so it fails to parse.
    ///
    /// The assertion is on the HINT CLAUSE, not merely on the variable name.
    /// A first draft asserted the name alone and was not fix-sensitive:
    /// `toml`'s own error quotes the offending line, which contains the
    /// `${VAR}` text, so it named the variable with the hint plumbing
    /// reverted. What this change actually adds is the LABELLED attribution —
    /// "this variable is not set" rather than a `$` the operator has to
    /// interpret — and that is what is pinned.
    #[test]
    fn credential_tolerant_load_names_an_unresolved_var_in_a_parse_error() {
        assert!(
            std::env::var("ROCKY_DEFINITELY_NOT_SET_BARE_PORT").is_err(),
            "premise: the variable is unset"
        );
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("rocky.toml");
        std::fs::write(
            &path,
            "[adapter.default]\ntype = \"duckdb\"\nport = ${ROCKY_DEFINITELY_NOT_SET_BARE_PORT}\n",
        )
        .unwrap();

        let err = load_rocky_config_credential_tolerant(&path)
            .expect_err("a bare ${VAR} is not valid TOML with or without substitution");
        let rendered = err.to_string();
        assert!(
            rendered.contains("ROCKY_DEFINITELY_NOT_SET_BARE_PORT"),
            "the parse error must name the unresolved variable, got: {rendered}"
        );
        assert!(
            rendered.contains("env vars are not set"),
            "the parse error must say WHY the variable appears, not leave the \
             operator to decode a stray `$`, got: {rendered}"
        );
    }

    #[test]
    fn test_multiple_env_vars() {
        // SAFETY: test-only, no concurrent reads of these variables
        unsafe {
            std::env::set_var("ROCKY_TEST_A", "alpha");
            std::env::set_var("ROCKY_TEST_B", "beta");
        }
        let result = substitute_env_vars("${ROCKY_TEST_A}_and_${ROCKY_TEST_B}").unwrap();
        assert_eq!(result, "alpha_and_beta");
        unsafe {
            std::env::remove_var("ROCKY_TEST_A");
            std::env::remove_var("ROCKY_TEST_B");
        }
    }

    #[test]
    fn test_env_var_with_default() {
        unsafe { std::env::remove_var("ROCKY_UNSET_VAR") };
        let result = substitute_env_vars("${ROCKY_UNSET_VAR:-fallback_value}").unwrap();
        assert_eq!(result, "fallback_value");
    }

    #[test]
    fn test_env_var_default_overridden_by_env() {
        unsafe { std::env::set_var("ROCKY_SET_VAR", "real_value") };
        let result = substitute_env_vars("${ROCKY_SET_VAR:-fallback}").unwrap();
        assert_eq!(result, "real_value");
        unsafe { std::env::remove_var("ROCKY_SET_VAR") };
    }

    #[test]
    fn test_env_var_empty_default() {
        unsafe { std::env::remove_var("ROCKY_EMPTY_DEFAULT") };
        let result = substitute_env_vars("${ROCKY_EMPTY_DEFAULT:-}").unwrap();
        assert_eq!(result, "");
    }

    #[test]
    fn test_substitute_env_vars_with_report_records_substitutions() {
        // P2.9: substitute_env_vars_with_report should return the list of
        // substituted env vars alongside the final text so post-parse errors
        // can cite the env var origin.
        unsafe {
            std::env::set_var("ROCKY_TEST_REPORT_A", "-10");
            std::env::set_var("ROCKY_TEST_REPORT_B", "42");
        }
        let (text, report) = substitute_env_vars_with_report(
            "timeout_secs = ${ROCKY_TEST_REPORT_A}\nretries = ${ROCKY_TEST_REPORT_B}",
        )
        .unwrap();
        assert_eq!(text, "timeout_secs = -10\nretries = 42");
        assert_eq!(report.len(), 2);
        assert_eq!(report[0].name, "ROCKY_TEST_REPORT_A");
        assert_eq!(report[0].value, "-10");
        assert_eq!(report[1].name, "ROCKY_TEST_REPORT_B");
        assert_eq!(report[1].value, "42");
        unsafe {
            std::env::remove_var("ROCKY_TEST_REPORT_A");
            std::env::remove_var("ROCKY_TEST_REPORT_B");
        }
    }

    #[test]
    fn test_substitute_report_includes_default_values() {
        // When the env var is unset and a default kicks in, the default value
        // should still be recorded so the operator sees what was actually
        // substituted.
        unsafe { std::env::remove_var("ROCKY_TEST_UNSET_WITH_DEFAULT") };
        let (text, report) =
            substitute_env_vars_with_report("timeout = ${ROCKY_TEST_UNSET_WITH_DEFAULT:-30}")
                .unwrap();
        assert_eq!(text, "timeout = 30");
        assert_eq!(report.len(), 1);
        assert_eq!(report[0].name, "ROCKY_TEST_UNSET_WITH_DEFAULT");
        assert_eq!(report[0].value, "30");
    }

    /// #2450: an unset `on_schema_mismatch` refuses on `local` (the file is
    /// the only copy) and recreates on the remote and tiered backends. An
    /// explicit value wins on every backend.
    #[test]
    fn schema_mismatch_policy_defaults_by_backend() {
        let resolve = |text: &str| {
            toml::from_str::<StateConfig>(text)
                .expect("parse [state]")
                .schema_mismatch_policy()
        };
        assert_eq!(resolve(""), SchemaMismatchPolicy::Fail);
        assert_eq!(resolve("backend = \"local\""), SchemaMismatchPolicy::Fail);
        for backend in ["s3", "gcs", "valkey", "tiered"] {
            assert_eq!(
                resolve(&format!("backend = \"{backend}\"")),
                SchemaMismatchPolicy::Recreate,
                "unset on {backend}"
            );
            assert_eq!(
                resolve(&format!(
                    "backend = \"{backend}\"\non_schema_mismatch = \"fail\""
                )),
                SchemaMismatchPolicy::Fail,
                "explicit fail on {backend}"
            );
        }
        assert_eq!(
            resolve("backend = \"local\"\non_schema_mismatch = \"recreate\""),
            SchemaMismatchPolicy::Recreate
        );
        assert_eq!(
            StateConfig::default().schema_mismatch_policy(),
            SchemaMismatchPolicy::Fail
        );
    }

    #[test]
    fn test_parse_rocky_config_enriches_toml_error_with_env_vars() {
        // End-to-end P2.9: a negative number supplied by an env var produces
        // a TOML parse error; the enriched error should mention the env var
        // names so the operator can find the culprit.
        use std::io::Write;

        // Build a minimal config that substitutes an env var into a field
        // serde will reject as negative u64.
        unsafe { std::env::set_var("ROCKY_TEST_BAD_TIMEOUT", "-10") };
        let toml_source = r#"
[state]
path = "./state.db"

[adapter.foo]
type = "duckdb"
path = "/tmp/x.duckdb"

[pipeline.p]
type = "replication"
source = { adapter = "foo", schema = "x" }
target = { adapter = "foo", schema = "y" }
conflict_action = "abort"
max_retries = ${ROCKY_TEST_BAD_TIMEOUT}
"#;
        let mut tmp = tempfile::NamedTempFile::new().expect("tempfile");
        tmp.write_all(toml_source.as_bytes()).expect("write");
        let err = parse_rocky_config(tmp.path()).expect_err("should reject negative max_retries");

        let msg = err.to_string();
        // The enriched variant should include the env var name in the hint.
        assert!(
            matches!(err, ConfigError::ParseTomlWithEnvContext { .. }),
            "expected ParseTomlWithEnvContext, got {err:?}",
        );
        assert!(
            msg.contains("ROCKY_TEST_BAD_TIMEOUT"),
            "missing env var in error: {msg}"
        );
        assert!(
            msg.contains("env var substitutions"),
            "missing hint prefix in error: {msg}"
        );

        unsafe { std::env::remove_var("ROCKY_TEST_BAD_TIMEOUT") };
    }

    #[test]
    fn test_schema_pattern_from_config() {
        let config = SchemaPatternConfig {
            prefix: "src__".to_string(),
            separator: "__".to_string(),
            components: vec![
                "tenant".to_string(),
                "regions...".to_string(),
                "source".to_string(),
            ],
        };

        let pattern = config.to_schema_pattern().unwrap();
        assert_eq!(pattern.prefix, "src__");
        assert_eq!(pattern.separator, "__");
        assert_eq!(pattern.components.len(), 3);
        assert!(matches!(
            &pattern.components[1],
            crate::schema::PatternComponent::VariableLength { name } if name == "regions"
        ));
    }

    // --- adapter kind validation ---

    fn parse(toml_str: &str) -> RockyConfig {
        let mut value: toml::Value = toml::from_str(toml_str).unwrap();
        normalize_toml_shorthands(&mut value);
        value.try_into().unwrap()
    }

    fn expect_single_error(cfg: &RockyConfig) -> ConfigError {
        let mut errors = validate_adapter_kinds(cfg);
        assert_eq!(
            errors.len(),
            1,
            "expected exactly one kind error, got {errors:?}"
        );
        errors.remove(0)
    }

    // --- [policy] parsing + validation ---

    #[test]
    fn policy_block_parses_and_validates_clean() {
        let cfg = parse(
            r#"
[policy]
version = 1
default_agent_effect = "require_review"

[[policy.rules]]
principal = "agent"
capability = "apply"
scope = { contracted = true }
effect = "deny"

[[policy.rules]]
principal = "agent"
capability = "schema_change.additive"
scope = { layer = "bronze", exclude_classifications = ["pii"] }
effect = "allow"
"#,
        );
        let policy = cfg.policy.as_ref().expect("[policy] present");
        assert_eq!(policy.version, 1);
        assert_eq!(policy.default_agent_effect, PolicyEffect::RequireReview);
        assert_eq!(policy.rules.len(), 2);
        assert_eq!(policy.rules[0].capability, PolicyCapability::Apply);
        assert_eq!(policy.rules[0].scope.contracted, Some(true));
        assert_eq!(
            policy.rules[1].capability,
            PolicyCapability::SchemaChangeAdditive
        );
        assert!(validate_policy(&cfg).is_empty());
    }

    #[test]
    fn policy_default_agent_effect_defaults_to_require_review() {
        let cfg = parse(
            r#"
[policy]
version = 1
"#,
        );
        let policy = cfg.policy.as_ref().unwrap();
        assert_eq!(policy.default_agent_effect, PolicyEffect::RequireReview);
        assert!(policy.rules.is_empty());
    }

    #[test]
    fn policy_rejects_unsupported_version() {
        let cfg = parse(
            r#"
[policy]
version = 2
"#,
        );
        let errors = validate_policy(&cfg);
        assert!(
            matches!(
                errors.as_slice(),
                [ConfigError::PolicyUnsupportedVersion { version: 2 }]
            ),
            "got {errors:?}"
        );
    }

    #[test]
    fn policy_rejects_any_with_other_scope_keys() {
        let cfg = parse(
            r#"
[policy]
version = 1

[[policy.rules]]
principal = "agent"
capability = "apply"
scope = { any = true, contracted = true }
effect = "deny"
"#,
        );
        let errors = validate_policy(&cfg);
        assert!(
            matches!(
                errors.as_slice(),
                [ConfigError::PolicyScopeAnyConflict { rule_index: 0 }]
            ),
            "got {errors:?}"
        );
    }

    #[test]
    fn policy_rejects_empty_scope() {
        let cfg = parse(
            r#"
[policy]
version = 1

[[policy.rules]]
principal = "agent"
capability = "apply"
scope = {}
effect = "deny"
"#,
        );
        let errors = validate_policy(&cfg);
        assert!(
            matches!(
                errors.as_slice(),
                [ConfigError::PolicyScopeEmpty { rule_index: 0 }]
            ),
            "got {errors:?}"
        );
    }

    /// `run` is a sibling verb (#2610): it parses as `"run"`, and only a rule
    /// naming `run` matches it. An `apply` rule was written for the two-step
    /// path and must not grant a one-step write.
    #[test]
    fn run_capability_matches_only_run_rules() {
        assert_eq!(
            serde_json::to_string(&PolicyCapability::Run).unwrap(),
            "\"run\""
        );
        assert!(PolicyCapability::Run.matches_input(PolicyCapability::Run));
        assert!(!PolicyCapability::Run.is_refinement());
        for other in [
            PolicyCapability::Apply,
            PolicyCapability::Promote,
            PolicyCapability::Propose,
            PolicyCapability::Retry,
        ] {
            assert!(!other.matches_input(PolicyCapability::Run), "{other:?}");
            assert!(!PolicyCapability::Run.matches_input(other), "{other:?}");
        }
    }

    #[test]
    fn policy_rejects_verify_after_on_a_run_rule() {
        let cfg = parse(
            r#"
[policy]
version = 1

[[policy.rules]]
principal = "agent"
capability = "run"
scope = { any = true }
effect = "allow"
verify_after = ["row_count_drift"]
"#,
        );
        let errors = validate_policy(&cfg);
        assert!(
            matches!(
                errors.as_slice(),
                [ConfigError::PolicyRunVerifyAfter { rule_index: 0 }]
            ),
            "got {errors:?}"
        );
    }

    /// A config that still declares `[schema_evolution]` is refused, and
    /// the message says what to delete and what Rocky actually does.
    ///
    /// The section parsed and validated before this change while nothing
    /// read it (#1435). Swapping one silence for another (an anonymous
    /// `unknown field` error) would repeat the defect, so the removal
    /// carries its own remedy.
    #[test]
    fn removed_schema_evolution_section_is_refused_with_the_remedy() {
        let err = toml::from_str::<RockyConfig>(
            r#"
[schema_evolution]
grace_period_days = 30
"#,
        )
        .expect_err("[schema_evolution] must be refused, not ignored");
        let msg = err.to_string();
        assert!(
            msg.contains("`[schema_evolution]` section was removed"),
            "message must name the removed section, got: {msg}"
        );
        assert!(
            msg.contains("Delete the `[schema_evolution]` section"),
            "message must name the remedy, got: {msg}"
        );
        assert!(
            msg.contains("issues/1616"),
            "message must point at the follow-up issue, got: {msg}"
        );
    }

    /// An empty `[schema_evolution]` table is refused too.
    ///
    /// The refusal is on the section, not on any one key, so a config that
    /// declares the header and no keys cannot slip through.
    #[test]
    fn removed_schema_evolution_section_is_refused_even_when_empty() {
        let err = toml::from_str::<RockyConfig>("[schema_evolution]\n")
            .expect_err("an empty [schema_evolution] table must be refused");
        assert!(err.to_string().contains("was removed"), "got: {err}");
    }

    /// A config that never mentions the section still loads.
    ///
    /// `#[serde(default)]` must keep the absent case free of the erroring
    /// `Deserialize` impl.
    #[test]
    fn absent_schema_evolution_section_still_parses() {
        let cfg = toml::from_str::<RockyConfig>(
            r#"
[adapter.wh]
type = "duckdb"
database = ":memory:"
"#,
        )
        .expect("a config without [schema_evolution] must still parse");
        assert!(cfg.schema_evolution.is_none());
    }

    /// A config that still declares `[checks.freshness] overrides` is
    /// refused, and the message says what to delete and where the
    /// unresolved question is tracked (N2 of #1620).
    ///
    /// The key parsed and validated before this change while nothing on the
    /// check path ever read it. Swapping one silence for another (an
    /// anonymous `unknown field` error) would repeat the defect, so the
    /// removal carries its own remedy.
    #[test]
    fn removed_freshness_overrides_key_is_refused_with_the_remedy() {
        let err = toml::from_str::<RockyConfig>(
            r#"
[adapter.wh]
type = "duckdb"
database = ":memory:"

[pipeline.silver]
type = "transformation"
models = "models/**"

[pipeline.silver.target]
adapter = "wh"

[pipeline.silver.checks]
enabled = true

[pipeline.silver.checks.freshness]
threshold_seconds = 3600

[pipeline.silver.checks.freshness.overrides]
"raw__us_west__shopify" = 7200
"#,
        )
        .expect_err("[checks.freshness] overrides must be refused, not ignored");
        let msg = err.to_string();
        assert!(
            msg.contains("`overrides` key under `[checks.freshness]` was removed"),
            "message must name the removed key, got: {msg}"
        );
        assert!(
            msg.contains("Delete `overrides`"),
            "message must name the remedy, got: {msg}"
        );
        assert!(
            msg.contains("issues/1620"),
            "message must point at the tracking issue, got: {msg}"
        );
    }

    /// The remedy text survives the loader every executing path actually
    /// calls — `load_rocky_config`, not `toml::from_str` directly. That
    /// loader wraps a parse failure in `ConfigError::ParseToml`, whose
    /// `Display` renders the inner `toml::de::Error`; this pins that the
    /// wrap does not truncate or reformat away the remedy.
    #[test]
    fn removed_freshness_overrides_key_is_refused_with_the_remedy_through_the_real_loader() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("rocky.toml");
        std::fs::write(
            &path,
            r#"
[adapter.wh]
type = "duckdb"
database = ":memory:"

[pipeline.silver]
type = "transformation"
models = "models/**"

[pipeline.silver.target]
adapter = "wh"

[pipeline.silver.checks]
enabled = true

[pipeline.silver.checks.freshness]
threshold_seconds = 3600

[pipeline.silver.checks.freshness.overrides]
"raw__us_west__shopify" = 7200
"#,
        )
        .unwrap();

        let err = load_rocky_config(&path)
            .expect_err("[checks.freshness] overrides must be refused, not ignored");
        let msg = err.to_string();
        assert!(
            msg.contains("`overrides` key under `[checks.freshness]` was removed"),
            "message must name the removed key, got: {msg}"
        );
        assert!(
            msg.contains("Delete `overrides`"),
            "message must name the remedy, got: {msg}"
        );
        assert!(
            msg.contains("issues/1620"),
            "message must point at the tracking issue, got: {msg}"
        );
    }

    /// An empty `overrides` table is refused too — the refusal is on the
    /// key, not on any entry inside it.
    #[test]
    fn removed_freshness_overrides_key_is_refused_even_when_empty() {
        let err = toml::from_str::<RockyConfig>(
            r#"
[adapter.wh]
type = "duckdb"
database = ":memory:"

[pipeline.silver]
type = "transformation"
models = "models/**"

[pipeline.silver.target]
adapter = "wh"

[pipeline.silver.checks]
enabled = true

[pipeline.silver.checks.freshness]
threshold_seconds = 3600

[pipeline.silver.checks.freshness.overrides]
"#,
        )
        .expect_err("an empty overrides table must be refused");
        assert!(err.to_string().contains("was removed"), "got: {err}");
    }

    /// A config that declares `[checks.freshness]` with only
    /// `threshold_seconds` (no `overrides`) still loads.
    #[test]
    fn freshness_without_overrides_still_parses() {
        let cfg = toml::from_str::<RockyConfig>(
            r#"
[adapter.wh]
type = "duckdb"
database = ":memory:"

[pipeline.silver]
type = "transformation"
models = "models/**"

[pipeline.silver.target]
adapter = "wh"

[pipeline.silver.checks]
enabled = true

[pipeline.silver.checks.freshness]
threshold_seconds = 3600
"#,
        )
        .expect("a config without overrides must still parse");
        let freshness = cfg.pipelines["silver"]
            .as_transformation()
            .expect("transformation pipeline")
            .checks
            .freshness
            .as_ref()
            .expect("freshness block");
        assert_eq!(freshness.threshold_seconds, Some(3600));
    }

    #[test]
    fn policy_rejects_unknown_capability_at_parse_time() {
        let err = toml::from_str::<RockyConfig>(
            r#"
[policy]
version = 1

[[policy.rules]]
principal = "agent"
capability = "delete_everything"
scope = { any = true }
effect = "deny"
"#,
        );
        assert!(err.is_err(), "unknown capability must fail to deserialize");
    }

    #[test]
    fn policy_conditions_are_parsed_and_ignored() {
        // v1 rule `conditions` load without error in v0 (opaque, ignored).
        let cfg = parse(
            r#"
[policy]
version = 1

[[policy.rules]]
principal = "agent"
capability = "apply"
scope = { any = true }
effect = "require_review"
conditions = { time_window = "business_hours" }
"#,
        );
        assert!(validate_policy(&cfg).is_empty());
        assert!(cfg.policy.unwrap().rules[0].conditions.is_some());
    }

    #[test]
    fn policy_rule_parses_verify_after() {
        // `verify_after` is a first-class rule field (not opaque `conditions`),
        // so it parses under `deny_unknown_fields` and round-trips typed.
        let cfg = parse(
            r#"
[policy]
version = 1

[[policy.rules]]
principal = "agent"
capability = "schema_change.additive"
scope = { layer = "bronze" }
effect = "allow"
verify_after = ["row_count_drift", "not_null_keys"]
"#,
        );
        assert!(validate_policy(&cfg).is_empty());
        let rule = &cfg.policy.unwrap().rules[0];
        assert_eq!(rule.verify_after, vec!["row_count_drift", "not_null_keys"]);
    }

    #[test]
    fn policy_rule_without_verify_after_defaults_empty() {
        let cfg = parse(
            r#"
[policy]
version = 1

[[policy.rules]]
principal = "agent"
capability = "apply"
scope = { any = true }
effect = "allow"
"#,
        );
        assert!(cfg.policy.unwrap().rules[0].verify_after.is_empty());
    }

    #[test]
    fn policy_rule_parses_autonomy_budget() {
        // `autonomy_budget` is a first-class typed field: it parses under
        // `deny_unknown_fields` and validates clean.
        let cfg = parse(
            r#"
[policy]
version = 1

[[policy.rules]]
principal = "agent"
capability = "schema_change.additive"
scope = { layer = "bronze" }
effect = "allow"
verify_after = ["row_count_drift"]
autonomy_budget = { failures = 3, window = "7d" }
"#,
        );
        assert!(validate_policy(&cfg).is_empty());
        let budget = cfg.policy.unwrap().rules[0]
            .autonomy_budget
            .clone()
            .unwrap();
        assert_eq!(budget.failures, 3);
        assert_eq!(budget.window, "7d");
    }

    #[test]
    fn policy_rule_without_autonomy_budget_defaults_none() {
        let cfg = parse(
            r#"
[policy]
version = 1

[[policy.rules]]
principal = "agent"
capability = "apply"
scope = { any = true }
effect = "allow"
"#,
        );
        assert!(cfg.policy.unwrap().rules[0].autonomy_budget.is_none());
    }

    #[test]
    fn policy_budget_zero_failures_rejected() {
        let cfg = parse(
            r#"
[policy]
version = 1

[[policy.rules]]
principal = "agent"
capability = "apply"
scope = { any = true }
effect = "allow"
autonomy_budget = { failures = 0, window = "7d" }
"#,
        );
        let errors = validate_policy(&cfg);
        assert!(
            matches!(
                errors.as_slice(),
                [ConfigError::PolicyBudgetZeroFailures { rule_index: 0 }]
            ),
            "got {errors:?}"
        );
    }

    /// The engine emits `quarantine:compile` and `quarantine:execute` checks
    /// of its own. A user assertion may not take either name, in ANY spelling
    /// that sanitizes to the same thing.
    ///
    /// Dagster maps every non-alphanumeric character to `_` and then keys by
    /// `(asset_key, sanitized_name)` with no dedup, so `quarantine:compile`
    /// and `quarantine_compile` are one check and one result is lost.
    /// Comparing the raw strings would catch only the first spelling.
    #[test]
    fn a_reserved_assertion_name_is_refused_in_every_spelling() {
        for spelling in [
            "quarantine:compile",
            "quarantine_compile",
            "quarantine.compile",
            "quarantine:execute",
            "quarantine_execute",
            "quarantine.execute",
        ] {
            let cfg = parse(&format!(
                r#"
[adapter]
type = "duckdb"
path = "x.duckdb"

[pipeline.dq]
type = "quality"

[pipeline.dq.target]
adapter = "default"

[[pipeline.dq.checks.assertions]]
table = "orders"
name = "{spelling}"
type = "not_null"
column = "id"
"#
            ));
            let errors = validate_checks(&cfg);
            assert!(
                errors.iter().any(|e| matches!(
                    e,
                    ConfigError::ReservedAssertionName { name, .. } if name == spelling
                )),
                "{spelling} must be refused: {errors:?}"
            );
        }
    }

    /// A name Dagster ALWAYS declares is refused.
    ///
    /// The first version reserved `quarantine:compile` alone, which was too
    /// narrow. The second reserved all nine names Dagster can declare, which
    /// was too broad — five of them are conditional, and refusing one in a
    /// project that does not use that feature is a false refusal.
    #[test]
    fn a_name_dagster_always_declares_is_refused() {
        for spelling in ["row_count", "column-match", "row_count_anomaly"] {
            let errors = validate_checks(&parse(&named_assertion(spelling, "")));
            assert!(
                errors.iter().any(|e| matches!(
                    e,
                    ConfigError::ReservedAssertionName { name, .. } if name == spelling
                )),
                "{spelling} is declared on every asset and must be refused: {errors:?}"
            );
        }
    }

    /// A CONDITIONAL Dagster name is free until the pipeline turns the
    /// feature on.
    ///
    /// `freshness` is declared only when the pipeline has `[checks.freshness]`
    /// (`component.py`'s `declare_freshness` guard). `compliance_exception`
    /// and the three `contract_*` names depend on state the engine cannot
    /// see, so they are not reserved here at all — see #1941.
    ///
    /// This is the test that would have caught the over-broad version: it
    /// asserts a name is ACCEPTED, which no amount of extra strictness can
    /// satisfy.
    #[test]
    fn a_conditional_dagster_name_is_free_until_the_feature_is_on() {
        let reserved = |errors: &[ConfigError]| {
            errors
                .iter()
                .any(|e| matches!(e, ConfigError::ReservedAssertionName { .. }))
        };

        // Nothing declares freshness, so the name is the user's to take.
        let errors = validate_checks(&parse(&named_assertion("freshness", "")));
        assert!(
            !reserved(&errors),
            "freshness is free when the pipeline declares no freshness config: {errors:?}"
        );

        // Declared, so dagster will emit that spec and the name now collides.
        let errors = validate_checks(&parse(&named_assertion("freshness", FRESHNESS_TOML)));
        assert!(
            errors.iter().any(|e| matches!(
                e,
                ConfigError::ReservedAssertionName { name, .. } if name == "freshness"
            )),
            "freshness collides once the pipeline declares it: {errors:?}"
        );

        // These four depend on state the engine cannot see, so it reserves
        // none of them. Detecting those collisions is #1941.
        for spelling in [
            "compliance_exception",
            "contract_required_columns",
            "contract_protected_columns",
            "contract_column_constraints",
        ] {
            let errors = validate_checks(&parse(&named_assertion(spelling, "")));
            assert!(
                !reserved(&errors),
                "{spelling} is conditional in dagster and must not be refused here: {errors:?}"
            );
        }
    }

    const FRESHNESS_TOML: &str = r#"
[pipeline.dq.checks.freshness]
threshold_seconds = 86400
"#;

    /// A quality pipeline with one named assertion, plus any extra TOML.
    fn named_assertion(name: &str, extra: &str) -> String {
        format!(
            r#"
[adapter]
type = "duckdb"
path = "x.duckdb"

[pipeline.dq]
type = "quality"

[pipeline.dq.target]
adapter = "default"

[[pipeline.dq.checks.assertions]]
table = "orders"
name = "{name}"
type = "not_null"
column = "id"
{extra}
"#
        )
    }

    /// A CUSTOM check carries a user name too, and the first version of the
    /// guard walked assertions alone — leaving the collision it exists to
    /// stop reachable through the other door.
    ///
    /// Worse than a duplicate: dagster's component path silently SKIPS the
    /// later duplicate and reports a generic gate failure, so the quarantine
    /// result disappears behind a passing custom check.
    #[test]
    fn a_reserved_name_on_a_custom_check_is_refused_too() {
        let cfg = parse(
            r#"
[adapter]
type = "duckdb"
path = "x.duckdb"

[pipeline.dq]
type = "quality"

[pipeline.dq.target]
adapter = "default"

[[pipeline.dq.checks.custom]]
name = "quarantine_compile"
sql = "SELECT 0"
threshold = 0
"#,
        );
        let errors = validate_checks(&cfg);
        assert!(
            errors.iter().any(
                |e| matches!(e, ConfigError::ReservedAssertionName { name, .. }
                    if name == "quarantine_compile")
            ),
            "a custom check may not take the reserved name: {errors:?}"
        );
    }

    /// The control: an ordinary assertion name is untouched, and an assertion
    /// with NO explicit name is untouched. Without this, the refusal above
    /// would also pass on a change that rejected every assertion.
    #[test]
    fn an_ordinary_assertion_name_is_not_reserved() {
        let cfg = parse(
            r#"
[adapter]
type = "duckdb"
path = "x.duckdb"

[pipeline.dq]
type = "quality"

[pipeline.dq.target]
adapter = "default"

[[pipeline.dq.checks.assertions]]
table = "orders"
name = "orders_id_present"
type = "not_null"
column = "id"

[[pipeline.dq.checks.assertions]]
table = "orders"
type = "not_null"
column = "name"
"#,
        );
        let errors = validate_checks(&cfg);
        assert!(
            !errors
                .iter()
                .any(|e| matches!(e, ConfigError::ReservedAssertionName { .. })),
            "an ordinary name must pass: {errors:?}"
        );
    }

    // -------------------------------------------------------------------
    // #1941: the shared derivation + collision detection.
    // -------------------------------------------------------------------

    /// A minimal `ChecksConfig` exercising all four name producers: a custom
    /// check, `null_rate` on one column, one NAMED assertion, and one
    /// UNNAMED assertion (gap 1 from the issue's enumeration — the old
    /// `validate_checks` candidate list dropped these with `filter_map`).
    fn all_producers_checks_cfg() -> ChecksConfig {
        toml::from_str(
            r#"
null_rate = { columns = ["amount"], threshold = 0.1 }
cross_source_overlap = { keys = ["id"] }

[[custom]]
name = "has_rows"
sql = "SELECT COUNT(*) FROM {table}"
threshold = 1

[[assertions]]
table = "orders"
name = "id_not_null"
type = "not_null"
column = "id"

[[assertions]]
table = "orders"
type = "not_null"
column = "email"
"#,
        )
        .unwrap()
    }

    /// The derivation covers all four producers for one table, including
    /// the UNNAMED assertion's synthesized name.
    ///
    /// Mutation that must turn this red: drop the `null_rate` arm (or any
    /// other producer arm) from `resolved_check_names_for_table`.
    #[test]
    fn resolved_check_names_for_table_covers_all_four_producers() {
        let cfg = all_producers_checks_cfg();
        let names = resolved_check_names_for_table(
            &cfg,
            ReplicationPipelineConfig::EXECUTED_CHECK_KINDS,
            "orders",
            &[],
        );
        let by_name: std::collections::HashMap<&str, &ResolvedCheckName> =
            names.iter().map(|n| (n.name.as_str(), n)).collect();

        assert_eq!(
            by_name["has_rows"].kind,
            CheckNameKind::Custom,
            "custom checks must be included: {names:?}"
        );
        assert_eq!(
            by_name["null_rate:amount"].kind,
            CheckNameKind::NullRate,
            "null_rate columns must be included: {names:?}"
        );
        assert_eq!(
            by_name["id_not_null"].kind,
            CheckNameKind::Assertion,
            "a NAMED assertion must be included: {names:?}"
        );
        // The unnamed assertion's synthesized name is "{kind}:{column}".
        assert_eq!(
            by_name.get("not_null:email").map(|n| n.kind),
            Some(CheckNameKind::Assertion),
            "an UNNAMED assertion's synthesized name must be included too: {names:?}"
        );
    }

    /// A table with no discovered siblings gets no `cross_source_overlap`
    /// name; a table discovered twice under the SAME source type does.
    ///
    /// Mutation that must turn this red: change the `n >= 2` threshold to
    /// `n >= 1`, or drop the cross-source-overlap arm entirely.
    #[test]
    fn cross_source_overlap_name_only_appears_with_two_siblings() {
        let cfg = all_producers_checks_cfg();
        let kinds = ReplicationPipelineConfig::EXECUTED_CHECK_KINDS;

        let alone = resolved_check_names_for_table(&cfg, kinds, "orders", &[]);
        assert!(
            !alone
                .iter()
                .any(|n| n.kind == CheckNameKind::CrossSourceOverlap),
            "no cross_source_overlap name with zero siblings: {alone:?}"
        );

        let with_sibling = resolved_check_names_for_table(
            &cfg,
            kinds,
            "orders",
            &["duckdb".to_string(), "duckdb".to_string()],
        );
        let overlap = with_sibling
            .iter()
            .find(|n| n.kind == CheckNameKind::CrossSourceOverlap)
            .expect("two same-source-type siblings must produce a cross_source_overlap name");
        assert_eq!(overlap.name, "cross_source_overlap:duckdb.orders");
        assert!(overlap.candidate, "overlap names must be marked candidate");
    }

    /// A pipeline type that does not execute a kind (e.g. quality never runs
    /// `null_rate` or `cross_source_overlap`) must not resolve names for it.
    #[test]
    fn ungated_kinds_are_not_resolved() {
        let cfg = all_producers_checks_cfg();
        let quality_kinds: &[crate::checks::CheckKind] = &[
            crate::checks::CheckKind::RowCount,
            crate::checks::CheckKind::Custom,
            crate::checks::CheckKind::Assertions,
        ];
        let names = resolved_check_names_for_table(&cfg, quality_kinds, "orders", &[]);
        assert!(
            !names.iter().any(|n| n.kind == CheckNameKind::NullRate),
            "a kind the pipeline type does not execute must not be resolved: {names:?}"
        );
    }

    /// Every ordered pair of producers collides once sanitized alike:
    /// custom×null_rate, custom×assertion, null_rate×assertion, and
    /// assertion×assertion (two assertions on the same table).
    ///
    /// Mutation that must turn this red: change
    /// `resolved_check_name_collisions` to `retain`/dedup instead of
    /// reporting pairs.
    #[test]
    fn every_producer_pair_collides_when_sanitized_alike() {
        let kinds = ReplicationPipelineConfig::EXECUTED_CHECK_KINDS;

        // custom x null_rate: "null rate amount" -> "null_rate_amount",
        // same as null_rate_check_name("amount") -> "null_rate:amount" ->
        // "null_rate_amount". This is the issue's own worked example.
        let cfg: ChecksConfig = toml::from_str(
            r#"
null_rate = { columns = ["amount"], threshold = 0.1 }
[[custom]]
name = "null rate amount"
sql = "SELECT 0"
threshold = 0
"#,
        )
        .unwrap();
        let names = resolved_check_names_for_table(&cfg, kinds, "orders", &[]);
        let collisions = resolved_check_name_collisions(&names);
        assert_eq!(
            collisions.len(),
            1,
            "custom x null_rate must collide: {collisions:?}"
        );
        assert_eq!(collisions[0].2, "null_rate_amount");

        // custom x assertion, same table.
        let cfg: ChecksConfig = toml::from_str(
            r#"
[[custom]]
name = "orders check"
sql = "SELECT 0"
threshold = 0
[[assertions]]
table = "orders"
name = "orders_check"
type = "not_null"
column = "id"
"#,
        )
        .unwrap();
        let names = resolved_check_names_for_table(&cfg, kinds, "orders", &[]);
        let collisions = resolved_check_name_collisions(&names);
        assert_eq!(
            collisions.len(),
            1,
            "custom x assertion must collide: {collisions:?}"
        );
        assert_eq!(collisions[0].2, "orders_check");

        // null_rate x assertion, same table.
        let cfg: ChecksConfig = toml::from_str(
            r#"
null_rate = { columns = ["id"], threshold = 0.1 }
[[assertions]]
table = "orders"
name = "null.rate.id"
type = "not_null"
column = "email"
"#,
        )
        .unwrap();
        let names = resolved_check_names_for_table(&cfg, kinds, "orders", &[]);
        let collisions = resolved_check_name_collisions(&names);
        assert_eq!(
            collisions.len(),
            1,
            "null_rate x assertion must collide: {collisions:?}"
        );
        assert_eq!(collisions[0].2, "null_rate_id");

        // assertion x assertion, same table, both named the same.
        let cfg: ChecksConfig = toml::from_str(
            r#"
[[assertions]]
table = "orders"
name = "dup"
type = "not_null"
column = "id"
[[assertions]]
table = "orders"
name = "dup"
type = "not_null"
column = "email"
"#,
        )
        .unwrap();
        let names = resolved_check_names_for_table(&cfg, kinds, "orders", &[]);
        let collisions = resolved_check_name_collisions(&names);
        assert_eq!(
            collisions.len(),
            1,
            "assertion x assertion must collide: {collisions:?}"
        );
        assert_eq!(collisions[0].2, "dup");
    }

    /// A collision between two TABLE-INDEPENDENT producers (custom and
    /// `null_rate`) is refused at `validate_checks` time, naming both
    /// sources and the shared sanitized name — before discovery has run.
    ///
    /// Mutation that must turn this red: drop the `table_independent`
    /// collision loop from `validate_checks`.
    #[test]
    fn validate_checks_refuses_a_table_independent_collision() {
        let cfg = parse(
            r#"
[adapter]
type = "duckdb"
path = "x.duckdb"

[pipeline.repl]
strategy = "full_refresh"

[pipeline.repl.source.schema_pattern]
prefix = "src__"
separator = "__"
components = ["source"]

[pipeline.repl.target]
catalog_template = "wh"
schema_template = "raw__{source}"

[pipeline.repl.checks.null_rate]
columns = ["amount"]
threshold = 0.1

[[pipeline.repl.checks.custom]]
name = "null rate amount"
sql = "SELECT 0"
threshold = 0
"#,
        );
        let errors = validate_checks(&cfg);
        let found = errors.iter().find(|e| {
            matches!(
                e,
                ConfigError::DuplicateCheckName { sanitized, .. } if sanitized == "null_rate_amount"
            )
        });
        assert!(
            found.is_some(),
            "a table-independent collision must be refused: {errors:?}"
        );
        if let Some(ConfigError::DuplicateCheckName {
            pipeline,
            source_a,
            source_b,
            ..
        }) = found
        {
            assert_eq!(pipeline, "repl", "must name the offending pipeline");
            let sources = [source_a.expose(), source_b.expose()];
            assert!(
                sources.iter().any(|s| s.contains("null rate amount")),
                "must name the custom-check source: {sources:?}"
            );
            assert!(
                sources.iter().any(|s| s.contains("null_rate:amount")),
                "must name the null_rate source: {sources:?}"
            );
        }
    }

    /// Two UNNAMED `expression` assertions on the same table both
    /// synthesize the SAME name (`resolved_name()` -> `"expression:-"` for
    /// both, since neither has a `column`), so the collision message must
    /// not print the identical string twice — the reader would have no way
    /// to tell WHICH two assertions collide. `describe_resolved_check_name`
    /// appends each side's 1-based per-table assertion index to disambiguate
    /// (#1941 review finding).
    ///
    /// Mutation that must turn this red: drop the `detail` field, or stop
    /// populating it in `resolved_check_names_for_table`'s assertion loop,
    /// or stop appending it in `describe_resolved_check_name`.
    #[test]
    fn validate_checks_disambiguates_two_unnamed_assertions_colliding() {
        let cfg = parse(
            r#"
[adapter]
type = "duckdb"
path = "x.duckdb"

[pipeline.repl]
strategy = "full_refresh"

[pipeline.repl.source.schema_pattern]
prefix = "src__"
separator = "__"
components = ["source"]

[pipeline.repl.target]
catalog_template = "wh"
schema_template = "raw__{source}"

[[pipeline.repl.checks.assertions]]
table = "orders"
type = "expression"
expression = "amount > 0"

[[pipeline.repl.checks.assertions]]
table = "orders"
type = "expression"
expression = "quantity > 0"
"#,
        );
        let errors = validate_checks(&cfg);
        let found = errors.iter().find(|e| {
            matches!(
                e,
                ConfigError::DuplicateCheckName { sanitized, .. } if sanitized == "expression__"
            )
        });
        assert!(
            found.is_some(),
            "two unnamed assertions colliding must be refused: {errors:?}"
        );
        if let Some(ConfigError::DuplicateCheckName {
            source_a, source_b, ..
        }) = found
        {
            assert_ne!(
                source_a, source_b,
                "the two sides must be distinguishable, not the identical string twice"
            );
            assert!(
                source_a.expose().contains('1') || source_b.expose().contains('1'),
                "one side must be identified as assertion #1: {source_a} / {source_b}"
            );
            assert!(
                source_a.expose().contains('2') || source_b.expose().contains('2'),
                "one side must be identified as assertion #2: {source_a} / {source_b}"
            );
        }
    }

    #[test]
    fn policy_budget_invalid_window_rejected() {
        let cfg = parse(
            r#"
[policy]
version = 1

[[policy.rules]]
principal = "agent"
capability = "apply"
scope = { any = true }
effect = "allow"
autonomy_budget = { failures = 2, window = "banana" }
"#,
        );
        let errors = validate_policy(&cfg);
        assert!(
            matches!(
                errors.as_slice(),
                [ConfigError::PolicyBudgetInvalidWindow { rule_index: 0, window }] if window == "banana"
            ),
            "got {errors:?}"
        );
    }

    // --- #1919 / #1878: a resolved `${VAR}` prints only as `${NAME}` ---

    /// The load-bearing policy fields keep the resolved value for the code
    /// that matches on it, and print only the placeholder: in the validation
    /// error, in `{:?}`, and in serialized JSON. Before #1919 every one of
    /// these printed the value.
    #[test]
    fn a_resolved_policy_value_prints_only_as_its_placeholder() {
        const SECRET: &str = "ROCKY-1919-POLICY-SECRET-7f3a91";
        // SAFETY: test-only; the variable name is unique to this test.
        unsafe { std::env::set_var("ROCKY_T1919_POLICY", SECRET) };
        let text = substitute_env_vars(
            r#"
[policy]
version = 1

[[policy.rules]]
principal = "agent"
capability = "apply"
scope = { models = ["${ROCKY_T1919_POLICY}_*"], layer = "${ROCKY_T1919_POLICY}" }
effect = "allow"
verify_after = ["${ROCKY_T1919_POLICY}"]
autonomy_budget = { failures = 2, window = "${ROCKY_T1919_POLICY}" }
"#,
        )
        .unwrap();
        // SAFETY: as above.
        unsafe { std::env::remove_var("ROCKY_T1919_POLICY") };
        let cfg = parse(&text);
        let rule = &cfg.policy.as_ref().expect("policy").rules[0];

        assert_eq!(rule.scope.models[0].expose(), format!("{SECRET}_*"));
        assert_eq!(rule.verify_after[0], SECRET);

        let errors = validate_policy(&cfg);
        assert!(
            matches!(
                errors.as_slice(),
                [ConfigError::PolicyBudgetInvalidWindow { window, .. }] if *window == SECRET
            ),
            "the window must still be checked against its real value: {errors:?}"
        );
        let display = errors[0].to_string();
        let debug = format!("{errors:?}");
        let json = serde_json::to_string(&cfg.policy).expect("serialize");
        for printed in [&display, &debug, &json] {
            assert!(!printed.contains(SECRET), "leaked: {printed}");
            assert!(printed.contains("${ROCKY_T1919_POLICY}"), "{printed}");
        }
        assert!(json.contains("${ROCKY_T1919_POLICY}_*"), "{json}");
    }

    /// The DuckDB, Databricks and Snowflake connection fields hold a resolved
    /// `${VAR}` value for the adapter and print it only as `${NAME}`: in
    /// `{:?}` of the whole config, in serialized JSON, and in `Display`.
    /// Before this change each field was a `String` and printed the value.
    #[test]
    fn resolved_adapter_connection_fields_print_only_as_their_placeholders() {
        // One distinct value per field, so a leak names the field.
        const VARS: [(&str, &str); 10] = [
            (
                "ROCKY_T1919_DUCK_PATH",
                "/tmp/ROCKY-1919-DUCK-PATH-c2e8.duckdb",
            ),
            ("ROCKY_T1919_DBX_HOST", "ROCKY-1919-DBX-HOST-9a41.example"),
            (
                "ROCKY_T1919_DBX_HTTP",
                "/sql/1.0/warehouses/ROCKY-1919-HTTP-51b0",
            ),
            ("ROCKY_T1919_DBX_CLIENT", "ROCKY-1919-DBX-CLIENT-07dd"),
            ("ROCKY_T1919_SF_ACCOUNT", "ROCKY-1919-SF-ACCOUNT-3c6f"),
            ("ROCKY_T1919_SF_WH", "ROCKY-1919-SF-WAREHOUSE-e4a2"),
            ("ROCKY_T1919_SF_USER", "ROCKY-1919-SF-USER-8b13"),
            ("ROCKY_T1919_SF_KEY", "/keys/ROCKY-1919-SF-KEYPATH-6f90.pem"),
            ("ROCKY_T1919_SF_ROLE", "ROCKY-1919-SF-ROLE-a7c5"),
            ("ROCKY_T1919_SF_DB", "ROCKY-1919-SF-DATABASE-2d38"),
        ];
        for (name, value) in VARS {
            // SAFETY: test-only; every variable name is unique to this test.
            unsafe { std::env::set_var(name, value) };
        }
        let (_d, path) = write_cfg(
            r#"
[adapter.duck]
type = "duckdb"
path = "${ROCKY_T1919_DUCK_PATH}"

[adapter.dbx]
type = "databricks"
host = "${ROCKY_T1919_DBX_HOST}"
http_path = "${ROCKY_T1919_DBX_HTTP}"
client_id = "${ROCKY_T1919_DBX_CLIENT}"

[adapter.sf]
type = "snowflake"
account = "${ROCKY_T1919_SF_ACCOUNT}"
warehouse = "${ROCKY_T1919_SF_WH}"
username = "${ROCKY_T1919_SF_USER}"
private_key_path = "${ROCKY_T1919_SF_KEY}"
role = "${ROCKY_T1919_SF_ROLE}"
database = "${ROCKY_T1919_SF_DB}"
"#,
        );
        let loaded = load_rocky_config(&path);
        for (name, _) in VARS {
            // SAFETY: as above.
            unsafe { std::env::remove_var(name) };
        }
        let cfg = loaded.expect("the config loads");
        let duck = &cfg.adapters["duck"];
        let dbx = &cfg.adapters["dbx"];
        let sf = &cfg.adapters["sf"];

        // The adapter connect path still reads every plaintext value.
        let exposed = [
            duck.path.expose_opt(),
            dbx.host.expose_opt(),
            dbx.http_path.expose_opt(),
            dbx.client_id.expose_opt(),
            sf.account.expose_opt(),
            sf.warehouse.expose_opt(),
            sf.username.expose_opt(),
            sf.private_key_path.expose_opt(),
            sf.role.expose_opt(),
            sf.database.expose_opt(),
        ];
        for ((_, value), got) in VARS.iter().zip(exposed) {
            assert_eq!(got, Some(*value));
        }

        let debug = format!("{cfg:?}");
        let adapter_debug = format!("{dbx:?} {sf:?} {duck:?}");
        let json = serde_json::to_string(&cfg).expect("serialize");
        let display = format!(
            "{} {} {}",
            dbx.host.as_ref().unwrap(),
            sf.account.as_ref().unwrap(),
            duck.path.as_ref().unwrap()
        );
        for printed in [&debug, &adapter_debug, &json] {
            for (name, value) in VARS {
                assert!(!printed.contains(value), "{name}'s value leaked: {printed}");
                assert!(
                    printed.contains(&format!("${{{name}}}")),
                    "{name}: {printed}"
                );
            }
        }
        assert_eq!(
            display,
            "${ROCKY_T1919_DBX_HOST} ${ROCKY_T1919_SF_ACCOUNT} ${ROCKY_T1919_DUCK_PATH}"
        );
    }

    /// The BigQuery `project_id` and `location` and the Fivetran
    /// `destination_id` hold a resolved `${VAR}` value for the adapter and
    /// print only as `${NAME}`. The endpoint identity keeps the resolved text
    /// for resume comparison but prints `${NAME}` in `Display` and `Debug`.
    #[test]
    fn resolved_bigquery_and_fivetran_fields_print_only_as_their_placeholders() {
        const VARS: [(&str, &str); 4] = [
            ("ROCKY_T1919_BQ_PROJECT", "rocky-1919-bq-project-5d21"),
            ("ROCKY_T1919_BQ_LOC", "ROCKY-1919-BQ-LOC-eu9x"),
            ("ROCKY_T1919_FT_DEST", "rocky_1919_ft_dest_7e03"),
            (
                "ROCKY_T1919_DUCK_HOST_PATH",
                "/data/ROCKY-1919-EP-PATH-b8.db",
            ),
        ];
        for (name, value) in VARS {
            // SAFETY: test-only; every variable name is unique to this test.
            unsafe { std::env::set_var(name, value) };
        }
        let (_d, path) = write_cfg(
            r#"
[adapter.bq]
type = "bigquery"
project_id = "${ROCKY_T1919_BQ_PROJECT}"
location = "${ROCKY_T1919_BQ_LOC}"

[adapter.ft]
type = "fivetran"
kind = "discovery"
destination_id = "${ROCKY_T1919_FT_DEST}"
api_key = "k"
api_secret = "s"

[adapter.duck]
type = "duckdb"
path = "${ROCKY_T1919_DUCK_HOST_PATH}"
"#,
        );
        let loaded = load_rocky_config(&path);
        for (name, _) in VARS {
            // SAFETY: as above.
            unsafe { std::env::remove_var(name) };
        }
        let cfg = loaded.expect("the config loads");
        let bq = &cfg.adapters["bq"];
        let ft = &cfg.adapters["ft"];
        let duck = &cfg.adapters["duck"];

        // The adapter still reads plaintext.
        assert_eq!(bq.project_id.expose_opt(), Some(VARS[0].1));
        assert_eq!(bq.location.expose_opt(), Some(VARS[1].1));
        assert_eq!(ft.destination_id.expose_opt(), Some(VARS[2].1));

        let ep_bq = bq.endpoint_identity();
        let ep_ft = ft.endpoint_identity();
        let ep_duck = duck.endpoint_identity();
        // The stored locators stay resolved: a resume compares them.
        assert_eq!(ep_bq.locators["project_id"], VARS[0].1);
        assert_eq!(ep_ft.locators["destination_id"], VARS[2].1);

        let json = serde_json::to_string(&cfg).expect("serialize");
        let debug = format!("{cfg:?} {bq:?} {ft:?}");
        let ep_text = format!("{ep_bq} {ep_ft} {ep_duck} {ep_bq:?} {ep_ft:?} {ep_duck:?}");
        for printed in [&json, &debug] {
            for (name, value) in &VARS[..3] {
                assert!(!printed.contains(value), "{name}'s value leaked: {printed}");
                assert!(
                    printed.contains(&format!("${{{name}}}")),
                    "{name}: {printed}"
                );
            }
        }
        for (name, value) in VARS {
            if name == "ROCKY_T1919_BQ_LOC" {
                continue; // location is not part of the endpoint identity
            }
            assert!(!ep_text.contains(value), "{name}'s value leaked: {ep_text}");
            assert!(
                ep_text.contains(&format!("${{{name}}}")),
                "{name}: {ep_text}"
            );
        }
    }

    /// A value the TOML parser unescapes is stored in its unescaped form,
    /// which is not the registered bytes. It must still print as `${NAME}`.
    #[test]
    fn a_value_changed_by_toml_escape_processing_still_prints_as_its_placeholder() {
        // `A` and `\t` are TOML escapes: the parsed field holds `A` and
        // a tab, not the six and two bytes the environment held.
        const RAW: &str = r"ROCKY-1919-ESCA-tab\t-end";
        const PARSED: &str = "ROCKY-1919-ESCA-tab\t-end";
        // SAFETY: test-only; the variable name is unique to this test.
        unsafe { std::env::set_var("ROCKY_T1919_ESCAPE", RAW) };
        let text = substitute_env_vars(
            r#"
[policy]
version = 1

[[policy.rules]]
principal = "agent"
capability = "apply"
scope = { any = true }
effect = "allow"
verify_after = ["${ROCKY_T1919_ESCAPE}"]
"#,
        )
        .unwrap();
        // SAFETY: as above.
        unsafe { std::env::remove_var("ROCKY_T1919_ESCAPE") };
        let cfg = parse(&text);
        let check = &cfg.policy.as_ref().expect("policy").rules[0].verify_after[0];
        assert_eq!(
            check.expose(),
            PARSED,
            "PRECONDITION: the parser unescaped it"
        );
        let json = serde_json::to_string(&cfg.policy).expect("serialize");
        for printed in [check.to_string(), format!("{check:?}"), json] {
            assert!(!printed.contains("ROCKY-1919-ESCA"), "leaked: {printed}");
            assert!(printed.contains("${ROCKY_T1919_ESCAPE}"), "{printed}");
        }
    }

    /// One of the two `ConfigError` sites #1934 added after the original
    /// survey. A separator that holds a resolved value is refused, and the
    /// refusal names the variable, not the value.
    #[test]
    fn an_unsafe_resolved_separator_is_refused_without_printing_it() {
        const SECRET: &str = "ROCKY-1919-SEP';DROP-4c2e";
        crate::secret_registry::register_substitution("ROCKY_T1919_SEP", SECRET);
        let err = ConfigError::UnsafeSeparator {
            pipeline: "p".into(),
            field: "target.separator".into(),
            separator: SECRET.into(),
        };
        let printed = format!("{err} {err:?}");
        assert!(!printed.contains(SECRET), "leaked: {printed}");
        assert!(printed.contains("${ROCKY_T1919_SEP}"), "{printed}");
    }

    /// A substitution report is `Debug`, and before #1919 its `{:?}` printed
    /// every value it held.
    #[test]
    fn a_substitution_report_debug_prints_names_not_values() {
        const SECRET: &str = "ROCKY-1919-REPORT-SECRET-0b8d";
        // SAFETY: test-only; the variable name is unique to this test.
        unsafe { std::env::set_var("ROCKY_T1919_REPORT", SECRET) };
        let (_, report) =
            substitute_env_vars_with_report("a = \"${ROCKY_T1919_REPORT}\"").expect("substitutes");
        // SAFETY: as above.
        unsafe { std::env::remove_var("ROCKY_T1919_REPORT") };
        let debug = format!("{report:?}");
        assert!(!debug.contains(SECRET), "leaked: {debug}");
        assert!(debug.contains("${ROCKY_T1919_REPORT}"), "{debug}");
        assert_eq!(report[0].value.expose(), SECRET);
    }

    // --- [pipeline.*.checks] anomaly_threshold_pct validation (#1816) ---

    /// A quality pipeline whose `anomaly_threshold_pct` is `threshold`, as the
    /// TOML text the operator would write.
    fn quality_with_threshold(threshold: &str) -> RockyConfig {
        parse(&format!(
            "[adapter.db]\ntype = \"duckdb\"\n\n\
             [pipeline.dq]\ntype = \"quality\"\n\n\
             [pipeline.dq.target]\nadapter = \"db\"\n\n\
             [[pipeline.dq.tables]]\ncatalog = \"main\"\nschema = \"raw\"\ntable = \"orders\"\n\n\
             [pipeline.dq.checks]\nanomaly_threshold_pct = {threshold}\n"
        ))
    }

    /// `nan` and the infinities parse as valid TOML floats and are refused at
    /// load, naming the pipeline and the value, because a NaN threshold turned
    /// anomaly detection off without saying so.
    #[test]
    fn a_non_finite_anomaly_threshold_is_rejected_at_load() {
        for threshold in ["nan", "+nan", "-nan", "inf", "+inf", "-inf"] {
            let cfg = quality_with_threshold(threshold);
            // The precondition the test rests on: TOML did accept it.
            assert!(
                !cfg.pipelines["dq"]
                    .checks()
                    .anomaly_threshold_pct
                    .is_finite(),
                "{threshold} parsed as a finite number"
            );
            let errors = validate_checks(&cfg);
            assert!(
                matches!(
                    errors.as_slice(),
                    [ConfigError::ChecksAnomalyThresholdNotFinite { pipeline, .. }] if pipeline == "dq"
                ),
                "{threshold}: got {errors:?}"
            );
            // The load-time chain and the diagnostic chain both carry it.
            assert!(
                matches!(
                    validate_loaded_config(&cfg),
                    Err(ConfigError::ChecksAnomalyThresholdNotFinite { .. })
                ),
                "{threshold}: the load-time chain let it through"
            );
            assert!(
                collect_loaded_config_errors(&cfg)
                    .iter()
                    .any(|e| matches!(e, ConfigError::ChecksAnomalyThresholdNotFinite { .. })),
                "{threshold}: `rocky validate` would not report it"
            );
            let message = errors[0].to_string();
            assert!(
                message.contains("anomaly_threshold_pct") && message.contains("set it to 0"),
                "the message names the field and the off switch: {message}"
            );
        }
    }

    /// The other side: the documented off switch (`0`, a negative value), the
    /// default, and an ordinary threshold all load. A `[checks]` table that
    /// does not name the threshold carries the default and loads too.
    #[test]
    fn finite_anomaly_thresholds_including_the_off_switch_still_load() {
        for threshold in ["0", "0.0", "-1", "50.0", "1e3"] {
            let cfg = quality_with_threshold(threshold);
            assert!(
                validate_checks(&cfg).is_empty(),
                "{threshold} was refused: {:?}",
                validate_checks(&cfg)
            );
            assert!(validate_loaded_config(&cfg).is_ok(), "{threshold}");
        }
        let defaulted = parse(
            "[adapter.db]\ntype = \"duckdb\"\n\n\
             [pipeline.dq]\ntype = \"quality\"\n\n\
             [pipeline.dq.target]\nadapter = \"db\"\n\n\
             [[pipeline.dq.tables]]\ncatalog = \"main\"\nschema = \"raw\"\ntable = \"orders\"\n\n\
             [pipeline.dq.checks]\nrow_count = true\n",
        );
        assert_eq!(
            defaulted.pipelines["dq"].checks().anomaly_threshold_pct,
            default_anomaly_threshold_pct()
        );
        assert!(validate_checks(&defaulted).is_empty());
    }

    // --- [state] freeze_marker_writes validation ---

    /// `freeze_marker_writes = true` on a backend with no durable object
    /// tier is a hard error — the flag would otherwise be a silent no-op
    /// that reports the kill switch as engaged without durably engaging it.
    #[test]
    fn freeze_marker_writes_rejected_without_durable_tier() {
        for backend in ["local", "valkey"] {
            let cfg = parse(&format!(
                "[state]\nbackend = \"{backend}\"\nfreeze_marker_writes = true\n"
            ));
            let errors = validate_freeze_marker_writes(&cfg);
            assert!(
                matches!(
                    errors.as_slice(),
                    [ConfigError::StateFreezeMarkerWritesUnsupportedBackend { backend: got }]
                        if got == backend
                ),
                "backend {backend}: got {errors:?}"
            );
            // The load-time chain rejects it too.
            assert!(validate_loaded_config(&cfg).is_err());
        }
    }

    /// The flag is accepted on every backend with a durable object tier, and
    /// the default (unset) is valid everywhere.
    #[test]
    fn freeze_marker_writes_accepted_on_durable_tiers_and_defaults_off() {
        for backend in ["s3", "gcs", "tiered"] {
            let cfg = parse(&format!(
                "[state]\nbackend = \"{backend}\"\nfreeze_marker_writes = true\n"
            ));
            assert!(
                validate_freeze_marker_writes(&cfg).is_empty(),
                "backend {backend} has a durable tier and must accept the flag"
            );
        }
        // Default off — valid even on valkey/local.
        let cfg = parse("[state]\nbackend = \"valkey\"\n");
        assert!(
            !cfg.state.freeze_marker_writes,
            "flag must default to false"
        );
        assert!(validate_freeze_marker_writes(&cfg).is_empty());
    }

    #[test]
    fn parse_window_duration_units_and_rejections() {
        assert_eq!(parse_window_duration("7d"), chrono::Duration::try_days(7));
        assert_eq!(
            parse_window_duration("24h"),
            chrono::Duration::try_hours(24)
        );
        assert_eq!(parse_window_duration("30D"), chrono::Duration::try_days(30));
        assert!(parse_window_duration("0d").is_none());
        assert!(parse_window_duration("-1d").is_none());
        assert!(parse_window_duration("7").is_none());
        assert!(parse_window_duration("7w").is_none());
        assert!(parse_window_duration("").is_none());
        assert!(parse_window_duration("d").is_none());
    }

    #[test]
    fn no_policy_block_leaves_policy_none() {
        let cfg = parse(
            r#"
[adapter.local]
type = "duckdb"
"#,
        );
        assert!(cfg.policy.is_none());
        assert!(validate_policy(&cfg).is_empty());
    }

    #[test]
    fn discovery_only_adapter_requires_kind_field() {
        let cfg = parse(
            r#"
[adapter.fivetran_main]
type = "fivetran"
destination_id = "d"
api_key = "k"
api_secret = "s"
"#,
        );
        match expect_single_error(&cfg) {
            ConfigError::AdapterMissingDiscoveryKind { name, adapter_type } => {
                assert_eq!(name, "fivetran_main");
                assert_eq!(adapter_type, "fivetran");
            }
            other => panic!("expected AdapterMissingDiscoveryKind, got {other:?}"),
        }
    }

    #[test]
    fn discovery_only_adapter_with_kind_field_validates() {
        let cfg = parse(
            r#"
[adapter.fivetran_main]
type = "fivetran"
kind = "discovery"
destination_id = "d"
api_key = "k"
api_secret = "s"
"#,
        );
        assert!(validate_adapter_kinds(&cfg).is_empty());
    }

    #[test]
    fn data_only_adapter_rejects_discovery_kind() {
        let cfg = parse(
            r#"
[adapter.db]
type = "databricks"
kind = "discovery"
host = "h"
http_path = "p"
token = "t"
"#,
        );
        let err = expect_single_error(&cfg);
        assert!(matches!(
            err,
            ConfigError::AdapterKindUnsupported { ref declared, .. }
                if declared == "discovery"
        ));
    }

    #[test]
    fn data_only_adapter_without_kind_validates() {
        let cfg = parse(
            r#"
[adapter.db]
type = "databricks"
host = "h"
http_path = "p"
token = "t"
"#,
        );
        assert!(validate_adapter_kinds(&cfg).is_empty());
    }

    #[test]
    fn duckdb_without_kind_validates_as_both_roles() {
        let cfg = parse(
            r#"
[adapter.local]
type = "duckdb"

[pipeline.poc]
type = "replication"
strategy = "full_refresh"

[pipeline.poc.source]
adapter = "local"

[pipeline.poc.source.schema_pattern]
prefix = "raw__"
separator = "__"
components = ["source"]

[pipeline.poc.source.discovery]
adapter = "local"

[pipeline.poc.target]
adapter = "local"
catalog_template = "poc"
schema_template = "demo"
"#,
        );
        assert!(validate_adapter_kinds(&cfg).is_empty());
    }

    #[test]
    fn pipeline_discovery_reference_to_data_only_adapter_errors() {
        let cfg = parse(
            r#"
[adapter.db]
type = "databricks"
host = "h"
http_path = "p"
token = "t"

[pipeline.poc]
type = "replication"
strategy = "full_refresh"

[pipeline.poc.source]
adapter = "db"

[pipeline.poc.source.schema_pattern]
prefix = "raw__"
separator = "__"
components = ["source"]

[pipeline.poc.source.discovery]
adapter = "db"

[pipeline.poc.target]
adapter = "db"
catalog_template = "poc"
schema_template = "demo"
"#,
        );
        assert!(matches!(
            expect_single_error(&cfg),
            ConfigError::PipelineDiscoveryAdapterNotDiscovery { .. }
        ));
    }

    #[test]
    fn pipeline_source_reference_to_discovery_only_adapter_errors() {
        // Fivetran's role is narrowed to discovery; trying to use it as
        // a data source at `source.adapter` should be rejected at parse.
        let cfg = parse(
            r#"
[adapter.fivetran_main]
type = "fivetran"
kind = "discovery"
destination_id = "d"
api_key = "k"
api_secret = "s"

[pipeline.poc]
type = "replication"
strategy = "full_refresh"

[pipeline.poc.source]
adapter = "fivetran_main"

[pipeline.poc.source.schema_pattern]
prefix = "raw__"
separator = "__"
components = ["source"]

[pipeline.poc.target]
adapter = "fivetran_main"
catalog_template = "poc"
schema_template = "demo"
"#,
        );
        assert!(matches!(
            expect_single_error(&cfg),
            ConfigError::PipelineSourceAdapterNotData { .. }
        ));
    }

    #[test]
    fn unknown_adapter_type_is_ignored_by_kind_validation() {
        // Unknown adapter types are reported by `rocky validate` (V017)
        // and by the registry at runtime — not by kind validation.
        let cfg = parse(
            r#"
[adapter.mystery]
type = "postgres"
"#,
        );
        assert!(validate_adapter_kinds(&cfg).is_empty());
    }

    #[test]
    fn multiple_kind_issues_are_all_collected() {
        // Two unrelated issues in the same config — both must surface
        // so `rocky validate` can emit one diagnostic per issue.
        let cfg = parse(
            r#"
[adapter.fivetran_main]
type = "fivetran"
# missing `kind = "discovery"` — issue 1
destination_id = "d"
api_key = "k"
api_secret = "s"

[adapter.db]
type = "databricks"
kind = "discovery"           # issue 2: databricks is data-only
host = "h"
http_path = "p"
token = "t"
"#,
        );
        let errors = validate_adapter_kinds(&cfg);
        assert_eq!(errors.len(), 2, "both issues should surface: {errors:?}");
        assert!(
            errors
                .iter()
                .any(|e| matches!(e, ConfigError::AdapterMissingDiscoveryKind { .. }))
        );
        assert!(
            errors
                .iter()
                .any(|e| matches!(e, ConfigError::AdapterKindUnsupported { .. }))
        );
    }

    // --- v2 config tests ---

    #[test]
    fn test_parse_v2_config() {
        let toml_str = r#"
[state]
backend = "local"

[adapter.databricks_prod]
type = "databricks"
host = "workspace.cloud.databricks.com"
http_path = "/sql/1.0/warehouses/abc123"
client_id = "client_id"
client_secret = "client_secret"
timeout_secs = 300

[adapter.fivetran_main]
type = "fivetran"
kind = "discovery"
destination_id = "dest_123"
api_key = "key_abc"
api_secret = "secret_xyz"

[pipeline.raw_replication]
type = "replication"
strategy = "incremental"
timestamp_column = "_fivetran_synced"
metadata_columns = [
    { name = "_loaded_by", type = "STRING", value = "NULL" }
]

[pipeline.raw_replication.source]
adapter = "databricks_prod"
catalog = "raw_catalog"

[pipeline.raw_replication.source.schema_pattern]
prefix = "src__"
separator = "__"
components = ["source"]

[pipeline.raw_replication.source.discovery]
adapter = "fivetran_main"

[pipeline.raw_replication.target]
adapter = "databricks_prod"
catalog_template = "warehouse"
schema_template = "raw__{source}"

[pipeline.raw_replication.target.governance]
auto_create_catalogs = true
auto_create_schemas = true

[pipeline.raw_replication.target.governance.tags]
managed_by = "rocky"

[[pipeline.raw_replication.target.governance.grants]]
principal = "group:data_engineers"
permissions = ["USE CATALOG", "MANAGE"]

[pipeline.raw_replication.checks]
enabled = true
row_count = true

[pipeline.raw_replication.execution]
concurrency = 16
fail_fast = false
"#;

        let config: RockyConfig = toml::from_str(toml_str).unwrap();

        // Adapters
        assert_eq!(config.adapters.len(), 2);
        assert_eq!(
            config.adapters["databricks_prod"].adapter_type,
            "databricks"
        );
        assert_eq!(
            config.adapters["databricks_prod"].host.expose_opt(),
            Some("workspace.cloud.databricks.com")
        );
        assert_eq!(config.adapters["fivetran_main"].adapter_type, "fivetran");
        assert_eq!(
            config.adapters["fivetran_main"].destination_id.expose_opt(),
            Some("dest_123")
        );

        // Pipeline
        assert_eq!(config.pipelines.len(), 1);
        let pc = &config.pipelines["raw_replication"];
        assert_eq!(pc.pipeline_type_str(), "replication");
        let pipeline = pc.as_replication().unwrap();
        assert_eq!(pipeline.strategy, "incremental");
        assert_eq!(pipeline.source.adapter, "databricks_prod");
        assert_eq!(pipeline.source.catalog.as_deref(), Some("raw_catalog"));
        assert_eq!(
            pipeline.source.discovery.as_ref().unwrap().adapter,
            "fivetran_main"
        );
        assert_eq!(pipeline.target.adapter, "databricks_prod");
        assert_eq!(pipeline.target.catalog_template, "warehouse");
        assert!(pipeline.target.governance.auto_create_catalogs);
        assert_eq!(pipeline.target.governance.grants.len(), 1);
        assert!(pipeline.checks.enabled);
        assert_eq!(pipeline.execution.concurrency, ConcurrencyMode::Fixed(16));
    }

    #[test]
    fn test_v2_multiple_pipelines() {
        let toml_str = r#"
[adapter.db1]
type = "databricks"
host = "host1"
http_path = "/path1"

[adapter.db2]
type = "databricks"
host = "host2"
http_path = "/path2"

[pipeline.bronze]
type = "replication"
strategy = "incremental"
timestamp_column = "_synced"

[pipeline.bronze.source]
adapter = "db1"

[pipeline.bronze.source.schema_pattern]
prefix = "src__"
separator = "__"
components = ["client", "connector"]

[pipeline.bronze.target]
adapter = "db1"
catalog_template = "{client}"
schema_template = "raw__{connector}"

[pipeline.silver]
type = "replication"
strategy = "full_refresh"
timestamp_column = "_synced"

[pipeline.silver.source]
adapter = "db1"

[pipeline.silver.source.schema_pattern]
prefix = "raw__"
separator = "__"
components = ["connector"]

[pipeline.silver.target]
adapter = "db2"
catalog_template = "analytics"
schema_template = "silver__{connector}"
"#;

        let config: RockyConfig = toml::from_str(toml_str).unwrap();
        assert_eq!(config.adapters.len(), 2);
        assert_eq!(config.pipelines.len(), 2);
        let bronze = config.pipelines["bronze"].as_replication().unwrap();
        let silver = config.pipelines["silver"].as_replication().unwrap();
        assert_eq!(bronze.source.adapter, "db1");
        assert_eq!(silver.target.adapter, "db2");
        assert_eq!(silver.strategy, "full_refresh");
    }

    #[test]
    fn test_v2_schema_pattern() {
        let toml_str = r#"
[adapter.db]
type = "databricks"
host = "h"
http_path = "/p"

[pipeline.p1]
type = "replication"

[pipeline.p1.source]
adapter = "db"

[pipeline.p1.source.schema_pattern]
prefix = "q__raw__"
separator = "__"
components = ["client", "hierarchies...", "connector"]

[pipeline.p1.target]
adapter = "db"
catalog_template = "{client}"
schema_template = "raw__{hierarchies}__{connector}"
"#;

        let config: RockyConfig = toml::from_str(toml_str).unwrap();
        let p1 = config.pipelines["p1"].as_replication().unwrap();
        let pattern = p1.schema_pattern().unwrap();
        assert_eq!(pattern.prefix, "q__raw__");
        assert_eq!(pattern.components.len(), 3);
    }

    #[test]
    fn test_target_separator_field() {
        // When target.separator is set, it should be used for template expansion
        // instead of the source pattern separator.
        let toml_str = r#"
[adapter.db]
type = "databricks"
host = "h"
http_path = "/p"

[pipeline.p1]
type = "replication"

[pipeline.p1.source]
adapter = "db"

[pipeline.p1.source.schema_pattern]
prefix = "q__raw__"
separator = "__"
components = ["client", "hierarchies...", "connector"]

[pipeline.p1.target]
adapter = "db"
catalog_template = "{client}"
schema_template = "raw_{hierarchies}_{connector}"
separator = "_"
"#;

        let config: RockyConfig = toml::from_str(toml_str).unwrap();
        let p1 = config.pipelines["p1"].as_replication().unwrap();
        assert_eq!(p1.target.separator.as_deref(), Some("_"));

        let pattern = p1.schema_pattern().unwrap();
        let parsed = pattern
            .parse("q__raw__contoso__eu__alb__redditads")
            .unwrap();
        let target_sep = p1.target.separator.as_deref().unwrap_or(&pattern.separator);
        let schema = parsed.resolve_template(&p1.target.schema_template, target_sep);
        assert_eq!(schema, "raw_eu_alb_redditads");
    }

    #[test]
    fn test_target_separator_defaults_to_source() {
        // When target.separator is omitted, falls back to source pattern separator.
        let toml_str = r#"
[adapter.db]
type = "databricks"
host = "h"
http_path = "/p"

[pipeline.p1]
type = "replication"

[pipeline.p1.source]
adapter = "db"

[pipeline.p1.source.schema_pattern]
prefix = "q__raw__"
separator = "__"
components = ["client", "hierarchies...", "connector"]

[pipeline.p1.target]
adapter = "db"
catalog_template = "{client}"
schema_template = "raw__{hierarchies}__{connector}"
"#;

        let config: RockyConfig = toml::from_str(toml_str).unwrap();
        let p1 = config.pipelines["p1"].as_replication().unwrap();
        assert_eq!(p1.target.separator, None);

        let pattern = p1.schema_pattern().unwrap();
        let parsed = pattern
            .parse("q__raw__acme__emea__france__facebook_ads")
            .unwrap();
        let target_sep = p1.target.separator.as_deref().unwrap_or(&pattern.separator);
        let schema = parsed.resolve_template(&p1.target.schema_template, target_sep);
        assert_eq!(schema, "raw__emea__france__facebook_ads");
    }

    #[test]
    fn test_cost_section_defaults_in_rocky_config() {
        let toml_str = r#"
[adapter.db]
type = "databricks"
host = "h"
http_path = "/p"

[pipeline.p1]
type = "replication"

[pipeline.p1.source]
adapter = "db"

[pipeline.p1.source.schema_pattern]
prefix = "src__"
separator = "__"
components = ["client"]

[pipeline.p1.target]
adapter = "db"
catalog_template = "{client}"
schema_template = "raw"
"#;
        let config: RockyConfig = toml::from_str(toml_str).unwrap();
        // An omitted price stays unset; the estimate accessors fall back
        // to the shipped defaults.
        assert_eq!(config.cost.storage_cost_per_gb_month, None);
        assert_eq!(config.cost.compute_cost_per_dbu, None);
        assert!((config.cost.storage_cost_per_gb_month_or_default() - 0.023).abs() < f64::EPSILON);
        assert!((config.cost.compute_cost_per_dbu_or_default() - 0.40).abs() < f64::EPSILON);
        assert_eq!(config.cost.warehouse_size, "Medium");
        assert_eq!(config.cost.min_history_runs, 5);
    }

    #[test]
    fn test_cost_section_custom_values() {
        let toml_str = r#"
[cost]
storage_cost_per_gb_month = 0.10
compute_cost_per_dbu = 0.75
warehouse_size = "Large"
min_history_runs = 10

[adapter.db]
type = "databricks"
host = "h"
http_path = "/p"

[pipeline.p1]
type = "replication"

[pipeline.p1.source]
adapter = "db"

[pipeline.p1.source.schema_pattern]
prefix = "src__"
separator = "__"
components = ["client"]

[pipeline.p1.target]
adapter = "db"
catalog_template = "{client}"
schema_template = "raw"
"#;
        let config: RockyConfig = toml::from_str(toml_str).unwrap();
        assert_eq!(config.cost.storage_cost_per_gb_month, Some(0.10));
        assert_eq!(config.cost.compute_cost_per_dbu, Some(0.75));
        assert!((config.cost.storage_cost_per_gb_month_or_default() - 0.10).abs() < f64::EPSILON);
        assert!((config.cost.compute_cost_per_dbu_or_default() - 0.75).abs() < f64::EPSILON);
        assert_eq!(config.cost.warehouse_size, "Large");
        assert_eq!(config.cost.min_history_runs, 10);
    }

    #[test]
    fn cost_price_table_parses_all_keys() {
        let config: RockyConfig = toml::from_str(
            "[cost]\ncompute_cost_per_machine_hour = 1.5\ncross_region_transfer_cost_per_gb = 0.02\nai_cost_per_million_tokens = 3.0\n",
        )
        .unwrap();
        assert_eq!(config.cost.compute_cost_per_machine_hour, Some(1.5));
        assert_eq!(config.cost.cross_region_transfer_cost_per_gb, Some(0.02));
        assert_eq!(config.cost.ai_cost_per_million_tokens, Some(3.0));
        assert!(validate_cost_prices(&config).is_empty());
    }

    #[test]
    fn cost_price_table_defaults_to_none() {
        let config: RockyConfig = toml::from_str("[cost]\n").unwrap();
        assert_eq!(config.cost.compute_cost_per_machine_hour, None);
        assert_eq!(config.cost.cross_region_transfer_cost_per_gb, None);
        assert_eq!(config.cost.ai_cost_per_million_tokens, None);
    }

    #[test]
    fn cost_price_negative_is_rejected() {
        for key in [
            "storage_cost_per_gb_month",
            "compute_cost_per_dbu",
            "compute_cost_per_machine_hour",
            "cross_region_transfer_cost_per_gb",
            "ai_cost_per_million_tokens",
        ] {
            let config: RockyConfig = toml::from_str(&format!("[cost]\n{key} = -0.5\n")).unwrap();
            let errors = validate_cost_prices(&config);
            assert!(
                matches!(errors.as_slice(), [ConfigError::CostPriceInvalid { key: k, .. }] if *k == key),
                "{key}: {errors:?}"
            );
            assert!(errors[0].to_string().contains(key));
        }
    }

    /// TOML accepts `nan` and `inf`; neither is a price.
    #[test]
    fn cost_price_non_finite_is_rejected() {
        for literal in ["nan", "inf", "-inf"] {
            let config: RockyConfig =
                toml::from_str(&format!("[cost]\ncompute_cost_per_dbu = {literal}\n")).unwrap();
            let errors = validate_cost_prices(&config);
            assert!(
                matches!(
                    errors.as_slice(),
                    [ConfigError::CostPriceInvalid {
                        key: "compute_cost_per_dbu",
                        ..
                    }]
                ),
                "{literal}: {errors:?}"
            );
        }
    }

    /// Zero is a valid price (a free tier, a sunk cost).
    #[test]
    fn cost_price_zero_is_accepted() {
        let config: RockyConfig =
            toml::from_str("[cost]\ncompute_cost_per_machine_hour = 0.0\n").unwrap();
        assert!(validate_cost_prices(&config).is_empty());
    }

    /// The check runs when a project loads, not only when called directly.
    #[test]
    fn load_rocky_config_rejects_a_negative_price() {
        let (_d, path) =
            write_cfg("[adapter]\ntype = \"duckdb\"\n\n[cost]\nstorage_cost_per_gb_month = -1.0\n");
        let err = load_rocky_config(&path).expect_err("a negative price must not load");
        assert!(
            format!("{err:#}").contains("storage_cost_per_gb_month"),
            "{err:#}"
        );
    }

    #[test]
    fn product_budget_parses_every_key() {
        let config: RockyConfig = toml::from_str(
            "[product_budget.orders]\nmax_compute_hours = 40\nmax_storage_gb_month = 200\n\
             max_usd = 120.0\non_breach = \"warn\"\n",
        )
        .unwrap();
        let budget = &config.product_budget["orders"];
        assert_eq!(budget.max_compute_hours, Some(40.0));
        assert_eq!(budget.max_storage_gb_month, Some(200.0));
        assert_eq!(budget.max_usd, Some(120.0));
        assert_eq!(budget.on_breach, ProductBudgetBreachAction::Warn);
        assert!(!budget.is_unset());
        assert!(validate_product_budget_limits(&config).is_empty());
    }

    /// Only `warn` exists; a typo or an `error` action does not load.
    #[test]
    fn product_budget_refuses_other_actions_and_unknown_keys() {
        for body in ["on_breach = \"error\"\n", "max_hours = 1\n"] {
            let parsed: Result<RockyConfig, _> =
                toml::from_str(&format!("[product_budget.orders]\n{body}"));
            assert!(parsed.is_err(), "{body} parsed");
        }
    }

    #[test]
    fn product_budget_limit_must_be_finite_and_not_negative() {
        for key in ["max_compute_hours", "max_storage_gb_month", "max_usd"] {
            for literal in ["-1.0", "nan", "inf"] {
                let config: RockyConfig =
                    toml::from_str(&format!("[product_budget.orders]\n{key} = {literal}\n"))
                        .unwrap();
                let errors = validate_product_budget_limits(&config);
                assert!(
                    matches!(
                        errors.as_slice(),
                        [ConfigError::ProductBudgetLimitInvalid { product, key: k, .. }]
                            if product == "orders" && *k == key
                    ),
                    "{key} = {literal}: {errors:?}"
                );
            }
        }
        let zero: RockyConfig = toml::from_str("[product_budget.orders]\nmax_usd = 0\n").unwrap();
        assert!(validate_product_budget_limits(&zero).is_empty());
    }

    #[test]
    fn load_rocky_config_rejects_a_negative_product_budget() {
        let (_d, path) =
            write_cfg("[adapter]\ntype = \"duckdb\"\n\n[product_budget.orders]\nmax_usd = -1.0\n");
        let err = load_rocky_config(&path).expect_err("a negative limit must not load");
        assert!(format!("{err:#}").contains("max_usd"), "{err:#}");
    }

    /// A project with no `[product_budget]` serializes no such key, so its
    /// config snapshot and section digests do not move.
    #[test]
    fn absent_product_budget_is_not_serialized() {
        let config: RockyConfig = toml::from_str("[adapter.default]\ntype = \"duckdb\"\n").unwrap();
        let json = serde_json::to_value(&config).unwrap();
        assert!(!json.as_object().unwrap().contains_key("product_budget"));
    }

    #[test]
    fn cost_section_unset_prices_are_not_serialized() {
        let json = serde_json::to_value(CostSection::default()).unwrap();
        let obj = json.as_object().unwrap();
        assert!(!obj.contains_key("compute_cost_per_machine_hour"));
        assert!(!obj.contains_key("cross_region_transfer_cost_per_gb"));
        assert!(!obj.contains_key("ai_cost_per_million_tokens"));
        assert!(!obj.contains_key("storage_cost_per_gb_month"));
        assert!(!obj.contains_key("compute_cost_per_dbu"));
    }

    /// A user price equal to the shipped default is still a user price: it
    /// stays `Some`, so a reader that needs a price the user set can tell it
    /// from an omitted key.
    #[test]
    fn cost_section_user_price_equal_to_default_is_kept() {
        let set: CostSection =
            toml::from_str("storage_cost_per_gb_month = 0.023\ncompute_cost_per_dbu = 0.40\n")
                .unwrap();
        assert_eq!(set.storage_cost_per_gb_month, Some(0.023));
        assert_eq!(set.compute_cost_per_dbu, Some(0.40));
        let unset: CostSection = toml::from_str("").unwrap();
        assert_eq!(unset.storage_cost_per_gb_month, None);
        assert_eq!(unset.compute_cost_per_dbu, None);
        assert!(
            (unset.storage_cost_per_gb_month_or_default() - DEFAULT_STORAGE_COST_PER_GB_MONTH)
                .abs()
                < f64::EPSILON
        );
        assert!(
            (unset.compute_cost_per_dbu_or_default() - DEFAULT_COMPUTE_COST_PER_DBU).abs()
                < f64::EPSILON
        );
        let json = serde_json::to_value(&set).unwrap();
        assert_eq!(json["storage_cost_per_gb_month"], 0.023);
    }

    // --- workspace binding config tests ---

    #[test]
    fn test_workspace_ids_structured_objects() {
        let toml_str = r#"
enabled = true

[[workspace_ids]]
id = 12345
binding_type = "READ_WRITE"

[[workspace_ids]]
id = 67890
binding_type = "READ_ONLY"
"#;
        let config: IsolationConfig = toml::from_str(toml_str).unwrap();
        assert_eq!(config.workspace_ids.len(), 2);
        assert_eq!(config.workspace_ids[0].id, 12345);
        assert_eq!(config.workspace_ids[0].binding_type, BindingType::ReadWrite);
        assert_eq!(config.workspace_ids[1].id, 67890);
        assert_eq!(config.workspace_ids[1].binding_type, BindingType::ReadOnly);
    }

    #[test]
    fn test_workspace_ids_default_binding_type() {
        let toml_str = r#"
enabled = true

[[workspace_ids]]
id = 12345
"#;
        let config: IsolationConfig = toml::from_str(toml_str).unwrap();
        assert_eq!(config.workspace_ids.len(), 1);
        assert_eq!(config.workspace_ids[0].id, 12345);
        assert_eq!(config.workspace_ids[0].binding_type, BindingType::ReadWrite);
    }

    #[test]
    fn test_binding_type_api_str() {
        assert_eq!(
            BindingType::ReadWrite.as_api_str(),
            "BINDING_TYPE_READ_WRITE"
        );
        assert_eq!(BindingType::ReadOnly.as_api_str(), "BINDING_TYPE_READ_ONLY");
    }

    #[test]
    fn test_governance_override_json_structured() {
        let json = r#"{"workspace_ids": [{"id": 12345, "binding_type": "READ_ONLY"}]}"#;
        let ov: GovernanceOverride = serde_json::from_str(json).unwrap();
        let ws_ids = ov.workspace_ids.expect("workspace_ids key was present");
        assert_eq!(ws_ids.len(), 1);
        assert_eq!(ws_ids[0].id, 12345);
        assert_eq!(ws_ids[0].binding_type, BindingType::ReadOnly);
        assert!(!ov.allow_empty_workspace_ids);
    }

    /// FR-009 — payload → `validate_workspace_ids` outcome table.
    ///
    /// Covers the five rows called out in the spec:
    /// 1. `{}` — key absent → Ok (skip reconciliation).
    /// 2. `null` override not exercised here (caller passes
    ///    `Option<&GovernanceOverride>` and handles `None`).
    /// 3. `{"workspace_ids": ["ws-a"]}` → Ok (reconcile to set).
    /// 4. `{"workspace_ids": []}` → Err (silent full-revoke footgun).
    /// 5. `{"workspace_ids": [], "allow_empty_workspace_ids": true}`
    ///    → Ok (intentional full revoke).
    #[test]
    fn test_validate_workspace_ids_key_absent_is_ok() {
        let ov: GovernanceOverride = serde_json::from_str("{}").unwrap();
        assert!(ov.workspace_ids.is_none());
        ov.validate_workspace_ids("cat_a")
            .expect("key-absent is a safe no-op");
    }

    #[test]
    fn test_validate_workspace_ids_non_empty_is_ok() {
        let json = r#"{"workspace_ids": [{"id": 42, "binding_type": "READ_WRITE"}]}"#;
        let ov: GovernanceOverride = serde_json::from_str(json).unwrap();
        ov.validate_workspace_ids("cat_a")
            .expect("non-empty reconcile is safe");
    }

    #[test]
    fn test_validate_workspace_ids_empty_without_flag_errors() {
        let ov: GovernanceOverride = serde_json::from_str(r#"{"workspace_ids": []}"#).unwrap();
        let err = ov
            .validate_workspace_ids("cat_a")
            .expect_err("empty list without opt-in must error");
        let msg = err.to_string();
        assert!(
            msg.contains("cat_a"),
            "error should surface the target catalog, got {msg:?}"
        );
        assert!(
            msg.contains("allow_empty_workspace_ids"),
            "error should point at the escape hatch, got {msg:?}"
        );
    }

    #[test]
    fn test_validate_workspace_ids_empty_with_flag_is_ok() {
        let json = r#"{"workspace_ids": [], "allow_empty_workspace_ids": true}"#;
        let ov: GovernanceOverride = serde_json::from_str(json).unwrap();
        assert!(ov.allow_empty_workspace_ids);
        ov.validate_workspace_ids("cat_a")
            .expect("explicit opt-in authorises the full revoke");
    }

    /// Guard against a typo in the opt-in flag silently leaking through
    /// — the flag must be `true`, not merely present.
    #[test]
    fn test_validate_workspace_ids_empty_with_false_flag_errors() {
        let json = r#"{"workspace_ids": [], "allow_empty_workspace_ids": false}"#;
        let ov: GovernanceOverride = serde_json::from_str(json).unwrap();
        ov.validate_workspace_ids("cat_a")
            .expect_err("allow_empty_workspace_ids=false is equivalent to absent");
    }

    #[test]
    fn test_workspace_ids_in_full_pipeline_config() {
        let toml_str = r#"
[adapter.db]
type = "databricks"
host = "h"
http_path = "/p"

[pipeline.p1]
type = "replication"

[pipeline.p1.source]
adapter = "db"

[pipeline.p1.source.schema_pattern]
prefix = "src__"
separator = "__"
components = ["client"]

[pipeline.p1.target]
adapter = "db"
catalog_template = "{client}"
schema_template = "raw"

[pipeline.p1.target.governance]
auto_create_catalogs = true

[pipeline.p1.target.governance.isolation]
enabled = true

[[pipeline.p1.target.governance.isolation.workspace_ids]]
id = 111
binding_type = "READ_WRITE"

[[pipeline.p1.target.governance.isolation.workspace_ids]]
id = 222
binding_type = "READ_ONLY"
"#;
        let config: RockyConfig = toml::from_str(toml_str).unwrap();
        let p1 = config.pipelines["p1"].as_replication().unwrap();
        let isolation = p1.target.governance.isolation.as_ref().unwrap();
        assert!(isolation.enabled);
        assert_eq!(isolation.workspace_ids.len(), 2);
        assert_eq!(isolation.workspace_ids[0].id, 111);
        assert_eq!(
            isolation.workspace_ids[0].binding_type,
            BindingType::ReadWrite
        );
        assert_eq!(isolation.workspace_ids[1].id, 222);
        assert_eq!(
            isolation.workspace_ids[1].binding_type,
            BindingType::ReadOnly
        );
    }

    // --- Shorthand form tests ---

    #[test]
    fn test_bare_adapter_wraps_as_default() {
        let toml_str = r#"
[adapter]
type = "duckdb"
path = "test.duckdb"

[pipeline.poc]
source.schema_pattern = { prefix = "raw__", separator = "__", components = ["source"] }
target = { catalog_template = "main", schema_template = "staging" }
"#;
        let mut value: toml::Value = toml::from_str(toml_str).unwrap();
        normalize_toml_shorthands(&mut value);
        let config: RockyConfig = value.try_into().unwrap();
        assert_eq!(config.adapters.len(), 1);
        assert!(config.adapters.contains_key("default"));
        assert_eq!(config.adapters["default"].adapter_type, "duckdb");
        assert_eq!(
            config.adapters["default"].path.expose_opt(),
            Some("test.duckdb")
        );
    }

    #[test]
    fn test_named_adapter_not_wrapped() {
        // Named adapters ([adapter.foo]) must NOT be wrapped
        let toml_str = r#"
[adapter.local]
type = "duckdb"

[pipeline.poc]
source.adapter = "local"
source.schema_pattern = { prefix = "raw__", separator = "__", components = ["source"] }
target.adapter = "local"
target.catalog_template = "main"
target.schema_template = "staging"
"#;
        let mut value: toml::Value = toml::from_str(toml_str).unwrap();
        normalize_toml_shorthands(&mut value);
        let config: RockyConfig = value.try_into().unwrap();
        assert_eq!(config.adapters.len(), 1);
        assert!(config.adapters.contains_key("local"));
        assert!(!config.adapters.contains_key("default"));
    }

    #[test]
    fn test_pipeline_type_defaults_to_replication() {
        let toml_str = r#"
[adapter.local]
type = "duckdb"

[pipeline.poc]
source.adapter = "local"
source.schema_pattern = { prefix = "raw__", separator = "__", components = ["source"] }
target.adapter = "local"
target.catalog_template = "main"
target.schema_template = "staging"
"#;
        let config: RockyConfig = toml::from_str(toml_str).unwrap();
        assert_eq!(config.pipelines["poc"].pipeline_type_str(), "replication");
    }

    #[test]
    fn test_adapter_ref_defaults_to_default() {
        // When adapter refs are omitted, they should default to "default"
        let toml_str = r#"
[adapter]
type = "duckdb"

[pipeline.poc]
source.schema_pattern = { prefix = "raw__", separator = "__", components = ["source"] }
target = { catalog_template = "main", schema_template = "staging" }
"#;
        let mut value: toml::Value = toml::from_str(toml_str).unwrap();
        normalize_toml_shorthands(&mut value);
        let config: RockyConfig = value.try_into().unwrap();
        let poc = config.pipelines["poc"].as_replication().unwrap();
        assert_eq!(poc.source.adapter, "default");
        assert_eq!(poc.target.adapter, "default");
    }

    #[test]
    fn test_bare_pipeline_wraps_as_default() {
        let toml_str = r#"
[adapter]
type = "duckdb"

[pipeline]
source.schema_pattern = { prefix = "raw__", separator = "__", components = ["source"] }
target = { catalog_template = "main", schema_template = "staging" }
"#;
        let mut value: toml::Value = toml::from_str(toml_str).unwrap();
        normalize_toml_shorthands(&mut value);
        let config: RockyConfig = value.try_into().unwrap();
        assert_eq!(config.pipelines.len(), 1);
        assert!(config.pipelines.contains_key("default"));
        assert_eq!(
            config.pipelines["default"].pipeline_type_str(),
            "replication"
        );
    }

    #[test]
    fn test_minimal_duckdb_config() {
        // The smallest possible Rocky config: unnamed adapter, unnamed pipeline,
        // all defaults. This is what the new `rocky init` should produce.
        let toml_str = r#"
[adapter]
type = "duckdb"
path = "playground.duckdb"

[pipeline]
source.schema_pattern = { prefix = "raw__", separator = "__", components = ["source"] }
target = { catalog_template = "main", schema_template = "staging__{source}" }
"#;
        let mut value: toml::Value = toml::from_str(toml_str).unwrap();
        normalize_toml_shorthands(&mut value);
        let config: RockyConfig = value.try_into().unwrap();

        assert_eq!(config.adapters.len(), 1);
        assert_eq!(config.adapters["default"].adapter_type, "duckdb");
        assert_eq!(config.pipelines.len(), 1);
        assert_eq!(
            config.pipelines["default"].pipeline_type_str(),
            "replication"
        );
        let default_pipeline = config.pipelines["default"].as_replication().unwrap();
        assert_eq!(default_pipeline.source.adapter, "default");
        assert_eq!(default_pipeline.target.adapter, "default");
        assert_eq!(default_pipeline.target.schema_template, "staging__{source}");
        // When [state] is completely omitted, StateConfig::default() gives Local backend.
        assert_eq!(config.state.backend, StateBackend::Local);
    }

    /// Single-adapter shorthand with `[source.discovery]` entirely absent
    /// should auto-wire discovery to the lone adapter — `parse_rocky_config`
    /// materializes `DiscoveryConfig { adapter = "default" }` so callers
    /// like `rocky compact --catalog` don't have to special-case "no
    /// discovery configured" when the project shape is unambiguous.
    #[test]
    fn test_single_adapter_autowires_discovery() {
        use std::io::Write;

        let toml_str = r#"
[adapter]
type = "duckdb"
path = ":memory:"

[pipeline.poc]
source.schema_pattern = { prefix = "raw__", separator = "__", components = ["source"] }
target = { catalog_template = "main", schema_template = "staging" }
"#;
        let mut tmp = tempfile::NamedTempFile::new().expect("tempfile");
        tmp.write_all(toml_str.as_bytes()).expect("write");
        let config = parse_rocky_config(tmp.path()).expect("parse");

        let poc = config.pipelines["poc"]
            .as_replication()
            .expect("replication");
        let discovery = poc.source.discovery.as_ref().expect("discovery auto-wired");
        assert_eq!(discovery.adapter, "default");
    }

    /// Auto-wire follows the actual adapter name, not the literal
    /// `"default"`. A project that writes `[adapter.local]` explicitly
    /// must auto-wire discovery to `"local"` — otherwise `source.adapter`
    /// (which serde defaults to `"default"`) is in conflict with a
    /// hardcoded `"default"` discovery ref and the downstream registry
    /// fails with `V022` "no adapter named 'default'".
    #[test]
    fn test_single_named_adapter_autowires_to_its_name() {
        use std::io::Write;

        let toml_str = r#"
[adapter.local]
type = "duckdb"
path = ":memory:"

[pipeline.poc]
[pipeline.poc.source]
adapter = "local"
schema_pattern = { prefix = "raw__", separator = "__", components = ["source"] }

[pipeline.poc.target]
adapter = "local"
catalog_template = "main"
schema_template = "staging"
"#;
        let mut tmp = tempfile::NamedTempFile::new().expect("tempfile");
        tmp.write_all(toml_str.as_bytes()).expect("write");
        let config = parse_rocky_config(tmp.path()).expect("parse");

        let poc = config.pipelines["poc"]
            .as_replication()
            .expect("replication");
        let discovery = poc.source.discovery.as_ref().expect("discovery auto-wired");
        assert_eq!(discovery.adapter, "local");
    }

    /// Multi-adapter project: `[source.discovery]` absent must stay
    /// `None` so the existing "no discovery adapter configured" code
    /// path keeps its signal — refusing to guess which adapter handles
    /// discovery in an ambiguous setup is the safe behavior.
    #[test]
    fn test_multi_adapter_does_not_autowire_discovery() {
        use std::io::Write;

        let toml_str = r#"
[adapter.warehouse]
type = "duckdb"
path = ":memory:"

[adapter.source_fetch]
type = "fivetran"
kind = "discovery"
destination_id = "d"
api_key = "k"
api_secret = "s"

[pipeline.poc]
[pipeline.poc.source]
adapter = "warehouse"
schema_pattern = { prefix = "raw__", separator = "__", components = ["source"] }

[pipeline.poc.target]
adapter = "warehouse"
catalog_template = "main"
schema_template = "staging"
"#;
        let mut tmp = tempfile::NamedTempFile::new().expect("tempfile");
        tmp.write_all(toml_str.as_bytes()).expect("write");
        let config = parse_rocky_config(tmp.path()).expect("parse");

        let poc = config.pipelines["poc"]
            .as_replication()
            .expect("replication");
        assert!(
            poc.source.discovery.is_none(),
            "multi-adapter project must not auto-wire discovery"
        );
    }

    /// When the user did supply `[source.discovery]` explicitly, the
    /// auto-wire pass must leave it alone — even on a single-adapter
    /// project — so an operator-chosen discovery adapter never gets
    /// silently replaced.
    #[test]
    fn test_explicit_discovery_not_overwritten() {
        use std::io::Write;

        let toml_str = r#"
[adapter]
type = "duckdb"
path = ":memory:"

[pipeline.poc]
source.schema_pattern = { prefix = "raw__", separator = "__", components = ["source"] }
source.discovery = { adapter = "default" }
target = { catalog_template = "main", schema_template = "staging" }
"#;
        let mut tmp = tempfile::NamedTempFile::new().expect("tempfile");
        tmp.write_all(toml_str.as_bytes()).expect("write");
        let config = parse_rocky_config(tmp.path()).expect("parse");

        let poc = config.pipelines["poc"]
            .as_replication()
            .expect("replication");
        assert_eq!(
            poc.source.discovery.as_ref().expect("present").adapter,
            "default"
        );
    }

    #[test]
    fn test_unsupported_pipeline_type_errors() {
        let toml_str = r#"
[adapter.db]
type = "duckdb"

[pipeline.p1]
type = "unknown_type"

[pipeline.p1.source]
adapter = "db"
[pipeline.p1.source.schema_pattern]
prefix = "raw__"
separator = "__"
components = ["source"]

[pipeline.p1.target]
adapter = "db"
catalog_template = "main"
schema_template = "staging"
"#;
        let result: Result<RockyConfig, _> = toml::from_str(toml_str);
        assert!(result.is_err());
        let err = result.unwrap_err().to_string();
        assert!(
            err.contains("unsupported pipeline type"),
            "error was: {err}"
        );
    }

    #[test]
    fn test_parse_transformation_pipeline() {
        let toml_str = r#"
[adapter.db]
type = "duckdb"

[pipeline.silver]
type = "transformation"
models = "models/silver/**"

[pipeline.silver.target]
adapter = "db"

[pipeline.silver.target.governance]
auto_create_schemas = true

[pipeline.silver.checks]
enabled = true
freshness = { threshold_seconds = 3600 }

[pipeline.silver.execution]
concurrency = 4
fail_fast = true
"#;
        let config: RockyConfig = toml::from_str(toml_str).unwrap();
        assert_eq!(config.pipelines.len(), 1);

        let pc = &config.pipelines["silver"];
        assert_eq!(pc.pipeline_type_str(), "transformation");
        assert!(pc.as_replication().is_none());

        let t = pc.as_transformation().unwrap();
        assert_eq!(t.models, "models/silver/**");
        assert_eq!(t.target.adapter, "db");
        assert!(t.target.governance.auto_create_schemas);
        assert!(t.checks.enabled);
        assert_eq!(
            t.checks.freshness.as_ref().unwrap().threshold_seconds,
            Some(3600)
        );
        assert_eq!(t.execution.concurrency, ConcurrencyMode::Fixed(4));
        assert!(t.execution.fail_fast);
    }

    #[test]
    fn test_transformation_pipeline_defaults() {
        let toml_str = r#"
[adapter.db]
type = "duckdb"

[pipeline.transforms]
type = "transformation"

[pipeline.transforms.target]
adapter = "db"
"#;
        let config: RockyConfig = toml::from_str(toml_str).unwrap();
        let t = config.pipelines["transforms"].as_transformation().unwrap();
        assert_eq!(t.models, "models/**");
        assert_eq!(t.execution.concurrency, ConcurrencyMode::Adaptive);
        assert!(!t.execution.fail_fast);
        assert!(!t.checks.enabled);
    }

    #[test]
    fn test_mixed_replication_and_transformation_pipelines() {
        let toml_str = r#"
[adapter.db]
type = "duckdb"

[pipeline.raw]
type = "replication"
strategy = "full_refresh"

[pipeline.raw.source]
adapter = "db"
[pipeline.raw.source.schema_pattern]
prefix = "raw__"
separator = "__"
components = ["source"]

[pipeline.raw.target]
adapter = "db"
catalog_template = "main"
schema_template = "staging__{source}"

[pipeline.silver]
type = "transformation"
models = "models/**"

[pipeline.silver.target]
adapter = "db"
"#;
        let config: RockyConfig = toml::from_str(toml_str).unwrap();
        assert_eq!(config.pipelines.len(), 2);
        assert!(config.pipelines["raw"].as_replication().is_some());
        assert!(config.pipelines["silver"].as_transformation().is_some());

        // Shared accessors work on both
        assert_eq!(config.pipelines["raw"].pipeline_type_str(), "replication");
        assert_eq!(
            config.pipelines["silver"].pipeline_type_str(),
            "transformation"
        );
        assert_eq!(config.pipelines["raw"].target_adapter(), "db");
        assert_eq!(config.pipelines["silver"].target_adapter(), "db");
    }

    #[test]
    fn test_bare_transformation_pipeline() {
        // A bare [pipeline] with type = "transformation" should be auto-wrapped
        let toml_str = r#"
[adapter]
type = "duckdb"

[pipeline]
type = "transformation"

[pipeline.target]
adapter = "default"
"#;
        let mut value: toml::Value = toml::from_str(toml_str).unwrap();
        normalize_toml_shorthands(&mut value);
        let config: RockyConfig = value.try_into().unwrap();
        assert_eq!(config.pipelines.len(), 1);
        assert!(config.pipelines.contains_key("default"));
        assert_eq!(
            config.pipelines["default"].pipeline_type_str(),
            "transformation"
        );
    }

    // --- Quality pipeline tests ---

    #[test]
    fn test_parse_quality_pipeline() {
        let toml_str = r#"
[adapter.db]
type = "duckdb"

[pipeline.nightly_dq]
type = "quality"

[pipeline.nightly_dq.target]
adapter = "db"

[[pipeline.nightly_dq.tables]]
catalog = "main"
schema = "raw__shopify"
table = "orders"

[[pipeline.nightly_dq.tables]]
catalog = "main"
schema = "raw__stripe"

[pipeline.nightly_dq.checks]
enabled = true
row_count = true
custom = [
    { name = "no_nulls", sql = "SELECT COUNT(*) FROM {table} WHERE id IS NOT NULL", threshold = 1 }
]

[pipeline.nightly_dq.execution]
concurrency = 2
fail_fast = true
"#;
        let config: RockyConfig = toml::from_str(toml_str).unwrap();
        let pc = &config.pipelines["nightly_dq"];
        assert_eq!(pc.pipeline_type_str(), "quality");

        let q = pc.as_quality().unwrap();
        assert_eq!(q.target.adapter, "db");
        assert_eq!(q.tables.len(), 2);
        assert_eq!(q.tables[0].catalog, "main");
        assert_eq!(q.tables[0].table.as_deref(), Some("orders"));
        assert!(q.tables[1].table.is_none()); // all tables in schema
        assert!(q.checks.enabled);
        assert!(q.checks.row_count.enabled());
        assert_eq!(q.checks.custom.len(), 1);
        assert_eq!(q.execution.concurrency, ConcurrencyMode::Fixed(2));
    }

    // --- Phase 1+2: unified check surface + severity ---

    #[test]
    fn test_parse_quality_pipeline_with_assertions() {
        let toml_str = r#"
[adapter.db]
type = "duckdb"
path = "poc.duckdb"

[pipeline.nightly_dq]
type = "quality"

[pipeline.nightly_dq.target]
adapter = "db"

[[pipeline.nightly_dq.tables]]
catalog = "poc"
schema = "staging"
table = "orders"

[pipeline.nightly_dq.checks]
enabled = true
row_count = true

[[pipeline.nightly_dq.checks.assertions]]
table = "orders"
type = "not_null"
column = "customer_id"

[[pipeline.nightly_dq.checks.assertions]]
name = "orders_status_allowed"
table = "orders"
type = "accepted_values"
column = "status"
values = ["pending", "shipped"]
severity = "warning"

[[pipeline.nightly_dq.checks.assertions]]
table = "orders"
type = "expression"
expression = "total >= 0"
"#;
        let config: RockyConfig = toml::from_str(toml_str).unwrap();
        let q = config.pipelines["nightly_dq"].as_quality().unwrap();
        assert_eq!(q.checks.assertions.len(), 3);
        assert_eq!(q.checks.assertions[0].table, "orders");
        assert!(q.checks.assertions[0].name.is_none());
        assert!(matches!(
            q.checks.assertions[0].test.test_type,
            crate::tests::TestType::NotNull
        ));
        assert_eq!(
            q.checks.assertions[1].name.as_deref(),
            Some("orders_status_allowed")
        );
        assert_eq!(
            q.checks.assertions[1].test.severity,
            crate::tests::TestSeverity::Warning
        );
        assert!(matches!(
            q.checks.assertions[2].test.test_type,
            crate::tests::TestType::Expression { .. }
        ));
    }

    #[test]
    fn test_aggregate_check_toggle_bool_legacy() {
        let toml_str = r#"
[adapter.db]
type = "duckdb"
path = "p"

[pipeline.q]
type = "quality"

[pipeline.q.target]
adapter = "db"

[[pipeline.q.tables]]
catalog = "c"
schema = "s"

[pipeline.q.checks]
enabled = true
row_count = true
column_match = false
"#;
        let config: RockyConfig = toml::from_str(toml_str).unwrap();
        let q = config.pipelines["q"].as_quality().unwrap();
        assert!(q.checks.row_count.enabled());
        assert_eq!(
            q.checks.row_count.severity(),
            crate::tests::TestSeverity::Error
        );
        assert!(!q.checks.column_match.enabled());
    }

    #[test]
    fn test_aggregate_check_toggle_detailed() {
        let toml_str = r#"
[adapter.db]
type = "duckdb"
path = "p"

[pipeline.q]
type = "quality"

[pipeline.q.target]
adapter = "db"

[[pipeline.q.tables]]
catalog = "c"
schema = "s"

[pipeline.q.checks]
enabled = true

[pipeline.q.checks.row_count]
enabled = true
severity = "warning"
"#;
        let config: RockyConfig = toml::from_str(toml_str).unwrap();
        let q = config.pipelines["q"].as_quality().unwrap();
        assert!(q.checks.row_count.enabled());
        assert_eq!(
            q.checks.row_count.severity(),
            crate::tests::TestSeverity::Warning
        );
    }

    /// All three separator sources are refused at config load, so `rocky
    /// validate` names the field instead of the operator finding out mid-run
    /// (#1934).
    #[test]
    fn a_separator_outside_the_allowed_set_is_refused_at_config_load() {
        let cfg =
            |sep: &str, target_sep: &str, schema_template: &str, value: &str| -> RockyConfig {
                let toml_str = format!(
                    r#"
[adapter.default]
type = "duckdb"
path = "/tmp/x.duckdb"

[pipeline.bronze]
type = "replication"
metadata_columns = [
    {{ name = "_regions", type = "VARCHAR", value = "{value}" }}
]

[pipeline.bronze.source]
catalog = "raw_catalog"

[pipeline.bronze.source.schema_pattern]
prefix = "src__"
separator = "{sep}"
components = ["tenant", "regions...", "source"]

[pipeline.bronze.target]
catalog_template = "wh"
schema_template = "{schema_template}"
separator = "{target_sep}"
"#
                );
                toml::from_str(&toml_str).expect("the fixture must parse")
            };

        // Controls: the separators this repo and its docs actually use.
        for sep in ["__", "_", "-", "."] {
            let errors = validate_separators(&cfg(sep, sep, "raw__{regions}", "'{regions}'"));
            assert!(errors.is_empty(), "{sep:?} must be accepted: {errors:?}");
        }

        // Source 1: the pattern separator.
        let errors = validate_separators(&cfg("'", "__", "raw__{regions}", "'{regions}'"));
        assert!(
            matches!(
                errors.as_slice(),
                [ConfigError::UnsafeSeparator { field, separator, .. }]
                    if field == "source.schema_pattern.separator" && separator == "'"
            ),
            "got {errors:?}"
        );

        // Source 2: the target separator.
        let errors = validate_separators(&cfg("__", " | ", "raw__{regions}", "'{regions}'"));
        assert!(
            matches!(
                errors.as_slice(),
                [ConfigError::UnsafeSeparator { field, separator, .. }]
                    if field == "target.separator" && separator == " | "
            ),
            "got {errors:?}"
        );

        // Source 3: an inline pin, in each template that can carry one.
        let errors = validate_separators(&cfg("__", "__", "raw__{regions:'}", "'{regions}'"));
        assert!(
            matches!(
                errors.as_slice(),
                [ConfigError::UnsafeSeparator { field, .. }] if field == "target.schema_template"
            ),
            "got {errors:?}"
        );
        let errors = validate_separators(&cfg("__", "__", "raw__{regions}", "'{regions: }'"));
        assert!(
            matches!(
                errors.as_slice(),
                [ConfigError::UnsafeSeparator { field, separator, .. }]
                    if field == "metadata_columns[].value" && separator == " "
            ),
            "got {errors:?}"
        );

        // The registry runs it, so a bad separator fails the LOAD.
        assert!(
            CONFIG_VALIDATORS
                .iter()
                .any(|v| !v(&cfg("'", "__", "raw__{regions}", "'{regions}'")).is_empty()),
            "validate_separators must be registered in CONFIG_VALIDATORS"
        );
    }

    /// A `metadata_columns[].value` is spliced raw into `CAST(... AS ...)`.
    /// Only a parseable expression over allowlisted scalar functions is
    /// accepted (#1874).
    #[test]
    fn a_metadata_column_value_off_the_function_allowlist_is_refused() {
        let cfg_with = |value: &str| -> RockyConfig {
            let toml_str = format!(
                r#"
[adapter.default]
type = "duckdb"
path = "/tmp/x.duckdb"

[pipeline.bronze]
type = "replication"
metadata_columns = [
    {{ name = "_loaded_by", type = "VARCHAR", value = "{value}" }}
]

[pipeline.bronze.source]
catalog = "raw_catalog"

[pipeline.bronze.source.schema_pattern]
prefix = "src__"
separator = "__"
components = ["source"]

[pipeline.bronze.target]
catalog_template = "wh"
schema_template = "raw__{{source}}"
"#
            );
            toml::from_str(&toml_str).expect("the fixture must parse")
        };

        // Values an operator legitimately writes, including a template whose
        // placeholder is resolved later from schema identifiers. This list is
        // also the accepted-examples block on the `[pipeline.NAME]` reference
        // page, so a change here has to change that page too.
        for ok in [
            "NULL",
            "'rocky'",
            "1",
            "CURRENT_TIMESTAMP",
            "current_timestamp()",
            "CAST('x' AS VARCHAR)",
            "'{source}'",
            "CONCAT('{tenant}', '_', '{source}')",
        ] {
            let errors = validate_metadata_columns(&cfg_with(ok));
            assert!(errors.is_empty(), "{ok} must be accepted: {errors:?}");
        }

        // An UNQUOTED placeholder. The reference page tells operators to quote
        // them and says the refusal is a PARSE failure, so pin the reason and
        // not only the refusal.
        let errors = validate_metadata_columns(&cfg_with("{tenant}"));
        assert!(
            matches!(
                errors.as_slice(),
                [ConfigError::MetadataColumnValueRefused { reason, .. }]
                    if reason.expose().contains("does not parse as a single SQL expression")
            ),
            "an unquoted placeholder must be refused as unparseable, got {errors:?}"
        );
        // The advice beside that refusal describes THIS field (#1959). The
        // validator is shared with `[checks.assertions]`, whose advice says
        // "one boolean expression"; a metadata column value is a scalar, and
        // the accepted list above has no boolean in it.
        let [ConfigError::MetadataColumnValueRefused { reason, .. }] = errors.as_slice() else {
            unreachable!("pinned by the assertion above");
        };
        assert!(
            reason
                .expose()
                .contains("A metadata column value is one scalar expression")
                && !reason.expose().contains("boolean"),
            "the refusal must explain a column value, not a check: {reason}"
        );

        // An off-allowlist function. The name is ordinary on purpose: the rule
        // is "not on the allowlist", not "looks dangerous".
        let errors = validate_metadata_columns(&cfg_with("my_udf(1)"));
        assert!(
            matches!(
                errors.as_slice(),
                [ConfigError::MetadataColumnValueRefused { pipeline, column, .. }]
                    if pipeline == "bronze" && column == "_loaded_by"
            ),
            "got {errors:?}"
        );

        // The registry runs it, so a bad value fails the LOAD, not just this
        // function. That is the wire the fix depends on.
        assert!(
            CONFIG_VALIDATORS
                .iter()
                .any(|v| !v(&cfg_with("my_udf(1)")).is_empty()),
            "validate_metadata_columns must be registered in CONFIG_VALIDATORS"
        );
    }

    #[test]
    fn test_fail_on_error_defaults_true() {
        let toml_str = r#"
[adapter.db]
type = "duckdb"
path = "p"

[pipeline.q]
type = "quality"

[pipeline.q.target]
adapter = "db"

[[pipeline.q.tables]]
catalog = "c"
schema = "s"

[pipeline.q.checks]
enabled = true
"#;
        let config: RockyConfig = toml::from_str(toml_str).unwrap();
        let q = config.pipelines["q"].as_quality().unwrap();
        assert!(q.checks.fail_on_error);
    }

    #[test]
    fn test_fail_on_error_false_escape_hatch() {
        let toml_str = r#"
[adapter.db]
type = "duckdb"
path = "p"

[pipeline.q]
type = "quality"

[pipeline.q.target]
adapter = "db"

[[pipeline.q.tables]]
catalog = "c"
schema = "s"

[pipeline.q.checks]
enabled = true
fail_on_error = false
"#;
        let config: RockyConfig = toml::from_str(toml_str).unwrap();
        let q = config.pipelines["q"].as_quality().unwrap();
        assert!(!q.checks.fail_on_error);
    }

    // --- Snapshot pipeline tests ---

    #[test]
    fn test_parse_snapshot_pipeline() {
        let toml_str = r#"
[adapter.db]
type = "duckdb"

[pipeline.customer_history]
type = "snapshot"
unique_key = ["customer_id"]
updated_at = "updated_at"
invalidate_hard_deletes = true

[pipeline.customer_history.source]
adapter = "db"
catalog = "raw"
schema = "shopify"
table = "customers"

[pipeline.customer_history.target]
adapter = "db"
catalog = "warehouse"
schema = "scd"
table = "customers_history"

[pipeline.customer_history.target.governance]
auto_create_schemas = true

[pipeline.customer_history.execution]
concurrency = 1
"#;
        let config: RockyConfig = toml::from_str(toml_str).unwrap();
        let pc = &config.pipelines["customer_history"];
        assert_eq!(pc.pipeline_type_str(), "snapshot");

        let s = pc.as_snapshot().unwrap();
        assert_eq!(s.unique_key, vec!["customer_id"]);
        assert_eq!(s.updated_at, "updated_at");
        assert!(s.invalidate_hard_deletes);
        assert_eq!(s.source.catalog, "raw");
        assert_eq!(s.source.table, "customers");
        assert_eq!(s.target.catalog, "warehouse");
        assert_eq!(s.target.table, "customers_history");
        assert!(s.target.governance.auto_create_schemas);
        assert_eq!(s.execution.concurrency, ConcurrencyMode::Fixed(1));
    }

    // --- Pipeline chaining (depends_on) tests ---

    #[test]
    fn test_pipeline_depends_on() {
        let toml_str = r#"
[adapter.db]
type = "duckdb"

[pipeline.raw]
type = "replication"
strategy = "full_refresh"

[pipeline.raw.source]
adapter = "db"
[pipeline.raw.source.schema_pattern]
prefix = "raw__"
separator = "__"
components = ["source"]

[pipeline.raw.target]
adapter = "db"
catalog_template = "main"
schema_template = "staging__{source}"

[pipeline.silver]
type = "transformation"
depends_on = ["raw"]

[pipeline.silver.target]
adapter = "db"

[pipeline.gold]
type = "transformation"
models = "models/gold/**"
depends_on = ["silver"]

[pipeline.gold.target]
adapter = "db"
"#;
        let config: RockyConfig = toml::from_str(toml_str).unwrap();
        assert_eq!(config.pipelines.len(), 3);

        let raw = &config.pipelines["raw"];
        assert!(raw.depends_on().is_empty());

        let silver = &config.pipelines["silver"];
        assert_eq!(silver.depends_on(), &["raw"]);

        let gold = &config.pipelines["gold"];
        assert_eq!(gold.depends_on(), &["silver"]);
    }

    #[test]
    fn test_all_four_pipeline_types() {
        let toml_str = r#"
[adapter.db]
type = "duckdb"

[pipeline.ingest]
type = "replication"

[pipeline.ingest.source]
adapter = "db"
[pipeline.ingest.source.schema_pattern]
prefix = "raw__"
separator = "__"
components = ["source"]

[pipeline.ingest.target]
adapter = "db"
catalog_template = "main"
schema_template = "staging"

[pipeline.transform]
type = "transformation"
depends_on = ["ingest"]

[pipeline.transform.target]
adapter = "db"

[pipeline.validate]
type = "quality"
depends_on = ["transform"]

[pipeline.validate.target]
adapter = "db"

[[pipeline.validate.tables]]
catalog = "main"
schema = "staging"

[pipeline.validate.checks]
enabled = true
row_count = true

[pipeline.history]
type = "snapshot"
unique_key = ["id"]
updated_at = "modified_at"

[pipeline.history.source]
adapter = "db"
catalog = "main"
schema = "staging"
table = "customers"

[pipeline.history.target]
adapter = "db"
catalog = "main"
schema = "scd"
table = "customers_history"
"#;
        let config: RockyConfig = toml::from_str(toml_str).unwrap();
        assert_eq!(config.pipelines.len(), 4);
        assert_eq!(
            config.pipelines["ingest"].pipeline_type_str(),
            "replication"
        );
        assert_eq!(
            config.pipelines["transform"].pipeline_type_str(),
            "transformation"
        );
        assert_eq!(config.pipelines["validate"].pipeline_type_str(), "quality");
        assert_eq!(config.pipelines["history"].pipeline_type_str(), "snapshot");

        // All share target_adapter accessor
        for pc in config.pipelines.values() {
            assert_eq!(pc.target_adapter(), "db");
        }
    }

    // --- Load pipeline tests ---

    #[test]
    fn test_parse_load_pipeline() {
        let toml_str = r#"
[adapter.prod]
type = "databricks"
host = "h"
http_path = "/p"

[pipeline.load_data]
type = "load"
source_dir = "data/"
format = "csv"

[pipeline.load_data.target]
adapter = "prod"
catalog = "warehouse"
schema = "raw"

[pipeline.load_data.options]
batch_size = 5000
create_table = true
truncate_first = true
csv_delimiter = "\t"
csv_has_header = false

[pipeline.load_data.checks]
enabled = true
row_count = true

[pipeline.load_data.execution]
concurrency = 2
"#;
        let config: RockyConfig = toml::from_str(toml_str).unwrap();
        let pc = &config.pipelines["load_data"];
        assert_eq!(pc.pipeline_type_str(), "load");

        let l = pc.as_load().unwrap();
        assert_eq!(l.source_dir, "data/");
        assert_eq!(l.format, Some(LoadFileFormat::Csv));
        assert_eq!(l.target.adapter, "prod");
        assert_eq!(l.target.catalog, "warehouse");
        assert_eq!(l.target.schema, "raw");
        assert!(l.target.table.is_none());
        assert_eq!(l.options.batch_size, 5000);
        assert!(l.options.create_table);
        assert!(l.options.truncate_first);
        assert_eq!(l.options.csv_delimiter, "\t");
        assert!(!l.options.csv_has_header);
        assert!(l.checks.enabled);
        assert!(l.checks.row_count.enabled());
        assert_eq!(l.execution.concurrency, ConcurrencyMode::Fixed(2));
    }

    #[test]
    fn test_load_pipeline_defaults() {
        let toml_str = r#"
[adapter.db]
type = "duckdb"

[pipeline.ingest]
type = "load"
source_dir = "files/"

[pipeline.ingest.target]
adapter = "db"
catalog = "main"
schema = "staging"
"#;
        let config: RockyConfig = toml::from_str(toml_str).unwrap();
        let l = config.pipelines["ingest"].as_load().unwrap();
        assert_eq!(l.source_dir, "files/");
        assert!(l.format.is_none());
        assert_eq!(l.target.adapter, "db");
        assert!(l.target.table.is_none());
        // Options defaults
        assert_eq!(l.options.batch_size, 10_000);
        assert!(l.options.create_table);
        assert!(!l.options.truncate_first);
        assert_eq!(l.options.csv_delimiter, ",");
        assert!(l.options.csv_has_header);
        // Checks default to disabled
        assert!(!l.checks.enabled);
        assert_eq!(l.execution.concurrency, ConcurrencyMode::Adaptive);
    }

    #[test]
    fn test_load_pipeline_with_explicit_table() {
        let toml_str = r#"
[adapter.db]
type = "duckdb"

[pipeline.load_orders]
type = "load"
source_dir = "data/orders/"
format = "parquet"

[pipeline.load_orders.target]
adapter = "db"
catalog = "warehouse"
schema = "raw"
table = "orders"
"#;
        let config: RockyConfig = toml::from_str(toml_str).unwrap();
        let l = config.pipelines["load_orders"].as_load().unwrap();
        assert_eq!(l.format, Some(LoadFileFormat::Parquet));
        assert_eq!(l.target.table.as_deref(), Some("orders"));
    }

    #[test]
    fn test_load_pipeline_jsonlines_format() {
        let toml_str = r#"
[adapter.db]
type = "duckdb"

[pipeline.events]
type = "load"
source_dir = "logs/"
format = "json_lines"

[pipeline.events.target]
adapter = "db"
catalog = "analytics"
schema = "raw"
"#;
        let config: RockyConfig = toml::from_str(toml_str).unwrap();
        let l = config.pipelines["events"].as_load().unwrap();
        assert_eq!(l.format, Some(LoadFileFormat::JsonLines));
    }

    #[test]
    fn test_load_pipeline_depends_on() {
        let toml_str = r#"
[adapter.db]
type = "duckdb"

[pipeline.load_raw]
type = "load"
source_dir = "data/"

[pipeline.load_raw.target]
adapter = "db"
catalog = "main"
schema = "raw"

[pipeline.transform]
type = "transformation"
depends_on = ["load_raw"]

[pipeline.transform.target]
adapter = "db"
"#;
        let config: RockyConfig = toml::from_str(toml_str).unwrap();
        assert_eq!(config.pipelines["load_raw"].depends_on(), &[] as &[String]);
        assert_eq!(config.pipelines["transform"].depends_on(), &["load_raw"]);
    }

    #[test]
    fn test_load_file_format_display() {
        assert_eq!(LoadFileFormat::Csv.to_string(), "csv");
        assert_eq!(LoadFileFormat::Parquet.to_string(), "parquet");
        assert_eq!(LoadFileFormat::JsonLines.to_string(), "json_lines");
    }

    #[test]
    fn test_bare_load_pipeline_wraps_as_default() {
        let toml_str = r#"
[adapter]
type = "duckdb"

[pipeline]
type = "load"
source_dir = "data/"

[pipeline.target]
catalog = "main"
schema = "raw"
"#;
        let mut value: toml::Value = toml::from_str(toml_str).unwrap();
        normalize_toml_shorthands(&mut value);
        let config: RockyConfig = value.try_into().unwrap();
        assert_eq!(config.pipelines.len(), 1);
        assert!(config.pipelines.contains_key("default"));
        assert_eq!(config.pipelines["default"].pipeline_type_str(), "load");
    }

    #[test]
    fn test_all_five_pipeline_types_together() {
        let toml_str = r#"
[adapter.db]
type = "duckdb"

[pipeline.ingest]
type = "replication"

[pipeline.ingest.source]
adapter = "db"
[pipeline.ingest.source.schema_pattern]
prefix = "raw__"
separator = "__"
components = ["source"]

[pipeline.ingest.target]
adapter = "db"
catalog_template = "main"
schema_template = "staging"

[pipeline.load_files]
type = "load"
source_dir = "data/"

[pipeline.load_files.target]
adapter = "db"
catalog = "main"
schema = "raw"

[pipeline.transform]
type = "transformation"
depends_on = ["ingest", "load_files"]

[pipeline.transform.target]
adapter = "db"

[pipeline.validate]
type = "quality"
depends_on = ["transform"]

[pipeline.validate.target]
adapter = "db"

[[pipeline.validate.tables]]
catalog = "main"
schema = "staging"

[pipeline.validate.checks]
enabled = true
row_count = true

[pipeline.history]
type = "snapshot"
unique_key = ["id"]
updated_at = "modified_at"

[pipeline.history.source]
adapter = "db"
catalog = "main"
schema = "staging"
table = "customers"

[pipeline.history.target]
adapter = "db"
catalog = "main"
schema = "scd"
table = "customers_history"
"#;
        let config: RockyConfig = toml::from_str(toml_str).unwrap();
        assert_eq!(config.pipelines.len(), 5);
        assert_eq!(
            config.pipelines["ingest"].pipeline_type_str(),
            "replication"
        );
        assert_eq!(config.pipelines["load_files"].pipeline_type_str(), "load");
        assert_eq!(
            config.pipelines["transform"].pipeline_type_str(),
            "transformation"
        );
        assert_eq!(config.pipelines["validate"].pipeline_type_str(), "quality");
        assert_eq!(config.pipelines["history"].pipeline_type_str(), "snapshot");

        // All share target_adapter accessor
        for pc in config.pipelines.values() {
            assert_eq!(pc.target_adapter(), "db");
        }

        // Load-specific assertions
        let load = config.pipelines["load_files"].as_load().unwrap();
        assert_eq!(load.source_dir, "data/");
        assert_eq!(load.target.catalog, "main");
        assert_eq!(load.target.schema, "raw");
    }

    #[test]
    fn adapter_config_debug_hides_secrets() {
        let cfg = AdapterConfig {
            adapter_type: "databricks".into(),
            kind: None,
            host: Some("workspace.cloud.databricks.com".into()),
            http_path: Some("/sql/1.0/warehouses/abc".into()),
            token: Some(RedactedString::new("dapi_SUPER_SECRET_TOKEN".into())),
            client_id: Some("client_123".into()),
            client_secret: Some(RedactedString::new("oauth_SECRET_VALUE".into())),
            timeout_secs: Some(120),
            destination_id: None,
            api_key: Some(RedactedString::new("fivetran_KEY_SECRET".into())),
            api_secret: Some(RedactedString::new("fivetran_SECRET_VALUE".into())),
            account: None,
            warehouse: None,
            username: None,
            password: Some(RedactedString::new("db_PASSWORD_123".into())),
            oauth_token: Some(RedactedString::new("oauth_TOKEN_XYZ".into())),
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
            retry: RetryConfig::default(),
            cache: None,
            ratelimit: None,
            stampede: None,
            circuit_breaker: None,
            extra: crate::env_string::ExtraMap::new(),
        };

        let debug = format!("{cfg:?}");

        // Secrets must NOT appear in Debug output.
        assert!(
            !debug.contains("dapi_SUPER_SECRET_TOKEN"),
            "token leaked: {debug}"
        );
        assert!(
            !debug.contains("oauth_SECRET_VALUE"),
            "client_secret leaked: {debug}"
        );
        assert!(
            !debug.contains("fivetran_KEY_SECRET"),
            "api_key leaked: {debug}"
        );
        assert!(
            !debug.contains("fivetran_SECRET_VALUE"),
            "api_secret leaked: {debug}"
        );
        assert!(
            !debug.contains("db_PASSWORD_123"),
            "password leaked: {debug}"
        );
        assert!(
            !debug.contains("oauth_TOKEN_XYZ"),
            "oauth_token leaked: {debug}"
        );

        // Redaction placeholder must appear for each secret field.
        assert!(debug.contains("***"), "expected *** in debug output");

        // Non-secret fields must still be visible.
        assert!(
            debug.contains("workspace.cloud.databricks.com"),
            "host missing: {debug}"
        );
        assert!(debug.contains("client_123"), "client_id missing: {debug}");
    }

    // ---------------------------------------------------------------
    // AdapterConfig.extra — escape hatch for adapter-specific TOML keys
    // ---------------------------------------------------------------
    //
    // The `extra` field exists so out-of-tree adapters (e.g. rocky-trino
    // wanting `default_schema`, an arbitrary adapter wanting an
    // `x_trino_user`-style mandatory header value) can carry adapter-
    // specific config without the `deny_unknown_fields` guard rejecting
    // every such file. The tests below pin the contract:
    //
    // 1. Known top-level fields parse alongside `[extra]` content.
    // 2. Top-level typos are still rejected (deny_unknown_fields kept).
    // 3. `[extra]` accepts string / int / bool / table values
    //    (TOML scalars round-trip through serde_json::Value).
    // 4. Missing `[extra]` parses as an empty map (`#[serde(default)]`).
    // 5. Empty `extra` round-trips without leaking an empty TOML table.

    #[test]
    fn adapter_extra_carries_through_unknown_keys() {
        let toml_str = r#"
type = "trino"
host = "https://trino.example.com"
token = "jwt-token-here"

[extra]
default_schema = "analytics"
x_trino_user = "service-account"
"#;
        let cfg: AdapterConfig = toml::from_str(toml_str).expect("extra keys should parse");
        assert_eq!(cfg.adapter_type, "trino");
        assert_eq!(
            cfg.extra
                .expose()
                .get("default_schema")
                .and_then(serde_json::Value::as_str),
            Some("analytics"),
        );
        assert_eq!(
            cfg.extra
                .expose()
                .get("x_trino_user")
                .and_then(serde_json::Value::as_str),
            Some("service-account"),
        );
    }

    #[test]
    fn adapter_extra_does_not_disable_top_level_typo_detection() {
        // A typo at the top level must still be rejected — `extra` is the
        // *only* escape hatch, not a global pass-through.
        let toml_str = r#"
type = "trino"
host = "https://trino.example.com"
tooken = "this-is-a-typo"
"#;
        let result: Result<AdapterConfig, _> = toml::from_str(toml_str);
        assert!(
            result.is_err(),
            "top-level typos must still fail with deny_unknown_fields"
        );
    }

    #[test]
    fn adapter_extra_accepts_mixed_value_types() {
        let toml_str = r#"
type = "custom"

[extra]
str_key = "hello"
int_key = 42
bool_key = true
"#;
        let cfg: AdapterConfig = toml::from_str(toml_str).expect("mixed-type extra should parse");
        assert_eq!(
            cfg.extra
                .expose()
                .get("str_key")
                .and_then(serde_json::Value::as_str),
            Some("hello")
        );
        assert_eq!(
            cfg.extra
                .expose()
                .get("int_key")
                .and_then(serde_json::Value::as_i64),
            Some(42)
        );
        assert_eq!(
            cfg.extra
                .expose()
                .get("bool_key")
                .and_then(serde_json::Value::as_bool),
            Some(true)
        );
    }

    #[test]
    fn adapter_extra_accepts_nested_table() {
        // Nested tables under [extra] flow through as JSON objects, so
        // adapters can carry structured config (auth profiles, region
        // maps, etc.) without inventing a top-level key per shape.
        let toml_str = r#"
type = "custom"

[extra.auth]
mode = "jwt"
issuer = "https://idp.example.com"
"#;
        let cfg: AdapterConfig = toml::from_str(toml_str).expect("nested table should parse");
        let auth = cfg
            .extra
            .expose()
            .get("auth")
            .expect("auth sub-table present");
        assert_eq!(
            auth.get("mode").and_then(serde_json::Value::as_str),
            Some("jwt")
        );
        assert_eq!(
            auth.get("issuer").and_then(serde_json::Value::as_str),
            Some("https://idp.example.com")
        );
    }

    /// #1919: a resolved `${VAR}` in `extra` prints as its name in `Debug` and
    /// JSON, while the adapters still read the plaintext.
    #[test]
    fn adapter_extra_prints_resolved_values_as_names() {
        let keyfile = "/secrets/ROCKY-CFG-EXTRA-keyfile-3d9f.json";
        crate::secret_registry::register_substitution("ROCKY_CFG_EXTRA_KEYFILE", keyfile);
        let toml_str = format!("type = \"bigquery\"\n\n[extra]\nkeyfile = \"{keyfile}\"\n");
        let cfg: AdapterConfig = toml::from_str(&toml_str).unwrap();
        for printed in [format!("{cfg:?}"), serde_json::to_string(&cfg).unwrap()] {
            assert!(!printed.contains(keyfile), "leaked: {printed}");
            assert!(printed.contains("${ROCKY_CFG_EXTRA_KEYFILE}"), "{printed}");
        }
        assert_eq!(
            cfg.extra.expose().get("keyfile").and_then(|v| v.as_str()),
            Some(keyfile)
        );
    }

    #[test]
    fn adapter_extra_defaults_to_empty_when_absent() {
        let toml_str = r#"
type = "duckdb"
path = ":memory:"
"#;
        let cfg: AdapterConfig =
            toml::from_str(toml_str).expect("config without extra should parse");
        assert!(cfg.extra.is_empty());
    }

    #[test]
    fn adapter_extra_skips_serializing_when_empty() {
        // skip_serializing_if must hold: an empty `extra` should not appear
        // in JSON-serialized output, so plan/config snapshots stay tight
        // and existing fixtures aren't perturbed.
        let cfg: AdapterConfig = toml::from_str(
            r#"
type = "duckdb"
path = ":memory:"
"#,
        )
        .unwrap();
        let json = serde_json::to_string(&cfg).unwrap();
        assert!(
            !json.contains("\"extra\""),
            "empty extra leaked into JSON: {json}"
        );
    }

    /// Integration guard for the `ReplicationPlan.config_snapshot` leak
    /// path: a `RockyConfig` containing populated `AdapterConfig`
    /// credentials must serialize through `serde_json::to_value` with
    /// every secret replaced by `"***"`. This is the same code path
    /// `rocky-cli/src/commands/plan.rs:build_and_persist_replication_plan`
    /// takes when snapshotting config into the plan payload — without
    /// the default-redact `Serialize` impl on `RedactedString`, the
    /// snapshot would embed cleartext credentials into orchestrator-
    /// visible JSON.
    #[test]
    fn rocky_config_serde_json_redacts_adapter_secrets() {
        let cfg = parse(
            r#"
[adapter.dbx]
type = "databricks"
host = "workspace.cloud.databricks.com"
http_path = "/sql/1.0/warehouses/abc"
token = "dapi_SUPER_SECRET_TOKEN"
client_id = "client_123"
client_secret = "oauth_SECRET_VALUE"

[adapter.fv]
type = "fivetran"
kind = "discovery"
destination_id = "d1"
api_key = "fivetran_KEY_SECRET"
api_secret = "fivetran_SECRET_VALUE"

[adapter.sf]
type = "snowflake"
account = "acct"
warehouse = "wh"
database = "db"
username = "u"
password = "db_PASSWORD_123"
oauth_token = "oauth_TOKEN_XYZ"
pat = "pat_LEAKED_HERE"
"#,
        );

        let serialized =
            serde_json::to_string(&cfg).expect("RockyConfig must serialize via serde_json");

        // None of the cleartext secrets may appear anywhere in the
        // snapshot.
        for cleartext in [
            "dapi_SUPER_SECRET_TOKEN",
            "oauth_SECRET_VALUE",
            "fivetran_KEY_SECRET",
            "fivetran_SECRET_VALUE",
            "db_PASSWORD_123",
            "oauth_TOKEN_XYZ",
            "pat_LEAKED_HERE",
        ] {
            assert!(
                !serialized.contains(cleartext),
                "{cleartext} leaked into serde_json output: {serialized}"
            );
        }
        // Redaction placeholder must appear in the snapshot.
        assert!(serialized.contains("***"), "missing *** in {serialized}");
        // Non-secret fields still serialize normally.
        assert!(
            serialized.contains("workspace.cloud.databricks.com"),
            "host missing from snapshot"
        );
        assert!(
            serialized.contains("client_123"),
            "client_id missing from snapshot"
        );
    }

    /// Companion guard for the `config_snapshot` leak: a populated
    /// `[state].valkey_url` (which may embed a redis password) must serialize
    /// to `"***"` through the same `serde_json` path `rocky plan` snapshots
    /// into the replication plan. Regression for the field being a plain
    /// `String` outside the redaction model — that left the credential
    /// cleartext in the on-disk plan file and in `Debug` output.
    #[test]
    fn rocky_config_serde_json_redacts_state_valkey_url() {
        let cfg = parse(
            r#"
[adapter.default]
type = "duckdb"
path = ":memory:"

[state]
backend = "valkey"
valkey_url = "rediss://default:VALKEY_PASSWORD_SECRET@valkey.example:6379"
"#,
        );

        let serialized =
            serde_json::to_string(&cfg).expect("RockyConfig must serialize via serde_json");
        assert!(
            !serialized.contains("VALKEY_PASSWORD_SECRET"),
            "state.valkey_url password leaked into serde_json output: {serialized}"
        );
        assert!(serialized.contains("***"), "missing *** in {serialized}");

        // Debug must also redact (StateConfig derives Debug).
        let dbg = format!("{:?}", cfg.state);
        assert!(
            !dbg.contains("VALKEY_PASSWORD_SECRET"),
            "state.valkey_url password leaked into Debug: {dbg}"
        );
    }

    // --- Config deprecation framework tests ---

    /// Helper: temporarily override DEPRECATED_KEYS for testing by calling
    /// the internal apply_deprecations_with_registry function.
    fn apply_test_deprecations(
        value: &mut toml::Value,
        registry: &[DeprecatedKey],
    ) -> Vec<DeprecationWarning> {
        let mut warnings = Vec::new();

        let Some(root) = value.as_table_mut() else {
            return warnings;
        };

        for dep in registry {
            let old_segments: Vec<&str> = dep.old_key.split('.').collect();
            let new_segments: Vec<&str> = dep.new_key.split('.').collect();

            if old_segments.is_empty() || new_segments.is_empty() {
                continue;
            }

            let old_leaf = old_segments[old_segments.len() - 1];
            let new_leaf = new_segments[new_segments.len() - 1];
            let parent_path = &old_segments[..old_segments.len() - 1];

            let Some(parent) = navigate_to_table_mut(root, parent_path) else {
                continue;
            };

            let Some(old_value) = parent.remove(old_leaf) else {
                continue;
            };

            let warning = DeprecationWarning {
                old_key: dep.old_key.to_string(),
                new_key: dep.new_key.to_string(),
                since_version: dep.since_version.to_string(),
                message: dep.message.to_string(),
            };

            if !parent.contains_key(new_leaf) {
                parent.insert(new_leaf.to_string(), old_value);
            }

            warnings.push(warning);
        }

        warnings
    }

    #[test]
    fn test_deprecation_remaps_old_key_to_new() {
        let registry = [DeprecatedKey {
            old_key: "state.type",
            new_key: "state.backend",
            since_version: "1.1.0",
            message: "Rename 'type' to 'backend' in the [state] section.",
        }];

        let toml_str = r#"
[state]
type = "s3"
"#;
        let mut value: toml::Value = toml::from_str(toml_str).unwrap();
        let warnings = apply_test_deprecations(&mut value, &registry);

        assert_eq!(warnings.len(), 1);
        assert_eq!(warnings[0].old_key, "state.type");
        assert_eq!(warnings[0].new_key, "state.backend");
        assert_eq!(warnings[0].since_version, "1.1.0");

        // The value should have been remapped
        let state = value
            .as_table()
            .unwrap()
            .get("state")
            .unwrap()
            .as_table()
            .unwrap();
        assert!(state.get("type").is_none(), "old key should be removed");
        assert_eq!(
            state.get("backend").unwrap().as_str().unwrap(),
            "s3",
            "value should be remapped to new key"
        );
    }

    #[test]
    fn test_deprecation_new_key_takes_precedence() {
        let registry = [DeprecatedKey {
            old_key: "state.type",
            new_key: "state.backend",
            since_version: "1.1.0",
            message: "Rename 'type' to 'backend'.",
        }];

        let toml_str = r#"
[state]
type = "old_value"
backend = "new_value"
"#;
        let mut value: toml::Value = toml::from_str(toml_str).unwrap();
        let warnings = apply_test_deprecations(&mut value, &registry);

        // Should still warn about the deprecated key
        assert_eq!(warnings.len(), 1);

        // But the new key's value should take precedence
        let state = value
            .as_table()
            .unwrap()
            .get("state")
            .unwrap()
            .as_table()
            .unwrap();
        assert!(state.get("type").is_none(), "old key should be removed");
        assert_eq!(
            state.get("backend").unwrap().as_str().unwrap(),
            "new_value",
            "new key value should take precedence"
        );
    }

    #[test]
    fn test_no_deprecation_warnings_when_no_deprecated_keys() {
        let registry = [DeprecatedKey {
            old_key: "state.type",
            new_key: "state.backend",
            since_version: "1.1.0",
            message: "Rename 'type' to 'backend'.",
        }];

        let toml_str = r#"
[state]
backend = "local"
"#;
        let mut value: toml::Value = toml::from_str(toml_str).unwrap();
        let warnings = apply_test_deprecations(&mut value, &registry);

        assert!(
            warnings.is_empty(),
            "no warnings when no deprecated keys are present"
        );
    }

    #[test]
    fn test_empty_deprecation_registry() {
        let registry: [DeprecatedKey; 0] = [];

        let toml_str = r#"
[state]
backend = "local"
"#;
        let mut value: toml::Value = toml::from_str(toml_str).unwrap();
        let warnings = apply_test_deprecations(&mut value, &registry);

        assert!(
            warnings.is_empty(),
            "empty registry should produce no warnings"
        );
    }

    #[test]
    fn test_deprecation_with_nested_keys() {
        let registry = [DeprecatedKey {
            old_key: "pipeline.my_pipe.source.dest_id",
            new_key: "pipeline.my_pipe.source.destination_id",
            since_version: "1.2.0",
            message: "Use 'destination_id' instead of 'dest_id'.",
        }];

        let toml_str = r#"
[pipeline.my_pipe.source]
dest_id = "dest_123"
"#;
        let mut value: toml::Value = toml::from_str(toml_str).unwrap();
        let warnings = apply_test_deprecations(&mut value, &registry);

        assert_eq!(warnings.len(), 1);
        assert_eq!(warnings[0].old_key, "pipeline.my_pipe.source.dest_id");

        let source = value
            .as_table()
            .unwrap()
            .get("pipeline")
            .unwrap()
            .as_table()
            .unwrap()
            .get("my_pipe")
            .unwrap()
            .as_table()
            .unwrap()
            .get("source")
            .unwrap()
            .as_table()
            .unwrap();
        assert!(source.get("dest_id").is_none());
        assert_eq!(
            source.get("destination_id").unwrap().as_str().unwrap(),
            "dest_123"
        );
    }

    #[test]
    fn test_deprecation_missing_parent_path_is_noop() {
        let registry = [DeprecatedKey {
            old_key: "nonexistent.section.old_key",
            new_key: "nonexistent.section.new_key",
            since_version: "1.0.0",
            message: "Test.",
        }];

        let toml_str = r#"
[state]
backend = "local"
"#;
        let mut value: toml::Value = toml::from_str(toml_str).unwrap();
        let warnings = apply_test_deprecations(&mut value, &registry);

        assert!(
            warnings.is_empty(),
            "missing parent path should be silently skipped"
        );
    }

    #[test]
    fn test_deprecation_top_level_key() {
        let registry = [DeprecatedKey {
            old_key: "old_top_level",
            new_key: "new_top_level",
            since_version: "1.3.0",
            message: "Renamed top-level key.",
        }];

        let toml_str = r#"
old_top_level = "value"
"#;
        let mut value: toml::Value = toml::from_str(toml_str).unwrap();
        let warnings = apply_test_deprecations(&mut value, &registry);

        assert_eq!(warnings.len(), 1);
        let root = value.as_table().unwrap();
        assert!(root.get("old_top_level").is_none());
        assert_eq!(
            root.get("new_top_level").unwrap().as_str().unwrap(),
            "value"
        );
    }

    #[test]
    fn test_deprecation_multiple_keys() {
        let registry = [
            DeprecatedKey {
                old_key: "state.type",
                new_key: "state.backend",
                since_version: "1.1.0",
                message: "Rename 'type' to 'backend'.",
            },
            DeprecatedKey {
                old_key: "cost.compute_cost",
                new_key: "cost.compute_cost_per_dbu",
                since_version: "1.2.0",
                message: "Use 'compute_cost_per_dbu'.",
            },
        ];

        let toml_str = r#"
[state]
type = "s3"

[cost]
compute_cost = 0.55
"#;
        let mut value: toml::Value = toml::from_str(toml_str).unwrap();
        let warnings = apply_test_deprecations(&mut value, &registry);

        assert_eq!(warnings.len(), 2);
        assert_eq!(warnings[0].old_key, "state.type");
        assert_eq!(warnings[1].old_key, "cost.compute_cost");

        let state = value
            .as_table()
            .unwrap()
            .get("state")
            .unwrap()
            .as_table()
            .unwrap();
        assert_eq!(state.get("backend").unwrap().as_str().unwrap(), "s3");

        let cost = value
            .as_table()
            .unwrap()
            .get("cost")
            .unwrap()
            .as_table()
            .unwrap();
        assert!(
            (cost
                .get("compute_cost_per_dbu")
                .unwrap()
                .as_float()
                .unwrap()
                - 0.55)
                .abs()
                < f64::EPSILON
        );
    }

    #[test]
    fn test_current_deprecated_keys_registry_works() {
        // Verifies that the actual DEPRECATED_KEYS constant (currently empty)
        // doesn't cause errors when applied to a valid config.
        let toml_str = r#"
[adapter.db]
type = "duckdb"

[pipeline.p1]
type = "replication"

[pipeline.p1.source]
adapter = "db"
[pipeline.p1.source.schema_pattern]
prefix = "raw__"
separator = "__"
components = ["source"]

[pipeline.p1.target]
adapter = "db"
catalog_template = "main"
schema_template = "staging"
"#;
        let mut value: toml::Value = toml::from_str(toml_str).unwrap();
        let warnings = apply_deprecations(&mut value);
        assert!(warnings.is_empty());

        // Config should still parse correctly
        normalize_toml_shorthands(&mut value);
        let config: RockyConfig = value.try_into().unwrap();
        assert_eq!(config.pipelines.len(), 1);
    }

    #[test]
    fn test_check_config_deprecations_fn() {
        // The public check_config_deprecations function should work on raw TOML
        // and return warnings without modifying the caller's state.
        let toml_str = r#"
[adapter.db]
type = "duckdb"

[pipeline.p1]
type = "replication"

[pipeline.p1.source]
adapter = "db"
[pipeline.p1.source.schema_pattern]
prefix = "raw__"
separator = "__"
components = ["source"]

[pipeline.p1.target]
adapter = "db"
catalog_template = "main"
schema_template = "staging"
"#;
        let warnings = check_config_deprecations(toml_str).unwrap();
        assert!(warnings.is_empty());
    }

    #[test]
    fn test_execution_config_defaults_adaptive() {
        let cfg = ExecutionConfig::default();
        assert_eq!(cfg.concurrency, ConcurrencyMode::Adaptive);
        assert!(cfg.concurrency.is_adaptive());
        assert_eq!(cfg.concurrency.max_concurrency(), 32);
    }

    #[test]
    fn test_execution_config_adaptive_from_toml() {
        let toml_str = r#"
concurrency = "adaptive"
"#;
        let cfg: ExecutionConfig = toml::from_str(toml_str).unwrap();
        assert!(cfg.concurrency.is_adaptive());
        assert_eq!(cfg.concurrency.max_concurrency(), 32);
    }

    #[test]
    fn test_execution_config_fixed_from_toml() {
        let toml_str = r#"
concurrency = 8
"#;
        let cfg: ExecutionConfig = toml::from_str(toml_str).unwrap();
        assert!(!cfg.concurrency.is_adaptive());
        assert_eq!(cfg.concurrency, ConcurrencyMode::Fixed(8));
        assert_eq!(cfg.concurrency.max_concurrency(), 8);
    }

    #[test]
    fn test_execution_config_serial_from_toml() {
        let toml_str = r#"
concurrency = 1
"#;
        let cfg: ExecutionConfig = toml::from_str(toml_str).unwrap();
        assert_eq!(cfg.concurrency, ConcurrencyMode::Fixed(1));
        assert_eq!(cfg.concurrency.max_concurrency(), 1);
    }

    #[test]
    fn test_execution_config_zero_clamped_to_one() {
        let toml_str = r#"
concurrency = 0
"#;
        let cfg: ExecutionConfig = toml::from_str(toml_str).unwrap();
        assert_eq!(cfg.concurrency, ConcurrencyMode::Fixed(1));
        assert_eq!(cfg.concurrency.max_concurrency(), 1);
    }

    #[test]
    fn test_execution_config_omitted_defaults_to_adaptive() {
        // Omitting concurrency entirely defaults to adaptive
        let toml_str = r#"
fail_fast = true
"#;
        let cfg: ExecutionConfig = toml::from_str(toml_str).unwrap();
        assert!(cfg.concurrency.is_adaptive());
    }

    #[test]
    fn test_execution_config_invalid_string_errors() {
        let toml_str = r#"
concurrency = "turbo"
"#;
        let result: Result<ExecutionConfig, _> = toml::from_str(toml_str);
        assert!(result.is_err());
    }

    #[test]
    fn test_concurrency_mode_display() {
        assert_eq!(ConcurrencyMode::Adaptive.to_string(), "adaptive");
        assert_eq!(ConcurrencyMode::Fixed(8).to_string(), "8");
    }

    #[test]
    fn test_concurrency_mode_roundtrip() {
        // Adaptive roundtrip
        let adaptive = ConcurrencyMode::Adaptive;
        let json = serde_json::to_string(&adaptive).unwrap();
        assert_eq!(json, r#""adaptive""#);

        // Fixed roundtrip
        let fixed = ConcurrencyMode::Fixed(16);
        let json = serde_json::to_string(&fixed).unwrap();
        assert_eq!(json, "16");
    }

    #[test]
    fn configured_explicit_kinds_reports_only_opt_in_checks() {
        use crate::checks::CheckKind;

        // An empty/default checks block opts into nothing — row_count and
        // column_match toggles and the always-defaulted anomaly threshold are
        // not "explicitly configured", so the inert lint never fires on them.
        assert!(
            ChecksConfig::default()
                .configured_explicit_kinds()
                .is_empty()
        );

        let cfg: ChecksConfig = toml::from_str(
            r#"
null_rate = { columns = ["a"], threshold = 0.1 }
freshness = { threshold_seconds = 3600 }

[[custom]]
name = "c"
sql = "SELECT 1"
threshold = 1
"#,
        )
        .unwrap();
        let kinds = cfg.configured_explicit_kinds();
        assert!(kinds.contains(&CheckKind::NullRate));
        assert!(kinds.contains(&CheckKind::Freshness));
        assert!(kinds.contains(&CheckKind::Custom));
        assert!(!kinds.contains(&CheckKind::RowCount));
        assert!(!kinds.contains(&CheckKind::Anomaly));
    }

    // -- Budget ------------------------------------------------------------

    #[test]
    fn budget_defaults_are_unset() {
        let cfg = BudgetConfig::default();
        assert!(cfg.is_unset());
        assert_eq!(cfg.on_breach, BudgetBreachAction::Warn);
    }

    #[test]
    fn budget_parses_from_toml() {
        let toml_str = r#"
max_usd = 25.0
max_duration_ms = 900000
max_bytes_scanned = 1099511627776
on_breach = "error"
"#;
        let cfg: BudgetConfig = toml::from_str(toml_str).unwrap();
        assert_eq!(cfg.max_usd, Some(25.0));
        assert_eq!(cfg.max_duration_ms, Some(900_000));
        assert_eq!(cfg.max_bytes_scanned, Some(1_099_511_627_776));
        assert_eq!(cfg.on_breach, BudgetBreachAction::Error);
    }

    #[test]
    fn budget_rejects_unknown_fields() {
        let toml_str = r#"
max_usd = 10.0
max_rows = 1000000
"#;
        let result: Result<BudgetConfig, _> = toml::from_str(toml_str);
        assert!(result.is_err(), "unknown fields must be rejected");
    }

    #[test]
    fn budget_check_breaches_empty_when_under_limits() {
        let cfg = BudgetConfig {
            max_usd: Some(10.0),
            max_duration_ms: Some(60_000),
            max_bytes_scanned: Some(1_000_000),
            on_breach: BudgetBreachAction::Warn,
        };
        assert!(
            cfg.check_breaches(Some(9.0), 30_000, Some(500_000))
                .is_empty()
        );
    }

    #[test]
    fn budget_check_breaches_flags_usd_over() {
        let cfg = BudgetConfig {
            max_usd: Some(10.0),
            max_duration_ms: None,
            max_bytes_scanned: None,
            on_breach: BudgetBreachAction::Error,
        };
        let breaches = cfg.check_breaches(Some(15.0), 0, None);
        assert_eq!(breaches.len(), 1);
        assert_eq!(breaches[0].limit_type, BudgetLimitType::MaxUsd);
        assert_eq!(breaches[0].limit, 10.0);
        assert_eq!(breaches[0].actual, 15.0);
    }

    #[test]
    fn budget_check_breaches_flags_duration_over() {
        let cfg = BudgetConfig {
            max_usd: None,
            max_duration_ms: Some(60_000),
            max_bytes_scanned: None,
            on_breach: BudgetBreachAction::Warn,
        };
        let breaches = cfg.check_breaches(None, 120_000, None);
        assert_eq!(breaches.len(), 1);
        assert_eq!(breaches[0].limit_type, BudgetLimitType::MaxDurationMs);
    }

    #[test]
    fn budget_check_breaches_skips_usd_when_unknown() {
        // When the adapters didn't produce enough data to compute cost,
        // the USD dimension is skipped rather than treated as zero.
        let cfg = BudgetConfig {
            max_usd: Some(10.0),
            max_duration_ms: None,
            max_bytes_scanned: None,
            on_breach: BudgetBreachAction::Warn,
        };
        assert!(cfg.check_breaches(None, 0, None).is_empty());
    }

    #[test]
    fn budget_check_breaches_handles_all_limits() {
        let cfg = BudgetConfig {
            max_usd: Some(5.0),
            max_duration_ms: Some(60_000),
            max_bytes_scanned: Some(1_000_000),
            on_breach: BudgetBreachAction::Warn,
        };
        let breaches = cfg.check_breaches(Some(12.0), 90_000, Some(2_000_000));
        assert_eq!(breaches.len(), 3);
    }

    #[test]
    fn budget_check_breaches_flags_bytes_over() {
        // HackerNews-driven feature: a CI gate that fails the run when
        // total scan volume crosses a threshold (e.g. 1 TB).
        let cfg = BudgetConfig {
            max_usd: None,
            max_duration_ms: None,
            max_bytes_scanned: Some(1_000_000),
            on_breach: BudgetBreachAction::Error,
        };
        let breaches = cfg.check_breaches(None, 0, Some(2_000_000));
        assert_eq!(breaches.len(), 1);
        assert_eq!(breaches[0].limit_type, BudgetLimitType::MaxBytesScanned);
        assert!((breaches[0].limit - 1_000_000.0).abs() < f64::EPSILON);
        assert!((breaches[0].actual - 2_000_000.0).abs() < f64::EPSILON);
    }

    #[test]
    fn budget_check_breaches_skips_bytes_when_unknown() {
        // Adapters that don't report `bytes_scanned` (Databricks /
        // Snowflake / DuckDB today) skip the dimension rather than
        // treating "no data" as zero.
        let cfg = BudgetConfig {
            max_usd: None,
            max_duration_ms: None,
            max_bytes_scanned: Some(1_000_000),
            on_breach: BudgetBreachAction::Warn,
        };
        assert!(cfg.check_breaches(None, 0, None).is_empty());
    }

    #[test]
    fn budget_check_breaches_no_breach_when_bytes_unset_default() {
        // Default `BudgetConfig` (no `max_bytes_scanned`) never trips a
        // bytes breach regardless of the observed scan volume.
        let cfg = BudgetConfig::default();
        let breaches = cfg.check_breaches(None, 0, Some(u64::MAX));
        assert!(breaches.is_empty());
    }

    // -- ModelBudgetConfig (per-model overrides) ----------------------------

    #[test]
    fn model_budget_default_is_empty() {
        let m = ModelBudgetConfig::default();
        assert!(m.is_empty());
        assert!(m.max_usd.is_none());
        assert!(m.on_breach.is_none());
    }

    #[test]
    fn model_budget_parses_from_toml() {
        // Partial block: only `max_usd` and `on_breach` set; the other
        // two fields stay `None` so they inherit from the project-level
        // config when resolved.
        let toml_str = r#"
max_usd = 0.50
on_breach = "warn"
"#;
        let m: ModelBudgetConfig = toml::from_str(toml_str).unwrap();
        assert_eq!(m.max_usd, Some(0.50));
        assert!(m.max_duration_ms.is_none());
        assert!(m.max_bytes_scanned.is_none());
        assert_eq!(m.on_breach, Some(BudgetBreachAction::Warn));
    }

    #[test]
    fn model_budget_rejects_unknown_fields() {
        let toml_str = r#"
max_usd = 1.0
max_rows = 1000
"#;
        let result: Result<ModelBudgetConfig, _> = toml::from_str(toml_str);
        assert!(result.is_err(), "unknown fields must be rejected");
    }

    #[test]
    fn model_budget_resolve_field_inheritance() {
        let project = BudgetConfig {
            max_usd: Some(10.0),
            max_duration_ms: Some(60_000),
            max_bytes_scanned: Some(1_000_000),
            on_breach: BudgetBreachAction::Error,
        };
        // Override one field; the rest inherit.
        let over = ModelBudgetConfig {
            max_usd: Some(2.0),
            max_duration_ms: None,
            max_bytes_scanned: None,
            on_breach: None,
        };
        let resolved = over.resolve(&project);
        assert_eq!(resolved.max_usd, Some(2.0));
        assert_eq!(resolved.max_duration_ms, Some(60_000));
        assert_eq!(resolved.max_bytes_scanned, Some(1_000_000));
        // `on_breach` falls back to project when per-model is `None`.
        assert_eq!(resolved.on_breach, BudgetBreachAction::Error);
    }

    #[test]
    fn model_budget_resolve_per_model_on_breach_wins() {
        // The load-bearing precedence call: per-model `on_breach`,
        // when explicitly set, is the local authority. A per-model
        // `warn` overrides a project-level `error` for that one model.
        let project = BudgetConfig {
            max_usd: Some(10.0),
            on_breach: BudgetBreachAction::Error,
            ..BudgetConfig::default()
        };
        let over = ModelBudgetConfig {
            on_breach: Some(BudgetBreachAction::Warn),
            ..ModelBudgetConfig::default()
        };
        assert_eq!(over.resolve(&project).on_breach, BudgetBreachAction::Warn);

        // Reverse direction also holds — per-model `error` over project
        // `warn`.
        let project_warn = BudgetConfig {
            on_breach: BudgetBreachAction::Warn,
            ..BudgetConfig::default()
        };
        let over_err = ModelBudgetConfig {
            on_breach: Some(BudgetBreachAction::Error),
            ..ModelBudgetConfig::default()
        };
        assert_eq!(
            over_err.resolve(&project_warn).on_breach,
            BudgetBreachAction::Error
        );
    }

    // -----------------------------------------------------------------------
    // Cache / schema cache config
    // -----------------------------------------------------------------------

    #[test]
    fn schema_cache_config_defaults() {
        let cfg = SchemaCacheConfig::default();
        assert!(cfg.enabled);
        assert_eq!(cfg.ttl_seconds, 86_400);
        assert!(!cfg.replicate);
        assert_eq!(cfg.ttl(), chrono::Duration::seconds(86_400));
    }

    #[test]
    fn cache_config_defaults_schemas_section() {
        let cfg = CacheConfig::default();
        assert!(cfg.schemas.enabled);
        assert_eq!(cfg.schemas.ttl_seconds, 86_400);
        assert!(!cfg.schemas.replicate);
    }

    #[test]
    fn parse_cache_schemas_full_block() {
        // Parse as a full `RockyConfig` so the `[cache.schemas]` TOML path
        // lands on `RockyConfig.cache.schemas` — matches how users
        // actually author `rocky.toml`.
        let toml_str = r#"
            [adapter.default]
            type = "duckdb"

            [cache.schemas]
            enabled = true
            ttl_seconds = 3600
            replicate = true
        "#;
        let cfg: RockyConfig = toml::from_str(toml_str).unwrap();
        assert!(cfg.cache.schemas.enabled);
        assert_eq!(cfg.cache.schemas.ttl_seconds, 3600);
        assert!(cfg.cache.schemas.replicate);
    }

    #[test]
    fn parse_cache_schemas_partial_override_keeps_other_defaults() {
        // Setting only ttl_seconds: enabled + replicate should remain at
        // their defaults. This is the #[serde(default)] contract.
        let toml_str = r#"
            [adapter.default]
            type = "duckdb"

            [cache.schemas]
            ttl_seconds = 7200
        "#;
        let cfg: RockyConfig = toml::from_str(toml_str).unwrap();
        assert!(cfg.cache.schemas.enabled); // default true
        assert_eq!(cfg.cache.schemas.ttl_seconds, 7200);
        assert!(!cfg.cache.schemas.replicate); // default false
    }

    #[test]
    fn parse_cache_schemas_empty_section_uses_all_defaults() {
        // A bare `[cache]` block with no children should defer every
        // schema-cache knob to its default. Verifies the
        // `#[serde(default)]` on `CacheConfig.schemas`.
        let toml_str = r#"
            [adapter.default]
            type = "duckdb"

            [cache]
        "#;
        let cfg: RockyConfig = toml::from_str(toml_str).unwrap();
        assert!(cfg.cache.schemas.enabled);
        assert_eq!(cfg.cache.schemas.ttl_seconds, 86_400);
        assert!(!cfg.cache.schemas.replicate);
    }

    #[test]
    fn rocky_config_default_includes_cache_defaults() {
        // When a user's rocky.toml omits `[cache]` entirely, the top-level
        // RockyConfig still exposes a usable `.cache` field with the
        // shipped defaults — this is the zero-config contract.
        let toml_str = r#"
            [adapter.default]
            type = "duckdb"
        "#;
        let cfg: RockyConfig = toml::from_str(toml_str).unwrap();
        assert!(cfg.cache.schemas.enabled);
        assert_eq!(cfg.cache.schemas.ttl_seconds, 86_400);
        assert!(!cfg.cache.schemas.replicate);
    }

    #[test]
    fn with_ttl_override_none_returns_unchanged_config() {
        let cfg = SchemaCacheConfig {
            enabled: true,
            ttl_seconds: 7200,
            replicate: false,
            ..SchemaCacheConfig::default()
        };
        let overridden = cfg.clone().with_ttl_override(None);
        assert_eq!(overridden.ttl_seconds, 7200);
        assert_eq!(overridden.enabled, cfg.enabled);
        assert_eq!(overridden.replicate, cfg.replicate);
    }

    #[test]
    fn with_ttl_override_some_replaces_ttl_only() {
        // CLI flag wins over the config value. Other fields are untouched
        // — enabled/replicate are not a CLI-flag surface today.
        let cfg = SchemaCacheConfig {
            enabled: true,
            ttl_seconds: 86_400,
            replicate: true,
            ..SchemaCacheConfig::default()
        };
        let overridden = cfg.with_ttl_override(Some(60));
        assert_eq!(overridden.ttl_seconds, 60);
        assert!(overridden.enabled);
        assert!(overridden.replicate);
    }

    #[test]
    fn with_ttl_override_zero_flips_every_entry_to_stale() {
        // `--cache-ttl 0` is the "everything is instantly stale" knob, not
        // the "off" knob. Setting it to 0 means every entry in the cache
        // has `cached_at > now - 0s`, so `is_expired` returns true for
        // everything and the read path degrades to an empty map.
        let cfg = SchemaCacheConfig::default().with_ttl_override(Some(0));
        assert_eq!(cfg.ttl_seconds, 0);
        // An entry cached one millisecond ago is already stale at ttl=0
        // (is_expired uses strict `>`). Smoke-test the boundary here so
        // the invariant doesn't drift.
        let entry = crate::schema_cache::SchemaCacheEntry {
            columns: vec![],
            cached_at: chrono::Utc::now() - chrono::Duration::milliseconds(1),
        };
        assert!(entry.is_expired(chrono::Utc::now(), cfg.ttl()));
    }

    // ----------------------------------------------------------------------
    // [mask] + [classifications] parsing
    // ----------------------------------------------------------------------

    #[test]
    fn parse_mask_defaults_only() {
        let toml_str = r#"
            [adapter.default]
            type = "duckdb"

            [mask]
            pii = "hash"
            confidential = "redact"
        "#;
        let cfg: RockyConfig = toml::from_str(toml_str).unwrap();
        let resolved = cfg.resolve_mask_for_env(None);
        assert_eq!(
            resolved.get("pii").copied(),
            Some(rocky_ir::MaskStrategy::Hash)
        );
        assert_eq!(
            resolved.get("confidential").copied(),
            Some(rocky_ir::MaskStrategy::Redact)
        );
    }

    #[test]
    fn parse_mask_env_override_wins_over_default() {
        let toml_str = r#"
            [adapter.default]
            type = "duckdb"

            [mask]
            pii = "hash"
            confidential = "redact"

            [mask.prod]
            pii = "none"
            confidential = "partial"
        "#;
        let cfg: RockyConfig = toml::from_str(toml_str).unwrap();

        // No env: scalars only.
        let default = cfg.resolve_mask_for_env(None);
        assert_eq!(
            default.get("pii").copied(),
            Some(rocky_ir::MaskStrategy::Hash)
        );

        // prod env: overrides win.
        let prod = cfg.resolve_mask_for_env(Some("prod"));
        assert_eq!(prod.get("pii").copied(), Some(rocky_ir::MaskStrategy::None));
        assert_eq!(
            prod.get("confidential").copied(),
            Some(rocky_ir::MaskStrategy::Partial)
        );

        // Non-matching env ignores the override table.
        let staging = cfg.resolve_mask_for_env(Some("staging"));
        assert_eq!(
            staging.get("pii").copied(),
            Some(rocky_ir::MaskStrategy::Hash)
        );
    }

    #[test]
    fn parse_mask_env_override_only_adds_keys_for_its_env() {
        let toml_str = r#"
            [adapter.default]
            type = "duckdb"

            [mask]
            pii = "hash"

            [mask.prod]
            confidential = "partial"
        "#;
        let cfg: RockyConfig = toml::from_str(toml_str).unwrap();

        // prod inherits defaults AND gets override-only keys.
        let prod = cfg.resolve_mask_for_env(Some("prod"));
        assert_eq!(
            prod.get("pii").copied(),
            Some(rocky_ir::MaskStrategy::Hash),
            "prod should inherit the default pii"
        );
        assert_eq!(
            prod.get("confidential").copied(),
            Some(rocky_ir::MaskStrategy::Partial),
            "prod should gain confidential from its override"
        );

        // default env (None) only has the scalar default.
        let default = cfg.resolve_mask_for_env(None);
        assert!(!default.contains_key("confidential"));
    }

    #[test]
    fn parse_mask_rejects_unknown_strategy() {
        let toml_str = r#"
            [adapter.default]
            type = "duckdb"

            [mask]
            pii = "scramble"
        "#;
        let err =
            toml::from_str::<RockyConfig>(toml_str).expect_err("unknown strategy should fail");
        assert!(
            err.to_string().contains("scramble") || err.to_string().contains("unknown variant"),
            "expected error to mention bad strategy, got: {err}"
        );
    }

    #[test]
    fn parse_mask_empty_block_resolves_to_empty_map() {
        let toml_str = r#"
            [adapter.default]
            type = "duckdb"

            [mask]
        "#;
        let cfg: RockyConfig = toml::from_str(toml_str).unwrap();
        assert!(cfg.resolve_mask_for_env(None).is_empty());
        assert!(cfg.resolve_mask_for_env(Some("prod")).is_empty());
    }

    #[test]
    fn parse_classifications_allow_unmasked() {
        let toml_str = r#"
            [adapter.default]
            type = "duckdb"

            [classifications]
            allow_unmasked = ["internal", "lineage_only"]
        "#;
        let cfg: RockyConfig = toml::from_str(toml_str).unwrap();
        assert_eq!(
            cfg.classifications.allow_unmasked,
            vec!["internal".to_string(), "lineage_only".to_string()]
        );
    }

    #[test]
    fn rocky_config_default_omits_mask_and_classifications() {
        // Zero-config contract: no [mask] / [classifications] block means
        // both fields are empty. This is the shipping default.
        let toml_str = r#"
            [adapter.default]
            type = "duckdb"
        "#;
        let cfg: RockyConfig = toml::from_str(toml_str).unwrap();
        assert!(cfg.mask.is_empty());
        assert!(cfg.classifications.allow_unmasked.is_empty());
    }

    // ---------- Phase C — [plan_store] removal (C-7) ----------

    #[test]
    fn plan_store_block_is_rejected_after_c7() {
        // C-7 dropped the `[plan_store]` config block entirely along
        // with the v1 reader. `deny_unknown_fields` on `RockyConfig`
        // now rejects any project still carrying the stale block,
        // which is the desired loud failure for in-flight migrations
        // — operators must remove the block (or the explicit
        // `format = "v1"` setting) before upgrading.
        let toml_str = r#"
            [adapter.default]
            type = "duckdb"

            [plan_store]
            format = "v1"
        "#;
        let err = toml::from_str::<RockyConfig>(toml_str)
            .expect_err("[plan_store] should be rejected as an unknown field after C-7");
        let msg = err.to_string();
        assert!(
            msg.contains("plan_store") || msg.contains("unknown field"),
            "error should mention the removed [plan_store] block, got: {msg}"
        );
    }

    /// Returns a baseline replication-pipeline TOML used by the merge-strategy
    /// tests. Callers concatenate strategy-specific overrides on top.
    fn merge_pipeline_toml_base() -> &'static str {
        r#"
[adapter.default]
type = "duckdb"
path = "/tmp/x.duckdb"

[pipeline.bronze]
type = "replication"
"#
    }

    #[test]
    fn replication_strategy_merge_parses_merge_keys() {
        let mut toml_str = String::from(merge_pipeline_toml_base());
        toml_str.push_str(
            r#"
strategy = "merge"
merge_keys = ["id", "tenant_id"]

[pipeline.bronze.source]
catalog = "raw_catalog"

[pipeline.bronze.source.schema_pattern]
prefix = "src__"
separator = "__"
components = ["source"]

[pipeline.bronze.target]
catalog_template = "wh"
schema_template = "raw__{source}"
"#,
        );
        let config: RockyConfig = toml::from_str(&toml_str).unwrap();
        let pipeline = config.pipelines["bronze"].as_replication().unwrap();
        assert_eq!(pipeline.strategy, "merge");
        assert_eq!(
            pipeline.merge_keys.as_deref(),
            Some(&["id".to_string(), "tenant_id".to_string()][..])
        );
        assert!(pipeline.merge_keys_fallback.is_none());
        // resolved_merge_keys prefers merge_keys.
        assert_eq!(
            pipeline.resolved_merge_keys(),
            Some(&vec!["id".to_string(), "tenant_id".to_string()])
        );
    }

    #[test]
    fn replication_strategy_merge_falls_back_to_merge_keys_fallback() {
        let mut toml_str = String::from(merge_pipeline_toml_base());
        toml_str.push_str(
            r#"
strategy = "merge"
merge_keys_fallback = ["pk"]

[pipeline.bronze.source]
catalog = "raw_catalog"

[pipeline.bronze.source.schema_pattern]
prefix = "src__"
separator = "__"
components = ["source"]

[pipeline.bronze.target]
catalog_template = "wh"
schema_template = "raw__{source}"
"#,
        );
        let config: RockyConfig = toml::from_str(&toml_str).unwrap();
        let pipeline = config.pipelines["bronze"].as_replication().unwrap();
        assert!(pipeline.merge_keys.is_none());
        assert_eq!(
            pipeline.merge_keys_fallback.as_deref(),
            Some(&["pk".to_string()][..])
        );
        assert_eq!(
            pipeline.resolved_merge_keys(),
            Some(&vec!["pk".to_string()])
        );
    }

    #[test]
    fn replication_strategy_merge_prefers_merge_keys_over_fallback() {
        let mut toml_str = String::from(merge_pipeline_toml_base());
        toml_str.push_str(
            r#"
strategy = "merge"
merge_keys = ["primary"]
merge_keys_fallback = ["fallback_only"]

[pipeline.bronze.source]
catalog = "raw_catalog"

[pipeline.bronze.source.schema_pattern]
prefix = "src__"
separator = "__"
components = ["source"]

[pipeline.bronze.target]
catalog_template = "wh"
schema_template = "raw__{source}"
"#,
        );
        let config: RockyConfig = toml::from_str(&toml_str).unwrap();
        let pipeline = config.pipelines["bronze"].as_replication().unwrap();
        assert_eq!(
            pipeline.resolved_merge_keys(),
            Some(&vec!["primary".to_string()])
        );
    }

    #[test]
    fn validate_replication_strategies_rejects_merge_without_keys() {
        let mut toml_str = String::from(merge_pipeline_toml_base());
        toml_str.push_str(
            r#"
strategy = "merge"

[pipeline.bronze.source]
catalog = "raw_catalog"

[pipeline.bronze.source.schema_pattern]
prefix = "src__"
separator = "__"
components = ["source"]

[pipeline.bronze.target]
catalog_template = "wh"
schema_template = "raw__{source}"
"#,
        );
        let config: RockyConfig = toml::from_str(&toml_str).unwrap();
        let errors = validate_replication_strategies(&config);
        assert_eq!(errors.len(), 1);
        // Pin the exact error string — it's the contract callers (CLI / `rocky
        // validate`) surface to operators and must stay stable.
        assert_eq!(
            errors[0].to_string(),
            "pipeline 'bronze' uses strategy = \"merge\" but neither merge_keys \
             nor merge_keys_fallback is configured. \
             Set [pipeline.bronze.merge_keys = [\"col1\", \"col2\"]] in your rocky.toml."
        );
        assert!(
            matches!(errors[0], ConfigError::ReplicationMergeMissingKeys { .. }),
            "wrong variant: {:?}",
            errors[0]
        );
    }

    #[test]
    fn validate_replication_strategies_accepts_merge_with_keys() {
        let mut toml_str = String::from(merge_pipeline_toml_base());
        toml_str.push_str(
            r#"
strategy = "merge"
merge_keys = ["id"]

[pipeline.bronze.source]
catalog = "raw_catalog"

[pipeline.bronze.source.schema_pattern]
prefix = "src__"
separator = "__"
components = ["source"]

[pipeline.bronze.target]
catalog_template = "wh"
schema_template = "raw__{source}"
"#,
        );
        let config: RockyConfig = toml::from_str(&toml_str).unwrap();
        let errors = validate_replication_strategies(&config);
        assert!(
            errors.is_empty(),
            "merge with merge_keys should validate cleanly, got: {errors:?}"
        );
    }

    #[test]
    fn validate_replication_strategies_accepts_merge_with_fallback_only() {
        let mut toml_str = String::from(merge_pipeline_toml_base());
        toml_str.push_str(
            r#"
strategy = "merge"
merge_keys_fallback = ["id"]

[pipeline.bronze.source]
catalog = "raw_catalog"

[pipeline.bronze.source.schema_pattern]
prefix = "src__"
separator = "__"
components = ["source"]

[pipeline.bronze.target]
catalog_template = "wh"
schema_template = "raw__{source}"
"#,
        );
        let config: RockyConfig = toml::from_str(&toml_str).unwrap();
        let errors = validate_replication_strategies(&config);
        assert!(
            errors.is_empty(),
            "merge with merge_keys_fallback should validate cleanly, got: {errors:?}"
        );
    }

    #[test]
    fn validate_replication_strategies_skips_non_merge_strategies() {
        let mut toml_str = String::from(merge_pipeline_toml_base());
        toml_str.push_str(
            r#"
strategy = "incremental"
timestamp_column = "_synced"

[pipeline.bronze.source]
catalog = "raw_catalog"

[pipeline.bronze.source.schema_pattern]
prefix = "src__"
separator = "__"
components = ["source"]

[pipeline.bronze.target]
catalog_template = "wh"
schema_template = "raw__{source}"
"#,
        );
        let config: RockyConfig = toml::from_str(&toml_str).unwrap();
        // No merge_keys, but strategy != "merge" — must not produce errors.
        let errors = validate_replication_strategies(&config);
        assert!(
            errors.is_empty(),
            "non-merge strategies must pass: {errors:?}"
        );
    }

    #[test]
    fn load_rocky_config_fails_fast_on_merge_without_keys() {
        use std::io::Write;

        let mut toml_str = String::from(merge_pipeline_toml_base());
        toml_str.push_str(
            r#"
strategy = "merge"

[pipeline.bronze.source]
catalog = "raw_catalog"

[pipeline.bronze.source.schema_pattern]
prefix = "src__"
separator = "__"
components = ["source"]

[pipeline.bronze.target]
catalog_template = "wh"
schema_template = "raw__{source}"
"#,
        );
        let mut tmp = tempfile::NamedTempFile::new().expect("tempfile");
        tmp.write_all(toml_str.as_bytes()).expect("write");
        let err = load_rocky_config(tmp.path())
            .expect_err("load_rocky_config should reject merge without keys");
        assert!(
            matches!(err, ConfigError::ReplicationMergeMissingKeys { ref pipeline }
                if pipeline == "bronze"),
            "unexpected error: {err:?}"
        );
    }

    // ---------------- Table-override tests (PR-B3) ----------------

    /// TOML base for table-override tests. Pipeline name is `bronze`,
    /// strategy is `merge` with pipeline-level `merge_keys = ["id"]`,
    /// schema pattern uses `source` component only.
    fn override_pipeline_toml_base() -> String {
        let mut s = String::from(merge_pipeline_toml_base());
        s.push_str(
            r#"
strategy = "merge"
merge_keys = ["id"]

[pipeline.bronze.source]
catalog = "raw_catalog"

[pipeline.bronze.source.schema_pattern]
prefix = "src__"
separator = "__"
components = ["source"]

[pipeline.bronze.target]
catalog_template = "wh"
schema_template = "raw__{source}"
"#,
        );
        s
    }

    #[test]
    fn glob_match_literal_no_wildcards() {
        assert!(glob_match("pii_users", "pii_users"));
        assert!(!glob_match("pii_users", "pii_orders"));
    }

    #[test]
    fn glob_match_star_prefix_suffix_middle() {
        assert!(glob_match("_diagnostics_*", "_diagnostics_x"));
        assert!(glob_match("_diagnostics_*", "_diagnostics_"));
        assert!(!glob_match("_diagnostics_*", "diagnostics_x"));
        assert!(glob_match("*_temp", "users_temp"));
        assert!(!glob_match("*_temp", "users_temp_extra"));
        assert!(glob_match("a*b*c", "aXbYc"));
        assert!(glob_match("a*b*c", "abc"));
        assert!(!glob_match("a*b*c", "ac"));
    }

    #[test]
    fn glob_match_question_mark_single_char() {
        assert!(glob_match("u?ers", "users"));
        assert!(!glob_match("u?ers", "uers"));
        assert!(!glob_match("u?ers", "useers"));
    }

    #[test]
    fn glob_match_full_anchor() {
        // Patterns are anchored — partial matches do not pass.
        assert!(!glob_match("pii", "pii_users"));
        assert!(!glob_match("users", "pii_users"));
    }

    #[test]
    fn pattern_is_glob_detects_wildcards() {
        assert!(pattern_is_glob("_diagnostics_*"));
        assert!(pattern_is_glob("u?ers"));
        assert!(!pattern_is_glob("pii_users"));
        assert!(!pattern_is_glob(""));
    }

    #[test]
    fn table_overrides_parse_minimal() {
        let mut toml_str = override_pipeline_toml_base();
        toml_str.push_str(
            r#"
[[pipeline.bronze.table_overrides]]
match.connector = "stripe_main"
match.table     = "pii_users"
merge_keys      = ["user_id", "tenant_id"]
"#,
        );
        let config: RockyConfig = toml::from_str(&toml_str).unwrap();
        let pipeline = config.pipelines["bronze"].as_replication().unwrap();
        assert_eq!(pipeline.table_overrides.len(), 1);
        let rule = &pipeline.table_overrides[0];
        assert_eq!(rule.match_.connector.as_deref(), Some("stripe_main"));
        assert_eq!(rule.match_.table.as_deref(), Some("pii_users"));
        assert_eq!(
            rule.merge_keys.as_deref(),
            Some(&["user_id".to_string(), "tenant_id".to_string()][..])
        );
    }

    #[test]
    fn table_overrides_serialize_skips_when_empty() {
        // `skip_serializing_if = "Vec::is_empty"` keeps the JSON shape
        // stable for replication pipelines that don't opt into
        // overrides.
        let toml_str = override_pipeline_toml_base();
        let config: RockyConfig = toml::from_str(&toml_str).unwrap();
        let pipeline = config.pipelines["bronze"].as_replication().unwrap();
        let json = serde_json::to_string(pipeline).unwrap();
        assert!(
            !json.contains("table_overrides"),
            "JSON output should omit empty table_overrides: {json}"
        );
    }

    #[test]
    fn resolve_table_override_no_rules_returns_empty() {
        let resolved = resolve_table_override(&[], "conn_x", "stripe_main", "users");
        assert!(resolved.is_empty());
    }

    #[test]
    fn resolve_table_override_per_field_most_specific_wins() {
        // Less-specific rule sets `timestamp_column`, more-specific
        // rule sets `merge_keys`. Both must apply for the matched
        // table — per-field, not whole-rule.
        let rules = vec![
            TableOverride {
                match_: TableMatch {
                    connector: Some("stripe_main".to_string()),
                    table: None,
                },
                strategy: None,
                merge_keys: None,
                merge_keys_fallback: None,
                timestamp_column: Some("_stripe_synced".to_string()),
                enabled: None,
            },
            TableOverride {
                match_: TableMatch {
                    connector: Some("stripe_main".to_string()),
                    table: Some("pii_users".to_string()),
                },
                strategy: None,
                merge_keys: Some(vec!["user_id".to_string(), "tenant_id".to_string()]),
                merge_keys_fallback: None,
                timestamp_column: None,
                enabled: None,
            },
        ];
        let resolved = resolve_table_override(&rules, "conn_xyz", "stripe_main", "pii_users");
        assert_eq!(
            resolved.merge_keys,
            Some(vec!["user_id".to_string(), "tenant_id".to_string()])
        );
        assert_eq!(resolved.timestamp_column.as_deref(), Some("_stripe_synced"));
    }

    #[test]
    fn resolve_table_override_more_specific_wins_for_same_field() {
        // Both rules set `merge_keys`. The more-specific rule wins.
        let rules = vec![
            TableOverride {
                match_: TableMatch {
                    connector: Some("stripe_main".to_string()),
                    table: None,
                },
                strategy: None,
                merge_keys: Some(vec!["pipeline_id".to_string()]),
                merge_keys_fallback: None,
                timestamp_column: None,
                enabled: None,
            },
            TableOverride {
                match_: TableMatch {
                    connector: Some("stripe_main".to_string()),
                    table: Some("pii_users".to_string()),
                },
                strategy: None,
                merge_keys: Some(vec!["user_id".to_string()]),
                merge_keys_fallback: None,
                timestamp_column: None,
                enabled: None,
            },
        ];
        let resolved = resolve_table_override(&rules, "conn_xyz", "stripe_main", "pii_users");
        assert_eq!(resolved.merge_keys, Some(vec!["user_id".to_string()]));
    }

    #[test]
    fn resolve_table_override_connector_matches_id_or_schema() {
        // `match.connector` matches against either the discovered id
        // or the discovered schema name (OR semantics).
        let rule = TableOverride {
            match_: TableMatch {
                connector: Some("stripe_main".to_string()),
                table: Some("users".to_string()),
            },
            strategy: Some("incremental".to_string()),
            merge_keys: None,
            merge_keys_fallback: None,
            timestamp_column: None,
            enabled: None,
        };
        // Match against schema.
        let by_schema = resolve_table_override(
            std::slice::from_ref(&rule),
            "conn_abc",
            "stripe_main",
            "users",
        );
        assert_eq!(by_schema.strategy.as_deref(), Some("incremental"));
        // Match against id.
        let by_id = resolve_table_override(
            std::slice::from_ref(&rule),
            "stripe_main",
            "some_schema",
            "users",
        );
        assert_eq!(by_id.strategy.as_deref(), Some("incremental"));
        // No match against either.
        let no_match = resolve_table_override(&[rule], "conn_z", "other_schema", "users");
        assert!(no_match.is_empty());
    }

    #[test]
    fn resolve_table_override_glob_matches() {
        let rule = TableOverride {
            match_: TableMatch {
                connector: None,
                table: Some("_diagnostics_*".to_string()),
            },
            strategy: None,
            merge_keys: None,
            merge_keys_fallback: None,
            timestamp_column: None,
            enabled: Some(false),
        };
        let resolved = resolve_table_override(
            std::slice::from_ref(&rule),
            "c",
            "stripe_main",
            "_diagnostics_x",
        );
        assert_eq!(resolved.enabled, Some(false));
        let unmatched = resolve_table_override(&[rule], "c", "stripe_main", "users_diagnostics_no");
        assert!(unmatched.is_empty());
    }

    #[test]
    fn resolve_table_override_literal_beats_glob_at_same_pair_tier() {
        // Both rules match `(stripe_main, pii_users)`. The literal one
        // is more specific than the glob one.
        let rules = vec![
            TableOverride {
                match_: TableMatch {
                    connector: Some("stripe_main".to_string()),
                    table: Some("pii_*".to_string()),
                },
                strategy: None,
                merge_keys: Some(vec!["from_glob".to_string()]),
                merge_keys_fallback: None,
                timestamp_column: None,
                enabled: None,
            },
            TableOverride {
                match_: TableMatch {
                    connector: Some("stripe_main".to_string()),
                    table: Some("pii_users".to_string()),
                },
                strategy: None,
                merge_keys: Some(vec!["from_literal".to_string()]),
                merge_keys_fallback: None,
                timestamp_column: None,
                enabled: None,
            },
        ];
        let resolved = resolve_table_override(&rules, "c", "stripe_main", "pii_users");
        assert_eq!(resolved.merge_keys, Some(vec!["from_literal".to_string()]));
    }

    #[test]
    fn validate_replication_overrides_rejects_empty_match() {
        let mut toml_str = override_pipeline_toml_base();
        toml_str.push_str(
            r#"
[[pipeline.bronze.table_overrides]]
merge_keys = ["x"]
"#,
        );
        let config: RockyConfig = toml::from_str(&toml_str).unwrap();
        let errors = validate_replication_overrides(&config);
        assert_eq!(errors.len(), 1);
        assert!(matches!(
            errors[0],
            ConfigError::TableOverrideEmptyMatch { rule_index: 0, .. }
        ));
    }

    #[test]
    fn validate_replication_overrides_rejects_duplicate_fully_specific_literal() {
        let mut toml_str = override_pipeline_toml_base();
        toml_str.push_str(
            r#"
[[pipeline.bronze.table_overrides]]
match.connector = "stripe_main"
match.table     = "pii_users"
merge_keys      = ["user_id"]

[[pipeline.bronze.table_overrides]]
match.connector = "stripe_main"
match.table     = "pii_users"
timestamp_column = "synced_at"
"#,
        );
        let config: RockyConfig = toml::from_str(&toml_str).unwrap();
        let errors = validate_replication_overrides(&config);
        assert_eq!(errors.len(), 1, "got: {errors:?}");
        assert!(matches!(
            errors[0],
            ConfigError::TableOverrideDuplicate {
                first_index: 0,
                second_index: 1,
                ..
            }
        ));
    }

    #[test]
    fn validate_replication_overrides_allows_duplicate_glob_table_patterns() {
        // Two glob rules with overlapping match sets are NOT treated
        // as duplicates at parse time — the resolver disambiguates by
        // declaration order if they tie on specificity. Only literal
        // fully-specific dupes fail-fast.
        let mut toml_str = override_pipeline_toml_base();
        toml_str.push_str(
            r#"
[[pipeline.bronze.table_overrides]]
match.connector = "stripe_main"
match.table     = "pii_*"
merge_keys      = ["x"]

[[pipeline.bronze.table_overrides]]
match.connector = "stripe_main"
match.table     = "*_users"
merge_keys      = ["y"]
"#,
        );
        let config: RockyConfig = toml::from_str(&toml_str).unwrap();
        let errors = validate_replication_overrides(&config);
        assert!(errors.is_empty(), "got: {errors:?}");
    }

    #[test]
    fn validate_replication_overrides_rejects_unreachable_merge_keys() {
        // Pipeline default is `strategy="incremental"` (no
        // merge_keys), and the override sets `strategy="merge"`
        // without keys → unreachable.
        let mut toml_str = String::from(merge_pipeline_toml_base());
        toml_str.push_str(
            r#"
strategy = "incremental"
timestamp_column = "_synced"

[pipeline.bronze.source]
catalog = "raw_catalog"

[pipeline.bronze.source.schema_pattern]
prefix = "src__"
separator = "__"
components = ["source"]

[pipeline.bronze.target]
catalog_template = "wh"
schema_template = "raw__{source}"

[[pipeline.bronze.table_overrides]]
match.connector = "stripe_main"
match.table     = "audit_log"
strategy        = "merge"
"#,
        );
        let config: RockyConfig = toml::from_str(&toml_str).unwrap();
        let errors = validate_replication_overrides(&config);
        assert_eq!(errors.len(), 1, "got: {errors:?}");
        assert!(matches!(
            errors[0],
            ConfigError::TableOverrideMergeMissingKeys { rule_index: 0, .. }
        ));
    }

    #[test]
    fn validate_replication_overrides_unreachable_keys_accepts_pipeline_default() {
        // Pipeline default supplies merge_keys, so an override that
        // sets strategy="merge" without its own keys is fine —
        // inheritance covers it.
        let mut toml_str = override_pipeline_toml_base();
        toml_str.push_str(
            r#"
[[pipeline.bronze.table_overrides]]
match.connector = "stripe_main"
match.table     = "audit_log"
strategy        = "merge"
"#,
        );
        let config: RockyConfig = toml::from_str(&toml_str).unwrap();
        let errors = validate_replication_overrides(&config);
        assert!(errors.is_empty(), "got: {errors:?}");
    }

    #[test]
    fn validate_replication_overrides_rejects_empty_glob_pattern() {
        let mut toml_str = override_pipeline_toml_base();
        toml_str.push_str(
            r#"
[[pipeline.bronze.table_overrides]]
match.connector = "stripe_main"
match.table     = ""
merge_keys      = ["x"]
"#,
        );
        let config: RockyConfig = toml::from_str(&toml_str).unwrap();
        let errors = validate_replication_overrides(&config);
        assert!(
            errors
                .iter()
                .any(|e| matches!(e, ConfigError::TableOverrideInvalidGlob { .. })),
            "expected TableOverrideInvalidGlob: {errors:?}"
        );
    }

    #[test]
    fn validate_schema_pattern_reserved_components_rejects_table() {
        let mut toml_str = String::from(merge_pipeline_toml_base());
        toml_str.push_str(
            r#"
strategy = "incremental"

[pipeline.bronze.source]
catalog = "raw_catalog"

[pipeline.bronze.source.schema_pattern]
prefix = "src__"
separator = "__"
components = ["client", "table"]

[pipeline.bronze.target]
catalog_template = "wh"
schema_template = "raw__{client}__{table}"
"#,
        );
        let config: RockyConfig = toml::from_str(&toml_str).unwrap();
        let errors = validate_schema_pattern_reserved_components(&config);
        assert_eq!(errors.len(), 1);
        assert!(matches!(
            &errors[0],
            ConfigError::SchemaPatternReservedComponent { component, .. } if component == "table"
        ));
    }

    #[test]
    fn validate_schema_pattern_reserved_components_rejects_id() {
        let mut toml_str = String::from(merge_pipeline_toml_base());
        toml_str.push_str(
            r#"
strategy = "incremental"

[pipeline.bronze.source]
catalog = "raw_catalog"

[pipeline.bronze.source.schema_pattern]
prefix = "src__"
separator = "__"
components = ["client", "id"]

[pipeline.bronze.target]
catalog_template = "wh"
schema_template = "raw__{client}__{id}"
"#,
        );
        let config: RockyConfig = toml::from_str(&toml_str).unwrap();
        let errors = validate_schema_pattern_reserved_components(&config);
        assert_eq!(errors.len(), 1);
        assert!(matches!(
            &errors[0],
            ConfigError::SchemaPatternReservedComponent { component, .. } if component == "id"
        ));
    }

    #[test]
    fn validate_schema_pattern_reserved_components_strips_variadic_suffix() {
        // `regions...` is fine; reserving `regions` would block a
        // common user pattern. The variadic stripping must look at
        // the bare name.
        let mut toml_str = String::from(merge_pipeline_toml_base());
        toml_str.push_str(
            r#"
strategy = "incremental"

[pipeline.bronze.source]
catalog = "raw_catalog"

[pipeline.bronze.source.schema_pattern]
prefix = "src__"
separator = "__"
components = ["client", "id..."]

[pipeline.bronze.target]
catalog_template = "wh"
schema_template = "raw__{client}"
"#,
        );
        let config: RockyConfig = toml::from_str(&toml_str).unwrap();
        let errors = validate_schema_pattern_reserved_components(&config);
        // `id...` (variadic) is rejected the same as `id` (literal)
        // because the bare name is still reserved.
        assert_eq!(errors.len(), 1);
    }

    #[test]
    fn load_rocky_config_fails_fast_on_empty_match() {
        use std::io::Write;
        let mut toml_str = override_pipeline_toml_base();
        toml_str.push_str(
            r#"
[[pipeline.bronze.table_overrides]]
strategy = "incremental"
"#,
        );
        let mut tmp = tempfile::NamedTempFile::new().expect("tempfile");
        tmp.write_all(toml_str.as_bytes()).expect("write");
        let err = load_rocky_config(tmp.path())
            .expect_err("load_rocky_config should reject empty match block");
        assert!(
            matches!(
                err,
                ConfigError::TableOverrideEmptyMatch { rule_index: 0, .. }
            ),
            "unexpected error: {err:?}"
        );
    }

    #[test]
    fn merge_keys_omitted_from_serialized_output_when_none() {
        // `skip_serializing_if = "Option::is_none"` keeps the JSON / TOML
        // shape stable for existing replication pipelines — adding the
        // field doesn't perturb projects that never opt into merge.
        let mut toml_str = String::from(merge_pipeline_toml_base());
        toml_str.push_str(
            r#"
strategy = "incremental"
timestamp_column = "_synced"

[pipeline.bronze.source]
catalog = "raw_catalog"

[pipeline.bronze.source.schema_pattern]
prefix = "src__"
separator = "__"
components = ["source"]

[pipeline.bronze.target]
catalog_template = "wh"
schema_template = "raw__{source}"
"#,
        );
        let config: RockyConfig = toml::from_str(&toml_str).unwrap();
        let pipeline = config.pipelines["bronze"].as_replication().unwrap();
        let json = serde_json::to_string(pipeline).unwrap();
        assert!(
            !json.contains("merge_keys"),
            "JSON output should omit unset merge_keys/merge_keys_fallback: {json}"
        );
    }

    // ---------------------------------------------------------------
    // FivetranCacheConfig validation (FR-A)
    // ---------------------------------------------------------------

    fn fivetran_cache_base() -> String {
        // Minimal scaffolding so the fivetran adapter parses cleanly
        // (api_key + api_secret + destination_id required) and the
        // `validate_fivetran_cache` walk has something to find.
        r#"
[adapter.fivetran_main]
type = "fivetran"
kind = "discovery"
api_key = "k"
api_secret = "s"
destination_id = "dest_x"

[pipeline.bronze]
type = "replication"
strategy = "incremental"
adapter = "fivetran_main"

[pipeline.bronze.source]
adapter = "fivetran_main"

[pipeline.bronze.source.schema_pattern]
prefix = "src__"
separator = "__"
components = ["source"]

[pipeline.bronze.target]
catalog_template = "wh"
schema_template = "raw__{source}"
"#
        .to_string()
    }

    // --- [pipeline.<name>.source.discovery.sync] ---

    fn sync_config(adapter_type: &str, ttl_hours: u32, sync: &str) -> RockyConfig {
        sync_config_with(adapter_type, ttl_hours, sync, false)
    }

    fn sync_config_with(
        adapter_type: &str,
        ttl_hours: u32,
        sync: &str,
        allow_sync_trigger: bool,
    ) -> RockyConfig {
        let opt_in = if allow_sync_trigger {
            "allow_sync_trigger = true\n"
        } else {
            ""
        };
        let adapter = match adapter_type {
            "fivetran" => format!(
                "api_key = \"k\"\napi_secret = \"s\"\ndestination_id = \"d\"\nkind = \"discovery\"\n\
                 {opt_in}"
            ),
            "airbyte" => format!(
                "host = \"https://api.airbyte.com\"\ntoken = \"t\"\nkind = \"discovery\"\n{opt_in}"
            ),
            _ => "path = \"x.db\"\n".to_string(),
        };
        let toml_str = format!(
            r#"
[state.idempotency]
in_flight_ttl_hours = {ttl_hours}

[adapter.default]
type = "duckdb"
path = "x.db"

[adapter.src]
type = "{adapter_type}"
{adapter}

[pipeline.raw]
strategy = "full_refresh"

[pipeline.raw.source.discovery]
adapter = "src"

{sync}

[pipeline.raw.source.schema_pattern]
prefix = "src__"
separator = "__"
components = ["source"]

[pipeline.raw.target]
catalog_template = "wh"
schema_template = "raw__{{source}}"
"#
        );
        toml::from_str(&toml_str).unwrap()
    }

    fn sync_of(config: &RockyConfig) -> Option<&DiscoverySyncConfig> {
        let PipelineConfig::Replication(r) = &config.pipelines["raw"] else {
            panic!("replication pipeline");
        };
        r.source.discovery.as_ref().unwrap().sync.as_ref()
    }

    #[test]
    fn discovery_sync_defaults() {
        let config = sync_config(
            "fivetran",
            24,
            "[pipeline.raw.source.discovery.sync]\nwait = true",
        );
        let sync = sync_of(&config).unwrap();
        assert!(sync.wait);
        assert_eq!(sync.wait_timeout_secs, 3600);
        assert_eq!(sync.poll_interval_secs, 30);
        assert_eq!(sync.on_sync_failure, OnSyncFailure::Fail);
        assert!(validate_source_sync(&config).is_empty());
    }

    #[test]
    fn no_sync_table_is_todays_behaviour() {
        let config = sync_config("fivetran", 24, "");
        assert!(sync_of(&config).is_none());
        assert!(validate_source_sync(&config).is_empty());
    }

    #[test]
    fn discovery_sync_parses_every_key() {
        let config = sync_config(
            "fivetran",
            24,
            "[pipeline.raw.source.discovery.sync]\nwait = true\nwait_timeout_secs = 600\n\
             poll_interval_secs = 15\non_sync_failure = \"warn\"",
        );
        let sync = sync_of(&config).unwrap();
        assert_eq!(sync.wait_timeout_secs, 600);
        assert_eq!(sync.poll_interval_secs, 15);
        assert_eq!(sync.on_sync_failure, OnSyncFailure::Warn);
    }

    #[test]
    fn discovery_sync_refuses_unknown_keys_and_values() {
        for bad in [
            "wait = true\nforce = true",
            "wait = true\ntrigger = \"yes\"",
            "wait = true\non_sync_failure = \"ignore\"",
            "wait = \"yes\"",
        ] {
            let sync = format!("[pipeline.raw.source.discovery.sync]\n{bad}");
            let result = std::panic::catch_unwind(|| sync_config("fivetran", 24, &sync));
            assert!(result.is_err(), "{bad} must not parse");
        }
    }

    #[test]
    fn trigger_parses_and_is_off_by_default() {
        let config = sync_config_with(
            "fivetran",
            24,
            "[pipeline.raw.source.discovery.sync]\nwait = true\ntrigger = true",
            true,
        );
        assert!(sync_of(&config).unwrap().trigger);
        assert!(validate_source_sync(&config).is_empty());
        let off = sync_config(
            "fivetran",
            24,
            "[pipeline.raw.source.discovery.sync]\nwait = true",
        );
        assert!(!sync_of(&off).unwrap().trigger);
    }

    /// The config digest feeds plan ids: a project that never sets the new
    /// keys must serialize exactly as before.
    #[test]
    fn unset_trigger_keys_do_not_change_the_serialized_config() {
        let config = sync_config(
            "fivetran",
            24,
            "[pipeline.raw.source.discovery.sync]\nwait = true",
        );
        let json = serde_json::to_string(&config).unwrap();
        assert!(!json.contains("trigger"), "{json}");
        assert!(!json.contains("allow_sync_trigger"), "{json}");
    }

    #[test]
    fn validate_refuses_trigger_without_wait() {
        let config = sync_config_with(
            "fivetran",
            24,
            "[pipeline.raw.source.discovery.sync]\ntrigger = true",
            true,
        );
        let errors = validate_source_sync(&config);
        assert_eq!(errors.len(), 1, "{errors:?}");
        assert!(errors[0].to_string().contains("needs wait = true"));
    }

    /// Opt-in check, config leg: a pipeline cannot turn on a trigger the
    /// credential owner did not allow.
    #[test]
    fn validate_refuses_trigger_without_the_adapter_opt_in() {
        let config = sync_config(
            "fivetran",
            24,
            "[pipeline.raw.source.discovery.sync]\nwait = true\ntrigger = true",
        );
        let errors = validate_source_sync(&config);
        assert_eq!(errors.len(), 1, "{errors:?}");
        assert!(
            errors[0]
                .to_string()
                .contains("allow_sync_trigger = true on [adapter.src]"),
            "{}",
            errors[0]
        );
        assert!(
            collect_loaded_config_errors(&config)
                .iter()
                .any(|e| matches!(e, ConfigError::SourceSyncInvalid { .. }))
        );
    }

    #[test]
    fn the_adapter_opt_in_alone_triggers_nothing() {
        let config = sync_config_with(
            "fivetran",
            24,
            "[pipeline.raw.source.discovery.sync]\nwait = true",
            true,
        );
        assert!(!sync_of(&config).unwrap().trigger);
        assert!(config.adapters["src"].allow_sync_trigger);
        assert!(validate_source_sync(&config).is_empty());
    }

    #[test]
    fn validate_refuses_a_poll_interval_below_the_floor() {
        let config = sync_config(
            "fivetran",
            24,
            "[pipeline.raw.source.discovery.sync]\nwait = true\npoll_interval_secs = 9",
        );
        let errors = validate_source_sync(&config);
        assert_eq!(errors.len(), 1, "{errors:?}");
        assert!(errors[0].to_string().contains("poll_interval_secs = 9"));
        let ok = sync_config(
            "fivetran",
            24,
            "[pipeline.raw.source.discovery.sync]\nwait = true\npoll_interval_secs = 10",
        );
        assert!(validate_source_sync(&ok).is_empty());
    }

    /// The boundary is inclusive: exactly half of the TTL passes, one second
    /// more is refused.
    #[test]
    fn validate_caps_the_timeout_at_half_the_in_flight_ttl() {
        let at_half = sync_config(
            "fivetran",
            2,
            "[pipeline.raw.source.discovery.sync]\nwait = true\nwait_timeout_secs = 3600",
        );
        assert!(validate_source_sync(&at_half).is_empty());
        let over = sync_config(
            "fivetran",
            2,
            "[pipeline.raw.source.discovery.sync]\nwait = true\nwait_timeout_secs = 3601",
        );
        let errors = validate_source_sync(&over);
        assert_eq!(errors.len(), 1, "{errors:?}");
        let text = errors[0].to_string();
        assert!(text.contains("in_flight_ttl_hours = 2"), "{text}");
        assert!(text.contains("3600 or less"), "{text}");
        // The default timeout (3600) needs a TTL of 2 hours or more.
        let default_timeout = sync_config(
            "fivetran",
            1,
            "[pipeline.raw.source.discovery.sync]\nwait = true",
        );
        assert_eq!(validate_source_sync(&default_timeout).len(), 1);
    }

    #[test]
    fn validate_refuses_a_zero_timeout() {
        let config = sync_config(
            "fivetran",
            24,
            "[pipeline.raw.source.discovery.sync]\nwait = true\nwait_timeout_secs = 0",
        );
        assert_eq!(validate_source_sync(&config).len(), 1);
    }

    #[test]
    fn validate_refuses_wait_on_an_adapter_that_cannot_report_sync_state() {
        let config = sync_config(
            "duckdb",
            24,
            "[pipeline.raw.source.discovery.sync]\nwait = true",
        );
        let errors = validate_source_sync(&config);
        assert_eq!(errors.len(), 1, "{errors:?}");
        assert!(errors[0].to_string().contains("needs a fivetran"));
    }

    #[test]
    fn airbyte_reports_sync_state_so_wait_and_trigger_are_valid() {
        let wait = sync_config(
            "airbyte",
            24,
            "[pipeline.raw.source.discovery.sync]\nwait = true",
        );
        assert!(validate_source_sync(&wait).is_empty());
        let trigger = sync_config_with(
            "airbyte",
            24,
            "[pipeline.raw.source.discovery.sync]\nwait = true\ntrigger = true",
            true,
        );
        assert!(config_has_airbyte_opt_in(&trigger));
        assert!(validate_source_sync(&trigger).is_empty());
    }

    fn config_has_airbyte_opt_in(config: &RockyConfig) -> bool {
        config.adapters["src"].adapter_type == "airbyte"
            && config.adapters["src"].allow_sync_trigger
    }

    /// Opt-in check, config leg, on Airbyte: the same gate as Fivetran.
    #[test]
    fn validate_refuses_an_airbyte_trigger_without_the_adapter_opt_in() {
        let config = sync_config(
            "airbyte",
            24,
            "[pipeline.raw.source.discovery.sync]\nwait = true\ntrigger = true",
        );
        let errors = validate_source_sync(&config);
        assert_eq!(errors.len(), 1, "{errors:?}");
        let text = errors[0].to_string();
        assert!(
            text.contains("allow_sync_trigger = true on [adapter.src]"),
            "{text}"
        );
        assert!(text.contains("Airbyte key"), "{text}");
    }

    #[test]
    fn validate_refuses_an_airbyte_trigger_without_wait() {
        let config = sync_config_with(
            "airbyte",
            24,
            "[pipeline.raw.source.discovery.sync]\ntrigger = true",
            true,
        );
        let errors = validate_source_sync(&config);
        assert_eq!(errors.len(), 1, "{errors:?}");
        assert!(errors[0].to_string().contains("needs wait = true"));
    }

    #[test]
    fn validate_refuses_wait_on_iceberg_discovery() {
        let config = sync_config(
            "iceberg",
            24,
            "[pipeline.raw.source.discovery.sync]\nwait = true",
        );
        let errors = validate_source_sync(&config);
        assert_eq!(errors.len(), 1, "{errors:?}");
        assert!(
            errors[0]
                .to_string()
                .contains("needs a fivetran or airbyte discovery adapter"),
            "{}",
            errors[0]
        );
    }

    #[test]
    fn inert_sync_tables_are_not_judged() {
        // wait = false: the other keys do nothing, so nothing is checked.
        let config = sync_config(
            "duckdb",
            1,
            "[pipeline.raw.source.discovery.sync]\nwait = false\npoll_interval_secs = 1\n\
             wait_timeout_secs = 999999",
        );
        assert!(validate_source_sync(&config).is_empty());
    }

    #[test]
    fn the_sync_validator_is_part_of_the_shared_chain() {
        let config = sync_config(
            "fivetran",
            24,
            "[pipeline.raw.source.discovery.sync]\nwait = true\npoll_interval_secs = 1",
        );
        assert!(
            collect_loaded_config_errors(&config)
                .iter()
                .any(|e| matches!(e, ConfigError::SourceSyncInvalid { .. }))
        );
    }

    #[test]
    fn validate_fivetran_cache_passes_when_block_absent() {
        let toml_str = fivetran_cache_base();
        let config: RockyConfig = toml::from_str(&toml_str).unwrap();
        let errors = validate_fivetran_cache(&config);
        assert!(
            errors.is_empty(),
            "no cache block must validate: {errors:?}"
        );
    }

    #[test]
    fn validate_fivetran_cache_none_backend_passes() {
        let mut toml_str = fivetran_cache_base();
        toml_str.push_str(
            r#"
[adapter.fivetran_main.cache]
backend = "none"
"#,
        );
        let config: RockyConfig = toml::from_str(&toml_str).unwrap();
        let errors = validate_fivetran_cache(&config);
        assert!(errors.is_empty(), "none backend must validate: {errors:?}");
    }

    #[test]
    fn validate_fivetran_cache_file_requires_file_root() {
        let mut toml_str = fivetran_cache_base();
        toml_str.push_str(
            r#"
[adapter.fivetran_main.cache]
backend = "file"
"#,
        );
        let config: RockyConfig = toml::from_str(&toml_str).unwrap();
        let errors = validate_fivetran_cache(&config);
        assert_eq!(errors.len(), 1, "got: {errors:?}");
        assert!(matches!(
            errors[0],
            ConfigError::FivetranCacheMissingField { ref field, ref backend, .. }
                if field == "file_root" && backend == "file"
        ));
    }

    #[test]
    fn validate_fivetran_cache_object_store_requires_url() {
        let mut toml_str = fivetran_cache_base();
        toml_str.push_str(
            r#"
[adapter.fivetran_main.cache]
backend = "object_store"
"#,
        );
        let config: RockyConfig = toml::from_str(&toml_str).unwrap();
        let errors = validate_fivetran_cache(&config);
        assert_eq!(errors.len(), 1, "got: {errors:?}");
        assert!(matches!(
            errors[0],
            ConfigError::FivetranCacheMissingField { ref field, ref backend, .. }
                if field == "object_store_url" && backend == "object_store"
        ));
    }

    #[test]
    fn validate_fivetran_cache_valkey_requires_url() {
        let mut toml_str = fivetran_cache_base();
        toml_str.push_str(
            r#"
[adapter.fivetran_main.cache]
backend = "valkey"
"#,
        );
        let config: RockyConfig = toml::from_str(&toml_str).unwrap();
        let errors = validate_fivetran_cache(&config);
        assert_eq!(errors.len(), 1, "got: {errors:?}");
        assert!(matches!(
            errors[0],
            ConfigError::FivetranCacheMissingField { ref field, ref backend, .. }
                if field == "valkey_url" && backend == "valkey"
        ));
    }

    #[test]
    fn validate_fivetran_cache_tiered_requires_both_urls() {
        // Both URLs missing — validate returns the first one
        // encountered (object_store_url, by current source order).
        let mut toml_str = fivetran_cache_base();
        toml_str.push_str(
            r#"
[adapter.fivetran_main.cache]
backend = "tiered"
"#,
        );
        let config: RockyConfig = toml::from_str(&toml_str).unwrap();
        let errors = validate_fivetran_cache(&config);
        assert_eq!(errors.len(), 1, "got: {errors:?}");
        assert!(matches!(
            errors[0],
            ConfigError::FivetranCacheMissingField { ref field, ref backend, .. }
                if (field == "object_store_url" || field == "valkey_url") && backend == "tiered"
        ));
    }

    #[test]
    fn validate_fivetran_cache_tiered_partial_misses_valkey() {
        // object_store_url present; valkey_url missing — must error
        // on `valkey_url`.
        let mut toml_str = fivetran_cache_base();
        toml_str.push_str(
            r#"
[adapter.fivetran_main.cache]
backend = "tiered"
object_store_url = "s3://b/p/"
"#,
        );
        let config: RockyConfig = toml::from_str(&toml_str).unwrap();
        let errors = validate_fivetran_cache(&config);
        assert_eq!(errors.len(), 1, "got: {errors:?}");
        assert!(matches!(
            errors[0],
            ConfigError::FivetranCacheMissingField { ref field, .. } if field == "valkey_url"
        ));
    }

    #[test]
    fn validate_fivetran_cache_tiered_fully_specified_passes() {
        let mut toml_str = fivetran_cache_base();
        toml_str.push_str(
            r#"
[adapter.fivetran_main.cache]
backend = "tiered"
object_store_url = "s3://b/p/"
valkey_url = "redis://localhost:6379/"
"#,
        );
        let config: RockyConfig = toml::from_str(&toml_str).unwrap();
        let errors = validate_fivetran_cache(&config);
        assert!(
            errors.is_empty(),
            "fully-specified tiered must validate: {errors:?}"
        );
    }

    #[test]
    fn validate_fivetran_cache_ignores_non_fivetran_adapter() {
        // A cache block dangling off a databricks adapter (won't be
        // wired in code, but mustn't fail validation either — the
        // walk filters by adapter type).
        let toml_str = r#"
[adapter.warehouse]
type = "databricks"
host = "x.cloud.databricks.com"
http_path = "/sql/1.0/warehouses/abc"
token = "t"

[pipeline.bronze]
type = "replication"
strategy = "incremental"
adapter = "warehouse"

[pipeline.bronze.source]
adapter = "warehouse"
catalog = "src"

[pipeline.bronze.source.schema_pattern]
prefix = "src__"
separator = "__"
components = ["source"]

[pipeline.bronze.target]
catalog_template = "wh"
schema_template = "raw__{source}"
"#;
        let config: RockyConfig = toml::from_str(toml_str).unwrap();
        let errors = validate_fivetran_cache(&config);
        assert!(
            errors.is_empty(),
            "non-fivetran adapter ignored: {errors:?}"
        );
    }

    // ---------------------------------------------------------------
    // FivetranRatelimitConfig + FivetranStampedeConfig +
    // FivetranCircuitBreakerConfig validation (resilience layers)
    // ---------------------------------------------------------------

    #[test]
    fn validate_fivetran_resilience_passes_when_blocks_absent() {
        let toml_str = fivetran_cache_base();
        let config: RockyConfig = toml::from_str(&toml_str).unwrap();
        let errors = validate_fivetran_resilience(&config);
        assert!(errors.is_empty(), "absent blocks must validate: {errors:?}");
    }

    #[test]
    fn validate_fivetran_ratelimit_file_default_passes() {
        let mut toml_str = fivetran_cache_base();
        toml_str.push_str(
            r#"
[adapter.fivetran_main.ratelimit]
backend = "file"
"#,
        );
        let config: RockyConfig = toml::from_str(&toml_str).unwrap();
        let errors = validate_fivetran_resilience(&config);
        assert!(errors.is_empty(), "file backend must validate: {errors:?}");
    }

    /// #2339: every Fivetran coordination URL can embed a password. None of
    /// them may print it in `Debug` or write it through `serde_json`, which
    /// is what the plan config snapshot and the config identity hash. The
    /// host must stay, because it says where the data lives.
    #[test]
    fn fivetran_coordination_urls_never_print_their_password() {
        let mut toml_str = fivetran_cache_base();
        toml_str.push_str(
            r#"
[adapter.fivetran_main.cache]
backend = "tiered"
object_store_url = "az://container/prefix/?sig=SAS_SECRET_TOKEN"
valkey_url = "rediss://default:CACHE_PW_SECRET@cache.example:6379/0"

[adapter.fivetran_main.ratelimit]
backend = "valkey"
valkey_url = "rediss://:RATELIMIT_PW_SECRET@ratelimit.example:6379"

[adapter.fivetran_main.stampede]
backend = "valkey"
valkey_url = "rediss://:STAMPEDE_PW_SECRET@stampede.example:6379"

[adapter.fivetran_main.circuit_breaker]
backend = "valkey"
valkey_url = "rediss://:BREAKER_PW_SECRET@breaker.example:6379"
"#,
        );
        let config: RockyConfig = toml::from_str(&toml_str).unwrap();
        let adapter = &config.adapters["fivetran_main"];
        let debug = format!("{adapter:?}");
        let json = serde_json::to_string(adapter).unwrap();
        let digest_json =
            crate::env_string::with_env_values_scope(|| serde_json::to_string(adapter).unwrap());
        // Test markers, not credentials: each must be absent from every form.
        for marker in [
            "SAS_SECRET_TOKEN",
            "CACHE_PW_SECRET",
            "RATELIMIT_PW_SECRET",
            "STAMPEDE_PW_SECRET",
            "BREAKER_PW_SECRET",
        ] {
            assert!(!debug.contains(marker), "{marker} leaked into Debug");
            assert!(!json.contains(marker), "{marker} leaked into JSON");
            assert!(
                !digest_json.contains(marker),
                "{marker} leaked into the digested JSON"
            );
        }
        for host in [
            "rediss://default:***@cache.example:6379/0",
            "rediss://:***@ratelimit.example:6379",
            "rediss://:***@stampede.example:6379",
            "rediss://:***@breaker.example:6379",
            "az://container/prefix/?***",
        ] {
            assert!(debug.contains(host), "{host} missing from Debug: {debug}");
            assert!(json.contains(host), "{host} missing from JSON: {json}");
        }
        // The client still connects with the full URL.
        let cache = adapter.cache.as_ref().unwrap();
        assert_eq!(
            cache.valkey_url.as_ref().unwrap().expose(),
            "rediss://default:CACHE_PW_SECRET@cache.example:6379/0"
        );
        assert!(validate_fivetran_cache(&config).is_empty());
        assert!(validate_fivetran_resilience(&config).is_empty());
    }

    #[test]
    fn validate_fivetran_ratelimit_valkey_requires_url() {
        let mut toml_str = fivetran_cache_base();
        toml_str.push_str(
            r#"
[adapter.fivetran_main.ratelimit]
backend = "valkey"
"#,
        );
        let config: RockyConfig = toml::from_str(&toml_str).unwrap();
        let errors = validate_fivetran_resilience(&config);
        assert_eq!(errors.len(), 1, "got: {errors:?}");
        assert!(matches!(
            errors[0],
            ConfigError::FivetranRatelimitMissingField { ref field, ref backend, .. }
                if field == "valkey_url" && backend == "valkey"
        ));
    }

    #[test]
    fn validate_fivetran_ratelimit_valkey_with_url_passes() {
        let mut toml_str = fivetran_cache_base();
        toml_str.push_str(
            r#"
[adapter.fivetran_main.ratelimit]
backend = "valkey"
valkey_url = "redis://localhost:6379/"
"#,
        );
        let config: RockyConfig = toml::from_str(&toml_str).unwrap();
        let errors = validate_fivetran_resilience(&config);
        assert!(
            errors.is_empty(),
            "valkey backend with url must validate: {errors:?}"
        );
    }

    #[test]
    fn validate_fivetran_stampede_none_default_passes() {
        let mut toml_str = fivetran_cache_base();
        toml_str.push_str(
            r#"
[adapter.fivetran_main.stampede]
backend = "none"
"#,
        );
        let config: RockyConfig = toml::from_str(&toml_str).unwrap();
        let errors = validate_fivetran_resilience(&config);
        assert!(errors.is_empty(), "none backend must validate: {errors:?}");
    }

    #[test]
    fn validate_fivetran_stampede_valkey_requires_url() {
        let mut toml_str = fivetran_cache_base();
        toml_str.push_str(
            r#"
[adapter.fivetran_main.stampede]
backend = "valkey"
"#,
        );
        let config: RockyConfig = toml::from_str(&toml_str).unwrap();
        let errors = validate_fivetran_resilience(&config);
        assert_eq!(errors.len(), 1, "got: {errors:?}");
        assert!(matches!(
            errors[0],
            ConfigError::FivetranStampedeMissingField { ref field, ref backend, .. }
                if field == "valkey_url" && backend == "valkey"
        ));
    }

    #[test]
    fn validate_fivetran_circuit_breaker_none_default_passes() {
        let mut toml_str = fivetran_cache_base();
        toml_str.push_str(
            r#"
[adapter.fivetran_main.circuit_breaker]
backend = "none"
"#,
        );
        let config: RockyConfig = toml::from_str(&toml_str).unwrap();
        let errors = validate_fivetran_resilience(&config);
        assert!(errors.is_empty(), "none backend must validate: {errors:?}");
    }

    #[test]
    fn validate_fivetran_circuit_breaker_valkey_requires_url() {
        let mut toml_str = fivetran_cache_base();
        toml_str.push_str(
            r#"
[adapter.fivetran_main.circuit_breaker]
backend = "valkey"
"#,
        );
        let config: RockyConfig = toml::from_str(&toml_str).unwrap();
        let errors = validate_fivetran_resilience(&config);
        assert_eq!(errors.len(), 1, "got: {errors:?}");
        assert!(matches!(
            errors[0],
            ConfigError::FivetranCircuitBreakerMissingField { ref field, ref backend, .. }
                if field == "valkey_url" && backend == "valkey"
        ));
    }

    #[test]
    fn validate_fivetran_resilience_full_block_passes() {
        // All three blocks present with valid Valkey URLs.
        let mut toml_str = fivetran_cache_base();
        toml_str.push_str(
            r#"
[adapter.fivetran_main.ratelimit]
backend = "valkey"
valkey_url = "redis://localhost:6379/"

[adapter.fivetran_main.stampede]
backend = "valkey"
valkey_url = "redis://localhost:6379/"
lock_ttl_seconds = 60
poll_timeout_seconds = 30

[adapter.fivetran_main.circuit_breaker]
backend = "valkey"
valkey_url = "redis://localhost:6379/"
failure_threshold = 5
window_seconds = 60
cooldown_seconds = 300
cooldown_max_seconds = 3600
"#,
        );
        let config: RockyConfig = toml::from_str(&toml_str).unwrap();
        let errors = validate_fivetran_resilience(&config);
        assert!(
            errors.is_empty(),
            "fully-specified resilience must validate: {errors:?}"
        );
    }

    #[test]
    fn validate_fivetran_resilience_ignores_non_fivetran_adapter() {
        // ratelimit block on a non-fivetran adapter is silently
        // ignored — won't be wired in code, mustn't error in
        // validation.
        let toml_str = r#"
[adapter.warehouse]
type = "databricks"
host = "x.cloud.databricks.com"
http_path = "/sql/1.0/warehouses/abc"
token = "t"

[adapter.warehouse.ratelimit]
backend = "valkey"
# valkey_url intentionally absent — would fail validation if checked

[pipeline.bronze]
type = "replication"
strategy = "incremental"
adapter = "warehouse"

[pipeline.bronze.source]
adapter = "warehouse"
catalog = "src"

[pipeline.bronze.source.schema_pattern]
prefix = "src__"
separator = "__"
components = ["source"]

[pipeline.bronze.target]
catalog_template = "wh"
schema_template = "raw__{source}"
"#;
        // Note: TOML parsing won't accept the ratelimit block on a
        // non-fivetran adapter when `deny_unknown_fields` is on at
        // AdapterConfig — but the field is declared on AdapterConfig
        // itself (as Option<...>), so parsing succeeds; the validator
        // is what filters.
        let parsed: Result<RockyConfig, _> = toml::from_str(toml_str);
        if let Ok(config) = parsed {
            let errors = validate_fivetran_resilience(&config);
            assert!(
                errors.is_empty(),
                "non-fivetran adapter must be ignored by validator: {errors:?}"
            );
        }
    }

    #[test]
    fn retry_config_threads_through_fivetran_adapter() {
        // Regression: the `[adapter.fivetran.retry]` block is part
        // of AdapterConfig (shared with every adapter type). This
        // test pins that a fivetran adapter's `retry` deserializes
        // and round-trips through `load_rocky_config`. The bonus
        // task item flagged this knob as "API-only"; this confirms
        // it's also TOML-wired.
        let toml_str = r#"
[adapter.fivetran_main]
type = "fivetran"
kind = "discovery"
api_key = "k"
api_secret = "s"
destination_id = "dest_x"

[adapter.fivetran_main.retry]
max_retries = 8
initial_backoff_ms = 1000
max_backoff_ms = 60000

[pipeline.bronze]
type = "replication"
strategy = "incremental"
adapter = "fivetran_main"

[pipeline.bronze.source]
adapter = "fivetran_main"

[pipeline.bronze.source.schema_pattern]
prefix = "src__"
separator = "__"
components = ["source"]

[pipeline.bronze.target]
catalog_template = "wh"
schema_template = "raw__{source}"
"#;
        let config: RockyConfig = toml::from_str(toml_str).expect("retry block must deserialize");
        let fv = &config.adapters["fivetran_main"];
        assert_eq!(fv.retry.max_retries, 8);
        assert_eq!(fv.retry.initial_backoff_ms, 1000);
        assert_eq!(fv.retry.max_backoff_ms, 60000);
    }

    #[test]
    fn test_cross_source_overlap_key_mutual_exclusion() {
        let cfg = |keys: Vec<&str>, key_expr: Option<&str>| CrossSourceOverlapConfig {
            keys: keys.into_iter().map(String::from).collect(),
            key_expr: key_expr.map(String::from),
            severity: crate::tests::TestSeverity::Error,
            max_overlap_rows: 0,
            sample: 20,
        };
        // keys only → the column list.
        assert_eq!(
            cfg(vec!["a", "b"], None).resolved_key_exprs().unwrap(),
            vec!["a".to_string(), "b".to_string()]
        );
        // key_expr only → single-element list.
        assert_eq!(
            cfg(vec![], Some("md5(a||b)")).resolved_key_exprs().unwrap(),
            vec!["md5(a||b)".to_string()]
        );
        // both set → error; neither set → error.
        assert!(cfg(vec!["a"], Some("x")).resolved_key_exprs().is_err());
        assert!(cfg(vec![], None).resolved_key_exprs().is_err());
        // invalid column name is rejected (injection guard on `keys`).
        assert!(cfg(vec!["a; DROP"], None).resolved_key_exprs().is_err());
    }

    #[test]
    fn fulfill_block_parses_both_driver_variants_with_defaults() {
        let raw = r#"
[adapter]
type = "duckdb"
path = "wh.duckdb"

[pipeline.p]
type = "transformation"
models = "models/**"

[pipeline.p.target]
adapter = "default"

[fulfill]
briefs_dir = "briefs"
strict_dialect = true

[fulfill.driver]
type = "subprocess"
command = ["claude", "-p", "{brief}"]
env_allow = ["ANTHROPIC_API_KEY"]
"#;
        let cfg = parse_rocky_config_str(raw).expect("parses");
        assert_eq!(
            cfg.fulfill.briefs_dir.as_deref(),
            Some(std::path::Path::new("briefs"))
        );
        assert!(cfg.fulfill.strict_dialect);
        match cfg.fulfill.driver.expect("driver") {
            FulfillDriverConfig::Subprocess {
                command,
                env_allow,
                timeout_seconds,
                kill_grace_seconds,
            } => {
                assert_eq!(command, vec!["claude", "-p", "{brief}"]);
                assert_eq!(env_allow, vec!["ANTHROPIC_API_KEY"]);
                assert_eq!(timeout_seconds, 900, "frozen default");
                assert_eq!(kill_grace_seconds, 30, "frozen default");
            }
            other => panic!("expected subprocess, got {other:?}"),
        }

        let raw_replay = r#"
[adapter]
type = "duckdb"
path = "wh.duckdb"

[pipeline.p]
type = "transformation"
models = "models/**"

[pipeline.p.target]
adapter = "default"

[fulfill.driver]
type = "replay"
session = "replay/session.json"
"#;
        let cfg = parse_rocky_config_str(raw_replay).expect("parses");
        match cfg.fulfill.driver.expect("driver") {
            FulfillDriverConfig::Replay { session } => {
                assert_eq!(session, std::path::PathBuf::from("replay/session.json"));
            }
            other => panic!("expected replay, got {other:?}"),
        }
    }

    #[test]
    fn fulfill_block_is_strict_and_optional() {
        // Absent block → default (no driver, no briefs_dir).
        let raw = r#"
[adapter]
type = "duckdb"
path = "wh.duckdb"

[pipeline.p]
type = "transformation"
models = "models/**"

[pipeline.p.target]
adapter = "default"
"#;
        let cfg = parse_rocky_config_str(raw).expect("parses");
        assert!(cfg.fulfill.driver.is_none());
        assert!(cfg.fulfill.briefs_dir.is_none());
        assert!(!cfg.fulfill.strict_dialect);
        // Unset serializes as before the key existed.
        assert!(
            !serde_json::to_string(&cfg.fulfill)
                .expect("serializes")
                .contains("strict_dialect")
        );

        // Unknown keys are rejected, never shimmed — in the block and in
        // the driver variant.
        for (bad, needle) in [
            ("[fulfill]\nunknown_key = 1\n", "unknown_key"),
            (
                "[fulfill.driver]\ntype = \"replay\"\nsession = \"s.json\"\nextra = 1\n",
                "extra",
            ),
            ("[fulfill.driver]\ntype = \"telepathy\"\n", "telepathy"),
        ] {
            let raw = format!(
                "[adapter]\ntype = \"duckdb\"\npath = \"wh.duckdb\"\n\n\
                 [pipeline.p]\ntype = \"transformation\"\nmodels = \"models/**\"\n\n\
                 [pipeline.p.target]\nadapter = \"default\"\n\n{bad}"
            );
            let err = parse_rocky_config_str(&raw).expect_err("must reject");
            assert!(
                format!("{err}").contains(needle),
                "error for {bad:?} should mention {needle}: {err}"
            );
        }
    }

    // ---- AdapterConfig::endpoint_identity ----

    fn adapter_from_toml(body: &str) -> AdapterConfig {
        toml::from_str(body).expect("adapter block parses")
    }

    /// The DuckDB extension settings parse, and are absent by default.
    #[test]
    fn duckdb_extension_settings_parse_and_default_off() {
        let plain = adapter_from_toml("type = \"duckdb\"\n");
        assert!(plain.extension_directory.is_none());
        assert!(!plain.offline);

        let set = adapter_from_toml(
            "type = \"duckdb\"\nextension_directory = \"/opt/duckdb-ext\"\noffline = true\n",
        );
        assert_eq!(
            set.extension_directory.expose_opt(),
            Some("/opt/duckdb-ext")
        );
        assert!(set.offline);
    }

    const ATTACH_BLOCK: &str = r#"
[adapter]
type = "duckdb"

[[adapter.attach]]
alias = "lk"
type = "iceberg"
warehouse = "demo"
endpoint = "http://localhost:8181/catalog"

[adapter.attach.s3]
key_id = "KEY-ID-ATTACH"
secret = "SECRET-ATTACH-123"
url_style = "path"
use_ssl = false
"#;

    /// `[[attach]]` parses, defaults `authorization` to `none`, and never
    /// prints the S3 secret.
    #[test]
    fn duckdb_attach_parses_and_redacts_the_secret() {
        let cfg = parse_rocky_config_str(ATTACH_BLOCK).expect("parses");
        let adapter = &cfg.adapters["default"];
        assert_eq!(adapter.attach.len(), 1);
        let DuckDbAttach::Iceberg(entry) = &adapter.attach[0] else {
            panic!("an Iceberg entry");
        };
        assert_eq!(entry.alias, "lk");
        assert_eq!(entry.authorization, DuckDbAttachAuthorization::None);
        let s3 = entry.s3.as_ref().expect("s3 block");
        assert_eq!(s3.url_style, Some(S3UrlStyle::Path));
        assert_eq!(s3.use_ssl, Some(false));
        assert!(!format!("{adapter:?}").contains("SECRET-ATTACH-123"));
        assert!(
            !serde_json::to_string(adapter)
                .unwrap()
                .contains("SECRET-ATTACH-123")
        );
        assert!(validate_duckdb_attachments(&cfg).is_empty());
    }

    /// No attachment: the key is absent from the serialized adapter, so a
    /// recorded config digest is unchanged.
    #[test]
    fn duckdb_attach_is_skipped_when_empty() {
        let plain = adapter_from_toml("type = \"duckdb\"\n");
        assert!(!serde_json::to_string(&plain).unwrap().contains("attach"));
    }

    #[test]
    fn duckdb_attach_refuses_unknown_keys_and_authorizations() {
        for (bad, needle) in [
            (
                ATTACH_BLOCK.replace("warehouse = \"demo\"", "warehouse = \"demo\"\nwarehous = 1"),
                "warehous",
            ),
            (
                ATTACH_BLOCK.replace("type = \"iceberg\"", "type = \"delta\""),
                "delta",
            ),
            (
                ATTACH_BLOCK.replace(
                    "warehouse = \"demo\"",
                    "warehouse = \"demo\"\nauthorization = \"oauth2\"",
                ),
                "oauth2",
            ),
        ] {
            let err = parse_rocky_config_str(&bad).expect_err("must reject");
            assert!(format!("{err}").contains(needle), "{needle}: {err}");
        }
    }

    #[test]
    fn duckdb_attach_validation_refuses_bad_aliases_and_other_types() {
        let cases = [
            (
                ATTACH_BLOCK.replace("alias = \"lk\"", "alias = \"memory\""),
                "built-in",
            ),
            (
                ATTACH_BLOCK.replace("alias = \"lk\"", "alias = \"lk-1\""),
                "attach[0].alias",
            ),
            (
                ATTACH_BLOCK.replace("type = \"duckdb\"", "type = \"databricks\""),
                "only a type = \"duckdb\"",
            ),
            (
                format!(
                    "{ATTACH_BLOCK}\n[[adapter.attach]]\nalias = \"LK\"\ntype = \"iceberg\"\n\
                     warehouse = \"w\"\nendpoint = \"http://x\"\n"
                ),
                "used by another",
            ),
            (
                format!(
                    "{ATTACH_BLOCK}\n[[adapter.attach]]\nalias = \"lk2\"\ntype = \"iceberg\"\n\
                     warehouse = \"w\"\nendpoint = \"http://x\"\n[adapter.attach.s3]\n\
                     scope = \"s3://b\"\n"
                ),
                "attach[0].s3 has no `scope`",
            ),
        ];
        for (toml_text, needle) in cases {
            let cfg = parse_rocky_config_str(&toml_text).expect("parses");
            let errors = validate_duckdb_attachments(&cfg);
            assert!(
                errors.iter().any(|e| e.to_string().contains(needle)),
                "{needle}: {errors:?}"
            );
        }
    }

    const DUCKLAKE_BLOCK: &str = r#"
[adapter]
type = "duckdb"
path = "warehouse.duckdb"

[[adapter.attach]]
alias = "dl"
type = "ducklake"
metadata_path = "lake/metadata.ducklake"
data_path = "lake/data/"
"#;

    /// `type = "ducklake"` parses into its own variant, next to an Iceberg
    /// entry whose TOML is unchanged.
    #[test]
    fn duckdb_attach_parses_a_ducklake_entry() {
        let text = format!(
            "{DUCKLAKE_BLOCK}\n[[adapter.attach]]\nalias = \"lk\"\ntype = \"iceberg\"\n\
             warehouse = \"w\"\nendpoint = \"http://x\"\n"
        );
        let cfg = parse_rocky_config_str(&text).expect("parses");
        let attach = &cfg.adapters["default"].attach;
        let DuckDbAttach::DuckLake(dl) = &attach[0] else {
            panic!("a DuckLake entry: {attach:?}");
        };
        assert_eq!(dl.alias, "dl");
        assert_eq!(dl.metadata_path.expose(), "lake/metadata.ducklake");
        assert_eq!(
            dl.data_path.as_ref().map(EnvString::expose),
            Some("lake/data/")
        );
        assert_eq!(attach[0].kind(), crate::traits::CatalogKind::DuckLake);
        assert_eq!(attach[1].kind(), crate::traits::CatalogKind::IcebergRest);
        assert!(validate_duckdb_attachments(&cfg).is_empty());
        // Iceberg keys are refused on a DuckLake entry.
        let bad = DUCKLAKE_BLOCK.replace(
            "data_path = \"lake/data/\"",
            "data_path = \"lake/data/\"\nwarehouse = \"w\"",
        );
        let err = parse_rocky_config_str(&bad).expect_err("must reject");
        assert!(err.to_string().contains("warehouse"), "{err}");
    }

    #[test]
    fn duckdb_attach_validation_refuses_bad_ducklake_entries() {
        let cases = [
            (
                DUCKLAKE_BLOCK.replace("alias = \"dl\"", "alias = \"__ducklake_metadata_x\""),
                "__ducklake_metadata_",
            ),
            (
                DUCKLAKE_BLOCK.replace("lake/metadata.ducklake", "warehouse.duckdb"),
                "adapter's own `path`",
            ),
            (
                DUCKLAKE_BLOCK.replace("lake/metadata.ducklake", "./warehouse.duckdb"),
                "adapter's own `path`",
            ),
            (
                DUCKLAKE_BLOCK.replace("lake/metadata.ducklake", "sqlite:meta.db"),
                "not a local file",
            ),
            (
                DUCKLAKE_BLOCK.replace("lake/metadata.ducklake", "postgres:dbname=x"),
                "not a local file",
            ),
            (
                DUCKLAKE_BLOCK.replace("lake/metadata.ducklake", ""),
                "metadata_path is empty",
            ),
            (
                DUCKLAKE_BLOCK.replace("lake/data/", "gs://bucket/x"),
                "only a local directory",
            ),
            (
                DUCKLAKE_BLOCK.replace("lake/data/", "s3://bucket/x/"),
                "only a local directory",
            ),
            (
                format!("{DUCKLAKE_BLOCK}\n[adapter.attach.s3]\nkey_id = \"k\"\n"),
                "has no S3 secret",
            ),
        ];
        for (toml_text, needle) in cases {
            let cfg = parse_rocky_config_str(&toml_text).expect("parses");
            let errors = validate_duckdb_attachments(&cfg);
            assert!(
                errors.iter().any(|e| e.to_string().contains(needle)),
                "{needle}: {errors:?}"
            );
        }
    }

    /// Every credential and principal field an adapter block can carry,
    /// each with a value distinctive enough to grep for.
    const CREDENTIAL_FIELDS: &str = r#"
token = "dapi-TOKEN-1234"
client_id = "CLIENT-ID-0"
client_secret = "CLIENT-SECRET-5678"
api_key = "API-KEY-1"
api_secret = "API-SECRET-2"
username = "USER-alice"
password = "PASSWORD-9"
oauth_token = "OAUTH-TOKEN-abc"
private_key_path = "/keys/PRIVATE-KEY.p8"
pat = "PAT-xyz"
role = "ROLE-loader"
"#;

    /// The same values, each paired with the field it came from so a failure
    /// can name the field without printing what leaked.
    const CREDENTIAL_VALUES: [(&str, &str); 11] = [
        ("token", "dapi-TOKEN-1234"),
        ("client_id", "CLIENT-ID-0"),
        ("client_secret", "CLIENT-SECRET-5678"),
        ("api_key", "API-KEY-1"),
        ("api_secret", "API-SECRET-2"),
        ("username", "USER-alice"),
        ("password", "PASSWORD-9"),
        ("oauth_token", "OAUTH-TOKEN-abc"),
        ("private_key_path", "PRIVATE-KEY"),
        ("pat", "PAT-xyz"),
        ("role", "ROLE-loader"),
    ];

    /// The identity, both as rendered for messages and as persisted in a
    /// checkpoint, carries none of the credential or principal values —
    /// and none of the extra `leaked` values the caller names (a token
    /// smuggled through a host URL, say).
    fn assert_identity_is_location_only(adapter: &AdapterConfig, leaked: &[&str]) {
        let identity = adapter.endpoint_identity();
        let rendered = identity.to_string();
        let persisted = serde_json::to_string(&identity).unwrap();
        let named = CREDENTIAL_VALUES
            .iter()
            .copied()
            .chain(leaked.iter().map(|value| ("caller-supplied", *value)));
        for (field, value) in named {
            for (form, text) in [("rendered", &rendered), ("persisted", &persisted)] {
                // A test that guards against leaking a credential must not
                // print one itself. Name the field that leaked and mask its
                // value inside the identity being reported.
                assert!(
                    !text.contains(value),
                    "{}: {form} identity leaks the {field} value: {:?}",
                    adapter.adapter_type,
                    text.replace(value, "<leaked>")
                );
            }
        }
        assert!(
            !rendered.contains("***"),
            "{}: identity must not carry a redaction placeholder either: {rendered:?}",
            adapter.adapter_type
        );
    }

    fn locators(pairs: &[(&str, &str)]) -> std::collections::BTreeMap<String, String> {
        pairs
            .iter()
            .map(|(key, value)| (key.to_string(), value.to_string()))
            .collect()
    }

    /// The expected `host_route_digest` for a route each test spells out in
    /// full. What is pinned is the digest's *input*, not the hash function.
    fn route_digest(route: &str) -> String {
        format!("blake3:{}", blake3::hash(route.as_bytes()).to_hex())
    }

    #[test]
    fn duckdb_identity_has_no_credentials() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("wh.duckdb");
        std::fs::write(&file, b"").unwrap();
        let adapter = adapter_from_toml(&format!(
            "type = \"duckdb\"\npath = \"{}\"\n{CREDENTIAL_FIELDS}",
            file.display()
        ));
        assert_identity_is_location_only(&adapter, &[]);
        assert_eq!(
            adapter.endpoint_identity(),
            EndpointIdentity {
                adapter_type: "duckdb".to_string(),
                locators: locators(&[(
                    "path",
                    &std::fs::canonicalize(&file).unwrap().display().to_string()
                )]),
            }
        );
    }

    #[test]
    fn databricks_identity_has_no_credentials() {
        let adapter = adapter_from_toml(&format!(
            r#"
type = "databricks"
host = "https://USER-alice:URL-SECRET@adb-1.azuredatabricks.net/?token=QUERY-SECRET#FRAG-SECRET"
http_path = "/sql/1.0/warehouses/abc"
timeout_secs = 30
{CREDENTIAL_FIELDS}"#
        ));
        assert_identity_is_location_only(&adapter, &["URL-SECRET", "QUERY-SECRET", "FRAG-SECRET"]);
        assert_eq!(
            adapter.endpoint_identity(),
            EndpointIdentity {
                adapter_type: "databricks".to_string(),
                locators: locators(&[
                    ("host", "https://adb-1.azuredatabricks.net"),
                    (
                        "host_route_digest",
                        &route_digest(
                            "https://adb-1.azuredatabricks.net/?token=QUERY-SECRET#FRAG-SECRET"
                        ),
                    ),
                    ("http_path", "/sql/1.0/warehouses/abc"),
                ]),
            }
        );
    }

    #[test]
    fn snowflake_identity_has_no_credentials() {
        let adapter = adapter_from_toml(&format!(
            r#"
type = "snowflake"
account = "xy12345.us-east-1"
host = "https://USER-alice:URL-SECRET@xy12345.us-east-1.snowflakecomputing.com/session/TOKEN-SECRET"
warehouse = "COMPUTE_WH"
database = "ANALYTICS"
{CREDENTIAL_FIELDS}"#
        ));
        assert_identity_is_location_only(&adapter, &["URL-SECRET", "TOKEN-SECRET"]);
        // `warehouse` is configured above and is deliberately absent below:
        // it is compute, not location (#1584).
        assert_eq!(
            adapter.endpoint_identity(),
            EndpointIdentity {
                adapter_type: "snowflake".to_string(),
                locators: locators(&[
                    ("account", "xy12345.us-east-1"),
                    ("database", "ANALYTICS"),
                    ("host", "https://xy12345.us-east-1.snowflakecomputing.com"),
                    (
                        "host_route_digest",
                        &route_digest(
                            "https://xy12345.us-east-1.snowflakecomputing.com/session/TOKEN-SECRET"
                        ),
                    ),
                ]),
            }
        );
    }

    #[test]
    fn bigquery_identity_has_no_credentials() {
        let adapter = adapter_from_toml(&format!(
            "type = \"bigquery\"\nproject_id = \"my-proj\"\nlocation = \"EU\"\n{CREDENTIAL_FIELDS}"
        ));
        assert_identity_is_location_only(&adapter, &[]);
        assert_eq!(
            adapter.endpoint_identity(),
            EndpointIdentity {
                adapter_type: "bigquery".to_string(),
                locators: locators(&[("project_id", "my-proj")]),
            }
        );
    }

    /// The reproduced leak: a Trino coordinator reached through a proxy
    /// whose path carries a token. Only `scheme://host[:port]` is shown;
    /// the route survives as a digest, so the path still routes.
    #[test]
    fn trino_identity_has_no_credentials() {
        let adapter = adapter_from_toml(&format!(
            r#"
type = "trino"
host = "https://USER-alice:URL-SECRET@proxy.example.com:8443/tenant/x/token/PATH-SECRET/?token=QUERY-SECRET#FRAG-SECRET"
database = "hive"
{CREDENTIAL_FIELDS}"#
        ));
        assert_identity_is_location_only(
            &adapter,
            &["URL-SECRET", "PATH-SECRET", "QUERY-SECRET", "FRAG-SECRET"],
        );
        assert_eq!(
            adapter.endpoint_identity(),
            EndpointIdentity {
                adapter_type: "trino".to_string(),
                locators: locators(&[
                    ("catalog", "hive"),
                    ("host", "https://proxy.example.com:8443"),
                    (
                        "host_route_digest",
                        &route_digest(
                            "https://proxy.example.com:8443/tenant/x/token/PATH-SECRET/?token=QUERY-SECRET#FRAG-SECRET"
                        ),
                    ),
                ]),
            }
        );
    }

    #[test]
    fn fivetran_identity_has_no_credentials() {
        let adapter = adapter_from_toml(&format!(
            "type = \"fivetran\"\ndestination_id = \"dest_1\"\n{CREDENTIAL_FIELDS}"
        ));
        assert_identity_is_location_only(&adapter, &[]);
        assert_eq!(
            adapter.endpoint_identity(),
            EndpointIdentity {
                adapter_type: "fivetran".to_string(),
                locators: locators(&[("destination_id", "dest_1")]),
            }
        );
    }

    #[test]
    fn airbyte_iceberg_and_manual_identities_have_no_credentials() {
        for adapter_type in ["airbyte", "iceberg"] {
            let adapter = adapter_from_toml(&format!(
                "type = \"{adapter_type}\"\nhost = \"https://USER-alice:URL-SECRET@svc.example.com/api/PATH-SECRET\"\n{CREDENTIAL_FIELDS}"
            ));
            assert_identity_is_location_only(&adapter, &["URL-SECRET", "PATH-SECRET"]);
            assert_eq!(
                adapter.endpoint_identity(),
                EndpointIdentity {
                    adapter_type: adapter_type.to_string(),
                    locators: locators(&[
                        ("host", "https://svc.example.com"),
                        (
                            "host_route_digest",
                            &route_digest("https://svc.example.com/api/PATH-SECRET"),
                        ),
                    ]),
                }
            );
        }
        let manual = adapter_from_toml(&format!("type = \"manual\"\n{CREDENTIAL_FIELDS}"));
        assert_identity_is_location_only(&manual, &[]);
        assert_eq!(
            manual.endpoint_identity(),
            EndpointIdentity {
                adapter_type: "manual".to_string(),
                locators: locators(&[]),
            }
        );
    }

    #[test]
    fn unknown_adapter_identity_has_no_credentials() {
        let adapter = adapter_from_toml(&format!(
            r#"
type = "some_future_adapter"
host = "https://USER-alice:URL-SECRET@wh.example.com/api/PATH-SECRET"
http_path = "/gw"
account = "acct"
database = "db"
project_id = "proj"
destination_id = "dest"
warehouse = "WH"
{CREDENTIAL_FIELDS}
[extra]
x_token = "EXTRA-SECRET"
"#
        ));
        assert_identity_is_location_only(&adapter, &["URL-SECRET", "PATH-SECRET", "EXTRA-SECRET"]);
        assert_eq!(
            adapter.endpoint_identity(),
            EndpointIdentity {
                adapter_type: "some_future_adapter".to_string(),
                locators: locators(&[
                    ("account", "acct"),
                    ("database", "db"),
                    ("destination_id", "dest"),
                    ("host", "https://wh.example.com"),
                    (
                        "host_route_digest",
                        &route_digest("https://wh.example.com/api/PATH-SECRET"),
                    ),
                    ("http_path", "/gw"),
                    ("project_id", "proj"),
                ]),
            }
        );
    }

    /// The identity is the data location, not the principal: who connects
    /// never changes it, and a session that pins no database is one
    /// endpoint per account whoever opens it.
    #[test]
    fn snowflake_identity_is_the_location_not_the_principal() {
        let as_alice = adapter_from_toml(
            "type = \"snowflake\"\naccount = \"xy12345.us-east-1\"\nusername = \"alice\"\nrole = \"LOADER\"\ndatabase = \"ANALYTICS\"\n",
        );
        let as_bob = adapter_from_toml(
            "type = \"snowflake\"\naccount = \"xy12345.us-east-1\"\nusername = \"bob\"\nrole = \"ADMIN\"\ndatabase = \"ANALYTICS\"\ntimeout_secs = 900\n",
        );
        assert_eq!(as_alice.endpoint_identity(), as_bob.endpoint_identity());

        // The reproduced collapse: a PAT/OAuth session with no username and
        // no database. It is `snowflake account=<acct>` on purpose — the
        // identity never stands a user in for the missing database.
        let pat_session = adapter_from_toml(
            "type = \"snowflake\"\naccount = \"xy12345.us-east-1\"\npat = \"PAT-xyz\"\n",
        );
        assert_eq!(
            pat_session.endpoint_identity().to_string(),
            "snowflake account=xy12345.us-east-1"
        );
        let unpinned_as_bob = adapter_from_toml(
            "type = \"snowflake\"\naccount = \"xy12345.us-east-1\"\nusername = \"bob\"\n",
        );
        assert_eq!(
            pat_session.endpoint_identity(),
            unpinned_as_bob.endpoint_identity()
        );

        // The location fields do move the identity.
        let other_account = adapter_from_toml(
            "type = \"snowflake\"\naccount = \"zz99999.eu-west-1\"\ndatabase = \"ANALYTICS\"\n",
        );
        assert_ne!(
            as_alice.endpoint_identity(),
            other_account.endpoint_identity()
        );
        let other_database = adapter_from_toml(
            "type = \"snowflake\"\naccount = \"xy12345.us-east-1\"\nusername = \"alice\"\nrole = \"LOADER\"\ndatabase = \"REPORTING\"\n",
        );
        assert_ne!(
            as_alice.endpoint_identity(),
            other_database.endpoint_identity(),
            "the database is where the data lands and must separate two endpoints"
        );

        // Compute does not. These two differ in `warehouse` and in nothing
        // else. A warehouse resolves no name — it selects the compute that
        // runs the statement, never the database a write lands in — so they
        // are one endpoint, and resizing compute between runs no longer
        // refuses a resume (#1584).
        let compute_wh = adapter_from_toml(
            "type = \"snowflake\"\naccount = \"xy12345.us-east-1\"\ndatabase = \"ANALYTICS\"\nwarehouse = \"COMPUTE_WH\"\n",
        );
        let xlarge_wh = adapter_from_toml(
            "type = \"snowflake\"\naccount = \"xy12345.us-east-1\"\ndatabase = \"ANALYTICS\"\nwarehouse = \"XLARGE_WH\"\n",
        );
        assert_eq!(
            compute_wh.endpoint_identity(),
            xlarge_wh.endpoint_identity(),
            "two configs differing only in compute are one data location"
        );
        assert!(
            !compute_wh
                .endpoint_identity()
                .locators
                .contains_key("warehouse"),
            "warehouse is compute, not location, and must not be a locator"
        );
    }

    #[test]
    fn duckdb_endpoint_identity_canonicalizes_the_path() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("wh.duckdb");
        std::fs::write(&file, b"").unwrap();
        let canonical = std::fs::canonicalize(&file).unwrap();

        let spelled_directly = adapter_from_toml(&format!(
            "type = \"duckdb\"\npath = \"{}\"\n",
            file.display()
        ));
        let spelled_with_dot = adapter_from_toml(&format!(
            "type = \"duckdb\"\npath = \"{}\"\n",
            dir.path().join(".").join("wh.duckdb").display()
        ));
        assert_eq!(
            spelled_directly.endpoint_identity().to_string(),
            format!("duckdb path={}", canonical.display())
        );
        assert_eq!(
            spelled_directly.endpoint_identity(),
            spelled_with_dot.endpoint_identity()
        );

        let elsewhere = adapter_from_toml(&format!(
            "type = \"duckdb\"\npath = \"{}\"\n",
            dir.path().join("other.duckdb").display()
        ));
        assert_ne!(
            spelled_directly.endpoint_identity(),
            elsewhere.endpoint_identity(),
            "a file that does not exist yet still gets its own absolute identity"
        );
        assert!(
            elsewhere.endpoint_identity().locators["path"].ends_with("other.duckdb"),
            "{}",
            elsewhere.endpoint_identity()
        );

        // In-memory DuckDB never outlives its process, so the identity is
        // pinned to this process and can never match from another one.
        let in_memory = adapter_from_toml("type = \"duckdb\"\n");
        assert_eq!(
            in_memory.endpoint_identity().to_string(),
            format!("duckdb path=:memory: pid={}", std::process::id())
        );
    }

    #[test]
    fn sanitize_host_locator_keeps_only_scheme_host_and_port() {
        assert_eq!(
            sanitize_host_locator("https://alice:s3cret@trino.example.com:8443/path?x=1#frag"),
            "https://trino.example.com:8443"
        );
        assert_eq!(
            sanitize_host_locator("https://proxy/tenant/x/token/SECRET/"),
            "https://proxy"
        );
        assert_eq!(sanitize_host_locator("alice:pw@host"), "host");
        assert_eq!(
            sanitize_host_locator("alice:pw@host:8443/gw/SECRET"),
            "host:8443"
        );
        assert_eq!(sanitize_host_locator("https://host/a@b"), "https://host");
        assert_eq!(
            sanitize_host_locator("https://adb-1.azuredatabricks.net"),
            "https://adb-1.azuredatabricks.net"
        );
        assert_eq!(
            sanitize_host_locator("https://[::1]:8443/x"),
            "https://[::1]:8443"
        );
        // Equivalent spellings of one coordinator agree.
        assert_eq!(
            sanitize_host_locator("https://trino.example/"),
            sanitize_host_locator("https://trino.example")
        );
        assert_eq!(
            sanitize_host_locator("https://host?token=T"),
            "https://host"
        );
        assert_eq!(sanitize_host_locator(""), "");
    }

    /// A `://` after the first `/` is inside the path, not a scheme. Read
    /// as a scheme it would end the authority far to the right, and the
    /// shown host — which a scope-mismatch message prints — would carry the
    /// userinfo and the path with it.
    #[test]
    fn a_late_scheme_delimiter_does_not_reopen_the_shown_host() {
        assert_eq!(
            sanitize_host_locator("alice:pw@gw/tenant/SECRET://tail"),
            "gw"
        );
        let adapter = adapter_from_toml(
            "type = \"trino\"\nhost = \"alice:URL-SECRET@gw/tenant/PATH-SECRET://tail\"\ndatabase = \"hive\"\n",
        );
        assert_identity_is_location_only(&adapter, &["URL-SECRET", "PATH-SECRET"]);
        assert_eq!(adapter.endpoint_identity().locators["host"], "gw");
        // The route still routes: the path behind that host separates it
        // from another tenant on the same gateway.
        assert_ne!(
            adapter.endpoint_identity(),
            adapter_from_toml(
                "type = \"trino\"\nhost = \"alice:URL-SECRET@gw/tenant/OTHER://tail\"\ndatabase = \"hive\"\n",
            )
            .endpoint_identity()
        );
    }

    /// A `://` reached after the first `?` or `#` is inside the query or the
    /// fragment, not a scheme. Read as a scheme it ends the authority at the
    /// far right, and the whole credential-bearing prefix lands in the shown
    /// host — which a checkpoint stores and a scope-mismatch message prints.
    #[test]
    fn a_scheme_delimiter_inside_a_query_or_fragment_does_not_reopen_the_shown_host() {
        assert_eq!(
            sanitize_host_locator("alice:pw@gw?next=SECRET://tail"),
            "gw"
        );
        assert_eq!(
            sanitize_host_locator("alice:pw@gw#next=SECRET://tail"),
            "gw"
        );
        assert_eq!(
            sanitize_host_locator("https://alice:pw@gw:8443?next=SECRET://tail"),
            "https://gw:8443"
        );

        for tail in ["?next=PATH-SECRET://tail", "#next=PATH-SECRET://tail"] {
            let adapter = adapter_from_toml(&format!(
                "type = \"trino\"\nhost = \"alice:URL-SECRET@gw{tail}\"\ndatabase = \"hive\"\n"
            ));
            assert_identity_is_location_only(&adapter, &["URL-SECRET", "PATH-SECRET"]);
            assert_eq!(adapter.endpoint_identity().locators["host"], "gw");
            // The route behind the host still routes: a different query or
            // fragment is a different endpoint.
            assert_ne!(
                adapter.endpoint_identity(),
                adapter_from_toml(&format!(
                    "type = \"trino\"\nhost = \"alice:URL-SECRET@gw{}\"\ndatabase = \"hive\"\n",
                    tail.replace("PATH-SECRET", "OTHER")
                ))
                .endpoint_identity()
            );
        }
    }

    /// A gateway routes by path, so two paths behind one host name are two
    /// endpoints. The rendered form still shows only `scheme://host[:port]`;
    /// the route digest is what tells them apart.
    #[test]
    fn host_path_and_query_are_part_of_the_endpoint() {
        let gateway = |suffix: &str| {
            adapter_from_toml(&format!(
                "type = \"trino\"\nhost = \"https://gw.example.com:8443{suffix}\"\ndatabase = \"hive\"\n"
            ))
            .endpoint_identity()
        };
        let tenant_a = gateway("/tenant/a");
        let tenant_b = gateway("/tenant/b");
        assert_eq!(
            tenant_a.locators["host"], tenant_b.locators["host"],
            "the displayed host is the same machine"
        );
        assert_ne!(tenant_a, tenant_b, "the routed endpoint is not");
        assert_ne!(gateway(""), tenant_a);
        assert_ne!(gateway("?cluster=a"), gateway("?cluster=b"));

        // Spellings that name one endpoint still agree.
        assert_eq!(gateway("/tenant/a"), gateway("/tenant/a/"));
        assert_eq!(gateway(""), gateway("/"));
    }

    /// The digest input is pinned: it is the host reduced to what routes —
    /// scheme, host, port, path, query and fragment — with the credentials
    /// in the userinfo removed and a trailing `/` trimmed.
    #[test]
    fn host_route_digest_input_is_pinned() {
        assert_eq!(
            host_route_digest("https://alice:s3cret@gw.example.com:8443/tenant/a/?x=1#f"),
            format!(
                "blake3:{}",
                blake3::hash(b"https://gw.example.com:8443/tenant/a/?x=1#f").to_hex()
            )
        );
        assert_eq!(
            host_route_digest("https://gw.example.com/tenant/a/"),
            format!(
                "blake3:{}",
                blake3::hash(b"https://gw.example.com/tenant/a").to_hex()
            )
        );
        assert_eq!(
            host_route_digest(""),
            format!("blake3:{}", blake3::hash(b"").to_hex())
        );
        // Who connects is not where the data lives: the userinfo never
        // moves the digest.
        assert_eq!(
            host_route_digest("https://alice:pw1@gw/x"),
            host_route_digest("https://bob:pw2@gw/x")
        );
    }

    /// The persisted shape of an identity is pinned: it lives inside every
    /// checkpoint's scope and is compared field-wise across binaries.
    #[test]
    fn endpoint_identity_blob_shape_is_pinned() {
        let adapter = adapter_from_toml(
            "type = \"databricks\"\nhost = \"https://adb-1.azuredatabricks.net\"\nhttp_path = \"/sql/1.0/warehouses/abc\"\n",
        );
        let identity = adapter.endpoint_identity();
        assert_eq!(
            serde_json::to_value(&identity).unwrap(),
            serde_json::json!({
                "adapter_type": "databricks",
                "locators": {
                    "host": "https://adb-1.azuredatabricks.net",
                    "host_route_digest": route_digest("https://adb-1.azuredatabricks.net"),
                    "http_path": "/sql/1.0/warehouses/abc",
                },
            })
        );
        let round_trip: EndpointIdentity =
            serde_json::from_value(serde_json::to_value(&identity).unwrap()).unwrap();
        assert_eq!(round_trip, identity);

        // Snowflake carries its own pin: `warehouse` is configured here and
        // must not reach the blob (#1584). Pinning the shape that changed is
        // what catches a re-add.
        let snowflake = adapter_from_toml(
            "type = \"snowflake\"\naccount = \"xy12345.us-east-1\"\nwarehouse = \"COMPUTE_WH\"\ndatabase = \"ANALYTICS\"\n",
        );
        assert_eq!(
            serde_json::to_value(snowflake.endpoint_identity()).unwrap(),
            serde_json::json!({
                "adapter_type": "snowflake",
                "locators": {
                    "account": "xy12345.us-east-1",
                    "database": "ANALYTICS",
                },
            })
        );
    }
}

#[cfg(test)]
mod default_parity {
    use super::*;

    /// A config struct carrying `#[serde(default = "..."]` on any field must
    /// implement `Default` BY HAND, and that impl must agree with the
    /// attributes.
    ///
    /// The failure this catches is silent and asymmetric. A parent field
    /// declared `#[serde(default)]` takes two different routes:
    ///
    /// ```text
    /// [table] present, empty  ->  serde walks the fields
    ///                             -> #[serde(default = "f")] applies, f() runs
    /// [table] absent          ->  serde calls T::default()
    ///                             -> a DERIVED Default cannot see the
    ///                                attributes, so every field is its Rust
    ///                                zero value
    /// ```
    ///
    /// So a derived `Default` makes an absent table mean something different
    /// from an empty one. `ChecksConfig` had exactly that: absent turned
    /// `fail_on_error` off (#1924).
    ///
    /// **Compared via `Debug`, not JSON, on purpose.** A field with
    /// `skip_serializing_if` is missing from the serialized form, so a JSON
    /// comparison cannot see a mismatch in it — `ChecksConfig`'s own
    /// `cross_source_overlap` is such a field. `Debug` prints every field.
    ///
    /// **The list is maintained by hand, and it started incomplete.** The
    /// first version named the twelve types the report mentioned. A reviewer's
    /// brace-depth scan of the workspace found six more that both implement
    /// `Default` and carry a `#[serde(default = "...")]` field. Four joined the
    /// list — `QuarantineConfig` from this very file, plus
    /// `ComparisonThresholds`, `StateRetentionConfig` and `ShadowConfig`. All
    /// were already correct, so there was no second bug, but they were not
    /// covered.
    ///
    /// The other two are outside the class, and the distinction is the point:
    ///
    /// ```text
    /// PreviewConfig   has a REQUIRED field, so it cannot deserialize from
    ///                 `{}` and therefore cannot be a defaulted table at all.
    ///                 Asserted separately below.
    /// LoadOptions     lives in `rocky-adapter-sdk`, which neither depends on
    ///                 this crate nor is depended on by it, so it cannot be
    ///                 named here. It has its own copy of this test beside it.
    /// ```
    ///
    /// Note also what `#[serde(default)]` on an `Option<T>` does NOT do: absent
    /// gives `None`, never `T::default()`. `QuarantineConfig` reaches this list
    /// on its own merits, not through `checks.quarantine`.
    ///
    /// A struct not named here is still not covered. An automatic version
    /// would have to attribute every `#[serde(default = "...")]` to its
    /// enclosing struct, which needs brace-depth tracking rather than a grep,
    /// and a scan that silently matches nothing reads exactly like a scan that
    /// passes. The real fix is to make the derive unavailable on such a struct;
    /// until then, adding a name here is cheap and a guard that lies is not.
    #[test]
    fn manual_default_matches_serde_default_for_every_config_with_field_defaults() {
        macro_rules! assert_parity {
            ($($t:ty),+ $(,)?) => {
                $(
                    {
                        let from_rust = format!("{:?}", <$t>::default());
                        let from_serde = format!(
                            "{:?}",
                            serde_json::from_str::<$t>("{}").unwrap_or_else(|e| panic!(
                                "{} must deserialize from an empty object, or an \
                                 absent table could not use its defaults at all: {e}",
                                stringify!($t)
                            ))
                        );
                        assert_eq!(
                            from_rust,
                            from_serde,
                            "{}: `Default::default()` disagrees with deserializing \
                             an empty object, so an ABSENT table means something \
                             different from an EMPTY one. Implement `Default` by \
                             hand, calling the same `default_*` functions the \
                             serde attributes name.",
                            stringify!($t)
                        );
                    }
                )+
            };
        }

        assert_parity!(
            AiSection,
            BranchApprovalConfig,
            ChecksConfig,
            CostSection,
            ExecutionConfig,
            IdempotencyConfig,
            LoadOptionsConfig,
            ResilienceConfig,
            RetryConfig,
            ReuseConfig,
            ScheduleDefaultsConfig,
            StateConfig,
            // Found by a reviewer's workspace scan, not by the report.
            QuarantineConfig,
            crate::compare::ComparisonThresholds,
            crate::retention::StateRetentionConfig,
            crate::shadow::ShadowConfig,
        );

        // `crate::preview::PreviewConfig` is deliberately NOT above. It has a
        // REQUIRED field, `branch`, so it cannot deserialize from `{}` at all —
        // which means it can never be the target of a `#[serde(default)]` field
        // without an empty table becoming a parse error. Adding it to the list
        // fails the precondition rather than the comparison, which is a
        // different statement than this test makes.
        //
        // Pinned here so that making it a defaulted table stops being silent:
        assert!(
            serde_json::from_str::<crate::preview::PreviewConfig>("{}").is_err(),
            "PreviewConfig gained a default for every field. If it is now the \
             target of a `#[serde(default)]` field, move it into the list above \
             — an absent table would call `Default::default()` and could \
             disagree with an empty one."
        );
    }

    /// The user-visible symptom, through the real TOML surface rather than
    /// through `Default` directly.
    ///
    /// Omitting `[checks]` used to switch the gate off: `fail_on_error` came
    /// back `false` and `anomaly_threshold_pct` `0`, while declaring the table
    /// and leaving it empty gave `true` and `50`.
    #[test]
    fn an_absent_checks_table_gives_the_same_defaults_as_an_empty_one() {
        // Lifted from `duckdb_without_kind_validates_as_both_roles` rather
        // than hand-built: a fixture invented for this test can be the wrong
        // shape and still look right.
        let base = r#"
[adapter.local]
type = "duckdb"

[pipeline.poc]
type = "replication"
strategy = "full_refresh"

[pipeline.poc.source]
adapter = "local"

[pipeline.poc.source.schema_pattern]
prefix = "raw__"
separator = "__"
components = ["source"]

[pipeline.poc.source.discovery]
adapter = "local"

[pipeline.poc.target]
adapter = "local"
catalog_template = "poc"
schema_template = "demo"
"#;
        let absent: RockyConfig = toml::from_str(base).expect("parses without [checks]");
        let declared: RockyConfig = toml::from_str(&format!("{base}\n[pipeline.poc.checks]\n"))
            .expect("parses with an empty [checks]");

        let absent = absent
            .pipelines
            .get("poc")
            .expect("the pipeline is present")
            .checks()
            .clone();
        let declared = declared
            .pipelines
            .get("poc")
            .expect("the pipeline is present")
            .checks()
            .clone();

        assert_eq!(
            format!("{absent:?}"),
            format!("{declared:?}"),
            "omitting [checks] must mean the same as declaring it empty"
        );
        assert!(
            absent.fail_on_error,
            "omitting [checks] must not switch the failure gate off"
        );
        assert_eq!(
            absent.anomaly_threshold_pct,
            default_anomaly_threshold_pct(),
            "omitting [checks] must not zero the anomaly threshold, which \
             disables detection"
        );
    }

    /// Every pipeline type that has a source or target block, with no
    /// `region` anywhere. `extra` is appended verbatim.
    fn residency_project(extra: &str) -> String {
        format!(
            r#"
[adapter]
type = "duckdb"
path = "x.duckdb"

[pipeline.repl.source.schema_pattern]
prefix = "src__"
separator = "__"
components = ["source"]

[pipeline.repl.target]
catalog_template = "wh"
schema_template = "raw__{{source}}"

[pipeline.xf]
type = "transformation"

[pipeline.xf.target]
adapter = "default"

[pipeline.qa]
type = "quality"

[pipeline.qa.target]
adapter = "default"

[pipeline.qa.checks]
row_count = true

[pipeline.snap]
type = "snapshot"
unique_key = ["id"]
updated_at = "updated_at"

[pipeline.snap.source]
catalog = "c"
schema = "s"
table = "t"

[pipeline.snap.target]
catalog = "c"
schema = "s"
table = "t_hist"

[pipeline.ld]
type = "load"
source_dir = "data"

[pipeline.ld.target]
catalog = "c"
schema = "s"
{extra}"#
        )
    }

    fn parse(raw: &str) -> RockyConfig {
        parse_rocky_config_str(raw).expect("residency test config parses")
    }

    fn missing_region_fields(cfg: &RockyConfig) -> Vec<String> {
        validate_residency(cfg)
            .into_iter()
            .map(|e| match e {
                ConfigError::ResidencyRegionMissing { field } => field,
                other => panic!("unexpected error {other:?}"),
            })
            .collect()
    }

    /// No `[residency]`, or `enforce = false`, requires nothing.
    #[test]
    fn residency_not_enforced_requires_no_region() {
        assert!(missing_region_fields(&parse(&residency_project(""))).is_empty());
        let off = parse(&residency_project("\n[residency]\nenforce = false\n"));
        assert!(missing_region_fields(&off).is_empty());
    }

    /// `enforce = true` names every source block, every target block and
    /// `[ai]` that lacks a region. An empty label counts as missing.
    #[test]
    fn residency_enforced_names_every_missing_region() {
        let cfg = parse(&residency_project(
            "\n[residency]\nenforce = true\n\n[ai]\nregion = \"  \"\n",
        ));
        let mut got = missing_region_fields(&cfg);
        got.sort();
        assert_eq!(
            got,
            vec![
                "ai.region",
                "pipeline.ld.target.region",
                "pipeline.qa.target.region",
                "pipeline.repl.source.region",
                "pipeline.repl.target.region",
                "pipeline.snap.source.region",
                "pipeline.snap.target.region",
                "pipeline.xf.target.region",
            ]
        );
    }

    /// With every label set, `enforce = true` passes, the labels round-trip
    /// through serde, and the load path accepts the file.
    #[test]
    fn residency_enforced_passes_when_every_region_is_set() {
        let toml = residency_project(
            r#"
[residency]
enforce = true

[ai]
region = "us"
"#,
        );
        // Add a region line to each source/target table header.
        let toml = toml
            .replace(
                "[pipeline.repl.target]\n",
                "[pipeline.repl.target]\nregion = \"eu-west-1\"\n",
            )
            .replace(
                "[pipeline.xf.target]\n",
                "[pipeline.xf.target]\nregion = \"eu\"\n",
            )
            .replace(
                "[pipeline.qa.target]\n",
                "[pipeline.qa.target]\nregion = \"eu\"\n",
            )
            .replace(
                "[pipeline.snap.source]\n",
                "[pipeline.snap.source]\nregion = \"eu\"\n",
            )
            .replace(
                "[pipeline.snap.target]\n",
                "[pipeline.snap.target]\nregion = \"eu\"\n",
            )
            .replace(
                "[pipeline.ld.target]\n",
                "[pipeline.ld.target]\nregion = \"eu\"\n",
            )
            .replace(
                "[pipeline.repl.source.schema_pattern]\n",
                "[pipeline.repl.source]\nregion = \"eu-west-1\"\n\n[pipeline.repl.source.schema_pattern]\n",
            );
        let cfg = parse(&toml);
        assert!(
            missing_region_fields(&cfg).is_empty(),
            "{:?}",
            missing_region_fields(&cfg)
        );
        let PipelineConfig::Replication(repl) = &cfg.pipelines["repl"] else {
            panic!("repl is a replication pipeline");
        };
        assert_eq!(repl.source.region.as_deref(), Some("eu-west-1"));
        let json = serde_json::to_string(&cfg).unwrap();
        assert!(json.contains("\"region\":\"eu-west-1\""), "{json}");
        assert!(json.contains("\"residency\":{\"enforce\":true}"), "{json}");

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("rocky.toml");
        std::fs::write(&path, &toml).unwrap();
        load_rocky_config(&path).expect("a fully labelled project loads");
    }

    /// The load path refuses a missing label with the V060 message, so
    /// `plan` and `run` cannot proceed on an unlabelled project.
    #[test]
    fn residency_enforced_missing_region_refuses_the_load() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("rocky.toml");
        std::fs::write(&path, residency_project("\n[residency]\nenforce = true\n")).unwrap();
        let err = load_rocky_config(&path).expect_err("an unlabelled source must refuse");
        assert!(
            matches!(err, ConfigError::ResidencyRegionMissing { .. }),
            "{err:?}"
        );
        assert!(err.to_string().starts_with("V060:"), "{err}");
    }

    /// The `(field, value)` of every malformed-label error.
    fn malformed_region_fields(cfg: &RockyConfig) -> Vec<(String, String)> {
        validate_residency(cfg)
            .into_iter()
            .filter_map(|e| match e {
                ConfigError::ResidencyRegionMalformed { field, value } => Some((field, value)),
                _ => None,
            })
            .collect()
    }

    /// A set label must be lowercase letters, digits and hyphens, starting
    /// with a letter or digit, even with no `[residency]` block. Each bad
    /// shape is refused with V060, naming the field and the value as written.
    /// Rocky never normalizes, so `"EU"` is not read as `"eu"`.
    #[test]
    fn residency_refuses_every_malformed_region_label() {
        for bad in [
            "EU", "Eu", " eu", "eu ", "", " ", "-eu", "eu_west", "eu.west", "eu west", "eu\t",
            "\u{e9}u",
        ] {
            let toml = residency_project("").replace(
                "[pipeline.xf.target]\n",
                &format!("[pipeline.xf.target]\nregion = {bad:?}\n"),
            );
            let cfg = parse(&toml);
            assert_eq!(
                malformed_region_fields(&cfg),
                vec![("pipeline.xf.target.region".to_string(), bad.to_string())],
                "label {bad:?} must be refused"
            );
            let err = validate_residency(&cfg).remove(0);
            let msg = err.to_string();
            assert!(msg.starts_with("V060:"), "{msg}");
            assert!(msg.contains("pipeline.xf.target.region"), "{msg}");
            assert!(msg.contains(&format!("{bad:?}")), "{msg}");

            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("rocky.toml");
            std::fs::write(&path, &toml).unwrap();
            let err = load_rocky_config(&path).expect_err("a malformed label refuses the load");
            assert!(
                matches!(err, ConfigError::ResidencyRegionMalformed { .. }),
                "{err:?}"
            );
        }
    }

    /// Well-formed labels pass, with or without `enforce`.
    #[test]
    fn residency_accepts_well_formed_region_labels() {
        for good in ["eu", "eu-west-1", "us", "1", "a-", "europe-west4"] {
            let toml = residency_project("").replace(
                "[pipeline.xf.target]\n",
                &format!("[pipeline.xf.target]\nregion = {good:?}\n"),
            );
            assert!(
                validate_residency(&parse(&toml)).is_empty(),
                "label {good:?} must pass"
            );
        }
    }

    /// Under `enforce`, a blank label is reported once, as missing, and
    /// a malformed `[ai] region` is malformed, not missing.
    #[test]
    fn residency_enforced_blank_is_missing_and_bad_case_is_malformed() {
        let cfg = parse(&residency_project(
            "\n[residency]\nenforce = true\n\n[ai]\nregion = \"US\"\n",
        ));
        assert_eq!(
            malformed_region_fields(&cfg),
            vec![("ai.region".to_string(), "US".to_string())]
        );
        assert!(!validate_residency(&cfg).iter().any(
            |e| matches!(e, ConfigError::ResidencyRegionMissing { field } if field == "ai.region")
        ));
    }

    /// `[residency]` rejects an unknown key rather than ignoring it.
    #[test]
    fn residency_rejects_an_unknown_key() {
        let value: toml::Value =
            toml::from_str("[residency]\nenforce = true\npermit = [\"eu->us\"]\n").unwrap();
        assert!(value.try_into::<RockyConfig>().is_err());
        let value: toml::Value =
            toml::from_str("[residency]\nallow = [{ from = \"eu\", to = \"us\", via = \"x\" }]\n")
                .unwrap();
        assert!(value.try_into::<RockyConfig>().is_err());
    }

    /// A replication pipeline reading `source_region` and writing
    /// `target_region`, with `extra` appended verbatim.
    fn cross_region_project(source_region: &str, target_region: &str, extra: &str) -> String {
        format!(
            r#"
[adapter]
type = "duckdb"
path = "x.duckdb"

[pipeline.bronze.source]
region = "{source_region}"

[pipeline.bronze.source.schema_pattern]
prefix = "src__"
separator = "__"
components = ["source"]

[pipeline.bronze.target]
catalog_template = "wh"
schema_template = "raw__{{source}}"
region = "{target_region}"
{extra}"#
        )
    }

    fn load_str(toml: &str) -> Result<RockyConfig, ConfigError> {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("rocky.toml");
        std::fs::write(&path, toml).unwrap();
        load_rocky_config(&path)
    }

    /// Acceptance: a plan with an EU source and a US target is refused with
    /// V061 at config load, the funnel `rocky plan`, `rocky run` and
    /// `rocky apply` all go through. No `[residency]` block is needed: two
    /// labels that differ are enough.
    #[test]
    fn residency_cross_region_pipeline_refuses_the_load() {
        let err = load_str(&cross_region_project("eu", "us", ""))
            .expect_err("an EU source with a US target must refuse");
        let ConfigError::ResidencyCrossRegion { pipeline, from, to } = &err else {
            panic!("expected V061, got {err:?}");
        };
        assert_eq!(
            (pipeline.as_str(), from.as_str(), to.as_str()),
            ("bronze", "eu", "us")
        );
        let msg = err.to_string();
        assert!(msg.starts_with("V061:"), "{msg}");
        assert!(msg.contains("{ from = \"eu\", to = \"us\" }"), "{msg}");

        // `rocky run` / `rocky apply` load through the fingerprinted loader,
        // offline compile paths through the credential-tolerant one.
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("rocky.toml");
        std::fs::write(&path, cross_region_project("eu", "us", "")).unwrap();
        assert!(matches!(
            load_rocky_config_fingerprinted(&path),
            Err(ConfigError::ResidencyCrossRegion { .. })
        ));
        assert!(matches!(
            load_rocky_config_credential_tolerant(&path),
            Err(ConfigError::ResidencyCrossRegion { .. })
        ));

        // Same under `enforce = true` (with `[ai] region` set so V060 stays quiet).
        let err = load_str(&cross_region_project(
            "eu",
            "us",
            "\n[residency]\nenforce = true\n\n[ai]\nregion = \"us\"\n",
        ))
        .expect_err("enforce does not relax the cross-region check");
        assert!(
            matches!(err, ConfigError::ResidencyCrossRegion { .. }),
            "{err:?}"
        );
    }

    /// A snapshot pipeline is a source → target edge too.
    #[test]
    fn residency_cross_region_snapshot_is_refused() {
        let toml = residency_project("")
            .replace(
                "[pipeline.snap.source]\n",
                "[pipeline.snap.source]\nregion = \"eu\"\n",
            )
            .replace(
                "[pipeline.snap.target]\n",
                "[pipeline.snap.target]\nregion = \"us\"\n",
            );
        let errs = validate_residency(&parse(&toml));
        assert!(
            matches!(
                errs.as_slice(),
                [ConfigError::ResidencyCrossRegion { pipeline, .. }] if pipeline == "snap"
            ),
            "{errs:?}"
        );
    }

    /// The same region on both ends, or a label on only one end, is no edge.
    #[test]
    fn residency_same_region_or_one_label_passes() {
        load_str(&cross_region_project("eu", "eu", "")).expect("same region loads");
        let one_end = cross_region_project("eu", "us", "").replace(
            "[pipeline.bronze.source]\nregion = \"eu\"\n",
            "[pipeline.bronze.source]\n",
        );
        assert!(!one_end.contains("\"eu\""), "{one_end}");
        load_str(&one_end).expect("an unlabelled source is no edge without enforce");
    }

    /// `[residency] allow` lets one direction through, and only that one.
    #[test]
    fn residency_allow_permits_one_direction() {
        let allow = "\n[residency]\nallow = [{ from = \"eu\", to = \"us\" }]\n";
        let cfg =
            load_str(&cross_region_project("eu", "us", allow)).expect("an allowed direction loads");
        assert_eq!(
            cfg.residency.as_ref().unwrap().allow,
            vec![ResidencyAllow {
                from: "eu".into(),
                to: "us".into()
            }]
        );
        let err = load_str(&cross_region_project("us", "eu", allow))
            .expect_err("the reverse direction is not allowed");
        assert!(
            matches!(&err, ConfigError::ResidencyCrossRegion { from, to, .. } if from == "us" && to == "eu"),
            "{err:?}"
        );
    }

    /// A malformed `allow` label is V060 at its key, and an empty `allow`
    /// does not serialize.
    #[test]
    fn residency_allow_labels_are_checked_and_empty_allow_is_not_serialized() {
        let cfg = parse(&cross_region_project(
            "eu",
            "eu",
            "\n[residency]\nallow = [{ from = \"EU\", to = \"us\" }]\n",
        ));
        assert_eq!(
            malformed_region_fields(&cfg),
            vec![("residency.allow[0].from".to_string(), "EU".to_string())]
        );
        let cfg = parse(&cross_region_project(
            "eu",
            "eu",
            "\n[residency]\nenforce = false\n",
        ));
        let json = serde_json::to_string(&cfg.residency).unwrap();
        assert_eq!(json, r#"{"enforce":false}"#);
    }

    fn ai_item(region: Option<&str>) -> AiDataRegion {
        AiDataRegion {
            data: "the schema of model `m`".to_string(),
            region: region.map(str::to_string),
        }
    }

    /// V062, case by case: the table in [`check_ai_residency`]'s doc.
    #[test]
    fn check_ai_residency_follows_the_v061_rule() {
        let eu_us = parse(&cross_region_project(
            "eu",
            "eu",
            "\n[ai]\nregion = \"us\"\n",
        ));
        let err = check_ai_residency(Some(&eu_us), &[ai_item(Some("eu"))])
            .expect_err("eu data to a us endpoint");
        assert!(
            matches!(&err, ConfigError::ResidencyAiCrossRegion { from, to, .. } if from == "eu" && to == "us"),
            "{err:?}"
        );
        assert!(err.to_string().starts_with("V062"), "{err}");
        assert!(check_ai_residency(Some(&eu_us), &[ai_item(Some("us"))]).is_ok());
        assert!(check_ai_residency(Some(&eu_us), &[ai_item(None)]).is_ok());
        assert!(check_ai_residency(None, &[ai_item(Some("eu"))]).is_ok());

        let allowed = parse(&cross_region_project(
            "eu",
            "eu",
            "\n[ai]\nregion = \"us\"\n\n[residency]\nallow = [{ from = \"eu\", to = \"us\" }]\n",
        ));
        assert!(check_ai_residency(Some(&allowed), &[ai_item(Some("eu"))]).is_ok());

        let enforced = parse(&cross_region_project(
            "eu",
            "eu",
            "\n[ai]\nregion = \"eu\"\n\n[residency]\nenforce = true\n",
        ));
        assert!(check_ai_residency(Some(&enforced), &[ai_item(Some("eu"))]).is_ok());
        assert!(matches!(
            check_ai_residency(Some(&enforced), &[ai_item(None)]),
            Err(ConfigError::ResidencyAiRegionUnknown { .. })
        ));

        // `enforce` with no `[ai] region` (only reachable on a config that
        // skipped the V060 load check) refuses as V060 at `ai.region`.
        let no_ai = parse(&cross_region_project(
            "eu",
            "eu",
            "\n[residency]\nenforce = true\n",
        ));
        assert!(matches!(
            check_ai_residency(Some(&no_ai), &[ai_item(Some("eu"))]),
            Err(ConfigError::ResidencyRegionMissing { field }) if field == "ai.region"
        ));
    }

    /// The `rocky validate` V062 warnings: one per labelled pipeline block
    /// in another region than `[ai]`, none when `allow` lists it.
    #[test]
    fn ai_cross_region_labels_names_each_block() {
        let cfg = parse(&cross_region_project(
            "eu",
            "eu",
            "\n[ai]\nregion = \"us\"\n",
        ));
        let data: Vec<String> = ai_cross_region_labels(&cfg)
            .into_iter()
            .map(|e| match e {
                ConfigError::ResidencyAiCrossRegion { data, .. } => data,
                other => panic!("unexpected {other:?}"),
            })
            .collect();
        assert_eq!(
            data,
            vec![
                "data of `pipeline.bronze.source`",
                "data of `pipeline.bronze.target`"
            ]
        );
        let allowed = parse(&cross_region_project(
            "eu",
            "eu",
            "\n[ai]\nregion = \"us\"\n\n[residency]\nallow = [{ from = \"eu\", to = \"us\" }]\n",
        ));
        assert!(ai_cross_region_labels(&allowed).is_empty());
    }
}

#[cfg(test)]
mod connector_validation_tests {
    use super::*;

    fn parse(body: &str) -> RockyConfig {
        parse_rocky_config_str(&format!(
            "[adapter.default]\ntype = \"duckdb\"\n\n[adapter.bq]\ntype = \"bigquery\"\n\n{body}"
        ))
        .expect("config parses")
    }

    fn errors(body: &str) -> Vec<String> {
        validate_connectors(&parse(body))
            .into_iter()
            .map(|e| e.to_string())
            .collect()
    }

    const GOOD: &str = r#"
[connector.stripe_charges]
manifest = "connectors/stripe/connector.toml"
output_uri = "file://./.rocky/landing/stripe"
secrets = ["STRIPE_API_KEY"]
target = { catalog = "raw", schema = "stripe", table = "charges" }
"#;

    #[test]
    fn a_good_connector_block_passes_and_takes_the_defaults() {
        assert!(errors(GOOD).is_empty());
        let config = parse(GOOD);
        let connector = &config.connectors["stripe_charges"];
        assert_eq!(connector.retries, 1);
        assert_eq!(connector.target.adapter, "default");
        assert!(connector.limits.is_unset());
    }

    #[test]
    fn a_config_without_connectors_serializes_no_connector_key() {
        let json = serde_json::to_string(&parse("")).unwrap();
        assert!(!json.contains("connector"), "{json}");
    }

    #[test]
    fn retries_above_ten_are_refused() {
        let body = GOOD.replace("secrets", "retries = 11\nsecrets");
        let errs = errors(&body);
        assert_eq!(errs.len(), 1, "{errs:?}");
        assert!(errs[0].contains("retries"), "{errs:?}");
    }

    #[test]
    fn a_wall_time_over_seven_days_is_refused() {
        let body = GOOD.replace("target =", "limits = { wall_time_secs = 604801 }\ntarget =");
        let errs = errors(&body);
        assert_eq!(errs.len(), 1, "{errs:?}");
        assert!(errs[0].contains("wall_time_secs"), "{errs:?}");
        let ok = GOOD.replace("target =", "limits = { wall_time_secs = 604800 }\ntarget =");
        assert!(errors(&ok).is_empty());
    }

    #[test]
    fn cloud_output_uris_are_refused_as_not_supported_yet() {
        for uri in ["s3://bucket/x", "gs://bucket/x"] {
            let body = GOOD.replace("file://./.rocky/landing/stripe", uri);
            let errs = errors(&body);
            assert_eq!(errs.len(), 1, "{errs:?}");
            assert!(errs[0].contains("not supported yet"), "{errs:?}");
        }
    }

    #[test]
    fn a_bigquery_target_is_refused() {
        let body = GOOD.replace("target = {", "target = { adapter = \"bq\",");
        let errs = errors(&body);
        assert_eq!(errs.len(), 1, "{errs:?}");
        assert!(errs[0].contains("BigQuery"), "{errs:?}");
    }

    #[test]
    fn an_undeclared_target_adapter_is_refused() {
        let body = GOOD.replace("target = {", "target = { adapter = \"nope\",");
        assert!(errors(&body)[0].contains("not declared"));
    }

    #[test]
    fn a_secret_may_not_shadow_what_rocky_sets() {
        let body = GOOD.replace("STRIPE_API_KEY", "HOME");
        assert!(errors(&body)[0].contains("HOME"));
    }

    /// `[connector.demo.options]` whose JSON form is exactly `bytes` long:
    /// `{"pad":"…"}` is 10 bytes plus the padding.
    fn options_of_size(bytes: usize) -> String {
        format!(
            "{GOOD}\n[connector.stripe_charges.options]\npad = \"{}\"\n",
            "x".repeat(bytes - 10)
        )
    }

    #[test]
    fn an_options_table_of_64_kib_passes_and_one_byte_more_is_refused() {
        let at_cap = parse(&options_of_size(crate::connector::MAX_OPTIONS_BYTES));
        assert_eq!(
            at_cap.connectors["stripe_charges"]
                .options
                .to_json_bytes()
                .len(),
            65_536
        );
        assert!(validate_connectors(&at_cap).is_empty());

        let errs = errors(&options_of_size(crate::connector::MAX_OPTIONS_BYTES + 1));
        assert_eq!(errs.len(), 1, "{errs:?}");
        assert!(errs[0].contains("[connector.stripe_charges]"), "{errs:?}");
        assert!(errs[0].contains("options is 65537 bytes"), "{errs:?}");
    }

    #[test]
    fn an_absent_options_table_serializes_no_options_key() {
        let config = parse(GOOD);
        assert!(config.connectors["stripe_charges"].options.is_empty());
        let json = serde_json::to_string(&config).unwrap();
        assert!(!json.contains("options"), "{json}");
    }

    #[test]
    fn an_option_substituted_from_the_environment_is_refused() {
        let name = "ROCKY_TEST_CONNECTOR_OPTION_SECRET";
        let value = "rocky-connector-option-secret-3f9a1c";
        // SAFETY: a unique variable name no other test reads or writes.
        unsafe { std::env::set_var(name, value) };
        let body = format!(
            "{GOOD}\n[connector.stripe_charges.options]\nplain = \"public\"\n\
             [connector.stripe_charges.options.auth]\ntoken = \"Bearer ${{{name}}}\"\n"
        );
        let config =
            parse_rocky_config_str(&format!("[adapter.default]\ntype = \"duckdb\"\n\n{body}"))
                .expect("config parses");
        // SAFETY: as above.
        unsafe { std::env::remove_var(name) };
        let errs: Vec<String> = validate_connectors(&config)
            .into_iter()
            .map(|e| e.to_string())
            .collect();
        assert_eq!(errs.len(), 1, "{errs:?}");
        assert!(errs[0].contains("[connector.stripe_charges]"), "{errs:?}");
        assert!(errs[0].contains("options `auth.token`"), "{errs:?}");
        assert!(errs[0].contains(&format!("Bearer ${{{name}}}")), "{errs:?}");
        assert!(
            !errs[0].contains(value),
            "the error must not print the value"
        );
    }

    /// Parse `options` (the body of `[connector.stripe_charges.options]`)
    /// with `name` set to `value`, then drop the variable.
    fn parse_with_env(name: &str, value: &str, options: &str) -> Result<RockyConfig, String> {
        // SAFETY: each caller passes a unique variable name no other test
        // reads or writes.
        unsafe { std::env::set_var(name, value) };
        let parsed = parse_rocky_config_str(&format!(
            "[adapter.default]\ntype = \"duckdb\"\n\n{GOOD}\n\
             [connector.stripe_charges.options]\n{options}"
        ))
        .map_err(|e| format!("{e:#}"));
        // SAFETY: as above.
        unsafe { std::env::remove_var(name) };
        parsed
    }

    #[test]
    fn a_substituted_top_level_option_key_is_refused_without_printing_it() {
        let name = "ROCKY_TEST_OPTION_TOP_KEY";
        let secret = "rocky-option-top-key-secret-91b3";
        let config = parse_with_env(name, secret, &format!("\"${{{name}}}\" = 1\n")).unwrap();
        let errs: Vec<String> = validate_connectors(&config)
            .into_iter()
            .map(|e| e.to_string())
            .collect();
        assert_eq!(errs.len(), 1, "{errs:?}");
        assert!(
            errs[0].contains(&format!("options `${{{name}}}`")),
            "{errs:?}"
        );
        assert!(
            !errs[0].contains(secret),
            "the error must not print the key"
        );
    }

    #[test]
    fn a_substituted_nested_option_key_is_refused_without_printing_it() {
        let name = "ROCKY_TEST_OPTION_NESTED_KEY";
        let secret = "rocky-option-nested-key-secret-5c0a";
        let config = parse_with_env(
            name,
            secret,
            &format!("[connector.stripe_charges.options.auth]\n\"${{{name}}}\" = true\n"),
        )
        .unwrap();
        let errs: Vec<String> = validate_connectors(&config)
            .into_iter()
            .map(|e| e.to_string())
            .collect();
        assert_eq!(errs.len(), 1, "{errs:?}");
        assert!(
            errs[0].contains(&format!("options `auth.${{{name}}}`")),
            "{errs:?}"
        );
        assert!(
            !errs[0].contains(secret),
            "the error must not print the key"
        );
    }

    #[test]
    fn a_substituted_option_key_in_an_array_of_tables_is_refused_without_printing_it() {
        let name = "ROCKY_TEST_OPTION_ARRAY_TABLE_KEY";
        let secret = "rocky-option-array-table-key-secret-b7";
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("rocky.toml");
        std::fs::write(
            &path,
            format!(
                "[adapter.default]\ntype = \"duckdb\"\n\n{GOOD}\n\
                 [[connector.stripe_charges.options.streams]]\n\"${{{name}}}\" = 1\n"
            ),
        )
        .unwrap();
        // SAFETY: a unique variable name no other test reads or writes.
        unsafe { std::env::set_var(name, secret) };
        let result = load_rocky_config(&path);
        // SAFETY: as above.
        unsafe { std::env::remove_var(name) };
        let err = result.expect_err("a substituted option key is refused");
        // The whole chain, as `{:#}` on an `anyhow::Error` prints it.
        let mut chain = err.to_string();
        let mut source = std::error::Error::source(&err);
        while let Some(cause) = source {
            chain.push_str(&format!(": {cause}"));
            source = cause.source();
        }
        assert!(
            chain.contains(&format!("options `streams[0].${{{name}}}`")),
            "{chain}"
        );
        assert!(
            !chain.contains(secret),
            "the error must not print the key: {chain}"
        );
    }

    #[test]
    fn a_nan_under_a_substituted_option_key_does_not_print_the_key() {
        let name = "ROCKY_TEST_OPTION_KEY_ABOVE_NAN";
        let secret = "rocky-option-key-above-nan-secret-e4";
        let err = parse_with_env(
            name,
            secret,
            &format!("[connector.stripe_charges.options.\"${{{name}}}\"]\nratio = nan\n"),
        )
        .unwrap_err();
        assert!(err.contains(&format!("${{{name}}}")), "{err}");
        assert!(
            !err.contains(secret),
            "the error must not print the key: {err}"
        );
    }

    #[test]
    fn a_nan_option_is_a_parse_error() {
        let body = format!("{GOOD}\n[connector.stripe_charges.options]\nratio = nan\n");
        let err =
            parse_rocky_config_str(&format!("[adapter.default]\ntype = \"duckdb\"\n\n{body}"))
                .unwrap_err()
                .to_string();
        assert!(err.contains("options `ratio`"), "{err}");
    }

    #[test]
    fn an_unknown_connector_key_is_a_parse_error() {
        let body = GOOD.replace("secrets", "surprise = 1\nsecrets");
        let result = parse_rocky_config_str(&format!("[adapter]\ntype = \"duckdb\"\n{body}"));
        assert!(result.is_err());
    }
}
