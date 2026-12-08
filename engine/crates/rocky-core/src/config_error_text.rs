//! The text of a config error with no value from the file in it.
//!
//! A [`ConfigError`] quotes what the file holds: `toml` prints the source line
//! a parse error points at, `serde` prints the value it could not convert, and
//! the validators print the field they refuse. [`ConfigError::redacted_message`]
//! builds the same report from parts known not to be values: the line and
//! column, key paths, table and field names, environment variable names and
//! Rocky's own wording. It does not scan the rendered message for quotes. It
//! rebuilds it from an allow-list, so the characters a value holds, quotes
//! included, do not decide what is kept. A reason that runs over several
//! lines keeps only its label, and a `${...}` placeholder is named only when
//! it holds a variable name.
//!
//! The CLI keeps the full report. A surface that is served to other readers,
//! such as an HTTP response, uses the redacted one.

use crate::config::ConfigError;

/// The reason shown when the reason is not one Rocky knows to be free of
/// values. It holds no quote character, so a later quote scan cannot
/// change it.
pub const REASON_NOT_SHOWN: &str = "reason not shown here; run rocky validate to see it";

/// The text `toml` starts a parse error with.
const TOML_PARSE_ERROR: &str = "TOML parse error";

/// The fixed descriptions `toml_parser` and `toml` give a syntax error. The
/// list of expected tokens after them is fixed text too.
const SYNTAX_DESCRIPTIONS: &[&str] = &[
    "`_` may only go between digits",
    "cannot recurse further; max recursion depth met",
    "carriage return must be followed by newline",
    "could not allocate for string",
    "duplicate key",
    "extra `=`",
    "extra assignment between key-value pairs",
    "extra comma in array",
    "extra comma in inline table",
    "floating-point number overflowed",
    "integer number overflowed",
    "integers with a radix cannot be signed",
    "invalid basic string",
    "invalid boolean",
    "invalid comment character",
    "invalid date-time",
    "invalid float",
    "invalid hexadecimal number",
    "invalid octal number",
    "invalid binary number",
    "invalid inline table element",
    "invalid integer number",
    "invalid key-value pair",
    "invalid literal string",
    "invalid multi-line basic string",
    "invalid multi-line literal string",
    "invalid string",
    "invalid unquoted key",
    "invalid value",
    "key with no value",
    "keys cannot be multi-line basic strings",
    "keys cannot be multi-line literal strings",
    "missing array opening",
    "missing assignment between key-value pairs",
    "missing comma between array elements",
    "missing comma between key-value pairs",
    "missing comment start",
    "missing escaped value",
    "missing inline table opening",
    "missing key for inline table element",
    "missing opening quote",
    "missing table open",
    "missing value",
    "missing value for key",
    "radix must be lowercase",
    "recursion limit",
    "redundant integer number prefix",
    "redundant numeric sign",
    "string values must be quoted",
    "too few unicode value digits",
    "unclosed array",
    "unclosed array table",
    "unclosed inline table",
    "unclosed table",
    "unexpected `=` in array",
    "unexpected content",
    "unexpected content between comment and newline",
    "unexpected key or value",
    "unexpected leading zero",
    "unexpected sign",
    "unquoted keys cannot be empty",
    "wanted string or table",
];

/// A key path, table name or field name: the characters a bare TOML key can
/// hold, plus the dot that joins the parts of a path.
fn is_key_text(text: &str) -> bool {
    !text.is_empty()
        && text
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '.'))
}

/// The text after the last `, expected ` in `line`. `serde` and `toml` put
/// what the code expected there, after any value from the file.
fn expected_part(line: &str) -> Option<&str> {
    line.rfind(", expected ")
        .map(|at| &line[at + ", expected ".len()..])
}

/// The first line of a `toml` or `serde` reason, rebuilt from parts that hold
/// no value. A reason Rocky does not recognise becomes [`REASON_NOT_SHOWN`].
///
/// `more_lines` says the reason goes on past `line`. A multi-line string
/// value in the reason is then cut at the end of `line`, so the text after
/// the last `, expected ` on `line` can be part of that value. Only the label
/// is then kept, without the expected part.
///
/// A reason this function returns is returned unchanged when it is passed in
/// again, so a message can be redacted twice.
fn redacted_reason(line: &str, more_lines: bool) -> String {
    let reason = redacted_reason_line(line);
    if !more_lines {
        return reason;
    }
    match reason.split_once(", expected ") {
        Some((label, _)) => label.to_string(),
        None => reason,
    }
}

/// [`redacted_reason`] for a reason that is all on `line`.
fn redacted_reason_line(line: &str) -> String {
    if line == REASON_NOT_SHOWN {
        return line.to_string();
    }
    let description = line.split(", expected ").next().unwrap_or(line);
    if SYNTAX_DESCRIPTIONS.contains(&description) {
        // The expected tokens come from the parser, never from the file.
        return line.to_string();
    }
    if let Some(kind) = description
        .strip_prefix("cannot extend value of type ")
        .and_then(|rest| rest.strip_suffix(" with a dotted key"))
        && kind.chars().all(|c| c.is_ascii_lowercase() || c == ' ')
    {
        return description.to_string();
    }
    // `label` then `: `, ` ` or `, `: the first is what `serde` writes, the
    // last is what this function writes.
    let starts_with_label = |label: &str| {
        line.strip_prefix(label)
            .is_some_and(|rest| rest.is_empty() || rest.starts_with([':', ' ', ',']))
    };
    for label in ["invalid type", "invalid value", "invalid length"] {
        if starts_with_label(label) {
            return match expected_part(line) {
                Some(expected) => format!("{label}, expected {expected}"),
                None => label.to_string(),
            };
        }
    }
    if starts_with_label("unknown variant") {
        return match expected_part(line) {
            Some(expected) => format!("unknown variant, expected {expected}"),
            None => "unknown variant".to_string(),
        };
    }
    for label in [
        "unknown field",
        "missing field",
        "duplicate field",
        "duplicate key:",
    ] {
        let Some(rest) = line.strip_prefix(label) else {
            continue;
        };
        let label = label.trim_end_matches(':');
        let name = rest
            .trim_start()
            .strip_prefix('`')
            .and_then(|rest| rest.split('`').next())
            .filter(|name| is_key_text(name));
        let mut out = match name {
            Some(name) if label == "duplicate key" => format!("{label}: `{name}`"),
            Some(name) => format!("{label} `{name}`"),
            None => label.to_string(),
        };
        if label == "unknown field"
            && let Some(expected) = expected_part(line)
        {
            out.push_str(", expected ");
            out.push_str(expected);
        }
        return out;
    }
    REASON_NOT_SHOWN.to_string()
}

/// Whether `line` is the empty gutter line `toml` prints under the header.
fn is_gutter(line: Option<&&str>) -> bool {
    line.is_some_and(|line| line.trim() == "|")
}

/// Whether `name` is an environment variable name: a letter or `_`, then
/// letters, digits and `_`. A `${...}` placeholder can hold any text, so a
/// name that is not one is not shown.
pub(crate) fn is_env_var_name(name: &str) -> bool {
    let mut chars = name.chars();
    chars
        .next()
        .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

/// The two lines `format_env_var_hint` in `config.rs` writes, up to the list
/// of names.
const ENV_VAR_HINT_LEADS: &[&str] = &[
    "  hint: config had these env var substitutions — check one is the culprit: ",
    "  hint: these env vars are not set, so their ${...} placeholders were left \
     in the config text: ",
];

/// The env var hint of a parse error with only the names that are
/// environment variable names. A line that is not one of
/// [`ENV_VAR_HINT_LEADS`], or that is left with no name, goes.
fn redacted_env_var_hint(hint: &str) -> String {
    let mut out = String::new();
    for line in hint.split('\n') {
        let Some((lead, names)) = ENV_VAR_HINT_LEADS
            .iter()
            .find_map(|lead| line.strip_prefix(lead).map(|names| (lead, names)))
        else {
            continue;
        };
        let names: Vec<&str> = names
            .split(", ")
            .filter(|name| is_env_var_name(name))
            .collect();
        if !names.is_empty() {
            out.push('\n');
            out.push_str(lead);
            out.push_str(&names.join(", "));
        }
    }
    out
}

/// Whether any of `lines` holds text other than white space.
fn has_text(lines: &[&str]) -> bool {
    lines.iter().any(|line| !line.trim().is_empty())
}

/// The line and column from a `TOML parse error at line L, column C` header.
fn parse_error_position(line: &str) -> Option<(u64, u64)> {
    let rest = line.strip_prefix("TOML parse error at line ")?;
    let (line_number, column) = rest.split_once(", column ")?;
    Some((
        line_number.trim().parse().ok()?,
        column.trim().parse().ok()?,
    ))
}

/// A rendered `toml` error with no value from the file in it.
///
/// `toml` renders an error in one of two shapes:
///
/// ```text
/// TOML parse error at line L, column C      <reason>
///   |                                        in `a.b`
/// L | <source line>
///   |   ^
/// <reason>
/// ```
///
/// The header is rebuilt from its numbers, the source line and the caret go,
/// the reason goes through an allow-list, and the key line stays only when it
/// is a key path.
///
/// The env var hint of a `ParseTomlWithEnvContext` error can follow the
/// reason. It is kept, through [`redacted_env_var_hint`], when its lines are
/// the last lines of `rendered` and each is exactly a hint line: a lead of
/// [`ENV_VAR_HINT_LEADS`], then variable names joined by `, `. Without this, a
/// second pass over a redacted message would read the hint as more reason
/// text, cut the expected part and drop the hint.
pub fn redacted_toml_error(rendered: &str) -> String {
    let (body, hint) = split_env_var_hint(rendered);
    let error = redacted_toml_error_body(body);
    if hint.is_empty() || error.contains(REASON_NOT_SHOWN) {
        // A reason Rocky does not know can end in anything, a value that
        // reads as a hint line included, so its hint is not trusted.
        return error;
    }
    format!("{error}{}", redacted_env_var_hint(hint))
}

/// Whether `line` is exactly one line `format_env_var_hint` writes: a lead,
/// then one or more variable names joined by `, `.
fn is_env_var_hint_line(line: &str) -> bool {
    ENV_VAR_HINT_LEADS.iter().any(|lead| {
        line.strip_prefix(lead)
            .is_some_and(|names| names.split(", ").all(is_env_var_name))
    })
}

/// `rendered` split before its trailing env var hint lines. Blank lines
/// among them go. The hint is empty when the last line that holds text is
/// not a hint line.
fn split_env_var_hint(rendered: &str) -> (&str, &str) {
    let mut body_end = rendered.len();
    let mut hint_start = None;
    loop {
        let body = &rendered[..body_end];
        let (line_start, line) = match body.rfind('\n') {
            Some(at) => (at, &body[at + 1..]),
            None => (0, body),
        };
        if line.trim().is_empty() && line_start > 0 {
            body_end = line_start;
            continue;
        }
        if !is_env_var_hint_line(line) {
            break;
        }
        hint_start = Some(line_start);
        body_end = line_start;
        if line_start == 0 {
            break;
        }
    }
    match hint_start {
        Some(at) => (&rendered[..at], &rendered[at..]),
        None => (rendered, ""),
    }
}

/// [`redacted_toml_error`] of a rendering with no env var hint.
fn redacted_toml_error_body(rendered: &str) -> String {
    let lines: Vec<&str> = rendered.lines().collect();
    if let Some((line, column)) = lines.first().and_then(|first| parse_error_position(first)) {
        // Header, gutter, source line, caret, then the reason. A message this
        // function already rebuilt has the reason right after the header.
        let reason_at = if is_gutter(lines.get(1)) { 4 } else { 1 };
        let more_lines = has_text(lines.get(reason_at + 1..).unwrap_or_default());
        let reason = lines.get(reason_at).map_or_else(
            || REASON_NOT_SHOWN.to_string(),
            |r| redacted_reason(r, more_lines),
        );
        return format!("TOML parse error at line {line}, column {column}\n{reason}");
    }
    // The last line that holds text, when it is a key path: `toml` writes
    // `in `a.b`` after the reason.
    let last_text = lines
        .iter()
        .enumerate()
        .skip(1)
        .rev()
        .find(|(_, line)| !line.trim().is_empty());
    let key_line = last_text.and_then(|(at, line)| {
        let path = line.strip_prefix("in `")?.strip_suffix('`')?;
        is_key_text(path).then_some((at, path))
    });
    let reason_end = key_line.map_or(lines.len(), |(at, _)| at);
    let more_lines = has_text(lines.get(1..reason_end).unwrap_or_default());
    let reason = lines.first().map_or_else(
        || REASON_NOT_SHOWN.to_string(),
        |r| redacted_reason(r, more_lines),
    );
    match key_line.map(|(_, path)| path) {
        Some(path) => format!("{reason}\nin `{path}`"),
        None => reason,
    }
}

/// What `ConfigError::MissingEnvVar` writes before the name.
const MISSING_ENV_VAR_LEAD: &str = "environment variable '";

/// What `ConfigError::MissingEnvVar` writes after the name.
const MISSING_ENV_VAR_TAIL: &str = "' not set (referenced in config)";

/// What [`ConfigError::redacted_message`] writes for a missing variable whose
/// placeholder text is not a variable name. It holds no quote character.
const MISSING_ENV_VAR_NOT_NAMED: &str = "an environment variable referenced in config is not set";

/// `message` with its first config error rebuilt: a `toml` parse error by
/// [`redacted_toml_error`], or a missing environment variable. The text
/// before the error stays as it is, so a message that names a model file
/// keeps the name.
///
/// The text after the error goes. A reason can run over several lines (a
/// multi-line string value inside it), and nothing marks where the reason
/// ends and other text begins. A `${...}` placeholder can hold any text,
/// even `' not set (referenced in config)`, so nothing marks where its name
/// ends either. The name stays only when it is a variable name.
///
/// Only the first error is rebuilt: other text before it is kept, values and
/// all. Use it where the message may hold an error of a file Rocky does not
/// otherwise redact, such as a model's sidecar file, and where only the text
/// of the error is left.
pub fn with_config_errors_redacted(message: &str) -> String {
    let parse_at = message.find(TOML_PARSE_ERROR);
    let env_at = message.find(MISSING_ENV_VAR_LEAD);
    match (parse_at, env_at) {
        (Some(parse_at), Some(env_at)) if env_at < parse_at => {
            with_missing_env_var_redacted(message, env_at)
        }
        (Some(at), _) => format!("{}{}", &message[..at], redacted_toml_error(&message[at..])),
        (None, Some(at)) => with_missing_env_var_redacted(message, at),
        (None, None) => message.to_string(),
    }
}

/// `message` cut at the missing variable error that starts at `at`, with
/// that error rebuilt.
fn with_missing_env_var_redacted(message: &str, at: usize) -> String {
    let rest = &message[at + MISSING_ENV_VAR_LEAD.len()..];
    let name = rest
        .split_once(MISSING_ENV_VAR_TAIL)
        .map(|(name, _)| name)
        .filter(|name| is_env_var_name(name));
    let error = match name {
        Some(name) => format!("{MISSING_ENV_VAR_LEAD}{name}{MISSING_ENV_VAR_TAIL}"),
        None => MISSING_ENV_VAR_NOT_NAMED.to_string(),
    };
    format!("{}{error}", &message[..at])
}

impl ConfigError {
    /// This error's report with no value from the config file in it.
    ///
    /// Names that are keys stay: pipeline, adapter, connector and table names,
    /// field paths, environment variable names and rule indices. What the file
    /// sets as a value goes. The CLI prints the full [`Display`] form; this one
    /// is for surfaces served to other readers.
    ///
    /// [`Display`]: std::fmt::Display
    pub fn redacted_message(&self) -> String {
        match self {
            Self::FileNotFound { .. }
            | Self::ReadFile(_)
            | Self::ManualAdapterNoSchemas { .. }
            | Self::PipelineSourceAdapterNotData { .. }
            | Self::PipelineDiscoveryAdapterNotDiscovery { .. }
            | Self::ReplicationMergeMissingKeys { .. }
            | Self::TableOverrideEmptyMatch { .. }
            | Self::TableOverrideMergeMissingKeys { .. }
            | Self::SchemaPatternReservedComponent { .. }
            | Self::PolicyScopeAnyConflict { .. }
            | Self::PolicyScopeEmpty { .. }
            | Self::PolicyRunVerifyAfter { .. }
            | Self::PolicyBudgetZeroFailures { .. }
            | Self::ResidencyRegionMissing { .. } => self.to_string(),
            Self::ResidencyAiRegionUnknown { .. } => {
                "V062: [residency] enforce = true, and the AI \
                 request carries data with no known region. Rocky refuses to send data of \
                 unknown region to the AI endpoint."
                    .to_string()
            }
            Self::MissingEnvVar { name, .. } if is_env_var_name(name) => self.to_string(),
            Self::MissingEnvVar { .. } => MISSING_ENV_VAR_NOT_NAMED.to_string(),
            Self::UnreadableFile { path, .. } => format!(
                "config file at '{}' cannot be read: {REASON_NOT_SHOWN}",
                path.display()
            ),
            Self::ParseToml(error) => {
                format!(
                    "failed to parse TOML: {}",
                    redacted_toml_error(&error.to_string())
                )
            }
            Self::ParseTomlWithEnvContext {
                rendered,
                env_var_hint,
            } => format!(
                "failed to parse TOML: {}{}",
                redacted_toml_error(rendered),
                redacted_env_var_hint(env_var_hint)
            ),
            Self::InvalidPattern(_) => format!("invalid schema pattern: {REASON_NOT_SHOWN}"),
            Self::AdapterMissingDiscoveryKind { name, .. } => format!(
                "adapter '{name}' is discovery-only; add `kind = \"discovery\"` to the \
                 [adapter.{name}] block"
            ),
            Self::AdapterKindUnsupported { name, .. } => format!(
                "adapter '{name}' sets a `kind` its type does not support; {REASON_NOT_SHOWN}"
            ),
            Self::ManualAdapterInvalidSchema { name, .. } => {
                format!("adapter '{name}' (type 'manual'): {REASON_NOT_SHOWN}")
            }
            Self::DuckDbAttachInvalid { name, .. } => {
                format!("adapter '{name}': attach: {REASON_NOT_SHOWN}")
            }
            Self::AdapterSchemasNotManual { name, .. } => format!(
                "adapter '{name}' sets `schemas`, which only a type = \"manual\" discovery \
                 adapter reads; remove the [[adapter.{name}.schemas]] blocks"
            ),
            Self::TableOverrideDuplicate {
                pipeline,
                first_index,
                second_index,
                ..
            } => format!(
                "pipeline '{pipeline}' table_overrides have two duplicate fully-specific rules \
                 at indices {first_index} and {second_index}. Combine them or narrow one further."
            ),
            Self::TableOverrideInvalidGlob {
                pipeline,
                rule_index,
                ..
            } => format!(
                "pipeline '{pipeline}' table_overrides[{rule_index}] has an invalid glob pattern \
                 in `match.table`: {REASON_NOT_SHOWN}"
            ),
            Self::UnsafeSeparator {
                pipeline, field, ..
            } => format!("pipeline '{pipeline}' {field} is outside the allowed set [A-Za-z0-9_.-]"),
            Self::FivetranCacheMissingField { adapter, field, .. } => {
                fivetran_missing_field(adapter, "cache", field)
            }
            Self::FivetranRatelimitMissingField { adapter, field, .. } => {
                fivetran_missing_field(adapter, "ratelimit", field)
            }
            Self::FivetranStampedeMissingField { adapter, field, .. } => {
                fivetran_missing_field(adapter, "stampede", field)
            }
            Self::FivetranCircuitBreakerMissingField { adapter, field, .. } => {
                fivetran_missing_field(adapter, "circuit_breaker", field)
            }
            Self::PolicyUnsupportedVersion { .. } => {
                "[policy] version is unsupported; the only supported version is 1".to_string()
            }
            Self::PolicyBudgetInvalidWindow { rule_index, .. } => format!(
                "[policy] rules[{rule_index}] autonomy_budget.window is not a valid duration — \
                 use a `<N>d` / `<N>h` span (e.g. \"7d\", \"24h\")"
            ),
            Self::CostPriceInvalid { key, .. } => {
                format!("[cost] {key} is not a valid price: it must be a finite number, 0 or more")
            }
            Self::ProductBudgetLimitInvalid { product, key, .. } => format!(
                "[product_budget.{product}] {key} is not a valid limit: it must be a finite \
                 number, 0 or more"
            ),
            Self::SourceSyncInvalid { pipeline, .. } => {
                format!("[pipeline.{pipeline}.source.discovery.sync] {REASON_NOT_SHOWN}")
            }
            Self::ReservedAssertionName { .. } => format!(
                "[checks] an assertion name is reserved: it collides with one of the engine's \
                 own check results. {REASON_NOT_SHOWN}"
            ),
            Self::DuplicateCheckName { pipeline, .. } => format!(
                "[checks] two checks of pipeline '{pipeline}' sanitize to the same Dagster \
                 check name. {REASON_NOT_SHOWN}"
            ),
            Self::StateFreezeMarkerWritesUnsupportedBackend { .. } => {
                "[state] freeze_marker_writes = true requires a backend with a durable object \
                 tier (s3, gcs, or tiered). Disable the flag or switch the [state] backend."
                    .to_string()
            }
            Self::ConnectorInvalid { name, .. } => {
                format!("[connector.{name}]: {REASON_NOT_SHOWN}")
            }
            Self::ResidencyRegionMalformed { field, .. } => format!(
                "V060: `{field}` is not a valid region label. A region label uses only \
                 lowercase letters, digits and hyphens, and starts with a letter or digit \
                 (e.g. \"eu-west-1\")."
            ),
            Self::ResidencyCrossRegion { pipeline, .. } => format!(
                "V061: pipeline `{pipeline}` reads from one region \
                 (`pipeline.{pipeline}.source.region`) and writes to another \
                 (`pipeline.{pipeline}.target.region`). Rocky refuses a plan that moves data \
                 from one region to another. If the move is deliberate, add it to \
                 `[residency] allow`."
            ),
            Self::ResidencyAiCrossRegion { .. } => "V062: the AI request carries data from one \
                 region, and the AI endpoint (`ai.region`) is in another. Rocky refuses to send \
                 data from one region to an AI endpoint in another. If this is deliberate, add \
                 it to `[residency] allow`."
                .to_string(),
            Self::ChecksAnomalyThresholdNotFinite { pipeline, .. } => format!(
                "pipeline '{pipeline}': checks.anomaly_threshold_pct must be a finite number; \
                 set it to 0 to disable anomaly detection"
            ),
            Self::MetadataColumnValueRefused { pipeline, .. } => format!(
                "pipeline '{pipeline}': a metadata_columns entry has a value that cannot be \
                 used. {REASON_NOT_SHOWN}"
            ),
        }
    }
}

fn fivetran_missing_field(
    adapter: &crate::env_string::EnvString,
    block: &str,
    field: &crate::env_string::EnvString,
) -> String {
    format!(
        "[adapter.{adapter}.{block}] the chosen backend requires `{field}` — set the field \
         under [adapter.{adapter}.{block}] or change `backend`"
    )
}

/// The report of an error chain that holds a [`ConfigError`], with no value
/// from the config file in it. `None` when no link of the chain is one.
///
/// Each link before the config error is kept, with the config error's own
/// text in it replaced by [`ConfigError::redacted_message`]. The links after
/// the config error are its sources, such as the `toml` error, and are left
/// out: the redacted message already covers them. Links are joined with `: `,
/// as `{:#}` joins an `anyhow` chain.
pub fn redacted_error_chain(error: &(dyn std::error::Error + 'static)) -> Option<String> {
    let mut links: Vec<&(dyn std::error::Error + 'static)> = Vec::new();
    let mut config_error = None;
    let mut current = Some(error);
    while let Some(link) = current {
        // A wrapper such as `ModelError::EnvSubstitution` holds the config
        // error in a `Box`, and its source is then the `Box`.
        let found = link
            .downcast_ref::<ConfigError>()
            .or_else(|| link.downcast_ref::<Box<ConfigError>>().map(AsRef::as_ref));
        if let Some(found) = found {
            config_error = Some(found);
            break;
        }
        links.push(link);
        current = link.source();
    }
    let config_error = config_error?;
    let raw = config_error.to_string();
    let redacted = config_error.redacted_message();
    let mut parts: Vec<String> = links
        .iter()
        .map(|link| link.to_string().replace(&raw, &redacted))
        .collect();
    // A wrapper that already printed the config error in its own text needs
    // no second copy.
    if !parts.last().is_some_and(|last| last.contains(&redacted)) {
        parts.push(redacted);
    }
    Some(parts.join(": "))
}

#[cfg(test)]
mod tests;
