use std::path::PathBuf;

use super::*;
use crate::config::load_rocky_config;
use crate::env_string::EnvString;

/// Stands for a value the file sets. It must never reach a redacted message.
const VALUE: &str = "VALMARK7731";
/// Stands for a name that is a key. It must stay in a redacted message.
const NAME: &str = "keymark_one";

fn value_with(quote: &str) -> EnvString {
    EnvString::from(format!("ab{quote}{VALUE} tail"))
}

fn name() -> EnvString {
    EnvString::from(NAME)
}

/// One of each variant, with [`VALUE`] in every field the file sets as a value
/// and [`NAME`] in every field that names a key. The quote characters vary, so
/// no form of quoting lets a value through.
fn every_variant() -> Vec<(ConfigError, bool)> {
    let v = |quote: &str| value_with(quote);
    let plain = || VALUE.to_string();
    let toml_error = toml::from_str::<toml::Value>(&format!("k = \"{VALUE}"))
        .expect_err("an unclosed string does not parse");
    let typed_error = toml::Value::from(VALUE.to_string())
        .try_into::<bool>()
        .expect_err("a string is not a boolean");
    vec![
        (
            ConfigError::FileNotFound {
                path: PathBuf::from(NAME),
            },
            true,
        ),
        (
            ConfigError::ReadFile(std::io::Error::other("denied")),
            false,
        ),
        (
            ConfigError::UnreadableFile {
                path: PathBuf::from(NAME),
                detail: v("'"),
            },
            true,
        ),
        (ConfigError::ParseToml(toml_error), false),
        (ConfigError::ParseToml(typed_error), false),
        (
            ConfigError::ParseTomlWithEnvContext {
                rendered: format!(
                    "invalid type: string \"{VALUE}\", expected a boolean\nin `{NAME}`\n"
                ),
                env_var_hint: format!("\n  hint: check {NAME}"),
            },
            true,
        ),
        (
            ConfigError::MissingEnvVar {
                name: NAME.to_string(),
                span: None,
            },
            true,
        ),
        (
            ConfigError::InvalidPattern(crate::schema::SchemaError::MissingPrefix {
                schema: plain(),
                prefix: plain(),
            }),
            false,
        ),
        (
            ConfigError::AdapterMissingDiscoveryKind {
                name: name(),
                adapter_type: v("'"),
            },
            true,
        ),
        (
            ConfigError::AdapterKindUnsupported {
                name: name(),
                adapter_type: v("'"),
                declared: v("\""),
                supported: v("`"),
            },
            true,
        ),
        (ConfigError::ManualAdapterNoSchemas { name: name() }, true),
        (
            ConfigError::ManualAdapterInvalidSchema {
                name: name(),
                detail: v("'"),
            },
            true,
        ),
        (
            ConfigError::DuckDbAttachInvalid {
                name: name(),
                detail: v("'"),
            },
            true,
        ),
        (
            ConfigError::AdapterSchemasNotManual {
                name: name(),
                adapter_type: v("\""),
            },
            true,
        ),
        (
            ConfigError::PipelineSourceAdapterNotData {
                pipeline: name(),
                adapter: name(),
            },
            true,
        ),
        (
            ConfigError::PipelineDiscoveryAdapterNotDiscovery {
                pipeline: name(),
                adapter: name(),
            },
            true,
        ),
        (
            ConfigError::ReplicationMergeMissingKeys { pipeline: name() },
            true,
        ),
        (
            ConfigError::TableOverrideEmptyMatch {
                pipeline: name(),
                rule_index: 0,
            },
            true,
        ),
        (
            ConfigError::TableOverrideDuplicate {
                pipeline: name(),
                first_index: 0,
                second_index: 1,
                connector: v("\""),
                table: v("'"),
            },
            true,
        ),
        (
            ConfigError::TableOverrideInvalidGlob {
                pipeline: name(),
                rule_index: 0,
                reason: v("`"),
            },
            true,
        ),
        (
            ConfigError::TableOverrideMergeMissingKeys {
                pipeline: name(),
                rule_index: 0,
            },
            true,
        ),
        (
            ConfigError::SchemaPatternReservedComponent {
                pipeline: name(),
                component: EnvString::from("table"),
            },
            true,
        ),
        (
            ConfigError::UnsafeSeparator {
                pipeline: name(),
                field: EnvString::from("source.schema_pattern.separator"),
                separator: v("'"),
            },
            true,
        ),
        (
            ConfigError::FivetranCacheMissingField {
                adapter: name(),
                backend: v("\""),
                field: EnvString::from("url"),
            },
            true,
        ),
        (
            ConfigError::FivetranRatelimitMissingField {
                adapter: name(),
                backend: v("\""),
                field: EnvString::from("url"),
            },
            true,
        ),
        (
            ConfigError::FivetranStampedeMissingField {
                adapter: name(),
                backend: v("\""),
                field: EnvString::from("url"),
            },
            true,
        ),
        (
            ConfigError::FivetranCircuitBreakerMissingField {
                adapter: name(),
                backend: v("\""),
                field: EnvString::from("url"),
            },
            true,
        ),
        (
            ConfigError::PolicyUnsupportedVersion { version: 7731 },
            false,
        ),
        (ConfigError::PolicyScopeAnyConflict { rule_index: 0 }, false),
        (ConfigError::PolicyScopeEmpty { rule_index: 0 }, false),
        (ConfigError::PolicyRunVerifyAfter { rule_index: 0 }, false),
        (
            ConfigError::PolicyBudgetInvalidWindow {
                rule_index: 0,
                window: v("\""),
            },
            false,
        ),
        (
            ConfigError::CostPriceInvalid {
                key: "per_dbu",
                value: 7731.5,
            },
            false,
        ),
        (
            ConfigError::ProductBudgetLimitInvalid {
                product: NAME.to_string(),
                key: "max_usd",
                value: 7731.5,
            },
            true,
        ),
        (
            ConfigError::SourceSyncInvalid {
                pipeline: NAME.to_string(),
                reason: plain(),
            },
            true,
        ),
        (
            ConfigError::ReservedAssertionName {
                table: v("\""),
                name: v("'"),
                reserved: v("`"),
            },
            false,
        ),
        (
            ConfigError::DuplicateCheckName {
                pipeline: name(),
                source_a: v("'"),
                source_b: v("\""),
                scope: v("`"),
                sanitized: v("'"),
            },
            true,
        ),
        (
            ConfigError::PolicyBudgetZeroFailures { rule_index: 0 },
            false,
        ),
        (
            ConfigError::StateFreezeMarkerWritesUnsupportedBackend { backend: v("\"") },
            false,
        ),
        (
            ConfigError::ResidencyRegionMissing {
                field: NAME.to_string(),
            },
            true,
        ),
        (
            ConfigError::ConnectorInvalid {
                name: NAME.to_string(),
                detail: plain(),
            },
            true,
        ),
        (
            ConfigError::ResidencyRegionMalformed {
                field: NAME.to_string(),
                value: plain(),
            },
            true,
        ),
        (
            ConfigError::ResidencyCrossRegion {
                pipeline: NAME.to_string(),
                from: plain(),
                to: plain(),
            },
            true,
        ),
        (
            ConfigError::ResidencyAiCrossRegion {
                data: plain(),
                from: plain(),
                to: plain(),
            },
            false,
        ),
        (
            ConfigError::ResidencyAiRegionUnknown { data: plain() },
            false,
        ),
        (
            ConfigError::ChecksAnomalyThresholdNotFinite {
                pipeline: name(),
                value: v("'"),
            },
            true,
        ),
        (
            ConfigError::MetadataColumnValueRefused {
                pipeline: name(),
                column: v("'"),
                reason: v("\""),
            },
            true,
        ),
    ]
}

/// Every variant drops each value and keeps each key name. A value that is a
/// number is checked by its digits.
#[test]
fn every_config_error_variant_drops_values_and_keeps_key_names() {
    for (error, names_a_key) in every_variant() {
        let raw = error.to_string();
        let redacted = error.redacted_message();
        assert!(!redacted.contains(VALUE), "{raw}\n=> {redacted}");
        assert!(!redacted.contains("7731"), "{raw}\n=> {redacted}");
        if names_a_key {
            assert!(redacted.contains(NAME), "{raw}\n=> {redacted}");
        }
    }
}

fn load_error(body: &str) -> ConfigError {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("rocky.toml");
    std::fs::write(&path, body).unwrap();
    load_rocky_config(&path).expect_err("the config must not load")
}

/// A type error has no source snippet, only a key path line. The value goes;
/// the key path and what the field expects stay.
#[test]
fn a_type_error_keeps_the_key_path_and_drops_the_value() {
    let error = load_error(&format!(
        "[adapter]\ntype = \"duckdb\"\n\n[branch.approval]\nrequired = \"{VALUE}\"\n"
    ));
    let redacted = error.redacted_message();
    assert!(error.to_string().contains(VALUE), "control: {error}");
    assert!(!redacted.contains(VALUE), "{redacted}");
    assert!(
        redacted.contains("in `branch.approval.required`"),
        "{redacted}"
    );
    assert!(
        redacted.contains("invalid type, expected a boolean"),
        "{redacted}"
    );
}

/// A syntax error keeps its line, column and reason, and loses the source line.
#[test]
fn a_syntax_error_keeps_the_position_and_reason() {
    let error = load_error(&format!(
        "[adapter]\ntype = \"duckdb\"\ntoken = \"{VALUE}\n"
    ));
    let redacted = error.redacted_message();
    assert!(error.to_string().contains(VALUE), "control: {error}");
    assert!(!redacted.contains(VALUE), "{redacted}");
    assert!(
        redacted.contains("TOML parse error at line 3, column"),
        "{redacted}"
    );
    assert!(redacted.contains("invalid basic string"), "{redacted}");
}

/// A validation error after the parse loses a value that holds any quote
/// character, and keeps the adapter name.
#[test]
fn a_validation_error_drops_a_value_with_any_quote_character() {
    for quote in ["'", "\\\"", "`"] {
        let error = load_error(&format!(
            "[adapter]\ntype = \"duckdb\"\npath = \"c.duckdb\"\n\n[[adapter.attach]]\n\
             type = \"ducklake\"\nalias = \"lake\"\n\
             metadata_path = \"postgres:dbname=meta ab{quote}{VALUE} host=db\"\n"
        ));
        let redacted = error.redacted_message();
        assert!(error.to_string().contains(VALUE), "control: {error}");
        assert!(!redacted.contains(VALUE), "{redacted}");
        assert!(redacted.contains("adapter 'default'"), "{redacted}");
    }
}

/// An unset variable keeps its name.
#[test]
fn an_unset_variable_keeps_its_name() {
    let error = load_error(
        "[adapter]\ntype = \"duckdb\"\n\n[state]\nbackend = \"${KEYMARK_UNSET_VAR_2846}\"\n",
    );
    let redacted = error.redacted_message();
    assert!(redacted.contains("KEYMARK_UNSET_VAR_2846"), "{redacted}");
}

/// A reason Rocky does not know is replaced, not passed through.
#[test]
fn an_unknown_reason_is_not_shown() {
    let redacted = redacted_toml_error(&format!("custom text {VALUE}\nin `a.b`\n"));
    assert_eq!(redacted, format!("{REASON_NOT_SHOWN}\nin `a.b`"));
    let redacted = redacted_toml_error(&format!("unknown field `{VALUE} x`, expected `a`"));
    assert_eq!(redacted, "unknown field, expected `a`");
    let redacted = redacted_toml_error("missing field `name`\nin `pipeline.p`");
    assert_eq!(redacted, "missing field `name`\nin `pipeline.p`");
}

/// Only the parse error inside a longer message is rebuilt.
#[test]
fn a_parse_error_inside_a_message_is_rebuilt_and_what_follows_dropped() {
    let toml_error = toml::from_str::<toml::Value>(&format!("name = \"{VALUE}"))
        .expect_err("an unclosed string does not parse");
    let message = format!(
        "failed to parse frontmatter in './m.toml': {toml_error}then model 'orders' failed"
    );
    let redacted = with_config_errors_redacted(&message);
    assert!(!redacted.contains(VALUE), "{redacted}");
    assert!(redacted.contains("'./m.toml'"), "{redacted}");
    assert!(
        redacted.contains("TOML parse error at line 1, column"),
        "{redacted}"
    );
    assert!(!redacted.contains("model 'orders' failed"), "{redacted}");
    let other = "model 'orders' is missing target.schema";
    assert_eq!(with_config_errors_redacted(other), other);
}

#[derive(Debug, thiserror::Error)]
#[error("loading {what}: {source}")]
struct Wrapper {
    what: &'static str,
    source: ConfigError,
}

/// A chain keeps its outer messages and replaces the config error in them.
#[test]
fn an_error_chain_keeps_outer_messages_and_redacts_the_config_error() {
    let error = load_error(&format!(
        "[adapter]\ntype = \"duckdb\"\n\n[branch.approval]\nrequired = \"{VALUE}\"\n"
    ));
    let wrapper = Wrapper {
        what: "the project",
        source: error,
    };
    let redacted = redacted_error_chain(&wrapper).expect("the chain holds a config error");
    assert!(!redacted.contains(VALUE), "{redacted}");
    assert!(
        redacted.starts_with("loading the project: failed to parse TOML"),
        "{redacted}"
    );
    assert_eq!(
        redacted.matches("failed to parse TOML").count(),
        1,
        "{redacted}"
    );
    let other = std::io::Error::other("plain");
    assert!(redacted_error_chain(&other).is_none());
}

/// Routes clean a message more than once. A second pass changes nothing.
#[test]
fn redacting_twice_changes_nothing() {
    let syntax = toml::from_str::<toml::Value>(&format!("k = \"{VALUE}"))
        .expect_err("an unclosed string does not parse")
        .to_string();
    let typed = toml::Value::from(VALUE.to_string())
        .try_into::<bool>()
        .expect_err("a string is not a boolean")
        .to_string();
    for rendered in [
        syntax.clone(),
        format!("{typed}in `a.b`\n"),
        format!("unknown variant `{VALUE}`, expected one of `a`, `b`"),
        "duplicate key: `name`".to_string(),
        "invalid length 3, expected 2 elements".to_string(),
    ] {
        let once = redacted_toml_error(&rendered);
        assert_eq!(redacted_toml_error(&once), once, "{rendered}");
        assert_ne!(once, REASON_NOT_SHOWN, "{rendered}");
    }
    assert_eq!(redacted_toml_error(REASON_NOT_SHOWN), REASON_NOT_SHOWN);
    let message = format!("model 'm': {syntax}then more");
    let once = with_config_errors_redacted(&message);
    assert_eq!(with_config_errors_redacted(&once), once);
    assert!(once.starts_with("model 'm': TOML parse error"), "{once}");
}

/// A reason that runs over several lines keeps only its first line, inside a
/// longer message too.
#[test]
fn a_multi_line_reason_keeps_only_its_first_line() {
    let error = toml::from_str::<Strategy>(&format!("[strategy]\ntype = \"\"\"x\n{VALUE}\"\"\"\n"))
        .expect_err("an unknown variant does not deserialize");
    let rendered = error.to_string();
    assert!(rendered.contains(VALUE), "control: {rendered}");
    for redacted in [
        redacted_toml_error(&rendered),
        with_config_errors_redacted(&format!("model 'm': {rendered}")),
    ] {
        assert!(!redacted.contains(VALUE), "{redacted}");
        assert!(redacted.contains("unknown variant"), "{redacted}");
    }
}

#[derive(Debug, serde::Deserialize)]
#[allow(dead_code)]
struct Strategy {
    strategy: StrategyBlock,
}

#[derive(Debug, serde::Deserialize)]
#[allow(dead_code)]
struct StrategyBlock {
    r#type: StrategyKind,
}

#[derive(Debug, serde::Deserialize)]
#[allow(dead_code)]
enum StrategyKind {
    #[serde(rename = "full")]
    Full,
}

/// A `${...}` placeholder whose text is not a variable name is not shown,
/// in the error and in the hint of a parse error.
#[test]
fn a_placeholder_that_is_not_a_name_is_not_shown() {
    let error = load_error(&format!(
        "[adapter]\ntype = \"duckdb\"\n\n[state]\nbackend = \"ab${{{VALUE} x}}cd\"\n"
    ));
    let redacted = error.redacted_message();
    assert!(error.to_string().contains(VALUE), "control: {error}");
    assert!(!redacted.contains(VALUE), "{redacted}");

    let hint = format!(
        "\n  hint: these env vars are not set, so their ${{...}} placeholders were left \
         in the config text: KEYMARK_SET, {VALUE} x"
    );
    let error = ConfigError::ParseTomlWithEnvContext {
        rendered: "invalid value\n".to_string(),
        env_var_hint: hint,
    };
    let redacted = error.redacted_message();
    assert!(!redacted.contains(VALUE), "{redacted}");
    assert!(redacted.contains("KEYMARK_SET"), "{redacted}");
}

/// A multi-line value whose first line holds `, expected ` does not pass as
/// the expected part. Only the label of the reason stays (#2846 review).
#[test]
fn a_multi_line_reason_drops_an_expected_part_from_the_value() {
    let error = toml::from_str::<Strategy>(&format!(
        "[strategy]\ntype = \"\"\"x, expected {VALUE}\nfoo\"\"\"\n"
    ))
    .expect_err("an unknown variant does not deserialize");
    let rendered = error.to_string();
    assert!(rendered.contains(VALUE), "control: {rendered}");
    let header = format!(
        "TOML parse error at line 2, column 8\n  |\n2 | type = \"\"\"x\n  |        ^\n\
         unknown variant `x, expected {VALUE}\nfoo`, expected `full`\n"
    );
    let redact_both: [fn(&str) -> String; 2] = [redacted_toml_error, with_config_errors_redacted];
    for (redact, input) in [
        (redact_both[0], rendered.clone()),
        (redact_both[1], format!("model 'm': {rendered}")),
        (redact_both[0], header),
    ] {
        let redacted = redact(&input);
        assert!(!redacted.contains(VALUE), "{redacted}");
        assert!(redacted.contains("unknown variant"), "{redacted}");
        assert_eq!(redact(&redacted), redacted, "twice");
    }
    assert!(
        redacted_toml_error(&rendered).ends_with("\nunknown variant"),
        "{rendered}"
    );

    let error = load_error(&format!(
        "[adapter]\ntype = \"duckdb\"\n\n[state]\nbackend = \"\"\"x, expected {VALUE}\nfoo\"\"\"\n"
    ));
    let redacted = error.redacted_message();
    assert!(error.to_string().contains(VALUE), "control: {error}");
    assert!(!redacted.contains(VALUE), "{redacted}");
    assert!(redacted.contains("in `state.backend`"), "{redacted}");

    // Control: a reason on one line keeps what the field expects.
    let error = toml::from_str::<Strategy>(&format!("[strategy]\ntype = \"{VALUE}\"\n"))
        .expect_err("an unknown variant does not deserialize");
    let redacted = redacted_toml_error(&error.to_string());
    assert!(
        redacted.ends_with("\nunknown variant, expected `full`"),
        "{redacted}"
    );
}

/// A model file error holds the config error in a `Box`. The chain still
/// finds it and redacts it (#2846 review).
#[test]
fn a_boxed_config_error_in_a_chain_is_redacted() {
    let source = crate::config::substitute_env_vars(&format!("d = \"${{{VALUE} x}}\""))
        .expect_err("the placeholder is not set");
    let error = crate::models::ModelError::EnvSubstitution {
        path: EnvString::from("./m.toml"),
        source: Box::new(source),
    };
    assert!(error.to_string().contains(VALUE), "control: {error}");
    let redacted = redacted_error_chain(&error).expect("the chain holds a config error");
    assert!(!redacted.contains(VALUE), "{redacted}");
    assert!(redacted.contains("'./m.toml'"), "{redacted}");
    assert!(redacted.contains(MISSING_ENV_VAR_NOT_NAMED), "{redacted}");
}

/// The text of a missing variable error keeps a variable name and drops any
/// other placeholder text, and what follows it (#2846 review).
#[test]
fn a_missing_variable_in_text_is_rebuilt() {
    let unnamed = crate::config::substitute_env_vars(&format!("d = \"${{{VALUE} x}}\""))
        .expect_err("the placeholder is not set");
    let message = format!("failed to substitute env vars in './m.toml': {unnamed}");
    let redacted = with_config_errors_redacted(&message);
    assert_eq!(
        redacted,
        format!("failed to substitute env vars in './m.toml': {MISSING_ENV_VAR_NOT_NAMED}")
    );
    assert_eq!(with_config_errors_redacted(&redacted), redacted, "twice");

    // A placeholder that holds the tail of the message is not a name either.
    let tricky = crate::config::substitute_env_vars(&format!(
        "d = \"${{KEYMARK_A' not set (referenced in config){VALUE}}}\""
    ))
    .expect_err("the placeholder is not set");
    let redacted = with_config_errors_redacted(&format!("Error: {tricky}"));
    assert!(tricky.to_string().contains(VALUE), "control: {tricky}");
    assert!(!redacted.contains(VALUE), "{redacted}");

    // Control: a variable name stays.
    let named = crate::config::substitute_env_vars("d = \"${KEYMARK_UNSET_VAR_2846}\"")
        .expect_err("the variable is not set");
    let message = format!("Error: {named}");
    assert_eq!(with_config_errors_redacted(&message), message);

    // The earlier of a missing variable and a parse error is the one rebuilt.
    let message = format!("{unnamed}\nTOML parse error at line 1, column 1");
    assert_eq!(
        with_config_errors_redacted(&message),
        MISSING_ENV_VAR_NOT_NAMED
    );
}

/// A placeholder that holds `, ` is not listed in the hint, so half of it
/// cannot pass as a name (#2846 review).
#[test]
fn the_env_var_hint_lists_only_variable_names() {
    let error = load_error(&format!(
        "[adapter]\ntype = \"duckdb\"\npath = \"${{KEYMARK_DEFAULT_2846:-zq1}}${{PATH, {VALUE}:-zq2}}\"\n\n\
         [branch.approval]\nrequired = \"x\"\n"
    ));
    assert!(
        matches!(error, ConfigError::ParseTomlWithEnvContext { .. }),
        "{error:?}"
    );
    assert!(
        error.to_string().contains("KEYMARK_DEFAULT_2846"),
        "{error}"
    );
    assert!(
        error.redacted_message().contains("KEYMARK_DEFAULT_2846"),
        "{error}"
    );
    let redacted = error.redacted_message();
    assert!(!redacted.contains(VALUE), "{redacted}");
}

/// A `${...}` placeholder whose text is not a variable name, set in the
/// environment and the only placeholder in a file with a syntax error, leaves
/// its value in neither report. The hint names no variable then, and the
/// error used to fall back to plain `ParseToml`, whose source line holds the
/// resolved value (#2846 review 4).
#[test]
fn a_resolved_placeholder_that_is_not_a_name_never_shows_its_value() {
    // Not `VALUE`: the value goes into the process-wide secret registry, and
    // other tests need `VALUE` to render as itself.
    const SET_VALUE: &str = "DASHVALMARK2846";
    for name in ["KEYMARK-DASH-2846", "KEYMARK.DOT.2846"] {
        // SAFETY: test-only. The name is used by this test alone, so no other
        // thread reads or writes it.
        unsafe { std::env::set_var(name, SET_VALUE) };
        let error = load_error(&format!(
            "[adapter]\ntype = \"duckdb\"\npath = \"${{{name}}}\n"
        ));
        // SAFETY: as above.
        unsafe { std::env::remove_var(name) };
        assert!(
            matches!(error, ConfigError::ParseTomlWithEnvContext { .. }),
            "{name}: {error:?}"
        );
        let shown = error.to_string();
        assert!(!shown.contains(SET_VALUE), "{name}: {shown}");
        assert!(shown.contains(&format!("${{{name}}}")), "{name}: {shown}");
        let redacted = error.redacted_message();
        assert!(!redacted.contains(SET_VALUE), "{name}: {redacted}");
        assert!(
            redacted.contains("TOML parse error at line 3, column"),
            "{name}: {redacted}"
        );
        assert!(!redacted.contains(name), "{name}: {redacted}");
    }
}

/// A second pass keeps the env var hint and what the field expects, so
/// redacting a redacted message changes nothing (#2846 review 4).
#[test]
fn a_second_pass_keeps_the_env_var_hint() {
    let error = load_error("[adapter]\ntype = \"duckdb\"\npath = \"${KEYMARK_SUB_2846:-zq9}\n");
    assert!(
        matches!(error, ConfigError::ParseTomlWithEnvContext { .. }),
        "{error:?}"
    );
    let redacted = error.redacted_message();
    assert!(redacted.contains("KEYMARK_SUB_2846"), "{redacted}");
    assert!(
        redacted.contains("TOML parse error at line 3"),
        "{redacted}"
    );
    assert_eq!(with_config_errors_redacted(&redacted), redacted, "twice");
    // The first pass over the full report gives the same text.
    assert_eq!(
        with_config_errors_redacted(&format!("model 'm': {error}")),
        format!("model 'm': {redacted}")
    );

    let hint = format!("\n{}KEYMARK_A_2846, KEYMARK_B_2846", ENV_VAR_HINT_LEADS[0]);
    for message in [
        format!("TOML parse error at line 2, column 8\nunknown variant, expected `full`{hint}"),
        format!("invalid type, expected a boolean\nin `a.b`{hint}"),
    ] {
        assert_eq!(redacted_toml_error(&message), message);
    }
    let message = format!(
        "failed to parse TOML: TOML parse error at line 2, column 8\ninvalid basic string{hint}"
    );
    assert_eq!(with_config_errors_redacted(&message), message);
}

/// A value from the file that reads as a hint line is not shown: not after a
/// reason Rocky does not know, and not inside a quoted value.
#[test]
fn a_value_that_reads_as_a_hint_line_is_not_shown() {
    let spoof = format!("\n{}{VALUE}", ENV_VAR_HINT_LEADS[0]);
    let redacted = redacted_toml_error(&format!("custom text{spoof}"));
    assert_eq!(redacted, REASON_NOT_SHOWN);
    let rendered = format!(
        "TOML parse error at line 2, column 8\n  |\n2 | x\n  |   ^\n\
         invalid type: string \"a, expected {VALUE}{spoof}\", expected a boolean\n"
    );
    let redacted = redacted_toml_error(&rendered);
    assert!(!redacted.contains(VALUE), "{redacted}");
    assert!(redacted.ends_with("\ninvalid type"), "{redacted}");
}
