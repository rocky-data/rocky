//! TOML sidecar emission for AI-generated models.
//!
//! `rocky ai` historically emitted only the body source (`.sql` or `.rocky`)
//! and printed it to stdout; the user then had to author a matching `.toml`
//! sidecar by hand for Rocky's model loader to pick the model up. This
//! module renders the sidecar from a small CLI-driven config so a single
//! `rocky ai` invocation produces a complete, loadable model package.
//!
//! The shape mirrors a subset of [`rocky_core::models::ModelConfig`] that's
//! authorable from the CLI today: name + strategy + target. Other fields
//! (intent, freshness, classification, retention, budget, …) are out of
//! scope for the first cut and inherit defaults from the Rocky loader.

use rocky_core::staged_file::StagedFile;
use std::path::{Path, PathBuf};

use serde::Serialize;
use thiserror::Error;

/// Errors emitted while writing the body + sidecar files.
#[derive(Error)]
pub enum SidecarError {
    #[error("file already exists at {path} (pass --overwrite to replace)")]
    AlreadyExists { path: String },

    #[error("failed to write {path}: {source}")]
    Io {
        path: String,
        #[source]
        source: std::io::Error,
    },

    #[error("failed to serialize sidecar TOML: {0}")]
    Serialize(#[from] toml::ser::Error),

    #[error("unknown materialization '{value}'; expected one of: full_refresh, merge")]
    UnknownMaterialization { value: String },

    /// `incremental` is refused on transformation models (#1990, E037), and a
    /// generated model is always a transformation model.
    #[error(
        "--materialization incremental is not supported: on a transformation model it re-inserts \
         every row on each run (E037). Use `merge` with --unique-key, or `full_refresh`"
    )]
    IncrementalRefused,

    /// `ephemeral` is not offered for a generated model: it builds nothing on
    /// its own, and a newly generated model has no consumer to inline it into.
    #[error(
        "--materialization ephemeral is not offered: an ephemeral model builds nothing on its \
         own — it is inlined into the models that read it, and a newly generated model has \
         none yet. Use `view`, or `full_refresh`"
    )]
    EphemeralRefused,

    #[error("invalid --target '{value}': expected catalog.schema.table")]
    InvalidTarget { value: String },
}

/// `Debug` prints the rendered `Display` text. A derived `Debug` would print
/// the plaintext of every field and wrapped error (#1919).
impl std::fmt::Debug for SidecarError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        rocky_core::secret_registry::fmt_rendered_debug(f, "SidecarError", self)
    }
}

/// Materialization strategy authorable from the `rocky ai --materialization`
/// flag. A deliberately narrow subset of [`rocky_core::models::StrategyConfig`]:
/// the shapes a generated model is most likely to want today.
///
/// `time_interval`, `delete_insert`, and `microbatch` exist in the engine's
/// strategy enum but require richer flag plumbing (granularity, partition
/// columns) than this first cut bothers with — adding them is a follow-up.
/// `incremental` is refused on transformation models (#1990), and `ephemeral`
/// builds nothing until another model reads it, so neither is offered here.
#[derive(Debug, Clone)]
pub enum SidecarMaterialization {
    FullRefresh,
    Merge {
        /// Columns that uniquely identify a row for upsert. Maps to
        /// `[strategy] unique_key` in the emitted TOML, which Rocky's
        /// `StrategyConfig::Merge` requires at runtime. `None` is allowed
        /// for back-compat — callers that omit it emit an incomplete
        /// sidecar that the user has to fill in before `rocky run`.
        unique_key: Option<Vec<String>>,
    },
}

impl SidecarMaterialization {
    /// Parse the `--materialization` CLI value. `unique_key` is carried
    /// through verbatim for `value == "merge"` and ignored otherwise — an
    /// empty `Vec` is treated as "not provided" so the emitted TOML omits the
    /// field rather than writing `unique_key = []`. `incremental` and
    /// `ephemeral` each get their own refusal, not "unknown", so the user
    /// learns why and what to use instead.
    pub fn parse(value: &str, unique_key: Option<Vec<String>>) -> Result<Self, SidecarError> {
        match value {
            "full_refresh" => Ok(Self::FullRefresh),
            "incremental" => Err(SidecarError::IncrementalRefused),
            "merge" => Ok(Self::Merge {
                unique_key: unique_key.filter(|v| !v.is_empty()),
            }),
            "ephemeral" => Err(SidecarError::EphemeralRefused),
            other => Err(SidecarError::UnknownMaterialization {
                value: other.to_string(),
            }),
        }
    }
}

impl SidecarMaterialization {
    /// The in-memory strategy this materialization becomes on disk.
    ///
    /// Verification needs it because strategy is not cosmetic: the compiler's
    /// checks read it. A `merge` model without a `unique_key` naming real
    /// output columns is refused, for one, so verifying it as `full_refresh`
    /// would pass a sidecar that does not run (#1302).
    #[must_use]
    pub fn to_strategy(&self) -> rocky_core::models::StrategyConfig {
        use rocky_core::models::StrategyConfig;
        match self {
            Self::FullRefresh => StrategyConfig::FullRefresh,
            // `unique_key: None` is the incomplete-sidecar case the CLI warns
            // about, and it is the one arm with no faithful mapping: the key
            // is *skipped* from the emitted TOML, so the file that gets
            // written does not load at all until a human fills it in. An
            // empty key is the nearest loadable shape and is inert for
            // verification — the merge-key check only fires for keys naming
            // columns the model does not output, and there are none.
            Self::Merge { unique_key } => StrategyConfig::Merge {
                unique_key: unique_key.clone().unwrap_or_default(),
                update_columns: None,
            },
        }
    }
}

/// `catalog.schema.table` triple. Parsed from the `--target` CLI flag or
/// derived from the model name (default: `generated.ai.<name>`).
#[derive(Debug, Clone)]
pub struct SidecarTarget {
    pub catalog: String,
    pub schema: String,
    pub table: String,
}

impl SidecarTarget {
    /// Default target when `--target` is omitted. Mirrors the in-memory
    /// default in `rocky_ai::generate::build_generated_model`.
    pub fn default_for(name: &str) -> Self {
        Self {
            catalog: "generated".to_string(),
            schema: "ai".to_string(),
            table: name.to_string(),
        }
    }

    /// Parse the `--target` CLI value as `catalog.schema.table`. Each
    /// component must be non-empty; anything else is rejected.
    pub fn parse(value: &str) -> Result<Self, SidecarError> {
        let parts: Vec<&str> = value.split('.').collect();
        if parts.len() != 3 || parts.iter().any(|p| p.is_empty()) {
            return Err(SidecarError::InvalidTarget {
                value: value.to_string(),
            });
        }
        Ok(Self {
            catalog: parts[0].to_string(),
            schema: parts[1].to_string(),
            table: parts[2].to_string(),
        })
    }
}

// ---------------------------------------------------------------------------
// On-the-wire sidecar TOML
// ---------------------------------------------------------------------------

/// Lean serialization-only mirror of the on-disk sidecar shape. Keeping
/// this struct local rather than reusing `rocky_core::models::ModelConfig`
/// lets us emit a compact file (no empty `depends_on = []`, no empty
/// `sources = []`, no `classification = {}` block) that Rocky's loader
/// still accepts cleanly via field-default inference.
#[derive(Debug, Serialize)]
struct SidecarToml<'a> {
    name: &'a str,
    strategy: SidecarStrategyToml<'a>,
    target: SidecarTargetToml<'a>,
}

#[derive(Debug, Serialize)]
#[serde(tag = "type")]
enum SidecarStrategyToml<'a> {
    #[serde(rename = "full_refresh")]
    FullRefresh,
    #[serde(rename = "merge")]
    Merge {
        /// Mirrors `StrategyConfig::Merge { unique_key, .. }` in
        /// `rocky-core` — the loader rejects merge models without it at
        /// runtime. Skipped from the emitted TOML when `None` so the
        /// sidecar stays compact for the legacy "user fills it in later"
        /// path; surfaced when `--unique-key` is passed on the CLI.
        #[serde(skip_serializing_if = "Option::is_none")]
        unique_key: Option<&'a [String]>,
    },
}

#[derive(Debug, Serialize)]
struct SidecarTargetToml<'a> {
    catalog: &'a str,
    schema: &'a str,
    table: &'a str,
}

/// Render the sidecar TOML body for the given (name, strategy, target).
///
/// For `SidecarMaterialization::Merge`, the `unique_key` list is serialized
/// when present and omitted otherwise. Rocky's `StrategyConfig::Merge`
/// requires `unique_key`, so a merge sidecar emitted without it is
/// **incomplete on its own** — the user must fill in the unique key
/// before running `rocky run`. The CLI surfaces `--unique-key` so the
/// common case produces a complete, runnable sidecar in one shot.
pub fn render_sidecar_toml(
    name: &str,
    materialization: &SidecarMaterialization,
    target: &SidecarTarget,
) -> Result<String, SidecarError> {
    let strategy = match materialization {
        SidecarMaterialization::FullRefresh => SidecarStrategyToml::FullRefresh,
        SidecarMaterialization::Merge { unique_key } => SidecarStrategyToml::Merge {
            unique_key: unique_key.as_deref(),
        },
    };

    let toml = SidecarToml {
        name,
        strategy,
        target: SidecarTargetToml {
            catalog: &target.catalog,
            schema: &target.schema,
            table: &target.table,
        },
    };

    Ok(toml::to_string(&toml)?)
}

// ---------------------------------------------------------------------------
// Filesystem write
// ---------------------------------------------------------------------------

/// Result of [`write_model_files`] — the absolute paths written so the CLI
/// can surface them in `--output json` and the human-readable summary.
#[derive(Debug, Clone)]
pub struct WrittenFiles {
    pub body_path: PathBuf,
    pub sidecar_path: PathBuf,
}

/// Write the generated body + sidecar TOML to `<dir>/<name>.<ext>` and
/// `<dir>/<name>.toml`. `format` is `"rocky"` or `"sql"` and dictates the
/// body extension; the sidecar is always `.toml`.
///
/// Pre-existing files trigger [`SidecarError::AlreadyExists`] unless
/// `overwrite` is true. The check is performed before any write so a
/// failed precondition leaves the filesystem untouched.
///
/// The parent directory is created if it doesn't already exist.
pub fn write_model_files(
    dir: &Path,
    name: &str,
    format: &str,
    body: &str,
    materialization: &SidecarMaterialization,
    target: &SidecarTarget,
    overwrite: bool,
) -> Result<WrittenFiles, SidecarError> {
    let ext = match format {
        "rocky" => "rocky",
        // Anything that isn't the Rocky DSL is treated as raw SQL — the
        // generate pipeline only ever produces "rocky" or "sql" today.
        _ => "sql",
    };

    let body_path = dir.join(format!("{name}.{ext}"));
    let sidecar_path = dir.join(format!("{name}.toml"));

    if !overwrite {
        if body_path.exists() {
            return Err(SidecarError::AlreadyExists {
                path: body_path.display().to_string(),
            });
        }
        if sidecar_path.exists() {
            return Err(SidecarError::AlreadyExists {
                path: sidecar_path.display().to_string(),
            });
        }
    }

    if !dir.exists() {
        std::fs::create_dir_all(dir).map_err(|e| SidecarError::Io {
            path: dir.display().to_string(),
            source: e,
        })?;
    }

    let sidecar_toml = render_sidecar_toml(name, materialization, target)?;

    // Stage both before publishing either, so a full disk changes neither.
    let io_error = |path: &Path| {
        let path = path.display().to_string();
        move |source| SidecarError::Io { path, source }
    };
    let staged_body = StagedFile::new(&body_path, body.as_bytes()).map_err(io_error(&body_path))?;
    let staged_sidecar =
        StagedFile::new(&sidecar_path, sidecar_toml.as_bytes()).map_err(io_error(&sidecar_path))?;
    staged_body.publish().map_err(io_error(&body_path))?;
    staged_sidecar.publish().map_err(io_error(&sidecar_path))?;

    Ok(WrittenFiles {
        body_path,
        sidecar_path,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    use rocky_core::models::{StrategyConfig, parse_model_inline};

    #[test]
    fn render_full_refresh_default_target() {
        let target = SidecarTarget::default_for("fct_orders");
        let toml = render_sidecar_toml("fct_orders", &SidecarMaterialization::FullRefresh, &target)
            .unwrap();

        assert!(toml.contains("name = \"fct_orders\""));
        assert!(toml.contains("[strategy]"));
        assert!(toml.contains("type = \"full_refresh\""));
        assert!(toml.contains("[target]"));
        assert!(toml.contains("catalog = \"generated\""));
        assert!(toml.contains("schema = \"ai\""));
        assert!(toml.contains("table = \"fct_orders\""));
    }

    #[test]
    fn parse_target_rejects_two_part() {
        let err = SidecarTarget::parse("schema.table").unwrap_err();
        assert!(matches!(err, SidecarError::InvalidTarget { .. }));
    }

    #[test]
    fn parse_target_rejects_empty_segment() {
        let err = SidecarTarget::parse("a..c").unwrap_err();
        assert!(matches!(err, SidecarError::InvalidTarget { .. }));
    }

    #[test]
    fn parse_materialization_unknown_rejected() {
        let err = SidecarMaterialization::parse("materialized_view", None).unwrap_err();
        assert!(matches!(err, SidecarError::UnknownMaterialization { .. }));
    }

    /// #1990: a generated model is a transformation model, where `incremental`
    /// re-inserts every row on each run. Refused up front, with a reason and
    /// the alternatives, before any LLM call.
    #[test]
    fn parse_incremental_is_refused_with_a_reason() {
        let err = SidecarMaterialization::parse("incremental", None).unwrap_err();
        assert!(matches!(err, SidecarError::IncrementalRefused));
        let msg = err.to_string();
        assert!(msg.contains("E037") && msg.contains("merge"), "{msg}");
    }

    #[test]
    fn parse_merge_carries_unique_key() {
        let parsed = SidecarMaterialization::parse(
            "merge",
            Some(vec!["id".to_string(), "created_at".to_string()]),
        )
        .unwrap();
        match parsed {
            SidecarMaterialization::Merge { unique_key } => {
                assert_eq!(
                    unique_key,
                    Some(vec!["id".to_string(), "created_at".to_string()])
                );
            }
            other => panic!("expected Merge, got {other:?}"),
        }
    }

    #[test]
    fn parse_merge_empty_unique_key_treated_as_absent() {
        // An empty Vec from clap (no `--unique-key` passed, or `--unique-key ""`
        // collapsed by the delimiter) should fall back to None so the emitted
        // TOML omits the field rather than writing `unique_key = []`.
        let parsed = SidecarMaterialization::parse("merge", Some(Vec::new())).unwrap();
        match parsed {
            SidecarMaterialization::Merge { unique_key } => assert!(unique_key.is_none()),
            other => panic!("expected Merge, got {other:?}"),
        }
    }

    #[test]
    fn write_creates_body_and_sidecar() {
        let dir = tempfile::tempdir().unwrap();
        let target = SidecarTarget::default_for("fct_orders");

        let written = write_model_files(
            dir.path(),
            "fct_orders",
            "rocky",
            "from orders\nselect { id }",
            &SidecarMaterialization::FullRefresh,
            &target,
            false,
        )
        .unwrap();

        assert!(written.body_path.exists());
        assert!(written.sidecar_path.exists());
        assert!(written.body_path.ends_with("fct_orders.rocky"));
        assert!(written.sidecar_path.ends_with("fct_orders.toml"));
    }

    #[test]
    fn write_refuses_existing_files_without_overwrite() {
        let dir = tempfile::tempdir().unwrap();
        let target = SidecarTarget::default_for("fct_orders");
        // Pre-create the sidecar file
        std::fs::write(dir.path().join("fct_orders.toml"), "name = \"old\"\n").unwrap();

        let err = write_model_files(
            dir.path(),
            "fct_orders",
            "sql",
            "SELECT 1",
            &SidecarMaterialization::FullRefresh,
            &target,
            false,
        )
        .unwrap_err();
        assert!(matches!(err, SidecarError::AlreadyExists { .. }));

        // Body should not have been written either — precondition fails before
        // any disk mutation.
        assert!(!dir.path().join("fct_orders.sql").exists());
    }

    #[test]
    fn write_overwrites_when_flag_set() {
        let dir = tempfile::tempdir().unwrap();
        let target = SidecarTarget::default_for("m");
        std::fs::write(dir.path().join("m.toml"), "stale\n").unwrap();
        std::fs::write(dir.path().join("m.sql"), "stale\n").unwrap();

        write_model_files(
            dir.path(),
            "m",
            "sql",
            "SELECT 42",
            &SidecarMaterialization::FullRefresh,
            &target,
            true,
        )
        .unwrap();

        let body = std::fs::read_to_string(dir.path().join("m.sql")).unwrap();
        assert_eq!(body, "SELECT 42");
        let sidecar = std::fs::read_to_string(dir.path().join("m.toml")).unwrap();
        assert!(sidecar.contains("type = \"full_refresh\""));
    }

    #[test]
    fn emitted_sidecar_loads_via_rocky_core_full_refresh() {
        // Smoke-check: the TOML we emit deserializes through rocky-core's
        // model loader. Use `parse_model_inline` with synthetic frontmatter
        // to exercise `RawModelConfig` → `ModelConfig` resolution against
        // our emitted TOML body.
        let target = SidecarTarget::default_for("fct_orders");
        let sidecar =
            render_sidecar_toml("fct_orders", &SidecarMaterialization::FullRefresh, &target)
                .unwrap();

        let inline = format!("---toml\n{sidecar}---\n\nSELECT 1\n");
        let model = parse_model_inline(&inline, Path::new("fct_orders.sql"), None).unwrap();

        assert_eq!(model.config.name, "fct_orders");
        assert_eq!(model.config.target.catalog, "generated");
        assert_eq!(model.config.target.schema, "ai");
        assert_eq!(model.config.target.table, "fct_orders");
        assert!(matches!(model.config.strategy, StrategyConfig::FullRefresh));
    }

    /// `--materialization ephemeral` is refused, not written: a generated
    /// model has no consumer yet, so an ephemeral one would build nothing.
    #[test]
    fn ephemeral_is_refused_with_the_strategy_that_works() {
        let err = SidecarMaterialization::parse("ephemeral", None)
            .expect_err("ephemeral must be refused");
        let msg = err.to_string();
        assert!(msg.contains("inlined") && msg.contains("view"), "{msg}");
    }

    #[test]
    fn render_merge_serializes_unique_key_when_present() {
        // Round-trip: rendering with a unique_key emits the TOML field the
        // loader expects, and re-parsing through rocky-core's
        // `parse_model_inline` rebuilds the strategy without losing keys.
        let target = SidecarTarget::default_for("fct_orders");
        let materialization = SidecarMaterialization::Merge {
            unique_key: Some(vec!["id".to_string(), "created_at".to_string()]),
        };
        let sidecar = render_sidecar_toml("fct_orders", &materialization, &target).unwrap();

        assert!(sidecar.contains("type = \"merge\""));
        assert!(sidecar.contains("unique_key = [\"id\", \"created_at\"]"));

        let inline = format!("---toml\n{sidecar}---\n\nSELECT 1\n");
        let model = parse_model_inline(&inline, Path::new("fct_orders.sql"), None).unwrap();
        match model.config.strategy {
            StrategyConfig::Merge {
                unique_key,
                update_columns,
            } => {
                assert_eq!(unique_key, vec!["id".to_string(), "created_at".to_string()]);
                assert!(update_columns.is_none());
            }
            other => panic!("expected Merge, got {other:?}"),
        }
    }

    #[test]
    fn render_merge_without_unique_key_omits_field() {
        // Back-compat: an explicitly-None unique_key emits a sidecar that
        // does NOT contain `unique_key = []`. The loader will reject it at
        // runtime, but that matches the historical behaviour for callers
        // that don't pass `--unique-key`.
        let target = SidecarTarget::default_for("fct_orders");
        let materialization = SidecarMaterialization::Merge { unique_key: None };
        let sidecar = render_sidecar_toml("fct_orders", &materialization, &target).unwrap();

        assert!(sidecar.contains("type = \"merge\""));
        assert!(!sidecar.contains("unique_key"));
    }
}

/// `Debug` prints a resolved `${VAR}` value as `${NAME}` (#1919).
#[cfg(test)]
mod rendered_debug_1919 {
    use super::*;

    #[test]
    fn sidecar_error_debug_renders_a_resolved_value() {
        const SECRET: &str = "sidecar-path-1919-d114";
        rocky_core::secret_registry::register_substitution("RV_SIDECAR_ERR_DBG", SECRET);
        let err = SidecarError::AlreadyExists {
            path: format!("models/{SECRET}.sql"),
        };
        let debug = format!("{err:?}");
        assert!(!debug.contains(SECRET), "Debug leaks: {debug}");
        assert!(debug.contains("${RV_SIDECAR_ERR_DBG}"), "{debug}");
    }

    /// #3234: both files are staged before either is replaced. A sidecar that
    /// cannot be written leaves the body as it was.
    #[cfg(unix)]
    #[test]
    fn overwrite_changes_neither_file_when_the_sidecar_cannot_be_staged() {
        use std::os::unix::fs::PermissionsExt as _;
        let dir = tempfile::tempdir().unwrap();
        let body = dir.path().join("m.sql");
        let sidecar = dir.path().join("m.toml");
        std::fs::write(&body, "old body").unwrap();
        std::fs::write(&sidecar, "old sidecar").unwrap();
        std::fs::set_permissions(&sidecar, std::fs::Permissions::from_mode(0o444)).unwrap();
        // Root opens a read-only file anyway.
        if std::fs::OpenOptions::new()
            .write(true)
            .open(&sidecar)
            .is_ok()
        {
            return;
        }

        write_model_files(
            dir.path(),
            "m",
            "sql",
            "SELECT 1",
            &SidecarMaterialization::FullRefresh,
            &SidecarTarget::default_for("m"),
            true,
        )
        .unwrap_err();

        assert_eq!(std::fs::read_to_string(&body).unwrap(), "old body");
        assert_eq!(std::fs::read_to_string(&sidecar).unwrap(), "old sidecar");
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 2);
    }
}
