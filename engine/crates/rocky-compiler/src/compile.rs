//! Top-level compiler entry point.
//!
//! Orchestrates: load models → resolve deps → build semantic graph →
//! type check → validate contracts → produce `CompileResult`.

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

use indexmap::IndexMap;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::blast_radius;
use crate::contracts::{self, CompilerContract};
use crate::diagnostic::{Diagnostic, W011};
use crate::operand_check::TargetDialects;
use crate::project::{Project, ProjectError};
use crate::semantic::{self, SemanticGraph};
use crate::source_refs;
use crate::typecheck::{self, TypeCheckResult};
use crate::types::{RockyType, TypedColumn};

/// Wall-clock duration of each compile phase.
///
/// Surfaced in `CompileResult` so callers (CLI, Dagster, LSP) can attribute
/// compile time to a specific stage instead of treating compile as a black box.
/// `typecheck_join_keys_ms` is a sub-timer of `typecheck_ms` so we can decide
/// whether the cross-model join-key check needs further optimization without
/// re-instrumenting later.
#[derive(Debug, Default, Clone, Serialize, Deserialize, JsonSchema)]
pub struct PhaseTimings {
    pub project_load_ms: u64,
    pub semantic_graph_ms: u64,
    pub typecheck_ms: u64,
    /// Portion of `typecheck_ms` spent inside `check_join_keys`.
    pub typecheck_join_keys_ms: u64,
    pub contracts_ms: u64,
    pub total_ms: u64,
}

/// Per-model compile cost, broken out from `PhaseTimings.typecheck_ms`.
///
/// Today only `typecheck_ms` is populated (semantic-graph build is whole-DAG
/// rather than per-model, so attributing it would require extra bookkeeping
/// that isn't worth it yet). `total_ms` equals `typecheck_ms` for now and is
/// kept as a separate field so future per-model phases (semantic split,
/// per-model contract validation) can extend it without changing the wire
/// shape.
#[derive(Debug, Default, Clone, Serialize, Deserialize, JsonSchema)]
pub struct ModelCompileTimings {
    pub typecheck_ms: u64,
    pub total_ms: u64,
}

/// The semantic graph's view of known source columns, derived from
/// [`CompilerConfig::source_schemas`].
///
/// Kept as a derivation rather than a second config field on purpose. The field
/// this replaces had no production producer at all: every call site passed an
/// empty map, so `semantic.rs`'s external-source star-expansion arm was dead
/// code that still read as wired (#1484).
fn source_column_info(
    source_schemas: &HashMap<String, Vec<TypedColumn>>,
) -> HashMap<String, Vec<rocky_ir::ColumnInfo>> {
    source_schemas
        .iter()
        .map(|(table, cols)| {
            let cols = cols
                .iter()
                .map(|c| rocky_ir::ColumnInfo {
                    name: c.name.clone(),
                    data_type: c.data_type.to_string(),
                    nullable: c.nullable,
                })
                .collect();
            (table.clone(), cols)
        })
        .collect()
}

/// What the compile knows about the project beyond the models it was handed.
///
/// A compile can cover part of a project: one `--models` directory, one
/// pipeline's `models` glob, one model of a multi-pipeline run. Things that
/// belong to the whole project must not be judged against that part.
#[derive(Clone, Debug, Default)]
pub struct ProjectContext {
    /// The directory that holds `rocky.toml`. `consumers/` is read from here.
    pub root: PathBuf,
    /// Every model name in the whole project, across all pipelines. A
    /// consumer may read any of them.
    pub model_names: std::collections::BTreeSet<String>,
}

/// Configuration for the compiler.
#[derive(Clone, Default)]
pub struct CompilerConfig {
    /// Directory containing model files.
    pub models_dir: PathBuf,
    /// Optional directory containing `.contract.toml` files.
    pub contracts_dir: Option<PathBuf>,
    /// Require this model's contract to exist in the explicit directory.
    /// Used by a selected model run so an empty or unrelated directory cannot
    /// be reported as successful contract enforcement.
    pub required_explicit_contract_model: Option<String>,
    /// Known source schemas (from warehouse DESCRIBE or cache).
    /// Keys are fully qualified table names (e.g., "catalog.schema.table").
    ///
    /// The semantic graph's external-source `SELECT *` expansion is DERIVED
    /// from this (see [`source_column_info`]). It used to require a second
    /// field, `source_column_info`, that every production caller left empty —
    /// so the expansion never ran and a leaf `SELECT * FROM <raw source>`
    /// reported zero columns in both `rocky catalog` and `rocky docs` (#1484).
    /// One field cannot fall out of step with itself.
    pub source_schemas: HashMap<String, Vec<TypedColumn>>,
    /// Project `[mask]` table from `rocky.toml` — used by the W004
    /// classification-tag completeness check. Empty by default; callers
    /// that don't load a `RockyConfig` get the status quo (no W004).
    ///
    /// Holds both workspace-default strategies (`MaskEntry::Strategy`)
    /// and per-env override tables (`MaskEntry::EnvOverride`) in a single
    /// map keyed first by tag or env name, matching
    /// [`rocky_core::config::RockyConfig::mask`].
    pub mask: std::collections::BTreeMap<String, rocky_core::config::MaskEntry>,
    /// Classification tags allowed to appear on a column without a
    /// matching `[mask]` strategy — the escape hatch documented on
    /// `[classifications.allow_unmasked]`. Suppresses W004 for listed tags.
    pub allow_unmasked: Vec<String>,
    /// `rocky.toml`'s top-level `[freshness]` block.
    ///
    /// Two jobs. It is the last rung of each model's freshness
    /// precedence chain (sidecar > `_defaults.toml` > project), so a model
    /// that declares no block of its own inherits this one (#1435). And
    /// when it carries an `expected_lag_seconds`, the W005
    /// freshness-coverage check skips every model, because they are all
    /// covered.
    ///
    /// Callers that don't load a `RockyConfig` keep the default (every
    /// field `None`): nothing is inherited and W005 still fires per
    /// uncovered model.
    pub project_freshness: rocky_core::config::ProjectFreshnessConfig,
    /// Per-run variables (`rocky run --var name=value`) substituted into each
    /// model's SQL **before** the semantic graph and typecheck run, so the
    /// resolved SQL flows uniformly into `rocky run`, `rocky compile`, and
    /// `rocky emit-sql`. Empty by default; a model that references
    /// `@var(name)` with no supplied value and no inline default yields an
    /// E028 error diagnostic naming the variable. Distinct from `${ENV}`
    /// config-time interpolation, which resolves while parsing `rocky.toml`.
    pub run_vars: rocky_core::run_vars::RunVars,
    /// Where each [`Self::source_schemas`] entry came from (live
    /// introspection, schema cache, seed), plus the strict-sources switch.
    /// Drives the E041 / W041 missing-source-column check in
    /// [`crate::source_refs`]. The default records no origin, so the check
    /// stays off for callers that don't know their schemas' provenance.
    pub source_provenance: crate::source_refs::SourceProvenance,
    /// Refuse a contract column whose declared type Rocky cannot check
    /// (its inferred type is `Unknown`): the `I003` info note becomes the
    /// `E059` error. `rocky compile --strict-contracts` and
    /// `[contracts] strict = true` set it. Off by default.
    pub strict_contracts: bool,
    /// Keep each consumer's authored SQL instead of replacing it with the
    /// form that inlines its ephemeral upstreams as CTEs
    /// ([`crate::ephemeral::apply_ephemerals`]). The language server sets
    /// this: it maps diagnostics and symbols onto the authored text. Every
    /// command that executes or renders SQL leaves it `false`.
    pub preserve_authored_sql: bool,
    /// Names a model's `depends_on` may list that are satisfied outside the
    /// compiled models — today, the seeds `rocky run --dag` resolved and
    /// ordered before the model's sub-run (#2138). Such an entry is left out
    /// of the model DAG instead of being refused as an unknown model. Empty by
    /// default: every other caller still refuses an unknown name.
    pub external_dependencies: std::collections::BTreeSet<String>,
    /// The whole project, when this compile covers only part of it. With
    /// `Some`, `consumers/` is read from [`ProjectContext::root`] and a
    /// consumer's `depends_on` may name any model in
    /// [`ProjectContext::model_names`]. With `None`, `consumers/` is the
    /// sibling of `models_dir` and only the compiled models count.
    pub project: Option<ProjectContext>,
    /// The warehouse each model runs on. Typecheck reads it for a `CAST` to
    /// a type whose width differs between warehouses (`INT`, `FLOAT`,
    /// `TIMESTAMP`, …): such a cast is typed for the model's warehouse, and
    /// stays `Unknown` when it is not known (#2333). The default knows none.
    pub target_dialects: crate::operand_check::TargetDialects,
}

/// Result of compilation.
pub struct CompileResult {
    /// The loaded and resolved project.
    pub project: Project,
    /// The semantic graph (cross-DAG lineage).
    pub semantic_graph: SemanticGraph,
    /// Type check results (per-model typed schemas).
    pub type_check: TypeCheckResult,
    /// Contract validation diagnostics.
    pub contract_diagnostics: Vec<Diagnostic>,
    /// All diagnostics (type check + contracts merged).
    pub diagnostics: Vec<Diagnostic>,
    /// Whether compilation has errors (vs just warnings).
    pub has_errors: bool,
    /// Per-phase wall-clock timings.
    pub timings: PhaseTimings,
    /// Per-model compile cost, derived from typecheck instrumentation.
    /// Empty when no models were compiled. Source schemas don't appear
    /// here because they're injected pre-typecheck.
    pub model_timings: HashMap<String, ModelCompileTimings>,
    /// The file each contracted model's contract was read from, keyed by
    /// model name: a `<model>.contract.toml` beside the model, or a file in
    /// the contracts directory (which wins when both exist). A model with no
    /// contract has no entry. This is the merged set the compile checked,
    /// so a caller that needs "is this model contracted" or the contract
    /// bytes reads it here, not from [`rocky_core::models::Model::contract_path`],
    /// which only knows the sidecar.
    pub contract_files: std::collections::BTreeMap<String, PathBuf>,
    /// Downstream consumers (`consumers/` beside the models directory):
    /// dashboards, notebooks, ML jobs and applications that read models. Each
    /// holds only the `depends_on` entries that name a model; an entry that
    /// does not is an `E060` in [`Self::diagnostics`].
    pub consumers: Vec<rocky_core::consumers::Consumer>,
    /// The names, as [`crate::function_check::seed_name_key`], of the
    /// functions and macros the seed that typed this compile created, read
    /// from the DuckDB that ran it (#2691). The compile leaves it empty; a
    /// caller that typed [`CompilerConfig::source_schemas`] from a seed it
    /// ran fills it. On DuckDB, E057, E068 and E069 skip these names, and the
    /// names a scan of the seed's text finds.
    pub seed_function_names: std::collections::HashSet<String>,
    /// [`CompilerConfig::source_provenance`], for the gates that run after
    /// the compile (E069 and E070 read it).
    pub source_provenance: crate::source_refs::SourceProvenance,
    /// Each model's `[[surrogate_key]]` specs, read while its files existed.
    /// The model SQL does not hold the key columns, so a diff of two
    /// compiles reads them here (#3254).
    pub surrogate_keys: rocky_core::models::SurrogateKeys,
}

/// Compile error.
#[derive(Debug, thiserror::Error)]
pub enum CompileError {
    // Transparent: `ProjectError` variants are self-describing, so
    // wrapping them with a "project loading failed:" prefix only added a
    // redundant layer to the rendered `Caused by` chain.
    #[error(transparent)]
    Project(#[from] ProjectError),

    #[error("semantic graph failed: {0}")]
    SemanticGraph(String),

    #[error("contract loading failed: {0}")]
    ContractLoad(String),
}

impl CompileError {
    /// The E058 diagnostics of a dependency cycle, when this error is one.
    ///
    /// The commands that report rather than execute (`rocky compile`,
    /// `rocky test`, `rocky ci`) print these in their normal output instead
    /// of failing with the bare error.
    pub fn cycle_diagnostics(&self) -> Option<&[Diagnostic]> {
        match self {
            Self::Project(ProjectError::Cycle { diagnostics, .. }) => Some(diagnostics),
            Self::Project(_) | Self::SemanticGraph(_) | Self::ContractLoad(_) => None,
        }
    }

    /// Every model of the project, when this error is a dependency cycle.
    pub fn cycle_models(&self) -> Option<&[String]> {
        match self {
            Self::Project(ProjectError::Cycle { models, .. }) => Some(models),
            Self::Project(_) | Self::SemanticGraph(_) | Self::ContractLoad(_) => None,
        }
    }
}

/// Compile a project from a models directory.
///
/// This is the main entry point for `rocky compile`. Constructs a
/// transient salsa database internally — repeated calls to this
/// function do not share cache state. For LSP / watch-mode call sites
/// that want the per-file parse + lower cache to persist across
/// compiles, use [`compile_with_db`] with a long-lived database.
pub fn compile(config: &CompilerConfig) -> Result<CompileResult, CompileError> {
    let mut db = crate::salsa_compile::RockyDatabase::default();
    compile_with_db(&mut db, config)
}

/// What a compile does with a model whose SQL does not parse (#2618).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ParseFailures {
    /// Refuse the whole project: [`compile`] and every command that runs or
    /// plans models.
    RefuseProject,
    /// Refuse that model and every model that reads it, and compile the
    /// rest: `rocky compile` and the LSP only.
    RefuseModel,
    /// Refuse that model alone with `E074`, and keep it in the project as
    /// the producer of its target: `rocky run` only. Its readers stay in the
    /// project and compile against an unknown schema. The run holds each of
    /// them back through the same containment that holds back a reader of a
    /// model with any other compile error, whether it reads the model by its
    /// name or by its target's qualified name.
    KeepAsProducer,
}

/// [`compile`], but a model whose SQL does not parse is refused alone with
/// [`E074`](crate::diagnostic::E074), with every model that reads it, and
/// the rest of the project still compiles (#2618).
///
/// Only `rocky compile` and the LSP call this. `rocky run`, `rocky plan` and
/// the policy plane keep [`compile`], which refuses the whole project. The
/// result has `has_errors` set whenever a model was refused.
pub fn compile_refusing_unparseable_models(
    config: &CompilerConfig,
) -> Result<CompileResult, CompileError> {
    let mut db = crate::salsa_compile::RockyDatabase::default();
    compile_with_db_inner(&mut db, config, None, ParseFailures::RefuseModel)
}

/// [`compile_preloaded_models`] with the parse-failure rule of
/// [`compile_refusing_unparseable_models`].
pub fn compile_preloaded_models_refusing_unparseable(
    models: Vec<rocky_core::models::Model>,
    config: &CompilerConfig,
) -> Result<CompileResult, CompileError> {
    let total_start = Instant::now();
    let load_start = Instant::now();
    compile_preloaded_models_inner(
        models,
        config,
        total_start,
        load_start,
        ParseFailures::RefuseModel,
    )
}

/// [`compile`], but a model whose SQL does not parse is refused alone with
/// [`E074`](crate::diagnostic::E074) and stays in the project as the
/// producer of its target (#2618).
///
/// Only `rocky run` calls this. The model keeps its declared `depends_on`
/// and derives no edge from its SQL; every check that reads its SQL skips
/// it. A model that reads it compiles against an unknown schema, so the run
/// can hold it back by its edge to the refused model. `rocky compile` uses
/// [`compile_refusing_unparseable_models`] instead, which also refuses the
/// readers; `rocky plan` and the policy plane keep [`compile`].
pub fn compile_keeping_unparseable_producers(
    config: &CompilerConfig,
) -> Result<CompileResult, CompileError> {
    let mut db = crate::salsa_compile::RockyDatabase::default();
    compile_with_db_inner(&mut db, config, None, ParseFailures::KeepAsProducer)
}

/// [`compile_matching`] with the parse-failure rule of
/// [`compile_keeping_unparseable_producers`].
pub fn compile_matching_keeping_unparseable_producers(
    config: &CompilerConfig,
    models_glob: &str,
) -> Result<CompileResult, CompileError> {
    let mut db = crate::salsa_compile::RockyDatabase::default();
    compile_with_db_inner(
        &mut db,
        config,
        Some(models_glob),
        ParseFailures::KeepAsProducer,
    )
}

/// [`compile_preloaded_models`] with the parse-failure rule of
/// [`compile_keeping_unparseable_producers`].
pub fn compile_preloaded_models_keeping_unparseable_producers(
    models: Vec<rocky_core::models::Model>,
    config: &CompilerConfig,
) -> Result<CompileResult, CompileError> {
    let total_start = Instant::now();
    let load_start = Instant::now();
    compile_preloaded_models_inner(
        models,
        config,
        total_start,
        load_start,
        ParseFailures::KeepAsProducer,
    )
}

/// One `E074` error for each model in `failures`, a model whose SQL does not
/// parse, kept in the project by [`ParseFailures::KeepAsProducer`].
fn unparseable_producer_diagnostics(
    models: &[rocky_core::models::Model],
    failures: &[(String, String)],
) -> Vec<Diagnostic> {
    failures
        .iter()
        .map(|(name, reason)| {
            let file = models
                .iter()
                .find(|m| &m.config.name == name)
                .map(|m| m.file_path.display().to_string())
                .unwrap_or_default();
            Diagnostic::error(
                crate::diagnostic::E074,
                name,
                format!(
                    "the SQL of this model does not parse, so the model is refused and every \
                     model that reads it is held back: {reason}"
                ),
            )
            .with_span(crate::diagnostic::SourceSpan {
                file,
                line: 1,
                col: 1,
            })
        })
        .collect()
}

/// Split `models` into the models to compile and one `E074` error for each
/// model refused: every model whose SQL does not parse (`failures`), and
/// every model that reads one through a declared `depends_on` or a bare read
/// that binds to it, to any depth.
///
/// A refused model is left out of the compile, so a reader gets no cascade
/// of errors about a relation Rocky could not read. The diagnostic carries
/// the model's file in its span, so the LSP can place it.
fn split_unparseable_models(
    models: Vec<rocky_core::models::Model>,
    failures: &[(String, String)],
    dialects: &TargetDialects,
) -> (Vec<rocky_core::models::Model>, Vec<Diagnostic>) {
    use std::collections::{BTreeMap, BTreeSet};
    let failed: BTreeMap<&str, &str> = failures
        .iter()
        .map(|(model, reason)| (model.as_str(), reason.as_str()))
        .collect();
    let mut readers: HashMap<String, BTreeSet<String>> = HashMap::new();
    for (consumer, producer) in crate::resolve::derived_model_edges(&models, dialects) {
        readers.entry(producer).or_default().insert(consumer);
    }
    for model in &models {
        for producer in &model.config.depends_on {
            readers
                .entry(producer.clone())
                .or_default()
                .insert(model.config.name.clone());
        }
    }
    // Each refused model, with the unparseable model it is refused for.
    let mut refused: BTreeMap<String, String> = BTreeMap::new();
    let mut queue: Vec<(String, String)> = failed
        .keys()
        .map(|name| ((*name).to_string(), (*name).to_string()))
        .collect();
    while let Some((name, cause)) = queue.pop() {
        if refused.contains_key(&name) {
            continue;
        }
        for reader in readers.get(&name).into_iter().flatten() {
            if !refused.contains_key(reader) && !failed.contains_key(reader.as_str()) {
                queue.push((reader.clone(), cause.clone()));
            }
        }
        refused.insert(name, cause);
    }
    let mut kept = Vec::with_capacity(models.len());
    let mut diagnostics = Vec::new();
    for model in models {
        let name = model.config.name.clone();
        let Some(cause) = refused.get(&name) else {
            kept.push(model);
            continue;
        };
        let message = match failed.get(name.as_str()) {
            Some(reason) => {
                format!("the SQL of this model does not parse, so the model is refused: {reason}")
            }
            None => format!(
                "this model reads `{cause}`, whose SQL does not parse, so it is refused \
                 and not checked"
            ),
        };
        diagnostics.push(
            Diagnostic::error(crate::diagnostic::E074, &name, message).with_span(
                crate::diagnostic::SourceSpan {
                    file: model.file_path.display().to_string(),
                    line: 1,
                    col: 1,
                },
            ),
        );
    }
    (kept, diagnostics)
}

/// Compile only model source files matching `models_glob`.
///
/// The glob must use the same path form as [`CompilerConfig::models_dir`].
/// Filtering happens before parsing.
pub fn compile_matching(
    config: &CompilerConfig,
    models_glob: &str,
) -> Result<CompileResult, CompileError> {
    let mut db = crate::salsa_compile::RockyDatabase::default();
    compile_with_db_matching(&mut db, config, models_glob)
}

/// Compile a project using the caller's salsa database for the
/// per-file parse + lower pipeline.
///
/// The first call against a given database loads + parses + lowers
/// every `.rocky` file from disk. Subsequent calls with no input
/// changes return the cached lowered SQL without re-invoking the
/// parser or lowerer — the salsa per-file invocation counter (visible
/// in the `salsa_compile` unit tests) stays flat. Edits propagated to
/// the database via `SourceFile::set_text` invalidate only the
/// affected file's per-file cache entry; the remainder of the project
/// reuses the previous parse + lower output.
///
/// Cross-model passes (semantic graph, type checking across model
/// boundaries, contract validation, blast-radius lint, classification
/// completeness) still run end-to-end on every call — the salsa
/// migration starts at the file level and grows outward in
/// follow-ups.
pub fn compile_with_db(
    db: &mut crate::salsa_compile::RockyDatabase,
    config: &CompilerConfig,
) -> Result<CompileResult, CompileError> {
    compile_with_db_inner(db, config, None, ParseFailures::RefuseProject)
}

/// Compile only matching model source files using the caller's salsa database.
pub fn compile_with_db_matching(
    db: &mut crate::salsa_compile::RockyDatabase,
    config: &CompilerConfig,
    models_glob: &str,
) -> Result<CompileResult, CompileError> {
    compile_with_db_inner(db, config, Some(models_glob), ParseFailures::RefuseProject)
}

/// Compile already-loaded models through the normal preprocessing pipeline.
///
/// This preserves the same ordering as [`compile`]: run variables are
/// substituted before [`Project::from_models`] performs dependency resolution
/// and lineage extraction.
pub fn compile_preloaded_models(
    models: Vec<rocky_core::models::Model>,
    config: &CompilerConfig,
) -> Result<CompileResult, CompileError> {
    let total_start = Instant::now();
    let load_start = Instant::now();
    compile_preloaded_models_inner(
        models,
        config,
        total_start,
        load_start,
        ParseFailures::RefuseProject,
    )
}

fn compile_with_db_inner(
    db: &mut crate::salsa_compile::RockyDatabase,
    config: &CompilerConfig,
    models_glob: Option<&str>,
    parse_failures: ParseFailures,
) -> Result<CompileResult, CompileError> {
    let total_start = Instant::now();

    // 1. Load project, substitute per-run variables, then resolve.
    //
    //    Substitution happens **before** `Project::from_models` runs
    //    dependency resolution / lineage extraction, so a bare `@var(...)`
    //    marker outside a string literal (e.g. `WHERE amount >= @var(min)`)
    //    is resolved to its value (or the parseable missing sentinel) before
    //    it ever reaches the SQL parser. Resolving after load is too late:
    //    lineage extraction on the raw `@var(` text fails and load returns an
    //    error before `compile_project` can substitute.
    let load_start = Instant::now();
    let models = match models_glob {
        Some(models_glob) => Project::load_models_matching_with_db(
            &config.models_dir,
            models_glob,
            db,
            Some(&config.project_freshness),
        )?,
        None => {
            Project::load_models_with_db(&config.models_dir, db, Some(&config.project_freshness))?
        }
    };
    compile_preloaded_models_inner(models, config, total_start, load_start, parse_failures)
}

fn compile_preloaded_models_inner(
    mut models: Vec<rocky_core::models::Model>,
    config: &CompilerConfig,
    total_start: Instant,
    load_start: Instant,
    parse_failures: ParseFailures,
) -> Result<CompileResult, CompileError> {
    let mut run_var_diagnostics = substitute_run_vars_into_models(&mut models, &config.run_vars);
    // The models kept by `KeepAsProducer` though their SQL does not parse.
    let mut unparseable: HashSet<String> = HashSet::new();
    let project = match parse_failures {
        ParseFailures::RefuseProject => Project::from_models_for_targets(
            models,
            &config.external_dependencies,
            &config.target_dialects,
        )?,
        // Only a project with a model that does not parse is split and
        // resolved a second time.
        ParseFailures::RefuseModel => {
            match Project::from_models_for_targets(
                models.clone(),
                &config.external_dependencies,
                &config.target_dialects,
            ) {
                Ok(project) => project,
                Err(ProjectError::Resolve(
                    crate::resolve::ResolveError::LineageExtractionMany { failures },
                )) => {
                    let (kept, refusals) =
                        split_unparseable_models(models, &failures, &config.target_dialects);
                    run_var_diagnostics.extend(refusals);
                    Project::from_models_for_targets(
                        kept,
                        &config.external_dependencies,
                        &config.target_dialects,
                    )?
                }
                Err(e) => return Err(e.into()),
            }
        }
        ParseFailures::KeepAsProducer => {
            let (project, failures) = Project::from_models_keeping_unparseable(
                models,
                &config.external_dependencies,
                &config.target_dialects,
            )?;
            run_var_diagnostics
                .extend(unparseable_producer_diagnostics(&project.models, &failures));
            unparseable.extend(failures.into_iter().map(|(name, _)| name));
            project
        }
    };
    let project_load_ms = load_start.elapsed().as_millis() as u64;

    let mut result = compile_project(project, config, run_var_diagnostics)?;
    // A kept model's SQL is unknown, so any other statement about it (a
    // `SELECT *` note from its stand-in lineage) is not about its SQL.
    if !unparseable.is_empty() {
        result
            .diagnostics
            .retain(|d| &*d.code == crate::diagnostic::E074 || !unparseable.contains(&d.model));
    }
    result.timings.project_load_ms = project_load_ms;
    result.timings.total_ms = total_start.elapsed().as_millis() as u64;

    tracing::info!(
        target: "rocky::compile::timings",
        project_load_ms = result.timings.project_load_ms,
        semantic_graph_ms = result.timings.semantic_graph_ms,
        typecheck_ms = result.timings.typecheck_ms,
        typecheck_join_keys_ms = result.timings.typecheck_join_keys_ms,
        contracts_ms = result.timings.contracts_ms,
        total_ms = result.timings.total_ms,
        models = result.project.model_count(),
        "compile finished"
    );

    Ok(result)
}

/// Substitute per-run variables into each model's SQL **before** dependency
/// resolution / lineage extraction.
///
/// Each `@var(name)` / `@var(name, default)` occurrence is replaced with its
/// supplied value, its inline default, or — when neither exists — a parseable
/// sentinel (`NULL`). Because the marker is gone before the SQL parser sees
/// it, a bare reference outside a string literal (`WHERE amount >= @var(min)`)
/// no longer breaks lineage extraction. Returns one E028 error diagnostic per
/// required variable that had no supplied value and no inline default, naming
/// the variable. A no-op (beyond the per-model regex scan) when no model uses
/// `@var()`.
///
/// Public so graph-only callers (`--select` resolution in `rocky-cli`) build
/// their dependency graph from the same substituted SQL `compile` does,
/// rather than a second substitution.
pub fn substitute_run_vars_into_models(
    models: &mut [rocky_core::models::Model],
    run_vars: &rocky_core::run_vars::RunVars,
) -> Vec<Diagnostic> {
    let mut run_var_diagnostics: Vec<Diagnostic> = Vec::new();
    for model in models {
        let substitution = rocky_core::run_vars::substitute_run_vars(&model.sql, run_vars);
        for missing in substitution.missing {
            run_var_diagnostics.push(
                Diagnostic::error(
                    super::diagnostic::E028,
                    &model.config.name,
                    format!(
                        "model references run variable `@var({missing})` but no value was \
                         supplied and it has no inline default"
                    ),
                )
                .with_suggestion(format!(
                    "pass `--var {missing}=<value>` or give the reference an inline default \
                     `@var({missing}, <default>)`"
                )),
            );
        }
        model.sql = substitution.sql;
    }
    run_var_diagnostics
}

/// Compile a pre-loaded project (useful when models come from other sources).
///
/// `run_var_diagnostics` carries the E028 diagnostics produced by
/// [`substitute_run_vars_into_models`] at load time (before resolution), which
/// are merged into the final diagnostic set. Callers that don't use per-run
/// variables pass an empty `Vec`.
pub fn compile_project(
    mut project: Project,
    config: &CompilerConfig,
    run_var_diagnostics: Vec<Diagnostic>,
) -> Result<CompileResult, CompileError> {
    let mut timings = PhaseTimings::default();

    // 2. Build semantic graph, carrying the project's user-defined functions
    //    (`functions/` beside the models dir) so typecheck can type UDF calls.
    let sg_start = Instant::now();
    let mut semantic_graph =
        semantic::build_semantic_graph(&project, &source_column_info(&config.source_schemas))
            .map_err(CompileError::SemanticGraph)?;
    let (functions, function_diagnostics) = crate::udf::load_for_models_dir(&config.models_dir);
    semantic_graph.set_functions(Arc::new(functions));
    timings.semantic_graph_ms = sg_start.elapsed().as_millis() as u64;

    // 3. Type check (with model SQL/paths for reference tracking)
    let join_keys_acc = Arc::new(AtomicU64::new(0));
    let tc_start = Instant::now();
    let mut type_check = typecheck::typecheck_project_for_targets(
        &semantic_graph,
        &config.source_schemas,
        &project.models,
        Some(&join_keys_acc),
        &config.target_dialects,
    );
    timings.typecheck_ms = tc_start.elapsed().as_millis() as u64;
    timings.typecheck_join_keys_ms = join_keys_acc.load(Ordering::Relaxed);

    // 4. Load and validate contracts (explicit dir + auto-discovered from model sidecars)
    let contracts_start = Instant::now();
    let (contract_diagnostics, contract_files) = {
        let LoadedContracts { contracts, files } = load_contract_map(config, &project.models)?;

        let diagnostics = if contracts.is_empty() {
            Vec::new()
        } else {
            validate_all_contracts(
                &contracts,
                &type_check.typed_models,
                ContractScope {
                    graph: &semantic_graph,
                    shadowed: &type_check.shadowed_sources,
                    targets: &config.target_dialects,
                    models: &project.models,
                    strict: config.strict_contracts,
                },
            )
        };
        (diagnostics, files)
    };
    timings.contracts_ms = contracts_start.elapsed().as_millis() as u64;

    // 5. Extract per-model timings before borrowing type_check for diagnostics.
    // `std::mem::take` moves the map out, avoiding 50k+ String clones from `.iter().map(clone)`.
    let model_timings: HashMap<String, ModelCompileTimings> =
        std::mem::take(&mut type_check.model_typecheck_ms)
            .into_iter()
            .map(|(name, ms)| {
                (
                    name,
                    ModelCompileTimings {
                        typecheck_ms: ms,
                        total_ms: ms,
                    },
                )
            })
            .collect();

    // 6. Blast-radius lint (P002): warn on `SELECT *` in models that have
    //    downstream consumers referencing specific columns. Always-on,
    //    warning severity — non-blocking but visible in both CLI and LSP.
    let file_paths: HashMap<String, String> = project
        .models
        .iter()
        // Rendered, not compared: this map feeds a diagnostic's `file` field.
        // The lossy conversion is correct HERE and is now visible, instead of
        // being baked into the type every consumer shares (#1730).
        .map(|m| (m.config.name.clone(), m.file_path.display().to_string()))
        .collect();
    let blast_radius_diagnostics =
        blast_radius::detect_select_star_blast_radius(&semantic_graph, &file_paths);

    // 7. Classification-tag completeness (W004). Warn on any
    //    `[classification]` tag that doesn't resolve to a `[mask]` /
    //    `[mask.<env>]` strategy and isn't listed in `[classifications.
    //    allow_unmasked]`. No-op when `config.mask` is empty (the default
    //    for call sites that don't load `RockyConfig`).
    let classification_diagnostics =
        typecheck::check_classification_tags(&project.models, &config.mask, &config.allow_unmasked);

    // 8. Freshness coverage (W005). Soft-warn on any model with at
    //    least one temporal output column but no `freshness` block in
    //    scope (per-model or project-level default). Cheap (O(models *
    //    temporal_cols)) and runs against the already-built
    //    `typed_models` map.
    let freshness_diagnostics = typecheck::check_freshness_coverage(
        &project.models,
        &type_check.typed_models,
        config.project_freshness.has_default(),
    );
    // E050 / W050: a model `[freshness] time_column` that `rocky freshness`
    // could not read as a load time.
    let model_freshness_diagnostics = crate::freshness::check_model_freshness(
        &project.models,
        &type_check.typed_models,
        &semantic_graph,
    );

    // 9. Managed-Iceberg format_options (E035). Reject `format_options` the
    //    Databricks warehouse rejects at execution (partition_by + cluster_by
    //    together; engine-managed `write.format.*` properties) so the error
    //    surfaces at compile time, naming the offending option, instead of as
    //    a first-run warehouse rejection. (FR-044)
    let lakehouse_diagnostics = typecheck::check_lakehouse_format_options(&project.models);

    // 9b. Redshift `[redshift]` table options (E052 / W052).
    let redshift_diagnostics = crate::redshift_options::check_redshift_table_options(
        &project.models,
        &type_check.typed_models,
        &semantic_graph,
    );
    // ClickHouse `[clickhouse]` table options (E053 / W053).
    let clickhouse_diagnostics = crate::clickhouse_options::check_clickhouse_table_options(
        &project.models,
        &type_check.typed_models,
        &semantic_graph,
    );

    // 10. Merge all diagnostics.
    let mut diagnostics = type_check.diagnostics.clone();
    diagnostics.extend(contract_diagnostics.iter().cloned());
    diagnostics.extend(blast_radius_diagnostics);
    diagnostics.extend(classification_diagnostics);
    diagnostics.extend(freshness_diagnostics);
    diagnostics.extend(model_freshness_diagnostics);
    diagnostics.extend(lakehouse_diagnostics);
    diagnostics.extend(redshift_diagnostics);
    diagnostics.extend(clickhouse_diagnostics);
    diagnostics.extend(run_var_diagnostics);
    diagnostics.extend(target_collision_diagnostics(&project));
    // E041 / W041: direct references to columns absent from a source schema
    // with known provenance. Whole-project and recomputed on every call.
    diagnostics.extend(source_refs::check_source_column_refs(
        &project.models,
        &config.source_schemas,
        &config.source_provenance,
        &config.target_dialects,
    ));
    // E045 / W045: two-part reads of a table absent from a known schema.
    diagnostics.extend(source_refs::check_source_table_refs(
        &project.models,
        &config.source_schemas,
        &config.source_provenance,
        &config.target_dialects,
    ));
    // E064: a one-part read that is a near-miss of a model name. Reads every
    // model's name, so it is recomputed whole on both paths.
    diagnostics.extend(crate::unknown_relations::check_unknown_relations(
        &project.models,
        &config.source_schemas,
        &names_outside_the_compile(config),
        &config.target_dialects,
    ));
    // Downstream consumers: every `depends_on` entry must name a model (E060).
    let (consumers, consumer_diagnostics) =
        crate::consumers::load_and_check_project(config, &project.models);
    diagnostics.extend(consumer_diagnostics);
    // User-defined functions: invalid definitions, then invalid calls (E051).
    diagnostics.extend(function_diagnostics);
    diagnostics.extend(crate::udf::check_model_calls(
        &project.models,
        semantic_graph.functions(),
        &config.target_dialects,
    ));
    diagnostics.extend(crate::governance::governance_diagnostics(
        &project,
        &config.models_dir,
        rocky_core::model_governance::governance_today(),
    ));
    crate::governance::drop_latest_alias_star_noise(&project, &mut diagnostics);
    // Dependency-resolution diagnostics (D011 depends_on mismatch, D012 a bare
    // read of a model's name that does not reach the table it writes, E056 an
    // ambiguous bare read). Produced by `resolve::resolve_dependencies` and
    // parked on the project until now; without this merge they were written
    // and never read.
    diagnostics.extend(project.resolve_diagnostics.iter().cloned());
    // Ephemeral models: E038 checks, then inline them into their consumers.
    // Last, so every pass above ran on the authored SQL.
    diagnostics.extend(crate::ephemeral::apply_ephemerals(
        &mut project,
        !config.preserve_authored_sql,
    ));

    let has_errors = diagnostics
        .iter()
        .any(super::diagnostic::Diagnostic::is_error);

    let surrogate_keys = read_surrogate_keys(&project);

    Ok(CompileResult {
        surrogate_keys,
        project,
        semantic_graph,
        type_check,
        contract_diagnostics,
        diagnostics,
        has_errors,
        timings,
        model_timings,
        contract_files,
        consumers,
        seed_function_names: std::collections::HashSet::new(),
        source_provenance: config.source_provenance.clone(),
    })
}

/// Read every model's keys from its own file, so a bad key on one model does
/// not hide the others.
fn read_surrogate_keys(project: &Project) -> rocky_core::models::SurrogateKeys {
    project
        .models
        .iter()
        .filter_map(|m| {
            let keys = match rocky_core::models::surrogate_keys_for_model_file(&m.file_path) {
                Ok(Some((_, specs))) => Ok(specs),
                Ok(None) => return None,
                Err(e) => Err(e.to_string()),
            };
            Some((m.config.name.clone(), keys))
        })
        .collect()
}

/// The `_defaults.toml` whose `[strategy]` and `[target]` a model's config
/// inherits: the one in the model's own directory.
///
/// Nearest file only. Each directory's loader reads `dir.join("_defaults.toml")`
/// for the models in that directory and nothing else (`rocky_core::models::
/// load_models_from_dir_filtered` for `.sql`, `load_rocky_models_with_db_filtered`
/// in `project.rs` for `.rocky`), so a defaults file never reaches a model in a
/// subdirectory or a sibling directory. If defaults ever merge up the tree,
/// this must return every ancestor's file, or `compile_incremental` keeps a
/// stale result for the models below an edited one.
fn governing_dir_defaults(model_file: &Path) -> Option<PathBuf> {
    model_file.parent().map(|dir| dir.join("_defaults.toml"))
}

/// The models directory a changed config group file governs, or `None` when
/// `path` is not a group file.
///
/// A group file is `<dir>/groups/<name>.toml`. Each directory's loader reads
/// `dir.join("groups")` for the models in `dir` only
/// (`rocky_core::models::load_groups_from_dir`, called by both the `.sql`
/// and the `.rocky` loader), so it governs `dir` and no other directory.
fn governed_dir_of_group_file(path: &Path) -> Option<&Path> {
    if path.extension() != Some(std::ffi::OsStr::new("toml")) {
        return None;
    }
    let groups = path.parent()?;
    if groups.file_name() != Some(std::ffi::OsStr::new("groups")) {
        return None;
    }
    groups.parent()
}

/// §P3.1 — Incremental compile, narrow scope.
///
/// Given the previous `CompileResult` and the set of model files that
/// changed on disk, rebuilds only the typecheck of models that can have
/// changed (the changed file itself + transitive dependents + anything
/// new or with a shifted upstream set).
///
/// Falls through to a full [`compile`] — with an explicit branch each
/// time — when the incremental path would either (a) touch too much of
/// the graph to be worth the bookkeeping, (b) hit a case we don't yet
/// reason about safely, or (c) affect inputs that aren't per-model
/// (`source_schemas`).
///
/// This is deliberately a hand-rolled optimization. §P5.1 (salsa) is
/// the long-term answer; this function exists so the LSP's per-keystroke
/// path can stop paying a full-project typecheck when a single model
/// edits don't ripple.
pub fn compile_incremental(
    config: &CompilerConfig,
    changed_files: &[PathBuf],
    previous: &CompileResult,
) -> Result<CompileResult, CompileError> {
    use std::collections::HashSet;

    let total_start = Instant::now();

    // The caller is responsible for guaranteeing that `previous` was
    // produced against the same `config.source_schemas` as the current call.
    // (It used to name a second field too; that field is now derived from this
    // one, so there is only one thing to hold steady.) Source-schema
    // changes affect every downstream model, so if they shift the caller
    // must invoke `compile` directly rather than this path. The same holds
    // for `config.target_dialects`: a changed target retypes every cast.
    // The LSP keeps the targets of its last full compile and compiles in
    // full when `rocky.toml` changes (`CastTargets` in rocky-server).

    // 1. Load the new project + rebuild the semantic graph. Both are cheap
    //    relative to typecheck — the whole point of the optimization.
    //    Substitute per-run variables before resolution for the same reason
    //    as the full-compile path: a bare `@var(...)` must never reach the
    //    SQL parser during lineage extraction (see `compile_with_db`).
    let load_start = Instant::now();
    let mut models = Project::load_models(&config.models_dir, Some(&config.project_freshness))?;
    let run_var_diagnostics = substitute_run_vars_into_models(&mut models, &config.run_vars);
    let project = Project::from_models_for_targets(
        models,
        &config.external_dependencies,
        &config.target_dialects,
    )?;
    let project_load_ms = load_start.elapsed().as_millis() as u64;

    let sg_start = Instant::now();
    let mut semantic_graph =
        semantic::build_semantic_graph(&project, &source_column_info(&config.source_schemas))
            .map_err(CompileError::SemanticGraph)?;
    let (functions, function_diagnostics) = crate::udf::load_for_models_dir(&config.models_dir);
    // A changed function can retype any model that calls it, and the affected
    // set below only tracks model files — fall through to a full compile.
    if functions != **previous.semantic_graph.functions() {
        return compile(config);
    }
    semantic_graph.set_functions(Arc::new(functions));
    let semantic_graph_ms = sg_start.elapsed().as_millis() as u64;

    // 2. Compute the affected set. The comparison must be with the NEW
    //    graph so we catch upstream shifts and newly-added models.
    let mut affected: HashSet<String> = HashSet::new();

    // #1730. This comparison is why `Model::file_path` is a `PathBuf`. It was
    // a `String` built with `display()`, rebuilt here into a `PathBuf` and
    // compared against the watcher's real path — so on a path component that
    // is not valid UTF-8 the two could never be equal, the model was never
    // marked affected, and its stale typed result and `reference_map` survived
    // the edit. That breaks the invariant AGENT_REVIEW.md names as priority 3:
    // incremental output must equal from-scratch output for the same final
    // state. Both sides are now the bytes the filesystem gave us.
    let changed_paths: HashSet<&Path> = changed_files.iter().map(PathBuf::as_path).collect();
    // A config group's `[strategy]` and `schema_template` are merged into the
    // config of each member (sidecar > group > `_defaults.toml`), so E061 /
    // W002, E046 and the reads that bind by target move with a group edit.
    // Membership (`group = "<name>"` in the sidecar) is not kept on the loaded
    // model, so every model in the governed directory is marked: a superset
    // bounded by one directory. Built from the path alone, so an added or a
    // removed group file matches as well as an edited one.
    //
    // `test_definitions.toml` and version declarations need no rule here.
    // The first changes only a model's `tests`, which no cached typecheck
    // result reads (the project above is reloaded in full and the checks that
    // read tests run over all of it). A declaration's latest alias has the
    // declaration as its `file_path`, so the first check below marks it, and
    // an alias that appears or disappears moves its readers' upstream set.
    // `@v` pins are rewritten in `depends_on` without reading a declaration.
    // If either ever feeds the typecheck, add it here.
    let group_dirs: HashSet<&Path> = changed_files
        .iter()
        .filter_map(|path| governed_dir_of_group_file(path))
        .collect();
    for m in &project.models {
        // A sidecar edit (`[target]`, `[strategy]`) changes what a reader's
        // checks bind to (E039 binds a bare read by the target table), so it
        // counts as an edit of the model.
        //
        // A `_defaults.toml` edit counts too: its `[strategy]` and `[target]`
        // are merged into the config of every model it governs, so E061 /
        // W002, E046 and the reads that bind by target all move with it. The
        // path is built from the model, not read from disk, so a removed or a
        // newly added defaults file matches as well as an edited one.
        if changed_paths.contains(m.file_path.as_path())
            || changed_paths.contains(m.file_path.with_extension("toml").as_path())
            || governing_dir_defaults(&m.file_path)
                .is_some_and(|defaults| changed_paths.contains(defaults.as_path()))
            || m.file_path
                .parent()
                .is_some_and(|dir| group_dirs.contains(dir))
        {
            affected.insert(m.config.name.clone());
        }
    }

    // New-to-project: any model in the new graph that wasn't typed
    // previously is affected (we have no cached result for it).
    for name in semantic_graph.models.keys() {
        if !previous.type_check.typed_models.contains_key(name) {
            affected.insert(name.clone());
        }
    }

    // Upstream shift: even with unchanged SQL, a model whose dependency
    // set differs from the previous graph's must be re-typechecked —
    // the scope it reads from has changed.
    for (name, schema) in &semantic_graph.models {
        if let Some(prev_schema) = previous.semantic_graph.models.get(name)
            && schema.upstream != prev_schema.upstream
        {
            affected.insert(name.clone());
        }
    }

    // Transitive dependents. Fixed-point over the NEW graph.
    let mut changed = true;
    while changed {
        changed = false;
        for (name, schema) in &semantic_graph.models {
            if !affected.contains(name) && schema.upstream.iter().any(|up| affected.contains(up)) {
                affected.insert(name.clone());
                changed = true;
            }
        }
    }

    // Guardrails: small projects and large blast radius aren't worth
    // the merging cost — fall through.
    let total = semantic_graph.models.len();
    if total < 10 || affected.len() * 2 > total {
        return compile(config);
    }

    // 3. Run the incremental typecheck against the reused `typed_models`
    //    from `previous`, scoped to the affected subset.
    let join_keys_acc = Arc::new(AtomicU64::new(0));
    let tc_start = Instant::now();
    let mut type_check = typecheck::typecheck_project_incremental(
        &semantic_graph,
        &config.source_schemas,
        &project.models,
        &affected,
        &previous.type_check,
        Some(&join_keys_acc),
        &config.target_dialects,
    );
    let typecheck_ms = tc_start.elapsed().as_millis() as u64;
    let typecheck_join_keys_ms = join_keys_acc.load(Ordering::Relaxed);

    // 4. Re-validate contracts. Cheap, and the merged typed_models may
    //    differ from previous so re-running is the safe default.
    let contracts_start = Instant::now();
    let (contract_diagnostics, contract_files) = {
        let LoadedContracts { contracts, files } = load_contract_map(config, &project.models)?;

        let diagnostics = if contracts.is_empty() {
            Vec::new()
        } else {
            validate_all_contracts(
                &contracts,
                &type_check.typed_models,
                ContractScope {
                    graph: &semantic_graph,
                    shadowed: &type_check.shadowed_sources,
                    targets: &config.target_dialects,
                    models: &project.models,
                    strict: config.strict_contracts,
                },
            )
        };
        (diagnostics, files)
    };
    let contracts_ms = contracts_start.elapsed().as_millis() as u64;

    // 5. Extract per-model timings + merge diagnostics (same shape as
    //    the full path).
    let model_timings: HashMap<String, ModelCompileTimings> =
        std::mem::take(&mut type_check.model_typecheck_ms)
            .into_iter()
            .map(|(name, ms)| {
                (
                    name,
                    ModelCompileTimings {
                        typecheck_ms: ms,
                        total_ms: ms,
                    },
                )
            })
            .collect();

    // Blast-radius lint (P002), mirroring the full-path wiring. The graph
    // already reflects the new state, so the lint sees post-edit consumer
    // edges — exactly what the LSP needs to surface live.
    let file_paths: HashMap<String, String> = project
        .models
        .iter()
        // Rendered, not compared: this map feeds a diagnostic's `file` field.
        // The lossy conversion is correct HERE and is now visible, instead of
        // being baked into the type every consumer shares (#1730).
        .map(|m| (m.config.name.clone(), m.file_path.display().to_string()))
        .collect();
    let blast_radius_diagnostics =
        blast_radius::detect_select_star_blast_radius(&semantic_graph, &file_paths);

    // W004: whole-project classification-tag completeness. Cheap (O(models
    // × columns)) and whole-project, so re-running on the incremental path
    // keeps parity with the full-compile diagnostic surface.
    let classification_diagnostics =
        typecheck::check_classification_tags(&project.models, &config.mask, &config.allow_unmasked);

    // W005: whole-project freshness coverage, same rationale as W004.
    let freshness_diagnostics = typecheck::check_freshness_coverage(
        &project.models,
        &type_check.typed_models,
        config.project_freshness.has_default(),
    );
    // E050 / W050: a model `[freshness] time_column` that `rocky freshness`
    // could not read as a load time.
    let model_freshness_diagnostics = crate::freshness::check_model_freshness(
        &project.models,
        &type_check.typed_models,
        &semantic_graph,
    );

    // E035: managed-Iceberg format_options, mirroring the full-compile path so
    // the LSP (incremental) surface matches `rocky compile`. (FR-044)
    let lakehouse_diagnostics = typecheck::check_lakehouse_format_options(&project.models);
    // E052 / W052, mirroring the full-compile path.
    let redshift_diagnostics = crate::redshift_options::check_redshift_table_options(
        &project.models,
        &type_check.typed_models,
        &semantic_graph,
    );
    // ClickHouse `[clickhouse]` table options (E053 / W053).
    let clickhouse_diagnostics = crate::clickhouse_options::check_clickhouse_table_options(
        &project.models,
        &type_check.typed_models,
        &semantic_graph,
    );

    let mut diagnostics = type_check.diagnostics.clone();
    diagnostics.extend(contract_diagnostics.iter().cloned());
    diagnostics.extend(blast_radius_diagnostics);
    diagnostics.extend(classification_diagnostics);
    diagnostics.extend(freshness_diagnostics);
    diagnostics.extend(model_freshness_diagnostics);
    diagnostics.extend(lakehouse_diagnostics);
    diagnostics.extend(redshift_diagnostics);
    diagnostics.extend(clickhouse_diagnostics);
    diagnostics.extend(run_var_diagnostics);
    diagnostics.extend(target_collision_diagnostics(&project));
    // E041 / W041: direct references to columns absent from a source schema
    // with known provenance. Whole-project and recomputed on every call.
    diagnostics.extend(source_refs::check_source_column_refs(
        &project.models,
        &config.source_schemas,
        &config.source_provenance,
        &config.target_dialects,
    ));
    // E045 / W045: two-part reads of a table absent from a known schema.
    diagnostics.extend(source_refs::check_source_table_refs(
        &project.models,
        &config.source_schemas,
        &config.source_provenance,
        &config.target_dialects,
    ));
    // E064: a one-part read that is a near-miss of a model name. Reads every
    // model's name, so it is recomputed whole on both paths.
    diagnostics.extend(crate::unknown_relations::check_unknown_relations(
        &project.models,
        &config.source_schemas,
        &names_outside_the_compile(config),
        &config.target_dialects,
    ));
    // Same check as the full path; it reads only the consumer files and the
    // model names, so recomputing it keeps incremental equal to from-scratch.
    let (consumers, consumer_diagnostics) =
        crate::consumers::load_and_check_project(config, &project.models);
    diagnostics.extend(consumer_diagnostics);
    diagnostics.extend(function_diagnostics);
    diagnostics.extend(crate::udf::check_model_calls(
        &project.models,
        semantic_graph.functions(),
        &config.target_dialects,
    ));
    diagnostics.extend(crate::governance::governance_diagnostics(
        &project,
        &config.models_dir,
        rocky_core::model_governance::governance_today(),
    ));
    crate::governance::drop_latest_alias_star_noise(&project, &mut diagnostics);
    // Dependency-resolution diagnostics (D011 depends_on mismatch, D012 a bare
    // read of a model's name that does not reach the table it writes, E056 an
    // ambiguous bare read). Produced by `resolve::resolve_dependencies` and
    // parked on the project until now; without this merge they were written
    // and never read.
    diagnostics.extend(project.resolve_diagnostics.iter().cloned());
    // Same as the full path: ephemeral checks and inlining run last.
    let mut project = project;
    diagnostics.extend(crate::ephemeral::apply_ephemerals(
        &mut project,
        !config.preserve_authored_sql,
    ));

    let has_errors = diagnostics
        .iter()
        .any(super::diagnostic::Diagnostic::is_error);

    let timings = PhaseTimings {
        project_load_ms,
        semantic_graph_ms,
        typecheck_ms,
        typecheck_join_keys_ms,
        contracts_ms,
        total_ms: total_start.elapsed().as_millis() as u64,
    };

    tracing::info!(
        target: "rocky::compile::timings",
        affected = affected.len(),
        total_models = total,
        typecheck_ms,
        total_ms = timings.total_ms,
        "incremental compile finished"
    );

    let surrogate_keys = read_surrogate_keys(&project);

    Ok(CompileResult {
        surrogate_keys,
        project,
        semantic_graph,
        type_check,
        contract_diagnostics,
        diagnostics,
        has_errors,
        timings,
        model_timings,
        contract_files,
        consumers,
        seed_function_names: std::collections::HashSet::new(),
        source_provenance: config.source_provenance.clone(),
    })
}

/// Render each same-physical-target group as one E036 error per participating
/// model (#1291), so every colliding model lights up in an editor rather than
/// just the first.
///
/// Error severity, not warning: two models writing one table is a
/// configuration mistake whose survivor depends on scheduling. It is reported
/// rather than raised as a `ProjectError` so tolerant readers — `ci-diff`
/// comparing two arbitrary refs, the LSP — keep loading the project; the
/// execution boundary is what refuses.
fn target_collision_diagnostics(project: &crate::project::Project) -> Vec<Diagnostic> {
    project
        .target_collisions
        .iter()
        .flat_map(|c| {
            let others = c.models.join(", ");
            c.models.iter().map(move |name| {
                Diagnostic::error(
                    "E036",
                    name,
                    format!(
                        "models [{others}] all target '{}' — two models writing one table \
                         is a configuration error, and which one survives depends on \
                         execution order",
                        c.target
                    ),
                )
                .with_suggestion(
                    "give each model its own `[target] table`, or delete the duplicate model",
                )
            })
        })
        .collect()
}

/// The contracts one compile validates, and the file each was read from.
struct LoadedContracts {
    contracts: HashMap<String, CompilerContract>,
    files: std::collections::BTreeMap<String, PathBuf>,
}

/// Build the contract map one compile validates.
///
/// Sources, lowest precedence first:
///
/// 1. `<model>.contract.toml` next to a model file.
/// 2. A contracts directory: the explicit [`CompilerConfig::contracts_dir`]
///    when set, otherwise the project's `contracts/` directory beside the
///    models directory ([`contracts::project_contracts_dir_for`]). A file in
///    the directory wins over a sidecar for the same model.
///
/// One project `contracts/` directory serves every pipeline, so a compile
/// over one pipeline's models sees contracts for models it does not own.
/// Those are skipped, and a malformed one only warns: it cannot block a
/// compile that does not check it. A malformed contract for a model in the
/// compile is an error. An explicit `--contracts` directory keeps the
/// `W011` warning for a contract whose model is not in the compile, and
/// every file in it must parse.
fn load_contract_map(
    config: &CompilerConfig,
    models: &[rocky_core::models::Model],
) -> Result<LoadedContracts, CompileError> {
    let mut contract_map =
        contracts::discover_contracts_from_models(models).map_err(CompileError::ContractLoad)?;
    let mut files: std::collections::BTreeMap<String, PathBuf> = models
        .iter()
        .filter_map(|m| {
            m.contract_path
                .as_ref()
                .filter(|_| contract_map.contains_key(&m.config.name))
                .map(|p| (m.config.name.clone(), p.clone()))
        })
        .collect();

    if config.required_explicit_contract_model.is_some() && config.contracts_dir.is_none() {
        return Err(CompileError::ContractLoad(
            "selected-model contract enforcement requires an explicit contracts directory"
                .to_string(),
        ));
    }
    if let Some(ref contracts_dir) = config.contracts_dir {
        let explicit =
            contracts::load_contracts(contracts_dir).map_err(CompileError::ContractLoad)?;
        if let Some(name) = &config.required_explicit_contract_model
            && !explicit.contains_key(name)
        {
            return Err(CompileError::ContractLoad(format!(
                "explicit contracts directory {} has no contract for selected model '{name}'",
                contracts_dir.display()
            )));
        }
        for name in explicit.keys() {
            files.insert(
                name.clone(),
                contracts::contract_file_in(contracts_dir, name),
            );
        }
        contract_map.extend(explicit);
    } else if let Some(project_dir) = contracts::project_contracts_dir_for(&config.models_dir) {
        let in_scope = |name: &str| models.iter().any(|m| m.config.name == name);
        let project = contracts::load_project_contracts(&project_dir, in_scope)
            .map_err(CompileError::ContractLoad)?;
        for (name, (path, contract)) in project {
            files.insert(name.clone(), path);
            contract_map.insert(name, contract);
        }
    }
    Ok(LoadedContracts {
        contracts: contract_map,
        files,
    })
}

/// Why a `CAST` target has no type, for the `E059` message. The width names
/// matter only when the model's warehouse is not known (#2333).
fn cast_target_reason(target: &crate::operand_check::OperandTarget) -> String {
    const DIGITS: &str = "DECIMAL digits must satisfy 1 <= p <= 38 and 0 <= s <= p";
    let dialects = target.known_dialects();
    if dialects.is_empty() {
        format!(
            "TINYINT, SMALLINT, INT, INTEGER, BIGINT, FLOAT, REAL and TIMESTAMP differ by \
             warehouse and the model's warehouse is not known, {DIGITS}, and the type name \
             may not be one Rocky maps"
        )
    } else {
        let names: Vec<&str> = dialects.iter().map(|d| d.name()).collect();
        format!(
            "{DIGITS}, the type name may not be one Rocky maps, or it has no single type on {}",
            names.join(", ")
        )
    }
}

/// Why `column` of `model` has no known type, for the `E059` message.
fn unknown_type_reason(
    graph: &SemanticGraph,
    relations: crate::typecheck::Relations<'_>,
    model: &str,
    column: &str,
    target: &crate::operand_check::OperandTarget,
) -> String {
    use rocky_sql::lineage::TransformKind;
    let Some(edge) = graph.producing_edge(model, column) else {
        return "the column is a literal or an expression with no source column to trace, \
                and Rocky does not infer a type for it"
            .to_string();
    };
    let source = &*edge.source.model;
    let source_column = &*edge.source.column;
    let names = crate::with_names::ColumnNames::of(target.parse_dialect().with_names);
    if matches!(
        relations.case_twins(model, source, source_column, names),
        Some((RockyType::Unknown, _))
    ) {
        return format!(
            "`{source}` has several columns named `{source_column}` that differ only in case, \
             with different types, and Rocky does not know which one the warehouse reads"
        );
    }
    // What the read reaches when the SQL runs, as the type checker typed
    // it (#2695): not the model the read's spelling names.
    let input_type = relations
        .column(model, source, source_column)
        .map(|c| &c.data_type);
    match (input_type, &edge.transform) {
        (None, _) => {
            format!("it reads `{source}.{source_column}` and Rocky has no schema for `{source}`")
        }
        (Some(RockyType::Unknown), TransformKind::Cast | TransformKind::TryCast) => format!(
            "its CAST target has no type Rocky knows ({}), and `{source}.{source_column}` is \
             also of unknown type",
            cast_target_reason(target)
        ),
        (Some(RockyType::Unknown), _) => {
            format!("it reads `{source}.{source_column}`, whose type is unknown")
        }
        (Some(_), TransformKind::Cast | TransformKind::TryCast) => format!(
            "its CAST target has no type Rocky knows: {}",
            cast_target_reason(target)
        ),
        (Some(_), _) => format!(
            "the result type of the expression over `{source}.{source_column}` depends on the \
             warehouse (for example AVG over a DECIMAL), so Rocky does not state one"
        ),
    }
}

/// Relation names the compile knows from outside its own models: the rest
/// of the project's models when only part of it is compiled, and resolved
/// external dependencies such as seeds. `E064` never fires on these.
fn names_outside_the_compile(config: &CompilerConfig) -> std::collections::BTreeSet<String> {
    let mut names = config.external_dependencies.clone();
    if let Some(project) = &config.project {
        names.extend(project.model_names.iter().cloned());
    }
    names
}

/// What contract validation reads besides the typed schemas.
#[derive(Clone, Copy)]
struct ContractScope<'a> {
    graph: &'a SemanticGraph,
    /// The source schemas a model's name shadows, to type a read of that
    /// name that does not reach the model (#2674).
    shadowed: &'a HashMap<String, Vec<TypedColumn>>,
    targets: &'a crate::operand_check::TargetDialects,
    /// The project's models, for the repeated-name check (`E062`).
    models: &'a [rocky_core::models::Model],
    /// Strict contracts: a declared type Rocky cannot check is then the
    /// `E059` error, with the reason read from the graph.
    strict: bool,
}

/// The reads of `model_name` spelled with a model's name that `resolve.rs`
/// binds to another model, as `(read, writer)`, sorted (#2674). Such a read
/// is typed Unknown: the binding ignores the schema, so the run reaches the
/// writer's table or the source table, and the compiler cannot tell which.
fn ambiguous_model_reads(graph: &SemanticGraph, model_name: &str) -> Vec<(String, String)> {
    let Some((schema, reads)) = graph
        .model_schema(model_name)
        .and_then(|schema| Some((schema, schema.reads.as_ref()?)))
    else {
        return Vec::new();
    };
    let mut found: Vec<(String, String)> = reads
        .iter()
        .filter_map(|(key, target)| {
            let crate::semantic::ReadTarget::Model(writer) = target else {
                return None;
            };
            graph
                .models
                .keys()
                .find(|name| {
                    *name != writer && crate::semantic::read_key(name, schema.exact_names) == *key
                })
                .map(|name| (name.clone(), writer.clone()))
        })
        .collect();
    found.sort();
    found
}

/// Say why a contract error rests on an unknown type, when the model has a
/// read [`ambiguous_model_reads`] lists (#2674). Wording only: an `E010`, or
/// an `E012` on a column typed Unknown, keeps its code and severity.
fn note_ambiguous_read(
    mut diagnostic: Diagnostic,
    schema: &[TypedColumn],
    ambiguous: &[(String, String)],
) -> Diagnostic {
    if ambiguous.is_empty() {
        return diagnostic;
    }
    let applies = match &*diagnostic.code {
        "E010" => true,
        "E012" => schema.iter().any(|c| {
            c.data_type == RockyType::Unknown
                && diagnostic.message.contains(&format!("column '{}'", c.name))
        }),
        _ => false,
    };
    if applies {
        let notes: Vec<String> = ambiguous
            .iter()
            .map(|(read, writer)| {
                format!(
                    "type unknown: `{read}` may read model `{writer}`'s table or the source \
                     table `{read}`; see D012"
                )
            })
            .collect();
        diagnostic.message = format!("{} ({})", diagnostic.message, notes.join("; ")).into();
    }
    diagnostic
}

fn validate_all_contracts(
    contract_map: &HashMap<String, CompilerContract>,
    typed_models: &IndexMap<String, Vec<TypedColumn>>,
    scope: ContractScope<'_>,
) -> Vec<Diagnostic> {
    let ContractScope {
        graph,
        shadowed,
        targets,
        models,
        strict,
    } = scope;
    let mut all_diags = Vec::new();

    // Sorted, not `HashMap` iteration order. Contract diagnostics are
    // serialized into `rocky compile --output json`, and the dagster fixture
    // corpus is byte-diffed in CI — so two runs of the same project must
    // produce the same order. One contracted model hid this; a project with
    // two or more does not.
    let mut model_names: Vec<&String> = contract_map.keys().collect();
    model_names.sort();

    for model_name in model_names {
        let contract = &contract_map[model_name];
        if let Some(schema) = typed_models.get(model_name) {
            let target = targets.for_model(model_name);
            let diags = if strict {
                let reason = |column: &str| {
                    let relations =
                        crate::typecheck::Relations::new(graph, typed_models, None, shadowed, None);
                    unknown_type_reason(graph, relations, model_name, column, target)
                };
                contracts::validate_contract_with(model_name, schema, contract, Some(&reason))
            } else {
                contracts::validate_contract(model_name, schema, contract)
            };
            let ambiguous = ambiguous_model_reads(graph, model_name);
            all_diags.extend(
                diags
                    .into_iter()
                    .map(|d| note_ambiguous_read(d, schema, &ambiguous)),
            );
            // A model the graph does not know has no provable column list.
            let schema_complete = graph
                .model_schema(model_name)
                .is_some_and(crate::semantic::ModelSchema::schema_is_complete);
            let repeated = models
                .iter()
                .find(|m| m.config.name == *model_name)
                .map(|m| crate::duplicate_output::repeated_names_for(m, target))
                .unwrap_or_default();
            all_diags.extend(contracts::validate_contract_shape(
                model_name,
                schema,
                contract,
                &repeated,
                schema_complete,
                crate::duplicate_output::contract_name_case(target),
            ));
        } else {
            all_diags.push(Diagnostic::warning(
                W011,
                model_name,
                format!("contract exists for '{model_name}' but model was not found in project"),
            ));
        }
    }

    all_diags
}

/// Convert warehouse type strings to RockyType (default mapper).
///
/// Shares its decimal grammar with `rocky_core::contracts::warehouse_type_to_rocky`,
/// the load gate's normaliser, so the two gates read one spelling the same
/// way. That function knows more *names* than this one — BigQuery's scalars,
/// `BIGNUMERIC`, Snowflake's `NUMBER` — and they stay [`RockyType::Unknown`]
/// here (#1646).
pub fn default_type_mapper(warehouse_type: &str) -> RockyType {
    let upper = warehouse_type.trim().to_uppercase();
    // A length or precision does not change these types: Snowflake reports
    // `VARCHAR(16777216)`, `BINARY(8388608)` and `TIMESTAMP_NTZ(9)` (#2344).
    if let Some(base) = parameterised_base(&upper) {
        match base {
            "VARCHAR" | "CHAR" | "CHARACTER" | "STRING" | "TEXT" | "NVARCHAR" | "NCHAR" => {
                return RockyType::String;
            }
            "BINARY" | "VARBINARY" => return RockyType::Binary,
            "TIMESTAMP_NTZ" => return RockyType::TimestampNtz,
            _ => {}
        }
    }
    match upper.as_str() {
        "BOOLEAN" | "BOOL" => RockyType::Boolean,
        "TINYINT" | "BYTE" | "SMALLINT" | "SHORT" | "INT" | "INTEGER" => RockyType::Int32,
        "BIGINT" | "LONG" => RockyType::Int64,
        "FLOAT" | "REAL" => RockyType::Float32,
        "DOUBLE" | "DOUBLE PRECISION" => RockyType::Float64,
        "STRING" | "VARCHAR" | "TEXT" => RockyType::String,
        "BINARY" => RockyType::Binary,
        "DATE" => RockyType::Date,
        "TIMESTAMP" => RockyType::Timestamp,
        "TIMESTAMP_NTZ" => RockyType::TimestampNtz,
        "VARIANT" => RockyType::Variant,
        // ClickHouse `DateTime64(p)`: an instant with sub-second precision.
        // The ClickHouse adapter reports it with its precision so drift sees
        // a precision change; every precision is a `Timestamp` here.
        _ if is_clickhouse_datetime64(&upper) => RockyType::Timestamp,
        _ => decimal_family_type(&upper),
    }
}

/// The name before a single `(n)` parameter, as in `VARCHAR(10)`; `None`
/// for a bare name or a parameter that is not one unsigned integer.
fn parameterised_base(upper: &str) -> Option<&str> {
    let (base, rest) = upper.split_once('(')?;
    let n = rest.strip_suffix(')')?;
    n.trim().parse::<u32>().ok()?;
    Some(base.trim_end())
}

/// `DATETIME64(p)` (upper-cased ClickHouse `DateTime64(p)`), `p` in 0..=9.
fn is_clickhouse_datetime64(upper: &str) -> bool {
    upper
        .strip_prefix("DATETIME64(")
        .and_then(|rest| rest.strip_suffix(')'))
        .and_then(|p| p.trim().parse::<u8>().ok())
        .is_some_and(|p| p <= 9)
}

/// The decimal family as this mapper reads it: `DECIMAL` and `NUMERIC`.
///
/// `NAME(p,s)` is those digits. `NAME(p)` is precision `p` and scale 0 —
/// the reading `contracts::decimal_type_matches` already gives a contract
/// written `Decimal(p)`, and the one the load gate settled on in #1614.
///
/// A bare `DECIMAL` or `NUMERIC` carries no digits. Both names are accepted
/// by more than one of the warehouses Rocky ships an adapter for, and issue
/// #1646 reports that they do not stand for the same digits on each. This
/// mapper is handed a source table's type string with no dialect attached,
/// so it cannot pick one. Both are [`RockyType::Unknown`], as is any string that starts with
/// one of the names but does not parse — `DECIMAL(a,b)`, `NUMERICWANG`.
/// Every one of these used to be read as `DECIMAL(38,0)`, a type no
/// warehouse had reported (#1646).
///
/// `Unknown` is a safe outcome here: `contracts::validate_contract` branches
/// on it and reports `I003` ("not checked") instead of `E011`, and
/// `is_assignable` treats it as assignable, so inference stays best-effort
/// rather than failing.
fn decimal_family_type(upper: &str) -> RockyType {
    const NAMES: [&str; 2] = ["DECIMAL", "NUMERIC"];
    for name in NAMES {
        if upper == name {
            return RockyType::Unknown;
        }
        // `DECIMAL (10,2)` is valid SQL; the space is trimmed rather than
        // making the type unreadable, as the load gate's normaliser does.
        let Some(params) = upper
            .strip_prefix(name)
            .map(str::trim_start)
            .and_then(|rest| rest.strip_prefix('('))
            .and_then(|rest| rest.strip_suffix(')'))
        else {
            continue;
        };
        let (precision, scale) = match params.split_once(',') {
            Some((precision, scale)) => (precision.trim(), scale.trim()),
            None => (params.trim(), "0"),
        };
        // A scale above the precision (`DECIMAL(10,11)`) is no type.
        if let (Ok(precision), Ok(scale)) = (precision.parse::<u8>(), scale.parse::<u8>())
            && scale <= precision
        {
            return RockyType::Decimal { precision, scale };
        }
        return RockyType::Unknown;
    }
    RockyType::Unknown
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Write `count` independent single-column models into `dir`.
    ///
    /// Independent on purpose: nothing but the changed-path comparison may
    /// mark one affected, so there is no upstream shift and no transitive
    /// dependent to do it instead.
    #[cfg(test)]
    fn write_flat_models(dir: &std::path::Path, count: usize) {
        // Directory-level target defaults, so each sidecar stays one line.
        std::fs::write(
            dir.join("_defaults.toml"),
            "[target]\ncatalog = \"analytics\"\nschema = \"marts\"\n",
        )
        .expect("write _defaults.toml");
        for i in 0..count {
            let name = format!("m{i:02}");
            std::fs::write(
                dir.join(format!("{name}.toml")),
                format!("name = \"{name}\"\n"),
            )
            .expect("write sidecar");
            std::fs::write(dir.join(format!("{name}.sql")), "SELECT 1 AS id\n")
                .expect("write model");
        }
    }

    #[test]
    fn selected_model_requires_a_contract_in_the_explicit_directory() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let models_dir = tmp.path().join("models");
        std::fs::create_dir_all(&models_dir).expect("models dir");
        write_flat_models(&models_dir, 12);
        // Auto-discovery must not satisfy an explicitly requested guard.
        std::fs::write(
            models_dir.join("m00.contract.toml"),
            "[rules]\nrequired = [\"ghost\"]\n",
        )
        .expect("auto contract");

        let explicit_dir = tmp.path().join("explicit");
        let config = CompilerConfig {
            models_dir: models_dir.clone(),
            contracts_dir: Some(explicit_dir.clone()),
            required_explicit_contract_model: Some("m00".to_string()),
            ..Default::default()
        };
        let load_error = |config: &CompilerConfig| match compile(config) {
            Err(CompileError::ContractLoad(message)) => message,
            Err(other) => panic!("unexpected compile error: {other}"),
            Ok(_) => panic!("explicit contract requirement was not enforced"),
        };
        assert!(
            load_error(&config).contains("failed to read explicit contracts directory"),
            "missing directory must fail"
        );

        std::fs::create_dir(&explicit_dir).expect("explicit dir");
        assert!(
            load_error(&config).contains("no contract for selected model 'm00'"),
            "an empty explicit directory must fail despite auto-discovery"
        );
        std::fs::write(
            explicit_dir.join("m01.contract.toml"),
            "[rules]\nrequired = [\"id\"]\n",
        )
        .expect("unrelated contract");
        assert!(
            load_error(&config).contains("no contract for selected model 'm00'"),
            "an unrelated explicit contract must fail"
        );

        std::fs::write(
            explicit_dir.join("m00.contract.toml"),
            "[rules]\nrequired = [\"id\"]\n",
        )
        .expect("selected contract");
        let valid = compile(&config).expect("explicit contract replaces auto-discovered one");
        assert!(
            !valid
                .diagnostics
                .iter()
                .any(|d| d.model == "m00" && d.code.as_ref() == "E010"),
            "the selected explicit contract must win over the auto-discovered ghost requirement"
        );

        std::fs::write(
            explicit_dir.join("m00.contract.toml"),
            "[rules]\nrequired = [\"amount\"]\n",
        )
        .expect("breaking contract");
        let broken = compile(&config).expect("diagnostic-bearing compile");
        assert!(
            broken.diagnostics.iter().any(|d| {
                d.model == "m00" && d.code.as_ref() == "E010" && d.message.contains("amount")
            }),
            "the selected contract must produce E010 on the owned compile result"
        );
    }

    /// A contract or `time_column` that names a column of a joined relation the
    /// star does not return is refused (#3286).
    #[test]
    fn a_column_no_star_returns_fails_the_contract_and_time_column() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let models_dir = tmp.path().join("models");
        let contracts_dir = tmp.path().join("contracts");
        std::fs::create_dir_all(&models_dir).expect("models dir");
        std::fs::create_dir_all(&contracts_dir).expect("contracts dir");
        let write = |path: std::path::PathBuf, text: &str| {
            std::fs::write(path, text).expect("write fixture");
        };
        write(
            models_dir.join("_defaults.toml"),
            "[target]\ncatalog = \"analytics\"\nschema = \"marts\"\n",
        );
        for (name, sql) in [("i", "SELECT 1 AS a"), ("j", "SELECT 2 AS b")] {
            write(
                models_dir.join(format!("{name}.toml")),
                &format!("name = \"{name}\"\n"),
            );
            write(models_dir.join(format!("{name}.sql")), sql);
        }
        write(
            models_dir.join("m.toml"),
            "name = \"m\"\n[strategy]\ntype = \"time_interval\"\n\
             time_column = \"b\"\ngranularity = \"day\"\n",
        );
        write(
            contracts_dir.join("m.contract.toml"),
            "[rules]\nrequired = [\"b\"]\nprotected = [\"b\"]\n",
        );
        let config = CompilerConfig {
            models_dir: models_dir.clone(),
            ..Default::default()
        };
        let codes = |select: &str| {
            write(
                models_dir.join("m.sql"),
                &format!(
                    "SELECT {select} FROM i JOIN j ON true \
                     WHERE i.a >= @start_date AND i.a < @end_date\n"
                ),
            );
            let result = compile(&config).expect("diagnostic-bearing compile");
            ["E010", "E013", "E020"].map(|code| {
                result
                    .diagnostics
                    .iter()
                    .any(|d| d.model == "m" && d.code.as_ref() == code)
            })
        };
        assert_eq!(codes("i.*"), [true; 3]);
        assert_eq!(codes("i.*, j.b"), [false; 3]);
    }

    #[test]
    fn project_contracts_dir_is_read_without_a_flag() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let models_dir = tmp.path().join("models");
        let project_dir = tmp.path().join("contracts");
        std::fs::create_dir_all(&models_dir).expect("models dir");
        std::fs::create_dir_all(&project_dir).expect("contracts dir");
        write_flat_models(&models_dir, 2);
        let config = CompilerConfig {
            models_dir: models_dir.clone(),
            ..Default::default()
        };
        let clean = compile(&config).expect("compile with an empty project contracts dir");
        assert!(!clean.has_errors);

        std::fs::write(
            project_dir.join("m00.contract.toml"),
            "[rules]\nrequired = [\"amount\"]\n",
        )
        .expect("breaking contract");
        // Another pipeline's model: not in this compile, so not a warning.
        std::fs::write(
            project_dir.join("elsewhere.contract.toml"),
            "[rules]\nrequired = [\"id\"]\n",
        )
        .expect("foreign contract");
        let broken = compile(&config).expect("diagnostic-bearing compile");
        assert!(
            broken
                .diagnostics
                .iter()
                .any(|d| d.model == "m00" && d.code.as_ref() == "E010"),
            "the project contract must be checked with no flag"
        );
        assert!(
            !broken.diagnostics.iter().any(|d| d.code.as_ref() == W011),
            "a project contract for a model outside this compile is skipped silently"
        );
        assert_eq!(
            broken
                .contract_files
                .get("m00")
                .map(|p| p.canonicalize().unwrap()),
            Some(
                project_dir
                    .join("m00.contract.toml")
                    .canonicalize()
                    .unwrap()
            ),
            "the compile records the file each contract came from"
        );
        assert!(
            !broken.contract_files.contains_key("elsewhere"),
            "a skipped contract is not one the compile checked"
        );
        assert!(!broken.contract_files.contains_key("m01"));
    }

    #[test]
    fn a_malformed_project_contract_blocks_only_the_compile_that_owns_it() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let models_dir = tmp.path().join("models");
        let project_dir = tmp.path().join("contracts");
        std::fs::create_dir_all(&models_dir).expect("models dir");
        std::fs::create_dir_all(&project_dir).expect("contracts dir");
        write_flat_models(&models_dir, 2);
        let config = CompilerConfig {
            models_dir: models_dir.clone(),
            ..Default::default()
        };
        // Another pipeline's model, with a file that is not TOML.
        std::fs::write(project_dir.join("elsewhere.contract.toml"), "not = [toml")
            .expect("malformed foreign contract");
        let clean = compile(&config).expect("a malformed contract outside the compile is skipped");
        assert!(!clean.has_errors);

        // The same file for a model in the compile is an error.
        std::fs::write(project_dir.join("m00.contract.toml"), "not = [toml")
            .expect("malformed owned contract");
        let Err(error) = compile(&config) else {
            panic!("a malformed contract in the compile fails it");
        };
        assert!(
            error.to_string().contains("m00.contract.toml"),
            "the error names the file: {error}"
        );
    }

    #[test]
    fn a_sidecar_contract_is_recorded_and_a_directory_file_wins() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let models_dir = tmp.path().join("models");
        std::fs::create_dir_all(&models_dir).expect("models dir");
        write_flat_models(&models_dir, 1);
        let sidecar = models_dir.join("m00.contract.toml");
        std::fs::write(&sidecar, "[rules]\nrequired = []\n").expect("sidecar contract");
        let config = CompilerConfig {
            models_dir: models_dir.clone(),
            ..Default::default()
        };
        let result = compile(&config).expect("compile");
        assert_eq!(result.contract_files.get("m00"), Some(&sidecar));

        let project_dir = tmp.path().join("contracts");
        std::fs::create_dir_all(&project_dir).expect("contracts dir");
        let in_dir = project_dir.join("m00.contract.toml");
        std::fs::write(&in_dir, "[rules]\nrequired = []\n").expect("directory contract");
        let result = compile(&config).expect("compile");
        assert_eq!(
            result
                .contract_files
                .get("m00")
                .map(|p| p.canonicalize().unwrap()),
            Some(in_dir.canonicalize().unwrap())
        );
    }

    #[test]
    fn explicit_contracts_dir_replaces_the_project_dir_and_keeps_w011() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let models_dir = tmp.path().join("models");
        let project_dir = tmp.path().join("contracts");
        let explicit_dir = tmp.path().join("explicit");
        for dir in [&models_dir, &project_dir, &explicit_dir] {
            std::fs::create_dir_all(dir).expect("dir");
        }
        write_flat_models(&models_dir, 2);
        std::fs::write(
            project_dir.join("m00.contract.toml"),
            "[rules]\nrequired = [\"amount\"]\n",
        )
        .expect("project contract");
        std::fs::write(
            explicit_dir.join("ghost.contract.toml"),
            "[rules]\nrequired = [\"id\"]\n",
        )
        .expect("explicit contract");
        let config = CompilerConfig {
            models_dir,
            contracts_dir: Some(explicit_dir),
            ..Default::default()
        };
        let result = compile(&config).expect("compile");
        assert!(
            !result.diagnostics.iter().any(|d| d.code.as_ref() == "E010"),
            "the explicit directory replaces the project one"
        );
        assert!(
            result
                .diagnostics
                .iter()
                .any(|d| d.model == "ghost" && d.code.as_ref() == W011),
            "an explicit contract for an unknown model still warns"
        );
    }

    #[test]
    fn incremental_compile_rechecks_the_required_explicit_contract() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let models_dir = tmp.path().join("models");
        let contracts_dir = tmp.path().join("contracts");
        std::fs::create_dir_all(&models_dir).expect("models dir");
        std::fs::create_dir_all(&contracts_dir).expect("contracts dir");
        write_flat_models(&models_dir, 12);
        std::fs::write(
            contracts_dir.join("m00.contract.toml"),
            "[rules]\nrequired = [\"id\"]\n",
        )
        .expect("contract");
        let config = CompilerConfig {
            models_dir: models_dir.clone(),
            contracts_dir: Some(contracts_dir.clone()),
            required_explicit_contract_model: Some("m00".to_string()),
            ..Default::default()
        };
        let first = compile(&config).expect("healthy baseline");
        assert!(!first.has_errors);

        let edited = models_dir.join("m00.sql");
        std::fs::write(&edited, "SELECT 1 AS qty\n").expect("break model");
        let incremental = compile_incremental(&config, std::slice::from_ref(&edited), &first)
            .expect("incremental compile");
        assert!(
            incremental
                .diagnostics
                .iter()
                .any(|d| d.model == "m00" && d.code.as_ref() == "E010"),
            "incremental compilation must not reuse the former passing contract result"
        );

        std::fs::remove_file(contracts_dir.join("m00.contract.toml"))
            .expect("remove required contract");
        let result = compile_incremental(&config, std::slice::from_ref(&edited), &first);
        assert!(
            matches!(result, Err(CompileError::ContractLoad(ref message)) if message.contains("no contract for selected model 'm00'")),
            "incremental compile must not treat a removed explicit contract as success"
        );
    }

    /// The companion to the non-UTF-8 test below, on an ordinary ASCII path so
    /// it runs on every platform.
    ///
    /// It exists because the Linux-only test cannot be executed on macOS or
    /// Windows, and an unrunnable test is an unverified one. This pins
    /// everything that test depends on except the invalid byte: that twelve
    /// models clear the `total < 10` guardrail, that one edited model keeps
    /// `affected.len() * 2 <= total` so the incremental path is actually
    /// taken, and that the equality assertion detects a stale typed result.
    ///
    /// There were no tests over `compile_incremental` before this.
    #[test]
    fn an_edited_model_is_re_typechecked_on_the_incremental_path() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let models_dir = tmp.path().join("models");
        std::fs::create_dir_all(&models_dir).expect("create models dir");

        const TOTAL: usize = 12;
        write_flat_models(&models_dir, TOTAL);

        let config = CompilerConfig {
            models_dir: models_dir.clone(),
            ..Default::default()
        };

        let first = compile(&config).expect("first compile");
        assert_eq!(
            first.type_check.typed_models.len(),
            TOTAL,
            "twelve models, so `total < 10` cannot send this to a full compile"
        );

        let edited = models_dir.join("m00.sql");
        std::fs::write(&edited, "SELECT 1 AS id, 2 AS qty\n").expect("rewrite m00");

        let incremental = compile_incremental(&config, std::slice::from_ref(&edited), &first)
            .expect("incremental");
        let scratch = compile(&config).expect("from-scratch compile");

        assert_eq!(
            incremental.type_check.typed_models["m00"], scratch.type_check.typed_models["m00"],
            "incremental output must equal from-scratch output"
        );
        assert_eq!(incremental.type_check.typed_models["m00"].len(), 2);

        // The untouched models still carry their typed result, which is the
        // reuse the incremental path exists for. If this were a full compile
        // in disguise it would still hold — the point is that it must not
        // REGRESS while the edited model is refreshed.
        assert_eq!(incremental.type_check.typed_models["m11"].len(), 1);
    }

    #[test]
    fn known_missing_diagnostic_tracks_upstream_edits_incrementally() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let models_dir = tmp.path().join("models");
        std::fs::create_dir_all(&models_dir).expect("create models dir");

        // Twelve models keep this on the real incremental path. Changing m00
        // affects m00 + m01, which remains below the half-project fallback.
        write_flat_models(&models_dir, 12);
        std::fs::write(models_dir.join("m00.sql"), "SELECT 1 AS amount\n").expect("write upstream");
        std::fs::write(models_dir.join("m01.sql"), "SELECT amount FROM m00\n")
            .expect("write consumer");
        std::fs::write(models_dir.join("m02.sql"), "SELECT missing FROM m03\n")
            .expect("write independent broken consumer");

        let config = CompilerConfig {
            models_dir: models_dir.clone(),
            ..Default::default()
        };
        let first = compile(&config).expect("first compile");
        assert_eq!(
            first
                .diagnostics
                .iter()
                .filter(|diagnostic| diagnostic.code.as_ref() == "E039")
                .map(|diagnostic| diagnostic.model.as_str())
                .collect::<Vec<_>>(),
            vec!["m02"]
        );

        let upstream = models_dir.join("m00.sql");
        std::fs::write(&upstream, "SELECT 1 AS order_amount\n").expect("rename upstream output");
        let broken = compile_incremental(&config, std::slice::from_ref(&upstream), &first)
            .expect("incremental after upstream rename");
        let mut broken_models = broken
            .diagnostics
            .iter()
            .filter(|diagnostic| diagnostic.code.as_ref() == "E039")
            .map(|diagnostic| diagnostic.model.as_str())
            .collect::<Vec<_>>();
        broken_models.sort_unstable();
        assert_eq!(
            broken_models,
            vec!["m01", "m02"],
            "new dependent diagnostic and unaffected retained diagnostic"
        );

        let consumer = models_dir.join("m01.sql");
        std::fs::write(&consumer, "SELECT order_amount FROM m00\n")
            .expect("repair downstream output");
        let repaired = compile_incremental(&config, std::slice::from_ref(&consumer), &broken)
            .expect("incremental after downstream repair");
        assert_eq!(
            repaired
                .diagnostics
                .iter()
                .filter(|diagnostic| diagnostic.code.as_ref() == "E039")
                .map(|diagnostic| diagnostic.model.as_str())
                .collect::<Vec<_>>(),
            vec!["m02"],
            "repair removes the affected error while preserving unrelated diagnostics"
        );

        let full = compile(&config).expect("full compile of final state");
        assert_eq!(
            repaired
                .diagnostics
                .iter()
                .filter(|diagnostic| diagnostic.code.as_ref() == "E039")
                .map(|diagnostic| (&diagnostic.model, diagnostic.message.as_ref()))
                .collect::<Vec<_>>(),
            full.diagnostics
                .iter()
                .filter(|diagnostic| diagnostic.code.as_ref() == "E039")
                .map(|diagnostic| (&diagnostic.model, diagnostic.message.as_ref()))
                .collect::<Vec<_>>(),
            "incremental and full compile must agree on the final diagnostic set"
        );
    }

    /// 🔴 #1730. A model under a directory whose name is not valid UTF-8 must
    /// still be marked affected when the watcher reports it changed.
    ///
    /// Asserted as the invariant `AGENT_REVIEW.md` calls priority 3 —
    /// incremental output must equal from-scratch output for the same final
    /// state — rather than by reaching into the affected set, so the test pins
    /// the property and not the implementation.
    ///
    /// Before the fix, `Model::file_path` was a `String` built with
    /// `display()`. The seed rebuilt a `PathBuf` from it and compared against
    /// the watcher's real path; the lossy round-trip replaced the invalid byte
    /// with U+FFFD, so the two could never be equal, the model was never
    /// affected, and its stale typed columns survived the edit.
    ///
    /// **Twelve models, not one, and that is load-bearing.** `compile_incremental`
    /// has a guardrail — `if total < 10 || affected.len() * 2 > total { return
    /// compile(config) }` — so a small project falls through to a FULL compile
    /// and would produce the correct answer whether or not the seed matched.
    /// A one-model version of this test passes with the bug still in place.
    /// Twelve independent models with one edited keeps `1 * 2 <= 12`, which is
    /// the only shape that actually reaches the incremental path.
    ///
    /// Compiled on every unix so it cannot rot unnoticed, but only Linux can
    /// create the directory: a component that is not valid UTF-8 is
    /// representable there, while macOS APFS and Windows NTFS reject it at
    /// creation. The defect is unreachable on those targets for the same
    /// reason the test is. The skip is fail-closed on Linux — if creation
    /// fails THERE the test panics rather than passing quietly.
    #[cfg(unix)]
    #[test]
    fn a_changed_model_under_a_non_utf8_dir_is_re_typechecked() {
        use std::ffi::OsString;
        use std::os::unix::ffi::OsStringExt;

        let tmp = tempfile::tempdir().expect("tempdir");

        // 0xFF is not valid UTF-8 in any position, so `display()` renders this
        // component as U+FFFD and the round-trip cannot recover it.
        let models_dir = tmp.path().join(OsString::from_vec(b"models_\xff".to_vec()));
        if let Err(e) = std::fs::create_dir_all(&models_dir) {
            if cfg!(target_os = "linux") {
                panic!(
                    "linux must be able to create a non-UTF-8 directory; \
                     without it this test asserts nothing: {e}"
                );
            }
            return;
        }

        // Twelve independent models — see the guardrail note above. Independent
        // so that nothing but the path comparison can mark `m00` affected: no
        // upstream shift, no transitive dependent.
        const TOTAL: usize = 12;
        write_flat_models(&models_dir, TOTAL);

        let config = CompilerConfig {
            models_dir: models_dir.clone(),
            ..Default::default()
        };

        let first = compile(&config).expect("first compile");
        assert_eq!(
            first.type_check.typed_models.len(),
            TOTAL,
            "precondition: every model typed, so the guardrail's `total` is 12"
        );
        assert_eq!(
            first.type_check.typed_models["m00"].len(),
            1,
            "precondition: m00 starts with one column"
        );

        // Edit one, then hand the incremental path the watcher's REAL path —
        // the same bytes on disk, not a rendering of them.
        let edited = models_dir.join("m00.sql");
        std::fs::write(&edited, "SELECT 1 AS id, 2 AS qty\n").expect("rewrite m00");

        let incremental = compile_incremental(&config, std::slice::from_ref(&edited), &first)
            .expect("incremental");
        let scratch = compile(&config).expect("from-scratch compile");

        assert_eq!(
            incremental.type_check.typed_models["m00"], scratch.type_check.typed_models["m00"],
            "incremental output must equal from-scratch output for the same \
             final state; a stale typed result here means the edit was never \
             seen (#1730)"
        );
        assert_eq!(
            incremental.type_check.typed_models["m00"].len(),
            2,
            "and the new column is really there, so the assertion above cannot \
             pass by both sides being stale"
        );
    }

    /// Contract diagnostics are serialized into `rocky compile --output json`
    /// and the dagster fixture corpus is byte-diffed in CI, so two runs of the
    /// same project must order them the same way. `HashMap` iteration does not
    /// promise that; the model names are sorted for exactly this reason.
    #[test]
    fn contract_diagnostics_are_ordered_by_model_name() {
        let contract = |type_name: &str| CompilerContract {
            columns: vec![crate::contracts::ContractColumn {
                name: "id".to_string(),
                type_name: Some(type_name.to_string()),
                nullable: None,
                description: None,
            }],
            rules: crate::contracts::ContractRules::default(),
        };
        let unknown_id = vec![TypedColumn {
            name: "id".to_string(),
            data_type: RockyType::Unknown,
            nullable: true,
        }];

        // Sixteen models, inserted in reverse name order. `HashMap` iteration
        // is randomized per process, so a single pair could come out sorted by
        // luck — with sixteen keys the chance that dropping the sort still
        // yields this exact order is 1 in 16!, about 1 in 2e13.
        let names: Vec<String> = (0..16).map(|i| format!("m{:02}", 15 - i)).collect();
        let mut typed_models: IndexMap<String, Vec<TypedColumn>> = IndexMap::new();
        let mut contract_map: HashMap<String, CompilerContract> = HashMap::new();
        for name in &names {
            typed_models.insert(name.clone(), unknown_id.clone());
            contract_map.insert(name.clone(), contract("Int64"));
        }

        let mut expected = names.clone();
        expected.sort();
        let project = crate::project::Project::from_models(Vec::new()).unwrap();
        let graph = crate::semantic::build_semantic_graph(&project, &HashMap::new()).unwrap();
        let targets = crate::operand_check::TargetDialects::default();
        let shadowed = HashMap::new();
        let scope = ContractScope {
            graph: &graph,
            shadowed: &shadowed,
            targets: &targets,
            models: &[],
            strict: false,
        };
        let models: Vec<String> = validate_all_contracts(&contract_map, &typed_models, scope)
            .iter()
            .map(|d| d.model.clone())
            .collect();
        assert_eq!(models, expected, "{models:?}");
    }

    /// The wire, not the writer: `resolve::resolve_dependencies` produced
    /// D011/D012 warnings that were parked on `Project::resolve_diagnostics`
    /// and never read by anything. A warning nobody merges is a warning nobody
    /// sees, so #1354's "this read matches a model's name but not the table it
    /// writes" would have been silent. This test fails if the merge is
    /// removed.
    #[test]
    fn dependency_resolution_warnings_reach_the_diagnostic_set() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("customers.toml"),
            "name = \"customers\"\n[target]\ncatalog = \"warehouse\"\nschema = \"prod\"\ntable = \"customers_v2\"\n",
        )
        .unwrap();
        std::fs::write(dir.path().join("customers.sql"), "SELECT 1 AS id").unwrap();
        std::fs::write(
            dir.path().join("rollup.toml"),
            "name = \"rollup\"\n[target]\ncatalog = \"warehouse\"\nschema = \"silver\"\ntable = \"rollup\"\n",
        )
        .unwrap();
        std::fs::write(dir.path().join("rollup.sql"), "SELECT id FROM customers").unwrap();

        let config = CompilerConfig {
            models_dir: dir.path().to_path_buf(),
            ..Default::default()
        };
        let result = compile(&config).unwrap();

        let d012: Vec<&Diagnostic> = result
            .diagnostics
            .iter()
            .filter(|d| &*d.code == "D012")
            .collect();
        assert_eq!(d012.len(), 1, "{:?}", result.diagnostics);
        assert_eq!(d012[0].model, "rollup");
        assert!(!result.has_errors, "D012 is a warning, not an error");

        // A name match is not a binding (#1354): the read derives no edge,
        // and D012 says so.
        let rollup = result
            .project
            .dag_nodes
            .iter()
            .find(|n| n.name == "rollup")
            .unwrap();
        assert!(rollup.depends_on.is_empty(), "{:?}", rollup.depends_on);

        // The INCREMENTAL path merges diagnostics at its own site. The LSP
        // recompiles through it on every debounced file change, so a wire test
        // that only drives `compile()` leaves that merge unproven — and D012
        // would vanish from the editor while `rocky compile` still showed it.
        //
        // The eight filler models are load-bearing: `compile_incremental`
        // returns `compile(config)` outright when the project has fewer than
        // ten models, or when the affected set exceeds half of them (the
        // guardrail above `typecheck_project_incremental`). With two models
        // this assertion silently re-ran the FULL path and proved nothing
        // about the second merge site.
        for i in 0..8 {
            std::fs::write(
                dir.path().join(format!("filler{i}.toml")),
                format!(
                    "name = \"filler{i}\"\n[target]\ncatalog = \"warehouse\"\n\
                     schema = \"silver\"\ntable = \"filler{i}\"\n"
                ),
            )
            .unwrap();
            std::fs::write(dir.path().join(format!("filler{i}.sql")), "SELECT 1 AS id").unwrap();
        }
        let result = compile(&config).unwrap();
        // Edit the file the incremental call is told changed, so the fixture
        // is the shape the LSP actually hands it.
        std::fs::write(dir.path().join("filler0.sql"), "SELECT 2 AS id").unwrap();
        let incremental =
            compile_incremental(&config, &[dir.path().join("filler0.sql")], &result).unwrap();
        assert_eq!(
            incremental
                .diagnostics
                .iter()
                .filter(|d| &*d.code == "D012")
                .count(),
            1,
            "{:?}",
            incremental.diagnostics
        );
    }

    #[test]
    fn outer_join_rejects_non_null_contract() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("joined.toml"),
            "name = \"joined\"\n[target]\ncatalog = \"warehouse\"\nschema = \"silver\"\ntable = \"joined\"\n",
        )
        .unwrap();
        std::fs::write(
            dir.path().join("joined.contract.toml"),
            "[[columns]]\nname = \"customer_name\"\ntype = \"String\"\nnullable = false\n",
        )
        .unwrap();
        let column = |name: &str, data_type| TypedColumn {
            name: name.to_string(),
            data_type,
            nullable: false,
        };
        let config = CompilerConfig {
            models_dir: dir.path().to_path_buf(),
            source_schemas: HashMap::from([
                (
                    "raw.orders".to_string(),
                    vec![
                        column("id", RockyType::Int64),
                        column("customer_id", RockyType::Int64),
                    ],
                ),
                (
                    "raw.customers".to_string(),
                    vec![
                        column("id", RockyType::Int64),
                        column("name", RockyType::String),
                    ],
                ),
            ]),
            ..Default::default()
        };
        for (expression, join, nullable) in [
            ("c.name", "LEFT JOIN", true),
            ("c.name", "INNER JOIN", false),
            ("CAST(c.name AS STRING)", "LEFT JOIN", true),
            ("CAST(c.name AS STRING)", "INNER JOIN", false),
            ("c.name::STRING", "LEFT JOIN", true),
            ("c.name::STRING", "INNER JOIN", false),
            ("CAST(CAST(c.name AS STRING) AS STRING)", "LEFT JOIN", true),
            (
                "CAST(CAST(c.name AS STRING) AS STRING)",
                "INNER JOIN",
                false,
            ),
        ] {
            std::fs::write(
                dir.path().join("joined.sql"),
                format!(
                    "SELECT o.id, {expression} AS customer_name FROM raw.orders o \
                     {join} raw.customers c ON o.customer_id = c.id"
                ),
            )
            .unwrap();
            let result = compile(&config).unwrap();
            let diagnostics: Vec<_> = result
                .diagnostics
                .iter()
                .filter(|d| d.is_error())
                .map(|d| (&*d.code, d.model.as_str()))
                .collect();
            assert_eq!(
                diagnostics,
                if nullable {
                    vec![("E012", "joined")]
                } else {
                    vec![]
                },
                "{expression}: {join}"
            );
            assert_eq!(result.has_errors, nullable, "{expression}: {join}");
            let columns = &result.type_check.typed_models["joined"];
            assert_eq!(columns[0].data_type, RockyType::Int64);
            assert!(!columns[0].nullable, "preserved order id: {join}");
            assert_eq!(
                columns[1].data_type,
                RockyType::String,
                "{expression}: {join}"
            );
            assert_eq!(columns[1].nullable, nullable, "{expression}: {join}");
        }
    }

    /// #2333: `CAST(amount AS FLOAT)` is 64-bit on Snowflake, so a `Float64`
    /// contract passes there. On DuckDB `FLOAT` is 32-bit and the contract is
    /// refused (E011). With no known warehouse the width is not known: the
    /// type is not checked (I003), and strict contracts refuse it (E059)
    /// with a reason that says the warehouse is not known.
    #[test]
    fn a_cast_over_a_typed_column_is_checked_against_the_models_warehouse() {
        use crate::operand_check::{OperandDialect, OperandTarget, TargetDialects};
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("m.toml"),
            "name = \"m\"\n[target]\ncatalog = \"warehouse\"\nschema = \"silver\"\ntable = \"m\"\n",
        )
        .unwrap();
        std::fs::write(
            dir.path().join("m.sql"),
            "SELECT CAST(amount AS FLOAT) AS f, CAST(id AS INTEGER) AS i FROM raw.orders",
        )
        .unwrap();
        std::fs::write(
            dir.path().join("m.contract.toml"),
            "[[columns]]\nname = \"f\"\ntype = \"Float64\"\n\n\
             [[columns]]\nname = \"i\"\ntype = \"Decimal(38,0)\"\n",
        )
        .unwrap();
        let config = |target: OperandTarget, strict_contracts| CompilerConfig {
            models_dir: dir.path().to_path_buf(),
            source_schemas: HashMap::from([(
                "raw.orders".to_string(),
                vec![
                    TypedColumn {
                        name: "amount".to_string(),
                        data_type: RockyType::Float64,
                        nullable: false,
                    },
                    TypedColumn {
                        name: "id".to_string(),
                        data_type: RockyType::Int64,
                        nullable: false,
                    },
                ],
            )]),
            target_dialects: TargetDialects::uniform(target),
            strict_contracts,
            ..Default::default()
        };
        let codes = |result: &CompileResult| -> Vec<(String, String)> {
            let mut codes: Vec<(String, String)> = result
                .contract_diagnostics
                .iter()
                .map(|d| (d.code.to_string(), d.message.to_string()))
                .collect();
            codes.sort();
            codes
        };

        let snowflake = compile(&config(Some(OperandDialect::Snowflake).into(), true)).unwrap();
        let columns = &snowflake.type_check.typed_models["m"];
        assert_eq!(
            (columns[0].data_type.clone(), columns[0].nullable),
            (RockyType::Float64, false)
        );
        assert_eq!(
            (columns[1].data_type.clone(), columns[1].nullable),
            (
                RockyType::Decimal {
                    precision: 38,
                    scale: 0
                },
                false
            )
        );
        assert!(codes(&snowflake).is_empty(), "{:?}", codes(&snowflake));

        let duckdb = compile(&config(Some(OperandDialect::DuckDb).into(), false)).unwrap();
        let columns = &duckdb.type_check.typed_models["m"];
        assert_eq!(columns[0].data_type, RockyType::Float32);
        assert_eq!(columns[1].data_type, RockyType::Int32);
        let e011: Vec<String> = codes(&duckdb)
            .into_iter()
            .filter(|(code, _)| code == "E011")
            .map(|(_, message)| message)
            .collect();
        assert_eq!(e011.len(), 2, "{e011:?}");

        let unknown = compile(&config(OperandTarget::Unconfigured, false)).unwrap();
        let columns = &unknown.type_check.typed_models["m"];
        assert_eq!(columns[0].data_type, RockyType::Unknown);
        assert_eq!(columns[1].data_type, RockyType::Unknown);
        let found: Vec<String> = codes(&unknown).into_iter().map(|(code, _)| code).collect();
        assert_eq!(found, vec!["I003", "I003"]);

        let strict = compile(&config(OperandTarget::Unconfigured, true)).unwrap();
        let e059: Vec<(String, String)> = codes(&strict);
        assert_eq!(e059.len(), 2, "{e059:?}");
        for (code, message) in &e059 {
            assert_eq!(code, "E059");
            assert!(
                message.contains("the model's warehouse is not known"),
                "{message}"
            );
        }
    }

    /// A cast over `SUM` is NOT NULL under a plain `GROUP BY` and nullable
    /// without one (#2295, #2658).
    #[test]
    fn cast_over_a_sum_is_not_null_only_under_a_plain_group_by() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("totals.toml"),
            "name = \"totals\"\n[target]\ncatalog = \"warehouse\"\nschema = \"silver\"\ntable = \"totals\"\n",
        )
        .unwrap();
        std::fs::write(
            dir.path().join("totals.contract.toml"),
            "[[columns]]\nname = \"total\"\ntype = \"Int64\"\nnullable = false\n",
        )
        .unwrap();
        let config = CompilerConfig {
            models_dir: dir.path().to_path_buf(),
            source_schemas: HashMap::from([(
                "raw.orders".to_string(),
                vec![TypedColumn {
                    name: "id".to_string(),
                    data_type: RockyType::Int64,
                    nullable: false,
                }],
            )]),
            // `BIGINT` is typed only for a known warehouse (#2333).
            target_dialects: crate::operand_check::TargetDialects::uniform(
                Some(crate::operand_check::OperandDialect::DuckDb).into(),
            ),
            ..Default::default()
        };
        // Before #2295 lineage labelled `CAST(SUM(...))` a plain cast of
        // `o.id`, which also made a global `CAST(SUM(x) AS BIGINT)` over an
        // empty table NOT NULL: unsound. A cast takes its operand's
        // nullability. With a plain `GROUP BY` every group has a row, so
        // `SUM` over the NOT NULL `o.id` is NOT NULL (#2658); the `LEFT JOIN`
        // null-extends `r`, not `o`. Without `GROUP BY` an empty input gives
        // one row whose `SUM` is NULL, and the contract is refused.
        for (from, group_by, refused) in [
            ("raw.orders o", "GROUP BY o.id", false),
            (
                "raw.orders o LEFT JOIN raw.orders r ON o.id = r.id",
                "GROUP BY o.id",
                false,
            ),
            ("raw.orders o", "", true),
        ] {
            let id = if group_by.is_empty() {
                "MIN(o.id) AS id"
            } else {
                "o.id"
            };
            std::fs::write(
                dir.path().join("totals.sql"),
                format!("SELECT {id}, CAST(SUM(o.id) AS BIGINT) AS total FROM {from} {group_by}"),
            )
            .unwrap();
            let result = compile(&config).unwrap();
            let errors: Vec<_> = result
                .diagnostics
                .iter()
                .filter(|d| d.is_error())
                .map(|d| (&*d.code, d.model.as_str()))
                .collect();
            let expected = if refused {
                vec![("E012", "totals")]
            } else {
                Vec::new()
            };
            assert_eq!(errors, expected, "{from} {group_by}");
            let total = &result.type_check.typed_models["totals"][1];
            assert_eq!(total.data_type, RockyType::Int64);
            assert_eq!(total.nullable, refused, "{from} {group_by}");
        }
    }

    /// #2398 end to end: on DuckDB `SUM` over `DECIMAL(10,2)` keeps scale 2,
    /// so a contract with another scale is a real `E011`, and one with scale 2
    /// is still unchecked (`I003`) because the precision is not claimed. A bare
    /// `CAST(x AS DECIMAL)` is a decimal with no digits claimed: a bare
    /// `Decimal` contract passes, any `Decimal(p,s)` one is unchecked, and a
    /// non-decimal one is `E011`.
    #[test]
    fn a_decimal_contract_checks_the_scale_a_sum_keeps() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("totals.toml"),
            "name = \"totals\"\n[target]\ncatalog = \"warehouse\"\nschema = \"silver\"\ntable = \"totals\"\n",
        )
        .unwrap();
        let config = CompilerConfig {
            models_dir: dir.path().to_path_buf(),
            source_schemas: HashMap::from([(
                "raw.orders".to_string(),
                vec![
                    TypedColumn {
                        name: "id".to_string(),
                        data_type: RockyType::Int64,
                        nullable: false,
                    },
                    TypedColumn {
                        name: "amount".to_string(),
                        data_type: RockyType::Decimal {
                            precision: 10,
                            scale: 2,
                        },
                        nullable: false,
                    },
                ],
            )]),
            target_dialects: crate::operand_check::TargetDialects::uniform(
                Some(crate::operand_check::OperandDialect::DuckDb).into(),
            ),
            ..Default::default()
        };
        let cases = [
            ("SUM(o.amount)", "Decimal(10,4)", Some("E011")),
            ("SUM(o.amount)", "Decimal(18)", Some("E011")),
            ("SUM(o.amount)", "Decimal(38,2)", Some("I003")),
            ("SUM(o.amount)", "Decimal(20,2)", Some("I003")),
            ("SUM(o.amount)", "Decimal", None),
            ("SUM(o.amount)", "String", Some("E011")),
            ("CAST(o.amount AS DECIMAL)", "Decimal", None),
            ("CAST(o.amount AS DECIMAL)", "Decimal(18,3)", Some("I003")),
            ("CAST(o.amount AS DECIMAL)", "Decimal(10,0)", Some("I003")),
            ("CAST(o.amount AS DECIMAL)", "String", Some("E011")),
        ];
        for (expr, contract_type, want) in cases {
            std::fs::write(
                dir.path().join("totals.sql"),
                format!("SELECT o.id, {expr} AS total FROM raw.orders o GROUP BY o.id"),
            )
            .unwrap();
            std::fs::write(
                dir.path().join("totals.contract.toml"),
                format!("[[columns]]\nname = \"total\"\ntype = \"{contract_type}\"\n"),
            )
            .unwrap();
            let result = compile(&config).unwrap();
            let codes: Vec<&str> = result
                .diagnostics
                .iter()
                .filter(|d| matches!(&*d.code, "E011" | "I003" | "E059"))
                .map(|d| &*d.code)
                .collect();
            assert_eq!(
                codes,
                want.into_iter().collect::<Vec<_>>(),
                "{expr} vs {contract_type}: {:?}",
                result.diagnostics
            );
        }
    }

    /// #2398: BigQuery's `SUM` over a `NUMERIC(10,2)` column is a plain
    /// `NUMERIC` (scale 9), and with no known warehouse the model may run on
    /// BigQuery. Either way the scale is not claimed, so a contract with
    /// another scale, such as BigQuery's real `Decimal(38,9)`, is `I003`, never
    /// a false `E011`. A non-decimal contract is still `E011`.
    #[test]
    fn a_sum_claims_no_scale_where_bigquery_may_run_it() {
        use crate::operand_check::{OperandDialect, OperandTarget, TargetDialects};

        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("totals.toml"),
            "name = \"totals\"\n[target]\ncatalog = \"warehouse\"\nschema = \"silver\"\ntable = \"totals\"\n",
        )
        .unwrap();
        std::fs::write(
            dir.path().join("totals.sql"),
            "SELECT o.id, SUM(o.amount) AS total FROM raw.orders o GROUP BY o.id",
        )
        .unwrap();
        let source_schemas = HashMap::from([(
            "raw.orders".to_string(),
            vec![
                TypedColumn {
                    name: "id".to_string(),
                    data_type: RockyType::Int64,
                    nullable: false,
                },
                TypedColumn {
                    name: "amount".to_string(),
                    data_type: RockyType::Decimal {
                        precision: 10,
                        scale: 2,
                    },
                    nullable: false,
                },
            ],
        )]);
        let targets = [
            ("unconfigured", OperandTarget::Unconfigured, None),
            ("bigquery", Some(OperandDialect::BigQuery).into(), None),
            (
                "duckdb and bigquery",
                OperandTarget::Targets {
                    dialects: vec![OperandDialect::DuckDb, OperandDialect::BigQuery],
                    unruled: Vec::new(),
                },
                None,
            ),
            ("snowflake", Some(OperandDialect::Snowflake).into(), Some(2)),
        ];
        for (label, target, want_scale) in targets {
            let config = CompilerConfig {
                models_dir: dir.path().to_path_buf(),
                source_schemas: source_schemas.clone(),
                target_dialects: TargetDialects::uniform(target),
                ..Default::default()
            };
            let mismatch = if want_scale.is_some() { "E011" } else { "I003" };
            for (contract_type, want) in [
                ("Decimal(38,9)", Some(mismatch)),
                ("Decimal(38,2)", Some("I003")),
                ("Decimal", None),
                ("String", Some("E011")),
            ] {
                std::fs::write(
                    dir.path().join("totals.contract.toml"),
                    format!("[[columns]]\nname = \"total\"\ntype = \"{contract_type}\"\n"),
                )
                .unwrap();
                let result = compile(&config).unwrap();
                let total = &result.type_check.typed_models["totals"][1];
                assert_eq!(
                    total.data_type,
                    RockyType::DecimalUnsized { scale: want_scale },
                    "{label}"
                );
                let codes: Vec<&str> = result
                    .diagnostics
                    .iter()
                    .filter(|d| matches!(&*d.code, "E011" | "I003" | "E059"))
                    .map(|d| &*d.code)
                    .collect();
                assert_eq!(
                    codes,
                    want.into_iter().collect::<Vec<_>>(),
                    "{label}: {contract_type}"
                );
            }
        }
    }

    #[test]
    fn test_default_type_mapper() {
        assert_eq!(default_type_mapper("STRING"), RockyType::String);
        assert_eq!(default_type_mapper("BIGINT"), RockyType::Int64);
        assert_eq!(default_type_mapper("BOOLEAN"), RockyType::Boolean);
        assert_eq!(
            default_type_mapper("DECIMAL(10,2)"),
            RockyType::Decimal {
                precision: 10,
                scale: 2
            }
        );
        assert_eq!(default_type_mapper("unknown_type"), RockyType::Unknown);
        // Snowflake's full types, as `DESCRIBE` and the bulk describe report
        // them (#2344): a length or precision keeps the type.
        assert_eq!(default_type_mapper("VARCHAR(16777216)"), RockyType::String);
        assert_eq!(default_type_mapper("BINARY(8388608)"), RockyType::Binary);
        assert_eq!(
            default_type_mapper("TIMESTAMP_NTZ(9)"),
            RockyType::TimestampNtz
        );
        assert_eq!(default_type_mapper("VARCHAR(x)"), RockyType::Unknown);
        // ClickHouse `DateTime64(p)`, as the ClickHouse adapter reports it.
        assert_eq!(default_type_mapper("DateTime64(6)"), RockyType::Timestamp);
        assert_eq!(default_type_mapper("DateTime64(x)"), RockyType::Unknown);
    }

    /// The decimal family has a grammar here too (#1646). Until this change
    /// every string that merely started with `DECIMAL` or `NUMERIC` and did
    /// not parse as `NAME(p,s)` became `DECIMAL(38,0)` — a type no warehouse
    /// had reported, fed into inference and into the contract gate as if it
    /// were true.
    #[test]
    fn test_default_type_mapper_decimal_family_grammar() {
        // A bare name carries no digits, and the warehouses disagree about
        // which digits it stands for, so it is not read.
        for bare in ["DECIMAL", "NUMERIC", "decimal", "  numeric  "] {
            assert_eq!(
                default_type_mapper(bare),
                RockyType::Unknown,
                "bare {bare} names no digits and no one warehouse"
            );
        }
        // A string that starts with a family name but does not parse.
        for malformed in [
            "DECIMAL(a,b)",
            "DECIMAL(10,2,3)",
            // A scale above the precision.
            "DECIMAL(10,11)",
            "NUMERIC(2, 3)",
            "NUMERIC()",
            "NUMERICWANG",
            "DECIMALX",
            "NUMERIC(300,0)",
        ] {
            assert_eq!(
                default_type_mapper(malformed),
                RockyType::Unknown,
                "{malformed} must not become a made-up decimal"
            );
        }
        // `NAME(p)` is precision p, scale 0 — the reading
        // `contracts::decimal_type_matches` gives `Decimal(p)` and the load
        // gate settled on in #1614.
        assert_eq!(
            default_type_mapper("DECIMAL(10)"),
            RockyType::Decimal {
                precision: 10,
                scale: 0
            }
        );
    }

    /// Honest-failure control for #1646: the exact strings the DuckDB,
    /// Databricks and Snowflake adapters emit from a live `DESCRIBE` today,
    /// through the compiler's mapper. The new `Unknown` must not fire on a
    /// healthy run. `NUMBER(38,0)` is Snowflake's canonical spelling and this
    /// mapper does not know the name — that gap predates #1646 and is
    /// asserted here so it cannot change unnoticed.
    #[test]
    fn test_default_type_mapper_healthy_describe_decimals_stay_concrete() {
        for (describe_output, precision, scale) in [
            ("DECIMAL(10,2)", 10, 2),
            ("decimal(10,2)", 10, 2),
            ("NUMERIC(38,9)", 38, 9),
            ("DECIMAL (10,2)", 10, 2),
        ] {
            assert_eq!(
                default_type_mapper(describe_output),
                RockyType::Decimal { precision, scale },
                "{describe_output} is a live DESCRIBE string and must stay concrete"
            );
        }
        assert_eq!(default_type_mapper("NUMBER(38,0)"), RockyType::Unknown);
        assert_eq!(default_type_mapper("BIGNUMERIC(76,38)"), RockyType::Unknown);
    }

    /// Drift guard between the two normalisers. `warehouse_type_to_rocky`
    /// (the load gate) and `default_type_mapper` (the compiler) must read
    /// every string in the decimal family the same way, or one gate accepts
    /// what the other refuses. The exception is the set of names only the
    /// load gate knows — `NUMBER`, `BIGNUMERIC` and BigQuery's scalars —
    /// which is listed here so adding one to this mapper is a deliberate act
    /// (#1646).
    #[test]
    fn test_two_normalisers_agree_on_the_decimal_family() {
        use rocky_core::contracts::warehouse_type_to_rocky;

        for shared in [
            "DECIMAL",
            "NUMERIC",
            "decimal",
            "DECIMAL(10,2)",
            "decimal(10,2)",
            "DECIMAL (10,2)",
            "NUMERIC(38,9)",
            "DECIMAL(10)",
            "DECIMAL(a,b)",
            "DECIMAL(10,2,3)",
            "DECIMAL(10,11)",
            "NUMERIC()",
            "NUMERICWANG",
            "DECIMALX",
            "NUMERIC(300,0)",
            "not_a_type",
        ] {
            assert_eq!(
                default_type_mapper(shared),
                warehouse_type_to_rocky(shared),
                "the compile gate and the load gate must read {shared} the same way"
            );
        }

        // Names only the load gate knows. Each is `Unknown` here, so the
        // compile gate reports `I003` rather than checking it.
        for load_only in ["NUMBER", "NUMBER(38,0)", "BIGNUMERIC(76,38)"] {
            assert_eq!(
                default_type_mapper(load_only),
                RockyType::Unknown,
                "{load_only} is not in this mapper's name set"
            );
            assert_ne!(
                warehouse_type_to_rocky(load_only),
                RockyType::Unknown,
                "{load_only} is in the load gate's name set"
            );
        }
    }

    /// #1291: every model in a colliding group gets its own **E036 error**
    /// diagnostic naming the whole group.
    ///
    /// One diagnostic per participant, not one per group, so each colliding
    /// model lights up in an editor — and so `run.rs`'s per-model compile-
    /// failure accounting (which keys on `Diagnostic::model`) excludes all of
    /// them rather than only the first. Severity is load-bearing: a warning
    /// would not exclude anything from execution.
    #[test]
    fn a_target_collision_becomes_one_e036_error_per_model() {
        let project = crate::project::Project {
            models: vec![],
            dag_nodes: vec![],
            execution_order: vec![],
            layers: vec![],
            lineage_cache: std::collections::HashMap::new(),
            resolve_diagnostics: vec![],
            target_collisions: vec![crate::project::TargetCollision {
                target: "c.s.shared".to_string(),
                models: vec!["a".to_string(), "b".to_string()],
            }],
            unified_dag: None,
            target_dialects: TargetDialects::default(),
        };

        let diags = target_collision_diagnostics(&project);

        assert_eq!(diags.len(), 2, "one diagnostic per participating model");
        for d in &diags {
            assert_eq!(&*d.code, "E036");
            assert!(
                d.is_error(),
                "severity must be Error — a warning excludes nothing from execution"
            );
            assert!(d.message.contains("c.s.shared"), "names the shared target");
            assert!(
                d.message.contains('a') && d.message.contains('b'),
                "names every colliding model"
            );
        }
        assert_eq!(diags[0].model, "a");
        assert_eq!(diags[1].model, "b");
    }

    /// A project with no collisions emits nothing — guards against the check
    /// firing on every compile.
    #[test]
    fn no_collision_emits_no_diagnostic() {
        let project = crate::project::Project {
            models: vec![],
            dag_nodes: vec![],
            execution_order: vec![],
            layers: vec![],
            lineage_cache: std::collections::HashMap::new(),
            resolve_diagnostics: vec![],
            target_collisions: vec![],
            unified_dag: None,
            target_dialects: TargetDialects::default(),
        };
        assert!(target_collision_diagnostics(&project).is_empty());
    }

    // ---- `_defaults.toml` edits on the incremental path ----
    //
    // A directory's `_defaults.toml` is merged into the config of every model
    // in that directory, so an edit of it must mark those models affected.
    // Each test asserts the invariant `AGENT_REVIEW.md` names (incremental
    // output == from-scratch output for the same final state) over the whole
    // diagnostic set and every typed model, not over one code.
    //
    // Every layout keeps the governed models a minority of the project: twelve
    // flat models at the root, plus a small subdirectory. `compile_incremental`
    // compiles in full below ten models or when over half the project is
    // affected, and a full compile would pass these tests with or without the
    // invalidation.

    /// Every diagnostic, rendered whole and sorted, so two compiles compare as
    /// sets.
    fn diagnostic_set(result: &CompileResult) -> Vec<String> {
        let mut rendered: Vec<String> = result
            .diagnostics
            .iter()
            .map(|diagnostic| format!("{diagnostic:?}"))
            .collect();
        rendered.sort();
        rendered
    }

    /// The codes one model carries, sorted.
    fn codes_for(result: &CompileResult, model: &str) -> Vec<String> {
        let mut codes: Vec<String> = result
            .diagnostics
            .iter()
            .filter(|diagnostic| diagnostic.model == model)
            .map(|diagnostic| diagnostic.code.to_string())
            .collect();
        codes.sort();
        codes
    }

    /// Incremental output equals from-scratch output: the same diagnostics
    /// and the same typed columns for every model.
    /// #2613: the compile pipeline runs the contract shape checks. A
    /// contracted model that repeats a declared name is `E062`.
    #[test]
    fn a_contracted_repeat_is_e062_through_compile() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let models_dir = tmp.path().join("models");
        let contracts_dir = tmp.path().join("contracts");
        std::fs::create_dir_all(&models_dir).expect("models dir");
        std::fs::create_dir_all(&contracts_dir).expect("contracts dir");
        write_flat_models(&models_dir, 2);
        std::fs::write(models_dir.join("m00.sql"), "SELECT 1 AS id, 2 AS id\n").expect("sql");
        std::fs::write(
            contracts_dir.join("m00.contract.toml"),
            "[[columns]]\nname = \"id\"\n",
        )
        .expect("contract");
        let config = CompilerConfig {
            models_dir,
            contracts_dir: Some(contracts_dir),
            ..Default::default()
        };
        let result = compile(&config).expect("compile");
        assert!(
            result
                .diagnostics
                .iter()
                .any(|d| d.model == "m00" && d.code.as_ref() == "E062"),
            "{:?}",
            result.diagnostics
        );
        assert!(result.has_errors);
    }

    /// #3264: on ClickHouse `id` and `ID` are two columns. The compile accepts
    /// both, and a contract that declares `id` does not declare `ID`.
    #[test]
    fn a_clickhouse_contract_tells_case_twins_apart_through_compile() {
        use crate::operand_check::{OperandDialect, OperandTarget};

        let tmp = tempfile::tempdir().expect("tempdir");
        let models_dir = tmp.path().join("models");
        let contracts_dir = tmp.path().join("contracts");
        std::fs::create_dir_all(&models_dir).expect("models dir");
        std::fs::create_dir_all(&contracts_dir).expect("contracts dir");
        write_flat_models(&models_dir, 2);
        std::fs::write(models_dir.join("m00.sql"), "SELECT 1 AS id, 2 AS ID\n").expect("sql");
        let codes = |target: OperandTarget, contract: &str| {
            std::fs::write(contracts_dir.join("m00.contract.toml"), contract).expect("contract");
            let config = CompilerConfig {
                models_dir: models_dir.clone(),
                contracts_dir: Some(contracts_dir.clone()),
                target_dialects: TargetDialects::uniform(target),
                ..Default::default()
            };
            codes_for(&compile(&config).expect("compile"), "m00")
        };
        let clickhouse = || OperandTarget::Targets {
            dialects: Vec::new(),
            unruled: vec!["clickhouse".to_string()],
        };
        let has = |codes: &[String], code: &str| codes.iter().any(|c| c == code);

        let id = "[[columns]]\nname = \"id\"\n[rules]\nno_extra_columns = true\n";
        let found = codes(clickhouse(), id);
        assert!(has(&found, "E063"), "{found:?}");
        assert!(!has(&found, "E062") && !has(&found, "W002"), "{found:?}");
        let both = format!("[[columns]]\nname = \"ID\"\n{id}");
        let found = codes(clickhouse(), &both);
        for code in ["E061", "E062", "E063", "W002", "W010"] {
            assert!(!has(&found, code), "{found:?}");
        }
        // DuckDB reads the two as one name.
        let found = codes(Some(OperandDialect::DuckDb).into(), id);
        assert!(has(&found, "E062"), "{found:?}");
    }

    /// #3280: a source schema cached under another case is another table on
    /// ClickHouse, so it proves no ambiguity there.
    #[test]
    fn a_source_schema_in_another_case_gives_no_e029_on_clickhouse() {
        use crate::operand_check::{OperandDialect, OperandTarget};

        let tmp = tempfile::tempdir().expect("tempdir");
        let models_dir = tmp.path().join("models");
        std::fs::create_dir_all(&models_dir).expect("models dir");
        write_flat_models(&models_dir, 0);
        std::fs::write(models_dir.join("m.toml"), "name = \"m\"\n").expect("sidecar");
        let column = |name: &str| TypedColumn {
            name: name.to_string(),
            data_type: RockyType::Int64,
            nullable: false,
        };
        let source = || vec![column("id"), column("amount")];
        let found = |read: &str, target: OperandTarget| {
            std::fs::write(
                models_dir.join("m.sql"),
                format!("SELECT o.id, amount FROM {read} AS o JOIN main.other AS t ON o.id = t.id"),
            )
            .expect("sql");
            let result = compile(&CompilerConfig {
                models_dir: models_dir.clone(),
                target_dialects: TargetDialects::uniform(target),
                source_schemas: HashMap::from([
                    ("main.orders".to_string(), source()),
                    ("main.other".to_string(), source()),
                ]),
                ..Default::default()
            })
            .expect("compile");
            codes_for(&result, "m").iter().any(|c| c == "E029")
        };
        let clickhouse = || OperandTarget::Targets {
            dialects: Vec::new(),
            unruled: vec!["clickhouse".to_string()],
        };
        assert!(
            found("main.orders", clickhouse()),
            "the cached table itself"
        );
        assert!(!found("main.Orders", clickhouse()), "another table");
        assert!(
            found("main.Orders", Some(OperandDialect::DuckDb).into()),
            "DuckDB ignores case"
        );
    }

    /// #3271: with every target ClickHouse, the column checks match names as
    /// spelled. Each case runs on DuckDB too, which reads `id` and `ID` as
    /// one name.
    #[test]
    fn column_checks_tell_case_twins_apart_only_on_clickhouse() {
        use crate::operand_check::{OperandDialect, OperandTarget};

        let run = |upstream: &[(&str, &str)], sql: &str, sidecar: &str, clickhouse: bool| {
            let tmp = tempfile::tempdir().expect("tempdir");
            let models_dir = tmp.path().join("models");
            std::fs::create_dir_all(&models_dir).expect("models dir");
            write_flat_models(&models_dir, 0);
            let all = upstream.iter().copied().chain([("m", sql)]);
            for (name, sql) in all {
                let extra = if name == "m" { sidecar } else { "" };
                std::fs::write(
                    models_dir.join(format!("{name}.toml")),
                    format!("name = \"{name}\"\n{extra}"),
                )
                .expect("sidecar");
                std::fs::write(models_dir.join(format!("{name}.sql")), sql).expect("sql");
            }
            let target = if clickhouse {
                OperandTarget::Targets {
                    dialects: Vec::new(),
                    unruled: vec!["clickhouse".to_string()],
                }
            } else {
                Some(OperandDialect::DuckDb).into()
            };
            compile(&CompilerConfig {
                models_dir,
                target_dialects: TargetDialects::uniform(target),
                ..Default::default()
            })
            .expect("compile")
        };
        let has =
            |result: &CompileResult, code: &str| codes_for(result, "m").iter().any(|c| c == code);
        // Whether the code is reported on ClickHouse, and on DuckDB.
        let both = |upstream: &[(&str, &str)], sql: &str, sidecar: &str, code: &str| {
            (
                has(&run(upstream, sql, sidecar, true), code),
                has(&run(upstream, sql, sidecar, false), code),
            )
        };

        let twins = [("u", "SELECT 1 AS id, 2 AS ID, 1 AS k")];
        // E044: `ID` is not the grouped `id`.
        let found = both(
            &twins,
            "SELECT id, ID, COUNT(*) AS n FROM u GROUP BY id",
            "",
            "E044",
        );
        assert_eq!(found, (true, false), "E044");
        // E029: a bare `id` has one owner.
        let sides = [
            ("a", "SELECT 1 AS id, 1 AS k"),
            ("b", "SELECT 1 AS ID, 1 AS k"),
        ];
        let found = both(&sides, "SELECT id FROM a JOIN b ON a.k = b.k", "", "E029");
        assert_eq!(found, (false, true), "E029");

        // E046: `TS` is not the output column `ts`.
        let incremental = |watermark: &str| {
            format!("[strategy]\ntype = \"incremental\"\ntimestamp_column = \"{watermark}\"\n")
        };
        let events = [("u", "SELECT CAST('2024-01-01' AS TIMESTAMP) AS ts")];
        let found = both(
            &events,
            "SELECT ts FROM u WHERE @incremental_filter",
            &incremental("TS"),
            "E046",
        );
        assert_eq!(found, (true, false), "E046 absent watermark");
        // E046: beside `TS`, `ts` still passes straight through.
        let events = [(
            "u",
            "SELECT CAST('2024-01-01' AS TIMESTAMP) AS ts, \
             CAST('2024-01-01' AS TIMESTAMP) AS TS",
        )];
        let found = both(&events, "SELECT ts, TS FROM u", &incremental("ts"), "E046");
        assert_eq!(found, (false, true), "E046 passthrough");

        // W024: a filter on `DAY` does not bound `day`.
        let days = [(
            "u",
            "SELECT CAST(NULL AS DATE) AS day, CAST('2024-01-01' AS DATE) AS DAY",
        )];
        let interval = "[strategy]\ntype = \"time_interval\"\ntime_column = \"day\"\n\
                        granularity = \"day\"\n";
        let sql = "SELECT day FROM u WHERE DAY >= @start_date AND DAY < @end_date";
        assert_eq!(both(&days, sql, interval, "W024"), (true, false), "W024");

        // `* EXCEPT (id)` keeps `ID`.
        let names = |clickhouse: bool| {
            let result = run(&twins, "SELECT * EXCEPT (id) FROM u", "", clickhouse);
            result.type_check.typed_models["m"]
                .iter()
                .map(|c| c.name.clone())
                .collect::<Vec<_>>()
        };
        assert_eq!(names(true), ["ID", "k"], "EXCEPT");
        assert_eq!(names(false), ["k"], "EXCEPT");

        // The column list is provable beside case twins.
        let complete = |upstream: &[(&str, &str)], sql: &str, sidecar: &str, ch: bool| {
            run(upstream, sql, sidecar, ch)
                .semantic_graph
                .model_schema("m")
                .expect("m")
                .schema_is_complete()
        };
        let star = "SELECT * FROM u";
        assert!(complete(&twins, star, "", true), "SELECT *");
        assert!(!complete(&twins, star, "", false), "SELECT *");
        let key = "[[surrogate_key]]\nname = \"SK\"\ncolumns = [\"sk\"]\n";
        assert!(complete(&[], "SELECT 1 AS sk", key, true), "surrogate_key");
        assert!(
            !complete(&[], "SELECT 1 AS sk", key, false),
            "surrogate_key"
        );
    }

    /// #3271: what type inference claims beside case twins of one source on
    /// ClickHouse. `E022` reads the nullable bit of the column as spelled, and
    /// a star keeps the types of the columns it keeps.
    #[test]
    fn type_inference_beside_case_twins_on_clickhouse() {
        let run = |source: &[(&str, RockyType, bool)], sidecar: &str, sql: &str| {
            let tmp = tempfile::tempdir().expect("tempdir");
            let models_dir = tmp.path().join("models");
            std::fs::create_dir_all(&models_dir).expect("models dir");
            write_flat_models(&models_dir, 0);
            std::fs::write(
                models_dir.join("m.toml"),
                format!("name = \"m\"\n{sidecar}"),
            )
            .expect("sidecar");
            std::fs::write(models_dir.join("m.sql"), sql).expect("sql");
            let source = source
                .iter()
                .map(|(name, data_type, nullable)| TypedColumn {
                    name: (*name).to_string(),
                    data_type: data_type.clone(),
                    nullable: *nullable,
                })
                .collect();
            compile(&CompilerConfig {
                models_dir,
                source_schemas: HashMap::from([("raw.u".to_string(), source)]),
                target_dialects: TargetDialects::uniform(
                    crate::operand_check::OperandTarget::Targets {
                        dialects: Vec::new(),
                        unruled: vec!["clickhouse".to_string()],
                    },
                ),
                ..Default::default()
            })
            .expect("compile")
        };
        let interval = "[strategy]\ntype = \"time_interval\"\n\
                        time_column = \"day\"\ngranularity = \"day\"\n";
        let e022 = |day_nullable: bool, sql: &str| {
            let source = [
                ("day", RockyType::Date, day_nullable),
                ("DAY", RockyType::Date, !day_nullable),
                ("k", RockyType::Int64, false),
            ];
            codes_for(&run(&source, interval, sql), "m")
                .iter()
                .any(|c| c == "E022")
        };
        for sql in [
            "SELECT day, k FROM raw.u WHERE DAY >= @start_date AND DAY < @end_date",
            "SELECT u.day, u.k FROM raw.u AS u \
             WHERE u.DAY >= @start_date AND u.DAY < @end_date",
        ] {
            assert!(!e022(false, sql), "NOT NULL day: {sql}");
            assert!(e022(true, sql), "nullable day: {sql}");
        }
        // `DAY AS day` renames by case only. The filter rejects a NULL `DAY`,
        // whether it names the column or the alias.
        let renamed = |day_nullable: bool, select: &str, filter: &str| {
            let sql = format!(
                "SELECT {select}, u.k FROM raw.u AS u \
                 WHERE {filter} >= @start_date AND {filter} < @end_date"
            );
            e022(day_nullable, &sql)
        };
        assert!(!renamed(false, "DAY AS day", "DAY"), "rename, column");
        assert!(
            !renamed(false, "u.DAY AS day", "u.DAY"),
            "rename, qualified"
        );
        assert!(!renamed(false, "DAY AS day", "day"), "rename, alias");
        // `u.day` is never the alias: it is the other column.
        assert!(renamed(false, "u.DAY AS day", "u.day"), "rename, twin");
        // A bare name does not match a qualified projection.
        assert!(renamed(false, "u.DAY AS day", "day"), "rename, bare filter");
        // A subtotal row has a NULL key, whatever the column's own bit is.
        let sql = "SELECT day, COUNT(*) AS n FROM raw.u \
                   WHERE DAY >= @start_date AND DAY < @end_date GROUP BY ROLLUP(day)";
        assert!(e022(false, sql), "ROLLUP");

        // `* EXCEPT (id)` keeps `ID` and `k`, with their types.
        let source = [
            ("id", RockyType::Int64, false),
            ("ID", RockyType::String, false),
            ("k", RockyType::Int64, false),
        ];
        // Each column as `name type`, with `?` for a nullable one.
        let types = |sql: &str| -> Vec<String> {
            run(&source, "", sql).type_check.typed_models["m"]
                .iter()
                .map(|c| {
                    let null = if c.nullable { "?" } else { "" };
                    format!("{} {:?}{null}", c.name, c.data_type)
                })
                .collect()
        };
        assert_eq!(
            types("SELECT * EXCEPT (id) FROM raw.u"),
            ["ID String", "k Int64"],
            "EXCEPT types"
        );
        // An outer star keeps what the inner star kept.
        assert_eq!(
            types("WITH c AS (SELECT * EXCEPT (id) FROM raw.u) SELECT * FROM c"),
            ["ID String", "k Int64"],
            "stacked stars"
        );
        // `REPLACE` recomputes the column as spelled, and can name both. A
        // recomputed column has no known type.
        assert_eq!(
            types("SELECT * REPLACE (TRUE AS id) FROM raw.u"),
            ["id Unknown?", "ID String", "k Int64"],
            "REPLACE one"
        );
        assert_eq!(
            types("SELECT * REPLACE (TRUE AS id, 1 AS ID) FROM raw.u"),
            ["id Unknown?", "ID Unknown?", "k Int64"],
            "REPLACE both"
        );
    }

    /// #2620: `E064` reads every model's name, so adding a model changes the
    /// answer for a file nobody edited. Incremental must equal from-scratch.
    #[test]
    fn a_new_model_name_rechecks_unedited_reads_like_a_from_scratch_compile() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let models_dir = tmp.path().join("models");
        std::fs::create_dir_all(&models_dir).expect("models dir");
        write_flat_models(&models_dir, 12);
        std::fs::write(models_dir.join("m03.sql"), "SELECT id FROM stg_ordrs\n").expect("m03");
        let config = CompilerConfig {
            models_dir: models_dir.clone(),
            ..Default::default()
        };
        let first = compile(&config).expect("baseline");
        assert!(
            !first.diagnostics.iter().any(|d| d.code.as_ref() == "E064"),
            "no model is near `stg_ordrs` yet: {:?}",
            first.diagnostics
        );
        let added = models_dir.join("stg_orders.sql");
        std::fs::write(
            models_dir.join("stg_orders.toml"),
            "name = \"stg_orders\"\n",
        )
        .expect("sidecar");
        std::fs::write(&added, "SELECT 1 AS id\n").expect("sql");
        let incremental =
            compile_incremental(&config, std::slice::from_ref(&added), &first).expect("incr");
        let scratch = compile(&config).expect("scratch");
        assert!(
            scratch
                .diagnostics
                .iter()
                .any(|d| d.model == "m03" && d.code.as_ref() == "E064"),
            "{:?}",
            scratch.diagnostics
        );
        assert_matches_from_scratch(&incremental, &scratch);
    }

    fn assert_matches_from_scratch(incremental: &CompileResult, scratch: &CompileResult) {
        assert_eq!(
            diagnostic_set(incremental),
            diagnostic_set(scratch),
            "incremental diagnostics must equal from-scratch diagnostics"
        );
        let mut names: Vec<&String> = scratch.type_check.typed_models.keys().collect();
        names.sort();
        let mut incremental_names: Vec<&String> =
            incremental.type_check.typed_models.keys().collect();
        incremental_names.sort();
        assert_eq!(incremental_names, names, "typed model set");
        for name in names {
            assert_eq!(
                incremental.type_check.typed_models[name], scratch.type_check.typed_models[name],
                "typed columns of {name}"
            );
        }
        assert_eq!(
            resolved_configs(incremental),
            resolved_configs(scratch),
            "resolved model configs"
        );
    }

    /// Every loaded model's resolved config, keyed by name. JSON, not
    /// `PartialEq`: `ModelConfig` does not derive it, and `serde_json` object
    /// equality ignores key order.
    fn resolved_configs(
        result: &CompileResult,
    ) -> std::collections::BTreeMap<String, serde_json::Value> {
        result
            .project
            .models
            .iter()
            .map(|m| {
                (
                    m.config.name.clone(),
                    serde_json::to_value(&m.config).expect("config serializes"),
                )
            })
            .collect()
    }

    /// `models/sub/` holds one model whose output repeats `id`. Its sidecar
    /// pins the target, so `sub/_defaults.toml` (when written) supplies only
    /// the strategy, and removing the file still leaves a loadable project.
    fn write_repeated_output_project(models_dir: &std::path::Path, strategy: Option<&str>) {
        write_flat_models(models_dir, 12);
        let sub = models_dir.join("sub");
        std::fs::create_dir_all(&sub).expect("sub dir");
        std::fs::write(sub.join("dup.sql"), "SELECT 1 AS id, 2 AS id, 3 AS ts\n")
            .expect("write dup");
        std::fs::write(
            sub.join("dup.toml"),
            "name = \"dup\"\n[target]\ncatalog = \"analytics\"\nschema = \"sub\"\n",
        )
        .expect("write dup sidecar");
        if let Some(strategy) = strategy {
            std::fs::write(sub.join("_defaults.toml"), strategy).expect("write sub defaults");
        }
    }

    const FULL_REFRESH: &str = "[strategy]\ntype = \"full_refresh\"\n";
    const INCREMENTAL: &str = "[strategy]\ntype = \"incremental\"\ntimestamp_column = \"ts\"\n";

    /// The case that motivated the fix: the directory default moves from
    /// `full_refresh` (W002 for the repeated name) to `incremental` (E061).
    /// Before it, the LSP kept the cached W002 until another edit.
    #[test]
    fn a_defaults_strategy_edit_recomputes_like_a_from_scratch_compile() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let models_dir = tmp.path().join("models");
        std::fs::create_dir_all(&models_dir).expect("models dir");
        write_repeated_output_project(&models_dir, Some(FULL_REFRESH));
        let config = CompilerConfig {
            models_dir: models_dir.clone(),
            ..Default::default()
        };

        let first = compile(&config).expect("first compile");
        assert_eq!(first.type_check.typed_models.len(), 13);
        assert!(codes_for(&first, "dup").contains(&"W002".to_string()));
        assert!(!codes_for(&first, "dup").contains(&"E061".to_string()));

        let defaults = models_dir.join("sub/_defaults.toml");
        std::fs::write(&defaults, INCREMENTAL).expect("edit sub defaults");
        let incremental = compile_incremental(&config, std::slice::from_ref(&defaults), &first)
            .expect("incremental");
        let scratch = compile(&config).expect("from-scratch compile");

        assert!(
            codes_for(&scratch, "dup").contains(&"E061".to_string()),
            "the edit must change the from-scratch result, or this test proves nothing: {:?}",
            codes_for(&scratch, "dup")
        );
        assert!(!codes_for(&scratch, "dup").contains(&"W002".to_string()));
        assert_matches_from_scratch(&incremental, &scratch);
    }

    /// Removing `_defaults.toml` drops the inherited strategy, so E061 must
    /// give way to W002 again. The governing path is built from the model,
    /// not read from disk, so a file that is gone still matches.
    #[test]
    fn removing_a_defaults_file_recomputes_like_a_from_scratch_compile() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let models_dir = tmp.path().join("models");
        std::fs::create_dir_all(&models_dir).expect("models dir");
        write_repeated_output_project(&models_dir, Some(INCREMENTAL));
        let config = CompilerConfig {
            models_dir: models_dir.clone(),
            ..Default::default()
        };

        let first = compile(&config).expect("first compile");
        assert!(codes_for(&first, "dup").contains(&"E061".to_string()));

        let defaults = models_dir.join("sub/_defaults.toml");
        std::fs::remove_file(&defaults).expect("remove sub defaults");
        let incremental = compile_incremental(&config, std::slice::from_ref(&defaults), &first)
            .expect("incremental");
        let scratch = compile(&config).expect("from-scratch compile");

        assert!(
            !codes_for(&scratch, "dup").contains(&"E061".to_string()),
            "the removal must change the from-scratch result: {:?}",
            codes_for(&scratch, "dup")
        );
        assert_matches_from_scratch(&incremental, &scratch);
    }

    /// Adding a `_defaults.toml` where there was none is the third shape of
    /// the same edit.
    #[test]
    fn adding_a_defaults_file_recomputes_like_a_from_scratch_compile() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let models_dir = tmp.path().join("models");
        std::fs::create_dir_all(&models_dir).expect("models dir");
        write_repeated_output_project(&models_dir, None);
        let config = CompilerConfig {
            models_dir: models_dir.clone(),
            ..Default::default()
        };

        let first = compile(&config).expect("first compile");
        assert!(!codes_for(&first, "dup").contains(&"E061".to_string()));

        let defaults = models_dir.join("sub/_defaults.toml");
        std::fs::write(&defaults, INCREMENTAL).expect("add sub defaults");
        let incremental = compile_incremental(&config, std::slice::from_ref(&defaults), &first)
            .expect("incremental");
        let scratch = compile(&config).expect("from-scratch compile");

        assert!(codes_for(&scratch, "dup").contains(&"E061".to_string()));
        assert_matches_from_scratch(&incremental, &scratch);
    }

    /// A `[target]` default moves where a model writes, and a reader that
    /// names that table by `catalog.schema.table` binds to the model only
    /// while the two agree. Here `sub/_defaults.toml` moves `a` from
    /// `warehouse.marts` to `warehouse.other`, so `r`'s qualified read stops
    /// binding to `a`.
    #[test]
    fn a_defaults_target_edit_recomputes_like_a_from_scratch_compile() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let models_dir = tmp.path().join("models");
        std::fs::create_dir_all(&models_dir).expect("models dir");
        write_flat_models(&models_dir, 12);
        let sub = models_dir.join("sub");
        std::fs::create_dir_all(&sub).expect("sub dir");
        let defaults = sub.join("_defaults.toml");
        std::fs::write(
            &defaults,
            "[target]\ncatalog = \"warehouse\"\nschema = \"marts\"\n",
        )
        .expect("write sub defaults");
        std::fs::write(sub.join("a.sql"), "SELECT amount FROM staging.orders\n").expect("write a");
        std::fs::write(sub.join("a.toml"), "name = \"a\"\n").expect("write a sidecar");
        std::fs::write(
            models_dir.join("r.sql"),
            "SELECT amount, missing FROM warehouse.marts.a\n",
        )
        .expect("write r");
        std::fs::write(
            models_dir.join("r.toml"),
            "name = \"r\"\ndepends_on = [\"a\"]\n",
        )
        .expect("write r sidecar");
        // A typed source, so `a.amount` has a known type that `r` inherits
        // only while its qualified read binds to `a`.
        let config = CompilerConfig {
            models_dir: models_dir.clone(),
            source_schemas: HashMap::from([(
                "staging.orders".to_string(),
                vec![rocky_ir::types::TypedColumn {
                    name: "amount".to_string(),
                    data_type: rocky_ir::types::RockyType::Int64,
                    nullable: false,
                }],
            )]),
            ..Default::default()
        };

        let first = compile(&config).expect("first compile");
        // Fourteen models and the source.
        assert_eq!(first.type_check.typed_models.len(), 15);

        std::fs::write(
            &defaults,
            "[target]\ncatalog = \"warehouse\"\nschema = \"other\"\n",
        )
        .expect("edit sub defaults");
        let incremental = compile_incremental(&config, std::slice::from_ref(&defaults), &first)
            .expect("incremental");
        let scratch = compile(&config).expect("from-scratch compile");

        assert!(
            diagnostic_set(&first) != diagnostic_set(&scratch)
                || first.type_check.typed_models["r"] != scratch.type_check.typed_models["r"],
            "the target edit must change the from-scratch result, or this test proves nothing"
        );
        assert_matches_from_scratch(&incremental, &scratch);
    }

    /// Bounds the blast radius from above. An edit of `sub/_defaults.toml`
    /// must not mark a model in a sibling directory, in a subdirectory of
    /// `sub/`, or at the root. Each of those models is changed on disk
    /// WITHOUT being reported, so a model that was wrongly marked would pick
    /// up its new SQL; one that was correctly left alone keeps its previous
    /// typed result.
    #[test]
    fn a_defaults_edit_marks_only_the_models_in_its_own_directory() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let models_dir = tmp.path().join("models");
        std::fs::create_dir_all(&models_dir).expect("models dir");
        write_repeated_output_project(&models_dir, Some(FULL_REFRESH));
        for (dir, name) in [("other", "sibling"), ("sub/deeper", "nested")] {
            let dir = models_dir.join(dir);
            std::fs::create_dir_all(&dir).expect("dir");
            std::fs::write(dir.join("_defaults.toml"), FULL_REFRESH).expect("defaults");
            std::fs::write(dir.join(format!("{name}.sql")), "SELECT 1 AS id\n").expect("model");
            std::fs::write(
                dir.join(format!("{name}.toml")),
                format!("name = \"{name}\"\n[target]\ncatalog = \"analytics\"\nschema = \"s\"\n"),
            )
            .expect("sidecar");
        }
        let config = CompilerConfig {
            models_dir: models_dir.clone(),
            ..Default::default()
        };
        let first = compile(&config).expect("first compile");
        assert_eq!(first.type_check.typed_models.len(), 15);

        // Unreported edits: each adds a column.
        for path in ["other/sibling.sql", "sub/deeper/nested.sql", "m05.sql"] {
            std::fs::write(models_dir.join(path), "SELECT 1 AS id, 2 AS qty\n")
                .expect("silent edit");
        }
        let defaults = models_dir.join("sub/_defaults.toml");
        std::fs::write(&defaults, INCREMENTAL).expect("edit sub defaults");
        let incremental = compile_incremental(&config, std::slice::from_ref(&defaults), &first)
            .expect("incremental");

        assert!(
            codes_for(&incremental, "dup").contains(&"E061".to_string()),
            "the governed model is recomputed"
        );
        for name in ["sibling", "nested", "m05"] {
            assert_eq!(
                incremental.type_check.typed_models[name], first.type_check.typed_models[name],
                "{name} is not governed by sub/_defaults.toml and must not be recomputed"
            );
        }
    }

    #[test]
    fn a_model_is_governed_by_the_defaults_file_in_its_own_directory_only() {
        let model = Path::new("models/sub/a.sql");
        assert_eq!(
            governing_dir_defaults(model),
            Some(PathBuf::from("models/sub/_defaults.toml"))
        );
        for other in [
            "models/_defaults.toml",
            "models/other/_defaults.toml",
            "models/sub/deeper/_defaults.toml",
        ] {
            assert_ne!(governing_dir_defaults(model), Some(PathBuf::from(other)));
        }
    }

    // ---- config group, named-test and version-declaration edits ----
    //
    // The three other directory-level config files a model's resolved config
    // reads. Same invariant and layout rule as the `_defaults.toml` tests
    // above: twelve flat models at the root keep the governed models a
    // minority, so the compile stays on the incremental path.

    /// Proves `compile_incremental` stayed incremental for `changed`: an
    /// unreported edit of the root model `m05` must keep its previous typed
    /// result. A full compile would pick the edit up, and an equality test
    /// that passes on a full compile proves nothing about the invalidation.
    fn assert_stays_incremental(config: &CompilerConfig, changed: &Path, previous: &CompileResult) {
        let m05 = config.models_dir.join("m05.sql");
        std::fs::write(&m05, "SELECT 1 AS id, 2 AS qty\n").expect("silent edit");
        let result =
            compile_incremental(config, &[changed.to_path_buf()], previous).expect("incremental");
        std::fs::write(&m05, "SELECT 1 AS id\n").expect("restore m05");
        assert_eq!(
            result.type_check.typed_models["m05"], previous.type_check.typed_models["m05"],
            "the compile fell through to a full compile"
        );
    }

    /// Write `<dir>/groups/<name>.toml`.
    fn write_group(dir: &std::path::Path, name: &str, body: &str) -> PathBuf {
        let groups = dir.join("groups");
        std::fs::create_dir_all(&groups).expect("groups dir");
        let path = groups.join(format!("{name}.toml"));
        std::fs::write(&path, body).expect("write group");
        path
    }

    /// `models/sub/dup` repeats `id` and takes its strategy from the group
    /// `g` in `models/sub/groups/g.toml`.
    fn write_group_strategy_project(models_dir: &std::path::Path, strategy: &str) -> PathBuf {
        write_flat_models(models_dir, 12);
        let sub = models_dir.join("sub");
        std::fs::create_dir_all(&sub).expect("sub dir");
        std::fs::write(sub.join("dup.sql"), "SELECT 1 AS id, 2 AS id, 3 AS ts\n")
            .expect("write dup");
        std::fs::write(
            sub.join("dup.toml"),
            "name = \"dup\"\ngroup = \"g\"\n[target]\ncatalog = \"analytics\"\nschema = \"sub\"\n",
        )
        .expect("write dup sidecar");
        write_group(&sub, "g", strategy)
    }

    /// A group's `[strategy]` is merged into every member's config (sidecar >
    /// group > defaults), so moving it from `full_refresh` (W002 for the
    /// repeated name) to `incremental` (E061) must recompute the member.
    #[test]
    fn a_group_strategy_edit_recomputes_like_a_from_scratch_compile() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let models_dir = tmp.path().join("models");
        std::fs::create_dir_all(&models_dir).expect("models dir");
        let group = write_group_strategy_project(&models_dir, FULL_REFRESH);
        let config = CompilerConfig {
            models_dir: models_dir.clone(),
            ..Default::default()
        };

        let first = compile(&config).expect("first compile");
        assert_eq!(first.type_check.typed_models.len(), 13);
        assert!(codes_for(&first, "dup").contains(&"W002".to_string()));
        assert!(!codes_for(&first, "dup").contains(&"E061".to_string()));

        std::fs::write(&group, INCREMENTAL).expect("edit group");
        let incremental = compile_incremental(&config, std::slice::from_ref(&group), &first)
            .expect("incremental");
        let scratch = compile(&config).expect("from-scratch compile");

        assert!(
            codes_for(&scratch, "dup").contains(&"E061".to_string()),
            "the edit must change the from-scratch result, or this test proves nothing: {:?}",
            codes_for(&scratch, "dup")
        );
        assert_matches_from_scratch(&incremental, &scratch);
        assert_stays_incremental(&config, &group, &first);
    }

    /// A group's `schema_template` routes each member's target schema. Here
    /// the edit moves `a` from `warehouse.mart_eu` to `warehouse.other_eu`, so
    /// `r`'s qualified read of `warehouse.mart_eu.a` stops binding to `a`.
    #[test]
    fn a_group_schema_template_edit_recomputes_like_a_from_scratch_compile() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let models_dir = tmp.path().join("models");
        std::fs::create_dir_all(&models_dir).expect("models dir");
        write_flat_models(&models_dir, 12);
        let sub = models_dir.join("sub");
        std::fs::create_dir_all(&sub).expect("sub dir");
        let group = write_group(&sub, "g", "schema_template = \"mart_{region}\"\n");
        std::fs::write(sub.join("a.sql"), "SELECT amount FROM staging.orders\n").expect("write a");
        std::fs::write(
            sub.join("a.toml"),
            "name = \"a\"\ngroup = \"g\"\n[args]\nregion = \"eu\"\n[target]\ncatalog = \"warehouse\"\n",
        )
        .expect("write a sidecar");
        std::fs::write(
            models_dir.join("r.sql"),
            "SELECT amount, missing FROM warehouse.mart_eu.a\n",
        )
        .expect("write r");
        std::fs::write(
            models_dir.join("r.toml"),
            "name = \"r\"\ndepends_on = [\"a\"]\n",
        )
        .expect("write r sidecar");
        let config = CompilerConfig {
            models_dir: models_dir.clone(),
            source_schemas: HashMap::from([(
                "staging.orders".to_string(),
                vec![rocky_ir::types::TypedColumn {
                    name: "amount".to_string(),
                    data_type: rocky_ir::types::RockyType::Int64,
                    nullable: false,
                }],
            )]),
            ..Default::default()
        };

        let first = compile(&config).expect("first compile");
        assert_eq!(first.type_check.typed_models.len(), 15);
        assert_eq!(
            first.project.model("a").expect("a").config.target.schema,
            "mart_eu"
        );

        std::fs::write(&group, "schema_template = \"other_{region}\"\n").expect("edit group");
        let incremental = compile_incremental(&config, std::slice::from_ref(&group), &first)
            .expect("incremental");
        let scratch = compile(&config).expect("from-scratch compile");

        assert!(
            diagnostic_set(&first) != diagnostic_set(&scratch)
                || first.type_check.typed_models["r"] != scratch.type_check.typed_models["r"],
            "the template edit must change the from-scratch result, or this test proves nothing"
        );
        assert_matches_from_scratch(&incremental, &scratch);
    }

    /// Bounds the blast radius of a group edit from above. A group file
    /// governs only the models of the directory that holds its `groups/`
    /// folder, so an edit of `sub/groups/g.toml` must not mark a model in a
    /// sibling directory, in a subdirectory of `sub/` (each has its own
    /// `groups/g.toml` and a member of it), or at the root. Each of those is
    /// changed on disk WITHOUT being reported, so a model that was wrongly
    /// marked would pick up its new SQL.
    #[test]
    fn a_group_edit_marks_only_the_models_in_its_own_directory() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let models_dir = tmp.path().join("models");
        std::fs::create_dir_all(&models_dir).expect("models dir");
        let group = write_group_strategy_project(&models_dir, FULL_REFRESH);
        for (dir, name) in [("other", "sibling"), ("sub/deeper", "nested")] {
            let dir = models_dir.join(dir);
            std::fs::create_dir_all(&dir).expect("dir");
            write_group(&dir, "g", FULL_REFRESH);
            std::fs::write(dir.join(format!("{name}.sql")), "SELECT 1 AS id\n").expect("model");
            std::fs::write(
                dir.join(format!("{name}.toml")),
                format!(
                    "name = \"{name}\"\ngroup = \"g\"\n[target]\ncatalog = \"analytics\"\nschema = \"s\"\n"
                ),
            )
            .expect("sidecar");
        }
        let config = CompilerConfig {
            models_dir: models_dir.clone(),
            ..Default::default()
        };
        let first = compile(&config).expect("first compile");
        assert_eq!(first.type_check.typed_models.len(), 15);

        for path in ["other/sibling.sql", "sub/deeper/nested.sql", "m05.sql"] {
            std::fs::write(models_dir.join(path), "SELECT 1 AS id, 2 AS qty\n")
                .expect("silent edit");
        }
        std::fs::write(&group, INCREMENTAL).expect("edit group");
        let incremental = compile_incremental(&config, std::slice::from_ref(&group), &first)
            .expect("incremental");

        assert!(
            codes_for(&incremental, "dup").contains(&"E061".to_string()),
            "the member is recomputed"
        );
        for name in ["sibling", "nested", "m05"] {
            assert_eq!(
                incremental.type_check.typed_models[name], first.type_check.typed_models[name],
                "{name} is not governed by sub/groups/g.toml and must not be recomputed"
            );
        }
    }

    #[test]
    fn a_group_file_governs_the_directory_above_its_groups_folder_only() {
        assert_eq!(
            governed_dir_of_group_file(Path::new("models/sub/groups/g.toml")),
            Some(Path::new("models/sub"))
        );
        for not_a_group_file in [
            "models/sub/g.toml",
            "models/sub/groups/g.sql",
            "models/sub/groups/deeper/g.toml",
            "models/sub/_defaults.toml",
        ] {
            assert_eq!(
                governed_dir_of_group_file(Path::new(not_a_group_file)),
                None,
                "{not_a_group_file}"
            );
        }
    }

    /// A `[[use_test]]` reference resolves into the model's `tests` from the
    /// directory's `test_definitions.toml`. No cached result reads a model's
    /// tests (the incremental compile reloads every model's config and
    /// re-runs the whole-project checks), so this pins that the incremental
    /// result still equals the from-scratch one after the edit.
    #[test]
    fn a_test_definitions_edit_recomputes_like_a_from_scratch_compile() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let models_dir = tmp.path().join("models");
        std::fs::create_dir_all(&models_dir).expect("models dir");
        write_flat_models(&models_dir, 12);
        let sub = models_dir.join("sub");
        std::fs::create_dir_all(&sub).expect("sub dir");
        let defs = sub.join("test_definitions.toml");
        std::fs::write(
            &defs,
            "[positive]\ntype = \"expression\"\nexpression = \"id > 0\"\ncolumn = \"id\"\n",
        )
        .expect("write test definitions");
        std::fs::write(sub.join("a.sql"), "SELECT 1 AS id\n").expect("write a");
        std::fs::write(
            sub.join("a.toml"),
            "name = \"a\"\n[target]\ncatalog = \"analytics\"\nschema = \"sub\"\n\
             [[use_test]]\nname = \"positive\"\n",
        )
        .expect("write a sidecar");
        let config = CompilerConfig {
            models_dir: models_dir.clone(),
            ..Default::default()
        };

        let first = compile(&config).expect("first compile");
        assert_eq!(first.type_check.typed_models.len(), 13);

        // A column `a` does not have, so a check that ever typechecks tests
        // against the model's output fails this test.
        std::fs::write(
            &defs,
            "[positive]\ntype = \"not_null\"\ncolumn = \"missing\"\n",
        )
        .expect("edit test definitions");
        let incremental =
            compile_incremental(&config, std::slice::from_ref(&defs), &first).expect("incremental");
        let scratch = compile(&config).expect("from-scratch compile");

        assert_ne!(
            resolved_configs(&first)["a"],
            resolved_configs(&scratch)["a"],
            "the edit must change the resolved tests, or this test proves nothing"
        );
        assert_matches_from_scratch(&incremental, &scratch);
        assert_stays_incremental(&config, &defs, &first);
    }

    const ORDERS_DECL_V1: &str = "latest_version = 1\n[[versions]]\nv = 1\n[[versions]]\nv = 2\n";
    const ORDERS_DECL_V2: &str = "latest_version = 2\n[[versions]]\nv = 1\n[[versions]]\nv = 2\n";

    /// `models/sub/` holds `orders_v1` and `orders_v2` (which adds `amount`)
    /// and, when `decl` is set, the version declaration `orders.toml`. At the
    /// root, `r` reads the unversioned `orders` (the latest alias the
    /// declaration adds) and `p` pins `orders@v1`.
    fn write_versioned_project(models_dir: &std::path::Path, decl: Option<&str>) -> PathBuf {
        write_flat_models(models_dir, 12);
        let sub = models_dir.join("sub");
        std::fs::create_dir_all(&sub).expect("sub dir");
        for (name, sql) in [
            ("orders_v1", "SELECT 1 AS id\n"),
            ("orders_v2", "SELECT 1 AS id, 2 AS amount\n"),
        ] {
            std::fs::write(sub.join(format!("{name}.sql")), sql).expect("write version");
            std::fs::write(
                sub.join(format!("{name}.toml")),
                format!("name = \"{name}\"\n[target]\ncatalog = \"analytics\"\nschema = \"sub\"\n"),
            )
            .expect("write version sidecar");
        }
        std::fs::write(models_dir.join("r.sql"), "SELECT * FROM orders\n").expect("write r");
        std::fs::write(models_dir.join("r.toml"), "name = \"r\"\n").expect("write r sidecar");
        std::fs::write(models_dir.join("p.sql"), "SELECT id FROM orders_v1\n").expect("write p");
        std::fs::write(
            models_dir.join("p.toml"),
            "name = \"p\"\ndepends_on = [\"orders@v1\"]\n",
        )
        .expect("write p sidecar");
        let path = sub.join("orders.toml");
        if let Some(decl) = decl {
            std::fs::write(&path, decl).expect("write declaration");
        }
        path
    }

    /// Moving `latest_version` from 1 to 2 repoints the `orders` alias, so its
    /// columns and those of `r`, which reads it, gain `amount`.
    #[test]
    fn a_version_declaration_edit_recomputes_like_a_from_scratch_compile() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let models_dir = tmp.path().join("models");
        std::fs::create_dir_all(&models_dir).expect("models dir");
        let decl = write_versioned_project(&models_dir, Some(ORDERS_DECL_V1));
        let config = CompilerConfig {
            models_dir: models_dir.clone(),
            ..Default::default()
        };

        let first = compile(&config).expect("first compile");
        assert!(first.type_check.typed_models.contains_key("orders"));

        std::fs::write(&decl, ORDERS_DECL_V2).expect("edit declaration");
        let incremental =
            compile_incremental(&config, std::slice::from_ref(&decl), &first).expect("incremental");
        let scratch = compile(&config).expect("from-scratch compile");

        assert_ne!(
            first.type_check.typed_models["r"], scratch.type_check.typed_models["r"],
            "the edit must change the from-scratch result, or this test proves nothing"
        );
        assert_matches_from_scratch(&incremental, &scratch);
        assert_stays_incremental(&config, &decl, &first);
    }

    /// Only the deprecation date of `orders_v1` moves. The models of a
    /// declaration get their `governance.version` from it, but only the
    /// latest alias has the declaration as its file, so `orders_v1` is not
    /// marked. That is sound only while no cached typecheck result reads
    /// `governance.version`: the W048 check that reads the date runs over
    /// the whole project on each compile. If this test fails, the typecheck
    /// now reads it: mark every model a changed declaration governs in
    /// `compile_incremental`.
    #[test]
    fn a_deprecation_date_edit_recomputes_like_a_from_scratch_compile() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let models_dir = tmp.path().join("models");
        std::fs::create_dir_all(&models_dir).expect("models dir");
        let decl = write_versioned_project(&models_dir, Some(ORDERS_DECL_V2));
        let config = CompilerConfig {
            models_dir: models_dir.clone(),
            ..Default::default()
        };

        let first = compile(&config).expect("first compile");

        std::fs::write(
            &decl,
            "latest_version = 2\n[[versions]]\nv = 1\ndeprecation_date = \"2000-01-01\"\n\
             [[versions]]\nv = 2\n",
        )
        .expect("edit declaration");
        let incremental =
            compile_incremental(&config, std::slice::from_ref(&decl), &first).expect("incremental");
        let scratch = compile(&config).expect("from-scratch compile");

        assert_ne!(
            resolved_configs(&first)["orders_v1"],
            resolved_configs(&scratch)["orders_v1"],
            "the edit must change orders_v1's version, or this test proves nothing"
        );
        assert_ne!(
            diagnostic_set(&first),
            diagnostic_set(&scratch),
            "the past date must raise W048 on the pin, or this test proves nothing"
        );
        assert_matches_from_scratch(&incremental, &scratch);
        assert_stays_incremental(&config, &decl, &first);

        // `orders_v1` keeps its cached result for this edit. A silent edit
        // of its SQL shows it: if a rule ever marks it, this test no longer
        // guards the unmarked case and must move to a model that is not.
        let v1 = models_dir.join("sub/orders_v1.sql");
        std::fs::write(&v1, "SELECT 1 AS id, 2 AS silent\n").expect("silent edit");
        let kept =
            compile_incremental(&config, std::slice::from_ref(&decl), &first).expect("incremental");
        assert_eq!(
            kept.type_check.typed_models["orders_v1"], first.type_check.typed_models["orders_v1"],
            "orders_v1 was marked, so its cached result is not what this test checks"
        );
    }

    /// #2618: the compile `rocky compile` and the LSP use refuses a model
    /// whose SQL does not parse, with every model that reads it (a bare read
    /// or a declared `depends_on`, to any depth), and compiles the rest. The
    /// strict [`compile`] still refuses the whole project.
    #[test]
    fn an_unparseable_model_is_refused_alone_with_its_readers() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let models_dir = tmp.path().join("models");
        std::fs::create_dir_all(&models_dir).expect("models dir");
        std::fs::write(
            models_dir.join("_defaults.toml"),
            "[target]\ncatalog = \"analytics\"\nschema = \"marts\"\n",
        )
        .expect("write _defaults.toml");
        let write = |name: &str, sql: &str, extra: &str| {
            std::fs::write(
                models_dir.join(format!("{name}.toml")),
                format!("name = \"{name}\"\n{extra}"),
            )
            .expect("write sidecar");
            std::fs::write(models_dir.join(format!("{name}.sql")), sql).expect("write model");
        };
        write("good", "SELECT 1 AS id", "");
        write("bad", "SELECT FROM WHERE (", "");
        write("reads_bad", "SELECT * FROM bad", "");
        write("reads_reader", "SELECT * FROM reads_bad", "");
        write("reads_good", "SELECT id FROM good", "");
        write("declares_bad", "SELECT 2 AS id", "depends_on = [\"bad\"]\n");
        let config = CompilerConfig {
            models_dir: models_dir.clone(),
            ..Default::default()
        };

        let strict = compile(&config).err().expect("the strict compile refuses");
        assert!(
            strict.to_string().contains("failed to parse"),
            "refused for the parse failure: {strict}"
        );

        let result = compile_refusing_unparseable_models(&config).expect("compile");
        assert!(result.has_errors, "a refused model fails the compile");
        let mut refused: Vec<(String, String)> = result
            .diagnostics
            .iter()
            .filter(|d| d.severity == crate::diagnostic::Severity::Error)
            .map(|d| (d.code.to_string(), d.model.clone()))
            .collect();
        refused.sort();
        let e074 = |m: &str| ("E074".to_string(), m.to_string());
        assert_eq!(
            refused,
            vec![
                e074("bad"),
                e074("declares_bad"),
                e074("reads_bad"),
                e074("reads_reader"),
            ],
            "only E074, on the bad model and its readers: {:?}",
            result.diagnostics
        );
        let bad = result
            .diagnostics
            .iter()
            .find(|d| d.model == "bad")
            .expect("bad is reported");
        assert!(bad.message.contains("does not parse"), "{bad:?}");
        assert!(
            bad.span
                .as_ref()
                .is_some_and(|s| s.file.ends_with("bad.sql")),
            "the span names the file: {bad:?}"
        );
        for kept in ["good", "reads_good"] {
            assert!(
                result.project.model(kept).is_some(),
                "{kept} still compiles"
            );
        }
        assert!(result.project.model("bad").is_none());

        // Healthy project: the same result as the strict compile.
        write("bad", "SELECT 3 AS id", "");
        let tolerant = compile_refusing_unparseable_models(&config).expect("compile");
        let strict = compile(&config).expect("compile");
        assert_eq!(diagnostic_set(&tolerant), diagnostic_set(&strict));
        assert!(!tolerant.has_errors);
    }

    /// `rocky run`'s compile (#2618): a model whose SQL does not parse is
    /// refused alone and stays the producer of its target. Its readers, by
    /// any spelling, compile with no error of their own, so the run holds
    /// them back as readers of a refused model.
    #[test]
    fn an_unparseable_model_is_kept_as_a_producer_for_the_run() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let models_dir = tmp.path().join("models");
        std::fs::create_dir_all(&models_dir).expect("models dir");
        std::fs::write(
            models_dir.join("_defaults.toml"),
            "[target]\ncatalog = \"analytics\"\nschema = \"marts\"\n",
        )
        .expect("write _defaults.toml");
        let write = |name: &str, sql: &str, extra: &str| {
            std::fs::write(
                models_dir.join(format!("{name}.toml")),
                format!("name = \"{name}\"\n{extra}"),
            )
            .expect("write sidecar");
            std::fs::write(models_dir.join(format!("{name}.sql")), sql).expect("write model");
        };
        write("good", "SELECT 1 AS id", "");
        write("bad", "SELECT * EXCLUDE (id FROM nowhere", "");
        write("reads_bad", "SELECT id, amount + 1 AS next FROM bad", "");
        write("reads_reader", "SELECT id FROM reads_bad", "");
        write("reads_bad_2part", "SELECT id FROM marts.bad", "");
        write("reads_bad_3part", "SELECT id FROM analytics.marts.bad", "");
        write("reads_good", "SELECT id FROM good", "");
        write("declares_bad", "SELECT 2 AS id", "depends_on = [\"bad\"]\n");
        let config = CompilerConfig {
            models_dir: models_dir.clone(),
            ..Default::default()
        };

        let result = compile_keeping_unparseable_producers(&config).expect("compile");
        assert!(result.has_errors, "a refused model fails the compile");
        let errors: Vec<(String, String)> = result
            .diagnostics
            .iter()
            .filter(|d| d.severity == crate::diagnostic::Severity::Error)
            .map(|d| (d.code.to_string(), d.model.clone()))
            .collect();
        assert_eq!(
            errors,
            vec![("E074".to_string(), "bad".to_string())],
            "only the unparseable model is refused: {:?}",
            result.diagnostics
        );
        let bad = result
            .diagnostics
            .iter()
            .find(|d| d.model == "bad")
            .expect("bad is reported");
        assert!(bad.message.contains("does not parse"), "{bad:?}");
        assert!(
            bad.span
                .as_ref()
                .is_some_and(|s| s.file.ends_with("bad.sql")),
            "the span names the file: {bad:?}"
        );
        // Every model stays in the project: the run reads its target and
        // edges from here.
        for name in [
            "good",
            "bad",
            "reads_bad",
            "reads_reader",
            "reads_bad_2part",
            "reads_bad_3part",
            "reads_good",
            "declares_bad",
        ] {
            assert!(result.project.model(name).is_some(), "{name} is kept");
        }
        let depends_on = |name: &str| {
            result
                .project
                .dag_nodes
                .iter()
                .find(|n| n.name == name)
                .map(|n| n.depends_on.clone())
                .expect("dag node")
        };
        assert_eq!(
            depends_on("bad"),
            Vec::<String>::new(),
            "no edge from bad SQL"
        );
        assert_eq!(depends_on("reads_bad"), vec!["bad".to_string()]);
        assert_eq!(depends_on("declares_bad"), vec!["bad".to_string()]);
        assert_eq!(depends_on("reads_reader"), vec!["reads_bad".to_string()]);
        // A reader sees the refused model's columns as unknown, not absent.
        let reads_bad = result
            .type_check
            .typed_models
            .get("reads_bad")
            .expect("reads_bad typed");
        assert!(
            reads_bad.iter().any(|c| c.name == "id"),
            "the reader keeps its columns: {reads_bad:?}"
        );

        // The other compiles are unchanged: the strict one refuses the
        // project, `rocky compile`'s refuses the readers too.
        assert!(compile(&config).is_err());
        let compile_cmd = compile_refusing_unparseable_models(&config).expect("compile");
        assert!(compile_cmd.project.model("bad").is_none());

        // Healthy project: the same result as the strict compile.
        write("bad", "SELECT 3 AS id, 4 AS amount", "");
        let kept = compile_keeping_unparseable_producers(&config).expect("compile");
        let strict = compile(&config).expect("compile");
        assert_eq!(diagnostic_set(&kept), diagnostic_set(&strict));
        assert!(!kept.has_errors);
    }

    /// The guard behind the rules above. `compile_incremental` keeps a
    /// model's cached typecheck result unless the model is marked, and it
    /// marks nothing for an edit of `test_definitions.toml`, nor the version
    /// models whose `governance.version` a declaration edit rewrites. That is
    /// sound only while the cached typecheck reads neither `config.tests` nor
    /// `config.governance.version`. This changes only those two fields on
    /// every model the cached typecheck receives, and asserts that its result
    /// does not move. A typecheck that starts to read either field (and
    /// changes its output for these values) fails here, instead of going
    /// stale in the language server. If it does, add a marking rule for the
    /// file that sets the field, next to the `_defaults.toml` rule.
    #[test]
    fn the_cached_typecheck_reads_neither_tests_nor_versions() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let models_dir = tmp.path().join("models");
        std::fs::create_dir_all(&models_dir).expect("models dir");
        write_versioned_project(&models_dir, Some(ORDERS_DECL_V2));
        // A nullable `id`, so a typecheck that narrows it from a `not_null`
        // test changes its output.
        std::fs::write(models_dir.join("n.sql"), "SELECT CAST(NULL AS INT) AS id\n")
            .expect("write n");
        std::fs::write(models_dir.join("n.toml"), "name = \"n\"\n").expect("write n sidecar");

        let models = Project::load_models(&models_dir, None).expect("load models");
        assert!(
            models.iter().any(|m| m.config.governance.version.is_some()),
            "the project must carry version metadata, or this test proves nothing"
        );
        let project = Project::from_models_with_externals(models.clone(), &Default::default())
            .expect("project");
        let graph = semantic::build_semantic_graph(&project, &source_column_info(&HashMap::new()))
            .expect("semantic graph");
        let everything: std::collections::HashSet<String> = graph.models.keys().cloned().collect();
        // Every model typechecked by the function whose results the
        // incremental compile caches, from an empty previous result.
        let cached = |models: &[rocky_core::models::Model]| {
            let empty = TypeCheckResult {
                typed_models: IndexMap::new(),
                diagnostics: Vec::new(),
                reference_map: Default::default(),
                model_typecheck_ms: HashMap::new(),
                shadowed_sources: HashMap::new(),
            };
            let result = typecheck::typecheck_project_incremental(
                &graph,
                &HashMap::new(),
                models,
                &everything,
                &empty,
                None,
                &Default::default(),
            );
            let mut diagnostics: Vec<String> = result
                .diagnostics
                .iter()
                .map(|d| format!("{d:?}"))
                .collect();
            diagnostics.sort();
            (result.typed_models, diagnostics)
        };

        // Tests on a column every model has, so a typecheck that narrows a
        // tested column (nullability from `not_null`, say) sees them, plus
        // one on a column no model has.
        let tests: Vec<rocky_core::tests::TestDecl> = [
            "type = \"not_null\"\ncolumn = \"id\"\n",
            "type = \"unique\"\ncolumn = \"id\"\n",
            "type = \"accepted_values\"\ncolumn = \"id\"\nvalues = [\"1\"]\n",
            "type = \"not_null\"\ncolumn = \"missing\"\n",
        ]
        .iter()
        .map(|decl| toml::from_str(decl).expect("test decl"))
        .collect();
        assert!(
            models.iter().all(|m| m.config.tests.is_empty()),
            "the change below must change every model's tests"
        );
        let ghost = rocky_core::model_governance::ModelVersionInfo {
            model: "ghost".to_string(),
            version: Some(7),
            latest_version: 9,
            deprecation_date: chrono::NaiveDate::from_ymd_opt(2000, 1, 1),
        };
        let mut changed = models.clone();
        for m in &mut changed {
            m.config.tests = tests.clone();
            m.config.governance.version = match m.config.governance.version {
                Some(_) => None,
                None => Some(ghost.clone()),
            };
        }

        let (typed, diagnostics) = cached(&models);
        assert!(
            typed.contains_key("r") && typed.contains_key("orders"),
            "the typecheck must cover the versioned models, or this test proves nothing"
        );
        assert!(
            typed["n"].iter().any(|c| c.name == "id" && c.nullable),
            "n's id must be nullable, or narrowing it proves nothing"
        );
        assert_eq!(cached(&changed), (typed, diagnostics));
    }

    /// Adding a declaration adds the `orders` alias that `r` reads.
    #[test]
    fn adding_a_version_declaration_recomputes_like_a_from_scratch_compile() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let models_dir = tmp.path().join("models");
        std::fs::create_dir_all(&models_dir).expect("models dir");
        let decl = write_versioned_project(&models_dir, None);
        let config = CompilerConfig {
            models_dir: models_dir.clone(),
            ..Default::default()
        };

        let first = compile(&config).expect("first compile");
        assert!(!first.type_check.typed_models.contains_key("orders"));

        std::fs::write(&decl, ORDERS_DECL_V2).expect("add declaration");
        let incremental =
            compile_incremental(&config, std::slice::from_ref(&decl), &first).expect("incremental");
        let scratch = compile(&config).expect("from-scratch compile");

        assert!(scratch.type_check.typed_models.contains_key("orders"));
        assert_ne!(
            first.type_check.typed_models.get("r"),
            scratch.type_check.typed_models.get("r")
        );
        assert_matches_from_scratch(&incremental, &scratch);
        assert_stays_incremental(&config, &decl, &first);
    }

    /// Removing the declaration removes the alias `r` reads.
    #[test]
    fn removing_a_version_declaration_recomputes_like_a_from_scratch_compile() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let models_dir = tmp.path().join("models");
        std::fs::create_dir_all(&models_dir).expect("models dir");
        let decl = write_versioned_project(&models_dir, Some(ORDERS_DECL_V2));
        let config = CompilerConfig {
            models_dir: models_dir.clone(),
            ..Default::default()
        };

        let first = compile(&config).expect("first compile");
        assert!(first.type_check.typed_models.contains_key("orders"));

        std::fs::remove_file(&decl).expect("remove declaration");
        let incremental =
            compile_incremental(&config, std::slice::from_ref(&decl), &first).expect("incremental");
        let scratch = compile(&config).expect("from-scratch compile");

        assert!(!scratch.type_check.typed_models.contains_key("orders"));
        assert_matches_from_scratch(&incremental, &scratch);
        assert_stays_incremental(&config, &decl, &first);
    }
}
