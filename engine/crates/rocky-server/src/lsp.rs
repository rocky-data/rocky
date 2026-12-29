//! Language Server Protocol implementation for `.rocky` and `.sql` files.
//!
//! Provides IDE features:
//! - **Diagnostics** — compile errors and warnings as you type
//! - **Hover** — column types and lineage on hover
//! - **Go to definition** — jump to referenced model's file
//! - **Completion** — model names, column names, SQL functions
//! - **Find References** — locate all usages of a model or column
//! - **Rename** — rename a model or column across all files
//! - **Document Symbols** — outline of model, columns, CTEs
//! - **Signature Help** — function parameter hints
//! - **Code Actions** — quick fixes for diagnostics
//! - **Inlay Hints** — inline type annotations
//! - **Semantic Tokens** — syntax highlighting for models, columns, functions

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use rocky_sql::dialect::ParseDialect;
use salsa::Setter;
use sqlparser::ast::{self, SetExpr, Statement};
use sqlparser::keywords::Keyword;
use sqlparser::tokenizer::{Token, TokenWithSpan};
use tokio::sync::{Mutex, Notify, RwLock};
use tower_lsp::jsonrpc::Result;
use tower_lsp::lsp_types::*;
use tower_lsp::{Client, LanguageServer, LspService, Server};
use tracing::info;

use rocky_compiler::compile::{CompileResult, CompilerConfig};
use rocky_compiler::typecheck::RefLocation;
use rocky_core::physical_edges::same_identifier;
use rocky_lang::incremental::{RockyDatabase, SourceFile, read_source};

use crate::schema_cache_throttle::SchemaCacheThrottle;

// ── SQL function catalog ────────────────────────────────────────────────────

/// Full function catalog with parameter info for signature help.
struct SqlFuncInfo {
    name: &'static str,
    signature: &'static str,
    params: &'static [&'static str],
    doc: &'static str,
}

/// Maximum size of a single document the LSP server will cache from
/// `textDocument/didOpen` or `textDocument/didChange`. tower-lsp does not
/// bound JSON-RPC payload size, so a buggy or malicious client could
/// otherwise OOM the server with one oversized notification. 100 MB is
/// several orders of magnitude above realistic hand-written SQL/Rocky
/// models — pathological inputs are dropped with a `tracing::warn`.
const MAX_DOCUMENT_BYTES: usize = 100 * 1024 * 1024;

const SQL_FUNC_CATALOG: &[SqlFuncInfo] = &[
    SqlFuncInfo {
        name: "COUNT",
        signature: "COUNT(expression)",
        params: &["expression"],
        doc: "Returns the number of rows where expression is not null. Use COUNT(*) for all rows.",
    },
    SqlFuncInfo {
        name: "SUM",
        signature: "SUM(expression)",
        params: &["expression"],
        doc: "Returns the sum of all values in the expression.",
    },
    SqlFuncInfo {
        name: "AVG",
        signature: "AVG(expression)",
        params: &["expression"],
        doc: "Returns the average of all values in the expression.",
    },
    SqlFuncInfo {
        name: "MIN",
        signature: "MIN(expression)",
        params: &["expression"],
        doc: "Returns the minimum value.",
    },
    SqlFuncInfo {
        name: "MAX",
        signature: "MAX(expression)",
        params: &["expression"],
        doc: "Returns the maximum value.",
    },
    SqlFuncInfo {
        name: "COALESCE",
        signature: "COALESCE(expr1, expr2, ...)",
        params: &["expr1", "expr2", "..."],
        doc: "Returns the first non-null argument.",
    },
    SqlFuncInfo {
        name: "NULLIF",
        signature: "NULLIF(expr1, expr2)",
        params: &["expr1", "expr2"],
        doc: "Returns null if expr1 equals expr2, otherwise returns expr1.",
    },
    SqlFuncInfo {
        name: "CAST",
        signature: "CAST(expression AS type)",
        params: &["expression", "type"],
        doc: "Converts expression to the specified data type.",
    },
    SqlFuncInfo {
        name: "IF",
        signature: "IF(condition, true_val, false_val)",
        params: &["condition", "true_val", "false_val"],
        doc: "Returns true_val if condition is true, otherwise false_val.",
    },
    SqlFuncInfo {
        name: "CONCAT",
        signature: "CONCAT(str1, str2, ...)",
        params: &["str1", "str2", "..."],
        doc: "Concatenates strings.",
    },
    SqlFuncInfo {
        name: "LENGTH",
        signature: "LENGTH(string)",
        params: &["string"],
        doc: "Returns the length of a string.",
    },
    SqlFuncInfo {
        name: "LOWER",
        signature: "LOWER(string)",
        params: &["string"],
        doc: "Converts string to lowercase.",
    },
    SqlFuncInfo {
        name: "UPPER",
        signature: "UPPER(string)",
        params: &["string"],
        doc: "Converts string to uppercase.",
    },
    SqlFuncInfo {
        name: "TRIM",
        signature: "TRIM(string)",
        params: &["string"],
        doc: "Removes leading and trailing whitespace.",
    },
    SqlFuncInfo {
        name: "SUBSTRING",
        signature: "SUBSTRING(string, start, length)",
        params: &["string", "start", "length"],
        doc: "Extracts a substring.",
    },
    SqlFuncInfo {
        name: "REPLACE",
        signature: "REPLACE(string, from, to)",
        params: &["string", "from", "to"],
        doc: "Replaces occurrences of a substring.",
    },
    SqlFuncInfo {
        name: "ROUND",
        signature: "ROUND(number, decimals)",
        params: &["number", "decimals"],
        doc: "Rounds a number to specified decimal places.",
    },
    SqlFuncInfo {
        name: "ABS",
        signature: "ABS(number)",
        params: &["number"],
        doc: "Returns the absolute value.",
    },
    SqlFuncInfo {
        name: "FLOOR",
        signature: "FLOOR(number)",
        params: &["number"],
        doc: "Rounds down to nearest integer.",
    },
    SqlFuncInfo {
        name: "CEIL",
        signature: "CEIL(number)",
        params: &["number"],
        doc: "Rounds up to nearest integer.",
    },
    SqlFuncInfo {
        name: "NOW",
        signature: "NOW()",
        params: &[],
        doc: "Returns the current timestamp.",
    },
    SqlFuncInfo {
        name: "CURRENT_DATE",
        signature: "CURRENT_DATE()",
        params: &[],
        doc: "Returns the current date.",
    },
    SqlFuncInfo {
        name: "DATE_TRUNC",
        signature: "DATE_TRUNC(unit, timestamp)",
        params: &["unit", "timestamp"],
        doc: "Truncates a timestamp to the specified unit.",
    },
    SqlFuncInfo {
        name: "DATEADD",
        signature: "DATEADD(unit, amount, timestamp)",
        params: &["unit", "amount", "timestamp"],
        doc: "Adds an interval to a timestamp.",
    },
    SqlFuncInfo {
        name: "DATEDIFF",
        signature: "DATEDIFF(unit, start, end)",
        params: &["unit", "start", "end"],
        doc: "Returns the difference between two timestamps.",
    },
    SqlFuncInfo {
        name: "ROW_NUMBER",
        signature: "ROW_NUMBER() OVER (...)",
        params: &[],
        doc: "Assigns a unique sequential number to each row.",
    },
    SqlFuncInfo {
        name: "RANK",
        signature: "RANK() OVER (...)",
        params: &[],
        doc: "Assigns rank with gaps for ties.",
    },
    SqlFuncInfo {
        name: "DENSE_RANK",
        signature: "DENSE_RANK() OVER (...)",
        params: &[],
        doc: "Assigns rank without gaps for ties.",
    },
    SqlFuncInfo {
        name: "LAG",
        signature: "LAG(expr, offset, default) OVER (...)",
        params: &["expr", "offset", "default"],
        doc: "Returns the value from a previous row.",
    },
    SqlFuncInfo {
        name: "LEAD",
        signature: "LEAD(expr, offset, default) OVER (...)",
        params: &["expr", "offset", "default"],
        doc: "Returns the value from a following row.",
    },
    SqlFuncInfo {
        name: "FIRST_VALUE",
        signature: "FIRST_VALUE(expr) OVER (...)",
        params: &["expr"],
        doc: "Returns the first value in the window frame.",
    },
    SqlFuncInfo {
        name: "LAST_VALUE",
        signature: "LAST_VALUE(expr) OVER (...)",
        params: &["expr"],
        doc: "Returns the last value in the window frame.",
    },
    SqlFuncInfo {
        name: "NTH_VALUE",
        signature: "NTH_VALUE(expr, n) OVER (...)",
        params: &["expr", "n"],
        doc: "Returns the nth value in the window frame.",
    },
    SqlFuncInfo {
        name: "NTILE",
        signature: "NTILE(num_buckets) OVER (...)",
        params: &["num_buckets"],
        doc: "Divides rows into n roughly equal groups.",
    },
    SqlFuncInfo {
        name: "POSITION",
        signature: "POSITION(substring IN string)",
        params: &["substring", "string"],
        doc: "Returns position of substring in string.",
    },
    SqlFuncInfo {
        name: "YEAR",
        signature: "YEAR(date)",
        params: &["date"],
        doc: "Extracts the year from a date.",
    },
    SqlFuncInfo {
        name: "MONTH",
        signature: "MONTH(date)",
        params: &["date"],
        doc: "Extracts the month from a date.",
    },
    SqlFuncInfo {
        name: "DAY",
        signature: "DAY(date)",
        params: &["date"],
        doc: "Extracts the day from a date.",
    },
];

/// Flat list for completion suggestions.
const SQL_FUNCTIONS: &[(&str, &str)] = &[
    ("COUNT", "COUNT(expr) - Returns the number of rows"),
    ("SUM", "SUM(expr) - Returns the sum of values"),
    ("AVG", "AVG(expr) - Returns the average of values"),
    ("MIN", "MIN(expr) - Returns the minimum value"),
    ("MAX", "MAX(expr) - Returns the maximum value"),
    (
        "COALESCE",
        "COALESCE(expr1, expr2, ...) - Returns first non-null",
    ),
    ("NULLIF", "NULLIF(expr1, expr2) - Returns null if equal"),
    ("CAST", "CAST(expr AS type) - Type conversion"),
    ("CASE", "CASE WHEN condition THEN result END"),
    ("IF", "IF(condition, true_val, false_val)"),
    ("CONCAT", "CONCAT(str1, str2, ...) - String concatenation"),
    ("LENGTH", "LENGTH(str) - String length"),
    ("LOWER", "LOWER(str) - Convert to lowercase"),
    ("UPPER", "UPPER(str) - Convert to uppercase"),
    ("TRIM", "TRIM(str) - Remove leading/trailing whitespace"),
    ("SUBSTRING", "SUBSTRING(str, start, length)"),
    ("REPLACE", "REPLACE(str, from, to) - String replacement"),
    ("ROUND", "ROUND(number, decimals)"),
    ("ABS", "ABS(number) - Absolute value"),
    ("FLOOR", "FLOOR(number) - Round down"),
    ("CEIL", "CEIL(number) - Round up"),
    ("NOW", "NOW() - Current timestamp"),
    ("CURRENT_DATE", "CURRENT_DATE() - Current date"),
    ("DATE_TRUNC", "DATE_TRUNC(unit, timestamp)"),
    ("DATEADD", "DATEADD(unit, amount, timestamp)"),
    ("DATEDIFF", "DATEDIFF(unit, start, end)"),
    ("ROW_NUMBER", "ROW_NUMBER() OVER (...)"),
    ("RANK", "RANK() OVER (...)"),
    ("DENSE_RANK", "DENSE_RANK() OVER (...)"),
    ("LAG", "LAG(expr, offset, default) OVER (...)"),
    ("LEAD", "LEAD(expr, offset, default) OVER (...)"),
    ("FIRST_VALUE", "FIRST_VALUE(expr) OVER (...)"),
    ("LAST_VALUE", "LAST_VALUE(expr) OVER (...)"),
];

// ── Semantic token types ────────────────────────────────────────────────────

const SEMANTIC_TOKEN_TYPES: &[SemanticTokenType] = &[
    SemanticTokenType::NAMESPACE, // 0: model references
    SemanticTokenType::VARIABLE,  // 1: column references
    SemanticTokenType::FUNCTION,  // 2: SQL functions
    SemanticTokenType::KEYWORD,   // 3: SQL keywords
    SemanticTokenType::TYPE,      // 4: type annotations
    // 5: never emitted. It described `ref()`/`source()`, which are dbt's and
    // which Rocky does not have — dependencies come from `depends_on` and from
    // the bare table names in the SQL. Kept so the indexes above stay stable.
    SemanticTokenType::MACRO,
];

// ── LSP backend ─────────────────────────────────────────────────────────────

/// Content-hash-indexed cache of pre-computed semantic tokens (§P3.4).
/// Pre-delta semantic tokens: `(line, col, len, type_idx)` tuples, in
/// source order. Stored pre-delta so both `semantic_tokens_full` and
/// `semantic_tokens_range` (§P3.4) can re-delta-encode their own slice —
/// the full path over everything, the range path over just the tokens
/// inside the requested viewport.
type SemanticTokensCache = Arc<RwLock<HashMap<String, (u64, Vec<(u32, u32, u32, u32)>)>>>;

/// The debounced recompile and the files changed since it was scheduled.
///
/// The flag and the paths share one lock, so a change either joins the
/// recompile that is about to take the paths, or finds nothing scheduled and
/// schedules the next one. A change is never dropped between the two.
#[derive(Debug, Default)]
struct PendingRecompile {
    state: std::sync::Mutex<PendingChanges>,
}

#[derive(Debug, Default)]
struct PendingChanges {
    scheduled: bool,
    files: Vec<std::path::PathBuf>,
    /// A change had no file path: the next recompile runs in full.
    unknown: bool,
}

impl PendingRecompile {
    /// Record one changed file. `true` when no recompile was scheduled, so
    /// the caller schedules one.
    fn record(&self, file: Option<std::path::PathBuf>) -> bool {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        match file {
            Some(file) if !state.files.contains(&file) => state.files.push(file),
            Some(_) => {}
            None => state.unknown = true,
        }
        !std::mem::replace(&mut state.scheduled, true)
    }

    /// Record again the files a recompile took, after a newer compile
    /// outranked its result. `None` (a change with no file path) records a
    /// full compile. `true` when no recompile was scheduled, so the caller
    /// runs one.
    fn record_again(&self, files: Option<Vec<std::path::PathBuf>>) -> bool {
        match files {
            Some(files) => files
                .into_iter()
                .fold(false, |schedule, file| self.record(Some(file)) | schedule),
            None => self.record(None),
        }
    }

    /// Keep the files of a compile that failed for the next recompile,
    /// without scheduling one. `None` keeps a full compile. The stored result
    /// is older than what the failed compile read, so the next compile must
    /// mark these files again. Compiling again now would read the same files
    /// and fail the same way, so nothing runs until another change schedules
    /// a recompile, and that one takes them.
    ///
    /// Leaves `scheduled` as it is: setting it with no task to clear it would
    /// stop every later change from scheduling a recompile.
    fn carry(&self, files: Option<Vec<std::path::PathBuf>>) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        match files {
            Some(files) => {
                for file in files {
                    if !state.files.contains(&file) {
                        state.files.push(file);
                    }
                }
            }
            None => state.unknown = true,
        }
    }

    /// Schedule the recompile for the files [`Self::carry`] kept, when
    /// another compile overlapped the failed one that kept them, so no later
    /// change may come to take them. `true` when files are
    /// kept and no recompile was scheduled, so the caller runs one. When a
    /// recompile already took them, it is newer and nothing is scheduled.
    fn schedule_carried(&self) -> bool {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if !state.unknown && state.files.is_empty() {
            return false;
        }
        !std::mem::replace(&mut state.scheduled, true)
    }

    /// Take the files for the recompile about to run, and clear the
    /// schedule. `None` when one change had no file path: compile in full.
    fn take(&self) -> Option<Vec<std::path::PathBuf>> {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let PendingChanges { files, unknown, .. } = std::mem::take(&mut *state);
        (!unknown).then_some(files)
    }
}

impl RockyLsp {
    /// Schedule the debounced recompile for `changes`, one entry per changed
    /// file (`None` for a URI that is not a file path, which compiles in
    /// full). Changes that arrive while a recompile is scheduled join it, so
    /// the incremental compile sees every file changed in the window, not
    /// only the first.
    fn schedule_recompile(&self, changes: impl IntoIterator<Item = Option<std::path::PathBuf>>) {
        let mut schedule = false;
        for path in changes {
            schedule |= self.recompile_pending.record(path);
        }
        if schedule {
            self.spawn_recompile();
        }
    }

    /// Schedule the recompile for the files a failed compile kept, when
    /// another compile overlapped it (see
    /// [`PendingRecompile::schedule_carried`]).
    fn schedule_carried_recompile(&self) {
        if self.recompile_pending.schedule_carried() {
            self.spawn_recompile();
        }
    }

    /// Start the debounced recompile task. The caller has set `scheduled`.
    fn spawn_recompile(&self) {
        let client = self.client.clone();
        let compile_result = self.compile_result.clone();
        let models_dir = self.models_dir.clone();
        let pending = self.recompile_pending.clone();
        // Share the throttle so the did_change debounced recompile
        // doesn't re-emit the info log that `recompile()` already
        // emitted for the same project.
        let schema_cache_throttle = self.schema_cache_throttle.clone();
        let config_diagnostic_published = self.config_diagnostic_published.clone();
        let published_files = self.published_files.clone();
        let salsa_db = self.salsa_db.clone();
        let salsa_sources = self.salsa_sources.clone();
        let cast_targets = self.cast_targets.clone();

        tokio::spawn(async move {
            // One pass per debounce window. A pass whose result a newer
            // compile outranked runs again (see the end of the loop).
            loop {
                tokio::time::sleep(std::time::Duration::from_millis(300)).await;
                // Every path recorded up to here; a change after this
                // schedules the next recompile.
                let changed_files = pending.take();

                let dir = models_dir.read().await;
                let Some(ref dir) = *dir else { return };

                // Keep the per-keystroke typecheck grounded in real
                // warehouse types when the cache is warm. Throttle
                // guarantees the info log fires at most once per session
                // per project.
                let dir_path = std::path::PathBuf::from(dir);
                let source_schemas =
                    Self::load_cached_source_schemas(&dir_path, &schema_cache_throttle, dir).await;

                // Same project inputs as the initial compile. Building
                // this from `Default` left W004 off and dropped the project
                // `[freshness]` block after the first edit, so a model's
                // inherited freshness vanished from the IDE's view of the
                // project the moment the user typed.
                let (mask, allow_unmasked, project_freshness, config_unreadable) =
                    Self::project_compiler_inputs(&dir_path);
                Self::publish_project_config_diagnostic(
                    &client,
                    &config_diagnostic_published,
                    &dir_path,
                    config_unreadable.as_deref(),
                )
                .await;
                let mut config = CompilerConfig {
                    models_dir: dir_path,
                    contracts_dir: None,
                    required_explicit_contract_model: None,
                    source_schemas,
                    mask,
                    allow_unmasked,
                    project_freshness,
                    run_vars: rocky_core::run_vars::RunVars::new(),
                    source_provenance: Default::default(),
                    strict_contracts: false,
                    // Diagnostics and symbols map onto the authored text, so keep it
                    // rather than the ephemeral-inlined form.
                    preserve_authored_sql: true,
                    external_dependencies: Default::default(),
                    project: None,
                    // Set below: kept for an incremental compile, resolved
                    // afresh for a full one (see `CastTargets`).
                    target_dialects: Default::default(),
                };

                // Try incremental compilation if we have a previous result.
                //
                // Full compile (§P3.3) is offloaded to the blocking pool via
                // `spawn_blocking` so it can't starve hover / completion /
                // semantic-token handlers on the async runtime's worker
                // threads. The incremental path stays inline because it
                // needs a live borrow of the previous result. It is fast
                // (<50 ms on 100-model projects) when an edit reaches few
                // models, but `compile_incremental` falls through to a
                // full compile, still inline, below ten models or when an
                // edit reaches over half of them (a root `_defaults.toml`,
                // for example).
                // Read before the generation is taken, so every result
                // stored after this compile began changes it.
                let stores_at_start = published_files.stores();
                let generation = published_files.begin_compile();
                // An incremental compile keeps the previous types of every
                // model the edit does not reach, so it needs the targets the
                // previous compile used. A changed `rocky.toml` can change
                // them: compile in full then.
                // A previous result that refused a model (`E074`) is not a
                // whole project, so the incremental path cannot build on it
                // (#2618): compile in full then.
                let kept_targets = if changed_files
                    .as_ref()
                    .is_some_and(|files| !files.is_empty())
                    && is_incremental_base(compile_result.read().await.as_ref())
                {
                    cast_targets.kept(&config.models_dir)
                } else {
                    None
                };
                // A full compile also returns the targets it resolved, kept
                // only once its result is the stored one.
                let incremental = if let Some(targets) = kept_targets {
                    config.target_dialects = targets;
                    let prev = compile_result.read().await;
                    let prev_ref = prev.as_ref().expect("checked use_incremental above");
                    let files = changed_files
                        .as_deref()
                        .expect("checked use_incremental above");
                    Some(compile_incremental(files, prev_ref, &config))
                } else {
                    None
                };
                // An edit that leaves a model unparseable fails the strict
                // incremental path; the full compile below refuses only that
                // model, off the async runtime (#2618).
                let new_result = match route_incremental(incremental) {
                    IncrementalStep::Use(result) => Some((*result, None)),
                    IncrementalStep::Fail => None,
                    IncrementalStep::CompileInFull => {
                        let mut config_for_blocking = config.clone();
                        tokio::task::spawn_blocking(move || {
                            let resolved = CastTargets::resolve(&config_for_blocking.models_dir);
                            config_for_blocking.target_dialects = resolved.targets.clone();
                            rocky_compiler::compile::compile_refusing_unparseable_models(
                                &config_for_blocking,
                            )
                            .ok()
                            .map(|result| (result, Some(resolved)))
                        })
                        .await
                        .ok()
                        .flatten()
                    }
                };

                if let Some((mut result, resolved)) = new_result {
                    #[cfg(test)]
                    publish_gate::wait(&config.models_dir).await;
                    apply_project_gates(&config.models_dir, &mut result);
                    let publication = Self::publish_compile_diagnostics(
                        &client,
                        &published_files,
                        &compile_result,
                        generation,
                        result,
                    )
                    .await;
                    if publication.stored() {
                        if let Some(resolved) = resolved {
                            cast_targets.keep(generation, resolved);
                        }
                        // A compile failed since the last result was
                        // stored and kept its files, and this result may
                        // not have them. Run one more pass for them, unless
                        // a recompile took them already.
                        if publication == Publication::StoredSinceFailure
                            && pending.schedule_carried()
                        {
                            continue;
                        }
                        break;
                    }
                    // A newer compile was stored first. It may have started
                    // from the same previous result as this one and marked
                    // only its own files, so this window's files are not in
                    // it: a `_defaults.toml` edit taken here would be lost
                    // for the session. Record them again, so they are marked
                    // against the newer stored result. When a recompile is
                    // already scheduled it takes them; otherwise this task
                    // runs one more pass.
                    if !pending.record_again(changed_files) {
                        break;
                    }
                } else {
                    #[cfg(test)]
                    {
                        publish_gate::wait_failure(&config.models_dir).await;
                        publish_gate::wait(&config.models_dir).await;
                    }
                    // This window's files are not in the stored result.
                    // Keep them for the next recompile (see `carry`). Kept
                    // before the failure is recorded, so a compile stored
                    // after the record finds them.
                    pending.carry(changed_files);
                    // A newer compile that failed still outranks an older
                    // one that may yet succeed.
                    let overlapped = published_files
                        .compile_failed(generation, stores_at_start)
                        .await;
                    // Same as `recompile`: a failed compile builds no
                    // diagnostic, so surface the `.rocky` parse errors.
                    Self::publish_dsl_parse_diagnostics(
                        &client,
                        &published_files,
                        &salsa_db,
                        &salsa_sources,
                        &config.models_dir,
                    )
                    .await;
                    // Another compile ran while this one did, and may have
                    // taken the change that would take the kept files: run
                    // one more pass for them now. It starts from the stored
                    // result, so it can succeed where this one failed.
                    if overlapped && pending.schedule_carried() {
                        continue;
                    }
                    break;
                }
            }
        });
    }
}

/// A test-only pause before a compile publishes, or records that it failed,
/// so a test can order two compiles: the first one to reach a gate waits
/// until released.
#[cfg(test)]
mod publish_gate {
    use std::path::{Path, PathBuf};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    pub(super) struct Gate {
        /// Only compiles of this models directory stop here.
        pub(super) models_dir: PathBuf,
        /// Set once the first compile is waiting.
        pub(super) arrived: AtomicBool,
        pub(super) release: tokio::sync::Notify,
    }

    type Gates = std::sync::Mutex<Vec<Arc<Gate>>>;

    /// One gate per test, each for its own models directory, so tests that
    /// run at the same time on threads do not replace each other's gate.
    /// Every compile stops at these: a success before it publishes, a
    /// failure before it keeps its files and records the failure.
    static GATES: Gates = std::sync::Mutex::new(Vec::new());

    /// Gates only failed compiles stop at, before [`GATES`].
    static FAILURE_GATES: Gates = std::sync::Mutex::new(Vec::new());

    fn install_in(gates: &Gates, models_dir: PathBuf) -> Arc<Gate> {
        let gate = Arc::new(Gate {
            models_dir,
            arrived: AtomicBool::new(false),
            release: tokio::sync::Notify::new(),
        });
        gates
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(gate.clone());
        gate
    }

    /// Install a gate for `models_dir`.
    pub(super) fn install(models_dir: PathBuf) -> Arc<Gate> {
        install_in(&GATES, models_dir)
    }

    /// Install a gate for `models_dir` that only failed compiles stop at.
    pub(super) fn install_failure(models_dir: PathBuf) -> Arc<Gate> {
        install_in(&FAILURE_GATES, models_dir)
    }

    /// Remove both gates for `models_dir`.
    pub(super) fn remove(models_dir: &Path) {
        for gates in [&GATES, &FAILURE_GATES] {
            gates
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .retain(|gate| gate.models_dir != models_dir);
        }
    }

    pub(super) async fn wait(models_dir: &Path) {
        wait_in(&GATES, models_dir).await;
    }

    pub(super) async fn wait_failure(models_dir: &Path) {
        wait_in(&FAILURE_GATES, models_dir).await;
    }

    async fn wait_in(gates: &Gates, models_dir: &Path) {
        let gate = gates
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .iter()
            .find(|gate| gate.models_dir == models_dir)
            .cloned();
        let Some(gate) = gate else { return };
        if !gate.arrived.swap(true, Ordering::SeqCst) {
            gate.release.notified().await;
        }
    }
}

/// Rocky LSP backend.
pub struct RockyLsp {
    client: Client,
    compile_result: Arc<RwLock<Option<CompileResult>>>,
    models_dir: Arc<RwLock<Option<String>>>,
    /// Document contents cache for completion context analysis.
    documents: Arc<RwLock<HashMap<String, String>>>,
    /// The debounced recompile `did_change` and `did_change_watched_files`
    /// schedule, and every file changed since it was scheduled.
    recompile_pending: Arc<PendingRecompile>,
    /// Set to `true` once the initial compile in `initialized()` has finished.
    init_done: Arc<AtomicBool>,
    /// Notifies request handlers blocked on the initial compile.
    init_notify: Arc<Notify>,
    /// §P3.4 semantic-token cache: maps URI → (SQL-content hash,
    /// encoded tokens). `semantic_tokens_full` skips the SQL parse
    /// pass when the cached hash matches the current model SQL —
    /// editors call this hook on every scroll on large files.
    semantic_tokens_cache: SemanticTokensCache,
    /// Throttle the "N sources hit" info log so it fires once per
    /// session per `models_dir` rather than per keystroke. See
    /// `schema_cache_throttle.rs`.
    schema_cache_throttle: SchemaCacheThrottle,
    /// Whether a W013 squiggle is currently published on `rocky.toml`
    /// (#1625). See [`RockyLsp::publish_project_config_diagnostic`] for why
    /// the state is tracked rather than republished on every compile.
    config_diagnostic_published: Arc<AtomicBool>,
    /// The files that carried a compile diagnostic at the last publication,
    /// and the order publications go out in. See [`PublishedDiagnostics`].
    published_files: Arc<PublishedDiagnostics>,
    /// Salsa database for incremental DSL parsing — backs `didOpen` /
    /// `didChange` so a parsed `RockyFile` is memoized across keystrokes
    /// and only re-runs when the buffer text actually changes.
    ///
    /// Wrapped in [`tokio::sync::Mutex`] (not `RwLock`) because every
    /// touch point on the salsa side — `read_source`, `SourceFile::set_text`,
    /// even the `db.files` dedup map — needs `&mut RockyDatabase`. The
    /// `parse_file` tracked query only needs `&dyn salsa::Database`,
    /// which the `&mut` guard satisfies, so we don't lose any concurrency
    /// vs. an `RwLock` we'd never read-lock anyway.
    salsa_db: Arc<Mutex<RockyDatabase>>,
    /// LSP-side URI → `SourceFile` map. The salsa db keeps its own
    /// canonical-path dedup map, but it's private to `rocky-lang`; the
    /// LSP also needs to bridge `tower_lsp::Url` to the salsa input
    /// handle on every `didChange`, which this side-map makes O(1).
    /// Populated in `did_open` (after `read_source` succeeds) and
    /// `did_change`; survives `did_close` (cached for re-open).
    salsa_sources: Arc<RwLock<HashMap<Url, SourceFile>>>,
    /// The warehouse each model runs on, for typing a `CAST` whose width
    /// differs between warehouses (#2342). See [`CastTargets`].
    cast_targets: Arc<CastTargets>,
    /// The client said in `initialize` that it lets a server register for
    /// `workspace/didChangeWatchedFiles` at run time. `initialized` then
    /// registers [`WATCHED_FILE_GLOBS`]. See [`client_registers_watched_files`].
    watch_registration: Arc<AtomicBool>,
}

/// The files whose changes on disk reach the server as
/// `workspace/didChangeWatchedFiles` events: every `.rocky` file, every
/// `.toml` file (`rocky.toml`, sidecars, `_defaults.toml`, `groups/*.toml`)
/// and every `.sql` file under a `models` directory. The server registers
/// them with the client in `initialized`.
const WATCHED_FILE_GLOBS: [&str; 3] = ["**/*.rocky", "**/*.toml", "**/models/**/*.sql"];

/// The id of the one watched-files registration the server makes.
const WATCHED_FILES_REGISTRATION_ID: &str = "rocky-watched-files";

/// Whether `capabilities` lets the server register for
/// `workspace/didChangeWatchedFiles` at run time. A client that does not say
/// so gets no registration request: the protocol forbids sending one.
fn client_registers_watched_files(capabilities: &ClientCapabilities) -> bool {
    capabilities
        .workspace
        .as_ref()
        .and_then(|workspace| workspace.did_change_watched_files.as_ref())
        .and_then(|watched| watched.dynamic_registration)
        .unwrap_or(false)
}

/// The `client/registerCapability` registration for [`WATCHED_FILE_GLOBS`].
fn watched_files_registration() -> Registration {
    let options = DidChangeWatchedFilesRegistrationOptions {
        watchers: WATCHED_FILE_GLOBS
            .iter()
            .map(|glob| FileSystemWatcher {
                glob_pattern: GlobPattern::String((*glob).to_string()),
                // `None` is created, changed and deleted.
                kind: None,
            })
            .collect(),
    };
    Registration {
        id: WATCHED_FILES_REGISTRATION_ID.to_string(),
        method: "workspace/didChangeWatchedFiles".to_string(),
        register_options: serde_json::to_value(options).ok(),
    }
}

impl RockyLsp {
    /// Block until the initial compile triggered by `initialized()` completes.
    ///
    /// Uses a double-check pattern around `Notify` to avoid missing a
    /// `notify_waiters()` call that fires between the flag check and the await.
    async fn wait_for_init(&self) {
        if self.init_done.load(Ordering::Acquire) {
            return;
        }
        let notified = self.init_notify.notified();
        if self.init_done.load(Ordering::Acquire) {
            return;
        }
        notified.await;
    }

    /// Where this project's `rocky.toml` lives, given its models directory.
    ///
    /// One derivation, because two of them would be a bug that is invisible
    /// until it matters: [`Self::project_compiler_inputs`] decides whether
    /// the config is unreadable, and [`Self::publish_project_config_diagnostic`]
    /// decides which file to squiggle. If those ever disagreed the warning
    /// would land on a file that is fine, or on nothing at all.
    fn project_config_path(models_dir: &std::path::Path) -> Option<std::path::PathBuf> {
        models_dir.parent().map(|root| root.join("rocky.toml"))
    }

    /// The AI base URL for this project: `[ai] base_url`, else
    /// `ROCKY_AI_BASE_URL`, else `None` (the default endpoint). Resolves the
    /// same way as `rocky ai`. Fails when `rocky.toml` exists but does not
    /// load, so the key is never sent to the default host by mistake. This
    /// gates every AI arm, the `.rocky` syntax fix included.
    async fn ai_base_url(&self) -> std::result::Result<Option<String>, String> {
        let models_dir = self.models_dir.read().await;
        let toml_path = models_dir
            .as_deref()
            .and_then(|dir| Self::project_config_path(std::path::Path::new(dir)));
        rocky_ai::client::resolve_project_base_url(toml_path.as_deref()).map_err(|e| e.to_string())
    }

    /// The V062 verdict for an AI code action whose prompt carries the
    /// schemas of `models` (project models) and `tables` (other tables),
    /// judged against this project's `rocky.toml`. No `rocky.toml` judges
    /// against nothing, so nothing is refused.
    ///
    /// Fails when `rocky.toml` exists but does not load. There is no
    /// fallback here: judging warehouse data against an empty config would
    /// let it through, even under `[residency] enforce`. Only the arms whose
    /// prompt carries warehouse data call this; the `.rocky` syntax fix does
    /// not, so this read never stops it.
    /// A recorder that spools each AI call of a code action for
    /// `rocky cost`, next to the project's state file (see
    /// [`lsp_state_path`]). `None` before
    /// `initialize` sets the models directory.
    async fn ai_usage_recorder(
        &self,
        command: &str,
        model: Option<&str>,
    ) -> Option<rocky_ai::usage::UsageRecorder> {
        let models_dir = self.models_dir.read().await.clone()?;
        let state_path = lsp_state_path(
            std::path::Path::new(&models_dir),
            STATE_LOCATION.get_or_init(StateLocation::default),
        );
        let recorder = rocky_ai::usage::UsageRecorder::spool(command, &state_path);
        recorder.set_model(model);
        Some(recorder)
    }

    async fn ai_residency_for(
        &self,
        models: &[&str],
        tables: &[&str],
    ) -> std::result::Result<rocky_ai::residency::AiResidency, String> {
        let toml_path = {
            let models_dir = self.models_dir.read().await;
            models_dir
                .as_deref()
                .and_then(|dir| Self::project_config_path(std::path::Path::new(dir)))
        };
        let project = rocky_core::config::load_optional_project_config(toml_path.as_deref())
            .map_err(|e| e.to_string())?;
        let data = rocky_ai::residency::data_regions(
            project.as_ref(),
            toml_path
                .as_deref()
                .unwrap_or(std::path::Path::new("rocky.toml")),
            models,
            tables,
        );
        Ok(rocky_ai::residency::AiResidency::for_data(
            project.as_ref(),
            &data,
        ))
    }

    /// The project-level compiler inputs, read from `rocky.toml`.
    ///
    /// One derivation for both compile paths — the initial
    /// [`Self::recompile`] and the debounced `didChange` pass. They used to
    /// disagree: `recompile` loaded `rocky.toml` while the incremental path
    /// built its `CompilerConfig` from `Default`, so W004 and the project
    /// `[freshness]` block were present on open and gone after the first
    /// keystroke.
    ///
    /// Project root = `models_dir.parent()`, the same assumption the
    /// schema-cache loader makes. A *missing* `rocky.toml` falls back to
    /// empty defaults, which is the "no project config" behaviour rather
    /// than an error: an editor must keep type-checking a models directory
    /// that has no project around it.
    ///
    /// The fourth element separates the other case: a `rocky.toml` that is
    /// present and unparseable (#1625). It used to be swallowed by `.ok()`, so
    /// W004 / W005 simply went quiet and the editor looked like a project
    /// that declares no masks and no freshness — indistinguishable from one
    /// that genuinely declares none. The LSP still compiles (staying usable
    /// on a broken config is the point of an editor surface), but the
    /// silence is now reported as W013 rather than being invisible.
    fn project_compiler_inputs(
        models_dir: &std::path::Path,
    ) -> (
        std::collections::BTreeMap<String, rocky_core::config::MaskEntry>,
        Vec<String>,
        rocky_core::config::ProjectFreshnessConfig,
        Option<String>,
    ) {
        let Some(toml_path) = Self::project_config_path(models_dir) else {
            return (Default::default(), Vec::new(), Default::default(), None);
        };
        match rocky_core::config::load_optional_project_config(Some(&toml_path)) {
            // A project with no `rocky.toml` declares nothing, and that is
            // an ordinary fact rather than a failure to read.
            Ok(None) => (Default::default(), Vec::new(), Default::default(), None),
            Ok(Some(c)) => (c.mask, c.classifications.allow_unmasked, c.freshness, None),
            Err(e) => (
                Default::default(),
                Vec::new(),
                Default::default(),
                Some(format!("{} could not be read: {e}", toml_path.display())),
            ),
        }
    }

    async fn recompile(&self) {
        let models_dir = self.models_dir.read().await;
        let Some(ref dir) = *models_dir else { return };

        // Plug cached warehouse schemas into the LSP typecheck so
        // `FROM <schema>.<table>` inlay hints and hover types resolve
        // against real columns instead of `Unknown`.
        let dir_path = std::path::PathBuf::from(dir);
        let source_schemas = Self::load_cached_source_schemas(
            &dir_path,
            &self.schema_cache_throttle,
            // LSP throttle key: once-per-session per project (models_dir).
            // PR 2 will extend the suffix with a cache-version counter.
            dir,
        )
        .await;

        // Load `rocky.toml` so the W004 classification-tag check + W005
        // freshness coverage check fire in the LSP, and so a model with no
        // `[freshness]` block of its own carries the project's.
        let (mask, allow_unmasked, project_freshness, config_unreadable) =
            Self::project_compiler_inputs(&dir_path);
        Self::publish_project_config_diagnostic(
            &self.client,
            &self.config_diagnostic_published,
            &dir_path,
            config_unreadable.as_deref(),
        )
        .await;

        let cast_targets = CastTargets::resolve(&dir_path);
        let config = CompilerConfig {
            models_dir: dir_path.clone(),
            contracts_dir: None,
            required_explicit_contract_model: None,
            source_schemas,
            mask,
            allow_unmasked,
            project_freshness,
            run_vars: rocky_core::run_vars::RunVars::new(),
            source_provenance: Default::default(),
            strict_contracts: false,
            // Diagnostics and symbols map onto the authored text, so keep it
            // rather than the ephemeral-inlined form.
            preserve_authored_sql: true,
            external_dependencies: Default::default(),
            project: None,
            // A full compile: resolve each model's warehouse afresh, as
            // `rocky compile` does. Kept for the edits that follow once
            // this compile's result is the stored one.
            target_dialects: cast_targets.targets.clone(),
        };

        // Read before the generation is taken (see `compile_failed`).
        let stores_at_start = self.published_files.stores();
        let generation = self.published_files.begin_compile();
        match rocky_compiler::compile::compile_refusing_unparseable_models(&config) {
            Ok(mut result) => {
                #[cfg(test)]
                publish_gate::wait(&dir_path).await;
                apply_project_gates(&dir_path, &mut result);
                if self.publish_diagnostics(generation, result).await {
                    self.cast_targets.keep(generation, cast_targets);
                } else {
                    // A newer compile was stored first. When it is a
                    // debounced incremental pass, it started from the result
                    // stored before this compile and marked only its own
                    // files, so whatever this compile read from disk and
                    // nothing else recorded (the file `did_save` saved, with
                    // a client that sends no watched-file events) is not in
                    // it, and would be lost for the session. Schedule a full
                    // compile: this one read every file, so only another
                    // full compile is sure to see them all. Keeping this
                    // result instead would drop the newer pass's own edit,
                    // which this compile may have read before it was made.
                    self.schedule_recompile([None]);
                }
            }
            Err(e) => {
                info!(error = %e, "LSP compilation failed");
                #[cfg(test)]
                {
                    publish_gate::wait_failure(&dir_path).await;
                    publish_gate::wait(&dir_path).await;
                }
                // This compile read every file, and its result is not stored.
                // The next debounced pass would start from the result stored
                // before it and mark only its own files, so the file
                // `did_save` saved would keep its old types for the session.
                // Make the next recompile a full one (see `carry`). At
                // startup nothing is stored, so the next one is full anyway.
                // Kept before the failure is recorded, so a compile stored
                // after the record finds the mark.
                self.recompile_pending.carry(None);
                // A newer compile that failed still outranks an older one
                // that may yet succeed: that one must not publish over it.
                let overlapped = self
                    .published_files
                    .compile_failed(generation, stores_at_start)
                    .await;
                // Another compile ran while this one did, and may have taken
                // the change that would take the mark: compile in full now.
                if overlapped {
                    self.schedule_carried_recompile();
                }
                // The log line above is the only place this failure went.
                // The editor was left with NOTHING: no diagnostic (none was
                // built), no message. A models directory that is a dangling
                // link, a `_defaults.toml` that cannot be read, a contract
                // that cannot be resolved — each produced a silent, empty
                // editor (#1817). Tell the client, so the silence is not
                // mistaken for a clean project.
                self.client
                    .show_message(
                        tower_lsp::lsp_types::MessageType::ERROR,
                        format!("Rocky: compiling the project's models failed: {e}"),
                    )
                    .await;
                // `ProjectError::RockyParse` aborts the compile pipeline
                // before any `Diagnostic` is built, so the LSP would
                // otherwise leave the editor with no feedback at all.
                // Re-parse each `.rocky` file in `models_dir` and publish
                // a synthetic E028 diagnostic for any that fail — this
                // feeds the AI auto-fix arm in `code_action`.
                Self::publish_dsl_parse_diagnostics(
                    &self.client,
                    &self.published_files,
                    &self.salsa_db,
                    &self.salsa_sources,
                    &dir_path,
                )
                .await;
            }
        }
    }

    /// Re-parse every `.rocky` file under `models_dir` and publish a
    /// synthetic LSP diagnostic with code `E028` for any that fail. Runs
    /// only on a compile-pipeline failure — the compiler's own diagnostic
    /// stream is empty in that case because the project loader bails on
    /// the first parse error before any `Diagnostic` is produced.
    ///
    /// If the file already has a `SourceFile` in the salsa db (i.e. the
    /// editor has opened it and we've been receiving `didChange`
    /// notifications), the parse runs through the memoized
    /// [`parse_file`](rocky_lang::incremental::parse_file) tracked query
    /// against the live editor buffer — no disk read, and the result
    /// stays cached for the next compile-pipeline failure that re-enters
    /// this function. Files that have never been opened in the editor
    /// fall back to the original `read_to_string` + `rocky_lang::parse`
    /// path so cold-start projects (compile triggered before any
    /// `didOpen`) still surface E028 for syntactically-broken `.rocky`
    /// files.
    ///
    /// Each file that gets an E028 is remembered in
    /// [`PublishedState::parse_files`], so the next successful compile
    /// clears it, and a file that parses again while the compile still fails
    /// is cleared here. An associated fn because the debounced `didChange`
    /// pass runs in a spawned task that holds clones, not `&self`.
    async fn publish_dsl_parse_diagnostics(
        client: &Client,
        published: &PublishedDiagnostics,
        salsa_db: &Mutex<RockyDatabase>,
        salsa_sources: &RwLock<HashMap<Url, SourceFile>>,
        models_dir: &std::path::Path,
    ) {
        // Collect the `.rocky` paths off the async worker: the directory scan
        // is blocking I/O and this runs on LSP cold start (and after every
        // compile), so a large or slow models dir would otherwise stall the
        // tower-lsp task. Nested `Ok(Ok(..))`: outer is the `JoinError`, inner
        // is the `read_dir` result.
        let dir = models_dir.to_path_buf();
        let scan = tokio::task::spawn_blocking(move || {
            let mut paths = Vec::new();
            for entry in std::fs::read_dir(&dir)?.flatten() {
                let path = entry.path();
                if path.extension().and_then(|s| s.to_str()) == Some("rocky") {
                    paths.push(path);
                }
            }
            Ok::<Vec<std::path::PathBuf>, std::io::Error>(paths)
        })
        .await;
        let Ok(Ok(rocky_paths)) = scan else {
            return;
        };
        for path in rocky_paths {
            let Ok(uri) = Url::from_file_path(&path) else {
                continue;
            };

            // Salsa fast path: editor-opened file → use the buffer that
            // backs the IDE's current view (not stale disk content) and
            // memoize the parse so a series of compile failures during
            // an active edit doesn't re-parse the same broken file on
            // every keystroke.
            let salsa_source = salsa_sources.read().await.get(&uri).copied();
            let (content, parse_outcome) = if let Some(source) = salsa_source {
                let db = salsa_db.lock().await;
                let text = source.text(&*db).clone();
                let outcome = rocky_lang::incremental::parse_file(&*db, source);
                drop(db);
                (
                    text,
                    outcome.map(|_| ()).map_err(|err_arc| (*err_arc).clone()),
                )
            } else {
                // Cold-start fallback: file not in salsa db yet (no
                // `didOpen` seen). Match the legacy behaviour and re-read
                // from disk (async so the read doesn't block the worker); the
                // parse runs through the original `rocky_lang::parse` because
                // we don't have a salsa input to hang the memoization off.
                let Ok(content) = tokio::fs::read_to_string(&path).await else {
                    continue;
                };
                let outcome = match rocky_lang::parse(&content) {
                    Ok(_) => Ok(()),
                    Err(err) => Err(err.to_string()),
                };
                (content, outcome)
            };

            // No parse failure → no synthetic diagnostic to emit. The
            // compile pipeline that called us is the source of truth
            // for non-parse diagnostics.
            if parse_outcome.is_ok() {
                // Fixed since the last failure: take its E028 off the editor.
                let mut last = published.state.lock().await;
                if last.parse_files.remove(&uri) {
                    client.publish_diagnostics(uri, Vec::new(), None).await;
                }
                continue;
            }

            // Re-parse just for span info — the salsa cache hit above
            // returns a stringified error (incremental.rs maps the
            // `ParseError` through `to_string` because cached values
            // need `SalsaValue`, `PartialEq`, and—in clone return
            // mode—`Clone`). The structured `ParseError` is what
            // `lsp_range_from_parse_error` needs to compute a real
            // squiggle range. Parsing the same content a second time
            // here only fires on the error path (rare; bounded by the
            // number of broken .rocky files in the project).
            let Err(parse_err) = rocky_lang::parse(&content) else {
                continue;
            };
            let (range, message) = lsp_range_from_parse_error(&parse_err, &content);
            let diag = Diagnostic {
                range,
                severity: Some(DiagnosticSeverity::ERROR),
                code: Some(NumberOrString::String(E028.to_string())),
                source: Some("rocky".to_string()),
                message,
                ..Default::default()
            };
            let mut last = published.state.lock().await;
            last.parse_files.insert(uri.clone());
            client.publish_diagnostics(uri, vec![diag], None).await;
        }
    }

    /// Publish (or clear) the W013 squiggle on `rocky.toml` itself (#1625).
    ///
    /// The project config is not a model, so a compiler `Diagnostic` cannot
    /// carry it: [`Self::publish_diagnostics`] resolves every diagnostic to
    /// a model file and `continue`s past anything it cannot place, so a
    /// project-scoped one would be silently dropped — which is the exact
    /// failure this fixes. It goes straight to the file it is about.
    ///
    /// Called on every compile, but it only WRITES when the answer changed:
    /// it publishes once when the config goes bad and clears once when it is
    /// fixed. A squiggle that outlived the fix would be its own lie, so the
    /// clear is not optional — but it happens once, not on every keystroke.
    ///
    /// `published` carries that state, and tracking it is not an
    /// optimisation. `Client::publish_diagnostics` sends into tower-lsp's
    /// outgoing channel, and the `initialized` handler awaits the startup
    /// compile — so against a client that has not begun draining the socket
    /// yet, a message written on every compile deadlocks the handshake. The
    /// protocol-level test below is exactly that client. Writing only on a
    /// transition means the ordinary path puts nothing on the wire at all.
    ///
    /// An associated fn rather than a method because the debounced
    /// `did_change` recompile runs in a spawned task that holds clones, not
    /// `&self`.
    async fn publish_project_config_diagnostic(
        client: &Client,
        published: &AtomicBool,
        models_dir: &std::path::Path,
        reason: Option<&str>,
    ) {
        // Nothing to say and nothing outstanding: stay off the wire.
        if reason.is_none() && !published.load(Ordering::SeqCst) {
            return;
        }
        let Some(toml_path) = Self::project_config_path(models_dir) else {
            return;
        };
        let Ok(uri) = Url::from_file_path(&toml_path) else {
            return;
        };
        let diags = match reason {
            None => Vec::new(),
            Some(reason) => vec![Diagnostic {
                range: Range::default(),
                severity: Some(DiagnosticSeverity::WARNING),
                code: Some(NumberOrString::String(
                    rocky_compiler::diagnostic::W013.to_string(),
                )),
                source: Some("rocky".to_string()),
                message: format!(
                    "{reason}\n\nThe models still type-check, but every project-level check \
                     is silent because this file could not be parsed: masking (W004), the \
                     project [freshness] default (W005), and the cached warehouse schemas all \
                     came through empty \u{2014} indistinguishable from a project that declares \
                     none of them."
                ),
                ..Default::default()
            }],
        };
        published.store(reason.is_some(), Ordering::SeqCst);
        client.publish_diagnostics(uri, diags, None).await;
    }

    /// Read `rocky.toml` from the project root and return its URI + raw
    /// contents. Returns `None` when no `models_dir` is configured or the
    /// file is unreadable — callers fall back to skipping arms that need
    /// to edit the project config.
    async fn load_rocky_toml(&self) -> Option<(tower_lsp::lsp_types::Url, String)> {
        let models_dir = self.models_dir.read().await;
        let dir = models_dir.as_ref()?;
        let toml_path = std::path::PathBuf::from(dir).parent()?.join("rocky.toml");
        let text = tokio::fs::read_to_string(&toml_path).await.ok()?;
        let uri = Url::from_file_path(&toml_path).ok()?;
        Some((uri, text))
    }

    /// Read a model's sidecar `.toml` and return its URI + raw contents.
    /// `model_file_path` is the model's `.sql` (or `.rocky`) source path;
    /// the sidecar is the same path with a `.toml` extension. Returns
    /// A missing or unreadable sidecar reads as empty: the AI edit creates
    /// the `[freshness]` block in a fresh file via
    /// [`end_of_document_position`]. `None` when the model keeps its settings
    /// in `---toml` frontmatter, which a new sidecar would replace — the W005
    /// AI arm then skips itself.
    async fn load_model_sidecar(
        model_file_path: &std::path::Path,
    ) -> Option<(tower_lsp::lsp_types::Url, String)> {
        // A new sidecar would replace the model's `---toml` frontmatter.
        if rocky_core::models::settings_are_inline(model_file_path).unwrap_or(true) {
            return None;
        }
        let sidecar_path = model_file_path.with_extension("toml");
        let text = tokio::fs::read_to_string(&sidecar_path)
            .await
            .unwrap_or_default();
        let uri = Url::from_file_path(&sidecar_path).ok()?;
        Some((uri, text))
    }

    /// Load the persisted schema cache for use as
    /// `CompilerConfig.source_schemas`. Mirrors
    /// `rocky-cli::source_schemas::load_cached_source_schemas` but (a)
    /// reuses the LSP's per-session throttle so the info log doesn't
    /// fire on every recompile, and (b) resolves the state file via
    /// [`lsp_state_path`] so the LSP observes the same file the CLI writes
    /// to, including under `--state-path`, `--state-namespace` and
    /// `[state] namespacing` (#2587).
    ///
    /// Honours `[cache.schemas]` from the project's `rocky.toml` (found
    /// one level above `models_dir` — the same `<root>/models` layout the
    /// `initialize` handler already assumes). Missing or invalid config
    /// falls back to defaults (`enabled = true`, 24h TTL) so a
    /// zero-config project behaves like the CLI would.
    async fn load_cached_source_schemas(
        models_dir: &std::path::Path,
        throttle: &SchemaCacheThrottle,
        throttle_key: &str,
    ) -> HashMap<String, Vec<rocky_compiler::types::TypedColumn>> {
        // Derive the project root as `models_dir.parent()` and read the
        // project's `rocky.toml`. The LSP `initialize` handler sets
        // `models_dir = <root>/models`, so the parent is the project root.
        // Missing file / parse error -> defaults; this keeps the behaviour
        // continuous with the CLI's `load_cached_source_schemas`.
        let schema_cache_config = models_dir
            .parent()
            .map(|root| root.join("rocky.toml"))
            .and_then(|toml_path| {
                if !toml_path.exists() {
                    return None;
                }
                // A config the CLI refuses (V060, V061, a parse error) still
                // falls back to defaults here, but says why.
                rocky_core::config::load_rocky_config(&toml_path)
                    .map_err(|e| {
                        tracing::warn!(
                            path = %toml_path.display(),
                            "rocky.toml did not load, so the schema cache uses its defaults: {e}"
                        );
                    })
                    .ok()
            })
            .map(|c| c.cache.schemas)
            .unwrap_or_default();

        if !schema_cache_config.enabled {
            return HashMap::new();
        }

        // The store the CLI writes the cache to, under the same flags and
        // `[state] namespacing` (#2587).
        let state_path = lsp_state_path(
            models_dir,
            STATE_LOCATION.get_or_init(StateLocation::default),
        );
        if !state_path.exists() {
            return HashMap::new();
        }

        // The redb open + scan are sync work that can sleep up to ~250ms
        // when contending with a CLI process for the state-file flock
        // (see `StateStore::open_redb_with_retry`). Doing that on a Tokio
        // worker would intermittently starve the LSP under heavy typing.
        // Move it onto the blocking pool. The throttle log below stays on
        // the async runtime because it awaits a tokio mutex.
        let ttl = schema_cache_config.ttl();
        let map = match tokio::task::spawn_blocking(move || {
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
                tracing::debug!(error = %e, stage, "LSP schema cache: {stage} failed");
                return HashMap::new();
            }
            Err(join_err) => {
                tracing::debug!(error = %join_err, "LSP schema cache: blocking task join failed");
                return HashMap::new();
            }
        };

        if !map.is_empty() && throttle.mark_logged(throttle_key).await {
            info!(
                target: "rocky::schema_cache",
                sources_hit = map.len(),
                "schema cache: {} source(s) hit — run `rocky run` (PR 2 write tap) or \
                 `rocky discover --with-schemas` (PR 3) to warm-cache more sources",
                map.len(),
            );
        }

        map
    }

    /// Publish and store `result` (see [`Self::publish_compile_diagnostics`]).
    /// Returns whether it was stored. When a compile failed since the last
    /// result was stored, it schedules the recompile for the files that
    /// failure kept: this result may not have them.
    async fn publish_diagnostics(&self, generation: u64, result: CompileResult) -> bool {
        let publication = Self::publish_compile_diagnostics(
            &self.client,
            &self.published_files,
            &self.compile_result,
            generation,
            result,
        )
        .await;
        if publication == Publication::StoredSinceFailure {
            self.schedule_carried_recompile();
        }
        publication.stored()
    }

    /// Publish the compile diagnostics, clear the files that had some at
    /// the last publication and have none now, and store `result` as the
    /// current compile result in `store`.
    ///
    /// `generation` is the value [`PublishedDiagnostics::begin_compile`]
    /// returned when the compile behind `result` started. A result older
    /// than the last one published (or than a newer compile that failed, see
    /// [`PublishedDiagnostics::compile_failed`]) is dropped and not stored: a
    /// slow compile that finishes after a newer one must not put back a
    /// diagnostic the newer one cleared, nor replace its stored result. A
    /// newer compile that FAILED does not drop it: that failure cleared
    /// nothing, and the older success is the last good result. The
    /// publication lock is held across the sends and the store, so two
    /// publications never interleave. Returns whether `result` was used,
    /// and whether a compile failed since the last result was stored.
    ///
    /// An associated fn because the debounced `didChange` pass runs in a
    /// spawned task that holds clones, not `&self`.
    async fn publish_compile_diagnostics(
        client: &Client,
        published: &PublishedDiagnostics,
        store: &RwLock<Option<CompileResult>>,
        generation: u64,
        result: CompileResult,
    ) -> Publication {
        // Only publishers take this lock; no client handler waits on it, so
        // holding it across a send cannot block the handler the send needs.
        // Handlers that read `store` never take it either, so waiting for
        // the write below cannot deadlock.
        let mut last = published.state.lock().await;
        if generation < last.generation {
            return Publication::Dropped;
        }
        // A result older than a newer failed compile is still the last good
        // one: the failure built nothing, so dropping it would leave the
        // editor and the stored result empty. It keeps the failure's E028
        // squiggles, which still stand; a result newer than every failure
        // clears them.
        let after_failure = generation < last.failed;
        let mut previous = last.files.clone();
        let mut current = diagnostics_by_uri(&result);
        if after_failure {
            // The failure's E028 files stay as the failure left them: this
            // older result neither clears nor overwrites their squiggles.
            previous.retain(|uri| !last.parse_files.contains(uri));
            current.retain(|uri, _| !last.parse_files.contains(uri));
        } else {
            previous.extend(last.parse_files.drain());
        }
        let (outgoing, now) = plan_publication(&previous, current);
        last.files = now;
        last.generation = generation;
        for (uri, diags) in outgoing {
            client.publish_diagnostics(uri, diags, None).await;
        }
        *store.write().await = Some(result);
        published
            .behind_failure
            .store(after_failure, Ordering::SeqCst);
        published.stores.fetch_add(1, Ordering::SeqCst);
        // A failure recorded since the last store kept its files, and this
        // result may not have them: it is older than the failure, or it took
        // its files before the failure kept them. A failure recorded before
        // the last store was handled by that store.
        if std::mem::take(&mut last.failed_since_store) {
            Publication::StoredSinceFailure
        } else {
            Publication::Stored
        }
    }

    /// Find the model name for a given file URI.
    fn model_for_uri<'a>(
        &self,
        result: &'a CompileResult,
        uri: &Url,
    ) -> Option<&'a rocky_core::models::Model> {
        let file_path = uri.to_file_path().ok()?;
        result
            .project
            .models
            .iter()
            .find(|m| m.file_path == file_path)
    }

    /// Get the word at a cursor position in document text.
    fn word_at_position(text: &str, line: u32, col: u32) -> Option<String> {
        let target_line = text.lines().nth(line as usize)?;
        // `col` is a UTF-16 code-unit offset (LSP `Position.character`); convert
        // it to a byte offset before slicing or we panic on any multibyte char
        // before the cursor.
        let col = utf16_to_byte_offset(target_line, col as usize);

        let start = target_line[..col]
            .rfind(|c: char| !c.is_alphanumeric() && c != '_')
            .map(|i| i + 1)
            .unwrap_or(0);
        let end = target_line[col..]
            .find(|c: char| !c.is_alphanumeric() && c != '_')
            .map(|i| i + col)
            .unwrap_or(target_line.len());

        let word = &target_line[start..end];
        if word.is_empty() {
            None
        } else {
            Some(word.to_string())
        }
    }

    /// Extract a macro name when the cursor is on `@macro_name(...)`.
    ///
    /// Returns the identifier portion (without `@`) if the cursor sits on
    /// or immediately after the `@` prefix of a macro invocation.
    fn macro_at_position(text: &str, line: u32, col: u32) -> Option<String> {
        let target_line = text.lines().nth(line as usize)?;
        // `col` is a UTF-16 code-unit offset; convert to a byte offset before
        // slicing (panics otherwise on a multibyte char before the cursor).
        let col = utf16_to_byte_offset(target_line, col as usize);

        // Walk left from cursor to find the identifier start.
        let start = target_line[..col]
            .rfind(|c: char| !c.is_alphanumeric() && c != '_')
            .map(|i| i + 1)
            .unwrap_or(0);
        // Walk right from cursor to find identifier end.
        let end = target_line[col..]
            .find(|c: char| !c.is_alphanumeric() && c != '_')
            .map(|i| i + col)
            .unwrap_or(target_line.len());

        if start == 0 {
            return None;
        }

        // The character immediately before `start` must be `@`.
        let prefix_pos = start - 1;
        if target_line.as_bytes().get(prefix_pos).copied() != Some(b'@') {
            return None;
        }

        // And the character after the name should be `(` (macro call, not
        // a bare `@identifier` like `@start_date`).
        if target_line.as_bytes().get(end).copied() != Some(b'(') {
            return None;
        }

        let name = &target_line[start..end];
        if name.is_empty() {
            None
        } else {
            Some(name.to_string())
        }
    }

    /// The open buffer for `file`, under the URI the client opened it with.
    ///
    /// Matched by path: a client can encode a URI another way than
    /// [`Url::from_file_path`] does, such as `%40` for `@`.
    async fn open_document(&self, file: &Path) -> Option<(Url, String)> {
        self.documents.read().await.iter().find_map(|(key, text)| {
            let uri = Url::parse(key).ok()?;
            let path = uri.to_file_path().ok()?;
            same_file(&path, file).then(|| (uri, text.clone()))
        })
    }

    /// An open `.sql` or `.rocky` file whose unsaved text names `name`.
    ///
    /// The compiler reads saved files, so a mention typed since the last save
    /// has no reference in `result`. An unsaved change that leaves the
    /// compiled SQL as it is does not count.
    async fn unsaved_mention(&self, result: &CompileResult, name: &str) -> Option<PathBuf> {
        let open: Vec<(PathBuf, String)> = self
            .documents
            .read()
            .await
            .iter()
            .filter(|(_, text)| {
                text.split(|c: char| !c.is_alphanumeric() && c != '_')
                    .any(|word| word.eq_ignore_ascii_case(name))
            })
            .filter_map(|(key, text)| {
                let path = Url::parse(key).ok()?.to_file_path().ok()?;
                let is_model_file = path.extension().is_some_and(|e| e == "sql" || e == "rocky");
                is_model_file.then(|| (path, text.clone()))
            })
            .collect();
        for (path, text) in open {
            let saved = tokio::fs::read_to_string(&path).await.ok();
            let compiled = || {
                result.project.models.iter().any(|m| {
                    authored_sql_start(&text, &m.sql).is_some() && same_file(&m.file_path, &path)
                })
            };
            if saved.as_ref() != Some(&text) && !compiled() {
                return Some(path);
            }
        }
        None
    }

    /// Where the reference `r` to `name` is in the file that holds it.
    ///
    /// `r` is a position in the compiled SQL, which is not always the text of
    /// the file (#3275). `None` when `name` has no known place in the file.
    async fn locate_ref(
        &self,
        result: &CompileResult,
        r: &RefLocation,
        name: &str,
    ) -> Option<Location> {
        let model = result
            .project
            .models
            .iter()
            .find(|m| m.file_path == r.file)?;
        let (uri, document) = match self.open_document(&r.file).await {
            Some(open) => open,
            None => (
                Url::from_file_path(&r.file).ok()?,
                tokio::fs::read_to_string(&r.file).await.ok()?,
            ),
        };
        let range = ref_range(&document, &model.sql, r, name)?;
        Some(Location { uri, range })
    }

    /// Compute pre-delta semantic tokens for a model, using the cache
    /// when the SQL hash is unchanged. Shared between
    /// `semantic_tokens_full` and `semantic_tokens_range` (§P3.4) so
    /// the range path benefits from the same caching.
    async fn compute_or_load_semantic_tokens(
        &self,
        result: &CompileResult,
        uri_str: &str,
        model: &rocky_core::models::Model,
    ) -> Vec<(u32, u32, u32, u32)> {
        let sql_hash = {
            use std::collections::hash_map::DefaultHasher;
            use std::hash::{Hash, Hasher};
            let mut h = DefaultHasher::new();
            model.sql.hash(&mut h);
            h.finish()
        };
        if let Some((cached_hash, cached_tokens)) =
            self.semantic_tokens_cache.read().await.get(uri_str)
            && *cached_hash == sql_hash
        {
            return cached_tokens.clone();
        }

        let model_names: std::collections::HashSet<&str> = result
            .project
            .models
            .iter()
            .map(|m| m.config.name.as_str())
            .collect();
        let func_names: std::collections::HashSet<&str> =
            SQL_FUNCTIONS.iter().map(|(name, _)| *name).collect();

        let mut tokens: Vec<(u32, u32, u32, u32)> = Vec::new();
        let dialect = result
            .project
            .target_dialects
            .parse_dialect(&model.config.name);
        if let Ok(stmts) = dialect.parse(&model.sql) {
            for stmt in &stmts {
                if let Statement::Query(query) = stmt {
                    collect_semantic_tokens_from_query(
                        query,
                        &model_names,
                        &func_names,
                        &mut tokens,
                    );
                }
            }
        }
        tokens.sort_by(|a, b| a.0.cmp(&b.0).then(a.1.cmp(&b.1)));

        self.semantic_tokens_cache
            .write()
            .await
            .insert(uri_str.to_string(), (sql_hash, tokens.clone()));
        tokens
    }
}

/// Filter pre-delta tokens to those falling within `range`. A token is
/// included if its starting `(line, col)` lies within the range — we
/// don't split tokens that straddle the boundary, which matches how
/// most editors render partial viewports (the off-screen tail is
/// invisible anyway).
fn filter_tokens_to_range(
    tokens: &[(u32, u32, u32, u32)],
    range: &Range,
) -> Vec<(u32, u32, u32, u32)> {
    let start = &range.start;
    let end = &range.end;
    tokens
        .iter()
        .filter(|(line, col, _, _)| {
            let after_start =
                *line > start.line || (*line == start.line && *col >= start.character);
            let before_end = *line < end.line || (*line == end.line && *col <= end.character);
            after_start && before_end
        })
        .copied()
        .collect()
}

/// Convert pre-delta `(line, col, len, type_idx)` tokens into the
/// delta-encoded wire format required by the LSP protocol. The first
/// token's deltas are taken relative to `(0, 0)`.
fn delta_encode_semantic_tokens(tokens: &[(u32, u32, u32, u32)]) -> Vec<SemanticToken> {
    let mut data = Vec::with_capacity(tokens.len());
    let mut prev_line = 0u32;
    let mut prev_col = 0u32;
    for (line, col, len, type_idx) in tokens {
        let delta_line = line - prev_line;
        let delta_col = if delta_line == 0 {
            col - prev_col
        } else {
            *col
        };
        data.push(SemanticToken {
            delta_line,
            delta_start: delta_col,
            length: *len,
            token_type: *type_idx,
            token_modifiers_bitset: 0,
        });
        prev_line = *line;
        prev_col = *col;
    }
    data
}

/// Failure modes for [`seed_salsa_source`] — surfaced to the LSP handler
/// so it can choose between "drop silently" (non-file URI) and "surface
/// as a diagnostic" (disk read failure).
#[derive(Debug, thiserror::Error)]
enum SeedSalsaError {
    /// The URI doesn't use the `file:` scheme — `to_file_path()`
    /// returned `Err`. The LSP spec permits `untitled:`, `vscode-remote:`,
    /// and other schemes; salsa wiring is only meaningful for on-disk
    /// files because [`read_source`] dedupes by canonical path.
    #[error("non-file URI; salsa wiring skipped")]
    NonFileUri,
    /// [`read_source`] failed (file missing, unreadable, etc.). The
    /// salsa db is **not** mutated on this path.
    #[error("read_source failed: {0}")]
    ReadSource(#[from] rocky_lang::incremental::ReadSourceError),
}

/// Bridge an LSP buffer (`uri` + `text`) into the salsa `RockyDatabase`.
///
/// Used by both `did_open` (cold-start: never seen this URI) and
/// `did_change` (warm path: URI already mapped). On the first call for
/// a given URI the helper looks up an existing [`SourceFile`] in
/// `sources`; if absent, it calls [`read_source`] to seed disk content
/// and inserts the resulting handle into `sources`. On every call it
/// then calls [`SourceFile::set_text`] with the editor buffer to bump
/// the salsa revision — except when the existing text already matches
/// (e.g. `did_open` immediately after `read_source` on a clean buffer
/// that matches disk), in which case the `set_text` is skipped so
/// salsa's backdating optimization sees an unchanged revision.
///
/// `&self` LSP handlers thread the two Arc fields in directly; the
/// signature here is structured so the tests can drive the same code
/// path without constructing a `tower_lsp::Client`.
async fn seed_salsa_source(
    salsa_db: &Arc<Mutex<RockyDatabase>>,
    salsa_sources: &Arc<RwLock<HashMap<Url, SourceFile>>>,
    uri: &Url,
    text: &str,
) -> std::result::Result<SourceFile, SeedSalsaError> {
    let path = uri
        .to_file_path()
        .map_err(|()| SeedSalsaError::NonFileUri)?;

    let existing = salsa_sources.read().await.get(uri).copied();
    let source = match existing {
        Some(s) => s,
        None => {
            let mut db = salsa_db.lock().await;
            let s = read_source(&mut db, path)?;
            drop(db);
            salsa_sources.write().await.insert(uri.clone(), s);
            s
        }
    };

    let mut db = salsa_db.lock().await;
    if source.text(&*db) != text {
        source.set_text(&mut *db).to(text.to_string());
    }
    Ok(source)
}

#[tower_lsp::async_trait]
impl LanguageServer for RockyLsp {
    async fn initialize(&self, params: InitializeParams) -> Result<InitializeResult> {
        self.watch_registration.store(
            client_registers_watched_files(&params.capabilities),
            Ordering::Release,
        );
        if let Some(root) = params.root_uri
            && let Ok(path) = root.to_file_path()
        {
            let models_path = path.join("models");
            // `exists()` follows a symlink, so a `models` entry that is a
            // dangling link read as "no models project" and the server sat
            // silent over it. Anything but a proven absence is a project.
            // The compile that follows then FAILS on the broken link, and
            // that failure reaches the editor as an error message from the
            // `recompile` failure arm — before this change it only reached
            // the server log, so admitting the project here would have
            // moved the silence rather than removed it (#1817).
            if rocky_core::path_presence::entry_is_present(&models_path) {
                *self.models_dir.write().await = Some(models_path.display().to_string());
                info!(path = %models_path.display(), "LSP found models directory");
            }
        }

        Ok(InitializeResult {
            capabilities: ServerCapabilities {
                text_document_sync: Some(TextDocumentSyncCapability::Kind(
                    TextDocumentSyncKind::FULL,
                )),
                hover_provider: Some(HoverProviderCapability::Simple(true)),
                definition_provider: Some(OneOf::Left(true)),
                references_provider: Some(OneOf::Left(true)),
                rename_provider: Some(OneOf::Right(RenameOptions {
                    prepare_provider: Some(true),
                    work_done_progress_options: WorkDoneProgressOptions::default(),
                })),
                completion_provider: Some(CompletionOptions {
                    resolve_provider: Some(false),
                    trigger_characters: Some(vec![".".to_string(), " ".to_string()]),
                    ..Default::default()
                }),
                document_symbol_provider: Some(OneOf::Left(true)),
                signature_help_provider: Some(SignatureHelpOptions {
                    trigger_characters: Some(vec!["(".to_string(), ",".to_string()]),
                    retrigger_characters: None,
                    work_done_progress_options: WorkDoneProgressOptions::default(),
                }),
                // `resolve_provider` is opt-in: the deterministic E010/E013
                // quickfix and the existing E001/E002/E003 fix-up paths fill
                // in `edit` synchronously. Only the AI fallback for E010/E013
                // returns an unresolved action whose `edit` is computed in
                // `code_action_resolve` (LLM call lives there).
                code_action_provider: Some(CodeActionProviderCapability::Options(
                    CodeActionOptions {
                        code_action_kinds: Some(vec![CodeActionKind::QUICKFIX]),
                        resolve_provider: Some(true),
                        work_done_progress_options: WorkDoneProgressOptions::default(),
                    },
                )),
                inlay_hint_provider: Some(OneOf::Left(true)),
                semantic_tokens_provider: Some(
                    SemanticTokensServerCapabilities::SemanticTokensOptions(
                        SemanticTokensOptions {
                            legend: SemanticTokensLegend {
                                token_types: SEMANTIC_TOKEN_TYPES.to_vec(),
                                token_modifiers: vec![],
                            },
                            full: Some(SemanticTokensFullOptions::Bool(true)),
                            // §P3.4 — advertise range support so editors
                            // (vscode-languageclient) send
                            // `textDocument/semanticTokens/range` on scroll
                            // instead of always requesting the full
                            // document. Server-side compute cost stays the
                            // same (cache hit) but response size drops to
                            // what the editor actually needs to render.
                            range: Some(true),
                            work_done_progress_options: WorkDoneProgressOptions::default(),
                        },
                    ),
                ),
                folding_range_provider: Some(FoldingRangeProviderCapability::Simple(true)),
                document_formatting_provider: Some(OneOf::Left(true)),
                ..Default::default()
            },
            ..Default::default()
        })
    }

    async fn initialized(&self, _: InitializedParams) {
        info!("Rocky LSP initialized");
        // Ask the client to send `didChangeWatchedFiles` for the project's
        // files, so a `_defaults.toml` or `groups/*.toml` edit reaches the
        // server in any editor, not only one configured to watch them.
        //
        // In a spawned task, never awaited here: `register_capability` is a
        // request, so it waits for the client's reply, and its send waits
        // for room in the outgoing channel. Awaited here, both would hold up
        // the handshake and the startup compile below, against a client that
        // has not begun reading yet (the deadlock `publish_project_config_
        // diagnostic` documents).
        if self.watch_registration.load(Ordering::Acquire) {
            let client = self.client.clone();
            tokio::spawn(async move {
                if let Err(err) = client
                    .register_capability(vec![watched_files_registration()])
                    .await
                {
                    tracing::warn!(
                        error = %err,
                        "the client refused the watched-files registration; \
                         a change to a file that is not open is seen only at the next compile",
                    );
                }
            });
        }
        self.recompile().await;
        self.init_done.store(true, Ordering::Release);
        self.init_notify.notify_waiters();
    }

    async fn shutdown(&self) -> Result<()> {
        Ok(())
    }

    async fn did_save(&self, _params: DidSaveTextDocumentParams) {
        self.recompile().await;
    }

    async fn did_open(&self, params: DidOpenTextDocumentParams) {
        let uri = params.text_document.uri.clone();
        let text = params.text_document.text;
        let uri_string = uri.to_string();

        // Same defensive size cap as `did_change` — a malicious or buggy
        // client could otherwise OOM the LSP with a single notification.
        if text.len() > MAX_DOCUMENT_BYTES {
            tracing::warn!(
                uri = %uri_string,
                bytes = text.len(),
                limit = MAX_DOCUMENT_BYTES,
                "did_open text exceeds size limit; dropping update",
            );
            return;
        }

        // Mirror the existing document store so completion / hover /
        // formatting handlers (which key off `self.documents`) see the
        // buffer immediately, regardless of whether the salsa wiring
        // below succeeds.
        self.documents
            .write()
            .await
            .insert(uri_string.clone(), text.clone());

        if let Err(err) = seed_salsa_source(&self.salsa_db, &self.salsa_sources, &uri, &text).await
        {
            // Surface as an LSP diagnostic — silently dropping would
            // leave the editor with no signal that the file
            // couldn't be loaded (e.g. permissions, broken
            // canonicalize). Salsa wiring is best-effort, so the
            // rest of the LSP keeps working off `self.documents`.
            match err {
                SeedSalsaError::NonFileUri => {
                    tracing::debug!(
                        uri = %uri_string,
                        "did_open: skipping salsa wiring for non-file URI",
                    );
                }
                SeedSalsaError::ReadSource(read_err) => {
                    let diag = Diagnostic {
                        range: Range::new(Position::new(0, 0), Position::new(0, 1)),
                        severity: Some(DiagnosticSeverity::WARNING),
                        code: Some(NumberOrString::String("rocky::read_source".to_string())),
                        source: Some("rocky".to_string()),
                        message: format!(
                            "failed to load source into incremental cache: {read_err}; \
                             falling back to non-memoized parse",
                        ),
                        ..Default::default()
                    };
                    self.client
                        .publish_diagnostics(uri.clone(), vec![diag], None)
                        .await;
                }
            }
        }
    }

    async fn did_close(&self, params: DidCloseTextDocumentParams) {
        // The buffer is gone, and the file can now change on disk without
        // a `didChange`, so later reads of it go to disk.
        self.documents
            .write()
            .await
            .remove(&params.text_document.uri.to_string());

        // Intentionally do NOT evict the salsa `SourceFile`. Re-opening
        // the same file is the common case for a re-launched editor
        // session, and keeping the entry means `parse_file` stays warm
        // across the close / re-open round-trip. The salsa storage cost is one
        // memoized `Arc<RockyFile>` per file — bounded by the
        // workspace size, not by editing churn.
    }

    async fn did_change(&self, params: DidChangeTextDocumentParams) {
        let uri = params.text_document.uri.clone();
        let uri_string = uri.to_string();
        let changed_file = uri.to_file_path().ok();
        // P3.2 buffer-hash short-circuit: if the incoming text is identical
        // to what's already cached for this URI, skip the document update
        // *and* the debounced recompile scheduling. Catches cursor-only
        // edits and undo→redo sequences where the editor replays
        // `didChange` with unchanged content.
        //
        // `rocky-server` only advertises `TextDocumentSyncKind::FULL`,
        // so every `params.content_changes` entry carries the entire
        // buffer text — no range-patching required. If the sync kind
        // is ever flipped to `INCREMENTAL`, this branch and the salsa
        // `set_text` below would need to fold patches into a buffer
        // first; that's a separate PR.
        let mut new_text: Option<String> = None;
        if let Some(change) = params.content_changes.into_iter().last() {
            // Refuse to cache pathologically large documents. tower-lsp
            // does not bound JSON-RPC payload size, so a buggy or
            // malicious client can OOM the server with a single
            // `didChange`. .rocky/.sql models in practice are < 1 MB;
            // 100 MB is several orders of magnitude above realistic
            // hand-written SQL.
            if change.text.len() > MAX_DOCUMENT_BYTES {
                tracing::warn!(
                    uri = %uri_string,
                    bytes = change.text.len(),
                    limit = MAX_DOCUMENT_BYTES,
                    "did_change text exceeds size limit; dropping update"
                );
                return;
            }
            let mut docs = self.documents.write().await;
            let unchanged = docs
                .get(&uri_string)
                .is_some_and(|current| current == &change.text);
            if unchanged {
                return;
            }
            docs.insert(uri_string.clone(), change.text.clone());
            new_text = Some(change.text);
        }

        // §P3.4: drop the stale semantic-token cache entry for this URI
        // so the next `semanticTokens/full` request rebuilds from the
        // updated SQL. (The content-hash gate would catch stale entries
        // anyway, but evicting now keeps the cache tight.)
        self.semantic_tokens_cache.write().await.remove(&uri_string);

        // Bump the salsa input revision so the next `parse_file` for
        // this URI re-parses. Sits AFTER the buffer-hash short-circuit
        // so cursor-only "edits" (where the editor replays `didChange`
        // with unchanged text) don't churn the cache. If `did_open`
        // was never received for this URI (e.g. tests that drive
        // `did_change` directly), the helper falls back to
        // `read_source` so the input still gets seeded.
        if let Some(text) = new_text
            && let Err(err) =
                seed_salsa_source(&self.salsa_db, &self.salsa_sources, &uri, &text).await
        {
            tracing::debug!(
                uri = %uri_string,
                "did_change: salsa update skipped ({err})",
            );
        }

        self.schedule_recompile([changed_file]);
    }

    /// A file the editor watches changed on disk: created, edited or
    /// deleted. The server registers [`WATCHED_FILE_GLOBS`] in `initialized`
    /// with a client that supports it, and the client then sends these for
    /// them, but `didChange` only for the open `.rocky` and `.sql` documents
    /// it selects, so a `_defaults.toml` or sidecar edit reaches the server
    /// through here alone.
    ///
    /// A path that two events name inside one debounce window joins one
    /// recompile ([`PendingRecompile::record`] keeps it once), so a client
    /// that also watches these files itself costs no second compile.
    ///
    /// It schedules the same debounced recompile as an edit, with every
    /// changed path, so the
    /// incremental compile marks the models a directory `_defaults.toml`
    /// governs. A changed `rocky.toml` still compiles in full
    /// (`CastTargets::kept`).
    ///
    /// A created or deleted file compiles in full: it can change which models
    /// a pipeline loads, and so the targets an incremental compile would keep
    /// (`CastTargets`).
    async fn did_change_watched_files(&self, params: DidChangeWatchedFilesParams) {
        self.schedule_recompile(params.changes.into_iter().map(|change| {
            if change.typ == FileChangeType::CHANGED {
                change.uri.to_file_path().ok()
            } else {
                None
            }
        }));
    }

    // ── Completion ──────────────────────────────────────────────────────────

    async fn completion(&self, params: CompletionParams) -> Result<Option<CompletionResponse>> {
        self.wait_for_init().await;
        let uri = params.text_document_position.text_document.uri.to_string();
        let pos = params.text_document_position.position;

        let docs = self.documents.read().await;
        let doc_text = match docs.get(&uri) {
            Some(text) => text.clone(),
            None => return Ok(None),
        };
        drop(docs);

        let context = get_completion_context(&doc_text, pos.line as usize, pos.character as usize);

        let lock = self.compile_result.read().await;
        let compile_result = lock.as_ref();

        let items = match context {
            CompletionContext::ModelReference => {
                let mut items = Vec::new();
                if let Some(result) = compile_result {
                    for model in &result.project.models {
                        items.push(CompletionItem {
                            label: model.config.name.clone(),
                            kind: Some(CompletionItemKind::CLASS),
                            detail: Some(format!(
                                "model ({})",
                                if model.config.name.contains('.') {
                                    "external"
                                } else {
                                    "local"
                                }
                            )),
                            ..Default::default()
                        });
                    }
                }
                items
            }
            CompletionContext::ColumnReference(ref qualifier) => match compile_result {
                Some(result) => {
                    let reader = Url::parse(&uri)
                        .ok()
                        .and_then(|url| self.model_for_uri(result, &url))
                        .map(|m| m.config.name.as_str());
                    column_reference_items(result, reader, qualifier)
                }
                None => Vec::new(),
            },
            CompletionContext::Function => SQL_FUNCTIONS
                .iter()
                .map(|(name, doc)| CompletionItem {
                    label: name.to_string(),
                    kind: Some(CompletionItemKind::FUNCTION),
                    detail: Some(doc.to_string()),
                    insert_text: Some(format!("{name}(")),
                    ..Default::default()
                })
                .collect(),
            CompletionContext::Unknown => {
                let mut items: Vec<CompletionItem> = SQL_FUNCTIONS
                    .iter()
                    .map(|(name, doc)| CompletionItem {
                        label: name.to_string(),
                        kind: Some(CompletionItemKind::FUNCTION),
                        detail: Some(doc.to_string()),
                        ..Default::default()
                    })
                    .collect();

                if let Some(result) = compile_result {
                    for model in &result.project.models {
                        items.push(CompletionItem {
                            label: model.config.name.clone(),
                            kind: Some(CompletionItemKind::CLASS),
                            detail: Some("model".to_string()),
                            ..Default::default()
                        });
                    }
                }

                // #1800: pipeline step keywords (`derive`, `take`, ...) are
                // only legal in the DSL. Gate on the file extension rather
                // than threading a new parameter through
                // `get_completion_context` — the same server also completes
                // `.sql` model files (`editors/vscode/src/lspClient.ts`
                // registers both), and none of these words are valid SQL.
                if uri_extension(&uri) == "rocky" {
                    for &keyword in ROCKY_STEP_KEYWORDS {
                        items.push(CompletionItem {
                            label: keyword.to_string(),
                            kind: Some(CompletionItemKind::KEYWORD),
                            detail: Some(rocky_step_keyword_detail(keyword).to_string()),
                            ..Default::default()
                        });
                    }
                }

                items
            }
        };

        if items.is_empty() {
            Ok(None)
        } else {
            Ok(Some(CompletionResponse::Array(items)))
        }
    }

    // ── Hover ───────────────────────────────────────────────────────────────

    async fn hover(&self, params: HoverParams) -> Result<Option<Hover>> {
        self.wait_for_init().await;
        let lock = self.compile_result.read().await;
        let Some(ref result) = *lock else {
            return Ok(None);
        };

        let uri = params.text_document_position_params.text_document.uri;
        let pos = params.text_document_position_params.position;

        // Get word under cursor for context-sensitive hover
        let docs = self.documents.read().await;
        let doc_text = docs.get(&uri.to_string()).cloned();
        drop(docs);

        let word = doc_text
            .as_deref()
            .and_then(|t| Self::word_at_position(t, pos.line, pos.character));

        // Check if hovering on a macro invocation (@macro_name)
        if let Some(macro_name) = doc_text
            .as_deref()
            .and_then(|t| Self::macro_at_position(t, pos.line, pos.character))
        {
            let models_dir = self.models_dir.read().await;
            if let Some(ref dir) = *models_dir {
                let macros_dir = std::path::PathBuf::from(dir).join("../macros");
                if macros_dir.is_dir()
                    && let Ok(macro_defs) = rocky_core::macros::load_macros_from_dir(&macros_dir)
                    && let Some(m) = macro_defs.iter().find(|m| m.name == macro_name)
                {
                    return Ok(Some(Hover {
                        contents: HoverContents::Markup(MarkupContent {
                            kind: MarkupKind::Markdown,
                            value: m.hover_markdown(),
                        }),
                        range: None,
                    }));
                }
            }
        }

        // A user-defined function (`functions/`) shows its declared signature.
        if let Some(ref w) = word
            && result.project.model(w).is_none()
            && let Some(udf) = result.semantic_graph.functions().get(w)
        {
            return Ok(Some(Hover {
                contents: HoverContents::Markup(MarkupContent {
                    kind: MarkupKind::Markdown,
                    value: udf.hover_markdown(),
                }),
                range: None,
            }));
        }

        // Check if hovering on a model name (could be a referenced model, not the current file's model)
        if let Some(ref w) = word
            && let Some(hover_model) = result.project.model(w)
        {
            let hover_name = &hover_model.config.name;
            let schema = result.semantic_graph.model_schema(hover_name);
            let typed_cols = result.type_check.typed_models.get(hover_name);

            let mut info_lines = vec![format!("**Model:** `{hover_name}`")];

            // Show intent if available
            if let Some(schema) = schema {
                if let Some(ref intent) = schema.intent {
                    info_lines.push(String::new());
                    info_lines.push(format!("> {intent}"));
                }

                info_lines.push(format!(
                    "\n**Upstream:** {}",
                    if schema.upstream.is_empty() {
                        "none (leaf)".to_string()
                    } else {
                        schema.upstream.join(", ")
                    }
                ));
                if !schema.downstream.is_empty() {
                    info_lines.push(format!("**Downstream:** {}", schema.downstream.join(", ")));
                }
            }

            // Show DAG-propagated cost hint if available.
            if let Some(cost_est) = compute_model_cost_hint(result, hover_name) {
                info_lines.push(String::new());
                if cost_est.estimated_compute_cost_usd > 0.0 {
                    info_lines.push(format!(
                        "**Est. cost:** ${:.6} ({} rows, {} bytes) — confidence: {}",
                        cost_est.estimated_compute_cost_usd,
                        format_number(cost_est.estimated_rows),
                        format_bytes(cost_est.estimated_bytes),
                        match cost_est.confidence {
                            rocky_core::cost::Confidence::High => "high",
                            rocky_core::cost::Confidence::Medium => "medium",
                            rocky_core::cost::Confidence::Low => "low",
                        },
                    ));
                } else {
                    info_lines.push(format!(
                        "**Est. rows:** {} ({} bytes) — confidence: {}",
                        format_number(cost_est.estimated_rows),
                        format_bytes(cost_est.estimated_bytes),
                        match cost_est.confidence {
                            rocky_core::cost::Confidence::High => "high",
                            rocky_core::cost::Confidence::Medium => "medium",
                            rocky_core::cost::Confidence::Low => "low",
                        },
                    ));
                }
            }

            if let Some(cols) = typed_cols {
                info_lines.push(String::new());
                info_lines.push("**Columns:**".to_string());
                for col in cols {
                    let nullable = if col.nullable { "?" } else { "" };
                    info_lines.push(format!(
                        "- `{}`: `{:?}{}`",
                        col.name, col.data_type, nullable
                    ));
                }
            }

            return Ok(Some(Hover {
                contents: HoverContents::Markup(MarkupContent {
                    kind: MarkupKind::Markdown,
                    value: info_lines.join("\n"),
                }),
                range: None,
            }));
        }

        // Check if hovering on a column name
        if let Some(ref w) = word {
            let current_model = self.model_for_uri(result, &uri);
            if let Some(model) = current_model {
                let model_name = &model.config.name;

                // Look for the column in the current model's typed columns
                if let Some(typed_cols) = result.type_check.typed_models.get(model_name)
                    && let Some(col) = typed_cols.iter().find(|c| c.name == *w)
                {
                    let value =
                        build_column_hover_markdown(col, model_name, &result.semantic_graph);

                    return Ok(Some(Hover {
                        contents: HoverContents::Markup(MarkupContent {
                            kind: MarkupKind::Markdown,
                            value,
                        }),
                        range: None,
                    }));
                }

                // Also check the columns of the upstream models the SQL reads
                // (for qualified refs like model.col). A model the reader lists
                // but whose name its read reaches another table is skipped
                // (#2695).
                {
                    for upstream_name in result.semantic_graph.read_upstream(model_name) {
                        if let Some(up_cols) = result.type_check.typed_models.get(upstream_name)
                            && let Some(col) = up_cols.iter().find(|c| c.name == *w)
                        {
                            let value = build_column_hover_markdown(
                                col,
                                upstream_name,
                                &result.semantic_graph,
                            );

                            return Ok(Some(Hover {
                                contents: HoverContents::Markup(MarkupContent {
                                    kind: MarkupKind::Markdown,
                                    value,
                                }),
                                range: None,
                            }));
                        }
                    }
                }
            }
        }

        // Fallback: show full model info for the current file
        let model = self.model_for_uri(result, &uri);
        let Some(model) = model else { return Ok(None) };
        let model_name = &model.config.name;
        let typed_cols = result.type_check.typed_models.get(model_name);

        let mut info_lines = vec![format!("**Model:** `{model_name}`")];
        if let Some(cols) = typed_cols {
            info_lines.push(format!("**Columns:** {}", cols.len()));
        }

        Ok(Some(Hover {
            contents: HoverContents::Markup(MarkupContent {
                kind: MarkupKind::Markdown,
                value: info_lines.join("\n"),
            }),
            range: None,
        }))
    }

    // ── Go to Definition ────────────────────────────────────────────────────

    async fn goto_definition(
        &self,
        params: GotoDefinitionParams,
    ) -> Result<Option<GotoDefinitionResponse>> {
        self.wait_for_init().await;
        let lock = self.compile_result.read().await;
        let Some(ref result) = *lock else {
            return Ok(None);
        };

        let uri = params.text_document_position_params.text_document.uri;
        let pos = params.text_document_position_params.position;

        let docs = self.documents.read().await;
        let doc_text = docs.get(&uri.to_string()).cloned();
        drop(docs);

        let word = doc_text
            .as_deref()
            .and_then(|t| Self::word_at_position(t, pos.line, pos.character));
        let Some(word) = word else { return Ok(None) };

        // 1. Check if the word is a model name → jump to that model's file
        if let Some(target_model) = result.project.model(&word) {
            let target_path = std::path::Path::new(&target_model.file_path);
            if let Ok(target_uri) = Url::from_file_path(target_path) {
                return Ok(Some(GotoDefinitionResponse::Scalar(Location {
                    uri: target_uri,
                    range: Range::new(Position::new(0, 0), Position::new(0, 0)),
                })));
            }
        }

        // 2. Check if it's a column name → trace lineage to find upstream definition
        let current_model = self.model_for_uri(result, &uri);
        if let Some(model) = current_model {
            let model_name = &model.config.name;
            let edges = result.semantic_graph.trace_column(model_name, &word);

            // Find the deepest source (leaf of the lineage trace)
            if let Some(source_edge) = edges.last() {
                // The model the read reaches, not the one its spelling names
                // (#2695): a source table ends the trace.
                if let Some(source_model) = result
                    .semantic_graph
                    .edge_source_model(source_edge)
                    .and_then(|name| result.project.model(name))
                {
                    let target_path = std::path::Path::new(&source_model.file_path);
                    if let Ok(target_uri) = Url::from_file_path(target_path) {
                        // Try to find the column's position in the source model's SQL
                        let col_line =
                            find_column_line_in_sql(&source_model.sql, &source_edge.source.column);
                        return Ok(Some(GotoDefinitionResponse::Scalar(Location {
                            uri: target_uri,
                            range: Range::new(
                                Position::new(col_line, 0),
                                Position::new(col_line, 0),
                            ),
                        })));
                    }
                }
            }

            // 3. Fallback: if the column exists in an upstream model the SQL
            //    reads, go there
            {
                for upstream_name in result.semantic_graph.read_upstream(model_name) {
                    if let Some(up_cols) = result.type_check.typed_models.get(upstream_name)
                        && up_cols.iter().any(|c| c.name == word)
                        && let Some(upstream_model) = result.project.model(upstream_name)
                    {
                        let target_path = std::path::Path::new(&upstream_model.file_path);
                        if let Ok(target_uri) = Url::from_file_path(target_path) {
                            let col_line = find_column_line_in_sql(&upstream_model.sql, &word);
                            return Ok(Some(GotoDefinitionResponse::Scalar(Location {
                                uri: target_uri,
                                range: Range::new(
                                    Position::new(col_line, 0),
                                    Position::new(col_line, 0),
                                ),
                            })));
                        }
                    }
                }
            }
        }

        Ok(None)
    }

    // ── Find References (Phase 1A) ──────────────────────────────────────────

    async fn references(&self, params: ReferenceParams) -> Result<Option<Vec<Location>>> {
        self.wait_for_init().await;
        let lock = self.compile_result.read().await;
        let Some(ref result) = *lock else {
            return Ok(None);
        };

        let uri = &params.text_document_position.text_document.uri;
        let pos = params.text_document_position.position;
        let ref_map = &result.type_check.reference_map;

        let docs = self.documents.read().await;
        let doc_text = docs.get(&uri.to_string()).cloned();
        drop(docs);

        let word = doc_text
            .as_deref()
            .and_then(|t| Self::word_at_position(t, pos.line, pos.character));
        let Some(word) = word else { return Ok(None) };

        // Check if it's a model name
        if let Some(refs) = ref_map.model_refs.get(&word) {
            let mut locations = Vec::new();
            for r in refs {
                locations.extend(self.locate_ref(result, r, &word).await);
            }
            if !locations.is_empty() {
                return Ok(Some(locations));
            }
        }

        // Check if it's a column name (search all (model, column) pairs)
        let mut locations = Vec::new();
        for ((_, col_name), refs) in &ref_map.column_refs {
            if col_name == &word {
                for r in refs {
                    locations.extend(self.locate_ref(result, r, &word).await);
                }
            }
        }
        if !locations.is_empty() {
            return Ok(Some(locations));
        }

        Ok(None)
    }

    // ── Rename (Phase 1B) ───────────────────────────────────────────────────

    async fn prepare_rename(
        &self,
        params: TextDocumentPositionParams,
    ) -> Result<Option<PrepareRenameResponse>> {
        self.wait_for_init().await;
        let lock = self.compile_result.read().await;
        let Some(ref result) = *lock else {
            return Ok(None);
        };

        let docs = self.documents.read().await;
        let doc_text = docs.get(&params.text_document.uri.to_string()).cloned();
        drop(docs);

        let word = doc_text.as_deref().and_then(|t| {
            Self::word_at_position(t, params.position.line, params.position.character)
        });
        let Some(word) = word else { return Ok(None) };

        let ref_map = &result.type_check.reference_map;

        // Allow rename if it's a known model or a referenced column
        let is_model =
            ref_map.model_refs.contains_key(&word) || ref_map.model_defs.contains_key(&word);
        let is_column = ref_map.column_refs.keys().any(|(_, c)| c == &word);

        if is_model || is_column {
            Ok(Some(PrepareRenameResponse::DefaultBehavior {
                default_behavior: true,
            }))
        } else {
            Ok(None)
        }
    }

    async fn rename(&self, params: RenameParams) -> Result<Option<WorkspaceEdit>> {
        self.wait_for_init().await;
        let lock = self.compile_result.read().await;
        let Some(ref result) = *lock else {
            return Ok(None);
        };

        let uri = &params.text_document_position.text_document.uri;
        let pos = params.text_document_position.position;
        let new_name = &params.new_name;
        let ref_map = &result.type_check.reference_map;

        let docs = self.documents.read().await;
        let doc_text = docs.get(&uri.to_string()).cloned();
        drop(docs);

        let word = doc_text
            .as_deref()
            .and_then(|t| Self::word_at_position(t, pos.line, pos.character));
        let Some(word) = word else { return Ok(None) };

        // The result does not hold the whole project: a reader it lacks would
        // keep the old name, and a model it lacks would pass for a column.
        if refused_a_model(result) || self.published_files.behind_failure() {
            return Err(tower_lsp::jsonrpc::Error::invalid_params(format!(
                "cannot rename `{word}`: the project does not compile, so some references are \
                 not known. Fix the reported errors, then rename again"
            )));
        }

        let mut changes: HashMap<Url, Vec<TextEdit>> = HashMap::new();

        // A column can share the model's name, so a model rename edits only the
        // references to the model. The compiler can bind a reference that is
        // written in another letter case, so this ignores case as it does.
        let is_model = result
            .project
            .models
            .iter()
            .any(|m| same_identifier(&m.config.name, &word, false));
        let refs: Vec<&RefLocation> = if is_model {
            ref_map
                .model_refs
                .get(&word)
                .into_iter()
                .flatten()
                .collect()
        } else {
            ref_map
                .column_refs
                .iter()
                .filter(|((_, col_name), _)| col_name == &word)
                .flat_map(|(_, refs)| refs)
                .collect()
        };

        if is_model && let Some(file) = self.unsaved_mention(result, &word).await {
            return Err(tower_lsp::jsonrpc::Error::invalid_params(format!(
                "cannot rename `{word}`: {} has unsaved changes and names it. Save the file, \
                 then rename again",
                file.display()
            )));
        }

        // The compiler does not record every place that names a model.
        if let Some(file) = untracked_mention(result, &word) {
            return Err(tower_lsp::jsonrpc::Error::invalid_params(format!(
                "cannot rename `{word}`: {} names it in a place the rename cannot edit (a \
                 quoted name, a subquery, a `UNION` branch, a CTE, a table qualifier, or a \
                 column or alias with the model's name)",
                file.display()
            )));
        }

        for r in refs {
            // A rename that skips a reference leaves the project broken, so
            // one unplaced reference refuses the whole rename.
            let Some(location) = self.locate_ref(result, r, &word).await else {
                return Err(tower_lsp::jsonrpc::Error::invalid_params(format!(
                    "cannot rename `{word}`: a reference in {} has no known place in the file \
                     (a `.rocky` model, a macro or variable, a quoted name, or a change not yet \
                     compiled)",
                    r.file.display()
                )));
            };
            changes.entry(location.uri).or_default().push(TextEdit {
                range: location.range,
                new_text: new_name.clone(),
            });
        }

        // The cursor can be on a column with the model's name.
        let on_reference = changes.get(uri).is_some_and(|edits| {
            edits
                .iter()
                .any(|e| e.range.start <= pos && pos <= e.range.end)
        });
        if is_model && !on_reference {
            return Err(tower_lsp::jsonrpc::Error::invalid_params(format!(
                "cannot rename `{word}` from here: it is the name of a model, and the cursor is \
                 not on a SQL reference to that model"
            )));
        }

        if changes.is_empty() {
            Ok(None)
        } else {
            Ok(Some(WorkspaceEdit {
                changes: Some(changes),
                ..Default::default()
            }))
        }
    }

    // ── Document Symbols (Phase 1C) ─────────────────────────────────────────

    async fn document_symbol(
        &self,
        params: DocumentSymbolParams,
    ) -> Result<Option<DocumentSymbolResponse>> {
        self.wait_for_init().await;
        let lock = self.compile_result.read().await;
        let Some(ref result) = *lock else {
            return Ok(None);
        };

        let uri = &params.text_document.uri;
        let model = self.model_for_uri(result, uri);
        let Some(model) = model else { return Ok(None) };

        let model_name = &model.config.name;
        let line_count = model.sql.lines().count().max(1) as u32;
        let model_range = Range::new(Position::new(0, 0), Position::new(line_count, 0));

        let mut children = Vec::new();

        // Add intent as first child if present
        if let Some(schema) = result.semantic_graph.model_schema(model_name)
            && let Some(ref intent) = schema.intent
        {
            // Truncate by characters, not bytes: `&intent[..77]` panics if a
            // multibyte char straddles byte 77.
            let display = if intent.chars().count() > 80 {
                format!("{}...", intent.chars().take(77).collect::<String>())
            } else {
                intent.clone()
            };
            #[allow(deprecated)]
            children.push(DocumentSymbol {
                name: "intent".to_string(),
                detail: Some(display),
                kind: SymbolKind::STRING,
                tags: None,
                deprecated: None,
                range: Range::new(Position::new(0, 0), Position::new(0, 0)),
                selection_range: Range::new(Position::new(0, 0), Position::new(0, 0)),
                children: None,
            });
        }

        // Add column symbols
        if let Some(typed_cols) = result.type_check.typed_models.get(model_name) {
            for (i, col) in typed_cols.iter().enumerate() {
                let nullable = if col.nullable { "?" } else { "" };
                #[allow(deprecated)]
                children.push(DocumentSymbol {
                    name: col.name.clone(),
                    detail: Some(format!("{:?}{}", col.data_type, nullable)),
                    kind: SymbolKind::FIELD,
                    tags: None,
                    deprecated: None,
                    range: Range::new(
                        Position::new(i as u32 + 1, 0),
                        Position::new(i as u32 + 1, 0),
                    ),
                    selection_range: Range::new(
                        Position::new(i as u32 + 1, 0),
                        Position::new(i as u32 + 1, 0),
                    ),
                    children: None,
                });
            }
        }

        let uri_str = uri.to_string();
        let ext = uri_extension(&uri_str);

        if ext == "rocky" {
            // For .rocky files, show pipeline step keywords as symbols
            let docs = self.documents.read().await;
            let doc_text = docs.get(&uri.to_string()).cloned();
            drop(docs);
            if let Some(text) = doc_text {
                let steps = extract_rocky_pipeline_steps(&text);
                for step in &steps {
                    let step_range = Range::new(
                        Position::new(step.line as u32, 0),
                        Position::new(step.line as u32, step.keyword.len() as u32),
                    );
                    #[allow(deprecated)]
                    children.push(DocumentSymbol {
                        name: step.keyword.clone(),
                        detail: step.detail.clone(),
                        kind: SymbolKind::KEY,
                        tags: None,
                        deprecated: None,
                        range: step_range,
                        selection_range: step_range,
                        children: None,
                    });
                }
            }
        } else {
            // For .sql files, extract CTEs as symbols with actual positions
            let ctes = extract_cte_info(
                &model.sql,
                result
                    .project
                    .target_dialects
                    .parse_dialect(&model.config.name),
            );
            for cte in &ctes {
                let cte_range = Range::new(
                    Position::new(cte.line.saturating_sub(1) as u32, cte.col as u32),
                    Position::new(
                        cte.line.saturating_sub(1) as u32,
                        cte.col as u32 + cte.name.len() as u32,
                    ),
                );
                #[allow(deprecated)]
                children.push(DocumentSymbol {
                    name: cte.name.clone(),
                    detail: Some("CTE".to_string()),
                    kind: SymbolKind::FUNCTION,
                    tags: None,
                    deprecated: None,
                    range: cte_range,
                    selection_range: cte_range,
                    children: None,
                });
            }
        }

        #[allow(deprecated)]
        let model_symbol = DocumentSymbol {
            name: model_name.clone(),
            detail: Some("model".to_string()),
            kind: SymbolKind::MODULE,
            tags: None,
            deprecated: None,
            range: model_range,
            selection_range: Range::new(Position::new(0, 0), Position::new(0, 0)),
            children: Some(children),
        };

        Ok(Some(DocumentSymbolResponse::Nested(vec![model_symbol])))
    }

    // ── Signature Help (Phase 1D) ───────────────────────────────────────────

    async fn signature_help(&self, params: SignatureHelpParams) -> Result<Option<SignatureHelp>> {
        let uri = params
            .text_document_position_params
            .text_document
            .uri
            .to_string();
        let pos = params.text_document_position_params.position;

        let docs = self.documents.read().await;
        let doc_text = match docs.get(&uri) {
            Some(t) => t.clone(),
            None => return Ok(None),
        };
        drop(docs);

        let lines: Vec<&str> = doc_text.lines().collect();
        if pos.line as usize >= lines.len() {
            return Ok(None);
        }

        let line = lines[pos.line as usize];
        // `pos.character` is a UTF-16 code-unit offset; convert to a byte
        // offset before slicing or a multibyte char before the cursor panics.
        let col = utf16_to_byte_offset(line, pos.character as usize);
        let before = &line[..col];

        // Walk backward to find the enclosing function call
        let mut paren_depth = 0i32;
        let mut comma_count = 0u32;
        let mut func_end = None;

        for (i, ch) in before.char_indices().rev() {
            match ch {
                ')' => paren_depth += 1,
                '(' => {
                    if paren_depth == 0 {
                        func_end = Some(i);
                        break;
                    }
                    paren_depth -= 1;
                }
                ',' if paren_depth == 0 => comma_count += 1,
                _ => {}
            }
        }

        let Some(paren_pos) = func_end else {
            return Ok(None);
        };

        // Extract function name before the opening paren
        let before_paren = before[..paren_pos].trim_end();
        let func_name = before_paren
            .split(|c: char| !c.is_alphanumeric() && c != '_')
            .next_back()
            .unwrap_or("")
            .to_uppercase();

        if func_name.is_empty() {
            return Ok(None);
        }

        // Look up in catalog
        let func_info = SQL_FUNC_CATALOG.iter().find(|f| f.name == func_name);
        let Some(info) = func_info else {
            return Ok(None);
        };

        let params: Vec<ParameterInformation> = info
            .params
            .iter()
            .map(|p| ParameterInformation {
                label: ParameterLabel::Simple(p.to_string()),
                documentation: None,
            })
            .collect();

        Ok(Some(SignatureHelp {
            signatures: vec![SignatureInformation {
                label: info.signature.to_string(),
                documentation: Some(Documentation::String(info.doc.to_string())),
                parameters: Some(params),
                active_parameter: Some(comma_count),
            }],
            active_signature: Some(0),
            active_parameter: Some(comma_count),
        }))
    }

    // ── Code Actions (Phase 2E) ─────────────────────────────────────────────

    async fn code_action(&self, params: CodeActionParams) -> Result<Option<CodeActionResponse>> {
        self.wait_for_init().await;
        let lock = self.compile_result.read().await;
        let Some(ref result) = *lock else {
            return Ok(None);
        };

        let uri = &params.text_document.uri;
        let mut actions = Vec::new();

        for diag in &params.context.diagnostics {
            let code = diag.code.as_ref().and_then(|c| match c {
                NumberOrString::String(s) => Some(s.as_str()),
                _ => None,
            });

            match code {
                Some("E001") => {
                    // Type mismatch — suggest CAST
                    actions.push(CodeActionOrCommand::CodeAction(CodeAction {
                        title: "Wrap with CAST to resolve type mismatch".to_string(),
                        kind: Some(CodeActionKind::QUICKFIX),
                        diagnostics: Some(vec![diag.clone()]),
                        ..Default::default()
                    }));
                }
                Some("E002") | Some("E003") => {
                    // Model/column not found — suggest closest match
                    let msg = &diag.message;
                    if let Some(suggestions) = find_fuzzy_suggestions(msg, result) {
                        for suggestion in suggestions {
                            let mut changes = HashMap::new();
                            changes
                                .entry(uri.clone())
                                .or_insert_with(Vec::new)
                                .push(TextEdit {
                                    range: diag.range,
                                    new_text: suggestion.clone(),
                                });
                            actions.push(CodeActionOrCommand::CodeAction(CodeAction {
                                title: format!("Did you mean '{suggestion}'?"),
                                kind: Some(CodeActionKind::QUICKFIX),
                                diagnostics: Some(vec![diag.clone()]),
                                edit: Some(WorkspaceEdit {
                                    changes: Some(changes),
                                    ..Default::default()
                                }),
                                ..Default::default()
                            }));
                        }
                    }
                }
                Some("E010") | Some("E013") => {
                    // Contract diagnostic — propose a deterministic SELECT-projection edit
                    // that re-adds the missing/protected column. Skipped when the model
                    // uses `.rocky` DSL or `SELECT *`, or when no upstream model exposes
                    // the column (the structural validation that replaces a recompile
                    // round-trip). The AI fallback below picks up the latter cases.
                    let Some(model) = self.model_for_uri(result, uri) else {
                        continue;
                    };
                    // A version view's file is the declaration, not SQL.
                    if !model.has_own_file() {
                        continue;
                    }
                    let code_str = code.unwrap();
                    // Edits land in the editor's buffer, which `model.sql`
                    // is only a processed copy of.
                    let Some(document) = self.documents.read().await.get(&uri.to_string()).cloned()
                    else {
                        continue;
                    };
                    if let Some((edit, title)) =
                        build_contract_quickfix(code_str, &diag.message, model, &document, result)
                    {
                        let mut changes = HashMap::new();
                        changes.insert(uri.clone(), vec![edit]);
                        actions.push(CodeActionOrCommand::CodeAction(CodeAction {
                            title,
                            kind: Some(CodeActionKind::QUICKFIX),
                            diagnostics: Some(vec![diag.clone()]),
                            edit: Some(WorkspaceEdit {
                                changes: Some(changes),
                                ..Default::default()
                            }),
                            ..Default::default()
                        }));
                    } else if let Some(action) = build_ai_contract_action(
                        code_str,
                        &diag.message,
                        model,
                        &document,
                        uri,
                        diag,
                    ) {
                        // AI fallback — `edit` is left `None` and computed in
                        // `code_action_resolve` so the LLM call doesn't block
                        // the synchronous `textDocument/codeAction` response.
                        actions.push(CodeActionOrCommand::CodeAction(action));
                    }
                }
                Some("W004") => {
                    // W004 — classification tag on a column doesn't resolve
                    // to any `[mask]` / `[mask.<env>]` strategy. AI fallback
                    // proposes a `[mask.<tag>]` block appended to
                    // `rocky.toml`. The deterministic suggestion (from
                    // `Diagnostic::with_suggestion`) is also surfaced by the
                    // catch-all arm below; the AI action is the executable
                    // fix that actually edits the file.
                    let model_name = self
                        .model_for_uri(result, uri)
                        .map(|m| m.config.name.clone())
                        .or_else(|| {
                            find_compiler_diagnostic(result, diag).map(|d| d.model.to_string())
                        });
                    let Some(model_name) = model_name else {
                        continue;
                    };

                    let Some((rocky_toml_uri, rocky_toml_text)) = self.load_rocky_toml().await
                    else {
                        // No `rocky.toml` resolvable — the AI action would
                        // have no file to edit. Skip rather than emit a
                        // useless action.
                        continue;
                    };

                    if let Some(action) = build_ai_classification_action(
                        &diag.message,
                        &model_name,
                        &rocky_toml_uri,
                        &rocky_toml_text,
                        diag,
                    ) {
                        actions.push(CodeActionOrCommand::CodeAction(action));
                    }
                }
                Some("E028") => {
                    // E028 — `.rocky` DSL parse failure synthesized by
                    // `recompile()` when the project loader's `RockyParse`
                    // short-circuits the compile pipeline. AI fallback
                    // proposes a corrected DSL pipeline. No deterministic
                    // structural fix is available today — the DSL grammar
                    // is too open for a localized auto-edit.
                    let rocky_source = self
                        .documents
                        .read()
                        .await
                        .get(uri.as_str())
                        .cloned()
                        .unwrap_or_default();
                    if rocky_source.is_empty() {
                        continue;
                    }
                    if let Some(action) =
                        build_ai_dsl_action(&diag.message, &rocky_source, uri, diag)
                    {
                        actions.push(CodeActionOrCommand::CodeAction(action));
                    }
                }
                Some("W005") => {
                    // W005 — model has temporal output column(s) but no
                    // `[freshness]` block declared. AI fallback proposes
                    // a `[freshness]` block appended to the model's
                    // sidecar `.toml`. The deterministic suggestion (from
                    // `Diagnostic::with_suggestion`) is also surfaced by
                    // the catch-all arm below; the AI action is the
                    // executable fix that actually edits the file.
                    let Some(model) = self.model_for_uri(result, uri) else {
                        continue;
                    };
                    // A version view's "sidecar" is the declaration, which
                    // refuses a `[freshness]` block (#3231).
                    if !model.has_own_file() {
                        continue;
                    }

                    let Some((sidecar_uri, sidecar_text)) =
                        Self::load_model_sidecar(&model.file_path).await
                    else {
                        continue;
                    };

                    let typed_cols = result
                        .type_check
                        .typed_models
                        .get(&model.config.name)
                        .cloned()
                        .unwrap_or_default();

                    if let Some(action) = build_ai_freshness_action(
                        &diag.message,
                        &model.config.name,
                        &sidecar_uri,
                        &sidecar_text,
                        &typed_cols,
                        diag,
                    ) {
                        actions.push(CodeActionOrCommand::CodeAction(action));
                    }
                }
                _ => {
                    // For any diagnostic with a suggestion, offer it
                    if let Some(compiler_diag) = find_compiler_diagnostic(result, diag)
                        && let Some(suggestion) = &compiler_diag.suggestion
                    {
                        actions.push(CodeActionOrCommand::CodeAction(CodeAction {
                            title: suggestion.clone(),
                            kind: Some(CodeActionKind::QUICKFIX),
                            diagnostics: Some(vec![diag.clone()]),
                            ..Default::default()
                        }));
                    }
                }
            }
        }

        if actions.is_empty() {
            Ok(None)
        } else {
            Ok(Some(actions))
        }
    }

    /// Resolve a deferred code action. Dispatches on the `kind` field of
    /// the JSON payload so each AI arm (contract / classification / DSL)
    /// can carry its own typed payload while sharing the resolve channel.
    /// Synchronous code actions (deterministic E010 / E013, E001, E002,
    /// E003, suggestion arm) are already fully populated when emitted
    /// from `code_action` and pass through this handler unchanged on the
    /// rare client that still calls resolve on them.
    async fn code_action_resolve(&self, mut action: CodeAction) -> Result<CodeAction> {
        let Some(data) = action.data.take() else {
            // Nothing to resolve — return the action as-is. tower-lsp / VS
            // Code only invoke resolve when `edit` is missing on a returned
            // action, but the LSP spec allows a no-op response.
            return Ok(action);
        };

        // Peek at the `kind` discriminator before committing to a payload
        // type. An unknown `kind` is surfaced as a warning + no-op so a
        // future arm that lands here without registering doesn't crash
        // the LSP.
        let kind = data
            .as_object()
            .and_then(|m| m.get("kind"))
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();

        let base_url = match self.ai_base_url().await {
            Ok(url) => url,
            Err(message) => {
                // The refusal stays: without a loaded `rocky.toml` the
                // project's AI host is unknown, and the key must never go
                // to the default host by mistake. But a log line alone
                // left the user clicking a fix that did nothing (#2451),
                // so the editor is told why. This runs in a request
                // handler the client is waiting on, never inside the
                // startup compile, so the send cannot stall the handshake.
                tracing::warn!(error = %message, "code_action_resolve: AI base URL unresolved");
                self.client
                    .show_message(
                        tower_lsp::lsp_types::MessageType::WARNING,
                        format!("Rocky: rocky.toml did not load; AI fix disabled: {message}"),
                    )
                    .await;
                action.data = Some(data);
                return Ok(action);
            }
        };
        // Each arm whose prompt carries warehouse data names it to
        // `ai_residency_for`: the schemas of `models` (project models) and
        // `tables` (other tables). V062 refuses the client, before any
        // request, when that data may not go to the AI endpoint's region.

        match kind.as_str() {
            AI_CONTRACT_FIX_KIND => {
                let resolved_data: AiContractActionData = match serde_json::from_value(data.clone())
                {
                    Ok(v) => v,
                    Err(e) => {
                        tracing::warn!(error = %e, raw = ?data, "code_action_resolve: contract payload parse failed");
                        action.data = Some(data);
                        return Ok(action);
                    }
                };

                // Compile-result snapshot — typed schemas for upstream
                // models ground the prompt in real columns rather than
                // guessed ones. If the compile result has cycled (e.g.
                // user typed since the action was emitted), we still
                // proceed with the snapshot in `data` — the prompt is
                // best-effort.
                let lock = self.compile_result.read().await;
                let typed_models = lock
                    .as_ref()
                    .map(|r| r.type_check.typed_models.clone())
                    .unwrap_or_default();
                // The prompt carries the model's upstream schemas: a project
                // model has its pipeline's region, any other table the
                // regions of the replication, snapshot or load that writes it.
                // The prompt shows only the declared upstreams the SQL may
                // read: one whose name the SQL reads as another table would
                // show the AI the wrong schema (#2695). Residency still
                // covers every declared upstream.
                let prompt_upstreams: Vec<String> = resolved_data
                    .upstream_models
                    .iter()
                    .filter(|name| {
                        lock.as_ref().is_none_or(|r| {
                            r.semantic_graph
                                .may_read_model(&resolved_data.model_name, name)
                        })
                    })
                    .cloned()
                    .collect();
                let (up_models, up_tables): (Vec<&str>, Vec<&str>) = resolved_data
                    .upstream_models
                    .iter()
                    .map(String::as_str)
                    .partition(|name| {
                        lock.as_ref()
                            .is_some_and(|r| r.project.model(name).is_some())
                    });
                drop(lock);
                let mut models = up_models;
                models.push(resolved_data.model_name.as_str());
                let residency = match self.ai_residency_for(&models, &up_tables).await {
                    Ok(r) => r,
                    Err(message) => {
                        tracing::warn!(error = %message, "code_action_resolve: project config unresolved");
                        action.data = Some(data);
                        return Ok(action);
                    }
                };

                let usage = self
                    .ai_usage_recorder("lsp_ai_contract_fix", Some(&resolved_data.model_name))
                    .await;
                let resolved_data = AiContractActionData {
                    upstream_models: prompt_upstreams,
                    ..resolved_data
                };
                let outcome = resolve_ai_contract_action(
                    &resolved_data,
                    &typed_models,
                    base_url,
                    residency,
                    usage,
                )
                .await;
                apply_ai_outcome(&mut action, outcome, &resolved_data.uri);
            }
            AI_CLASSIFICATION_FIX_KIND => {
                let resolved_data: AiClassificationActionData = match serde_json::from_value(
                    data.clone(),
                ) {
                    Ok(v) => v,
                    Err(e) => {
                        tracing::warn!(error = %e, raw = ?data, "code_action_resolve: classification payload parse failed");
                        action.data = Some(data);
                        return Ok(action);
                    }
                };
                // The prompt names a column of the model.
                let residency = match self
                    .ai_residency_for(&[resolved_data.model_name.as_str()], &[])
                    .await
                {
                    Ok(r) => r,
                    Err(message) => {
                        tracing::warn!(error = %message, "code_action_resolve: project config unresolved");
                        action.data = Some(data);
                        return Ok(action);
                    }
                };
                let usage = self
                    .ai_usage_recorder("lsp_ai_classification_fix", Some(&resolved_data.model_name))
                    .await;
                let outcome =
                    resolve_ai_classification_action(&resolved_data, base_url, residency, usage)
                        .await;
                apply_ai_outcome(&mut action, outcome, &resolved_data.rocky_toml_uri);
            }
            AI_DSL_FIX_KIND => {
                let resolved_data: AiDslActionData = match serde_json::from_value(data.clone()) {
                    Ok(v) => v,
                    Err(e) => {
                        tracing::warn!(error = %e, raw = ?data, "code_action_resolve: DSL payload parse failed");
                        action.data = Some(data);
                        return Ok(action);
                    }
                };
                // The prompt carries the `.rocky` source and a parse
                // diagnostic: text the user wrote, no warehouse data.
                let usage = self.ai_usage_recorder("lsp_ai_dsl_fix", None).await;
                let outcome = resolve_ai_dsl_action(
                    &resolved_data,
                    base_url,
                    rocky_ai::residency::AiResidency::no_warehouse_data(),
                    usage,
                )
                .await;
                apply_ai_outcome(&mut action, outcome, &resolved_data.uri);
            }
            AI_FRESHNESS_FIX_KIND => {
                let resolved_data: AiFreshnessActionData = match serde_json::from_value(
                    data.clone(),
                ) {
                    Ok(v) => v,
                    Err(e) => {
                        tracing::warn!(error = %e, raw = ?data, "code_action_resolve: freshness payload parse failed");
                        action.data = Some(data);
                        return Ok(action);
                    }
                };
                // The prompt carries the model's temporal column names.
                let residency = match self
                    .ai_residency_for(&[resolved_data.model_name.as_str()], &[])
                    .await
                {
                    Ok(r) => r,
                    Err(message) => {
                        tracing::warn!(error = %message, "code_action_resolve: project config unresolved");
                        action.data = Some(data);
                        return Ok(action);
                    }
                };
                let usage = self
                    .ai_usage_recorder("lsp_ai_freshness_fix", Some(&resolved_data.model_name))
                    .await;
                let outcome =
                    resolve_ai_freshness_action(&resolved_data, base_url, residency, usage).await;
                apply_ai_outcome(&mut action, outcome, &resolved_data.sidecar_uri);
            }
            _ => {
                tracing::warn!(raw = ?data, "code_action_resolve received unknown payload kind");
                action.data = Some(data);
            }
        }

        Ok(action)
    }

    // ── Inlay Hints (Phase 2F) ──────────────────────────────────────────────

    async fn inlay_hint(&self, params: InlayHintParams) -> Result<Option<Vec<InlayHint>>> {
        self.wait_for_init().await;
        let lock = self.compile_result.read().await;
        let Some(ref result) = *lock else {
            return Ok(None);
        };

        let uri = &params.text_document.uri;
        let model = self.model_for_uri(result, uri);
        let Some(model) = model else { return Ok(None) };

        let model_name = &model.config.name;
        let typed_cols = result.type_check.typed_models.get(model_name);
        let Some(typed_cols) = typed_cols else {
            return Ok(None);
        };

        let mut hints = Vec::new();

        // Parse the SQL to find SELECT column expression positions
        let dialect = result
            .project
            .target_dialects
            .parse_dialect(&model.config.name);
        if let Ok(stmts) = dialect.parse(&model.sql) {
            for stmt in &stmts {
                if let Statement::Query(query) = stmt {
                    collect_inlay_hints_from_select(query, typed_cols, &mut hints);
                }
            }
        }

        if hints.is_empty() {
            Ok(None)
        } else {
            Ok(Some(hints))
        }
    }

    // ── Semantic Tokens (Phase 2G) ──────────────────────────────────────────

    async fn semantic_tokens_full(
        &self,
        params: SemanticTokensParams,
    ) -> Result<Option<SemanticTokensResult>> {
        self.wait_for_init().await;
        let lock = self.compile_result.read().await;
        let Some(ref result) = *lock else {
            return Ok(None);
        };

        let uri = &params.text_document.uri;
        let Some(model) = self.model_for_uri(result, uri) else {
            return Ok(None);
        };

        let tokens = self
            .compute_or_load_semantic_tokens(result, uri.as_ref(), model)
            .await;
        Ok(Some(SemanticTokensResult::Tokens(SemanticTokens {
            result_id: None,
            data: delta_encode_semantic_tokens(&tokens),
        })))
    }

    /// §P3.4 — compute tokens only for the range the editor asked
    /// about. The heavy work (SQL parse + AST walk) is shared with
    /// `semantic_tokens_full` via the pre-delta cache, so this is
    /// cheap on a cache hit and identical on a miss. The filtered
    /// slice is then delta-encoded fresh — the first emitted delta
    /// is offset from (0, 0), matching the protocol.
    async fn semantic_tokens_range(
        &self,
        params: SemanticTokensRangeParams,
    ) -> Result<Option<SemanticTokensRangeResult>> {
        self.wait_for_init().await;
        let lock = self.compile_result.read().await;
        let Some(ref result) = *lock else {
            return Ok(None);
        };

        let uri = &params.text_document.uri;
        let Some(model) = self.model_for_uri(result, uri) else {
            return Ok(None);
        };

        let all_tokens = self
            .compute_or_load_semantic_tokens(result, uri.as_ref(), model)
            .await;
        let filtered = filter_tokens_to_range(&all_tokens, &params.range);
        Ok(Some(SemanticTokensRangeResult::Tokens(SemanticTokens {
            result_id: None,
            data: delta_encode_semantic_tokens(&filtered),
        })))
    }

    // ── Folding Ranges (Phase 3I) ──────────────────────────────────────────

    async fn folding_range(&self, params: FoldingRangeParams) -> Result<Option<Vec<FoldingRange>>> {
        let uri = params.text_document.uri.to_string();

        let docs = self.documents.read().await;
        let doc_text = match docs.get(&uri) {
            Some(t) => t.clone(),
            None => return Ok(None),
        };
        drop(docs);

        let ext = uri_extension(&uri);
        let ranges = compute_folding_ranges(&doc_text, ext);

        if ranges.is_empty() {
            Ok(None)
        } else {
            Ok(Some(ranges))
        }
    }

    // ── Formatting (Phase 3J) ──────────────────────────────────────────────

    async fn formatting(&self, params: DocumentFormattingParams) -> Result<Option<Vec<TextEdit>>> {
        let uri = params.text_document.uri.to_string();
        let ext = uri_extension(&uri);

        // Only format .rocky files
        if ext != "rocky" {
            return Ok(None);
        }

        let docs = self.documents.read().await;
        let doc_text = match docs.get(&uri) {
            Some(t) => t.clone(),
            None => return Ok(None),
        };
        drop(docs);

        let formatted = rocky_lang::fmt::format_rocky(&doc_text, "    ");

        if formatted == doc_text {
            return Ok(None);
        }

        // Replace the entire document
        let line_count = doc_text.lines().count().max(1) as u32;
        let last_line_len = doc_text.lines().last().map_or(0, str::len) as u32;

        Ok(Some(vec![TextEdit {
            range: Range::new(
                Position::new(0, 0),
                Position::new(line_count, last_line_len),
            ),
            new_text: formatted,
        }]))
    }
}

/// The columns to offer after `qualifier.` in `reader`'s file (#2695). In a
/// model's file `qualifier` is a read of that model: the columns are those of
/// what the read reaches, not of the model its spelling names. `FROM orders`,
/// when model `orders` writes `orders_v2`, reads the table `orders`, so its
/// columns come from that table's cached schema. Outside a model's file the
/// qualifier is looked up by name.
fn column_reference_items(
    result: &CompileResult,
    reader: Option<&str>,
    qualifier: &str,
) -> Vec<CompletionItem> {
    let graph = &result.semantic_graph;
    let reached = match reader {
        Some(reader) => graph.read_model(reader, qualifier),
        None => graph
            .models
            .get_key_value(qualifier)
            .map(|(name, _)| name.as_str()),
    };
    let field = |name: &str, detail: String| CompletionItem {
        label: name.to_string(),
        kind: Some(CompletionItemKind::FIELD),
        detail: Some(detail),
        ..Default::default()
    };
    match reached {
        Some(model) => graph
            .model_schema(model)
            .map(|schema| {
                schema
                    .columns
                    .iter()
                    .map(|col| field(&col.name, format!("column from {model}")))
                    .collect()
            })
            .unwrap_or_default(),
        None => result
            .type_check
            .shadowed_sources
            .get(qualifier)
            .map(|cols| {
                cols.iter()
                    .map(|col| field(&col.name, format!("column from table {qualifier}")))
                    .collect()
            })
            .unwrap_or_default(),
    }
}

// ── Completion context ──────────────────────────────────────────────────────

enum CompletionContext {
    ModelReference,
    ColumnReference(String),
    Function,
    Unknown,
}

fn get_completion_context(text: &str, line: usize, col: usize) -> CompletionContext {
    let lines: Vec<&str> = text.lines().collect();
    if line >= lines.len() {
        return CompletionContext::Unknown;
    }

    let current_line = lines[line];
    // `col` is a UTF-16 code-unit offset (LSP `Position.character`); convert to
    // a byte offset before slicing or a multibyte char before the cursor panics.
    let byte_col = utf16_to_byte_offset(current_line, col);
    let before_cursor = &current_line[..byte_col];

    let trimmed = before_cursor.trim();

    if let Some(dot_pos) = trimmed.rfind('.') {
        let before_dot = trimmed[..dot_pos].trim();
        if let Some(model_name) = before_dot.split_whitespace().last() {
            let model = model_name.trim_matches(|c: char| !c.is_alphanumeric() && c != '_');
            if !model.is_empty() {
                return CompletionContext::ColumnReference(model.to_string());
            }
        }
    }

    let text_before: String = lines[..line]
        .iter()
        .copied()
        .chain(std::iter::once(before_cursor))
        .collect::<Vec<&str>>()
        .join(" ");

    let upper = text_before.to_uppercase();
    let tokens: Vec<&str> = upper.split_whitespace().collect();

    if let Some(last) = tokens.last()
        && matches!(
            *last,
            "FROM" | "JOIN" | "INNER" | "LEFT" | "RIGHT" | "CROSS" | "FULL"
        )
    {
        return CompletionContext::ModelReference;
    }

    if tokens.len() >= 2 {
        let second_last = tokens[tokens.len() - 2];
        if second_last == "FROM" || second_last == "JOIN" {
            return CompletionContext::ModelReference;
        }
    }

    if tokens
        .iter()
        .any(|t| matches!(*t, "SELECT" | "WHERE" | "HAVING" | "ON"))
    {
        return CompletionContext::Function;
    }

    CompletionContext::Unknown
}

// ── Helper functions ────────────────────────────────────────────────────────

/// CTE info with name and source position.
struct CteInfo {
    name: String,
    line: usize,
    col: usize,
}

/// Extract CTE names and positions from SQL.
fn extract_cte_info(sql: &str, dialect: rocky_sql::dialect::ParseDialect) -> Vec<CteInfo> {
    let stmts = match dialect.parse(sql) {
        Ok(s) => s,
        Err(_) => return Vec::new(),
    };
    let mut ctes = Vec::new();
    for stmt in &stmts {
        if let Statement::Query(query) = stmt
            && let Some(with) = &query.with
        {
            for cte in &with.cte_tables {
                let ident = &cte.alias.name;
                ctes.push(CteInfo {
                    name: ident.value.clone(),
                    line: ident.span.start.line as usize,
                    col: ident.span.start.column as usize,
                });
            }
        }
    }
    ctes
}

/// Find the line number where a column name appears in a model's SQL SELECT clause.
fn find_column_line_in_sql(sql: &str, column_name: &str) -> u32 {
    // Simple scan: find the line containing the column name in a SELECT context
    for (i, line) in sql.lines().enumerate() {
        let lower = line.to_lowercase();
        let target = column_name.to_lowercase();
        // Check for column as identifier (not inside a string)
        if lower.contains(&target) {
            // Verify it's not inside quotes. `pos` is a byte offset into
            // `lower`, so slice `lower` (not `line`): `to_lowercase` can change
            // byte length, making the offset land mid-char in `line` and panic.
            // Single quotes are ASCII and unaffected by lowercasing, so the
            // parity count is identical to counting in the original line.
            let pos = lower.find(&target).unwrap_or(0);
            let before = &lower[..pos];
            let single_quotes = before.chars().filter(|c| *c == '\'').count();
            if single_quotes % 2 == 0 {
                return i as u32;
            }
        }
    }
    0
}

/// Compute a cost estimate for a model using DAG-aware cardinality propagation.
///
/// Returns `None` if the project has no models or the model is not found.
/// Uses a default row count heuristic (10 000 rows, 256 bytes/row) for leaf
/// models since we don't have warehouse catalog stats in the LSP context.
fn compute_model_cost_hint(
    result: &CompileResult,
    model_name: &str,
) -> Option<rocky_core::cost::CostEstimate> {
    use rocky_core::cost::{TableStats, WarehouseType, propagate_costs};

    let dag_nodes = &result.project.dag_nodes;
    if dag_nodes.is_empty() {
        return None;
    }

    // Build base stats for leaf nodes (models with no depends_on).
    // We use a default heuristic since we don't have catalog stats in LSP.
    let mut base_stats = std::collections::HashMap::new();
    for node in dag_nodes {
        if node.depends_on.is_empty() {
            base_stats.insert(
                node.name.clone(),
                TableStats {
                    row_count: 10_000,
                    avg_row_bytes: 256,
                },
            );
        }
    }

    let estimates = propagate_costs(dag_nodes, &base_stats, WarehouseType::Databricks).ok()?;
    estimates.get(model_name).cloned()
}

/// Format a number with thousands separators for hover display.
fn format_number(n: u64) -> String {
    if n < 1_000 {
        return n.to_string();
    }
    let s = n.to_string();
    let mut result = String::with_capacity(s.len() + s.len() / 3);
    for (i, c) in s.chars().rev().enumerate() {
        if i > 0 && i % 3 == 0 {
            result.push(',');
        }
        result.push(c);
    }
    result.chars().rev().collect()
}

/// Format bytes into a human-readable string (KB, MB, GB).
fn format_bytes(bytes: u64) -> String {
    if bytes < 1_024 {
        format!("{bytes} B")
    } else if bytes < 1_048_576 {
        format!("{:.1} KB", bytes as f64 / 1_024.0)
    } else if bytes < 1_073_741_824 {
        format!("{:.1} MB", bytes as f64 / 1_048_576.0)
    } else {
        format!("{:.2} GB", bytes as f64 / 1_073_741_824.0)
    }
}

/// Build rich Markdown hover content for a column, including type, upstream
/// lineage chain, and downstream consumers.
///
/// Extracted as a pure function so it can be unit-tested without spinning up
/// the async LSP server.
fn build_column_hover_markdown(
    col: &rocky_compiler::types::TypedColumn,
    model_name: &str,
    graph: &rocky_compiler::semantic::SemanticGraph,
) -> String {
    let nullable = if col.nullable { "?" } else { "" };
    let mut lines = vec![format!(
        "**Column:** `{}.{}` : `{:?}{}`",
        model_name, col.name, col.data_type, nullable
    )];

    // ── Upstream sources ──────────────────────────────────────────────
    let trace = graph.trace_column(model_name, &col.name);
    if !trace.is_empty() {
        lines.push(String::new());
        lines.push("**Upstream sources:**".to_string());
        for edge in &trace {
            lines.push(format!(
                "- `{}.{}` \u{2190} `{}.{}` ({})",
                edge.target.model,
                edge.target.column,
                edge.source.model,
                edge.source.column,
                edge.transform,
            ));
        }
    }

    // ── Downstream consumers ──────────────────────────────────────────
    let consumers = graph.column_consumers(model_name, &col.name);
    if !consumers.is_empty() {
        lines.push(String::new());
        lines.push("**Downstream consumers:**".to_string());
        for edge in &consumers {
            lines.push(format!(
                "- `{}.{}` ({})",
                edge.target.model, edge.target.column, edge.transform,
            ));
        }
    }

    lines.join("\n")
}

/// Collect inlay hints from a query's SELECT clause using AST expression spans.
fn collect_inlay_hints_from_select(
    query: &ast::Query,
    typed_cols: &[rocky_compiler::types::TypedColumn],
    hints: &mut Vec<InlayHint>,
) {
    // Handle final SELECT (skip CTE definitions)
    if let SetExpr::Select(select) = query.body.as_ref() {
        for (i, item) in select.projection.iter().enumerate() {
            if i >= typed_cols.len() {
                break;
            }
            let col = &typed_cols[i];
            if col.data_type == rocky_compiler::types::RockyType::Unknown {
                continue;
            }

            // Get the expression's end position from the AST span
            let end_pos = match item {
                ast::SelectItem::UnnamedExpr(expr) => expr_end_position(expr),
                ast::SelectItem::ExprWithAlias { alias, .. } => {
                    // For aliased expressions, place hint after the alias
                    let line = alias.span.end.line as u32;
                    let col = alias.span.end.column as u32;
                    if line > 0 {
                        Some((line - 1, col))
                    } else {
                        None
                    }
                }
                _ => None,
            };

            if let Some((line, end_col)) = end_pos {
                let nullable = if col.nullable { "?" } else { "" };
                hints.push(InlayHint {
                    position: Position::new(line, end_col),
                    label: InlayHintLabel::String(format!(": {:?}{}", col.data_type, nullable)),
                    kind: Some(InlayHintKind::TYPE),
                    text_edits: None,
                    tooltip: None,
                    padding_left: Some(true),
                    padding_right: None,
                    data: None,
                });
            }
        }
    }
}

/// Get the end position of an expression from its AST span.
fn expr_end_position(expr: &ast::Expr) -> Option<(u32, u32)> {
    match expr {
        ast::Expr::Identifier(ident) => {
            let line = ident.span.end.line as u32;
            let col = ident.span.end.column as u32;
            if line > 0 {
                Some((line - 1, col))
            } else {
                None
            }
        }
        ast::Expr::CompoundIdentifier(parts) => {
            let last = parts.last()?;
            let line = last.span.end.line as u32;
            let col = last.span.end.column as u32;
            if line > 0 {
                Some((line - 1, col))
            } else {
                None
            }
        }
        ast::Expr::Function(f) => {
            // Function end is after the closing paren — approximate from name span
            let first = f.name.0.first()?;
            let ident = first.as_ident()?;
            let line = ident.span.start.line as u32;
            // We don't have closing paren span, so use start as fallback
            if line > 0 {
                Some((line - 1, ident.span.start.column as u32))
            } else {
                None
            }
        }
        ast::Expr::Value(_) => None,
        _ => None,
    }
}

/// Find fuzzy match suggestions from the diagnostic message.
fn find_fuzzy_suggestions(message: &str, result: &CompileResult) -> Option<Vec<String>> {
    // Extract the quoted name from messages like "Model 'X' not found" or "Column 'X' not found"
    let quoted = message.split('\'').nth(1)?;

    let mut candidates: Vec<(String, f64)> = Vec::new();

    // Try model names
    for model in &result.project.models {
        let dist = strsim::jaro_winkler(quoted, &model.config.name);
        if dist > 0.7 {
            candidates.push((model.config.name.clone(), dist));
        }
    }

    // Try column names from all models
    for (_, cols) in &result.type_check.typed_models {
        for col in cols {
            let dist = strsim::jaro_winkler(quoted, &col.name);
            if dist > 0.7 {
                candidates.push((col.name.clone(), dist));
            }
        }
    }

    candidates.sort_by(|a, b| b.1.partial_cmp(&a.1).unwrap_or(std::cmp::Ordering::Equal));
    candidates.dedup_by(|a, b| a.0 == b.0);

    let suggestions: Vec<String> = candidates.into_iter().take(3).map(|(s, _)| s).collect();
    if suggestions.is_empty() {
        None
    } else {
        Some(suggestions)
    }
}

/// Find the compiler diagnostic matching an LSP diagnostic.
fn find_compiler_diagnostic<'a>(
    result: &'a CompileResult,
    lsp_diag: &Diagnostic,
) -> Option<&'a rocky_compiler::diagnostic::Diagnostic> {
    let code = lsp_diag.code.as_ref().and_then(|c| match c {
        NumberOrString::String(s) => Some(s.as_str()),
        _ => None,
    })?;

    result
        .diagnostics
        .iter()
        .find(|d| &*d.code == code && &*d.message == lsp_diag.message.as_str())
}

/// Build a deterministic quick-fix `TextEdit` for a contract diagnostic
/// (`E010` required-column-missing or `E013` protected-column-removed).
///
/// The edit's position is in `document`, the editor's text of the model file.
///
/// Returns `None` when the fix cannot be placed or would not clear the
/// diagnostic:
/// - `document` does not hold `model.sql` verbatim (see [`authored_sql_start`]).
/// - `.rocky` DSL files (separate auto-fix path).
/// - Multi-statement SQL or non-`SELECT` top-level statement.
/// - `SELECT *` / wildcard projection (would need expansion first).
/// - The named column does not appear in any direct upstream model's typed
///   schema (the structural validation that takes the place of a recompile
///   round-trip — if no upstream exposes the column, appending it would just
///   produce a fresh "column not found" error).
pub(crate) fn build_contract_quickfix(
    code: &str,
    message: &str,
    model: &rocky_core::models::Model,
    document: &str,
    result: &CompileResult,
) -> Option<(TextEdit, String)> {
    // 1. `.rocky` DSL files use a different syntax — skip.
    // `extension()`, not `ends_with`: on a `Path` the latter compares whole
    // COMPONENTS, so `.ends_with(".rocky")` is false for
    // `downstream.rocky` and this skip would silently stop firing
    // (#1730). It was a substring check while `file_path` was a String.
    if model.file_path.extension().is_some_and(|e| e == "rocky") {
        return None;
    }

    // 2. Extract the column name from the diagnostic message verbatim.
    let (column, title) = match code {
        "E010" => {
            let col = message
                .strip_prefix("required column '")?
                .strip_suffix("' missing from model output")?;
            (col, format!("Add required column '{col}' to projection"))
        }
        "E013" => {
            let col = message
                .strip_prefix("protected column '")?
                .strip_suffix("' has been removed")?;
            (col, format!("Restore protected column '{col}'"))
        }
        _ => return None,
    };

    // 3. Structural validation: at least one direct upstream must expose the
    //    column under its typed schema. Otherwise the fix would just trade
    //    E010/E013 for a fresh resolution error.
    //    A declared upstream whose name the SQL reads as another table does
    //    not count (#2695).
    let upstream_has_column = model
        .config
        .depends_on
        .iter()
        .filter(|dep| {
            result
                .semantic_graph
                .may_read_model(&model.config.name, dep)
        })
        .any(|dep| match result.type_check.typed_models.get(dep) {
            Some(cols) => cols.iter().any(|c| c.name == column),
            None => false,
        });
    if !upstream_has_column {
        return None;
    }

    // 4. Parse the model SQL and locate a single top-level SELECT with a
    //    non-wildcard projection.
    let dialect = result
        .project
        .target_dialects
        .parse_dialect(&model.config.name);
    let stmts = dialect.parse(&model.sql).ok()?;
    let [statement] = stmts.as_slice() else {
        return None;
    };
    let select = top_level_select(statement)?;
    if select.projection.is_empty() {
        return None;
    }
    if select.projection.iter().any(|item| {
        matches!(
            item,
            ast::SelectItem::Wildcard(_) | ast::SelectItem::QualifiedWildcard(_, _)
        )
    }) {
        return None;
    }

    // 5. Insert right after the last token of the projection.
    let offset = projection_end(&model.sql, dialect)?;
    let position = position_at(document, authored_sql_start(document, &model.sql)? + offset)?;
    let new_text = format!(", {column}");

    // 6. Offer the edit only if the result reads as the same query with one
    //    more projection item.
    let mut edited = model.sql.clone();
    edited.insert_str(offset, &new_text);
    let mut edited_stmts = dialect.parse(&edited).ok()?;
    let [Statement::Query(edited_query)] = edited_stmts.as_mut_slice() else {
        return None;
    };
    let SetExpr::Select(edited_select) = edited_query.body.as_mut() else {
        return None;
    };
    let added = edited_select.projection.pop()?;
    let is_column = matches!(
        &added,
        ast::SelectItem::UnnamedExpr(ast::Expr::Identifier(ident)) if ident.value == column
    );
    if !is_column || edited_stmts.first() != Some(statement) {
        return None;
    }

    Some((
        TextEdit {
            range: Range::new(position, position),
            new_text,
        },
        title,
    ))
}

fn top_level_select(statement: &Statement) -> Option<&ast::Select> {
    let Statement::Query(query) = statement else {
        return None;
    };
    match query.body.as_ref() {
        SetExpr::Select(select) => Some(select),
        _ => None,
    }
}

/// Whether two paths name one file, also through a symbolic link.
fn same_file(a: &Path, b: &Path) -> bool {
    a == b || std::fs::canonicalize(a).is_ok_and(|a| std::fs::canonicalize(b).is_ok_and(|b| a == b))
}

/// The byte offset in `document` where the compiled `sql` begins, when the
/// document holds it verbatim: trimmed, or as the body under `---toml`
/// frontmatter.
///
/// `None` when the two texts differ otherwise (a substituted `@var()`, an
/// inlined ephemeral model, an unsaved change). A position in `sql` then has
/// no known place in `document`.
fn authored_sql_start(document: &str, sql: &str) -> Option<usize> {
    let whole = document.trim();
    let body = if whole == sql {
        whole
    } else {
        rocky_core::models::split_frontmatter(document)?.1
    };
    // `body` is a slice of `document`.
    (body == sql).then(|| body.as_ptr() as usize - document.as_ptr() as usize)
}

/// The range of `name` in `document`, for a reference `r` into the compiled
/// `sql`. `r` counts lines and characters from 1, as `sqlparser` does.
///
/// `None` when `document` does not hold `sql` verbatim, or does not hold
/// `name` at that place.
fn ref_range(document: &str, sql: &str, r: &RefLocation, name: &str) -> Option<Range> {
    let sql_start = authored_sql_start(document, sql)?;
    let mut lines = sql.split_inclusive('\n');
    let before: usize = lines
        .by_ref()
        .take(r.line.checked_sub(1)?)
        .map(str::len)
        .sum();
    let (column, _) = lines.next()?.char_indices().nth(r.col.checked_sub(1)?)?;
    let start = sql_start + before + column;
    let end = start + name.len();
    if document.get(start..end)? != name {
        return None;
    }
    Some(Range::new(
        position_at(document, start)?,
        position_at(document, end)?,
    ))
}

/// The first authored model whose SQL can name the model `name` in a place
/// with no recorded reference to it. `None` when `name` is not a model.
///
/// Read from the tokens, so no SQL shape is left out. A name after `AS` is an
/// alias, and one qualified by another schema is another table. A recorded
/// column of that name is a column where the SQL does not read the model.
/// Where it does, the name can be the whole row of the model.
fn untracked_mention<'a>(result: &'a CompileResult, name: &str) -> Option<&'a Path> {
    let models = &result.project.models;
    let target = models.iter().find(|m| m.config.name == name)?;
    let schema = &target.config.target.schema;
    let ref_map = &result.type_check.reference_map;
    let model_refs = || ref_map.model_refs.get(name).into_iter().flatten();
    let readers: HashSet<&Path> = model_refs().map(|r| r.file.as_path()).collect();
    let columns = ref_map
        .column_refs
        .iter()
        .filter(|((_, column), _)| column.eq_ignore_ascii_case(name))
        .flat_map(|(_, refs)| refs)
        .filter(|r| !readers.contains(r.file.as_path()));
    let known: HashSet<(&Path, usize, usize)> = model_refs()
        .chain(columns)
        .map(|r| (r.file.as_path(), r.line, r.col))
        .collect();

    let authored = models.iter().filter(|m| {
        // The generated latest-version view has no text to edit (#3275).
        !m.config
            .governance
            .version
            .as_ref()
            .is_some_and(rocky_core::model_governance::ModelVersionInfo::is_latest_alias)
    });
    for model in authored {
        let dialect = result
            .project
            .target_dialects
            .parse_dialect(&model.config.name);
        let file = model.file_path.as_path();
        let Ok(tokens) = dialect.tokenize(&model.sql) else {
            return Some(file);
        };
        let tokens: Vec<_> = tokens
            .iter()
            .filter(|t| !matches!(t.token, Token::Whitespace(_)))
            .collect();
        for (i, token) in tokens.iter().enumerate() {
            let Token::Word(word) = &token.token else {
                continue;
            };
            // BigQuery can quote a dotted name as one word: `schema.table`.
            let (inner_qualifier, last) = match word.value.rsplit_once('.') {
                Some((qualifier, last)) => (Some(qualifier), last),
                None => (None, word.value.as_str()),
            };
            if !last.eq_ignore_ascii_case(name) {
                continue;
            }
            let before = i.checked_sub(1).map(|p| &tokens[p].token);
            if matches!(before, Some(Token::Word(w)) if w.keyword == Keyword::AS) {
                continue;
            }
            let qualifier = match (inner_qualifier, before) {
                (Some(qualifier), _) => Some(qualifier),
                (None, Some(Token::Period)) => {
                    Some(match i.checked_sub(2).map(|p| &tokens[p].token) {
                        Some(Token::Word(q)) => q.value.as_str(),
                        _ => "",
                    })
                }
                _ => None,
            };
            if let Some(qualifier) = qualifier {
                let last = qualifier.rsplit('.').next().unwrap_or(qualifier);
                if !last.eq_ignore_ascii_case(schema) {
                    continue;
                }
            }
            let start = token.span.start;
            if !known.contains(&(file, start.line as usize, start.column as usize)) {
                return Some(file);
            }
        }
    }
    None
}

/// The LSP position of byte `offset` in `text`.
fn position_at(text: &str, offset: usize) -> Option<Position> {
    let before = text.get(..offset)?;
    let line = before.matches('\n').count();
    let line_start = before.rfind('\n').map_or(0, |i| i + 1);
    let units = before[line_start..].encode_utf16().count();
    Some(Position::new(
        u32::try_from(line).ok()?,
        u32::try_from(units).ok()?,
    ))
}

/// The byte offset into `sql` just past the last token of its top-level
/// SELECT list. A comment after that token is not part of the list.
///
/// Read from the tokens, because `sqlparser`'s expression spans often stop
/// short: `COUNT(*)` ends at `COUNT`, `a::INT` at `a`.
fn projection_end(sql: &str, dialect: ParseDialect) -> Option<usize> {
    let tokens = dialect.tokenize(sql).ok()?;
    let mut depth = 0usize;
    let mut in_select = false;
    let mut last: Option<&TokenWithSpan> = None;
    for token in &tokens {
        let keyword = match &token.token {
            Token::Whitespace(_) | Token::EOF => continue,
            Token::Word(word) => word.keyword,
            _ => Keyword::NoKeyword,
        };
        match token.token {
            Token::LParen | Token::LBracket | Token::LBrace => depth += 1,
            Token::RParen | Token::RBracket | Token::RBrace => depth = depth.saturating_sub(1),
            _ => {}
        }
        if !in_select {
            in_select = depth == 0 && keyword == Keyword::SELECT;
            continue;
        }
        // `a IS DISTINCT FROM b` has a FROM that does not end the list.
        let after_distinct = matches!(
            last.map(|t| &t.token),
            Some(Token::Word(word)) if word.keyword == Keyword::DISTINCT
        );
        let ends_list = depth == 0
            && (token.token == Token::SemiColon
                || keyword == Keyword::INTO
                || (keyword == Keyword::FROM && !after_distinct));
        if ends_list {
            break;
        }
        last = Some(token);
    }

    // Token spans are 1-based and count `char`s.
    let end = last?.span.end;
    let line = usize::try_from(end.line.checked_sub(1)?).ok()?;
    let chars = usize::try_from(end.column.checked_sub(1)?).ok()?;
    let mut lines = sql.split_inclusive('\n');
    let line_start: usize = lines.by_ref().take(line).map(str::len).sum();
    let bytes: usize = lines.next()?.chars().take(chars).map(char::len_utf8).sum();
    Some(line_start + bytes)
}

// ── AI fallback action payloads ────────────────────────────────────────────

/// Marker on the deferred `CodeAction.data` payload for E010 / E013
/// contract diagnostics. [`code_action_resolve`] dispatches on the `kind`
/// field of the JSON payload so multiple arm payloads can coexist on the
/// same `data` channel.
const AI_CONTRACT_FIX_KIND: &str = "rocky.ai-contract-fix.v1";

/// Marker for the W004 unresolved classification-tag arm. Suggests a
/// `[mask.<tag>]` block appended to `rocky.toml`.
const AI_CLASSIFICATION_FIX_KIND: &str = "rocky.ai-classification-fix.v1";

/// Marker for the `.rocky` DSL parse-error arm. Suggests a corrected
/// DSL pipeline for the affected file.
const AI_DSL_FIX_KIND: &str = "rocky.ai-dsl-fix.v1";

/// Marker for the W005 freshness-coverage arm. Suggests a `[freshness]`
/// block appended to the model's sidecar `.toml`.
const AI_FRESHNESS_FIX_KIND: &str = "rocky.ai-freshness-fix.v1";

/// Diagnostic code for a `.rocky` DSL parse failure. The compile-result
/// diagnostic stream short-circuits on a `ProjectError::RockyParse`, so
/// the LSP re-parses each `.rocky` file in the project on recompile
/// failure and publishes a synthetic diagnostic with this code so
/// `code_action` can hook the AI fix.
const E028: &str = "E028";

// Environment variable that gates every AI fallback arm. Shared with the MCP
// `suggest_freshness_block` tool via `rocky_ai::client::AI_API_KEY_ENV` so the
// two stay aligned; matching `rocky ai`'s behaviour keeps the rules predictable.
use rocky_ai::client::AI_API_KEY_ENV;

/// Serializable payload threaded from [`code_action`] into
/// [`code_action_resolve`] via the LSP `CodeAction.data` field.
///
/// Carrying the model SQL + URI inline (instead of re-deriving from the
/// compile result on resolve) keeps the resolve handler robust against
/// document edits that race the resolve callback.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub(crate) struct AiContractActionData {
    /// Marker matching [`AI_CONTRACT_FIX_KIND`].
    kind: String,
    /// Diagnostic code: `"E010"` or `"E013"`.
    diagnostic_code: String,
    /// Diagnostic message verbatim (the column name is parsed back out at
    /// resolve time).
    diagnostic_message: String,
    /// Model name (project-unique).
    model_name: String,
    /// Model SQL captured at code-action time. Resolve replaces this whole
    /// span with the LLM output, regardless of intervening edits — the
    /// alternative would risk producing partial overwrites.
    model_sql: String,
    /// LSP URI of the model file. Used as the key in the `WorkspaceEdit`.
    uri: tower_lsp::lsp_types::Url,
    /// Direct upstreams of the model — the prompt context lists these so
    /// the LLM knows where to source the missing column.
    upstream_models: Vec<String>,
}

/// Outcome of the LLM-backed resolve step.
#[derive(Debug)]
pub(crate) enum AiResolveOutcome {
    /// LLM produced a usable rewrite; emit this `TextEdit`.
    Edit(TextEdit),
    /// AI fallback could not run (no API key, network failure, malformed
    /// LLM output). The wrapped string is appended to the action title so
    /// the user sees why selecting it didn't change anything.
    Disabled(String),
}

/// Build the deferred AI code-action when the deterministic
/// [`build_contract_quickfix`] returns `None`. The payload here is
/// pure-data; the LLM call lives in [`resolve_ai_contract_action`] and is
/// fired only when the user selects the action.
///
/// Returns `None` for `.rocky` DSL files (separate auto-fix path), when
/// `document` does not begin with `model.sql` (the fix replaces that span with
/// a rewrite of `model.sql`, which would destroy frontmatter or `@var()`), and
/// when
/// the diagnostic message doesn't parse as an E010 / E013 message — those
/// are bugs in the compiler diagnostic emitter rather than fixable
/// at-the-edge by an LLM.
pub(crate) fn build_ai_contract_action(
    code: &str,
    message: &str,
    model: &rocky_core::models::Model,
    document: &str,
    uri: &tower_lsp::lsp_types::Url,
    diag: &Diagnostic,
) -> Option<CodeAction> {
    // `extension()`, not `ends_with`: on a `Path` the latter compares whole
    // COMPONENTS, so `.ends_with(".rocky")` is false for
    // `downstream.rocky` and this skip would silently stop firing
    // (#1730). It was a substring check while `file_path` was a String.
    if model.file_path.extension().is_some_and(|e| e == "rocky") {
        return None;
    }
    if authored_sql_start(document, &model.sql) != Some(0) {
        return None;
    }

    let column = parse_contract_column(code, message)?;
    let title = match code {
        "E010" => format!("AI fix: add required column '{column}' to projection"),
        "E013" => format!("AI fix: restore protected column '{column}'"),
        _ => return None,
    };

    let data = AiContractActionData {
        kind: AI_CONTRACT_FIX_KIND.to_string(),
        diagnostic_code: code.to_string(),
        diagnostic_message: message.to_string(),
        model_name: model.config.name.clone(),
        model_sql: model.sql.clone(),
        uri: uri.clone(),
        upstream_models: model.config.depends_on.clone(),
    };

    Some(CodeAction {
        title,
        kind: Some(CodeActionKind::QUICKFIX),
        diagnostics: Some(vec![diag.clone()]),
        edit: None,
        data: Some(serde_json::to_value(data).ok()?),
        ..Default::default()
    })
}

/// Pull the column name out of an E010 / E013 diagnostic message.
/// Returns `None` if the message doesn't match the expected shape — the
/// compiler emits these strings, so divergence is a regression rather
/// than untrusted-input handling.
fn parse_contract_column<'a>(code: &str, message: &'a str) -> Option<&'a str> {
    match code {
        "E010" => message
            .strip_prefix("required column '")?
            .strip_suffix("' missing from model output"),
        "E013" => message
            .strip_prefix("protected column '")?
            .strip_suffix("' has been removed"),
        _ => None,
    }
}

/// Run the LLM call for an AI contract fix and convert the response into
/// a `TextEdit` that replaces the entire model SQL.
///
/// Replacing the whole SQL (rather than computing a surgical diff) keeps
/// the logic simple: the LLM returns the revised SQL, we wrap it in a
/// `TextEdit` spanning the model's current document range. Any structural
/// drift between request and response (the LLM moves clauses, adds CTEs,
/// renames aliases) lands cleanly in one apply step.
async fn resolve_ai_contract_action(
    data: &AiContractActionData,
    typed_models: &indexmap::IndexMap<String, Vec<rocky_compiler::types::TypedColumn>>,
    base_url: Option<String>,
    residency: rocky_ai::residency::AiResidency,
    usage: Option<rocky_ai::usage::UsageRecorder>,
) -> AiResolveOutcome {
    let api_key = match std::env::var(AI_API_KEY_ENV) {
        Ok(v) if !v.is_empty() => v,
        _ => {
            return AiResolveOutcome::Disabled(format!(
                "{AI_API_KEY_ENV} not set in the LSP environment"
            ));
        }
    };

    let column = match parse_contract_column(&data.diagnostic_code, &data.diagnostic_message) {
        Some(c) => c,
        None => {
            return AiResolveOutcome::Disabled(
                "diagnostic message did not match E010 / E013 shape".to_string(),
            );
        }
    };

    let upstream_block = render_upstream_schemas(&data.upstream_models, typed_models);
    let (system_prompt, user_prompt) = build_contract_fix_prompt(
        &data.model_name,
        &data.diagnostic_code,
        &data.diagnostic_message,
        column,
        &data.model_sql,
        &upstream_block,
    );

    let ai_config = rocky_ai::client::AiConfig {
        provider: "anthropic".to_string(),
        model: "claude-sonnet-4-6".to_string(),
        api_key: rocky_core::redacted::RedactedString::new(api_key),
        default_format: "sql".to_string(),
        max_attempts: 1,
        max_tokens: rocky_ai::client::DEFAULT_MAX_TOKENS,
        base_url,
    };

    let client = match rocky_ai::client::LlmClient::new(ai_config, residency) {
        Ok(c) => c,
        Err(e) => return AiResolveOutcome::Disabled(format!("AI client init failed: {e}")),
    };
    // Recorded for `rocky cost` through the spool: the LSP never writes the
    // state store.
    let client = match &usage {
        Some(recorder) => client.with_usage_sink(recorder.sink()),
        None => client,
    };

    let response = match client.generate(&system_prompt, &user_prompt, None).await {
        Ok(r) => r,
        Err(e) => return AiResolveOutcome::Disabled(format!("AI request failed: {e}")),
    };

    let extracted = rocky_ai::generate::extract_code(&response.content);
    let revised_sql = extracted.trim();
    if revised_sql.is_empty() {
        return AiResolveOutcome::Disabled(
            "AI response did not contain a SQL code block".to_string(),
        );
    }

    AiResolveOutcome::Edit(TextEdit {
        range: full_document_range(&data.model_sql),
        new_text: revised_sql.to_string(),
    })
}

/// Compute the LSP `Range` covering the whole document text. The
/// `code_action_resolve` `WorkspaceEdit` replaces the entire model SQL
/// rather than computing a surgical edit — see
/// [`resolve_ai_contract_action`] for the rationale.
fn full_document_range(text: &str) -> Range {
    let line_count = text.lines().count() as u32;
    let last_line_len = text.lines().last().map_or(0, str::len) as u32;
    Range::new(
        Position::new(0, 0),
        Position::new(line_count.max(1).saturating_sub(1), last_line_len),
    )
}

/// Render the upstream-models block fed to the LLM. Each upstream is
/// listed by name with its typed columns; missing upstreams (not yet
/// compiled / cached) are listed without a column block so the LLM knows
/// they exist but can't ground a column rename against them.
fn render_upstream_schemas(
    upstreams: &[String],
    typed_models: &indexmap::IndexMap<String, Vec<rocky_compiler::types::TypedColumn>>,
) -> String {
    if upstreams.is_empty() {
        return "(no declared upstreams — the model may select from raw sources only)".to_string();
    }
    let mut out = String::new();
    for name in upstreams {
        match typed_models.get(name) {
            Some(cols) if !cols.is_empty() => {
                out.push_str(&format!("- {name}\n"));
                for col in cols {
                    out.push_str(&format!("    - {} : {:?}\n", col.name, col.data_type));
                }
            }
            _ => {
                out.push_str(&format!("- {name} (schema not available)\n"));
            }
        }
    }
    out
}

/// Build the LLM prompt for an E010 / E013 contract fix.
///
/// `system` carries the role + output-format constraint; `user` carries
/// the per-call context (SQL + upstreams). Splitting this way keeps the
/// `system` portion cacheable across resolve calls within a session,
/// matching the Anthropic prompt-caching pattern documented in the
/// `rocky-ai` skill.
fn build_contract_fix_prompt(
    model_name: &str,
    code: &str,
    message: &str,
    column: &str,
    sql: &str,
    upstream_block: &str,
) -> (String, String) {
    let system = "You are an expert SQL engineer working on a Rocky data pipeline. \
                 Your task is to rewrite a model's SQL query so it satisfies a data contract \
                 by adding or restoring a named column to the SELECT projection. \
                 Output ONLY the revised SQL inside a single ```sql fenced block — no \
                 commentary, no explanation, no schema diff. Preserve every other column \
                 and the existing logical structure of the query."
        .to_string();

    let user = format!(
        "Model name: {model_name}\n\
         Diagnostic: {code} — {message}\n\
         Column to add or restore: {column}\n\n\
         Current model SQL:\n```sql\n{sql}\n```\n\n\
         Upstream models and their columns:\n{upstream_block}\n\n\
         Rewrite the model SQL so column `{column}` is included in the output. \
         If `{column}` does not exist verbatim in any upstream, derive it via \
         CAST, computed expression, or join — but keep the rewrite minimal."
    );

    (system, user)
}

/// Apply an [`AiResolveOutcome`] to a `CodeAction`. Shared across the
/// three AI arms — wraps the `TextEdit` in a `WorkspaceEdit` keyed by the
/// arm's target URI, or appends the disable reason to the title so the
/// user sees in the quick-fix menu why selecting it didn't change
/// anything.
fn apply_ai_outcome(
    action: &mut CodeAction,
    outcome: AiResolveOutcome,
    target_uri: &tower_lsp::lsp_types::Url,
) {
    match outcome {
        AiResolveOutcome::Edit(edit) => {
            let mut changes = HashMap::new();
            changes.insert(target_uri.clone(), vec![edit]);
            action.edit = Some(WorkspaceEdit {
                changes: Some(changes),
                ..Default::default()
            });
        }
        AiResolveOutcome::Disabled(reason) => {
            action.title = format!("{} ({reason})", action.title);
        }
    }
}

// ── AI fallback for W004 unresolved classification tag ─────────────────────

/// Serializable payload threaded from [`code_action`] into
/// [`code_action_resolve`] for the W004 arm. The suggested fix is a
/// `[mask.<tag>]` block appended to `rocky.toml`, so the `rocky.toml`
/// URI is carried inline.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub(crate) struct AiClassificationActionData {
    /// Marker matching [`AI_CLASSIFICATION_FIX_KIND`].
    kind: String,
    /// The unresolved classification tag (e.g. `"pii"`).
    tag: String,
    /// Column name carrying the tag.
    column: String,
    /// Model name where the unresolved tag was declared.
    model_name: String,
    /// LSP URI of `rocky.toml` — the file the `WorkspaceEdit` appends to.
    rocky_toml_uri: tower_lsp::lsp_types::Url,
    /// Current contents of `rocky.toml` captured at code-action time.
    /// Used both to compute the append range and to give the LLM grounding
    /// context (so the proposed `[mask.<tag>]` block doesn't collide with
    /// an existing one).
    rocky_toml_text: String,
}

/// Parse the tag + column out of a W004 diagnostic message. Returns
/// `None` if the message doesn't match the shape the compiler emits — the
/// same rationale as [`parse_contract_column`].
fn parse_classification_message(message: &str) -> Option<(&str, &str)> {
    // Compiler shape (see `typecheck::check_classification_tags`):
    // "classification tag '<tag>' on column '<column>' has no matching `[mask]` strategy"
    let rest = message.strip_prefix("classification tag '")?;
    let (tag, rest) = rest.split_once("' on column '")?;
    let column = rest.strip_suffix("' has no matching `[mask]` strategy")?;
    Some((tag, column))
}

/// Build the deferred AI code-action for a W004 diagnostic. Returns
/// `None` if the message doesn't parse as W004 — divergence here is a
/// compiler regression rather than untrusted input.
pub(crate) fn build_ai_classification_action(
    message: &str,
    model_name: &str,
    rocky_toml_uri: &tower_lsp::lsp_types::Url,
    rocky_toml_text: &str,
    diag: &Diagnostic,
) -> Option<CodeAction> {
    let (tag, column) = parse_classification_message(message)?;
    let title = format!("AI fix: add `[mask.{tag}]` block to rocky.toml");

    let data = AiClassificationActionData {
        kind: AI_CLASSIFICATION_FIX_KIND.to_string(),
        tag: tag.to_string(),
        column: column.to_string(),
        model_name: model_name.to_string(),
        rocky_toml_uri: rocky_toml_uri.clone(),
        rocky_toml_text: rocky_toml_text.to_string(),
    };

    Some(CodeAction {
        title,
        kind: Some(CodeActionKind::QUICKFIX),
        diagnostics: Some(vec![diag.clone()]),
        edit: None,
        data: Some(serde_json::to_value(data).ok()?),
        ..Default::default()
    })
}

/// Resolve a W004 AI action — call the LLM, extract a `[mask.<tag>]`
/// TOML snippet, and emit a `TextEdit` that appends it to the end of
/// `rocky.toml`. Appending (rather than splicing into an existing
/// `[mask]` table) keeps the edit logic predictable when the project
/// has no `[mask]` section at all.
async fn resolve_ai_classification_action(
    data: &AiClassificationActionData,
    base_url: Option<String>,
    residency: rocky_ai::residency::AiResidency,
    usage: Option<rocky_ai::usage::UsageRecorder>,
) -> AiResolveOutcome {
    let api_key = match std::env::var(AI_API_KEY_ENV) {
        Ok(v) if !v.is_empty() => v,
        _ => {
            return AiResolveOutcome::Disabled(format!(
                "{AI_API_KEY_ENV} not set in the LSP environment"
            ));
        }
    };

    let (system_prompt, user_prompt) = build_classification_fix_prompt(
        &data.tag,
        &data.column,
        &data.model_name,
        &data.rocky_toml_text,
    );

    let ai_config = rocky_ai::client::AiConfig {
        provider: "anthropic".to_string(),
        model: "claude-sonnet-4-6".to_string(),
        api_key: rocky_core::redacted::RedactedString::new(api_key),
        default_format: "toml".to_string(),
        max_attempts: 1,
        max_tokens: rocky_ai::client::DEFAULT_MAX_TOKENS,
        base_url,
    };

    let client = match rocky_ai::client::LlmClient::new(ai_config, residency) {
        Ok(c) => c,
        Err(e) => return AiResolveOutcome::Disabled(format!("AI client init failed: {e}")),
    };
    // Recorded for `rocky cost` through the spool: the LSP never writes the
    // state store.
    let client = match &usage {
        Some(recorder) => client.with_usage_sink(recorder.sink()),
        None => client,
    };

    let response = match client.generate(&system_prompt, &user_prompt, None).await {
        Ok(r) => r,
        Err(e) => return AiResolveOutcome::Disabled(format!("AI request failed: {e}")),
    };

    let extracted = rocky_ai::generate::extract_code(&response.content);
    let snippet = extracted.trim();
    if snippet.is_empty() {
        return AiResolveOutcome::Disabled(
            "AI response did not contain a TOML code block".to_string(),
        );
    }

    let append_position = end_of_document_position(&data.rocky_toml_text);
    let prefix = if data.rocky_toml_text.is_empty() || data.rocky_toml_text.ends_with("\n\n") {
        ""
    } else if data.rocky_toml_text.ends_with('\n') {
        "\n"
    } else {
        "\n\n"
    };
    let new_text = format!("{prefix}{snippet}\n");

    AiResolveOutcome::Edit(TextEdit {
        range: Range::new(append_position, append_position),
        new_text,
    })
}

/// Build the LLM prompt for a W004 classification-tag fix. The system
/// half encodes the role + output-format constraint; the user half
/// supplies the per-call context. Splitting this way keeps the system
/// portion stable across resolves for prompt caching.
fn build_classification_fix_prompt(
    tag: &str,
    column: &str,
    model_name: &str,
    rocky_toml_text: &str,
) -> (String, String) {
    let system = "You are an expert Rocky data-pipeline reviewer. Your task is to \
                 propose a TOML `[mask.<tag>]` block for the project's `rocky.toml` \
                 so that an unresolved classification tag now resolves. Choose a \
                 reasonable masking strategy for the tag based on its name (e.g. \
                 `pii` / `email` → `hash`; `lineage_only` → `null`; `secret` → \
                 `redact`). Output ONLY the new TOML block inside a single ```toml \
                 fenced block — no commentary, no explanation, no diff. The block \
                 must start with `[mask.<tag>]` on its own line."
        .to_string();

    let user = format!(
        "Unresolved classification tag: `{tag}`\n\
         Declared on column: `{column}` (model `{model_name}`)\n\n\
         Current `rocky.toml`:\n```toml\n{rocky_toml_text}\n```\n\n\
         Emit a `[mask.{tag}]` block that picks a sensible `strategy` for this \
         tag. Do not duplicate or modify any existing block."
    );

    (system, user)
}

/// LSP `Position` pointing at the byte after the last character of `text`.
/// Used as the insertion point for appending a TOML block to
/// `rocky.toml`. Empty text yields `(0, 0)`; text ending in a newline
/// yields the start of the next line; otherwise yields the end of the
/// last non-empty line.
fn end_of_document_position(text: &str) -> Position {
    if text.is_empty() {
        return Position::new(0, 0);
    }
    let line_count = text.lines().count() as u32;
    let last_line_len = text.lines().last().map_or(0, str::len) as u32;
    if text.ends_with('\n') {
        Position::new(line_count, 0)
    } else {
        Position::new(line_count.saturating_sub(1), last_line_len)
    }
}

// ── AI fallback for W005 missing freshness coverage ────────────────────────

/// Serializable payload threaded from [`code_action`] into
/// [`code_action_resolve`] for the W005 arm. The suggested fix is a
/// `[freshness]` block appended to the model's sidecar `.toml`, so the
/// sidecar URI is carried inline alongside the candidate temporal
/// columns the LLM picks `time_column` from.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub(crate) struct AiFreshnessActionData {
    /// Marker matching [`AI_FRESHNESS_FIX_KIND`].
    kind: String,
    /// Model the missing-freshness diagnostic fired on.
    model_name: String,
    /// LSP URI of the model's sidecar `.toml` — the file the
    /// `WorkspaceEdit` appends the `[freshness]` block to.
    sidecar_uri: tower_lsp::lsp_types::Url,
    /// Current contents of the sidecar captured at code-action time.
    /// Used both to compute the append range and to ground the LLM so it
    /// doesn't emit a `[freshness]` block that collides with one already
    /// present.
    sidecar_text: String,
    /// Temporal output columns (DATE / TIMESTAMP / TIMESTAMP_NTZ) of the
    /// model. The LLM chooses one as the `time_column`. Carried as plain
    /// names rather than full `TypedColumn`s — the type is implied by the
    /// W005 condition.
    temporal_columns: Vec<String>,
}

/// Build the deferred AI code-action for a W005 missing-freshness
/// diagnostic. Returns `None` when the model has no temporal columns —
/// which shouldn't happen for a W005 (the compiler only emits it when at
/// least one temporal column exists), so divergence here is a compiler
/// regression rather than untrusted input.
pub(crate) fn build_ai_freshness_action(
    _message: &str,
    model_name: &str,
    sidecar_uri: &tower_lsp::lsp_types::Url,
    sidecar_text: &str,
    typed_cols: &[rocky_compiler::types::TypedColumn],
    diag: &Diagnostic,
) -> Option<CodeAction> {
    let temporal_columns: Vec<String> = typed_cols
        .iter()
        .filter(|c| c.data_type.is_temporal())
        .map(|c| c.name.clone())
        .collect();
    if temporal_columns.is_empty() {
        return None;
    }

    let title = format!("AI fix: add `[freshness]` block to {model_name}.toml");

    let data = AiFreshnessActionData {
        kind: AI_FRESHNESS_FIX_KIND.to_string(),
        model_name: model_name.to_string(),
        sidecar_uri: sidecar_uri.clone(),
        sidecar_text: sidecar_text.to_string(),
        temporal_columns,
    };

    Some(CodeAction {
        title,
        kind: Some(CodeActionKind::QUICKFIX),
        diagnostics: Some(vec![diag.clone()]),
        edit: None,
        data: Some(serde_json::to_value(data).ok()?),
        ..Default::default()
    })
}

/// Resolve a W005 AI action — call the LLM, extract a `[freshness]`
/// TOML snippet, and emit a `TextEdit` that appends it to the end of the
/// model's sidecar `.toml`. Appending (rather than splicing into an
/// existing block) keeps the edit logic predictable when the sidecar has
/// no `[freshness]` section at all — including the empty-file case where
/// the sidecar didn't previously exist.
async fn resolve_ai_freshness_action(
    data: &AiFreshnessActionData,
    base_url: Option<String>,
    residency: rocky_ai::residency::AiResidency,
    usage: Option<rocky_ai::usage::UsageRecorder>,
) -> AiResolveOutcome {
    let api_key = match std::env::var(AI_API_KEY_ENV) {
        Ok(v) if !v.is_empty() => v,
        _ => {
            return AiResolveOutcome::Disabled(format!(
                "{AI_API_KEY_ENV} not set in the LSP environment"
            ));
        }
    };

    let (system_prompt, user_prompt) = rocky_ai::prompt::build_freshness_fix_prompt(
        &data.model_name,
        &data.temporal_columns,
        &data.sidecar_text,
    );

    let ai_config = rocky_ai::client::AiConfig {
        provider: "anthropic".to_string(),
        model: "claude-sonnet-4-6".to_string(),
        api_key: rocky_core::redacted::RedactedString::new(api_key),
        default_format: "toml".to_string(),
        max_attempts: 1,
        max_tokens: rocky_ai::client::DEFAULT_MAX_TOKENS,
        base_url,
    };

    let client = match rocky_ai::client::LlmClient::new(ai_config, residency) {
        Ok(c) => c,
        Err(e) => return AiResolveOutcome::Disabled(format!("AI client init failed: {e}")),
    };
    // Recorded for `rocky cost` through the spool: the LSP never writes the
    // state store.
    let client = match &usage {
        Some(recorder) => client.with_usage_sink(recorder.sink()),
        None => client,
    };

    let response = match client.generate(&system_prompt, &user_prompt, None).await {
        Ok(r) => r,
        Err(e) => return AiResolveOutcome::Disabled(format!("AI request failed: {e}")),
    };

    let extracted = rocky_ai::generate::extract_code(&response.content);
    let snippet = extracted.trim();
    if snippet.is_empty() {
        return AiResolveOutcome::Disabled(
            "AI response did not contain a TOML code block".to_string(),
        );
    }

    let append_position = end_of_document_position(&data.sidecar_text);
    let prefix = if data.sidecar_text.is_empty() || data.sidecar_text.ends_with("\n\n") {
        ""
    } else if data.sidecar_text.ends_with('\n') {
        "\n"
    } else {
        "\n\n"
    };
    let new_text = format!("{prefix}{snippet}\n");

    AiResolveOutcome::Edit(TextEdit {
        range: Range::new(append_position, append_position),
        new_text,
    })
}

// ── AI fallback for `.rocky` DSL parse errors (E028) ───────────────────────

/// Serializable payload threaded from [`code_action`] into
/// [`code_action_resolve`] for the DSL auto-fix arm. Mirrors
/// [`AiContractActionData`] but carries the raw `.rocky` source rather
/// than a SQL model body — parse failure means no `Model` was
/// constructed, so there's no `upstream_models` context to inline.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub(crate) struct AiDslActionData {
    /// Marker matching [`AI_DSL_FIX_KIND`].
    kind: String,
    /// Diagnostic message verbatim (carries the parse-error reason from
    /// [`rocky_lang::ParseError`]).
    diagnostic_message: String,
    /// Raw `.rocky` source captured at code-action time.
    rocky_source: String,
    /// LSP URI of the `.rocky` file.
    uri: tower_lsp::lsp_types::Url,
}

/// Build the deferred AI code-action for an E028 DSL parse diagnostic.
/// Returns `None` if the URI doesn't point at a `.rocky` file — a
/// belt-and-braces guard mirroring the contract arm's `.sql`-only check.
pub(crate) fn build_ai_dsl_action(
    message: &str,
    rocky_source: &str,
    uri: &tower_lsp::lsp_types::Url,
    diag: &Diagnostic,
) -> Option<CodeAction> {
    if uri_extension(uri.as_str()) != "rocky" {
        return None;
    }

    let title = "AI fix: rewrite `.rocky` pipeline to resolve parse error".to_string();

    let data = AiDslActionData {
        kind: AI_DSL_FIX_KIND.to_string(),
        diagnostic_message: message.to_string(),
        rocky_source: rocky_source.to_string(),
        uri: uri.clone(),
    };

    Some(CodeAction {
        title,
        kind: Some(CodeActionKind::QUICKFIX),
        diagnostics: Some(vec![diag.clone()]),
        edit: None,
        data: Some(serde_json::to_value(data).ok()?),
        ..Default::default()
    })
}

/// Resolve a DSL AI action — call the LLM, extract a corrected `.rocky`
/// pipeline, and emit a `TextEdit` that replaces the entire file body.
async fn resolve_ai_dsl_action(
    data: &AiDslActionData,
    base_url: Option<String>,
    residency: rocky_ai::residency::AiResidency,
    usage: Option<rocky_ai::usage::UsageRecorder>,
) -> AiResolveOutcome {
    let api_key = match std::env::var(AI_API_KEY_ENV) {
        Ok(v) if !v.is_empty() => v,
        _ => {
            return AiResolveOutcome::Disabled(format!(
                "{AI_API_KEY_ENV} not set in the LSP environment"
            ));
        }
    };

    let (system_prompt, user_prompt) =
        build_dsl_fix_prompt(&data.diagnostic_message, &data.rocky_source);

    let ai_config = rocky_ai::client::AiConfig {
        provider: "anthropic".to_string(),
        model: "claude-sonnet-4-6".to_string(),
        api_key: rocky_core::redacted::RedactedString::new(api_key),
        default_format: "rocky".to_string(),
        max_attempts: 1,
        max_tokens: rocky_ai::client::DEFAULT_MAX_TOKENS,
        base_url,
    };

    let client = match rocky_ai::client::LlmClient::new(ai_config, residency) {
        Ok(c) => c,
        Err(e) => return AiResolveOutcome::Disabled(format!("AI client init failed: {e}")),
    };
    // Recorded for `rocky cost` through the spool: the LSP never writes the
    // state store.
    let client = match &usage {
        Some(recorder) => client.with_usage_sink(recorder.sink()),
        None => client,
    };

    let response = match client.generate(&system_prompt, &user_prompt, None).await {
        Ok(r) => r,
        Err(e) => return AiResolveOutcome::Disabled(format!("AI request failed: {e}")),
    };

    let extracted = rocky_ai::generate::extract_code(&response.content);
    let revised = extracted.trim();
    if revised.is_empty() {
        return AiResolveOutcome::Disabled(
            "AI response did not contain a `.rocky` code block".to_string(),
        );
    }

    AiResolveOutcome::Edit(TextEdit {
        range: full_document_range(&data.rocky_source),
        new_text: revised.to_string(),
    })
}

/// Build the LLM prompt for a `.rocky` DSL parse-error fix. The system
/// half pins the DSL grammar surface so the LLM doesn't invent
/// keywords; the user half supplies the broken file + parse error.
fn build_dsl_fix_prompt(error_message: &str, rocky_source: &str) -> (String, String) {
    let system = "You are an expert Rocky DSL author. Rocky DSL files use the `.rocky` \
                 extension and define a pipeline as a sequence of top-to-bottom steps. \
                 Recognized steps are: `from <model>`, `where <predicate>`, \
                 `group <keys> { agg: func(...) }`, `derive { name: expr }`, \
                 `select { col1, col2 }`, `join <model> as <alias> on <key> { keep ... }`, \
                 `sort <col> asc|desc`, `take <n>`, `distinct`, `replicate <source>`. \
                 Pipelines always start with `from`, `replicate`, or `select`. The DSL \
                 uses `!=` for NULL-safe inequality (compiles to `IS DISTINCT FROM`). \
                 Your task is to rewrite the user's `.rocky` source so it parses \
                 cleanly. Output ONLY the revised `.rocky` source inside a single \
                 ```rocky fenced block — no commentary, no explanation. Preserve the \
                 user's intent and column names; only change what's necessary to clear \
                 the parse error."
        .to_string();

    let user = format!(
        "Parse error: {error_message}\n\n\
         Current `.rocky` source:\n```rocky\n{rocky_source}\n```\n\n\
         Rewrite this `.rocky` pipeline so it parses cleanly. Keep the change minimal."
    );

    (system, user)
}

/// Convert a [`rocky_lang::ParseError`] into a `Range` + display message
/// suitable for publishing as an LSP diagnostic. The error carries a
/// byte offset which we map to a `(line, character)` `Position` by
/// scanning newlines in `source`. The diagnostic spans one character so
/// the squiggle lands at the offending token rather than a full line.
fn lsp_range_from_parse_error(err: &rocky_lang::ParseError, source: &str) -> (Range, String) {
    use rocky_lang::ParseError;

    let (offset, message) = match err {
        ParseError::UnexpectedToken {
            expected,
            found,
            offset,
        } => (Some(*offset), format!("expected {expected}, found {found}")),
        ParseError::UnexpectedEof { expected } => (
            Some(source.len().saturating_sub(1)),
            format!("unexpected end of file: expected {expected}"),
        ),
        ParseError::InvalidNumber { value } => (None, format!("invalid number: {value}")),
        ParseError::EmptyFile => (None, "empty file: no pipeline steps found".to_string()),
        ParseError::TooDeeplyNested {
            depth,
            limit,
            offset,
        } => (
            Some(*offset),
            format!("expression nested too deeply: depth {depth} exceeds limit {limit}"),
        ),
    };

    let position = offset
        .map(|off| byte_offset_to_position(source, off))
        .unwrap_or_else(|| Position::new(0, 0));
    let end = Position::new(position.line, position.character.saturating_add(1));
    (Range::new(position, end), message)
}

/// Convert an LSP UTF-16 character offset within a single line into a Rust
/// byte offset.
///
/// LSP `Position.character` is a count of UTF-16 code units, not bytes. Using
/// it directly to slice a `&str` panics the moment a multibyte character
/// (e.g. `é`, an emoji) sits before the cursor, because the offset lands
/// inside a UTF-8 code point. This walks `char_indices`, accumulating each
/// character's `len_utf16()` until the requested UTF-16 count is reached, and
/// returns the byte index of the boundary. The result is always a valid char
/// boundary and is clamped to `line.len()` when the offset runs past the end
/// of the line (e.g. a column past the last character).
fn utf16_to_byte_offset(line: &str, utf16_character: usize) -> usize {
    if utf16_character == 0 {
        return 0;
    }
    let mut utf16_count = 0usize;
    for (byte_idx, ch) in line.char_indices() {
        if utf16_count >= utf16_character {
            return byte_idx;
        }
        utf16_count += ch.len_utf16();
    }
    // The offset reached or exceeded the end of the line — clamp to the end,
    // which is always a valid char boundary.
    line.len()
}

/// Convert a byte offset into an LSP `(line, character)` `Position` by
/// scanning `source`. UTF-16 alignment isn't applied — the same
/// approximation `publish_diagnostics` makes for compiler diagnostics,
/// since they don't carry exact character widths either.
fn byte_offset_to_position(source: &str, offset: usize) -> Position {
    let offset = offset.min(source.len());
    let mut line = 0u32;
    let mut col = 0u32;
    for (i, ch) in source.char_indices() {
        if i >= offset {
            break;
        }
        if ch == '\n' {
            line = line.saturating_add(1);
            col = 0;
        } else {
            col = col.saturating_add(1);
        }
    }
    Position::new(line, col)
}

/// Collect semantic tokens from a parsed query.
fn collect_semantic_tokens_from_query(
    query: &ast::Query,
    model_names: &std::collections::HashSet<&str>,
    func_names: &std::collections::HashSet<&str>,
    tokens: &mut Vec<(u32, u32, u32, u32)>,
) {
    // Handle CTEs
    if let Some(with) = &query.with {
        for cte in &with.cte_tables {
            collect_semantic_tokens_from_query(&cte.query, model_names, func_names, tokens);
        }
    }

    if let SetExpr::Select(select) = query.body.as_ref() {
        // Table references
        for table in &select.from {
            collect_tokens_from_table_factor(&table.relation, model_names, tokens);
            for join in &table.joins {
                collect_tokens_from_table_factor(&join.relation, model_names, tokens);
            }
        }

        // SELECT expressions
        for item in &select.projection {
            match item {
                ast::SelectItem::UnnamedExpr(expr)
                | ast::SelectItem::ExprWithAlias { expr, .. } => {
                    collect_tokens_from_expr(expr, func_names, tokens);
                }
                _ => {}
            }
        }

        // WHERE
        if let Some(ref sel) = select.selection {
            collect_tokens_from_expr(sel, func_names, tokens);
        }
    }
}

fn collect_tokens_from_table_factor(
    factor: &ast::TableFactor,
    model_names: &std::collections::HashSet<&str>,
    tokens: &mut Vec<(u32, u32, u32, u32)>,
) {
    if let ast::TableFactor::Table { name, .. } = factor {
        let table_name = name.to_string();
        if model_names.contains(table_name.as_str())
            && let Some(first_part) = name.0.first()
            && let Some(first_ident) = first_part.as_ident()
        {
            let line = first_ident.span.start.line as u32;
            let col = first_ident.span.start.column as u32;
            // sqlparser uses 1-indexed line/column; LSP expects 0-indexed.
            // Only emit a token for the leading identifier so the range
            // can't extend past the line if the qualified name wraps.
            let len = first_ident.value.len() as u32;
            tokens.push((line.saturating_sub(1), col.saturating_sub(1), len, 0)); // NAMESPACE
        }
    }
}

fn collect_tokens_from_expr(
    expr: &ast::Expr,
    func_names: &std::collections::HashSet<&str>,
    tokens: &mut Vec<(u32, u32, u32, u32)>,
) {
    match expr {
        ast::Expr::Identifier(ident) => {
            let line = ident.span.start.line as u32;
            let col = ident.span.start.column as u32;
            // sqlparser uses 1-indexed line/column; LSP expects 0-indexed.
            if line > 0 && col > 0 {
                tokens.push((line - 1, col - 1, ident.value.len() as u32, 1)); // VARIABLE
            }
        }
        ast::Expr::CompoundIdentifier(parts) => {
            for part in parts {
                let line = part.span.start.line as u32;
                let col = part.span.start.column as u32;
                if line > 0 && col > 0 {
                    tokens.push((line - 1, col - 1, part.value.len() as u32, 1)); // VARIABLE
                }
            }
        }
        ast::Expr::Function(f) => {
            let func_name = f.name.to_string().to_uppercase();
            if func_names.contains(func_name.as_str())
                && let Some(first_part) = f.name.0.first()
                && let Some(first_ident) = first_part.as_ident()
            {
                let line = first_ident.span.start.line as u32;
                let col = first_ident.span.start.column as u32;
                // Emit only the first ident's length to keep the range
                // single-line and within the line bounds.
                let len = first_ident.value.len() as u32;
                if line > 0 && col > 0 {
                    tokens.push((line - 1, col - 1, len, 2)); // FUNCTION
                }
            }
            if let ast::FunctionArguments::List(arg_list) = &f.args {
                for arg in &arg_list.args {
                    if let ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(e)) = arg {
                        collect_tokens_from_expr(e, func_names, tokens);
                    }
                }
            }
        }
        ast::Expr::BinaryOp { left, right, .. } => {
            collect_tokens_from_expr(left, func_names, tokens);
            collect_tokens_from_expr(right, func_names, tokens);
        }
        ast::Expr::UnaryOp { expr: inner, .. }
        | ast::Expr::Nested(inner)
        | ast::Expr::IsNull(inner)
        | ast::Expr::IsNotNull(inner)
        | ast::Expr::Cast { expr: inner, .. } => {
            collect_tokens_from_expr(inner, func_names, tokens);
        }
        ast::Expr::Case {
            operand,
            conditions,
            else_result,
            ..
        } => {
            if let Some(op) = operand {
                collect_tokens_from_expr(op, func_names, tokens);
            }
            for case_when in conditions {
                collect_tokens_from_expr(&case_when.condition, func_names, tokens);
                collect_tokens_from_expr(&case_when.result, func_names, tokens);
            }
            if let Some(e) = else_result {
                collect_tokens_from_expr(e, func_names, tokens);
            }
        }
        _ => {}
    }
}

// ── URI extension helper ───────────────────────────────────────────────────

/// Extract file extension from a URI string (e.g., "file:///foo.rocky" -> "rocky").
fn uri_extension(uri: &str) -> &str {
    uri.rsplit_once('.').map(|(_, ext)| ext).unwrap_or("")
}

// ── Rocky pipeline step extraction ─────────────────────────────────────────

/// Pipeline step keywords recognized in `.rocky` files.
const ROCKY_STEP_KEYWORDS: &[&str] = &[
    "from",
    "where",
    "group",
    "derive",
    "select",
    "join",
    "sort",
    "take",
    "distinct",
    "replicate",
];

/// One-line doc for a [`ROCKY_STEP_KEYWORDS`] entry, shown as a completion
/// item's `detail` (#1800). Mirrors the per-step sentence in
/// `docs/src/content/docs/concepts/rocky-dsl.md`. The fallback arm is a
/// safety net, not an expected path: it must never panic on a completion
/// request, even if this list and `ROCKY_STEP_KEYWORDS` ever drift.
fn rocky_step_keyword_detail(keyword: &str) -> &'static str {
    match keyword {
        "from" => "from <model> - Start the pipeline from a model or table",
        "where" => "where <predicate> - Filter rows (HAVING after group)",
        "group" => "group <keys> { ... } - Group rows and define aggregations",
        "derive" => "derive { name: expr } - Add computed columns",
        "select" => "select { col1, col2 } - Choose which columns to keep",
        "join" => "join <model> on <key> - Join another model by key columns",
        "sort" => "sort <col> [asc|desc] - Order results",
        "take" => "take <n> - Limit the number of rows",
        "distinct" => "distinct - Deduplicate rows",
        "replicate" => "replicate - Shorthand for SELECT * (bronze passthrough)",
        _ => "Rocky pipeline step",
    }
}

/// A pipeline step found in a `.rocky` file.
struct RockyPipelineStep {
    keyword: String,
    detail: Option<String>,
    line: usize,
}

/// Extract pipeline step keywords from `.rocky` source text.
fn extract_rocky_pipeline_steps(text: &str) -> Vec<RockyPipelineStep> {
    let mut steps = Vec::new();

    for (i, line) in text.lines().enumerate() {
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with("--") {
            continue;
        }
        for &kw in ROCKY_STEP_KEYWORDS {
            if let Some(rest) = trimmed.strip_prefix(kw)
                && (rest.is_empty() || !rest.as_bytes()[0].is_ascii_alphanumeric())
            {
                // Capture the rest of the line (after keyword) as detail
                let detail = rest.trim();
                let detail = if detail.is_empty() {
                    None
                } else {
                    // Truncate long details by characters, not bytes — a
                    // multibyte char straddling byte 57 would panic on a
                    // non-char-boundary slice. The buffer text is attacker/
                    // user-controlled (any LSP client), so this must not crash
                    // the server. Mirrors the char-based intent truncation above.
                    let d = detail.trim_end_matches('{').trim();
                    if d.chars().count() > 60 {
                        Some(format!("{}...", d.chars().take(57).collect::<String>()))
                    } else {
                        Some(d.to_string())
                    }
                };
                steps.push(RockyPipelineStep {
                    keyword: kw.to_string(),
                    detail,
                    line: i,
                });
                break;
            }
        }
    }

    steps
}

// ── Folding range computation ──────────────────────────────────────────────

/// Compute folding ranges for a document based on file extension.
fn compute_folding_ranges(text: &str, ext: &str) -> Vec<FoldingRange> {
    match ext {
        "rocky" => compute_rocky_folding_ranges(text),
        "sql" => compute_sql_folding_ranges(text),
        "toml" => compute_toml_folding_ranges(text),
        _ => Vec::new(),
    }
}

/// Folding ranges for `.rocky` files: brace blocks and consecutive comment lines.
fn compute_rocky_folding_ranges(text: &str) -> Vec<FoldingRange> {
    let mut ranges = Vec::new();
    let lines: Vec<&str> = text.lines().collect();

    // Brace-block folding: track open brace positions via a stack.
    let mut brace_stack: Vec<u32> = Vec::new();
    for (i, line) in lines.iter().enumerate() {
        let trimmed = line.trim();
        for ch in trimmed.chars() {
            match ch {
                '{' => brace_stack.push(i as u32),
                '}' => {
                    if let Some(start) = brace_stack.pop()
                        && (i as u32) > start
                    {
                        ranges.push(FoldingRange {
                            start_line: start,
                            start_character: None,
                            end_line: i as u32,
                            end_character: None,
                            kind: Some(FoldingRangeKind::Region),
                            collapsed_text: None,
                        });
                    }
                }
                _ => {}
            }
        }
    }

    // Consecutive comment line groups (3+ lines).
    fold_consecutive_comment_lines(&lines, "--", &mut ranges);

    ranges
}

/// Folding ranges for `.sql` files: CASE..END, WITH CTE spans, comment blocks.
fn compute_sql_folding_ranges(text: &str) -> Vec<FoldingRange> {
    let mut ranges = Vec::new();
    let lines: Vec<&str> = text.lines().collect();

    // CASE..END folding (case-insensitive).
    let mut case_stack: Vec<u32> = Vec::new();
    for (i, line) in lines.iter().enumerate() {
        let upper = line.trim().to_uppercase();
        // Count CASE and END keywords on this line.
        // Simple heuristic: standalone CASE / END token boundaries.
        for token in upper.split_whitespace() {
            if token == "CASE" || token.starts_with("CASE,") || token.ends_with(",CASE") {
                case_stack.push(i as u32);
            } else if (token == "END" || token == "END," || token == "END)")
                && let Some(start) = case_stack.pop()
                && (i as u32) > start
            {
                ranges.push(FoldingRange {
                    start_line: start,
                    start_character: None,
                    end_line: i as u32,
                    end_character: None,
                    kind: Some(FoldingRangeKind::Region),
                    collapsed_text: None,
                });
            }
        }
    }

    // WITH CTE spans: from CTE name AS ( to closing ).
    // Track parenthesis nesting within the WITH block.
    let mut in_with = false;
    let mut cte_start: Option<u32> = None;
    let mut paren_depth: i32 = 0;

    for (i, line) in lines.iter().enumerate() {
        let upper = line.trim().to_uppercase();
        let tokens: Vec<&str> = upper.split_whitespace().collect();

        if !in_with && (tokens.first() == Some(&"WITH") || upper.starts_with("WITH ")) {
            in_with = true;
            // The CTE name follows WITH
            cte_start = Some(i as u32);
            paren_depth = 0;
        }

        if in_with {
            for ch in line.chars() {
                match ch {
                    '(' => paren_depth += 1,
                    ')' => {
                        paren_depth -= 1;
                        if paren_depth == 0 {
                            if let Some(start) = cte_start.take()
                                && (i as u32) > start
                            {
                                ranges.push(FoldingRange {
                                    start_line: start,
                                    start_character: None,
                                    end_line: i as u32,
                                    end_character: None,
                                    kind: Some(FoldingRangeKind::Region),
                                    collapsed_text: None,
                                });
                            }
                            // Check if the next non-blank line starts a new CTE
                            // (has comma + name + AS pattern).
                            // For now, set cte_start to next line if still in WITH block.
                            let rest = upper.trim_end();
                            if rest.ends_with(',') {
                                cte_start = Some(i as u32 + 1);
                            }
                        }
                    }
                    _ => {}
                }
            }

            // If the line has a comma after closing paren, next CTE starts
            if paren_depth == 0 && cte_start.is_none() {
                let trimmed = line.trim();
                if trimmed.ends_with(',') {
                    cte_start = Some(i as u32 + 1);
                } else {
                    // Final SELECT or end of WITH block
                    in_with = false;
                }
            }
        }
    }

    // Block comments /* ... */
    let mut block_start: Option<u32> = None;
    for (i, line) in lines.iter().enumerate() {
        if block_start.is_none() && line.contains("/*") {
            block_start = Some(i as u32);
        }
        if block_start.is_some()
            && line.contains("*/")
            && let Some(start) = block_start.take()
            && (i as u32) > start
        {
            ranges.push(FoldingRange {
                start_line: start,
                start_character: None,
                end_line: i as u32,
                end_character: None,
                kind: Some(FoldingRangeKind::Comment),
                collapsed_text: None,
            });
        }
    }

    // Consecutive single-line comment groups.
    fold_consecutive_comment_lines(&lines, "--", &mut ranges);

    ranges
}

/// Folding ranges for `.toml` files: section headers and comment blocks.
fn compute_toml_folding_ranges(text: &str) -> Vec<FoldingRange> {
    let mut ranges = Vec::new();
    let lines: Vec<&str> = text.lines().collect();

    // Section headers: [section] to next [section] or EOF.
    let mut section_start: Option<u32> = None;

    for (i, line) in lines.iter().enumerate() {
        let trimmed = line.trim();
        if trimmed.starts_with('[') && !trimmed.starts_with("[[") || trimmed.starts_with("[[") {
            // Close previous section.
            if let Some(start) = section_start.take() {
                // End at the last non-blank line before this section header.
                let end = find_last_nonblank_before(&lines, i);
                if end > start as usize {
                    ranges.push(FoldingRange {
                        start_line: start,
                        start_character: None,
                        end_line: end as u32,
                        end_character: None,
                        kind: Some(FoldingRangeKind::Region),
                        collapsed_text: None,
                    });
                }
            }
            section_start = Some(i as u32);
        }
    }
    // Close final section.
    if let Some(start) = section_start {
        let end = find_last_nonblank_before(&lines, lines.len());
        if end > start as usize {
            ranges.push(FoldingRange {
                start_line: start,
                start_character: None,
                end_line: end as u32,
                end_character: None,
                kind: Some(FoldingRangeKind::Region),
                collapsed_text: None,
            });
        }
    }

    // Consecutive comment line groups.
    fold_consecutive_comment_lines(&lines, "#", &mut ranges);

    ranges
}

/// Group consecutive lines that start with `prefix` into folding ranges.
/// Only creates a range if 2+ consecutive comment lines are found.
fn fold_consecutive_comment_lines(lines: &[&str], prefix: &str, ranges: &mut Vec<FoldingRange>) {
    let mut run_start: Option<u32> = None;

    for (i, line) in lines.iter().enumerate() {
        if line.trim().starts_with(prefix) {
            if run_start.is_none() {
                run_start = Some(i as u32);
            }
        } else if let Some(start) = run_start.take() {
            let end = i as u32 - 1;
            if end > start {
                ranges.push(FoldingRange {
                    start_line: start,
                    start_character: None,
                    end_line: end,
                    end_character: None,
                    kind: Some(FoldingRangeKind::Comment),
                    collapsed_text: None,
                });
            }
        }
    }
    // Handle run at EOF.
    if let Some(start) = run_start {
        let end = lines.len() as u32 - 1;
        if end > start {
            ranges.push(FoldingRange {
                start_line: start,
                start_character: None,
                end_line: end,
                end_character: None,
                kind: Some(FoldingRangeKind::Comment),
                collapsed_text: None,
            });
        }
    }
}

/// Find the last non-blank line index before `before_idx`.
fn find_last_nonblank_before(lines: &[&str], before_idx: usize) -> usize {
    let mut last = 0;
    for (i, line) in lines.iter().enumerate().take(before_idx) {
        if !line.trim().is_empty() {
            last = i;
        }
    }
    last
}

// ── Incremental compilation (Phase 3H) ──────────────────────────────────────

/// `path` with `.` and `..` components folded away, without touching the
/// filesystem (so a symlinked directory keeps its spelling).
fn lexically_normalized(path: &std::path::Path) -> std::path::PathBuf {
    use std::path::Component;
    let mut out = std::path::PathBuf::new();
    for component in path.components() {
        match component {
            Component::CurDir => {}
            Component::ParentDir
                if matches!(out.components().next_back(), Some(Component::Normal(_))) =>
            {
                out.pop();
            }
            other => out.push(other.as_os_str()),
        }
    }
    out
}

/// The compile diagnostics grouped by the file they belong on.
///
/// A diagnostic that names a model goes on the model's file. E051 and W051
/// name a user-defined function instead: they go on the function's `.toml`
/// under `functions/` (the registry knows the path; an invalid definition
/// that is not in the registry carries it in its span). Anything else that
/// names no model has no file and is skipped. A consumer diagnostic (E060)
/// goes on the `consumers/` file its span names.
fn diagnostics_by_uri(result: &CompileResult) -> HashMap<Url, Vec<Diagnostic>> {
    let mut by_uri: HashMap<Url, Vec<Diagnostic>> = HashMap::new();

    for d in &result.diagnostics {
        let file = if let Some(model) = result.project.model(&d.model) {
            model.file_path.clone()
        } else if &*d.code == rocky_compiler::diagnostic::E051
            || &*d.code == rocky_compiler::diagnostic::W051
        {
            let from_registry = result
                .semantic_graph
                .functions()
                .get(&d.model)
                .map(|f| f.def.file_path.clone());
            let from_span = d
                .span
                .as_ref()
                .filter(|s| !s.file.is_empty())
                .map(|s| std::path::PathBuf::from(&s.file));
            match from_registry.or(from_span) {
                // The loader reaches `functions/` as `<models>/../functions`;
                // an editor matches open documents by the plain path.
                Some(path) => lexically_normalized(&path),
                None => continue,
            }
        } else if &*d.code == rocky_compiler::diagnostic::E074 {
            // A refused model is not in the project: the diagnostic names
            // its file in its span (#2618).
            match d.span.as_ref().filter(|s| !s.file.is_empty()) {
                Some(span) => lexically_normalized(std::path::Path::new(&span.file)),
                None => continue,
            }
        } else if rocky_compiler::consumers::is_consumer_diagnostic(d) {
            // A consumer record is not a model: the diagnostic names the
            // `consumers/<name>.toml` file in its span.
            match d.span.as_ref().filter(|s| !s.file.is_empty()) {
                Some(span) => lexically_normalized(std::path::Path::new(&span.file)),
                None => continue,
            }
        } else {
            continue;
        };
        let Ok(uri) = Url::from_file_path(&file) else {
            continue;
        };

        let severity = match d.severity {
            rocky_compiler::diagnostic::Severity::Error => DiagnosticSeverity::ERROR,
            rocky_compiler::diagnostic::Severity::Warning => DiagnosticSeverity::WARNING,
            rocky_compiler::diagnostic::Severity::Info => DiagnosticSeverity::INFORMATION,
        };

        let range = if let Some(ref span) = d.span {
            Range::new(
                Position::new(span.line.saturating_sub(1) as u32, span.col as u32),
                Position::new(span.line.saturating_sub(1) as u32, span.col as u32 + 1),
            )
        } else {
            Range::new(Position::new(0, 0), Position::new(0, 0))
        };

        by_uri.entry(uri).or_default().push(Diagnostic {
            range,
            severity: Some(severity),
            code: Some(NumberOrString::String(d.code.to_string())),
            source: Some("rocky".to_string()),
            message: d.message.to_string(),
            ..Default::default()
        });
    }

    by_uri
}

/// The compile-diagnostic publication state shared by both LSP compile paths
/// (`recompile` and the debounced `didChange` pass).
///
/// Each compile takes a generation number when it starts. Publications are
/// serialized by an async lock held across their sends, and one older than
/// the last publication sent is dropped. Without both, a slow compile that
/// finished after a newer one, or two publications whose sends interleaved,
/// could leave a stale diagnostic on the editor after the newer clear.
#[derive(Debug, Default)]
struct PublishedDiagnostics {
    /// The last generation handed out by [`Self::begin_compile`].
    started: std::sync::atomic::AtomicU64,
    /// How many results have been stored. Bumped under `state`.
    stores: std::sync::atomic::AtomicU64,
    /// Held across a whole publication. Only publishers take it.
    state: Mutex<PublishedState>,
    /// A compile newer than the stored result failed, so that result can be
    /// older than the files. Written under `state`; an atomic because a
    /// client handler must not wait for that lock.
    behind_failure: AtomicBool,
}

#[derive(Debug, Default)]
struct PublishedState {
    /// The files that carried a compile diagnostic at the last publication.
    /// The next publication sends an empty list for each that is now clean,
    /// so a fixed diagnostic on another file (a pipeline changed from
    /// ClickHouse to DuckDB clears E053 on the models it named) leaves the
    /// editor.
    files: HashSet<Url>,
    /// The generation of the last publication sent.
    generation: u64,
    /// The newest generation that failed to compile.
    failed: u64,
    /// The `.rocky` files that carry an E028 parse error from a failed
    /// compile. A later successful compile clears them like `files`.
    parse_files: HashSet<Url>,
    /// A compile failed since the last result was stored. Its kept files
    /// may be missing from the next result stored, which then schedules a
    /// recompile for them.
    failed_since_store: bool,
}

impl PublishedDiagnostics {
    /// Take the generation for a compile that starts now.
    fn begin_compile(&self) -> u64 {
        self.started.fetch_add(1, Ordering::SeqCst) + 1
    }

    /// How many results have been stored. A compile reads it before
    /// [`Self::begin_compile`] and passes it to [`Self::compile_failed`].
    fn stores(&self) -> u64 {
        self.stores.load(Ordering::SeqCst)
    }

    /// Record that the compile of `generation` failed. It publishes nothing
    /// and clears nothing, so an older success that finishes later is still
    /// the last good result and may publish and be stored. Only a success
    /// that started later than it ends that.
    ///
    /// Returns whether a result was stored after this compile began
    /// (`stores_at_start` is [`Self::stores`] read before its generation was
    /// taken). That compile may have taken the change that would take the
    /// failed compile's kept files, so the caller schedules a recompile for
    /// them. A result stored later finds `failed_since_store` and does the
    /// same. So every recompile a failure schedules needs a stored success:
    /// compiles that only fail never start another one, even when they
    /// overlap each other.
    async fn compile_failed(&self, generation: u64, stores_at_start: u64) -> bool {
        let mut last = self.state.lock().await;
        last.failed = last.failed.max(generation);
        last.failed_since_store = true;
        if last.failed > last.generation {
            self.behind_failure.store(true, Ordering::SeqCst);
        }
        self.stores.load(Ordering::SeqCst) != stores_at_start
    }

    /// Whether a compile newer than the stored result failed.
    fn behind_failure(&self) -> bool {
        self.behind_failure.load(Ordering::SeqCst)
    }
}

/// What [`RockyLsp::publish_compile_diagnostics`] did with a result.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Publication {
    /// Older than the last result stored: not used.
    Dropped,
    /// Stored, and no compile failed since the last result was stored.
    Stored,
    /// Stored, and a compile failed since the last result was stored. That
    /// failure kept its files for the next recompile, and this result may
    /// not have them: it is older than the failure, or it took its files
    /// before the failure kept them.
    StoredSinceFailure,
}

impl Publication {
    /// Whether the result was stored.
    fn stored(self) -> bool {
        match self {
            Self::Dropped => false,
            Self::Stored | Self::StoredSinceFailure => true,
        }
    }
}

/// What to send for one publication: the files with diagnostics now, plus an
/// empty list for each file in `previous` that is clean now. The second
/// value is the set to remember for the next publication.
///
/// Files that were clean and stay clean produce nothing, so an ordinary
/// compile of a clean project puts nothing on the wire.
fn plan_publication(
    previous: &HashSet<Url>,
    current: HashMap<Url, Vec<Diagnostic>>,
) -> (Vec<(Url, Vec<Diagnostic>)>, HashSet<Url>) {
    let now: HashSet<Url> = current.keys().cloned().collect();
    let mut outgoing: Vec<(Url, Vec<Diagnostic>)> = current.into_iter().collect();
    for gone in previous.difference(&now) {
        outgoing.push((gone.clone(), Vec::new()));
    }
    (outgoing, now)
}

/// Run the per-model-target checks of `rocky compile` over a fresh compile
/// result, so the editor shows the diagnostics the CLI shows for a project
/// with several pipelines. Both compile paths (`recompile` and the debounced
/// `didChange` pass) call this one function.
///
/// Reads `rocky.toml` next to the models directory. A missing or unreadable
/// file adds nothing here: the unreadable case is already published as W013
/// by [`RockyLsp::publish_project_config_diagnostic`].
fn apply_project_gates(
    models_dir: &std::path::Path,
    result: &mut rocky_compiler::compile::CompileResult,
) {
    let Some(toml_path) = RockyLsp::project_config_path(models_dir) else {
        return;
    };
    let Ok(Some(config)) = rocky_core::config::load_optional_project_config(Some(&toml_path))
    else {
        return;
    };
    crate::project_gates::apply_project_gates(
        result,
        &config,
        &toml_path,
        crate::project_gates::ModelSqlForm::Authored,
    );
}

/// The warehouse each model runs on, resolved the way `rocky compile`
/// resolves it ([`rocky_compiler::model_targets`]), so the editor types a
/// `CAST` whose width differs between warehouses as the CLI does (#2342).
///
/// Resolving reads every pipeline's model files, so the result is kept:
///
/// ```text
///   full compile (startup, save, no previous result)
///       resolve ── compile ── result stored ── keep (targets, rocky.toml hash)
///   an edit ── rocky.toml unchanged since the kept ones ── incremental, kept targets
///           └─ changed, or nothing kept ──────────────── full compile
/// ```
///
/// A changed target retypes every cast, so an incremental compile, which
/// keeps the previous types of the models an edit does not reach, must not
/// run with targets other than those of the stored result. So targets are
/// kept only when their compile's result is stored: a full compile that
/// fails, or loses to a newer one, keeps nothing, and the previous kept
/// targets still match the stored result. A full compile still running when
/// an edit comes leaves the old kept hash in place, which no longer matches
/// a changed `rocky.toml`, so that edit compiles in full too.
///
/// Which models a pipeline loads changes only when a model file is created
/// or deleted on disk. A save runs a full compile, and so does a created or
/// deleted file the editor reports as a watched-file event (a model added
/// outside the editor arrives only that way). An edit of an existing file,
/// saved or not, changes neither, so it compiles incrementally with the kept
/// targets.
///
/// The lock is a plain `std` mutex, held only while the value is read or
/// replaced, never across an `.await`.
#[derive(Default)]
struct CastTargets {
    kept: std::sync::Mutex<Option<KeptCastTargets>>,
}

struct KeptCastTargets {
    /// The compile generation whose stored result these targets typed.
    generation: u64,
    resolved: ResolvedCastTargets,
}

/// Targets resolved from disk, with the `rocky.toml` they came from.
struct ResolvedCastTargets {
    /// A hash of the `rocky.toml` bytes, read before the targets; `None`
    /// when there was no readable file.
    config: Option<u64>,
    targets: rocky_compiler::operand_check::TargetDialects,
}

impl CastTargets {
    /// Resolve the targets from disk. Nothing is kept until
    /// [`Self::keep`].
    fn resolve(models_dir: &std::path::Path) -> ResolvedCastTargets {
        let config = config_fingerprint(models_dir);
        let targets = project_target_dialects(models_dir);
        ResolvedCastTargets { config, targets }
    }

    /// Keep `resolved`: the full compile of `generation` that used it
    /// stored its result. An older generation never replaces a newer one.
    fn keep(&self, generation: u64, resolved: ResolvedCastTargets) {
        let mut kept = self
            .kept
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if kept.as_ref().is_none_or(|k| k.generation <= generation) {
            *kept = Some(KeptCastTargets {
                generation,
                resolved,
            });
        }
    }

    /// The kept targets, while `rocky.toml` is unchanged since they were
    /// resolved. `None` when nothing is kept or the file changed: the caller
    /// then runs a full compile, which resolves them again.
    fn kept(
        &self,
        models_dir: &std::path::Path,
    ) -> Option<rocky_compiler::operand_check::TargetDialects> {
        let config = config_fingerprint(models_dir);
        let kept = self
            .kept
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        kept.as_ref()
            .filter(|kept| kept.resolved.config == config)
            .map(|kept| kept.resolved.targets.clone())
    }
}

/// A hash of the project's `rocky.toml` bytes, or `None` when it cannot be
/// read.
fn config_fingerprint(models_dir: &std::path::Path) -> Option<u64> {
    use std::hash::{Hash, Hasher};
    let bytes = std::fs::read(RockyLsp::project_config_path(models_dir)?).ok()?;
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    bytes.hash(&mut hasher);
    Some(hasher.finish())
}

/// The cast targets of the project around `models_dir`: the same resolver
/// `rocky compile` uses. No target for any model when `rocky.toml` is
/// missing or unreadable (the unreadable case is published as W013).
fn project_target_dialects(
    models_dir: &std::path::Path,
) -> rocky_compiler::operand_check::TargetDialects {
    let Some(toml_path) = RockyLsp::project_config_path(models_dir) else {
        return Default::default();
    };
    let Ok(config) = rocky_core::config::load_optional_project_config(Some(&toml_path)) else {
        return Default::default();
    };
    rocky_compiler::model_targets::target_dialects(config.as_ref(), &toml_path)
}

/// Incremental compilation: recompile only changed models + dependents.
///
/// §P3.1 — delegates to `rocky_compiler::compile::compile_incremental`,
/// which reuses `previous.type_check.typed_models` for non-affected
/// models instead of re-typechecking the whole project.
pub fn compile_incremental(
    changed_files: &[std::path::PathBuf],
    previous: &CompileResult,
    config: &CompilerConfig,
) -> std::result::Result<CompileResult, rocky_compiler::compile::CompileError> {
    rocky_compiler::compile::compile_incremental(config, changed_files, previous)
}

/// Whether `error` is the strict compile's refusal of a model whose SQL does
/// not parse, which the LSP's full compile reports per model instead
/// (#2618).
fn is_parse_failure(error: &rocky_compiler::compile::CompileError) -> bool {
    use rocky_compiler::compile::CompileError;
    use rocky_compiler::project::ProjectError;
    use rocky_compiler::resolve::ResolveError;
    matches!(
        error,
        CompileError::Project(ProjectError::Resolve(
            ResolveError::LineageExtractionMany { .. }
        ))
    )
}

/// Whether `result` refused a model (`E074`), so it does not hold the whole
/// project.
fn refused_a_model(result: &CompileResult) -> bool {
    result
        .diagnostics
        .iter()
        .any(|d| &*d.code == rocky_compiler::diagnostic::E074)
}

/// Whether `previous` can be the base of an incremental compile: it exists
/// and holds the whole project (no `E074`, #2618).
fn is_incremental_base(previous: Option<&CompileResult>) -> bool {
    previous.is_some_and(|previous| !refused_a_model(previous))
}

/// What the LSP does after the incremental step.
enum IncrementalStep {
    /// The incremental compile succeeded: store its result.
    Use(Box<CompileResult>),
    /// It failed for a reason a full compile would not fix: keep the
    /// stored result.
    Fail,
    /// No incremental compile ran, or it refused an unparseable model:
    /// compile in full, refusing only that model (#2618).
    CompileInFull,
}

/// Route the outcome of the incremental step (`None` when it did not run).
fn route_incremental(
    outcome: Option<std::result::Result<CompileResult, rocky_compiler::compile::CompileError>>,
) -> IncrementalStep {
    match outcome {
        Some(Ok(result)) => IncrementalStep::Use(Box::new(result)),
        Some(Err(error)) if is_parse_failure(&error) => IncrementalStep::CompileInFull,
        Some(Err(_)) => IncrementalStep::Fail,
        None => IncrementalStep::CompileInFull,
    }
}

// ── Server entry point ──────────────────────────────────────────────────────

/// Start the LSP server on stdin/stdout.
/// The state store a `rocky lsp` process was told to use, by the global
/// `--state-path` and `--state-namespace` flags. Empty for the standalone
/// `rocky-lsp` binary, which takes no flags.
#[derive(Debug, Clone, Default)]
pub struct StateLocation {
    /// An explicit `--state-path`. Wins over any namespace.
    pub explicit: Option<std::path::PathBuf>,
    /// An explicit `--state-namespace`, validated by the CLI.
    pub namespace: Option<String>,
}

static STATE_LOCATION: std::sync::OnceLock<StateLocation> = std::sync::OnceLock::new();

/// Record the state location for this process before [`run_lsp`]. Only the
/// first call counts.
pub fn set_state_location(location: StateLocation) {
    let _ = STATE_LOCATION.set(location);
}

/// The state file the LSP reads its schema cache from and spools AI usage
/// next to, resolved as the CLI resolves its store: `--state-path`, then
/// `--state-namespace`, then the project's `[state] namespacing`, else the
/// global file (#2587). Before, the LSP always used the global file, so
/// under a namespace its AI calls landed in a spool `rocky cost` did not
/// read. A `rocky.toml` that does not load falls back to the global file,
/// as the CLI does.
fn lsp_state_path(models_dir: &std::path::Path, location: &StateLocation) -> std::path::PathBuf {
    let config = if location.explicit.is_none() && location.namespace.is_none() {
        RockyLsp::project_config_path(models_dir)
            .filter(|p| p.is_file())
            .and_then(|p| rocky_core::config::load_rocky_config(&p).ok())
    } else {
        None
    };
    rocky_core::state::resolve_server_state_path(
        location.explicit.as_deref(),
        location.namespace.as_deref(),
        config.as_ref(),
        models_dir,
    )
    .path
}

pub async fn run_lsp() {
    let stdin = tokio::io::stdin();
    let stdout = tokio::io::stdout();

    let (service, socket) = LspService::new(|client| RockyLsp {
        client,
        compile_result: Arc::new(RwLock::new(None)),
        models_dir: Arc::new(RwLock::new(None)),
        documents: Arc::new(RwLock::new(HashMap::new())),
        recompile_pending: Arc::new(PendingRecompile::default()),
        init_done: Arc::new(AtomicBool::new(false)),
        init_notify: Arc::new(Notify::new()),
        semantic_tokens_cache: Arc::new(RwLock::new(HashMap::new())),
        schema_cache_throttle: SchemaCacheThrottle::new(),
        config_diagnostic_published: Arc::new(AtomicBool::new(false)),
        published_files: Arc::default(),
        salsa_db: Arc::new(Mutex::new(RockyDatabase::default())),
        salsa_sources: Arc::new(RwLock::new(HashMap::new())),
        cast_targets: Arc::default(),
        watch_registration: Arc::default(),
    });

    Server::new(stdin, stdout, socket).serve(service).await;
}

#[cfg(test)]
mod tests {
    /// #2618: an edit that breaks a model's SQL fails the strict incremental
    /// path with a parse failure, which sends the LSP to its full compile.
    /// That compile places `E074` on the model and its reader and compiles
    /// the rest. A result that refused a model is never the base of an
    /// incremental compile, so the fix compiles in full too.
    #[test]
    fn an_unparseable_model_sends_the_lsp_to_a_full_compile() {
        use rocky_compiler::compile::{CompilerConfig, compile_refusing_unparseable_models};
        let tmp = tempfile::tempdir().expect("tempdir");
        let models = tmp.path().join("models");
        std::fs::create_dir_all(&models).expect("models dir");
        std::fs::write(
            models.join("_defaults.toml"),
            "[target]\ncatalog = \"analytics\"\nschema = \"marts\"\n",
        )
        .expect("write _defaults.toml");
        let write = |name: &str, sql: &str| {
            std::fs::write(
                models.join(format!("{name}.toml")),
                format!("name = \"{name}\"\n"),
            )
            .expect("write sidecar");
            std::fs::write(models.join(format!("{name}.sql")), sql).expect("write model");
        };
        write("up", "SELECT 1 AS id");
        write("reader", "SELECT id FROM up");
        // Enough models that `compile_incremental` does not fall back to a
        // full compile on its own.
        for i in 0..12 {
            write(&format!("other_{i:02}"), "SELECT 2 AS id");
        }
        let config = CompilerConfig {
            models_dir: models.clone(),
            ..Default::default()
        };
        let healthy = compile_refusing_unparseable_models(&config).expect("compile");
        assert!(is_incremental_base(Some(&healthy)));
        assert!(!is_incremental_base(None));

        write("up", "SELECT FROM WHERE (");
        let changed = [models.join("up.sql")];
        let outcome = compile_incremental(&changed, &healthy, &config);
        assert!(
            matches!(
                route_incremental(Some(outcome)),
                IncrementalStep::CompileInFull
            ),
            "a parse failure sends the LSP to its full compile"
        );
        assert!(matches!(
            route_incremental(None),
            IncrementalStep::CompileInFull
        ));

        let broken = compile_refusing_unparseable_models(&config).expect("full");
        assert!(
            !is_incremental_base(Some(&broken)),
            "a result with E074 is never an incremental base"
        );
        let mut refused: Vec<&str> = broken
            .diagnostics
            .iter()
            .filter(|d| &*d.code == "E074")
            .map(|d| d.model.as_str())
            .collect();
        refused.sort_unstable();
        assert_eq!(refused, ["reader", "up"]);
        let by_uri = diagnostics_by_uri(&broken);
        for name in ["up", "reader"] {
            let uri = Url::from_file_path(models.join(format!("{name}.sql"))).unwrap();
            assert!(
                by_uri.get(&uri).is_some_and(|d| d
                    .iter()
                    .any(|d| d.code == Some(NumberOrString::String("E074".to_string())))),
                "{name} gets its E074 on its file: {by_uri:?}"
            );
        }

        assert!(broken.project.model("other_00").is_some());

        // Fixed again: the incremental path from the healthy base succeeds.
        write("up", "SELECT 1 AS id");
        let outcome = compile_incremental(&changed, &healthy, &config);
        assert!(matches!(
            route_incremental(Some(outcome)),
            IncrementalStep::Use(_)
        ));
        // Another failure keeps the stored result.
        let other = rocky_compiler::compile::CompileError::SemanticGraph("boom".to_string());
        assert!(matches!(
            route_incremental(Some(Err(other))),
            IncrementalStep::Fail
        ));
    }

    /// #1817 / #1822 round four: a startup compile that fails must reach the
    /// EDITOR, not only the server log. Driven at the protocol level — a real
    /// `LspService`, a real `initialize` + `initialized` exchange — so what is
    /// observed is what an editor receives, on the path an editor drives,
    /// rather than a method call on a bare struct. The fixture is the dangling
    /// `models` link the rest of the branch closes; before this change the
    /// editor received no notification at all for it.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_failed_startup_compile_reaches_the_editor_as_an_error_message() {
        use futures::StreamExt as _;
        use tower::Service as _;
        use tower::ServiceExt as _;
        use tower_lsp::jsonrpc::Request;

        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().join("project");
        std::fs::create_dir_all(&root).unwrap();
        std::os::unix::fs::symlink(tmp.path().join("gone"), root.join("models")).unwrap();

        let (mut service, mut socket) = LspService::new(|client| RockyLsp {
            client,
            compile_result: Arc::new(RwLock::new(None)),
            models_dir: Arc::new(RwLock::new(None)),
            documents: Arc::new(RwLock::new(HashMap::new())),
            recompile_pending: Arc::new(PendingRecompile::default()),
            init_done: Arc::new(AtomicBool::new(false)),
            init_notify: Arc::new(Notify::new()),
            semantic_tokens_cache: Arc::new(RwLock::new(HashMap::new())),
            schema_cache_throttle: SchemaCacheThrottle::new(),
            config_diagnostic_published: Arc::new(AtomicBool::new(false)),
            published_files: Arc::default(),
            salsa_db: Arc::new(Mutex::new(RockyDatabase::default())),
            salsa_sources: Arc::new(RwLock::new(HashMap::new())),
            cast_targets: Arc::default(),
            watch_registration: Arc::default(),
        });

        let root_uri = Url::from_directory_path(&root).unwrap();
        let initialize = Request::build("initialize")
            .id(1)
            .params(serde_json::json!({ "capabilities": {}, "rootUri": root_uri }))
            .finish();
        service
            .ready()
            .await
            .unwrap()
            .call(initialize)
            .await
            .expect("initialize answers");
        // `initialized` awaits the startup compile, so by the time it returns
        // whatever the failure arm sent is already queued on the socket.
        let initialized = Request::build("initialized")
            .params(serde_json::json!({}))
            .finish();
        service
            .ready()
            .await
            .unwrap()
            .call(initialized)
            .await
            .expect("initialized is a notification");

        let shown = tokio::time::timeout(std::time::Duration::from_secs(30), async {
            while let Some(outgoing) = socket.next().await {
                if outgoing.method() == "window/showMessage" {
                    return Some(outgoing);
                }
            }
            None
        })
        .await
        .ok()
        .flatten()
        .expect("the editor must be told the startup compile failed; it was told nothing");
        let params = shown.params().cloned().expect("showMessage carries params");
        assert_eq!(
            params["type"],
            serde_json::json!(1),
            "MessageType::ERROR, not a log-level info: {params}"
        );
        let message = params["message"].as_str().unwrap_or_default();
        assert!(
            message.contains("compiling the project's models failed"),
            "the message says what failed: {message}"
        );
    }

    /// The probe the editor test installs in place of `rocky-cli`'s checks:
    /// it marks the compile results that carry a model named `gate_probe`.
    fn probe_project_gates(
        result: &mut rocky_compiler::compile::CompileResult,
        _config: &rocky_core::config::RockyConfig,
        _config_path: &std::path::Path,
        _sql: crate::project_gates::ModelSqlForm,
    ) {
        if result.project.model("gate_probe").is_some() {
            result
                .diagnostics
                .push(rocky_compiler::diagnostic::Diagnostic::warning(
                    "W-GATE-PROBE",
                    "gate_probe",
                    "project gates ran",
                ));
        }
    }

    /// `rocky lsp` runs the per-model-target checks of `rocky compile` over
    /// its compile result, read from the project's `rocky.toml`. Driven at the
    /// protocol level like the test above, then read from the state the
    /// editor's requests read.
    #[tokio::test]
    async fn the_startup_compile_runs_the_project_gates() {
        use tower::Service as _;
        use tower::ServiceExt as _;
        use tower_lsp::jsonrpc::Request;

        crate::project_gates::install_project_gates(probe_project_gates);

        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().join("project");
        let models = root.join("models");
        std::fs::create_dir_all(&models).unwrap();
        std::fs::write(
            root.join("rocky.toml"),
            "[adapter.wh]\ntype = \"duckdb\"\npath = \":memory:\"\n",
        )
        .unwrap();
        std::fs::write(models.join("gate_probe.sql"), "SELECT 1 AS id").unwrap();
        std::fs::write(
            models.join("gate_probe.toml"),
            "[strategy]\ntype = \"full_refresh\"\n\n\
             [target]\ncatalog = \"c\"\nschema = \"s\"\ntable = \"gate_probe\"\n",
        )
        .unwrap();

        let (mut service, _socket) = LspService::new(|client| RockyLsp {
            client,
            compile_result: Arc::new(RwLock::new(None)),
            models_dir: Arc::new(RwLock::new(None)),
            documents: Arc::new(RwLock::new(HashMap::new())),
            recompile_pending: Arc::new(PendingRecompile::default()),
            init_done: Arc::new(AtomicBool::new(false)),
            init_notify: Arc::new(Notify::new()),
            semantic_tokens_cache: Arc::new(RwLock::new(HashMap::new())),
            schema_cache_throttle: SchemaCacheThrottle::new(),
            config_diagnostic_published: Arc::new(AtomicBool::new(false)),
            published_files: Arc::default(),
            salsa_db: Arc::new(Mutex::new(RockyDatabase::default())),
            salsa_sources: Arc::new(RwLock::new(HashMap::new())),
            cast_targets: Arc::default(),
            watch_registration: Arc::default(),
        });

        let root_uri = Url::from_directory_path(&root).unwrap();
        let initialize = Request::build("initialize")
            .id(1)
            .params(serde_json::json!({ "capabilities": {}, "rootUri": root_uri }))
            .finish();
        service
            .ready()
            .await
            .unwrap()
            .call(initialize)
            .await
            .expect("initialize answers");
        let initialized = Request::build("initialized")
            .params(serde_json::json!({}))
            .finish();
        service
            .ready()
            .await
            .unwrap()
            .call(initialized)
            .await
            .expect("initialized answers");

        let stored = service.inner().compile_result.read().await;
        let result = stored
            .as_ref()
            .expect("the startup compile stored a result");
        assert!(
            result
                .diagnostics
                .iter()
                .any(|d| &*d.code == "W-GATE-PROBE"),
            "the project gates did not run over the LSP compile result: {:?}",
            result.diagnostics
        );
    }

    /// A project whose one pipeline writes to Snowflake, where `FLOAT` is
    /// 64-bit. Model `b` casts to `FLOAT`; its contract declares
    /// `contract_type`. `rocky compile` on this layout reports E011 exactly
    /// when the contract is not `Float64` (`rocky/tests/run_cast_targets.rs`).
    fn snowflake_cast_project(root: &std::path::Path, contract_type: &str) {
        let models = root.join("models");
        std::fs::create_dir_all(&models).unwrap();
        std::fs::write(
            root.join("rocky.toml"),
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
        std::fs::write(
            models.join("b.contract.toml"),
            format!("[[columns]]\nname = \"f\"\ntype = \"{contract_type}\"\n"),
        )
        .unwrap();
        // Ten more models, so an edit of one model runs the incremental
        // compile: `compile_incremental` compiles in full below ten models.
        for i in 0..10 {
            std::fs::write(models.join(format!("filler_{i}.sql")), "SELECT 1 AS x").unwrap();
            std::fs::write(
                models.join(format!("filler_{i}.toml")),
                format!(
                    "name = \"filler_{i}\"\n[strategy]\ntype = \"full_refresh\"\n\
                     [target]\ncatalog = \"c\"\nschema = \"s\"\ntable = \"filler_{i}\"\n"
                ),
            )
            .unwrap();
        }
    }

    /// The codes of the stored compile result, and the type of `b.f`.
    async fn cast_verdict(lsp: &RockyLsp) -> (Vec<String>, Option<RockyType>) {
        let stored = lsp.compile_result.read().await;
        let result = stored.as_ref().expect("a compile result is stored");
        let codes = result
            .diagnostics
            .iter()
            .filter(|d| d.model == "b")
            .map(|d| d.code.to_string())
            .collect();
        let f = result
            .type_check
            .typed_models
            .get("b")
            .and_then(|cols| cols.iter().find(|c| c.name == "f"))
            .map(|c| c.data_type.clone());
        (codes, f)
    }

    /// #2342: the language server types a `CAST` for the warehouse the model
    /// runs on, as `rocky compile` does, on the startup compile and on the
    /// incremental compile an edit runs. It used to compile with no
    /// warehouse, so the cast was `Unknown` and the contract went unchecked
    /// (`I003`) while `rocky compile` reported E011.
    #[tokio::test]
    async fn the_lsp_types_a_cast_for_the_models_warehouse() {
        use futures::StreamExt as _;
        use tower::Service as _;
        use tower::ServiceExt as _;
        use tower_lsp::jsonrpc::Request;

        for (contract_type, expect_e011) in [("Float32", true), ("Float64", false)] {
            let tmp = tempfile::tempdir().unwrap();
            // Canonical, so the edited file's path is the one the compile
            // loaded (macOS temp paths go through a `/private` link).
            let root = tmp.path().canonicalize().unwrap().join("project");
            snowflake_cast_project(&root, contract_type);
            let model = root.join("models/b.sql");

            let (mut service, mut socket) = LspService::new(test_lsp);
            // Drain what the server sends: an undrained socket stalls the
            // publication that stores each compile result.
            tokio::spawn(async move { while socket.next().await.is_some() {} });
            let root_uri = Url::from_directory_path(&root).unwrap();
            for request in [
                Request::build("initialize")
                    .id(1)
                    .params(serde_json::json!({ "capabilities": {}, "rootUri": root_uri }))
                    .finish(),
                Request::build("initialized")
                    .params(serde_json::json!({}))
                    .finish(),
            ] {
                service.ready().await.unwrap().call(request).await.unwrap();
            }

            let (codes, f) = cast_verdict(service.inner()).await;
            assert_eq!(f, Some(RockyType::Float64), "startup, {contract_type}");
            assert_eq!(
                codes.iter().any(|c| c == "E011"),
                expect_e011,
                "startup, contract {contract_type}: {codes:?}"
            );
            assert!(!codes.iter().any(|c| c == "I003"), "startup, {codes:?}");

            // An edit: the debounced incremental compile, which reuses the
            // targets the startup compile resolved.
            let text = "SELECT CAST(2.5 AS FLOAT) AS f, 1 AS marker";
            std::fs::write(&model, text).unwrap();
            let change = Request::build("textDocument/didChange")
                .params(serde_json::json!({
                    "textDocument": { "uri": Url::from_file_path(&model).unwrap(), "version": 2 },
                    "contentChanges": [{ "text": text }],
                }))
                .finish();
            service.ready().await.unwrap().call(change).await.unwrap();
            let edited = || async {
                service
                    .inner()
                    .compile_result
                    .read()
                    .await
                    .as_ref()
                    .and_then(|r| r.type_check.typed_models.get("b").cloned())
                    .is_some_and(|cols| cols.iter().any(|c| c.name == "marker"))
            };
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
            while !edited().await && std::time::Instant::now() < deadline {
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            }
            assert!(edited().await, "the edit was never compiled");
            let (codes, f) = cast_verdict(service.inner()).await;
            assert_eq!(
                f,
                Some(RockyType::Float64),
                "after an edit, {contract_type}"
            );
            assert_eq!(
                codes.iter().any(|c| c == "E011"),
                expect_e011,
                "after an edit, contract {contract_type}: {codes:?}"
            );
        }
    }

    /// The codes the stored compile result holds for `model`, sorted.
    async fn stored_codes(lsp: &RockyLsp, model: &str) -> Vec<String> {
        let stored = lsp.compile_result.read().await;
        let mut codes: Vec<String> = stored
            .as_ref()
            .map(|result| {
                result
                    .diagnostics
                    .iter()
                    .filter(|d| d.model == model)
                    .map(|d| d.code.to_string())
                    .collect()
            })
            .unwrap_or_default();
        codes.sort();
        codes
    }

    /// A `_defaults.toml` edit reaches the server only as a watched-file
    /// event: the VS Code client sends `didChange` for the open `.rocky` and
    /// `.sql` documents alone. The event must run the incremental compile
    /// with the defaults path, so the model it governs is recomputed. Before
    /// this the server dropped the event, and the next edit of any model ran
    /// an incremental compile that kept the governed model's cached W002.
    ///
    /// Twelve models at the root and one under `models/sub/`, so the compile
    /// stays on the incremental path (a full compile would pass this test
    /// without the invalidation).
    #[tokio::test]
    async fn a_watched_defaults_edit_recomputes_the_models_it_governs() {
        use futures::StreamExt as _;
        use tower::Service as _;
        use tower::ServiceExt as _;
        use tower_lsp::jsonrpc::Request;

        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().canonicalize().unwrap().join("project");
        let models = root.join("models");
        let sub = models.join("sub");
        std::fs::create_dir_all(&sub).unwrap();
        for i in 0..12 {
            std::fs::write(models.join(format!("m{i:02}.sql")), "SELECT 1 AS id").unwrap();
            std::fs::write(
                models.join(format!("m{i:02}.toml")),
                format!(
                    "name = \"m{i:02}\"\n[strategy]\ntype = \"full_refresh\"\n\
                     [target]\ncatalog = \"c\"\nschema = \"s\"\n"
                ),
            )
            .unwrap();
        }
        std::fs::write(sub.join("dup.sql"), "SELECT 1 AS id, 2 AS id, 3 AS ts").unwrap();
        std::fs::write(
            sub.join("dup.toml"),
            "name = \"dup\"\n[target]\ncatalog = \"c\"\nschema = \"sub\"\n",
        )
        .unwrap();
        let defaults = sub.join("_defaults.toml");
        std::fs::write(&defaults, "[strategy]\ntype = \"full_refresh\"\n").unwrap();

        let (mut service, mut socket) = LspService::new(test_lsp);
        tokio::spawn(async move { while socket.next().await.is_some() {} });
        let root_uri = Url::from_directory_path(&root).unwrap();
        for request in [
            Request::build("initialize")
                .id(1)
                .params(serde_json::json!({ "capabilities": {}, "rootUri": root_uri }))
                .finish(),
            Request::build("initialized")
                .params(serde_json::json!({}))
                .finish(),
        ] {
            service.ready().await.unwrap().call(request).await.unwrap();
        }
        let codes = stored_codes(service.inner(), "dup").await;
        assert!(codes.contains(&"W002".to_string()), "startup: {codes:?}");
        assert!(!codes.contains(&"E061".to_string()), "startup: {codes:?}");

        std::fs::write(
            &defaults,
            "[strategy]\ntype = \"incremental\"\ntimestamp_column = \"ts\"\n",
        )
        .unwrap();
        // Another file first: every path in the batch must reach the
        // incremental compile, not only the first one.
        let event = Request::build("workspace/didChangeWatchedFiles")
            .params(serde_json::json!({
                "changes": [
                    { "uri": Url::from_file_path(models.join("m00.toml")).unwrap(), "type": 2 },
                    { "uri": Url::from_file_path(&defaults).unwrap(), "type": 2 },
                ],
            }))
            .finish();
        service.ready().await.unwrap().call(event).await.unwrap();

        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
        while !stored_codes(service.inner(), "dup")
            .await
            .contains(&"E061".to_string())
            && std::time::Instant::now() < deadline
        {
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        let codes = stored_codes(service.inner(), "dup").await;
        assert!(
            codes.contains(&"E061".to_string()),
            "the defaults edit was never compiled: {codes:?}"
        );
        assert!(!codes.contains(&"W002".to_string()), "{codes:?}");
    }

    /// Start a server over a project with an empty `models` directory, for a
    /// client that sends `capabilities` in `initialize`. The socket is read
    /// only after `initialized` returns, so a handshake that waits on its
    /// own request to the client hangs here (and the timeout fails it).
    /// Returns every request the server sent within `window` after that.
    async fn requests_after_handshake(
        capabilities: serde_json::Value,
        window: std::time::Duration,
    ) -> Vec<tower_lsp::jsonrpc::Request> {
        use futures::StreamExt as _;
        use tower::Service as _;
        use tower::ServiceExt as _;
        use tower_lsp::jsonrpc::Request;

        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().canonicalize().unwrap();
        std::fs::create_dir_all(root.join("models")).unwrap();
        let (mut service, mut socket) = LspService::new(test_lsp);
        let root_uri = Url::from_directory_path(&root).unwrap();
        let handshake = async {
            for request in [
                Request::build("initialize")
                    .id(1)
                    .params(serde_json::json!({
                        "capabilities": capabilities,
                        "rootUri": root_uri,
                    }))
                    .finish(),
                Request::build("initialized")
                    .params(serde_json::json!({}))
                    .finish(),
            ] {
                service.ready().await.unwrap().call(request).await.unwrap();
            }
        };
        tokio::time::timeout(std::time::Duration::from_secs(20), handshake)
            .await
            .expect("the handshake must not wait on a request to the client");

        let mut requests = Vec::new();
        let deadline = tokio::time::Instant::now() + window;
        while let Ok(Some(request)) = tokio::time::timeout_at(deadline, socket.next()).await {
            requests.push(request);
        }
        requests
    }

    /// A client that supports dynamic registration for watched files gets
    /// one `client/registerCapability` for the three globs the server's
    /// `didChangeWatchedFiles` handler compiles on. Without it, an editor
    /// with no client-side watcher config of its own sends no watched-file
    /// events, and a `_defaults.toml` edit never reaches the server.
    #[tokio::test]
    async fn a_client_with_dynamic_registration_is_asked_to_watch_the_project_files() {
        let requests = requests_after_handshake(
            serde_json::json!({
                "workspace": { "didChangeWatchedFiles": { "dynamicRegistration": true } },
            }),
            std::time::Duration::from_secs(5),
        )
        .await;
        let registrations: Vec<_> = requests
            .iter()
            .filter(|request| request.method() == "client/registerCapability")
            .collect();
        assert_eq!(registrations.len(), 1, "{requests:?}");
        let params: RegistrationParams =
            serde_json::from_value(registrations[0].params().cloned().unwrap()).unwrap();
        assert_eq!(params.registrations.len(), 1, "{params:?}");
        let registration = &params.registrations[0];
        assert_eq!(registration.method, "workspace/didChangeWatchedFiles");
        let options: DidChangeWatchedFilesRegistrationOptions =
            serde_json::from_value(registration.register_options.clone().unwrap()).unwrap();
        let globs: Vec<_> = options
            .watchers
            .iter()
            .map(|watcher| match &watcher.glob_pattern {
                GlobPattern::String(glob) => glob.as_str(),
                GlobPattern::Relative(relative) => panic!("unexpected {relative:?}"),
            })
            .collect();
        assert_eq!(globs, ["**/*.rocky", "**/*.toml", "**/models/**/*.sql"]);
        // Created, changed and deleted: a created or deleted file can change
        // which models a pipeline loads.
        assert!(
            options
                .watchers
                .iter()
                .all(|watcher| watcher.kind.is_none())
        );
    }

    /// A client that does not advertise dynamic registration for watched
    /// files gets no registration request: the protocol forbids it.
    #[tokio::test]
    async fn a_client_without_dynamic_registration_is_not_asked_to_watch_files() {
        for capabilities in [
            serde_json::json!({}),
            serde_json::json!({
                "workspace": { "didChangeWatchedFiles": { "dynamicRegistration": false } },
            }),
        ] {
            let requests =
                requests_after_handshake(capabilities, std::time::Duration::from_millis(500)).await;
            assert!(
                requests
                    .iter()
                    .all(|request| request.method() != "client/registerCapability"),
                "{requests:?}"
            );
        }
    }

    /// The capability read the registration depends on: only an explicit
    /// `dynamicRegistration: true` counts.
    #[test]
    fn only_explicit_dynamic_registration_enables_the_watch_request() {
        let parse = |value: serde_json::Value| -> ClientCapabilities {
            serde_json::from_value(value).unwrap()
        };
        assert!(!client_registers_watched_files(&parse(serde_json::json!(
            {}
        ))));
        assert!(!client_registers_watched_files(&parse(
            serde_json::json!({ "workspace": {} })
        )));
        assert!(!client_registers_watched_files(&parse(serde_json::json!({
            "workspace": { "didChangeWatchedFiles": {} },
        }))));
        assert!(!client_registers_watched_files(&parse(serde_json::json!({
            "workspace": { "didChangeWatchedFiles": { "dynamicRegistration": false } },
        }))));
        assert!(client_registers_watched_files(&parse(serde_json::json!({
            "workspace": { "didChangeWatchedFiles": { "dynamicRegistration": true } },
        }))));
    }

    /// A config group edit (`models/sub/groups/g.toml`) reaches the server
    /// only as a watched-file event, like a `_defaults.toml` edit. The
    /// incremental compile must recompute the group's member, so its W002
    /// under the group's `full_refresh` gives way to E061 under
    /// `incremental`. Twelve models at the root keep the compile on the
    /// incremental path.
    #[tokio::test]
    async fn a_watched_group_edit_recomputes_the_models_it_governs() {
        use futures::StreamExt as _;
        use tower::Service as _;
        use tower::ServiceExt as _;
        use tower_lsp::jsonrpc::Request;

        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().canonicalize().unwrap().join("project");
        let models = root.join("models");
        let groups = models.join("sub/groups");
        std::fs::create_dir_all(&groups).unwrap();
        for i in 0..12 {
            std::fs::write(models.join(format!("m{i:02}.sql")), "SELECT 1 AS id").unwrap();
            std::fs::write(
                models.join(format!("m{i:02}.toml")),
                format!(
                    "name = \"m{i:02}\"\n[strategy]\ntype = \"full_refresh\"\n\
                     [target]\ncatalog = \"c\"\nschema = \"s\"\n"
                ),
            )
            .unwrap();
        }
        let sub = models.join("sub");
        std::fs::write(sub.join("dup.sql"), "SELECT 1 AS id, 2 AS id, 3 AS ts").unwrap();
        std::fs::write(
            sub.join("dup.toml"),
            "name = \"dup\"\ngroup = \"g\"\n[target]\ncatalog = \"c\"\nschema = \"sub\"\n",
        )
        .unwrap();
        let group = groups.join("g.toml");
        std::fs::write(&group, "[strategy]\ntype = \"full_refresh\"\n").unwrap();

        let (mut service, mut socket) = LspService::new(test_lsp);
        tokio::spawn(async move { while socket.next().await.is_some() {} });
        let root_uri = Url::from_directory_path(&root).unwrap();
        for request in [
            Request::build("initialize")
                .id(1)
                .params(serde_json::json!({ "capabilities": {}, "rootUri": root_uri }))
                .finish(),
            Request::build("initialized")
                .params(serde_json::json!({}))
                .finish(),
        ] {
            service.ready().await.unwrap().call(request).await.unwrap();
        }
        let codes = stored_codes(service.inner(), "dup").await;
        assert!(codes.contains(&"W002".to_string()), "startup: {codes:?}");
        assert!(!codes.contains(&"E061".to_string()), "startup: {codes:?}");

        std::fs::write(
            &group,
            "[strategy]\ntype = \"incremental\"\ntimestamp_column = \"ts\"\n",
        )
        .unwrap();
        let event = Request::build("workspace/didChangeWatchedFiles")
            .params(serde_json::json!({
                "changes": [
                    { "uri": Url::from_file_path(&group).unwrap(), "type": 2 },
                ],
            }))
            .finish();
        service.ready().await.unwrap().call(event).await.unwrap();

        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
        while !stored_codes(service.inner(), "dup")
            .await
            .contains(&"E061".to_string())
            && std::time::Instant::now() < deadline
        {
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        let codes = stored_codes(service.inner(), "dup").await;
        assert!(
            codes.contains(&"E061".to_string()),
            "the group edit was never compiled: {codes:?}"
        );
        assert!(!codes.contains(&"W002".to_string()), "{codes:?}");
    }

    /// Two debounce windows straddle one slow compile. Window A takes the
    /// `_defaults.toml` edit and is held before it publishes. Window B takes
    /// an edit of another model, starts from the same previous result, marks
    /// only that model, and is stored first, so A's result is outranked. A's
    /// files must be marked again against B's result; before, they were
    /// dropped and the governed model kept its W002 for the session.
    #[tokio::test]
    async fn an_outranked_recompile_marks_its_files_again() {
        use futures::StreamExt as _;
        use tower::Service as _;
        use tower::ServiceExt as _;
        use tower_lsp::jsonrpc::Request;

        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().canonicalize().unwrap().join("project");
        let models = root.join("models");
        let sub = models.join("sub");
        std::fs::create_dir_all(&sub).unwrap();
        for i in 0..12 {
            std::fs::write(models.join(format!("m{i:02}.sql")), "SELECT 1 AS id").unwrap();
            std::fs::write(
                models.join(format!("m{i:02}.toml")),
                format!(
                    "name = \"m{i:02}\"\n[strategy]\ntype = \"full_refresh\"\n\
                     [target]\ncatalog = \"c\"\nschema = \"s\"\n"
                ),
            )
            .unwrap();
        }
        std::fs::write(sub.join("dup.sql"), "SELECT 1 AS id, 2 AS id, 3 AS ts").unwrap();
        std::fs::write(
            sub.join("dup.toml"),
            "name = \"dup\"\n[target]\ncatalog = \"c\"\nschema = \"sub\"\n",
        )
        .unwrap();
        let defaults = sub.join("_defaults.toml");
        std::fs::write(&defaults, "[strategy]\ntype = \"full_refresh\"\n").unwrap();

        let (mut service, mut socket) = LspService::new(test_lsp);
        tokio::spawn(async move { while socket.next().await.is_some() {} });
        let root_uri = Url::from_directory_path(&root).unwrap();
        for request in [
            Request::build("initialize")
                .id(1)
                .params(serde_json::json!({ "capabilities": {}, "rootUri": root_uri }))
                .finish(),
            Request::build("initialized")
                .params(serde_json::json!({}))
                .finish(),
        ] {
            service.ready().await.unwrap().call(request).await.unwrap();
        }
        assert!(
            stored_codes(service.inner(), "dup")
                .await
                .contains(&"W002".to_string())
        );

        let gate = publish_gate::install(models.clone());
        let watched = |path: &std::path::Path| {
            Request::build("workspace/didChangeWatchedFiles")
                .params(serde_json::json!({
                    "changes": [{ "uri": Url::from_file_path(path).unwrap(), "type": 2 }],
                }))
                .finish()
        };
        let wait_for = |what: &'static str, done: bool| {
            assert!(done, "timed out waiting for {what}");
        };

        // Window A: the defaults edit, held before it publishes.
        std::fs::write(
            &defaults,
            "[strategy]\ntype = \"incremental\"\ntimestamp_column = \"ts\"\n",
        )
        .unwrap();
        service
            .ready()
            .await
            .unwrap()
            .call(watched(&defaults))
            .await
            .unwrap();
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
        while !gate.arrived.load(Ordering::SeqCst) && std::time::Instant::now() < deadline {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        wait_for(
            "window A to reach the gate",
            gate.arrived.load(Ordering::SeqCst),
        );

        // Window B: another model's edit, from the same previous result.
        let other = models.join("m01.sql");
        std::fs::write(&other, "SELECT 1 AS id, 2 AS marker").unwrap();
        service
            .ready()
            .await
            .unwrap()
            .call(watched(&other))
            .await
            .unwrap();
        let b_stored = || async {
            service
                .inner()
                .compile_result
                .read()
                .await
                .as_ref()
                .and_then(|r| r.type_check.typed_models.get("m01").cloned())
                .is_some_and(|cols| cols.iter().any(|c| c.name == "marker"))
        };
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
        while !b_stored().await && std::time::Instant::now() < deadline {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        wait_for("window B to be stored", b_stored().await);
        assert!(
            stored_codes(service.inner(), "dup")
                .await
                .contains(&"W002".to_string()),
            "window B marked only its own model"
        );

        // Release A: its publish is outranked, and its files are marked again.
        gate.release.notify_one();
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
        while !stored_codes(service.inner(), "dup")
            .await
            .contains(&"E061".to_string())
            && std::time::Instant::now() < deadline
        {
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        publish_gate::remove(&models);

        // The final stored result equals a from-scratch compile.
        let scratch = rocky_compiler::compile::compile(&CompilerConfig {
            models_dir: models.clone(),
            ..Default::default()
        })
        .unwrap();
        let stored = service.inner().compile_result.read().await;
        let stored = stored.as_ref().expect("a compile result is stored");
        let set = |result: &CompileResult| {
            let mut v: Vec<(String, String, String)> = result
                .diagnostics
                .iter()
                .map(|d| (d.model.clone(), d.code.to_string(), d.message.to_string()))
                .collect();
            v.sort();
            v
        };
        assert_eq!(set(stored), set(&scratch), "diagnostics");
        for (name, cols) in &scratch.type_check.typed_models {
            assert_eq!(
                stored.type_check.typed_models.get(name),
                Some(cols),
                "typed columns of {name}"
            );
        }
    }

    /// The full compile `did_save` runs reads the saved file from disk, but
    /// records no path. A debounced incremental pass that starts after it,
    /// for another file's watched-file event, starts from the result stored
    /// before the save and marks only its own file. When that pass is
    /// stored first, the save's result is outranked. Before, nothing marked
    /// the saved file again, so with a client that sends no watched-file
    /// event for a save, its new columns were lost for the session.
    #[tokio::test]
    async fn an_outranked_save_compile_compiles_again() {
        use futures::StreamExt as _;
        use tower::Service as _;
        use tower::ServiceExt as _;
        use tower_lsp::jsonrpc::Request;

        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().canonicalize().unwrap().join("project");
        let models = root.join("models");
        std::fs::create_dir_all(&models).unwrap();
        for i in 0..12 {
            std::fs::write(models.join(format!("m{i:02}.sql")), "SELECT 1 AS id").unwrap();
            std::fs::write(
                models.join(format!("m{i:02}.toml")),
                format!(
                    "name = \"m{i:02}\"\n[strategy]\ntype = \"full_refresh\"\n\
                     [target]\ncatalog = \"c\"\nschema = \"s\"\n"
                ),
            )
            .unwrap();
        }

        let (mut service, mut socket) = LspService::new(test_lsp);
        tokio::spawn(async move { while socket.next().await.is_some() {} });
        let root_uri = Url::from_directory_path(&root).unwrap();
        for request in [
            Request::build("initialize")
                .id(1)
                .params(serde_json::json!({ "capabilities": {}, "rootUri": root_uri }))
                .finish(),
            Request::build("initialized")
                .params(serde_json::json!({}))
                .finish(),
        ] {
            service.ready().await.unwrap().call(request).await.unwrap();
        }
        let lsp = service.inner();
        let has_column = |model: &'static str, column: &'static str| async move {
            lsp.compile_result
                .read()
                .await
                .as_ref()
                .and_then(|r| r.type_check.typed_models.get(model).cloned())
                .is_some_and(|cols| cols.iter().any(|c| c.name == column))
        };
        let wait_until = |model: &'static str, column: &'static str| async move {
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
            while !has_column(model, column).await && std::time::Instant::now() < deadline {
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
            has_column(model, column).await
        };

        let gate = publish_gate::install(models.clone());
        let saved = models.join("m02.sql");
        std::fs::write(&saved, "SELECT 1 AS id, 2 AS saved").unwrap();
        let save = lsp.did_save(DidSaveTextDocumentParams {
            text_document: TextDocumentIdentifier {
                uri: Url::from_file_path(&saved).unwrap(),
            },
            text: None,
        });
        let other = models.join("m01.sql");
        let drive = async {
            // Window A: the save's full compile, held before it publishes.
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
            while !gate.arrived.load(Ordering::SeqCst) && std::time::Instant::now() < deadline {
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
            assert!(
                gate.arrived.load(Ordering::SeqCst),
                "the save's compile never reached the gate"
            );

            // Window B: another model's watched-file edit, from the result
            // stored before the save.
            std::fs::write(&other, "SELECT 1 AS id, 2 AS marker").unwrap();
            lsp.did_change_watched_files(DidChangeWatchedFilesParams {
                changes: vec![FileEvent {
                    uri: Url::from_file_path(&other).unwrap(),
                    typ: FileChangeType::CHANGED,
                }],
            })
            .await;
            assert!(
                wait_until("m01", "marker").await,
                "window B was never stored"
            );
            assert!(
                !has_column("m02", "saved").await,
                "window B marked only its own model"
            );
            gate.release.notify_one();
        };
        tokio::join!(save, drive);

        // The save's result was outranked. Its file must be compiled again.
        let compiled_again = wait_until("m02", "saved").await;
        publish_gate::remove(&models);
        assert!(compiled_again, "the saved file was never compiled again");

        // The final stored result equals a from-scratch compile.
        let scratch = rocky_compiler::compile::compile(&CompilerConfig {
            models_dir: models.clone(),
            ..Default::default()
        })
        .unwrap();
        let stored = lsp.compile_result.read().await;
        let stored = stored.as_ref().expect("a compile result is stored");
        for (name, cols) in &scratch.type_check.typed_models {
            assert_eq!(
                stored.type_check.typed_models.get(name),
                Some(cols),
                "typed columns of {name}"
            );
        }
    }

    /// The full compile `did_save` runs reads the saved file from disk. When
    /// it fails (another model's sidecar does not parse), its result is not
    /// stored. The fix of that sidecar then arrives as a watched-file event,
    /// and its debounced pass started from the result stored before the save
    /// and marked only the sidecar. Before, nothing marked the saved file
    /// again, so its new columns were lost for the session.
    #[tokio::test]
    async fn a_failed_save_compile_leaves_the_next_compile_full() {
        a_failed_compile_keeps_its_files(FailedCompile::Save).await;
    }

    /// The same for a debounced pass that fails: the file it took must be
    /// marked again by the pass after the fix.
    #[tokio::test]
    async fn a_failed_debounced_compile_keeps_its_files() {
        a_failed_compile_keeps_its_files(FailedCompile::Watched).await;
    }

    #[derive(Clone, Copy)]
    enum FailedCompile {
        /// The saved file reaches the server through `did_save` only.
        Save,
        /// The changed file reaches the server as a watched-file event only.
        Watched,
    }

    async fn a_failed_compile_keeps_its_files(how: FailedCompile) {
        let (_tmp, models, service) = started_twelve_model_project().await;
        let lsp = service.inner();
        let config = CompilerConfig {
            models_dir: models.clone(),
            ..Default::default()
        };

        // Another model's sidecar no longer parses: the compile fails, it
        // does not report a diagnostic.
        let broken = models.join("m05.toml");
        std::fs::write(&broken, "name = [").unwrap();
        assert!(rocky_compiler::compile::compile(&config).is_err());

        let saved = models.join("m02.sql");
        std::fs::write(&saved, "SELECT 1 AS id, 2 AS saved").unwrap();
        match how {
            FailedCompile::Save => lsp.did_save(save_of(&saved)).await,
            FailedCompile::Watched => lsp.did_change_watched_files(changed(&[&saved])).await,
        }
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
        while lsp.published_files.state.lock().await.failed == 0
            && std::time::Instant::now() < deadline
        {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        assert!(
            lsp.published_files.state.lock().await.failed > 0,
            "the compile did not fail"
        );
        assert!(!has_column(lsp, "m02", "saved").await);
        {
            // Nothing is scheduled: a compile that fails runs no other one
            // by itself. The failed compile's files wait for the next one.
            let state = lsp.recompile_pending.state.lock().unwrap();
            assert!(!state.scheduled, "a failed compile scheduled a recompile");
            match how {
                FailedCompile::Save => assert!(state.unknown, "the next compile is not full"),
                FailedCompile::Watched => {
                    assert!(
                        state.files.contains(&saved),
                        "the failed pass's file was lost"
                    );
                }
            }
        }

        // The sidecar is fixed outside the editor.
        std::fs::write(&broken, twelve_model_sidecar(5)).unwrap();
        lsp.did_change_watched_files(changed(&[&broken])).await;
        assert!(
            wait_for_column(lsp, "m02", "saved").await,
            "the file the failed compile read was never compiled again"
        );
        assert_equals_a_compile_from_scratch(lsp, &models).await;
    }

    /// An edit's debounced pass starts, then a save's full compile fails
    /// while the pass is still running. The pass's older result is stored
    /// after the failure, as the last good one. It does not have the saved
    /// file, and when the failure was brief (a file read while an editor
    /// wrote it) no later change comes to take the full-compile mark the
    /// failure kept. Storing that older result must schedule the compile for
    /// the mark.
    #[tokio::test]
    async fn an_older_result_stored_after_a_failed_save_compiles_its_files() {
        let (_tmp, models, service) = started_twelve_model_project().await;
        let lsp = service.inner();

        // The edit's pass compiles, and is held before it publishes.
        let gate = publish_gate::install(models.clone());
        let edited = models.join("m01.sql");
        std::fs::write(&edited, "SELECT 1 AS id, 2 AS marker").unwrap();
        lsp.did_change_watched_files(changed(&[&edited])).await;
        assert!(wait_for_gate(&gate).await, "the edit's pass never compiled");

        // The save's full compile fails while that pass is held.
        let broken = models.join("m05.toml");
        std::fs::write(&broken, "name = [").unwrap();
        let saved = models.join("m02.sql");
        std::fs::write(&saved, "SELECT 1 AS id, 2 AS saved").unwrap();
        lsp.did_save(save_of(&saved)).await;
        assert!(lsp.published_files.state.lock().await.failed > 0);
        assert!(!lsp.recompile_pending.state.lock().unwrap().scheduled);

        // The failure goes away with no event for it.
        std::fs::write(&broken, twelve_model_sidecar(5)).unwrap();
        gate.release.notify_one();
        assert!(
            wait_for_column(lsp, "m01", "marker").await,
            "the edit's pass was not stored"
        );
        let compiled_again = wait_for_column(lsp, "m02", "saved").await;
        publish_gate::remove(&models);
        assert!(compiled_again, "the saved file was never compiled again");
        assert_equals_a_compile_from_scratch(lsp, &models).await;
    }

    /// The same, the other way round: a save's full compile succeeds and is
    /// held, an edit's pass fails and keeps its file, and the save's older
    /// result is then stored. It was compiled before the edit, so the kept
    /// file must be compiled again.
    #[tokio::test]
    async fn an_older_save_result_stored_after_a_failed_edit_compiles_its_files() {
        let (_tmp, models, service) = started_twelve_model_project().await;
        let lsp = service.inner();

        let gate = publish_gate::install(models.clone());
        let saved = models.join("m01.sql");
        std::fs::write(&saved, "SELECT 1 AS id, 2 AS marker").unwrap();
        let save = lsp.did_save(save_of(&saved));
        let drive = async {
            // The save's compile, held before it publishes.
            assert!(wait_for_gate(&gate).await, "the save never compiled");

            // An edit's pass fails while the save is held.
            let broken = models.join("m05.toml");
            std::fs::write(&broken, "name = [").unwrap();
            let edited = models.join("m02.sql");
            std::fs::write(&edited, "SELECT 1 AS id, 2 AS saved").unwrap();
            lsp.did_change_watched_files(changed(&[&edited])).await;
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
            while lsp.published_files.state.lock().await.failed == 0
                && std::time::Instant::now() < deadline
            {
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
            assert!(
                lsp.published_files.state.lock().await.failed > 0,
                "the edit's pass did not fail"
            );

            // The failure goes away with no event for it.
            std::fs::write(&broken, twelve_model_sidecar(5)).unwrap();
            gate.release.notify_one();
        };
        tokio::join!(save, drive);

        assert!(
            has_column(lsp, "m01", "marker").await,
            "the save was not stored"
        );
        let compiled_again = wait_for_column(lsp, "m02", "saved").await;
        publish_gate::remove(&models);
        assert!(compiled_again, "the edited file was never compiled again");
        assert_equals_a_compile_from_scratch(lsp, &models).await;
    }

    /// An edit's pass begins, then a save's full compile begins. The pass is
    /// stored first, and only then does the save record that it failed. The
    /// stored pass is older than the save, but it was stored while the save
    /// ran, so the save's failure must still schedule a compile for its mark.
    #[tokio::test]
    async fn a_save_that_fails_after_an_older_result_is_stored_compiles_again() {
        let (_tmp, models, service) = started_twelve_model_project().await;
        let lsp = service.inner();

        let gate = publish_gate::install(models.clone());
        let failure_gate = publish_gate::install_failure(models.clone());
        // The edit's pass compiles, and is held before it publishes.
        let edited = models.join("m01.sql");
        std::fs::write(&edited, "SELECT 1 AS id, 2 AS marker").unwrap();
        lsp.did_change_watched_files(changed(&[&edited])).await;
        assert!(wait_for_gate(&gate).await, "the edit's pass never compiled");

        let broken = models.join("m05.toml");
        std::fs::write(&broken, "name = [").unwrap();
        let saved = models.join("m02.sql");
        std::fs::write(&saved, "SELECT 1 AS id, 2 AS saved").unwrap();
        let save = lsp.did_save(save_of(&saved));
        let drive = async {
            // The save failed, and is held before it keeps its mark.
            assert!(wait_for_gate(&failure_gate).await, "the save never failed");
            // The older edit's pass is stored first.
            gate.release.notify_one();
            assert!(
                wait_for_column(lsp, "m01", "marker").await,
                "the edit's pass was not stored"
            );
            // The failure goes away with no event for it.
            std::fs::write(&broken, twelve_model_sidecar(5)).unwrap();
            failure_gate.release.notify_one();
        };
        tokio::join!(save, drive);

        let compiled_again = wait_for_column(lsp, "m02", "saved").await;
        publish_gate::remove(&models);
        assert!(compiled_again, "the saved file was never compiled again");
        assert_equals_a_compile_from_scratch(lsp, &models).await;
    }

    /// A save's full compile fails. While it is held before it keeps its
    /// mark, the fix of the broken file starts a newer pass, which takes only
    /// the fix. That pass is stored after the failure is recorded, so it
    /// never sees the mark. The failure must schedule a compile for the mark
    /// because a newer compile began while it ran.
    #[tokio::test]
    async fn a_save_that_fails_while_a_newer_pass_runs_compiles_again() {
        let (_tmp, models, service) = started_twelve_model_project().await;
        let lsp = service.inner();

        let gate = publish_gate::install(models.clone());
        let failure_gate = publish_gate::install_failure(models.clone());
        let broken = models.join("m05.toml");
        std::fs::write(&broken, "name = [").unwrap();
        let saved = models.join("m02.sql");
        std::fs::write(&saved, "SELECT 1 AS id, 2 AS saved").unwrap();
        let save = lsp.did_save(save_of(&saved));
        let drive = async {
            // The save failed, and is held before it keeps its mark.
            assert!(wait_for_gate(&failure_gate).await, "the save never failed");
            // The fix's pass begins, takes only the fix, and is held before
            // it publishes.
            std::fs::write(&broken, twelve_model_sidecar(5)).unwrap();
            let fixed = models.join("m05.sql");
            std::fs::write(&fixed, "SELECT 1 AS id, 2 AS marker").unwrap();
            lsp.did_change_watched_files(changed(&[&fixed, &broken]))
                .await;
            assert!(wait_for_gate(&gate).await, "the fix's pass never compiled");
            // The save keeps its mark and records the failure.
            failure_gate.release.notify_one();
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
            while lsp.published_files.state.lock().await.failed == 0
                && std::time::Instant::now() < deadline
            {
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
            assert!(lsp.published_files.state.lock().await.failed > 0);
            // Then the fix's pass is stored.
            gate.release.notify_one();
        };
        tokio::join!(save, drive);

        assert!(
            wait_for_column(lsp, "m05", "marker").await,
            "the fix was never stored"
        );
        let compiled_again = wait_for_column(lsp, "m02", "saved").await;
        publish_gate::remove(&models);
        assert!(compiled_again, "the saved file was never compiled again");
        assert_equals_a_compile_from_scratch(lsp, &models).await;
    }

    /// Two compiles of a broken project overlap and both fail: an edit's
    /// pass is held, and a save's compile begins and fails after it. Neither
    /// may schedule another compile, or each would see the other's newer
    /// compile begin and they would reschedule each other while the project
    /// stays broken. A failure kept beside another failure loses nothing.
    #[tokio::test]
    async fn two_overlapping_failed_compiles_start_no_other_compile() {
        let (_tmp, models, service) = started_twelve_model_project().await;
        let lsp = service.inner();

        let failure_gate = publish_gate::install_failure(models.clone());
        let broken = models.join("m05.toml");
        std::fs::write(&broken, "name = [").unwrap();
        let edited = models.join("m02.sql");
        std::fs::write(&edited, "SELECT 1 AS id, 2 AS saved").unwrap();
        // The edit's pass fails, and is held before it keeps its files.
        lsp.did_change_watched_files(changed(&[&edited])).await;
        assert!(
            wait_for_gate(&failure_gate).await,
            "the edit's pass never failed"
        );
        // A newer save compile fails meanwhile.
        lsp.did_save(save_of(&edited)).await;
        failure_gate.release.notify_one();
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
        while !lsp
            .recompile_pending
            .state
            .lock()
            .unwrap()
            .files
            .contains(&edited)
            && std::time::Instant::now() < deadline
        {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        publish_gate::remove(&models);

        // Both kept their files, and no compile begins: not after the
        // debounce, nor after several.
        let started = lsp.published_files.started.load(Ordering::SeqCst);
        tokio::time::sleep(std::time::Duration::from_millis(1200)).await;
        assert_eq!(
            lsp.published_files.started.load(Ordering::SeqCst),
            started,
            "a failed compile started another compile"
        );
        let state = lsp.recompile_pending.state.lock().unwrap();
        assert!(!state.scheduled);
        assert!(state.unknown && state.files.contains(&edited));
    }

    /// A compile fails, and before it records the failure, a newer pass for
    /// the fix of the broken file is stored. That pass started from the
    /// result stored before the failed compile and marked only the fix. The
    /// failed compile's files must be compiled again at once: no later
    /// change may come to take them.
    #[tokio::test]
    async fn a_save_compile_that_fails_after_a_newer_result_compiles_again() {
        a_compile_that_fails_after_a_newer_result_compiles_again(FailedCompile::Save).await;
    }

    #[tokio::test]
    async fn a_debounced_compile_that_fails_after_a_newer_result_compiles_again() {
        a_compile_that_fails_after_a_newer_result_compiles_again(FailedCompile::Watched).await;
    }

    async fn a_compile_that_fails_after_a_newer_result_compiles_again(how: FailedCompile) {
        let (_tmp, models, service) = started_twelve_model_project().await;
        let lsp = service.inner();

        let gate = publish_gate::install(models.clone());
        let broken = models.join("m05.toml");
        std::fs::write(&broken, "name = [").unwrap();
        let saved = models.join("m02.sql");
        std::fs::write(&saved, "SELECT 1 AS id, 2 AS saved").unwrap();
        let failing = async {
            match how {
                FailedCompile::Save => lsp.did_save(save_of(&saved)).await,
                FailedCompile::Watched => {
                    lsp.did_change_watched_files(changed(&[&saved])).await;
                }
            }
        };
        let drive = async {
            // The failed compile, held before it records its failure.
            assert!(wait_for_gate(&gate).await, "the compile never failed");

            // The broken sidecar is fixed outside the editor, and that pass
            // is stored first.
            std::fs::write(&broken, twelve_model_sidecar(5)).unwrap();
            let fixed = models.join("m05.sql");
            std::fs::write(&fixed, "SELECT 1 AS id, 2 AS marker").unwrap();
            lsp.did_change_watched_files(changed(&[&fixed, &broken]))
                .await;
            assert!(
                wait_for_column(lsp, "m05", "marker").await,
                "the fix was never stored"
            );
            assert!(
                !has_column(lsp, "m02", "saved").await,
                "the fix's pass marked only its own model"
            );
            gate.release.notify_one();
        };
        tokio::join!(failing, drive);

        let compiled_again = wait_for_column(lsp, "m02", "saved").await;
        publish_gate::remove(&models);
        assert!(
            compiled_again,
            "the file the failed compile read was never compiled again"
        );
        assert_equals_a_compile_from_scratch(lsp, &models).await;
    }

    /// The sidecar of model `m{i:02}` in [`started_twelve_model_project`].
    fn twelve_model_sidecar(i: usize) -> String {
        format!(
            "name = \"m{i:02}\"\n[strategy]\ntype = \"full_refresh\"\n\
             [target]\ncatalog = \"c\"\nschema = \"s\"\n"
        )
    }

    /// A started server over a project of twelve `.sql` models, `m00` to
    /// `m11`, each `SELECT 1 AS id`. Twelve, so a change to one model
    /// compiles incrementally. Returns the temp dir to keep, and the models
    /// directory.
    async fn started_twelve_model_project()
    -> (tempfile::TempDir, std::path::PathBuf, LspService<RockyLsp>) {
        use futures::StreamExt as _;
        use tower::Service as _;
        use tower::ServiceExt as _;
        use tower_lsp::jsonrpc::Request;

        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().canonicalize().unwrap().join("project");
        let models = root.join("models");
        std::fs::create_dir_all(&models).unwrap();
        for i in 0..12 {
            std::fs::write(models.join(format!("m{i:02}.sql")), "SELECT 1 AS id").unwrap();
            std::fs::write(
                models.join(format!("m{i:02}.toml")),
                twelve_model_sidecar(i),
            )
            .unwrap();
        }

        let (mut service, mut socket) = LspService::new(test_lsp);
        tokio::spawn(async move { while socket.next().await.is_some() {} });
        let root_uri = Url::from_directory_path(&root).unwrap();
        for request in [
            Request::build("initialize")
                .id(1)
                .params(serde_json::json!({ "capabilities": {}, "rootUri": root_uri }))
                .finish(),
            Request::build("initialized")
                .params(serde_json::json!({}))
                .finish(),
        ] {
            service.ready().await.unwrap().call(request).await.unwrap();
        }
        assert!(service.inner().compile_result.read().await.is_some());
        (tmp, models, service)
    }

    async fn has_column(lsp: &RockyLsp, model: &str, column: &str) -> bool {
        lsp.compile_result
            .read()
            .await
            .as_ref()
            .and_then(|r| r.type_check.typed_models.get(model).cloned())
            .is_some_and(|cols| cols.iter().any(|c| c.name == column))
    }

    async fn wait_for_column(lsp: &RockyLsp, model: &str, column: &str) -> bool {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while !has_column(lsp, model, column).await && std::time::Instant::now() < deadline {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        has_column(lsp, model, column).await
    }

    async fn wait_for_gate(gate: &publish_gate::Gate) -> bool {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
        while !gate.arrived.load(Ordering::SeqCst) && std::time::Instant::now() < deadline {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        gate.arrived.load(Ordering::SeqCst)
    }

    fn changed(paths: &[&std::path::Path]) -> DidChangeWatchedFilesParams {
        DidChangeWatchedFilesParams {
            changes: paths
                .iter()
                .map(|path| FileEvent {
                    uri: Url::from_file_path(path).unwrap(),
                    typ: FileChangeType::CHANGED,
                })
                .collect(),
        }
    }

    fn save_of(path: &std::path::Path) -> DidSaveTextDocumentParams {
        DidSaveTextDocumentParams {
            text_document: TextDocumentIdentifier {
                uri: Url::from_file_path(path).unwrap(),
            },
            text: None,
        }
    }

    /// The stored result's typed columns equal a compile from scratch.
    async fn assert_equals_a_compile_from_scratch(lsp: &RockyLsp, models: &std::path::Path) {
        let scratch = rocky_compiler::compile::compile(&CompilerConfig {
            models_dir: models.to_path_buf(),
            ..Default::default()
        })
        .unwrap();
        let stored = lsp.compile_result.read().await;
        let stored = stored.as_ref().expect("a compile result is stored");
        for (name, cols) in &scratch.type_check.typed_models {
            assert_eq!(
                stored.type_check.typed_models.get(name),
                Some(cols),
                "typed columns of {name}"
            );
        }
    }

    /// A model file created outside the editor arrives only as a watched-file
    /// event. It can change which models a pipeline loads, so it compiles in
    /// full and resolves the targets again. An incremental compile would keep
    /// targets resolved before the file existed, and type the new model's
    /// `CAST` for the fallback target instead of its pipeline's warehouse.
    #[tokio::test]
    async fn a_created_model_file_compiles_in_full() {
        use futures::StreamExt as _;
        use tower::Service as _;
        use tower::ServiceExt as _;
        use tower_lsp::jsonrpc::Request;

        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().canonicalize().unwrap().join("project");
        let snow = root.join("models/snow");
        let duck = root.join("models/duck");
        std::fs::create_dir_all(&snow).unwrap();
        std::fs::create_dir_all(&duck).unwrap();
        // Two warehouses where `FLOAT` differs: 64-bit on Snowflake, 32-bit
        // on DuckDB. A model no pipeline is known to load gets neither.
        std::fs::write(
            root.join("rocky.toml"),
            "[adapter.snow]\ntype = \"snowflake\"\naccount = \"example\"\nwarehouse = \"wh\"\n\
             username = \"u\"\npassword = \"p\"\n\
             [adapter.duck]\ntype = \"duckdb\"\n\
             [pipeline.prod]\ntype = \"transformation\"\nmodels = \"models/snow/**\"\n\
             [pipeline.prod.target]\nadapter = \"snow\"\n\
             [pipeline.local]\ntype = \"transformation\"\nmodels = \"models/duck/**\"\n\
             [pipeline.local.target]\nadapter = \"duck\"\n",
        )
        .unwrap();
        let sidecar = |name: &str| {
            format!(
                "name = \"{name}\"\n[strategy]\ntype = \"full_refresh\"\n\
                 [target]\ncatalog = \"c\"\nschema = \"s\"\n"
            )
        };
        std::fs::write(snow.join("b.sql"), "SELECT CAST(1.5 AS FLOAT) AS f").unwrap();
        std::fs::write(snow.join("b.toml"), sidecar("b")).unwrap();
        for i in 0..12 {
            std::fs::write(duck.join(format!("d{i:02}.sql")), "SELECT 1 AS x").unwrap();
            std::fs::write(
                duck.join(format!("d{i:02}.toml")),
                sidecar(&format!("d{i:02}")),
            )
            .unwrap();
        }

        let (mut service, mut socket) = LspService::new(test_lsp);
        tokio::spawn(async move { while socket.next().await.is_some() {} });
        let root_uri = Url::from_directory_path(&root).unwrap();
        for request in [
            Request::build("initialize")
                .id(1)
                .params(serde_json::json!({ "capabilities": {}, "rootUri": root_uri }))
                .finish(),
            Request::build("initialized")
                .params(serde_json::json!({}))
                .finish(),
        ] {
            service.ready().await.unwrap().call(request).await.unwrap();
        }
        let f_of = |result: &CompileResult, model: &str| {
            result
                .type_check
                .typed_models
                .get(model)
                .and_then(|cols| cols.iter().find(|c| c.name == "f"))
                .map(|c| c.data_type.clone())
        };
        {
            let stored = service.inner().compile_result.read().await;
            let stored = stored.as_ref().expect("a startup result");
            assert_eq!(f_of(stored, "b"), Some(RockyType::Float64), "startup");
        }

        let created = snow.join("c.sql");
        std::fs::write(&created, "SELECT CAST(2.5 AS FLOAT) AS f").unwrap();
        std::fs::write(snow.join("c.toml"), sidecar("c")).unwrap();
        let event = Request::build("workspace/didChangeWatchedFiles")
            .params(serde_json::json!({
                "changes": [
                    { "uri": Url::from_file_path(&created).unwrap(), "type": 1 },
                    { "uri": Url::from_file_path(snow.join("c.toml")).unwrap(), "type": 1 },
                ],
            }))
            .finish();
        service.ready().await.unwrap().call(event).await.unwrap();
        let has_c = || async {
            service
                .inner()
                .compile_result
                .read()
                .await
                .as_ref()
                .is_some_and(|r| r.type_check.typed_models.contains_key("c"))
        };
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
        while !has_c().await && std::time::Instant::now() < deadline {
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        assert!(has_c().await, "the created model was never compiled");
        let stored = service.inner().compile_result.read().await;
        let stored = stored.as_ref().unwrap();
        assert_eq!(
            f_of(stored, "c"),
            Some(RockyType::Float64),
            "the created model types for its pipeline's warehouse"
        );
    }

    /// Changes that arrive while a recompile is scheduled join it. The old
    /// flag kept only the first edit's path, so a second file changed in the
    /// same window was never marked affected.
    #[test]
    fn a_scheduled_recompile_collects_every_changed_file() {
        let pending = PendingRecompile::default();
        let a = std::path::PathBuf::from("models/a.sql");
        let b = std::path::PathBuf::from("models/sub/_defaults.toml");
        assert!(
            pending.record(Some(a.clone())),
            "the first change schedules"
        );
        assert!(!pending.record(Some(b.clone())), "the second joins it");
        assert!(!pending.record(Some(a.clone())));
        assert_eq!(pending.take(), Some(vec![a.clone(), b]));
        assert!(
            pending.record(Some(a.clone())),
            "after the take, a change schedules the next recompile"
        );
        assert!(!pending.record(None));
        assert_eq!(
            pending.take(),
            None,
            "a change with no path compiles in full"
        );
        assert!(pending.record(Some(a)));
    }

    /// An edit after `rocky.toml` changed warehouse retypes every cast, not
    /// only those of the edited model: an incremental compile would keep
    /// `b`'s old type, so the edit compiles in full.
    #[tokio::test]
    async fn an_edit_after_a_warehouse_change_retypes_every_cast() {
        use futures::StreamExt as _;
        use tower::Service as _;
        use tower::ServiceExt as _;
        use tower_lsp::jsonrpc::Request;

        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().canonicalize().unwrap().join("project");
        snowflake_cast_project(&root, "Float64");
        let other = root.join("models/a.sql");
        std::fs::write(&other, "SELECT 1 AS x").unwrap();
        std::fs::write(
            root.join("models/a.toml"),
            "name = \"a\"\n[strategy]\ntype = \"full_refresh\"\n\
             [target]\ncatalog = \"c\"\nschema = \"s\"\ntable = \"a\"\n",
        )
        .unwrap();

        let (mut service, mut socket) = LspService::new(test_lsp);
        tokio::spawn(async move { while socket.next().await.is_some() {} });
        let root_uri = Url::from_directory_path(&root).unwrap();
        for request in [
            Request::build("initialize")
                .id(1)
                .params(serde_json::json!({ "capabilities": {}, "rootUri": root_uri }))
                .finish(),
            Request::build("initialized")
                .params(serde_json::json!({}))
                .finish(),
        ] {
            service.ready().await.unwrap().call(request).await.unwrap();
        }
        assert_eq!(
            cast_verdict(service.inner()).await.1,
            Some(RockyType::Float64)
        );

        // The pipeline now writes to DuckDB, where `FLOAT` is 32-bit. Then
        // `a`, not `b`, is edited.
        std::fs::write(
            root.join("rocky.toml"),
            "[adapter.duck]\ntype = \"duckdb\"\npath = \":memory:\"\n\
             [pipeline.local]\ntype = \"transformation\"\nmodels = \"models/**\"\n\
             [pipeline.local.target]\nadapter = \"duck\"\n",
        )
        .unwrap();
        let text = "SELECT 1 AS x, 2 AS marker";
        std::fs::write(&other, text).unwrap();
        let change = Request::build("textDocument/didChange")
            .params(serde_json::json!({
                "textDocument": { "uri": Url::from_file_path(&other).unwrap(), "version": 2 },
                "contentChanges": [{ "text": text }],
            }))
            .finish();
        service.ready().await.unwrap().call(change).await.unwrap();
        let edited = || async {
            service
                .inner()
                .compile_result
                .read()
                .await
                .as_ref()
                .and_then(|r| r.type_check.typed_models.get("a").cloned())
                .is_some_and(|cols| cols.iter().any(|c| c.name == "marker"))
        };
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
        while !edited().await && std::time::Instant::now() < deadline {
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        assert!(edited().await, "the edit was never compiled");
        assert_eq!(
            cast_verdict(service.inner()).await.1,
            Some(RockyType::Float32),
            "b keeps the Snowflake type after the warehouse changed"
        );
    }

    /// The targets are resolved by a full compile and kept while
    /// `rocky.toml` is unchanged: an edit does not read every pipeline's
    /// models again. A changed `rocky.toml` keeps nothing, so the edit
    /// compiles in full and resolves them afresh.
    #[test]
    fn cast_targets_are_kept_until_the_config_changes() {
        use rocky_compiler::operand_check::{OperandDialect, OperandTarget};

        // `local` loads every model onto DuckDB; `prod` loads `b*` onto
        // Snowflake. A model only `local` lists runs on DuckDB alone; a model
        // no pipeline lists (not yet read) gets both.
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().join("project");
        snowflake_cast_project(&root, "Float64");
        std::fs::write(
            root.join("rocky.toml"),
            "[adapter.duck]\ntype = \"duckdb\"\npath = \":memory:\"\n\
             [adapter.snow]\ntype = \"snowflake\"\naccount = \"example\"\nwarehouse = \"wh\"\n\
             username = \"u\"\npassword = \"p\"\n\
             [pipeline.local]\ntype = \"transformation\"\nmodels = \"models/**\"\n\
             [pipeline.local.target]\nadapter = \"duck\"\n\
             [pipeline.prod]\ntype = \"transformation\"\nmodels = \"models/b*\"\n\
             [pipeline.prod.target]\nadapter = \"snow\"\n",
        )
        .unwrap();
        let models = root.join("models");
        let target = |dialects: &[OperandDialect]| OperandTarget::Targets {
            dialects: dialects.to_vec(),
            unruled: Vec::new(),
        };
        let duck = target(&[OperandDialect::DuckDb]);
        let both = target(&[OperandDialect::DuckDb, OperandDialect::Snowflake]);

        let cache = CastTargets::default();
        // A full compile of generation `g` that stored its result.
        let full_compile = |g: u64| {
            let resolved = CastTargets::resolve(&models);
            let targets = resolved.targets.clone();
            cache.keep(g, resolved);
            targets
        };
        assert_eq!(cache.kept(&models), None, "nothing resolved yet");
        let resolved = full_compile(1);
        assert_eq!(resolved.for_model("b"), &both);
        assert_eq!(resolved.for_model("c"), &both, "c is not on disk yet");
        // A slow full compile that resolved now but stores last.
        let older = CastTargets::resolve(&models);

        // `c` appears on disk. An edit keeps the resolved targets, so `c`
        // is still read as a model no pipeline lists.
        std::fs::write(models.join("c.sql"), "SELECT 1 AS x").unwrap();
        std::fs::write(
            models.join("c.toml"),
            "name = \"c\"\n[strategy]\ntype = \"full_refresh\"\n\
             [target]\ncatalog = \"c\"\nschema = \"s\"\ntable = \"c\"\n",
        )
        .unwrap();
        assert_eq!(
            cache
                .kept(&models)
                .expect("rocky.toml is unchanged")
                .for_model("c"),
            &both,
            "kept, not re-read"
        );

        // A full compile (startup, save) resolves again and sees `c`. An
        // older compile that stores after it does not put back its targets.
        assert_eq!(full_compile(3).for_model("c"), &duck);
        cache.keep(2, older);
        assert_eq!(cache.kept(&models).unwrap().for_model("c"), &duck);

        // A changed `rocky.toml` is noticed on an edit: nothing is kept, so
        // the edit runs a full compile, which resolves the new targets.
        std::fs::write(
            root.join("rocky.toml"),
            "[adapter.snow]\ntype = \"snowflake\"\naccount = \"example\"\nwarehouse = \"wh\"\n\
             username = \"u\"\npassword = \"p\"\n\
             [pipeline.prod]\ntype = \"transformation\"\nmodels = \"models/**\"\n\
             [pipeline.prod.target]\nadapter = \"snow\"\n",
        )
        .unwrap();
        assert_eq!(cache.kept(&models), None);
        // A resolve whose compile failed keeps nothing: the stale kept
        // targets still do not match the new `rocky.toml`.
        let failed = CastTargets::resolve(&models);
        assert_eq!(
            failed.targets.for_model("c"),
            &target(&[OperandDialect::Snowflake])
        );
        assert_eq!(cache.kept(&models), None, "a failed compile keeps nothing");
        assert_eq!(
            full_compile(4).for_model("c"),
            &target(&[OperandDialect::Snowflake])
        );
        assert!(cache.kept(&models).is_some());
    }

    use super::*;
    use indexmap::IndexMap;
    use rocky_compiler::semantic::{
        ColumnDef, LineageEdge, ModelSchema, QualifiedColumn, SemanticGraph,
    };
    use rocky_compiler::types::{RockyType, TypedColumn};
    use rocky_sql::lineage::TransformKind;
    use std::sync::Arc;

    /// A project with one model `m` and one valid function `dbl` under
    /// `functions/`, compiled the way the LSP compiles it.
    fn compile_function_project(root: &std::path::Path) -> CompileResult {
        let models = root.join("models");
        std::fs::create_dir_all(&models).unwrap();
        std::fs::create_dir_all(root.join("functions")).unwrap();
        std::fs::write(
            root.join("functions/dbl.toml"),
            "returns = \"DOUBLE\"\n\n[[arguments]]\nname = \"x\"\ntype = \"DOUBLE\"\n",
        )
        .unwrap();
        std::fs::write(root.join("functions/dbl.sql"), "x * 2\n").unwrap();
        std::fs::write(models.join("m.sql"), "SELECT dbl(1.0) AS a2").unwrap();
        std::fs::write(
            models.join("m.toml"),
            "[strategy]\ntype = \"full_refresh\"\n\n\
             [target]\ncatalog = \"c\"\nschema = \"s\"\ntable = \"m\"\n",
        )
        .unwrap();
        let config = CompilerConfig {
            strict_contracts: false,
            models_dir: models,
            contracts_dir: None,
            required_explicit_contract_model: None,
            source_schemas: Default::default(),
            mask: Default::default(),
            allow_unmasked: Vec::new(),
            project_freshness: Default::default(),
            run_vars: rocky_core::run_vars::RunVars::new(),
            source_provenance: Default::default(),
            preserve_authored_sql: true,
            external_dependencies: Default::default(),
            project: None,
            // No warehouse: these fixtures have no `CAST` whose type depends on one.
            target_dialects: Default::default(),
        };
        rocky_compiler::compile::compile(&config).expect("the project compiles")
    }

    /// E051 names a function, not a model. It used to be dropped because the
    /// name was not in the model list; it now lands on the function's file.
    #[test]
    fn e051_is_published_on_the_function_file() {
        let tmp = tempfile::tempdir().unwrap();
        let mut result = compile_function_project(tmp.path());
        // The shape `rocky-cli`'s adapter check produces: no span.
        result
            .diagnostics
            .push(rocky_compiler::diagnostic::Diagnostic::error(
                rocky_compiler::diagnostic::E051,
                "dbl",
                "function `dbl` cannot be created",
            ));
        // A diagnostic that names neither a model nor a function has no file.
        result
            .diagnostics
            .push(rocky_compiler::diagnostic::Diagnostic::error(
                "E999",
                "nobody",
                "names nothing",
            ));

        let by_uri = diagnostics_by_uri(&result);
        let function_uri = Url::from_file_path(tmp.path().join("functions/dbl.toml")).unwrap();
        let on_function = by_uri.get(&function_uri).unwrap_or_else(|| {
            panic!(
                "E051 must land on the function's file; got {:?}",
                by_uri.keys().collect::<Vec<_>>()
            )
        });
        assert_eq!(on_function.len(), 1);
        assert_eq!(
            on_function[0].code,
            Some(NumberOrString::String("E051".to_string()))
        );
        assert!(
            !by_uri.keys().any(|u| u.path().ends_with("nobody")),
            "a diagnostic with no file stays unpublished"
        );
    }

    /// E060 names a consumer, not a model. It lands on the consumer's file.
    #[test]
    fn e060_is_published_on_the_consumer_file() {
        let tmp = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(tmp.path().join("consumers")).unwrap();
        std::fs::write(
            tmp.path().join("consumers/board.toml"),
            "depends_on = [\"missing\"]\n",
        )
        .unwrap();
        let result = compile_function_project(tmp.path());
        let by_uri = diagnostics_by_uri(&result);
        let consumer_uri = Url::from_file_path(lexically_normalized(
            &tmp.path().join("models/../consumers/board.toml"),
        ))
        .unwrap();
        let on_consumer = by_uri.get(&consumer_uri).unwrap_or_else(|| {
            panic!(
                "E060 must land on the consumer's file; got {:?}",
                by_uri.keys().collect::<Vec<_>>()
            )
        });
        assert_eq!(on_consumer.len(), 1);
        assert_eq!(
            on_consumer[0].code,
            Some(NumberOrString::String("E060".to_string()))
        );
    }

    /// A file that had diagnostics and has none now gets an empty list; a
    /// file that stays clean gets nothing.
    #[test]
    fn plan_publication_clears_files_that_are_clean_now() {
        let a = Url::parse("file:///p/a.sql").unwrap();
        let b = Url::parse("file:///p/b.sql").unwrap();
        let diag = Diagnostic {
            message: "x".into(),
            ..Default::default()
        };

        let previous: HashSet<Url> = [a.clone(), b.clone()].into_iter().collect();
        let current: HashMap<Url, Vec<Diagnostic>> =
            [(a.clone(), vec![diag.clone()])].into_iter().collect();
        let (mut out, now) = plan_publication(&previous, current);
        out.sort_by_key(|(u, _)| u.to_string());
        assert_eq!(out.len(), 2);
        assert_eq!((&out[0].0, out[0].1.len()), (&a, 1));
        assert_eq!((&out[1].0, out[1].1.len()), (&b, 0), "b is cleared");
        assert_eq!(now, [a.clone()].into_iter().collect::<HashSet<_>>());

        // Nothing before, nothing now: nothing on the wire.
        let (out, now) = plan_publication(&HashSet::new(), HashMap::new());
        assert!(out.is_empty() && now.is_empty());
    }

    /// The wire: a diagnostic that goes away is cleared on the editor.
    #[tokio::test]
    async fn a_fixed_diagnostic_is_cleared_on_the_editor() {
        use futures::StreamExt as _;
        use tower::Service as _;
        use tower::ServiceExt as _;
        use tower_lsp::jsonrpc::Request;

        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().join("project");
        let mut result = compile_function_project(&root);

        let (mut service, mut socket) = LspService::new(|client| RockyLsp {
            client,
            compile_result: Arc::new(RwLock::new(None)),
            models_dir: Arc::new(RwLock::new(None)),
            documents: Arc::new(RwLock::new(HashMap::new())),
            recompile_pending: Arc::new(PendingRecompile::default()),
            init_done: Arc::new(AtomicBool::new(false)),
            init_notify: Arc::new(Notify::new()),
            semantic_tokens_cache: Arc::new(RwLock::new(HashMap::new())),
            schema_cache_throttle: SchemaCacheThrottle::new(),
            config_diagnostic_published: Arc::new(AtomicBool::new(false)),
            published_files: Arc::default(),
            salsa_db: Arc::new(Mutex::new(RockyDatabase::default())),
            salsa_sources: Arc::new(RwLock::new(HashMap::new())),
            cast_targets: Arc::default(),
            watch_registration: Arc::default(),
        });
        // Collect what the editor receives; an undrained socket would stall
        // the handshake.
        let seen: Arc<std::sync::Mutex<Vec<serde_json::Value>>> = Arc::default();
        let sink = seen.clone();
        tokio::spawn(async move {
            while let Some(outgoing) = socket.next().await {
                if outgoing.method() == "textDocument/publishDiagnostics" {
                    sink.lock()
                        .unwrap()
                        .push(outgoing.params().cloned().unwrap_or_default());
                }
            }
        });

        let root_uri = Url::from_directory_path(&root).unwrap();
        let initialize = Request::build("initialize")
            .id(1)
            .params(serde_json::json!({ "capabilities": {}, "rootUri": root_uri }))
            .finish();
        service
            .ready()
            .await
            .unwrap()
            .call(initialize)
            .await
            .expect("initialize answers");
        let initialized = Request::build("initialized")
            .params(serde_json::json!({}))
            .finish();
        service
            .ready()
            .await
            .unwrap()
            .call(initialized)
            .await
            .expect("initialized answers");
        // The startup compile's own publications are not under test.
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        seen.lock().unwrap().clear();
        service
            .inner()
            .published_files
            .state
            .lock()
            .await
            .files
            .clear();

        let model_uri = Url::from_file_path(root.join("models/m.sql")).unwrap();
        result
            .diagnostics
            .push(rocky_compiler::diagnostic::Diagnostic::error(
                "E053", "m", "no MERGE",
            ));
        let generations = &service.inner().published_files;
        service
            .inner()
            .publish_diagnostics(generations.begin_compile(), result)
            .await;
        // The pipeline was fixed: the next compile has no diagnostic.
        service
            .inner()
            .publish_diagnostics(generations.begin_compile(), compile_function_project(&root))
            .await;
        // A third, still clean, compile sends nothing more.
        service
            .inner()
            .publish_diagnostics(generations.begin_compile(), compile_function_project(&root))
            .await;

        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while seen.lock().unwrap().len() < 2 && std::time::Instant::now() < deadline {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        let seen = seen.lock().unwrap();
        let for_model: Vec<&serde_json::Value> = seen
            .iter()
            .filter(|p| p["uri"] == serde_json::json!(model_uri.as_str()))
            .collect();
        assert_eq!(
            for_model.len(),
            2,
            "one publish with the diagnostic, one clearing it, none for the clean repeat: {seen:?}"
        );
        assert_eq!(for_model[0]["diagnostics"].as_array().unwrap().len(), 1);
        assert_eq!(
            for_model[1]["diagnostics"].as_array().unwrap().len(),
            0,
            "the fixed diagnostic must be cleared"
        );
    }

    /// A compile that started first but finishes last must not put back a
    /// diagnostic that a newer compile already cleared. Before the
    /// generation check it was published last, and stuck on the editor.
    #[tokio::test]
    async fn a_stale_publication_does_not_restore_a_cleared_diagnostic() {
        use futures::StreamExt as _;
        use tower::Service as _;
        use tower::ServiceExt as _;
        use tower_lsp::jsonrpc::Request;

        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().join("project");
        let clean = compile_function_project(&root);
        let stale = || {
            let mut stale = compile_function_project(&root);
            stale
                .diagnostics
                .push(rocky_compiler::diagnostic::Diagnostic::error(
                    "E053", "m", "no MERGE",
                ));
            stale
        };

        let (mut service, mut socket) = LspService::new(|client| RockyLsp {
            client,
            compile_result: Arc::new(RwLock::new(None)),
            models_dir: Arc::new(RwLock::new(None)),
            documents: Arc::new(RwLock::new(HashMap::new())),
            recompile_pending: Arc::new(PendingRecompile::default()),
            init_done: Arc::new(AtomicBool::new(false)),
            init_notify: Arc::new(Notify::new()),
            semantic_tokens_cache: Arc::new(RwLock::new(HashMap::new())),
            schema_cache_throttle: SchemaCacheThrottle::new(),
            config_diagnostic_published: Arc::new(AtomicBool::new(false)),
            published_files: Arc::default(),
            salsa_db: Arc::new(Mutex::new(RockyDatabase::default())),
            salsa_sources: Arc::new(RwLock::new(HashMap::new())),
            cast_targets: Arc::default(),
            watch_registration: Arc::default(),
        });
        let seen: Arc<std::sync::Mutex<Vec<serde_json::Value>>> = Arc::default();
        let sink = seen.clone();
        tokio::spawn(async move {
            while let Some(outgoing) = socket.next().await {
                if outgoing.method() == "textDocument/publishDiagnostics" {
                    sink.lock()
                        .unwrap()
                        .push(outgoing.params().cloned().unwrap_or_default());
                }
            }
        });

        // The client drops notifications until the session is initialized.
        let root_uri = Url::from_directory_path(&root).unwrap();
        for request in [
            Request::build("initialize")
                .id(1)
                .params(serde_json::json!({ "capabilities": {}, "rootUri": root_uri }))
                .finish(),
            Request::build("initialized")
                .params(serde_json::json!({}))
                .finish(),
        ] {
            service.ready().await.unwrap().call(request).await.unwrap();
        }
        // The startup compile's own publications are not under test.
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        seen.lock().unwrap().clear();
        service
            .inner()
            .published_files
            .state
            .lock()
            .await
            .files
            .clear();

        let lsp = service.inner();
        let first = lsp.published_files.begin_compile();
        let second = lsp.published_files.begin_compile();
        let third = lsp.published_files.begin_compile();
        // Generation 1 shows the diagnostic, generation 3 clears it, and
        // generation 2 — started before 3 — finishes last.
        assert!(lsp.publish_diagnostics(first, stale()).await);
        assert!(lsp.publish_diagnostics(third, clean).await);
        assert!(!lsp.publish_diagnostics(second, stale()).await);
        // The stale result is not stored over the newer one either: hover,
        // completion and the next incremental compile read the stored one.
        let stored = lsp.compile_result.read().await;
        assert!(
            stored.as_ref().is_some_and(|r| r.diagnostics.is_empty()),
            "the stored result is the newer, clean compile"
        );
        drop(stored);

        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while seen.lock().unwrap().len() < 2 && std::time::Instant::now() < deadline {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        let model_uri = Url::from_file_path(root.join("models/m.sql")).unwrap();
        let seen = seen.lock().unwrap();
        let for_model: Vec<&serde_json::Value> = seen
            .iter()
            .filter(|p| p["uri"] == serde_json::json!(model_uri.as_str()))
            .collect();
        assert_eq!(
            for_model.len(),
            2,
            "the stale publication is dropped: {seen:?}"
        );
        assert_eq!(
            for_model[1]["diagnostics"].as_array().unwrap().len(),
            0,
            "the editor ends clear"
        );
    }

    fn test_lsp(client: Client) -> RockyLsp {
        RockyLsp {
            client,
            compile_result: Arc::new(RwLock::new(None)),
            models_dir: Arc::new(RwLock::new(None)),
            documents: Arc::new(RwLock::new(HashMap::new())),
            recompile_pending: Arc::new(PendingRecompile::default()),
            init_done: Arc::new(AtomicBool::new(false)),
            init_notify: Arc::new(Notify::new()),
            semantic_tokens_cache: Arc::new(RwLock::new(HashMap::new())),
            schema_cache_throttle: SchemaCacheThrottle::new(),
            config_diagnostic_published: Arc::new(AtomicBool::new(false)),
            published_files: Arc::default(),
            salsa_db: Arc::new(Mutex::new(RockyDatabase::default())),
            salsa_sources: Arc::new(RwLock::new(HashMap::new())),
            cast_targets: Arc::default(),
            watch_registration: Arc::default(),
        }
    }

    /// The compile the server runs: a model whose SQL does not parse is
    /// refused alone, not the project.
    fn compile_as_the_lsp_does(models_dir: &Path) -> CompileResult {
        rocky_compiler::compile::compile_refusing_unparseable_models(&CompilerConfig {
            models_dir: models_dir.to_path_buf(),
            ..Default::default()
        })
        .unwrap()
    }

    /// Compile `files` as a models directory and serve the result.
    async fn serve_project(files: &[(&str, &str)]) -> (tempfile::TempDir, LspService<RockyLsp>) {
        use futures::StreamExt;

        let tmp = tempfile::TempDir::new().unwrap();
        for (name, text) in files {
            std::fs::write(tmp.path().join(name), text).unwrap();
        }
        let result = compile_as_the_lsp_does(tmp.path());

        let (service, mut socket) = LspService::new(test_lsp);
        tokio::spawn(async move { while socket.next().await.is_some() {} });
        let server = service.inner();
        *server.compile_result.write().await = Some(result);
        server.init_done.store(true, Ordering::SeqCst);
        (tmp, service)
    }

    /// Ask for a rename and the references of the model name the cursor is on
    /// in the open buffer `text` of `uri`.
    async fn rename_at(
        server: &RockyLsp,
        uri: Url,
        text: &str,
    ) -> (
        tower_lsp::jsonrpc::Result<Option<WorkspaceEdit>>,
        Vec<Location>,
    ) {
        let (line, column) = text
            .lines()
            .enumerate()
            .find_map(|(i, l)| Some((i, l.find("orders_v1")?)))
            .unwrap();
        server
            .documents
            .write()
            .await
            .insert(uri.to_string(), text.to_string());
        let at = TextDocumentPositionParams {
            text_document: TextDocumentIdentifier { uri },
            position: Position::new(line as u32, column as u32),
        };
        let edit = server
            .rename(RenameParams {
                text_document_position: at.clone(),
                new_name: "sales".to_string(),
                work_done_progress_params: Default::default(),
            })
            .await;
        let references = server
            .references(ReferenceParams {
                text_document_position: at,
                work_done_progress_params: Default::default(),
                partial_result_params: Default::default(),
                context: ReferenceContext {
                    include_declaration: false,
                },
            })
            .await
            .unwrap()
            .unwrap_or_default();
        (edit, references)
    }

    /// [`rename_at`] on `reader.sql` as it is on disk.
    async fn rename_in_project(
        files: &[(&str, &str)],
    ) -> (
        tempfile::TempDir,
        tower_lsp::jsonrpc::Result<Option<WorkspaceEdit>>,
        Vec<Location>,
    ) {
        let (tmp, service) = serve_project(files).await;
        let reader = tmp.path().join("reader.sql");
        let uri = Url::from_file_path(&reader).unwrap();
        let text = std::fs::read_to_string(&reader).unwrap();
        let (edit, references) = rename_at(service.inner(), uri, &text).await;
        (tmp, edit, references)
    }

    /// A buffer is found when the client encodes its URI another way, so
    /// unsaved text refuses the rename and an edit keeps the client's URI.
    #[tokio::test]
    async fn rename_reads_the_open_buffer_under_the_clients_uri() {
        let (tmp, service) = serve_project(&VERSIONED_PROJECT).await;
        let plain = Url::from_file_path(tmp.path().join("reader.sql")).unwrap();
        let encoded = Url::parse(&plain.as_str().replace("reader.sql", "%72eader.sql")).unwrap();
        assert_ne!(plain, encoded);

        let saved = "SELECT id FROM orders_v1\n";
        let (edit, _) = rename_at(service.inner(), encoded.clone(), saved).await;
        let changes = edit.unwrap().unwrap().changes.unwrap();
        assert_eq!(changes.keys().collect::<Vec<_>>(), [&encoded]);

        let unsaved = "SELECT id, id AS unsaved FROM orders_v1\n";
        let (edit, references) = rename_at(service.inner(), encoded, unsaved).await;
        assert!(edit.is_err(), "{edit:?}");
        assert!(references.is_empty(), "{references:?}");
    }

    /// A closed file is read from disk, not from its last buffer.
    #[tokio::test]
    async fn rename_reads_a_closed_file_from_disk() {
        let mut files = VERSIONED_PROJECT.to_vec();
        files.push(("other.sql", "SELECT id FROM orders_v1\n"));
        files.push(("other.toml", ""));
        let (tmp, service) = serve_project(&files).await;
        let server = service.inner();
        let other = Url::from_file_path(tmp.path().join("other.sql")).unwrap();
        server
            .did_open(DidOpenTextDocumentParams {
                text_document: TextDocumentItem {
                    uri: other.clone(),
                    language_id: "sql".to_string(),
                    version: 1,
                    text: "SELECT 0 AS stale\n".to_string(),
                },
            })
            .await;
        server
            .did_close(DidCloseTextDocumentParams {
                text_document: TextDocumentIdentifier { uri: other },
            })
            .await;

        let reader = Url::from_file_path(tmp.path().join("reader.sql")).unwrap();
        let (edit, references) = rename_at(server, reader, "SELECT id FROM orders_v1\n").await;
        assert_eq!(edit.unwrap().unwrap().changes.unwrap().len(), 2);
        assert_eq!(references.len(), 2, "{references:?}");
    }

    /// A refused model is not in the compile result, and neither is a model
    /// that reads it. A rename would leave the old name in those files.
    #[tokio::test]
    async fn rename_is_refused_while_a_reader_is_refused() {
        for (broken, mid) in [
            // A valid reader of the refused model names the renamed one.
            (
                "SELECT id FROM (\n",
                "SELECT b.id FROM broken AS b JOIN orders_v1 AS o ON b.id = o.id\n",
            ),
            // The refused model itself names it.
            ("SELECT id FROM orders_v1 WHERE (\n", "SELECT 1 AS id\n"),
        ] {
            let mut files = VERSIONED_PROJECT.to_vec();
            files.extend([
                ("broken.sql", broken),
                ("broken.toml", ""),
                ("mid.sql", mid),
                ("mid.toml", ""),
            ]);
            let (_tmp, edit, _) = rename_in_project(&files).await;
            let error = edit.expect_err(broken);
            assert!(error.message.contains("does not compile"), "{error:?}");
        }
    }

    /// The renamed model is refused, so its name is not a model's in the
    /// compile result. The column of that name in `other.sql` is not edited.
    #[tokio::test]
    async fn rename_is_refused_while_the_renamed_model_is_refused() {
        let (_tmp, edit, _) = rename_in_project(&[
            VERSIONED_PROJECT[0],
            ("orders_v1.sql", "SELECT id FROM (\n"),
            ("orders_v1.toml", ""),
            ("reader.sql", "SELECT id FROM orders_v1\n"),
            ("reader.toml", ""),
            ("other.sql", "SELECT orders_v1 FROM raw.t\n"),
            ("other.toml", ""),
        ])
        .await;
        let error = edit.unwrap_err();
        assert!(error.message.contains("does not compile"), "{error:?}");
    }

    /// A compile that fails as a whole, such as on a `.rocky` syntax error,
    /// leaves the older result stored. It can lack a reference added since.
    /// The next stored result allows the rename again.
    #[tokio::test]
    async fn rename_is_refused_after_a_failed_compile() {
        let text = "SELECT id FROM orders_v1\n";
        let (tmp, service) = serve_project(&VERSIONED_PROJECT).await;
        let server = service.inner();
        *server.models_dir.write().await = Some(tmp.path().display().to_string());
        let reader = Url::from_file_path(tmp.path().join("reader.sql")).unwrap();

        let broken = tmp.path().join("broken.rocky");
        std::fs::write(&broken, "from orders_v1\nselect {\n").unwrap();
        server.recompile().await;
        let (edit, _) = rename_at(server, reader.clone(), text).await;
        let error = edit.unwrap_err();
        assert!(error.message.contains("does not compile"), "{error:?}");

        std::fs::remove_file(&broken).unwrap();
        server.recompile().await;
        let (edit, _) = rename_at(server, reader, text).await;
        assert_eq!(edit.unwrap().unwrap().changes.unwrap().len(), 1);
    }

    /// A mention typed in another open file and not saved is in no compile
    /// result, so the rename would miss it.
    #[tokio::test]
    async fn rename_is_refused_when_unsaved_text_names_the_model() {
        let text = "SELECT id FROM orders_v1\n";
        let saved = "SELECT id FROM raw.t\n";
        for (file, unsaved, refused) in [
            ("other.sql", text, true),
            ("other.sql", "SELECT id FROM ORDERS_V1\n", true),
            // A file that is not on disk yet.
            ("new.sql", text, true),
            ("new.rocky", "from orders_v1\nselect { id }\n", true),
            ("other.sql", saved, false),
            (
                "other.sql",
                "SELECT id, 1 AS orders_v10 FROM raw.t\n",
                false,
            ),
            // Not a model's text.
            ("notes.md", text, false),
            // The compiled SQL is the same, so its references hold.
            ("reader.sql", "SELECT id FROM orders_v1\n\n", false),
        ] {
            let mut files = VERSIONED_PROJECT.to_vec();
            files.push(("other.sql", saved));
            files.push(("other.toml", ""));
            let (tmp, service) = serve_project(&files).await;
            let server = service.inner();
            let uri = |name: &str| Url::from_file_path(tmp.path().join(name)).unwrap();
            server
                .documents
                .write()
                .await
                .insert(uri(file).to_string(), unsaved.to_string());
            let reader_text = if file == "reader.sql" { unsaved } else { text };
            let (edit, _) = rename_at(server, uri("reader.sql"), reader_text).await;
            if refused {
                let error = edit.expect_err(unsaved);
                assert!(error.message.contains("unsaved"), "{file}: {error:?}");
                assert!(error.message.contains(file), "{file}: {error:?}");
            } else {
                assert_eq!(edit.expect(file).unwrap().changes.unwrap().len(), 1);
            }
        }
    }

    /// A saved `.rocky` file never holds its compiled SQL, so open and saved is
    /// not unsaved. Its column of the model's name does not stop the rename.
    #[tokio::test]
    async fn rename_ignores_a_saved_open_file_with_a_column_of_that_name() {
        let saved = "from raw_t\nselect { orders_v1 }\n";
        let mut files = VERSIONED_PROJECT.to_vec();
        files.push(("other.rocky", saved));
        files.push(("other.toml", ""));
        let (tmp, service) = serve_project(&files).await;
        let server = service.inner();
        let uri = |name: &str| Url::from_file_path(tmp.path().join(name)).unwrap();
        server
            .documents
            .write()
            .await
            .insert(uri("other.rocky").to_string(), saved.to_string());
        let (edit, _) = rename_at(server, uri("reader.sql"), "SELECT id FROM orders_v1\n").await;
        assert_eq!(edit.unwrap().unwrap().changes.unwrap().len(), 1);
    }

    /// The compiler records no reference for these, so editing the rest would
    /// break the project.
    #[tokio::test]
    async fn rename_is_refused_when_a_mention_is_not_recorded() {
        for sql in [
            "SELECT id FROM \"orders_v1\"\n",
            "SELECT 1 AS id UNION ALL SELECT id FROM orders_v1\n",
            "SELECT id FROM (SELECT id FROM orders_v1) t\n",
            "SELECT orders_v1.id FROM orders_v1\n",
            "SELECT id FROM main.orders_v1\n",
            "SELECT id FROM \"main.orders_v1\"\n",
            "SELECT id FROM \"warehouse.main\".orders_v1\n",
            // The whole row of the model in some dialects.
            "SELECT orders_v1 FROM orders_v1\n",
            "SELECT id AS orders_v1 FROM orders_v1 ORDER BY orders_v1\n",
        ] {
            let mut files = VERSIONED_PROJECT.to_vec();
            files.push(("other.sql", sql));
            files.push(("other.toml", ""));
            let (_tmp, edit, _) = rename_in_project(&files).await;
            let error = edit.expect_err(sql);
            assert!(error.message.contains("other.sql"), "{sql}: {error:?}");
        }
    }

    /// An alias and a table of another schema are not mentions of the model.
    #[tokio::test]
    async fn rename_ignores_an_alias_and_another_schemas_table() {
        let mut files = VERSIONED_PROJECT.to_vec();
        files.push((
            "other.sql",
            "SELECT 1 AS orders_v1, id FROM raw.orders_v1\n",
        ));
        files.push(("other.toml", ""));
        let (_tmp, edit, _) = rename_in_project(&files).await;
        assert_eq!(edit.unwrap().unwrap().changes.unwrap().len(), 1);
    }

    /// A column with the model's name is not a reference to the model.
    #[tokio::test]
    async fn rename_of_a_model_leaves_a_column_of_that_name_alone() {
        for sql in [
            "SELECT orders_v1 FROM raw.t\n",
            "SELECT Orders_V1 FROM raw.t\n",
            "SELECT t.orders_v1 FROM raw.t AS t\n",
            "SELECT t.orders_v1 FROM orders_v1 AS t\n",
            "SELECT 1 AS orders_v1, id FROM raw.t ORDER BY orders_v1\n",
            "SELECT id FROM \"raw.orders_v1\"\n",
        ] {
            let mut files = VERSIONED_PROJECT.to_vec();
            files.push(("other.sql", sql));
            files.push(("other.toml", ""));
            let (_tmp, edit, _) = rename_in_project(&files).await;
            let changes = edit.expect(sql).unwrap().changes.unwrap();
            let mut edited: Vec<(String, Position)> = changes
                .iter()
                .flat_map(|(uri, edits)| edits.iter().map(move |e| (uri, e)))
                .map(|(uri, e)| {
                    let name = uri.path_segments().unwrap().next_back().unwrap();
                    (name.to_string(), e.range.start)
                })
                .collect();
            edited.sort();
            let mut expected = vec![("reader.sql".to_string(), Position::new(0, 15))];
            if let Some(at) = sql.find("FROM orders_v1") {
                expected.insert(
                    0,
                    ("other.sql".to_string(), Position::new(0, at as u32 + 5)),
                );
            }
            assert_eq!(edited, expected, "{sql}");
        }
    }

    /// The cursor is on a column, so the model of that name is not renamed.
    #[tokio::test]
    async fn rename_is_refused_on_a_column_with_a_models_name() {
        for sql in [
            "SELECT orders_v1 FROM raw.t\n",
            "SELECT 1 AS orders_v1, id FROM raw.t\n",
        ] {
            let mut files = VERSIONED_PROJECT.to_vec();
            files.push(("other.sql", sql));
            files.push(("other.toml", ""));
            let (tmp, service) = serve_project(&files).await;
            let uri = Url::from_file_path(tmp.path().join("other.sql")).unwrap();
            let (edit, _) = rename_at(service.inner(), uri, sql).await;
            let error = edit.expect_err(sql);
            assert!(error.message.contains("the cursor is not on"), "{error:?}");
        }
    }

    /// `ORDERS_V1` reads the model `orders_v1`, so it is not renamed as a
    /// column: that would edit `col.sql` and not the reference.
    #[tokio::test]
    async fn rename_is_refused_on_a_model_name_in_another_letter_case() {
        let reader = "SELECT id FROM ORDERS_V1\n";
        let column = "SELECT ORDERS_V1 FROM raw.t\n";
        let mut files = VERSIONED_PROJECT.to_vec();
        files.push(("cur.sql", reader));
        files.push(("cur.toml", ""));
        files.push(("col.sql", column));
        files.push(("col.toml", ""));
        let (tmp, service) = serve_project(&files).await;
        let server = service.inner();
        for (file, text) in [("cur.sql", reader), ("col.sql", column)] {
            let uri = Url::from_file_path(tmp.path().join(file)).unwrap();
            let at = text.find("ORDERS_V1").unwrap() as u32;
            server
                .documents
                .write()
                .await
                .insert(uri.to_string(), text.to_string());
            let edit = server
                .rename(RenameParams {
                    text_document_position: TextDocumentPositionParams {
                        text_document: TextDocumentIdentifier { uri },
                        position: Position::new(0, at),
                    },
                    new_name: "sales".to_string(),
                    work_done_progress_params: Default::default(),
                })
                .await;
            let error = edit.expect_err(file);
            assert!(error.message.contains("the cursor is not on"), "{error:?}");
        }
    }

    /// A column whose name is not a model's is renamed as before.
    #[tokio::test]
    async fn rename_of_a_column_edits_its_recorded_uses() {
        let sql = "SELECT orders_v1 FROM raw.t WHERE orders_v1 > 1\n";
        let (tmp, service) = serve_project(&[
            ("_defaults.toml", VERSIONED_PROJECT[0].1),
            ("other.sql", sql),
            ("other.toml", ""),
        ])
        .await;
        let uri = Url::from_file_path(tmp.path().join("other.sql")).unwrap();
        let (edit, _) = rename_at(service.inner(), uri.clone(), sql).await;
        let changes = edit.unwrap().unwrap().changes.unwrap();
        assert_eq!(changes[&uri].len(), 2);
    }

    const VERSIONED_PROJECT: [(&str, &str); 6] = [
        (
            "_defaults.toml",
            "[target]\ncatalog = \"warehouse\"\nschema = \"main\"\n",
        ),
        ("orders.toml", "latest_version = 1\n\n[[versions]]\nv = 1\n"),
        ("orders_v1.sql", "SELECT 1 AS id\n"),
        ("orders_v1.toml", ""),
        ("reader.sql", "SELECT id FROM orders_v1\n"),
        ("reader.toml", ""),
    ];

    /// #3275: the `orders` view is generated from `orders.toml`, so a rename
    /// has nothing to edit there. Every other edit covers the name exactly,
    /// under frontmatter, a leading blank line and a multi-byte character.
    #[tokio::test]
    async fn rename_of_a_versioned_model_leaves_the_declaration_alone() {
        let mut files = VERSIONED_PROJECT.to_vec();
        files.push((
            "other.sql",
            "---toml\nname = \"other\"\n---\n\nSELECT 'é😀' AS x, id\nFROM orders_v1\n",
        ));
        let (tmp, edit, references) = rename_in_project(&files).await;

        let changes = edit.unwrap().unwrap().changes.unwrap();
        let mut edited: Vec<String> = Vec::new();
        for (uri, edits) in &changes {
            let path = uri.to_file_path().unwrap();
            let name = path.file_name().unwrap().to_string_lossy().into_owned();
            let text = std::fs::read_to_string(&path).unwrap();
            assert_eq!(edits.len(), 1, "{name}: {edits:?}");
            let expected = text.replace("orders_v1", "sales");
            let Range { start, end } = edits[0].range;
            assert_eq!(start.line, end.line, "{name}");
            let mut lines: Vec<String> = text.split('\n').map(String::from).collect();
            let line = &mut lines[start.line as usize];
            let from = utf16_to_byte_offset(line, start.character as usize);
            let to = utf16_to_byte_offset(line, end.character as usize);
            line.replace_range(from..to, &edits[0].new_text);
            assert_eq!(lines.join("\n"), expected, "{name}");
            edited.push(name);
        }
        edited.sort();
        assert_eq!(edited, ["other.sql", "reader.sql"]);
        assert_eq!(references.len(), 2, "{references:?}");
        drop(tmp);
    }

    /// A rename that could edit only some references is refused.
    #[tokio::test]
    async fn rename_is_refused_when_a_reference_has_no_place_in_its_file() {
        let mut files = VERSIONED_PROJECT.to_vec();
        files.push(("other.rocky", "from orders_v1\nselect { id }\n"));
        files.push(("other.toml", ""));
        let (_tmp, edit, references) = rename_in_project(&files).await;

        let error = edit.unwrap_err();
        assert!(error.message.contains("other.rocky"), "{error:?}");
        assert_eq!(references.len(), 1, "{references:?}");
    }

    /// Under `[state] namespacing = "pipeline"` the CLI reads, and `rocky
    /// cost` counts, the namespaced store. An LSP code action spools its AI
    /// call next to that store, not the global one (#2587). An explicit
    /// `--state-path` or `--state-namespace` wins, as in the CLI.
    #[tokio::test]
    async fn the_lsp_spools_ai_usage_next_to_the_clis_namespaced_store() {
        let tmp = tempfile::tempdir().unwrap();
        let models = tmp.path().join("models");
        std::fs::create_dir_all(&models).unwrap();
        std::fs::write(
            tmp.path().join("rocky.toml"),
            r#"
[state]
namespacing = "pipeline"

[adapter.db]
type = "duckdb"
path = "wh.duckdb"

[pipeline.silver]
type = "transformation"
models = "models/**"

[pipeline.silver.target]
adapter = "db"
"#,
        )
        .unwrap();
        // What `rocky cost` reads: the CLI's store for this project.
        let cli_state =
            rocky_core::state::resolve_state_path_ns(None, &models, Some("silver")).path;
        assert_ne!(
            cli_state,
            rocky_core::state::resolve_state_path(None, &models).path,
            "the namespace selects its own store"
        );

        let (service, _socket) = LspService::new(test_lsp);
        let lsp = service.inner();
        *lsp.models_dir.write().await = Some(models.display().to_string());
        let recorder = lsp
            .ai_usage_recorder("lsp_ai_contract_fix", Some("orders"))
            .await
            .unwrap();
        (recorder.sink())(&rocky_ai::client::LlmUsage {
            llm_model: "claude-sonnet-4-6".to_string(),
            input_tokens: Some(10),
            output_tokens: Some(20),
        });
        let spooled =
            rocky_core::ai_usage::read_spool(&rocky_core::ai_usage::spool_path(&cli_state))
                .unwrap()
                .records;
        assert_eq!(spooled.len(), 1, "the call is in the spool the CLI reads");
        assert!(
            !rocky_core::ai_usage::spool_path(
                &rocky_core::state::resolve_state_path(None, &models).path
            )
            .exists(),
            "nothing lands in the global spool"
        );

        // The flags win over the config, as they do in the CLI.
        let explicit = tmp.path().join("pinned.redb");
        let flagged = StateLocation {
            explicit: Some(explicit.clone()),
            namespace: Some("other".into()),
        };
        assert_eq!(lsp_state_path(&models, &flagged), explicit);
        let ns_flag = StateLocation {
            explicit: None,
            namespace: Some("other".into()),
        };
        assert_eq!(
            lsp_state_path(&models, &ns_flag),
            rocky_core::state::resolve_state_path_ns(None, &models, Some("other")).path
        );
    }

    /// #3231: the view over a versioned model's latest version has the
    /// version declaration as its file, so the W005 fix, which appends to the
    /// model's sidecar, is not offered for it. The version itself keeps it.
    #[tokio::test]
    async fn no_freshness_fix_for_the_version_view() {
        let tmp = tempfile::tempdir().unwrap();
        let models = tmp.path().join("models");
        std::fs::create_dir_all(&models).unwrap();
        std::fs::write(
            models.join("orders_v1.sql"),
            "SELECT id, updated_at FROM raw.events",
        )
        .unwrap();
        std::fs::write(
            models.join("orders_v1.toml"),
            "[target]\ncatalog = \"c\"\nschema = \"s\"\n",
        )
        .unwrap();
        std::fs::write(models.join("orders.toml"), "[[versions]]\nv = 1\n").unwrap();
        let result = rocky_compiler::compile::compile(&rocky_compiler::compile::CompilerConfig {
            models_dir: models.clone(),
            source_schemas: HashMap::from([(
                "raw.events".to_string(),
                vec![
                    rocky_compiler::types::TypedColumn {
                        name: "id".to_string(),
                        data_type: rocky_compiler::types::RockyType::Int64,
                        nullable: false,
                    },
                    rocky_compiler::types::TypedColumn {
                        name: "updated_at".to_string(),
                        data_type: rocky_compiler::types::RockyType::Timestamp,
                        nullable: false,
                    },
                ],
            )]),
            ..Default::default()
        })
        .unwrap();

        let (service, _socket) = LspService::new(test_lsp);
        let lsp = service.inner();
        lsp.init_done.store(true, Ordering::SeqCst);
        *lsp.compile_result.write().await = Some(result);

        for (file, offered) in [("orders_v1.sql", true), ("orders.toml", false)] {
            let actions = lsp
                .code_action(CodeActionParams {
                    text_document: TextDocumentIdentifier {
                        uri: Url::from_file_path(models.join(file)).unwrap(),
                    },
                    range: Range::default(),
                    context: CodeActionContext {
                        diagnostics: vec![Diagnostic {
                            code: Some(NumberOrString::String("W005".to_string())),
                            message: "no [freshness] block".to_string(),
                            ..Default::default()
                        }],
                        ..Default::default()
                    },
                    work_done_progress_params: Default::default(),
                    partial_result_params: Default::default(),
                })
                .await
                .unwrap();
            assert_eq!(actions.is_some(), offered, "{file}");
        }
    }

    /// The LSP records AI usage through the spool and never opens the state
    /// store: the store file is byte-identical afterwards, and a store that
    /// does not exist is not created.
    #[tokio::test]
    async fn the_lsp_records_ai_usage_in_the_spool_only() {
        let tmp = tempfile::tempdir().unwrap();
        let models = tmp.path().join("models");
        std::fs::create_dir_all(&models).unwrap();
        let (service, _socket) = LspService::new(test_lsp);
        let lsp = service.inner();
        // Before `initialize` there is no models directory: no recorder.
        assert!(
            lsp.ai_usage_recorder("lsp_ai_dsl_fix", None)
                .await
                .is_none()
        );
        *lsp.models_dir.write().await = Some(models.display().to_string());

        let state_path = rocky_core::state::resolve_state_path(None, &models).path;
        let spool = rocky_core::ai_usage::spool_path(&state_path);
        let call = |tokens| rocky_ai::client::LlmUsage {
            llm_model: "claude-sonnet-4-6".to_string(),
            input_tokens: Some(tokens),
            output_tokens: Some(2 * tokens),
        };

        // No store yet: the call lands in the spool and creates no store.
        let recorder = lsp
            .ai_usage_recorder("lsp_ai_contract_fix", Some("orders"))
            .await
            .unwrap();
        (recorder.sink())(&call(10));
        assert!(!state_path.exists(), "the LSP must not create the store");
        let spooled = rocky_core::ai_usage::read_spool(&spool).unwrap().records;
        assert_eq!(spooled.len(), 1);
        assert_eq!(spooled[0].command, "lsp_ai_contract_fix");
        assert_eq!(spooled[0].model.as_deref(), Some("orders"));
        assert_eq!(spooled[0].input_tokens, Some(10));

        // A store that exists is left byte-identical.
        std::fs::create_dir_all(state_path.parent().unwrap()).unwrap();
        drop(rocky_core::state::StateStore::open(&state_path).unwrap());
        let before = std::fs::read(&state_path).unwrap();
        let recorder = lsp.ai_usage_recorder("lsp_ai_dsl_fix", None).await.unwrap();
        (recorder.sink())(&call(20));
        assert!(
            before == std::fs::read(&state_path).unwrap(),
            "the store was written"
        );
        let store = rocky_core::state::StateStore::open_read_only(&state_path).unwrap();
        assert!(store.list_ai_usage().unwrap().is_empty(), "table untouched");
        assert_eq!(
            rocky_core::ai_usage::read_spool(&spool)
                .unwrap()
                .records
                .len(),
            2
        );
    }

    /// The V062 lookup of the AI code actions: a broken `rocky.toml` stops
    /// the arms that carry warehouse data (no fallback that would judge the
    /// data against an empty config and let it through), and an EU model is
    /// refused for a US endpoint. No `rocky.toml` refuses nothing.
    #[tokio::test]
    async fn ai_residency_for_refuses_on_a_broken_config_and_judges_a_loaded_one() {
        let tmp = tempfile::tempdir().unwrap();
        let models = tmp.path().join("models");
        std::fs::create_dir_all(&models).unwrap();
        let (service, _socket) = LspService::new(test_lsp);
        let lsp = service.inner();
        *lsp.models_dir.write().await = Some(models.display().to_string());
        let client = |residency| {
            rocky_ai::client::LlmClient::new(
                rocky_ai::client::AiConfig {
                    provider: "anthropic".to_string(),
                    model: "test-model".to_string(),
                    api_key: rocky_core::redacted::RedactedString::new("k".to_string()),
                    default_format: "rocky".to_string(),
                    max_attempts: 1,
                    max_tokens: rocky_ai::client::DEFAULT_MAX_TOKENS,
                    base_url: None,
                },
                residency,
            )
        };

        // No `rocky.toml`: nothing carries a label.
        let residency = lsp.ai_residency_for(&["orders"], &[]).await.unwrap();
        assert!(client(residency).is_ok());

        let toml = tmp.path().join("rocky.toml");
        std::fs::write(&toml, "[adapter\n").unwrap();
        assert!(lsp.ai_residency_for(&["orders"], &[]).await.is_err());

        std::fs::write(
            &toml,
            "[adapter]\ntype = \"duckdb\"\npath = \"x.duckdb\"\n\n\
             [pipeline.xf]\ntype = \"transformation\"\n\n\
             [pipeline.xf.target]\nadapter = \"default\"\nregion = \"eu\"\n\n\
             [ai]\nregion = \"us\"\n",
        )
        .unwrap();
        let residency = lsp.ai_residency_for(&["orders"], &[]).await.unwrap();
        let Err(err) = client(residency) else {
            panic!("an EU model to a US endpoint must be refused");
        };
        assert!(err.to_string().contains("V062"), "{err}");
    }

    /// #2451: a resolve against a `rocky.toml` that does not load keeps the
    /// refusal (the action comes back unresolved, so no AI request ran) and
    /// tells the editor why with a `window/showMessage` warning. Before, the
    /// only trace was a log line, and the fix did nothing in silence.
    #[tokio::test]
    async fn an_ai_fix_with_a_broken_config_shows_why_and_sends_no_request() {
        use futures::StreamExt as _;
        let tmp = tempfile::tempdir().unwrap();
        let models = tmp.path().join("models");
        std::fs::create_dir_all(&models).unwrap();
        std::fs::write(tmp.path().join("rocky.toml"), "[adapter\n").unwrap();

        let (mut service, mut socket) = LspService::new(test_lsp);
        let shown: Arc<std::sync::Mutex<Vec<serde_json::Value>>> = Arc::default();
        let sink = shown.clone();
        tokio::spawn(async move {
            while let Some(outgoing) = socket.next().await {
                if outgoing.method() == "window/showMessage" {
                    sink.lock()
                        .unwrap()
                        .push(outgoing.params().cloned().unwrap_or_default());
                }
            }
        });
        // The client drops notifications until the session is initialized.
        // The root has no `models`, so there is no startup compile.
        let empty = tempfile::tempdir().unwrap();
        let empty_uri = Url::from_directory_path(empty.path()).unwrap();
        for request in [
            tower_lsp::jsonrpc::Request::build("initialize")
                .id(1)
                .params(serde_json::json!({ "capabilities": {}, "rootUri": empty_uri }))
                .finish(),
            tower_lsp::jsonrpc::Request::build("initialized")
                .params(serde_json::json!({}))
                .finish(),
        ] {
            tower::ServiceExt::ready(&mut service).await.unwrap();
            tower::Service::call(&mut service, request).await.unwrap();
        }
        let lsp = service.inner();
        *lsp.models_dir.write().await = Some(models.display().to_string());

        let uri = Url::from_file_path(models.join("bad.rocky")).unwrap();
        let data = serde_json::to_value(AiDslActionData {
            kind: AI_DSL_FIX_KIND.to_string(),
            diagnostic_message: "unexpected token".to_string(),
            rocky_source: "selct !!".to_string(),
            uri,
        })
        .unwrap();
        let action = CodeAction {
            title: "Fix with AI".to_string(),
            data: Some(data.clone()),
            ..Default::default()
        };
        let resolved = lsp.code_action_resolve(action).await.unwrap();
        // Any AI arm that ran would have set an edit or appended a
        // disabled reason to the title; the refusal returns it untouched.
        assert!(resolved.edit.is_none(), "no fix was produced");
        assert_eq!(resolved.title, "Fix with AI", "no AI outcome was applied");
        assert_eq!(resolved.data, Some(data), "the payload is handed back");

        let messages = tokio::time::timeout(std::time::Duration::from_secs(30), async {
            loop {
                let seen = shown.lock().unwrap().clone();
                if !seen.is_empty() {
                    return seen;
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the editor must be told why the AI fix did nothing");
        assert_eq!(messages.len(), 1, "{messages:?}");
        assert_eq!(
            messages[0]["type"],
            serde_json::json!(2),
            "MessageType::WARNING: {:?}",
            messages[0]
        );
        let text = messages[0]["message"].as_str().unwrap_or_default();
        assert!(
            text.contains("rocky.toml did not load; AI fix disabled"),
            "{text}"
        );
        assert!(
            text.len() > "Rocky: rocky.toml did not load; AI fix disabled: ".len(),
            "the load error is included: {text}"
        );
    }

    /// A newer compile that FAILS built nothing and cleared nothing, so an
    /// older compile that succeeds and finishes after it is the last good
    /// result: it is published and stored. Dropping it left `compile_result`
    /// at `None` until the next success (#2292). A newer SUCCESS still wins.
    #[tokio::test]
    async fn an_older_success_is_kept_when_only_a_newer_compile_failed() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().join("project");
        let older = compile_function_project(&root);
        let (service, _socket) = LspService::new(test_lsp);
        let lsp = service.inner();
        let first = lsp.published_files.begin_compile();
        let second = lsp.published_files.begin_compile();
        lsp.published_files
            .compile_failed(second, lsp.published_files.stores())
            .await;
        assert!(
            lsp.publish_diagnostics(first, older).await,
            "the older success is the last good result"
        );
        assert!(lsp.compile_result.read().await.is_some(), "and is stored");

        // A newer success outranks it: an older one is dropped after that.
        let third = lsp.published_files.begin_compile();
        let fourth = lsp.published_files.begin_compile();
        assert!(
            lsp.publish_diagnostics(fourth, compile_function_project(&root))
                .await
        );
        assert!(
            !lsp.publish_diagnostics(third, compile_function_project(&root))
                .await
        );
    }

    /// E028 files are in the tracked set: a successful compile clears the
    /// squiggle a failed one put there, and an older success that finishes
    /// after the failure does not clear it while the failure still stands.
    #[tokio::test]
    async fn a_parse_error_squiggle_is_cleared_by_the_next_success() {
        use futures::StreamExt as _;
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().join("project");
        let ok = || compile_function_project(&root);
        let bad = root.join("models/bad.rocky");
        // Compile first: a `.rocky` file that does not parse fails it.
        let (first_ok, second_ok) = (ok(), ok());
        std::fs::write(&bad, "selct !!").unwrap();
        let bad_uri = Url::from_file_path(&bad).unwrap();

        let (mut service, mut socket) = LspService::new(test_lsp);
        let seen: Arc<std::sync::Mutex<Vec<serde_json::Value>>> = Arc::default();
        let sink = seen.clone();
        tokio::spawn(async move {
            while let Some(outgoing) = socket.next().await {
                if outgoing.method() == "textDocument/publishDiagnostics" {
                    sink.lock()
                        .unwrap()
                        .push(outgoing.params().cloned().unwrap_or_default());
                }
            }
        });
        // The client drops notifications until the session is initialized.
        // The root has no `models`, so there is no startup compile.
        let empty = tempfile::tempdir().unwrap();
        let empty_uri = Url::from_directory_path(empty.path()).unwrap();
        for request in [
            tower_lsp::jsonrpc::Request::build("initialize")
                .id(1)
                .params(serde_json::json!({ "capabilities": {}, "rootUri": empty_uri }))
                .finish(),
            tower_lsp::jsonrpc::Request::build("initialized")
                .params(serde_json::json!({}))
                .finish(),
        ] {
            tower::ServiceExt::ready(&mut service).await.unwrap();
            tower::Service::call(&mut service, request).await.unwrap();
        }
        let lsp = service.inner();
        let older = lsp.published_files.begin_compile();
        let failed = lsp.published_files.begin_compile();
        let newer = lsp.published_files.begin_compile();
        lsp.published_files
            .compile_failed(failed, lsp.published_files.stores())
            .await;
        RockyLsp::publish_dsl_parse_diagnostics(
            &lsp.client,
            &lsp.published_files,
            &lsp.salsa_db,
            &lsp.salsa_sources,
            &root.join("models"),
        )
        .await;
        assert!(
            lsp.published_files
                .state
                .lock()
                .await
                .parse_files
                .contains(&bad_uri)
        );

        // The broken file is already tracked from an earlier publish: the
        // older success must still leave its E028 alone.
        lsp.published_files
            .state
            .lock()
            .await
            .files
            .insert(bad_uri.clone());
        // The older success must not clear the E028 of the newer failure.
        assert!(lsp.publish_diagnostics(older, first_ok).await);
        assert!(
            lsp.published_files
                .state
                .lock()
                .await
                .parse_files
                .contains(&bad_uri)
        );
        // A success newer than the failure clears it.
        assert!(lsp.publish_diagnostics(newer, second_ok).await);
        assert!(
            lsp.published_files
                .state
                .lock()
                .await
                .parse_files
                .is_empty()
        );

        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while seen.lock().unwrap().len() < 2 && std::time::Instant::now() < deadline {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        let seen = seen.lock().unwrap();
        let for_bad: Vec<usize> = seen
            .iter()
            .filter(|p| p["uri"] == serde_json::json!(bad_uri.as_str()))
            .map(|p| p["diagnostics"].as_array().unwrap().len())
            .collect();
        assert_eq!(
            for_bad,
            vec![1, 0],
            "E028 shown, then cleared once: {seen:?}"
        );
    }

    /// The debounced `didChange` path, over the wire: a compile that fails
    /// must still refresh the `.rocky` parse diagnostics. The file on disk
    /// stays broken (so the compile keeps failing), the editor buffer is
    /// fixed, and the E028 squiggle must leave the editor.
    #[tokio::test]
    async fn a_failed_did_change_compile_refreshes_the_parse_diagnostics() {
        use futures::StreamExt as _;
        use tower::Service as _;
        use tower::ServiceExt as _;
        use tower_lsp::jsonrpc::Request;

        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().join("project");
        let models = root.join("models");
        std::fs::create_dir_all(&models).unwrap();
        let bad = models.join("bad.rocky");
        std::fs::write(&bad, "selct !!").unwrap();
        let bad_uri = Url::from_file_path(&bad).unwrap();

        let (mut service, mut socket) = LspService::new(test_lsp);
        let seen: Arc<std::sync::Mutex<Vec<serde_json::Value>>> = Arc::default();
        let sink = seen.clone();
        tokio::spawn(async move {
            while let Some(outgoing) = socket.next().await {
                if outgoing.method() == "textDocument/publishDiagnostics" {
                    sink.lock()
                        .unwrap()
                        .push(outgoing.params().cloned().unwrap_or_default());
                }
            }
        });
        let root_uri = Url::from_directory_path(&root).unwrap();
        for request in [
            Request::build("initialize")
                .id(1)
                .params(serde_json::json!({ "capabilities": {}, "rootUri": root_uri }))
                .finish(),
            Request::build("initialized")
                .params(serde_json::json!({}))
                .finish(),
            Request::build("textDocument/didChange")
                .params(serde_json::json!({
                    "textDocument": { "uri": bad_uri, "version": 2 },
                    "contentChanges": [{ "text": "from orders" }],
                }))
                .finish(),
        ] {
            service.ready().await.unwrap().call(request).await.unwrap();
        }

        let for_bad = || -> Vec<usize> {
            seen.lock()
                .unwrap()
                .iter()
                .filter(|p| p["uri"] == serde_json::json!(bad_uri.as_str()))
                .map(|p| p["diagnostics"].as_array().unwrap().len())
                .collect()
        };
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
        while for_bad().last() != Some(&0) && std::time::Instant::now() < deadline {
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        let seq = for_bad();
        assert_eq!(
            seq.last(),
            Some(&0),
            "the fixed buffer must clear E028 after the debounced failed compile: {seq:?}"
        );
    }

    /// Both LSP compile paths read the project's `rocky.toml` through one
    /// derivation, so `mask` / `allow_unmasked` / the project `[freshness]`
    /// block cannot be present on open and absent after the first edit.
    ///
    /// The debounced `didChange` path used to build its `CompilerConfig`
    /// from `Default`, which dropped all three.
    #[test]
    fn project_compiler_inputs_reads_the_project_config() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        std::fs::write(
            root.join("rocky.toml"),
            "[adapter.wh]\ntype = \"duckdb\"\ndatabase = \":memory:\"\n\n\
             [freshness]\nexpected_lag_seconds = 900\ntime_column = \"updated_at\"\n\n\
             [classifications]\nallow_unmasked = [\"public\"]\n",
        )
        .unwrap();
        let models = root.join("models");
        std::fs::create_dir_all(&models).unwrap();

        let (_mask, allow_unmasked, freshness, unreadable) =
            RockyLsp::project_compiler_inputs(&models);
        assert_eq!(freshness.expected_lag_seconds, Some(900));
        assert_eq!(freshness.time_column.as_deref(), Some("updated_at"));
        assert_eq!(allow_unmasked, vec!["public".to_string()]);
        assert!(
            unreadable.is_none(),
            "a config that parsed is not unreadable"
        );

        // No project around the models directory is not an error.
        let bare = tempfile::tempdir().unwrap();
        let (_m, a, f, u) = RockyLsp::project_compiler_inputs(bare.path());
        assert!(a.is_empty());
        assert_eq!(f.expected_lag_seconds, None);
        assert!(
            u.is_none(),
            "an ABSENT rocky.toml is a fact about the project, not a read failure; \
             emitting W013 here would squiggle every bare models directory"
        );
    }

    /// The wire, not the value.
    ///
    /// `project_compiler_inputs` returning a reason is useless unless somebody
    /// publishes it, and the two call sites are inside `recompile` and inside
    /// the debounced `did_change` task — one behind a live LSP client, the
    /// other behind a 300 ms sleep in a spawned task. Neither is reachable
    /// from a unit test, so deleting both publish calls would leave every
    /// other test in this file green while the editor went back to silence:
    /// exactly the "coded but not wired" shape this fix is about.
    ///
    /// So the source is the assertion. Every call to `project_compiler_inputs`
    /// must be followed by a `publish_project_config_diagnostic` call — the
    /// counts must match, and neither may be zero.
    ///
    /// What this does NOT prove, stated so nobody leans on it further than it
    /// reaches: it counts text. It cannot tell that the reason passed to the
    /// publisher is the one that call site computed, only that a publish
    /// happens for every derivation. The value half is covered by
    /// [`an_unparseable_project_config_reports_a_reason_instead_of_going_quiet`];
    /// the end-to-end pairing is covered by neither and would need a live LSP
    /// client.
    #[test]
    fn every_project_config_read_publishes_its_verdict() {
        let source = include_str!("lsp.rs");
        // Strip comments and the test module, so prose naming either symbol
        // (this doc comment included) cannot inflate a count.
        let code_end = source
            .find("\nmod tests {")
            .or_else(|| source.find("\n    mod tests {"))
            .unwrap_or(source.len());
        let code: String = source[..code_end]
            .lines()
            .filter(|l| !l.trim_start().starts_with("//!") && !l.trim_start().starts_with("///"))
            .filter(|l| !l.trim_start().starts_with("//"))
            .collect::<Vec<_>>()
            .join("\n");

        let reads = code.matches("Self::project_compiler_inputs(").count();
        let publishes = code
            .matches("Self::publish_project_config_diagnostic(")
            .count();

        assert!(
            reads > 0,
            "the project config must still be read somewhere; if this hits zero the \
             search string is stale, not the code"
        );
        assert_eq!(
            reads, publishes,
            "every read of the project config must publish its verdict. {reads} call(s) \
             to project_compiler_inputs but {publishes} call(s) to \
             publish_project_config_diagnostic — a read without a publish is a config \
             error that vanishes, which is the defect #1625 fixes"
        );
    }

    /// The case #1625 is about: `rocky.toml` is present and unparseable.
    ///
    /// Before, `.ok()` collapsed this into the same empty defaults as "no
    /// project", so the editor silently stopped running W004 and W005 and
    /// looked like a project that declares neither. The reason now comes
    /// back so the LSP can squiggle the file, and the compiler inputs stay
    /// empty so the editor keeps type-checking.
    #[test]
    fn an_unparseable_project_config_reports_a_reason_instead_of_going_quiet() {
        let root = tempfile::tempdir().unwrap();
        std::fs::write(
            root.path().join("rocky.toml"),
            "[adapter.wh]\ntype = \"duckdb\"\nthis is not toml at all",
        )
        .unwrap();
        let models = root.path().join("models");
        std::fs::create_dir_all(&models).unwrap();

        let (mask, allow_unmasked, freshness, unreadable) =
            RockyLsp::project_compiler_inputs(&models);

        let reason = unreadable.expect(
            "a present-but-unparseable rocky.toml must report WHY it is silent; \
             returning None would be indistinguishable from a project with no config",
        );
        assert!(
            reason.contains("rocky.toml"),
            "the reason must name the file the user has to fix, got: {reason}"
        );

        // Still compiles. The editor does not go blank on a broken config.
        assert!(mask.is_empty());
        assert!(allow_unmasked.is_empty());
        assert_eq!(freshness.expected_lag_seconds, None);
    }

    fn make_graph() -> SemanticGraph {
        let mut models = IndexMap::new();
        models.insert(
            "source_table".to_string(),
            ModelSchema {
                columns: vec![
                    ColumnDef {
                        name: "id".to_string(),
                    },
                    ColumnDef {
                        name: "name".to_string(),
                    },
                ],
                has_star: false,
                unresolved_projections: 0,
                star_columns_complete: false,
                lineage_gaps: Some(Vec::new()),
                surrogate_key_repeats: Vec::new(),
                exact_names: false,
                name_quoting: Default::default(),
                upstream: vec![],
                downstream: vec!["staging".to_string()],
                intent: None,
                reads: None,
                possible_reads: Default::default(),
            },
        );
        models.insert(
            "staging".to_string(),
            ModelSchema {
                columns: vec![
                    ColumnDef {
                        name: "id".to_string(),
                    },
                    ColumnDef {
                        name: "name".to_string(),
                    },
                ],
                has_star: false,
                unresolved_projections: 0,
                star_columns_complete: false,
                lineage_gaps: Some(Vec::new()),
                surrogate_key_repeats: Vec::new(),
                exact_names: false,
                name_quoting: Default::default(),
                upstream: vec!["source_table".to_string()],
                downstream: vec!["mart".to_string()],
                intent: None,
                reads: None,
                possible_reads: Default::default(),
            },
        );
        models.insert(
            "mart".to_string(),
            ModelSchema {
                columns: vec![ColumnDef {
                    name: "id".to_string(),
                }],
                has_star: false,
                unresolved_projections: 0,
                star_columns_complete: false,
                lineage_gaps: Some(Vec::new()),
                surrogate_key_repeats: Vec::new(),
                exact_names: false,
                name_quoting: Default::default(),
                upstream: vec!["staging".to_string()],
                downstream: vec![],
                intent: None,
                reads: None,
                possible_reads: Default::default(),
            },
        );

        let edges = vec![
            LineageEdge {
                source: QualifiedColumn {
                    model: Arc::from("source_table"),
                    column: Arc::from("id"),
                },
                target: QualifiedColumn {
                    model: Arc::from("staging"),
                    column: Arc::from("id"),
                },
                transform: TransformKind::Direct,
            },
            LineageEdge {
                source: QualifiedColumn {
                    model: Arc::from("source_table"),
                    column: Arc::from("name"),
                },
                target: QualifiedColumn {
                    model: Arc::from("staging"),
                    column: Arc::from("name"),
                },
                transform: TransformKind::Direct,
            },
            LineageEdge {
                source: QualifiedColumn {
                    model: Arc::from("staging"),
                    column: Arc::from("id"),
                },
                target: QualifiedColumn {
                    model: Arc::from("mart"),
                    column: Arc::from("id"),
                },
                transform: TransformKind::Cast,
            },
        ];

        SemanticGraph::new(models, edges)
    }

    #[test]
    fn test_column_hover_with_upstream_and_downstream() {
        let graph = make_graph();
        let col = TypedColumn {
            name: "id".to_string(),
            data_type: RockyType::Int64,
            nullable: false,
        };

        let md = build_column_hover_markdown(&col, "staging", &graph);

        // Type header
        assert!(md.contains("**Column:** `staging.id` : `Int64`"));
        // Upstream section
        assert!(md.contains("**Upstream sources:**"));
        assert!(md.contains("`source_table.id`"));
        // Downstream section
        assert!(md.contains("**Downstream consumers:**"));
        assert!(md.contains("`mart.id`"));
    }

    #[test]
    fn test_column_hover_leaf_model_no_downstream() {
        let graph = make_graph();
        let col = TypedColumn {
            name: "id".to_string(),
            data_type: RockyType::Int64,
            nullable: false,
        };

        let md = build_column_hover_markdown(&col, "mart", &graph);

        assert!(md.contains("**Column:** `mart.id` : `Int64`"));
        // Has upstream
        assert!(md.contains("**Upstream sources:**"));
        assert!(md.contains("`staging.id`"));
        // No downstream
        assert!(!md.contains("**Downstream consumers:**"));
    }

    #[test]
    fn test_column_hover_source_no_upstream() {
        let graph = make_graph();
        let col = TypedColumn {
            name: "id".to_string(),
            data_type: RockyType::Int64,
            nullable: true,
        };

        let md = build_column_hover_markdown(&col, "source_table", &graph);

        assert!(md.contains("**Column:** `source_table.id` : `Int64?`"));
        // No upstream
        assert!(!md.contains("**Upstream sources:**"));
        // Has downstream
        assert!(md.contains("**Downstream consumers:**"));
        assert!(md.contains("`staging.id`"));
    }

    #[test]
    fn test_column_hover_nullable_marker() {
        let graph = make_graph();
        let col = TypedColumn {
            name: "name".to_string(),
            data_type: RockyType::String,
            nullable: true,
        };

        let md = build_column_hover_markdown(&col, "staging", &graph);
        assert!(md.contains("`String?`"));
    }

    #[test]
    fn test_column_hover_transform_kind_shown() {
        let graph = make_graph();
        let col = TypedColumn {
            name: "id".to_string(),
            data_type: RockyType::Int64,
            nullable: false,
        };

        let md = build_column_hover_markdown(&col, "mart", &graph);
        // The edge from staging -> mart is a Cast transform
        assert!(md.contains("(cast)"));
    }

    // ── Folding range tests ────────────────────────────────────────────

    #[test]
    fn test_rocky_folding_brace_blocks() {
        let input = "from orders\ngroup customer_id {\n    total: sum(amount)\n}\n";
        let ranges = compute_folding_ranges(input, "rocky");
        assert_eq!(ranges.len(), 1);
        assert_eq!(ranges[0].start_line, 1);
        assert_eq!(ranges[0].end_line, 3);
    }

    #[test]
    fn test_rocky_folding_nested_braces() {
        let input = "derive {\n    a: 1,\n    b: match {\n        true => 2\n    }\n}\n";
        let ranges = compute_folding_ranges(input, "rocky");
        // Two folding ranges: outer derive{} and inner match{}
        assert_eq!(ranges.len(), 2);
        // Inner match block
        let inner = ranges.iter().find(|r| r.start_line == 2).unwrap();
        assert_eq!(inner.end_line, 4);
        // Outer derive block
        let outer = ranges.iter().find(|r| r.start_line == 0).unwrap();
        assert_eq!(outer.end_line, 5);
    }

    #[test]
    fn test_rocky_folding_comment_groups() {
        let input = "-- comment 1\n-- comment 2\n-- comment 3\nfrom orders\n";
        let ranges = compute_folding_ranges(input, "rocky");
        let comment_ranges: Vec<_> = ranges
            .iter()
            .filter(|r| r.kind == Some(FoldingRangeKind::Comment))
            .collect();
        assert_eq!(comment_ranges.len(), 1);
        assert_eq!(comment_ranges[0].start_line, 0);
        assert_eq!(comment_ranges[0].end_line, 2);
    }

    #[test]
    fn test_sql_folding_case_end() {
        let input = "SELECT\n    CASE\n        WHEN x > 0 THEN 'pos'\n        ELSE 'neg'\n    END AS label\nFROM t\n";
        let ranges = compute_folding_ranges(input, "sql");
        let case_ranges: Vec<_> = ranges
            .iter()
            .filter(|r| r.kind == Some(FoldingRangeKind::Region))
            .collect();
        assert!(!case_ranges.is_empty());
        let case_range = case_ranges.iter().find(|r| r.start_line == 1).unwrap();
        assert_eq!(case_range.end_line, 4);
    }

    #[test]
    fn test_sql_folding_block_comment() {
        let input = "/* This is\n   a block\n   comment */\nSELECT 1\n";
        let ranges = compute_folding_ranges(input, "sql");
        let comment_ranges: Vec<_> = ranges
            .iter()
            .filter(|r| r.kind == Some(FoldingRangeKind::Comment))
            .collect();
        assert_eq!(comment_ranges.len(), 1);
        assert_eq!(comment_ranges[0].start_line, 0);
        assert_eq!(comment_ranges[0].end_line, 2);
    }

    #[test]
    fn test_toml_folding_sections() {
        let input = "[adapter]\ntype = \"duckdb\"\npath = \"test.db\"\n\n[pipeline.main]\ntype = \"replication\"\n";
        let ranges = compute_folding_ranges(input, "toml");
        let section_ranges: Vec<_> = ranges
            .iter()
            .filter(|r| r.kind == Some(FoldingRangeKind::Region))
            .collect();
        assert_eq!(section_ranges.len(), 2);
        // First section: [adapter] from line 0
        assert_eq!(section_ranges[0].start_line, 0);
        // Second section: [pipeline.main] from line 4
        assert_eq!(section_ranges[1].start_line, 4);
    }

    #[test]
    fn test_toml_folding_comment_groups() {
        let input = "# Comment 1\n# Comment 2\n# Comment 3\n[adapter]\ntype = \"duckdb\"\n";
        let ranges = compute_folding_ranges(input, "toml");
        let comment_ranges: Vec<_> = ranges
            .iter()
            .filter(|r| r.kind == Some(FoldingRangeKind::Comment))
            .collect();
        assert_eq!(comment_ranges.len(), 1);
        assert_eq!(comment_ranges[0].start_line, 0);
        assert_eq!(comment_ranges[0].end_line, 2);
    }

    #[test]
    fn test_unknown_extension_no_folding() {
        let ranges = compute_folding_ranges("some text", "txt");
        assert!(ranges.is_empty());
    }

    // ── Document symbol tests ──────────────────────────────────────────

    #[test]
    fn test_rocky_pipeline_step_extraction() {
        let input = "from raw_orders\nwhere status != \"cancelled\"\ngroup customer_id {\n    total: sum(amount)\n}\nsort total desc\ntake 10\n";
        let steps = extract_rocky_pipeline_steps(input);
        let keywords: Vec<&str> = steps.iter().map(|s| s.keyword.as_str()).collect();
        assert_eq!(keywords, vec!["from", "where", "group", "sort", "take"]);
    }

    #[test]
    fn test_rocky_pipeline_step_detail() {
        let input = "from raw_orders\njoin customers as c on customer_id\n";
        let steps = extract_rocky_pipeline_steps(input);
        assert_eq!(steps.len(), 2);
        assert_eq!(steps[0].keyword, "from");
        assert_eq!(steps[0].detail, Some("raw_orders".to_string()));
        assert_eq!(steps[1].keyword, "join");
        assert!(steps[1].detail.as_ref().unwrap().contains("customers"));
    }

    #[test]
    fn test_rocky_pipeline_ignores_comments() {
        let input = "-- from is not a step here\nfrom orders\n";
        let steps = extract_rocky_pipeline_steps(input);
        assert_eq!(steps.len(), 1);
        assert_eq!(steps[0].keyword, "from");
    }

    #[test]
    fn test_rocky_pipeline_no_false_keyword_match() {
        // "fromage" should not match "from"
        let input = "fromage something\n";
        let steps = extract_rocky_pipeline_steps(input);
        assert!(steps.is_empty());
    }

    // ── URI extension helper tests ─────────────────────────────────────

    #[test]
    fn test_uri_extension() {
        assert_eq!(uri_extension("file:///path/to/file.rocky"), "rocky");
        assert_eq!(uri_extension("file:///path/to/file.sql"), "sql");
        assert_eq!(uri_extension("file:///path/to/file.toml"), "toml");
        assert_eq!(uri_extension("file:///no-extension"), "");
    }

    /// #2695: model `orders` writes `orders_v2` from `raw.ord_src`; the
    /// warehouse also has a source table `orders`. `src_reader` reads
    /// `orders` (the source) and declares the model; `model_reader` reads
    /// `orders_v2` (the model).
    fn compile_orders_beside_a_source(dir: &std::path::Path) -> CompileResult {
        let write = |name: &str, table: &str, sql: &str, extra: &str| {
            std::fs::write(
                dir.join(format!("{name}.toml")),
                format!(
                    "name = \"{name}\"\n{extra}\n[target]\ncatalog = \"warehouse\"\n\
                     schema = \"main\"\ntable = \"{table}\"\n"
                ),
            )
            .unwrap();
            std::fs::write(dir.join(format!("{name}.sql")), sql).unwrap();
        };
        write(
            "orders",
            "orders_v2",
            "SELECT CAST(id AS VARCHAR) AS id FROM raw.ord_src",
            "",
        );
        write(
            "src_reader",
            "src_reader",
            "SELECT id FROM orders",
            "depends_on = [\"orders\"]",
        );
        write(
            "model_reader",
            "model_reader",
            "SELECT id FROM orders_v2",
            "",
        );
        rocky_compiler::compile::compile(&CompilerConfig {
            models_dir: dir.to_path_buf(),
            source_schemas: std::collections::HashMap::from([(
                "orders".to_string(),
                vec![rocky_compiler::types::TypedColumn {
                    name: "source_id".to_string(),
                    data_type: rocky_compiler::types::RockyType::Int64,
                    nullable: false,
                }],
            )]),
            ..Default::default()
        })
        .expect("compile")
    }

    /// #2695: `orders.` in `src_reader` completes the source table's columns,
    /// not model `orders`'s; `orders_v2.` in `model_reader` completes the
    /// model's. Outside a model's file the name is looked up as before.
    #[test]
    fn a_qualified_column_completion_offers_what_the_read_reaches() {
        let dir = tempfile::tempdir().unwrap();
        let result = compile_orders_beside_a_source(dir.path());
        let items = |reader: Option<&str>, qualifier: &str| -> Vec<(String, String)> {
            column_reference_items(&result, reader, qualifier)
                .into_iter()
                .map(|i| (i.label, i.detail.unwrap_or_default()))
                .collect()
        };
        let pair = |label: &str, detail: &str| vec![(label.to_string(), detail.to_string())];
        assert_eq!(
            items(Some("src_reader"), "orders"),
            pair("source_id", "column from table orders")
        );
        assert_eq!(
            items(Some("model_reader"), "orders_v2"),
            pair("id", "column from orders")
        );
        assert_eq!(items(None, "orders"), pair("id", "column from orders"));
    }

    // ── Completion: pipeline step keywords (#1800) ───────────────────────

    /// Every entry in `ROCKY_STEP_KEYWORDS` must have its own detail, not
    /// the generic `rocky_step_keyword_detail` fallback. Without this, an
    /// 11th keyword added to the list without a matching `match` arm would
    /// compile, ship a generic "Rocky pipeline step" detail, and nothing
    /// would fail — this test is what turns that into a CI failure instead.
    #[test]
    fn every_step_keyword_has_its_own_detail() {
        const GENERIC_FALLBACK: &str = "Rocky pipeline step";
        for &keyword in ROCKY_STEP_KEYWORDS {
            let detail = rocky_step_keyword_detail(keyword);
            assert_ne!(
                detail, GENERIC_FALLBACK,
                "{keyword} has no specific detail in rocky_step_keyword_detail; \
                 add a match arm for it"
            );
        }
    }

    /// Drives `textDocument/completion` over the real JSON-RPC service
    /// (same harness as `a_failed_startup_compile_reaches_the_editor_as_an_error_message`
    /// above), so what's observed is what an editor receives. Writes an
    /// empty document at `root/<file_name>` and requests completion at
    /// (0, 0) — the "no other context" position `get_completion_context`
    /// resolves to `CompletionContext::Unknown`. Returns the raw response
    /// items so callers can assert on `label` and `kind`.
    async fn completion_items(
        service: &mut LspService<RockyLsp>,
        root: &std::path::Path,
        file_name: &str,
    ) -> Vec<serde_json::Value> {
        use tower::Service as _;
        use tower::ServiceExt as _;
        use tower_lsp::jsonrpc::Request;

        let path = root.join(file_name);
        std::fs::write(&path, "").unwrap();
        let uri = Url::from_file_path(&path).unwrap();
        // The server keys completion behavior off the URI extension, not
        // `languageId` — but an editor sends the language that matches the
        // file it opened, so the fixture should too.
        let language_id = if file_name.ends_with(".rocky") {
            "rocky"
        } else {
            "sql"
        };

        let did_open = Request::build("textDocument/didOpen")
            .params(serde_json::json!({
                "textDocument": {
                    "uri": uri,
                    "languageId": language_id,
                    "version": 1,
                    "text": "",
                }
            }))
            .finish();
        service
            .ready()
            .await
            .unwrap()
            .call(did_open)
            .await
            .expect("didOpen is a notification");

        let completion = Request::build("textDocument/completion")
            .id(2)
            .params(serde_json::json!({
                "textDocument": { "uri": uri },
                "position": { "line": 0, "character": 0 },
            }))
            .finish();
        let response = service
            .ready()
            .await
            .unwrap()
            .call(completion)
            .await
            .expect("completion answers")
            .expect("completion is a request, not a notification");
        let result = response.result().cloned().unwrap_or_else(|| {
            panic!("completion request failed: {:?}", response.error());
        });
        serde_json::from_value(result).expect("completion result is an item array")
    }

    /// `label` values from [`completion_items`], for the common "is this
    /// keyword offered" assertions.
    async fn completion_labels(
        service: &mut LspService<RockyLsp>,
        root: &std::path::Path,
        file_name: &str,
    ) -> Vec<String> {
        completion_items(service, root, file_name)
            .await
            .into_iter()
            .filter_map(|item| {
                item.get("label")
                    .and_then(|l| l.as_str())
                    .map(str::to_string)
            })
            .collect()
    }

    /// `.rocky` files get all ten pipeline step keywords, each with
    /// `kind: KEYWORD`, in the fallback completion context. `.sql` files —
    /// served by this same LSP, since `editors/vscode/src/lspClient.ts`
    /// registers both languages — must not, since `derive`/`take`/etc.
    /// aren't legal SQL. `COUNT` (a `SQL_FUNCTIONS` entry) staying present
    /// in both proves the new branch is additive, not a replacement.
    #[tokio::test]
    async fn completion_offers_step_keywords_only_in_rocky_files() {
        use tower::Service as _;
        use tower::ServiceExt as _;
        use tower_lsp::jsonrpc::Request;

        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();

        let (mut service, _socket) = LspService::new(|client| RockyLsp {
            client,
            compile_result: Arc::new(RwLock::new(None)),
            models_dir: Arc::new(RwLock::new(None)),
            documents: Arc::new(RwLock::new(HashMap::new())),
            recompile_pending: Arc::new(PendingRecompile::default()),
            init_done: Arc::new(AtomicBool::new(false)),
            init_notify: Arc::new(Notify::new()),
            semantic_tokens_cache: Arc::new(RwLock::new(HashMap::new())),
            schema_cache_throttle: SchemaCacheThrottle::new(),
            config_diagnostic_published: Arc::new(AtomicBool::new(false)),
            published_files: Arc::default(),
            salsa_db: Arc::new(Mutex::new(RockyDatabase::default())),
            salsa_sources: Arc::new(RwLock::new(HashMap::new())),
            cast_targets: Arc::default(),
            watch_registration: Arc::default(),
        });

        let root_uri = Url::from_directory_path(root).unwrap();
        let initialize = Request::build("initialize")
            .id(1)
            .params(serde_json::json!({ "capabilities": {}, "rootUri": root_uri }))
            .finish();
        service
            .ready()
            .await
            .unwrap()
            .call(initialize)
            .await
            .expect("initialize answers");
        let initialized = Request::build("initialized")
            .params(serde_json::json!({}))
            .finish();
        service
            .ready()
            .await
            .unwrap()
            .call(initialized)
            .await
            .expect("initialized is a notification");

        let rocky_items = completion_items(&mut service, root, "pipeline.rocky").await;
        let rocky_labels: Vec<String> = rocky_items
            .iter()
            .filter_map(|item| item.get("label").and_then(|l| l.as_str()))
            .map(str::to_string)
            .collect();
        for &keyword in ROCKY_STEP_KEYWORDS {
            assert!(
                rocky_labels.contains(&keyword.to_string()),
                "expected {keyword} among .rocky completions, got {rocky_labels:?}"
            );
        }
        assert!(
            rocky_labels.contains(&"COUNT".to_string()),
            "existing SQL_FUNCTIONS completions must be unaffected: {rocky_labels:?}"
        );
        // `CompletionItemKind::KEYWORD` is wire value 14 (lsp-types).
        let derive_kind = rocky_items
            .iter()
            .find(|item| item.get("label").and_then(|l| l.as_str()) == Some("derive"))
            .and_then(|item| item.get("kind").and_then(serde_json::Value::as_i64))
            .expect("derive completion item has a kind");
        assert_eq!(
            derive_kind, 14,
            "pipeline step keywords must be kind KEYWORD"
        );

        let sql_labels = completion_labels(&mut service, root, "pipeline.sql").await;
        for &keyword in ROCKY_STEP_KEYWORDS {
            assert!(
                !sql_labels.contains(&keyword.to_string()),
                "{keyword} must not be offered in a .sql file: {sql_labels:?}"
            );
        }
        assert!(
            sql_labels.contains(&"COUNT".to_string()),
            "SQL completions must still work in .sql files: {sql_labels:?}"
        );
    }

    // ── Formatting tests ───────────────────────────────────────────────

    #[test]
    fn test_format_rocky_via_lang() {
        let input = "  from orders   \n  where true  \n";
        let formatted = rocky_lang::fmt::format_rocky(input, "    ");
        assert_eq!(formatted, "from orders\nwhere true\n");
    }

    // -- format helpers -------------------------------------------------------

    #[test]
    fn test_format_number_small() {
        assert_eq!(format_number(0), "0");
        assert_eq!(format_number(42), "42");
        assert_eq!(format_number(999), "999");
    }

    #[test]
    fn test_format_number_thousands() {
        assert_eq!(format_number(1_000), "1,000");
        assert_eq!(format_number(10_000), "10,000");
        assert_eq!(format_number(1_000_000), "1,000,000");
    }

    #[test]
    fn test_format_bytes_units() {
        assert_eq!(format_bytes(0), "0 B");
        assert_eq!(format_bytes(512), "512 B");
        assert_eq!(format_bytes(1_024), "1.0 KB");
        assert_eq!(format_bytes(1_048_576), "1.0 MB");
        assert_eq!(format_bytes(1_073_741_824), "1.00 GB");
    }

    #[test]
    fn filter_tokens_to_range_keeps_only_inside_tokens() {
        // 4 tokens: line 0 col 0, line 2 col 5, line 5 col 10, line 9 col 2.
        let tokens = vec![(0, 0, 3, 0), (2, 5, 4, 1), (5, 10, 2, 0), (9, 2, 6, 1)];

        // Range covering lines 2..=5 inclusive — the middle two tokens.
        let range = Range::new(Position::new(2, 0), Position::new(5, 20));
        let filtered = filter_tokens_to_range(&tokens, &range);
        assert_eq!(filtered, vec![(2, 5, 4, 1), (5, 10, 2, 0)]);

        // Range tighter than any token — empty.
        let none = Range::new(Position::new(3, 0), Position::new(4, 0));
        assert!(filter_tokens_to_range(&tokens, &none).is_empty());

        // Range covering everything — identity.
        let all = Range::new(Position::new(0, 0), Position::new(100, 100));
        assert_eq!(filter_tokens_to_range(&tokens, &all), tokens);
    }

    #[test]
    fn delta_encode_semantic_tokens_matches_protocol() {
        // Two tokens on the same line: deltas (line=0, start=3→3 ; line=0, start=5→2).
        // One token on a later line: (line=2, start=10) → deltas reset start to col.
        let tokens = vec![(0, 3, 2, 0), (0, 5, 1, 1), (2, 10, 4, 0)];
        let encoded = delta_encode_semantic_tokens(&tokens);
        assert_eq!(encoded.len(), 3);
        assert_eq!(encoded[0].delta_line, 0);
        assert_eq!(encoded[0].delta_start, 3);
        assert_eq!(encoded[1].delta_line, 0);
        assert_eq!(encoded[1].delta_start, 2);
        assert_eq!(encoded[2].delta_line, 2);
        assert_eq!(encoded[2].delta_start, 10);
    }

    // ---- LSP schema-cache loader ----

    /// LSP must honour `[cache.schemas] enabled = false` from
    /// `<root>/rocky.toml` and NOT read cache entries even when the
    /// state file exists and is populated.
    #[tokio::test]
    async fn lsp_loader_respects_cache_disabled_in_config() {
        use rocky_core::schema_cache::{SchemaCacheEntry, StoredColumn, schema_cache_key};
        use rocky_core::state::StateStore;
        use std::fs;
        use tempfile::TempDir;

        let tmp = TempDir::new().unwrap();
        let root = tmp.path();
        let models_dir = root.join("models");
        fs::create_dir_all(&models_dir).unwrap();
        // Seed the cache so we'd get a hit if the loader didn't respect
        // the disabled flag.
        let state_path = models_dir.join(".rocky-state.redb");
        {
            let store = StateStore::open(&state_path).unwrap();
            let key = schema_cache_key("cat", "staging", "orders");
            store
                .write_schema_cache_entry(
                    &key,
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

        // Write a rocky.toml at the project root with cache disabled.
        fs::write(
            root.join("rocky.toml"),
            "[adapter]\n\
             type = \"duckdb\"\n\
             path = \":memory:\"\n\
             \n\
             [cache.schemas]\n\
             enabled = false\n",
        )
        .unwrap();

        let throttle = SchemaCacheThrottle::new();
        let map = RockyLsp::load_cached_source_schemas(&models_dir, &throttle, "file:///x").await;
        assert!(
            map.is_empty(),
            "LSP must honour `[cache.schemas] enabled = false`; got {map:?}"
        );
    }

    /// Zero-config project (no rocky.toml) falls back to defaults
    /// (`enabled = true`, 24h TTL) — keeps the CLI/LSP parity.
    #[tokio::test]
    async fn lsp_loader_falls_back_to_defaults_without_rocky_toml() {
        use rocky_core::schema_cache::{SchemaCacheEntry, StoredColumn, schema_cache_key};
        use rocky_core::state::StateStore;
        use std::fs;
        use tempfile::TempDir;

        let tmp = TempDir::new().unwrap();
        let root = tmp.path();
        let models_dir = root.join("models");
        fs::create_dir_all(&models_dir).unwrap();
        let state_path = models_dir.join(".rocky-state.redb");
        {
            let store = StateStore::open(&state_path).unwrap();
            let key = schema_cache_key("cat", "staging", "orders");
            store
                .write_schema_cache_entry(
                    &key,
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
        // No rocky.toml — loader should use defaults (enabled).

        let throttle = SchemaCacheThrottle::new();
        let map = RockyLsp::load_cached_source_schemas(&models_dir, &throttle, "file:///y").await;
        assert_eq!(map.len(), 1, "zero-config default should be enabled");
        assert!(map.contains_key("staging.orders"));
    }

    /// Missing state file -> empty map and no side-effect file creation.
    #[tokio::test]
    async fn lsp_loader_cold_cache_does_not_create_state_file() {
        use std::fs;
        use tempfile::TempDir;

        let tmp = TempDir::new().unwrap();
        let models_dir = tmp.path().join("models");
        fs::create_dir_all(&models_dir).unwrap();

        let state_path = models_dir.join(".rocky-state.redb");
        assert!(!state_path.exists());

        let throttle = SchemaCacheThrottle::new();
        let map = RockyLsp::load_cached_source_schemas(&models_dir, &throttle, "file:///z").await;
        assert!(map.is_empty());
        assert!(
            !state_path.exists(),
            "LSP loader must not create state.redb as a side effect"
        );
    }

    // ── Contract quick-fix tests (E010 / E013) ─────────────────────────

    /// Build a two-model fixture project on disk where `downstream.sql`
    /// drops a column that the contract requires/protects.
    ///
    /// Returns the loaded `CompileResult` plus the path to `downstream.sql`.
    fn build_contract_fixture(
        tmp: &tempfile::TempDir,
        contract_toml: &str,
    ) -> (CompileResult, std::path::PathBuf) {
        use std::fs;

        let models_dir = tmp.path().join("models");
        fs::create_dir_all(&models_dir).unwrap();

        // Upstream model: exposes `id`, `name`, `email`. We need a real FROM
        // clause for sqlparser-based lineage extraction to register the
        // projection columns on the model schema.
        fs::write(
            models_dir.join("upstream.sql"),
            "SELECT id, name, email FROM source.raw.users\n",
        )
        .unwrap();
        fs::write(
            models_dir.join("upstream.toml"),
            "name = \"upstream\"\n\
             [strategy]\n\
             type = \"full_refresh\"\n\
             [target]\n\
             catalog = \"warehouse\"\n\
             schema = \"raw\"\n\
             table = \"upstream\"\n",
        )
        .unwrap();

        // Downstream model: drops `email`.
        let downstream_sql = "SELECT id, name FROM upstream\n";
        let downstream_path = models_dir.join("downstream.sql");
        fs::write(&downstream_path, downstream_sql).unwrap();
        fs::write(
            models_dir.join("downstream.toml"),
            "name = \"downstream\"\n\
             depends_on = [\"upstream\"]\n\
             [strategy]\n\
             type = \"full_refresh\"\n\
             [target]\n\
             catalog = \"warehouse\"\n\
             schema = \"gold\"\n\
             table = \"downstream\"\n",
        )
        .unwrap();
        fs::write(models_dir.join("downstream.contract.toml"), contract_toml).unwrap();

        let config = rocky_compiler::compile::CompilerConfig {
            models_dir: models_dir.clone(),
            contracts_dir: None,
            source_schemas: HashMap::new(),
            ..Default::default()
        };
        let result = rocky_compiler::compile::compile(&config).unwrap();
        (result, downstream_path)
    }

    fn diag_message(result: &CompileResult, code: &str) -> String {
        result
            .diagnostics
            .iter()
            .find(|d| &*d.code == code)
            .unwrap_or_else(|| panic!("expected a {code} diagnostic"))
            .message
            .to_string()
    }

    #[test]
    fn test_contract_quickfix_e010_appends_required_column() {
        let tmp = tempfile::TempDir::new().unwrap();
        let (result, _) = build_contract_fixture(&tmp, "[rules]\nrequired = [\"email\"]\n");

        let msg = diag_message(&result, "E010");
        let model = result.project.model("downstream").unwrap();
        let (edit, title) = build_contract_quickfix("E010", &msg, model, &model.sql, &result)
            .expect("E010 should produce a quick-fix when the column lives upstream");

        assert_eq!(edit.new_text, ", email");
        assert_eq!(title, "Add required column 'email' to projection");
        // `SELECT id, name FROM upstream` — projection ends at column 14 (1-based)
        // on line 1. Convert to 0-based for the LSP `Position`.
        assert_eq!(edit.range.start, edit.range.end, "edit must be zero-width");
        assert_eq!(
            apply_edit("SELECT id, name FROM upstream", &edit),
            "SELECT id, name, email FROM upstream"
        );
    }

    /// Apply a zero-width edit the way an LSP client does: `character` counts
    /// UTF-16 units.
    fn apply_edit(text: &str, edit: &TextEdit) -> String {
        let mut lines: Vec<String> = text.split('\n').map(String::from).collect();
        let line = &mut lines[edit.range.start.line as usize];
        let mut units = 0;
        let offset = line
            .char_indices()
            .find(|(_, c)| {
                let here = units >= edit.range.start.character;
                units += c.len_utf16() as u32;
                here
            })
            .map_or(line.len(), |(i, _)| i);
        line.insert_str(offset, &edit.new_text);
        lines.join("\n")
    }

    /// The column goes after the whole last item, whatever its shape, and
    /// `|` marks that place.
    #[test]
    fn test_contract_quickfix_inserts_after_the_whole_last_item() {
        let tmp = tempfile::TempDir::new().unwrap();
        let (result, _) = build_contract_fixture(&tmp, "[rules]\nrequired = [\"email\"]\n");
        let msg = diag_message(&result, "E010");
        let mut model = result.project.model("downstream").unwrap().clone();

        for marked in [
            "SELECT id, name AS n| FROM upstream",
            "SELECT id, COUNT(*)| FROM upstream",
            "SELECT id, COUNT(*) OVER (PARTITION BY id)| FROM upstream",
            "SELECT CAST(id AS INT)| FROM upstream",
            "SELECT id::INT| FROM upstream",
            "SELECT id IS NULL| FROM upstream",
            "SELECT id IN (1, 2)| FROM upstream",
            "SELECT TRIM(name)| FROM upstream",
            "SELECT (id + 1)| FROM upstream",
            "SELECT id IS DISTINCT FROM 1| FROM upstream",
            "SELECT id,\n    name|\nFROM upstream",
            "SELECT id, name| -- keep\nFROM upstream",
            "SELECT id, name| /* FROM */ FROM upstream",
            "SELECT id, 'é😀'| FROM upstream",
            "WITH c AS (SELECT id FROM upstream) SELECT id| FROM c",
            "SELECT id|",
        ] {
            model.sql = marked.replace('|', "");
            let (edit, _) = build_contract_quickfix("E010", &msg, &model, &model.sql, &result)
                .unwrap_or_else(|| panic!("no quick-fix for `{marked}`"));
            assert_eq!(
                apply_edit(&model.sql, &edit),
                marked.replace('|', ", email")
            );
        }
    }

    /// The edit is placed in the editor's text, which the loader trims and
    /// strips of frontmatter to get `model.sql` (#3014). `|` marks the place.
    #[test]
    fn test_contract_quickfix_position_is_in_the_open_document() {
        let tmp = tempfile::TempDir::new().unwrap();
        let (result, _) = build_contract_fixture(&tmp, "[rules]\nrequired = [\"email\"]\n");
        let msg = diag_message(&result, "E010");
        let mut model = result.project.model("downstream").unwrap().clone();

        for marked in [
            "\n\n  SELECT id, name| FROM upstream\n",
            "\r\n\r\nSELECT id,\r\n    name|\r\nFROM upstream\r\n",
            "---toml\nname = \"downstream\"\n---\nSELECT id, name| FROM upstream\n",
            "\n---toml\nname = \"é😀\"\n---\n\nSELECT id,\n    name|\nFROM upstream",
            "---toml\nname = \"downstream\"\n--- SELECT 'é😀' AS x, name| FROM upstream",
        ] {
            let document = marked.replace('|', "");
            model.sql = match rocky_core::models::split_frontmatter(&document) {
                Some((_, sql)) => sql.to_string(),
                None => document.trim().to_string(),
            };
            let (edit, _) = build_contract_quickfix("E010", &msg, &model, &document, &result)
                .unwrap_or_else(|| panic!("no quick-fix for `{marked}`"));
            assert_eq!(apply_edit(&document, &edit), marked.replace('|', ", email"));
        }
    }

    /// Where the compiled SQL is not the text in the editor, there is no place
    /// to put the edit, and no AI rewrite of the compiled text either.
    #[test]
    fn test_contract_fixes_skipped_when_document_differs() {
        let tmp = tempfile::TempDir::new().unwrap();
        let (result, _) = build_contract_fixture(&tmp, "[rules]\nrequired = [\"email\"]\n");
        let msg = diag_message(&result, "E010");
        let mut model = result.project.model("downstream").unwrap().clone();
        model.sql = "SELECT id, 'eu' AS region FROM upstream".to_string();
        let uri = Url::from_file_path(&model.file_path).unwrap();
        let diag = Diagnostic::default();

        // A substituted `@var()`, and a change not yet compiled.
        for document in [
            "SELECT id, @var(region, 'eu') AS region FROM upstream",
            "SELECT id, 'eu' AS region, name FROM upstream",
        ] {
            assert!(
                build_contract_quickfix("E010", &msg, &model, document, &result).is_none(),
                "{document}"
            );
            assert!(
                build_ai_contract_action("E010", &msg, &model, document, &uri, &diag).is_none(),
                "{document}"
            );
        }

        // The AI rewrite starts at the top of the file, so it also needs the
        // SQL to start there.
        for document in [
            "\nSELECT id, 'eu' AS region FROM upstream",
            "---toml\nname = \"downstream\"\n---\nSELECT id, 'eu' AS region FROM upstream",
        ] {
            assert!(
                build_ai_contract_action("E010", &msg, &model, document, &uri, &diag).is_none(),
                "{document}"
            );
        }
    }

    /// The end of the token list is not always the end of the projection. The
    /// re-parse of the edited SQL is what refuses these.
    #[test]
    fn test_contract_quickfix_skipped_when_the_edit_reads_differently() {
        let tmp = tempfile::TempDir::new().unwrap();
        let (result, _) = build_contract_fixture(&tmp, "[rules]\nrequired = [\"email\"]\n");
        let msg = diag_message(&result, "E010");
        let mut model = result.project.model("downstream").unwrap().clone();

        for sql in ["SELECT 1 AS id WHERE true", "SELECT 1 AS id ORDER BY id"] {
            model.sql = sql.to_string();
            assert!(
                build_contract_quickfix("E010", &msg, &model, sql, &result).is_none(),
                "{sql}"
            );
        }
    }

    #[test]
    fn test_contract_quickfix_e013_restores_protected_column() {
        let tmp = tempfile::TempDir::new().unwrap();
        let (result, _) = build_contract_fixture(&tmp, "[rules]\nprotected = [\"email\"]\n");

        let msg = diag_message(&result, "E013");
        let model = result.project.model("downstream").unwrap();
        let (edit, title) = build_contract_quickfix("E013", &msg, model, &model.sql, &result)
            .expect("E013 should produce a quick-fix when the column lives upstream");

        assert_eq!(edit.new_text, ", email");
        assert_eq!(title, "Restore protected column 'email'");
    }

    /// #2693: DuckDB nests comments, so `, name -- */` is a comment there and
    /// the projection ends at `id`. Read flat, the fix lands inside it and adds
    /// no column. Mutation that must turn this red: parse with
    /// `ParseDialect::UNTARGETED` in `build_contract_quickfix`.
    #[test]
    fn test_contract_quickfix_reads_comments_as_the_target_does() {
        use rocky_compiler::operand_check::{OperandDialect, TargetDialects};
        let tmp = tempfile::TempDir::new().unwrap();
        let (_, downstream) = build_contract_fixture(&tmp, "[rules]\nrequired = [\"email\"]\n");
        std::fs::write(
            &downstream,
            "SELECT id /* /* */, name -- */\n FROM upstream\n",
        )
        .unwrap();
        let result = rocky_compiler::compile::compile(&rocky_compiler::compile::CompilerConfig {
            models_dir: downstream.parent().unwrap().to_path_buf(),
            target_dialects: TargetDialects::uniform(Some(OperandDialect::DuckDb).into()),
            ..Default::default()
        })
        .unwrap();

        let msg = diag_message(&result, "E010");
        let model = result.project.model("downstream").unwrap();
        let (edit, _) = build_contract_quickfix("E010", &msg, model, &model.sql, &result).unwrap();
        let before_the_comment = Position::new(0, "SELECT id ".len() as u32);
        assert!(
            edit.range.start <= before_the_comment,
            "the edit must land before the comment: {:?}",
            edit.range.start
        );
    }

    #[test]
    fn test_contract_quickfix_skipped_when_column_not_upstream() {
        // Contract requires `customer_id`, which no upstream model exposes.
        let tmp = tempfile::TempDir::new().unwrap();
        let (result, _) = build_contract_fixture(&tmp, "[rules]\nrequired = [\"customer_id\"]\n");

        let msg = diag_message(&result, "E010");
        let model = result.project.model("downstream").unwrap();
        assert!(
            build_contract_quickfix("E010", &msg, model, &model.sql, &result).is_none(),
            "must not offer a fix when the column does not exist upstream"
        );
    }

    #[test]
    fn test_contract_quickfix_skipped_on_rocky_dsl_file() {
        // The fixture's `upstream` exposes `email`, so only the file extension
        // can stop the fix.
        let tmp = tempfile::TempDir::new().unwrap();
        let (result, _) = build_contract_fixture(&tmp, "[rules]\nrequired = [\"email\"]\n");

        let model = rocky_core::models::Model {
            drop_existing_kind: None,
            config: rocky_core::models::ModelConfig {
                name: "downstream".into(),
                depends_on: vec!["upstream".into()],
                strategy: rocky_core::models::StrategyConfig::FullRefresh,
                target: rocky_core::models::TargetConfig {
                    catalog: "warehouse".into(),
                    schema: "gold".into(),
                    table: "downstream".into(),
                },
                sources: vec![],
                adapter: None,
                intent: None,
                freshness: None,
                tests: vec![],
                format: None,
                format_options: None,
                classification: Default::default(),
                tags: Default::default(),
                governance: Default::default(),
                retention: None,
                budget: None,
                skip: None,
                name_declared: String::new(),
                target_table_declared: String::new(),
            },
            sql: "from upstream\nselect { id }\n".into(),
            file_path: "/tmp/whatever/downstream.rocky".into(),
            contract_path: None,
        };

        let msg = "required column 'email' missing from model output";
        assert!(
            build_contract_quickfix("E010", msg, &model, &model.sql, &result).is_none(),
            "must skip `.rocky` DSL files"
        );
    }

    #[test]
    fn test_contract_quickfix_skipped_on_select_star() {
        use std::fs;

        let tmp = tempfile::TempDir::new().unwrap();
        let models_dir = tmp.path().join("models");
        fs::create_dir_all(&models_dir).unwrap();

        fs::write(
            models_dir.join("upstream.sql"),
            "SELECT 1 AS id, 'a' AS email\n",
        )
        .unwrap();
        fs::write(
            models_dir.join("upstream.toml"),
            "name = \"upstream\"\n\
             [strategy]\n\
             type = \"full_refresh\"\n\
             [target]\n\
             catalog = \"warehouse\"\n\
             schema = \"raw\"\n\
             table = \"upstream\"\n",
        )
        .unwrap();

        // Downstream uses SELECT * — auto-fix can't safely append a column.
        fs::write(
            models_dir.join("downstream.sql"),
            "SELECT * FROM upstream\n",
        )
        .unwrap();
        fs::write(
            models_dir.join("downstream.toml"),
            "name = \"downstream\"\n\
             depends_on = [\"upstream\"]\n\
             [strategy]\n\
             type = \"full_refresh\"\n\
             [target]\n\
             catalog = \"warehouse\"\n\
             schema = \"gold\"\n\
             table = \"downstream\"\n",
        )
        .unwrap();
        fs::write(
            models_dir.join("downstream.contract.toml"),
            "[rules]\nrequired = [\"missing_col\"]\n",
        )
        .unwrap();

        let config = rocky_compiler::compile::CompilerConfig {
            models_dir: models_dir.clone(),
            contracts_dir: None,
            source_schemas: HashMap::new(),
            ..Default::default()
        };
        let result = rocky_compiler::compile::compile(&config).unwrap();

        // Hand-craft the message so the test isn't coupled to whether the
        // compiler emits E010 against a `SELECT *` model (which it may
        // resolve via wildcard expansion).
        let msg = "required column 'email' missing from model output";
        let model = result.project.model("downstream").unwrap();
        assert!(
            build_contract_quickfix("E010", msg, model, &model.sql, &result).is_none(),
            "must skip when the projection is a wildcard"
        );
    }

    // ── AI contract-fix code-action tests ─────────────────────────────────

    /// Synthesize a tiny `Model` with the given file-path extension. Used
    /// by the AI-helper tests so they don't have to spin up the full
    /// compile pipeline.
    fn synth_model(
        name: &str,
        sql: &str,
        file_path: &str,
        depends_on: Vec<String>,
    ) -> rocky_core::models::Model {
        rocky_core::models::Model {
            drop_existing_kind: None,
            config: rocky_core::models::ModelConfig {
                name: name.into(),
                depends_on,
                strategy: rocky_core::models::StrategyConfig::FullRefresh,
                target: rocky_core::models::TargetConfig {
                    catalog: "warehouse".into(),
                    schema: "gold".into(),
                    table: name.into(),
                },
                sources: vec![],
                adapter: None,
                intent: None,
                freshness: None,
                tests: vec![],
                format: None,
                format_options: None,
                classification: Default::default(),
                tags: Default::default(),
                governance: Default::default(),
                retention: None,
                budget: None,
                skip: None,
                name_declared: String::new(),
                target_table_declared: String::new(),
            },
            sql: sql.into(),
            file_path: file_path.into(),
            contract_path: None,
        }
    }

    fn synth_diag(code: &str, message: &str) -> Diagnostic {
        Diagnostic {
            range: Range::new(Position::new(0, 0), Position::new(0, 0)),
            severity: Some(DiagnosticSeverity::ERROR),
            code: Some(NumberOrString::String(code.into())),
            source: Some("rocky-compiler".into()),
            message: message.into(),
            ..Default::default()
        }
    }

    #[test]
    fn ai_action_emitted_for_e010_on_sql_file() {
        let model = synth_model(
            "downstream",
            "SELECT id, name FROM upstream",
            "/tmp/m/downstream.sql",
            vec!["upstream".into()],
        );
        let uri = tower_lsp::lsp_types::Url::parse("file:///tmp/m/downstream.sql").unwrap();
        let msg = "required column 'email' missing from model output";
        let diag = synth_diag("E010", msg);

        let action = build_ai_contract_action("E010", msg, &model, &model.sql, &uri, &diag)
            .expect("AI fallback must emit an action for an E010 on a `.sql` file");

        assert_eq!(
            action.title,
            "AI fix: add required column 'email' to projection"
        );
        assert!(
            action.edit.is_none(),
            "deferred action must leave `edit` for resolve to fill in"
        );
        let data = action
            .data
            .as_ref()
            .expect("data must carry resolve payload");
        let parsed: AiContractActionData =
            serde_json::from_value(data.clone()).expect("payload must round-trip");
        assert_eq!(parsed.kind, AI_CONTRACT_FIX_KIND);
        assert_eq!(parsed.diagnostic_code, "E010");
        assert_eq!(parsed.model_name, "downstream");
        assert_eq!(parsed.upstream_models, vec!["upstream".to_string()]);
    }

    /// The sibling of `ai_action_skipped_on_rocky_dsl_file`, for the OTHER
    /// `.rocky` skip. `build_contract_quickfix` had no test naming this branch
    /// at all, so when the `PathBuf` migration turned its `ends_with(".rocky")`
    /// from a substring test into a whole-component one — silently, with no
    /// compile error — the whole suite stayed green (#1730).
    ///
    /// A `.rocky` model must get no textual quick-fix: the DSL has its own
    /// auto-fix path, and appending a SQL projection column to it would emit
    /// syntactically invalid source.
    #[test]
    fn contract_quickfix_skipped_on_rocky_dsl_file() {
        // Deliberately VALID SQL in a file named `.rocky`. A DSL body would
        // fail the SQL parse further down and return `None` for that reason
        // instead, which is what made the pre-existing test — and the first
        // draft of this one — pass with the skip broken. The extension must be
        // the only thing that can produce `None` here.
        let model = synth_model(
            "downstream",
            "SELECT id FROM upstream",
            "/tmp/m/downstream.rocky",
            vec!["upstream".into()],
        );
        let tmp = tempfile::TempDir::new().unwrap();
        let (result, _) = build_contract_fixture(&tmp, "[rules]\nrequired = [\"email\"]\n");

        assert!(
            build_contract_quickfix(
                "E010",
                "required column 'email' missing from model output",
                &model,
                &model.sql,
                &result
            )
            .is_none(),
            "a .rocky model must take the DSL auto-fix path even when its body \
             happens to parse as SQL — the extension decides"
        );

        // The control: the identical case on a `.sql` model DOES produce a fix,
        // so the assertion above cannot pass because the inputs were wrong.
        let sql_model = synth_model(
            "downstream",
            "SELECT id FROM upstream",
            "/tmp/m/downstream.sql",
            vec!["upstream".into()],
        );
        assert!(
            build_contract_quickfix(
                "E010",
                "required column 'email' missing from model output",
                &sql_model,
                &sql_model.sql,
                &result
            )
            .is_some(),
            "precondition: this input yields a quick-fix on a .sql model, so \
             the skip above is about the extension and nothing else"
        );
    }

    #[test]
    fn ai_action_skipped_on_rocky_dsl_file() {
        let model = synth_model(
            "downstream",
            "from upstream\nselect { id }\n",
            "/tmp/m/downstream.rocky",
            vec!["upstream".into()],
        );
        let uri = tower_lsp::lsp_types::Url::parse("file:///tmp/m/downstream.rocky").unwrap();
        let msg = "required column 'email' missing from model output";
        let diag = synth_diag("E010", msg);

        assert!(
            build_ai_contract_action("E010", msg, &model, &model.sql, &uri, &diag).is_none(),
            "must skip `.rocky` DSL files (separate auto-fix path)"
        );
    }

    #[test]
    fn ai_action_skipped_on_unparseable_message() {
        let model = synth_model(
            "downstream",
            "SELECT id FROM upstream",
            "/tmp/m/downstream.sql",
            vec!["upstream".into()],
        );
        let uri = tower_lsp::lsp_types::Url::parse("file:///tmp/m/downstream.sql").unwrap();
        // Wrong shape — diagnostic emitter regression would land here.
        let msg = "this is not the contract diagnostic shape";
        let diag = synth_diag("E010", msg);

        assert!(
            build_ai_contract_action("E010", msg, &model, &model.sql, &uri, &diag).is_none(),
            "must skip when the diagnostic message doesn't parse"
        );
    }

    #[test]
    fn parse_contract_column_handles_e010_and_e013() {
        assert_eq!(
            parse_contract_column("E010", "required column 'email' missing from model output"),
            Some("email")
        );
        assert_eq!(
            parse_contract_column("E013", "protected column 'ssn' has been removed"),
            Some("ssn")
        );
        assert_eq!(parse_contract_column("E001", "anything"), None);
        assert_eq!(parse_contract_column("E010", "garbage"), None);
    }

    #[test]
    fn full_document_range_spans_text() {
        let r = full_document_range("SELECT 1");
        assert_eq!(r.start, Position::new(0, 0));
        assert_eq!(r.end, Position::new(0, 8));

        let r = full_document_range("SELECT 1\nFROM t\n");
        assert_eq!(r.start, Position::new(0, 0));
        // Two non-empty lines (the trailing `\n` does not count as a line
        // for `str::lines()`); end at the last byte of the second line.
        assert_eq!(r.end.line, 1);
        assert_eq!(r.end.character, "FROM t".len() as u32);

        // Empty document — guard the saturating_sub so we don't underflow.
        let r = full_document_range("");
        assert_eq!(r.start, Position::new(0, 0));
        assert_eq!(r.end, Position::new(0, 0));
    }

    #[test]
    fn render_upstream_schemas_lists_known_and_unknown() {
        let mut typed: IndexMap<String, Vec<rocky_compiler::types::TypedColumn>> = IndexMap::new();
        typed.insert(
            "upstream".into(),
            vec![rocky_compiler::types::TypedColumn {
                name: "email".into(),
                data_type: rocky_compiler::types::RockyType::String,
                nullable: true,
            }],
        );

        let block = render_upstream_schemas(&["upstream".into(), "missing".into()], &typed);
        assert!(block.contains("- upstream\n"));
        assert!(block.contains("- email"));
        assert!(block.contains("- missing (schema not available)"));
    }

    #[test]
    fn render_upstream_schemas_handles_no_upstreams() {
        let typed: IndexMap<String, Vec<rocky_compiler::types::TypedColumn>> = IndexMap::new();
        let block = render_upstream_schemas(&[], &typed);
        assert!(block.contains("no declared upstreams"));
    }

    #[test]
    fn build_contract_fix_prompt_includes_required_substrings() {
        let (system, user) = build_contract_fix_prompt(
            "downstream",
            "E010",
            "required column 'email' missing from model output",
            "email",
            "SELECT id FROM upstream",
            "- upstream\n    - id : Int\n",
        );
        assert!(system.contains("expert SQL engineer"));
        assert!(system.contains("```sql"));
        assert!(user.contains("downstream"));
        assert!(user.contains("E010"));
        assert!(user.contains("email"));
        assert!(user.contains("SELECT id FROM upstream"));
        assert!(user.contains("upstream"));
    }

    #[tokio::test]
    async fn resolve_returns_disabled_when_api_key_missing() {
        // The runtime sets this env var if it's already in the process
        // env; clear it so the disabled path fires deterministically.
        // SAFETY: tests run single-threaded inside a `#[tokio::test]`
        // current-thread runtime; nothing else is reading the env right
        // now.
        unsafe {
            std::env::remove_var(AI_API_KEY_ENV);
        }

        let data = AiContractActionData {
            kind: AI_CONTRACT_FIX_KIND.into(),
            diagnostic_code: "E010".into(),
            diagnostic_message: "required column 'email' missing from model output".into(),
            model_name: "downstream".into(),
            model_sql: "SELECT id FROM upstream".into(),
            uri: tower_lsp::lsp_types::Url::parse("file:///tmp/m/downstream.sql").unwrap(),
            upstream_models: vec!["upstream".into()],
        };
        let typed: IndexMap<String, Vec<rocky_compiler::types::TypedColumn>> = IndexMap::new();
        let outcome = resolve_ai_contract_action(
            &data,
            &typed,
            None,
            rocky_ai::residency::AiResidency::no_warehouse_data(),
            None,
        )
        .await;
        match outcome {
            AiResolveOutcome::Disabled(reason) => {
                assert!(
                    reason.contains(AI_API_KEY_ENV),
                    "disabled reason should name the missing env var, got `{reason}`"
                );
            }
            AiResolveOutcome::Edit(_) => panic!("must not produce an edit without an API key"),
        }
    }

    // ── W004 classification-tag AI arm ─────────────────────────────────────

    #[test]
    fn parse_classification_message_extracts_tag_and_column() {
        let msg = "classification tag 'pii' on column 'email' has no matching `[mask]` strategy";
        assert_eq!(parse_classification_message(msg), Some(("pii", "email")));

        let msg2 =
            "classification tag 'pii_v2' on column 'user_id' has no matching `[mask]` strategy";
        assert_eq!(
            parse_classification_message(msg2),
            Some(("pii_v2", "user_id"))
        );

        assert!(parse_classification_message("unrelated diagnostic body").is_none());
    }

    #[test]
    fn ai_classification_action_carries_payload() {
        let toml_uri = tower_lsp::lsp_types::Url::parse("file:///proj/rocky.toml").unwrap();
        let toml_text = "[adapter]\ntype = \"duckdb\"\npath = \":memory:\"\n";
        let msg = "classification tag 'pii' on column 'email' has no matching `[mask]` strategy";
        let diag = synth_diag("W004", msg);

        let action = build_ai_classification_action(msg, "users", &toml_uri, toml_text, &diag)
            .expect("AI classification arm must emit an action for a parseable W004");
        assert_eq!(action.title, "AI fix: add `[mask.pii]` block to rocky.toml");
        assert!(action.edit.is_none(), "resolve must fill in `edit`");

        let data = action
            .data
            .as_ref()
            .expect("data carries the resolve payload");
        let parsed: AiClassificationActionData =
            serde_json::from_value(data.clone()).expect("payload round-trips");
        assert_eq!(parsed.kind, AI_CLASSIFICATION_FIX_KIND);
        assert_eq!(parsed.tag, "pii");
        assert_eq!(parsed.column, "email");
        assert_eq!(parsed.model_name, "users");
        assert_eq!(parsed.rocky_toml_uri, toml_uri);
        assert_eq!(parsed.rocky_toml_text, toml_text);
    }

    #[test]
    fn ai_classification_action_skipped_on_unparseable_message() {
        let toml_uri = tower_lsp::lsp_types::Url::parse("file:///proj/rocky.toml").unwrap();
        let msg = "not a W004 shape";
        let diag = synth_diag("W004", msg);
        assert!(
            build_ai_classification_action(msg, "users", &toml_uri, "", &diag).is_none(),
            "must skip when diagnostic message doesn't parse"
        );
    }

    #[test]
    fn end_of_document_position_handles_edge_cases() {
        assert_eq!(end_of_document_position(""), Position::new(0, 0));
        assert_eq!(end_of_document_position("abc"), Position::new(0, 3));
        assert_eq!(end_of_document_position("abc\n"), Position::new(1, 0));
        assert_eq!(end_of_document_position("ab\ncde"), Position::new(1, 3));
    }

    #[test]
    fn build_classification_fix_prompt_includes_required_substrings() {
        let (system, user) = build_classification_fix_prompt(
            "pii",
            "email",
            "users",
            "[adapter]\ntype=\"duckdb\"\n",
        );
        assert!(system.contains("Rocky"));
        assert!(system.contains("```toml"));
        assert!(user.contains("pii"));
        assert!(user.contains("email"));
        assert!(user.contains("users"));
        assert!(user.contains("[adapter]"));
        assert!(user.contains("[mask.pii]"));
    }

    #[tokio::test]
    async fn resolve_classification_returns_disabled_when_api_key_missing() {
        // SAFETY: tests run single-threaded inside a `#[tokio::test]`
        // current-thread runtime; nothing else is reading the env right
        // now.
        unsafe {
            std::env::remove_var(AI_API_KEY_ENV);
        }
        let data = AiClassificationActionData {
            kind: AI_CLASSIFICATION_FIX_KIND.into(),
            tag: "pii".into(),
            column: "email".into(),
            model_name: "users".into(),
            rocky_toml_uri: tower_lsp::lsp_types::Url::parse("file:///proj/rocky.toml").unwrap(),
            rocky_toml_text: "[adapter]\ntype = \"duckdb\"\n".into(),
        };
        match resolve_ai_classification_action(
            &data,
            None,
            rocky_ai::residency::AiResidency::no_warehouse_data(),
            None,
        )
        .await
        {
            AiResolveOutcome::Disabled(reason) => assert!(
                reason.contains(AI_API_KEY_ENV),
                "disabled reason should name the missing env var, got `{reason}`"
            ),
            AiResolveOutcome::Edit(_) => panic!("must not produce an edit without an API key"),
        }
    }

    // ── `.rocky` DSL parse-error AI arm (E028) ─────────────────────────────

    #[test]
    fn ai_dsl_action_carries_payload() {
        let uri = tower_lsp::lsp_types::Url::parse("file:///tmp/m/broken.rocky").unwrap();
        let source = "from upstream\nselct { id }\n";
        let diag = synth_diag("E028", "expected `{`, found `selct`");

        let action = build_ai_dsl_action(&diag.message, source, &uri, &diag)
            .expect("AI DSL arm must emit an action on a `.rocky` URI");
        assert_eq!(
            action.title,
            "AI fix: rewrite `.rocky` pipeline to resolve parse error"
        );
        assert!(action.edit.is_none(), "resolve must fill in `edit`");

        let data = action
            .data
            .as_ref()
            .expect("data carries the resolve payload");
        let parsed: AiDslActionData =
            serde_json::from_value(data.clone()).expect("payload round-trips");
        assert_eq!(parsed.kind, AI_DSL_FIX_KIND);
        assert_eq!(parsed.uri, uri);
        assert_eq!(parsed.rocky_source, source);
        assert!(parsed.diagnostic_message.contains("selct"));
    }

    #[test]
    fn ai_dsl_action_skipped_on_sql_uri() {
        let uri = tower_lsp::lsp_types::Url::parse("file:///tmp/m/model.sql").unwrap();
        let diag = synth_diag("E028", "anything");
        assert!(
            build_ai_dsl_action("anything", "SELECT 1", &uri, &diag).is_none(),
            "must skip non-`.rocky` URIs — belt-and-braces guard"
        );
    }

    #[test]
    fn build_dsl_fix_prompt_includes_grammar_anchors() {
        let (system, user) = build_dsl_fix_prompt(
            "expected `{`, found `selct`",
            "from upstream\nselct { id }\n",
        );
        assert!(system.contains("from <model>"));
        assert!(system.contains("select { col1, col2 }"));
        assert!(system.contains("```rocky"));
        assert!(user.contains("selct"));
        assert!(user.contains("from upstream"));
    }

    #[test]
    fn lsp_range_from_parse_error_maps_offset() {
        use rocky_lang::ParseError;

        let source = "from upstream\nselct { id }\n";
        // Offset 14 = start of line 1 ('s' in `selct`).
        let err = ParseError::UnexpectedToken {
            expected: "`{`".into(),
            found: "selct".into(),
            offset: 14,
        };
        let (range, message) = lsp_range_from_parse_error(&err, source);
        assert_eq!(range.start, Position::new(1, 0));
        assert_eq!(range.end, Position::new(1, 1));
        assert!(message.contains("selct"));

        let (range, message) = lsp_range_from_parse_error(&ParseError::EmptyFile, "");
        assert_eq!(range.start, Position::new(0, 0));
        assert!(message.contains("empty file"));
    }

    #[test]
    fn byte_offset_to_position_handles_multiline() {
        let source = "abc\ndefg\nhi";
        assert_eq!(byte_offset_to_position(source, 0), Position::new(0, 0));
        assert_eq!(byte_offset_to_position(source, 4), Position::new(1, 0));
        assert_eq!(byte_offset_to_position(source, 9), Position::new(2, 0));
        let pos = byte_offset_to_position(source, 100);
        assert_eq!(pos.line, 2);
    }

    #[tokio::test]
    async fn resolve_dsl_returns_disabled_when_api_key_missing() {
        // SAFETY: tests run single-threaded inside a `#[tokio::test]`
        // current-thread runtime; nothing else is reading the env right
        // now.
        unsafe {
            std::env::remove_var(AI_API_KEY_ENV);
        }
        let data = AiDslActionData {
            kind: AI_DSL_FIX_KIND.into(),
            diagnostic_message: "expected `{`, found `selct`".into(),
            rocky_source: "from upstream\nselct { id }\n".into(),
            uri: tower_lsp::lsp_types::Url::parse("file:///tmp/m/broken.rocky").unwrap(),
        };
        match resolve_ai_dsl_action(
            &data,
            None,
            rocky_ai::residency::AiResidency::no_warehouse_data(),
            None,
        )
        .await
        {
            AiResolveOutcome::Disabled(reason) => assert!(
                reason.contains(AI_API_KEY_ENV),
                "disabled reason should name the missing env var, got `{reason}`"
            ),
            AiResolveOutcome::Edit(_) => panic!("must not produce an edit without an API key"),
        }
    }

    // ── code_action_resolve dispatch ───────────────────────────────────────

    #[test]
    fn ai_action_kinds_are_distinct() {
        // Sanity check on the dispatcher discriminators — duplicates would
        // route one arm's payload through another arm's resolver and
        // crash the LSP at runtime.
        assert_ne!(AI_CONTRACT_FIX_KIND, AI_CLASSIFICATION_FIX_KIND);
        assert_ne!(AI_CONTRACT_FIX_KIND, AI_DSL_FIX_KIND);
        assert_ne!(AI_CLASSIFICATION_FIX_KIND, AI_DSL_FIX_KIND);
    }

    // ── W004 end-to-end: production compile pipeline ──────────────────────

    /// End-to-end test for the W004 wiring. Mirrors the production
    /// `recompile()` flow: load `rocky.toml` for `mask` + `allow_unmasked`,
    /// run `compile`, and assert a W004 diagnostic surfaces with the
    /// expected message shape. Without this test the AI arm would be
    /// unit-tested in isolation against a diagnostic that never actually
    /// fires through the LSP — exactly the failure mode
    /// `feedback_helpers_without_call_sites` calls out.
    #[test]
    fn w004_fires_through_compile_when_rocky_toml_declares_no_mask() {
        use std::fs;
        use tempfile::TempDir;

        let tmp = TempDir::new().unwrap();
        let root = tmp.path();
        let models_dir = root.join("models");
        fs::create_dir_all(&models_dir).unwrap();

        // rocky.toml declares no `[mask]` block — `pii` is unresolved.
        fs::write(
            root.join("rocky.toml"),
            "[adapter]\n\
             type = \"duckdb\"\n\
             path = \":memory:\"\n",
        )
        .unwrap();

        // Model declares a classification tag on a column.
        fs::write(
            models_dir.join("users.sql"),
            "SELECT id, email FROM raw_users\n",
        )
        .unwrap();
        fs::write(
            models_dir.join("users.toml"),
            "name = \"users\"\n\
             [strategy]\n\
             type = \"full_refresh\"\n\
             [target]\n\
             catalog = \"warehouse\"\n\
             schema = \"gold\"\n\
             table = \"users\"\n\
             [classification]\n\
             email = \"pii\"\n",
        )
        .unwrap();

        // Mirror `recompile()`'s mask/allow_unmasked threading.
        let cfg = rocky_core::config::load_rocky_config(&root.join("rocky.toml")).unwrap();
        let project_freshness = cfg.freshness.clone();
        let compile_config = rocky_compiler::compile::CompilerConfig {
            strict_contracts: false,
            models_dir: models_dir.clone(),
            contracts_dir: None,
            required_explicit_contract_model: None,
            source_schemas: HashMap::new(),
            mask: cfg.mask,
            allow_unmasked: cfg.classifications.allow_unmasked,
            project_freshness,
            run_vars: rocky_core::run_vars::RunVars::new(),
            source_provenance: Default::default(),
            // Diagnostics and symbols map onto the authored text, so keep it
            // rather than the ephemeral-inlined form.
            preserve_authored_sql: true,
            external_dependencies: Default::default(),
            project: None,
            // No warehouse: these fixtures have no `CAST` whose type depends on one.
            target_dialects: Default::default(),
        };
        let result = rocky_compiler::compile::compile(&compile_config).unwrap();

        let w004: Vec<_> = result
            .diagnostics
            .iter()
            .filter(|d| &*d.code == "W004")
            .collect();
        assert_eq!(
            w004.len(),
            1,
            "expected one W004 from unresolved `pii` tag, got: {:?}",
            result.diagnostics
        );
        let msg = w004[0].message.to_string();
        assert!(
            parse_classification_message(&msg).is_some(),
            "W004 message must match the shape parsed by `parse_classification_message`: {msg}"
        );
    }

    /// E028 wiring test — `lsp_range_from_parse_error` over a real
    /// `rocky_lang::parse` failure yields a non-(0,0) span and a
    /// non-empty message. Mirrors what `publish_dsl_parse_diagnostics`
    /// does at runtime on every `.rocky` file that fails to parse.
    #[test]
    fn e028_synthetic_diagnostic_from_broken_rocky_file() {
        let source = "from upstream\nselct { id }\n";
        let err = rocky_lang::parse(source).expect_err("must fail to parse");
        let (range, message) = lsp_range_from_parse_error(&err, source);

        assert!(
            range.start.line >= 1 || range.start.character > 0,
            "expected non-zero span for a broken token on line 1, got {range:?}"
        );
        assert!(!message.is_empty(), "diagnostic message must be non-empty");
    }

    // ── Salsa LSP bridge ───────────────────────────────────────────────────
    //
    // These tests drive `seed_salsa_source` directly — the same helper
    // both `did_open` and `did_change` route into. We don't construct a
    // `tower_lsp::Client` (it requires a live JSON-RPC socket), so the
    // test surface is the helper plus `parse_file`, exactly the path
    // the LSP handler exercises. The invariants pinned mirror the
    // memoization receipts in `rocky-lang/src/incremental.rs`, but
    // anchored on the LSP-side wiring.

    /// `did_open → parse_file → parse_file` (no `did_change` in
    /// between): the second `parse_file` must return the same
    /// `Arc<RockyFile>` instance — salsa serves from cache because the
    /// input revision is unchanged.
    #[tokio::test]
    async fn lsp_did_open_then_parse_memoizes() {
        use std::fs;
        use tempfile::TempDir;
        use tokio::sync::Mutex;

        let tmp = TempDir::new().unwrap();
        let path = tmp.path().join("model.rocky");
        // The disk file is what `read_source` initially canonicalizes
        // and reads; `seed_salsa_source` then immediately overwrites it
        // with the editor buffer below.
        fs::write(&path, "from orders").unwrap();
        let uri = Url::from_file_path(&path).unwrap();

        let salsa_db = Arc::new(Mutex::new(RockyDatabase::default()));
        let salsa_sources = Arc::new(RwLock::new(HashMap::new()));

        // `did_open` shape: editor buffer matches disk, so `set_text`
        // is a no-op (helper compares text first). Either way, the
        // salsa input is populated.
        seed_salsa_source(&salsa_db, &salsa_sources, &uri, "from orders")
            .await
            .expect("did_open seed must succeed");

        // Two consecutive `parse_file` calls with no intervening
        // mutation: the second is a salsa cache hit, so the returned
        // `Arc<RockyFile>` is identical to the first.
        let source = *salsa_sources.read().await.get(&uri).unwrap();
        let first = {
            let db = salsa_db.lock().await;
            rocky_lang::incremental::parse_file(&*db, source).expect("first parse must succeed")
        };
        let second = {
            let db = salsa_db.lock().await;
            rocky_lang::incremental::parse_file(&*db, source).expect("second parse must succeed")
        };
        assert!(
            Arc::ptr_eq(&first, &second),
            "second parse must return the cached Arc — memoization receipt for did_open path",
        );
    }

    /// `did_open → parse_file → did_change(new text) → parse_file`:
    /// the post-change parse must produce a *different* `Arc` because
    /// `set_text` bumped the input revision and salsa re-ran the
    /// `parse_file` tracked query.
    #[tokio::test]
    async fn lsp_did_change_invalidates_salsa_cache() {
        use std::fs;
        use tempfile::TempDir;
        use tokio::sync::Mutex;

        let tmp = TempDir::new().unwrap();
        let path = tmp.path().join("model.rocky");
        fs::write(&path, "from orders").unwrap();
        let uri = Url::from_file_path(&path).unwrap();

        let salsa_db = Arc::new(Mutex::new(RockyDatabase::default()));
        let salsa_sources = Arc::new(RwLock::new(HashMap::new()));

        // did_open
        seed_salsa_source(&salsa_db, &salsa_sources, &uri, "from orders")
            .await
            .unwrap();
        let source = *salsa_sources.read().await.get(&uri).unwrap();
        let before = {
            let db = salsa_db.lock().await;
            rocky_lang::incremental::parse_file(&*db, source).unwrap()
        };

        // did_change with new text
        seed_salsa_source(&salsa_db, &salsa_sources, &uri, "from users")
            .await
            .unwrap();

        let after = {
            let db = salsa_db.lock().await;
            rocky_lang::incremental::parse_file(&*db, source).unwrap()
        };
        assert!(
            !Arc::ptr_eq(&before, &after),
            "did_change must invalidate the cache; expected a fresh Arc<RockyFile> from parse_file \
             after `set_text` bumped the salsa revision",
        );
    }

    /// `seed_salsa_source` replayed with identical text must NOT bump
    /// the salsa revision — the helper's `source.text(&db) != text`
    /// gate skips the `set_text` call when the buffer matches. The
    /// `did_change` handler also short-circuits earlier via its own
    /// buffer-hash check, but this test pins the helper's backstop so
    /// any future caller (range-sync path, file-watcher, etc.) that
    /// bypasses the LSP-level gate still doesn't churn the salsa cache.
    #[tokio::test]
    async fn lsp_seed_salsa_source_identical_text_is_idempotent() {
        use std::fs;
        use tempfile::TempDir;
        use tokio::sync::Mutex;

        let tmp = TempDir::new().unwrap();
        let path = tmp.path().join("model.rocky");
        fs::write(&path, "from orders").unwrap();
        let uri = Url::from_file_path(&path).unwrap();

        let salsa_db = Arc::new(Mutex::new(RockyDatabase::default()));
        let salsa_sources = Arc::new(RwLock::new(HashMap::new()));

        // did_open
        seed_salsa_source(&salsa_db, &salsa_sources, &uri, "from orders")
            .await
            .unwrap();
        let source = *salsa_sources.read().await.get(&uri).unwrap();
        let before = {
            let db = salsa_db.lock().await;
            rocky_lang::incremental::parse_file(&*db, source).unwrap()
        };

        // Simulate a replayed `did_change` with the same text — the
        // LSP handler hits its buffer-hash short-circuit *and*
        // `seed_salsa_source` skips `set_text` because the salsa input
        // already matches.
        seed_salsa_source(&salsa_db, &salsa_sources, &uri, "from orders")
            .await
            .unwrap();

        let after = {
            let db = salsa_db.lock().await;
            rocky_lang::incremental::parse_file(&*db, source).unwrap()
        };
        assert!(
            Arc::ptr_eq(&before, &after),
            "identical-text replay must NOT bump the salsa revision",
        );
    }

    /// Non-`file:` URI (e.g. `untitled:` for an unsaved buffer) must
    /// surface `SeedSalsaError::NonFileUri` — the LSP handler turns
    /// this into a debug log, not a diagnostic, because such buffers
    /// don't have an on-disk dedup key.
    #[tokio::test]
    async fn lsp_seed_salsa_skips_non_file_uri() {
        use tokio::sync::Mutex;

        let uri = Url::parse("untitled:Untitled-1").unwrap();
        let salsa_db = Arc::new(Mutex::new(RockyDatabase::default()));
        let salsa_sources = Arc::new(RwLock::new(HashMap::new()));

        let err = seed_salsa_source(&salsa_db, &salsa_sources, &uri, "from orders")
            .await
            .expect_err("non-file URI must error");
        assert!(
            matches!(err, SeedSalsaError::NonFileUri),
            "expected NonFileUri, got {err:?}",
        );
        assert!(
            salsa_sources.read().await.is_empty(),
            "failed seed must not populate the URI → SourceFile map",
        );
    }

    // ── UTF-16 offset handling (H1: multibyte-char panic regression) ──────

    #[test]
    fn utf16_to_byte_offset_handles_multibyte() {
        // `é` is 2 UTF-8 bytes but 1 UTF-16 code unit; `🦀` is 4 UTF-8 bytes
        // and 2 UTF-16 code units (a surrogate pair).
        // Bytes:  c a f  é   ' ' 🦀     ' ' x
        // byte:   0 1 2  3,4  5  6,7,8,9 10  11
        // utf16:  0 1 2  3    4  5,6     7   8
        let line = "café 🦀 x";
        // c=1 a=1 f=1 (utf16) → byte 3 is just before 'é'.
        assert_eq!(utf16_to_byte_offset(line, 3), 3);
        // After 'é' (utf16 idx 4) we're at the space → byte 5 (é is 2 bytes).
        assert_eq!(utf16_to_byte_offset(line, 4), 5);
        // 🦀 spans utf16 units 5..7 (surrogate pair); idx 7 is the space → byte 10.
        assert_eq!(utf16_to_byte_offset(line, 7), 10);
        // Past the end clamps to the byte length (never panics).
        assert_eq!(utf16_to_byte_offset(line, 999), line.len());
        assert_eq!(utf16_to_byte_offset(line, 0), 0);
    }

    /// A cursor placed *after* a multibyte character on a comment line used to
    /// panic because `col` (a UTF-16 offset) was sliced as a byte index. The
    /// word-extraction path must now return cleanly.
    #[test]
    fn word_at_position_after_multibyte_does_not_panic() {
        // "-- café customer_id" — cursor on `customer_id`.
        let text = "-- café customer_id";
        // UTF-16 column of the first char of `customer_id`:
        // "-- café " is 8 chars / 8 UTF-16 units (é is 1 unit) → place cursor
        // a few units into the identifier.
        let utf16_col = "-- café cust".chars().map(char::len_utf16).sum::<usize>() as u32;
        let word = RockyLsp::word_at_position(text, 0, utf16_col);
        assert_eq!(word.as_deref(), Some("customer_id"));
    }

    /// Hover over the word containing a multibyte char itself must not panic.
    #[test]
    fn word_at_position_on_multibyte_word() {
        let text = "from café_table";
        // Cursor inside `café_table` (after the é).
        let utf16_col = "from café".chars().map(char::len_utf16).sum::<usize>() as u32;
        let word = RockyLsp::word_at_position(text, 0, utf16_col);
        assert_eq!(word.as_deref(), Some("café_table"));
    }

    /// `macro_at_position` walks bytes around the cursor; a multibyte prefix
    /// must not panic the byte-slice.
    #[test]
    fn macro_at_position_after_multibyte_does_not_panic() {
        let text = "-- café @my_macro(x)";
        let utf16_col = "-- café @my_ma".chars().map(char::len_utf16).sum::<usize>() as u32;
        // Should detect the macro name without panicking.
        let m = RockyLsp::macro_at_position(text, 0, utf16_col);
        assert_eq!(m.as_deref(), Some("my_macro"));
    }

    /// `document_symbol` truncates long pipeline-step details. A multibyte char
    /// straddling the truncation point must not panic on a non-char-boundary
    /// byte slice — the buffer text is fully client-controlled.
    #[test]
    fn extract_pipeline_steps_truncates_multibyte_detail_without_panic() {
        // 56 ASCII bytes, then a 3-byte char whose middle byte is offset 57,
        // then more — old `&d[..57]` sliced mid-char and panicked.
        let detail = format!("{}€yyyy", "x".repeat(56));
        let text = format!("where {detail}");
        let steps = extract_rocky_pipeline_steps(&text);
        assert_eq!(steps.len(), 1);
        let truncated = steps[0].detail.as_ref().unwrap();
        assert!(truncated.ends_with("..."));
        // Truncated by characters (57) + the "..." marker.
        assert_eq!(truncated.chars().count(), 60);
    }

    /// `find_column_line_in_sql` derives a byte offset from a lowercased copy
    /// of the line. Slicing the original line by that offset can land mid-char
    /// when lowercasing changes byte length; this must not panic and must still
    /// find the column's line.
    #[test]
    fn find_column_line_handles_multibyte_line_without_panic() {
        // 'İ' (U+0130, 2 bytes) lowercases to 'i' + combining dot (3 bytes),
        // so the lowercased copy is longer than the original line.
        let sql = "SELECT\n  İstanbul_total\nFROM events";
        assert_eq!(find_column_line_in_sql(sql, "total"), 1);
    }
}
