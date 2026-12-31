//! `rocky plan --intent refactor` (RV2-P1). **Experimental. Report-only.**
//!
//! A change states its intent. Rocky measures the effect and returns one
//! verdict per changed model: `match`, `mismatch` or `unverified`.
//!
//! ```text
//!   base ref ──▶ compile ─┐
//!                         ├─▶ changed models ─▶ per model, read-only statements:
//!   working tree ─▶ compile ┘     1. the output schema of each side
//!                                 2. probes: a fingerprint of one side each
//!                                 3. compare: both sides in one statement
//! ```
//!
//! The check creates no table. The model SQL runs only as a subquery, and it is the only item of its `FROM` clause. So it
//! cannot read a name or a column that the check adds ([`output_of`]).
//!
//! Two guards stop a write. The schema read comes first: the warehouse's own
//! parser refuses text that is not one complete query
//! ([`WarehouseAdapter::describe_query`]). That text can still call
//! `nextval()` through a view or a macro. So each statement runs in its own
//! read-only transaction, where DuckDB refuses the change ([`read_only`]).
//!
//! The predicate for `refactor`: the same schema (column names, types and
//! order), and equal multisets of rows. Equality is exact (RV2-D4).
//!
//! # One input snapshot (RV2-D2)
//!
//! The compare statement computes both sides, so they read one snapshot of
//! the upstream tables. Both sides run the model SQL with its
//! table references unchanged, so they read the same MATERIALIZED upstream
//! tables, even when an upstream model also changed. Such upstream models are
//! listed in `upstream_changed`. Per-model matches therefore do not compose
//! into an end-to-end match.
//!
//! # Surrogate keys
//!
//! `rocky run` adds each `[[surrogate_key]]` column to the model's SELECT, so
//! both sides are compared with their own key columns added. A change to the
//! inputs of a key is then a changed model, though its SQL did not change. A
//! key that cannot be read or added makes the model `unverified`.
//!
//! # Nondeterminism
//!
//! A static scan of both SQL bodies
//! ([`rocky_sql::determinism::contains_volatile_builtin`]) catches the clock
//! and other volatile builtins. DuckDB pins `now()` within a statement, and
//! two statements can agree on `current_date`, so the probes alone could say
//! `match`. The probes (extra builds of the same SQL) catch the rest, such
//! as `USING SAMPLE`.
//!
//! A probe returns a fingerprint: the row count and the sum of one hash per
//! row. Equal fingerprints do not prove equal rows. So a fingerprint only
//! ever turns a verdict into `unverified`. The exact grouped compare alone
//! decides `match`.
//!
//! # Trust
//!
//! The verdict is never persisted. Plan files are a trusted input (#1943),
//! so an unsigned verdict there would be forgeable. It relaxes no gate and
//! never changes the exit code (review floor #1459).

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::Path;

use anyhow::{Context, Result};
use rocky_compiler::compile::CompileResult;
use rocky_core::models::SurrogateKeySpec;
use rocky_core::traits::{SqlDialect, WarehouseAdapter};
use rocky_ir::{ColumnInfo, MaterializationStrategy, ModelIr, ModelIrVariant};

use crate::output::{
    INTENT_CHECK_CAVEAT, IntentCheckOutput, IntentCheckReason, IntentCheckSummary, IntentColumn,
    IntentVerdict, ModelIntentVerdict, PlanIntent,
};

/// Extra builds of the base SQL used to detect nondeterminism.
pub(crate) const PROBES: u32 = 5;

/// The only adapter type P1 runs builds on (RV2-D6).
const SUPPORTED_ADAPTER: &str = "duckdb";

/// One side (base or head) of a changed model.
#[derive(Debug, Clone)]
pub(crate) struct ModelSide {
    /// The compiled model SQL, read by the static scans.
    pub sql: String,
    /// The SQL the check builds: `sql` with the model's `[[surrogate_key]]`
    /// columns added. `Err` says why they could not be.
    pub build_sql: std::result::Result<String, String>,
    /// `Some(name)` when the check does not support the model's
    /// materialization; `None` when it does.
    pub unsupported_strategy: Option<&'static str>,
    /// The materialization and target, compared across sides so a `match`
    /// can say when something outside the SELECT also changed.
    pub shape: String,
}

/// The `[[surrogate_key]]` specs of each model that declares one, by model
/// name. `Err` when a model's keys cannot be read.
pub(crate) type SurrogateKeys = HashMap<String, std::result::Result<Vec<SurrogateKeySpec>, String>>;

/// Read every model's keys from its own file, so a bad key on one model does
/// not hide the others. The files must still exist.
pub(crate) fn read_surrogate_keys(compiled: &CompileResult) -> SurrogateKeys {
    compiled
        .project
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

/// Add the model's key columns to `ir.sql`, as `rocky run` does.
///
/// An ephemeral model is inlined without its key.
pub(crate) fn add_surrogate_keys(
    ir: &mut ModelIr,
    keys: &SurrogateKeys,
    dialect: &dyn SqlDialect,
) -> std::result::Result<(), String> {
    if matches!(ir.materialization, MaterializationStrategy::Ephemeral) {
        return Ok(());
    }
    match keys.get(ir.name.as_ref()) {
        None => Ok(()),
        Some(Err(e)) => Err(e.clone()),
        Some(Ok(specs)) => {
            rocky_core::models::apply_surrogate_keys(ir, specs, dialect).map_err(|e| e.to_string())
        }
    }
}

/// A changed model, with both sides as found.
#[derive(Debug, Clone)]
pub(crate) struct Candidate {
    pub name: String,
    pub base: Option<ModelSide>,
    pub head: Option<ModelSide>,
    pub upstream_changed: Vec<String>,
}

/// Run the intent check for `rocky plan --intent`.
///
/// Errors only for a bad `--base` value or a working tree that does not
/// compile to at least one model. Every other failure becomes an
/// `unverified` verdict with a reason.
pub(crate) async fn run_intent_check(
    intent: PlanIntent,
    base_ref: &str,
    models_dir: &Path,
    model_filter: Option<&str>,
    adapter_type: &str,
    adapter: &dyn WarehouseAdapter,
    target_dialects: &rocky_compiler::operand_check::TargetDialects,
) -> Result<IntentCheckOutput> {
    // Git runs in the process working directory.
    run_intent_check_in(
        None,
        intent,
        base_ref,
        models_dir,
        model_filter,
        adapter_type,
        adapter,
        target_dialects,
    )
    .await
}

/// [`run_intent_check`], with git optionally rooted at `repo_dir`.
#[allow(clippy::too_many_arguments)]
async fn run_intent_check_in(
    repo_dir: Option<&Path>,
    intent: PlanIntent,
    base_ref: &str,
    models_dir: &Path,
    model_filter: Option<&str>,
    adapter_type: &str,
    adapter: &dyn WarehouseAdapter,
    target_dialects: &rocky_compiler::operand_check::TargetDialects,
) -> Result<IntentCheckOutput> {
    use rocky_compiler::compile::{self, CompilerConfig};

    super::ci_diff::validate_base_ref(base_ref)?;
    let head = compile::compile(&CompilerConfig {
        models_dir: models_dir.to_path_buf(),
        contracts_dir: None,
        target_dialects: target_dialects.clone(),
        ..Default::default()
    })
    .context("--intent: the working tree models failed to compile")?;
    anyhow::ensure!(
        !head.project.models.is_empty(),
        "--intent needs at least one compiled model in '{}'",
        models_dir.display()
    );
    let base = super::ci_diff::extract_base_compile_reading(
        base_ref,
        models_dir,
        repo_dir,
        target_dialects,
        read_surrogate_keys,
    );
    let dialect = adapter.dialect();
    let (candidates, base_error) = match &base {
        Ok((base, base_keys)) => {
            let head_keys = read_surrogate_keys(&head);
            let candidates = changed_models(
                (base, base_keys),
                (&head, &head_keys),
                dialect,
                model_filter,
            );
            (candidates, None)
        }
        Err(reason) => (all_head_models(&head, model_filter), Some(reason.clone())),
    };
    Ok(check_candidates(
        intent,
        base_ref,
        adapter_type,
        adapter,
        candidates,
        base_error.as_deref(),
    )
    .await)
}

/// The limits of a `match`, stated per model: a `match` covers the SELECT
/// output on the recorded inputs, nothing more.
fn match_note(candidate: &Candidate, v: &ModelIntentVerdict) -> Option<String> {
    let mut notes = Vec::new();
    if let (Some(base), Some(head)) = (&candidate.base, &candidate.head)
        && base.shape != head.shape
    {
        notes.push(
            "the SELECT output matches, but the materialization or target also \
             changed, and the check does not cover that",
        );
    }
    if v.rows_base == Some(0) && v.rows_head == Some(0) {
        notes.push("both outputs are empty, so the inputs did not exercise this model");
    }
    (!notes.is_empty()).then(|| notes.join("; "))
}

/// Decide a verdict for every candidate and assemble the output.
pub(crate) async fn check_candidates(
    intent: PlanIntent,
    base_ref: &str,
    adapter_type: &str,
    adapter: &dyn WarehouseAdapter,
    mut candidates: Vec<Candidate>,
    base_error: Option<&str>,
) -> IntentCheckOutput {
    candidates.sort_by(|a, b| a.name.cmp(&b.name));
    let mut models = Vec::with_capacity(candidates.len());
    for candidate in candidates {
        let verdict = match static_verdict(&candidate, adapter_type, base_error) {
            Decision::Decided(verdict) => verdict,
            Decision::Build { base_sql, head_sql } => {
                let mut v = probe_model(adapter, &candidate.name, base_sql, head_sql).await;
                v.upstream_changed = candidate.upstream_changed.clone();
                if v.verdict == IntentVerdict::Match {
                    v.detail = match_note(&candidate, &v);
                }
                v
            }
        };
        models.push(verdict);
    }
    let mut summary = IntentCheckSummary::default();
    for m in &models {
        match m.verdict {
            IntentVerdict::Match => summary.matched += 1,
            IntentVerdict::Mismatch => summary.mismatch += 1,
            IntentVerdict::Unverified => summary.unverified += 1,
        }
    }
    IntentCheckOutput {
        intent,
        base_ref: base_ref.to_string(),
        adapter: adapter_type.to_string(),
        probes: PROBES,
        caveat: INTENT_CHECK_CAVEAT.to_string(),
        models,
        summary,
    }
}

/// Every model in the working tree, for the case where the base is missing.
fn all_head_models(head: &CompileResult, model_filter: Option<&str>) -> Vec<Candidate> {
    head.project
        .models
        .iter()
        .filter(|m| model_filter.is_none_or(|f| f == m.config.name))
        .map(|m| Candidate {
            name: m.config.name.clone(),
            base: None,
            // Nothing is built without a base, so no key is added.
            head: Some(model_side(&m.to_model_ir(), &m.sql, Ok(m.sql.clone()))),
            upstream_changed: Vec::new(),
        })
        .collect()
}

/// The models the typed-IR diff reports as changed between `base` and
/// `head`, matched by model name, narrowed to `model_filter` when set.
pub(crate) fn changed_models(
    (base, base_keys): (&CompileResult, &SurrogateKeys),
    (head, head_keys): (&CompileResult, &SurrogateKeys),
    dialect: &dyn SqlDialect,
    model_filter: Option<&str>,
) -> Vec<Candidate> {
    let mut base_ir = super::ci_diff::project_ir_from_compile(base);
    let mut head_ir = super::ci_diff::project_ir_from_compile(head);
    // The diff reads the SQL with the key columns added, so a change to the
    // inputs of a key is a change to the model.
    let mut key_errors: [HashMap<String, String>; 2] = Default::default();
    for ((ir, keys), errors) in [(&mut base_ir, base_keys), (&mut head_ir, head_keys)]
        .into_iter()
        .zip(key_errors.iter_mut())
    {
        for model in &mut ir.models {
            if let Err(e) = add_surrogate_keys(model, keys, dialect) {
                errors.insert(model.name.to_string(), e);
            }
        }
    }
    let [base_errors, head_errors] = key_errors;
    let findings = rocky_core::breaking_change::diff_project_ir(&base_ir, &head_ir);

    // Findings key on `target.full_name()`. Map each target back to the
    // model name on EACH side: a rename keeps the target and changes the
    // name, so it must report both names, never only one of them.
    let names_by_target = |models: &[ModelIr]| -> HashMap<String, String> {
        models
            .iter()
            .map(|m| (m.target.full_name(), m.name.to_string()))
            .collect()
    };
    let base_names = names_by_target(&base_ir.models);
    let head_names = names_by_target(&head_ir.models);
    // A key that could not be added leaves the diff blind to it, so the
    // model is reported.
    let mut changed: BTreeSet<String> = base_errors
        .keys()
        .chain(head_errors.keys())
        .cloned()
        .collect();
    for f in &findings {
        let target = f.change.model();
        changed.extend(base_names.get(target).cloned());
        changed.extend(head_names.get(target).cloned());
    }
    // A model present on one side only is always reported, with or without
    // an IR finding: a pure rename leaves the SQL and the target equal.
    let base_set: BTreeSet<&String> = base_names.values().collect();
    let head_set: BTreeSet<&String> = head_names.values().collect();
    changed.extend(
        base_set
            .symmetric_difference(&head_set)
            .map(|n| (*n).clone()),
    );

    let base_by_name: BTreeMap<&str, (&ModelIr, &str)> = base
        .project
        .models
        .iter()
        .zip(base_ir.models.iter())
        .map(|(m, ir)| (m.config.name.as_str(), (ir, m.sql.as_str())))
        .collect();
    let head_by_name: BTreeMap<&str, (&ModelIr, &str)> = head
        .project
        .models
        .iter()
        .zip(head_ir.models.iter())
        .map(|(m, ir)| (m.config.name.as_str(), (ir, m.sql.as_str())))
        .collect();

    // Direct dependencies by model name, from the head DAG first, then the
    // base DAG for models only at the base.
    let mut deps: HashMap<&str, &[String]> = HashMap::new();
    for node in head
        .project
        .dag_nodes
        .iter()
        .chain(base.project.dag_nodes.iter())
    {
        deps.entry(node.name.as_str())
            .or_insert(node.depends_on.as_slice());
    }

    changed
        .iter()
        .filter(|name| model_filter.is_none_or(|f| f == name.as_str()))
        .map(|name| Candidate {
            name: name.clone(),
            base: base_by_name.get(name.as_str()).map(|(ir, sql)| {
                let build_sql = match base_errors.get(name) {
                    Some(e) => Err(e.clone()),
                    None => Ok(ir.sql.clone()),
                };
                model_side(ir, sql, build_sql)
            }),
            head: head_by_name.get(name.as_str()).map(|(ir, sql)| {
                let build_sql = match head_errors.get(name) {
                    Some(e) => Err(e.clone()),
                    None => Ok(ir.sql.clone()),
                };
                model_side(ir, sql, build_sql)
            }),
            upstream_changed: changed_ancestors(name, &deps, &changed),
        })
        .collect()
}

/// Transitive upstream models of `name` that are also in `changed`, sorted.
fn changed_ancestors(
    name: &str,
    deps: &HashMap<&str, &[String]>,
    changed: &BTreeSet<String>,
) -> Vec<String> {
    let mut seen: BTreeSet<String> = BTreeSet::new();
    let mut stack: Vec<&str> = vec![name];
    while let Some(current) = stack.pop() {
        for dep in deps.get(current).copied().unwrap_or_default() {
            if dep != name && seen.insert(dep.clone()) {
                stack.push(dep.as_str());
            }
        }
    }
    seen.into_iter().filter(|d| changed.contains(d)).collect()
}

fn model_side(
    ir: &ModelIr,
    sql: &str,
    build_sql: std::result::Result<String, String>,
) -> ModelSide {
    ModelSide {
        sql: sql.to_string(),
        build_sql,
        unsupported_strategy: unsupported_strategy(ir),
        shape: format!("{:?} -> {}", ir.materialization, ir.target.full_name()),
    }
}

/// `Some(name)` when the check cannot build this model's SELECT as a plain
/// table. Exhaustive on purpose: a new strategy must be classified here.
fn unsupported_strategy(ir: &ModelIr) -> Option<&'static str> {
    match ir.variant() {
        ModelIrVariant::Transformation => {}
        ModelIrVariant::Replication => return Some("replication"),
        ModelIrVariant::Snapshot => return Some("snapshot"),
    }
    match &ir.materialization {
        MaterializationStrategy::FullRefresh
        | MaterializationStrategy::View
        | MaterializationStrategy::MaterializedView
        | MaterializationStrategy::DynamicTable { .. }
        | MaterializationStrategy::Merge { .. }
        | MaterializationStrategy::DeleteInsert { .. }
        | MaterializationStrategy::ContentAddressed { .. } => None,
        // The applied SQL depends on a watermark or a partition window that
        // the plain SELECT does not carry.
        MaterializationStrategy::Incremental { .. } => Some("incremental"),
        MaterializationStrategy::TimeInterval { .. } => Some("time_interval"),
        MaterializationStrategy::Microbatch { .. } => Some("microbatch"),
        MaterializationStrategy::Ephemeral => Some("ephemeral"),
        // The applied SQL is an SCD2 MERGE over history, not the SELECT.
        MaterializationStrategy::Snapshot(_) => Some("snapshot"),
    }
}

/// What the static step decided for one candidate.
enum Decision<'a> {
    /// A verdict that needed no warehouse I/O.
    Decided(ModelIntentVerdict),
    /// Both sides exist and pass the static checks: build and compare.
    Build {
        base_sql: &'a str,
        head_sql: &'a str,
    },
}

/// The verdicts that need no warehouse I/O, in a fixed order:
/// base_unavailable, model_removed, no_base, adapter_unsupported,
/// unsupported_strategy, nondeterministic (static scan).
fn static_verdict<'a>(
    candidate: &'a Candidate,
    adapter_type: &str,
    base_error: Option<&str>,
) -> Decision<'a> {
    let parse_dialect =
        rocky_compiler::operand_check::OperandDialect::parse_dialect_of(adapter_type);
    let name = &candidate.name;
    let upstream = candidate.upstream_changed.clone();
    let verdict = |verdict, reason, detail: Option<String>| {
        Decision::Decided(ModelIntentVerdict {
            upstream_changed: upstream.clone(),
            ..empty_verdict(name, verdict, Some(reason), detail)
        })
    };
    if let Some(error) = base_error {
        return verdict(
            IntentVerdict::Unverified,
            IntentCheckReason::BaseUnavailable,
            Some(error.to_string()),
        );
    }
    let (base, head) = match (&candidate.base, &candidate.head) {
        (Some(_), None) => {
            return verdict(
                IntentVerdict::Mismatch,
                IntentCheckReason::ModelRemoved,
                None,
            );
        }
        (None, _) => {
            return verdict(IntentVerdict::Unverified, IntentCheckReason::NoBase, None);
        }
        (Some(base), Some(head)) => (base, head),
    };
    if adapter_type != SUPPORTED_ADAPTER {
        return verdict(
            IntentVerdict::Unverified,
            IntentCheckReason::AdapterUnsupported,
            Some(format!(
                "adapter type '{adapter_type}': the intent check builds on DuckDB only"
            )),
        );
    }
    for (side, model) in [("base", base), ("head", head)] {
        if let Some(strategy) = model.unsupported_strategy {
            return verdict(
                IntentVerdict::Unverified,
                IntentCheckReason::UnsupportedStrategy,
                Some(format!("the {side} side uses the '{strategy}' strategy")),
            );
        }
    }
    for (side, model) in [("base", base), ("head", head)] {
        // The DuckDB driver runs every statement before the last one when it
        // prepares a batch, so a second statement must never reach it.
        if has_statement_separator(subquery_body(&model.sql), parse_dialect) {
            return verdict(
                IntentVerdict::Unverified,
                IntentCheckReason::BuildFailed,
                Some(format!("the {side} SQL holds more than one statement")),
            );
        }
    }
    for (side, model) in [("base", base), ("head", head)] {
        if rocky_sql::determinism::contains_volatile_builtin(&model.sql, parse_dialect) {
            return verdict(
                IntentVerdict::Unverified,
                IntentCheckReason::Nondeterministic,
                Some(format!(
                    "the {side} SQL calls a volatile builtin (clock, random, UUID, \
                     sequence or session)"
                )),
            );
        }
        if rocky_sql::determinism::contains_unordered_limit(&model.sql, parse_dialect) {
            return verdict(
                IntentVerdict::Unverified,
                IntentCheckReason::Nondeterministic,
                Some(format!(
                    "the {side} SQL has a LIMIT with no ORDER BY, so its rows are not fixed"
                )),
            );
        }
    }
    let build_sql = |side: &str, model: &'a ModelSide| {
        model.build_sql.as_deref().map_err(|e| {
            format!("the {side} side's [[surrogate_key]] columns cannot be added: {e}")
        })
    };
    match (build_sql("base", base), build_sql("head", head)) {
        (Ok(base_sql), Ok(head_sql)) => Decision::Build { base_sql, head_sql },
        (Err(detail), _) | (_, Err(detail)) => verdict(
            IntentVerdict::Unverified,
            IntentCheckReason::BuildFailed,
            Some(detail),
        ),
    }
}

fn empty_verdict(
    name: &str,
    verdict: IntentVerdict,
    reason: Option<IntentCheckReason>,
    detail: Option<String>,
) -> ModelIntentVerdict {
    ModelIntentVerdict {
        model: name.to_string(),
        verdict,
        reason,
        detail,
        rows_base: None,
        rows_head: None,
        rows_only_in_base: None,
        rows_only_in_head: None,
        schema_base: None,
        schema_head: None,
        upstream_changed: Vec::new(),
    }
}

/// Model SQL as a subquery body: trailing whitespace and semicolons removed.
fn subquery_body(sql: &str) -> &str {
    sql.trim_end_matches(|c: char| c.is_whitespace() || c == ';')
}

/// `true` when `sql` has a `;` outside string literals, quoted identifiers
/// and comments.
fn has_statement_separator(sql: &str, dialect: rocky_sql::dialect::ParseDialect) -> bool {
    // Two independent guards. The parser counts statements where it can read
    // the SQL. The lexical scan covers DuckDB syntax the parser refuses.
    if rocky_sql::parser::parse_sql_with(sql, dialect).is_ok_and(|stmts| stmts.len() > 1) {
        return true;
    }
    let chars: Vec<char> = sql.chars().collect();
    let mut i = 0;
    while i < chars.len() {
        let c = chars[i];
        if c == '\'' || c == '"' || c == '`' {
            i += 1;
            while i < chars.len() {
                if chars[i] == c {
                    if chars.get(i + 1) == Some(&c) {
                        i += 2;
                        continue;
                    }
                    break;
                }
                i += 1;
            }
            i += 1;
        } else if c == '-' && chars.get(i + 1) == Some(&'-') {
            while i < chars.len() && chars[i] != '\n' {
                i += 1;
            }
        } else if c == '/' && chars.get(i + 1) == Some(&'*') {
            i += 2;
            while i < chars.len() && !(chars[i] == '*' && chars.get(i + 1) == Some(&'/')) {
                i += 1;
            }
            i += 2;
        } else if c == '$' {
            // A dollar-quoted string, `$$...$$` or `$tag$...$tag$`. A quote
            // character inside it must not open a string for this scan.
            let tag_end = chars[i + 1..]
                .iter()
                .position(|ch| !(ch.is_ascii_alphanumeric() || *ch == '_'))
                .map(|n| i + 1 + n);
            match tag_end {
                Some(end)
                    if chars[end] == '$'
                        && !chars[i + 1..end].first().is_some_and(char::is_ascii_digit) =>
                {
                    let delimiter = &chars[i..=end];
                    let body_start = end + 1;
                    match (body_start..chars.len()).find(|&j| chars[j..].starts_with(delimiter)) {
                        Some(close) => i = close + delimiter.len(),
                        None => i = chars.len(),
                    }
                }
                _ => i += 1,
            }
        } else if c == ';' {
            return true;
        } else {
            i += 1;
        }
    }
    false
}

/// Read both sides of a model and compare them.
async fn probe_model(
    adapter: &dyn WarehouseAdapter,
    name: &str,
    base_sql: &str,
    head_sql: &str,
) -> ModelIntentVerdict {
    let base = Side {
        label: "base",
        sql: subquery_body(base_sql),
    };
    let head = Side {
        label: "head",
        sql: subquery_body(head_sql),
    };
    compare_sides(adapter, name, base, head)
        .await
        .unwrap_or_else(|detail| {
            empty_verdict(
                name,
                IntentVerdict::Unverified,
                Some(IntentCheckReason::BuildFailed),
                Some(detail),
            )
        })
}

/// One side as the check runs it.
#[derive(Clone, Copy)]
struct Side<'a> {
    /// `base` or `head`, as `detail` names it.
    label: &'static str,
    sql: &'a str,
}

/// The order matters. A side that fails at run time must fail in its own
/// probe, so `detail` can name it, and before a schema difference is
/// reported.
async fn compare_sides(
    adapter: &dyn WarehouseAdapter,
    name: &str,
    base: Side<'_>,
    head: Side<'_>,
) -> std::result::Result<ModelIntentVerdict, String> {
    // `describe_query` also proves that each side is one complete query. No
    // statement below may run before both have passed.
    let schema_base = output_schema(adapter, base).await?;
    let schema_head = output_schema(adapter, head).await?;

    let mut base_probes = Vec::new();
    for _ in 0..PROBES {
        base_probes.push(fingerprint(adapter, base, schema_base.len()).await?);
    }
    let head_probe = fingerprint(adapter, head, schema_head.len()).await?;

    if schema_base != schema_head {
        return Ok(ModelIntentVerdict {
            schema_base: Some(schema_base),
            schema_head: Some(schema_head),
            ..empty_verdict(
                name,
                IntentVerdict::Mismatch,
                Some(IntentCheckReason::SchemaDiffers),
                None,
            )
        });
    }

    let c = compare(adapter, base, head, schema_base.len()).await?;
    for (side, built, probes) in [
        (base, &c.base, base_probes.as_slice()),
        (head, &c.head, std::slice::from_ref(&head_probe)),
    ] {
        if let Some(probe) = probes.iter().find(|p| *p != built) {
            return Ok(empty_verdict(
                name,
                IntentVerdict::Unverified,
                Some(IntentCheckReason::Nondeterministic),
                Some(if built.rows == probe.rows {
                    format!(
                        "two builds of the {} SQL differ (both have {} rows, but the values differ)",
                        side.label, built.rows
                    )
                } else {
                    format!(
                        "two builds of the {} SQL differ ({} and {} rows)",
                        side.label, built.rows, probe.rows
                    )
                }),
            ));
        }
    }

    let equal = c.only_base == 0 && c.only_head == 0 && c.base.rows == c.head.rows;
    let (verdict, reason) = if equal {
        (IntentVerdict::Match, None)
    } else {
        (IntentVerdict::Mismatch, Some(IntentCheckReason::RowsDiffer))
    };
    Ok(ModelIntentVerdict {
        rows_base: Some(c.base.rows),
        rows_head: Some(c.head.rows),
        rows_only_in_base: Some(c.only_base),
        rows_only_in_head: Some(c.only_head),
        ..empty_verdict(name, verdict, reason, None)
    })
}

/// Run one statement in its own read-only transaction. DuckDB refuses any
/// change to the database inside it, also one behind a view or a macro.
///
/// One transaction per statement, not one for all: DuckDB pins the clock to
/// the transaction, and the probes must see it move.
async fn read_only<T>(
    adapter: &dyn WarehouseAdapter,
    statement: impl Future<Output = rocky_core::traits::AdapterResult<T>>,
) -> std::result::Result<T, String> {
    adapter
        .execute_statement("BEGIN TRANSACTION READ ONLY")
        .await
        .map_err(|e| format!("opening a read-only transaction failed: {e}"))?;
    let result = statement.await;
    let ended = adapter.execute_statement("ROLLBACK").await;
    // The error of the statement says more than one of the rollback.
    let value = result.map_err(|e| e.to_string())?;
    ended.map_err(|e| format!("ending the read-only transaction failed: {e}"))?;
    Ok(value)
}

/// The output columns of one side. This binds the SQL and does not run it.
async fn output_schema(
    adapter: &dyn WarehouseAdapter,
    side: Side<'_>,
) -> std::result::Result<Vec<IntentColumn>, String> {
    let columns = read_only(adapter, adapter.describe_query(side.sql))
        .await
        .map_err(|e| format!("the {} build failed: {e}", side.label))?;
    if columns.is_empty() {
        return Err(format!("the {} SQL returns no column", side.label));
    }
    Ok(columns
        .into_iter()
        .map(
            |ColumnInfo {
                 name, data_type, ..
             }| IntentColumn { name, data_type },
        )
        .collect())
}

/// The names the check gives to `width` output columns, by position. A
/// repeated or quoted column name then needs no care in the SQL below.
fn positional_columns(width: usize) -> Vec<String> {
    (0..width).map(|i| format!("rocky_ic_c{i}")).collect()
}

/// A `FROM` clause that reads the output of `sql`, with `columns` as its
/// column names.
///
/// The model SQL is a plain subquery and the only item of the clause. A
/// `WITH` name of the check could hide a table that the model reads. A
/// second item could lend it a column, because DuckDB joins laterally
/// without the keyword. The newlines end a trailing `--` comment.
fn output_of(sql: &str, columns: &[String]) -> String {
    format!("FROM (\n{sql}\n) AS rocky_ic_q({})", columns.join(", "))
}

/// The row count of one build and the sum of one hash per row. It does not
/// depend on the row order.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Fingerprint {
    rows: u64,
    hash_sum: String,
}

/// Build one side once and return its fingerprint.
async fn fingerprint(
    adapter: &dyn WarehouseAdapter,
    side: Side<'_>,
    width: usize,
) -> std::result::Result<Fingerprint, String> {
    let failed = |e: String| format!("the {} build failed: {e}", side.label);
    let columns = positional_columns(width);
    let dialect = adapter.dialect();
    let row_hash = dialect
        .row_hash_expr(&columns)
        .map_err(|e| failed(e.to_string()))?;
    let sql = format!(
        "SELECT COUNT(*), CAST(COALESCE(SUM(rocky_ic_h), 0) AS {text}) \
         FROM (SELECT {row_hash} AS rocky_ic_h {output}) AS rocky_ic_r",
        text = dialect.string_type_name(),
        output = output_of(side.sql, &columns),
    );
    let row = single_row(adapter, &sql).await.map_err(failed)?;
    Ok(Fingerprint {
        rows: count_at(&row, 0)?,
        hash_sum: text_at(&row, 1)?,
    })
}

/// Both sides compared as multisets, from one statement.
#[derive(Debug)]
struct Comparison {
    base: Fingerprint,
    head: Fingerprint,
    only_base: u64,
    only_head: u64,
}

/// The statement tags each row with its side, groups equal rows and counts
/// both sides per group. `GROUP BY` treats two `NULL`s as equal, and two
/// `NaN`s, as `EXCEPT ALL` does.
///
/// The hash is taken before the grouping: rows of one group can differ as
/// text (`0.0` and `-0.0`), so a hash of the group would not equal a probe.
async fn compare(
    adapter: &dyn WarehouseAdapter,
    base: Side<'_>,
    head: Side<'_>,
    width: usize,
) -> std::result::Result<Comparison, String> {
    let failed = |e: String| format!("comparing the outputs failed: {e}");
    let columns = positional_columns(width);
    let dialect = adapter.dialect();
    let row_hash = dialect
        .row_hash_expr(&columns)
        .map_err(|e| failed(e.to_string()))?;
    let sql = format!(
        "SELECT \
         CAST(COALESCE(SUM(rocky_ic_nb), 0) AS BIGINT), \
         CAST(COALESCE(SUM(rocky_ic_nh), 0) AS BIGINT), \
         CAST(COALESCE(SUM(CASE WHEN rocky_ic_nb > rocky_ic_nh \
         THEN rocky_ic_nb - rocky_ic_nh ELSE 0 END), 0) AS BIGINT), \
         CAST(COALESCE(SUM(CASE WHEN rocky_ic_nh > rocky_ic_nb \
         THEN rocky_ic_nh - rocky_ic_nb ELSE 0 END), 0) AS BIGINT), \
         CAST(COALESCE(SUM(rocky_ic_hb), 0) AS {text}), \
         CAST(COALESCE(SUM(rocky_ic_hh), 0) AS {text}) \
         FROM (SELECT SUM(rocky_ic_b) AS rocky_ic_nb, SUM(rocky_ic_h) AS rocky_ic_nh, \
         SUM(rocky_ic_fb) AS rocky_ic_hb, SUM(rocky_ic_fh) AS rocky_ic_hh \
         FROM (SELECT {cols}, 1 AS rocky_ic_b, 0 AS rocky_ic_h, \
         {row_hash} AS rocky_ic_fb, 0 AS rocky_ic_fh {base_output} \
         UNION ALL \
         SELECT {cols}, 0, 1, 0, {row_hash} {head_output}) AS rocky_ic_u \
         GROUP BY {cols}) AS rocky_ic_g",
        text = dialect.string_type_name(),
        cols = columns.join(", "),
        base_output = output_of(base.sql, &columns),
        head_output = output_of(head.sql, &columns),
    );
    let row = single_row(adapter, &sql).await.map_err(failed)?;
    Ok(Comparison {
        base: Fingerprint {
            rows: count_at(&row, 0)?,
            hash_sum: text_at(&row, 4)?,
        },
        head: Fingerprint {
            rows: count_at(&row, 1)?,
            hash_sum: text_at(&row, 5)?,
        },
        only_base: count_at(&row, 2)?,
        only_head: count_at(&row, 3)?,
    })
}

async fn single_row(
    adapter: &dyn WarehouseAdapter,
    sql: &str,
) -> std::result::Result<Vec<serde_json::Value>, String> {
    let result = read_only(adapter, adapter.execute_query(sql)).await?;
    result
        .rows
        .into_iter()
        .next()
        .ok_or_else(|| "the statement returned no row".to_string())
}

fn count_at(row: &[serde_json::Value], i: usize) -> std::result::Result<u64, String> {
    match row.get(i) {
        Some(serde_json::Value::String(s)) => s
            .parse::<u64>()
            .map_err(|e| format!("bad count '{s}': {e}")),
        Some(serde_json::Value::Number(n)) => n.as_u64().ok_or_else(|| format!("bad count '{n}'")),
        other => Err(format!("bad count {other:?}")),
    }
}

fn text_at(row: &[serde_json::Value], i: usize) -> std::result::Result<String, String> {
    match row.get(i) {
        Some(serde_json::Value::String(s)) => Ok(s.clone()),
        other => Err(format!("bad fingerprint {other:?}")),
    }
}

/// Text-mode render for `rocky plan --intent` (table output).
pub(crate) fn render_text(check: &IntentCheckOutput) {
    println!();
    println!(
        "-- intent check: {} (vs {}, {}, experimental, report-only) --",
        check.intent.as_str(),
        check.base_ref,
        check.adapter
    );
    if check.models.is_empty() {
        println!("no changed models");
    }
    for m in &check.models {
        let verdict = match m.verdict {
            IntentVerdict::Match => "MATCH",
            IntentVerdict::Mismatch => "MISMATCH",
            IntentVerdict::Unverified => "UNVERIFIED",
        };
        let mut line = format!("[{verdict}] {}", m.model);
        if let Some(reason) = m.reason {
            line.push_str(&format!(" — {}", reason_str(reason)));
        }
        if let (Some(b), Some(h)) = (m.rows_base, m.rows_head) {
            line.push_str(&format!(" (rows: base {b}, head {h}"));
            if let (Some(ob), Some(oh)) = (m.rows_only_in_base, m.rows_only_in_head) {
                line.push_str(&format!("; only in base {ob}, only in head {oh}"));
            }
            line.push(')');
        }
        println!("{line}");
        if let Some(detail) = &m.detail {
            println!("    {detail}");
        }
        if let (Some(b), Some(h)) = (&m.schema_base, &m.schema_head) {
            println!("    base schema: {}", schema_str(b));
            println!("    head schema: {}", schema_str(h));
        }
        if !m.upstream_changed.is_empty() {
            println!(
                "    upstream also changed (not covered): {}",
                m.upstream_changed.join(", ")
            );
        }
    }
    println!(
        "summary: {} match, {} mismatch, {} unverified",
        check.summary.matched, check.summary.mismatch, check.summary.unverified
    );
    println!("note: {}", check.caveat);
}

fn schema_str(cols: &[IntentColumn]) -> String {
    cols.iter()
        .map(|c| format!("{} {}", c.name, c.data_type))
        .collect::<Vec<_>>()
        .join(", ")
}

fn reason_str(reason: IntentCheckReason) -> &'static str {
    match reason {
        IntentCheckReason::SchemaDiffers => "schema_differs",
        IntentCheckReason::RowsDiffer => "rows_differ",
        IntentCheckReason::ModelRemoved => "model_removed",
        IntentCheckReason::AdapterUnsupported => "adapter_unsupported",
        IntentCheckReason::NoBase => "no_base",
        IntentCheckReason::BaseUnavailable => "base_unavailable",
        IntentCheckReason::Nondeterministic => "nondeterministic",
        IntentCheckReason::UnsupportedStrategy => "unsupported_strategy",
        IntentCheckReason::BuildFailed => "build_failed",
    }
}

#[cfg(all(test, feature = "duckdb"))]
mod tests {
    use super::*;
    use rocky_duckdb::adapter::DuckDbWarehouseAdapter;

    fn side(sql: &str) -> Option<ModelSide> {
        Some(ModelSide {
            sql: sql.to_string(),
            build_sql: Ok(sql.to_string()),
            unsupported_strategy: None,
            shape: "FullRefresh -> t".to_string(),
        })
    }

    fn candidate(base: &str, head: &str) -> Candidate {
        Candidate {
            name: "m".to_string(),
            base: side(base),
            head: side(head),
            upstream_changed: Vec::new(),
        }
    }

    async fn seeded() -> DuckDbWarehouseAdapter {
        let adapter = DuckDbWarehouseAdapter::in_memory().expect("in-memory duckdb");
        adapter
            .execute_statement(
                "CREATE TABLE t AS SELECT * FROM (VALUES \
                 (1, 'a', 9.99), (2, 'a', 20.0), (3, 'b', NULL)) AS v(id, label, amount)",
            )
            .await
            .expect("seed");
        adapter
    }

    async fn check_one(
        adapter: &DuckDbWarehouseAdapter,
        adapter_type: &str,
        c: Candidate,
    ) -> ModelIntentVerdict {
        let out = check_candidates(
            PlanIntent::Refactor,
            "main",
            adapter_type,
            adapter,
            vec![c],
            None,
        )
        .await;
        assert_eq!(out.models.len(), 1);
        out.models.into_iter().next().expect("one verdict")
    }

    /// `sql` compared by the check, and by `EXCEPT ALL` over two tables. The
    /// counts are (base rows, head rows, only in base, only in head).
    async fn assert_as_except_all(base: &str, head: &str) -> ModelIntentVerdict {
        let adapter = seeded().await;
        let v = check_one(&adapter, "duckdb", candidate(base, head)).await;
        for (name, sql) in [("x_base", base), ("x_head", head)] {
            adapter
                .execute_statement(&format!("CREATE TABLE {name} AS {sql}"))
                .await
                .expect("build the expected side");
        }
        let expected = adapter
            .execute_query(
                "SELECT (SELECT count(*) FROM x_base), (SELECT count(*) FROM x_head), \
                 (SELECT count(*) FROM (FROM x_base EXCEPT ALL FROM x_head)), \
                 (SELECT count(*) FROM (FROM x_head EXCEPT ALL FROM x_base))",
            )
            .await
            .expect("EXCEPT ALL");
        let expected: Vec<Option<u64>> = (0..4)
            .map(|i| Some(count_at(&expected.rows[0], i).expect("count")))
            .collect();
        assert_eq!(
            vec![
                v.rows_base,
                v.rows_head,
                v.rows_only_in_base,
                v.rows_only_in_head
            ],
            expected,
            "{base} | {head} | {v:?}"
        );
        let equal = expected[2] == Some(0) && expected[3] == Some(0);
        assert_eq!(v.verdict == IntentVerdict::Match, equal, "{v:?}");
        v
    }

    #[tokio::test]
    async fn alias_refactor_matches_with_row_counts() {
        let adapter = seeded().await;
        let v = check_one(
            &adapter,
            "duckdb",
            candidate(
                "SELECT id, label FROM t",
                "WITH s AS (SELECT * FROM t) SELECT s.id, s.label FROM s AS s;",
            ),
        )
        .await;
        assert_eq!(v.verdict, IntentVerdict::Match, "{v:?}");
        assert_eq!(v.reason, None);
        assert_eq!((v.rows_base, v.rows_head), (Some(3), Some(3)));
        assert_eq!(
            (v.rows_only_in_base, v.rows_only_in_head),
            (Some(0), Some(0))
        );
    }

    #[tokio::test]
    async fn adapter_unsupported_does_no_io() {
        // A seeded adapter would build fine; the type says it is not DuckDB,
        // so the check must stop before any build.
        let adapter = seeded().await;
        let v = check_one(
            &adapter,
            "databricks",
            candidate("SELECT id FROM t", "SELECT id FROM t WHERE id > 1"),
        )
        .await;
        assert_eq!(v.verdict, IntentVerdict::Unverified);
        assert_eq!(v.reason, Some(IntentCheckReason::AdapterUnsupported));
        assert_eq!(v.rows_base, None, "no build may run off DuckDB");
    }

    #[tokio::test]
    async fn exercised_where_is_rows_differ_in_one_direction() {
        let adapter = seeded().await;
        let v = check_one(
            &adapter,
            "duckdb",
            candidate("SELECT id FROM t", "SELECT id FROM t WHERE amount > 10"),
        )
        .await;
        assert_eq!(v.verdict, IntentVerdict::Mismatch);
        assert_eq!(v.reason, Some(IntentCheckReason::RowsDiffer));
        assert_eq!(
            (v.rows_only_in_base, v.rows_only_in_head),
            (Some(2), Some(0))
        );
    }

    #[tokio::test]
    async fn rows_only_in_head_are_counted() {
        // The head adds a row. Only the head-minus-base direction sees it.
        let adapter = seeded().await;
        let v = check_one(
            &adapter,
            "duckdb",
            candidate("SELECT id FROM t", "SELECT id FROM t UNION ALL SELECT 1"),
        )
        .await;
        assert_eq!(v.verdict, IntentVerdict::Mismatch, "{v:?}");
        assert_eq!(
            (v.rows_only_in_base, v.rows_only_in_head),
            (Some(0), Some(1))
        );
    }

    #[tokio::test]
    async fn equal_count_value_swap_is_a_mismatch() {
        // Same row count, different multisets. A count-only check misses it.
        let adapter = seeded().await;
        let v = check_one(
            &adapter,
            "duckdb",
            candidate(
                "SELECT id, label FROM t",
                "SELECT id, CASE WHEN label = 'a' THEN 'z' ELSE label END AS label FROM t",
            ),
        )
        .await;
        assert_eq!(v.verdict, IntentVerdict::Mismatch);
        assert_eq!((v.rows_base, v.rows_head), (Some(3), Some(3)));
        assert_eq!(
            (v.rows_only_in_base, v.rows_only_in_head),
            (Some(2), Some(2))
        );
    }

    #[tokio::test]
    async fn duplicate_counts_are_part_of_the_multiset() {
        // Same rows as sets and the same count; only the duplicate moved.
        // Set EXCEPT would see no difference. EXCEPT ALL must.
        let adapter = seeded().await;
        let v = check_one(
            &adapter,
            "duckdb",
            candidate(
                "SELECT 1 AS x UNION ALL SELECT 1 UNION ALL SELECT 2",
                "SELECT 1 AS x UNION ALL SELECT 2 UNION ALL SELECT 2",
            ),
        )
        .await;
        assert_eq!(v.verdict, IntentVerdict::Mismatch, "{v:?}");
        assert_eq!(
            (v.rows_only_in_base, v.rows_only_in_head),
            (Some(1), Some(1))
        );
    }

    #[tokio::test]
    async fn type_change_is_schema_differs() {
        let adapter = seeded().await;
        let v = check_one(
            &adapter,
            "duckdb",
            candidate(
                "SELECT id, amount FROM t",
                "SELECT id, CAST(amount AS BIGINT) AS amount FROM t",
            ),
        )
        .await;
        assert_eq!(v.reason, Some(IntentCheckReason::SchemaDiffers));
        let base = v.schema_base.expect("base schema");
        let head = v.schema_head.expect("head schema");
        assert_eq!(base[1].name, "amount");
        assert_ne!(base[1].data_type, head[1].data_type);
    }

    #[tokio::test]
    async fn column_order_is_part_of_the_schema() {
        let adapter = seeded().await;
        let v = check_one(
            &adapter,
            "duckdb",
            candidate("SELECT id, label FROM t", "SELECT label, id FROM t"),
        )
        .await;
        assert_eq!(v.reason, Some(IntentCheckReason::SchemaDiffers));
    }

    #[tokio::test]
    async fn pinned_clock_is_caught_by_the_static_scan() {
        // DuckDB pins now() inside a statement, so the compare alone agrees.
        let adapter = seeded().await;
        let v = check_one(
            &adapter,
            "duckdb",
            candidate(
                "SELECT id, now() AS t FROM t",
                "SELECT t.id, now() AS t FROM t AS t",
            ),
        )
        .await;
        assert_eq!(v.reason, Some(IntentCheckReason::Nondeterministic));
    }

    #[tokio::test]
    async fn sampling_is_caught_by_the_probes() {
        // `USING SAMPLE` calls no listed builtin, so only the probes see it.
        let adapter = seeded().await;
        let sql = "SELECT x FROM range(100000) AS r(x) USING SAMPLE 10 ROWS";
        assert!(!rocky_sql::determinism::contains_volatile_builtin(
            sql,
            rocky_sql::dialect::ParseDialect::UNTARGETED
        ));
        let v = check_one(&adapter, "duckdb", candidate(sql, sql)).await;
        assert_eq!(v.verdict, IntentVerdict::Unverified, "{v:?}");
        assert_eq!(v.reason, Some(IntentCheckReason::Nondeterministic));
    }

    #[tokio::test]
    async fn a_failed_build_names_its_side() {
        let adapter = seeded().await;
        let v = check_one(
            &adapter,
            "duckdb",
            candidate(
                "SELECT id FROM t",
                "SELECT CAST('x' AS INTEGER) AS id FROM t",
            ),
        )
        .await;
        assert_eq!(v.reason, Some(IntentCheckReason::BuildFailed));
        assert!(
            v.detail
                .as_deref()
                .unwrap_or("")
                .contains("head build failed")
        );
        let v = check_one(
            &adapter,
            "duckdb",
            candidate(
                "SELECT CAST('x' AS INTEGER) AS id FROM t",
                "SELECT id FROM t",
            ),
        )
        .await;
        assert!(
            v.detail
                .as_deref()
                .unwrap_or("")
                .contains("base build failed"),
            "{v:?}"
        );
    }

    #[tokio::test]
    async fn a_second_statement_is_refused_not_run() {
        let adapter = seeded().await;
        let v = check_one(
            &adapter,
            "duckdb",
            candidate("SELECT id FROM t", "SELECT id FROM t; DROP TABLE t"),
        )
        .await;
        assert_eq!(v.reason, Some(IntentCheckReason::BuildFailed), "{v:?}");
        assert!(
            v.detail
                .as_deref()
                .is_some_and(|d| d.contains("more than one statement")),
            "the guard, not a failed build, must refuse it: {v:?}"
        );
        assert_eq!(v.rows_base, None, "no build may run");
        adapter
            .execute_query("SELECT count(*) FROM t")
            .await
            .expect("the table must survive");
    }

    /// DuckDB nests comments, so the quote below is inside a comment and the
    /// `;` ends a statement. Read without nesting, the quote hides the `;`.
    /// Mutation that must turn this red: pass `ParseDialect::UNTARGETED` to
    /// `has_statement_separator` in `static_verdict`.
    #[tokio::test]
    async fn a_nested_comment_does_not_hide_a_second_statement() {
        let adapter = seeded().await;
        let head = "SELECT id FROM t /* /* */ ' */ ; DROP TABLE t --'";
        let v = check_one(&adapter, "duckdb", candidate("SELECT id FROM t", head)).await;
        assert_eq!(v.reason, Some(IntentCheckReason::BuildFailed), "{v:?}");
        assert!(
            v.detail
                .as_deref()
                .is_some_and(|d| d.contains("more than one statement")),
            "the guard, not a failed build, must refuse it: {v:?}"
        );
        adapter
            .execute_query("SELECT count(*) FROM t")
            .await
            .expect("the table must survive");
    }

    /// A quote inside a dollar-quoted string must not hide a second
    /// statement. A `COPY ... TO` would otherwise write a file.
    #[tokio::test]
    async fn a_dollar_quoted_quote_does_not_hide_a_second_statement() {
        let adapter = seeded().await;
        let dir = tempfile::TempDir::new().unwrap();
        let out = dir.path().join("leak.csv");
        let head = format!(
            "SELECT $$ ' $$ AS a, id FROM t; COPY t TO '{}'",
            out.display()
        );
        let v = check_one(&adapter, "duckdb", candidate("SELECT id FROM t", &head)).await;
        assert_eq!(v.reason, Some(IntentCheckReason::BuildFailed), "{v:?}");
        assert!(!out.exists(), "the second statement must never run");
    }

    /// DuckDB's own query log holds every statement it ran.
    #[tokio::test]
    async fn the_check_sends_only_reads() {
        // (base, head, compares). The head probe of the last model fails.
        for (base, head, compares) in [
            ("SELECT id FROM t", "SELECT t.id FROM t", 1),
            ("SELECT id FROM t", "SELECT id FROM t WHERE id > 1", 1),
            ("SELECT id FROM t", "SELECT id, label FROM t", 0),
            (
                "SELECT id FROM t",
                "SELECT CAST('x' AS INTEGER) AS id FROM t",
                0,
            ),
        ] {
            let adapter = seeded().await;
            adapter
                .execute_statement("CALL enable_logging('QueryLog')")
                .await
                .expect("log");
            check_one(&adapter, "duckdb", candidate(base, head)).await;
            let log = adapter
                .execute_query("SELECT message FROM duckdb_logs() WHERE type = 'QueryLog'")
                .await
                .expect("read the log");
            let mut statements: Vec<&str> = log
                .rows
                .iter()
                .filter_map(|r| r[0].as_str())
                .filter(|q| !q.contains("enable_logging") && !q.contains("duckdb_logs"))
                .collect();
            // DuckDB logs one `DESCRIBE` twice.
            statements.dedup();

            // Each statement is a read, alone in a read-only transaction.
            assert_eq!(statements.len() % 3, 0, "{statements:#?}");
            let mut reads = Vec::new();
            for chunk in statements.chunks(3) {
                let [begin, q, end] = chunk else {
                    unreachable!("chunks of three");
                };
                assert_eq!((*begin, *end), ("BEGIN TRANSACTION READ ONLY", "ROLLBACK"));
                for word in ["CREATE", "DROP"] {
                    assert!(!q.to_uppercase().contains(word), "{word} in {q}");
                }
                reads.push(*q);
            }
            let count = |hit: &dyn Fn(&str) -> bool| reads.iter().filter(|q| hit(q)).count();
            let body = |sql: &str| format!("(\n{sql}\n)");
            let probe = |q: &str, sql: &str| {
                q.starts_with("SELECT ") && !q.contains("UNION ALL") && q.contains(&body(sql))
            };
            assert_eq!(count(&|q| q.starts_with("DESCRIBE SELECT ")), 2, "{head}");
            assert_eq!(count(&|q| probe(q, base)), PROBES as usize, "{head}");
            assert_eq!(count(&|q| probe(q, head)), 1, "{head}");
            assert_eq!(
                count(&|q| q.starts_with("SELECT ") && q.contains("UNION ALL")),
                compares,
                "{head}"
            );
            assert_eq!(
                reads.len(),
                2 + PROBES as usize + 1 + compares,
                "{reads:#?}"
            );
        }
    }

    #[tokio::test]
    async fn the_compare_agrees_with_except_all() {
        for (base, head) in [
            // Duplicates.
            (
                "SELECT unnest([1, 1, 1, 2]) AS x",
                "SELECT unnest([1, 2, 2, 3]) AS x",
            ),
            // NULLs, repeated and against the text 'NULL'.
            (
                "SELECT * FROM (VALUES (1, NULL), (1, NULL), (NULL, 'a')) AS v(a, b)",
                "SELECT * FROM (VALUES (1, NULL), (1, 'NULL'), (NULL, 'a')) AS v(a, b)",
            ),
            (
                "SELECT * FROM (VALUES (NULL, 1), (NULL, 1)) AS v(a, b)",
                "SELECT * FROM (VALUES (NULL, 1), (NULL, 1)) AS w(a, b)",
            ),
            // A value swap between two rows.
            (
                "SELECT * FROM (VALUES (1, 'a'), (2, 'b')) AS v(a, b)",
                "SELECT * FROM (VALUES (1, 'b'), (2, 'a')) AS v(a, b)",
            ),
            // NaN, and the two zeros.
            (
                "SELECT unnest(['nan'::DOUBLE, 0.0, 1.0]) AS x",
                "SELECT unnest(['nan'::DOUBLE, -0.0, 1.0]) AS x",
            ),
            (
                "SELECT 'nan'::DOUBLE AS x",
                "SELECT CAST(NULL AS DOUBLE) AS x",
            ),
            // Empty on one side, and on both.
            ("SELECT id FROM t", "SELECT id FROM t WHERE false"),
            (
                "SELECT id FROM t WHERE false",
                "SELECT id FROM t WHERE false",
            ),
            // Text that DuckDB compares without case.
            (
                "SELECT 'A' COLLATE NOCASE AS x",
                "SELECT 'a' COLLATE NOCASE AS x",
            ),
        ] {
            assert_as_except_all(base, head).await;
        }
    }

    #[tokio::test]
    async fn a_quoted_column_name_keeps_the_verdict() {
        let sql = r#"SELECT id AS "we ird"" (x)", label AS "select" FROM t"#;
        let v = assert_as_except_all(sql, sql).await;
        assert_eq!(v.verdict, IntentVerdict::Match, "{v:?}");
        let v = assert_as_except_all(sql, &format!("{sql} WHERE id > 1")).await;
        assert_eq!(v.reason, Some(IntentCheckReason::RowsDiffer), "{v:?}");
    }

    #[tokio::test]
    async fn a_repeated_column_name_keeps_the_verdict() {
        let sql = |a: &str, b: &str| {
            format!("SELECT {a}.id, {b}.id FROM t AS a JOIN t AS b ON a.id <= b.id")
        };
        let v = assert_as_except_all(&sql("a", "b"), &sql("a", "b")).await;
        assert_eq!(v.verdict, IntentVerdict::Match, "{v:?}");
        let v = assert_as_except_all(&sql("a", "b"), &sql("b", "a")).await;
        assert_eq!(v.reason, Some(IntentCheckReason::RowsDiffer), "{v:?}");
    }

    /// `DESCRIBE` does not run the SQL, so the schema difference is known
    /// first. The failure still wins.
    #[tokio::test]
    async fn a_runtime_failure_wins_over_a_schema_difference() {
        let adapter = seeded().await;
        let v = check_one(
            &adapter,
            "duckdb",
            candidate(
                "SELECT id FROM t",
                "SELECT CAST('x' AS INTEGER) AS other FROM t",
            ),
        )
        .await;
        assert_eq!(v.verdict, IntentVerdict::Unverified, "{v:?}");
        assert_eq!(v.reason, Some(IntentCheckReason::BuildFailed));
        assert!(
            v.detail
                .as_deref()
                .is_some_and(|d| d.contains("head build failed")),
            "{v:?}"
        );
    }

    #[tokio::test]
    async fn a_trailing_line_comment_still_runs() {
        let adapter = seeded().await;
        let v = check_one(
            &adapter,
            "duckdb",
            candidate("SELECT id FROM t -- base", "SELECT id FROM t; -- head"),
        )
        .await;
        // The `;` before the comment is refused before any query, as before.
        assert_eq!(v.reason, Some(IntentCheckReason::BuildFailed), "{v:?}");
        let v = check_one(
            &adapter,
            "duckdb",
            candidate("SELECT id FROM t -- base", "SELECT id FROM t -- head"),
        )
        .await;
        assert_eq!(v.verdict, IntentVerdict::Match, "{v:?}");
    }

    /// Every name the check writes into its SQL.
    const HELPER_NAMES: [&str; 13] = [
        "rocky_ic_q",
        "rocky_ic_r",
        "rocky_ic_u",
        "rocky_ic_g",
        "rocky_ic_c0",
        "rocky_ic_b",
        "rocky_ic_h",
        "rocky_ic_fb",
        "rocky_ic_fh",
        "rocky_ic_nb",
        "rocky_ic_nh",
        "rocky_ic_hb",
        "rocky_ic_hh",
    ];

    #[tokio::test]
    async fn a_helper_name_never_hides_a_table_or_a_column_of_the_model() {
        for name in HELPER_NAMES.into_iter().chain(["base", "head"]) {
            let adapter = seeded().await;
            adapter
                .execute_statement(&format!(
                    "CREATE TABLE {name} AS SELECT x, x AS {name} FROM range(5) AS r(x)"
                ))
                .await
                .expect("seed");
            let v = check_one(
                &adapter,
                "duckdb",
                candidate(
                    &format!("SELECT x, {name}.{name} FROM {name} WHERE x > 2"),
                    &format!("SELECT x, {name}.{name} FROM {name}"),
                ),
            )
            .await;
            assert_eq!(
                v.reason,
                Some(IntentCheckReason::RowsDiffer),
                "{name}: {v:?}"
            );
            assert_eq!((v.rows_base, v.rows_head), (Some(2), Some(5)), "{name}");
            assert_eq!(
                (v.rows_only_in_base, v.rows_only_in_head),
                (Some(0), Some(3))
            );
        }
    }

    #[tokio::test]
    async fn the_check_lends_no_column_to_the_model() {
        let adapter = seeded().await;
        for name in HELPER_NAMES {
            let sql = format!("SELECT {name} FROM t");
            let v = check_one(&adapter, "duckdb", candidate(&sql, &sql)).await;
            assert_eq!(
                v.reason,
                Some(IntentCheckReason::BuildFailed),
                "{name}: {v:?}"
            );
        }
    }

    /// The schema read already refuses such SQL, so this runs the probe and
    /// the compare without it. Mutation that must turn this red: a second
    /// item in the `FROM` clause of `output_of` that holds a helper name.
    #[tokio::test]
    async fn the_probe_and_the_compare_lend_no_column_to_the_model() {
        let adapter = seeded().await;
        let good = Side {
            label: "base",
            sql: "SELECT id FROM t",
        };
        for name in HELPER_NAMES {
            let sql = format!("SELECT {name} FROM t");
            let bad = Side {
                label: "head",
                sql: &sql,
            };
            for e in [
                fingerprint(&adapter, bad, 1).await.expect_err(name),
                compare(&adapter, good, bad, 1).await.expect_err(name),
                compare(&adapter, bad, good, 1).await.expect_err(name),
            ] {
                assert!(e.contains(&format!("column \"{name}\" not found")), "{e}");
            }
        }
        fingerprint(&adapter, good, 1).await.expect("probe");
        compare(&adapter, good, good, 1).await.expect("compare");
    }

    #[tokio::test]
    async fn the_probes_name_the_side_that_is_not_fixed() {
        let sample = "SELECT x FROM range(100000) AS r(x) USING SAMPLE 10 ROWS";
        let fixed = "SELECT x FROM range(10) AS r(x)";
        let adapter = seeded().await;
        for (base, head, side) in [(sample, fixed, "base"), (fixed, sample, "head")] {
            let v = check_one(&adapter, "duckdb", candidate(base, head)).await;
            assert_eq!(v.reason, Some(IntentCheckReason::Nondeterministic), "{v:?}");
            assert!(
                v.detail
                    .as_deref()
                    .is_some_and(|d| d.contains(&format!("two builds of the {side} SQL"))),
                "{v:?}"
            );
        }
    }

    /// Each text hides its `;` or `)` from Rocky's own scan and its parser.
    /// Inside the brackets of the check it would run a `DROP`, and no
    /// rollback would undo it. DuckDB's parser must refuse it.
    #[tokio::test]
    async fn text_that_is_not_one_query_never_runs() {
        let hidden = [
            // Nested comments.
            "SELECT 1 AS x /* /* */ ' */ ); DROP TABLE t; SELECT * FROM (SELECT 1 --'",
            // An escaped quote.
            r"SELECT E'\'' AS x); DROP TABLE t; SELECT * FROM (SELECT 'a' ",
            // A dollar-quote tag that is not ASCII.
            "SELECT $é$ ' $é$ AS x); DROP TABLE t; SELECT * FROM (SELECT 1 --'",
            // No second statement: it joins a subquery of the check.
            "SELECT 1 AS x) AS z(rocky_ic_c0) NATURAL JOIN (SELECT 1 AS rocky_ic_c0",
        ];
        for sql in hidden {
            for (base, head) in [("SELECT id FROM t", sql), (sql, "SELECT id FROM t")] {
                let adapter = seeded().await;
                let v = check_one(&adapter, "duckdb", candidate(base, head)).await;
                assert_eq!(v.verdict, IntentVerdict::Unverified, "{sql}: {v:?}");
                assert_eq!(v.reason, Some(IntentCheckReason::BuildFailed), "{sql}");
                assert_eq!(rows_in_t(&adapter).await, 3, "{sql}");
            }
        }
    }

    async fn rows_in_t(adapter: &DuckDbWarehouseAdapter) -> u64 {
        let r = adapter
            .execute_query("SELECT count(*) FROM t")
            .await
            .expect("the table must survive");
        count_at(&r.rows[0], 0).expect("count")
    }

    /// DuckDB refuses a write below the top level.
    #[tokio::test]
    async fn sql_that_writes_is_refused_and_writes_nothing() {
        for write in [
            "WITH x AS (INSERT INTO t VALUES (9, 'z', 1) RETURNING *) SELECT id FROM x",
            "WITH x AS (DELETE FROM t RETURNING *) SELECT id FROM x",
            "INSERT INTO t VALUES (9, 'z', 1) RETURNING id",
        ] {
            for (base, head) in [("SELECT id FROM t", write), (write, "SELECT id FROM t")] {
                let adapter = seeded().await;
                let v = check_one(&adapter, "duckdb", candidate(base, head)).await;
                assert_eq!(v.reason, Some(IntentCheckReason::BuildFailed), "{v:?}");
                assert_eq!(rows_in_t(&adapter).await, 3, "{write}");
            }
        }
    }

    /// The static scan reads the model SQL only, and DuckDB's parser accepts
    /// it. Mutation that must turn this red: a plain `BEGIN TRANSACTION`.
    #[tokio::test]
    async fn a_sequence_behind_a_view_or_a_macro_does_not_move() {
        for model in [
            "SELECT id FROM keyed WHERE k > 0",
            "SELECT id, next_key() AS k FROM t",
        ] {
            for (base, head) in [("SELECT id FROM t", model), (model, "SELECT id FROM t")] {
                let adapter = seeded().await;
                for setup in [
                    "CREATE SEQUENCE sq",
                    "CREATE VIEW keyed AS SELECT id, nextval('sq') AS k FROM t",
                    "CREATE MACRO next_key() AS nextval('sq')",
                ] {
                    adapter.execute_statement(setup).await.expect(setup);
                }
                let v = check_one(&adapter, "duckdb", candidate(base, head)).await;
                assert_eq!(v.verdict, IntentVerdict::Unverified, "{model}: {v:?}");
                assert_eq!(v.reason, Some(IntentCheckReason::BuildFailed), "{v:?}");
                assert!(
                    v.detail.as_deref().is_some_and(|d| d.contains("read-only")),
                    "{v:?}"
                );
                // The next value is the first one, so nothing took a value.
                let next = adapter
                    .execute_query("SELECT nextval('sq')")
                    .await
                    .expect("no transaction is left open");
                assert_eq!(count_at(&next.rows[0], 0), Ok(1), "{model}");
            }
        }
    }

    /// The static scan reads the model SQL only. The probes run as separate
    /// statements, so a clock behind a view moves between them.
    #[tokio::test]
    async fn a_clock_behind_a_view_is_caught_by_the_probes() {
        let adapter = seeded().await;
        adapter
            .execute_statement("CREATE VIEW v AS SELECT id, now() AS loaded_at FROM t")
            .await
            .expect("view");
        let v = check_one(
            &adapter,
            "duckdb",
            candidate("SELECT * FROM v", "SELECT w.* FROM v AS w"),
        )
        .await;
        assert_eq!(v.verdict, IntentVerdict::Unverified, "{v:?}");
        assert_eq!(v.reason, Some(IntentCheckReason::Nondeterministic));
        assert!(
            v.detail
                .as_deref()
                .is_some_and(|d| d.contains("both have 3 rows, but the values differ")),
            "{v:?}"
        );
    }

    /// DuckDB must create a type to run a `PIVOT` with no value list, so the
    /// check cannot run it read-only. With the list, it can. Rocky's parser
    /// refuses such a model before the check, so this is a second guard.
    #[tokio::test]
    async fn a_pivot_needs_its_value_list() {
        let adapter = seeded().await;
        let sql = "PIVOT t ON label USING sum(id) GROUP BY amount";
        let v = check_one(&adapter, "duckdb", candidate(sql, sql)).await;
        assert_eq!(v.reason, Some(IntentCheckReason::BuildFailed), "{v:?}");
        let sql = "PIVOT t ON label IN ('a', 'b') USING sum(id) GROUP BY amount";
        let v = check_one(&adapter, "duckdb", candidate(sql, sql)).await;
        assert_eq!(v.verdict, IntentVerdict::Match, "{v:?}");
    }

    /// DuckDB, except that a query holding `fail_on` fails.
    struct FailingQuery {
        inner: DuckDbWarehouseAdapter,
        fail_on: &'static str,
    }

    #[async_trait::async_trait]
    impl WarehouseAdapter for FailingQuery {
        fn dialect(&self) -> &dyn SqlDialect {
            self.inner.dialect()
        }
        async fn execute_statement(&self, sql: &str) -> rocky_core::traits::AdapterResult<()> {
            self.inner.execute_statement(sql).await
        }
        async fn execute_query(
            &self,
            sql: &str,
        ) -> rocky_core::traits::AdapterResult<rocky_core::traits::QueryResult> {
            if sql.contains(self.fail_on) {
                return Err(rocky_core::traits::AdapterError::msg("refused by the test"));
            }
            self.inner.execute_query(sql).await
        }
        async fn describe_table(
            &self,
            table: &rocky_ir::TableRef,
        ) -> rocky_core::traits::AdapterResult<Vec<ColumnInfo>> {
            self.inner.describe_table(table).await
        }
        async fn describe_query(
            &self,
            sql: &str,
        ) -> rocky_core::traits::AdapterResult<Vec<ColumnInfo>> {
            self.inner.describe_query(sql).await
        }
    }

    #[tokio::test]
    async fn a_failed_compare_is_never_a_match() {
        // Only the compare statement holds `UNION ALL`.
        for (fail_on, detail) in [
            ("UNION ALL", "comparing the outputs failed: refused"),
            ("rocky_ic_r", "the base build failed: refused"),
        ] {
            let adapter = FailingQuery {
                inner: seeded().await,
                fail_on,
            };
            let out = check_candidates(
                PlanIntent::Refactor,
                "main",
                "duckdb",
                &adapter,
                vec![candidate("SELECT id FROM t", "SELECT id FROM t")],
                None,
            )
            .await;
            let v = &out.models[0];
            assert_eq!(v.verdict, IntentVerdict::Unverified, "{v:?}");
            assert_eq!(v.reason, Some(IntentCheckReason::BuildFailed));
            assert!(
                v.detail.as_deref().is_some_and(|d| d.contains(detail)),
                "{v:?}"
            );
        }
    }

    /// A `match` states its limits: a changed target or materialization is
    /// outside the check, and an empty output exercised nothing.
    #[tokio::test]
    async fn a_match_states_what_it_does_not_cover() {
        let adapter = seeded().await;
        let mut moved = candidate("SELECT id FROM t", "SELECT id FROM t");
        if let Some(head) = moved.head.as_mut() {
            head.shape = "View -> t2".to_string();
        }
        let out = check_candidates(
            PlanIntent::Refactor,
            "main",
            "duckdb",
            &adapter,
            vec![moved],
            None,
        )
        .await;
        let v = &out.models[0];
        assert_eq!(v.verdict, IntentVerdict::Match, "{v:?}");
        assert!(
            v.detail
                .as_deref()
                .is_some_and(|d| d.contains("materialization or target")),
            "{v:?}"
        );

        let empty = candidate(
            "SELECT id FROM t WHERE false",
            "SELECT id FROM t WHERE 1 = 0",
        );
        let out = check_candidates(
            PlanIntent::Refactor,
            "main",
            "duckdb",
            &adapter,
            vec![empty],
            None,
        )
        .await;
        let v = &out.models[0];
        assert_eq!(v.verdict, IntentVerdict::Match, "{v:?}");
        assert!(
            v.detail.as_deref().is_some_and(|d| d.contains("empty")),
            "{v:?}"
        );
    }

    #[test]
    fn statement_separator_scan_reads_dollar_quotes() {
        assert!(has_statement_separator(
            "SELECT $$ ' $$; SELECT 1",
            rocky_sql::dialect::ParseDialect::UNTARGETED
        ));
        assert!(has_statement_separator(
            "SELECT $q$ ; $q$ AS a; SELECT 1",
            rocky_sql::dialect::ParseDialect::UNTARGETED
        ));
        assert!(!has_statement_separator(
            "SELECT $q$ ; ' $q$ AS a",
            rocky_sql::dialect::ParseDialect::UNTARGETED
        ));
        assert!(!has_statement_separator(
            "SELECT $1 AS a",
            rocky_sql::dialect::ParseDialect::UNTARGETED
        ));
        assert!(!has_statement_separator(
            "SELECT ';' AS a -- ;",
            rocky_sql::dialect::ParseDialect::UNTARGETED
        ));
    }

    #[tokio::test]
    async fn missing_sides_and_base_errors() {
        let adapter = seeded().await;
        let removed = Candidate {
            head: None,
            ..candidate("SELECT id FROM t", "")
        };
        let v = check_one(&adapter, "duckdb", removed).await;
        assert_eq!(
            (v.verdict, v.reason),
            (
                IntentVerdict::Mismatch,
                Some(IntentCheckReason::ModelRemoved)
            )
        );
        let added = Candidate {
            base: None,
            ..candidate("", "SELECT id FROM t")
        };
        let v = check_one(&adapter, "duckdb", added).await;
        assert_eq!(
            (v.verdict, v.reason),
            (IntentVerdict::Unverified, Some(IntentCheckReason::NoBase))
        );
        let out = check_candidates(
            PlanIntent::Refactor,
            "main",
            "duckdb",
            &adapter,
            vec![candidate("SELECT id FROM t", "SELECT id FROM t")],
            Some("no model files found at base ref 'main'"),
        )
        .await;
        assert_eq!(
            out.models[0].reason,
            Some(IntentCheckReason::BaseUnavailable)
        );
        assert_eq!(out.summary.unverified, 1);
    }

    #[tokio::test]
    async fn unsupported_strategy_is_unverified() {
        let adapter = seeded().await;
        let mut c = candidate("SELECT id FROM t", "SELECT id FROM t");
        if let Some(head) = c.head.as_mut() {
            head.unsupported_strategy = Some("incremental");
        }
        let v = check_one(&adapter, "duckdb", c).await;
        assert_eq!(v.reason, Some(IntentCheckReason::UnsupportedStrategy));
    }

    #[test]
    fn snapshot_models_are_an_unsupported_strategy() {
        let ir = ModelIr::transformation(
            rocky_ir::TargetRef {
                catalog: "c".into(),
                schema: "s".into(),
                table: "snap".into(),
            },
            MaterializationStrategy::Snapshot(Box::new(rocky_ir::snapshot::SnapshotSpec {
                unique_key: vec!["id".into()],
                change: rocky_ir::snapshot::SnapshotChangeStrategy::Check {
                    check_cols: rocky_ir::snapshot::SnapshotCheckColumns::All,
                    updated_at: None,
                },
                hard_deletes: rocky_ir::snapshot::SnapshotHardDeletes::Ignore,
                meta_columns: rocky_ir::snapshot::SnapshotMetaColumns::default(),
                valid_to_current: None,
            })),
            Vec::new(),
            "SELECT id FROM t".into(),
            rocky_ir::GovernanceConfig {
                permissions_file: None,
                auto_create_catalogs: false,
                auto_create_schemas: false,
            },
            None,
            None,
        );
        assert_eq!(unsupported_strategy(&ir), Some("snapshot"));
    }

    #[test]
    fn statement_separator_ignores_literals_and_comments() {
        assert!(has_statement_separator(
            "SELECT 1; DROP TABLE t",
            rocky_sql::dialect::ParseDialect::UNTARGETED
        ));
        assert!(!has_statement_separator(
            "SELECT ';' AS s -- a; b\n FROM t",
            rocky_sql::dialect::ParseDialect::UNTARGETED
        ));
        assert!(!has_statement_separator(
            "SELECT \"a;b\" FROM t /* ; */",
            rocky_sql::dialect::ParseDialect::UNTARGETED
        ));
        assert!(!has_statement_separator(
            subquery_body("SELECT 1;\n"),
            rocky_sql::dialect::ParseDialect::UNTARGETED
        ));
    }

    #[test]
    fn output_shape_is_snake_case_and_skips_empty_fields() {
        let out = IntentCheckOutput {
            intent: PlanIntent::Refactor,
            base_ref: "main".into(),
            adapter: "duckdb".into(),
            probes: PROBES,
            caveat: INTENT_CHECK_CAVEAT.into(),
            models: vec![empty_verdict(
                "m",
                IntentVerdict::Mismatch,
                Some(IntentCheckReason::RowsDiffer),
                None,
            )],
            summary: IntentCheckSummary {
                matched: 0,
                mismatch: 1,
                unverified: 0,
            },
        };
        let json = serde_json::to_value(&out).expect("serialize");
        assert_eq!(json["intent"], "refactor");
        assert_eq!(json["models"][0]["verdict"], "mismatch");
        assert_eq!(json["models"][0]["reason"], "rows_differ");
        assert!(json["models"][0].get("upstream_changed").is_none());
        assert_eq!(json["summary"]["match"], 0);
        assert!(
            json["caveat"]
                .as_str()
                .unwrap_or("")
                .contains("not a proof")
        );
    }
}

/// #3009: see [`super::warehouse_reading_fixture`].
#[cfg(test)]
mod warehouse_reading_tests {
    use super::super::warehouse_reading_fixture::*;

    /// Mutation that must turn this red: compile either side with default
    /// dialects in `run_intent_check`.
    #[cfg(feature = "duckdb")]
    #[tokio::test]
    async fn the_intent_check_reads_as_the_warehouse_does() {
        let fx = committed_fixture();
        let adapter = rocky_duckdb::adapter::DuckDbWarehouseAdapter::in_memory().expect("duckdb");
        let output = super::run_intent_check(
            crate::output::PlanIntent::Refactor,
            "HEAD",
            &fx.models,
            None,
            "duckdb",
            &adapter,
            &fx.dialects(),
        )
        .await;
        let output = format!("{:?}", output.expect("the working tree compiles"));
        assert!(!output.contains("did not compile"), "{output}");
    }
}

/// #3253: the check compares each side with its own surrogate key columns.
/// Both tests run `run_intent_check` against a real git base.
#[cfg(all(test, feature = "duckdb"))]
mod surrogate_key_tests {
    use super::*;
    use std::process::Command;

    const SQL: &str = "SELECT * FROM (VALUES (1, 7), (2, 8)) AS v(a, b)\n";

    fn sidecar(key: &str) -> String {
        format!(
            "name = \"m\"\n[strategy]\ntype = \"full_refresh\"\n\
             [target]\ncatalog = \"c\"\nschema = \"s\"\ntable = \"m\"\n{key}"
        )
    }

    fn key(columns: &str) -> String {
        format!("[[surrogate_key]]\nname = \"k\"\ncolumns = {columns}\n")
    }

    /// Commit model `m` with `base_key`, then write `head_sql` and `head_key`
    /// to the working tree and run the check.
    async fn run(base_key: &str, head_sql: &str, head_key: &str) -> IntentCheckOutput {
        run_sidecars(&sidecar(base_key), head_sql, &sidecar(head_key)).await
    }

    async fn run_sidecars(base: &str, head_sql: &str, head: &str) -> IntentCheckOutput {
        let dir = tempfile::tempdir().unwrap();
        let models = dir.path().join("models");
        std::fs::create_dir(&models).unwrap();
        std::fs::write(models.join("m.sql"), SQL).unwrap();
        std::fs::write(models.join("m.toml"), base).unwrap();
        for args in [
            &["init", "-q"][..],
            &["add", "."][..],
            &[
                "-c",
                "user.name=t",
                "-c",
                "user.email=t@example.com",
                "-c",
                "commit.gpgsign=false",
                "commit",
                "-qm",
                "base",
            ][..],
        ] {
            let status = Command::new("git")
                .args(args)
                .current_dir(dir.path())
                .status()
                .unwrap();
            assert!(status.success(), "git {args:?}");
        }
        std::fs::write(models.join("m.sql"), head_sql).unwrap();
        std::fs::write(models.join("m.toml"), head).unwrap();
        let adapter = rocky_duckdb::adapter::DuckDbWarehouseAdapter::in_memory().expect("duckdb");
        run_intent_check_in(
            Some(dir.path()),
            PlanIntent::Refactor,
            "HEAD",
            &models,
            None,
            "duckdb",
            &adapter,
            &Default::default(),
        )
        .await
        .expect("the working tree compiles")
    }

    fn only(out: &IntentCheckOutput) -> &ModelIntentVerdict {
        assert_eq!(out.models.len(), 1, "{out:?}");
        &out.models[0]
    }

    #[tokio::test]
    async fn a_change_to_the_inputs_of_a_key_is_a_mismatch() {
        let out = run(&key("[\"a\"]"), SQL, &key("[\"a\", \"b\"]")).await;
        let v = only(&out);
        assert_eq!(
            (v.verdict, v.reason),
            (IntentVerdict::Mismatch, Some(IntentCheckReason::RowsDiffer)),
            "{v:?}"
        );
    }

    #[tokio::test]
    async fn a_refactor_that_keeps_its_key_matches() {
        let head = "SELECT v.a, v.b FROM (VALUES (1, 7), (2, 8)) AS v(a, b)\n";
        let out = run(&key("[\"a\"]"), head, &key("[\"a\"]")).await;
        let v = only(&out);
        assert_eq!(v.verdict, IntentVerdict::Match, "{v:?}");
        assert_eq!(v.rows_head, Some(2));
    }

    #[tokio::test]
    async fn an_added_key_is_a_schema_difference() {
        let out = run("", SQL, &key("[\"a\"]")).await;
        let v = only(&out);
        assert_eq!(v.reason, Some(IntentCheckReason::SchemaDiffers), "{v:?}");
    }

    /// The check cannot build a `time_interval` model, but a changed key
    /// still changes its table, so the model is listed (#3257).
    #[tokio::test]
    async fn a_changed_key_of_a_time_interval_model_is_reported() {
        let time_interval = |columns: &str| {
            sidecar(&key(columns)).replace(
                "type = \"full_refresh\"",
                "type = \"time_interval\"\ntime_column = \"a\"\ngranularity = \"day\"",
            )
        };
        let out = run_sidecars(&time_interval("[\"a\"]"), SQL, &time_interval("[\"b\"]")).await;
        let v = only(&out);
        assert_eq!(
            (v.verdict, v.reason),
            (
                IntentVerdict::Unverified,
                Some(IntentCheckReason::UnsupportedStrategy)
            ),
            "{v:?}"
        );
    }

    #[tokio::test]
    async fn a_key_that_cannot_be_read_is_reported_as_unverified() {
        let out = run(&key("[\"a\"]"), SQL, &key("[]")).await;
        let v = only(&out);
        assert_eq!(
            (v.verdict, v.reason),
            (
                IntentVerdict::Unverified,
                Some(IntentCheckReason::BuildFailed)
            ),
            "{v:?}"
        );
        assert!(
            v.detail
                .as_deref()
                .is_some_and(|d| d.contains("the head side's [[surrogate_key]]")),
            "{v:?}"
        );
    }
}
