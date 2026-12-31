//! Type checking across the DAG.
//!
//! Propagates inferred types through the semantic graph AND walks SQL AST
//! expressions to infer types from CAST, aggregations, arithmetic, literals,
//! CASE/WHEN, and comparisons. Detects type mismatches, join key
//! incompatibilities, and provides diagnostics with suggestions.

use rocky_sql::dialect::{ParseDialect, is_as_written_literal};
use rocky_sql::lineage::calls_expanding_function;
use std::cell::{Cell, RefCell};
use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

use indexmap::IndexMap;
use rayon::prelude::*;
use sqlparser::ast::{
    self, Expr, InTarget, SelectItem, SetExpr, SetQuantifier, Statement, TableFactor,
};

use crate::compile::default_type_mapper;
use crate::diagnostic::{
    Diagnostic, E001, E020, E021, E022, E023, E024, E025, E026, E035, E037, E046, I001, I002,
    SourceSpan, W001, W002, W004, W005, W006, W024, W046, W056, W072, W075, W076,
};
use crate::operand_check::{OperandDialect, OperandTarget, TargetDialects};
use crate::semantic::{ModelSchema, NamedRead, SemanticGraph};
use crate::types::{
    DecimalOp, InferredType, RockyType, TypedColumn, arithmetic_result_type, common_supertype_of,
};
use crate::with_names::ColumnNames;
use rocky_core::column_map::{CiKey, CiStr};
use rocky_ir::dag::{self, DagNode};
use rocky_sql::with_names::{NameRules, WithNames, WithRead, same_name};

/// A reference location: which file and where in the source.
#[derive(Debug, Clone)]
pub struct RefLocation {
    pub file: PathBuf,
    pub line: usize,
    pub col: usize,
    pub end_col: usize,
}

/// Tracks where models and columns are referenced across the project.
#[derive(Debug, Default)]
pub struct ReferenceMap {
    /// model_name → locations where it appears in FROM/JOIN clauses.
    pub model_refs: HashMap<String, Vec<RefLocation>>,
    /// (model_name, column_name) → locations where the column is referenced.
    pub column_refs: HashMap<(String, String), Vec<RefLocation>>,
    /// model_name → location of its definition (the file itself).
    pub model_defs: HashMap<String, RefLocation>,
}

/// Result of type checking a project.
#[derive(Debug)]
pub struct TypeCheckResult {
    /// Per-model typed column schemas.
    pub typed_models: IndexMap<String, Vec<TypedColumn>>,
    /// Diagnostics from type checking.
    pub diagnostics: Vec<Diagnostic>,
    /// Reference map for Find References / Rename.
    pub reference_map: ReferenceMap,
    /// Wall-clock typecheck duration per model, in milliseconds.
    /// Empty entries are treated as `0` by callers; absent keys mean
    /// the model wasn't typechecked (e.g., source schemas injected
    /// directly via `source_schemas`).
    pub model_typecheck_ms: HashMap<String, u64>,
    /// The source schemas whose name a project model also has (#2674). In
    /// [`Self::typed_models`] the model's columns replace them, but a read of
    /// that name that does not bind to the model reaches the source table.
    /// See [`Relations`].
    pub shadowed_sources: HashMap<String, Vec<TypedColumn>>,
}

/// The source schemas a project model's name shadows in the typed map
/// (#2674).
fn shadowed_sources(
    graph: &SemanticGraph,
    source_schemas: &HashMap<String, Vec<TypedColumn>>,
) -> HashMap<String, Vec<TypedColumn>> {
    source_schemas
        .iter()
        .filter(|(name, _)| graph.models.contains_key(name.as_str()))
        .map(|(name, columns)| (name.clone(), columns.clone()))
        .collect()
}

/// The columns a table read in a model's SQL reaches when it runs (#2674).
///
/// The typed map holds every source schema, each replaced by a project model
/// of the same name once that model is typed. A read spelled with a model's
/// name reaches that model only when it binds to it: a bare read reaches the
/// table a model WRITES (#1354), and `depends_on` orders a run without
/// rewriting a read. Any other read of that name reaches the table of that
/// name, so it takes the source schema the model's columns replaced. Before
/// this, the read took whichever the typed map held when the reader's DAG
/// layer ran.
///
/// Every lookup of a table read goes through here, keyed by its READER, so a
/// lineage edge is resolved with the bindings of the model whose SQL holds it.
#[derive(Clone, Copy)]
pub(crate) struct Relations<'a> {
    graph: &'a SemanticGraph,
    typed: &'a IndexMap<String, Vec<TypedColumn>>,
    /// Column positions for `typed`, when the caller keeps them.
    typed_index: Option<&'a HashMap<String, HashMap<String, usize>>>,
    shadowed: &'a HashMap<String, Vec<TypedColumn>>,
    /// The project's models by name, to resolve a qualified read of an
    /// upstream model's target. `None`: a qualified read is looked up as
    /// spelled.
    model_by_name: Option<&'a HashMap<&'a str, &'a rocky_core::models::Model>>,
}

/// Where a read's columns are.
enum Reach {
    /// The typed map, under this key.
    Typed(String),
    /// The source schema of the table: the one a same-named model shadows,
    /// or the one of that name, or of that name in the default schema.
    Source,
    /// Nothing the type checker can name: the read is not one the bindings
    /// list.
    Unknown,
}

impl<'a> Relations<'a> {
    pub(crate) fn new(
        graph: &'a SemanticGraph,
        typed: &'a IndexMap<String, Vec<TypedColumn>>,
        typed_index: Option<&'a HashMap<String, HashMap<String, usize>>>,
        shadowed: &'a HashMap<String, Vec<TypedColumn>>,
        model_by_name: Option<&'a HashMap<&'a str, &'a rocky_core::models::Model>>,
    ) -> Self {
        Relations {
            graph,
            typed,
            typed_index,
            shadowed,
            model_by_name,
        }
    }

    /// The source schema of the table `read`.
    fn source(&self, read: &str) -> Option<&'a [TypedColumn]> {
        let bare = if self.graph.models.contains_key(read) {
            self.shadowed.get(read)
        } else {
            self.typed.get(read)
        };
        bare.or_else(|| {
            // A warehouse schema cache is keyed `<schema>.<table>`.
            let [qualified, bare] = self.graph.default_schema.as_ref()?.cache_keys(read)?;
            self.typed.get(&qualified).or_else(|| self.typed.get(&bare))
        })
        .map(Vec::as_slice)
    }

    /// The model `reader`'s bare `read` is bound to, when it writes the
    /// default schema and Rocky knows that schema.
    fn bound_in_default_schema(&self, reader: &str, read: &str) -> Option<&'a str> {
        let default = self.graph.default_schema.as_ref()?;
        let model = self.graph.model_schema(reader)?.bound_model(read)?;
        default.writers.contains(model).then_some(model)
    }

    /// [`Self::reach_by_binding`], less a model's table that the read's
    /// spelling misses on a warehouse that matches names exactly.
    fn reach(&self, reader: &str, read: &str) -> Reach {
        match self.reach_by_binding(reader, read) {
            Reach::Typed(model)
                if !read.contains('.')
                    && self.graph.models.contains_key(&model)
                    && self
                        .graph
                        .default_schema
                        .as_ref()
                        .is_some_and(|d| !d.spells(&model, read)) =>
            {
                Reach::Unknown
            }
            reach => reach,
        }
    }

    fn reach_by_binding(&self, reader: &str, read: &str) -> Reach {
        let reader_schema = self.graph.model_schema(reader);
        // A qualified read of an upstream model's own target table
        // (`FROM analytics.main.customer_ltv`) types from that model.
        if read.contains('.') {
            let model = reader_schema
                .zip(self.model_by_name)
                .and_then(|(s, by_name)| {
                    qualified_upstream_model(read, &s.upstream, by_name, s.exact_names)
                });
            return Reach::Typed(model.unwrap_or(read).to_string());
        }
        let named = reader_schema.map_or(NamedRead::NotComputed, |s| s.named_read(read));
        // A model's read of its own name (an incremental self-read) reads the
        // table as it is before the run writes it: typed from the source
        // schema cache of that name, or unknown when the cache has none
        // (#2695). Never from the model's own output: that is what the run is
        // computing, and it is the table only when the model writes the
        // connection's default schema. `resolve.rs` never binds a read to its
        // reader, so a self-read binds to no model, or to a sibling that
        // writes a table of that name.
        let other_model = || {
            self.bound_in_default_schema(reader, read)
                .map_or(Reach::Unknown, |model| Reach::Typed(model.to_string()))
        };
        if read == reader {
            return match named {
                NamedRead::OtherModel => other_model(),
                NamedRead::Local => Reach::Unknown,
                NamedRead::ThatModel
                | NamedRead::Source
                | NamedRead::Unlisted
                | NamedRead::NotComputed => Reach::Source,
            };
        }
        if !self.graph.models.contains_key(read) {
            if let Some(model) = self.bound_in_default_schema(reader, read) {
                return Reach::Typed(model.to_string());
            }
            if self.graph.default_schema.is_some()
                && reader_schema.is_some_and(|s| s.reads_table(read))
            {
                return Reach::Source;
            }
            return Reach::Typed(read.to_string());
        }
        match named {
            NamedRead::ThatModel | NamedRead::NotComputed => Reach::Typed(read.to_string()),
            NamedRead::Source => Reach::Source,
            NamedRead::OtherModel => other_model(),
            NamedRead::Local => Reach::Unknown,
            NamedRead::Unlisted => {
                debug_assert!(
                    false,
                    "#2674: the type checker reads `{read}` in `{reader}`, \
                     which the read bindings do not list"
                );
                Reach::Unknown
            }
        }
    }

    /// The columns `reader`'s read spelled `read` reaches.
    pub(crate) fn get(&self, reader: &str, read: &str) -> Option<&'a [TypedColumn]> {
        match self.reach(reader, read) {
            Reach::Typed(key) => self.typed.get(&key).map(Vec::as_slice),
            Reach::Source => self.source(read),
            Reach::Unknown => None,
        }
    }

    /// The type of `column` when the relation `reader` reaches has several
    /// columns that differ from it only in case (`N` and `n`) and they do not
    /// agree. Which one the warehouse reads is not settled by the spelling:
    /// DuckDB reads the first and stores the later one as `n_1` (#3278).
    /// The answer keeps a type only when all of them have it, and is nullable
    /// when any is. `None`: there is nothing to settle, as on a warehouse
    /// that matches names as spelled.
    pub(crate) fn case_twins(
        &self,
        reader: &str,
        read: &str,
        column: &str,
        names: ColumnNames,
    ) -> Option<(RockyType, bool)> {
        if names == ColumnNames::AsSpelled {
            return None;
        }
        let mut twins = self
            .get(reader, read)?
            .iter()
            .filter(|c| c.name.eq_ignore_ascii_case(column));
        let first = twins.next()?;
        let mut same_type = true;
        let mut nullable = first.nullable;
        let mut found = false;
        for twin in twins {
            found = true;
            same_type &= twin.data_type == first.data_type;
            nullable |= twin.nullable;
        }
        if !found || (same_type && nullable == first.nullable) {
            return None;
        }
        let data_type = if same_type {
            first.data_type.clone()
        } else {
            RockyType::Unknown
        };
        Some((data_type, nullable))
    }

    /// The column `column` of what `reader`'s read spelled `read` reaches.
    pub(crate) fn column(&self, reader: &str, read: &str, column: &str) -> Option<&'a TypedColumn> {
        match self.reach(reader, read) {
            Reach::Typed(key) => {
                let columns = self.typed.get(&key)?;
                match self.typed_index {
                    Some(index) => index
                        .get(&key)
                        .and_then(|i| i.get(column))
                        .map(|&i| &columns[i]),
                    None => columns.iter().find(|c| c.name == column),
                }
            }
            Reach::Source => self.source(read)?.iter().find(|c| c.name == column),
            Reach::Unknown => None,
        }
    }

    /// The columns of upstream model `upstream`, for checks that walk a
    /// reader's upstream models (join keys, `E001`): `None` when no read of
    /// the reader reaches that model (#3059).
    pub(crate) fn upstream(&self, reader: &str, upstream: &str) -> Option<&'a [TypedColumn]> {
        if self
            .graph
            .model_schema(reader)
            .is_some_and(|s| !s.reads_model(upstream))
            || self
                .graph
                .default_schema
                .as_ref()
                .is_some_and(|d| !d.reaches(reader, upstream))
        {
            return None;
        }
        self.typed.get(upstream).map(Vec::as_slice)
    }

    /// Whether `reader`'s read spelled `read` reaches a project model's
    /// output, rather than a table outside the project.
    fn reaches_model(&self, reader: &str, read: &str) -> bool {
        match self.reach(reader, read) {
            Reach::Typed(key) => self.graph.model_schema(&key).is_some(),
            Reach::Source | Reach::Unknown => false,
        }
    }
}

/// Scope for resolving column types during expression inference.
///
/// §P3.8: keys are `CiKey` (case-insensitive, owned; see
/// `rocky_core::column_map`) so `lookup` / `lookup_qualified` can `.get()`
/// via `CiStr::new(name)` without allocating a lowercased `String` per
/// call. `qualified` is nested `HashMap<CiKey, HashMap<CiKey, V>>` so the
/// table + column keys look up independently (a flat `(String, String)`
/// key would need `format!("{table}.{col}")` at the lookup site and
/// re-introduce the allocation).
#[derive(Clone)]
pub(crate) struct TypeScope {
    /// column_name → (type, nullable) for all columns in scope.
    columns: HashMap<CiKey<'static>, (RockyType, bool)>,
    /// table → { column → (type, nullable) } for qualified references.
    qualified: HashMap<CiKey<'static>, HashMap<CiKey<'static>, (RockyType, bool)>>,
    /// Bare column names whose type is a guess: a CTE or derived-table
    /// column built from an expression that is not exact (see
    /// [`has_exact_type`]). A column read from a table or a model is exact.
    inexact: HashSet<CiKey<'static>>,
    /// table → columns whose type is a guess, for qualified references.
    qualified_inexact: HashMap<CiKey<'static>, HashSet<CiKey<'static>>>,
    /// Nullable bits of bare case twins (`day` beside `DAY`), by spelling.
    /// Filled only where case counts ([`ColumnNames::AsSpelled`]). The maps
    /// above fold the two into one unknown, nullable entry, which would call
    /// a `NOT NULL` column nullable (#3271).
    twins: HashMap<String, bool>,
    /// [`Self::twins`], per table.
    qualified_twins: HashMap<CiKey<'static>, HashMap<String, bool>>,
    /// The relations whose names differ at most in case (`t1 AS "O" JOIN
    /// t2 AS o`): how each binds, and the key of its own entry in the maps
    /// above. The entry under the shared name merges them all, and is read
    /// only when the warehouse's rules do not single one out (#3196).
    shared: Vec<(ast::Ident, String)>,
    /// The warehouses the SQL runs on. A `CAST` target whose width differs
    /// between warehouses is typed from them (#2333).
    target: OperandTarget,
    /// The `SELECT` this scope belongs to groups by a plain key list, so
    /// every group has at least one row ([`has_plain_group_by`]).
    plain_group_by: bool,
}

impl TypeScope {
    /// A scope with no known warehouse.
    #[cfg(test)]
    fn new() -> Self {
        Self::with_target(OperandTarget::Unconfigured)
    }

    fn with_target(target: OperandTarget) -> Self {
        Self {
            columns: HashMap::new(),
            qualified: HashMap::new(),
            inexact: HashSet::new(),
            qualified_inexact: HashMap::new(),
            twins: HashMap::new(),
            qualified_twins: HashMap::new(),
            shared: Vec::new(),
            target,
            plain_group_by: false,
        }
    }

    /// Whether the bare column `name` has a type read from the SQL, not a
    /// guess.
    fn is_exact(&self, name: &str) -> bool {
        !self.inexact.contains(CiStr::new(name))
    }

    /// The key of the relation `table` names in the per-table maps.
    fn table_key<'a>(&'a self, table: &'a ast::Ident) -> &'a str {
        if !self.shared.is_empty() {
            let rules = self.target.parse_dialect().with_names;
            let bindings = self.shared.iter().map(|(binding, _)| Some(binding));
            if let Some(index) = one_named(rules, bindings, table) {
                return &self.shared[index].1;
            }
        }
        &table.value
    }

    /// Whether the qualified column `table.col` has a type read from the
    /// SQL, not a guess.
    fn is_exact_qualified(&self, table: &ast::Ident, col: &str) -> bool {
        !self
            .qualified_inexact
            .get(CiStr::new(self.table_key(table)))
            .is_some_and(|cols| cols.contains(CiStr::new(col)))
    }

    /// Whether a column reference names no column in scope at all, as when
    /// its source schema is missing. A column that is in scope with a type
    /// Rocky does not model (`INTERVAL`, `TIME`) is resolved.
    fn is_unresolved_column(&self, expr: &Expr) -> bool {
        match expr {
            Expr::Identifier(ident) => !self.columns.contains_key(CiStr::new(&ident.value)),
            Expr::CompoundIdentifier(parts) if parts.len() >= 2 => !self
                .qualified
                .get(CiStr::new(self.table_key(&parts[parts.len() - 2])))
                .is_some_and(|cols| cols.contains_key(CiStr::new(&parts[parts.len() - 1].value))),
            Expr::Nested(inner) => self.is_unresolved_column(inner),
            _ => false,
        }
    }

    fn lookup(&self, name: &str) -> (RockyType, bool) {
        if let Some(&nullable) = self.twins.get(name) {
            return (RockyType::Unknown, nullable);
        }
        self.columns
            .get(CiStr::new(name))
            .cloned()
            .unwrap_or((RockyType::Unknown, true))
    }

    fn lookup_qualified(&self, table: &ast::Ident, col: &str) -> (RockyType, bool) {
        let table = self.table_key(table);
        let twins = self.qualified_twins.get(CiStr::new(table));
        if let Some(&nullable) = twins.and_then(|t| t.get(col)) {
            return (RockyType::Unknown, nullable);
        }
        self.qualified
            .get(CiStr::new(table))
            .and_then(|m| m.get(CiStr::new(col)).cloned())
            .unwrap_or((RockyType::Unknown, true))
    }
}

/// Type check a project given its semantic graph and known source schemas.
pub fn typecheck_project(
    graph: &SemanticGraph,
    source_schemas: &HashMap<String, Vec<TypedColumn>>,
    _type_map: Option<&dyn Fn(&str) -> RockyType>,
) -> TypeCheckResult {
    typecheck_project_with_models(graph, source_schemas, _type_map, &[], None)
}

/// Type check with access to model SQL and file paths for reference tracking.
///
/// `join_keys_acc`, when provided, accumulates the time spent inside
/// `check_join_keys` so callers can attribute it as a sub-phase of typecheck.
pub fn typecheck_project_with_models(
    graph: &SemanticGraph,
    source_schemas: &HashMap<String, Vec<TypedColumn>>,
    _type_map: Option<&dyn Fn(&str) -> RockyType>,
    models: &[rocky_core::models::Model],
    join_keys_acc: Option<&Arc<AtomicU64>>,
) -> TypeCheckResult {
    typecheck_project_for_targets(
        graph,
        source_schemas,
        models,
        join_keys_acc,
        &TargetDialects::default(),
    )
}

/// [`typecheck_project_with_models`], knowing the warehouse each model runs
/// on. A `CAST` to a type whose width differs between warehouses (`INT`,
/// `FLOAT`, `TIMESTAMP`, …) is typed for that warehouse, and stays
/// [`RockyType::Unknown`] for a model with no known target (#2333).
pub fn typecheck_project_for_targets(
    graph: &SemanticGraph,
    source_schemas: &HashMap<String, Vec<TypedColumn>>,
    models: &[rocky_core::models::Model],
    join_keys_acc: Option<&Arc<AtomicU64>>,
    targets: &TargetDialects,
) -> TypeCheckResult {
    let mut typed_models: IndexMap<String, Vec<TypedColumn>> = IndexMap::new();
    let mut diagnostics: Vec<Diagnostic> = Vec::new();
    let mut reference_map = ReferenceMap::default();
    let mut model_typecheck_ms: HashMap<String, u64> = HashMap::with_capacity(graph.models.len());

    // Build model name set for classifying table refs
    let mut model_names: HashSet<String> = HashSet::with_capacity(graph.models.len());
    model_names.extend(graph.models.keys().cloned());

    // Build model lookup by name
    let model_by_name: HashMap<&str, &rocky_core::models::Model> =
        models.iter().map(|m| (m.config.name.as_str(), m)).collect();

    // Register model definition locations
    for m in models {
        reference_map.model_defs.insert(
            m.config.name.clone(),
            RefLocation {
                file: PathBuf::from(&m.file_path),
                line: 1,
                col: 0,
                end_col: 0,
            },
        );
    }

    // Inject source schemas (already typed)
    for (source_name, cols) in source_schemas {
        typed_models.insert(source_name.clone(), cols.clone());
    }
    let shadowed = shadowed_sources(graph, source_schemas);

    // Compute execution layers from the graph itself so we don't need a Project
    // here (keeps `typecheck_project` callable in test/AI contexts that don't
    // build a Project). Each layer can be type-checked in parallel because
    // models within a layer have no inter-dependencies by definition.
    let layers = derive_execution_layers(graph);

    // Pre-build column index for each typed model: name → position.
    // This is shared (read-only) across all workers within a layer, then
    // updated incrementally after each layer completes — avoiding O(M)
    // HashMap reconstructions when there are M total models.
    let mut col_index: HashMap<String, HashMap<String, usize>> =
        HashMap::with_capacity(typed_models.len());
    for (name, cols) in typed_models.iter() {
        let idx: HashMap<String, usize> = cols
            .iter()
            .enumerate()
            .map(|(i, c)| (c.name.clone(), i))
            .collect();
        col_index.insert(name.clone(), idx);
    }

    for layer in &layers {
        // Snapshot of typed_models that all par_iter workers can borrow.
        // It contains everything written by *prior* layers — no model in this
        // layer reads anything from another model in the same layer.
        let typed_snapshot = &typed_models;
        let col_index_snapshot = &col_index;

        let mut layer_outputs: Vec<ModelTypecheckOutput> = layer
            .par_iter()
            .with_min_len(32) // Don't split into rayon tasks if fewer than 32 items
            .filter_map(|model_name| {
                let model_schema = graph.model_schema(model_name)?;
                Some(compute_model_typecheck(
                    model_name,
                    model_schema,
                    graph,
                    Relations::new(
                        graph,
                        typed_snapshot,
                        Some(col_index_snapshot),
                        &shadowed,
                        Some(&model_by_name),
                    ),
                    &model_by_name,
                    &model_names,
                    join_keys_acc,
                    targets,
                ))
            })
            .collect();

        // Deterministic merge order: sort by model name so diagnostics output
        // is stable regardless of how rayon scheduled the work.
        layer_outputs.sort_by(|a, b| a.model_name.cmp(&b.model_name));

        for out in layer_outputs {
            model_typecheck_ms.insert(out.model_name.clone(), out.typecheck_ms);
            // Update the shared column index with the newly typed model.
            let idx: HashMap<String, usize> = out
                .typed_cols
                .iter()
                .enumerate()
                .map(|(i, c)| (c.name.clone(), i))
                .collect();
            col_index.insert(out.model_name.clone(), idx);
            typed_models.insert(out.model_name, out.typed_cols);
            diagnostics.extend(out.diagnostics);
            merge_reference_map(&mut reference_map, out.ref_map);
        }
    }

    TypeCheckResult {
        typed_models,
        diagnostics,
        reference_map,
        model_typecheck_ms,
        shadowed_sources: shadowed,
    }
}

/// §P3.1 — Incremental typecheck. Reuses `previous.typed_models` entries for
/// models that are **not** in `affected`, and re-typechecks only the models
/// that are.
///
/// The caller is responsible for computing a correct `affected` set — any
/// model whose typecheck inputs may have shifted (own SQL changed, upstream
/// changed, config changed, new to the project). Members of `affected` that
/// don't exist in `graph.models` are ignored.
///
/// The `reference_map` is always rebuilt in full (SQL scanning is cheap),
/// and diagnostics / timings are stitched so the result is observationally
/// identical to a full `typecheck_project_with_models` in shape.
///
/// `previous` must have been computed with the same `targets`: a model whose
/// target changed is not in `affected` by that alone.
pub fn typecheck_project_incremental(
    graph: &SemanticGraph,
    source_schemas: &HashMap<String, Vec<TypedColumn>>,
    models: &[rocky_core::models::Model],
    affected: &HashSet<String>,
    previous: &TypeCheckResult,
    join_keys_acc: Option<&Arc<AtomicU64>>,
    targets: &TargetDialects,
) -> TypeCheckResult {
    let mut typed_models: IndexMap<String, Vec<TypedColumn>> = IndexMap::new();
    let mut diagnostics: Vec<Diagnostic> = Vec::new();
    let mut model_typecheck_ms: HashMap<String, u64> = HashMap::with_capacity(graph.models.len());

    let mut model_names: HashSet<String> = HashSet::with_capacity(graph.models.len());
    model_names.extend(graph.models.keys().cloned());

    let model_by_name: HashMap<&str, &rocky_core::models::Model> =
        models.iter().map(|m| (m.config.name.as_str(), m)).collect();

    // Files that belong to affected models — any reference_map entry
    // whose RefLocation.file is in this set came FROM an affected file and
    // is therefore stale.
    let affected_files: HashSet<PathBuf> = models
        .iter()
        .filter(|m| affected.contains(&m.config.name))
        .map(|m| PathBuf::from(&m.file_path))
        .collect();

    // Seed reference_map from `previous`, dropping stale entries (anything
    // recorded FROM an affected file — those refs were rebuilt below).
    // Avoids the SQL-reparse cost of running `collect_references` over the
    // non-affected models, which is the dominant overhead on wide DAGs.
    let mut reference_map = ReferenceMap {
        model_refs: previous
            .reference_map
            .model_refs
            .iter()
            .map(|(k, v)| {
                (
                    k.clone(),
                    v.iter()
                        .filter(|loc| !affected_files.contains(&loc.file))
                        .cloned()
                        .collect(),
                )
            })
            .filter(|(_, v): &(String, Vec<RefLocation>)| !v.is_empty())
            .collect(),
        column_refs: previous
            .reference_map
            .column_refs
            .iter()
            .map(|(k, v)| {
                (
                    k.clone(),
                    v.iter()
                        .filter(|loc| !affected_files.contains(&loc.file))
                        .cloned()
                        .collect(),
                )
            })
            .filter(|(_, v): &((String, String), Vec<RefLocation>)| !v.is_empty())
            .collect(),
        model_defs: HashMap::new(),
    };

    // Register fresh model definition locations for every model in the
    // current graph (overwrites stale defs from removed models).
    for m in models {
        reference_map.model_defs.insert(
            m.config.name.clone(),
            RefLocation {
                file: PathBuf::from(&m.file_path),
                line: 1,
                col: 0,
                end_col: 0,
            },
        );
    }

    // Inject source schemas.
    for (source_name, cols) in source_schemas {
        typed_models.insert(source_name.clone(), cols.clone());
    }
    let shadowed = shadowed_sources(graph, source_schemas);

    // Seed typed_models with non-affected entries from the previous result.
    // Source schemas overlap is fine — we inserted them first, and re-inserting
    // the same entry from previous.typed_models is idempotent.
    for (name, cols) in &previous.typed_models {
        if !affected.contains(name) && graph.models.contains_key(name) {
            typed_models.insert(name.clone(), cols.clone());
            // Carry over timing so model_typecheck_ms stays complete.
            if let Some(&ms) = previous.model_typecheck_ms.get(name) {
                model_typecheck_ms.insert(name.clone(), ms);
            }
        }
    }

    let layers = derive_execution_layers(graph);

    let mut col_index: HashMap<String, HashMap<String, usize>> =
        HashMap::with_capacity(typed_models.len());
    for (name, cols) in typed_models.iter() {
        let idx: HashMap<String, usize> = cols
            .iter()
            .enumerate()
            .map(|(i, c)| (c.name.clone(), i))
            .collect();
        col_index.insert(name.clone(), idx);
    }

    for layer in &layers {
        let typed_snapshot = &typed_models;
        let col_index_snapshot = &col_index;

        let mut layer_outputs: Vec<ModelTypecheckOutput> = layer
            .par_iter()
            .with_min_len(32)
            .filter_map(|model_name| {
                if !affected.contains(model_name.as_str()) {
                    return None;
                }
                let model_schema = graph.model_schema(model_name)?;
                Some(compute_model_typecheck(
                    model_name,
                    model_schema,
                    graph,
                    Relations::new(
                        graph,
                        typed_snapshot,
                        Some(col_index_snapshot),
                        &shadowed,
                        Some(&model_by_name),
                    ),
                    &model_by_name,
                    &model_names,
                    join_keys_acc,
                    targets,
                ))
            })
            .collect();

        layer_outputs.sort_by(|a, b| a.model_name.cmp(&b.model_name));

        for out in layer_outputs {
            model_typecheck_ms.insert(out.model_name.clone(), out.typecheck_ms);
            let idx: HashMap<String, usize> = out
                .typed_cols
                .iter()
                .enumerate()
                .map(|(i, c)| (c.name.clone(), i))
                .collect();
            col_index.insert(out.model_name.clone(), idx);
            typed_models.insert(out.model_name, out.typed_cols);
            diagnostics.extend(out.diagnostics);
            merge_reference_map(&mut reference_map, out.ref_map);
        }
    }

    // Carry over non-affected models' diagnostics so the full diagnostic set
    // reflects the whole project. The affected models produced fresh
    // diagnostics above; here we stitch in the untouched remainder.
    for d in &previous.diagnostics {
        if !affected.contains(&d.model) && graph.models.contains_key(&d.model) {
            diagnostics.push(d.clone());
        }
    }

    TypeCheckResult {
        typed_models,
        diagnostics,
        reference_map,
        model_typecheck_ms,
        shadowed_sources: shadowed,
    }
}

/// Pure per-model output from a single typecheck pass.
struct ModelTypecheckOutput {
    model_name: String,
    typed_cols: Vec<TypedColumn>,
    diagnostics: Vec<Diagnostic>,
    ref_map: ReferenceMap,
    /// Wall-clock duration of `compute_model_typecheck` for this model,
    /// in milliseconds. Surfaced via `TypeCheckResult.model_typecheck_ms`
    /// so callers (CLI / Dagster) can attach per-model compile time to
    /// materialization metadata.
    typecheck_ms: u64,
}

/// Type-check a single model. Pure: no shared mutation, safe to call from a
/// rayon worker. All inputs are read-only borrows; outputs are owned.
#[allow(clippy::too_many_arguments)]
fn compute_model_typecheck(
    model_name: &str,
    model_schema: &ModelSchema,
    graph: &SemanticGraph,
    relations: Relations<'_>,
    model_by_name: &HashMap<&str, &rocky_core::models::Model>,
    model_names: &HashSet<String>,
    join_keys_acc: Option<&Arc<AtomicU64>>,
    dialects: &TargetDialects,
) -> ModelTypecheckOutput {
    let target = dialects.for_model(model_name);
    let dialect = target.parse_dialect();
    let names = ColumnNames::of(dialect.with_names);
    let model_start = Instant::now();
    let mut diagnostics: Vec<Diagnostic> = Vec::new();
    // User-defined functions: installed for this model's inference only.
    let udf_scope = crate::udf::TypecheckScope::enter(
        graph.functions(),
        model_name,
        model_by_name.get(model_name).map(|m| m.sql.as_str()),
    );

    // Extract references from this model's SQL if available.
    // The `<name>` view over the latest version is skipped: its SQL is
    // generated, and `file_path` is the version declaration (#3275).
    let authored = model_by_name.get(model_name).filter(|m| {
        !m.config
            .governance
            .version
            .as_ref()
            .is_some_and(rocky_core::model_governance::ModelVersionInfo::is_latest_alias)
    });
    let ref_map = if let Some(model) = authored {
        collect_references(
            &model.sql,
            &model.file_path.display().to_string(),
            model_names,
            dialect,
        )
    } else {
        ReferenceMap::default()
    };

    // Step 1: Lineage-based type propagation
    let mut typed_cols: Vec<TypedColumn> = Vec::with_capacity(model_schema.columns.len());

    for col_def in &model_schema.columns {
        let producing_edge = graph.producing_edge(model_name, &col_def.name);

        let (data_type, nullable) = if let Some(edge) = producing_edge {
            let upstream_col =
                relations.column(model_name, &edge.source.model, &edge.source.column);
            // Whether the source column was found at all. A missing schema
            // and a column of a type Rocky does not model are both `Unknown`;
            // `AVG` tells them apart (#2588). The index lookup is exact, but
            // the SQL may spell the column in another case (`AVG(SPAN)` over
            // `span`), which the expression pass resolves: a case-insensitive
            // match counts as found, so the two passes agree.
            let resolution = || {
                let found = upstream_col.is_some()
                    || relations
                        .get(model_name, &edge.source.model)
                        .is_some_and(|cols| {
                            cols.iter()
                                .any(|c| c.name.eq_ignore_ascii_case(&edge.source.column))
                        });
                if found {
                    ArgResolution::Resolved
                } else {
                    ArgResolution::Unresolved
                }
            };
            let upstream_type = relations
                .case_twins(model_name, &edge.source.model, &edge.source.column, names)
                .or_else(|| upstream_col.map(|c| (c.data_type.clone(), c.nullable)))
                .unwrap_or((RockyType::Unknown, true));

            match &edge.transform {
                rocky_sql::lineage::TransformKind::Direct => upstream_type,
                // Plain cast: type is refined in Step 2. Nullability starts as
                // the input's; the expression-inference pass below widens it
                // when the cast can fail (#2299).
                rocky_sql::lineage::TransformKind::Cast => (RockyType::Unknown, upstream_type.1),
                // Fallible cast (`TRY_CAST` / `SAFE_CAST`): returns NULL on a
                // failed conversion, so the output is nullable regardless of the
                // input's nullability (#1148). The target type is still refined
                // in Step 2 — only the nullable bit differs from `Cast`.
                rocky_sql::lineage::TransformKind::TryCast => (RockyType::Unknown, true),
                rocky_sql::lineage::TransformKind::Aggregation(func) => {
                    let func_upper = func.to_uppercase();
                    infer_aggregation_type(&func_upper, &upstream_type.0, resolution(), target)
                }
                rocky_sql::lineage::TransformKind::Expression => (RockyType::Unknown, true),
            }
        } else {
            (RockyType::Unknown, true)
        };

        typed_cols.push(TypedColumn {
            name: col_def.name.clone(),
            data_type,
            nullable,
        });
    }

    // Lineage resolves aliases to source models, losing which occurrence an
    // outer join null-extends. Infer in the SQL relation scope before using
    // the resulting nullable bit for contracts and downstream models.
    //
    // A nested expression (`CAST(MAX(x) AS BIGINT)`) and a column with no
    // traceable source (`COUNT(*)`) also need it: the edge kind alone cannot
    // type them (#2295).
    // A set operation takes its type from every branch, but lineage reads only
    // the first; a model whose columns are all nullable would otherwise skip
    // inference and keep the first branch's type (#2303 red team). A keyword
    // match is enough: a false positive only runs inference once more.
    let mentions_set_operation = model_by_name
        .get(model_name)
        .is_some_and(|m| sql_mentions_set_operation(&m.sql));
    // A function over one column that Step 1 could not type from its name
    // (`COALESCE(b, 0)`) needs it too: only inference reads its other
    // arguments (#2553).
    let renames_columns = model_by_name
        .get(model_name)
        .is_some_and(|m| sql_has_column_list_alias(&m.sql, dialect));
    let needs_inference = udf_scope.is_active()
        || mentions_set_operation
        || renames_columns
        || typed_cols
            .iter()
            .any(|col| match graph.producing_edge(model_name, &col.name) {
                Some(edge) => {
                    edge.transform.is_cast()
                        || edge.transform == rocky_sql::lineage::TransformKind::Expression
                        || (matches!(
                            edge.transform,
                            rocky_sql::lineage::TransformKind::Aggregation(_)
                        ) && col.data_type == RockyType::Unknown)
                        || !col.nullable
                }
                None => true,
            });
    // A grouped `SUM` may be non-null, and only inference reads the
    // `GROUP BY` (#2658). When that is the only reason to infer, a failed
    // inference leaves lineage's answer as it was, rather than wiping the
    // model's types below.
    let sum_only_inference = !needs_inference
        && typed_cols.iter().any(|col| {
            col.nullable
                && graph
                    .producing_edge(model_name, &col.name)
                    .is_some_and(|edge| {
                        matches!(
                            &edge.transform,
                            rocky_sql::lineage::TransformKind::Aggregation(func)
                                if func.eq_ignore_ascii_case("sum")
                        )
                    })
        });
    let needs_inference = needs_inference || sum_only_inference;
    // Lineage reads a real `n_1` by its name. In a relation with two columns
    // named `n`, DuckDB may give that name to the later `n` (#3247). Only
    // inference sees that, so it runs for a model that has such a name.
    let notes = InferNotes::default();
    let has_rename_name = model_by_name
        .get(model_name)
        .is_some_and(|m| mentions_rename_suffix(&m.sql))
        || typed_cols
            .iter()
            .any(|col| mentions_rename_suffix(&col.name));
    let mut inference = model_by_name
        .get(model_name)
        .filter(|model| {
            needs_inference
                // Only inference sees a `USING` key with no one type (#3278).
                || sql_mentions_merging_join(&model.sql)
                || has_rename_name
        })
        .map(|model| {
            infer_select_types_noting(
                &model.sql,
                &|name| relations.get(model_name, name),
                target,
                &notes,
            )
            .ok()
        });
    // The model's own table can have such a name too. Which output it is on is
    // not known, so no output gives it a type.
    let mut output_names = WrittenNames::default();
    if let Some(Some(inferred)) = &mut inference {
        output_names.add_relation(&inferred.columns);
        for col in &mut inferred.columns {
            if output_names.is_rename(&col.name) {
                col.data_type = RockyType::Unknown;
                col.nullable = true;
            }
        }
    }
    // Inference stops at its first failure, so it may not have read the
    // repeated name. A failed one cannot rule a rename out (#3277).
    let unread_rename = has_rename_name && matches!(inference, Some(None));
    let real_rename = unread_rename || notes.real_rename.get() || output_names.has_real_rename();
    let untyped_keys = notes.untyped_keys.into_inner();
    // The same holds for a `USING` or `NATURAL` key: a failed inference may
    // not have read the join, so no column's lineage type is safe (#3336).
    let unread_merge = matches!(inference, Some(None))
        && model_by_name.get(model_name).is_some_and(|m| {
            sql_mentions_merging_join(&m.sql) && sql_has_merging_join(&m.sql, dialect)
        });
    let inference = inference.filter(|answer| {
        real_rename
            || unread_merge
            || !untyped_keys.is_empty()
            || (needs_inference && (answer.is_some() || !sum_only_inference))
    });
    // Lineage may have typed a column from another one.
    let lineage_is_unsure = renames_columns || real_rename || unread_merge;
    // Inference was needed and could not answer (a query form it does not
    // read, mismatched set-operation branches). Lineage then holds only a
    // guess, so claim nothing it cannot back: every column is nullable, and a
    // non-`Direct` edge is `Unknown` (#2303).
    if matches!(inference, Some(None)) {
        for col in &mut typed_cols {
            col.nullable = true;
            let direct = graph
                .producing_edge(model_name, &col.name)
                .is_some_and(|edge| edge.transform == rocky_sql::lineage::TransformKind::Direct);
            // A `Direct` column of a model with a set operation reads only
            // the first branch's type, so it is `Unknown` too (#2304).
            // A renamed column's lineage type may be the wrong column's
            // (#2572).
            if !direct || mentions_set_operation || lineage_is_unsure {
                col.data_type = RockyType::Unknown;
            }
        }
    }
    let inferred_cols = inference.flatten();
    let positions_known = renames_columns
        && model_by_name.get(model_name).is_some_and(|m| {
            table_positions_are_known(
                &m.sql,
                model_name,
                graph,
                relations,
                model_by_name,
                dialects,
            )
        });
    if let Some(inferred) = &inferred_cols {
        let mut inferred_by_name = HashMap::new();
        // A name Rocky made up for an unaliased expression (`count` for
        // `COUNT(*)`) is not matched against an output that really has that
        // name: `SELECT COUNT(*), u.x AS count` must not give `count` the
        // `COUNT`'s bits.
        let real_names: HashSet<&str> = inferred
            .columns
            .iter()
            .enumerate()
            .filter(|(index, _)| !inferred.synthesized_names.contains(index))
            .map(|(_, col)| col.name.as_str())
            .collect();
        for (index, col) in inferred.columns.iter().enumerate() {
            if inferred.synthesized_names.contains(&index) && real_names.contains(col.name.as_str())
            {
                continue;
            }
            // Match semantic-graph star expansion, which keeps the first
            // occurrence when multiple relations expose the same name.
            inferred_by_name.entry(col.name.as_str()).or_insert((
                col,
                inferred.exact_type_outputs.contains(&index),
                inferred.count_outputs.contains(&index),
                inferred.cast_outputs.contains(&index),
                inferred.coalesce_outputs.contains(&index),
                inferred.exact_null_outputs.contains(&index),
            ));
        }
        for col in &mut typed_cols {
            let Some(&(inferred_col, exact_type, count, cast, coalesce, exact_null)) =
                inferred_by_name.get(col.name.as_str())
            else {
                // Inference ran but names no output like this one: lineage
                // and inference spell an unaliased expression differently
                // (`CAST(x AS BIGINT)` is `x` to lineage). Lineage's bit
                // is then unchecked against the relation scope (an outer
                // join, a subtotal row), so it is not kept as non-null. In
                // a model that renames columns its type is unchecked too.
                col.nullable = true;
                if lineage_is_unsure {
                    col.data_type = RockyType::Unknown;
                }
                continue;
            };
            // A `*` gives a `USING` key once. Lineage typed it from one
            // side; the warehouse may give it the other side's type (#3278).
            if inferred_col.data_type == RockyType::Unknown
                && untyped_keys.contains(CiStr::new(&col.name))
            {
                col.data_type = RockyType::Unknown;
                col.nullable |= inferred_col.nullable;
                // The type is unknown, but the two exact non-null answers
                // below still hold (#3335).
                if (coalesce || exact_null) && !inferred_col.nullable {
                    col.nullable = false;
                }
                continue;
            }
            // A `COALESCE` is NULL only when every argument is. Inference
            // reads each argument in the SQL relation scope (outer-join side
            // included), so its non-null answer holds whatever the result
            // type is: `COALESCE(int_col, 0)` is non-null though `0` widens
            // the type. Nullability only: the type keeps the rules below
            // (#2553).
            let coalesce_non_null = coalesce && !inferred_col.nullable;
            // A grouped `SUM` or arithmetic over typed numbers: inference's
            // non-null answer is exact, though the type may not be (#2658).
            let exact_non_null = exact_null && !inferred_col.nullable;
            // A cast's output type is its target type, whatever the input
            // is (or whether it has a traceable column at all). Only the
            // type is taken here: nullability keeps following the input
            // rules below, so an unresolved input stays nullable. A bare
            // `DECIMAL` target has no digits, so inference returns
            // `Unknown` for it and nothing is fabricated (#1721).
            if cast && col.data_type == RockyType::Unknown {
                col.data_type = inferred_col.data_type.clone();
            }
            let Some(edge) = graph.producing_edge(model_name, &col.name) else {
                // No traceable source column. Only `COUNT(...)` is typed here:
                // it is a non-null BIGINT whatever its argument (#2295). Other
                // source-less projections (literals, multi-column arithmetic)
                // stay Unknown. A `COALESCE` whose column lineage cannot
                // trace (an unqualified name in a join) still takes its
                // non-null answer, type untouched (#2553).
                if count {
                    col.data_type = inferred_col.data_type.clone();
                    col.nullable = inferred_col.nullable;
                }
                if coalesce_non_null || exact_non_null {
                    col.nullable = false;
                }
                // A name a column list gave traces to no source (#3197).
                // Inference renames by position, so its exact answer stands
                // where every position is known.
                if renames_columns
                    && exact_type
                    && inferred_col.data_type != RockyType::Unknown
                    && positions_known
                {
                    col.data_type = inferred_col.data_type.clone();
                    col.nullable = inferred_col.nullable;
                }
                continue;
            };
            match &edge.transform {
                // A bare column or a cast over one: inference in the SQL
                // relation scope carries the outer-join side. Only ever widen
                // nullability. Cast target refinement still runs below.
                rocky_sql::lineage::TransformKind::Direct
                | rocky_sql::lineage::TransformKind::Cast
                | rocky_sql::lineage::TransformKind::TryCast => {
                    col.nullable |= inferred_col.nullable;
                    // Lineage reads only the first branch of a set operation,
                    // also one inside a CTE or derived table that this
                    // `Direct` column reads through (#2304).
                    if (inferred.set_operation || mentions_set_operation)
                        && edge.transform == rocky_sql::lineage::TransformKind::Direct
                    {
                        col.data_type =
                            set_operation_column_type(&col.data_type, inferred_col, exact_type);
                    } else if edge.transform == rocky_sql::lineage::TransformKind::Direct {
                        col.data_type = reconcile_lineage_type(
                            &col.data_type,
                            inferred_col,
                            exact_type,
                            lineage_is_unsure,
                        );
                    }
                }
                // A nested expression. Step 1 left it `(Unknown, true)`. Take
                // inference's answer only when the type comes straight from
                // the SQL (a cast target, `COUNT`, `SUM`/`MIN`/`MAX`/`AVG` over
                // one, or a `CASE`/`COALESCE` whose branches agree) and the
                // traced input column is known. (A projection that is itself a
                // cast was typed above, whatever its input.)
                rocky_sql::lineage::TransformKind::Expression => {
                    if exact_type
                        && inferred_col.data_type != RockyType::Unknown
                        && edge_input_is_known(edge, relations)
                    {
                        col.data_type = inferred_col.data_type.clone();
                        col.nullable = inferred_col.nullable;
                    }
                    if coalesce_non_null || exact_non_null {
                        col.nullable = false;
                    }
                }
                // An aggregate over a bare column: Step 1 already typed it
                // from the column's type.
                // For a set operation another branch may be nullable.
                rocky_sql::lineage::TransformKind::Aggregation(_) => {
                    if inferred.set_operation {
                        col.nullable |= inferred_col.nullable;
                        col.data_type =
                            set_operation_column_type(&col.data_type, inferred_col, exact_type);
                    } else if col.data_type != RockyType::Unknown {
                        col.data_type = reconcile_lineage_type(
                            &col.data_type,
                            inferred_col,
                            exact_type,
                            lineage_is_unsure,
                        );
                    } else if col.data_type == RockyType::Unknown
                        && exact_type
                        && inferred_col.data_type != RockyType::Unknown
                        && edge_input_is_known(edge, relations)
                    {
                        // A function over one column that Step 1 cannot type
                        // from its name alone (`COALESCE(id, 0)`): take
                        // inference's exact answer, as for `Expression`.
                        col.data_type = inferred_col.data_type.clone();
                        col.nullable = inferred_col.nullable;
                    }
                    // Neither flag is ever set for a set operation's output.
                    if coalesce_non_null || exact_non_null {
                        col.nullable = false;
                    }
                }
            }
        }
    }
    if udf_scope.is_active()
        && let Some(model) = model_by_name.get(model_name)
    {
        crate::udf::apply_direct_call_types(
            &model.sql,
            graph.functions(),
            &mut typed_cols,
            dialect,
        );
    }
    diagnostics.extend(udf_scope.finish());
    let enhanced_diags = enhanced_inference(
        model_name,
        graph,
        relations,
        inferred_cols
            .as_ref()
            .map(|inferred| inferred.columns.as_slice()),
        &mut typed_cols,
    );
    diagnostics.extend(enhanced_diags);

    // A missing type is normally conservative Unknown: unsupported functions,
    // incomplete source schemas, and expressions outside our inference subset
    // are all valid reasons not to know. Refuse only a reference that binds
    // unambiguously to a complete in-project upstream model and is absent from
    // that model's proven output schema.
    diagnostics.extend(check_known_missing_upstream_refs(
        model_name,
        model_schema,
        graph,
        model_by_name,
        dialects,
    ));

    // Step 2c: GROUP BY validity (E044) and ambiguous bare names (E029).
    // Names resolve only against upstream models this model depends on and
    // known source schemas; anything else is unknown and stays silent.
    // Key names `E075` reports against a selected column, for `E020` below.
    let mut e075_column_keys: Vec<String> = Vec::new();
    if let Some(model) = model_by_name.get(model_name) {
        let relation_columns = |name: &str| -> Option<Vec<String>> {
            let columns = if name.contains('.') {
                relations.get(model_name, name).or_else(|| {
                    // A key in another case is another table where names
                    // match exactly (#3280).
                    relations
                        .typed
                        .iter()
                        .find(|(key, _)| {
                            !model_schema.exact_names
                                && key.contains('.')
                                && key.eq_ignore_ascii_case(name)
                        })
                        .map(|(_, columns)| columns.as_slice())
                })
            } else if model_schema.named_read(name) != NamedRead::Unlisted
                && (model_schema.upstream.iter().any(|up| up == name)
                    || relations
                        .bound_in_default_schema(model_name, name)
                        .is_some())
            {
                relations.get(model_name, name)
            } else if model_schema.upstream.iter().any(|up| up == name) {
                relations.upstream(model_name, name)
            } else {
                None
            }?;
            Some(columns.iter().map(|column| column.name.clone()).collect())
        };
        diagnostics.extend(crate::group_by::check_group_by(
            model_name,
            &model.sql,
            &relation_columns,
            dialect,
        ));
        // E065 / E066 / E067: an aggregate or window in WHERE, and a
        // GROUP BY position out of range. Read from the SQL alone.
        diagnostics.extend(crate::clause_placement::check_clause_placement(
            model_name, &model.sql, dialect,
        ));
        // W076: the target warehouses read this SQL differently (#3028).
        if target.reads_sql_ambiguously(&model.sql) {
            let unruled = target.only_unruled();
            let (message, suggestion) = if unruled.is_empty() {
                (
                    format!(
                        "the warehouses model '{model_name}' runs on read its SQL differently, \
                         so Rocky checks it with no warehouse's rules and a check can pass on \
                         SQL one of them runs as something else"
                    ),
                    "Rewrite the SQL without a `/*` inside a comment, a `\\` inside a string, \
                     or an `E'...'` string. Or run the model on one warehouse. \
                     `rocky compile --deny-warnings W076` makes this an error"
                        .to_string(),
                )
            } else {
                (
                    format!(
                        "Rocky has no rules for the target warehouse ({}), so it cannot tell \
                         how it reads the SQL of model '{model_name}'. Rocky checks it with no \
                         warehouse's rules and a check can pass on SQL the warehouse runs as \
                         something else",
                        unruled.join(", ")
                    ),
                    "Rewrite the SQL without a `/*` inside a comment, a `\\` inside a string, \
                     or an `E'...'` string. Running the model on one warehouse does not help \
                     while Rocky has no rules for it. \
                     `rocky compile --deny-warnings W076` makes this an error"
                        .to_string(),
                )
            };
            diagnostics
                .push(Diagnostic::warning(W076, model_name, message).with_suggestion(suggestion));
        }
        // E071: set-operation branches with different column counts.
        diagnostics.extend(crate::set_operation::check_set_operation_widths(
            model_name, &model.sql, dialect,
        ));
        // W072: set-operation branch types with no common supertype.
        diagnostics.extend(check_set_branch_types(
            model_name,
            &model.sql,
            &|name| relations.get(model_name, name),
            target,
        ));
        // E029: a bare column name two joined relations both provably have.
        diagnostics.extend(crate::ambiguous::check_ambiguous_columns(
            model_name,
            &model.sql,
            &relation_columns,
            dialect,
        ));
        // E061 / W002: the output repeats a column name. Error for strategies
        // that write into the existing table, warning otherwise.
        diagnostics.extend(crate::duplicate_output::check_duplicate_output_names(
            model, target,
        ));
        // E075: a `[[surrogate_key]]` name repeats a selected column or key.
        let (key_diagnostics, clashes) = crate::duplicate_output::check_surrogate_key_names(
            model,
            target,
            &model_schema.surrogate_key_repeats,
            &model_schema.name_quoting,
        );
        diagnostics.extend(key_diagnostics);
        e075_column_keys = clashes;
    }

    // Step 3: SELECT * warning
    let schema_incomplete = model_schema.has_star
        && model_schema.upstream.iter().any(|up| {
            if graph
                .default_schema
                .as_ref()
                .is_some_and(|d| d.misses(model_name, up))
            {
                return true;
            }
            let columns = if model_schema.reads_model(up) {
                relations.upstream(model_name, up)
            } else if model_schema.named_read(up) == NamedRead::Source {
                // The read spelled with the model's name reaches a table.
                relations.get(model_name, up)
            } else {
                return false;
            };
            columns.is_none_or(<[_]>::is_empty)
        });

    if model_schema.has_star {
        if schema_incomplete {
            diagnostics.push(Diagnostic::warning(
                W002,
                model_name,
                "SELECT * prevents full type checking — upstream schema unknown",
            ));
        } else {
            diagnostics.push(Diagnostic::info(
                I001,
                model_name,
                "SELECT * used — consider explicit column list for stability",
            ));
        }
    }

    // Step 4: Join key compatibility (timed if accumulator provided).
    let jk_start = join_keys_acc.map(|_| Instant::now());
    let join_diags = check_join_keys(model_name, relations, graph);
    if let (Some(start), Some(acc)) = (jk_start, join_keys_acc) {
        acc.fetch_add(start.elapsed().as_micros() as u64 / 1000, Ordering::Relaxed);
    }
    diagnostics.extend(join_diags);

    // Step 5: strategy validation against the typed output schema. For models
    // declaring `[strategy] type = "time_interval"` we confirm the partition
    // column is real, has the right type, isn't nullable, etc. — see
    // `check_time_interval_strategy` for the full list of E020-E026.
    // For `type = "merge"` we confirm every `unique_key` column is real — see
    // `check_merge_strategy` (W006).
    //
    // W006 is an *absence* check, so it only runs when `typed_cols` is provably
    // the model's whole output. That question is answered by
    // `ModelSchema::schema_is_complete`, which the semantic-graph builder
    // derives from the lineage extractor — not reconstructed here. Deriving it
    // locally is what produced this check's false positives twice over: neither
    // "is any upstream unknown?" nor "is there a star?" is a completeness
    // signal, because a star-free projection can still fail to enumerate (a
    // parenthesised or computed item lineage cannot name) and an emptiness
    // check misses the partial case.
    if let Some(model) = model_by_name.get(model_name) {
        diagnostics.extend(check_incremental_strategy(
            model,
            &typed_cols,
            model_schema.schema_is_complete(),
            dialect,
        ));
        let mut time_interval_diagnostics = check_time_interval_strategy(
            model,
            &typed_cols,
            &model_schema.surrogate_key_repeats,
            &e075_column_keys,
            dialect,
        );
        // E022 reads the column's nullable bit, which is only a fact when every
        // column it traces back to has a known type. A cast takes its target
        // type whatever its input is, so `CAST(d AS DATE)` over a source with
        // no schema is typed `Date` but still has the nullable bit of an
        // unknown input. That guess must not refuse the model.
        if let rocky_core::models::StrategyConfig::TimeInterval { time_column, .. } =
            &model.config.strategy
            && !nullability_is_proven(graph, relations, model_name, time_column, names)
        {
            time_interval_diagnostics.retain(|d| &*d.code != E022);
        }
        diagnostics.extend(time_interval_diagnostics);
        diagnostics.extend(check_merge_strategy(
            model,
            &typed_cols,
            model_schema.schema_is_complete(),
        ));
        // W075 reads nullable bits too, so it asks the same proof as E022.
        diagnostics.extend(check_merge_key_nullability(
            model,
            &typed_cols,
            |column| nullability_is_proven(graph, relations, model_name, column, names),
            dialect,
        ));
        diagnostics.extend(crate::snapshot::check_snapshot_strategy(
            model,
            &typed_cols,
            model_schema.schema_is_complete(),
            model_schema.has_star,
            dialect,
        ));
        // After the checks above (which judge the SELECT's own columns):
        // a snapshot's table also holds its metadata columns.
        crate::snapshot::append_snapshot_metadata_columns(model, &mut typed_cols);
    }

    // Step 6: Enrich diagnostics with the model's file path as a SourceSpan
    // when they don't already have one. This gives miette a file to render.
    if let Some(model) = model_by_name.get(model_name) {
        // `SourceSpan.file` is what miette renders, so a lossy string is the
        // right type at this seam — unlike the affected-set comparison in
        // `compile.rs`, nothing here is matched against a real path (#1730).
        let file_path = model.file_path.display().to_string();
        for diag in &mut diagnostics {
            if diag.span.is_none() {
                diag.span = Some(SourceSpan {
                    file: file_path.clone(),
                    line: 1,
                    col: 1,
                });
            }
        }
    }

    let typecheck_ms = model_start.elapsed().as_millis() as u64;

    ModelTypecheckOutput {
        model_name: model_name.to_string(),
        typed_cols,
        diagnostics,
        ref_map,
        typecheck_ms,
    }
}

/// E039: a reference, in any clause, to a column that a complete upstream
/// model does not output.
///
/// An upstream counts only when absence is provable: the reader depends on
/// it, its lineage schema is complete ([`ModelSchema::schema_is_complete`]),
/// its output names are fixed by its own SQL ([`has_provably_fixed_output_names`]),
/// and no two of them collide case-insensitively. A bare read binds to the
/// model only when the model writes a table of that name (or is ephemeral). A
/// qualified read of the model's target is not checked. Scope resolution, aliases,
/// CTEs, subqueries and struct-field reads follow
/// [`crate::source_refs::check_upstream_model_column_refs`]: anything it
/// cannot bind stays `Unknown`.
fn check_known_missing_upstream_refs(
    model_name: &str,
    model_schema: &ModelSchema,
    graph: &SemanticGraph,
    model_by_name: &HashMap<&str, &rocky_core::models::Model>,
    dialects: &TargetDialects,
) -> Vec<Diagnostic> {
    use rocky_core::physical_edges::fold_identifier;
    let Some(model) = model_by_name.get(model_name) else {
        return Vec::new();
    };
    let mut snapshot_meta: Vec<Vec<String>> = Vec::new();
    let mut candidates: Vec<(&rocky_core::models::Model, &ModelSchema)> = Vec::new();
    for upstream in &model_schema.upstream {
        let Some(upstream_model) = model_by_name.get(upstream.as_str()) else {
            continue;
        };
        if !model_schema.reads_model(upstream)
            || graph
                .default_schema
                .as_ref()
                .is_some_and(|d| !d.reaches(model_name, upstream) || d.misses(model_name, upstream))
        {
            continue;
        }
        let Some(upstream_schema) = graph
            .model_schema(upstream)
            .filter(|schema| schema.schema_is_complete())
        else {
            continue;
        };
        if !has_provably_fixed_output_names(
            &upstream_model.sql,
            upstream_schema.star_columns_complete,
            dialects.parse_dialect(&upstream_model.config.name),
        ) {
            continue;
        }
        let mut output_names = HashSet::with_capacity(upstream_schema.columns.len());
        if upstream_schema
            .columns
            .iter()
            .any(|column| !output_names.insert(CiKey::owned(column.name.clone())))
        {
            // Warehouses can rename duplicate projected names while
            // materializing the model (DuckDB turns the second `id` into
            // `id_1`), so the graph cannot prove absence from that relation.
            continue;
        }
        // A snapshot model's table holds its SELECT's columns plus the SCD2
        // metadata columns (`valid_from`, `is_current`, ...), which the
        // semantic graph does not list. Readers may read them.
        snapshot_meta.push(
            upstream_model
                .config
                .strategy
                .snapshot_lowered()
                .map(|lowered| {
                    lowered
                        .spec
                        .meta_columns
                        .reserved()
                        .into_iter()
                        .map(str::to_string)
                        .collect()
                })
                .unwrap_or_default(),
        );
        candidates.push((upstream_model, upstream_schema));
    }
    let upstreams: Vec<crate::source_refs::UpstreamModelColumns<'_>> = candidates
        .iter()
        .zip(&snapshot_meta)
        .map(|((upstream_model, upstream_schema), meta)| {
            let ephemeral = matches!(
                upstream_model.config.strategy,
                rocky_core::models::StrategyConfig::Ephemeral
            );
            let name = upstream_model.config.name.as_str();
            // A bare `FROM x` reaches the table `x`: this model only when it
            // writes that table, or is ephemeral (inlined by name).
            let bare_binding = ephemeral
                || fold_identifier(&upstream_model.config.target.table) == fold_identifier(name);
            crate::source_refs::UpstreamModelColumns {
                name,
                bare_binding,
                // Inlining matches an ephemeral model by its exact name.
                read_as: if ephemeral {
                    name
                } else {
                    upstream_model.config.target.table.as_str()
                },
                columns: upstream_schema
                    .columns
                    .iter()
                    .map(|c| c.name.as_str())
                    .chain(meta.iter().map(String::as_str))
                    .collect(),
                merge: matches!(
                    upstream_model.config.strategy,
                    rocky_core::models::StrategyConfig::Merge { .. }
                ),
            }
        })
        .collect();
    crate::source_refs::check_upstream_model_column_refs(
        model,
        &upstreams,
        dialects.parse_dialect(model_name),
    )
}

/// The upstream model whose `[target]` table a qualified read names, for a
/// reader that depends on it: `catalog.schema.table`, or `schema.table` when
/// exactly one upstream writes that schema and table.
///
/// Only models in `upstream` (the reader's DAG edges) are candidates, so a
/// physical name never binds to a model the reader does not read (#1631). An
/// ephemeral model writes no table and never matches. A bare name returns
/// `None`: it is already a model key.
pub(crate) fn qualified_upstream_model<'m>(
    name: &str,
    upstream: &[String],
    model_by_name: &HashMap<&str, &'m rocky_core::models::Model>,
    exact_names: bool,
) -> Option<&'m str> {
    use rocky_core::physical_edges::{fold_identifier, same_identifier};
    let parts: Vec<&str> = name.split('.').collect();
    if parts.len() < 2 || parts.len() > 3 || parts.iter().any(|p| fold_identifier(p).is_empty()) {
        return None;
    }
    let mut matches = upstream.iter().filter_map(|up| {
        let model = model_by_name.get(up.as_str())?;
        if matches!(
            model.config.strategy,
            rocky_core::models::StrategyConfig::Ephemeral
        ) {
            return None;
        }
        let target = &model.config.target;
        let table_matches = same_identifier(&target.schema, parts[parts.len() - 2], exact_names)
            && same_identifier(&target.table, parts[parts.len() - 1], exact_names);
        let catalog_matches =
            parts.len() == 2 || same_identifier(&target.catalog, parts[0], exact_names);
        (table_matches && catalog_matches).then_some(model.config.name.as_str())
    });
    let first = matches.next()?;
    matches.next().is_none().then_some(first)
}

pub(crate) fn is_warehouse_pseudo_column(name: &str) -> bool {
    name.eq_ignore_ascii_case("rowid")
        || name.eq_ignore_ascii_case("_metadata")
        || name.eq_ignore_ascii_case("_partitiontime")
        || name.eq_ignore_ascii_case("_partitiondate")
        || name
            .get(.."metadata$".len())
            .is_some_and(|prefix| prefix.eq_ignore_ascii_case("metadata$"))
}

/// Whether a column list the semantic graph gives for `sql` names every column
/// the query returns (#3192).
///
/// [`ModelSchema::schema_is_complete`] is not enough on its own: lineage reads
/// the left branch of a set operation only, so a `UNION BY NAME` can add
/// columns the graph does not list. A positional set operation takes its names
/// from the left branch, which this follows. A by-name one, a pipe operator,
/// and a call that can return several columns are refused.
#[must_use]
pub fn lists_every_output_column(
    sql: &str,
    plain_star_is_known: bool,
    dialect: ParseDialect,
) -> bool {
    fn body_is_listed(body: &SetExpr, plain_star_is_known: bool) -> bool {
        match body {
            SetExpr::Select(select) => select_names_are_fixed(select, plain_star_is_known),
            SetExpr::Query(query) => {
                query.pipe_operators.is_empty() && body_is_listed(&query.body, plain_star_is_known)
            }
            SetExpr::SetOperation {
                set_quantifier,
                left,
                ..
            } => match set_quantifier {
                SetQuantifier::All | SetQuantifier::Distinct | SetQuantifier::None => {
                    body_is_listed(left, plain_star_is_known)
                }
                SetQuantifier::ByName
                | SetQuantifier::AllByName
                | SetQuantifier::DistinctByName => false,
            },
            _ => false,
        }
    }

    let Ok(statements) = dialect.parse(sql) else {
        return false;
    };
    let [Statement::Query(query)] = statements.as_slice() else {
        return false;
    };
    query.pipe_operators.is_empty() && body_is_listed(&query.body, plain_star_is_known)
}

/// Whether a model's output column names are fixed by its own SQL: one
/// `SELECT` (CTEs allowed) whose every projection item is a column reference
/// or carries an alias.
///
/// An alias over a function that can expand into several output columns
/// (`unnest` of a struct in DuckDB, `explode` of a map in Spark, `COLUMNS`,
/// `UNPACK`, `json_tuple`, `stack`, `inline`) does not fix the names, and
/// neither does a set operation, a star, or a string-quoted alias. A plain
/// `*` counts only with `plain_star_is_known`: the semantic graph proved what
/// it expands to ([`ModelSchema::star_columns_complete`], #2701).
pub(crate) fn has_provably_fixed_output_names(
    sql: &str,
    plain_star_is_known: bool,
    dialect: ParseDialect,
) -> bool {
    let Ok(statements) = dialect.parse(sql) else {
        return false;
    };
    let [Statement::Query(query)] = statements.as_slice() else {
        return false;
    };
    let SetExpr::Select(select) = query.body.as_ref() else {
        return false;
    };
    select_names_are_fixed(select, plain_star_is_known)
}

/// The one-`SELECT` half of [`has_provably_fixed_output_names`].
fn select_names_are_fixed(select: &ast::Select, plain_star_is_known: bool) -> bool {
    select.exclude.is_none()
        && select.value_table_mode.is_none()
        && select.lateral_views.is_empty()
        && select.flavor == ast::SelectFlavor::Standard
        && select.projection.iter().all(|item| match item {
            SelectItem::UnnamedExpr(Expr::Identifier(_) | Expr::CompoundIdentifier(_)) => true,
            SelectItem::ExprWithAlias { expr, alias } => {
                alias.quote_style != Some('\'') && !calls_expanding_function(expr)
            }
            item if plain_star_is_known => crate::semantic::is_plain_star(item),
            _ => false,
        })
}

/// Validate a model's `time_interval` strategy against its typed output schema.
///
/// Returns diagnostics for any of the following violations (no diagnostic if
/// the model isn't using `time_interval`):
///
/// | Code  | Severity | Meaning |
/// |-------|----------|---------|
/// | E020  | Error    | `time_column` not in the model's output schema, or a `[[surrogate_key]]` column |
/// | E021  | Error    | `time_column` is not a date/timestamp type |
/// | E022  | Error    | `time_column` is nullable |
/// | E023  | Error    | `time_column` failed SQL identifier validation |
/// | E024  | Error    | `@start_date` or `@end_date` does not filter the emitted rows |
/// | E025  | Error    | `granularity = "hour"` requires TIMESTAMP, not DATE |
/// | E026  | Error    | `first_partition` is not a valid canonical key for grain |
fn check_time_interval_strategy(
    model: &rocky_core::models::Model,
    typed_cols: &[crate::types::TypedColumn],
    key_repeats: &[String],
    e075_column_keys: &[String],
    dialect: ParseDialect,
) -> Vec<Diagnostic> {
    use rocky_core::models::StrategyConfig;
    use rocky_ir::TimeGrain;

    let mut diagnostics = Vec::new();
    let model_name = model.config.name.as_str();

    let (time_column, granularity, first_partition) = match &model.config.strategy {
        StrategyConfig::TimeInterval {
            time_column,
            granularity,
            first_partition,
            ..
        } => (time_column, *granularity, first_partition.as_deref()),
        // Not a time_interval model — nothing to check.
        _ => return diagnostics,
    };

    // E023: identifier validation. Run before the schema lookup so a malformed
    // column name produces a clear error rather than a "missing column" hit.
    if let Err(e) = rocky_sql::validation::validate_identifier(time_column) {
        diagnostics.push(
            Diagnostic::error(
                E023,
                model_name,
                format!("time_column '{time_column}' is not a valid SQL identifier: {e}"),
            )
            .with_suggestion(
                "Use a column name matching [a-zA-Z0-9_]+ (no quotes, dots, or spaces)",
            ),
        );
    }

    // E020: time_column must exist in the typed output schema, and the model's
    // own SELECT must produce it. A `[[surrogate_key]]` column is in the schema
    // (#3257), but it is a hash added around the SELECT: the partition filter
    // would compare it with a timestamp, match nothing, and a re-run would
    // insert the same rows again. Keys that cannot be read add no column.
    let keys: Vec<String> =
        match rocky_core::models::surrogate_keys_for_model_file(&model.file_path) {
            Ok(Some((_, specs))) => specs.into_iter().map(|spec| spec.name).collect(),
            _ => Vec::new(),
        };
    // The filter and the key wrap both write their name unquoted, so the
    // target's rule for unquoted names decides whether they are one column.
    //
    // Where `E075` reports the key against a selected column, that refusal
    // stands in for this one. Only there: `E075` also reads how the column is
    // quoted, so a column that differs only by quoting or case can pass it, and
    // the filter would still read the hash.
    let one_name =
        |a: &str, b: &str| crate::duplicate_output::can_be_one_unquoted_name(dialect, a, b);
    let filter_key = keys
        .iter()
        .find(|key| one_name(key, time_column) && !e075_column_keys.contains(key));
    let column = typed_cols
        .iter()
        .find(|c| filter_key.is_none() && c.name == *time_column);
    let Some(column) = column else {
        let clashing_key = filter_key.filter(|_| {
            key_repeats
                .iter()
                .any(|column| one_name(column, time_column))
                || crate::duplicate_output::projects_name(model, dialect, time_column)
        });
        let problem = if let Some(key) = clashing_key {
            format!(
                "is also the name of the [[surrogate_key]] '{key}', so the partition filter can \
                 read the key's hash instead of the selected column, in"
            )
        } else if filter_key.is_some() {
            "is a [[surrogate_key]] column, not a column of the SELECT, in".to_string()
        } else {
            "is not in the output schema of".to_string()
        };
        let suggestion = if let Some(key) = clashing_key {
            format!("Drop or rename the [[surrogate_key]] block '{key}'")
        } else {
            format!(
                "Available columns: {}",
                typed_cols
                    .iter()
                    .map(|c| c.name.as_str())
                    .filter(|name| !keys.iter().any(|key| key == name))
                    .collect::<Vec<_>>()
                    .join(", ")
            )
        };
        diagnostics.push(
            Diagnostic::error(
                E020,
                model_name,
                format!("time_column '{time_column}' {problem} model '{model_name}'"),
            )
            .with_suggestion(suggestion),
        );
        // Without the column we can't run E021/E022/E025; bail on column-shape
        // checks but still validate first_partition and the SQL placeholders.
        diagnostics.extend(check_time_interval_placeholders(
            model_name,
            &model.sql,
            time_column,
            granularity,
            dialect,
        ));
        if let Some(fp) = first_partition {
            diagnostics.extend(check_first_partition(model_name, granularity, fp));
        }
        return diagnostics;
    };

    // For E021/E022/E025 we need to know the column's actual type. If the
    // compiler couldn't infer it (e.g., the model reads from a raw warehouse
    // table whose schema isn't declared in source_schemas), the type will be
    // Unknown — in which case we skip the type-shape checks rather than
    // emit a misleading "not temporal" or "is nullable" error. The runtime
    // will catch any actual type mismatch when SQL execution fails.
    let type_known = !matches!(column.data_type, crate::types::RockyType::Unknown);

    // E021: time_column must be a date/timestamp type.
    if type_known && !column.data_type.is_temporal() {
        diagnostics.push(
            Diagnostic::error(
                E021,
                model_name,
                format!(
                    "time_column '{time_column}' has type {:?}, but time_interval requires a date or timestamp column",
                    column.data_type
                ),
            )
            .with_suggestion(
                "Change the column to DATE/TIMESTAMP, or pick a different time_column",
            ),
        );
    }

    // E022: time_column must not be nullable. Partition keys can't be NULL.
    // Skip when the type is Unknown — the nullable bit defaults to true in
    // that case, which would falsely fire on every model with an inferred
    // upstream. Skip also when the model's own WHERE compares the column:
    // a comparison is never TRUE on NULL, so no emitted row has a NULL key,
    // whatever the upstream column allows.
    if type_known
        && column.nullable
        && !where_rejects_null_column(&model.sql, time_column, NullFilter::Comparison, dialect)
    {
        diagnostics.push(
            Diagnostic::error(
                E022,
                model_name,
                format!(
                    "time_column '{time_column}' is nullable, but partition keys cannot be NULL"
                ),
            )
            // Name only remedies that clear E022. A filter in an upstream
            // model does not: inference does not read a WHERE clause, so the
            // upstream column stays nullable. Only this model's own WHERE
            // comparison on the bare column counts ([`where_rejects_null_column`]),
            // and `IS NOT NULL` is not such a comparison.
            .with_suggestion(format!(
                "In the outer SELECT's WHERE, compare `{time_column}` with `>=`, `>`, `<`, \
                 `<=`, `=` or `<>`, joined by AND, and select it as a bare column, as in \
                 `WHERE {time_column} >= @start_date AND {time_column} < @end_date`. Spell \
                 the column in the WHERE exactly as in the SELECT, with the same qualifier. \
                 `BETWEEN` and `OR` do not count, and the WHERE does not help under GROUP BY \
                 ROLLUP, CUBE or GROUPING SETS. Or COALESCE it with a NOT NULL column of the \
                 same type, NOT NULL as Rocky knows it (declared or inferred), as in \
                 `COALESCE({time_column}, other_col)`. Or read it from a column that is NOT \
                 NULL in a source schema Rocky has. A filter in an upstream model, or `WHERE \
                 {time_column} IS NOT NULL`, does not help: Rocky does not read them when it infers nullability"
            )),
        );
    }

    // E025: granularity = "hour" requires a TIMESTAMP column. A DATE column
    // has no time-of-day and can't carry hourly partitions. Same Unknown
    // handling as E021/E022.
    if type_known
        && granularity == TimeGrain::Hour
        && matches!(column.data_type, crate::types::RockyType::Date)
    {
        diagnostics.push(
            Diagnostic::error(
                E025,
                model_name,
                format!(
                    "granularity 'hour' requires a TIMESTAMP column, but '{time_column}' is DATE"
                ),
            )
            .with_suggestion("Use granularity = 'day' for DATE columns, or convert to TIMESTAMP"),
        );
    }

    // E024 / W024: validate placeholder usage in the SQL body.
    diagnostics.extend(check_time_interval_placeholders(
        model_name,
        &model.sql,
        time_column,
        granularity,
        dialect,
    ));

    // E026: first_partition format must match the granularity.
    if let Some(fp) = first_partition {
        diagnostics.extend(check_first_partition(model_name, granularity, fp));
    }

    diagnostics
}

/// Validate a model's `merge` strategy against its typed output schema.
///
/// Returns diagnostics for any of the following violations (no diagnostic if
/// the model isn't using `merge`):
///
/// | Code  | Severity | Meaning |
/// |-------|----------|---------|
/// | W006  | Warning  | `unique_key` column not in the model's output schema |
///
/// This is the merge-key counterpart to [`check_time_interval_strategy`]'s
/// E020: a `unique_key` naming a column the model doesn't produce is a typo
/// that would otherwise only surface when the warehouse rejects the generated
/// `MERGE ... ON` clause.
///
/// # Why this warns rather than errors
///
/// The check can only be as trustworthy as the compiler's enumeration of a
/// model's output columns, and that enumeration is recovered from lineage
/// extraction rather than a full semantic analysis of the SQL. Three distinct
/// false-positive classes were found in this check before it ever shipped, each
/// one a different way the enumeration falls short. Under an error severity
/// every such gap fails a valid build; under a warning it costs a line of
/// output. Given a soft input signal, the soft severity is the honest one.
///
/// # `schema_complete`
///
/// Supplied by [`crate::semantic::ModelSchema::schema_is_complete`] — the check
/// runs only when the model's output columns are *provably* the whole set. It
/// deliberately does not re-derive that locally: this is an absence check, and
/// "column X is not here" is only meaningful against a complete list. A star
/// may expand from a raw source with no known schema; an unnamed non-identifier
/// projection item (`SELECT (order_id)`) contributes no entry at all. In both
/// cases `typed_cols` is a partial view and every key would look missing.
///
/// # Case sensitivity — matched case-insensitively, with one known gap
///
/// `unique_key` entries are constrained to `^[a-zA-Z0-9_]+$` by
/// [`rocky_sql::validation::validate_identifier`], so a key is always a plain
/// identifier. What each dialect then does with it differs, and the survey
/// matters because it bounds what this check can honestly claim:
///
/// | Adapter    | `merge_into` renders the key as | Case behaviour |
/// |------------|---------------------------------|----------------|
/// | Databricks | `t.{key} = s.{key}` — backticks | resolves case-insensitively |
/// | DuckDB     | `t.{key} = s.{key}` — double-quoted | resolves case-insensitively |
/// | `BigQuery` | `target.{key} = source.{key}` — backticks | resolves case-insensitively |
/// | Snowflake  | `t.{q} = s.{q}` — **double-quoted** via `quote_identifier` | case-**sensitive** |
/// | Trino      | n/a — returns `not_supported`; `merge` is rejected at validate time | n/a |
///
/// Snowflake quotes deliberately: it folds unquoted identifiers to uppercase,
/// so a lowercase stored column only resolves under explicit quoting. The
/// consequence for this check is a real, accepted limitation: `unique_key =
/// ["ORDER_ID"]` against a projected `order_id` passes here and then fails at
/// run time on Snowflake alone.
///
/// Matching case-insensitively anyway is the correct trade:
///
/// - Exact matching would emit on every case-only difference, which is valid on
///   four of the five adapters — trading a Snowflake-only false negative for a
///   false positive on everything else.
/// - Deciding per dialect is not possible here. The target adapter is not
///   reachable at typecheck time: neither
///   [`crate::compile::CompilerConfig`] nor `typecheck_project_with_models`
///   carries one, and callers such as the LSP and `rocky-ai` legitimately have
///   no adapter configured at all. Plumbing one through to serve a single
///   warning is not a trade worth making.
/// - The failure this check exists to prevent — a typo'd key — is caught
///   regardless; only the case-variant subset escapes, and only on Snowflake.
///
/// The Snowflake gap is documented rather than closed. Closing it belongs with
/// a dialect-aware validation pass that has the adapter in hand, not here.
///
/// # Boundary
///
/// Case-insensitive matching cannot disambiguate a model that projects two
/// columns differing only in case (`Order_ID` and `order_id`). `unique_key =
/// ["ORDER_ID"]` matches both and the check stays quiet. That is acceptable:
/// this is an existence check, and the column does exist. Such a model is
/// already ambiguous on every case-insensitive warehouse — the ambiguity is the
/// projection's, and diagnosing it belongs to a duplicate-column check.
fn check_merge_strategy(
    model: &rocky_core::models::Model,
    typed_cols: &[crate::types::TypedColumn],
    schema_complete: bool,
) -> Vec<Diagnostic> {
    use rocky_core::models::StrategyConfig;

    let model_name = model.config.name.as_str();

    let StrategyConfig::Merge { unique_key, .. } = &model.config.strategy else {
        // Not a merge model — nothing to check.
        return Vec::new();
    };

    // Can't enumerate the model's real output columns, so an absence check
    // would be guesswork. Stay quiet rather than emit a false positive.
    if !schema_complete {
        return Vec::new();
    }

    // W006: every unique_key entry must exist in the typed output schema.
    //
    // Matched case-insensitively — see this function's doc comment for the
    // per-adapter survey behind that choice and the gap it accepts.
    unique_key
        .iter()
        .filter(|key| !typed_cols.iter().any(|c| c.name.eq_ignore_ascii_case(key)))
        .map(|key| {
            Diagnostic::warning(
                W006,
                model_name,
                format!("unique_key '{key}' is not in the output schema of model '{model_name}'"),
            )
            .with_suggestion(format!(
                "Available columns: {}",
                typed_cols
                    .iter()
                    .map(|c| c.name.as_str())
                    .collect::<Vec<_>>()
                    .join(", ")
            ))
        })
        .collect()
}

/// W075: a `unique_key` column of a model that merges can hold NULL (#2769).
///
/// `MERGE ... ON t.k = s.k` never matches a NULL key, so a NULL-key source row
/// is inserted again on every run that reads it. This covers `merge` models and
/// `incremental` models with a `unique_key`, which emit the same `MERGE`.
///
/// Fires only on a proven nullable bit, as E022 does: the column's type is
/// known, `nullability_proven` says the bit rests on known types, and the
/// model's own WHERE does not reject NULL for the column. A guessed bit never
/// warns. A key that is not an output column is W006's business (or a
/// `[[surrogate_key]]` column, added at run time).
fn check_merge_key_nullability(
    model: &rocky_core::models::Model,
    typed_cols: &[crate::types::TypedColumn],
    nullability_proven: impl Fn(&str) -> bool,
    dialect: ParseDialect,
) -> Vec<Diagnostic> {
    use rocky_core::models::StrategyConfig;

    let (StrategyConfig::Merge { unique_key, .. } | StrategyConfig::Incremental { unique_key, .. }) =
        &model.config.strategy
    else {
        return Vec::new();
    };
    let model_name = model.config.name.as_str();

    unique_key
        .iter()
        .filter_map(|key| {
            let column = typed_cols
                .iter()
                .find(|c| c.name.eq_ignore_ascii_case(key))?;
            let name = column.name.as_str();
            let nullable = column.data_type != crate::types::RockyType::Unknown
                && column.nullable
                && nullability_proven(name)
                && !where_rejects_null_column(&model.sql, name, NullFilter::AlsoIsNotNull, dialect);
            nullable.then(|| {
                Diagnostic::warning(
                    W075,
                    model_name,
                    format!(
                        "unique_key column '{key}' of model '{model_name}' can be NULL: \
                         NULL never matches in MERGE, so every run that reads a NULL-key \
                         row inserts it again"
                    ),
                )
                // Name only remedies that clear W075.
                .with_suggestion(format!(
                    "In the outer SELECT's WHERE, add `{name} IS NOT NULL` (joined by AND) \
                     and select `{name}` as a bare column. Or COALESCE it with a value that \
                     keeps the key unique, as in `COALESCE({name}, other_col) AS {name}` \
                     with a NOT NULL `other_col`. Or declare it NOT NULL in the source. \
                     A filter in an upstream model does not clear this warning. \
                     `rocky compile --deny-warnings W075` makes it an error"
                ))
            })
        })
        .collect()
}

/// E037 / E046 / W046 — validate a transformation `incremental` model (#1990).
///
/// An `incremental` model loads only rows past the target's own
/// `MAX(<watermark>)`. That needs a watermark column and a place to apply it:
///
/// - no `timestamp_column` (alias `watermark`) → **E037**: the only SQL left
///   is an unfiltered INSERT that appends every row again on each run;
/// - an `@incremental_filter` placeholder in the SQL → valid;
/// - no placeholder → the runtime filters the model's *output* column, which
///   is only equivalent when lineage proves that column is a direct
///   passthrough (`TransformKind::Direct`) of one input column. Anything else
///   (an expression, an aggregate, a `SELECT *`, SQL lineage cannot read) →
///   **E046**, naming where to put the placeholder;
/// - a watermark absent from a provably complete output schema → **E046**:
///   the target would have no such column to take `MAX` of;
/// - `lookback` without `unique_key` → **W046**: the re-read window is
///   appended again on every run;
/// - no `lookback` (with or without `unique_key`) → **W056**: the strict `>`
///   watermark skips a late row whose timestamp equals the target's `MAX`;
///   `unique_key` only merges rows the filter reads, so it does not help.
///
/// A placeholder in a model of any other strategy is **E046** too: nothing
/// would resolve it, and the warehouse would reject the SQL.
///
/// Loaded `microbatch` models are normalized to `time_interval` before this
/// check, so they receive the partition-window validation instead.
fn check_incremental_strategy(
    model: &rocky_core::models::Model,
    typed_cols: &[TypedColumn],
    schema_complete: bool,
    dialect: ParseDialect,
) -> Vec<Diagnostic> {
    use rocky_core::incremental_filter::{PLACEHOLDER, has_placeholder};
    use rocky_core::models::StrategyConfig;

    let model_name = model.config.name.as_str();
    let StrategyConfig::Incremental {
        timestamp_column,
        unique_key,
        lookback,
        filter_column,
        ..
    } = &model.config.strategy
    else {
        if has_placeholder(&model.sql) {
            return vec![
                Diagnostic::error(
                    E046,
                    model_name,
                    format!(
                        "model '{model_name}' uses `{PLACEHOLDER}`, but its strategy is not \
                         `incremental`: nothing resolves the placeholder, so the warehouse \
                         would reject the SQL"
                    ),
                )
                .with_suggestion(
                    "Set `[strategy] type = \"incremental\"` with `timestamp_column`, or remove \
                     the placeholder",
                ),
            ];
        }
        return Vec::new();
    };

    let Some(watermark) = timestamp_column.as_deref().filter(|w| !w.is_empty()) else {
        return vec![
            Diagnostic::error(
                E037,
                model_name,
                format!(
                    "model '{model_name}' uses `type = \"incremental\"` with no watermark \
                     column: without one Rocky can only emit an unfiltered INSERT, which \
                     appends every row again on each run"
                ),
            )
            .with_suggestion(format!(
                "Declare the watermark in [strategy] — `timestamp_column = \"updated_at\"` — and \
                 put `{PLACEHOLDER}` where the filter belongs (`WHERE {PLACEHOLDER}`); or use \
                 `type = \"merge\"`, `\"delete_insert\"`, `\"time_interval\"` or \
                 `\"full_refresh\"`"
            )),
        ];
    };

    if rocky_sql::validation::validate_identifier(watermark).is_err() {
        return vec![
            Diagnostic::error(
                E046,
                model_name,
                format!(
                    "model '{model_name}': incremental watermark '{watermark}' is not a plain \
                 column name"
                ),
            )
            .with_suggestion("Name an output column of the model: letters, digits and `_`"),
        ];
    }

    let mut diagnostics = Vec::new();

    if let Some(filter) = filter_column
        && let Err(reason) = rocky_core::incremental_filter::validate_filter_column(filter)
    {
        diagnostics.push(
            Diagnostic::error(
                E046,
                model_name,
                format!("model '{model_name}': incremental {reason}"),
            )
            .with_suggestion(
                "Set `filter_column` to a column or `<alias>.<column>` of the model's input",
            ),
        );
    }

    if schema_complete
        && !typed_cols.is_empty()
        && !typed_cols
            .iter()
            .any(|c| ColumnNames::of(dialect.with_names).same(&c.name, watermark))
    {
        diagnostics.push(
            Diagnostic::error(
                E046,
                model_name,
                format!(
                    "model '{model_name}': incremental watermark '{watermark}' is not an output \
                     column, so the target has no '{watermark}' to take MAX() of"
                ),
            )
            .with_suggestion(format!(
                "Select the watermark in the model output. Output columns: {}",
                typed_cols
                    .iter()
                    .map(|c| c.name.as_str())
                    .collect::<Vec<_>>()
                    .join(", ")
            )),
        );
    }

    if !has_placeholder(&model.sql)
        && !watermark_is_direct_passthrough(&model.sql, watermark, dialect)
    {
        diagnostics.push(
            Diagnostic::error(
                E046,
                model_name,
                format!(
                    "model '{model_name}' declares incremental watermark '{watermark}' but its \
                     SQL has no `{PLACEHOLDER}`, and Rocky cannot prove '{watermark}' passes \
                     straight through from an input column, so filtering the model output on \
                     it may not select the new input rows"
                ),
            )
            .with_suggestion(format!(
                "Put `{PLACEHOLDER}` in the WHERE clause that reads the source \
                 (`WHERE {PLACEHOLDER}`), and set `filter_column = \"<alias>.<column>\"` in \
                 [strategy] when it compares a qualified or renamed input column"
            )),
        );
    }

    if lookback.is_some_and(|lb| lb.amount > 0) && unique_key.is_empty() {
        diagnostics.push(
            Diagnostic::warning(
                W046,
                model_name,
                format!(
                    "model '{model_name}' sets an incremental `lookback` without `unique_key`: \
                     each run appends the re-read window again, duplicating those rows"
                ),
            )
            .with_suggestion("Add `unique_key` so the window is merged, or remove `lookback`"),
        );
    }

    if !lookback.is_some_and(|lb| lb.amount > 0) {
        let key_note = if unique_key.is_empty() {
            ""
        } else {
            "; `unique_key` alone does not help: it merges the rows the filter reads, \
             but the filter never reads that row again"
        };
        diagnostics.push(
            Diagnostic::warning(
                W056,
                model_name,
                format!(
                    "model '{model_name}' is an incremental model with no `lookback`: the \
                     filter is a strict `>` against the target's `MAX({watermark})`, so a row \
                     that arrives late with a '{watermark}' equal to that maximum is never \
                     loaded{key_note}"
                ),
            )
            .with_suggestion(
                "Set `lookback` (for example `\"1 hour\"`) so each run re-reads that window, \
                 together with `unique_key` so the re-read rows are merged instead of \
                 appended again. `unique_key` without `lookback` does not load the late row. \
                 Or confirm the source never delivers rows at an already-loaded timestamp",
            ),
        );
    }

    diagnostics
}

/// Whether the watermark is `q.c`, where `c` is a name the column list of the
/// table alias `q` gave, `FROM u AS q(c)` (#3197). Lineage cannot say which
/// column of `u` that is, so it traces to no table, but it is still one column
/// of that one table.
fn is_listed_column_of_a_table(
    body: &SetExpr,
    watermark: &str,
    names: ColumnNames,
    tables: &[rocky_sql::lineage::TableReference],
) -> bool {
    let SetExpr::Select(select) = body else {
        return false;
    };
    select.projection.iter().any(|item| {
        let (expr, alias) = match item {
            SelectItem::ExprWithAlias { expr, alias } => (expr, Some(alias)),
            SelectItem::UnnamedExpr(expr) => (expr, None),
            _ => return false,
        };
        let Expr::CompoundIdentifier(parts) = expr else {
            return false;
        };
        let [.., qualifier, column] = parts.as_slice() else {
            return false;
        };
        names.same(&alias.unwrap_or(column).value, watermark)
            && tables.iter().any(|t| {
                t.binding == rocky_sql::lineage::TableBinding::Physical
                    && t.alias
                        .as_deref()
                        .is_some_and(|a| a.eq_ignore_ascii_case(&qualifier.value))
                    && t.column_list
                        .iter()
                        .any(|listed| names.same(listed, &column.value))
            })
    })
}

/// Whether inference knows the position of every column of every table `sql`
/// reads, so that a column list renames the right one (#3197). Answered only
/// for one `SELECT` with no `WITH` over named tables: each must be a source
/// table with a schema, or a model whose columns are complete and fixed by
/// its own SQL.
fn table_positions_are_known(
    sql: &str,
    reader: &str,
    graph: &SemanticGraph,
    relations: Relations<'_>,
    model_by_name: &HashMap<&str, &rocky_core::models::Model>,
    dialects: &TargetDialects,
) -> bool {
    let Ok(statements) = dialects.parse_dialect(reader).parse(sql) else {
        return false;
    };
    let [Statement::Query(query)] = statements.as_slice() else {
        return false;
    };
    let SetExpr::Select(select) = query.body.as_ref() else {
        return false;
    };
    let known = |factor: &TableFactor| {
        let TableFactor::Table {
            name, args: None, ..
        } = factor
        else {
            return false;
        };
        let name = name.to_string();
        let model = match relations.reach(reader, &name) {
            Reach::Typed(key) => key,
            Reach::Source => return relations.source(&name).is_some(),
            Reach::Unknown => return false,
        };
        if !graph.models.contains_key(&model) {
            return relations.get(reader, &name).is_some();
        }
        let (Some(schema), Some(upstream)) = (
            graph.model_schema(&model),
            model_by_name.get(model.as_str()),
        ) else {
            return false;
        };
        schema.schema_is_complete()
            && has_provably_fixed_output_names(
                &upstream.sql,
                schema.star_columns_complete,
                dialects.parse_dialect(&model),
            )
    };
    query.with.is_none()
        && select.lateral_views.is_empty()
        && select.from.iter().all(|from| {
            known(&from.relation) && from.joins.iter().all(|join| known(&join.relation))
        })
}

/// Whether `watermark` is an output column copied unchanged from one column
/// of a physical input table — the only shape for which filtering the model's
/// output equals filtering its input. Any doubt answers `false`:
/// unparseable SQL, a `SELECT *`, an expression, two output columns of that
/// name, a column read from a CTE or a derived table (whose own body may
/// aggregate), or a top-level `LIMIT` / `OFFSET` / `FETCH` (which picks rows
/// before the filter would).
fn watermark_is_direct_passthrough(sql: &str, watermark: &str, dialect: ParseDialect) -> bool {
    use rocky_sql::lineage::{TableBinding, TransformKind};

    let Ok(statements) = dialect.parse(sql) else {
        return false;
    };
    let [Statement::Query(query)] = statements.as_slice() else {
        return false;
    };
    if query.with.is_some() || query.limit_clause.is_some() || query.fetch.is_some() {
        return false;
    }
    let Ok(lineage) = rocky_sql::lineage::extract_lineage_with(sql, dialect) else {
        return false;
    };
    let names = ColumnNames::of(dialect.with_names);
    let mut edges = lineage
        .columns
        .iter()
        .filter(|c| names.same(&c.target_column, watermark));
    let (Some(edge), None) = (edges.next(), edges.next()) else {
        return false;
    };
    if !matches!(edge.transform, TransformKind::Direct) {
        return false;
    }
    let physical = |t: &&rocky_sql::lineage::TableReference| {
        t.binding == TableBinding::Physical && t.name != "(subquery)"
    };
    match edge.source_table.as_deref() {
        Some(qualifier) => lineage.source_tables.iter().any(|t| {
            let named = t
                .alias
                .as_deref()
                .is_some_and(|a| a.eq_ignore_ascii_case(qualifier))
                || t.name.eq_ignore_ascii_case(qualifier)
                || t.name
                    .rsplit('.')
                    .next()
                    .is_some_and(|last| last.eq_ignore_ascii_case(qualifier));
            named && physical(&t)
        }),
        // An unqualified column is unambiguous only with one relation.
        None => {
            matches!(lineage.source_tables.as_slice(), [only] if physical(&only))
                || is_listed_column_of_a_table(
                    &query.body,
                    watermark,
                    names,
                    &lineage.source_tables,
                )
        }
    }
}

/// E024 — both `@start_date` and `@end_date` must bound the rows the model
/// emits.
///
/// A placeholder counts only where it filters rows: a `WHERE`, `HAVING`,
/// `QUALIFY` or `PREWHERE` clause, or the `ON` clause of an inner or semi
/// join. A placeholder in a comment, inside a longer string literal, or only
/// in the projection does not count (#2233): such a model copies every source
/// row on each partition run. The quoted form `'@start_date'` counts, because
/// the runtime substitutes it like the bare form.
///
/// The filter must reach every row the model emits: each `UNION` branch, and
/// only CTEs and subqueries the output reads. See
/// [`emitted_rows_window_bound`].
///
/// When the SQL does not parse, the check cannot see where the placeholders
/// are, so it fails closed with E024.
///
/// W024 (#2770) — when E024 passes, the window must also bound
/// `time_column`. The run deletes the target rows whose `time_column` is in
/// the window, then inserts the model's rows. A model that filters the window
/// on another column can emit a row whose `time_column` is outside the window.
/// No later run deletes that row, so each re-run inserts it again. W024
/// repeats the E024 walk, but counts a comparison only when its column side
/// names `time_column` or a column the SQL renames to it
/// ([`time_column_names`]). It is a warning: Rocky cannot see through every
/// rename, and two columns can hold the same value.
///
/// A rename counts only when it keeps the value inside the partition window
/// of `grain` (#2907, [`keeps_window`]). A truncation coarser than the grain
/// (`DATE_TRUNC('month', ts) AS d` at `granularity = "day"`) or a shift
/// (`ts - INTERVAL 1 DAY AS d`) moves the emitted `time_column` off the
/// window the filter bounds. The same holds for the column side of the
/// filter (`d - INTERVAL 1 DAY >= @start_date`). W024 then fires with a
/// message that names the shift or truncation.
fn check_time_interval_placeholders(
    model_name: &str,
    sql: &str,
    time_column: &str,
    grain: rocky_ir::TimeGrain,
    dialect: ParseDialect,
) -> Vec<Diagnostic> {
    let Ok(statements) = dialect.parse(sql) else {
        return vec![
            Diagnostic::error(
                E024,
                model_name,
                "time_interval model SQL does not parse, so Rocky cannot verify that \
                 `@start_date` and `@end_date` bound the rows it emits",
            )
            .with_suggestion(
                "Write the model as one SELECT with `WHERE <ts_col> >= @start_date AND \
                 <ts_col> < @end_date`",
            ),
        ];
    };
    let rules = dialect.with_names;
    let bound = emitted_rows_window_bound(&statements, rules);
    let mut diags = Vec::new();
    match (bound.start, bound.end) {
        (true, true) => {
            let names = time_column_names(&statements, time_column, Some(grain), rules);
            let on_time_column = emitted_rows_window_bound_on(
                &statements,
                &names,
                Some(grain),
                Judge::default(),
                rules,
            );
            let bounds = |b: WindowBound| b.start && b.end;
            if bounds(on_time_column) {
                // The window bounds time_column.
            } else if bounds(emitted_rows_window_bound_on(
                &statements,
                &time_column_names(&statements, time_column, None, rules),
                None,
                Judge::default(),
                rules,
            )) {
                // The filter reaches time_column only through a rename or a
                // filter term that moves the value off the window, or its
                // placeholder side widens the window. Name the cause the
                // model has.
                let free_names = time_column_names(&statements, time_column, None, rules);
                let passes = |judge: Judge| {
                    bounds(emitted_rows_window_bound_on(
                        &statements,
                        &free_names,
                        None,
                        judge,
                        rules,
                    ))
                };
                let shift_cause = !passes(Judge {
                    shift: true,
                    ..Judge::default()
                });
                let inclusive_cause = !passes(Judge {
                    inclusive: true,
                    ..Judge::default()
                });
                let truncation_cause = !bounds(emitted_rows_window_bound_on(
                    &statements,
                    &names,
                    Some(grain),
                    Judge {
                        grain_only: true,
                        ..Judge::default()
                    },
                    rules,
                ));
                let mut causes: Vec<String> = Vec::new();
                let mut fixes: Vec<&str> = Vec::new();
                if shift_cause {
                    causes.push("it moves `@start_date` earlier or `@end_date` later".to_string());
                    fixes.push("compare it to `@start_date` and `@end_date` with no shift that widens the window");
                }
                if inclusive_cause {
                    causes.push(
                        "it ends the window with `<= @end_date` or `BETWEEN ... AND \
                         @end_date`, which also reads the first instant of the next \
                         partition (on a DATE column, its whole first day)"
                            .to_string(),
                    );
                    fixes.push("end the window with `< @end_date`");
                }
                if truncation_cause || (!shift_cause && !inclusive_cause) {
                    causes.push(format!(
                        "it reaches it only through a shift, a truncation coarser than \
                         the granularity '{grain}', or a function Rocky does not know to \
                         keep the value in the window",
                        grain = grain_name(grain),
                    ));
                    fixes.push(
                        "use a cast, `DATE()` or a truncation no coarser than the granularity, \
                         which keeps the value inside the window",
                    );
                }
                let cause = causes.join(", and ");
                let suggestion = {
                    let joined = fixes.join(", and ");
                    let mut chars = joined.chars();
                    chars
                        .next()
                        .map(|c| c.to_uppercase().collect::<String>() + chars.as_str())
                        .unwrap_or_default()
                };
                diags.push(
                    Diagnostic::warning(
                        W024,
                        model_name,
                        format!(
                            "time_interval model's window filter does not bound its \
                             time_column '{time_column}' on a partition: {cause}. The emitted \
                             '{time_column}' can be outside the window. A run deletes only the \
                             target rows whose '{time_column}' is in the window, so such a row \
                             is inserted again on each re-run of that partition",
                        ),
                    )
                    .with_suggestion(format!(
                        "Filter on '{time_column}' itself, as in `WHERE {time_column} >= \
                         @start_date AND {time_column} < @end_date` in an outer query. \
                         {suggestion}"
                    )),
                );
            } else {
                diags.push(
                    Diagnostic::warning(
                        W024,
                        model_name,
                        format!(
                            "time_interval model filters the window on a column other than \
                             its time_column '{time_column}'. A run deletes only the target \
                             rows whose '{time_column}' is in the window, so a row whose \
                             '{time_column}' is outside the window is inserted again on each \
                             re-run of that partition"
                        ),
                    )
                    .with_suggestion(format!(
                        "Filter on '{time_column}' or on the column it is projected from, as \
                         in `WHERE {time_column} >= @start_date AND {time_column} < \
                         @end_date`. Or set time_column to the column the filter uses"
                    )),
                );
            }
        }
        (false, false) => {
            let hint = unsure_read_spellings(&statements, rules).map_or_else(
                String::new,
                |(read, with)| {
                    format!(
                        ". `FROM {read}` may read the `WITH` name `{with}` or a table, depending \
                     on the warehouse or a setting: spell the two alike"
                    )
                },
            );
            diags.push(
                Diagnostic::error(
                    E024,
                    model_name,
                    "time_interval model must filter every row it emits on both \
                     `@start_date` and `@end_date` (in a WHERE, HAVING, QUALIFY or inner \
                     JOIN ON clause of each UNION branch, or of a CTE or subquery the output \
                     reads; a comment, a string literal, an unused CTE or the SELECT list \
                     does not count)",
                )
                .with_suggestion(format!(
                    "Add `WHERE <ts_col> >= @start_date AND <ts_col> < @end_date` to the model SQL{hint}"
                )),
            );
        }
        (true, false) => {
            diags.push(
                Diagnostic::error(
                    E024,
                    model_name,
                    "time_interval model filters on `@start_date` but not `@end_date` — partition window is unbounded above",
                )
                .with_suggestion("Add `AND <ts_col> < @end_date` to bound the upper end of the window"),
            );
        }
        (false, true) => {
            diags.push(
                Diagnostic::error(
                    E024,
                    model_name,
                    "time_interval model filters on `@end_date` but not `@start_date` — partition window is unbounded below",
                )
                .with_suggestion("Add `<ts_col> >= @start_date AND` to bound the lower end of the window"),
            );
        }
    }
    diags
}

/// The first read, as written, that may be a table or a `WITH` name (#2696),
/// with that `WITH` name. Names are not scoped here, so it is only a hint.
fn unsure_read_spellings(statements: &[Statement], rules: NameRules) -> Option<(String, String)> {
    struct Names {
        withs: Vec<ast::Ident>,
        reads: Vec<String>,
    }
    impl ast::Visitor for Names {
        type Break = ();

        fn pre_visit_query(&mut self, query: &ast::Query) -> std::ops::ControlFlow<()> {
            if let Some(with) = &query.with {
                self.withs
                    .extend(with.cte_tables.iter().map(|cte| cte.alias.name.clone()));
            }
            std::ops::ControlFlow::Continue(())
        }

        fn pre_visit_relation(&mut self, name: &ast::ObjectName) -> std::ops::ControlFlow<()> {
            self.reads.push(name.to_string());
            std::ops::ControlFlow::Continue(())
        }
    }
    let mut names = Names {
        withs: Vec::new(),
        reads: Vec::new(),
    };
    for statement in statements {
        let _ = ast::Visit::visit(statement, &mut names);
    }
    names.reads.iter().find_map(|read| {
        names.withs.iter().find_map(|alias| {
            let mut one = WithNames::new(rules);
            one.insert(alias, ());
            (one.get(read) == WithRead::Unsure).then(|| (read.clone(), alias.to_string()))
        })
    })
}

/// The lowercased names a [`W024`] window comparison may use for
/// `time_column`. The set starts with the column itself and grows, to a fixed
/// point, by the links below, found anywhere in the model's SQL. The first
/// four links and the positional link feed each other, so the whole set is
/// repeated until it stops growing:
///
/// - a rename `<term> AS <name in the set>` in a projection
///   (`SELECT event_ts AS ts`) adds the columns of the term;
/// - a column list on a CTE or derived table (`WITH w(ts) AS (SELECT
///   event_ts ...)`), with a listed name in the set, adds the columns of the
///   term at the same position;
/// - an equality of two plain columns (`ON e.ts = s.d`), one in the set,
///   adds the other;
/// - `<term> IN (SELECT <term2> ...)`, with a column of `<term>` in the set,
///   adds the columns of `<term2>`;
/// - a later branch of a set operation (`UNION`, `INTERSECT`, `EXCEPT`),
///   with a column of the first branch at the same position in the set, adds
///   the columns of the branch's term at that position (#3083). After a
///   positional link into a branch, only the positional links of a set
///   operation inside that branch apply (#3104): in its subqueries, or in a
///   CTE it reads, directly or through another CTE. So the links of one set
///   operation, or of two unrelated ones, do not chain, and a rename or an
///   equality in between cannot carry one branch's column to another's.
///
/// A term is a column term ([`is_column_term`]), as in
/// `CAST(event_ts AS DATE)`. With `grain` set, a rename or `IN` link counts
/// only when each of its terms keeps the value inside the partition window
/// ([`keeps_window`], #2907): a shift or a coarser truncation does not. With
/// `grain` unset, every column term counts; [`W024`] uses that set only to
/// word its message. Qualifiers are ignored. The links are taken
/// wherever they appear (under `OR`, in an outer join), and names are not
/// scoped to a subquery: a set operation inside a branch can link a column
/// that has the same name as one the branch reads from another table. So the
/// set can be too large: W024 then stays quiet. A link missing from this list
/// (a column list after a wildcard, for one) makes the set too small, and
/// W024 can then fire on a correct model. So can a name that a later hop
/// adds: a positional link adds `d` from one branch, and another branch's
/// truncated `d` then reads as the time column.
fn time_column_names(
    statements: &[Statement],
    time_column: &str,
    grain: Option<rocky_ir::TimeGrain>,
    rules: NameRules,
) -> HashSet<String> {
    use sqlparser::ast::{Visit, Visitor};
    use std::ops::ControlFlow;

    /// A link of a later set-operation branch (#3083): `key` is the output
    /// name at a position, `columns` the names in the branch's term there.
    struct Positional {
        key: String,
        columns: Vec<String>,
        /// The query that holds the set operation, as an index into the
        /// queries in visit order.
        query: usize,
        /// The branch, by address: the AST does not move during the walk.
        branch: *const ast::Select,
    }

    struct Renames {
        /// When any name in the first list is in the set, add every name in
        /// the second.
        links: Vec<(Vec<String>, Vec<String>)>,
        /// The grain a renaming term must keep the value inside, if any.
        grain: Option<rocky_ir::TimeGrain>,
        positional: Vec<Positional>,
        fold: ColumnNames,
        /// The queries visited so far.
        queries: usize,
        /// For each open query or `SELECT`, innermost last: the queries with
        /// positional links inside it, and the length of [`Self::ctes`] when
        /// it opened.
        open: Vec<(HashSet<usize>, usize)>,
        /// The CTEs visible here, innermost last: name as written and the
        /// queries with positional links inside it. A CTE is listed only
        /// after its body, so a recursive reference adds nothing.
        ctes: WithNames<HashSet<usize>>,
        /// The parenthesised branches of a set operation, by address. The
        /// operation above them has read each one with its own names, so
        /// the walk must not read it again as a query of its own.
        branch_queries: HashSet<*const ast::Query>,
        /// The name of each CTE whose body is not visited yet, as written.
        cte_bodies: HashMap<*const ast::Query, ast::Ident>,
        /// The queries with positional links inside each `SELECT` that has
        /// any.
        inside: HashMap<*const ast::Select, HashSet<usize>>,
    }
    impl Renames {
        /// Whether `expr` can carry a rename link: a column term that, when
        /// a grain is set, keeps the value inside its window.
        fn renames(&self, expr: &Expr) -> bool {
            is_column_term(expr) && self.grain.is_none_or(|grain| keeps_window(expr, grain))
        }

        fn add_set_expr(&mut self, body: &SetExpr) {
            self.add_branch(body, &[]);
        }

        /// `names` are the output names a set operation above gives this
        /// branch by position (the first branch's, #3083). A term at a
        /// position with a name links to it, so a later branch that filters
        /// its own unaliased column still reaches the name. `BY NAME`
        /// matches by name, so it passes no list.
        fn add_branch(&mut self, body: &SetExpr, names: &[String]) {
            match body {
                SetExpr::Select(select) => {
                    // A wildcard hides the positions after it.
                    let mut positional = true;
                    for (index, item) in select.projection.iter().enumerate() {
                        if matches!(
                            item,
                            SelectItem::Wildcard(_) | SelectItem::QualifiedWildcard(..)
                        ) {
                            positional = false;
                        }
                        if let SelectItem::ExprWithAlias { expr, alias } = item
                            && self.renames(expr)
                        {
                            let mut terms = Vec::new();
                            column_term_names(expr, self.fold, &mut terms);
                            self.links.push((vec![self.fold.key(&alias.value)], terms));
                        }
                        let (SelectItem::UnnamedExpr(expr)
                        | SelectItem::ExprWithAlias { expr, .. }) = item
                        else {
                            continue;
                        };
                        if positional
                            && let Some(name) = names.get(index)
                            && !name.is_empty()
                            && self.renames(expr)
                        {
                            let mut terms = Vec::new();
                            column_term_names(expr, self.fold, &mut terms);
                            self.positional.push(Positional {
                                key: name.clone(),
                                columns: terms,
                                query: self.queries,
                                branch: std::ptr::from_ref(select.as_ref()),
                            });
                        }
                    }
                }
                SetExpr::SetOperation {
                    left,
                    right,
                    set_quantifier,
                    ..
                } => {
                    let by_name = matches!(
                        set_quantifier,
                        ast::SetQuantifier::ByName
                            | ast::SetQuantifier::AllByName
                            | ast::SetQuantifier::DistinctByName
                    );
                    let own;
                    let names = if by_name {
                        &[]
                    } else if names.is_empty() {
                        own = first_branch_output_names(body, self.fold);
                        &own[..]
                    } else {
                        names
                    };
                    self.add_branch(left, names);
                    self.add_branch(right, names);
                }
                // A parenthesised branch takes the same positions.
                SetExpr::Query(query) => {
                    self.branch_queries
                        .insert(std::ptr::from_ref(query.as_ref()));
                    self.add_branch(&query.body, names);
                }
                _ => {}
            }
        }

        /// A column list on a CTE or derived table (`w(order_date)`) renames
        /// each output column of its body, by position.
        fn add_alias_columns(&mut self, alias: &ast::TableAlias, body: &SetExpr) {
            if alias.columns.is_empty() {
                return;
            }
            match body {
                SetExpr::Select(select) => {
                    // A wildcard hides the positions; no link is added.
                    if select.projection.iter().any(|item| {
                        !matches!(
                            item,
                            SelectItem::UnnamedExpr(_) | SelectItem::ExprWithAlias { .. }
                        )
                    }) {
                        return;
                    }
                    for (column, item) in alias.columns.iter().zip(&select.projection) {
                        let (SelectItem::UnnamedExpr(expr)
                        | SelectItem::ExprWithAlias { expr, .. }) = item
                        else {
                            continue;
                        };
                        if self.renames(expr) {
                            let mut names = Vec::new();
                            column_term_names(expr, self.fold, &mut names);
                            self.links
                                .push((vec![self.fold.key(&column.name.value)], names));
                        }
                    }
                }
                SetExpr::SetOperation { left, right, .. } => {
                    self.add_alias_columns(alias, left);
                    self.add_alias_columns(alias, right);
                }
                SetExpr::Query(query) => self.add_alias_columns(alias, &query.body),
                _ => {}
            }
        }
    }
    impl Visitor for Renames {
        type Break = ();
        fn pre_visit_query(&mut self, query: &ast::Query) -> ControlFlow<()> {
            self.queries += 1;
            let before = self.positional.len();
            if !self.branch_queries.contains(&std::ptr::from_ref(query)) {
                self.add_set_expr(&query.body);
            }
            let mut inside = HashSet::new();
            if self.positional.len() > before {
                inside.insert(self.queries);
            }
            self.open.push((inside, self.ctes.len()));
            if let Some(with) = &query.with {
                for cte in &with.cte_tables {
                    self.add_alias_columns(&cte.alias, &cte.query.body);
                    self.cte_bodies.insert(
                        std::ptr::from_ref(cte.query.as_ref()),
                        cte.alias.name.clone(),
                    );
                }
            }
            ControlFlow::Continue(())
        }
        fn post_visit_query(&mut self, query: &ast::Query) -> ControlFlow<()> {
            if let Some((inside, visible)) = self.open.pop() {
                self.ctes.truncate(visible);
                // A CTE counts only where it is read.
                if let Some(name) = self.cte_bodies.remove(&std::ptr::from_ref(query)) {
                    self.ctes.insert(&name, inside);
                } else if let Some((outer, _)) = self.open.last_mut() {
                    outer.extend(inside);
                }
            }
            ControlFlow::Continue(())
        }
        fn pre_visit_select(&mut self, _: &ast::Select) -> ControlFlow<()> {
            self.open.push((HashSet::new(), self.ctes.len()));
            ControlFlow::Continue(())
        }
        fn post_visit_select(&mut self, select: &ast::Select) -> ControlFlow<()> {
            if let Some((inside, _)) = self.open.pop()
                && !inside.is_empty()
            {
                if let Some((outer, _)) = self.open.last_mut() {
                    outer.extend(&inside);
                }
                self.inside.insert(std::ptr::from_ref(select), inside);
            }
            ControlFlow::Continue(())
        }
        fn pre_visit_relation(&mut self, relation: &ast::ObjectName) -> ControlFlow<()> {
            // An `Unsure` read adds nothing: the link set may then be too
            // small, as for any link this walk cannot see.
            if let [ast::ObjectNamePart::Identifier(_)] = relation.0.as_slice()
                && let WithRead::Cte(inside) = self.ctes.get(&relation.to_string())
                && let Some((outer, _)) = self.open.last_mut()
            {
                outer.extend(inside);
            }
            ControlFlow::Continue(())
        }
        fn pre_visit_table_factor(&mut self, factor: &ast::TableFactor) -> ControlFlow<()> {
            if let ast::TableFactor::Derived {
                subquery,
                alias: Some(alias),
                ..
            } = factor
            {
                self.add_alias_columns(alias, &subquery.body);
            }
            ControlFlow::Continue(())
        }
        fn pre_visit_expr(&mut self, expr: &Expr) -> ControlFlow<()> {
            let plain = |e: &Expr| matches!(e, Expr::Identifier(_) | Expr::CompoundIdentifier(_));
            match expr {
                Expr::BinaryOp {
                    left,
                    op: ast::BinaryOperator::Eq,
                    right,
                } if plain(left) && plain(right) => {
                    let (mut l, mut r) = (Vec::new(), Vec::new());
                    column_term_names(left, self.fold, &mut l);
                    column_term_names(right, self.fold, &mut r);
                    self.links.push((l.clone(), r.clone()));
                    self.links.push((r, l));
                }
                Expr::In {
                    expr,
                    target: InTarget::Subquery(subquery),
                    ..
                } if self.renames(expr) => {
                    if let SetExpr::Select(select) = subquery.body.as_ref()
                        && let [
                            SelectItem::UnnamedExpr(inner)
                            | SelectItem::ExprWithAlias { expr: inner, .. },
                        ] = select.projection.as_slice()
                        && self.renames(inner)
                    {
                        let (mut outer, mut inner_names) = (Vec::new(), Vec::new());
                        column_term_names(expr, self.fold, &mut outer);
                        column_term_names(inner, self.fold, &mut inner_names);
                        self.links.push((outer, inner_names));
                    }
                }
                _ => {}
            }
            ControlFlow::Continue(())
        }
    }

    let mut renames = Renames {
        links: Vec::new(),
        grain,
        positional: Vec::new(),
        fold: ColumnNames::of(rules),
        queries: 0,
        open: Vec::new(),
        ctes: WithNames::new(rules),
        branch_queries: HashSet::new(),
        cte_bodies: HashMap::new(),
        inside: HashMap::new(),
    };
    for statement in statements {
        let _ = statement.visit(&mut renames);
    }
    // Each name is reached in a scope: `None` without a positional link, or
    // the queries inside the branch that the last positional link entered.
    // Every branch with nothing inside shares one empty scope. A positional
    // link fires from `None`, or when its query is in the scope. Each name
    // and scope pair is handled once, so the work is polynomial.
    let nothing = HashSet::new();
    type Scope = Option<*const HashSet<usize>>;
    let mut reached: HashMap<String, HashSet<Scope>> = HashMap::new();
    let mut todo: Vec<(&str, Option<&HashSet<usize>>)> = Vec::new();
    let time_column = ColumnNames::of(rules).key(time_column);
    todo.push((&time_column, None));
    while let Some((name, scope)) = todo.pop() {
        let scopes = reached.entry(name.to_owned()).or_default();
        // `None` allows every link, so it covers the other scopes.
        if scopes.contains(&None) || !scopes.insert(scope.map(std::ptr::from_ref)) {
            continue;
        }
        for (keys, columns) in &renames.links {
            if keys.iter().any(|key| key == name) {
                todo.extend(columns.iter().map(|column| (column.as_str(), scope)));
            }
        }
        for link in &renames.positional {
            if link.key == name && scope.is_none_or(|inside| inside.contains(&link.query)) {
                let inside = renames.inside.get(&link.branch).unwrap_or(&nothing);
                todo.extend(
                    link.columns
                        .iter()
                        .map(|column| (column.as_str(), Some(inside))),
                );
            }
        }
    }
    reached.into_keys().collect()
}

/// Which window placeholders bound a row set. `start` is set when every row
/// in the set passed a row filter on `@start_date`; `end` likewise for
/// `@end_date`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct WindowBound {
    start: bool,
    end: bool,
}

impl WindowBound {
    /// Rows that one of two bounded inputs restricts (an inner join, an
    /// `INTERSECT`, a filter on top of a source).
    fn or(self, other: Self) -> Self {
        Self {
            start: self.start || other.start,
            end: self.end || other.end,
        }
    }

    /// Rows that both inputs contribute unfiltered (each `UNION` branch, each
    /// side of a `FULL OUTER JOIN`).
    fn and(self, other: Self) -> Self {
        Self {
            start: self.start && other.start,
            end: self.end && other.end,
        }
    }
}

/// What the window walk knows at a point in the query.
struct CteScope<'c> {
    /// The CTEs visible here, matched as the target warehouse matches them
    /// (#3038): the bound of the rows each holds.
    ctes: WithNames<WindowBound>,
    /// How column names compare.
    fold: ColumnNames,
    /// When set, a placeholder comparison counts only when its column side
    /// names one of these lowercased columns ([`W024`]). `None` counts a
    /// comparison on any column ([`E024`]).
    columns: Option<&'c HashSet<String>>,
    /// When set with [`Self::columns`], the column side must also keep the
    /// value inside the window of this grain ([`keeps_window`], #2907):
    /// `order_date - INTERVAL 1 DAY >= @start_date` does not bound
    /// `order_date`.
    grain: Option<rocky_ir::TimeGrain>,
    /// Judge the direction of a placeholder shift without [`Self::grain`]
    /// (W024 cause finding). Implied by `grain`, except for a
    /// `grain_only` walk.
    judge_shift: bool,
    /// Judge an inclusive end (`<= @end_date`, `BETWEEN ... AND @end_date`)
    /// without [`Self::grain`] (W024 cause finding). Implied by `grain`, except for a
    /// `grain_only` walk.
    judge_inclusive: bool,
}

impl CteScope<'_> {
    /// Whether `<= end` and `BETWEEN ... AND end` fail to bound the end:
    /// `@end_date` is the first instant of the next partition, so the
    /// comparison reads it (on a `DATE` column, its whole first day). An end
    /// that carries a shift, such as `@end_date - INTERVAL 1 DAY`, or a
    /// function of unknown direction (`DATEADD`), does not count: the
    /// comparison may stop inside the partition. Only the [`W024`] walk
    /// judges this; [`E024`] accepts them.
    fn inclusive_end_reads_next(&self, end: &Expr) -> bool {
        self.columns.is_some() && self.judge_inclusive && placeholder_shift(end) == Shift::None
    }

    /// Whether a shift on the placeholder side widens the window past the
    /// partition (#3065): `@start_date` moved earlier, or `@end_date` moved
    /// later. Only the [`W024`] walk judges direction: with [`Self::grain`]
    /// set (but not a `grain_only` walk), or with the cause-finding walk's
    /// `judge_shift`. The plain grain-free walk still passes, so W024 can
    /// name the shift. [`E024`] accepts any shift. A shift of unknown
    /// direction does not widen.
    fn widens(&self, edge: WindowEdge, placeholder: &Expr) -> bool {
        self.columns.is_some()
            && self.judge_shift
            && matches!(
                (edge, placeholder_shift(placeholder)),
                (WindowEdge::Start, Shift::Earlier) | (WindowEdge::End, Shift::Later)
            )
    }

    /// Whether a column term (see [`is_column_term`]) may carry a window
    /// bound under this walk: always for [`E024`], and for [`W024`] only when
    /// one of its columns is in [`Self::columns`] and, with [`Self::grain`]
    /// set, the term keeps the value inside the window.
    fn counts_column(&self, expr: &Expr) -> bool {
        match self.columns {
            None => true,
            Some(columns) => {
                let mut names = Vec::new();
                column_term_names(expr, self.fold, &mut names);
                names.iter().any(|name| columns.contains(name))
                    && self.grain.is_none_or(|grain| keeps_window(expr, grain))
            }
        }
    }
}

/// The window bound of every row the model emits (#2233 follow-up).
///
/// A placeholder bounds the output only when each row source that reaches
/// the final `SELECT` passes it:
///
/// - each `UNION` branch must be bounded; `INTERSECT` needs one side,
///   `EXCEPT` the left side;
/// - a CTE counts only where the output reads it, so a filter in an unused
///   CTE bounds nothing;
/// - a `SELECT` is bounded by its own row filters (`WHERE`, `HAVING`,
///   `QUALIFY`, `PREWHERE`) or by its `FROM` tree;
/// - an inner or semi join is bounded when either side or its `ON` is; an
///   outer or anti join only by the side it keeps every row of;
/// - a scalar subquery in the `SELECT` list is not a row source, so a filter
///   inside it bounds nothing;
/// - a base table, a table function (including a date spine such as
///   `GENERATE_SERIES(@start_date, @end_date)`), `UNNEST` and `VALUES` are
///   unbounded. A spine's end is inclusive in most warehouses, so its rows
///   spill into the next partition; filter it with a `WHERE` instead.
///
/// Anything but a single query statement is unbounded (fail closed).
fn emitted_rows_window_bound(statements: &[Statement], rules: NameRules) -> WindowBound {
    match statements {
        [Statement::Query(query)] => query_window_bound(
            query,
            &mut CteScope {
                ctes: WithNames::new(rules),
                fold: ColumnNames::of(rules),
                columns: None,
                grain: None,
                judge_shift: false,
                judge_inclusive: false,
            },
        ),
        _ => WindowBound::default(),
    }
}

/// Which placeholder-side checks a [`W024`] walk makes beyond the ones a
/// grain implies.
#[derive(Clone, Copy, Default)]
struct Judge {
    shift: bool,
    inclusive: bool,
    /// With a grain, judge only the column-side truncation: the grain does
    /// not imply the shift and inclusive-end checks (W024 cause finding).
    grain_only: bool,
}

/// [`emitted_rows_window_bound`], counting only comparisons on a column in
/// `columns` (lowercased) and, with `grain` set, only through a term that
/// keeps the value inside the window ([`keeps_window`]).
fn emitted_rows_window_bound_on(
    statements: &[Statement],
    columns: &HashSet<String>,
    grain: Option<rocky_ir::TimeGrain>,
    judge: Judge,
    rules: NameRules,
) -> WindowBound {
    match statements {
        [Statement::Query(query)] => query_window_bound(
            query,
            &mut CteScope {
                ctes: WithNames::new(rules),
                fold: ColumnNames::of(rules),
                columns: Some(columns),
                grain,
                judge_shift: judge.shift || (grain.is_some() && !judge.grain_only),
                judge_inclusive: judge.inclusive || (grain.is_some() && !judge.grain_only),
            },
        ),
        _ => WindowBound::default(),
    }
}

fn query_window_bound(query: &ast::Query, scope: &mut CteScope<'_>) -> WindowBound {
    query_window_bound_as(query, &[], scope)
}

/// [`query_window_bound`] for a query whose output columns a column list
/// renames by position (`WITH w(order_date) AS (...)`, `(...) AS
/// w(order_date)`). `list` holds the lowercased names, or is empty.
fn query_window_bound_as(
    query: &ast::Query,
    list: &[String],
    scope: &mut CteScope<'_>,
) -> WindowBound {
    let outer = scope.ctes.len();
    if let Some(with) = &query.with {
        for cte in &with.cte_tables {
            // A CTE sees the CTEs declared before it. A recursive CTE's
            // reference to itself resolves to whatever was in scope before
            // it (usually a base table), so its recursive branch is
            // unbounded unless filtered.
            let list = lowercase_column_list(&cte.alias, scope.fold);
            let bound = query_window_bound_as(&cte.query, &list, scope);
            scope.ctes.insert(&cte.alias.name, bound);
        }
    }
    let bound = set_expr_window_bound(&query.body, list, scope);
    scope.ctes.truncate(outer);
    bound
}

fn set_expr_window_bound(body: &SetExpr, list: &[String], scope: &mut CteScope<'_>) -> WindowBound {
    match body {
        SetExpr::Select(select) => select_window_bound(select, list, scope),
        SetExpr::Query(query) => query_window_bound_as(query, list, scope),
        SetExpr::SetOperation {
            op,
            left,
            right,
            set_quantifier,
        } => {
            // The output of a set operation takes its names from the first
            // branch, by position (#3077). With no column list above, every
            // branch gets those names, so a later branch's moving term is
            // seen as emitting the linked name whatever it is aliased to.
            // `BY NAME` matches by name instead, so it keeps the list.
            let by_name = matches!(
                set_quantifier,
                ast::SetQuantifier::ByName
                    | ast::SetQuantifier::AllByName
                    | ast::SetQuantifier::DistinctByName
            );
            // A column list shorter than the output renames only the
            // first positions. Later positions keep the first branch's
            // names (#3086).
            let first;
            let list = if !by_name {
                let mut names = first_branch_output_names(body, scope.fold);
                if names.len() > list.len() {
                    for (slot, given) in names.iter_mut().zip(list) {
                        slot.clone_from(given);
                    }
                    first = names;
                    &first[..]
                } else {
                    list
                }
            } else {
                list
            };
            // A `BY NAME` right branch is matched by name, so the list does
            // not apply to it by position: each right column takes the list
            // entry at the position of the left column with its name.
            let by_name_list;
            let right_list: &[String] = if by_name && !list.is_empty() {
                by_name_list = by_name_right_list(left, right, list, scope.fold);
                &by_name_list[..]
            } else if by_name {
                &[]
            } else {
                list
            };
            let left = set_expr_window_bound(left, list, scope);
            let right = set_expr_window_bound(right, right_list, scope);
            match op {
                ast::SetOperator::Union => left.and(right),
                ast::SetOperator::Intersect => left.or(right),
                ast::SetOperator::Except | ast::SetOperator::Minus => left,
            }
        }
        // VALUES, TABLE and DML bodies carry no row filter.
        _ => WindowBound::default(),
    }
}

/// The positional list for the right branch of a `BY NAME` set operation
/// whose output a column list `list` renames. A right column with the name
/// of a left column takes the list entry at that left column's position.
/// Any other right column keeps its own name: it has no left match, or its
/// match lies past the list or behind a left wildcard.
fn by_name_right_list(
    left: &SetExpr,
    right: &SetExpr,
    list: &[String],
    fold: ColumnNames,
) -> Vec<String> {
    let left_names = first_branch_output_names(left, fold);
    first_branch_output_names(right, fold)
        .into_iter()
        .map(|name| {
            left_names
                .iter()
                .position(|left_name| !name.is_empty() && *left_name == name)
                .and_then(|index| list.get(index))
                .cloned()
                .unwrap_or(name)
        })
        .collect()
}

/// The lowercased output names of the first (leftmost) SELECT of `body`:
/// the alias, else the last part of a bare column. A term with no name
/// holds an empty string, so positions stay aligned. The list stops at a
/// wildcard, which hides the positions after it.
fn first_branch_output_names(body: &SetExpr, fold: ColumnNames) -> Vec<String> {
    match body {
        SetExpr::Select(select) => {
            let mut names = Vec::new();
            for item in &select.projection {
                match item {
                    SelectItem::ExprWithAlias { alias, .. } => {
                        names.push(fold.key(&alias.value));
                    }
                    SelectItem::UnnamedExpr(Expr::Identifier(ident)) => {
                        names.push(fold.key(&ident.value));
                    }
                    SelectItem::UnnamedExpr(Expr::CompoundIdentifier(parts)) => {
                        names.push(
                            parts
                                .last()
                                .map(|part| fold.key(&part.value))
                                .unwrap_or_default(),
                        );
                    }
                    SelectItem::UnnamedExpr(_) | SelectItem::ExprWithAliases { .. } => {
                        names.push(String::new());
                    }
                    SelectItem::Wildcard(_) | SelectItem::QualifiedWildcard(..) => break,
                }
            }
            names
        }
        SetExpr::Query(query) => first_branch_output_names(&query.body, fold),
        SetExpr::SetOperation { left, .. } => first_branch_output_names(left, fold),
        _ => Vec::new(),
    }
}

fn select_window_bound(
    select: &ast::Select,
    list: &[String],
    scope: &mut CteScope<'_>,
) -> WindowBound {
    // W024 (#2907): a SELECT that emits a linked name through a term that
    // moves the value off the window emits rows its own filters and its
    // `FROM` bounded only before the move. Only a filter above it counts.
    if let (Some(columns), Some(grain)) = (scope.columns, scope.grain)
        && select_moves_window(select, list, columns, grain, scope.fold)
    {
        return WindowBound::default();
    }
    let mut bound = WindowBound::default();
    for filter in [
        &select.selection,
        &select.having,
        &select.qualify,
        &select.prewhere,
    ]
    .into_iter()
    .flatten()
    {
        bound = bound.or(filter_window_bound(filter, scope));
    }
    // Comma-separated `FROM` items are a cross join: one bounded item bounds
    // the product.
    for table in &select.from {
        bound = bound.or(table_with_joins_window_bound(table, scope));
    }
    bound
}

/// The compared names of the column list of a CTE or derived-table alias
/// (`w(order_date)`), empty when there is none.
fn lowercase_column_list(alias: &ast::TableAlias, fold: ColumnNames) -> Vec<String> {
    alias
        .columns
        .iter()
        .map(|column| fold.key(&column.name.value))
        .collect()
}

/// Whether `select` emits a column named in `columns` through a term that
/// does not keep the value inside the window of `grain` ([`keeps_window`],
/// #2907). The emitted name is the column list entry at the item's position
/// (`list`), else the item's alias, else the replaced column of a
/// `* REPLACE (<term> AS <name>)`. A same-name rename counts too:
/// `DATE_TRUNC('month', order_date) AS order_date` emits a moved
/// `order_date`, while the `WHERE` of that SELECT reads the source column.
///
/// Names are not scoped, so a moving term into a linked name that the
/// output does not carry on to `time_column` also counts: [`W024`] can then
/// fire on a correct model. So does a filter in the same SELECT that reads
/// the moved alias (`QUALIFY order_date >= @start_date`).
fn select_moves_window(
    select: &ast::Select,
    list: &[String],
    columns: &HashSet<String>,
    grain: rocky_ir::TimeGrain,
    fold: ColumnNames,
) -> bool {
    let moves = |name: &str, expr: &Expr| columns.contains(name) && !keeps_window(expr, grain);
    // A wildcard hides the positions after it.
    let mut positions_known = true;
    for (index, item) in select.projection.iter().enumerate() {
        let listed = positions_known.then(|| list.get(index)).flatten();
        match item {
            SelectItem::UnnamedExpr(expr) => {
                if let Some(name) = listed
                    && moves(name, expr)
                {
                    return true;
                }
            }
            SelectItem::ExprWithAlias { expr, alias } => {
                let name = match listed {
                    Some(name) => name.clone(),
                    None => fold.key(&alias.value),
                };
                if moves(&name, expr) {
                    return true;
                }
            }
            SelectItem::ExprWithAliases { .. } => {}
            SelectItem::Wildcard(options) | SelectItem::QualifiedWildcard(_, options) => {
                positions_known = false;
                if let Some(replace) = &options.opt_replace
                    && replace
                        .items
                        .iter()
                        .any(|element| moves(&fold.key(&element.column_name.value), &element.expr))
                {
                    return true;
                }
            }
        }
    }
    false
}

fn table_with_joins_window_bound(
    table: &ast::TableWithJoins,
    scope: &mut CteScope<'_>,
) -> WindowBound {
    use ast::JoinOperator as J;
    let mut acc = table_factor_window_bound(&table.relation, scope);
    for join in &table.joins {
        let right = table_factor_window_bound(&join.relation, scope);
        acc = match &join.join_operator {
            // Every output row matches a row on both sides and the `ON`.
            J::Join(c)
            | J::Inner(c)
            | J::StraightJoin(c)
            | J::CrossJoin(c)
            | J::Semi(c)
            | J::LeftSemi(c)
            | J::RightSemi(c) => acc.or(right).or(join_on_window_bound(c, scope)),
            J::CrossApply => acc.or(right),
            // These keep every row of the left side.
            J::Left(_)
            | J::LeftOuter(_)
            | J::Anti(_)
            | J::LeftAnti(_)
            | J::OuterApply
            | J::ArrayJoin
            | J::LeftArrayJoin
            | J::InnerArrayJoin => acc,
            // These keep every row of the right side.
            J::Right(_) | J::RightOuter(_) | J::RightAnti(_) => right,
            // FULL OUTER keeps both sides; any other join must be bounded
            // on both sides (fail closed).
            _ => acc.and(right),
        };
    }
    acc
}

fn join_on_window_bound(constraint: &ast::JoinConstraint, scope: &mut CteScope<'_>) -> WindowBound {
    match constraint {
        ast::JoinConstraint::On(on) => filter_window_bound(on, scope),
        _ => WindowBound::default(),
    }
}

fn table_factor_window_bound(relation: &TableFactor, scope: &mut CteScope<'_>) -> WindowBound {
    match relation {
        // A one-part name may be a CTE in scope; anything else is a base
        // table. `args` marks a table function, which is never a CTE.
        TableFactor::Table {
            name, args: None, ..
        } => match name.0.as_slice() {
            // A name the warehouse may read as a CTE or as a table
            // (`Unsure`) is unbounded: fail closed.
            [ast::ObjectNamePart::Identifier(_)] => match scope.ctes.get(&name.to_string()) {
                WithRead::Cte(bound) => *bound,
                WithRead::NotACte | WithRead::SomeCte | WithRead::Unsure => WindowBound::default(),
            },
            _ => WindowBound::default(),
        },
        TableFactor::Derived {
            subquery, alias, ..
        } => {
            let list = alias
                .as_ref()
                .map(|alias| lowercase_column_list(alias, scope.fold))
                .unwrap_or_default();
            query_window_bound_as(subquery, &list, scope)
        }
        TableFactor::NestedJoin {
            table_with_joins, ..
        } => table_with_joins_window_bound(table_with_joins, scope),
        TableFactor::Pivot { table, .. } | TableFactor::Unpivot { table, .. } => {
            table_factor_window_bound(table, scope)
        }
        // Table functions (date spines included), UNNEST, JSON_TABLE, ...:
        // the window does not filter their rows.
        _ => WindowBound::default(),
    }
}

/// The window placeholders a row filter bounds its rows by (#2233 follow-up).
///
/// A placeholder counts only in a top-level `AND` conjunct of this filter
/// that bounds a column on the right side of the window:
///
/// - `<col> >= @start_date` (or `>`, or `=`), or `@start_date <= <col>`;
/// - `<col> < @end_date` (or `<=`, or `=`), or `@end_date > <col>`;
/// - `<col> BETWEEN @start_date AND @end_date`;
/// - `<col> IN (<subquery>)`, when the subquery's rows are bounded, so a
///   semi-join can read a bounded CTE.
///
/// The column side may wrap the column in a cast or a function
/// (`DATE(ts)`); the placeholder side may cast it or shift it by a constant
/// (`@start_date - INTERVAL 1 DAY`; W024 also judges its direction, #3065). The bare placeholder and the
/// whole-literal quoted form `'@start_date'` count alike, because the runtime
/// substitutes both.
///
/// An `OR` bounds its rows only where every branch does, by this same rule:
/// `(a >= @start_date AND a < @end_date) OR (b >= @start_date AND b < @end_date)`
/// is bounded.
///
/// Anything else bounds nothing, because it can let rows outside the window
/// through: an `OR` with an unbounded branch or a conjunct under `NOT`
/// (`ts >= @start_date OR 1=1`, `@start_date IS NULL OR ...`), a comparison facing the wrong way
/// (`ts <= @start_date`), `NOT IN`, and `EXISTS`. A subquery is never
/// searched for placeholders: its filter bounds its own rows, not this one's.
fn filter_window_bound(filter: &Expr, scope: &mut CteScope<'_>) -> WindowBound {
    let mut conjuncts = Vec::new();
    top_level_conjuncts(filter, &mut conjuncts);
    conjuncts
        .into_iter()
        .fold(WindowBound::default(), |bound, conjunct| {
            bound.or(conjunct_window_bound(conjunct, scope))
        })
}

/// Which WHERE conjuncts count as rejecting NULL for
/// [`where_rejects_null_column`].
#[derive(Clone, Copy, PartialEq, Eq)]
enum NullFilter {
    /// A comparison only (E022).
    Comparison,
    /// A comparison, or `column IS NOT NULL` (W075).
    AlsoIsNotNull,
}

/// Whether the model emits no row whose `column` is NULL, because its WHERE
/// requires a comparison on that column (or, with
/// [`NullFilter::AlsoIsNotNull`], `IS NOT NULL`) to be TRUE.
///
/// Holds only for the narrow shape where that is certain: one SELECT (no set
/// operation), whose projection carries `column` as a bare column reference
/// of the same name, or one renamed only by case (so the WHERE reads the same
/// value the output carries),
/// and whose WHERE has a top-level `AND` conjunct `column <op> <expr>` or
/// `<expr> <op> column` with `<op>` one of `=`, `<>`, `<`, `<=`, `>`, `>=`.
/// Under SQL three-valued logic such a comparison is NULL, never TRUE, when
/// `column` is NULL, so the row is filtered out. Anything else — a parse
/// failure, a set operation, an aliased or computed projection, a comparison
/// under `OR`, a `GROUP BY` with `ROLLUP`, `CUBE` or `GROUPING SETS` (their
/// subtotal rows carry a NULL key) — answers `false`.
fn where_rejects_null_column(
    sql: &str,
    column: &str,
    filter: NullFilter,
    dialect: ParseDialect,
) -> bool {
    let Ok(statements) = dialect.parse(sql) else {
        return false;
    };
    let [Statement::Query(query)] = statements.as_slice() else {
        return false;
    };
    let SetExpr::Select(select) = query.body.as_ref() else {
        return false;
    };
    // ROLLUP, CUBE and GROUPING SETS add subtotal rows whose grouping
    // columns are NULL, after the WHERE has run.
    let adds_subtotal_rows = match &select.group_by {
        ast::GroupByExpr::All(modifiers) => !modifiers.is_empty(),
        ast::GroupByExpr::Expressions(exprs, modifiers) => {
            !modifiers.is_empty()
                || exprs.iter().any(|expr| {
                    matches!(
                        strip_nested(expr),
                        Expr::Rollup(_) | Expr::Cube(_) | Expr::GroupingSets(_)
                    ) || is_grouping_construct_call(strip_nested(expr))
                })
        }
    };
    if adds_subtotal_rows {
        return false;
    }
    // A column reference as its compared name parts. The WHERE side must
    // spell the same reference as the projection, so
    // `SELECT p.d ... WHERE o.d > x` does not count.
    let names = ColumnNames::of(dialect.with_names);
    let column_ref = |expr: &Expr| -> Option<Vec<String>> {
        match expr {
            Expr::Identifier(ident) => Some(vec![names.key(&ident.value)]),
            Expr::CompoundIdentifier(idents) => {
                Some(idents.iter().map(|i| names.key(&i.value)).collect())
            }
            _ => None,
        }
    };
    let mut projected: Vec<Vec<String>> = Vec::new();
    for item in &select.projection {
        match item {
            SelectItem::UnnamedExpr(expr) => projected.extend(
                column_ref(expr)
                    .filter(|parts| parts.last().is_some_and(|last| names.same(last, column))),
            ),
            // `DAY AS day` renames by case only, so `column` holds the value
            // of `DAY`, and a filter on `DAY` counts.
            SelectItem::ExprWithAlias { expr, alias } if names.same(&alias.value, column) => {
                let Some(parts) = column_ref(expr).filter(|parts| {
                    parts
                        .last()
                        .is_some_and(|last| last.eq_ignore_ascii_case(column))
                }) else {
                    continue;
                };
                // A bare `day` in the WHERE counts too: ClickHouse reads it
                // as the alias, also beside a source column `day`
                // (`prefer_column_name_to_alias` is off by default).
                if parts.len() == 1 {
                    projected.push(vec![names.key(column)]);
                }
                projected.push(parts);
            }
            SelectItem::ExprWithAlias { .. }
            | SelectItem::ExprWithAliases { .. }
            | SelectItem::QualifiedWildcard(..)
            | SelectItem::Wildcard(..) => {}
        }
    }
    if projected.is_empty() {
        return false;
    }
    let Some(selection) = &select.selection else {
        return false;
    };
    let is_projected = |expr: &Expr| column_ref(expr).is_some_and(|r| projected.contains(&r));
    let mut conjuncts = Vec::new();
    top_level_conjuncts(selection, &mut conjuncts);
    conjuncts.into_iter().any(|conjunct| match conjunct {
        Expr::BinaryOp { left, op, right } => {
            matches!(
                op,
                ast::BinaryOperator::Eq
                    | ast::BinaryOperator::NotEq
                    | ast::BinaryOperator::Lt
                    | ast::BinaryOperator::LtEq
                    | ast::BinaryOperator::Gt
                    | ast::BinaryOperator::GtEq
            ) && (is_projected(left) || is_projected(right))
        }
        Expr::IsNotNull(inner) => filter == NullFilter::AlsoIsNotNull && is_projected(inner),
        _ => false,
    })
}

/// Split `expr` on top-level `AND`, looking through parentheses.
fn top_level_conjuncts<'a>(expr: &'a Expr, out: &mut Vec<&'a Expr>) {
    match expr {
        Expr::BinaryOp {
            left,
            op: ast::BinaryOperator::And,
            right,
        } => {
            top_level_conjuncts(left, out);
            top_level_conjuncts(right, out);
        }
        Expr::Nested(inner) => top_level_conjuncts(inner, out),
        other => out.push(other),
    }
}

/// One edge of the partition window.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum WindowEdge {
    Start,
    End,
}

fn conjunct_window_bound(conjunct: &Expr, scope: &mut CteScope<'_>) -> WindowBound {
    let mut bound = WindowBound::default();
    match conjunct {
        // Every row satisfies at least one branch, so the branches together
        // bound the rows only where each branch does.
        Expr::BinaryOp {
            left,
            op: ast::BinaryOperator::Or,
            right,
        } => bound = filter_window_bound(left, scope).and(filter_window_bound(right, scope)),
        Expr::BinaryOp { left, op, right } => {
            // Normalise to `<column> <op> <placeholder>`.
            let (op, edge, placeholder) = if is_column_term(left) {
                match placeholder_term(right) {
                    Some(edge) if scope.counts_column(left) => (op.clone(), edge, &**right),
                    _ => return bound,
                }
            } else if is_column_term(right) {
                match (placeholder_term(left), flip_comparison(op)) {
                    (Some(edge), Some(op)) if scope.counts_column(right) => (op, edge, &**left),
                    _ => return bound,
                }
            } else {
                return bound;
            };
            use ast::BinaryOperator as B;
            match (edge, op.clone()) {
                (WindowEdge::Start, B::GtEq | B::Gt | B::Eq) => {
                    bound.start = !scope.widens(edge, placeholder)
                }
                (WindowEdge::End, B::Lt | B::LtEq | B::Eq) => {
                    let inclusive = op == B::LtEq && scope.inclusive_end_reads_next(placeholder);
                    bound.end = !scope.widens(edge, placeholder) && !inclusive
                }
                _ => {}
            }
        }
        Expr::Between {
            expr,
            negated: false,
            low,
            high,
        } if is_column_term(expr) && scope.counts_column(expr) => {
            bound.start = placeholder_term(low) == Some(WindowEdge::Start)
                && !scope.widens(WindowEdge::Start, low);
            bound.end = placeholder_term(high) == Some(WindowEdge::End)
                && !scope.widens(WindowEdge::End, high)
                && !scope.inclusive_end_reads_next(high);
        }
        Expr::In {
            expr,
            target: InTarget::Subquery(subquery),
            negated: false,
            ..
        } if is_column_term(expr) && scope.counts_column(expr) => {
            bound = query_window_bound(subquery, scope)
        }
        _ => {}
    }
    bound
}

/// The comparison with its operands swapped: `a < b` is `b > a`. `None` for
/// an operator that is not an ordering comparison.
fn flip_comparison(op: &ast::BinaryOperator) -> Option<ast::BinaryOperator> {
    use ast::BinaryOperator as B;
    Some(match op {
        B::Lt => B::Gt,
        B::LtEq => B::GtEq,
        B::Gt => B::Lt,
        B::GtEq => B::LtEq,
        B::Eq => B::Eq,
        _ => return None,
    })
}

/// Which window placeholder `expr` is, allowing a cast, a function of it
/// alone (`DATE(@start_date)`, `DATEADD(day, -1, @start_date)`), and a shift
/// by a constant (`@start_date - INTERVAL 1 DAY`).
fn placeholder_term(expr: &Expr) -> Option<WindowEdge> {
    match expr {
        Expr::Value(v) => placeholder_token(&v.value),
        Expr::TypedString(ts) => placeholder_token(&ts.value.value),
        Expr::Nested(inner) | Expr::Cast { expr: inner, .. } => placeholder_term(inner),
        Expr::BinaryOp {
            left,
            op: ast::BinaryOperator::Plus | ast::BinaryOperator::Minus,
            right,
        } if is_constant(right) => placeholder_term(left),
        Expr::BinaryOp {
            left,
            op: ast::BinaryOperator::Plus,
            right,
        } if is_constant(left) => placeholder_term(right),
        Expr::Function(function) => {
            let args = plain_function_args(function)?;
            let mut edge = None;
            for arg in args {
                match placeholder_term(arg) {
                    Some(found) if edge.is_none() => edge = Some(found),
                    Some(_) => return None,
                    None if is_constant(arg) || is_date_part(arg) => {}
                    None => return None,
                }
            }
            edge
        }
        _ => None,
    }
}

/// The direction of a shift on a placeholder term ([`placeholder_shift`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Shift {
    /// Not shifted, or shifted by zero.
    None,
    /// Earlier than the placeholder (`@start_date - INTERVAL 1 DAY`).
    Earlier,
    /// Later than the placeholder (`@end_date + INTERVAL 1 DAY`).
    Later,
    /// Not known: a function of the placeholder (`DATEADD`), or constant
    /// shifts in both directions, whose sizes Rocky does not compare.
    Unknown,
}

impl Shift {
    fn of_sign(sign: i32) -> Self {
        match sign {
            0 => Self::None,
            s if s < 0 => Self::Earlier,
            _ => Self::Later,
        }
    }

    /// Two shifts applied one after the other.
    fn then(self, other: Self) -> Self {
        match (self, other) {
            (Self::None, s) | (s, Self::None) => s,
            (a, b) if a == b => a,
            _ => Self::Unknown,
        }
    }
}

/// The direction of a constant shift on a placeholder term (#3065). A cast
/// or a one-argument function (`DATE(@start_date - INTERVAL 1 DAY)`) keeps
/// the direction of its argument. A function with another argument
/// (`DATEADD(day, -1, @start_date)`) has no known direction, and neither
/// does a mix of shifts in both directions.
fn placeholder_shift(expr: &Expr) -> Shift {
    match expr {
        Expr::Nested(inner) | Expr::Cast { expr: inner, .. } => placeholder_shift(inner),
        Expr::BinaryOp {
            left,
            op: ast::BinaryOperator::Plus,
            right,
        } if is_constant(right) => {
            placeholder_shift(left).then(Shift::of_sign(constant_sign(right)))
        }
        Expr::BinaryOp {
            left,
            op: ast::BinaryOperator::Minus,
            right,
        } if is_constant(right) => {
            placeholder_shift(left).then(Shift::of_sign(-constant_sign(right)))
        }
        Expr::BinaryOp {
            left,
            op: ast::BinaryOperator::Plus,
            right,
        } if is_constant(left) => {
            placeholder_shift(right).then(Shift::of_sign(constant_sign(left)))
        }
        // A function of the placeholder term alone (`DATE(...)`) keeps its
        // direction; one with another argument (`DATEADD(day, -1, ...)`)
        // can move it either way.
        Expr::Function(function) => match plain_function_args(function).as_deref() {
            Some([arg]) => placeholder_shift(arg),
            _ => Shift::Unknown,
        },
        _ => Shift::None,
    }
}

/// The sign of a constant (see [`is_constant`]): `-1` when it is written
/// negative (`-1`, `INTERVAL '-1' DAY`), `0` for a zero literal, else `1`.
fn constant_sign(expr: &Expr) -> i32 {
    match expr {
        Expr::UnaryOp {
            op: ast::UnaryOperator::Minus,
            expr,
        } => -constant_sign(expr),
        Expr::UnaryOp { expr, .. } | Expr::Nested(expr) | Expr::Cast { expr, .. } => {
            constant_sign(expr)
        }
        Expr::Interval(interval) => constant_sign(&interval.value),
        Expr::Value(v) => match &v.value {
            ast::Value::Number(text, _) => number_sign(text),
            ast::Value::SingleQuotedString(text) => {
                number_sign(text.split_whitespace().next().unwrap_or(""))
            }
            _ => 1,
        },
        _ => 1,
    }
}

fn number_sign(text: &str) -> i32 {
    let text = text.trim();
    if let Some(rest) = text.strip_prefix('-') {
        -number_sign(rest)
    } else if text.chars().any(|c| c.is_ascii_digit())
        && text.chars().all(|c| matches!(c, '0' | '.' | ':'))
    {
        0
    } else {
        1
    }
}

fn placeholder_token(value: &ast::Value) -> Option<WindowEdge> {
    let token = match value {
        ast::Value::Placeholder(p) => p.as_str(),
        ast::Value::SingleQuotedString(s) => s.as_str(),
        _ => return None,
    };
    match token {
        "@start_date" => Some(WindowEdge::Start),
        "@end_date" => Some(WindowEdge::End),
        _ => None,
    }
}

/// A column, possibly cast, wrapped in a function of it alone
/// (`DATE_TRUNC('day', ts)`), or shifted by a constant. Never a subquery and
/// never a placeholder.
fn is_column_term(expr: &Expr) -> bool {
    match expr {
        Expr::Identifier(_) | Expr::CompoundIdentifier(_) => true,
        Expr::Nested(inner) | Expr::Cast { expr: inner, .. } => is_column_term(inner),
        Expr::BinaryOp {
            left,
            op: ast::BinaryOperator::Plus | ast::BinaryOperator::Minus,
            right,
        } => {
            (is_column_term(left) && is_constant(right))
                || (is_constant(left) && is_column_term(right))
        }
        Expr::Function(function) => {
            let Some(args) = plain_function_args(function) else {
                return false;
            };
            let mut columns = 0;
            for arg in args {
                if is_column_term(arg) {
                    columns += 1;
                } else if !(is_constant(arg) || is_date_part(arg)) {
                    return false;
                }
            }
            columns > 0
        }
        _ => false,
    }
}

/// The lowercased last name part of each column in a column term (see
/// [`is_column_term`]): `DATE(e.ts)` gives `ts`. A bare date-part keyword
/// as the first of several function arguments (`DATEADD(day, 1, ts)`) parses
/// as a column; it is left out, so a `time_column` named `day` is not matched
/// by it, unless a later argument is a string unit (`TRUNC(day, 'MM')`). A
/// bare column named `day` anywhere else is a column.
fn column_term_names(expr: &Expr, fold: ColumnNames, out: &mut Vec<String>) {
    match expr {
        Expr::Identifier(ident) => out.push(fold.key(&ident.value)),
        Expr::CompoundIdentifier(idents) => {
            if let Some(last) = idents.last() {
                out.push(fold.key(&last.value));
            }
        }
        Expr::Nested(inner) | Expr::Cast { expr: inner, .. } => column_term_names(inner, fold, out),
        Expr::BinaryOp { left, right, .. } => {
            column_term_names(left, fold, out);
            column_term_names(right, fold, out);
        }
        Expr::Function(function) => {
            let args = plain_function_args(function).unwrap_or_default();
            // A string unit after it (`TRUNC(day, 'MM')`) makes the first
            // argument the column.
            let string_unit =
                |arg: &&Expr| matches!(arg, Expr::Value(_)) && trunc_unit(arg).is_some();
            let skip = usize::from(
                args.len() > 1 && is_date_part(args[0]) && !args[1..].iter().any(string_unit),
            );
            for arg in &args[skip..] {
                column_term_names(arg, fold, out);
            }
        }
        _ => {}
    }
}

/// Whether a column term (see [`is_column_term`]) keeps a value inside the
/// partition window of `grain` that holds it (#2907). [`W024`] counts a
/// rename `<term> AS time_column` only then: a filter on the column inside
/// the term bounds the window, and the emitted `time_column` must stay in it.
///
/// Kept: a column, a cast (one to `DATE` truncates to the day), `DATE(x)`,
/// `toDate(x)`, `TIMESTAMP(x)`, `DATETIME(x)` or `toDateTime(x)` with one
/// argument, `TO_DATE(x[, fmt])`, `TRY_TO_DATE(x[, fmt])`,
/// `TO_TIMESTAMP(x[, fmt])` or `TO_TIMESTAMP_NTZ(x[, fmt])`, `MIN(x)` and
/// `MAX(x)`, `LAST_DAY(x)` at a month or year grain, and a truncation
/// (`DATE_TRUNC`, `TIMESTAMP_TRUNC`, `DATETIME_TRUNC`, `DATETRUNC`, `TRUNC`,
/// ClickHouse `toStartOf<Unit>`) to a unit no coarser than the grain. Units
/// nest: hour, day, month, quarter, year. A week does not nest in a month or
/// a year, so a truncation to it is never kept. A string is the unit
/// (`TRUNC(day, 'MM')`); with two bare words (`DATE_TRUNC(day, MONTH)`)
/// either can be the column, so both must fit.
///
/// `MIN` and `MAX` are kept on the filter side too, so `HAVING MAX(x)` in
/// the window bounds `MIN(x) AS time_column`, which can fall before it: a
/// known miss, stated on the docs page.
///
/// Not kept: a shift (`x - INTERVAL 1 DAY`, `DATEADD(...)`), a coarser
/// truncation, and any other function. A value-keeping function missing
/// from this list makes [`W024`] fire on a correct model; it is a warning.
fn keeps_window(expr: &Expr, grain: rocky_ir::TimeGrain) -> bool {
    let day_fits = grain != rocky_ir::TimeGrain::Hour;
    match expr {
        Expr::Identifier(_) | Expr::CompoundIdentifier(_) => true,
        Expr::Nested(inner) => keeps_window(inner, grain),
        Expr::Cast {
            expr: inner,
            data_type,
            ..
        } => {
            let to_date = matches!(data_type, ast::DataType::Date | ast::DataType::Date32);
            (day_fits || !to_date) && keeps_window(inner, grain)
        }
        Expr::Function(function) => {
            let Some(args) = plain_function_args(function) else {
                return false;
            };
            let name = function
                .name
                .0
                .last()
                .and_then(|part| part.as_ident())
                .map(|ident| ident.value.to_lowercase())
                .unwrap_or_default();
            match (name.as_str(), args.as_slice()) {
                ("date" | "todate", [value]) => day_fits && keeps_window(value, grain),
                ("timestamp" | "datetime" | "todatetime", [value]) => keeps_window(value, grain),
                // The aggregate of values in one window is in that window.
                ("min" | "max", [value]) => keeps_window(value, grain),
                ("to_date" | "try_to_date", [value, rest @ ..]) if rest.len() <= 1 => {
                    day_fits && rest.iter().all(|a| is_constant(a)) && keeps_window(value, grain)
                }
                ("to_timestamp" | "to_timestamp_ntz", [value, rest @ ..]) if rest.len() <= 1 => {
                    rest.iter().all(|a| is_constant(a)) && keeps_window(value, grain)
                }
                // The last day of the month stays in the month.
                ("last_day", [value]) => {
                    matches!(
                        grain,
                        rocky_ir::TimeGrain::Month | rocky_ir::TimeGrain::Year
                    ) && keeps_window(value, grain)
                }
                // ClickHouse truncations.
                (
                    "tostartofmicrosecond"
                    | "tostartofmillisecond"
                    | "tostartofsecond"
                    | "tostartofminute"
                    | "tostartoffiveminute"
                    | "tostartoffiveminutes"
                    | "tostartoftenminutes"
                    | "tostartoffifteenminutes"
                    | "tostartofhour"
                    | "tostartofday"
                    | "tostartofweek"
                    | "tostartofmonth"
                    | "tostartofquarter"
                    | "tostartofyear",
                    [value],
                ) => {
                    let unit = match name.as_str() {
                        "tostartofhour" => TruncUnit::Hour,
                        "tostartofday" => TruncUnit::Day,
                        "tostartofweek" => TruncUnit::Week,
                        "tostartofmonth" => TruncUnit::Month,
                        "tostartofquarter" => TruncUnit::Quarter,
                        "tostartofyear" => TruncUnit::Year,
                        _ => TruncUnit::SubHour,
                    };
                    unit.fits(grain) && keeps_window(value, grain)
                }
                (
                    "date_trunc" | "timestamp_trunc" | "datetime_trunc" | "datetrunc" | "trunc",
                    [first, second],
                ) => {
                    // `DATE_TRUNC('month', x)` and `DATE_TRUNC(month, x)` put
                    // the unit first; `DATE_TRUNC(x, MONTH)` and
                    // `TRUNC(x, 'MM')` put it second.
                    let is_string = |e: &Expr| matches!(e, Expr::Value(_));
                    let (unit, value) = match (trunc_unit(first), trunc_unit(second)) {
                        // Both read as a unit: one is a column named like a
                        // unit. A string is the unit (`TRUNC(day, 'MM')`).
                        (Some(unit), Some(_)) if is_string(first) && !is_string(second) => {
                            (unit, second)
                        }
                        (Some(_), Some(unit)) if is_string(second) && !is_string(first) => {
                            (unit, first)
                        }
                        // Two bare words (`DATE_TRUNC(day, MONTH)`): either
                        // can be the unit, so both must fit.
                        (Some(a), Some(b)) => {
                            return a.fits(grain)
                                && b.fits(grain)
                                && keeps_window(first, grain)
                                && keeps_window(second, grain);
                        }
                        (Some(unit), None) => (unit, second),
                        (None, Some(unit)) => (unit, first),
                        (None, None) => return false,
                    };
                    unit.fits(grain) && keeps_window(value, grain)
                }
                _ => false,
            }
        }
        _ => false,
    }
}

/// The unit of a truncation, finest first. `Week` does not nest in a month
/// or a year.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum TruncUnit {
    SubHour,
    Hour,
    Day,
    Week,
    Month,
    Quarter,
    Year,
}

impl TruncUnit {
    /// Whether every value truncated to this unit stays in the window of
    /// `grain` that held it.
    fn fits(self, grain: rocky_ir::TimeGrain) -> bool {
        use rocky_ir::TimeGrain;
        let coarsest = match grain {
            TimeGrain::Hour => Self::Hour,
            TimeGrain::Day => Self::Day,
            TimeGrain::Month => Self::Month,
            TimeGrain::Year => Self::Year,
        };
        self != Self::Week && self <= coarsest
    }
}

/// The unit a truncation argument names: a string literal (`'month'`,
/// `'MM'`) or a bare date-part keyword (`MONTH`). `None` for anything else,
/// a column included.
fn trunc_unit(expr: &Expr) -> Option<TruncUnit> {
    // A bare word counts only in its long form, so a column named `mm` or
    // `d` is not read as a unit.
    const BARE: &[&str] = &[
        "microsecond",
        "millisecond",
        "second",
        "minute",
        "hour",
        "day",
        "week",
        "isoweek",
        "month",
        "quarter",
        "year",
    ];
    let word = match expr {
        Expr::Identifier(ident)
            if BARE
                .iter()
                .any(|unit| ident.value.to_lowercase().trim_end_matches('s') == *unit) =>
        {
            ident.value.to_lowercase()
        }
        Expr::Value(v) => match &v.value {
            ast::Value::SingleQuotedString(s) => s.to_lowercase(),
            _ => return None,
        },
        _ => return None,
    };
    Some(match word.as_str() {
        "microsecond" | "microseconds" | "millisecond" | "milliseconds" | "second" | "seconds"
        | "minute" | "minutes" | "min" | "mins" | "mi" | "ms" | "us" | "sec" | "secs" | "s"
        | "msec" | "usec" => TruncUnit::SubHour,
        "hour" | "hours" | "hh" | "h" | "hr" | "hrs" => TruncUnit::Hour,
        "day" | "days" | "dd" | "d" => TruncUnit::Day,
        "week" | "weeks" | "isoweek" | "w" | "wk" => TruncUnit::Week,
        "month" | "months" | "mon" | "mons" | "mm" => TruncUnit::Month,
        "quarter" | "quarters" | "q" | "qtr" | "qtrs" => TruncUnit::Quarter,
        "year" | "years" | "yyyy" | "yy" | "y" | "yr" | "yrs" => TruncUnit::Year,
        _ => return None,
    })
}

/// The lowercase name of a grain, as written in `granularity`.
fn grain_name(grain: rocky_ir::TimeGrain) -> &'static str {
    use rocky_ir::TimeGrain;
    match grain {
        TimeGrain::Hour => "hour",
        TimeGrain::Day => "day",
        TimeGrain::Month => "month",
        TimeGrain::Year => "year",
    }
}

/// A literal that is not a window placeholder, possibly cast, negated or
/// written as an interval.
fn is_constant(expr: &Expr) -> bool {
    match expr {
        Expr::Value(v) => {
            placeholder_token(&v.value).is_none()
                && match &v.value {
                    ast::Value::Placeholder(p) => is_as_written_literal(p),
                    _ => true,
                }
        }
        Expr::TypedString(ts) => placeholder_token(&ts.value.value).is_none(),
        Expr::Interval(interval) => is_constant(&interval.value),
        Expr::Nested(inner) | Expr::Cast { expr: inner, .. } => is_constant(inner),
        Expr::UnaryOp {
            op: ast::UnaryOperator::Minus | ast::UnaryOperator::Plus,
            expr,
        } => is_constant(expr),
        _ => false,
    }
}

/// A bare date-part keyword in a function argument (`DATEADD(day, ...)`),
/// which parses as an identifier.
fn is_date_part(expr: &Expr) -> bool {
    const PARTS: &[&str] = &[
        "year", "quarter", "month", "week", "day", "hour", "minute", "second",
    ];
    matches!(expr, Expr::Identifier(ident)
        if PARTS.iter().any(|p| ident.value.eq_ignore_ascii_case(p)))
}

/// The positional argument expressions of a plain scalar call, or `None` for
/// a call this check does not look through: a window, `FILTER`, `WITHIN
/// GROUP`, a subquery argument, or a wildcard or named argument.
fn plain_function_args(function: &ast::Function) -> Option<Vec<&Expr>> {
    if function.over.is_some() || function.filter.is_some() || !function.within_group.is_empty() {
        return None;
    }
    if !matches!(function.parameters, ast::FunctionArguments::None) {
        return None;
    }
    let ast::FunctionArguments::List(list) = &function.args else {
        return None;
    };
    if !list.clauses.is_empty() {
        return None;
    }
    list.args
        .iter()
        .map(|arg| match arg {
            ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(e)) => Some(e),
            _ => None,
        })
        .collect()
}

/// E026 — `first_partition`, if present, must parse to a canonical key for
/// the model's granularity (e.g. `"2024-01-01"` for `Day`, `"2024"` for `Year`).
fn check_first_partition(
    model_name: &str,
    grain: rocky_ir::TimeGrain,
    first_partition: &str,
) -> Vec<Diagnostic> {
    match rocky_core::incremental::validate_partition_key(grain, first_partition) {
        Ok(()) => Vec::new(),
        Err(e) => vec![
            Diagnostic::error(
                E026,
                model_name,
                format!("first_partition '{first_partition}' is not a valid {grain:?} key: {e}"),
            )
            .with_suggestion(format!(
                "Use the canonical format `{}` for granularity {grain:?}",
                grain.format_str()
            )),
        ],
    }
}

/// W004 — emit one warning per `(model, column, tag)` triple where the
/// classification tag has no matching `[mask]` / `[mask.<env>]` strategy
/// and isn't listed in `[classifications.allow_unmasked]`.
///
/// A tag `T` is considered resolved if it appears either as a top-level
/// `[mask]` default ([`rocky_core::config::MaskEntry::Strategy`]) OR as a
/// key inside any `[mask.<env>]` override table
/// ([`rocky_core::config::MaskEntry::EnvOverride`]). This is a compile-time
/// completeness check — it doesn't gate on `--env`, so a tag defined only
/// under `[mask.prod]` is still considered resolved in dev.
///
/// Iterates models in the project order the caller passed in, then each
/// model's `classification` map in `BTreeMap` order; the resulting
/// diagnostic sequence is therefore deterministic.
pub fn check_classification_tags(
    models: &[rocky_core::models::Model],
    mask: &std::collections::BTreeMap<String, rocky_core::config::MaskEntry>,
    allow_unmasked: &[String],
) -> Vec<Diagnostic> {
    use rocky_core::config::MaskEntry;

    // Pre-compute the set of resolved tags once: any top-level Strategy key
    // plus every key present in any EnvOverride map. Per-call cost is tiny
    // (configs typically carry single-digit tags) but this keeps the inner
    // loop a pure hash lookup.
    let mut resolved: HashSet<&str> = HashSet::new();
    for (name, entry) in mask {
        match entry {
            MaskEntry::Strategy(_) => {
                resolved.insert(name.as_str());
            }
            MaskEntry::EnvOverride(inner) => {
                for k in inner.keys() {
                    resolved.insert(k.as_str());
                }
            }
        }
    }

    let allow: HashSet<&str> = allow_unmasked.iter().map(String::as_str).collect();

    let mut diagnostics = Vec::new();
    for model in models {
        for (column, tag) in &model.config.classification {
            if resolved.contains(tag.as_str()) || allow.contains(tag.as_str()) {
                continue;
            }
            let message = format!(
                "classification tag '{tag}' on column '{column}' has no matching `[mask]` strategy"
            );
            let suggestion = format!(
                "add `[mask.{tag}]` to rocky.toml or list `{tag}` in `[classifications.allow_unmasked]`"
            );
            diagnostics.push(
                Diagnostic::warning(W004, &model.config.name, message).with_suggestion(suggestion),
            );
        }
    }
    diagnostics
}

/// W005 — emit one warning per model that has at least one temporal
/// output column (DATE / TIMESTAMP / TIMESTAMP_NTZ) but no `freshness`
/// declaration in scope.
///
/// "In scope" means either:
/// - the model's sidecar `[freshness]` is set, or
/// - the project-level `[freshness]` carries an `expected_lag_seconds`.
///
/// The latter is supplied via `project_freshness_default` — a `true`
/// value suppresses W005 globally because every model inherits the
/// project-level TTL.
///
/// This is a soft hint, not a structural error. Pure-metadata checks
/// like "model has a date column you might want to assert freshness on"
/// belong in the warning channel.
///
/// The diagnostic's first suggested column (used by the LSP arm to
/// pre-fill an AI prompt) is the first temporal column in `typed`'s
/// natural order. The compiler does not need to pick the "best" one —
/// the AI arm asks the LLM to choose against the full model context.
pub fn check_freshness_coverage(
    models: &[rocky_core::models::Model],
    typed_models: &IndexMap<String, Vec<TypedColumn>>,
    project_freshness_default: bool,
) -> Vec<Diagnostic> {
    if project_freshness_default {
        // Project-level default covers every model — no W005s.
        return Vec::new();
    }

    let mut diagnostics = Vec::new();
    for model in models {
        if model.config.freshness.is_some() {
            continue;
        }
        let Some(cols) = typed_models.get(&model.config.name) else {
            continue;
        };
        let temporal_columns: Vec<&str> = cols
            .iter()
            .filter(|c| c.data_type.is_temporal())
            .map(|c| c.name.as_str())
            .collect();
        if temporal_columns.is_empty() {
            continue;
        }

        // Stable, single message — the LSP AI arm parses out the column
        // list from the message text, so keep the shape pinned.
        let columns_joined = temporal_columns.join(", ");
        let message = format!(
            "model '{}' has temporal column(s) ({}) but no `freshness` block declared",
            model.config.name, columns_joined,
        );
        let suggestion = format!(
            "add a `[freshness]` block to the model sidecar, e.g. \
             `[freshness] warn_after = \"1h\", time_column = \"{}\"`",
            temporal_columns[0],
        );
        diagnostics.push(
            Diagnostic::warning(W005, &model.config.name, message).with_suggestion(suggestion),
        );
    }
    diagnostics
}

/// E035 — reject managed-Iceberg `format_options` that the Databricks
/// warehouse rejects at execution, so `rocky compile` surfaces a clear
/// diagnostic before any warehouse call.
///
/// Delegates the constraint logic to
/// [`rocky_ir::lakehouse::validate_managed_iceberg_options`] — the same
/// function the DDL generator guards with — so the compile-time and run-time
/// checks can never drift. Emits one error diagnostic per violation; each
/// message names the offending option(s). Models without a lakehouse `format`
/// (or without `format_options`) are skipped.
pub fn check_lakehouse_format_options(models: &[rocky_core::models::Model]) -> Vec<Diagnostic> {
    let mut diagnostics = Vec::new();
    for model in models {
        let Some(format) = &model.config.format else {
            continue;
        };
        let Some(options) = &model.config.format_options else {
            continue;
        };
        for violation in rocky_ir::lakehouse::validate_managed_iceberg_options(format, options) {
            diagnostics.push(
                Diagnostic::error(E035, &model.config.name, violation.message)
                    .with_suggestion(violation.suggestion),
            );
        }
    }
    diagnostics
}

/// Derive parallel execution layers from the semantic graph.
///
/// Falls back to a single layer containing every model in topological order
/// if dependency resolution fails (e.g., upstream references to external
/// sources that aren't models in the graph). The fallback yields the same
/// behavior as the prior serial loop — correct, just not parallelized.
fn derive_execution_layers(graph: &SemanticGraph) -> Vec<Vec<String>> {
    let model_set: HashSet<&str> = graph
        .models
        .keys()
        .map(std::string::String::as_str)
        .collect();
    let nodes: Vec<DagNode> = graph
        .models
        .iter()
        .map(|(name, schema)| DagNode {
            name: name.clone(),
            depends_on: schema
                .upstream
                .iter()
                .filter(|u| model_set.contains(u.as_str()))
                .cloned()
                .collect(),
        })
        .collect();

    dag::execution_layers(&nodes).unwrap_or_else(|_| vec![graph.models.keys().cloned().collect()])
}

/// Merge a per-model `ReferenceMap` into the project-wide one.
fn merge_reference_map(into: &mut ReferenceMap, other: ReferenceMap) {
    for (k, v) in other.model_refs {
        into.model_refs.entry(k).or_default().extend(v);
    }
    for (k, v) in other.column_refs {
        into.column_refs.entry(k).or_default().extend(v);
    }
    for (k, v) in other.model_defs {
        into.model_defs.insert(k, v);
    }
}

/// Scan a model's SQL and record model/column reference locations.
///
/// Returns a per-model `ReferenceMap` so callers can merge multiple in
/// parallel without contention. Empty if SQL parsing fails.
fn collect_references(
    sql: &str,
    file_path: &str,
    model_names: &HashSet<String>,
    dialect: ParseDialect,
) -> ReferenceMap {
    let mut ref_map = ReferenceMap::default();
    let stmts = match dialect.parse(sql) {
        Ok(s) => s,
        Err(_) => return ref_map,
    };

    for stmt in &stmts {
        if let Statement::Query(query) = stmt {
            collect_refs_from_query(query, file_path, model_names, &mut ref_map);
        }
    }
    ref_map
}

fn collect_refs_from_query(
    query: &ast::Query,
    file_path: &str,
    model_names: &HashSet<String>,
    ref_map: &mut ReferenceMap,
) {
    // Handle CTEs
    if let Some(with) = &query.with {
        for cte in &with.cte_tables {
            collect_refs_from_query(&cte.query, file_path, model_names, ref_map);
        }
    }

    if let SetExpr::Select(select) = query.body.as_ref() {
        // Collect table references from FROM/JOIN
        for table in &select.from {
            collect_refs_from_table_factor(&table.relation, file_path, model_names, ref_map);
            for join in &table.joins {
                collect_refs_from_table_factor(&join.relation, file_path, model_names, ref_map);
            }
        }

        // Collect column references from SELECT items
        for item in &select.projection {
            match item {
                SelectItem::UnnamedExpr(expr) | SelectItem::ExprWithAlias { expr, .. } => {
                    collect_refs_from_expr(expr, file_path, ref_map);
                }
                _ => {}
            }
        }

        // Collect from WHERE
        if let Some(ref selection) = select.selection {
            collect_refs_from_expr(selection, file_path, ref_map);
        }

        // Collect from GROUP BY
        if let ast::GroupByExpr::Expressions(exprs, _) = &select.group_by {
            for expr in exprs {
                collect_refs_from_expr(expr, file_path, ref_map);
            }
        }

        // Collect from HAVING
        if let Some(ref having) = select.having {
            collect_refs_from_expr(having, file_path, ref_map);
        }

        // Collect from ORDER BY
        if let Some(ref order_by) = query.order_by
            && let ast::OrderByKind::Expressions(ref exprs) = order_by.kind
        {
            for order in exprs {
                collect_refs_from_expr(&order.expr, file_path, ref_map);
            }
        }
    }
}

fn collect_refs_from_table_factor(
    factor: &TableFactor,
    file_path: &str,
    model_names: &HashSet<String>,
    ref_map: &mut ReferenceMap,
) {
    if let TableFactor::Table { name, .. } = factor {
        let table_name = name.to_string();
        // Only track model refs (bare names matching known models)
        if model_names.contains(&table_name) {
            // Use the span from sqlparser if available, otherwise approximate
            let (line, col) = if let Some(first_part) = name.0.first() {
                if let Some(ident) = first_part.as_ident() {
                    (
                        ident.span.start.line as usize,
                        ident.span.start.column as usize,
                    )
                } else {
                    (1, 0)
                }
            } else {
                (1, 0)
            };

            ref_map
                .model_refs
                .entry(table_name.clone())
                .or_default()
                .push(RefLocation {
                    file: PathBuf::from(file_path),
                    line,
                    col,
                    end_col: col + table_name.len(),
                });
        }
    }
}

fn collect_refs_from_expr(expr: &Expr, file_path: &str, ref_map: &mut ReferenceMap) {
    match expr {
        Expr::Identifier(ident) => {
            let loc = RefLocation {
                file: PathBuf::from(file_path),
                line: ident.span.start.line as usize,
                col: ident.span.start.column as usize,
                end_col: ident.span.start.column as usize + ident.value.len(),
            };
            // Store as unqualified column reference (model="", column=name)
            ref_map
                .column_refs
                .entry((String::new(), ident.value.clone()))
                .or_default()
                .push(loc);
        }
        Expr::CompoundIdentifier(parts) if parts.len() >= 2 => {
            let table = &parts[parts.len() - 2].value;
            let col_ident = &parts[parts.len() - 1];
            let loc = RefLocation {
                file: PathBuf::from(file_path),
                line: col_ident.span.start.line as usize,
                col: col_ident.span.start.column as usize,
                end_col: col_ident.span.start.column as usize + col_ident.value.len(),
            };
            ref_map
                .column_refs
                .entry((table.clone(), col_ident.value.clone()))
                .or_default()
                .push(loc);
        }
        Expr::BinaryOp { left, right, .. } => {
            collect_refs_from_expr(left, file_path, ref_map);
            collect_refs_from_expr(right, file_path, ref_map);
        }
        Expr::UnaryOp { expr: inner, .. } => {
            collect_refs_from_expr(inner, file_path, ref_map);
        }
        Expr::IsNull(inner)
        | Expr::IsNotNull(inner)
        | Expr::IsTrue(inner)
        | Expr::IsFalse(inner) => {
            collect_refs_from_expr(inner, file_path, ref_map);
        }
        Expr::Between {
            expr: inner,
            low,
            high,
            ..
        } => {
            collect_refs_from_expr(inner, file_path, ref_map);
            collect_refs_from_expr(low, file_path, ref_map);
            collect_refs_from_expr(high, file_path, ref_map);
        }
        Expr::Case {
            operand,
            conditions,
            else_result,
            ..
        } => {
            if let Some(op) = operand {
                collect_refs_from_expr(op, file_path, ref_map);
            }
            for case_when in conditions {
                collect_refs_from_expr(&case_when.condition, file_path, ref_map);
                collect_refs_from_expr(&case_when.result, file_path, ref_map);
            }
            if let Some(el) = else_result {
                collect_refs_from_expr(el, file_path, ref_map);
            }
        }
        Expr::Function(f) => {
            if let ast::FunctionArguments::List(arg_list) = &f.args {
                for arg in &arg_list.args {
                    if let ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(e)) = arg {
                        collect_refs_from_expr(e, file_path, ref_map);
                    }
                }
            }
        }
        Expr::Nested(inner) => {
            collect_refs_from_expr(inner, file_path, ref_map);
        }
        Expr::Cast { expr: inner, .. } => {
            collect_refs_from_expr(inner, file_path, ref_map);
        }
        Expr::In {
            expr: inner,
            target: InTarget::List(list),
            ..
        } => {
            collect_refs_from_expr(inner, file_path, ref_map);
            for e in list {
                collect_refs_from_expr(e, file_path, ref_map);
            }
        }
        _ => {}
    }
}

/// Whether `SUM` over `DECIMAL(p,s)` is a decimal of scale `s` on every
/// warehouse the model runs on (#2398).
///
/// DuckDB, Snowflake, Databricks, Trino, SQL Server and Redshift return
/// `DECIMAL(_, s)`. BigQuery does not: it drops the digits of a parameterized
/// `NUMERIC(p,s)` column in an expression, so the sum is a plain `NUMERIC`
/// (scale 9). PostgreSQL returns an unconstrained `numeric`, which states no
/// scale; it counts as not keeping one until a live run settles it. With no
/// known warehouse the model may run on either, so the scale is not claimed:
/// a claimed scale turns a contract mismatch into `E011`, and a false `E011`
/// on a correct contract is worse than `I003`.
fn sum_keeps_decimal_scale(target: &OperandTarget) -> bool {
    let dialects = target.known_dialects();
    !dialects.is_empty()
        && dialects.iter().all(|dialect| match dialect {
            OperandDialect::BigQuery | OperandDialect::Postgres => false,
            OperandDialect::DuckDb
            | OperandDialect::Snowflake
            | OperandDialect::Databricks
            | OperandDialect::Trino
            | OperandDialect::SqlServer
            | OperandDialect::Redshift => true,
        })
}

/// The type of `SUM` over a `FLOAT` column on the warehouses of `target`:
/// the one type they all give, else `Unknown`.
///
/// DuckDB (probed with `typeof` on the bundled DuckDB) and Databricks/Spark
/// sum a `FLOAT` into a `DOUBLE`; PostgreSQL and Trino keep `REAL`. The other
/// warehouses are not ruled, so they give `Unknown`. Keeping the input's
/// `Float32` everywhere failed a correct `Float64` contract on DuckDB with
/// `E011`.
fn sum_of_float_type(target: &OperandTarget) -> RockyType {
    let per_dialect = |dialect: &OperandDialect| match dialect {
        OperandDialect::DuckDb | OperandDialect::Databricks => Some(RockyType::Float64),
        OperandDialect::Postgres | OperandDialect::Trino => Some(RockyType::Float32),
        OperandDialect::Snowflake
        | OperandDialect::BigQuery
        | OperandDialect::SqlServer
        | OperandDialect::Redshift => None,
    };
    let dialects = target.known_dialects();
    let mut types = dialects.iter().map(per_dialect);
    match types.next() {
        Some(Some(first)) if types.all(|t| t.as_ref() == Some(&first)) => first,
        _ => RockyType::Unknown,
    }
}

/// Whether an aggregate's argument resolved to something, which `AVG` needs
/// when its type is `Unknown` (#2588).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ArgResolution {
    /// A column reference (or a lineage edge) that names no known column:
    /// its source schema is missing, as with a cold cache or a fresh clone.
    Unresolved,
    /// Anything else: a column found with its type, including a type Rocky
    /// does not model, or any expression.
    Resolved,
}

/// Infer the result type of an aggregate function on the warehouses of
/// `target`. `resolution` says whether the argument resolved; only `AVG`
/// over an `Unknown` argument reads it.
fn infer_aggregation_type(
    func: &str,
    input_type: &RockyType,
    resolution: ArgResolution,
    target: &OperandTarget,
) -> (RockyType, bool) {
    match func {
        "COUNT" => (RockyType::Int64, false), // COUNT is never null
        "SUM" => {
            // Nullable: an empty group sums to NULL. A DECIMAL sum is wider
            // than its input by a warehouse-dependent amount (DuckDB
            // `DECIMAL(38, s)`, Databricks `DECIMAL(p + 10, s)`), so it is a
            // decimal whose precision Rocky does not claim (#2356). The scale
            // `s` is kept only where every target warehouse keeps it (#2398).
            //
            // Only a numeric input is typed. `SUM` over a `BOOLEAN` is
            // `HUGEINT` on DuckDB and an error elsewhere, so a non-numeric
            // input is `Unknown`, never its own type (#2578). The match is
            // exhaustive so a new `RockyType` variant must be ruled here.
            let ty = match input_type {
                RockyType::Int32 | RockyType::Int64 => RockyType::Int64,
                RockyType::Float32 => sum_of_float_type(target),
                RockyType::Float64 => RockyType::Float64,
                RockyType::Decimal { .. } | RockyType::DecimalUnsized { .. } => {
                    RockyType::DecimalUnsized {
                        scale: input_type
                            .decimal_scale()
                            .filter(|_| sum_keeps_decimal_scale(target)),
                    }
                }
                RockyType::Boolean
                | RockyType::String
                | RockyType::Date
                | RockyType::Timestamp
                | RockyType::TimestampNtz
                | RockyType::Binary
                | RockyType::Array(_)
                | RockyType::Map(_, _)
                | RockyType::Struct(_)
                | RockyType::Variant
                | RockyType::Unknown => RockyType::Unknown,
            };
            (ty, true)
        }
        "AVG" => {
            // `AVG` of an exact-numeric input is dialect-dependent and this layer
            // has no adapter context: DuckDB returns DOUBLE, Databricks returns
            // DECIMAL(p + 4, s + 4), BigQuery preserves NUMERIC/BIGNUMERIC, so
            // `Decimal` degrades to `Unknown` (#1238). An integer or float
            // input keeps `Float64`. So does a column Rocky failed to resolve
            // at all (its source schema is missing), so it does not silently
            // drop out of contract validation. A known non-numeric input is
            // `Unknown`: DuckDB averages a `DATE` or `TIMESTAMP` to a
            // `TIMESTAMP`, not a `DOUBLE` (#2578). So is a resolved argument
            // of a type Rocky does not model: DuckDB averages an `INTERVAL`
            // to an `INTERVAL` (#2588). `AVG` over an unresolved argument is
            // never exact ([`has_exact_type`]), so the `Float64` guess does
            // not override a type read from the SQL.
            //
            // Lineage traces a column through the model's own CTEs to its
            // source, so a CTE column from a missing schema keeps the guess.
            // Known gap (#2588): a column another *model* passes through from
            // a missing schema (`a = SELECT amount FROM src`, no schema for
            // `src`) is resolved in `a` with type `Unknown`, so `AVG` over it
            // in a downstream model is `Unknown` and its contract is reported
            // not checked rather than checked against the guess. It never
            // passes wrongly.
            let ty = match input_type {
                RockyType::Int32 | RockyType::Int64 | RockyType::Float32 | RockyType::Float64 => {
                    RockyType::Float64
                }
                RockyType::Unknown => match resolution {
                    ArgResolution::Unresolved => RockyType::Float64,
                    ArgResolution::Resolved => RockyType::Unknown,
                },
                RockyType::Decimal { .. }
                | RockyType::DecimalUnsized { .. }
                | RockyType::Boolean
                | RockyType::String
                | RockyType::Date
                | RockyType::Timestamp
                | RockyType::TimestampNtz
                | RockyType::Binary
                | RockyType::Array(_)
                | RockyType::Map(_, _)
                | RockyType::Struct(_)
                | RockyType::Variant => RockyType::Unknown,
            };
            (ty, true)
        }
        "MIN" | "MAX" => (input_type.clone(), true),
        // `COUNT(DISTINCT x)` reaches here as "COUNT": lineage keys on the
        // function name, never on its DISTINCT modifier.
        _ => (RockyType::Unknown, true),
    }
}

/// The type of a column lineage typed from its source column, checked
/// against inference. Lineage does not apply a column-list alias
/// (`FROM u AS q(a, b)`, `WITH c(a, b) AS ...`): it types the renamed column
/// from the source column that has the new name (#2572). Inference applies
/// the rename. When inference knows a different type, it wins if it reads
/// it straight from the SQL, else neither is claimed.
///
/// In a model that renames columns, or where DuckDB may rename a repeated one
/// (#3247), `lineage_is_unsure`: lineage's type is kept only when inference
/// agrees, and an `Unknown` there does not confirm it.
fn reconcile_lineage_type(
    lineage: &RockyType,
    inferred: &TypedColumn,
    inferred_exact: bool,
    lineage_is_unsure: bool,
) -> RockyType {
    if inferred.data_type == *lineage
        || (inferred.data_type == RockyType::Unknown && !lineage_is_unsure)
    {
        lineage.clone()
    } else if inferred_exact {
        inferred.data_type.clone()
    } else {
        RockyType::Unknown
    }
}

/// Whether the source column a lineage edge reads has a known type. The read
/// is resolved with the bindings of the model whose SQL holds it.
fn edge_input_is_known(edge: &crate::semantic::LineageEdge, relations: Relations<'_>) -> bool {
    relations
        .column(&edge.target.model, &edge.source.model, &edge.source.column)
        .is_some_and(|input| input.data_type != RockyType::Unknown)
}

/// Whether the nullable bit of `(model, column)` rests on known types: every
/// lineage edge on the way back to its sources reads a column whose type is
/// known. A column with no edges (a literal, a cast of a literal) has nothing
/// to prove its nullable bit, so it is not proven. That holds for a column of
/// an upstream model the trace reaches, not only the model's own column.
///
/// A column typed by a cast over an unknown input has a type but only a
/// guessed nullable bit (nullable, the safe answer for a contract or a
/// `NOT NULL` check, but not evidence). A check that would refuse a model
/// because the column "is nullable" must ask this first.
fn nullability_is_proven(
    graph: &SemanticGraph,
    relations: Relations<'_>,
    model: &str,
    column: &str,
    names: ColumnNames,
) -> bool {
    let edges = graph.trace_column(model, column);
    if edges.is_empty() {
        return false;
    }
    // A column of any project model that the trace reaches but that has no
    // edge of its own (`SELECT CAST('2024-01-01' AS DATE) AS d`) has typed
    // output and a guessed nullable bit, in an upstream model just as in this
    // one. An external source column has no model in the graph; its type is
    // checked by `edge_input_is_known`. Whether an edge reaches a model is
    // the read's binding, not its name (#2674): a read of model `orders`'s
    // name that reaches the source table `orders` reaches a source column.
    let reaches_edgeless_column = edges.iter().any(|edge| {
        relations.reaches_model(&edge.target.model, &edge.source.model)
            && graph
                .producing_edge(&edge.source.model, &edge.source.column)
                .is_none()
    });
    !reaches_edgeless_column
        && edges.into_iter().all(|edge| {
            // Case twins that disagree prove nothing about either (#3278).
            relations
                .case_twins(
                    &edge.target.model,
                    &edge.source.model,
                    &edge.source.column,
                    names,
                )
                .is_none()
                && edge_input_is_known(edge, relations)
        })
}

/// Refine explicit casts by parsing their target types from the model SQL.
///
/// A projection that is itself a cast takes its target type in the inference
/// merge in `compute_model_typecheck`, whatever its input is: a cast's output type
/// is its target (so `CAST(id AS STRING) AS id` resolves to `String`, not the
/// source's pre-cast type — see #1145 — and still does when `id` has no known
/// type). This pass is the fallback for a cast edge that merge left `Unknown`
/// and whose input type is known. It refines only the *type*; the nullable
/// bit was already set in Step 1 (a `TryCast` output is nullable regardless
/// of input — #1148) and is left untouched here.
///
/// [`Cast`]: rocky_sql::lineage::TransformKind::Cast
/// [`TryCast`]: rocky_sql::lineage::TransformKind::TryCast
///
/// One deliberate restriction, erring toward `Unknown` — the safe "cannot
/// type-check" state, where a contract on the column is skipped rather than
/// validated against a fabricated type:
///
/// - **No alias-based fallback.** A remaining `Unknown` column is not resolved
///   by matching its output name against an upstream column. That lookup was
///   unsound: an expression aliased back to a source name (e.g.
///   `amount_cents / 100 AS amount`) would inherit the source type even though
///   the expression can change it. Such columns are left `Unknown`.
///
/// A cast whose input is unknown is typed by the merge, not left `Unknown`:
/// the target is stated in the SQL. Its nullability is not guessed non-null —
/// an unknown input keeps the column nullable, since a non-null guess would
/// pass a NULL under a `nullable = false` contract. A bare `DECIMAL` target
/// names no digits, so it is a decimal that claims none (#1721, #2398).
fn enhanced_inference(
    model_name: &str,
    graph: &SemanticGraph,
    relations: Relations<'_>,
    inferred_cols: Option<&[TypedColumn]>,
    typed_cols: &mut [TypedColumn],
) -> Vec<Diagnostic> {
    let mut diagnostics = Vec::new();

    for col in typed_cols.iter_mut() {
        if col.data_type != RockyType::Unknown {
            continue; // Already has a type from lineage
        }

        let Some(edge) = graph.producing_edge(model_name, &col.name) else {
            continue;
        };
        if !edge.transform.is_cast() {
            continue;
        }

        if !edge_input_is_known(edge, relations) {
            continue;
        }

        if let Some(inferred) = inferred_cols
            .and_then(|columns| columns.iter().find(|inferred| inferred.name == col.name))
            .filter(|inferred| inferred.data_type != RockyType::Unknown)
        {
            col.data_type = inferred.data_type.clone();
        }
    }

    // Check for columns that remain Unknown and could indicate issues
    let unknown_count = typed_cols
        .iter()
        .filter(|c| c.data_type == RockyType::Unknown)
        .count();
    if unknown_count > 0 && unknown_count < typed_cols.len() {
        // Only warn if some columns are typed but others aren't (partial inference)
        diagnostics.push(Diagnostic::info(
            I002,
            model_name,
            format!(
                "{unknown_count} column(s) have unknown types — provide source schemas for full type checking"
            ),
        ));
    }

    diagnostics
}

/// Infer the type of an sqlparser expression given a type scope.
///
/// This is the core expression-level type inference function.
/// Used by both the enhanced inference pass and for ad-hoc type checking.
pub(crate) fn infer_expr_type(expr: &Expr, scope: &TypeScope) -> (RockyType, bool) {
    match expr {
        // Column reference
        Expr::Identifier(ident) => scope.lookup(&ident.value),

        // Qualified column: table.column
        Expr::CompoundIdentifier(parts) if parts.len() >= 2 => {
            let table = &parts[parts.len() - 2];
            let col = &parts[parts.len() - 1].value;
            scope.lookup_qualified(table, col)
        }

        // Literals
        Expr::Value(val) => match &val.value {
            ast::Value::Number(_, _) => (RockyType::Int64, false),
            ast::Value::SingleQuotedString(_) | ast::Value::DoubleQuotedString(_) => {
                (RockyType::String, false)
            }
            ast::Value::Boolean(_) => (RockyType::Boolean, false),
            ast::Value::Null => (RockyType::Unknown, true),
            // A placeholder (`?`, `$1`, a Snowflake `$var`) is bound at run
            // time and may be bound to NULL.
            ast::Value::Placeholder(p) => (RockyType::Unknown, !is_as_written_literal(p)),
            _ => (RockyType::Unknown, false),
        },

        // CAST(expr AS type)
        Expr::Cast {
            expr,
            data_type,
            kind,
            ..
        } => {
            let target = cast_target_type(data_type, &scope.target);
            let nullable = match kind {
                ast::CastKind::Cast | ast::CastKind::DoubleColon => {
                    let (source, source_nullable) = infer_expr_type(expr, scope);
                    // A plain cast can still yield NULL: Spark/Databricks with
                    // ANSI off, and some dialects' `::`, return NULL on a value
                    // that does not convert (#2299). Say nullable unless the
                    // cast provably cannot fail.
                    source_nullable
                        || (cast_can_fail(&source, has_exact_type(expr, scope), data_type, &target)
                            && !integer_literal_fits(expr, data_type, &target))
                }
                ast::CastKind::TryCast | ast::CastKind::SafeCast => true,
            };
            (target, nullable)
        }

        // Binary operations
        Expr::BinaryOp { left, op, right } => infer_binary_op_type(left, op, right, scope),

        // Unary operations
        Expr::UnaryOp { op, expr } => {
            let (inner_type, nullable) = infer_expr_type(expr, scope);
            match op {
                ast::UnaryOperator::Not => (RockyType::Boolean, nullable),
                ast::UnaryOperator::Minus | ast::UnaryOperator::Plus => (inner_type, nullable),
                _ => (RockyType::Unknown, nullable),
            }
        }

        // Function calls (including window functions with OVER clause)
        Expr::Function(func) => infer_function_type(func, scope),

        // CASE WHEN ... THEN ... ELSE ... END
        Expr::Case {
            conditions,
            else_result,
            ..
        } => infer_case_type(conditions, else_result, scope),

        // IS NULL / IS NOT NULL → Boolean, non-nullable
        Expr::IsNull(_) | Expr::IsNotNull(_) => (RockyType::Boolean, false),

        // IN list → Boolean. Per SQL 3VL the result is NULL only when the
        // operand is NULL, or a list item is NULL and nothing matched; so it is
        // nullable iff the operand or any item is. `NOT IN` is the same.
        Expr::In {
            expr,
            target: InTarget::List(list),
            ..
        } => {
            let nullable =
                infer_expr_type(expr, scope).1 || list.iter().any(|e| infer_expr_type(e, scope).1);
            (RockyType::Boolean, nullable)
        }

        // IN subquery → Boolean; the subquery's nullability is not modelled.
        Expr::In {
            target: InTarget::Subquery(_),
            ..
        } => (RockyType::Boolean, true),

        // EXISTS → Boolean
        Expr::Exists { .. } => (RockyType::Boolean, false),

        // BETWEEN → Boolean
        Expr::Between { .. } => (RockyType::Boolean, true),

        // Subquery → Unknown (would need recursive analysis)
        Expr::Subquery(_) => (RockyType::Unknown, true),

        // Nested expression
        Expr::Nested(inner) => infer_expr_type(inner, scope),

        // `SUBSTRING(x FROM a FOR b)`, `SUBSTR(x, a)` and `CEIL`/`FLOOR` parse
        // as their own nodes, not function calls. Same rule as the entries in
        // `NULL_PRESERVING_SCALARS` (#2298); a date `CEIL(x TO DAY)` stays
        // Unknown.
        Expr::Substring {
            expr,
            substring_from,
            substring_for,
            ..
        } => {
            // Postgres regex forms (`FROM 'pattern'`, `SIMILAR`) return NULL
            // on no match, so the start and length must be integer typed.
            let nullable = infer_expr_type(expr, scope).1
                || [substring_from, substring_for]
                    .into_iter()
                    .flatten()
                    .any(|e| !is_non_null_of(e, scope, RockyType::is_integer));
            (RockyType::String, nullable)
        }
        Expr::Ceil { expr, field } | Expr::Floor { expr, field } => {
            if matches!(
                field,
                ast::CeilFloorKind::DateTimeField(ast::DateTimeField::NoDateTime)
            ) {
                let (ty, nullable) = infer_expr_type(expr, scope);
                let exact = ty.is_integer() || ty.is_float();
                (ty, nullable || !exact)
            } else {
                (RockyType::Unknown, true)
            }
        }

        // `TRIM(...)` parses as its own node, not a function call. NULL only
        // for a NULL operand or trim character (#2298).
        Expr::Trim {
            expr,
            trim_what,
            trim_characters,
            ..
        } => {
            let nullable = infer_expr_type(expr, scope).1
                || trim_what
                    .as_deref()
                    .is_some_and(|e| infer_expr_type(e, scope).1)
                || trim_characters
                    .as_deref()
                    .is_some_and(|es| es.iter().any(|e| infer_expr_type(e, scope).1));
            (RockyType::String, nullable)
        }

        _ => (RockyType::Unknown, true),
    }
}

/// Infer the result type of a binary operator expression.
///
/// Handles comparison, boolean logic, arithmetic (with numeric promotion),
/// and string concatenation operators.
fn infer_binary_op_type(
    left: &Expr,
    op: &ast::BinaryOperator,
    right: &Expr,
    scope: &TypeScope,
) -> (RockyType, bool) {
    let (left_type, left_null) = infer_expr_type(left, scope);
    let (right_type, right_null) = infer_expr_type(right, scope);
    let nullable = left_null || right_null;

    match op {
        // Comparison → Boolean
        ast::BinaryOperator::Eq
        | ast::BinaryOperator::NotEq
        | ast::BinaryOperator::Lt
        | ast::BinaryOperator::LtEq
        | ast::BinaryOperator::Gt
        | ast::BinaryOperator::GtEq => (RockyType::Boolean, nullable),

        // Boolean logic
        ast::BinaryOperator::And | ast::BinaryOperator::Or => (RockyType::Boolean, nullable),

        // Arithmetic: one rule per operator (ADR-TYPES §3). `+` adds a carry
        // digit, `*` adds digits and scales, `/` is `Unknown`. Any operand
        // that is not a number gives `Unknown`: date arithmetic is
        // dialect-dependent (`DATE - DATE` is a BIGINT in DuckDB and an
        // INTERVAL in Databricks), and an `Unknown` operand may be a date.
        // A result over 38 digits is also nullable (ADR-TYPES §1): Databricks
        // with ANSI mode off writes NULL for a decimal overflow.
        ast::BinaryOperator::Plus => {
            let result = arithmetic_result_type(DecimalOp::Add, &left_type, &right_type);
            (result.ty, nullable || result.over_cap)
        }
        ast::BinaryOperator::Minus => {
            let result = arithmetic_result_type(DecimalOp::Subtract, &left_type, &right_type);
            (result.ty, nullable || result.over_cap)
        }
        ast::BinaryOperator::Multiply => {
            let result = arithmetic_result_type(DecimalOp::Multiply, &left_type, &right_type);
            (result.ty, nullable || result.over_cap)
        }
        // Division and modulo by zero return NULL in several dialects (DuckDB,
        // Spark with ANSI mode off), so the result is nullable even over
        // non-null operands (#2295).
        //
        // `over_cap` is dropped at both sites because it can only make the
        // result nullable, and it already is. `/` is always `Unknown` with
        // no bit. `%` is over the cap only when an operand is: its result
        // has `min` integer digits and `max` scale, which is no wider than
        // the operand with the larger scale.
        //
        // On DuckDB alone `/` has the warehouse's own type
        // ([`duckdb_division_type`]). Elsewhere it keeps the ADR-TYPES bound
        // (`Float64` with a float operand, else `Unknown`), which is not
        // exact, so a contract never compares against it.
        ast::BinaryOperator::Divide => {
            let ty = match duckdb_division_type(&left_type, &right_type, &scope.target) {
                RockyType::Unknown => {
                    arithmetic_result_type(DecimalOp::Divide, &left_type, &right_type).ty
                }
                ty => ty,
            };
            (ty, true)
        }
        ast::BinaryOperator::Modulo => (
            arithmetic_result_type(DecimalOp::Modulo, &left_type, &right_type).ty,
            true,
        ),
        ast::BinaryOperator::DuckIntegerDivide | ast::BinaryOperator::MyIntegerDivide => {
            (RockyType::Unknown, true)
        }

        // String concatenation
        ast::BinaryOperator::StringConcat => (RockyType::String, nullable),

        _ => (RockyType::Unknown, nullable),
    }
}

/// The most digits a number literal can have and still be an integer or a
/// decimal in DuckDB (`DECIMAL(38, s)`); a longer one is a `DOUBLE`.
const MAX_DECIMAL_LITERAL_DIGITS: usize = 38;

/// The type of `left / right` when every warehouse the model runs on is
/// DuckDB, else `Unknown`.
///
/// DuckDB's `/` is float division (`//` divides integers), and its result
/// depends only on the operand categories. Probed with `typeof` on the
/// DuckDB that `rocky-duckdb` bundles (DuckDB 2.0.0):
///
/// | operands                                    | result   |
/// |---------------------------------------------|----------|
/// | any `DOUBLE`                                | `DOUBLE` |
/// | `FLOAT` with `FLOAT`, an integer or a decimal | `FLOAT`  |
/// | integers and decimals only                  | `DOUBLE` |
///
/// This assumes DuckDB's default `integer_division = false`. With
/// `SET integer_division = true`, `/` over integers is an integer; Rocky
/// sets no such option, and a project that does is not supported here.
///
/// Any other operand (a date, a string, `Unknown`) gives `Unknown`. Other
/// warehouses keep `Unknown`: Databricks and Snowflake divide decimals into
/// a decimal whose digits differ between them, and PostgreSQL divides
/// integers into an integer.
fn duckdb_division_type(left: &RockyType, right: &RockyType, target: &OperandTarget) -> RockyType {
    let dialects = target.known_dialects();
    let duckdb_only = !dialects.is_empty() && dialects.iter().all(|d| *d == OperandDialect::DuckDb);
    if !duckdb_only || !left.is_numeric() || !right.is_numeric() {
        return RockyType::Unknown;
    }
    if matches!(left, RockyType::Float64) || matches!(right, RockyType::Float64) {
        RockyType::Float64
    } else if matches!(left, RockyType::Float32) || matches!(right, RockyType::Float32) {
        RockyType::Float32
    } else {
        RockyType::Float64
    }
}

/// Whether an operand of a DuckDB `/` has a category Rocky is sure of: an
/// exact expression, or a numeric literal without an exponent and with at
/// most 38 digits. Rocky types every number literal `Int64`; DuckDB reads `2`
/// as an integer and `1.5` as a decimal, which divide the same way, but `1e3`
/// as a `DOUBLE`, which does not. A literal with more than 38 digits fits no
/// DuckDB integer or decimal, so DuckDB reads it as a `DOUBLE` too.
fn division_operand_is_exact(expr: &Expr, scope: &TypeScope) -> bool {
    match expr {
        Expr::Value(v) => matches!(
            &v.value,
            ast::Value::Number(n, _)
                if !n.contains(['e', 'E'])
                    && n.bytes().filter(u8::is_ascii_digit).count() <= MAX_DECIMAL_LITERAL_DIGITS
        ),
        Expr::Nested(inner) => division_operand_is_exact(inner, scope),
        Expr::UnaryOp {
            op: ast::UnaryOperator::Minus | ast::UnaryOperator::Plus,
            expr,
        } => division_operand_is_exact(expr, scope),
        _ => has_exact_type(expr, scope),
    }
}

/// Scalar functions whose result is NULL only when an argument is NULL, so a
/// call over non-null arguments is non-null (#2298).
///
/// Each entry is non-null over non-null arguments in every dialect Rocky
/// targets (DuckDB, Databricks/Spark, Snowflake, BigQuery, Trino), or the
/// function is left out and stays nullable. Dialect evidence:
///
/// - `UPPER`, `LOWER`, `REVERSE`, `TRIM`, `LTRIM`, `RTRIM`: standard string
///   functions; NULL in, NULL out, and no dialect here maps an empty result to
///   NULL (Oracle does, and is not a target).
/// - `LENGTH`, `CHAR_LENGTH`, `CHARACTER_LENGTH`, `OCTET_LENGTH`: return a
///   count; NULL only for a NULL argument.
/// - `SUBSTRING`, `SUBSTR`: an out-of-range start gives an empty string, not
///   NULL (ANSI, DuckDB, Spark, Snowflake, Trino, BigQuery). Only when the
///   start and length are inferred integers: Postgres regex forms
///   (`SUBSTRING(x FROM 'pat')`, `SUBSTRING(x, 'pat')`, `SIMILAR`) return NULL
///   on no match.
/// - `LPAD`, `RPAD`: NULL only for a NULL argument. A bad pad (empty string in
///   BigQuery or Trino) raises an error; it does not return NULL.
/// - `CONCAT`: Postgres, DuckDB and Snowflake-style `CONCAT` skip NULL
///   arguments, Spark and BigQuery return NULL for any NULL argument. Either
///   way, all-non-null arguments give a non-null result, so no dialect switch
///   is needed. `CONCAT_WS` is left out: with a NULL separator it returns NULL
///   and the dialects disagree on the rest.
/// - `ABS`, `SIGN`, `CEIL`, `CEILING`, `FLOOR`, `ROUND`: NULL only for a NULL
///   argument over inferred integer and float types. Over `DECIMAL`, Spark with
///   ANSI mode off returns NULL when the rounded value overflows the precision.
///   Over a string, Spark with ANSI off casts a non-numeric value to NULL.
///   Unknown proves nothing. All three stay nullable (see `args_all_non_null`).
///
/// Dialects checked: ANSI, DuckDB, Spark/Databricks, Snowflake, Trino, BigQuery
/// and Postgres (regex SUBSTRING). SQL Server and ClickHouse were not checked
/// against these rules; the type guards (integer or float arguments only) are
/// what keep the claim narrow there.
///
/// Not listed, so nullable: `LEFT`/`RIGHT` (a negative length is NULL in some
/// dialects), `REPLACE`, `INITCAP`, `TRUNC`/`TRUNCATE` (date forms), `POSITION`
/// family, `POWER`/`SQRT`/`LOG`/`LN` (domain errors return NULL in DuckDB and
/// Spark), `NULLIF`, `/` and `%`.
const NULL_PRESERVING_SCALARS: &[&str] = &[
    "UPPER",
    "LOWER",
    "REVERSE",
    "TRIM",
    "LTRIM",
    "RTRIM",
    "LENGTH",
    "CHAR_LENGTH",
    "CHARACTER_LENGTH",
    "OCTET_LENGTH",
    "SUBSTRING",
    "SUBSTR",
    "LPAD",
    "RPAD",
    "CONCAT",
    "ABS",
    "SIGN",
    "CEIL",
    "CEILING",
    "FLOOR",
    "ROUND",
];

/// True when `expr` is non-null and its inferred type satisfies `accept`.
/// `Unknown` is never accepted by the integer and float predicates.
fn is_non_null_of(expr: &ast::Expr, scope: &TypeScope, accept: fn(&RockyType) -> bool) -> bool {
    let (ty, nullable) = infer_expr_type(expr, scope);
    !nullable && accept(&ty)
}

/// True when `name` is a null-preserving scalar and the call is a plain
/// scalar call whose every argument is a non-null expression.
///
/// Anything unusual (no arguments, a named or wildcard argument, an `OVER`,
/// `FILTER` or `WITHIN GROUP` clause, a non-integer/float argument to a numeric
/// function, a non-integer substring or pad length) returns false, which keeps the result nullable.
fn args_all_non_null(name: &str, func: &ast::Function, scope: &TypeScope) -> bool {
    if !NULL_PRESERVING_SCALARS.contains(&name)
        || func.over.is_some()
        || func.filter.is_some()
        || !func.within_group.is_empty()
        || func.null_treatment.is_some()
    {
        return false;
    }
    let ast::FunctionArguments::List(arg_list) = &func.args else {
        return false;
    };
    if arg_list.args.is_empty()
        || arg_list.duplicate_treatment.is_some()
        || !arg_list.clauses.is_empty()
    {
        return false;
    }
    let numeric = matches!(
        name,
        "ABS" | "SIGN" | "CEIL" | "CEILING" | "FLOOR" | "ROUND"
    );
    arg_list.args.iter().enumerate().all(|(i, arg)| {
        let ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(expr)) = arg else {
            return false;
        };
        // Numeric functions: every argument must be an inferred integer or
        // float. Spark with ANSI off casts a non-numeric string to NULL, a
        // decimal can overflow to NULL, and Unknown proves nothing.
        // SUBSTRING/SUBSTR start and length, and LPAD/RPAD length, must be
        // integers: Postgres `SUBSTRING(x, 'pattern')` returns NULL on no match.
        if numeric {
            is_non_null_of(expr, scope, |t| t.is_integer() || t.is_float())
        } else if matches!(name, "SUBSTRING" | "SUBSTR") && i > 0
            || matches!(name, "LPAD" | "RPAD") && i == 1
        {
            is_non_null_of(expr, scope, RockyType::is_integer)
        } else {
            !infer_expr_type(expr, scope).1
        }
    })
}

/// Infer the result type of a SQL function call.
///
/// Covers aggregate functions (COUNT, SUM, AVG, MIN, MAX, COALESCE),
/// ranking and distribution window functions, value and offset window
/// functions, string functions, numeric functions, date/time functions,
/// and conditional functions (IF, NULLIF, GREATEST, LEAST).
/// Whether `select` groups by a plain, non-empty list of keys, so that every
/// group it outputs has at least one row (#2658).
///
/// An allow-list: anything else may output a row over no input rows, where
/// `SUM` is NULL. That covers no `GROUP BY` at all (an empty input gives one
/// row), `GROUP BY ALL` (with no non-aggregate output it groups nothing),
/// `ROLLUP`, `CUBE` and `GROUPING SETS` (their grand-total set `()` gives a
/// row over empty input), a `WITH ROLLUP` / `WITH CUBE` / `WITH TOTALS`
/// modifier, and a parenthesised key list, which may be the empty set `()`.
fn has_plain_group_by(select: &ast::Select) -> bool {
    let ast::GroupByExpr::Expressions(keys, modifiers) = &select.group_by else {
        return false;
    };
    !keys.is_empty()
        && modifiers.is_empty()
        && keys.iter().all(is_plain_grouping_key)
        && keys
            .iter()
            .any(|key| grouping_key_reads_a_column(key, select))
}

/// Whether a `GROUP BY` key reads a column of the query, directly or through
/// a select-list position (`GROUP BY 1`). A key list of constants alone is
/// not plain: an optimizer may fold it into one global group, which outputs
/// a row over empty input (Spark had this bug, SPARK-17114).
fn grouping_key_reads_a_column(key: &Expr, select: &ast::Select) -> bool {
    fn reads_column(expr: &Expr) -> bool {
        struct Finder {
            depth: usize,
        }
        impl ast::Visitor for Finder {
            type Break = ();
            fn pre_visit_query(&mut self, _query: &ast::Query) -> std::ops::ControlFlow<()> {
                self.depth += 1;
                std::ops::ControlFlow::Continue(())
            }
            fn post_visit_query(&mut self, _query: &ast::Query) -> std::ops::ControlFlow<()> {
                self.depth -= 1;
                std::ops::ControlFlow::Continue(())
            }
            fn pre_visit_expr(&mut self, expr: &Expr) -> std::ops::ControlFlow<()> {
                if self.depth == 0
                    && matches!(expr, Expr::Identifier(_) | Expr::CompoundIdentifier(_))
                {
                    return std::ops::ControlFlow::Break(());
                }
                std::ops::ControlFlow::Continue(())
            }
        }
        ast::Visit::visit(expr, &mut Finder { depth: 0 }).is_break()
    }
    if let Expr::Value(value) = strip_nested(key)
        && let ast::Value::Number(number, _) = &value.value
    {
        let Some(item) = number
            .parse::<usize>()
            .ok()
            .and_then(|position| position.checked_sub(1))
            .and_then(|index| select.projection.get(index))
        else {
            return false;
        };
        return match item {
            SelectItem::UnnamedExpr(expr) | SelectItem::ExprWithAlias { expr, .. } => {
                reads_column(expr)
            }
            _ => false,
        };
    }
    // A bare key that names a select-list alias may mean the aliased
    // expression (DuckDB, Databricks, Snowflake, BigQuery): `SELECT 'a' AS k
    // ... GROUP BY k` groups by a constant. The aliased expression decides.
    if let Expr::Identifier(ident) = strip_nested(key) {
        let aliased = select.projection.iter().find_map(|item| match item {
            SelectItem::ExprWithAlias { expr, alias }
                if alias.value.eq_ignore_ascii_case(&ident.value) =>
            {
                Some(expr)
            }
            _ => None,
        });
        if let Some(expr) = aliased {
            return reads_column(expr);
        }
    }
    reads_column(key)
}

/// Whether a `GROUP BY` key is one Rocky recognises as a single key: a
/// column, a position, a literal, a cast, an operator, a `CASE`, one of the
/// functions sqlparser gives its own shape (`EXTRACT`, `FLOOR`, `CEIL`,
/// `SUBSTRING`, `TRIM`, `POSITION`), `IS [NOT] NULL`, or a call that is not
/// `ROLLUP` / `CUBE` / `GROUPING SETS`. A parenthesised `(ROLLUP(n))` parses
/// as a call named `ROLLUP`, not as [`Expr::Rollup`] (#2566), so a call is
/// checked by name. Any other shape (a tuple, which may be the empty set, a
/// grouping construct, a subquery) is not plain.
fn is_plain_grouping_key(key: &Expr) -> bool {
    let key = strip_nested(key);
    match key {
        Expr::Identifier(_)
        | Expr::CompoundIdentifier(_)
        | Expr::Value(_)
        | Expr::Cast { .. }
        | Expr::BinaryOp { .. }
        | Expr::UnaryOp { .. }
        | Expr::Case { .. }
        | Expr::Extract { .. }
        | Expr::Floor { .. }
        | Expr::Ceil { .. }
        | Expr::Substring { .. }
        | Expr::Trim { .. }
        | Expr::Position { .. }
        | Expr::IsNull(_)
        | Expr::IsNotNull(_) => true,
        Expr::Function(_) => !is_grouping_construct_call(key),
        _ => false,
    }
}

/// Whether `SUM(...)` is never NULL: it aggregates one group of a plain
/// `GROUP BY` ([`has_plain_group_by`]), so the group has a row, and its
/// argument is a non-null number (#2658).
///
/// - No `FILTER`: a group can have no row that passes it. No `OVER`: a
///   window frame can be empty.
/// - The argument's nullable bit is read in the relation scope, so a column
///   of the null-extended side of an outer join is nullable here.
/// - An integer or float argument is never NULL on any warehouse: an
///   integer sum widens (DuckDB `HUGEINT`), wraps (Spark with ANSI off) or
///   fails, and a float sum overflows to infinity.
/// - A decimal argument is NOT NULL only when every warehouse the model runs
///   on is known and none is Databricks. Spark and Databricks with
///   `ANSI_MODE` off write NULL when a decimal sum overflows, the rule
///   [`InferredType::over_cap`] follows for arithmetic. Spark is not a ruled
///   dialect, so a Spark target leaves the dialects unknown.
///
/// [`InferredType::over_cap`]: rocky_ir::types::InferredType::over_cap
fn grouped_sum_is_never_null(func: &ast::Function, scope: &TypeScope) -> bool {
    if !scope.plain_group_by || func.over.is_some() || func.filter.is_some() {
        return false;
    }
    let ast::FunctionArguments::List(list) = &func.args else {
        return false;
    };
    let [ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(arg))] = list.args.as_slice() else {
        return false;
    };
    // The argument's type must be read from the SQL, not guessed: Rocky
    // types every number literal as `Int64`, so `x * 1.5` would look like
    // an integer sum, but it is a decimal one (red team, #2658).
    if !has_exact_type(arg, scope) && !is_exact_null_arithmetic(arg, scope) {
        return false;
    }
    let (arg_type, arg_nullable) = infer_expr_type(arg, scope);
    if arg_nullable {
        return false;
    }
    match arg_type {
        RockyType::Int32 | RockyType::Int64 | RockyType::Float32 | RockyType::Float64 => true,
        RockyType::Decimal { .. } | RockyType::DecimalUnsized { .. } => {
            let dialects = scope.target.known_dialects();
            !dialects.is_empty()
                && dialects.iter().all(|dialect| match dialect {
                    OperandDialect::Databricks => false,
                    OperandDialect::DuckDb
                    | OperandDialect::Snowflake
                    | OperandDialect::BigQuery
                    | OperandDialect::Trino
                    | OperandDialect::SqlServer
                    | OperandDialect::Postgres
                    | OperandDialect::Redshift => true,
                })
        }
        RockyType::Boolean
        | RockyType::String
        | RockyType::Date
        | RockyType::Timestamp
        | RockyType::TimestampNtz
        | RockyType::Binary
        | RockyType::Array(_)
        | RockyType::Map(_, _)
        | RockyType::Struct(_)
        | RockyType::Variant
        | RockyType::Unknown => false,
    }
}

/// Whether `expr` is `+`, `-` or `*` over operands whose nullable bit
/// inference reads exactly, so its non-null answer holds though its type is
/// not exact (#2658).
///
/// Each leaf is a column of a known integer, float or sized decimal type
/// whose type is exact ([`has_exact_type`]), or an integer literal that fits
/// in 64 bits. Anything else keeps the
/// expression out:
///
/// - `NULL`, a placeholder, a non-integer literal: `NULL` is NULL, and a
///   literal Rocky types as `Int64` may need more digits than it claims.
/// - `/` and `%`: a zero divisor is NULL on several warehouses.
/// - A cast, which can fail to NULL; any function call.
/// - An unsized decimal column (`SUM` over a decimal): its digits are not
///   known, so an overflow to NULL (Databricks with ANSI off) cannot be
///   ruled out. A sized result over 38 digits is nullable through
///   [`InferredType::over_cap`].
///
/// [`InferredType::over_cap`]: rocky_ir::types::InferredType::over_cap
fn is_exact_null_arithmetic(expr: &Expr, scope: &TypeScope) -> bool {
    fn leaf(expr: &Expr, scope: &TypeScope) -> bool {
        match expr {
            Expr::Nested(inner) => leaf(inner, scope),
            Expr::BinaryOp {
                left,
                op:
                    ast::BinaryOperator::Plus
                    | ast::BinaryOperator::Minus
                    | ast::BinaryOperator::Multiply,
                right,
            } => leaf(left, scope) && leaf(right, scope),
            Expr::UnaryOp {
                op: ast::UnaryOperator::Minus | ast::UnaryOperator::Plus,
                expr,
            } => leaf(expr, scope),
            // The column's type must be read from the SQL: a CTE or
            // derived column built from a literal has a guessed type whose
            // digit bound may be too low to see an overflow (red team).
            Expr::Identifier(_) | Expr::CompoundIdentifier(_) => {
                has_exact_type(expr, scope)
                    && matches!(
                        infer_expr_type(expr, scope).0,
                        RockyType::Int32
                            | RockyType::Int64
                            | RockyType::Float32
                            | RockyType::Float64
                            | RockyType::Decimal { .. }
                    )
            }
            Expr::Value(value) => {
                matches!(&value.value, ast::Value::Number(n, _) if n.parse::<i64>().is_ok())
            }
            _ => false,
        }
    }
    matches!(strip_nested(expr), Expr::BinaryOp { .. }) && leaf(expr, scope)
}

fn infer_function_type(func: &ast::Function, scope: &TypeScope) -> (RockyType, bool) {
    let name = func.name.to_string().to_uppercase();

    // Validate OVER clause columns if present
    if let Some(ast::WindowType::WindowSpec(ref spec)) = func.over {
        validate_window_columns(spec, scope);
    }

    match name.as_str() {
        // Aggregate functions (work with or without OVER)
        "COUNT" => (RockyType::Int64, false),
        "SUM" => {
            let arg_type = first_arg_type(func, scope);
            let (ty, nullable) =
                infer_aggregation_type("SUM", &arg_type, ArgResolution::Resolved, &scope.target);
            (ty, nullable && !grouped_sum_is_never_null(func, scope))
        }
        "AVG" => {
            let arg_type = first_arg_type(func, scope);
            let resolution = if first_arg(func).is_some_and(|arg| scope.is_unresolved_column(arg)) {
                ArgResolution::Unresolved
            } else {
                ArgResolution::Resolved
            };
            infer_aggregation_type("AVG", &arg_type, resolution, &scope.target)
        }
        // DuckDB's `max(x, n)` / `min(x, n)` is a top-n aggregate that
        // returns a list, not a value of `x`'s type.
        "MIN" | "MAX" if !has_one_argument(func) => (RockyType::Unknown, true),
        "MIN" | "MAX" => {
            let arg_type = first_arg_type(func, scope);
            (arg_type, true)
        }
        "COALESCE" | "IFNULL" | "NVL" if is_coalesce_call(func) => {
            let (result, nullable) = infer_branch_set_type(function_branches(func), scope);
            (result.ty, nullable.all || result.over_cap)
        }

        // Ranking window functions → always Int64
        "ROW_NUMBER" | "RANK" | "DENSE_RANK" | "NTILE" => (RockyType::Int64, false),

        // Distribution window functions → always Float64
        "PERCENT_RANK" | "CUME_DIST" => (RockyType::Float64, false),

        // Value window functions → same type as first arg
        "FIRST_VALUE" | "LAST_VALUE" => {
            let arg_type = first_arg_type(func, scope);
            (arg_type, true)
        }
        "NTH_VALUE" => {
            let arg_type = first_arg_type(func, scope);
            (arg_type, true) // nullable — row may not exist
        }

        // Offset window functions → same type as first arg, nullable
        "LAG" | "LEAD" => {
            let arg_type = first_arg_type(func, scope);
            (arg_type, true)
        }

        // String functions. The entries in `NULL_PRESERVING_SCALARS` are
        // non-null when every argument is non-null (#2298); the rest stay
        // nullable.
        "CONCAT" | "CONCAT_WS" | "UPPER" | "LOWER" | "TRIM" | "LTRIM" | "RTRIM" | "REPLACE"
        | "SUBSTRING" | "SUBSTR" | "LEFT" | "RIGHT" | "LPAD" | "RPAD" | "REVERSE" | "INITCAP" => {
            (RockyType::String, !args_all_non_null(&name, func, scope))
        }
        "LENGTH" | "CHAR_LENGTH" | "CHARACTER_LENGTH" | "OCTET_LENGTH" => {
            (RockyType::Int64, !args_all_non_null(&name, func, scope))
        }
        "POSITION" | "STRPOS" | "INSTR" => (RockyType::Int64, true),

        // Numeric functions
        "ABS" | "CEIL" | "CEILING" | "FLOOR" | "ROUND" | "TRUNCATE" | "TRUNC" => {
            let arg_type = first_arg_type(func, scope);
            let nullable = !args_all_non_null(&name, func, scope);
            (arg_type, nullable)
        }
        "SIGN" => (RockyType::Int32, !args_all_non_null(&name, func, scope)),
        "POWER" | "POW" | "SQRT" | "LOG" | "LOG2" | "LOG10" | "LN" | "EXP" | "SIN" | "COS"
        | "TAN" => (RockyType::Float64, true),

        // Date/time functions
        "NOW" | "CURRENT_TIMESTAMP" => (RockyType::Timestamp, false),
        "CURRENT_DATE" | "TODAY" => (RockyType::Date, false),
        "DATE" | "TO_DATE" => (RockyType::Date, true),
        "TIMESTAMP" | "TO_TIMESTAMP" => (RockyType::Timestamp, true),
        "YEAR" | "MONTH" | "DAY" | "HOUR" | "MINUTE" | "SECOND" | "DAYOFWEEK" | "DAYOFYEAR"
        | "WEEKOFYEAR" | "QUARTER" => (RockyType::Int32, true),
        "DATE_TRUNC" | "DATE_ADD" | "DATE_SUB" | "DATEADD" | "DATESUB" => {
            (RockyType::Timestamp, true)
        }
        "DATEDIFF" | "TIMESTAMPDIFF" | "MONTHS_BETWEEN" => (RockyType::Int64, true),

        // Conditional
        "IF" | "IFF" => {
            let arg_types = all_arg_types(func, scope);
            if arg_types.len() >= 2 {
                (arg_types[1].0.clone(), true)
            } else {
                (RockyType::Unknown, true)
            }
        }
        "NULLIF" => {
            let arg_type = first_arg_type(func, scope);
            (arg_type, true) // always nullable
        }
        "GREATEST" | "LEAST" => {
            let (result, _) = infer_branch_set_type(function_branches(func), scope);
            (result.ty, true)
        }

        "CAST" => (RockyType::Unknown, true), // handled by Expr::Cast above
        // A project UDF (`functions/`) types to its declared return type.
        _ => crate::udf::infer_active_call(func, &|expr| infer_expr_type(expr, scope))
            .unwrap_or((RockyType::Unknown, true)),
    }
}

/// Whether `func` is a `COALESCE`: `COALESCE(...)` itself, or `IFNULL(a, b)` /
/// `NVL(a, b)`, which are a two-argument `COALESCE` on every warehouse that
/// has them (DuckDB, Snowflake, Databricks, BigQuery and Redshift spell one or
/// both). An `IFNULL` or `NVL` with any other number of arguments is not read
/// as one (most warehouses refuse it; Redshift's `NVL` takes more), so it
/// stays untyped and nullable: less precise, never wrongly non-null. Every site that reads a `COALESCE` by
/// name goes through here, so the three spellings cannot drift apart.
fn is_coalesce_call(func: &ast::Function) -> bool {
    match func.name.to_string().to_uppercase().as_str() {
        "COALESCE" => true,
        "IFNULL" | "NVL" => matches!(
            &func.args,
            ast::FunctionArguments::List(list) if list.args.len() == 2
        ),
        _ => false,
    }
}

/// The arguments of a function as branches of a set. An argument Rocky
/// does not read as an expression (a named or wildcard argument) is `None`.
fn function_branches(func: &ast::Function) -> Vec<Option<&Expr>> {
    match &func.args {
        ast::FunctionArguments::List(arg_list) => arg_list
            .args
            .iter()
            .map(|arg| match arg {
                ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(expr)) => Some(expr),
                _ => None,
            })
            .collect(),
        _ => Vec::new(),
    }
}

/// Whether the branches of a set are nullable: `any` of them, or `all` of
/// the ones Rocky reads.
struct BranchNullability {
    any: bool,
    all: bool,
}

/// The type of a branch set (`COALESCE`, `CASE`, `GREATEST`, `LEAST`),
/// unified as a set so the order of the branches cannot change it
/// (ADR-TYPES §3, [`common_supertype_of`]).
///
/// A `NULL` literal adds only nullability, not a type (ADR-TYPES §2), so it
/// is left out of the unification. A branch Rocky does not read is
/// `Unknown`, which absorbs the set. A set over 38 digits has
/// [`InferredType::over_cap`] set, and the caller makes it nullable.
fn infer_branch_set_type<'a>(
    branches: impl IntoIterator<Item = Option<&'a Expr>>,
    scope: &TypeScope,
) -> (InferredType, BranchNullability) {
    let mut types = Vec::new();
    let mut nullability = BranchNullability {
        any: false,
        all: true,
    };
    for branch in branches {
        let Some(expr) = branch else {
            types.push(RockyType::Unknown);
            continue;
        };
        let (ty, nullable) = infer_expr_type(expr, scope);
        nullability.any |= nullable;
        nullability.all &= nullable;
        if !matches!(
            strip_nested(expr),
            Expr::Value(value) if matches!(value.value, ast::Value::Null)
        ) {
            types.push(ty);
        }
    }
    (common_supertype_of(&types), nullability)
}

/// Infer the result type of a CASE WHEN expression.
///
/// Unifies the THEN branches and the optional ELSE branch as a set. The
/// result is nullable when any branch is nullable or when no ELSE clause is
/// present.
fn infer_case_type(
    conditions: &[ast::CaseWhen],
    else_result: &Option<Box<Expr>>,
    scope: &TypeScope,
) -> (RockyType, bool) {
    let branches = conditions
        .iter()
        .map(|case_when| Some(&case_when.result))
        .chain(else_result.as_deref().map(Some));
    let (result, nullable) = infer_branch_set_type(branches, scope);
    // No ELSE, or a set over 38 digits → nullable
    (
        result.ty,
        nullable.any || else_result.is_none() || result.over_cap,
    )
}

/// Whether `sql` contains a `UNION`, `INTERSECT` or `EXCEPT` keyword as a
/// whole word, in any case. Over-approximates (a keyword inside a string or
/// an identifier matches too); the caller only uses it to run inference.
fn sql_mentions_set_operation(sql: &str) -> bool {
    sql.split(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
        .any(|w| {
            w.eq_ignore_ascii_case("union")
                || w.eq_ignore_ascii_case("intersect")
                || w.eq_ignore_ascii_case("except")
        })
}

/// Whether `sql` contains a `USING` or `NATURAL` keyword as a whole word, in
/// any case. Over-approximates, as [`sql_mentions_set_operation`] does.
fn sql_mentions_merging_join(sql: &str) -> bool {
    sql.split(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
        .any(|w| w.eq_ignore_ascii_case("using") || w.eq_ignore_ascii_case("natural"))
}

/// Whether `sql` has a join with a `USING` or `NATURAL` constraint that
/// merges its keys, at any depth. A query that does not parse answers `true`.
fn sql_has_merging_join(sql: &str, dialect: ParseDialect) -> bool {
    use sqlparser::ast::{Visit, Visitor};
    use std::ops::ControlFlow;

    fn merges(from: &ast::TableWithJoins) -> bool {
        from.joins
            .iter()
            .any(|join| merging_constraint(&join.join_operator).is_some())
    }
    fn body_merges(body: &SetExpr) -> bool {
        match body {
            SetExpr::Select(select) => select.from.iter().any(merges),
            SetExpr::SetOperation { left, right, .. } => body_merges(left) || body_merges(right),
            // A nested query is visited on its own.
            _ => false,
        }
    }

    struct Finder;
    impl Visitor for Finder {
        type Break = ();
        fn pre_visit_query(&mut self, query: &ast::Query) -> ControlFlow<()> {
            if body_merges(&query.body) {
                ControlFlow::Break(())
            } else {
                ControlFlow::Continue(())
            }
        }
        fn pre_visit_table_factor(&mut self, factor: &TableFactor) -> ControlFlow<()> {
            match factor {
                TableFactor::NestedJoin {
                    table_with_joins, ..
                } if merges(table_with_joins) => ControlFlow::Break(()),
                _ => ControlFlow::Continue(()),
            }
        }
    }
    dialect
        .parse(sql)
        .map_or(true, |statements| statements.visit(&mut Finder).is_break())
}

/// Whether a plain `CAST(x AS target)` can return NULL (or fail) for a
/// non-null `x` of type `source`.
///
/// Only the conversions listed as safe return `false`; everything else,
/// including an `Unknown` source, is treated as fallible. Inference may wrongly
/// say nullable, never wrongly non-null (#2299). `source_exact` says whether
/// `source` is read from the SQL ([`has_exact_type`]) rather than guessed.
fn cast_can_fail(
    source: &RockyType,
    source_exact: bool,
    target_sql: &ast::DataType,
    target: &RockyType,
) -> bool {
    use RockyType as T;
    // A VARIANT can hold a JSON null, which casts to SQL NULL (Databricks,
    // Snowflake), and an Unknown source may be one. Both stay fallible.
    if matches!(source, T::Variant | T::Unknown) {
        return true;
    }
    // Any other type renders as text.
    if *target == T::String {
        return false;
    }
    // `sql_type_to_rocky` folds TINYINT/SMALLINT into Int32, so the width of
    // the target is lost; a cast to either can overflow whatever the source.
    if matches!(
        target_sql,
        ast::DataType::TinyInt(_) | ast::DataType::SmallInt(_)
    ) {
        return *source != T::Boolean;
    }
    match (source, target) {
        (T::Unknown, _) | (_, T::Unknown) => true,
        (
            T::Decimal {
                precision: sp,
                scale: ss,
            },
            T::Decimal {
                precision: tp,
                scale: ts,
            },
        ) => {
            // Safe only when no integer digit and no fractional digit is lost,
            // and only when the input's digits are read from the SQL: Rocky
            // types `a * b` over two DECIMALs with a bound on the exact
            // product, which a warehouse may type narrower (DuckDB does, see
            // `rocky-duckdb/tests/decimal_inference_conformance.rs`), and a
            // non-ANSI cast of a value that does not fit returns NULL.
            let source_int_digits = i16::from(*sp) - i16::from(*ss);
            let target_int_digits = i16::from(*tp) - i16::from(*ts);
            !source_exact || target_int_digits < source_int_digits || ts < ss
        }
        // A bare `DECIMAL` target has a precision that differs by warehouse
        // (DuckDB 18, Databricks 10), so any number may overflow it, even
        // another value of unknown precision (#2398).
        (_, T::DecimalUnsized { .. }) => true,
        (a, b) if a == b => false,
        // An integer fits a DECIMAL with as many integer digits as the
        // integer's widest value: 10 for a 32-bit one, 19 for a 64-bit one.
        // Snowflake's `INTEGER` / `BIGINT` are `NUMBER(38,0)` (#2333). Only
        // when the input's integer type is read from the SQL: a guessed
        // width (`x * 1000000` read as INT) may hold a value that does not
        // fit, and a non-ANSI cast returns NULL for it.
        (
            T::Int32,
            T::Decimal {
                precision: tp,
                scale: ts,
            },
        ) => !source_exact || i16::from(*tp) - i16::from(*ts) < 10,
        (
            T::Int64,
            T::Decimal {
                precision: tp,
                scale: ts,
            },
        ) => !source_exact || i16::from(*tp) - i16::from(*ts) < 19,
        (T::Boolean, T::Int32 | T::Int64 | T::Float32 | T::Float64) => false,
        (T::Int32, T::Int64 | T::Float32 | T::Float64) => false,
        (T::Int64, T::Float32 | T::Float64) => false,
        (T::Float32, T::Float64) => false,
        (T::Decimal { .. } | T::DecimalUnsized { .. }, T::Float32 | T::Float64) => false,
        (T::Date, T::Timestamp | T::TimestampNtz) => false,
        (T::Timestamp | T::TimestampNtz, T::Date | T::Timestamp | T::TimestampNtz) => false,
        _ => true,
    }
}

/// Whether `expr` is an integer literal that fits the cast target, so the cast
/// cannot fail (`CAST(0 AS DECIMAL(18,2))`, `CAST(1 AS SMALLINT)`).
fn integer_literal_fits(expr: &Expr, target_sql: &ast::DataType, target: &RockyType) -> bool {
    match expr {
        Expr::Nested(inner) => integer_literal_fits(inner, target_sql, target),
        Expr::Value(val) => {
            let ast::Value::Number(text, _) = &val.value else {
                return false;
            };
            let Ok(value) = text.parse::<i128>() else {
                return false;
            };
            let in_range = |min: i128, max: i128| (min..=max).contains(&value);
            match target_sql {
                ast::DataType::TinyInt(_) => in_range(i8::MIN.into(), i8::MAX.into()),
                ast::DataType::SmallInt(_) => in_range(i16::MIN.into(), i16::MAX.into()),
                ast::DataType::Int(_) | ast::DataType::Integer(_) | ast::DataType::MediumInt(_) => {
                    in_range(i32::MIN.into(), i32::MAX.into())
                }
                ast::DataType::BigInt(_) => in_range(i64::MIN.into(), i64::MAX.into()),
                _ => match target {
                    RockyType::Decimal { precision, scale } => {
                        let integer_digits = if value == 0 {
                            0
                        } else {
                            value.unsigned_abs().to_string().len()
                        };
                        integer_digits + usize::from(*scale) <= usize::from(*precision)
                    }
                    _ => false,
                },
            }
        }
        _ => false,
    }
}

/// The `(precision, scale)` a `DECIMAL(p)` / `DECIMAL(p, s)` target states,
/// or `None` for a bare `DECIMAL` or digits outside `1 <= p <= 38`,
/// `0 <= s <= p`. `DECIMAL(p)` is `DECIMAL(p, 0)` by the SQL standard.
fn decimal_digits(info: &ast::ExactNumberInfo) -> Option<(u8, u8)> {
    let (precision, scale) = match info {
        ast::ExactNumberInfo::PrecisionAndScale(p, s) => (*p, *s),
        ast::ExactNumberInfo::Precision(p) => (*p, 0),
        ast::ExactNumberInfo::None => return None,
    };
    if !(1..=38).contains(&precision) || !(0..=i128::from(precision)).contains(&i128::from(scale)) {
        return None;
    }
    Some((u8::try_from(precision).ok()?, u8::try_from(scale).ok()?))
}

/// The type of a `CAST` to `dt` on the warehouses of `target` (#2333).
///
/// - A name that means the same on every warehouse
///   ([`data_type_is_warehouse_independent`]) has that type.
/// - Any other name is typed per warehouse ([`dialect_cast_type`]). It has a
///   type only when every target warehouse is known and they all agree.
/// - With no known target it stays [`RockyType::Unknown`], the same answer a
///   cast over an unknown input gives (#2334): a wrong concrete type would
///   fail a correct contract with `E011`.
fn cast_target_type(dt: &ast::DataType, target: &OperandTarget) -> RockyType {
    if data_type_is_warehouse_independent(dt) {
        return sql_type_to_rocky(dt);
    }
    let mut types = target
        .known_dialects()
        .iter()
        .map(|dialect| dialect_cast_type(dt, *dialect));
    let Some(first) = types.next() else {
        return RockyType::Unknown;
    };
    if types.all(|ty| ty == first) {
        first
    } else {
        RockyType::Unknown
    }
}

/// The type a `CAST` to `dt` produces on `dialect`, for the names whose
/// meaning differs between warehouses. `Unknown` where the warehouse has no
/// such type or Rocky does not know its width.
///
/// - Integers: Snowflake's `TINYINT` … `BIGINT` are all `NUMBER(38,0)`, which
///   Rocky reads as `Decimal(38,0)` (`rocky-snowflake/src/loader.rs`).
///   BigQuery's are all `INT64`. PostgreSQL and Redshift have no `TINYINT`.
///   Elsewhere `BIGINT` is 64-bit and the narrower names are `Int32`, the
///   width Rocky gives a `TINYINT` / `SMALLINT` column too.
/// - `REAL` is 32-bit except on Snowflake, where every float is 64-bit.
///   BigQuery has only `FLOAT64`.
/// - `FLOAT` is 32-bit on DuckDB and Databricks, 64-bit on Snowflake,
///   PostgreSQL, Redshift and SQL Server. `FLOAT(p)` is 32-bit for
///   `p <= 24` and 64-bit for `25 <= p <= 53` on PostgreSQL and SQL Server.
///   BigQuery and Trino have no `FLOAT`.
/// - A bare `TIMESTAMP` on Snowflake is `TIMESTAMP_NTZ`, `_LTZ` or `_TZ` by
///   the session's `TIMESTAMP_TYPE_MAPPING`, so it is not known. On SQL
///   Server `TIMESTAMP` is a row version, not a time.
fn dialect_cast_type(dt: &ast::DataType, dialect: OperandDialect) -> RockyType {
    use OperandDialect as D;
    let integer = |wide: bool| match dialect {
        D::Snowflake => RockyType::Decimal {
            precision: 38,
            scale: 0,
        },
        D::BigQuery => RockyType::Int64,
        D::DuckDb | D::Databricks | D::Trino | D::SqlServer | D::Postgres | D::Redshift => {
            if wide {
                RockyType::Int64
            } else {
                RockyType::Int32
            }
        }
    };
    match dt {
        ast::DataType::TinyInt(_) => match dialect {
            D::Postgres | D::Redshift => RockyType::Unknown,
            D::DuckDb | D::Snowflake | D::Databricks | D::BigQuery | D::Trino | D::SqlServer => {
                integer(false)
            }
        },
        ast::DataType::SmallInt(_) | ast::DataType::Int(_) | ast::DataType::Integer(_) => {
            integer(false)
        }
        ast::DataType::BigInt(_) => integer(true),
        ast::DataType::Real => match dialect {
            D::Snowflake => RockyType::Float64,
            D::BigQuery => RockyType::Unknown,
            D::DuckDb | D::Databricks | D::Trino | D::SqlServer | D::Postgres | D::Redshift => {
                RockyType::Float32
            }
        },
        ast::DataType::Float(ast::ExactNumberInfo::None) => match dialect {
            D::DuckDb | D::Databricks => RockyType::Float32,
            D::Snowflake | D::Postgres | D::Redshift | D::SqlServer => RockyType::Float64,
            D::BigQuery | D::Trino => RockyType::Unknown,
        },
        ast::DataType::Float(ast::ExactNumberInfo::Precision(p)) => match dialect {
            D::Postgres | D::SqlServer => match p {
                1..=24 => RockyType::Float32,
                25..=53 => RockyType::Float64,
                _ => RockyType::Unknown,
            },
            D::DuckDb | D::Snowflake | D::Databricks | D::BigQuery | D::Trino | D::Redshift => {
                RockyType::Unknown
            }
        },
        ast::DataType::Timestamp(_, _) => match dialect {
            D::Snowflake | D::SqlServer => RockyType::Unknown,
            D::DuckDb | D::Databricks | D::BigQuery | D::Trino | D::Postgres | D::Redshift => {
                RockyType::Timestamp
            }
        },
        // `MEDIUMINT` is MySQL's; no warehouse here has it.
        ast::DataType::MediumInt(_)
        | ast::DataType::Float(ast::ExactNumberInfo::PrecisionAndScale(_, _)) => RockyType::Unknown,
        _ => sql_type_to_rocky(dt),
    }
}

/// Convert an sqlparser DataType to RockyType.
///
/// This is the reading with no warehouse in view. A `CAST` target goes
/// through [`cast_target_type`] instead, which only uses this for names that
/// mean the same everywhere or once the warehouse is known.
fn sql_type_to_rocky(dt: &ast::DataType) -> RockyType {
    match dt {
        ast::DataType::Boolean => RockyType::Boolean,
        ast::DataType::TinyInt(_)
        | ast::DataType::SmallInt(_)
        | ast::DataType::Int(_)
        | ast::DataType::Integer(_)
        | ast::DataType::MediumInt(_) => RockyType::Int32,
        ast::DataType::BigInt(_) => RockyType::Int64,
        ast::DataType::Float(_) | ast::DataType::Real => RockyType::Float32,
        ast::DataType::Double(_) | ast::DataType::DoublePrecision | ast::DataType::Float64 => {
            RockyType::Float64
        }
        ast::DataType::Decimal(info) | ast::DataType::Numeric(info) => match info {
            // Out-of-range digits (`NUMERIC(300, 0)`) are not a type Rocky
            // can name; narrowing them with `as u8` wrapped to a wrong one.
            ast::ExactNumberInfo::PrecisionAndScale(_, _) | ast::ExactNumberInfo::Precision(_) => {
                match decimal_digits(info) {
                    Some((precision, scale)) => RockyType::Decimal { precision, scale },
                    None => RockyType::Unknown,
                }
            }
            // A bare `DECIMAL` / `NUMERIC` names no digits: its precision
            // and scale differ by warehouse (DuckDB `DECIMAL(18,3)`,
            // Databricks `DECIMAL(10,0)`, Snowflake `NUMBER(38,0)`), so it is
            // a decimal whose digits Rocky does not claim (#2398). Guessing
            // (38,0) here is what made a CAST able to manufacture a passing
            // contract check (#1721); `DecimalUnsized` passes only a bare
            // `Decimal` contract and leaves `Decimal(p,s)` unchecked.
            //
            // This reading is for SQL type names in the model's SELECT.
            // `warehouse_type_to_rocky` still reads the bare string as
            // `Unknown` (#1646): it also reads the type a person wrote in a
            // `.contract.toml`, where a bare `DECIMAL` is a different claim.
            //
            // `Precision(p)` above is NOT a guess: SQL defines DECIMAL(p) as
            // DECIMAL(p, 0), so the scale is stated by the standard rather
            // than invented here.
            ast::ExactNumberInfo::None => RockyType::DecimalUnsized { scale: None },
        },
        ast::DataType::Varchar(_)
        | ast::DataType::Char(_)
        | ast::DataType::Text
        | ast::DataType::String(_) => RockyType::String,
        ast::DataType::Binary(_) | ast::DataType::Varbinary(_) | ast::DataType::Blob(_) => {
            RockyType::Binary
        }
        ast::DataType::Date => RockyType::Date,
        ast::DataType::Timestamp(_, _) => RockyType::Timestamp,
        _ => {
            // Try the string-based mapper as fallback
            let type_str = format!("{dt}");
            default_type_mapper(&type_str)
        }
    }
}

/// The first unnamed argument of a function call, if any.
fn first_arg(func: &ast::Function) -> Option<&Expr> {
    match &func.args {
        ast::FunctionArguments::List(arg_list) => match arg_list.args.first() {
            Some(ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(expr))) => Some(expr),
            _ => None,
        },
        _ => None,
    }
}

/// Get the type of the first argument to a function.
fn first_arg_type(func: &ast::Function, scope: &TypeScope) -> RockyType {
    match &func.args {
        ast::FunctionArguments::List(arg_list) => {
            if let Some(ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(expr))) =
                arg_list.args.first()
            {
                infer_expr_type(expr, scope).0
            } else {
                RockyType::Unknown
            }
        }
        _ => RockyType::Unknown,
    }
}

/// Get all argument types for a function.
fn all_arg_types(func: &ast::Function, scope: &TypeScope) -> Vec<(RockyType, bool)> {
    match &func.args {
        ast::FunctionArguments::List(arg_list) => arg_list
            .args
            .iter()
            .filter_map(|arg| {
                if let ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(expr)) = arg {
                    Some(infer_expr_type(expr, scope))
                } else {
                    None
                }
            })
            .collect(),
        _ => Vec::new(),
    }
}

/// Validate that PARTITION BY and ORDER BY columns in a window spec exist in scope.
///
/// Returns resolved column types for the partition/order expressions.
/// Does not emit diagnostics directly — this is a best-effort validation
/// that ensures window columns resolve to known types.
fn validate_window_columns(spec: &ast::WindowSpec, scope: &TypeScope) -> Vec<(String, RockyType)> {
    let mut resolved = Vec::new();

    for expr in &spec.partition_by {
        let (ty, _) = infer_expr_type(expr, scope);
        let name = match expr {
            Expr::Identifier(ident) => ident.value.clone(),
            Expr::CompoundIdentifier(parts) => parts
                .iter()
                .map(|p| &p.value)
                .cloned()
                .collect::<Vec<_>>()
                .join("."),
            _ => format!("{expr}"),
        };
        resolved.push((name, ty));
    }

    for order_expr in &spec.order_by {
        let (ty, _) = infer_expr_type(&order_expr.expr, scope);
        let name = match &order_expr.expr {
            Expr::Identifier(ident) => ident.value.clone(),
            Expr::CompoundIdentifier(parts) => parts
                .iter()
                .map(|p| &p.value)
                .cloned()
                .collect::<Vec<_>>()
                .join("."),
            _ => format!("{}", order_expr.expr),
        };
        resolved.push((name, ty));
    }

    resolved
}

/// Parse SQL and infer types for SELECT items using expression-level inference.
///
/// This is called by the compile pipeline to type-check model SQL directly.
pub fn infer_select_types(
    sql: &str,
    scope: &HashMap<String, Vec<TypedColumn>>,
    _model_name: &str,
) -> Result<Vec<TypedColumn>, String> {
    infer_select_types_with_lookup(
        sql,
        &|name| {
            scope
                .get(name)
                .or_else(|| scope.get(name.rsplit('.').next().unwrap_or(name)))
                .map(Vec::as_slice)
        },
        &OperandTarget::Unconfigured,
    )
    .map(|inferred| inferred.columns)
}

#[derive(Default)]
pub(crate) struct SelectInference {
    pub(crate) columns: Vec<TypedColumn>,
    // Projection indexes keep metadata aligned with duplicate wildcard names.
    /// Outputs whose inferred type comes straight from the SQL — see
    /// [`has_exact_type`].
    exact_type_outputs: HashSet<usize>,
    /// Outputs whose type is a guess for a query that reads this one as a
    /// relation (a CTE or derived table): an expression that is not exact,
    /// or a `*` column that was not exact where it came from. An outer
    /// expression over such a column is not exact either (#2320).
    relation_inexact: HashSet<usize>,
    /// Outputs that are a `COUNT(...)` call.
    count_outputs: HashSet<usize>,
    /// Outputs whose projection is itself a cast (`CAST`, `TRY_CAST`,
    /// `SAFE_CAST`, `::`), looking through parentheses. Such an output has
    /// the cast's target type whatever its input.
    cast_outputs: HashSet<usize>,
    /// Outputs whose projection is itself a `COALESCE(...)` call, looking
    /// through parentheses. Such an output's nullable bit is exact: it is
    /// NULL only when every argument is (#2553).
    coalesce_outputs: HashSet<usize>,
    /// Outputs whose inferred non-null answer is exact, though their type
    /// may not be: a grouped `SUM` ([`grouped_sum_is_never_null`]) or
    /// arithmetic over typed numbers ([`is_exact_null_arithmetic`]). The
    /// merge takes a non-null answer for these whatever the lineage edge
    /// says (#2658).
    exact_null_outputs: HashSet<usize>,
    /// Outputs with no alias whose name Rocky made up from the expression
    /// (`count` for `COUNT(*)`, `?column?`). The warehouse names them its
    /// own way, so such a name says nothing about a real column of that
    /// name.
    synthesized_names: HashSet<usize>,
    /// Outputs whose projection is a quoted string literal (`'2024-01-01'`),
    /// looking through parentheses. A warehouse casts such a branch of a set
    /// operation to the other branches' type, so `W072` does not judge it.
    string_literal_outputs: HashSet<usize>,
    /// The query is a `UNION` / `INTERSECT` / `EXCEPT`: its columns combine
    /// every branch, while lineage reads only the first (#2303).
    set_operation: bool,
    /// For a set operation, one entry per output column: every branch's
    /// type, so the next combine unifies the whole set at once (ADR-TYPES
    /// §3, line 184). Empty for a query that is not a set operation.
    set_branches: Vec<SetBranches>,
}

/// The branches of one set-operation column, see
/// [`SelectInference::set_branches`].
#[derive(Debug, Clone)]
struct SetBranches {
    /// The type of each branch, in order.
    types: Vec<RockyType>,
    /// For each branch, in the same order: whether it is a quoted string
    /// literal.
    literals: Vec<bool>,
    /// Whether any branch is nullable, before the over-cap bit is added.
    nullable: bool,
}

impl SelectInference {
    fn push_expression(&mut self, name: String, expr: &Expr, scope: &TypeScope) {
        let (data_type, nullable) = infer_expr_type(expr, scope);
        let function = function_name(expr);
        // `SUM` of a DECIMAL is `DecimalUnsized` and `AVG` of one is
        // `Unknown` ([`infer_aggregation_type`]), so neither claims the
        // input's digits and both may be exact (#2356).
        if has_exact_type(expr, scope) {
            self.exact_type_outputs.insert(self.columns.len());
        } else {
            self.relation_inexact.insert(self.columns.len());
        }
        if function.as_deref() == Some("COUNT") {
            self.count_outputs.insert(self.columns.len());
        }
        if function_call(expr).is_some_and(is_coalesce_call) {
            self.coalesce_outputs.insert(self.columns.len());
        }
        // `SUM` is non-null in inference only by the grouped rule.
        if !nullable
            && (function.as_deref() == Some("SUM") || is_exact_null_arithmetic(expr, scope))
        {
            self.exact_null_outputs.insert(self.columns.len());
        }
        // The cast's type was read for the model's warehouses
        // ([`cast_target_type`]): a name whose meaning differs between them
        // is `Unknown` unless they are known, so the merge takes nothing
        // from it.
        if is_cast_expr(expr) {
            self.cast_outputs.insert(self.columns.len());
        }
        if is_string_literal(expr) {
            self.string_literal_outputs.insert(self.columns.len());
        }

        self.columns.push(TypedColumn {
            name,
            data_type,
            nullable,
        });
    }
}

/// Whether the cast target `dt` means the same thing on every warehouse
/// Rocky targets, so it has a type when the warehouse is not known.
///
/// The list: BOOLEAN; DOUBLE / DOUBLE PRECISION / FLOAT64 (every warehouse
/// that accepts one of these spellings means a 64-bit float; BigQuery has no
/// `DOUBLE` and rejects it); DECIMAL / NUMERIC with `1 <= p <= 38` and
/// `0 <= s <= p`, and a bare DECIMAL / NUMERIC, typed as a decimal of unknown
/// digits; VARCHAR, CHAR, TEXT, STRING; BINARY, VARBINARY, BLOB; DATE.
///
/// Snowflake's `FLOAT` is 64-bit, its `INTEGER` and `BIGINT` are
/// `NUMBER(38,0)`, PostgreSQL's `FLOAT` is `DOUBLE PRECISION`, and Snowflake's
/// bare `TIMESTAMP` follows a session parameter. Those names, and any name
/// not listed here, are typed only for a known warehouse
/// ([`dialect_cast_type`]).
fn data_type_is_warehouse_independent(dt: &ast::DataType) -> bool {
    match dt {
        // A bare `DECIMAL` is a decimal on every warehouse; only its digits
        // differ, and its type (`DecimalUnsized`) claims none (#2398).
        ast::DataType::Decimal(info) | ast::DataType::Numeric(info) => {
            matches!(info, ast::ExactNumberInfo::None) || decimal_digits(info).is_some()
        }
        _ => matches!(
            dt,
            ast::DataType::Boolean
                | ast::DataType::Double(_)
                | ast::DataType::DoublePrecision
                | ast::DataType::Float64
                | ast::DataType::Varchar(_)
                | ast::DataType::Char(_)
                | ast::DataType::Text
                | ast::DataType::String(_)
                | ast::DataType::Binary(_)
                | ast::DataType::Varbinary(_)
                | ast::DataType::Blob(_)
                | ast::DataType::Date
        ),
    }
}

/// The function `expr` calls, looking through parentheses.
fn function_call(expr: &Expr) -> Option<&ast::Function> {
    match expr {
        Expr::Nested(inner) => function_call(inner),
        Expr::Function(func) => Some(func),
        _ => None,
    }
}

/// Whether `expr` is a cast, looking through parentheses.
fn is_cast_expr(expr: &Expr) -> bool {
    match expr {
        Expr::Nested(inner) => is_cast_expr(inner),
        Expr::Cast { .. } => true,
        _ => false,
    }
}

/// The upper-cased name of the function `expr` calls, looking through
/// parentheses.
fn function_name(expr: &Expr) -> Option<String> {
    match expr {
        Expr::Nested(inner) => function_name(inner),
        Expr::Function(func) => Some(func.name.to_string().to_uppercase()),
        _ => None,
    }
}

/// Whether `func` is called with exactly one argument.
fn has_one_argument(func: &ast::Function) -> bool {
    matches!(&func.args, ast::FunctionArguments::List(list) if list.args.len() == 1)
}

/// Whether [`infer_expr_type`] reads this expression's type from the SQL
/// itself rather than from a guess: a column (of a CTE or derived table,
/// only when the expression that built it is exact — #2320), a cast (its
/// target), `COUNT`, `SUM` / `MIN` / `MAX` / `AVG` over one of these, or a
/// `CASE` / `COALESCE` whose branches agree (see [`branches_agree`]).
///
/// Anything else — a scalar function whose result width is dialect-dependent
/// (`LENGTH`), a numeric literal, `COALESCE` over a literal that changes the
/// type — is not exact, so a nested expression built from it stays `Unknown`
/// (#2295).
fn has_exact_type(expr: &Expr, scope: &TypeScope) -> bool {
    match expr {
        // A column of a CTE or derived table is exact only when the
        // expression that built it is (#2320).
        Expr::Identifier(ident) => scope.is_exact(&ident.value),
        Expr::CompoundIdentifier(parts) if parts.len() >= 2 => {
            scope.is_exact_qualified(&parts[parts.len() - 2], &parts[parts.len() - 1].value)
        }
        Expr::CompoundIdentifier(_) | Expr::Cast { .. } => true,
        Expr::Nested(inner) => has_exact_type(inner, scope),
        // DuckDB's `/` takes its type from the operand categories alone, so
        // it is exact when they are ([`duckdb_division_type`]).
        Expr::BinaryOp {
            left,
            op: ast::BinaryOperator::Divide,
            right,
        } => {
            division_operand_is_exact(left, scope)
                && division_operand_is_exact(right, scope)
                && duckdb_division_type(
                    &infer_expr_type(left, scope).0,
                    &infer_expr_type(right, scope).0,
                    &scope.target,
                ) != RockyType::Unknown
        }
        Expr::Function(func) => match func.name.to_string().to_uppercase().as_str() {
            "COUNT" => true,
            // A case change of a string is a string on every warehouse. Only
            // over one argument that is exactly a string: a binary argument
            // is cast, refused or kept binary depending on the warehouse.
            "UPPER" | "LOWER" if func.over.is_none() && func.filter.is_none() => match &func.args {
                ast::FunctionArguments::List(list)
                    if list.args.len() == 1
                        && list.duplicate_treatment.is_none()
                        && list.clauses.is_empty() =>
                {
                    matches!(
                        list.args.first(),
                        Some(ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(arg)))
                            if has_exact_type(arg, scope)
                                && infer_expr_type(arg, scope).0 == RockyType::String
                    )
                }
                _ => false,
            },
            "SUM" | "MIN" | "MAX" => match &func.args {
                ast::FunctionArguments::List(list) => matches!(
                    list.args.first(),
                    Some(ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(arg)))
                        if has_exact_type(arg, scope)
                ),
                _ => false,
            },
            // `AVG` over an argument of unknown type is typed `Float64` only
            // so a contract on it is still checked; that is a guess, not a
            // type read from the SQL. A cast to a type Rocky does not model
            // (`AVG(CAST(x AS INTERVAL))`) is exact but `Unknown`, so `AVG`
            // is exact only over an argument whose type is known (#2578).
            "AVG" => match &func.args {
                ast::FunctionArguments::List(list) => matches!(
                    list.args.first(),
                    Some(ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(arg)))
                        if has_exact_type(arg, scope)
                            && infer_expr_type(arg, scope).0 != RockyType::Unknown
                ),
                _ => false,
            },
            // `NULLIF(x, y)` returns `x` or NULL. PostgreSQL, Redshift and
            // BigQuery may promote it to the common type of `x` and `y`
            // (`NULLIF(int_col, 0.5)` is numeric), so it has the type of `x`
            // only when `y` cannot widen it: the same rule as a `COALESCE`
            // branch (an integer literal, `NULL`, or a value of `x`'s type).
            "NULLIF" if func.over.is_none() && func.filter.is_none() => match &func.args {
                ast::FunctionArguments::List(list)
                    if list.args.len() == 2
                        && list.duplicate_treatment.is_none()
                        && list.clauses.is_empty() =>
                {
                    let mut args = Vec::with_capacity(2);
                    for arg in &list.args {
                        let ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(arg)) = arg else {
                            return false;
                        };
                        args.push(arg);
                    }
                    has_exact_type(args[0], scope)
                        && branches_agree(&args, &infer_expr_type(expr, scope).0, scope)
                }
                _ => false,
            },
            "COALESCE" | "IFNULL" | "NVL"
                if func.over.is_none() && func.filter.is_none() && is_coalesce_call(func) =>
            {
                match &func.args {
                    ast::FunctionArguments::List(list)
                        if list.duplicate_treatment.is_none() && list.clauses.is_empty() =>
                    {
                        let mut branches = Vec::with_capacity(list.args.len());
                        for arg in &list.args {
                            let ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(arg)) = arg
                            else {
                                return false;
                            };
                            branches.push(arg);
                        }
                        branches_agree(&branches, &infer_expr_type(expr, scope).0, scope)
                    }
                    _ => false,
                }
            }
            _ => false,
        },
        // Simple `CASE x WHEN ...` and searched `CASE WHEN ...`: the type
        // comes from the results only.
        Expr::Case {
            conditions,
            else_result,
            ..
        } => {
            let branches: Vec<&Expr> = conditions
                .iter()
                .map(|when| &when.result)
                .chain(else_result.as_deref())
                .collect();
            branches_agree(&branches, &infer_expr_type(expr, scope).0, scope)
        }
        _ => false,
    }
}

/// Whether the branches of a `CASE` or `COALESCE` fix its type `result`:
/// every branch is exact (see [`has_exact_type`]), a text or boolean literal,
/// an integer literal that fits in 64 bits, or `NULL`; at least one branch is neither `NULL` nor a
/// number; and every branch that is neither infers to `result` exactly.
///
/// An integer literal takes its type from the context in DuckDB
/// (`COALESCE(int_col, 0)` is `INTEGER`), so Rocky's `BIGINT` for it is a
/// guess. It is accepted only because the other branches must already infer
/// to `result`: if the literal had widened the type, they would not.
fn branches_agree(branches: &[&Expr], result: &RockyType, scope: &TypeScope) -> bool {
    if *result == RockyType::Unknown {
        return false;
    }
    let mut typed_branch = false;
    for branch in branches {
        let branch = strip_nested(branch);
        if let Expr::Value(value) = branch {
            match &value.value {
                ast::Value::Null => continue,
                // Only a literal that fits in a `BIGINT`: a larger one is a
                // `DECIMAL(38,0)` on Databricks and Spark, not an integer
                // (#2658 red team).
                ast::Value::Number(text, _)
                    if text.bytes().all(|b| b.is_ascii_digit()) && text.parse::<i64>().is_ok() =>
                {
                    continue;
                }
                // A double-quoted value is an identifier in DuckDB and
                // PostgreSQL, so it is not a text literal here.
                ast::Value::SingleQuotedString(_) | ast::Value::Boolean(_) => {}
                _ => return false,
            }
        } else if !has_exact_type(branch, scope) {
            return false;
        }
        let branch_type = infer_expr_type(branch, scope).0;
        // A decimal branch agrees with a decimal result whose precision is
        // unknown: `COALESCE(SUM(d), CAST(0 AS DECIMAL(10,2)))` is a decimal,
        // and `DecimalUnsized` claims no precision for it (#2356). The
        // result's scale is already one every branch shares, or `None`
        // (`common_supertype`, #2398).
        let decimal_into_unsized =
            matches!(result, RockyType::DecimalUnsized { .. }) && branch_type.is_decimal();
        if branch_type != *result && !decimal_into_unsized {
            return false;
        }
        typed_branch = true;
    }
    typed_branch
}

fn strip_nested(expr: &Expr) -> &Expr {
    match expr {
        Expr::Nested(inner) => strip_nested(inner),
        other => other,
    }
}

/// The columns of one relation a query reads: a table, a model, a CTE.
#[derive(Clone, Copy)]
pub(crate) struct RelationRef<'a> {
    pub(crate) columns: &'a [TypedColumn],
    /// Positions in `columns` whose type is a guess (a CTE column built
    /// from an expression that is not exact). `None`: every column is exact,
    /// as for a table or a model.
    pub(crate) inexact: Option<&'a HashSet<usize>>,
}

impl<'a> From<&'a [TypedColumn]> for RelationRef<'a> {
    fn from(columns: &'a [TypedColumn]) -> Self {
        Self {
            columns,
            inexact: None,
        }
    }
}

/// What expression inference reads besides the SQL: the relations in scope
/// and the warehouses the SQL runs on.
#[derive(Clone, Copy)]
pub(crate) struct InferEnv<'e, 'a> {
    pub(crate) lookup: &'e dyn Fn(&str) -> Option<RelationRef<'a>>,
    pub(crate) target: &'e OperandTarget,
    /// What inference met on the way, whether or not it can answer.
    pub(crate) notes: Option<&'e InferNotes>,
}

/// What inference tells its caller beside the columns ([`InferEnv::notes`]).
#[derive(Default)]
pub(crate) struct InferNotes {
    /// Set when some relation or join repeats a name and has a real column
    /// DuckDB may rename a later one to ([`WrittenNames::has_real_rename`]).
    real_rename: Cell<bool>,
    /// The `USING` and `NATURAL` keys that have no one type (#3278).
    untyped_keys: RefCell<HashSet<CiKey<'static>>>,
}

fn infer_select_types_with_lookup<'a>(
    sql: &str,
    lookup: &dyn Fn(&str) -> Option<&'a [TypedColumn]>,
    target: &OperandTarget,
) -> Result<SelectInference, String> {
    infer_select_types_noting(sql, lookup, target, &InferNotes::default())
}

/// [`infer_select_types_with_lookup`], which also fills `notes` (see
/// [`InferEnv::notes`]), whether or not it can answer.
fn infer_select_types_noting<'a>(
    sql: &str,
    lookup: &dyn Fn(&str) -> Option<&'a [TypedColumn]>,
    target: &OperandTarget,
    notes: &InferNotes,
) -> Result<SelectInference, String> {
    let stmts = target
        .parse_dialect()
        .parse(sql)
        .map_err(|e| e.to_string())?;
    let Statement::Query(query) = stmts.first().ok_or("empty SQL")? else {
        return Err("only SELECT statements supported".to_string());
    };
    let relation = |name: &str| lookup(name).map(RelationRef::from);
    infer_query_types(
        query,
        InferEnv {
            lookup: &relation,
            target,
            notes: Some(notes),
        },
    )
}

pub(crate) fn infer_query_types(
    query: &ast::Query,
    env: InferEnv<'_, '_>,
) -> Result<SelectInference, String> {
    // Each CTE keeps which of its columns are exact, so an outer expression
    // over one is exact only when the CTE's expression is (#2320).
    let mut ctes: WithNames<(Vec<TypedColumn>, HashSet<usize>)> =
        WithNames::new(env.target.parse_dialect().with_names);
    if let Some(with) = &query.with {
        for cte in &with.cte_tables {
            let inferred = {
                let lookup = |name: &str| relation_in_scope(&ctes, env.lookup, name);
                // A CTE Rocky cannot infer fails the query: lineage may still
                // list its columns (through `*`), and inference would then
                // have nothing to check them against.
                infer_query_types(
                    &cte.query,
                    InferEnv {
                        lookup: &lookup,
                        ..env
                    },
                )?
            };
            let mut columns = inferred.columns;
            rename_relation_columns(&mut columns, &cte.alias);
            ctes.insert(&cte.alias.name, (columns, inferred.relation_inexact));
        }
    }
    let lookup = |name: &str| relation_in_scope(&ctes, env.lookup, name);
    infer_set_expr_types(
        query.body.as_ref(),
        InferEnv {
            lookup: &lookup,
            ..env
        },
    )
}

/// The relation a read of `name` reaches: one of `ctes`, or what `outer`
/// finds. `None` when Rocky cannot tell which (#2696).
fn relation_in_scope<'c, 'o: 'c>(
    ctes: &'c WithNames<(Vec<TypedColumn>, HashSet<usize>)>,
    outer: &dyn Fn(&str) -> Option<RelationRef<'o>>,
    name: &str,
) -> Option<RelationRef<'c>> {
    ctes.resolve(
        name,
        |(columns, inexact)| RelationRef {
            columns,
            inexact: Some(inexact),
        },
        || outer(name),
    )
}

/// Infer the output columns of one query body: a `SELECT`, a parenthesised
/// query, or a set operation over bodies (#2303).
fn infer_set_expr_types(body: &SetExpr, env: InferEnv<'_, '_>) -> Result<SelectInference, String> {
    match body {
        SetExpr::Select(select) => infer_select_types_in_scope(select, env),
        SetExpr::Query(query) => infer_query_types(query, env),
        // `UNION BY NAME` pairs columns by name and pads a column one side
        // lacks with NULL, so the by-position combine below would pair the
        // wrong columns. Rocky does not read it.
        SetExpr::SetOperation {
            set_quantifier:
                ast::SetQuantifier::ByName
                | ast::SetQuantifier::AllByName
                | ast::SetQuantifier::DistinctByName,
            ..
        } => Err("set operation by name".to_string()),
        SetExpr::SetOperation { left, right, .. } => {
            let left = infer_set_expr_types(left, env)?;
            let right = infer_set_expr_types(right, env)?;
            combine_set_operation(left, &right)
        }
        _ => Err("unsupported query form".to_string()),
    }
}

/// Combine the two branches of `UNION` / `INTERSECT` / `EXCEPT` column by
/// position (#2303). Names come from the left branch.
///
/// - **Nullable** when any branch is nullable, or when the branch set is
///   over the decimal cap. `INTERSECT` and `EXCEPT` could be tighter, but
///   "any branch" is always sound.
/// - **Type** is [`common_supertype_of`] over every branch so far, `Unknown`
///   when a branch is `Unknown` or the types have none. A nested set
///   operation passes its branches up in [`SelectInference::set_branches`],
///   so the result does not depend on branch order or grouping.
/// - A type is *exact* only when both branches are exact and agree, since a
///   widened result (`INT` with `BIGINT`) or a literal branch is a guess.
///
/// A different column count is an `Err`: the position pairing is not defined.
fn combine_set_operation(
    mut left: SelectInference,
    right: &SelectInference,
) -> Result<SelectInference, String> {
    if left.columns.len() != right.columns.len() {
        return Err("set operation branches differ in column count".to_string());
    }
    let mut exact_type_outputs = HashSet::new();
    let mut relation_inexact = HashSet::new();
    let mut count_outputs = HashSet::new();
    let mut set_branches = Vec::with_capacity(left.columns.len());
    for (index, (l, r)) in left.columns.iter_mut().zip(&right.columns).enumerate() {
        let both_exact =
            left.exact_type_outputs.contains(&index) && right.exact_type_outputs.contains(&index);
        let same_type = l.data_type == r.data_type;
        // Unify every branch so far as one set, not the two sides' results:
        // a side that is already `Unknown` has lost its branches' digits.
        // A set over 38 digits is `Unknown` and nullable (ADR-TYPES §1):
        // the warehouse casts every branch to one type, and a value that
        // does not fit can overflow to NULL with ANSI mode off.
        let mut branches = set_branches_of(
            &left.set_branches,
            index,
            l,
            left.string_literal_outputs.contains(&index),
        );
        let right_branches = set_branches_of(
            &right.set_branches,
            index,
            r,
            right.string_literal_outputs.contains(&index),
        );
        branches.types.extend(right_branches.types);
        branches.literals.extend(right_branches.literals);
        branches.nullable |= right_branches.nullable;
        let inferred = common_supertype_of(&branches.types);
        let data_type = inferred.ty;
        if both_exact && same_type && data_type != RockyType::Unknown {
            exact_type_outputs.insert(index);
        }
        if left.relation_inexact.contains(&index)
            || right.relation_inexact.contains(&index)
            || !same_type
        {
            relation_inexact.insert(index);
        }
        if left.count_outputs.contains(&index) && right.count_outputs.contains(&index) {
            count_outputs.insert(index);
        }
        l.data_type = data_type;
        // Set, not `|=`: a side's own bit came from part of the set, and
        // only the whole set's bit is order-independent.
        l.nullable = branches.nullable || inferred.over_cap;
        set_branches.push(branches);
    }
    Ok(SelectInference {
        columns: left.columns,
        exact_type_outputs,
        relation_inexact,
        count_outputs,
        // A combined column's type is a supertype across branches, not a
        // single cast target.
        cast_outputs: HashSet::new(),
        // A combined column may be NULL from any branch; the merge does not
        // narrow a set operation's nullability.
        coalesce_outputs: HashSet::new(),
        exact_null_outputs: HashSet::new(),
        synthesized_names: std::mem::take(&mut left.synthesized_names),
        // A combined column is not a literal; its branches keep their own
        // bit in `set_branches`.
        string_literal_outputs: HashSet::new(),
        set_operation: true,
        set_branches,
    })
}

/// The branches behind column `index` of one side of a set operation: the
/// side's own branches when it is a set operation, else the column alone.
/// `W072`: a column of a set operation whose branch types have no common
/// supertype (#2661), such as `INTEGER` with `VARCHAR`.
///
/// DuckDB casts such branches and runs the query; other warehouses may refuse
/// it or fail on a value at run time. So it is a warning on every dialect.
/// A branch of `Unknown` type leaves the column unchecked. A set of numeric
/// types is not reported: every warehouse has a numeric type for it, even
/// where [`common_supertype_of`] has none (a float with a decimal).
///
/// Every set operation in the model is checked: the query body, a CTE body, a
/// derived table and a subquery in an expression, at any depth (#2810). Each
/// is typed with the `WITH` names in scope where it sits. A reference to a
/// column of an outer query (a correlated subquery) is not resolved, so its
/// type is `Unknown` and it is not judged.
fn check_set_branch_types<'a>(
    model_name: &str,
    sql: &str,
    lookup: &dyn Fn(&str) -> Option<&'a [TypedColumn]>,
    target: &OperandTarget,
) -> Vec<Diagnostic> {
    let lower = sql.to_ascii_lowercase();
    if !["union", "intersect", "except", "minus"]
        .iter()
        .any(|op| lower.contains(op))
    {
        return Vec::new();
    }
    let Ok(statements) = target.parse_dialect().parse(sql) else {
        return Vec::new();
    };
    let Some(Statement::Query(query)) = statements.first() else {
        return Vec::new();
    };
    let relation = |name: &str| lookup(name).map(RelationRef::from);
    let env = InferEnv {
        lookup: &relation,
        target,
        notes: None,
    };
    let mut walk = SetBranchWalk {
        model_name,
        out: Vec::new(),
    };
    walk.query(query, env, None, true);
    walk.out
}

/// The walk behind [`check_set_branch_types`].
///
/// `place` says where a set operation sits, for the message: `None` is the
/// model's own query body. `report` is `false` below the root of a set
/// operation that was typed as a whole, so a nested branch list
/// (`a UNION (b UNION c)`) is reported once.
struct SetBranchWalk<'m> {
    model_name: &'m str,
    out: Vec<Diagnostic>,
}

impl SetBranchWalk<'_> {
    fn query(
        &mut self,
        query: &ast::Query,
        env: InferEnv<'_, '_>,
        place: Option<&str>,
        report: bool,
    ) {
        let mut ctes: WithNames<(Vec<TypedColumn>, HashSet<usize>)> =
            WithNames::new(env.target.parse_dialect().with_names);
        if let Some(with) = &query.with {
            for cte in &with.cte_tables {
                // A recursive CTE reads itself, not a table of the same name:
                // its own name holds no columns inside its body.
                if with.recursive {
                    ctes.insert(&cte.alias.name, (Vec::new(), HashSet::new()));
                }
                let (mut columns, inexact) = {
                    let lookup = |name: &str| relation_in_scope(&ctes, env.lookup, name);
                    let inner = InferEnv {
                        lookup: &lookup,
                        ..env
                    };
                    let place = format!("in CTE `{}`", cte.alias.name.value);
                    self.query(&cte.query, inner, Some(&place), true);
                    // A CTE Rocky cannot infer still hides a table of the same
                    // name: it holds no columns, so a read of it is `Unknown`.
                    infer_query_types(&cte.query, inner)
                        .map(|inferred| (inferred.columns, inferred.relation_inexact))
                        .unwrap_or_default()
                };
                rename_relation_columns(&mut columns, &cte.alias);
                ctes.insert(&cte.alias.name, (columns, inexact));
            }
        }
        let lookup = |name: &str| relation_in_scope(&ctes, env.lookup, name);
        let env = InferEnv {
            lookup: &lookup,
            ..env
        };
        self.body(&query.body, env, place, report);
        if let Some(order_by) = &query.order_by {
            self.subqueries(order_by, env);
        }
    }

    fn body(&mut self, body: &SetExpr, env: InferEnv<'_, '_>, place: Option<&str>, report: bool) {
        match body {
            SetExpr::SetOperation { left, right, .. } => {
                // A set Rocky cannot type as a whole (`BY NAME`, a `VALUES`
                // branch) may still hold one it can.
                let mut report_below = report;
                if report && let Ok(inferred) = infer_set_expr_types(body, env) {
                    self.judge(&inferred, place);
                    report_below = false;
                }
                self.body(left, env, place, report_below);
                self.body(right, env, place, report_below);
            }
            SetExpr::Query(query) => self.query(query, env, place, report),
            SetExpr::Select(select) => self.subqueries(&**select, env),
            other => self.subqueries(other, env),
        }
    }

    /// Check each outermost query inside `node`: a derived table or a
    /// subquery in an expression. Queries further down are reached by the
    /// recursion into those.
    fn subqueries(&mut self, node: &impl ast::Visit, env: InferEnv<'_, '_>) {
        struct Outermost<'w, 'm, 'e, 'a> {
            walk: &'w mut SetBranchWalk<'m>,
            env: InferEnv<'e, 'a>,
            depth: usize,
        }
        impl ast::Visitor for Outermost<'_, '_, '_, '_> {
            type Break = ();

            fn pre_visit_query(&mut self, query: &ast::Query) -> std::ops::ControlFlow<()> {
                if self.depth == 0 {
                    self.walk
                        .query(query, self.env, Some("in a subquery"), true);
                }
                self.depth += 1;
                std::ops::ControlFlow::Continue(())
            }

            fn post_visit_query(&mut self, _query: &ast::Query) -> std::ops::ControlFlow<()> {
                self.depth -= 1;
                std::ops::ControlFlow::Continue(())
            }
        }
        let _ = ast::Visit::visit(
            node,
            &mut Outermost {
                walk: self,
                env,
                depth: 0,
            },
        );
    }

    fn judge(&mut self, inferred: &SelectInference, place: Option<&str>) {
        for (column, branches) in inferred.columns.iter().zip(&inferred.set_branches) {
            // A quoted string literal branch with date, timestamp or string
            // branches is cast to their type by every warehouse: judge only
            // the rest. With any other type (`x UNION ALL 'N/A'`), it is a
            // string.
            let string_or_temporal = |t: &RockyType| {
                matches!(
                    t,
                    RockyType::String
                        | RockyType::Date
                        | RockyType::Timestamp
                        | RockyType::TimestampNtz
                )
            };
            let others_cast_a_literal = branches
                .types
                .iter()
                .zip(&branches.literals)
                .all(|(ty, literal)| *literal || string_or_temporal(ty));
            let judged: Vec<RockyType> = branches
                .types
                .iter()
                .zip(&branches.literals)
                .filter(|(_, literal)| !(others_cast_a_literal && **literal))
                .map(|(ty, _)| ty.clone())
                .collect();
            if !set_branch_types_conflict(&judged) {
                continue;
            }
            let types: Vec<String> = branches.types.iter().map(ToString::to_string).collect();
            let place = place.map(|p| format!(" {p}")).unwrap_or_default();
            self.out.push(Diagnostic::warning(
                W072,
                self.model_name,
                format!(
                    "the branches of this set operation{place} give column `{}` the types {}, \
                     which have no common type. DuckDB casts them; another warehouse \
                     may refuse the query or fail on a value. Cast the branches to one type",
                    column.name,
                    types.join(", ")
                ),
            ));
        }
    }
}

/// Whether a set-operation column's branch types have no common supertype,
/// with every branch typed and not all of them numeric.
///
/// Fewer than two branches (the rest were string literals) is not a
/// conflict. Also exempt: a set with a `VARIANT` branch, and a set whose
/// branches are all the same composite kind (`ARRAY`, `MAP`, `STRUCT`),
/// whose element types Rocky does not unify.
fn set_branch_types_conflict(types: &[RockyType]) -> bool {
    if types.len() < 2
        || types.contains(&RockyType::Unknown)
        || types.iter().all(RockyType::is_numeric)
        || types.contains(&RockyType::Variant)
    {
        return false;
    }
    if types.iter().all(|t| matches!(t, RockyType::Array(_)))
        || types.iter().all(|t| matches!(t, RockyType::Map(..)))
        || types.iter().all(|t| matches!(t, RockyType::Struct(_)))
    {
        return false;
    }
    let inferred = common_supertype_of(types);
    inferred.ty == RockyType::Unknown && !inferred.over_cap
}

fn set_branches_of(
    sides: &[SetBranches],
    index: usize,
    column: &TypedColumn,
    string_literal: bool,
) -> SetBranches {
    sides.get(index).cloned().unwrap_or_else(|| SetBranches {
        types: vec![column.data_type.clone()],
        literals: vec![string_literal],
        nullable: column.nullable,
    })
}

/// Whether `expr` is a quoted string literal, looking through parentheses.
fn is_string_literal(expr: &Expr) -> bool {
    match expr {
        Expr::Nested(inner) => is_string_literal(inner),
        Expr::Value(value) => matches!(
            value.value,
            sqlparser::ast::Value::SingleQuotedString(_)
                | sqlparser::ast::Value::DoubleQuotedString(_)
        ),
        _ => false,
    }
}

/// The type of a set-operation column whose lineage edge saw only the first
/// branch. Keep it when the combined type agrees; take the combined type when
/// it is exact; otherwise a branch changed it and the answer is `Unknown`.
fn set_operation_column_type(
    from_lineage: &RockyType,
    combined: &TypedColumn,
    exact_type: bool,
) -> RockyType {
    if *from_lineage == combined.data_type {
        from_lineage.clone()
    } else if exact_type {
        combined.data_type.clone()
    } else {
        RockyType::Unknown
    }
}

/// What one `*` item does to the columns it expands to: `EXCEPT` /
/// `EXCLUDE` drop a column, `REPLACE` recomputes it in place (#2618).
struct StarOptions<'q> {
    excluded: Vec<&'q str>,
    replaced: Vec<(&'q str, &'q Expr)>,
    /// Names `REPLACE` has already recomputed in this star.
    replaced_names: Vec<String>,
    /// Every target is DuckDB, whose reading of a repeated name is known.
    duckdb: bool,
    names: ColumnNames,
}

/// The error for a `*` over columns Rocky does not know all of. Any number of
/// them can be missing, so no later position is known (#3244).
const STAR_OVER_UNKNOWN_COLUMNS: &str = "star over a relation whose columns are not known";

/// The error for `EXCLUDE` or `REPLACE` on a name whose column Rocky cannot
/// tell.
const REPEATED_NAME_IN_STAR_OPTION: &str = "star option on a repeated column name not modelled";

impl<'q> StarOptions<'q> {
    /// The star's options, or an error for one inference does not read
    /// (`ILIKE`, `RENAME`, a star alias, a qualified `EXCLUDE` name). The
    /// error fails inference for the query, which then claims nothing.
    fn read(
        options: &'q ast::WildcardAdditionalOptions,
        target: &OperandTarget,
    ) -> Result<Self, String> {
        // Destructured so a new sqlparser option fails to compile here.
        let ast::WildcardAdditionalOptions {
            wildcard_token: _,
            opt_ilike,
            opt_exclude,
            opt_except,
            opt_replace,
            opt_rename,
            opt_alias,
        } = options;
        if opt_ilike.is_some() || opt_rename.is_some() || opt_alias.is_some() {
            return Err("star option not modelled".to_string());
        }
        let mut excluded = Vec::new();
        if let Some(exclude) = opt_exclude {
            let names = match exclude {
                ast::ExcludeSelectItem::Single(name) => std::slice::from_ref(name),
                ast::ExcludeSelectItem::Multiple(names) => names.as_slice(),
            };
            for name in names {
                match name.0.as_slice() {
                    [part] => match part.as_ident() {
                        Some(ident) => excluded.push(ident.value.as_str()),
                        None => return Err("star EXCLUDE name not modelled".to_string()),
                    },
                    _ => return Err("qualified star EXCLUDE name not modelled".to_string()),
                }
            }
        }
        if let Some(except) = opt_except {
            excluded.push(except.first_element.value.as_str());
            excluded.extend(except.additional_elements.iter().map(|i| i.value.as_str()));
        }
        let replaced = opt_replace
            .iter()
            .flat_map(|replace| replace.items.iter())
            .map(|element| (element.column_name.value.as_str(), &element.expr))
            .collect();
        Ok(Self {
            excluded,
            replaced,
            replaced_names: Vec::new(),
            duckdb: every_target_is_duckdb(target),
            names: ColumnNames::of(target.parse_dialect().with_names),
        })
    }

    /// Refuse an option that names a repeated column of the star's relations.
    ///
    /// DuckDB applies `EXCLUDE (n)` and `REPLACE (... AS n)` to the first `n`
    /// of a relation and keeps the later ones. Another warehouse may not. A
    /// name such as `n_1` may be the one DuckDB gives a later `n`, so it is
    /// refused on every target (#3244, #3247).
    fn check_names(&self, names: &WrittenNames) -> Result<(), String> {
        let replaced = self.replaced.iter().map(|(name, _)| name);
        for name in self.excluded.iter().chain(replaced) {
            let repeated = match self.names {
                ColumnNames::Folded => names.is_repeated(name),
                ColumnNames::AsSpelled => names.spelled_repeats.contains(*name),
            };
            if names.is_rename(name) || (repeated && !self.duckdb) {
                return Err(REPEATED_NAME_IN_STAR_OPTION.to_string());
            }
        }
        Ok(())
    }

    /// Push `col` as this star outputs it.
    ///
    /// DuckDB's `REPLACE` puts one new column where the first relation had
    /// the name, and drops the column of that name in every other relation
    /// (#3244). Another warehouse may not, so that shape is an error there.
    fn push(
        &mut self,
        inferred: &mut SelectInference,
        col: &TypedColumn,
        inexact: bool,
        scope: &TypeScope,
    ) -> Result<(), String> {
        if self
            .excluded
            .iter()
            .any(|name| self.names.same(name, &col.name))
        {
            return Ok(());
        }
        if let Some((_, expr)) = self
            .replaced
            .iter()
            .find(|(name, _)| self.names.same(name, &col.name))
        {
            let again = self
                .replaced_names
                .iter()
                .any(|name| self.names.same(name, &col.name));
            if !again {
                self.replaced_names.push(col.name.clone());
                inferred.push_expression(col.name.clone(), expr, scope);
            } else if !self.duckdb {
                return Err(REPEATED_NAME_IN_STAR_OPTION.to_string());
            }
            return Ok(());
        }
        if inexact {
            inferred.relation_inexact.insert(inferred.columns.len());
        }
        inferred.columns.push(col.clone());
        Ok(())
    }
}

fn infer_select_types_in_scope(
    select: &ast::Select,
    env: InferEnv<'_, '_>,
) -> Result<SelectInference, String> {
    let (from_scope, type_scope) = select_type_scope(select, env);
    let subtotal = SubtotalKeys::of(select).map(|keys| {
        let scope = keys.rolled_up_scope(&type_scope);
        (keys, scope)
    });

    let mut inferred = SelectInference::default();

    for item in &select.projection {
        let first = inferred.columns.len();
        match item {
            SelectItem::UnnamedExpr(expr) => {
                if !matches!(expr, Expr::Identifier(_) | Expr::CompoundIdentifier(_)) {
                    inferred.synthesized_names.insert(inferred.columns.len());
                }
                inferred.push_expression(expr_name(expr), expr, &type_scope);
            }
            SelectItem::ExprWithAlias { expr, alias } => {
                inferred.push_expression(alias.value.clone(), expr, &type_scope);
            }
            // Spark SQL `SELECT expr AS (a, b, c)` — multi-alias binding.
            // Emit one typed column per alias with the same inferred type
            // (we don't model struct destructuring, so each alias shares the
            // expression's inferred type — same conservative shape as
            // `ExprWithAlias` above).
            SelectItem::ExprWithAliases { expr, aliases } => {
                for alias in aliases {
                    inferred.push_expression(alias.value.clone(), expr, &type_scope);
                }
            }
            SelectItem::Wildcard(options) => {
                let mut star = StarOptions::read(options, env.target)?;
                if from_scope.unknown_columns {
                    return Err(STAR_OVER_UNKNOWN_COLUMNS.to_string());
                }
                star.check_names(&from_scope.written)?;
                for col in &from_scope.columns {
                    let inexact = from_scope.inexact.contains(CiStr::new(&col.name));
                    star.push(&mut inferred, col, inexact, &type_scope)?;
                }
            }
            SelectItem::QualifiedWildcard(
                ast::SelectItemQualifiedWildcardKind::ObjectName(name),
                options,
            ) => {
                let mut star = StarOptions::read(options, env.target)?;
                let Some(name) = name.0.last().and_then(ast::ObjectNamePart::as_ident) else {
                    continue;
                };
                // The one relation the warehouse's rules name, when several
                // answer ignoring case (#3196). Else every one that answers.
                let rules = env.target.parse_dialect().with_names;
                let bindings = from_scope.relations.iter().map(|r| r.binding.as_ref());
                let only = one_named(rules, bindings, name);
                for (index, relation) in from_scope.relations.iter().enumerate() {
                    let named = match only {
                        Some(only) => only == index,
                        None => relation.qualifier.eq_ignore_ascii_case(&name.value),
                    };
                    if named {
                        if relation.unknown_columns {
                            return Err(STAR_OVER_UNKNOWN_COLUMNS.to_string());
                        }
                        star.check_names(&relation.written)?;
                        for col in &relation.columns {
                            let inexact = relation.inexact.contains(CiStr::new(&col.name));
                            star.push(&mut inferred, col, inexact, &type_scope)?;
                        }
                    }
                }
            }
            SelectItem::QualifiedWildcard(ast::SelectItemQualifiedWildcardKind::Expr(_), _) => {}
        }
        if let Some((keys, rolled_scope)) = &subtotal {
            let expr = match item {
                SelectItem::UnnamedExpr(expr)
                | SelectItem::ExprWithAlias { expr, .. }
                | SelectItem::ExprWithAliases { expr, .. } => Some(expr),
                _ => None,
            };
            for column in &mut inferred.columns[first..] {
                let null_in_subtotal = match expr {
                    Some(expr) => keys.output_can_be_null(expr, rolled_scope),
                    // A `*` column: NULL when it is a rolled-up key.
                    None => keys.names_column(&column.name),
                };
                if null_in_subtotal {
                    column.nullable = true;
                }
            }
        }
    }

    Ok(inferred)
}

/// The rolled-up keys of a `SELECT` whose `GROUP BY` adds subtotal rows:
/// `ROLLUP`, `CUBE` or `GROUPING SETS`, nested or not. In a subtotal row a
/// rolled-up key is NULL, after the `WHERE` has run, so an output over it is
/// nullable even when the source column is NOT NULL (#2566).
///
/// The rule fails toward nullable. Only one shape is typed precisely: every
/// rolled-up key is a plain column. Then a subtotal row is that row with
/// those columns NULL wherever they appear outside an aggregate, so
/// inference over a scope where they are nullable is exact
/// (`COALESCE(k, 0)` under `ROLLUP(k)` stays non-null). Any other key (an
/// expression, an output alias, a position such as `ROLLUP(1)`) or a
/// `GROUP BY ALL` with a modifier makes every output but a bare aggregate
/// nullable: matching a key to a projection by its spelling would miss
/// `t.x` against `x` or `::` against `CAST`.
///
/// A key that sits in every grouping set (`GROUPING SETS ((a), (a, b))`),
/// or one a `HAVING` filters, is never NULL but is counted as rolled up
/// anyway: "nullable" is the sound answer for a contract.
enum SubtotalKeys {
    /// Every rolled-up key is a column reference.
    Columns(Vec<ColumnKey>),
    /// A rolled-up key Rocky does not resolve to a column.
    Any,
}

/// A rolled-up key that is a column: `name`, or `qualifier.name`.
struct ColumnKey {
    qualifier: Option<ast::Ident>,
    name: String,
}

impl SubtotalKeys {
    fn of(select: &ast::Select) -> Option<Self> {
        let mut rolled = Vec::new();
        match &select.group_by {
            ast::GroupByExpr::All(modifiers) => {
                return (!modifiers.is_empty()).then_some(Self::Any);
            }
            ast::GroupByExpr::Expressions(exprs, modifiers) => {
                for expr in exprs {
                    match strip_nested(expr) {
                        Expr::Rollup(_) | Expr::Cube(_) | Expr::GroupingSets(_) => {
                            flatten_grouping_keys(expr, &mut rolled);
                        }
                        // `GROUP BY (ROLLUP(x))` parses as a call named
                        // `ROLLUP`; Rocky does not read its keys.
                        expr if is_grouping_construct_call(expr) => return Some(Self::Any),
                        // A `WITH ROLLUP` / `WITH CUBE` modifier rolls up
                        // every plain key.
                        expr if !modifiers.is_empty() => flatten_grouping_keys(expr, &mut rolled),
                        _ => {}
                    }
                }
                // Spark's trailing `GROUP BY a GROUPING SETS ((a), ())`: the
                // keys in the sets roll up too.
                for modifier in modifiers {
                    if let ast::GroupByWithModifier::GroupingSets(sets) = modifier {
                        flatten_grouping_keys(sets, &mut rolled);
                    }
                }
            }
        }
        if rolled.is_empty() {
            return None;
        }
        let mut columns = Vec::new();
        for key in rolled {
            let key = strip_nested(key);
            let column = match key {
                Expr::Identifier(ident) => ColumnKey {
                    qualifier: None,
                    name: ident.value.clone(),
                },
                Expr::CompoundIdentifier(idents) if idents.len() >= 2 => ColumnKey {
                    qualifier: Some(idents[idents.len() - 2].clone()),
                    name: idents[idents.len() - 1].value.clone(),
                },
                _ => return Some(Self::Any),
            };
            // A bare name that is also an output alias for something other
            // than that column may mean the alias.
            if column.qualifier.is_none()
                && select.projection.iter().any(|item| match item {
                    SelectItem::ExprWithAlias { expr, alias } => {
                        alias.value.eq_ignore_ascii_case(&column.name)
                            && !matches!(strip_nested(expr), Expr::Identifier(i) if i.value.eq_ignore_ascii_case(&column.name))
                    }
                    SelectItem::ExprWithAliases { aliases, .. } => aliases
                        .iter()
                        .any(|alias| alias.value.eq_ignore_ascii_case(&column.name)),
                    _ => false,
                })
            {
                return Some(Self::Any);
            }
            columns.push(column);
        }
        Some(Self::Columns(columns))
    }

    /// `scope` with every rolled-up key column made nullable. A bare key
    /// widens the bare name and every relation's column of that name. A
    /// qualified key widens its own relation's column and the bare name;
    /// an unknown qualifier widens like a bare key.
    fn rolled_up_scope(&self, scope: &TypeScope) -> TypeScope {
        let mut rolled = scope.clone();
        let Self::Columns(keys) = self else {
            return rolled;
        };
        for key in keys {
            let twins = rolled
                .qualified_twins
                .values_mut()
                .chain(std::iter::once(&mut rolled.twins));
            for (_, nullable) in twins
                .flat_map(|t| t.iter_mut())
                .filter(|(name, _)| name.eq_ignore_ascii_case(&key.name))
            {
                *nullable = true;
            }
            if let Some(value) = rolled.columns.get_mut(CiStr::new(&key.name)) {
                value.1 = true;
            }
            let own_table = key
                .qualifier
                .as_ref()
                .and_then(|q| rolled.qualified.get_mut(CiStr::new(scope.table_key(q))));
            match own_table {
                Some(table) => {
                    if let Some(value) = table.get_mut(CiStr::new(&key.name)) {
                        value.1 = true;
                    }
                }
                None => {
                    for table in rolled.qualified.values_mut() {
                        if let Some(value) = table.get_mut(CiStr::new(&key.name)) {
                            value.1 = true;
                        }
                    }
                }
            }
        }
        rolled
    }

    /// Whether the projection `expr` can be NULL in a subtotal row. A bare
    /// aggregate (`SUM(v)`, `COUNT(*)`, `MAX(k)`) reads the group's rows,
    /// not the NULL key, so its own nullable bit stands.
    fn output_can_be_null(&self, expr: &Expr, rolled_scope: &TypeScope) -> bool {
        let bare_aggregate = function_call(expr).is_some_and(|func| {
            func.over.is_none()
                && func
                    .name
                    .0
                    .last()
                    .and_then(ast::ObjectNamePart::as_ident)
                    .is_some_and(|ident| crate::group_by::is_aggregate(&ident.value.to_uppercase()))
        });
        if bare_aggregate {
            return false;
        }
        match self {
            Self::Any => true,
            Self::Columns(_) => infer_expr_type(expr, rolled_scope).1,
        }
    }

    /// Whether a `*` output column named `name` can be NULL in a subtotal
    /// row.
    fn names_column(&self, name: &str) -> bool {
        match self {
            Self::Any => true,
            Self::Columns(keys) => keys.iter().any(|key| key.name.eq_ignore_ascii_case(name)),
        }
    }
}

/// Whether `expr` is a call named `ROLLUP`, `CUBE` or `GROUPING SETS`: how
/// `GROUP BY (ROLLUP(x))` parses.
///
/// The last part of the name is read without its quotes, so a qualified
/// `builtin.rollup(x)` or a quoted `` `rollup`(x) `` counts too: matching
/// more calls only makes more outputs nullable.
fn is_grouping_construct_call(expr: &Expr) -> bool {
    let Expr::Function(func) = strip_nested(expr) else {
        return false;
    };
    func.name
        .0
        .last()
        .and_then(ast::ObjectNamePart::as_ident)
        .is_some_and(|ident| {
            matches!(
                ident.value.to_uppercase().as_str(),
                "ROLLUP" | "CUBE" | "GROUPING SETS"
            )
        })
}

/// Push every key inside a grouping construct, looking through nested
/// `ROLLUP` / `CUBE` / `GROUPING SETS`, tuples and parentheses.
fn flatten_grouping_keys<'a>(expr: &'a Expr, keys: &mut Vec<&'a Expr>) {
    match expr {
        Expr::Rollup(sets) | Expr::Cube(sets) | Expr::GroupingSets(sets) => {
            for key in sets.iter().flatten() {
                flatten_grouping_keys(key, keys);
            }
        }
        Expr::Tuple(items) => {
            for item in items {
                flatten_grouping_keys(item, keys);
            }
        }
        Expr::Nested(inner) => flatten_grouping_keys(inner, keys),
        expr => keys.push(expr),
    }
}

/// Build the relation scope of one `SELECT`: its `FROM` / `JOIN` relations
/// and the [`TypeScope`] that resolves bare and qualified column names
/// against them. A bare name exposed by more than one relation is ambiguous
/// or twice by one relation, and resolves to `Unknown`.
pub(crate) fn select_type_scope(
    select: &ast::Select,
    env: InferEnv<'_, '_>,
) -> (JoinScope, TypeScope) {
    let mut from_scope = JoinScope::default();
    for from in &select.from {
        let joined = infer_join_relations(from, env);
        from_scope.relations.extend(joined.relations);
        from_scope.columns.extend(joined.columns);
        from_scope.written.extend(joined.written);
        from_scope.inexact.extend(joined.inexact);
        from_scope.unknown_columns |= joined.unknown_columns;
    }
    from_scope.written.note_real_rename(env);
    let mut type_scope = TypeScope::with_target(env.target.clone());
    type_scope.plain_group_by = has_plain_group_by(select);
    type_scope.inexact.clone_from(&from_scope.inexact);
    // Each relation is entered under its qualifier. One that shares a name
    // is also entered alone, under a key no SQL name can spell (#3196).
    let bound: Vec<Option<String>> = from_scope
        .relations
        .iter()
        .map(|r| r.binding.as_ref().map(|b| b.value.to_ascii_lowercase()))
        .collect();
    let keys: Vec<Vec<String>> = from_scope
        .relations
        .iter()
        .zip(&bound)
        .enumerate()
        .map(|(index, (relation, name))| {
            let mut keys = vec![relation.qualifier.clone()];
            if let Some(binding) = &relation.binding
                && bound.iter().filter(|other| *other == name).count() > 1
            {
                let own = format!("\0{index}");
                type_scope.shared.push((binding.clone(), own.clone()));
                keys.push(own);
            }
            keys
        })
        .collect();
    for (relation, keys) in from_scope.relations.iter().zip(&keys) {
        if !relation.inexact.is_empty() {
            for key in keys {
                type_scope
                    .qualified_inexact
                    .entry(CiKey::owned(key.clone()))
                    .or_default()
                    .extend(relation.inexact.iter().cloned());
            }
        }
    }
    for col in &from_scope.columns {
        type_scope
            .columns
            .entry(CiKey::owned(col.name.clone()))
            .and_modify(|ty| *ty = (RockyType::Unknown, true))
            .or_insert_with(|| (col.data_type.clone(), col.nullable));
    }
    for (name, ty) in &mut type_scope.columns {
        if from_scope.written.is_unclear(name.as_str()) {
            *ty = (RockyType::Unknown, true);
        }
    }
    for (relation, keys) in from_scope.relations.iter().zip(&keys) {
        // A name one relation exposes twice (`up AS k(ts)` over `id, ts`) is
        // ambiguous too: the warehouse does not read the later column by it
        // (#3229). Nor is `ts_1` clear there: DuckDB may give that name to
        // the later `ts` (#3247).
        for col in &relation.columns {
            let ty = if relation.written.is_unclear(&col.name) {
                (RockyType::Unknown, true)
            } else {
                (col.data_type.clone(), col.nullable)
            };
            for key in keys {
                type_scope
                    .qualified
                    .entry(CiKey::owned(key.clone()))
                    .or_default()
                    .insert(CiKey::owned(col.name.clone()), ty.clone());
            }
        }
    }
    if ColumnNames::of(env.target.parse_dialect().with_names) == ColumnNames::AsSpelled {
        type_scope.twins = twin_nullability(&from_scope.columns);
        for (relation, keys) in from_scope.relations.iter().zip(&keys) {
            for key in keys {
                type_scope
                    .qualified_twins
                    .entry(CiKey::owned(key.clone()))
                    .or_default()
                    .extend(twin_nullability(&relation.columns));
            }
        }
    }
    (from_scope, type_scope)
}

/// The one binding `reference` names by `rules`, among several that answer to
/// it ignoring case: in `t1 AS "O" JOIN t2 AS o`, PostgreSQL reads `o` as the
/// second. `None` when fewer than two answer or the rules do not single one
/// out. Lineage picks the same way (`rocky_sql::lineage`).
fn one_named<'a>(
    rules: NameRules,
    bindings: impl Iterator<Item = Option<&'a ast::Ident>>,
    reference: &ast::Ident,
) -> Option<usize> {
    let answering: Vec<(usize, &ast::Ident)> = bindings
        .enumerate()
        .filter_map(|(index, binding)| Some((index, binding?)))
        .filter(|(_, b)| b.value.eq_ignore_ascii_case(&reference.value))
        .collect();
    if answering.len() < 2 {
        return None;
    }
    let mut exact = answering
        .into_iter()
        .filter(|(_, b)| same_name(rules, b, reference) == Some(true));
    match (exact.next(), exact.next()) {
        (Some((index, _)), None) => Some(index),
        _ => None,
    }
}

/// The nullable bit of each column that another one differs from only by case,
/// by spelling. A spelling `columns` has twice names no one column, so it
/// stays nullable.
fn twin_nullability(columns: &[TypedColumn]) -> HashMap<String, bool> {
    let mut first: HashMap<CiKey<'static>, &str> = HashMap::new();
    let mut folded: HashSet<CiKey<'static>> = HashSet::new();
    for col in columns {
        let spelling = first
            .entry(CiKey::owned(col.name.clone()))
            .or_insert(col.name.as_str());
        if *spelling != col.name {
            folded.insert(CiKey::owned(col.name.clone()));
        }
    }
    let mut twins = HashMap::new();
    for col in columns {
        if folded.contains(CiStr::new(&col.name)) {
            twins
                .entry(col.name.clone())
                .and_modify(|nullable| *nullable = true)
                .or_insert(col.nullable);
        }
    }
    twins
}

pub(crate) struct RelationColumns {
    qualifier: String,
    /// The name a column qualifies this relation by, quoted or not: its
    /// alias, else the last part of its table name.
    binding: Option<ast::Ident>,
    columns: Vec<TypedColumn>,
    /// Names in `columns` whose type is a guess (see [`RelationRef`]).
    inexact: HashSet<CiKey<'static>>,
    written: WrittenNames,
    /// Rocky does not know all of `columns`: a `*` over them is an error.
    unknown_columns: bool,
}

/// The column names of one or more relations as the SQL writes them, before
/// [`rename_repeated_columns`].
///
/// DuckDB gives a later column of a repeated name `n` the first free name of
/// `n_1`, `n_2` and so on. A real column can already have such a name. Rocky
/// then claims nothing by that name (#3247).
#[derive(Clone, Default)]
struct WrittenNames {
    all: HashSet<CiKey<'static>>,
    /// The names one relation has more than once.
    repeated: HashSet<CiKey<'static>>,
    /// The names one relation has more than once with the same spelling.
    spelled_repeats: HashSet<String>,
}

impl WrittenNames {
    fn add_relation(&mut self, columns: &[TypedColumn]) {
        let mut seen = HashSet::new();
        let mut spelled = HashSet::new();
        for col in columns {
            if !spelled.insert(col.name.as_str()) {
                self.spelled_repeats.insert(col.name.clone());
            }
            let name = CiKey::owned(col.name.clone());
            if !seen.insert(name.clone()) {
                self.repeated.insert(name.clone());
            }
            self.all.insert(name);
        }
    }

    fn extend(&mut self, other: Self) {
        self.all.extend(other.all);
        self.repeated.extend(other.repeated);
        self.spelled_repeats.extend(other.spelled_repeats);
    }

    fn is_repeated(&self, name: &str) -> bool {
        self.repeated.contains(CiStr::new(name))
    }

    /// Whether `name` is a repeated name plus one or more `_<digits>`, so
    /// DuckDB may have given it to a later column.
    fn is_rename(&self, name: &str) -> bool {
        let mut base = name;
        while let Some((shorter, digits)) = base.rsplit_once('_') {
            if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
                return false;
            }
            if self.is_repeated(shorter) {
                return true;
            }
            base = shorter;
        }
        false
    }

    /// Whether Rocky cannot tell which column `name` reads.
    fn is_unclear(&self, name: &str) -> bool {
        self.is_repeated(name) || self.is_rename(name)
    }

    /// Whether a column the SQL itself names has a name DuckDB may give to a
    /// later column of a repeated name.
    fn has_real_rename(&self) -> bool {
        !self.repeated.is_empty() && self.all.iter().any(|name| self.is_rename(name.as_str()))
    }

    /// [`Self::has_real_rename`], noted in `env` when so.
    fn note_real_rename(&self, env: InferEnv<'_, '_>) -> bool {
        let found = self.has_real_rename();
        if found && let Some(notes) = env.notes {
            notes.real_rename.set(true);
        }
        found
    }
}

/// Whether `text` holds a `_` and a digit, as every name DuckDB gives a
/// repeated column does.
fn mentions_rename_suffix(text: &str) -> bool {
    text.as_bytes()
        .windows(2)
        .any(|pair| pair[0] == b'_' && pair[1].is_ascii_digit())
}

/// Name the later columns of a repeated name as DuckDB does: the first free
/// name of `n_1`, `n_2` and so on. Each column of a relation then has its own
/// name, so `USING`, `NATURAL`, `EXCLUDE` and `REPLACE` act on the column
/// DuckDB acts on (#3244).
fn rename_repeated_columns(columns: &mut [TypedColumn]) {
    let mut taken = DuckDbNames::default();
    for col in columns {
        col.name = taken.claim(&col.name);
    }
}

/// The names DuckDB gives the columns of one relation, taken one at a time in
/// column order. A repeated name gets the first free name of `n_1`, `n_2` and
/// so on.
#[derive(Default)]
pub(crate) struct DuckDbNames(HashSet<CiKey<'static>>);

impl DuckDbNames {
    pub(crate) fn claim(&mut self, written: &str) -> String {
        let mut name = written.to_string();
        let mut index = 0;
        while !self.0.insert(CiKey::owned(name.clone())) {
            index += 1;
            name = format!("{written}_{index}");
        }
        name
    }
}

#[derive(Default)]
pub(crate) struct JoinScope {
    // Qualified references retain each side's columns. USING/NATURAL keys
    // merge only in the unqualified output used by SELECT * and bare names.
    relations: Vec<RelationColumns>,
    columns: Vec<TypedColumn>,
    written: WrittenNames,
    /// Names in `columns` whose type is a guess. A name that is a guess in
    /// any relation counts, which also covers a merged USING key.
    inexact: HashSet<CiKey<'static>>,
    /// Rocky does not know all of `columns`: a `*` over them is an error.
    unknown_columns: bool,
}

fn infer_join_relations(from: &ast::TableWithJoins, env: InferEnv<'_, '_>) -> JoinScope {
    use ast::JoinOperator;

    let mut left = infer_relation_columns(&from.relation, env);
    let mut previous = &from.relation;
    for join in &from.joins {
        let mut right = infer_relation_columns(&join.relation, env);
        // DuckDB's `a POSITIONAL JOIN b` parses as `a AS positional JOIN b`
        // with no condition. It pads the shorter side with NULLs.
        if is_positional_join(previous, &join.join_operator) {
            null_extend_scope(&mut left);
            null_extend_scope(&mut right);
        }
        previous = &join.relation;
        left.inexact.extend(std::mem::take(&mut right.inexact));
        left.unknown_columns |= right.unknown_columns;
        left.written.extend(std::mem::take(&mut right.written));
        let mut merged = merged_join_columns(&left.columns, &right.columns, &join.join_operator);
        if let Some(constraint) = merging_constraint(&join.join_operator) {
            // A bare name can read a column Rocky does not know of on the
            // other side, so its type is not known either.
            if left.unknown_columns {
                let keys: Vec<&str> = using_names(constraint).collect();
                let natural = matches!(constraint, ast::JoinConstraint::Natural);
                for col in left.columns.iter_mut().chain(&mut right.columns) {
                    if natural || keys.iter().any(|key| key.eq_ignore_ascii_case(&col.name)) {
                        col.data_type = RockyType::Unknown;
                        col.nullable = true;
                    }
                }
            }
            // Which columns merge, and so which ones the join outputs, is not
            // known when a real column or a key has a name DuckDB may give to
            // a repeated column (#3247). Nor is it for a repeated key on
            // another warehouse (#3244).
            let written = &left.written;
            let repeats = |columns: &[TypedColumn]| {
                let mut seen = HashSet::new();
                columns.iter().any(|col| {
                    let name = CiStr::new(&col.name);
                    merged.contains_key(name) && !seen.insert(name)
                })
            };
            if written.note_real_rename(env)
                || using_names(constraint).any(|name| written.is_rename(name))
                || (!every_target_is_duckdb(env.target)
                    && (repeats(&left.columns) || repeats(&right.columns)))
            {
                left.unknown_columns = true;
            }
            for (name, key) in &mut merged {
                if written.is_unclear(name.as_str()) {
                    key.data_type = RockyType::Unknown;
                    key.nullable = true;
                }
                if key.data_type == RockyType::Unknown
                    && let Some(notes) = env.notes
                {
                    notes.untyped_keys.borrow_mut().insert(name.clone());
                }
            }
        }
        if matches!(
            join.join_operator,
            JoinOperator::Right(_) | JoinOperator::RightOuter(_) | JoinOperator::FullOuter(_)
        ) {
            null_extend_scope(&mut left);
        }
        if matches!(
            join.join_operator,
            JoinOperator::Left(_)
                | JoinOperator::LeftOuter(_)
                | JoinOperator::FullOuter(_)
                | JoinOperator::OuterApply
                // Snowflake pads an unmatched left row with NULLs, as a left
                // outer join does (#2553 red team).
                | JoinOperator::AsOf { .. }
        ) {
            null_extend_scope(&mut right);
        }
        for col in &mut left.columns {
            if let Some(key) = merged.get(CiStr::new(&col.name)) {
                *col = key.clone();
            }
        }
        left.columns.extend(
            right
                .columns
                .into_iter()
                .filter(|col| !merged.contains_key(CiStr::new(&col.name))),
        );
        left.relations.extend(right.relations);
    }
    left
}

pub(crate) fn every_target_is_duckdb(target: &OperandTarget) -> bool {
    let dialects = target.known_dialects();
    !dialects.is_empty() && dialects.iter().all(|d| *d == OperandDialect::DuckDb)
}

/// The `USING` or `NATURAL` constraint of a join that merges its keys.
fn merging_constraint(operator: &ast::JoinOperator) -> Option<&ast::JoinConstraint> {
    use ast::{JoinConstraint, JoinOperator};

    let constraint = match operator {
        JoinOperator::Join(c)
        | JoinOperator::Inner(c)
        | JoinOperator::Left(c)
        | JoinOperator::LeftOuter(c)
        | JoinOperator::Right(c)
        | JoinOperator::RightOuter(c)
        | JoinOperator::FullOuter(c) => c,
        _ => return None,
    };
    matches!(
        constraint,
        JoinConstraint::Using(_) | JoinConstraint::UsingAlias(..) | JoinConstraint::Natural
    )
    .then_some(constraint)
}

/// The key names a `USING` lists. Empty for `NATURAL`.
fn using_names(constraint: &ast::JoinConstraint) -> impl Iterator<Item = &str> {
    let names: &[ast::ObjectName] = match constraint {
        ast::JoinConstraint::Using(names) | ast::JoinConstraint::UsingAlias(names, _) => names,
        _ => &[],
    };
    names
        .iter()
        .filter_map(|name| name.0.last().and_then(ast::ObjectNamePart::as_ident))
        .map(|name| name.value.as_str())
}

/// Whether `join`, after the relation `previous`, is how DuckDB's
/// `POSITIONAL JOIN` parses: `previous` has the unquoted alias `positional`
/// and the join is a plain `JOIN` with no condition.
fn is_positional_join(previous: &TableFactor, join: &ast::JoinOperator) -> bool {
    table_factor_alias(previous).is_some_and(|alias| {
        alias.name.quote_style.is_none() && alias.name.value.eq_ignore_ascii_case("positional")
    }) && matches!(
        join,
        ast::JoinOperator::Join(ast::JoinConstraint::None)
            | ast::JoinOperator::Inner(ast::JoinConstraint::None)
    )
}

/// The alias of a table factor, when it has one.
fn table_factor_alias(factor: &TableFactor) -> Option<&ast::TableAlias> {
    match factor {
        TableFactor::Table { alias, .. }
        | TableFactor::Derived { alias, .. }
        | TableFactor::TableFunction { alias, .. }
        | TableFactor::Function { alias, .. }
        | TableFactor::UNNEST { alias, .. }
        | TableFactor::JsonTable { alias, .. }
        | TableFactor::OpenJsonTable { alias, .. }
        | TableFactor::NestedJoin { alias, .. }
        | TableFactor::Pivot { alias, .. }
        | TableFactor::Unpivot { alias, .. }
        | TableFactor::MatchRecognize { alias, .. }
        | TableFactor::XmlTable { alias, .. }
        | TableFactor::SemanticView { alias, .. } => alias.as_ref(),
        // `UNPIVOT expr AS value`: its alias names a value, not the relation.
        TableFactor::UnpivotExpr { .. } => None,
    }
}

/// Whether `sql` renames columns with a column-list alias: a table or
/// derived table `AS q(a, b)`, or a CTE `c(a, b) AS (...)`. Lineage applies
/// such a rename only where it knows the output positions (#3187), so the
/// model needs inference to check its types (#2572). A query that does not
/// parse answers `false`.
fn sql_has_column_list_alias(sql: &str, dialect: ParseDialect) -> bool {
    use sqlparser::ast::{Visit, Visitor};
    use std::ops::ControlFlow;

    struct Finder;
    impl Visitor for Finder {
        type Break = ();
        fn pre_visit_query(&mut self, query: &ast::Query) -> ControlFlow<()> {
            match &query.with {
                Some(with)
                    if with
                        .cte_tables
                        .iter()
                        .any(|cte| !cte.alias.columns.is_empty()) =>
                {
                    ControlFlow::Break(())
                }
                _ => ControlFlow::Continue(()),
            }
        }
        fn pre_visit_table_factor(&mut self, factor: &TableFactor) -> ControlFlow<()> {
            if table_factor_alias(factor).is_some_and(|alias| !alias.columns.is_empty()) {
                ControlFlow::Break(())
            } else {
                ControlFlow::Continue(())
            }
        }
    }
    dialect
        .parse(sql)
        .is_ok_and(|statements| statements.visit(&mut Finder).is_break())
}

fn merged_join_columns(
    left: &[TypedColumn],
    right: &[TypedColumn],
    operator: &ast::JoinOperator,
) -> HashMap<CiKey<'static>, TypedColumn> {
    use ast::{JoinConstraint, JoinOperator};

    let Some(constraint) = merging_constraint(operator) else {
        return HashMap::new();
    };
    // A key one side exposes twice (`up AS k(ts)` over `id, ts`) has no one
    // type: the warehouse does not join on the later column (#3229).
    let repeated: HashSet<CiKey<'static>> = [left, right]
        .into_iter()
        .flat_map(|side| {
            let mut seen = HashSet::new();
            side.iter()
                .filter(move |col| !seen.insert(CiStr::new(&col.name)))
                .map(|col| CiKey::owned(col.name.clone()))
        })
        .collect();
    let right: HashMap<_, _> = right
        .iter()
        .map(|col| (CiKey::owned(col.name.clone()), col))
        .collect();
    let using: HashSet<_> = match constraint {
        JoinConstraint::Natural => right.keys().cloned().collect(),
        _ => using_names(constraint)
            .map(|name| CiKey::owned(name.to_string()))
            .collect(),
    };
    left.iter()
        .filter_map(|left| {
            if !using.contains(CiStr::new(&left.name)) {
                return None;
            }
            let right = right.get(CiStr::new(&left.name))?;
            let nullable = match operator {
                JoinOperator::Left(_) | JoinOperator::LeftOuter(_) => left.nullable,
                JoinOperator::Right(_) | JoinOperator::RightOuter(_) => right.nullable,
                // FULL JOIN can emit unmatched rows from either input. The
                // coalesced key is non-null only when BOTH input keys are non-null.
                JoinOperator::FullOuter(_) => left.nullable || right.nullable,
                // An inner join emits only matched rows, and the merged key's
                // equality never matches a NULL, so the key is non-null as soon
                // as either input key is.
                JoinOperator::Join(_) | JoinOperator::Inner(_) => left.nullable && right.nullable,
                // The guard above admits only the operators named here. Treat a
                // variant that ever reaches this arm as nullable, the
                // conservative answer.
                _ => true,
            };
            let (data_type, nullable) = if repeated.contains(CiStr::new(&left.name)) {
                (RockyType::Unknown, true)
            } else if left.data_type == right.data_type {
                (left.data_type.clone(), nullable)
            } else {
                (RockyType::Unknown, nullable)
            };
            Some((
                CiKey::owned(left.name.clone()),
                TypedColumn {
                    name: left.name.clone(),
                    data_type,
                    nullable,
                },
            ))
        })
        .collect()
}

fn null_extend_scope(scope: &mut JoinScope) {
    for col in &mut scope.columns {
        col.nullable = true;
    }
    for relation in &mut scope.relations {
        for col in &mut relation.columns {
            col.nullable = true;
        }
    }
}

fn infer_relation_columns(factor: &TableFactor, env: InferEnv<'_, '_>) -> JoinScope {
    // `inexact` holds positions, so it survives the alias renaming below.
    let duckdb = every_target_is_duckdb(env.target);
    let mut unknown_columns = false;
    let mut written = WrittenNames::default();
    // The columns of a table before `rename_repeated_columns`.
    let mut table_columns = None;
    let binding = match (table_factor_alias(factor), factor) {
        (Some(alias), _) => Some(alias.name.clone()),
        (None, TableFactor::Table { name, .. }) => name
            .0
            .last()
            .and_then(ast::ObjectNamePart::as_ident)
            .cloned(),
        _ => None,
    };
    let (qualifier, mut columns, inexact, alias) = match factor {
        TableFactor::Table { name, alias, .. } => {
            let name = name.to_string();
            let short = name.rsplit('.').next().unwrap_or(&name);
            let relation = (env.lookup)(&name);
            let mut columns = relation.map(|r| r.columns).unwrap_or_default().to_vec();
            // DuckDB names the columns of a table, view or CTE before the
            // alias below renames them. A derived table's it names after.
            written.add_relation(&columns);
            if duckdb {
                table_columns = Some(columns.clone());
                rename_repeated_columns(&mut columns);
            }
            let inexact = relation
                .and_then(|r| r.inexact)
                .cloned()
                .unwrap_or_default();
            (short.to_string(), columns, inexact, alias)
        }
        // A derived table keeps which columns are exact, as a CTE does
        // (#2320).
        TableFactor::Derived {
            subquery, alias, ..
        } => {
            // A query Rocky cannot read may have any number of columns.
            let inferred = infer_query_types(subquery, env).unwrap_or_else(|_| {
                unknown_columns = true;
                SelectInference::default()
            });
            (
                String::new(),
                inferred.columns,
                inferred.relation_inexact,
                alias,
            )
        }
        TableFactor::NestedJoin {
            table_with_joins,
            alias,
        } => {
            let mut scope = infer_join_relations(table_with_joins, env);
            if alias.is_none() {
                return scope;
            }
            // The alias renames by position, and no position is known.
            if scope.unknown_columns {
                scope.columns.clear();
            }
            let inexact = scope
                .columns
                .iter()
                .enumerate()
                .filter(|(_, col)| scope.inexact.contains(CiStr::new(&col.name)))
                .map(|(index, _)| index)
                .collect();
            unknown_columns = scope.unknown_columns;
            (String::new(), scope.columns, inexact, alias)
        }
        _ => return JoinScope::default(),
    };
    let qualifier = if let Some(alias) = alias {
        rename_relation_columns(&mut columns, alias);
        alias.name.value.clone()
    } else {
        qualifier
    };
    if let Some(mut as_written) = table_columns {
        if let Some(alias) = alias {
            rename_relation_columns(&mut as_written, alias);
        }
        written.add_relation(&as_written);
    } else {
        written.add_relation(&columns);
    }
    unknown_columns |= written.note_real_rename(env);
    if duckdb {
        rename_repeated_columns(&mut columns);
    }
    let inexact: HashSet<CiKey<'static>> = inexact
        .iter()
        .filter_map(|&index| columns.get(index))
        .map(|col| CiKey::owned(col.name.clone()))
        .collect();
    JoinScope {
        relations: vec![RelationColumns {
            qualifier,
            binding,
            columns: columns.clone(),
            inexact: inexact.clone(),
            written: written.clone(),
            unknown_columns,
        }],
        written,
        columns,
        inexact,
        unknown_columns,
    }
}

pub(crate) fn rename_relation_columns(columns: &mut [TypedColumn], alias: &ast::TableAlias) {
    for (col, alias) in columns.iter_mut().zip(&alias.columns) {
        col.name.clone_from(&alias.name.value);
    }
}

/// Extract a reasonable name from an expression (for unnamed SELECT items).
fn expr_name(expr: &Expr) -> String {
    match expr {
        Expr::Identifier(ident) => ident.value.clone(),
        Expr::CompoundIdentifier(parts) => {
            parts.last().map(|p| p.value.clone()).unwrap_or_default()
        }
        Expr::Function(f) => f.name.to_string().to_lowercase(),
        _ => "?column?".to_string(),
    }
}

/// Check join key type compatibility for a model.
///
/// Returns owned diagnostics so this is safe to call from a parallel worker.
fn check_join_keys(
    model_name: &str,
    relations: Relations<'_>,
    graph: &SemanticGraph,
) -> Vec<Diagnostic> {
    let mut diagnostics = Vec::new();

    let model_schema = match graph.model_schema(model_name) {
        Some(s) => s,
        None => return diagnostics,
    };

    if model_schema.upstream.len() < 2 {
        return diagnostics;
    }

    let mut columns_by_name: HashMap<String, Vec<(&str, &RockyType)>> = HashMap::new();

    for upstream_name in &model_schema.upstream {
        if let Some(upstream_cols) = relations.upstream(model_name, upstream_name) {
            for col in upstream_cols {
                columns_by_name
                    .entry(col.name.clone())
                    .or_default()
                    .push((upstream_name.as_str(), &col.data_type));
            }
        }
    }

    for (col_name, sources) in &columns_by_name {
        if sources.len() < 2 {
            continue;
        }

        // Fast path: compare all against the first source's type.
        // When all types match (the overwhelmingly common case), this is O(N)
        // instead of O(N²). Only fall back to pairwise for actual mismatches.
        let &(first_model, first_type) = &sources[0];
        if *first_type == RockyType::Unknown {
            // If the reference type is Unknown, check remaining pairs only
            // among sources that have known types.
            let known: Vec<_> = sources
                .iter()
                .filter(|(_, t)| **t != RockyType::Unknown)
                .collect();
            if known.len() >= 2 {
                // Fall back to pairwise for the known subset (typically tiny)
                for i in 0..known.len() {
                    for j in (i + 1)..known.len() {
                        let (model_a, type_a) = known[i];
                        let (model_b, type_b) = known[j];
                        if type_a != type_b {
                            emit_join_key_diagnostic(
                                &mut diagnostics,
                                model_name,
                                col_name,
                                model_a,
                                type_a,
                                model_b,
                                type_b,
                            );
                        }
                    }
                }
            }
            continue;
        }

        let mut all_same = true;
        for &(other_model, other_type) in &sources[1..] {
            if *other_type == RockyType::Unknown {
                continue;
            }
            if *first_type != *other_type {
                all_same = false;
                emit_join_key_diagnostic(
                    &mut diagnostics,
                    model_name,
                    col_name,
                    first_model,
                    first_type,
                    other_model,
                    other_type,
                );
            }
        }

        // If not all the same, there may be additional mismatches among the
        // non-first sources that the first-vs-rest pass didn't catch (e.g.,
        // sources[1] and sources[2] differ from each other but both differ
        // from sources[0] in different ways). Do pairwise on the rest.
        if !all_same && sources.len() > 2 {
            for i in 1..sources.len() {
                for j in (i + 1)..sources.len() {
                    let (model_a, type_a) = sources[i];
                    let (model_b, type_b) = sources[j];
                    if *type_a == RockyType::Unknown || *type_b == RockyType::Unknown {
                        continue;
                    }
                    if type_a != type_b {
                        emit_join_key_diagnostic(
                            &mut diagnostics,
                            model_name,
                            col_name,
                            model_a,
                            type_a,
                            model_b,
                            type_b,
                        );
                    }
                }
            }
        }
    }

    diagnostics
}

/// Emit a W001 (implicit coercion) or E001 (incompatible) diagnostic for a
/// join key column whose types differ between two upstream models.
fn emit_join_key_diagnostic(
    diagnostics: &mut Vec<Diagnostic>,
    model_name: &str,
    col_name: &str,
    model_a: &str,
    type_a: &RockyType,
    model_b: &str,
    type_b: &RockyType,
) {
    if crate::types::common_supertype(type_a, type_b).is_some() {
        diagnostics.push(
            Diagnostic::warning(
                W001,
                model_name,
                format!(
                    "implicit type coercion on column '{col_name}': \
                     {model_a} has {type_a:?}, {model_b} has {type_b:?}"
                ),
            )
            .with_suggestion("add explicit CAST to match types"),
        );
    } else {
        diagnostics.push(
            Diagnostic::error(
                E001,
                model_name,
                format!(
                    "join key type mismatch on column '{col_name}': \
                     {model_a} has {type_a:?}, {model_b} has {type_b:?}"
                ),
            )
            .with_suggestion(format!(
                "add explicit CAST to convert '{col_name}' to a common type"
            )),
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::contracts::{CompilerContract, ContractColumn, ContractRules, validate_contract};
    use crate::diagnostic::E039;
    use crate::project::Project;
    use crate::semantic::build_semantic_graph;
    use rocky_core::models::{Model, ModelConfig, StrategyConfig, TargetConfig};
    use sqlparser::parser::Parser;

    /// The typed columns of `model`, as `(name, type, nullable)`.
    fn typed_columns_of(result: &TypeCheckResult, model: &str) -> Vec<(String, RockyType, bool)> {
        result.typed_models[model]
            .iter()
            .map(|c| (c.name.clone(), c.data_type.clone(), c.nullable))
            .collect()
    }

    /// #2320 across models. An upstream model stores a column whose type is
    /// a guess (`LENGTH`'s width, `x * 1.5`) as `Unknown`, so a downstream
    /// aggregate over it is `Unknown` too, as it is inline or through a CTE.
    /// This holds by a bare, a qualified and a target-table read, and in an
    /// incremental typecheck. A bare source column and a cast stay exact.
    #[test]
    fn a_downstream_aggregate_over_an_upstream_guess_is_not_typed() {
        let sources = HashMap::from([(
            "t".to_string(),
            source_schema(&[
                ("x", RockyType::Int32, false),
                ("n", RockyType::String, false),
            ]),
        )]);
        let mut by_target = make_model(
            "by_target",
            "SELECT MAX(l) AS m, SUM(amt) AS s, MAX(d) AS md FROM warehouse.silver.up",
        );
        by_target.config.depends_on = vec!["up".to_string()];
        let models = vec![
            make_model(
                "up",
                "SELECT LENGTH(n) AS l, x * 1.5 AS amt, CAST(x AS DOUBLE) AS d, x FROM t",
            ),
            make_model(
                "down",
                "SELECT MAX(l) AS m, SUM(amt) AS s, MAX(d) AS md, MAX(x) AS mx, \
                 MAX(up.l) AS q FROM up",
            ),
            by_target,
        ];
        let project = Project::from_models(models).unwrap();
        let graph = build_semantic_graph(&project, &HashMap::new()).unwrap();
        let full = typecheck_project_with_models(&graph, &sources, None, &project.models, None);
        let expected = |names: &[&str]| -> Vec<(String, RockyType, bool)> {
            names
                .iter()
                .map(|name| match *name {
                    "md" => ("md".to_string(), RockyType::Float64, true),
                    "mx" => ("mx".to_string(), RockyType::Int32, true),
                    other => (other.to_string(), RockyType::Unknown, true),
                })
                .collect()
        };
        assert_eq!(
            typed_columns_of(&full, "down"),
            expected(&["m", "s", "md", "mx", "q"])
        );
        assert_eq!(
            typed_columns_of(&full, "by_target"),
            expected(&["m", "s", "md"])
        );
        assert_eq!(
            typed_columns_of(&full, "up"),
            vec![
                ("l".to_string(), RockyType::Unknown, true),
                ("amt".to_string(), RockyType::Unknown, true),
                ("d".to_string(), RockyType::Float64, false),
                ("x".to_string(), RockyType::Int32, false),
            ]
        );

        // Only `down` is re-typechecked; `up` comes from the previous result.
        let incremental = typecheck_project_incremental(
            &graph,
            &sources,
            &project.models,
            &HashSet::from(["down".to_string()]),
            &full,
            None,
            &TargetDialects::default(),
        );
        assert_eq!(incremental.typed_models, full.typed_models);
    }

    /// The decimal arms of the THIRD normaliser (#1721).
    ///
    /// Rocky has three type normalisers and this one had drifted: a bare
    /// `DECIMAL` / `NUMERIC` became `Decimal(38,0)` here while
    /// `warehouse_type_to_rocky` had returned `Unknown` for the same bare
    /// string since #1646. One typecheck pass therefore read one column two
    /// ways depending on which side it arrived from, and a `CAST(x AS
    /// NUMERIC)` could manufacture a passing contract check.
    ///
    /// No test covered this arm before, which is why the drift survived two
    /// issues about it. Stated as a table so a future edit has to disagree
    /// with the standard explicitly.
    #[test]
    fn bare_decimal_is_unsized_while_stated_digits_stay_concrete() {
        use sqlparser::ast::{DataType, ExactNumberInfo};

        // A bare name states no digits, so it is a decimal whose digits
        // Rocky does not claim (#2398), never a made-up `Decimal(p,s)`.
        assert_eq!(
            sql_type_to_rocky(&DataType::Numeric(ExactNumberInfo::None)),
            RockyType::DecimalUnsized { scale: None },
            "bare NUMERIC must not become a made-up decimal"
        );
        assert_eq!(
            sql_type_to_rocky(&DataType::Decimal(ExactNumberInfo::None)),
            RockyType::DecimalUnsized { scale: None },
            "bare DECIMAL must not become a made-up decimal"
        );

        // DECIMAL(p) is DECIMAL(p, 0) by the SQL standard — stated, not
        // guessed, so it stays concrete.
        assert_eq!(
            sql_type_to_rocky(&DataType::Decimal(ExactNumberInfo::Precision(10))),
            RockyType::Decimal {
                precision: 10,
                scale: 0
            }
        );
        assert_eq!(
            sql_type_to_rocky(&DataType::Numeric(ExactNumberInfo::PrecisionAndScale(
                38, 9
            ))),
            RockyType::Decimal {
                precision: 38,
                scale: 9
            }
        );
    }

    fn make_model(name: &str, sql: &str) -> Model {
        Model {
            drop_existing_kind: None,
            config: ModelConfig {
                name: name.to_string(),
                depends_on: vec![],
                strategy: StrategyConfig::default(),
                target: TargetConfig {
                    catalog: "warehouse".to_string(),
                    schema: "silver".to_string(),
                    table: name.to_string(),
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
            sql: sql.to_string(),
            file_path: format!("models/{name}.sql").into(),
            contract_path: None,
        }
    }

    fn source_schema(cols: &[(&str, RockyType, bool)]) -> Vec<TypedColumn> {
        cols.iter()
            .map(|(name, ty, nullable)| TypedColumn {
                name: name.to_string(),
                data_type: ty.clone(),
                nullable: *nullable,
            })
            .collect()
    }

    #[test]
    fn outer_join_nullability_preserves_relation_identity() {
        let sources = HashMap::from([(
            "raw.users".to_string(),
            source_schema(&[("id", RockyType::Int64, false)]),
        )]);
        for (join, expected) in [
            ("LEFT JOIN", [false, true]),
            ("LEFT OUTER JOIN", [false, true]),
            ("RIGHT JOIN", [true, false]),
            ("RIGHT OUTER JOIN", [true, false]),
            ("FULL OUTER JOIN", [true, true]),
            ("INNER JOIN", [false, false]),
        ] {
            let sql = format!(
                "SELECT a.id AS left_id, b.id AS right_id \
                 FROM raw.users a {join} raw.users b ON a.id = b.id"
            );
            let project = Project::from_models(vec![make_model("joined", &sql)]).unwrap();
            let graph = build_semantic_graph(&project, &HashMap::new()).unwrap();
            let result =
                typecheck_project_with_models(&graph, &sources, None, &project.models, None);
            let columns = &result.typed_models["joined"];
            for (col, nullable) in columns.iter().zip(expected) {
                assert_eq!(col.data_type, RockyType::Int64, "{sql}");
                assert_eq!(col.nullable, nullable, "{}: {sql}", col.name);
            }
            assert_eq!(columns.len(), 2);
        }
    }

    #[test]
    fn outer_join_scope_handles_chains_nesting_and_stars() {
        let sources = HashMap::from([
            (
                "a".to_string(),
                source_schema(&[("a_id", RockyType::Int64, false)]),
            ),
            (
                "b".to_string(),
                source_schema(&[("b_id", RockyType::Int64, false)]),
            ),
            (
                "c".to_string(),
                source_schema(&[("c_id", RockyType::Int64, false)]),
            ),
        ]);
        for (sql, expected) in [
            (
                "SELECT * FROM a LEFT JOIN b ON true INNER JOIN c ON true",
                vec![false, true, false],
            ),
            (
                "SELECT * FROM a INNER JOIN b ON true RIGHT JOIN c ON true",
                vec![true, true, false],
            ),
            (
                "SELECT * FROM a LEFT JOIN (b INNER JOIN c ON true) ON true",
                vec![false, true, true],
            ),
            (
                "SELECT * FROM (a LEFT JOIN b ON true) RIGHT JOIN c ON true",
                vec![true, true, false],
            ),
            (
                "SELECT * FROM a, b RIGHT JOIN c ON true",
                vec![false, true, false],
            ),
            ("SELECT r.* FROM a l LEFT JOIN b r ON true", vec![true]),
            ("SELECT l.* FROM a l LEFT JOIN b r ON true", vec![false]),
            (
                "SELECT r.* FROM a l LEFT JOIN (SELECT b_id FROM b) r ON true",
                vec![true],
            ),
            (
                "WITH r AS (SELECT b_id FROM b) SELECT r.* FROM a LEFT JOIN r ON true",
                vec![true],
            ),
            (
                "SELECT r.* FROM a LEFT JOIN (b INNER JOIN c ON true) r ON true",
                vec![true, true],
            ),
        ] {
            let columns = infer_select_types(sql, &sources, "joined").unwrap();
            assert_eq!(columns.len(), expected.len(), "{sql}");
            for (col, nullable) in columns.iter().zip(expected) {
                assert_eq!(col.data_type, RockyType::Int64, "{sql}");
                assert_eq!(col.nullable, nullable, "{}: {sql}", col.name);
            }
        }
    }

    #[test]
    fn outer_join_casts_and_null_replacing_expressions() {
        let sources = HashMap::from([(
            "users".to_string(),
            source_schema(&[("id", RockyType::Int64, false)]),
        )]);
        let sql = "SELECT CAST(a.id AS BIGINT) AS kept, CAST(b.id AS BIGINT) AS extended, \
                   TRY_CAST(a.id AS BIGINT) AS fallible, COALESCE(b.id, 0) AS fallback, \
                   COUNT(b.id) AS count_id FROM users a LEFT JOIN users b ON a.id = b.id";
        let columns = infer_select_types_on(sql, &sources, &duckdb());
        assert_eq!(columns.len(), 5);
        for (col, nullable) in columns.iter().zip([false, true, true, false, false]) {
            assert_eq!(col.data_type, RockyType::Int64, "{}", col.name);
            assert_eq!(col.nullable, nullable, "{}", col.name);
        }
        let project = Project::from_models(vec![make_model("joined", sql)]).unwrap();
        let graph = build_semantic_graph(&project, &HashMap::new()).unwrap();
        let result = typecheck_project_for_targets(
            &graph,
            &sources,
            &project.models,
            None,
            &TargetDialects::uniform(duckdb()),
        );
        let columns = &result.typed_models["joined"];
        for (col, nullable) in columns[..3].iter().zip([false, true, true]) {
            assert_eq!(col.data_type, RockyType::Int64, "{}", col.name);
            assert_eq!(col.nullable, nullable, "{}", col.name);
        }
        // `COALESCE(b.id, 0)`: the BIGINT branch fixes the type, and the
        // non-null literal makes it non-null even over the null-extended side.
        assert_eq!(columns[3].data_type, RockyType::Int64);
        assert!(!columns[3].nullable);
        assert!(
            !columns[4].nullable,
            "COUNT stays non-null even over null-extended input"
        );
        let columns = infer_select_types(
            "SELECT CAST(SUM(id) AS BIGINT) AS total FROM users GROUP BY id",
            &sources,
            "totals",
        )
        .unwrap();
        assert!(
            columns[0].nullable,
            "expression inference remains conservative for casted aggregates"
        );
    }

    /// Typecheck one model over a source `t` (`x INT NOT NULL`, `n STRING NOT
    /// NULL`, `y INT NOT NULL`) and return its `(name, type, nullable)` rows.
    /// A model that runs on DuckDB, so a cast to `INT` / `BIGINT` /
    /// `TIMESTAMP` has a type (#2333).
    fn duckdb() -> OperandTarget {
        Some(OperandDialect::DuckDb).into()
    }

    /// [`infer_select_types`] for SQL that runs on `target`.
    fn infer_select_types_on(
        sql: &str,
        sources: &HashMap<String, Vec<TypedColumn>>,
        target: &OperandTarget,
    ) -> Vec<TypedColumn> {
        infer_select_types_with_lookup(
            sql,
            &|name| {
                sources
                    .get(name)
                    .or_else(|| sources.get(name.rsplit('.').next().unwrap_or(name)))
                    .map(Vec::as_slice)
            },
            target,
        )
        .unwrap()
        .columns
    }

    /// Typecheck model `m` over `source` (`x INT`, `n STRING`, `y INT`, all
    /// NOT NULL) on DuckDB.
    fn typecheck_over_t(source: &str, sql: &str) -> Vec<(String, RockyType, bool)> {
        typecheck_over_t_on(duckdb(), source, sql)
    }

    fn typecheck_over_t_on(
        target: OperandTarget,
        source: &str,
        sql: &str,
    ) -> Vec<(String, RockyType, bool)> {
        let sources = HashMap::from([(
            source.to_string(),
            source_schema(&[
                ("x", RockyType::Int32, false),
                ("n", RockyType::String, false),
                ("y", RockyType::Int32, false),
            ]),
        )]);
        let project = Project::from_models(vec![make_model("m", sql)]).unwrap();
        let graph = build_semantic_graph(&project, &HashMap::new()).unwrap();
        let result = typecheck_project_for_targets(
            &graph,
            &sources,
            &project.models,
            None,
            &TargetDialects::uniform(target),
        );
        result.typed_models["m"]
            .iter()
            .map(|c| (c.name.clone(), c.data_type.clone(), c.nullable))
            .collect()
    }

    /// W076 codes the typecheck of one model `m` on `target` emits.
    fn w076_count(target: OperandTarget, sql: &str) -> usize {
        let project = Project::from_models(vec![make_model("m", sql)]).unwrap();
        let graph = build_semantic_graph(&project, &HashMap::new()).unwrap();
        typecheck_project_for_targets(
            &graph,
            &HashMap::new(),
            &project.models,
            None,
            &TargetDialects::uniform(target),
        )
        .diagnostics
        .iter()
        .filter(|d| &*d.code == "W076" && d.model == "m")
        .count()
    }

    fn on(dialects: &[OperandDialect]) -> OperandTarget {
        OperandTarget::Targets {
            dialects: dialects.to_vec(),
            unruled: Vec::new(),
        }
    }

    /// #3028: two warehouses that end a string differently get W076; one
    /// warehouse, two that agree, and SQL they read alike stay quiet.
    ///
    /// Mutation that must turn this red: drop the `reads_sql_ambiguously`
    /// call in `compute_model_typecheck`, or make it always `false`.
    #[test]
    fn w076_fires_only_when_the_targets_read_the_sql_differently() {
        use OperandDialect as D;
        // DuckDB nests the comment, so it never ends; Snowflake ends it at the
        // first `*/`.
        let split = "SELECT 1 AS x /* /* */ , 2 AS y FROM t /* */";
        assert_eq!(w076_count(on(&[D::DuckDb, D::Snowflake]), split), 1);
        assert_eq!(w076_count(on(&[D::DuckDb]), split), 0);
        assert_eq!(w076_count(on(&[D::Snowflake]), split), 0);
        assert_eq!(w076_count(on(&[D::DuckDb, D::Postgres]), split), 0);
        assert_eq!(w076_count(OperandTarget::default(), split), 0);
        // The targets differ, the SQL reads the same.
        let plain = "SELECT 1 AS x FROM t";
        assert_eq!(w076_count(on(&[D::DuckDb, D::Snowflake]), plain), 0);
    }

    /// #3030: W076 also fires for a target with no rules (fail closed), and
    /// for two targets that agree with each other but not with the reading
    /// Rocky checks with.
    ///
    /// Mutation that must turn this red: make `reads_sql_ambiguously` skip
    /// targets with `unruled` set, or compare the targets only with each other.
    #[test]
    fn w076_fires_for_an_unruled_target_and_for_a_reading_rocky_does_not_use() {
        use OperandDialect as D;
        let nested = "SELECT 1 AS id /* /* */ -- */ FROM nope";
        for ruled in [vec![D::DuckDb], vec![D::Trino], vec![D::Snowflake], vec![]] {
            let target = OperandTarget::Targets {
                dialects: ruled,
                unruled: vec!["clickhouse".to_string()],
            };
            assert_eq!(w076_count(target, nested), 1);
        }
        let ruled_only = OperandTarget::Targets {
            dialects: vec![D::DuckDb],
            unruled: vec!["clickhouse".to_string()],
        };
        assert_eq!(w076_count(ruled_only, "SELECT 1 AS id FROM t"), 0);
        assert_eq!(w076_count(on(&[D::DuckDb, D::Databricks]), nested), 1);
        assert_eq!(w076_count(on(&[D::Snowflake, D::Trino]), nested), 0);
    }

    /// #3054: when the only target has no rules, W076 says so and does not
    /// blame the warehouses or suggest one warehouse.
    ///
    /// Mutation that must turn this red: drop the `only_unruled` branch.
    #[test]
    fn w076_for_a_target_with_no_rules_names_the_missing_rules() {
        let target = OperandTarget::Targets {
            dialects: vec![],
            unruled: vec!["clickhouse".to_string()],
        };
        let project = Project::from_models(vec![make_model(
            "m",
            "SELECT 1 AS id /* /* */ -- */ FROM t",
        )])
        .unwrap();
        let graph = build_semantic_graph(&project, &HashMap::new()).unwrap();
        let result = typecheck_project_for_targets(
            &graph,
            &HashMap::new(),
            &project.models,
            None,
            &TargetDialects::uniform(target),
        );
        let d = result
            .diagnostics
            .iter()
            .find(|d| &*d.code == "W076")
            .expect("W076");
        assert!(
            d.message
                .contains("no rules for the target warehouse (clickhouse)")
        );
        assert!(!d.message.contains("read its SQL differently"));
        let hint = d.suggestion.clone().unwrap_or_default();
        assert!(
            !hint.contains("Or run the model on one warehouse"),
            "{hint}"
        );
    }

    /// #3051: Snowflake and Redshift differ only on `E'`, which this SQL never
    /// uses, so every target reads it the same way and W076 stays quiet. The
    /// same SQL with an `E'` string still fires.
    ///
    /// Mutation that must turn this red: make `reads_sql_ambiguously` compare
    /// the whole rule sets and skip `ParseDialect::read_alike_under`.
    #[test]
    fn w076_stays_quiet_when_every_target_reads_the_sql_alike() {
        use OperandDialect as D;
        let sql = "SELECT 1 AS x /* /* */ , 2 AS y FROM t /* */";
        assert_eq!(w076_count(on(&[D::Snowflake, D::Redshift]), sql), 0);
        assert_eq!(w076_count(on(&[D::Redshift, D::Snowflake]), sql), 0);
    }

    /// #2696: the CTE's `v` is DOUBLE and the table's is STRING, so the type
    /// says which one the read reached. Unsure is `Unknown`: never the
    /// table's type, and never an outer query's CTE.
    #[test]
    fn a_quoted_with_name_is_read_as_the_target_reads_it() {
        use OperandDialect as D;
        let table = source_schema(&[("v", RockyType::String, false)]);
        let sources = HashMap::from([("t".to_string(), table)]);
        let both = OperandTarget::Targets {
            dialects: vec![D::DuckDb, D::Snowflake],
            unruled: Vec::new(),
        };
        let (cte, table) = (RockyType::Float64, RockyType::String);
        let unsure = RockyType::Unknown;
        let body = "SELECT CAST(1 AS DOUBLE) AS v";
        let expr = "MAX(v) AS v";
        let one = |with, read| format!("WITH {with} AS ({body}) SELECT {expr} FROM {read}");
        // A read inside a second CTE and inside a nested `WITH`.
        let chained =
            format!("WITH \"T\" AS ({body}), u AS (SELECT {expr} FROM t) SELECT {expr} FROM u");
        let nested = format!(
            "WITH t AS ({body}) SELECT {expr} FROM \
             (WITH \"T\" AS ({body}) SELECT {expr} FROM t) AS q"
        );
        for (sql, duckdb, snowflake, postgres) in [
            (one("T", "t"), &cte, &cte, &cte),
            (one("\"T\"", "\"T\""), &cte, &cte, &cte),
            (one("\"T\"", "t"), &cte, &cte, &table),
            (one("\"t\"", "t"), &cte, &unsure, &cte),
            (one("T", "\"t\""), &cte, &unsure, &cte),
            (chained, &cte, &cte, &table),
            (nested.replace("\"T\"", "\"t\""), &cte, &unsure, &cte),
            (nested, &cte, &cte, &cte),
        ] {
            for (target, expected) in [
                (OperandTarget::Unconfigured, duckdb),
                (Some(D::DuckDb).into(), duckdb),
                (Some(D::Snowflake).into(), snowflake),
                (Some(D::Postgres).into(), postgres),
                (both.clone(), snowflake),
            ] {
                let columns = infer_select_types_on(&sql, &sources, &target);
                assert_eq!(&columns[0].data_type, expected, "{sql} on {target:?}");
            }
        }
    }

    /// Typecheck `models` as a project whose every model runs on `target`,
    /// over `sources`, and return the type of `model`'s first column.
    fn first_column_type_on(
        target: OperandTarget,
        models: Vec<Model>,
        sources: &HashMap<String, Vec<TypedColumn>>,
        model: &str,
    ) -> RockyType {
        let dialects = TargetDialects::uniform(target);
        let project =
            Project::from_models_for_targets(models, &std::collections::BTreeSet::new(), &dialects)
                .unwrap();
        let graph = build_semantic_graph(&project, &HashMap::new()).unwrap();
        let result =
            typecheck_project_for_targets(&graph, sources, &project.models, None, &dialects);
        result.typed_models[model][0].data_type.clone()
    }

    /// #2696: the read bindings list a read that may be the `WITH` name as
    /// the `WITH` name, so a walker that asks about it gets an unknown type,
    /// never `Unlisted` (a `debug_assert`).
    #[test]
    fn the_read_bindings_list_an_unsure_read_as_local() {
        use crate::semantic::NamedRead;
        let models = vec![
            make_model("orders", "SELECT 1 AS id"),
            make_model(
                "m",
                "WITH orders AS (SELECT 1 AS id) SELECT id FROM \"orders\"",
            ),
        ];
        let read_on = |dialect: OperandDialect| {
            let project = Project::from_models_for_targets(
                models.clone(),
                &std::collections::BTreeSet::new(),
                &TargetDialects::uniform(Some(dialect).into()),
            )
            .unwrap();
            let graph = build_semantic_graph(&project, &HashMap::new()).unwrap();
            graph.model_schema("m").unwrap().named_read("orders")
        };
        assert_eq!(read_on(OperandDialect::Snowflake), NamedRead::Local);
        assert_eq!(read_on(OperandDialect::DuckDb), NamedRead::Local);
    }

    /// #2696: a plain column passes its type through lineage, not through
    /// type inference. Through a read that may be the `WITH` name or the
    /// table, it takes neither one's type.
    #[test]
    fn a_plain_column_through_an_unsure_read_takes_no_type() {
        use OperandDialect as D;
        let sources = HashMap::from([
            (
                "t".to_string(),
                source_schema(&[("v", RockyType::String, false)]),
            ),
            (
                "u".to_string(),
                source_schema(&[("w", RockyType::Float64, false)]),
            ),
        ]);
        let (cte, table) = (RockyType::Float64, RockyType::String);
        let sql = |with: &str| format!("WITH {with} AS (SELECT w AS v FROM u) SELECT v FROM t");
        for (with, target, expected) in [
            ("t", D::DuckDb, &cte),
            ("\"t\"", D::DuckDb, &cte),
            ("\"t\"", D::Postgres, &cte),
            ("\"t\"", D::Snowflake, &RockyType::Unknown),
            ("\"T\"", D::Postgres, &table),
            ("\"T\"", D::Snowflake, &cte),
        ] {
            let sql = sql(with);
            let found = first_column_type_on(
                Some(target).into(),
                vec![make_model("m", &sql)],
                &sources,
                "m",
            );
            assert_eq!(&found, expected, "{sql} on {target:?}");
        }
    }

    /// #2696: on PostgreSQL `orders` is not `"Orders"`, so the read reaches
    /// model `orders` and takes its type. On DuckDB it is the CTE.
    /// Before, lineage called it the `WITH` name on every warehouse.
    #[test]
    fn a_model_past_a_with_name_of_another_case_is_typed_from_the_model() {
        use OperandDialect as D;
        let models = || {
            vec![
                make_model("orders", "SELECT CAST(1 AS BIGINT) AS id"),
                make_model(
                    "m",
                    "WITH \"Orders\" AS (SELECT w AS id FROM u) SELECT id FROM orders",
                ),
            ]
        };
        let sources_u = HashMap::from([(
            "u".to_string(),
            source_schema(&[("w", RockyType::Float64, false)]),
        )]);
        for (target, expected) in [
            (D::Postgres, RockyType::Int64),
            (D::DuckDb, RockyType::Float64),
            // The CTE or `ORDERS`, by a session setting.
            (D::Snowflake, RockyType::Unknown),
        ] {
            let found = first_column_type_on(Some(target).into(), models(), &sources_u, "m");
            assert_eq!(found, expected, "on {target:?}");
        }
        // Several targets that read it differently: no type.
        let both = OperandTarget::Targets {
            dialects: vec![D::DuckDb, D::Postgres],
            unruled: Vec::new(),
        };
        assert_eq!(
            first_column_type_on(both, models(), &sources_u, "m"),
            RockyType::Unknown
        );
    }

    /// #2696: `W072` binds a quoted `WITH` name the same way. The other branch
    /// is a date, so only a read of the CTE (an integer) conflicts.
    #[test]
    fn a_set_branch_over_a_quoted_with_name_is_judged_as_the_target_reads_it() {
        let table = source_schema(&[("v", RockyType::Date, false)]);
        let sql = "WITH \"t\" AS (SELECT CAST(1 AS BIGINT) AS v) \
                   SELECT v FROM T UNION ALL SELECT CAST('2026-01-01' AS DATE) AS v";
        let warns = |sql: &str, dialect: OperandDialect| {
            let lookup = |name: &str| name.eq_ignore_ascii_case("t").then_some(table.as_slice());
            !check_set_branch_types("m", sql, &lookup, &Some(dialect).into()).is_empty()
        };
        assert!(warns(sql, OperandDialect::DuckDb));
        assert!(warns(sql, OperandDialect::Postgres));
        assert!(!warns(sql, OperandDialect::Snowflake));
        let upper = sql.replace("\"t\"", "\"T\"");
        assert!(warns(&upper, OperandDialect::Snowflake));
        assert!(!warns(&upper, OperandDialect::Postgres));
    }

    /// #2696: `SELECT *` over a read Rocky cannot place claims no column and
    /// raises nothing.
    #[test]
    fn a_star_over_an_unsure_read_raises_no_diagnostic() {
        let sources = HashMap::from([(
            "t".to_string(),
            source_schema(&[("v", RockyType::String, false)]),
        )]);
        let sql = "WITH \"t\" AS (SELECT CAST(1 AS DOUBLE) AS v) SELECT * FROM t";
        let project = Project::from_models(vec![make_model("m", sql)]).unwrap();
        let graph = build_semantic_graph(&project, &HashMap::new()).unwrap();
        let diagnostics = |target| {
            let result = typecheck_project_for_targets(
                &graph,
                &sources,
                &project.models,
                None,
                &TargetDialects::uniform(target),
            );
            let mut codes: Vec<String> = result
                .diagnostics
                .iter()
                .map(|d| d.code.to_string())
                .collect();
            codes.sort();
            codes
        };
        let snowflake = diagnostics(Some(OperandDialect::Snowflake).into());
        assert_eq!(snowflake, diagnostics(duckdb()));
    }

    /// Golden table for #2299, through the full typecheck (lineage edge plus
    /// expression inference). A plain cast that can fail returns NULL on some
    /// warehouses (Spark with ANSI off), so it is nullable over a NOT NULL
    /// input. A cast that cannot fail keeps the input's nullability.
    #[test]
    fn fallible_plain_cast_is_nullable_golden() {
        // `x` and `y` are INT NOT NULL, `n` is STRING NOT NULL.
        for (expr, nullable) in [
            // String to numeric, boolean, temporal, decimal: can fail.
            ("CAST(n AS INT)", true),
            ("CAST(n AS BIGINT)", true),
            ("CAST(n AS DOUBLE)", true),
            ("CAST(n AS DECIMAL(10,2))", true),
            ("CAST(n AS DATE)", true),
            ("CAST(n AS TIMESTAMP)", true),
            ("CAST(n AS BOOLEAN)", true),
            ("n::INT", true),
            // Nested: the fallible cast sits under another call.
            ("ABS(CAST(n AS INT))", true),
            // Numeric narrowing: can fail.
            ("CAST(CAST(x AS BIGINT) AS INT)", true),
            ("CAST(x AS SMALLINT)", true),
            ("CAST(x AS TINYINT)", true),
            ("CAST(x AS DECIMAL(10,2))", true),
            // Fallible by construction, as before.
            ("TRY_CAST(x AS BIGINT)", true),
            ("SAFE_CAST(x AS BIGINT)", true),
            // Cannot fail: keeps the input's NOT NULL.
            ("CAST(x AS INT)", false),
            ("CAST(x AS BIGINT)", false),
            ("CAST(x AS DOUBLE)", false),
            ("CAST(x AS FLOAT)", false),
            ("CAST(x AS STRING)", false),
            ("CAST(n AS STRING)", false),
            ("CAST(n AS VARCHAR(10))", false),
            ("x::BIGINT", false),
        ] {
            let rows = typecheck_over_t("t", &format!("SELECT {expr} AS c FROM t"));
            assert_eq!(rows.len(), 1, "{expr}: {rows:?}");
            assert_eq!(rows[0].2, nullable, "{expr}: {rows:?}");
        }
    }

    /// #2299: `CAST(s AS INT)` over a NOT NULL string fails a `nullable =
    /// false` contract (E012).
    #[test]
    fn fallible_cast_fails_not_null_contract() {
        let contract = CompilerContract {
            columns: vec![ContractColumn {
                name: "c".to_string(),
                type_name: Some("Int32".to_string()),
                nullable: Some(false),
                description: None,
            }],
            rules: ContractRules::default(),
        };
        let sources = HashMap::from([(
            "t".to_string(),
            source_schema(&[("n", RockyType::String, false)]),
        )]);
        let project =
            Project::from_models(vec![make_model("m", "SELECT CAST(n AS INT) AS c FROM t")])
                .unwrap();
        let graph = build_semantic_graph(&project, &HashMap::new()).unwrap();
        let result = typecheck_project_with_models(&graph, &sources, None, &project.models, None);
        assert!(
            validate_contract("m", &result.typed_models["m"], &contract)
                .iter()
                .any(|d| &*d.code == "E012")
        );
    }

    /// The `E012` help names only remedies that change what inference
    /// infers. Over `x INT NOT NULL`, `z INT NULL`, `b BIGINT NULL` and `s
    /// STRING NULL` on DuckDB: a `WHERE z IS NOT NULL` filter, a `CAST` and
    /// an `IS NULL` guard in a `CASE` leave the column nullable, so the help
    /// must not offer them. `COALESCE` to a NOT NULL column or to a literal
    /// makes it non-null, also when it is the model's only column (#2553).
    /// When the SQL cannot prove it, the help points at a `not_null` test
    /// (#2662).
    #[test]
    fn e012_help_names_only_remedies_that_change_inference() {
        let t: &[(&str, RockyType, bool)] = &[
            ("x", RockyType::Int32, false),
            ("z", RockyType::Int32, true),
            ("b", RockyType::Int64, true),
            ("s", RockyType::String, true),
        ];
        let contract = CompilerContract {
            columns: vec![ContractColumn {
                name: "c".to_string(),
                type_name: None,
                nullable: Some(false),
                description: None,
            }],
            rules: ContractRules::default(),
        };
        let e012 = |sql: &str| {
            let sources = HashMap::from([("t".to_string(), source_schema(t))]);
            let project = Project::from_models(vec![make_model("m", sql)]).unwrap();
            let graph = build_semantic_graph(&project, &HashMap::new()).unwrap();
            let result = typecheck_project_for_targets(
                &graph,
                &sources,
                &project.models,
                None,
                &TargetDialects::uniform(duckdb()),
            );
            validate_contract("m", &result.typed_models["m"], &contract)
                .into_iter()
                .find(|d| &*d.code == "E012")
        };
        for (sql, fails) in [
            // Not remedies: the column stays nullable. The `CASE` row is
            // conservative: inference does not read the guard.
            ("SELECT z AS c, x FROM t WHERE z IS NOT NULL", true),
            ("SELECT CAST(z AS BIGINT) AS c, x FROM t", true),
            (
                "SELECT CASE WHEN b IS NULL THEN 0 ELSE b END AS c, x FROM t",
                true,
            ),
            // Remedies the help names.
            ("SELECT COALESCE(z, x) AS c FROM t", false),
            ("SELECT COALESCE(s, '') AS c FROM t", false),
            ("SELECT COALESCE(b, 0) AS c FROM t", false),
            ("SELECT COALESCE(z, 0) AS c FROM t", false),
            ("SELECT COALESCE(z, CAST(0 AS INT)) AS c FROM t", false),
            ("SELECT x AS c FROM t", false),
        ] {
            assert_eq!(e012(sql).is_some(), fails, "{sql}");
        }
        let help = e012("SELECT z AS c FROM t")
            .and_then(|d| d.suggestion)
            .expect("E012 carries a suggestion");
        for remedy in [
            "COALESCE(c, other_col)",
            "COALESCE(c, 0)",
            "COALESCE(c, '')",
            "NOT NULL",
            "CAST(0 AS INT)",
            "nullable = true",
        ] {
            assert!(help.contains(remedy), "{remedy}: {help}");
        }
        // #2662: a column the SQL cannot prove non-null is checked by a
        // `not_null` test, which `rocky run --tests enforce` runs and
        // `rocky plan promote` gates on.
        for remedy in [
            "`[[tests]]` block with `type = \"not_null\"` and `column = \"c\"`",
            "rocky run --tests enforce",
            "[run] tests_on_run",
            "set `nullable = true` in the contract",
            "the rows it wrote stay in the table",
            "`[run] tests_on_run` defaults to \"enforce\"",
            "If a product spec generated the contract",
            "make the change in the spec, not in the contract file",
            "`rocky plan promote` refuses a branch when the model's newest `rocky run --branch` evidence",
            "`WHERE c IS NOT NULL` filter does not clear `E012`",
        ] {
            assert!(help.contains(remedy), "{remedy}: {help}");
        }
        assert!(!help.contains("does not help"), "{help}");
        assert!(!help.contains("filter out NULLs"), "{help}");
        assert!(!help.contains("another column"), "{help}");
    }

    /// Typecheck `sql` as model `m` over source `t` on `target` and return
    /// the `(type, nullable)` of its column `c`, and whether a `nullable =
    /// false` contract on `c` raises `E012`.
    fn coalesce_column(sql: &str, target: OperandTarget) -> (RockyType, bool, bool) {
        let t: &[(&str, RockyType, bool)] = &[
            ("x", RockyType::Int32, false),
            ("z", RockyType::Int32, true),
            ("b", RockyType::Int64, true),
            ("s", RockyType::String, true),
            ("q", RockyType::Unknown, true),
        ];
        let sources = HashMap::from([
            ("t".to_string(), source_schema(t)),
            ("u".to_string(), source_schema(t)),
        ]);
        let project = Project::from_models(vec![make_model("m", sql)]).unwrap();
        let graph = build_semantic_graph(&project, &HashMap::new()).unwrap();
        let result = typecheck_project_for_targets(
            &graph,
            &sources,
            &project.models,
            None,
            &TargetDialects::uniform(target),
        );
        let col = result.typed_models["m"]
            .iter()
            .find(|c| c.name == "c")
            .unwrap_or_else(|| panic!("no column c: {sql}"));
        let contract = CompilerContract {
            columns: vec![ContractColumn {
                name: "c".to_string(),
                type_name: None,
                nullable: Some(false),
                description: None,
            }],
            rules: ContractRules::default(),
        };
        let e012 = validate_contract("m", &result.typed_models["m"], &contract)
            .iter()
            .any(|d| &*d.code == "E012");
        (col.data_type.clone(), col.nullable, e012)
    }

    /// A `COALESCE` is non-null when one argument is never NULL: a literal,
    /// a NOT NULL column, a non-null expression. It holds for the model's
    /// only column, on a known and an unknown warehouse, and when the
    /// arguments' types differ (`COALESCE(z, 0)` widens `INT` to `BIGINT`):
    /// nullability does not wait for the type (#2553).
    #[test]
    fn coalesce_with_a_non_null_argument_is_non_null() {
        let unknown = OperandTarget::Unconfigured;
        let mut wrong = Vec::new();
        for target in [duckdb(), unknown] {
            for (sql, ty) in [
                ("SELECT COALESCE(b, 0) AS c FROM t", RockyType::Int64),
                ("SELECT COALESCE(s, '') AS c FROM t", RockyType::String),
                // `0` may widen `z`'s INT, so the type is not claimed.
                ("SELECT COALESCE(z, 0) AS c FROM t", RockyType::Unknown),
                ("SELECT COALESCE(b, z, 0) AS c FROM t", RockyType::Unknown),
                ("SELECT (COALESCE(b, 0)) AS c FROM t", RockyType::Int64),
                // An input whose type is unknown: the literal still makes it
                // non-null.
                ("SELECT COALESCE(q, 0) AS c FROM t", RockyType::Unknown),
                ("SELECT COALESCE(z, x) AS c FROM t", RockyType::Int32),
                ("SELECT COALESCE(b, x) AS c FROM t", RockyType::Unknown),
                ("SELECT COALESCE(z, x + 1) AS c FROM t", RockyType::Unknown),
                ("SELECT COALESCE(b, 0) AS c, z FROM t", RockyType::Int64),
                // The preserved side of an outer join keeps NOT NULL.
                (
                    "SELECT COALESCE(t.x, u.z) AS c FROM t LEFT JOIN u ON t.z = u.z",
                    RockyType::Int32,
                ),
                (
                    "SELECT COALESCE(u.z, 0) AS c FROM t LEFT JOIN u ON t.z = u.z",
                    RockyType::Unknown,
                ),
                // Lineage cannot trace an unqualified name in a join.
                (
                    "SELECT COALESCE(b, 0) AS c FROM t JOIN u ON t.z = u.z",
                    RockyType::Unknown,
                ),
            ] {
                let (got_ty, nullable, e012) = coalesce_column(sql, target.clone());
                if nullable || e012 || got_ty != ty {
                    wrong.push(format!("{sql} on {target:?}: {got_ty:?} {nullable} {e012}"));
                }
            }
        }
        // A cast whose width differs between warehouses has a type only once
        // the warehouse is known. It is non-null either way.
        for (sql, duck_ty) in [
            (
                "SELECT COALESCE(b, CAST(0 AS BIGINT)) AS c FROM t",
                RockyType::Int64,
            ),
            (
                "SELECT COALESCE(z, CAST(0 AS INT)) AS c FROM t",
                RockyType::Int32,
            ),
        ] {
            for (target, ty) in [
                (duckdb(), duck_ty),
                (OperandTarget::Unconfigured, RockyType::Unknown),
            ] {
                let (got_ty, nullable, e012) = coalesce_column(sql, target.clone());
                if nullable || e012 || got_ty != ty {
                    wrong.push(format!("{sql} on {target:?}: {got_ty:?} {nullable} {e012}"));
                }
            }
        }
        assert!(wrong.is_empty(), "{wrong:#?}");
    }

    /// A `COALESCE` whose every argument may be NULL stays nullable and
    /// keeps `E012`: all-nullable columns, a `NULL` literal, a cast of
    /// `NULL`, `NULLIF`, a scalar subquery, a run-time placeholder, the
    /// null-extended side of an outer join, a set operation with a nullable
    /// branch, and a double-quoted `"x"`, which Rocky parses as a column
    /// (#2553).
    #[test]
    fn coalesce_of_nullable_arguments_stays_nullable() {
        let unknown = OperandTarget::Unconfigured;
        let mut wrong = Vec::new();
        for target in [duckdb(), unknown] {
            for sql in [
                "SELECT COALESCE(b) AS c FROM t",
                "SELECT COALESCE(b, z) AS c FROM t",
                "SELECT COALESCE(b, z, s) AS c FROM t",
                "SELECT COALESCE(b, NULL) AS c FROM t",
                "SELECT COALESCE(b, CAST(NULL AS BIGINT)) AS c FROM t",
                "SELECT COALESCE(b, NULLIF(x, 0)) AS c FROM t",
                "SELECT COALESCE(b, (SELECT 1)) AS c FROM t",
                "SELECT COALESCE(b, x / 2) AS c FROM t",
                "SELECT COALESCE(b, ?) AS c FROM t",
                "SELECT COALESCE(u.x, t.z) AS c FROM t LEFT JOIN u ON t.z = u.z",
                "SELECT COALESCE(t.x, u.z) AS c FROM t RIGHT JOIN u ON t.z = u.z",
                // An ASOF join null-pads an unmatched left row.
                "SELECT COALESCE(u.x, LAG(u.x) OVER (ORDER BY t.x)) AS c \
                 FROM t ASOF JOIN u MATCH_CONDITION (t.x >= u.x) ON t.z = u.z",
                "SELECT COALESCE(b, 0) AS c FROM t UNION ALL SELECT b AS c FROM t",
                "SELECT COALESCE(b, \"n/a\") AS c FROM t",
            ] {
                let (_, nullable, e012) = coalesce_column(sql, target.clone());
                if !nullable || !e012 {
                    wrong.push(format!("{sql} on {target:?}: {nullable} {e012}"));
                }
            }
        }
        assert!(wrong.is_empty(), "{wrong:#?}");
    }

    /// `IFNULL(a, b)` and `NVL(a, b)` are a two-argument `COALESCE`: the same
    /// type and the same nullable bit as `COALESCE(a, b)`, on a known and an
    /// unknown warehouse.
    #[test]
    fn ifnull_and_nvl_with_a_non_null_argument_are_non_null() {
        let mut wrong = Vec::new();
        for target in [duckdb(), OperandTarget::Unconfigured] {
            for (args, ty) in [
                ("b, 0", RockyType::Int64),
                ("s, ''", RockyType::String),
                ("z, 0", RockyType::Unknown),
                ("q, 0", RockyType::Unknown),
                ("z, x", RockyType::Int32),
                ("b, x", RockyType::Unknown),
            ] {
                for func in ["IFNULL", "NVL", "ifnull", "nvl"] {
                    for sql in [
                        format!("SELECT {func}({args}) AS c FROM t"),
                        format!("SELECT ({func}({args})) AS c FROM t"),
                        format!("SELECT {func}({args}) AS c, z FROM t"),
                    ] {
                        let got = coalesce_column(&sql, target.clone());
                        let coalesce = coalesce_column(
                            &sql.replace(&format!("{func}("), "COALESCE("),
                            target.clone(),
                        );
                        if got != (ty.clone(), false, false) || got != coalesce {
                            wrong.push(format!("{sql} on {target:?}: {got:?} vs {coalesce:?}"));
                        }
                    }
                }
            }
        }
        // A cast whose width differs between warehouses has a type only once
        // the warehouse is known, as for `COALESCE`.
        for func in ["IFNULL", "NVL"] {
            let sql = format!("SELECT {func}(z, CAST(0 AS INT)) AS c FROM t");
            for (target, ty) in [
                (duckdb(), RockyType::Int32),
                (OperandTarget::Unconfigured, RockyType::Unknown),
            ] {
                let got = coalesce_column(&sql, target.clone());
                if got != (ty, false, false) {
                    wrong.push(format!("{sql} on {target:?}: {got:?}"));
                }
            }
        }
        assert!(wrong.is_empty(), "{wrong:#?}");
    }

    /// Under `ROLLUP`, `CUBE` or `GROUPING SETS` a subtotal row holds NULL in
    /// each rolled-up key, after the `WHERE` has run. An output that is such
    /// a key, or an expression over one, is nullable and keeps `E012`, even
    /// when the source column is NOT NULL (#2566). `x` is NOT NULL here.
    #[test]
    fn grouping_set_keys_are_nullable() {
        let mut wrong = Vec::new();
        for target in [duckdb(), OperandTarget::Unconfigured] {
            for sql in [
                "SELECT x AS c, COUNT(*) AS n FROM t GROUP BY ROLLUP(x)",
                "SELECT x AS c, COUNT(*) AS n FROM t GROUP BY CUBE(x)",
                "SELECT x AS c, COUNT(*) AS n FROM t GROUP BY GROUPING SETS ((x), ())",
                "SELECT x AS c, z, COUNT(*) AS n FROM t GROUP BY ROLLUP((x, z))",
                "SELECT t.x AS c, COUNT(*) AS n FROM t GROUP BY ROLLUP(x)",
                "SELECT x AS c, COUNT(*) AS n FROM t GROUP BY ROLLUP(t.x)",
                "SELECT x + 1 AS c, COUNT(*) AS n FROM t GROUP BY ROLLUP(x)",
                "SELECT CAST(x AS BIGINT) AS c, COUNT(*) AS n FROM t GROUP BY ROLLUP(x)",
                // The issue's shape: the key is the COALESCE itself.
                "SELECT COALESCE(x, 0) AS c, SUM(z) AS n FROM t GROUP BY ROLLUP(COALESCE(x, 0))",
                "SELECT IFNULL(x, 0) AS c, SUM(z) AS n FROM t GROUP BY ROLLUP(IFNULL(x, 0))",
                "SELECT NVL(x, 0) AS c, SUM(z) AS n FROM t GROUP BY CUBE(NVL(x, 0))",
                "SELECT COALESCE(z, 0) AS c, COUNT(*) AS n FROM t GROUP BY ROLLUP(COALESCE(z, 0))",
                // By alias and by position.
                "SELECT COALESCE(x, 0) AS c, COUNT(*) AS n FROM t GROUP BY ROLLUP(c)",
                "SELECT COALESCE(x, 0) AS c, COUNT(*) AS n FROM t GROUP BY ROLLUP(1)",
                // Through a CTE, and in one branch of a set operation.
                "WITH r AS (SELECT x, COUNT(*) AS n FROM t GROUP BY ROLLUP(x)) \
                 SELECT x AS c FROM r",
                "SELECT x AS c FROM t \
                 UNION ALL SELECT x AS c FROM t GROUP BY ROLLUP(x)",
                "SELECT c FROM (SELECT x AS c, COUNT(*) AS n FROM t GROUP BY ROLLUP(x)) AS d",
                "SELECT * FROM (SELECT x AS c FROM t) AS d GROUP BY ROLLUP(c)",
                // A key that names another output, by alias or position,
                // makes that column NULL too.
                "SELECT x AS k, x AS c, COUNT(*) AS n FROM t GROUP BY ROLLUP(k)",
                "SELECT x AS k, CAST(x AS BIGINT) AS c, COUNT(*) AS n FROM t GROUP BY ROLLUP(k)",
                "SELECT COALESCE(x, 0) AS c, COALESCE(x, 0) AS d, COUNT(*) AS n \
                 FROM t GROUP BY ROLLUP(2)",
                // The key spelled another way, wrapped, or nested.
                "SELECT COALESCE(x, 0) AS c, COUNT(*) AS n FROM t GROUP BY ROLLUP(COALESCE(t.x, 0))",
                "SELECT COALESCE(x, 0)::BIGINT AS c, COUNT(*) AS n \
                 FROM t GROUP BY ROLLUP(CAST(COALESCE(x, 0) AS BIGINT))",
                "SELECT CAST(COALESCE(x, 0) AS BIGINT) AS c, COUNT(*) AS n \
                 FROM t GROUP BY ROLLUP(COALESCE(x, 0))",
                "SELECT COALESCE(x, 0) AS c, COUNT(*) AS n \
                 FROM t GROUP BY GROUPING SETS (ROLLUP(COALESCE(x, 0)))",
                "SELECT x AS c, COUNT(*) AS n FROM t GROUP BY (ROLLUP(x))",
                // A `*` over a CTE takes the rolled-up key's name.
                "WITH r AS (SELECT x AS c FROM t) SELECT * FROM r GROUP BY ROLLUP(c)",
                // `GROUP BY ALL` and Spark's trailing form with grouping sets.
                "SELECT x AS c, COUNT(*) AS n FROM t GROUP BY ALL GROUPING SETS ((x), ())",
                "SELECT x AS c, COUNT(*) AS n FROM t GROUP BY x GROUPING SETS ((x), ())",
            ] {
                let (_, nullable, e012) = coalesce_column(sql, target.clone());
                if !nullable || !e012 {
                    wrong.push(format!("{sql} on {target:?}: {nullable} {e012}"));
                }
            }
        }
        assert!(wrong.is_empty(), "{wrong:#?}");
    }

    /// What a subtotal row does not make NULL stays non-null: a key outside
    /// the `ROLLUP`, a `COALESCE` that replaces the NULL key, `COUNT`, and a
    /// plain `GROUP BY` (#2566).
    #[test]
    fn grouping_sets_keep_what_a_subtotal_row_cannot_null() {
        let mut wrong = Vec::new();
        for target in [duckdb(), OperandTarget::Unconfigured] {
            for sql in [
                "SELECT x AS c, z, COUNT(*) AS n FROM t GROUP BY x, ROLLUP(z)",
                "SELECT COALESCE(x, 0) AS c, COUNT(*) AS n FROM t GROUP BY ROLLUP(x)",
                "SELECT COALESCE(z, 0) AS c, COUNT(*) AS n FROM t GROUP BY ROLLUP(z)",
                "SELECT COUNT(*) AS c, x FROM t GROUP BY ROLLUP(x)",
                "SELECT x AS c, COUNT(*) AS n FROM t GROUP BY x",
                "SELECT CAST(COALESCE(x, 0) AS DOUBLE) AS c, COUNT(*) AS n \
                 FROM t GROUP BY ROLLUP(x)",
                // A qualified key widens only its own relation.
                "SELECT a.x AS c, b.x AS d, COUNT(*) AS n \
                 FROM t AS a JOIN u AS b ON a.x = b.x GROUP BY a.x, ROLLUP(b.x)",
                // A bare aggregate keeps its bit when a key is an expression.
                "SELECT COUNT(*) AS c, x + 1 AS k FROM t GROUP BY ROLLUP(x + 1)",
            ] {
                let (_, nullable, e012) = coalesce_column(sql, target.clone());
                if nullable || e012 {
                    wrong.push(format!("{sql} on {target:?}: {nullable} {e012}"));
                }
            }
        }
        assert!(wrong.is_empty(), "{wrong:#?}");
    }

    /// `WITH ROLLUP` and `GROUP BY ALL WITH ROLLUP` do not parse in the
    /// dialect models are read with, so drive the key collection directly
    /// with one that accepts them (#2566).
    #[test]
    fn grouping_modifiers_roll_up_every_key() {
        let select = |sql: &str| {
            let statements =
                Parser::parse_sql(&sqlparser::dialect::MySqlDialect {}, sql).expect(sql);
            let Statement::Query(query) = &statements[0] else {
                panic!("{sql}")
            };
            let SetExpr::Select(select) = query.body.as_ref() else {
                panic!("{sql}")
            };
            select.as_ref().clone()
        };
        let keys = SubtotalKeys::of(&select(
            "SELECT x, COUNT(*) FROM t GROUP BY x, z WITH ROLLUP",
        ));
        assert!(
            matches!(&keys, Some(SubtotalKeys::Columns(keys)) if keys.len() == 2),
            "every plain key rolls up"
        );
        let keys = SubtotalKeys::of(&select(
            "SELECT x + 1, COUNT(*) FROM t GROUP BY x + 1 WITH ROLLUP",
        ));
        assert!(matches!(keys, Some(SubtotalKeys::Any)));
        let keys = SubtotalKeys::of(&select(
            "SELECT x, COUNT(*) FROM t GROUP BY ALL WITH ROLLUP",
        ));
        assert!(matches!(keys, Some(SubtotalKeys::Any)));
        // Spark's trailing grouping sets: the keys in the sets roll up, also
        // one not in the list before them.
        let keys = SubtotalKeys::of(&select(
            "SELECT x, COUNT(*) FROM t GROUP BY y GROUPING SETS ((x), ())",
        ));
        assert!(
            matches!(&keys, Some(SubtotalKeys::Columns(keys)) if keys.iter().any(|k| k.name == "x")),
            "a key inside the trailing sets rolls up"
        );
        assert!(SubtotalKeys::of(&select("SELECT x, COUNT(*) FROM t GROUP BY x")).is_none());
    }

    /// A `WHERE` comparison does not clear `E022` under a rollup, also one
    /// written `GROUP BY (ROLLUP(d))` (#2566).
    #[test]
    fn where_does_not_reject_null_under_a_parenthesised_rollup() {
        let filter = "SELECT d, COUNT(*) AS n FROM t WHERE d >= '2024-01-01'";
        assert!(where_rejects_null_column(
            &format!("{filter} GROUP BY d"),
            "d",
            NullFilter::Comparison,
            ParseDialect::UNTARGETED
        ));
        for group_by in [
            "GROUP BY ROLLUP(d)",
            "GROUP BY (ROLLUP(d))",
            "GROUP BY (CUBE(d))",
        ] {
            assert!(
                !where_rejects_null_column(
                    &format!("{filter} {group_by}"),
                    "d",
                    NullFilter::Comparison,
                    ParseDialect::UNTARGETED
                ),
                "{group_by}"
            );
        }
    }

    /// #3271: on ClickHouse a comparison on `DAY` says nothing about `day`.
    #[test]
    fn where_reads_a_case_twin_as_another_column_on_clickhouse() {
        let sql = "SELECT day FROM t WHERE DAY >= '2024-01-01'";
        let rejects =
            |dialect| where_rejects_null_column(sql, "day", NullFilter::Comparison, dialect);
        assert!(rejects(ParseDialect::UNTARGETED));
        assert!(!rejects(OperandDialect::parse_dialect_of("clickhouse")));
    }

    /// An output whose name lineage and inference spell differently (an
    /// unaliased expression: lineage calls `CAST(x AS BIGINT)` `x`) does not
    /// keep lineage's non-null bit, which never saw the subtotal row or the
    /// outer join. Of two outputs with one name, the table keeps the first.
    #[test]
    fn an_output_inference_cannot_match_by_name_is_not_kept_non_null() {
        let cols: Cols = &[
            ("x", RockyType::Int32, false),
            ("y", RockyType::Int32, false),
        ];
        let tables = [("t", cols), ("u", cols)];
        let mut wrong = Vec::new();
        for sql in [
            "SELECT CAST(x AS BIGINT), COUNT(*) AS n FROM t GROUP BY ROLLUP(x)",
            "SELECT x::BIGINT, COUNT(*) AS n FROM t GROUP BY CUBE(x)",
            "SELECT CAST(x AS BIGINT), COUNT(*) AS n FROM t GROUP BY ROLLUP(1)",
            "SELECT CAST(u.x AS INT), t.y FROM t LEFT JOIN u ON t.x = u.x",
            "SELECT b.x, a.x FROM t AS a JOIN u AS b ON a.x = b.x GROUP BY a.x, ROLLUP(b.x)",
            "SELECT b.x, a.x FROM t AS a LEFT JOIN u AS b ON a.x = b.x",
            // A name Rocky makes up for an unaliased call is not a real
            // column's name.
            "SELECT COUNT(*), u.x AS count FROM t LEFT JOIN u ON t.x = u.x GROUP BY u.x",
            "SELECT COUNT(*), x AS count FROM t GROUP BY ROLLUP(x)",
            "SELECT COUNT(*), NULL AS count FROM t",
            "SELECT COALESCE(t.x, 0), u.y AS coalesce FROM t LEFT JOIN u ON t.x = u.x",
        ] {
            let rows = typecheck_over(sql, &tables);
            if rows.iter().any(|(name, _, nullable)| {
                matches!(name.as_str(), "x" | "count" | "coalesce") && !nullable
            }) {
                wrong.push(format!("{sql}: {rows:?}"));
            }
        }
        assert!(wrong.is_empty(), "{wrong:#?}");
    }

    /// A column-list alias renames columns by position. Lineage does not
    /// apply it, so a column took the type of the source column that has
    /// the new name (#2572).
    #[test]
    fn a_column_list_alias_takes_the_renamed_columns_type() {
        let cols: Cols = &[
            ("n", RockyType::String, false),
            ("y", RockyType::Int32, false),
            ("x", RockyType::Int32, false),
        ];
        let tables = [("t", cols), ("u", cols)];
        let mut wrong = Vec::new();
        let x_type = |sql: &str, tables: &[(&str, Cols)]| {
            let rows = typecheck_over(sql, tables);
            rows.iter()
                .find(|(name, _, _)| name == "x")
                .map(|(_, ty, _)| ty.clone())
                .unwrap_or_else(|| panic!("no column x: {sql}: {rows:?}"))
        };
        // Inference reads the renamed column exactly: its type is the
        // column it reads.
        for sql in [
            "SELECT x FROM u AS q(x, y, n)",
            "SELECT q.x FROM u AS q(x, y, n)",
            "WITH c(x, w) AS (SELECT n, x FROM t) SELECT x FROM c",
            "SELECT x FROM (SELECT n, y FROM t) AS d(x, w)",
            "SELECT MAX(x) AS x FROM u AS q(x, y, n)",
        ] {
            let ty = x_type(sql, &tables);
            if ty != RockyType::String {
                wrong.push(format!("{sql}: {ty:?}"));
            }
        }
        // Rocky cannot tell the renamed column's type: it is untyped, never
        // the type of the source column that has the new name.
        let untyped: Cols = &[
            ("n", RockyType::Unknown, true),
            ("y", RockyType::Int32, false),
            ("x", RockyType::Int32, false),
        ];
        let with_untyped = [("t", cols), ("u", cols), ("uu", untyped)];
        for sql in [
            "WITH c(x, w) AS (SELECT some_fn(n), x FROM t) SELECT x FROM c",
            "SELECT x FROM uu AS q(x, y, n)",
            "SELECT MAX(x) AS x FROM uu AS q(x, y, n)",
            // Inference fails on the `VALUES` CTE.
            "WITH v(k) AS (VALUES (1)) SELECT x FROM u AS q(x, y, n)",
            // Lineage names this `x`; inference names it `max`.
            "SELECT MAX(x) FROM u AS q(x, y, n)",
        ] {
            let ty = x_type(sql, &with_untyped);
            if ty != RockyType::Unknown {
                wrong.push(format!("{sql}: {ty:?}"));
            }
        }
        assert!(wrong.is_empty(), "{wrong:#?}");
        // Without a rename the source type stands.
        let rows = typecheck_over("SELECT x FROM u AS q", &tables);
        assert_eq!(rows[0].1, RockyType::Int32, "{rows:?}");
    }

    /// `UNION BY NAME` pairs columns by name, not position, and DuckDB's
    /// `POSITIONAL JOIN` pads the shorter side with NULLs. Neither keeps a
    /// NOT NULL source column non-null.
    #[test]
    fn by_name_unions_and_positional_joins_are_nullable() {
        let cols: Cols = &[
            ("x", RockyType::Int32, false),
            ("y", RockyType::Int32, false),
            ("z", RockyType::Int32, true),
        ];
        let tables = [("t", cols), ("u", cols)];
        let mut wrong = Vec::new();
        for sql in [
            "SELECT x, y FROM t UNION BY NAME SELECT y, z AS x FROM t",
            "SELECT x, y FROM t UNION ALL BY NAME SELECT y, z AS x FROM t",
            "SELECT x, y FROM (SELECT x, y FROM t UNION ALL BY NAME SELECT y, z AS x FROM t) AS d",
            "WITH a AS (SELECT x, y FROM t UNION BY NAME SELECT y FROM t) SELECT x, y FROM a",
            "SELECT u.x, u.y FROM t POSITIONAL JOIN u",
            "SELECT t.x, t.y FROM t POSITIONAL JOIN u",
            // The left side too, read through a bare name.
            "SELECT COALESCE(x, x) AS x FROM t POSITIONAL JOIN (SELECT y AS w FROM u) AS d",
            "SELECT u.x FROM t PIVOT (SUM(y) FOR n IN ('a')) POSITIONAL JOIN u",
            // A `*` over a `BY NAME` CTE that lineage expands.
            "WITH a AS (SELECT x, y FROM t UNION BY NAME SELECT y FROM t) \
             SELECT * FROM a JOIN u ON TRUE",
            "WITH a AS (SELECT x, y FROM t UNION BY NAME SELECT y FROM t), \
             b AS (SELECT * FROM a) SELECT * FROM b, u",
        ] {
            let rows = typecheck_over(sql, &tables);
            if rows
                .iter()
                .any(|(name, _, nullable)| name == "x" && !nullable)
            {
                wrong.push(format!("{sql}: {rows:?}"));
            }
        }
        assert!(wrong.is_empty(), "{wrong:#?}");
        // A table aliased `positional` in a join with a condition is a
        // plain join.
        let rows = typecheck_over(
            "SELECT positional.x FROM t AS positional JOIN u ON positional.x = u.x",
            &tables,
        );
        assert!(!rows[0].2, "{rows:?}");
    }

    /// An `IFNULL` or `NVL` whose two arguments may both be NULL stays
    /// nullable and keeps `E012`, as `COALESCE` does.
    #[test]
    fn ifnull_and_nvl_of_nullable_arguments_stay_nullable() {
        let mut wrong = Vec::new();
        for target in [duckdb(), OperandTarget::Unconfigured] {
            for func in ["IFNULL", "NVL"] {
                for sql in [
                    format!("SELECT {func}(b, z) AS c FROM t"),
                    format!("SELECT {func}(b, NULL) AS c FROM t"),
                    format!("SELECT {func}(b, CAST(NULL AS BIGINT)) AS c FROM t"),
                    format!("SELECT {func}(b, NULLIF(x, 0)) AS c FROM t"),
                    format!("SELECT {func}(b, ?) AS c FROM t"),
                    format!("SELECT {func}(u.x, t.z) AS c FROM t LEFT JOIN u ON t.z = u.z"),
                    format!("SELECT {func}(b, 0) AS c FROM t UNION ALL SELECT b AS c FROM t"),
                ] {
                    let (_, nullable, e012) = coalesce_column(&sql, target.clone());
                    if !nullable || !e012 {
                        wrong.push(format!("{sql} on {target:?}: {nullable} {e012}"));
                    }
                }
            }
        }
        assert!(wrong.is_empty(), "{wrong:#?}");
    }

    /// `IFNULL` and `NVL` take exactly two arguments. With one or three, the
    /// warehouse refuses the call, so Rocky must not read it as a
    /// `COALESCE`: it is untyped and nullable, whatever its arguments.
    #[test]
    fn ifnull_and_nvl_with_the_wrong_arity_are_not_a_coalesce() {
        let mut wrong = Vec::new();
        for target in [duckdb(), OperandTarget::Unconfigured] {
            for func in ["IFNULL", "NVL"] {
                for args in ["0", "x", "b, 0, 1", "z, x, 0", "s, '', ''"] {
                    let sql = format!("SELECT {func}({args}) AS c FROM t");
                    let got = coalesce_column(&sql, target.clone());
                    if got != (RockyType::Unknown, true, true) {
                        wrong.push(format!("{sql} on {target:?}: {got:?}"));
                    }
                }
            }
        }
        // A three-argument `COALESCE` over the same arguments is non-null:
        // the arity rule is only for the two-argument spellings.
        assert!(!coalesce_column("SELECT COALESCE(z, x, 0) AS c FROM t", duckdb()).1);
        assert!(wrong.is_empty(), "{wrong:#?}");
    }

    /// Typecheck one model over sources `t` and `u`, both `(x INT NOT NULL, n
    /// STRING NOT NULL, z INT NULL)`.
    fn typecheck_over_t_and_u(sql: &str) -> Vec<(String, RockyType, bool)> {
        let schema = || {
            source_schema(&[
                ("x", RockyType::Int32, false),
                ("n", RockyType::String, false),
                ("z", RockyType::Int32, true),
            ])
        };
        let sources = HashMap::from([("t".to_string(), schema()), ("u".to_string(), schema())]);
        let project = Project::from_models(vec![make_model("m", sql)]).unwrap();
        let graph = build_semantic_graph(&project, &HashMap::new()).unwrap();
        let result = typecheck_project_for_targets(
            &graph,
            &sources,
            &project.models,
            None,
            &TargetDialects::uniform(duckdb()),
        );
        result.typed_models["m"]
            .iter()
            .map(|c| (c.name.clone(), c.data_type.clone(), c.nullable))
            .collect()
    }

    /// [`typecheck_over_t_and_u`] with the source schemas also given to the
    /// semantic graph, which is what expands a star.
    fn star_over_t_and_u(sql: &str) -> Vec<(String, RockyType, bool)> {
        let schema = || {
            source_schema(&[
                ("x", RockyType::Int32, false),
                ("n", RockyType::String, false),
                ("z", RockyType::Int32, true),
            ])
        };
        let sources = HashMap::from([("t".to_string(), schema()), ("u".to_string(), schema())]);
        let project = Project::from_models(vec![make_model("m", sql)]).unwrap();
        let graph = build_semantic_graph(&project, &column_infos(&sources)).unwrap();
        let result = typecheck_project_for_targets(
            &graph,
            &sources,
            &project.models,
            None,
            &TargetDialects::uniform(duckdb()),
        );
        typed_columns_of(&result, "m")
    }

    /// The graph's view of typed source schemas: names and nullability.
    fn column_infos(
        sources: &HashMap<String, Vec<TypedColumn>>,
    ) -> HashMap<String, Vec<rocky_ir::ColumnInfo>> {
        sources
            .iter()
            .map(|(name, columns)| {
                let infos = columns
                    .iter()
                    .map(|col| rocky_ir::ColumnInfo {
                        name: col.name.clone(),
                        data_type: String::new(),
                        nullable: col.nullable,
                    })
                    .collect();
                (name.clone(), infos)
            })
            .collect()
    }

    fn names(rows: &[(String, RockyType, bool)]) -> Vec<&str> {
        rows.iter().map(|r| r.0.as_str()).collect()
    }

    /// #2618: `* EXCEPT` / `* EXCLUDE` drop the column from the model's
    /// output, at the top level, through a CTE and through a derived table.
    /// Before the fix the star copied every source column, so a contract
    /// that requires the dropped column passed.
    #[test]
    fn a_star_exclusion_drops_the_column() {
        let x = ("x".to_string(), RockyType::Int32, false);
        let z = ("z".to_string(), RockyType::Int32, true);
        for sql in [
            "SELECT * EXCEPT (n) FROM t",
            "SELECT * EXCLUDE (n) FROM t",
            "SELECT * EXCLUDE n FROM t",
            "SELECT * EXCLUDE (N) FROM t",
            "SELECT t.* EXCLUDE (n) FROM t",
            "WITH c AS (SELECT * EXCLUDE (n) FROM t) SELECT * FROM c",
            "WITH c AS (SELECT * FROM t) SELECT * EXCLUDE (n) FROM c",
        ] {
            let rows = star_over_t_and_u(sql);
            assert_eq!(rows, vec![x.clone(), z.clone()], "{sql}");
        }
        for sql in [
            "SELECT * FROM (SELECT * EXCLUDE (n) FROM t) AS d",
            "SELECT * EXCLUDE (n) FROM (SELECT * FROM t) AS d",
        ] {
            let rows = star_over_t_and_u(sql);
            assert_eq!(names(&rows), vec!["x", "z"], "{sql}: {rows:?}");
        }
        let rows = star_over_t_and_u("SELECT * EXCLUDE (n, z) FROM t");
        assert_eq!(rows, vec![x], "two names");
    }

    /// #2618: the contract sees the exclusion. `required = ["n"]` over
    /// `* EXCEPT (n)` is the coded `E010`.
    #[test]
    fn a_contract_requiring_an_excluded_column_is_refused() {
        let contract = CompilerContract {
            columns: vec![],
            rules: ContractRules {
                required: vec!["n".to_string()],
                ..ContractRules::default()
            },
        };
        let typed = |sql: &str| -> Vec<TypedColumn> {
            star_over_t_and_u(sql)
                .into_iter()
                .map(|(name, data_type, nullable)| TypedColumn {
                    name,
                    data_type,
                    nullable,
                })
                .collect()
        };
        let diags = validate_contract("m", &typed("SELECT * EXCEPT (n) FROM t"), &contract);
        assert!(diags.iter().any(|d| &*d.code == "E010"), "{diags:?}");
        let diags = validate_contract("m", &typed("SELECT * FROM t"), &contract);
        assert!(diags.is_empty(), "control: {diags:?}");
    }

    /// #2618: `* REPLACE (expr AS col)` keeps the column's name and position
    /// but not the source column's type or NOT NULL.
    #[test]
    fn a_star_replace_does_not_keep_the_source_type() {
        let rows = star_over_t_and_u("SELECT * REPLACE (CAST(x AS VARCHAR) AS x) FROM t");
        assert_eq!(names(&rows), vec!["x", "n", "z"], "{rows:?}");
        // The replacement's own type, read by inference in the star's scope.
        assert_eq!(rows[0].1, RockyType::String, "{rows:?}");
        assert_eq!(rows[1], ("n".to_string(), RockyType::String, false));
        // A NULL replacement of a NOT NULL column is nullable.
        for sql in [
            "SELECT * REPLACE (NULL AS x) FROM t",
            "WITH c AS (SELECT * REPLACE (NULL AS x) FROM t) SELECT * FROM c",
            "WITH c AS (SELECT * REPLACE (NULL AS x) FROM t) SELECT x FROM c",
            "SELECT * FROM (SELECT * REPLACE (NULL AS x) FROM t) AS d",
        ] {
            let rows = star_over_t_and_u(sql);
            let x = rows.iter().find(|r| r.0 == "x").expect(sql);
            assert!(x.2, "{sql}: x must be nullable: {rows:?}");
            assert_ne!(x.1, RockyType::Int32, "{sql}: {rows:?}");
        }
    }

    /// #2618 red team: a modifier on a qualified star applies to its own
    /// relation only. `t.* EXCEPT (n), u.*` keeps `u.n` and every column a
    /// contract may require. An unqualified star beside another star cannot
    /// be split by relation, so its columns are unknown, not over-claimed.
    #[test]
    fn a_qualified_star_modifier_applies_to_its_own_relation() {
        for sql in [
            "SELECT t.* EXCEPT (n), u.* FROM t JOIN u ON t.x = u.x",
            "SELECT a.* EXCLUDE (n), b.* FROM t AS a JOIN u AS b ON a.x = b.x",
        ] {
            let rows = star_over_t_and_u(sql);
            assert_eq!(names(&rows), vec!["x", "z", "n"], "{sql}: {rows:?}");
            let contract = CompilerContract {
                columns: vec![],
                rules: ContractRules {
                    required: vec!["x".to_string(), "n".to_string()],
                    ..ContractRules::default()
                },
            };
            let typed: Vec<TypedColumn> = rows
                .into_iter()
                .map(|(name, data_type, nullable)| TypedColumn {
                    name,
                    data_type,
                    nullable,
                })
                .collect();
            let diags = validate_contract("m", &typed, &contract);
            assert!(diags.is_empty(), "{sql}: {diags:?}");
        }
        let rows = star_over_t_and_u("SELECT *, t.* EXCLUDE (n) FROM t");
        assert!(rows.is_empty(), "{rows:?}");
    }

    /// #2618 red team: an outer `EXCLUDE` over an inner `REPLACE` drops the
    /// column, and a column a body excludes and then re-adds is kept.
    #[test]
    fn star_modifiers_compose_across_layers() {
        let rows =
            star_over_t_and_u("SELECT * EXCLUDE (x) FROM (SELECT * REPLACE (1 AS x) FROM t) AS d");
        assert_eq!(names(&rows), vec!["n", "z"], "{rows:?}");
        let rows = star_over_t_and_u(
            "WITH c AS (SELECT * EXCLUDE (n), UPPER(n) AS n FROM t) SELECT * FROM c",
        );
        let mut got = names(&rows);
        got.sort_unstable();
        assert_eq!(got, vec!["n", "x", "z"], "{rows:?}");
    }

    /// #2618: a star over an upstream model applies the exclusion too.
    #[test]
    fn a_star_exclusion_over_a_model_drops_the_column() {
        let sources = HashMap::from([(
            "t".to_string(),
            source_schema(&[
                ("x", RockyType::Int32, false),
                ("n", RockyType::String, false),
            ]),
        )]);
        let project = Project::from_models(vec![
            make_model("up", "SELECT x, n FROM t"),
            make_model("m", "SELECT * EXCLUDE (n) FROM up"),
        ])
        .unwrap();
        let graph = build_semantic_graph(&project, &column_infos(&sources)).unwrap();
        let result = typecheck_project_for_targets(
            &graph,
            &sources,
            &project.models,
            None,
            &TargetDialects::uniform(duckdb()),
        );
        assert_eq!(
            typed_columns_of(&result, "m"),
            vec![("x".to_string(), RockyType::Int32, false)]
        );
    }

    /// #2307: a CTE named like a source shadows it. The column comes from the
    /// CTE body (`u.n`, a STRING), never from the same-named source `t` (INT).
    #[test]
    fn a_cte_named_like_a_source_does_not_take_the_sources_types() {
        for sql in [
            "WITH t AS (SELECT n AS x FROM u) SELECT x FROM t",
            // Aliased, qualified and nested forms of the same read.
            "WITH t AS (SELECT n AS x FROM u) SELECT a.x FROM t AS a",
            "WITH t AS (SELECT n AS x FROM u) SELECT t.x AS x FROM t",
            "WITH t AS (SELECT n AS x FROM u), w AS (SELECT x FROM t) SELECT x FROM t",
            // The inner `t` is the source; the outer `t` is the CTE.
            "WITH t AS (SELECT n AS x FROM t) SELECT x FROM t",
        ] {
            let rows = typecheck_over_t_and_u(sql);
            assert_eq!(rows.len(), 1, "{sql}: {rows:?}");
            assert_ne!(rows[0].1, RockyType::Int32, "{sql}: {rows:?}");
        }
    }

    type Cols<'a> = &'a [(&'a str, RockyType, bool)];

    /// Typecheck one model `m` over the given `(name, columns)` sources.
    fn typecheck_over(sql: &str, tables: &[(&str, Cols)]) -> Vec<(String, RockyType, bool)> {
        let sources: HashMap<_, _> = tables
            .iter()
            .map(|(name, cols)| (name.to_string(), source_schema(cols)))
            .collect();
        let project = Project::from_models(vec![make_model("m", sql)]).unwrap();
        let graph = build_semantic_graph(&project, &HashMap::new()).unwrap();
        let result = typecheck_project_with_models(&graph, &sources, None, &project.models, None);
        result.typed_models["m"]
            .iter()
            .map(|c| (c.name.clone(), c.data_type.clone(), c.nullable))
            .collect()
    }

    /// #2307: the physical origin a CTE read resolves to is not re-resolved
    /// through the OUTER query's aliases. `customers AS orders` must not
    /// capture `orders.n` read through the CTE.
    #[test]
    fn an_outer_alias_does_not_capture_a_cte_origin() {
        let orders: &[(&str, RockyType, bool)] = &[
            ("id", RockyType::Int32, false),
            ("n", RockyType::String, false),
        ];
        let customers: &[(&str, RockyType, bool)] = &[
            ("id", RockyType::Int32, false),
            ("n", RockyType::Int32, true),
        ];
        let rows = typecheck_over(
            "WITH c AS (SELECT n AS x FROM orders) \
             SELECT c.x FROM c JOIN customers AS orders ON c.x = orders.id",
            &[("orders", orders), ("customers", customers)],
        );
        assert_eq!(rows.len(), 1, "{rows:?}");
        assert_eq!(rows[0].1, RockyType::String, "{rows:?}");
        assert!(!rows[0].2, "{rows:?}");
    }

    /// #2307: row-selection edges through a CTE are not captured either.
    #[test]
    fn an_outer_alias_does_not_capture_a_cte_row_selection_origin() {
        let sql = "WITH c AS (SELECT n AS x FROM orders) \
                   SELECT c.x FROM c JOIN customers AS orders ON c.x = orders.id WHERE c.x > 0";
        let project = Project::from_models(vec![make_model("m", sql)]).unwrap();
        let graph = build_semantic_graph(&project, &HashMap::new()).unwrap();
        let from_customers_n = graph
            .row_selection_edges
            .iter()
            .any(|e| &*e.source.model == "customers" && &*e.source.column == "n");
        assert!(!from_customers_n, "{:?}", graph.row_selection_edges);
        assert!(
            graph
                .row_selection_edges
                .iter()
                .any(|e| &*e.source.model == "orders" && &*e.source.column == "n"),
            "{:?}",
            graph.row_selection_edges
        );
    }

    /// #2307: a CTE body column from the null-supplying side of an outer join
    /// is nullable in the model, though the source column is NOT NULL.
    #[test]
    fn a_cte_body_outer_join_column_stays_nullable() {
        let o: &[(&str, RockyType, bool)] = &[("id", RockyType::Int32, false)];
        let p: &[(&str, RockyType, bool)] = &[
            ("oid", RockyType::Int32, false),
            ("y", RockyType::Int32, false),
        ];
        for sql in [
            "WITH a AS (SELECT o.id, p.y FROM o LEFT JOIN p ON o.id = p.oid) SELECT y FROM a",
            "WITH a AS (SELECT o.id, p.y FROM o LEFT JOIN p ON o.id = p.oid) SELECT a.y FROM a",
            "WITH a AS (SELECT o.id, p.y AS yy FROM o LEFT JOIN p ON o.id = p.oid), \
             b AS (SELECT yy FROM a) SELECT yy FROM b",
        ] {
            let rows = typecheck_over(sql, &[("o", o), ("p", p)]);
            assert_eq!(rows.len(), 1, "{sql}: {rows:?}");
            assert!(rows[0].2, "{sql}: {rows:?}");
        }
        // The preserved side stays NOT NULL.
        let rows = typecheck_over(
            "WITH a AS (SELECT o.id, p.y FROM o LEFT JOIN p ON o.id = p.oid) SELECT id FROM a",
            &[("o", o), ("p", p)],
        );
        assert!(!rows[0].2, "{rows:?}");
    }

    /// #2307: a recursive CTE's column is nullable when its recursive branch
    /// can supply NULL, whatever the anchor says.
    #[test]
    fn a_recursive_cte_column_is_nullable_when_a_branch_can_be_null() {
        let o: &[(&str, RockyType, bool)] = &[
            ("id", RockyType::Int32, false),
            ("z", RockyType::Int32, true),
        ];
        let rows = typecheck_over(
            "WITH RECURSIVE r AS (SELECT id, id AS v FROM o \
             UNION ALL SELECT r.id, o.z FROM r JOIN o ON r.id = o.id) SELECT v FROM r",
            &[("o", o)],
        );
        assert_eq!(rows.len(), 1, "{rows:?}");
        assert!(rows[0].2, "{rows:?}");
    }

    /// #2307: a CTE with another name leaves the source read alone.
    #[test]
    fn a_non_shadowing_cte_keeps_source_types() {
        let rows = typecheck_over_t_and_u("WITH c AS (SELECT n FROM u) SELECT x FROM t");
        assert_eq!(rows[0].1, RockyType::Int32, "{rows:?}");
        let rows = typecheck_over_t_and_u("SELECT x FROM t");
        assert_eq!(rows[0].1, RockyType::Int32, "{rows:?}");
    }

    /// #2307: a column read through a CTE takes the type of the CTE body's
    /// column, traced to the physical table at the end of the chain.
    #[test]
    fn a_cte_column_takes_the_type_of_its_body_column() {
        for (sql, want, nullable) in [
            // Shadowed name: the body reads `u.n` (STRING), not source `t`.
            (
                "WITH t AS (SELECT n AS x FROM u) SELECT x FROM t",
                RockyType::String,
                false,
            ),
            // Import CTE: `SELECT *` over the same-named source passes through.
            (
                "WITH t AS (SELECT * FROM t) SELECT x FROM t",
                RockyType::Int32,
                false,
            ),
            (
                "WITH t AS (SELECT * FROM t) SELECT z FROM t",
                RockyType::Int32,
                true,
            ),
            // A chain of CTEs traces to the physical table at its end.
            (
                "WITH a AS (SELECT n AS x FROM u), b AS (SELECT x AS y FROM a) SELECT y FROM b",
                RockyType::String,
                false,
            ),
            (
                "WITH a AS (SELECT * FROM t), b AS (SELECT * FROM a) SELECT z FROM b",
                RockyType::Int32,
                true,
            ),
        ] {
            let rows = typecheck_over_t_and_u(sql);
            assert_eq!(rows.len(), 1, "{sql}: {rows:?}");
            assert_eq!(rows[0].1, want, "{sql}: {rows:?}");
            assert_eq!(rows[0].2, nullable, "{sql}: {rows:?}");
        }
    }

    /// #2307: a transform inside the CTE body reaches the outer column's
    /// type; the outer column never copies the pre-transform source type.
    #[test]
    fn a_transform_in_a_cte_body_types_the_outer_column() {
        for (sql, want) in [
            (
                "WITH c AS (SELECT CAST(n AS INT) AS x FROM u) SELECT x FROM c",
                RockyType::Int32,
            ),
            (
                "WITH c AS (SELECT TRY_CAST(n AS INT) AS x FROM u) SELECT x FROM c",
                RockyType::Int32,
            ),
            (
                "WITH c AS (SELECT SUM(z) AS s FROM u) SELECT s FROM c",
                RockyType::Int64,
            ),
        ] {
            let rows = typecheck_over_t_and_u(sql);
            assert_eq!(rows.len(), 1, "{sql}: {rows:?}");
            assert_eq!(rows[0].1, want, "{sql}: {rows:?}");
            // A cast can fail and a SUM over no rows is NULL.
            assert!(rows[0].2, "{sql}: {rows:?}");
        }
    }

    /// #2307: `SELECT *` over an import CTE (`WITH orders AS (SELECT * FROM
    /// orders)`) expands the upstream model's columns with their types, so a
    /// `time_column` the upstream projects does not raise E020.
    #[test]
    fn a_star_over_an_import_cte_keeps_the_upstream_columns_and_types() {
        let ti = make_time_interval_select_star_model(
            "ti",
            "ts",
            "WITH orders AS (SELECT * FROM orders) SELECT * FROM orders \
             WHERE ts >= @start_date AND ts < @end_date",
        );
        let models = vec![
            make_model("orders", "SELECT id, ts FROM source.raw.base"),
            ti,
        ];
        let project = Project::from_models(models).unwrap();
        let external = HashMap::from([(
            "source.raw.base".to_string(),
            vec![
                rocky_ir::ColumnInfo {
                    name: "id".to_string(),
                    data_type: "BIGINT".to_string(),
                    nullable: false,
                },
                rocky_ir::ColumnInfo {
                    name: "ts".to_string(),
                    data_type: "DATE".to_string(),
                    nullable: false,
                },
            ],
        )]);
        let graph = build_semantic_graph(&project, &external).unwrap();
        let typed_sources = HashMap::from([(
            "source.raw.base".to_string(),
            source_schema(&[
                ("id", RockyType::Int64, false),
                ("ts", RockyType::Date, false),
            ]),
        )]);
        let result =
            typecheck_project_with_models(&graph, &typed_sources, None, &project.models, None);
        let ti_cols = &result.typed_models["ti"];
        let ts = ti_cols.iter().find(|c| c.name == "ts");
        assert_eq!(
            ts.map(|c| &c.data_type),
            Some(&RockyType::Date),
            "{ti_cols:?}"
        );
        assert!(ti_cols.iter().any(|c| c.name == "id"), "{ti_cols:?}");
        assert!(
            !result.diagnostics.iter().any(|d| &*d.code == "E020"),
            "{:?}",
            result.diagnostics
        );
    }

    /// #2303: a set operation is typed by combining its branches by
    /// position. A column is non-null only when it is non-null in every branch.
    #[test]
    fn set_operation_nullability_golden() {
        for (sql, nullable) in [
            // A fallible cast in the first, the second or both branches.
            (
                "SELECT CAST(n AS INT) AS c FROM t UNION ALL SELECT CAST(n AS INT) FROM u",
                true,
            ),
            (
                "SELECT CAST(x AS INT) AS c FROM t UNION ALL SELECT CAST(n AS INT) FROM u",
                true,
            ),
            (
                "SELECT CAST(n AS INT) AS c FROM t UNION ALL SELECT CAST(x AS INT) FROM u",
                true,
            ),
            // Two non-null direct columns stay non-null.
            ("SELECT x AS c FROM t UNION SELECT x FROM u", false),
            ("SELECT x AS c FROM t UNION ALL SELECT x FROM u", false),
            // One nullable branch makes the column nullable, on either side.
            ("SELECT x AS c FROM t UNION ALL SELECT z FROM u", true),
            ("SELECT z AS c FROM t UNION ALL SELECT x FROM u", true),
            // INTERSECT and EXCEPT.
            ("SELECT x AS c FROM t INTERSECT SELECT x FROM u", false),
            (
                "SELECT x AS c FROM t INTERSECT SELECT CAST(n AS INT) FROM u",
                true,
            ),
            ("SELECT x AS c FROM t EXCEPT SELECT x FROM u", false),
            (
                "SELECT CAST(n AS INT) AS c FROM t EXCEPT SELECT x FROM u",
                true,
            ),
            // Nested: parenthesised and chained set operations.
            (
                "SELECT x AS c FROM t UNION ALL (SELECT x FROM u UNION ALL SELECT CAST(n AS INT) FROM u)",
                true,
            ),
            (
                "(SELECT x AS c FROM t UNION SELECT x FROM u) EXCEPT SELECT x FROM u",
                false,
            ),
            (
                "SELECT x AS c FROM t UNION ALL SELECT x FROM u UNION ALL SELECT z FROM u",
                true,
            ),
            // A COUNT in one branch and a nullable SUM in the other.
            (
                "SELECT COUNT(x) AS c FROM t UNION ALL SELECT SUM(x) FROM u",
                true,
            ),
            // A set operation inside a CTE.
            (
                "WITH w AS (SELECT CAST(n AS INT) AS c FROM t UNION ALL SELECT x FROM u) \
                 SELECT c FROM w",
                true,
            ),
        ] {
            let rows = typecheck_over_t_and_u(sql);
            assert_eq!(rows.len(), 1, "{sql}: {rows:?}");
            assert_eq!(rows[0].0, "c", "{sql}: {rows:?}");
            assert_eq!(rows[0].2, nullable, "{sql}: {rows:?}");
        }
    }

    /// #2303: the output name comes from the first branch, and the type is
    /// the common supertype, `Unknown` when the branches have none.
    #[test]
    fn set_operation_names_and_types() {
        let rows = typecheck_over_t_and_u(
            "SELECT x AS first_name, n AS second_name FROM t \
             UNION ALL SELECT x AS other, n AS another FROM u",
        );
        assert_eq!(
            rows,
            vec![
                ("first_name".to_string(), RockyType::Int32, false),
                ("second_name".to_string(), RockyType::String, false),
            ]
        );
        // INT with STRING has no common supertype.
        let rows = typecheck_over_t_and_u("SELECT x AS c FROM t UNION ALL SELECT n FROM u");
        assert_eq!(rows[0].1, RockyType::Unknown, "{rows:?}");
        // A fallible cast to INT in one branch, a plain INT column in the other.
        let rows =
            typecheck_over_t_and_u("SELECT CAST(n AS INT) AS c FROM t UNION ALL SELECT x FROM u");
        assert_eq!(rows[0].1, RockyType::Int32, "{rows:?}");
    }

    /// #2661: set-operation branch types with no common supertype are the
    /// warning `W072` on every dialect, one per column. Numeric sets, agreeing
    /// branches and an unknown branch stay silent.
    #[test]
    fn set_operation_branch_types_with_no_common_type_warn() {
        let w072 = |sql: &str, dialect: OperandTarget| -> Vec<Diagnostic> {
            let schema = || {
                source_schema(&[
                    ("x", RockyType::Int32, false),
                    ("n", RockyType::String, false),
                    ("f", RockyType::Float64, false),
                    ("d", RockyType::Date, false),
                    ("ts", RockyType::Timestamp, false),
                    (
                        "dc",
                        RockyType::Decimal {
                            precision: 10,
                            scale: 2,
                        },
                        false,
                    ),
                    ("arr", RockyType::Array(Box::new(RockyType::Int32)), false),
                    ("arr64", RockyType::Array(Box::new(RockyType::Int64)), false),
                    ("s", RockyType::String, false),
                    ("tsn", RockyType::TimestampNtz, false),
                ])
            };
            let sources = HashMap::from([("t".to_string(), schema()), ("u".to_string(), schema())]);
            let project = Project::from_models(vec![make_model("m", sql)]).unwrap();
            let graph = build_semantic_graph(&project, &HashMap::new()).unwrap();
            typecheck_project_for_targets(
                &graph,
                &sources,
                &project.models,
                None,
                &TargetDialects::uniform(dialect),
            )
            .diagnostics
            .into_iter()
            .filter(|d| &*d.code == "W072")
            .collect()
        };
        for dialect in [
            OperandDialect::DuckDb,
            OperandDialect::BigQuery,
            OperandDialect::Snowflake,
        ] {
            let found = w072(
                "SELECT x AS c FROM t UNION ALL SELECT n FROM u",
                Some(dialect).into(),
            );
            assert_eq!(found.len(), 1, "{dialect:?}: {found:?}");
            assert_eq!(
                found[0].severity,
                crate::diagnostic::Severity::Warning,
                "{found:?}"
            );
            assert!(found[0].message.contains("`c`"), "{found:?}");
        }
        for sql in [
            // A third branch, through a nested set operation.
            "SELECT x AS c FROM t UNION ALL (SELECT x FROM u UNION ALL SELECT n FROM u)",
            "SELECT x AS c, n AS d FROM t INTERSECT SELECT x, x FROM u",
            // Rocky has no common type for DATE with TIMESTAMP. DuckDB casts
            // the date; BigQuery coerces a DATE only to DATETIME.
            "SELECT d AS c FROM t UNION ALL SELECT ts FROM u",
            // A string literal is not judged, but the other branches are.
            "SELECT d AS c FROM t UNION ALL SELECT ts FROM u UNION ALL SELECT '2024-01-01' FROM u",
            // A string column is not a literal: BigQuery refuses DATE with it.
            "SELECT d AS c FROM t UNION ALL SELECT s FROM u",
            // A composite with a scalar.
            "SELECT arr AS c FROM t UNION ALL SELECT n FROM u",
            // A string literal with an integer is a string.
            "SELECT x AS c FROM t UNION ALL SELECT 'N/A' FROM u",
            // A literal inside a right-nested set operation, beside a
            // conflict in the second column.
            "SELECT d AS c, x AS e FROM t UNION ALL (SELECT '2024-01-01', s FROM u UNION ALL SELECT d, x FROM u)",
        ] {
            assert_eq!(w072(sql, duckdb()).len(), 1, "{sql}");
        }
        {
            let sql = "SELECT d AS c, x AS e FROM t UNION ALL (SELECT '2024-01-01', s FROM u UNION ALL SELECT d, x FROM u)";
            let found = w072(sql, duckdb());
            assert!(found[0].message.contains("`e`"), "{found:?}");
        }
        for sql in [
            "SELECT x AS c FROM t UNION ALL SELECT x FROM u",
            "SELECT x AS c FROM t UNION ALL SELECT f FROM u",
            // Rocky has no common type for a float with a decimal, but every
            // warehouse runs it: numeric sets are exempt.
            "SELECT f AS c FROM t UNION ALL SELECT dc FROM u",
            // The same composite kind, and a quoted literal with a date.
            "SELECT arr AS c FROM t UNION ALL SELECT arr64 FROM u",
            "SELECT d AS c FROM t UNION ALL SELECT '2024-01-01' FROM u",
            "SELECT d AS c FROM t UNION ALL SELECT ('2024-01-01') FROM u",
            "SELECT ts AS c FROM t UNION ALL SELECT '2024-01-01 00:00:00' FROM u",
            "SELECT tsn AS c FROM t UNION ALL SELECT '2024-01-01 00:00:00' FROM u",
            "SELECT x AS c FROM t UNION ALL SELECT NULL FROM u",
            "SELECT x AS c FROM t UNION ALL SELECT missing FROM u",
            "SELECT x AS c FROM t",
        ] {
            assert!(w072(sql, duckdb()).is_empty(), "{sql}");
        }
        // #2810: a set operation below the model's own query body.
        for (sql, place) in [
            (
                "WITH w AS (SELECT x AS c FROM t UNION ALL SELECT n FROM u) SELECT c FROM w",
                "in CTE `w`",
            ),
            // An unused CTE, and one that reads an earlier CTE.
            (
                "WITH w AS (SELECT x AS c FROM t UNION ALL SELECT n FROM u) SELECT x FROM t",
                "in CTE `w`",
            ),
            (
                "WITH a AS (SELECT n AS c FROM t), b AS (SELECT x AS c FROM t UNION ALL \
                 SELECT c FROM a) SELECT c FROM b",
                "in CTE `b`",
            ),
            (
                "WITH o AS (WITH w AS (SELECT x AS c FROM t UNION ALL SELECT n FROM u) \
                 SELECT c FROM w) SELECT c FROM o",
                "in CTE `w`",
            ),
            (
                "SELECT c FROM (SELECT x AS c FROM t UNION ALL SELECT n FROM u) AS w",
                "in a subquery",
            ),
            (
                "SELECT t.x FROM t JOIN (SELECT x AS c FROM t UNION ALL SELECT n FROM u) AS w \
                 ON w.c = t.x",
                "in a subquery",
            ),
            (
                "SELECT x FROM t WHERE x IN (SELECT x FROM t UNION ALL SELECT n FROM u)",
                "in a subquery",
            ),
            (
                "SELECT x FROM t WHERE EXISTS (SELECT x FROM t UNION ALL SELECT n FROM u)",
                "in a subquery",
            ),
            (
                "SELECT (SELECT x FROM t UNION ALL SELECT n FROM u) AS c FROM t",
                "in a subquery",
            ),
            (
                "SELECT x FROM t ORDER BY (SELECT x FROM t UNION ALL SELECT n FROM u)",
                "in a subquery",
            ),
            // A subquery inside a branch of the model's set operation.
            (
                "SELECT x FROM t UNION ALL SELECT c FROM \
                 (SELECT x AS c FROM t UNION ALL SELECT n FROM u) AS w",
                "in a subquery",
            ),
            // A subquery reads the CTE in scope around it.
            (
                "WITH a AS (SELECT n AS c FROM t) SELECT x FROM t WHERE x IN \
                 (SELECT x FROM t UNION ALL SELECT c FROM a)",
                "in a subquery",
            ),
            // The whole set cannot be typed (`BY NAME`); the part can.
            (
                "(SELECT x AS c FROM t UNION ALL SELECT n FROM u) UNION ALL BY NAME \
                 SELECT x AS c FROM t",
                "set operation give",
            ),
        ] {
            let found = w072(sql, duckdb());
            assert_eq!(found.len(), 1, "{sql}: {found:?}");
            assert!(found[0].message.contains(place), "{sql}: {found:?}");
        }
        // Two set operations, two warnings.
        let sql = "WITH w AS (SELECT x AS c FROM t UNION ALL SELECT n FROM u) \
                   SELECT d AS c FROM t UNION ALL SELECT s FROM u";
        assert_eq!(w072(sql, duckdb()).len(), 2, "{sql}");
        // The same exemptions below the query body, and no guess from a
        // table that a CTE hides.
        for sql in [
            "WITH w AS (SELECT x AS c FROM t UNION ALL SELECT f FROM u) SELECT c FROM w",
            "WITH w AS (SELECT x AS c FROM t UNION ALL SELECT missing FROM u) SELECT c FROM w",
            "SELECT c FROM (SELECT d AS c FROM t UNION ALL SELECT '2024-01-01' FROM u) AS w",
            // `t` is the CTE of strings, not the source with an integer `x`.
            "WITH t AS (SELECT n AS x FROM u) SELECT x FROM t WHERE x IN \
             (SELECT x FROM t UNION ALL SELECT n FROM u)",
            // A CTE Rocky cannot infer still hides the source.
            "WITH t AS (VALUES (1)), w AS (SELECT x AS c FROM t UNION ALL SELECT n FROM u) \
             SELECT c FROM w",
            // A recursive CTE reads itself, not the source `t`.
            "WITH RECURSIVE t AS (SELECT n AS x FROM u UNION ALL SELECT x FROM t) \
             SELECT x FROM t",
            // An outer column in a correlated subquery is not resolved.
            "SELECT x FROM t AS o WHERE EXISTS (SELECT o.x UNION ALL SELECT n FROM u)",
        ] {
            assert!(w072(sql, duckdb()).is_empty(), "{sql}");
        }
    }

    /// #2304: lineage reads a CTE column as the same-named column of a source
    /// or model, so a CTE that shadows one (`WITH t AS (...) SELECT x FROM t`)
    /// shows the outer `Direct` column the table's type. With a set operation
    /// inside the CTE that type can be wrong; without one it must not change.
    #[test]
    fn set_operation_in_cte_does_not_keep_the_shadowed_type() {
        // Not shadowing: lineage has no source column, so the type is Unknown.
        for sql in [
            "WITH w AS (SELECT x AS c FROM t UNION ALL SELECT n FROM u) SELECT c FROM w",
            "SELECT c FROM (SELECT x AS c FROM t UNION ALL SELECT n FROM u) AS w",
        ] {
            let rows = typecheck_over_t_and_u(sql);
            assert_eq!(rows[0].1, RockyType::Unknown, "{sql}: {rows:?}");
        }
        // Shadowing source `t`: INT with STRING has no common type.
        let rows = typecheck_over_t_and_u(
            "WITH t AS (SELECT x FROM t UNION ALL SELECT n FROM u) SELECT x FROM t",
        );
        assert_eq!(rows[0].1, RockyType::Unknown, "{rows:?}");
        // Branches that agree keep their type.
        let rows = typecheck_over_t_and_u(
            "WITH t AS (SELECT x FROM u UNION ALL SELECT x FROM u) SELECT x FROM t",
        );
        assert_eq!(rows, vec![("x".to_string(), RockyType::Int32, false)]);
        // No set operation: type and nullability do not change.
        let rows = typecheck_over_t_and_u("WITH t AS (SELECT x FROM u) SELECT x FROM t");
        assert_eq!(rows, vec![("x".to_string(), RockyType::Int32, false)]);
    }

    /// #2304: when inference fails, a `Direct` column of a model with a set
    /// operation does not keep the first branch's type.
    #[test]
    fn uninferable_set_operation_types_direct_column_unknown() {
        let rows = typecheck_over_t_and_u("SELECT x AS c FROM t UNION ALL VALUES ('a')");
        assert_eq!(rows[0].1, RockyType::Unknown, "{rows:?}");
        assert!(rows[0].2, "{rows:?}");
        // Without a set operation a plain query keeps its type.
        let rows = typecheck_over_t_and_u("SELECT x AS c FROM t");
        assert_eq!(rows[0].1, RockyType::Int32, "{rows:?}");
    }

    /// #2303: branches that cannot be paired by position give no answer. The
    /// safety net then makes every column nullable and a non-Direct column
    /// Unknown, so no NOT NULL claim survives.
    #[test]
    fn uninferable_query_claims_no_not_null() {
        // Different column counts.
        let rows = typecheck_over_t_and_u(
            "SELECT CAST(n AS INT) AS c, x AS d FROM t UNION ALL SELECT x FROM u",
        );
        for (name, ty, nullable) in &rows {
            assert!(*nullable, "{name}: {rows:?}");
            if name == "c" {
                assert_eq!(*ty, RockyType::Unknown, "{rows:?}");
            }
        }
        // A `VALUES` branch is a query form inference does not read.
        let rows = typecheck_over_t_and_u("SELECT CAST(n AS INT) AS c FROM t UNION ALL VALUES (1)");
        assert!(rows[0].2, "{rows:?}");
    }

    /// #2303: a fallible cast inside a UNION fails a `nullable = false`
    /// contract (E012).
    #[test]
    fn fallible_cast_in_union_fails_not_null_contract() {
        let contract = |nullable| CompilerContract {
            columns: vec![ContractColumn {
                name: "c".to_string(),
                type_name: Some("Int32".to_string()),
                nullable: Some(nullable),
                description: None,
            }],
            rules: ContractRules::default(),
        };
        let typed = |sql: &str| {
            let sources = HashMap::from([(
                "t".to_string(),
                source_schema(&[
                    ("n", RockyType::String, false),
                    ("x", RockyType::Int32, false),
                ]),
            )]);
            let project = Project::from_models(vec![make_model("m", sql)]).unwrap();
            let graph = build_semantic_graph(&project, &HashMap::new()).unwrap();
            typecheck_project_with_models(&graph, &sources, None, &project.models, None)
                .typed_models["m"]
                .clone()
        };
        let fallible = typed("SELECT x AS c FROM t UNION ALL SELECT CAST(n AS INT) FROM t");
        assert!(
            validate_contract("m", &fallible, &contract(false))
                .iter()
                .any(|d| &*d.code == "E012")
        );
        let safe = typed("SELECT x AS c FROM t UNION ALL SELECT x FROM t");
        assert!(
            !validate_contract("m", &safe, &contract(false))
                .iter()
                .any(|d| &*d.code == "E012")
        );
    }

    /// #2303 red team: a set operation whose columns are all nullable still
    /// runs inference, so it does not keep the first branch's concrete type.
    #[test]
    fn all_nullable_union_does_not_keep_the_first_branch_type() {
        let sources = HashMap::from([(
            "t".to_string(),
            source_schema(&[
                ("z", RockyType::Int32, true),
                ("n", RockyType::String, true),
            ]),
        )]);
        let project = Project::from_models(vec![make_model(
            "m",
            "SELECT z AS c FROM t UNION ALL SELECT n FROM t",
        )])
        .unwrap();
        let graph = build_semantic_graph(&project, &HashMap::new()).unwrap();
        let typed = typecheck_project_with_models(&graph, &sources, None, &project.models, None)
            .typed_models["m"]
            .clone();
        let c = typed.iter().find(|col| col.name == "c").unwrap();
        assert_ne!(c.data_type, RockyType::Int32, "{c:?}");
        assert!(c.nullable);
        assert!(super::sql_mentions_set_operation(
            "select a from t Union select b from u"
        ));
        assert!(!super::sql_mentions_set_operation(
            "select unionized from t"
        ));
    }

    /// #2299 at the expression level: decimal narrowing, an unknown input and
    /// the safe conversions.
    #[test]
    fn cast_fallibility_by_source_type() {
        let d = |precision, scale| RockyType::Decimal { precision, scale };
        let mut scope = TypeScope::with_target(duckdb());
        for (name, ty) in [
            ("d102", d(10, 2)),
            ("i64", RockyType::Int64),
            ("f64", RockyType::Float64),
            ("dt", RockyType::Date),
            ("ts", RockyType::Timestamp),
            ("b", RockyType::Boolean),
            ("u", RockyType::Unknown),
        ] {
            scope
                .columns
                .insert(CiKey::owned(name.to_string()), (ty, false));
        }
        for (expr, nullable) in [
            ("CAST(d102 AS DECIMAL(12,2))", false),
            ("CAST(d102 AS DECIMAL(10,2))", false),
            ("CAST(d102 AS DECIMAL(5,2))", true),
            ("CAST(d102 AS DECIMAL(12,0))", true),
            // A product of DECIMALs is typed with the wider operand's digits,
            // a guess: the true product can overflow the target.
            ("CAST(d102 * d102 AS DECIMAL(12,2))", true),
            ("CAST(d102 * d102 AS DECIMAL(10,2))", true),
            ("CAST(d102 AS DOUBLE)", false),
            ("CAST(d102 AS BIGINT)", true),
            ("CAST(i64 AS DOUBLE)", false),
            ("CAST(i64 AS INT)", true),
            // 19 integer digits hold every 64-bit integer (#2333).
            ("CAST(i64 AS DECIMAL(20,0))", false),
            ("CAST(i64 AS DECIMAL(19,0))", false),
            ("CAST(i64 AS DECIMAL(20,2))", true),
            ("CAST(f64 AS FLOAT)", true),
            ("CAST(f64 AS BIGINT)", true),
            ("CAST(dt AS TIMESTAMP)", false),
            ("CAST(ts AS DATE)", false),
            ("CAST(dt AS INT)", true),
            ("CAST(b AS INT)", false),
            ("CAST(u AS INT)", true),
            ("CAST(u AS STRING)", true),
            ("CAST(0 AS DECIMAL(18,2))", false),
            ("CAST(1000 AS DECIMAL(5,2))", true),
            ("CAST(100 AS DECIMAL(5,2))", false),
            ("CAST(99 AS DECIMAL(5,2))", false),
            ("CAST(300 AS TINYINT)", true),
            ("CAST(100 AS TINYINT)", false),
            ("CAST(3000000000 AS INT)", true),
            ("CAST(7 AS INT)", false),
        ] {
            let (_, got) = infer_expr_type(&parse_expr(expr), &scope);
            assert_eq!(got, nullable, "{expr}");
        }
    }

    /// Golden table for #2295. Lineage used to overwrite a nested call's edge
    /// kind with the outer one, so the column's type and nullability came
    /// from the bare input column. Each row gives the old answer in a comment.
    /// The invariant: inference may wrongly say nullable, never non-null.
    #[test]
    fn nested_expression_types_and_nullability_golden() {
        for source in ["t", "cat.sch.t"] {
            let sql = format!(
                "SELECT CAST(NULLIF(x, 0) AS INT) AS a, CAST(MAX(x) AS BIGINT) AS b, \
                 MAX(LENGTH(n)) AS c, SUM(CAST(y AS DOUBLE)) AS d, COUNT(*) AS e, \
                 COUNT(x) AS f, COUNT(DISTINCT x) AS g, MAX(CAST(y AS BIGINT)) AS h, \
                 SUM(CAST(y AS DECIMAL(10,2))) AS i FROM {source}"
            );
            let expected = vec![
                // old: (Int32, false) — unsound, NULL when x = 0
                ("a".to_string(), RockyType::Int32, true),
                // old: (Int64, false) — unsound, NULL on an empty group
                ("b".to_string(), RockyType::Int64, true),
                // old: (String, true) — n's type, not an integer. LENGTH's
                // width is dialect-dependent, so Unknown over a guess.
                ("c".to_string(), RockyType::Unknown, true),
                // old: (Int64, true) — y's integer type
                ("d".to_string(), RockyType::Float64, true),
                // old: (Unknown, true) — no lineage edge
                ("e".to_string(), RockyType::Int64, false),
                // unchanged
                ("f".to_string(), RockyType::Int64, false),
                // unchanged — reaches inference as "COUNT"
                ("g".to_string(), RockyType::Int64, false),
                // old: (Int32, true) — y's type, not the cast target
                ("h".to_string(), RockyType::Int64, true),
                // old: (Int64, true) — y's integer type. SUM widens a
                // DECIMAL by a dialect-dependent amount: a decimal with no
                // precision claimed (#2356; Unknown before it), scale kept
                // (#2398).
                (
                    "i".to_string(),
                    RockyType::DecimalUnsized { scale: Some(2) },
                    true,
                ),
            ];
            assert_eq!(typecheck_over_t(source, &sql), expected, "FROM {source}");
        }
    }

    /// Typecheck `sql` as model `m` over a source `t` with `d DECIMAL(10,2)
    /// NOT NULL`, `x INT NOT NULL` and `n STRING NOT NULL`.
    fn typecheck_over_decimal_t(sql: &str) -> Vec<(String, RockyType, bool)> {
        typecheck_over_decimal_t_on(sql, duckdb())
    }

    /// [`typecheck_over_decimal_t`] for a model that runs on `target`.
    fn typecheck_over_decimal_t_on(
        sql: &str,
        target: OperandTarget,
    ) -> Vec<(String, RockyType, bool)> {
        let sources = HashMap::from([(
            "t".to_string(),
            source_schema(&[
                (
                    "d",
                    RockyType::Decimal {
                        precision: 10,
                        scale: 2,
                    },
                    false,
                ),
                ("x", RockyType::Int32, false),
                ("n", RockyType::String, false),
            ]),
        )]);
        let project = Project::from_models(vec![make_model("m", sql)]).unwrap();
        let graph = build_semantic_graph(&project, &HashMap::new()).unwrap();
        let result = typecheck_project_for_targets(
            &graph,
            &sources,
            &project.models,
            None,
            &TargetDialects::uniform(target),
        );
        result.typed_models["m"]
            .iter()
            .map(|c| (c.name.clone(), c.data_type.clone(), c.nullable))
            .collect()
    }

    /// #2398: where the model may run on BigQuery or PostgreSQL, or its
    /// warehouse is not known, a decimal sum claims no scale, on the lineage
    /// path (the bare aggregate) and on the expression path (windowed, inside
    /// `COALESCE`, through a CTE) alike. On DuckDB it keeps scale 2.
    #[test]
    fn sum_over_a_decimal_claims_no_scale_without_a_scale_keeping_warehouse() {
        let sqls = [
            ("SELECT SUM(d) AS s FROM t", true),
            ("SELECT SUM(t.d) OVER (PARTITION BY n) AS s FROM t", true),
            ("SELECT COALESCE(SUM(d), 0) AS s FROM t", false),
            (
                "WITH c AS (SELECT n, SUM(d) AS s FROM t GROUP BY n) SELECT s FROM c",
                true,
            ),
        ];
        let targets: [(&str, OperandTarget, Option<u8>); 5] = [
            ("unconfigured", OperandTarget::Unconfigured, None),
            ("bigquery", Some(OperandDialect::BigQuery).into(), None),
            ("postgres", Some(OperandDialect::Postgres).into(), None),
            (
                "duckdb and bigquery",
                OperandTarget::Targets {
                    dialects: vec![OperandDialect::DuckDb, OperandDialect::BigQuery],
                    unruled: Vec::new(),
                },
                None,
            ),
            ("duckdb", duckdb(), Some(2)),
        ];
        for (label, target, scale) in targets {
            for (sql, nullable) in sqls {
                assert_eq!(
                    typecheck_over_decimal_t_on(sql, target.clone()),
                    vec![(
                        "s".to_string(),
                        RockyType::DecimalUnsized { scale },
                        nullable
                    )],
                    "{label}: {sql}"
                );
            }
        }

        // Expression inference alone, with no target in the scope.
        let scope = TypeScope::new();
        let (ty, _) = infer_expr_type(&parse_expr("SUM(CAST(1 AS DECIMAL(10,2)))"), &scope);
        assert_eq!(ty, RockyType::DecimalUnsized { scale: None });
    }

    /// #2398: each warehouse's answer, so flipping any one arm fails.
    #[test]
    fn sum_keeps_decimal_scale_per_dialect() {
        use OperandDialect as D;
        let expected = [
            (D::DuckDb, true),
            (D::Snowflake, true),
            (D::Databricks, true),
            (D::Trino, true),
            (D::SqlServer, true),
            (D::Redshift, true),
            (D::BigQuery, false),
            (D::Postgres, false),
        ];
        assert_eq!(expected.len(), OperandDialect::ALL.len());
        for (dialect, keeps) in expected {
            assert_eq!(
                sum_keeps_decimal_scale(&Some(dialect).into()),
                keeps,
                "{dialect:?}"
            );
        }
        assert!(!sum_keeps_decimal_scale(&OperandTarget::Unconfigured));
        // A target this crate has no rules for (ClickHouse) is not known.
        assert!(!sum_keeps_decimal_scale(&OperandTarget::Targets {
            dialects: vec![D::DuckDb],
            unruled: vec!["clickhouse".to_string()],
        }));
    }

    /// #2356: `SUM` over a DECIMAL is a decimal whose digits Rocky does not
    /// claim (DuckDB `DECIMAL(38,2)`, Databricks `DECIMAL(20,2)` for a
    /// `DECIMAL(10,2)` input). Before, it was the input's `Decimal(10,2)`
    /// (too narrow) at the top level and `Unknown` once wrapped. Each row
    /// goes through the full typecheck: the lineage `Aggregation` edge, and
    /// expression inference for the nested forms.
    #[test]
    fn sum_over_a_decimal_is_an_unsized_decimal() {
        let d10_2 = RockyType::Decimal {
            precision: 10,
            scale: 2,
        };
        for (sql, expected) in [
            // The bare aggregate (lineage `Aggregation` edge).
            (
                "SELECT SUM(d) AS s FROM t",
                vec![("s", RockyType::DecimalUnsized { scale: Some(2) }, true)],
            ),
            // Windowed and qualified forms.
            (
                "SELECT SUM(t.d) OVER (PARTITION BY n) AS s FROM t",
                vec![("s", RockyType::DecimalUnsized { scale: Some(2) }, true)],
            ),
            // Through a CTE: the CTE column is exact, so the read keeps it.
            (
                "WITH c AS (SELECT n, SUM(d) AS s FROM t GROUP BY n) SELECT s FROM c",
                vec![("s", RockyType::DecimalUnsized { scale: Some(2) }, true)],
            ),
            // COALESCE over an integer literal: still a decimal, now NOT NULL.
            (
                "SELECT COALESCE(SUM(d), 0) AS s FROM t",
                vec![("s", RockyType::DecimalUnsized { scale: Some(2) }, false)],
            ),
            // COALESCE with a sized decimal branch: the sum's digits are
            // still unknown, so the result is unsized, not Decimal(10,2).
            (
                "SELECT COALESCE(SUM(d), CAST(0 AS DECIMAL(10,2))) AS s FROM t",
                vec![("s", RockyType::DecimalUnsized { scale: Some(2) }, false)],
            ),
            // A cast back to DECIMAL(10,2) can overflow, and a non-ANSI cast
            // returns NULL: nullable (#2299), unchanged.
            (
                "SELECT CAST(COALESCE(SUM(d), 0) AS DECIMAL(10,2)) AS s FROM t",
                vec![("s", d10_2.clone(), true)],
            ),
            // The same with a sized default: NOT NULL before (the sum was
            // read as Decimal(10,2), so the cast looked safe), nullable now.
            (
                "SELECT CAST(COALESCE(SUM(d), CAST(0 AS DECIMAL(10,2))) AS DECIMAL(10,2)) AS s \
                 FROM t",
                vec![("s", d10_2.clone(), true)],
            ),
            // The remedy the issue names stays typed and NOT NULL.
            (
                "SELECT COALESCE(CAST(SUM(d) AS DECIMAL(10,2)), CAST(0 AS DECIMAL(10,2))) AS s \
                 FROM t",
                vec![("s", d10_2.clone(), false)],
            ),
            // #2398: a branch with another scale drops the sum's scale,
            // since a warehouse that caps the precision may cut it.
            (
                "SELECT COALESCE(SUM(d), CAST(0 AS DECIMAL(10,4))) AS s FROM t",
                vec![("s", RockyType::DecimalUnsized { scale: None }, false)],
            ),
            // A sum over a bare-DECIMAL cast has no scale to keep.
            (
                "SELECT SUM(CAST(d AS DECIMAL)) AS s FROM t",
                vec![("s", RockyType::DecimalUnsized { scale: None }, true)],
            ),
            // A cast of the sum to a bare DECIMAL can overflow: nullable
            // even with a non-null default inside.
            (
                "SELECT CAST(COALESCE(SUM(d), 0) AS DECIMAL) AS s FROM t",
                vec![("s", RockyType::DecimalUnsized { scale: None }, true)],
            ),
            // The same when the source is itself a decimal of unknown digits:
            // the sum (DuckDB `DECIMAL(38,3)`) may not fit a bare DECIMAL
            // (DuckDB `DECIMAL(18,3)`), though both types are unsized.
            (
                "SELECT CAST(COALESCE(SUM(CAST(d AS DECIMAL)), 0) AS DECIMAL) AS s FROM t",
                vec![("s", RockyType::DecimalUnsized { scale: None }, true)],
            ),
            // Integer and non-decimal sums keep their rules.
            (
                "SELECT SUM(x) AS s FROM t",
                vec![("s", RockyType::Int64, true)],
            ),
            // AVG over a decimal stays Unknown (#1238): DuckDB returns DOUBLE.
            (
                "SELECT AVG(d) AS a FROM t",
                vec![("a", RockyType::Unknown, true)],
            ),
        ] {
            let expected: Vec<(String, RockyType, bool)> = expected
                .into_iter()
                .map(|(name, ty, nullable)| (name.to_string(), ty, nullable))
                .collect();
            assert_eq!(typecheck_over_decimal_t(sql), expected, "{sql}");
        }
    }

    /// `NULLIF(x, y)` is `x` or NULL: it has the type of `x`, and is nullable,
    /// when `y` cannot widen it. Over an expression whose type is a guess
    /// (`LENGTH`), or against a value that can promote it (`0.5`, a column of
    /// another type), it stays Unknown.
    #[test]
    fn nullif_takes_the_type_of_its_first_argument() {
        let sql = "SELECT NULLIF(x, 0) AS a, NULLIF(LENGTH(n), 0) AS b, \
                   NULLIF(x, 0.5) AS c, NULLIF(x, n) AS d, NULLIF(x, x) AS e FROM t";
        let expected = vec![
            ("a".to_string(), RockyType::Int32, true),
            ("b".to_string(), RockyType::Unknown, true),
            ("c".to_string(), RockyType::Unknown, true),
            ("d".to_string(), RockyType::Unknown, true),
            ("e".to_string(), RockyType::Int32, true),
        ];
        assert_eq!(typecheck_over_t("t", sql), expected);
    }

    /// #2318: an outer MAX / SUM over a CTE column built from an expression
    /// must not take the type of the one column that expression reads.
    #[test]
    fn an_outer_aggregate_over_a_cte_expression_is_not_typed_from_its_input() {
        let sql = "WITH c AS (SELECT CASE WHEN x > 0 THEN 'hi' ELSE 'lo' END AS label, \
                   x * 1.5 AS amt FROM t) \
                   SELECT MAX(label) AS a, SUM(amt) AS b, CAST(amt AS BIGINT) AS d FROM c";
        // `x` is INT: no result may be an integer from `x`. `MAX` over the
        // all-text CASE is text, and NULL over zero rows. `SUM(amt)` reads
        // `x * 1.5`, whose type Rocky guesses, so it is Unknown (#2320).
        // `CAST(amt AS BIGINT)` is the cast's target on DuckDB.
        assert_eq!(
            typecheck_over_t("t", sql),
            vec![
                ("a".to_string(), RockyType::String, true),
                ("b".to_string(), RockyType::Unknown, true),
                ("d".to_string(), RockyType::Int64, false),
            ]
        );
        // Scenarios A and B: a wrapper over a cast or an aggregate column.
        let typed = typecheck_over_t(
            "t",
            "WITH c AS (SELECT CAST(x AS VARCHAR) AS s, COUNT(n) AS k, MAX(x) AS mx FROM t) \
             SELECT MAX(s) AS a, MAX(k) AS b, SUM(k) AS e, CAST(mx AS BIGINT) AS f FROM c",
        );
        let by_name: HashMap<_, _> = typed
            .iter()
            .map(|(n, t, nl)| (n.as_str(), (t.clone(), *nl)))
            .collect();
        // Each outer aggregate is NULL over zero rows.
        assert_eq!(by_name["a"], (RockyType::String, true));
        assert_eq!(by_name["b"], (RockyType::Int64, true));
        // `SUM` of a BIGINT is wider than BIGINT on some warehouses (DuckDB
        // HUGEINT); only that it is not text, and nullable, is pinned here.
        assert!(!matches!(by_name["e"].0, RockyType::String), "{by_name:?}");
        assert!(by_name["e"].1, "{by_name:?}");
        // MAX(x) is NULL over zero rows, so the cast of it is nullable even
        // though `x` is NOT NULL.
        assert_eq!(by_name["f"], (RockyType::Int64, true));
    }

    /// #2320: a CTE column is exact only when the expression that built it
    /// is. `LENGTH`'s width and `x * 1.5`'s type are guesses, so an outer
    /// aggregate over them is Unknown, as the same expression written inline
    /// is (#2295). A CTE column that is a cast or a bare column stays exact,
    /// also through `SELECT *` and a qualified read.
    #[test]
    fn an_outer_expression_over_a_cte_column_is_exact_only_when_the_column_is() {
        type Expected<'a> = Vec<(&'a str, RockyType, bool)>;
        let cases: Vec<(&str, Expected)> = vec![
            (
                "WITH c AS (SELECT LENGTH(n) AS l FROM t) \
                 SELECT MAX(l) AS m, MAX(c.l) AS q FROM c",
                vec![
                    ("m", RockyType::Unknown, true),
                    ("q", RockyType::Unknown, true),
                ],
            ),
            // The inline form, for comparison.
            (
                "SELECT MAX(LENGTH(n)) AS m FROM t",
                vec![("m", RockyType::Unknown, true)],
            ),
            (
                "WITH c AS (SELECT x * 1.5 AS amt FROM t) SELECT SUM(amt) AS s FROM c",
                vec![("s", RockyType::Unknown, true)],
            ),
            // Controls: a cast and a bare column keep their types.
            (
                "WITH c AS (SELECT CAST(x AS DOUBLE) AS d, x FROM t) \
                 SELECT MAX(d) AS m, MAX(c.d) AS q, MAX(x) AS mx FROM c",
                vec![
                    ("m", RockyType::Float64, true),
                    ("q", RockyType::Float64, true),
                    ("mx", RockyType::Int32, true),
                ],
            ),
            // `SELECT *` carries each column's exactness.
            (
                "WITH c AS (SELECT LENGTH(n) AS l, CAST(x AS DOUBLE) AS d FROM t), \
                 w AS (SELECT * FROM c) SELECT MAX(l) AS m, MAX(d) AS md FROM w",
                vec![
                    ("m", RockyType::Unknown, true),
                    ("md", RockyType::Float64, true),
                ],
            ),
        ];
        for (sql, expected) in cases {
            let expected: Vec<(String, RockyType, bool)> = expected
                .into_iter()
                .map(|(n, t, nl)| (n.to_string(), t, nl))
                .collect();
            assert_eq!(typecheck_over_t("t", sql), expected, "{sql}");
        }
    }

    /// DuckDB's top-n `max(x, n)` / `min(x, n)` returns a list, so inference
    /// types it `Unknown`, also through a CTE or derived table. A plain
    /// `max(x)` keeps `x`'s type.
    #[test]
    fn a_top_n_min_max_is_unknown() {
        let sources = HashMap::from([(
            "t".to_string(),
            source_schema(&[("x", RockyType::Int32, false)]),
        )]);
        for (sql, want) in [
            ("SELECT max(x, 2) AS m FROM t", RockyType::Unknown),
            ("SELECT min(x, 3) AS m FROM t", RockyType::Unknown),
            (
                "WITH c AS (SELECT max(x, 2) AS m FROM t) SELECT m FROM c",
                RockyType::Unknown,
            ),
            (
                "SELECT m FROM (SELECT min(x, 2) AS m FROM t) d",
                RockyType::Unknown,
            ),
            ("SELECT max(x) AS m FROM t", RockyType::Int32),
            (
                "WITH c AS (SELECT max(x) AS m FROM t) SELECT m FROM c",
                RockyType::Int32,
            ),
        ] {
            let inferred = infer_select_types_with_lookup(
                sql,
                &|name| sources.get(name).map(Vec::as_slice),
                &duckdb(),
            )
            .unwrap();
            assert_eq!(inferred.columns[0].data_type, want, "{sql}");
        }
    }

    /// #2320 one layer down: the exact flag an outer query reads for a CTE or
    /// derived-table column. A derived table keeps it the way a CTE does.
    #[test]
    fn a_cte_or_derived_column_built_from_a_guess_is_not_exact() {
        let sources = HashMap::from([(
            "t".to_string(),
            source_schema(&[
                ("x", RockyType::Int32, false),
                ("n", RockyType::String, false),
            ]),
        )]);
        for (sql, exact) in [
            (
                "WITH c AS (SELECT LENGTH(n) AS l FROM t) SELECT MAX(l) FROM c",
                false,
            ),
            ("SELECT MAX(l) FROM (SELECT LENGTH(n) AS l FROM t) s", false),
            (
                "SELECT MAX(s.l) FROM (SELECT LENGTH(n) AS l FROM t) s",
                false,
            ),
            (
                "SELECT MAX(l) FROM (SELECT * FROM (SELECT LENGTH(n) AS l FROM t) a) s",
                false,
            ),
            (
                "SELECT MAX(d) FROM (SELECT CAST(x AS DOUBLE) AS d FROM t) s",
                true,
            ),
            ("WITH c AS (SELECT x FROM t) SELECT MAX(x) FROM c", true),
            // A USING key is a guess when either side's is.
            (
                "SELECT MAX(l) FROM (SELECT LENGTH(n) AS l FROM t) a \
                 JOIN (SELECT LENGTH(n) AS l FROM t) b USING (l)",
                false,
            ),
            // A set operation is exact only when both branches are.
            (
                "WITH c AS (SELECT CAST(x AS DOUBLE) AS d FROM t \
                 UNION ALL SELECT CAST(n AS DOUBLE) FROM t) SELECT MAX(d) FROM c",
                true,
            ),
            (
                "WITH c AS (SELECT CAST(x AS DOUBLE) AS d FROM t \
                 UNION ALL SELECT LENGTH(n) FROM t) SELECT MAX(d) FROM c",
                false,
            ),
        ] {
            let inferred = infer_select_types_with_lookup(
                sql,
                &|name| sources.get(name).map(Vec::as_slice),
                &duckdb(),
            )
            .unwrap();
            assert_eq!(inferred.exact_type_outputs.contains(&0), exact, "{sql}");
        }
    }

    /// Golden table for #2298: expression -> (type, nullable) through direct
    /// inference. Source `t` has `x INT NOT NULL`, `n STRING NOT NULL`,
    /// `y INT NOT NULL`, plus nullable `nx INT`, `nn STRING`.
    #[test]
    fn null_preserving_scalars_golden() {
        let sources = HashMap::from([(
            "t".to_string(),
            source_schema(&[
                ("x", RockyType::Int32, false),
                ("n", RockyType::String, false),
                ("y", RockyType::Int32, false),
                ("nx", RockyType::Int32, true),
                ("nn", RockyType::String, true),
                ("f", RockyType::Float64, false),
                (
                    "d",
                    RockyType::Decimal {
                        precision: 10,
                        scale: 2,
                    },
                    false,
                ),
            ]),
        )]);
        let s = RockyType::String;
        let i64t = RockyType::Int64;
        let i32t = RockyType::Int32;
        let cases: Vec<(&str, RockyType, bool)> = vec![
            // null-preserving over non-null input: non-null
            ("UPPER(n)", s.clone(), false),
            ("LOWER(n)", s.clone(), false),
            ("TRIM(n)", s.clone(), false),
            ("LTRIM(n)", s.clone(), false),
            ("RTRIM(n)", s.clone(), false),
            ("REVERSE(n)", s.clone(), false),
            ("LENGTH(n)", i64t.clone(), false),
            ("CHAR_LENGTH(n)", i64t.clone(), false),
            ("SUBSTRING(n, 1, 2)", s.clone(), false),
            ("SUBSTR(n, 2)", s.clone(), false),
            ("LPAD(n, 5, '0')", s.clone(), false),
            ("RPAD(n, 5, '0')", s.clone(), false),
            ("CONCAT(n, 'a')", s.clone(), false),
            ("ABS(x)", i32t.clone(), false),
            ("ROUND(x)", i32t.clone(), false),
            ("FLOOR(x)", i32t.clone(), false),
            ("CEIL(x)", i32t.clone(), false),
            ("CEILING(x)", i32t.clone(), false),
            ("SIGN(x)", i32t.clone(), false),
            ("UPPER(TRIM(n))", s.clone(), false),
            // a nullable argument stays nullable
            ("UPPER(nn)", s.clone(), true),
            ("LENGTH(nn)", i64t.clone(), true),
            ("ABS(nx)", i32t.clone(), true),
            ("CONCAT(n, nn)", s.clone(), true),
            ("SUBSTRING(nn, 1, 2)", s.clone(), true),
            ("LPAD(n, 5, nn)", s.clone(), true),
            ("UPPER(NULL)", s.clone(), true),
            ("UPPER(TRIM(nn))", s.clone(), true),
            // decimal numerics stay nullable (Spark overflow gives NULL)
            (
                "ROUND(d, 1)",
                RockyType::Decimal {
                    precision: 10,
                    scale: 2,
                },
                true,
            ),
            (
                "FLOOR(d)",
                RockyType::Decimal {
                    precision: 10,
                    scale: 2,
                },
                true,
            ),
            (
                "CEIL(d)",
                RockyType::Decimal {
                    precision: 10,
                    scale: 2,
                },
                true,
            ),
            // regex SUBSTRING returns NULL on no match: nullable
            ("SUBSTRING(n FROM 'a+')", s.clone(), true),
            ("SUBSTRING(n, 'a+')", s.clone(), true),
            ("SUBSTRING(n FROM 'a' FOR '#')", s.clone(), true),
            // a string start is nullable; an integer FROM/FOR form is not
            ("SUBSTRING(n, n)", s.clone(), true),
            ("SUBSTR(n, '1')", s.clone(), true),
            ("SUBSTRING(n FROM 1 FOR 2)", s.clone(), false),
            ("LPAD(n, '5', '0')", s.clone(), true),
            // ANSI-off Spark: a non-numeric string casts to NULL
            ("ABS(n)", s.clone(), true),
            ("FLOOR(n)", s.clone(), true),
            ("ROUND(n, 1)", s.clone(), true),
            // Unknown never qualifies
            ("ABS(UNKNOWN_FN(x))", RockyType::Unknown, true),
            ("ABS((SELECT 1))", RockyType::Unknown, true),
            // float input stays non-null
            ("ABS(f)", RockyType::Float64, false),
            // not in the table: stay nullable
            ("NULLIF(x, 0)", i32t.clone(), true),
            ("x / y", RockyType::Unknown, true),
            ("x % y", RockyType::Int64, true),
            ("LEFT(n, 2)", s.clone(), true),
            ("REPLACE(n, 'a', 'b')", s.clone(), true),
            ("CONCAT_WS(',', n, n)", s.clone(), true),
            ("SQRT(x)", RockyType::Float64, true),
            // a malformed call stays nullable
            ("UPPER()", s.clone(), true),
        ];
        let mut failures = Vec::new();
        for (expr, ty, nullable) in cases {
            let sql = format!("SELECT {expr} AS c FROM t");
            let columns = infer_select_types(&sql, &sources, "m").unwrap();
            let got = (columns[0].data_type.clone(), columns[0].nullable);
            if got != (ty.clone(), nullable) {
                failures.push(format!("{expr}: got {got:?}, want {:?}", (ty, nullable)));
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    /// #2298: `CAST(UPPER(name) AS STRING)` over a NOT NULL column is non-null
    /// through the full typecheck, and satisfies a `nullable = false` contract
    /// (no E012). The nullable and unlisted-function variants still fail it.
    #[test]
    fn cast_over_null_preserving_scalar_satisfies_not_null_contract() {
        let contract = |type_name: &str| CompilerContract {
            columns: vec![ContractColumn {
                name: "c".to_string(),
                type_name: Some(type_name.to_string()),
                nullable: Some(false),
                description: None,
            }],
            rules: ContractRules::default(),
        };
        let sources = HashMap::from([(
            "t".to_string(),
            source_schema(&[
                ("n", RockyType::String, false),
                ("nn", RockyType::String, true),
                ("x", RockyType::Int32, false),
            ]),
        )]);
        for (expr, type_name, expect_e012) in [
            ("CAST(UPPER(n) AS STRING)", "String", false),
            ("CAST(LENGTH(n) AS BIGINT)", "Int64", false),
            ("CAST(ABS(x) AS INT)", "Int32", false),
            ("CAST(UPPER(nn) AS STRING)", "String", true),
            ("CAST(LEFT(n, 2) AS STRING)", "String", true),
            ("CAST(NULLIF(n, 'a') AS STRING)", "String", true),
            ("CAST(x / x AS INT)", "Int32", true),
        ] {
            let sql = format!("SELECT {expr} AS c FROM t");
            let project = Project::from_models(vec![make_model("m", &sql)]).unwrap();
            let graph = build_semantic_graph(&project, &HashMap::new()).unwrap();
            let result = typecheck_project_for_targets(
                &graph,
                &sources,
                &project.models,
                None,
                &TargetDialects::uniform(duckdb()),
            );
            let columns = &result.typed_models["m"];
            let has_e012 = validate_contract("m", columns, &contract(type_name))
                .iter()
                .any(|d| &*d.code == "E012");
            assert_eq!(has_e012, expect_e012, "{expr}: {columns:?}");
        }
    }

    /// Controls: a bare column, a cast over one and a direct aggregate keep
    /// their answers.
    #[test]
    fn direct_edges_keep_their_types_after_nested_fix() {
        let rows = typecheck_over_t(
            "t",
            "SELECT x, CAST(x AS BIGINT) AS cx, TRY_CAST(n AS INT) AS tn FROM t",
        );
        assert_eq!(
            rows,
            vec![
                ("x".to_string(), RockyType::Int32, false),
                ("cx".to_string(), RockyType::Int64, false),
                ("tn".to_string(), RockyType::Int32, true),
            ]
        );
        let rows = typecheck_over_t("t", "SELECT MAX(x) AS mx, SUM(y) AS sy FROM t");
        assert_eq!(
            rows,
            vec![
                ("mx".to_string(), RockyType::Int32, true),
                ("sy".to_string(), RockyType::Int64, true),
            ]
        );
    }

    /// A model whose only column is `COUNT(*)` has no lineage edge at all, so
    /// expression inference must run for edge-less columns too.
    #[test]
    fn count_star_alone_is_non_null_bigint() {
        assert_eq!(
            typecheck_over_t("t", "SELECT COUNT(*) AS c FROM t"),
            vec![("c".to_string(), RockyType::Int64, false)]
        );
        // Other edge-less projections stay Unknown: a literal's width is not
        // known from the SQL alone.
        assert_eq!(
            typecheck_over_t("t", "SELECT 1 AS one FROM t"),
            vec![("one".to_string(), RockyType::Unknown, true)]
        );
    }

    /// When expression inference cannot run (a set operation), the edge kind
    /// is the only answer. A cast over an aggregate must then be nullable, not
    /// the input column's NOT NULL.
    #[test]
    fn nested_cast_is_nullable_without_expression_inference() {
        let rows = typecheck_over_t(
            "t",
            "SELECT CAST(MAX(x) AS BIGINT) AS b FROM t \
             UNION ALL SELECT CAST(MAX(x) AS BIGINT) AS b FROM t",
        );
        assert_eq!(rows.len(), 1);
        // old: (Unknown, false)
        assert!(rows[0].2, "CAST(MAX(x)) can be NULL: {rows:?}");
    }

    #[test]
    fn division_and_modulo_are_nullable() {
        let scope = TypeScope::new();
        for sql in ["4 / 2", "4 % 2"] {
            let expr = parse_expr(sql);
            let (_, nullable) = infer_expr_type(&expr, &scope);
            assert!(nullable, "{sql}: division by zero can return NULL");
        }
        // The integer-division operators do not parse in the Databricks
        // dialect; build them directly.
        for op in [
            ast::BinaryOperator::DuckIntegerDivide,
            ast::BinaryOperator::MyIntegerDivide,
        ] {
            let expr = Expr::BinaryOp {
                left: Box::new(parse_expr("4")),
                op: op.clone(),
                right: Box::new(parse_expr("2")),
            };
            let (_, nullable) = infer_expr_type(&expr, &scope);
            assert!(nullable, "{op}: division by zero can return NULL");
        }
        let (_, nullable) = infer_expr_type(&parse_expr("4 * 2"), &scope);
        assert!(
            !nullable,
            "multiplication of non-null literals stays non-null"
        );
    }

    #[test]
    fn outer_join_star_nullability_matches_selected_alias() {
        let sources = HashMap::from([(
            "users".to_string(),
            source_schema(&[("id", RockyType::Int64, false)]),
        )]);
        let external = HashMap::from([(
            "users".to_string(),
            vec![rocky_ir::ColumnInfo {
                name: "id".to_string(),
                data_type: "BIGINT".to_string(),
                nullable: false,
            }],
        )]);
        for (projection, nullable) in [
            ("*", false),
            ("l.*", false),
            ("r.*", true),
            ("\"r\".*", true),
        ] {
            let sql = format!("SELECT {projection} FROM users l LEFT JOIN users r ON l.id = r.id");
            let project = Project::from_models(vec![make_model("joined", &sql)]).unwrap();
            let graph = build_semantic_graph(&project, &external).unwrap();
            let result =
                typecheck_project_with_models(&graph, &sources, None, &project.models, None);
            let columns = &result.typed_models["joined"];
            assert_eq!(
                columns.len(),
                1,
                "semantic graph keeps the first duplicate name"
            );
            assert_eq!(columns[0].data_type, RockyType::Int64, "{sql}");
            assert_eq!(columns[0].nullable, nullable, "{sql}");
        }
    }

    #[test]
    fn outer_join_using_and_natural_keys_keep_merged_nullability() {
        for right_nullable in [false, true] {
            let sources = HashMap::from([
                (
                    "a".to_string(),
                    source_schema(&[("id", RockyType::Int64, false)]),
                ),
                (
                    "b".to_string(),
                    source_schema(&[("id", RockyType::Int64, right_nullable)]),
                ),
            ]);
            let external: HashMap<_, _> = sources
                .iter()
                .map(|(name, columns)| {
                    (
                        name.clone(),
                        columns
                            .iter()
                            .map(|col| rocky_ir::ColumnInfo {
                                name: col.name.clone(),
                                data_type: "BIGINT".to_string(),
                                nullable: col.nullable,
                            })
                            .collect(),
                    )
                })
                .collect();
            for (join, merged_nullable, left_nullable) in [
                ("LEFT JOIN", false, false),
                ("RIGHT JOIN", right_nullable, true),
                ("FULL OUTER JOIN", right_nullable, true),
            ] {
                for clause in [
                    format!("{join} b r USING (id)"),
                    format!("NATURAL {join} b r"),
                ] {
                    for projection in ["id", "*"] {
                        let sql = format!("SELECT {projection} FROM a l {clause}");
                        let columns = infer_select_types(&sql, &sources, "joined").unwrap();
                        assert_eq!(columns.len(), 1, "{sql}");
                        assert_eq!(columns[0].data_type, RockyType::Int64, "{sql}");
                        assert_eq!(columns[0].nullable, merged_nullable, "{sql}");
                        if projection == "*" {
                            let project =
                                Project::from_models(vec![make_model("joined", &sql)]).unwrap();
                            let graph = build_semantic_graph(&project, &external).unwrap();
                            let result = typecheck_project_with_models(
                                &graph,
                                &sources,
                                None,
                                &project.models,
                                None,
                            );
                            let columns = &result.typed_models["joined"];
                            assert_eq!(columns[0].nullable, merged_nullable, "{sql}");
                            let contract = CompilerContract {
                                columns: vec![ContractColumn {
                                    name: "id".to_string(),
                                    type_name: Some("Int64".to_string()),
                                    nullable: Some(false),
                                    description: None,
                                }],
                                rules: ContractRules::default(),
                            };
                            assert_eq!(
                                validate_contract("joined", columns, &contract)
                                    .iter()
                                    .any(|d| &*d.code == "E012"),
                                merged_nullable,
                                "{sql}"
                            );
                        }
                    }
                    let sql = format!("SELECT l.id AS left_id, r.id AS right_id FROM a l {clause}");
                    let columns = infer_select_types(&sql, &sources, "joined").unwrap();
                    assert_eq!(columns[0].nullable, left_nullable, "{sql}");
                    assert_eq!(
                        columns[1].nullable,
                        right_nullable || join != "RIGHT JOIN",
                        "{sql}"
                    );
                }
            }
        }
    }

    /// An inner join emits only matched rows, and its merged key never matches a
    /// NULL, so the key stays non-null as soon as either input key is. Sharing
    /// the FULL rule here widened it and rejected valid contracts with E012.
    #[test]
    fn inner_join_using_and_natural_keys_keep_the_merged_key_non_null() {
        for (left_nullable, right_nullable, merged_nullable) in [
            (false, false, false),
            (false, true, false),
            (true, false, false),
            (true, true, true),
        ] {
            let sources = HashMap::from([
                (
                    "a".to_string(),
                    source_schema(&[("id", RockyType::Int64, left_nullable)]),
                ),
                (
                    "b".to_string(),
                    source_schema(&[("id", RockyType::Int64, right_nullable)]),
                ),
            ]);
            let external: HashMap<_, _> = sources
                .iter()
                .map(|(name, columns)| {
                    (
                        name.clone(),
                        columns
                            .iter()
                            .map(|col| rocky_ir::ColumnInfo {
                                name: col.name.clone(),
                                data_type: "BIGINT".to_string(),
                                nullable: col.nullable,
                            })
                            .collect(),
                    )
                })
                .collect();
            // The whole-project path starts from the star's lineage edge, which
            // resolves to the first relation, and the join overlay only widens.
            // A nullable left key therefore stays nullable there even though the
            // merged key itself cannot be null.
            let project_nullable = merged_nullable || left_nullable;
            for join in ["JOIN", "INNER JOIN"] {
                for clause in [
                    format!("{join} b r USING (id)"),
                    format!("NATURAL {join} b r"),
                ] {
                    for projection in ["id", "*"] {
                        let sql = format!("SELECT {projection} FROM a l {clause}");
                        let columns = infer_select_types(&sql, &sources, "joined").unwrap();
                        assert_eq!(
                            columns.len(),
                            1,
                            "{sql} ({left_nullable}, {right_nullable})"
                        );
                        assert_eq!(
                            columns[0].data_type,
                            RockyType::Int64,
                            "{sql} ({left_nullable}, {right_nullable})"
                        );
                        assert_eq!(
                            columns[0].nullable, merged_nullable,
                            "{sql} ({left_nullable}, {right_nullable})"
                        );
                    }

                    let sql = format!("SELECT * FROM a l {clause}");
                    let project = Project::from_models(vec![make_model("joined", &sql)]).unwrap();
                    let graph = build_semantic_graph(&project, &external).unwrap();
                    let result = typecheck_project_with_models(
                        &graph,
                        &sources,
                        None,
                        &project.models,
                        None,
                    );
                    let columns = &result.typed_models["joined"];
                    assert_eq!(
                        columns[0].nullable, project_nullable,
                        "{sql} ({left_nullable}, {right_nullable})"
                    );
                    let contract = CompilerContract {
                        columns: vec![ContractColumn {
                            name: "id".to_string(),
                            type_name: Some("Int64".to_string()),
                            nullable: Some(false),
                            description: None,
                        }],
                        rules: ContractRules::default(),
                    };
                    assert_eq!(
                        validate_contract("joined", columns, &contract)
                            .iter()
                            .any(|d| &*d.code == "E012"),
                        project_nullable,
                        "{sql} ({left_nullable}, {right_nullable})"
                    );

                    let sql = format!("SELECT l.id AS left_id, r.id AS right_id FROM a l {clause}");
                    let columns = infer_select_types(&sql, &sources, "joined").unwrap();
                    assert_eq!(
                        columns[0].nullable, left_nullable,
                        "{sql} ({left_nullable}, {right_nullable})"
                    );
                    assert_eq!(
                        columns[1].nullable, right_nullable,
                        "{sql} ({left_nullable}, {right_nullable})"
                    );
                }
            }
        }
    }

    #[test]
    fn outer_join_scope_respects_column_aliases_and_missing_sources() {
        let sources = HashMap::from([(
            "users".to_string(),
            source_schema(&[("id", RockyType::Int64, false)]),
        )]);
        for sql in [
            "SELECT l.kept, r.extended FROM users l(kept) LEFT JOIN users r(extended) ON true",
            "WITH c(renamed) AS (SELECT id FROM users) SELECT l.renamed, r.renamed FROM c l LEFT JOIN c r ON true",
        ] {
            let columns = infer_select_types(sql, &sources, "joined").unwrap();
            assert_eq!(columns.len(), 2, "{sql}");
            for (col, nullable) in columns.iter().zip([false, true]) {
                assert_eq!(col.data_type, RockyType::Int64, "{sql}");
                assert_eq!(col.nullable, nullable, "{sql}");
            }
        }
        let columns = infer_select_types_with_lookup(
            "SELECT u.id FROM raw.users u",
            &|name| sources.get(name).map(Vec::as_slice),
            &OperandTarget::Unconfigured,
        )
        .unwrap()
        .columns;
        assert_eq!(columns[0].data_type, RockyType::Unknown);
        assert!(
            columns[0].nullable,
            "raw.users must not resolve to the unrelated users model"
        );
    }

    #[test]
    fn outer_join_incremental_nullability_matches_full_typecheck() {
        let sources = HashMap::from([(
            "users".to_string(),
            source_schema(&[("id", RockyType::Int64, false)]),
        )]);
        let models = |join| {
            vec![
                make_model(
                    "joined",
                    &format!("SELECT b.id AS id FROM users a {join} users b ON a.id = b.id"),
                ),
                make_model("downstream", "SELECT id FROM joined"),
            ]
        };
        let initial = Project::from_models(models("INNER JOIN")).unwrap();
        let graph = build_semantic_graph(&initial, &HashMap::new()).unwrap();
        let previous = typecheck_project_with_models(&graph, &sources, None, &initial.models, None);
        assert!(!previous.typed_models["downstream"][0].nullable);

        let updated = Project::from_models(models("LEFT JOIN")).unwrap();
        let graph = build_semantic_graph(&updated, &HashMap::new()).unwrap();
        let affected = HashSet::from(["joined".to_string(), "downstream".to_string()]);
        let incremental = typecheck_project_incremental(
            &graph,
            &sources,
            &updated.models,
            &affected,
            &previous,
            None,
            &TargetDialects::default(),
        );
        let full = typecheck_project_with_models(&graph, &sources, None, &updated.models, None);
        assert_eq!(incremental.typed_models, full.typed_models);
        for name in ["joined", "downstream"] {
            assert_eq!(full.typed_models[name][0].data_type, RockyType::Int64);
            assert!(full.typed_models[name][0].nullable, "{name}");
        }
    }

    /// Editing `b AS c` into `COALESCE(b, 0) AS c` makes `c` non-null in an
    /// incremental typecheck as in a full one, and in the model that reads
    /// it (#2553).
    #[test]
    fn coalesce_incremental_nullability_matches_full_typecheck() {
        let sources = HashMap::from([(
            "t".to_string(),
            source_schema(&[("b", RockyType::Int64, true)]),
        )]);
        let models = |projection: &str| {
            vec![
                make_model("m", &format!("SELECT {projection} AS c FROM t")),
                make_model("downstream", "SELECT c FROM m"),
            ]
        };
        let initial = Project::from_models(models("b")).unwrap();
        let graph = build_semantic_graph(&initial, &HashMap::new()).unwrap();
        let previous = typecheck_project_with_models(&graph, &sources, None, &initial.models, None);
        assert!(previous.typed_models["downstream"][0].nullable);

        // `IFNULL` and `NVL` are a two-argument `COALESCE`.
        for projection in ["COALESCE(b, 0)", "IFNULL(b, 0)", "NVL(b, 0)"] {
            let updated = Project::from_models(models(projection)).unwrap();
            let graph = build_semantic_graph(&updated, &HashMap::new()).unwrap();
            let affected = HashSet::from(["m".to_string(), "downstream".to_string()]);
            let incremental = typecheck_project_incremental(
                &graph,
                &sources,
                &updated.models,
                &affected,
                &previous,
                None,
                &TargetDialects::default(),
            );
            let full = typecheck_project_with_models(&graph, &sources, None, &updated.models, None);
            assert_eq!(incremental.typed_models, full.typed_models, "{projection}");
            for name in ["m", "downstream"] {
                assert_eq!(
                    full.typed_models[name][0].data_type,
                    RockyType::Int64,
                    "{projection}: {name}"
                );
                assert!(!full.typed_models[name][0].nullable, "{projection}: {name}");
            }
        }
    }

    fn make_time_interval_select_star_model(name: &str, time_column: &str, sql: &str) -> Model {
        let mut model = make_model(name, sql);
        model.config.strategy = StrategyConfig::TimeInterval {
            time_column: time_column.to_string(),
            granularity: rocky_ir::TimeGrain::Day,
            lookback: 0,
            batch_size: std::num::NonZeroU32::new(1).unwrap(),
            first_partition: None,
        };
        model
    }

    #[test]
    fn test_e020_not_fired_for_select_star_over_derived_table() {
        // Regression: `SELECT * FROM (<subquery>) AS alias` used to compute an
        // empty output schema, so E020 wrongly fired for a time_column the
        // inner query clearly projects. The derived table now expands.
        let models = vec![make_time_interval_select_star_model(
            "ti",
            "ts",
            "SELECT * FROM (SELECT ts, id FROM raw.base) AS x \
             WHERE ts >= @start_date AND ts < @end_date",
        )];
        let project = Project::from_models(models).unwrap();
        let graph = build_semantic_graph(&project, &HashMap::new()).unwrap();
        let result =
            typecheck_project_with_models(&graph, &HashMap::new(), None, &project.models, None);

        let ti_cols = result.typed_models.get("ti").unwrap();
        assert!(
            ti_cols.iter().any(|c| c.name == "ts"),
            "expected ts in output schema, got: {ti_cols:?}"
        );
        assert!(
            !result.diagnostics.iter().any(|d| &*d.code == "E020"),
            "E020 must not fire when the inner query projects ts: {:?}",
            result.diagnostics
        );
    }

    #[test]
    fn test_e020_not_fired_for_select_star_over_derived_select_star() {
        // The dbt-importer microbatch wrapper shape:
        // `SELECT * FROM (SELECT * FROM <model>) AS x`. The inner `SELECT *`
        // can't be enumerated at the SQL layer, but the upstream model's
        // schema is known here, so the derived star resolves transitively and
        // E020 must not fire for a time_column the upstream clearly projects.
        let mut ti = make_time_interval_select_star_model(
            "ti",
            "ts",
            "SELECT * FROM (SELECT * FROM up) AS _rocky_microbatch \
             WHERE ts >= @start_date AND ts < @end_date",
        );
        // The import-dbt path emits the upstream dependency explicitly (the
        // ref is buried in the derived subquery), which fixes execution order.
        ti.config.depends_on = vec!["up".to_string()];
        let models = vec![make_model("up", "SELECT id, ts FROM source.raw.base"), ti];
        let project = Project::from_models(models).unwrap();
        let mut external = HashMap::new();
        external.insert(
            "source.raw.base".to_string(),
            vec![
                rocky_ir::ColumnInfo {
                    name: "id".to_string(),
                    data_type: "BIGINT".to_string(),
                    nullable: false,
                },
                rocky_ir::ColumnInfo {
                    name: "ts".to_string(),
                    data_type: "DATE".to_string(),
                    nullable: false,
                },
            ],
        );
        let graph = build_semantic_graph(&project, &external).unwrap();
        let result =
            typecheck_project_with_models(&graph, &HashMap::new(), None, &project.models, None);

        let ti_cols = result.typed_models.get("ti").unwrap();
        assert!(
            ti_cols.iter().any(|c| c.name == "ts"),
            "expected ts in output schema via transitive star, got: {ti_cols:?}"
        );
        assert!(
            !result.diagnostics.iter().any(|d| &*d.code == "E020"),
            "E020 must not fire when the upstream projects ts: {:?}",
            result.diagnostics
        );
    }

    #[test]
    fn test_e020_fires_for_select_star_over_derived_select_star_missing_column() {
        // The transitive resolution must not weaken E020: when the upstream
        // genuinely lacks the time_column, it still errors.
        let mut ti = make_time_interval_select_star_model(
            "ti",
            "ts",
            "SELECT * FROM (SELECT * FROM up) AS _rocky_microbatch \
             WHERE ts >= @start_date AND ts < @end_date",
        );
        ti.config.depends_on = vec!["up".to_string()];
        let models = vec![make_model("up", "SELECT id FROM source.raw.base"), ti];
        let project = Project::from_models(models).unwrap();
        let mut external = HashMap::new();
        external.insert(
            "source.raw.base".to_string(),
            vec![rocky_ir::ColumnInfo {
                name: "id".to_string(),
                data_type: "BIGINT".to_string(),
                nullable: false,
            }],
        );
        let graph = build_semantic_graph(&project, &external).unwrap();
        let result =
            typecheck_project_with_models(&graph, &HashMap::new(), None, &project.models, None);

        assert!(
            result.diagnostics.iter().any(|d| &*d.code == "E020"),
            "E020 must still fire when the upstream omits the time_column: {:?}",
            result.diagnostics
        );
    }

    #[test]
    fn test_e020_still_fires_when_inner_query_omits_time_column() {
        // The fix must not weaken E020: a genuinely-absent time_column still
        // errors even with a SELECT * over a derived table.
        let models = vec![make_time_interval_select_star_model(
            "ti",
            "ts",
            "SELECT * FROM (SELECT id FROM raw.base) AS x \
             WHERE id >= @start_date AND id < @end_date",
        )];
        let project = Project::from_models(models).unwrap();
        let graph = build_semantic_graph(&project, &HashMap::new()).unwrap();
        let result =
            typecheck_project_with_models(&graph, &HashMap::new(), None, &project.models, None);

        assert!(
            result.diagnostics.iter().any(|d| &*d.code == "E020"),
            "E020 must still fire for a missing time_column: {:?}",
            result.diagnostics
        );
    }

    #[test]
    fn test_basic_type_propagation() {
        let models = vec![
            make_model("a", "SELECT id, name FROM source.raw.users"),
            make_model("b", "SELECT id, name FROM a"),
        ];

        let project = Project::from_models(models).unwrap();

        let mut external = HashMap::new();
        external.insert(
            "source.raw.users".to_string(),
            vec![
                rocky_ir::ColumnInfo {
                    name: "id".to_string(),
                    data_type: "BIGINT".to_string(),
                    nullable: false,
                },
                rocky_ir::ColumnInfo {
                    name: "name".to_string(),
                    data_type: "STRING".to_string(),
                    nullable: true,
                },
            ],
        );
        let graph = build_semantic_graph(&project, &external).unwrap();

        let mut sources = HashMap::new();
        sources.insert(
            "source.raw.users".to_string(),
            source_schema(&[
                ("id", RockyType::Int64, false),
                ("name", RockyType::String, true),
            ]),
        );

        let result = typecheck_project(&graph, &sources, None);

        let b_cols = result.typed_models.get("b").unwrap();
        assert_eq!(b_cols.len(), 2);
        assert_eq!(b_cols[0].data_type, RockyType::Int64);
        assert_eq!(b_cols[1].data_type, RockyType::String);
    }

    #[test]
    fn test_avg_type_is_conservative_for_dialect_dependent_decimal() {
        let models = vec![make_model(
            "averages",
            "SELECT AVG(amount) AS avg_amount, AVG(quantity) AS avg_quantity \
             FROM source.raw.orders",
        )];
        let project = Project::from_models(models).unwrap();

        let mut external = HashMap::new();
        external.insert(
            "source.raw.orders".to_string(),
            vec![
                rocky_ir::ColumnInfo {
                    name: "amount".to_string(),
                    data_type: "DECIMAL(10,2)".to_string(),
                    nullable: false,
                },
                rocky_ir::ColumnInfo {
                    name: "quantity".to_string(),
                    data_type: "BIGINT".to_string(),
                    nullable: false,
                },
            ],
        );
        let graph = build_semantic_graph(&project, &external).unwrap();

        let mut sources = HashMap::new();
        sources.insert(
            "source.raw.orders".to_string(),
            source_schema(&[
                (
                    "amount",
                    RockyType::Decimal {
                        precision: 10,
                        scale: 2,
                    },
                    false,
                ),
                ("quantity", RockyType::Int64, false),
            ]),
        );

        let result = typecheck_project_with_models(&graph, &sources, None, &project.models, None);
        let columns = &result.typed_models["averages"];
        let avg_amount = columns.iter().find(|col| col.name == "avg_amount").unwrap();
        let avg_quantity = columns
            .iter()
            .find(|col| col.name == "avg_quantity")
            .unwrap();

        assert_eq!(avg_amount.data_type, RockyType::Unknown);
        assert_eq!(avg_quantity.data_type, RockyType::Float64);
        assert!(avg_amount.nullable);
        assert!(avg_quantity.nullable);

        let contract = CompilerContract {
            columns: vec![
                ContractColumn {
                    name: "avg_amount".to_string(),
                    type_name: Some("Decimal".to_string()),
                    nullable: Some(true),
                    description: None,
                },
                ContractColumn {
                    name: "avg_quantity".to_string(),
                    type_name: Some("Decimal".to_string()),
                    nullable: Some(true),
                    description: None,
                },
            ],
            rules: ContractRules::default(),
        };
        let diagnostics = validate_contract("averages", columns, &contract);
        assert!(
            diagnostics
                .iter()
                .any(|diagnostic| &*diagnostic.code == "E011"
                    && diagnostic.message.contains("avg_quantity")),
            "known Float64 AVG should reject a Decimal contract: {diagnostics:?}"
        );
        // This assertion used to be "no diagnostic mentions avg_amount at
        // all", which was satisfied by the #1240 fail-open: the column was not
        // checked and nobody was told. The claim being protected is narrower —
        // no *false mismatch* — so it is now scoped to E011, and paired with a
        // positive check that the withheld type is reported at info severity.
        assert!(
            diagnostics
                .iter()
                .all(|diagnostic| &*diagnostic.code != "E011"
                    || !diagnostic.message.contains("avg_amount")),
            "dialect-dependent Decimal AVG should not produce a false mismatch: {diagnostics:?}"
        );
        assert!(
            diagnostics
                .iter()
                .any(|diagnostic| &*diagnostic.code == "I003"
                    && diagnostic.message.contains("avg_amount")),
            "the unchecked Decimal AVG contract type must be reported: {diagnostics:?}"
        );
    }

    /// The #1240 case end to end: `AVG` over a `DECIMAL` input infers
    /// `Unknown`, so a contract that declares `Boolean` for it cannot be
    /// checked. That must not fail the build — and must not be silent either.
    #[test]
    fn test_avg_over_decimal_reports_an_unchecked_contract_type() {
        let models = vec![make_model(
            "averages",
            "SELECT AVG(amount) AS avg_amount FROM source.raw.orders",
        )];
        let project = Project::from_models(models).unwrap();

        let mut external = HashMap::new();
        external.insert(
            "source.raw.orders".to_string(),
            vec![rocky_ir::ColumnInfo {
                name: "amount".to_string(),
                data_type: "DECIMAL(10,2)".to_string(),
                nullable: false,
            }],
        );
        let graph = build_semantic_graph(&project, &external).unwrap();

        let mut sources = HashMap::new();
        sources.insert(
            "source.raw.orders".to_string(),
            source_schema(&[(
                "amount",
                RockyType::Decimal {
                    precision: 10,
                    scale: 2,
                },
                false,
            )]),
        );

        let result = typecheck_project_with_models(&graph, &sources, None, &project.models, None);
        let columns = &result.typed_models["averages"];
        let avg_amount = columns.iter().find(|col| col.name == "avg_amount").unwrap();
        assert_eq!(
            avg_amount.data_type,
            RockyType::Unknown,
            "the Decimal AVG carve-out must still withhold a type"
        );

        let contract = CompilerContract {
            columns: vec![ContractColumn {
                name: "avg_amount".to_string(),
                type_name: Some("Boolean".to_string()),
                nullable: Some(true),
                description: None,
            }],
            rules: ContractRules::default(),
        };
        let diagnostics = validate_contract("averages", columns, &contract);

        let i003 = diagnostics
            .iter()
            .find(|diagnostic| &*diagnostic.code == "I003")
            .unwrap_or_else(|| panic!("expected I003, got {diagnostics:?}"));
        assert!(
            i003.message.contains("avg_amount") && i003.message.contains("Boolean"),
            "I003 must name the column and the declared type: {i003:?}"
        );
        assert!(
            !diagnostics
                .iter()
                .any(crate::diagnostic::Diagnostic::is_error),
            "an unresolved type must not fail the build: {diagnostics:?}"
        );
    }

    /// The `Decimal` carve-out must not widen into "any input Rocky failed to
    /// resolve". `validate_contract` skips type validation when the inferred
    /// type is `Unknown`, so an over-broad withhold would turn E011 into
    /// silence for every `AVG` in a project compiled without source schemas —
    /// a fail-open at a gate, not conservative inference.
    #[test]
    fn test_avg_over_unresolved_input_still_validates_contracts() {
        let models = vec![make_model(
            "averages",
            "SELECT AVG(amount) AS avg_amount FROM source.raw.orders",
        )];
        let project = Project::from_models(models).unwrap();

        let mut external = HashMap::new();
        external.insert("source.raw.orders".to_string(), vec![]);
        let graph = build_semantic_graph(&project, &external).unwrap();

        // No source schema for the referenced table — the `AVG` argument does
        // not resolve, exactly as with a cold schema cache or a fresh clone.
        let sources = HashMap::new();
        let result = typecheck_project_with_models(&graph, &sources, None, &project.models, None);
        let columns = &result.typed_models["averages"];
        let avg_amount = columns.iter().find(|col| col.name == "avg_amount").unwrap();
        assert_eq!(avg_amount.data_type, RockyType::Float64);

        let contract = CompilerContract {
            columns: vec![ContractColumn {
                name: "avg_amount".to_string(),
                type_name: Some("Boolean".to_string()),
                nullable: Some(true),
                description: None,
            }],
            rules: ContractRules::default(),
        };
        let diagnostics = validate_contract("averages", columns, &contract);
        assert!(
            diagnostics
                .iter()
                .any(|diagnostic| &*diagnostic.code == "E011"
                    && diagnostic.message.contains("avg_amount")),
            "an unresolved AVG argument must not silence the contract check: {diagnostics:?}"
        );
    }

    /// Typecheck `sql` as model `m` over `source.raw.t` with `cols` and
    /// return the type of output column `out`, plus the contract diagnostics
    /// for a contract declaring `out` as `declared`.
    fn avg_case(
        sql: &str,
        cols: &[(&str, RockyType, bool)],
        out: &str,
        declared: &str,
    ) -> (RockyType, Vec<crate::diagnostic::Diagnostic>) {
        let models = vec![make_model("m", sql)];
        let project = Project::from_models(models).unwrap();
        let mut external = HashMap::new();
        external.insert(
            "source.raw.t".to_string(),
            cols.iter()
                .map(|(name, _, nullable)| rocky_ir::ColumnInfo {
                    name: (*name).to_string(),
                    data_type: "INTERVAL".to_string(),
                    nullable: *nullable,
                })
                .collect(),
        );
        let graph = build_semantic_graph(&project, &external).unwrap();
        let mut sources = HashMap::new();
        sources.insert("source.raw.t".to_string(), source_schema(cols));
        let result = typecheck_project_with_models(&graph, &sources, None, &project.models, None);
        let columns = &result.typed_models["m"];
        let ty = columns
            .iter()
            .find(|col| col.name == out)
            .unwrap()
            .data_type
            .clone();
        let contract = CompilerContract {
            columns: vec![ContractColumn {
                name: out.to_string(),
                type_name: Some(declared.to_string()),
                nullable: Some(true),
                description: None,
            }],
            rules: ContractRules::default(),
        };
        (ty, validate_contract("m", columns, &contract))
    }

    /// `AVG` over a source column that exists with a type Rocky does not
    /// model (`INTERVAL`, `TIME`) is `Unknown`, not `Float64`: DuckDB
    /// averages an `INTERVAL` to an `INTERVAL`. So a correct contract is not
    /// failed with E011 and a `Float64` one is not passed (#2588).
    #[test]
    fn test_avg_over_a_resolved_unmodelled_column_is_unknown() {
        for sql in [
            "SELECT AVG(span) AS avg_span FROM source.raw.t",
            "SELECT AVG(t.span) AS avg_span FROM source.raw.t AS t",
            // The SQL spells the column in another case than the schema.
            "SELECT AVG(SPAN) AS avg_span FROM source.raw.t",
        ] {
            let cols = [("span", RockyType::Unknown, true)];
            let (ty, diagnostics) = avg_case(sql, &cols, "avg_span", "Float64");
            assert_eq!(ty, RockyType::Unknown, "{sql}");
            assert!(
                diagnostics.iter().any(|d| &*d.code == "I003"),
                "a Float64 contract must be reported not checked, not passed: {diagnostics:?}"
            );
            assert!(
                !diagnostics.iter().any(|d| &*d.code == "E011"),
                "{sql}: {diagnostics:?}"
            );
        }
    }

    /// `AVG` over an expression of unknown type is `Unknown` too:
    /// `AVG(end_ts - start_ts)` averages an `INTERVAL` (#2588).
    #[test]
    fn test_avg_over_an_unknown_expression_is_unknown() {
        let cols = [
            ("start_ts", RockyType::Timestamp, true),
            ("end_ts", RockyType::Timestamp, true),
        ];
        let (ty, diagnostics) = avg_case(
            "SELECT AVG(end_ts - start_ts) AS avg_span FROM source.raw.t",
            &cols,
            "avg_span",
            "Float64",
        );
        assert_eq!(ty, RockyType::Unknown);
        assert!(
            !diagnostics.iter().any(|d| &*d.code == "E011"),
            "{diagnostics:?}"
        );
    }

    /// An unresolved column next to resolved ones still gets the `Float64`
    /// guess, so its contract is checked (the pinned #2578 behavior).
    #[test]
    fn test_avg_over_a_column_missing_from_a_known_schema_keeps_float64() {
        let cols = [("span", RockyType::Unknown, true)];
        let (ty, diagnostics) = avg_case(
            "SELECT AVG(amount) AS avg_amount FROM source.raw.t",
            &cols,
            "avg_amount",
            "Boolean",
        );
        assert_eq!(ty, RockyType::Float64);
        assert!(
            diagnostics.iter().any(|d| &*d.code == "E011"),
            "{diagnostics:?}"
        );
    }

    /// A column read through the model's own CTE from a missing schema keeps
    /// the `Float64` guess: lineage traces it to the unresolved source column,
    /// so its contract is still checked (#2588).
    #[test]
    fn test_avg_through_a_cte_from_a_missing_schema_keeps_float64() {
        let models = vec![make_model(
            "m",
            "WITH c AS (SELECT amount FROM source.raw.orders) \
             SELECT AVG(amount) AS avg_amount FROM c",
        )];
        let project = Project::from_models(models).unwrap();
        let mut external = HashMap::new();
        external.insert("source.raw.orders".to_string(), vec![]);
        let graph = build_semantic_graph(&project, &external).unwrap();
        let result =
            typecheck_project_with_models(&graph, &HashMap::new(), None, &project.models, None);
        let avg = result.typed_models["m"]
            .iter()
            .find(|c| c.name == "avg_amount")
            .unwrap();
        assert_eq!(avg.data_type, RockyType::Float64);
    }

    /// Known gap, pinned (#2588): a column passed through from a missing
    /// schema is resolved with type `Unknown` one hop later, so `AVG` over it
    /// is `Unknown` and its contract is reported not checked (I003), never
    /// passed. Closing it needs an "unresolved" bit carried with the type.
    #[test]
    fn test_avg_one_hop_from_a_missing_schema_is_unknown_not_a_wrong_pass() {
        let models = vec![
            make_model("a", "SELECT amount FROM source.raw.orders"),
            make_model("b", "SELECT AVG(amount) AS avg_amount FROM a"),
        ];
        let project = Project::from_models(models).unwrap();
        let mut external = HashMap::new();
        external.insert("source.raw.orders".to_string(), vec![]);
        let graph = build_semantic_graph(&project, &external).unwrap();
        let result =
            typecheck_project_with_models(&graph, &HashMap::new(), None, &project.models, None);
        let columns = &result.typed_models["b"];
        let avg = columns.iter().find(|c| c.name == "avg_amount").unwrap();
        assert_eq!(avg.data_type, RockyType::Unknown);
        let contract = CompilerContract {
            columns: vec![ContractColumn {
                name: "avg_amount".to_string(),
                type_name: Some("Boolean".to_string()),
                nullable: Some(true),
                description: None,
            }],
            rules: ContractRules::default(),
        };
        let diagnostics = validate_contract("b", columns, &contract);
        assert!(
            diagnostics.iter().any(|d| &*d.code == "I003"),
            "{diagnostics:?}"
        );
    }

    #[test]
    fn test_cast_alias_uses_cast_type_not_source_type() {
        let models = vec![make_model(
            "cast_id",
            "SELECT CAST(id AS STRING) AS id FROM source.raw.users",
        )];
        let project = Project::from_models(models).unwrap();

        let mut external = HashMap::new();
        external.insert(
            "source.raw.users".to_string(),
            vec![rocky_ir::ColumnInfo {
                name: "id".to_string(),
                data_type: "BIGINT".to_string(),
                nullable: false,
            }],
        );
        let graph = build_semantic_graph(&project, &external).unwrap();

        let mut sources = HashMap::new();
        sources.insert(
            "source.raw.users".to_string(),
            source_schema(&[("id", RockyType::Int64, false)]),
        );

        let result = typecheck_project_with_models(&graph, &sources, None, &project.models, None);
        let cast_id = &result.typed_models["cast_id"][0];
        assert_eq!(cast_id.data_type, RockyType::String);
        assert!(!cast_id.nullable);

        let wrong_contract = CompilerContract {
            columns: vec![ContractColumn {
                name: "id".to_string(),
                type_name: Some("Int64".to_string()),
                nullable: Some(false),
                description: None,
            }],
            rules: ContractRules::default(),
        };
        assert!(
            validate_contract("cast_id", std::slice::from_ref(cast_id), &wrong_contract)
                .iter()
                .any(|diagnostic| &*diagnostic.code == "E011")
        );
    }

    /// Type the first output column of `SELECT <projection> FROM
    /// source.raw.users`. `id_type` is the type the source schema gives `id`
    /// (`None` = no schema for the table at all).
    fn first_column_over(projection: &str, id_type: Option<RockyType>) -> TypedColumn {
        let models = vec![make_model(
            "casted",
            &format!("SELECT {projection} FROM source.raw.users"),
        )];
        let project = Project::from_models(models).unwrap();
        let mut external = HashMap::new();
        let mut sources = HashMap::new();
        if let Some(id_type) = id_type {
            external.insert(
                "source.raw.users".to_string(),
                vec![rocky_ir::ColumnInfo {
                    name: "id".to_string(),
                    data_type: "SOME_UNMAPPED_TYPE".to_string(),
                    nullable: true,
                }],
            );
            sources.insert(
                "source.raw.users".to_string(),
                source_schema(&[("id", id_type, true)]),
            );
        }
        let graph = build_semantic_graph(&project, &external).unwrap();
        let result = typecheck_project_with_models(&graph, &sources, None, &project.models, None);
        result.typed_models["casted"][0].clone()
    }

    #[test]
    fn test_cast_over_unknown_input_takes_the_target_type() {
        // A cast's output type is its target, whatever the input is. The
        // input column resolves to `Unknown` (a source type Rocky cannot map)
        // and the target is still `STRING`. Nullability stays what Rocky can
        // back: the input is unknown, so the column is nullable (the old
        // "leave it Unknown" rule of #1145 existed to avoid guessing that).
        let col = first_column_over("CAST(id AS STRING) AS id", Some(RockyType::Unknown));
        assert_eq!(col.data_type, RockyType::String);
        assert!(col.nullable, "an unresolved input must stay nullable");
    }

    #[test]
    fn test_cast_with_no_source_schema_takes_the_target_type() {
        let decimal = RockyType::Decimal {
            precision: 12,
            scale: 2,
        };
        for projection in [
            "CAST(id AS DECIMAL(12, 2)) AS id",
            "id::DECIMAL(12, 2) AS id",
            "TRY_CAST(id AS DECIMAL(12, 2)) AS id",
            "SAFE_CAST(id AS DECIMAL(12, 2)) AS id",
            "CAST(id + 1 AS DECIMAL(12, 2)) AS id",
            "CAST('1.50' AS DECIMAL(12, 2)) AS id",
            "(CAST(id AS DECIMAL(12, 2))) AS id",
        ] {
            let col = first_column_over(projection, None);
            assert_eq!(col.data_type, decimal, "{projection}");
            assert!(col.nullable, "{projection}: nothing proves non-null");
        }
    }

    #[test]
    fn test_cast_to_a_bare_decimal_is_an_unsized_decimal_without_a_schema() {
        // A bare `DECIMAL` names no digits (#1721): the cast must not
        // manufacture them. It is still a decimal on every warehouse, so it
        // is typed as one with no digits claimed (#2398), and nullable: its
        // precision differs by warehouse, so the cast can overflow.
        for projection in [
            "CAST(id AS DECIMAL) AS id",
            "id::NUMERIC AS id",
            "TRY_CAST(id AS DECIMAL) AS id",
            "CAST(id AS NUMERIC) AS id",
        ] {
            let col = first_column_over(projection, None);
            assert_eq!(
                col.data_type,
                RockyType::DecimalUnsized { scale: None },
                "{projection}"
            );
            assert!(col.nullable, "{projection}");
        }
    }

    #[test]
    fn test_cast_to_a_warehouse_dependent_type_stays_unknown_over_unknown_input() {
        // FLOAT / REAL / INT / INTEGER / SMALLINT / TIMESTAMP mean different
        // widths on Snowflake, PostgreSQL and Databricks. Without a known
        // input the cast must not pick one.
        for projection in [
            "CAST(id AS FLOAT) AS id",
            "CAST(id AS REAL) AS id",
            "CAST(id AS INTEGER) AS id",
            "id::INT AS id",
            "CAST(id AS SMALLINT) AS id",
            "CAST(id AS TIMESTAMP) AS id",
            "TRY_CAST(id AS FLOAT) AS id",
            // Snowflake's BIGINT is NUMBER(38,0), which Rocky reads as
            // Decimal(38,0), not Int64.
            "CAST(id AS BIGINT) AS id",
            "TRY_CAST(id AS BIGINT) AS id",
            "CAST(id AS INT64) AS id",
            // Digits outside 1 <= p <= 38, 0 <= s <= p name no type.
            "CAST(id AS NUMERIC(300, 0)) AS id",
            "CAST(id AS DECIMAL(39, 0)) AS id",
            "CAST(id AS DECIMAL(0)) AS id",
            "CAST(id AS DECIMAL(10, 11)) AS id",
        ] {
            let col = first_column_over(projection, None);
            assert_eq!(col.data_type, RockyType::Unknown, "{projection}");
        }
        for (projection, expected) in [
            ("CAST(id AS DOUBLE) AS id", RockyType::Float64),
            ("CAST(id AS DATE) AS id", RockyType::Date),
            (
                "CAST(id AS DECIMAL(38, 0)) AS id",
                RockyType::Decimal {
                    precision: 38,
                    scale: 0,
                },
            ),
            (
                "CAST(id AS NUMERIC(10)) AS id",
                RockyType::Decimal {
                    precision: 10,
                    scale: 0,
                },
            ),
        ] {
            let col = first_column_over(projection, None);
            assert_eq!(col.data_type, expected, "{projection}");
        }
    }

    #[test]
    fn test_try_cast_over_unknown_input_is_typed_and_nullable() {
        let col = first_column_over("TRY_CAST(id AS DECIMAL(18, 2)) AS id", None);
        assert_eq!(
            col.data_type,
            RockyType::Decimal {
                precision: 18,
                scale: 2
            }
        );
        assert!(col.nullable);
    }

    #[test]
    fn test_out_of_range_decimal_digits_never_wrap_into_a_type() {
        // `NUMERIC(300, 0)` used to wrap through `as u8` to Decimal(44, 0).
        for projection in [
            "CAST(id AS NUMERIC(300, 0)) AS id",
            "CAST(id AS DECIMAL(256, 2)) AS id",
            "CAST(id AS DECIMAL(39)) AS id",
            "CAST(id AS DECIMAL(10, 11)) AS id",
        ] {
            let col = first_column_over(projection, Some(RockyType::Int32));
            assert_eq!(col.data_type, RockyType::Unknown, "{projection}");
        }
    }

    #[test]
    fn test_a_function_over_a_cast_is_not_typed_as_the_cast() {
        // Only a projection that IS a cast takes the target. `LENGTH(CAST(..))`
        // is an integer of a width the dialect picks, not the cast's target.
        let col = first_column_over("LENGTH(CAST(id AS STRING)) AS id", None);
        assert_ne!(col.data_type, RockyType::String);
    }

    #[test]
    fn test_try_cast_over_non_null_is_nullable() {
        // A fallible cast (`TRY_CAST` / `SAFE_CAST`) returns NULL on a failed
        // conversion, so its output is nullable even when the input column is
        // non-null. The target type is still refined from the SQL (Int64), only
        // the nullable bit differs from a plain `CAST`. A `nullable = false`
        // contract on such a column must fail with the nullability diagnostic
        // E012 (#1148).
        for cast in ["TRY_CAST", "SAFE_CAST"] {
            let models = vec![make_model(
                "casted",
                &format!("SELECT {cast}(id AS BIGINT) AS id FROM source.raw.users"),
            )];
            let project = Project::from_models(models).unwrap();

            let mut external = HashMap::new();
            external.insert(
                "source.raw.users".to_string(),
                vec![rocky_ir::ColumnInfo {
                    name: "id".to_string(),
                    data_type: "BIGINT".to_string(),
                    nullable: false,
                }],
            );
            let graph = build_semantic_graph(&project, &external).unwrap();

            let mut sources = HashMap::new();
            sources.insert(
                "source.raw.users".to_string(),
                source_schema(&[("id", RockyType::Int64, false)]),
            );

            let result = typecheck_project_for_targets(
                &graph,
                &sources,
                &project.models,
                None,
                &TargetDialects::uniform(duckdb()),
            );
            let casted = &result.typed_models["casted"][0];
            assert_eq!(
                casted.data_type,
                RockyType::Int64,
                "{cast} target type should still resolve"
            );
            assert!(
                casted.nullable,
                "{cast} output must be nullable even over a non-null input"
            );

            // Contract type matches (Int64) so only the nullability mismatch
            // surfaces — E012, not E011.
            let wrong_contract = CompilerContract {
                columns: vec![ContractColumn {
                    name: "id".to_string(),
                    type_name: Some("Int64".to_string()),
                    nullable: Some(false),
                    description: None,
                }],
                rules: ContractRules::default(),
            };
            let diags = validate_contract("casted", std::slice::from_ref(casted), &wrong_contract);
            assert!(
                diags.iter().any(|diagnostic| &*diagnostic.code == "E012"),
                "{cast}: expected E012 nullability diagnostic, got {diags:?}"
            );
        }
    }

    #[test]
    fn test_infallible_cast_over_fallible_cast_is_nullable() {
        // Fallibility is sticky through an outer infallible cast:
        // `CAST(TRY_CAST(id AS INT) AS BIGINT)` still returns NULL when the
        // inner conversion fails, so the output must be nullable even over a
        // non-null input. The target type is the outer cast's (BIGINT → Int64).
        // Regression guard for the nested-cast hole (#1148).
        let models = vec![make_model(
            "casted",
            "SELECT CAST(TRY_CAST(id AS INT) AS BIGINT) AS id FROM source.raw.users",
        )];
        let project = Project::from_models(models).unwrap();

        let mut external = HashMap::new();
        external.insert(
            "source.raw.users".to_string(),
            vec![rocky_ir::ColumnInfo {
                name: "id".to_string(),
                data_type: "STRING".to_string(),
                nullable: false,
            }],
        );
        let graph = build_semantic_graph(&project, &external).unwrap();

        let mut sources = HashMap::new();
        sources.insert(
            "source.raw.users".to_string(),
            source_schema(&[("id", RockyType::String, false)]),
        );

        let result = typecheck_project_for_targets(
            &graph,
            &sources,
            &project.models,
            None,
            &TargetDialects::uniform(duckdb()),
        );
        let casted = &result.typed_models["casted"][0];
        assert_eq!(
            casted.data_type,
            RockyType::Int64,
            "outer cast target (BIGINT) should resolve"
        );
        assert!(
            casted.nullable,
            "an infallible cast over a fallible one must stay nullable"
        );

        let wrong_contract = CompilerContract {
            columns: vec![ContractColumn {
                name: "id".to_string(),
                type_name: Some("Int64".to_string()),
                nullable: Some(false),
                description: None,
            }],
            rules: ContractRules::default(),
        };
        let diags = validate_contract("casted", std::slice::from_ref(casted), &wrong_contract);
        assert!(
            diags.iter().any(|diagnostic| &*diagnostic.code == "E012"),
            "expected E012 nullability diagnostic, got {diags:?}"
        );
    }

    #[test]
    fn test_select_star_warning() {
        let models = vec![
            make_model("a", "SELECT id FROM source.raw.users"),
            make_model("b", "SELECT * FROM a"),
        ];

        let project = Project::from_models(models).unwrap();
        let graph = build_semantic_graph(&project, &HashMap::new()).unwrap();
        let result = typecheck_project(&graph, &HashMap::new(), None);

        let star_diags: Vec<_> = result
            .diagnostics
            .iter()
            .filter(|d| d.model == "b" && (&*d.code == "I001" || &*d.code == "W002"))
            .collect();
        assert!(!star_diags.is_empty());
    }

    /// Codes the whole typecheck emits for one model whose strategy is
    /// `strategy_toml` (a sidecar `[strategy]` table).
    fn duplicate_output_codes(strategy_toml: &str, sql: &str) -> Vec<String> {
        duplicate_output_codes_on(OperandTarget::Unconfigured, strategy_toml, sql)
    }

    /// [`duplicate_output_codes`] for a model that runs on `target`.
    fn duplicate_output_codes_on(
        target: OperandTarget,
        strategy_toml: &str,
        sql: &str,
    ) -> Vec<String> {
        let mut model = make_model("m", sql);
        model.config.strategy = toml::from_str(strategy_toml).expect("strategy parses");
        let project = Project::from_models(vec![model]).unwrap();
        let graph = build_semantic_graph(&project, &HashMap::new()).unwrap();
        let result = typecheck_project_for_targets(
            &graph,
            &HashMap::new(),
            &project.models,
            None,
            &TargetDialects::uniform(target),
        );
        result
            .diagnostics
            .iter()
            .filter(|d| &*d.code == "E061" || &*d.code == "W002")
            .map(|d| format!("{}:{:?}", d.code, d.severity))
            .collect()
    }

    const DUPLICATE_ID_SQL: &str =
        "SELECT a.id, b.id, a.ts FROM raw.s.a AS a JOIN raw.s.b AS b ON a.k = b.k";

    #[test]
    fn a_repeated_output_name_is_e061_for_strategies_that_write_into_the_table() {
        for strategy in [
            "type = \"incremental\"\ntimestamp_column = \"ts\"",
            "type = \"delete_insert\"\npartition_by = [\"ts\"]",
            "type = \"time_interval\"\ntime_column = \"ts\"\ngranularity = \"day\"",
            "type = \"merge\"\nunique_key = [\"ts\"]",
            "type = \"microbatch\"\ntimestamp_column = \"ts\"",
        ] {
            assert_eq!(
                duplicate_output_codes(strategy, DUPLICATE_ID_SQL),
                ["E061:Error"],
                "{strategy}"
            );
        }
    }

    #[test]
    fn a_repeated_output_name_is_w002_for_strategies_that_rebuild_the_relation() {
        for strategy in [
            "type = \"full_refresh\"",
            "type = \"view\"",
            "type = \"snapshot\"\nunique_key = \"ts\"\nstrategy = \"timestamp\"\nupdated_at = \"ts\"",
        ] {
            assert_eq!(
                duplicate_output_codes(strategy, DUPLICATE_ID_SQL),
                ["W002:Warning"],
                "{strategy}"
            );
        }
    }

    #[test]
    fn a_union_model_is_named_by_its_first_branch() {
        let merge = "type = \"merge\"\nunique_key = [\"id\"]";
        assert_eq!(
            duplicate_output_codes(
                merge,
                "SELECT a.id, b.id FROM raw.s.a AS a JOIN raw.s.b AS b ON a.k = b.k \
                 UNION ALL SELECT x, y FROM raw.s.c",
            ),
            ["E061:Error"]
        );
        assert!(
            duplicate_output_codes(
                merge,
                "SELECT x AS id, y FROM raw.s.c \
                 UNION ALL SELECT a.id, b.id FROM raw.s.a AS a JOIN raw.s.b AS b ON a.k = b.k",
            )
            .is_empty()
        );
    }

    #[test]
    fn on_duckdb_a_quoted_name_repeats_an_unquoted_one() {
        let sql = r#"SELECT a.id, b."ID", a.ts FROM raw.s.a AS a JOIN raw.s.b AS b ON a.k = b.k"#;
        let incremental = "type = \"incremental\"\ntimestamp_column = \"ts\"";
        assert_eq!(
            duplicate_output_codes_on(Some(OperandDialect::DuckDb).into(), incremental, sql),
            ["E061:Error"]
        );
        // With no known warehouse the fold is unknown, so nothing is claimed.
        assert!(duplicate_output_codes(incremental, sql).is_empty());
    }

    #[test]
    fn distinct_output_names_give_neither_e061_nor_w002() {
        let sql =
            "SELECT a.id, b.id AS b_id, a.ts FROM raw.s.a AS a JOIN raw.s.b AS b ON a.k = b.k";
        for strategy in [
            "type = \"full_refresh\"",
            "type = \"merge\"\nunique_key = [\"id\"]",
        ] {
            assert!(
                duplicate_output_codes(strategy, sql).is_empty(),
                "{strategy}"
            );
        }
    }

    #[test]
    fn test_clean_model_no_errors() {
        let models = vec![make_model("a", "SELECT 1 AS id, 'hello' AS name")];

        let project = Project::from_models(models).unwrap();
        let graph = build_semantic_graph(&project, &HashMap::new()).unwrap();
        let result = typecheck_project(&graph, &HashMap::new(), None);

        let errors: Vec<_> = result.diagnostics.iter().filter(|d| d.is_error()).collect();
        assert!(errors.is_empty());
    }

    fn compile_typechecks(models: Vec<Model>) -> TypeCheckResult {
        let project = Project::from_models(models).unwrap();
        let graph = build_semantic_graph(&project, &HashMap::new()).unwrap();
        typecheck_project_with_models(&graph, &HashMap::new(), None, &project.models, None)
    }

    fn e039_diagnostics(result: &TypeCheckResult) -> Vec<&Diagnostic> {
        result
            .diagnostics
            .iter()
            .filter(|diagnostic| diagnostic.code.as_ref() == E039)
            .collect()
    }

    /// #2707: E039 over a `merge` upstream says its table may still hold the
    /// column, since a merge does not drop columns. The message line stays
    /// the same, and an upstream of any other strategy gets no such hint.
    #[test]
    fn e039_over_a_merge_upstream_hints_at_a_stale_table_column() {
        let mut merge_up = make_model("mrg", "SELECT id, ts FROM raw.events");
        merge_up.config.strategy = rocky_core::models::StrategyConfig::Merge {
            unique_key: vec!["id".into()],
            update_columns: None,
        };
        let result = compile_typechecks(vec![
            merge_up,
            make_model("reader", "SELECT legacy FROM mrg"),
        ]);
        let e039 = e039_diagnostics(&result);
        assert_eq!(e039.len(), 1, "{:?}", result.diagnostics);
        assert_eq!(
            &*e039[0].message,
            "column 'legacy' does not exist in complete upstream model 'mrg'"
        );
        let suggestion = e039[0].suggestion.as_deref().unwrap_or_default();
        assert!(
            suggestion.ends_with(
                ". Use a column the upstream model produces, or add the intended derivation \
                 upstream. 'mrg' is a merge model: its table may still hold 'legacy' if the \
                 model's SQL used to select it, because a merge does not drop columns. The \
                 column is not in the model's output, so a read of it is refused"
            ),
            "{suggestion}"
        );

        let result = compile_typechecks(vec![
            make_model("rebuilt", "SELECT id, ts FROM raw.events"),
            make_model("reader", "SELECT legacy FROM rebuilt"),
        ]);
        let e039 = e039_diagnostics(&result);
        assert_eq!(e039.len(), 1, "{:?}", result.diagnostics);
        let suggestion = e039[0].suggestion.as_deref().unwrap_or_default();
        assert!(
            suggestion.ends_with(
                ". Use a column the upstream model produces, or add the intended derivation \
                 upstream"
            ),
            "{suggestion}"
        );
        assert!(!suggestion.contains("merge"), "{suggestion}");

        // Two merge upstreams in scope: the hint names both, in plural.
        let merge = |name: &str| {
            let mut model = make_model(name, "SELECT id, ts FROM raw.events");
            model.config.strategy = rocky_core::models::StrategyConfig::Merge {
                unique_key: vec!["id".into()],
                update_columns: None,
            };
            model
        };
        let result = compile_typechecks(vec![
            merge("m1"),
            merge("m2"),
            make_model("reader", "SELECT legacy FROM m1 JOIN m2 ON m1.id = m2.id"),
        ]);
        let e039 = e039_diagnostics(&result);
        assert_eq!(e039.len(), 1, "{:?}", result.diagnostics);
        let suggestion = e039[0].suggestion.as_deref().unwrap_or_default();
        assert!(
            suggestion.contains(
                ". 'm1', 'm2' are merge models: their tables may still hold 'legacy' if the \
                 model's SQL used to select it"
            ),
            "{suggestion}"
        );
    }

    /// An upstream whose plain star expands over a complete model is complete
    /// itself (#2701): a missing column read from it is E039, and it no longer
    /// hides a qualified missing column of another relation it is joined to.
    #[test]
    fn a_star_over_a_complete_model_makes_absence_provable() {
        let models = || {
            vec![
                make_model("src", "SELECT id, name FROM raw.orders"),
                make_model("stg", "SELECT *, upper(name) AS name_clean FROM src"),
                make_model("int", "SELECT id, name FROM raw.orders"),
            ]
        };
        for (sql, missing) in [
            ("SELECT nope FROM stg", "nope"),
            ("SELECT s.nope FROM stg s", "nope"),
            // The bench mart shape (#2699).
            (
                "SELECT i.id, i.no_such_column, s.name_clean FROM int i \
                 LEFT JOIN stg s ON i.id = s.id",
                "no_such_column",
            ),
        ] {
            let mut all = models();
            all.push(make_model("consumer", sql));
            let result = compile_typechecks(all);
            let e039 = e039_diagnostics(&result);
            assert_eq!(e039.len(), 1, "{sql}: {:?}", result.diagnostics);
            assert!(e039[0].message.contains(&format!("'{missing}'")), "{sql}");
        }
        for sql in [
            "SELECT id, name, name_clean FROM stg",
            "SELECT i.id, s.name_clean FROM int i LEFT JOIN stg s ON i.id = s.id",
        ] {
            let mut all = models();
            all.push(make_model("consumer", sql));
            let result = compile_typechecks(all);
            assert!(
                e039_diagnostics(&result).is_empty(),
                "{sql}: {:?}",
                result.diagnostics
            );
        }
        // A star over a raw table keeps the upstream opaque: no E039.
        let result = compile_typechecks(vec![
            make_model("stg", "SELECT *, 1 AS one FROM raw.orders"),
            make_model("int", "SELECT id FROM raw.orders"),
            make_model(
                "consumer",
                "SELECT i.nope FROM int i LEFT JOIN stg s ON i.id = s.id",
            ),
        ]);
        assert!(
            e039_diagnostics(&result).is_empty(),
            "{:?}",
            result.diagnostics
        );
    }

    /// A star modifier over a complete upstream model that names a column
    /// the model does not output is E039, as a plain read of it is (#2624
    /// red team, finding 2). A present name is clean.
    #[test]
    fn a_star_modifier_naming_a_column_a_complete_model_lacks_is_e039() {
        let result = compile_typechecks(vec![
            make_model("stg", "SELECT order_id, status FROM raw.orders"),
            make_model("bad", "SELECT * EXCLUDE (statsu) FROM stg"),
            make_model("good", "SELECT * EXCLUDE (status) FROM stg"),
        ]);
        let e039 = e039_diagnostics(&result);
        assert_eq!(e039.len(), 1, "{e039:?}");
        assert_eq!(e039[0].model, "bad");
        assert!(e039[0].message.contains("'statsu'"), "{}", e039[0].message);
    }

    #[test]
    fn known_missing_direct_projection_refuses() {
        let result = compile_typechecks(vec![
            make_model(
                "stg_orders",
                "SELECT order_id, customer_id, amount AS order_amount FROM raw.orders",
            ),
            make_model("fct_revenue", "SELECT order_id, amount FROM stg_orders"),
        ]);

        let diagnostics = e039_diagnostics(&result);
        assert_eq!(
            diagnostics.len(),
            1,
            "diagnostics: {:?}",
            result.diagnostics
        );
        let diagnostic = diagnostics[0];
        assert_eq!(diagnostic.model, "fct_revenue");
        assert!(diagnostic.message.contains("'amount'"));
        assert!(diagnostic.message.contains("'stg_orders'"));
        assert_eq!(diagnostic.span.as_ref().map(|span| span.line), Some(1));
        assert_eq!(diagnostic.span.as_ref().map(|span| span.col), Some(1));
    }

    /// A snapshot model's table also holds the SCD2 metadata columns, so a
    /// reader projecting them must not get E039; a truly absent column still
    /// does.
    #[test]
    fn snapshot_metadata_columns_are_readable_downstream() {
        let mut snap = make_model(
            "snap",
            "SELECT order_id, amount, updated_at FROM raw.orders",
        );
        snap.config.strategy = toml::from_str(
            "type = \"snapshot\"\nunique_key = \"order_id\"\nstrategy = \"timestamp\"\n\
             updated_at = \"updated_at\"\nsnapshot_meta_column_names = { scd_id = \"version_id\" }",
        )
        .unwrap();
        let result = compile_typechecks(vec![
            snap.clone(),
            make_model(
                "reader",
                "SELECT order_id, valid_from, valid_to, is_current, version_id FROM snap",
            ),
        ]);
        assert!(
            e039_diagnostics(&result).is_empty(),
            "{:?}",
            result.diagnostics
        );

        let result = compile_typechecks(vec![
            snap,
            make_model("reader", "SELECT order_id, snapshot_id FROM snap"),
        ]);
        assert_eq!(
            e039_diagnostics(&result).len(),
            1,
            "{:?}",
            result.diagnostics
        );
    }

    #[test]
    fn known_missing_qualified_projection_refuses_but_valid_alias_passes() {
        for (projection, expected_errors) in [
            ("s.amount", 1),
            ("s.order_amount", 0),
            ("stg_orders.amount", 0),
        ] {
            let sql = format!("SELECT {projection} FROM stg_orders AS s");
            let result = compile_typechecks(vec![
                make_model(
                    "stg_orders",
                    "SELECT amount AS order_amount FROM raw.orders",
                ),
                make_model("consumer", &sql),
            ]);
            assert_eq!(
                e039_diagnostics(&result).len(),
                expected_errors,
                "projection {projection}: {:?}",
                result.diagnostics
            );
        }
    }

    #[test]
    fn known_missing_check_preserves_alias_and_nested_scopes() {
        for sql in [
            "SELECT order_id AS id2, id2 FROM stg_orders",
            "SELECT u FROM stg_orders AS u",
            "SELECT missing FROM stg_orders AS u(order_id, order_amount)",
            "WITH stg_orders AS (SELECT 1 AS missing) SELECT missing FROM stg_orders",
            "SELECT scoped.missing FROM (SELECT 1 AS missing) AS scoped",
            "SELECT sha256(order_amount) AS digest FROM stg_orders",
            "SELECT item FROM stg_orders LATERAL VIEW explode(array(1)) t AS item",
            "SELECT missing FROM stg_orders()",
            "SELECT s.foo FROM stg_orders AS s",
            "SELECT rowid FROM stg_orders",
            "SELECT s.ROWID FROM stg_orders AS s",
            "SELECT _metadata FROM stg_orders",
            "SELECT _PARTITIONTIME FROM stg_orders",
            "SELECT _partitiondate FROM stg_orders",
            "SELECT id_1 FROM stg_orders",
        ] {
            let upstream_sql = match sql {
                "SELECT s.foo FROM stg_orders AS s" => "SELECT payload AS s FROM raw.orders",
                "SELECT id_1 FROM stg_orders" => "SELECT 1 AS id, 2 AS id",
                _ => "SELECT order_id, amount AS order_amount FROM raw.orders",
            };
            let result = compile_typechecks(vec![
                make_model("stg_orders", upstream_sql),
                make_model("consumer", sql),
            ]);
            assert!(
                e039_diagnostics(&result).is_empty(),
                "valid or deferred scope must remain accepted for {sql}: {:?}",
                result.diagnostics
            );
        }
    }

    #[test]
    fn known_warehouse_pseudo_column_names_remain_conservative() {
        for name in [
            "rowid",
            "ROWID",
            "_metadata",
            "_PARTITIONTIME",
            "_partitiondate",
            "METADATA$FILENAME",
            "metadata$file_row_number",
        ] {
            assert!(is_warehouse_pseudo_column(name), "{name}");
        }
        assert!(!is_warehouse_pseudo_column("ordinary_column"));
    }

    #[test]
    fn known_missing_check_requires_exact_single_model_binding() {
        let mut qualified_physical =
            make_model("physical_reader", "SELECT missing FROM raw.upstream");
        qualified_physical.config.depends_on = vec!["upstream".to_string()];

        for consumer in [
            qualified_physical,
            make_model(
                "mixed_reader",
                "SELECT missing FROM upstream JOIN raw.extra ON upstream.id = raw.extra.id",
            ),
            make_model("source_reader", "SELECT missing FROM raw.orders"),
        ] {
            let result = compile_typechecks(vec![
                make_model("upstream", "SELECT id FROM raw.orders"),
                consumer,
            ]);
            assert!(
                e039_diagnostics(&result).is_empty(),
                "non-exact or mixed binding must stay conservative: {:?}",
                result.diagnostics
            );
        }
    }

    #[test]
    fn known_missing_check_requires_complete_plain_upstream_projection() {
        for upstream_sql in [
            "SELECT * FROM raw.orders",
            "SELECT (order_id), amount FROM raw.orders",
            // Parsed since #2618.
            "SELECT * EXCLUDE (secret) FROM raw.orders",
            "SELECT * REPLACE (1 AS amount) FROM raw.orders",
        ] {
            let result = compile_typechecks(vec![
                make_model("upstream", upstream_sql),
                make_model("consumer", "SELECT missing FROM upstream"),
            ]);
            assert!(
                e039_diagnostics(&result).is_empty(),
                "incomplete upstream must suppress absence for {upstream_sql}: {:?}",
                result.diagnostics
            );
        }

        assert!(!has_provably_fixed_output_names(
            "SELECT id FROM raw.left UNION BY NAME SELECT id FROM raw.right",
            true,
            ParseDialect::UNTARGETED
        ));
    }

    #[test]
    fn known_missing_check_skips_output_expanding_upstream_functions() {
        let result = compile_typechecks(vec![
            make_model("upstream", "SELECT unnest(array(1, 2)) AS x"),
            make_model("consumer", "SELECT a FROM upstream"),
        ]);
        assert!(
            e039_diagnostics(&result).is_empty(),
            "an aliased function can expand to different physical output names: {:?}",
            result.diagnostics
        );
    }

    #[test]
    fn parser_062_star_modifier_compatibility_gate_is_explicit() {
        let dialect = ParseDialect::UNTARGETED;
        // `* EXCLUDE` and `* REPLACE` parse since #2618 and are in the
        // incomplete-upstream controls above.
        let sql = "SELECT * RENAME (amount AS order_amount) FROM raw.orders";
        assert!(
            dialect.parse(sql).is_err(),
            "sqlparser 0.62 baseline unexpectedly accepts {sql}; add it to the incomplete-upstream controls before upgrading"
        );
    }

    #[test]
    fn test_join_type_mismatch_detected() {
        let models = vec![
            make_model("a", "SELECT id, value FROM source.raw.t1"),
            make_model("b", "SELECT id, label FROM source.raw.t2"),
            make_model(
                "c",
                "SELECT a.id, a.value, b.label FROM a JOIN b ON a.id = b.id",
            ),
        ];

        let project = Project::from_models(models).unwrap();

        let mut external = HashMap::new();
        external.insert(
            "source.raw.t1".to_string(),
            vec![
                rocky_ir::ColumnInfo {
                    name: "id".into(),
                    data_type: "BIGINT".into(),
                    nullable: false,
                },
                rocky_ir::ColumnInfo {
                    name: "value".into(),
                    data_type: "STRING".into(),
                    nullable: true,
                },
            ],
        );
        external.insert(
            "source.raw.t2".to_string(),
            vec![
                rocky_ir::ColumnInfo {
                    name: "id".into(),
                    data_type: "STRING".into(),
                    nullable: false,
                },
                rocky_ir::ColumnInfo {
                    name: "label".into(),
                    data_type: "STRING".into(),
                    nullable: true,
                },
            ],
        );

        let graph = build_semantic_graph(&project, &external).unwrap();

        let mut sources = HashMap::new();
        sources.insert(
            "source.raw.t1".to_string(),
            source_schema(&[
                ("id", RockyType::Int64, false),
                ("value", RockyType::String, true),
            ]),
        );
        sources.insert(
            "source.raw.t2".to_string(),
            source_schema(&[
                ("id", RockyType::String, false),
                ("label", RockyType::String, true),
            ]),
        );

        let result = typecheck_project(&graph, &sources, None);
        let type_errors: Vec<_> = result
            .diagnostics
            .iter()
            .filter(|d| &*d.code == "E001")
            .collect();
        assert!(
            !type_errors.is_empty(),
            "should detect join key type mismatch"
        );
    }

    #[test]
    fn test_join_compatible_types_warning() {
        let models = vec![
            make_model("a", "SELECT id FROM source.raw.t1"),
            make_model("b", "SELECT id FROM source.raw.t2"),
            make_model("c", "SELECT a.id FROM a JOIN b ON a.id = b.id"),
        ];

        let project = Project::from_models(models).unwrap();

        let mut external = HashMap::new();
        external.insert(
            "source.raw.t1".to_string(),
            vec![rocky_ir::ColumnInfo {
                name: "id".into(),
                data_type: "INT".into(),
                nullable: false,
            }],
        );
        external.insert(
            "source.raw.t2".to_string(),
            vec![rocky_ir::ColumnInfo {
                name: "id".into(),
                data_type: "BIGINT".into(),
                nullable: false,
            }],
        );

        let graph = build_semantic_graph(&project, &external).unwrap();

        let mut sources = HashMap::new();
        sources.insert(
            "source.raw.t1".to_string(),
            source_schema(&[("id", RockyType::Int32, false)]),
        );
        sources.insert(
            "source.raw.t2".to_string(),
            source_schema(&[("id", RockyType::Int64, false)]),
        );

        let result = typecheck_project(&graph, &sources, None);
        let warnings: Vec<_> = result
            .diagnostics
            .iter()
            .filter(|d| &*d.code == "W001")
            .collect();
        assert!(
            !warnings.is_empty(),
            "should warn about implicit type coercion"
        );
    }

    // --- New expression-level inference tests ---

    #[test]
    fn test_infer_expr_literal_int() {
        let scope = TypeScope::new();
        let expr = parse_expr("42");
        assert_eq!(infer_expr_type(&expr, &scope).0, RockyType::Int64);
    }

    #[test]
    fn test_infer_expr_literal_string() {
        let scope = TypeScope::new();
        let expr = parse_expr("'hello'");
        assert_eq!(infer_expr_type(&expr, &scope).0, RockyType::String);
    }

    #[test]
    fn test_infer_expr_literal_bool() {
        let scope = TypeScope::new();
        let expr = parse_expr("TRUE");
        assert_eq!(infer_expr_type(&expr, &scope).0, RockyType::Boolean);
    }

    #[test]
    fn test_infer_expr_cast() {
        let scope = TypeScope::with_target(duckdb());
        let expr = parse_expr("CAST(x AS BIGINT)");
        assert_eq!(infer_expr_type(&expr, &scope).0, RockyType::Int64);
    }

    /// #2333: a cast to a name whose width differs between warehouses takes
    /// the width of the model's warehouse, and is `Unknown` when that is not
    /// known. The input `x` is a known `BIGINT NOT NULL`.
    #[test]
    fn a_cast_target_is_typed_for_the_models_warehouse() {
        use OperandDialect as D;
        let f32 = RockyType::Float32;
        let f64 = RockyType::Float64;
        let i32 = RockyType::Int32;
        let i64 = RockyType::Int64;
        let n38 = RockyType::Decimal {
            precision: 38,
            scale: 0,
        };
        let ts = RockyType::Timestamp;
        let unknown = RockyType::Unknown;
        // (target, [DuckDB, Snowflake, Databricks, BigQuery, Trino, SQL Server,
        //  PostgreSQL, Redshift], no known warehouse)
        let rows: Vec<(&str, [&RockyType; 8], &RockyType)> = vec![
            (
                "FLOAT",
                [&f32, &f64, &f32, &unknown, &unknown, &f64, &f64, &f64],
                &unknown,
            ),
            (
                "REAL",
                [&f32, &f64, &f32, &unknown, &f32, &f32, &f32, &f32],
                &unknown,
            ),
            (
                "FLOAT(24)",
                [
                    &unknown, &unknown, &unknown, &unknown, &unknown, &f32, &f32, &unknown,
                ],
                &unknown,
            ),
            (
                "FLOAT(53)",
                [
                    &unknown, &unknown, &unknown, &unknown, &unknown, &f64, &f64, &unknown,
                ],
                &unknown,
            ),
            (
                "INT",
                [&i32, &n38, &i32, &i64, &i32, &i32, &i32, &i32],
                &unknown,
            ),
            (
                "INTEGER",
                [&i32, &n38, &i32, &i64, &i32, &i32, &i32, &i32],
                &unknown,
            ),
            (
                "SMALLINT",
                [&i32, &n38, &i32, &i64, &i32, &i32, &i32, &i32],
                &unknown,
            ),
            (
                "TINYINT",
                [&i32, &n38, &i32, &i64, &i32, &i32, &unknown, &unknown],
                &unknown,
            ),
            (
                "BIGINT",
                [&i64, &n38, &i64, &i64, &i64, &i64, &i64, &i64],
                &unknown,
            ),
            (
                "TIMESTAMP",
                [&ts, &unknown, &ts, &ts, &ts, &unknown, &ts, &ts],
                &unknown,
            ),
            // Names that mean the same everywhere keep their type with no
            // known warehouse.
            ("DOUBLE", [&f64; 8], &f64),
            ("DATE", [&RockyType::Date; 8], &RockyType::Date),
        ];
        let dialects = [
            D::DuckDb,
            D::Snowflake,
            D::Databricks,
            D::BigQuery,
            D::Trino,
            D::SqlServer,
            D::Postgres,
            D::Redshift,
        ];
        let typed = |target: OperandTarget, cast: &str| {
            let mut scope = TypeScope::with_target(target);
            scope
                .columns
                .insert(CiKey::owned("x".to_string()), (RockyType::Int64, false));
            infer_expr_type(&parse_expr(&format!("CAST(x AS {cast})")), &scope).0
        };
        for (cast, per_dialect, none) in &rows {
            for (dialect, expected) in dialects.iter().zip(per_dialect) {
                assert_eq!(
                    &typed(Some(*dialect).into(), cast),
                    *expected,
                    "CAST(x AS {cast}) on {}",
                    dialect.name()
                );
            }
            assert_eq!(
                &typed(OperandTarget::Unconfigured, cast),
                *none,
                "CAST(x AS {cast}) with no target"
            );
            // A warehouse Rocky has no width table for leaves it unknown too.
            let unruled = OperandTarget::Targets {
                dialects: vec![D::DuckDb],
                unruled: vec!["clickhouse".to_string()],
            };
            assert_eq!(&typed(unruled, cast), *none, "CAST(x AS {cast}) + unruled");
        }
        // A model on two warehouses has a type only where they agree.
        let both = |a, b| OperandTarget::Targets {
            dialects: vec![a, b],
            unruled: Vec::new(),
        };
        assert_eq!(typed(both(D::DuckDb, D::Databricks), "INT"), i32);
        assert_eq!(typed(both(D::DuckDb, D::Snowflake), "INT"), unknown);
        assert_eq!(typed(both(D::Postgres, D::Snowflake), "FLOAT"), f64);
    }

    /// #2333: each model is typed for its own warehouse; a model with no
    /// entry takes the default.
    #[test]
    fn each_model_casts_for_its_own_warehouse() {
        let sources = HashMap::from([(
            "t".to_string(),
            source_schema(&[("x", RockyType::Int64, false)]),
        )]);
        let sql = "SELECT CAST(x AS INT) AS i FROM t";
        let project =
            Project::from_models(vec![make_model("on_duck", sql), make_model("on_sf", sql)])
                .unwrap();
        let graph = build_semantic_graph(&project, &HashMap::new()).unwrap();
        let mut targets = TargetDialects::uniform(duckdb());
        targets.set("on_sf", Some(OperandDialect::Snowflake).into());
        let result =
            typecheck_project_for_targets(&graph, &sources, &project.models, None, &targets);
        assert_eq!(
            result.typed_models["on_duck"][0].data_type,
            RockyType::Int32
        );
        assert_eq!(
            result.typed_models["on_sf"][0].data_type,
            RockyType::Decimal {
                precision: 38,
                scale: 0
            }
        );
    }

    /// #2333: on Snowflake `CAST(int_col AS BIGINT)` is `NUMBER(38,0)`. The
    /// integer fits, so the cast cannot fail and a NOT NULL input stays NOT
    /// NULL; a narrower DECIMAL can overflow.
    #[test]
    fn an_integer_cast_to_a_wide_decimal_keeps_the_inputs_nullability() {
        let mut scope = TypeScope::with_target(Some(OperandDialect::Snowflake).into());
        for (name, ty) in [("i32", RockyType::Int32), ("i64", RockyType::Int64)] {
            scope
                .columns
                .insert(CiKey::owned(name.to_string()), (ty, false));
        }
        let n38 = RockyType::Decimal {
            precision: 38,
            scale: 0,
        };
        for (expr, ty, nullable) in [
            ("CAST(i64 AS BIGINT)", &n38, false),
            ("CAST(i32 AS INT)", &n38, false),
            // The input's integer width is a guess: the product may not
            // fit, and a non-ANSI cast of it returns NULL.
            ("CAST(i32 * 1000000 AS BIGINT)", &n38, true),
            ("CAST(i64 * i64 AS DECIMAL(38,0))", &n38, true),
            (
                "CAST(i32 AS DECIMAL(10,0))",
                &RockyType::Decimal {
                    precision: 10,
                    scale: 0,
                },
                false,
            ),
            (
                "CAST(i32 AS DECIMAL(9,0))",
                &RockyType::Decimal {
                    precision: 9,
                    scale: 0,
                },
                true,
            ),
            (
                "CAST(i64 AS DECIMAL(18,0))",
                &RockyType::Decimal {
                    precision: 18,
                    scale: 0,
                },
                true,
            ),
        ] {
            assert_eq!(
                infer_expr_type(&parse_expr(expr), &scope),
                (ty.clone(), nullable),
                "{expr}"
            );
        }
    }

    #[test]
    fn test_infer_expr_cast_decimal() {
        let scope = TypeScope::new();
        let expr = parse_expr("CAST(x AS DECIMAL(10,2))");
        assert_eq!(
            infer_expr_type(&expr, &scope).0,
            RockyType::Decimal {
                precision: 10,
                scale: 2
            }
        );
    }

    #[test]
    fn test_infer_expr_comparison_is_boolean() {
        let scope = TypeScope::new();
        let expr = parse_expr("a > b");
        assert_eq!(infer_expr_type(&expr, &scope).0, RockyType::Boolean);
    }

    #[test]
    fn test_infer_expr_arithmetic() {
        let mut scope = TypeScope::new();
        scope
            .columns
            .insert(CiKey::owned("x".to_string()), (RockyType::Int64, false));
        scope
            .columns
            .insert(CiKey::owned("y".to_string()), (RockyType::Int64, false));
        let expr = parse_expr("x + y");
        assert_eq!(infer_expr_type(&expr, &scope).0, RockyType::Int64);
    }

    #[test]
    fn test_infer_expr_count() {
        let scope = TypeScope::new();
        let expr = parse_expr("COUNT(*)");
        let (ty, nullable) = infer_expr_type(&expr, &scope);
        assert_eq!(ty, RockyType::Int64);
        assert!(!nullable, "COUNT should be non-nullable");
    }

    #[test]
    fn test_infer_expr_sum() {
        let mut scope = TypeScope::new();
        scope.columns.insert(
            CiKey::owned("amount".to_string()),
            (RockyType::Int64, false),
        );
        let expr = parse_expr("SUM(amount)");
        let (ty, nullable) = infer_expr_type(&expr, &scope);
        assert_eq!(ty, RockyType::Int64);
        assert!(nullable, "SUM should be nullable (empty group)");
    }

    /// The expression pass gives `AVG` the `Float64` guess only for a column
    /// that is not in scope at all; a column in scope with a type Rocky does
    /// not model, in any case spelling or qualified, and any expression of
    /// unknown type, give `Unknown` (#2588).
    #[test]
    fn test_infer_expr_avg_unknown_argument_by_resolution() {
        let mut scope = TypeScope::new();
        scope
            .columns
            .insert(CiKey::owned("span".to_string()), (RockyType::Unknown, true));
        scope.columns.insert(
            CiKey::owned("start_ts".to_string()),
            (RockyType::Timestamp, true),
        );
        scope.columns.insert(
            CiKey::owned("end_ts".to_string()),
            (RockyType::Timestamp, true),
        );
        let mut t = HashMap::new();
        t.insert(CiKey::owned("span".to_string()), (RockyType::Unknown, true));
        scope.qualified.insert(CiKey::owned("t".to_string()), t);
        for sql in [
            "AVG(span)",
            "AVG(SPAN)",
            "AVG((span))",
            "AVG(t.span)",
            "AVG(end_ts - start_ts)",
        ] {
            assert_eq!(
                infer_expr_type(&parse_expr(sql), &scope).0,
                RockyType::Unknown,
                "{sql}"
            );
        }
        for sql in ["AVG(missing)", "AVG(t.missing)", "AVG(u.span)"] {
            assert_eq!(
                infer_expr_type(&parse_expr(sql), &scope).0,
                RockyType::Float64,
                "{sql}"
            );
        }
    }

    #[test]
    fn test_infer_expr_avg() {
        let mut scope = TypeScope::new();
        let expr = parse_expr("AVG(x)");

        // An argument Rocky cannot resolve keeps `Float64`. Degrading it to
        // `Unknown` would silently disable the column's E011 contract check
        // (`contracts.rs` skips type validation for `Unknown`), which is a
        // fail-open at a gate rather than conservative inference.
        assert_eq!(infer_expr_type(&expr, &scope).0, RockyType::Float64);

        scope
            .columns
            .insert(CiKey::owned("x".to_string()), (RockyType::Int64, false));
        assert_eq!(infer_expr_type(&expr, &scope).0, RockyType::Float64);

        scope
            .columns
            .insert(CiKey::owned("x".to_string()), (RockyType::Float32, false));
        assert_eq!(infer_expr_type(&expr, &scope).0, RockyType::Float64);

        // Only an exact-numeric input is dialect-dependent enough to withhold.
        scope.columns.insert(
            CiKey::owned("x".to_string()),
            (
                RockyType::Decimal {
                    precision: 10,
                    scale: 2,
                },
                false,
            ),
        );
        assert_eq!(infer_expr_type(&expr, &scope).0, RockyType::Unknown);
    }

    #[test]
    fn test_infer_expr_is_null_boolean() {
        let scope = TypeScope::new();
        let expr = parse_expr("x IS NULL");
        let (ty, nullable) = infer_expr_type(&expr, &scope);
        assert_eq!(ty, RockyType::Boolean);
        assert!(!nullable, "IS NULL should be non-nullable");
    }

    #[test]
    fn test_infer_expr_in_list_nullability() {
        let mut scope = TypeScope::new();
        scope
            .columns
            .insert(CiKey::owned("a".to_string()), (RockyType::Int64, false));
        scope
            .columns
            .insert(CiKey::owned("n".to_string()), (RockyType::Int64, true));

        for sql in ["a IN (1, 2)", "a NOT IN (1, 2)"] {
            let (ty, nullable) = infer_expr_type(&parse_expr(sql), &scope);
            assert_eq!(ty, RockyType::Boolean, "{sql}");
            assert!(
                !nullable,
                "{sql}: non-null operand and items is non-nullable"
            );
        }
        for sql in [
            "a NOT IN (1, NULL)",
            "a IN (1, NULL)",
            "n IN (1, 2)",
            "a NOT IN (1, n)",
        ] {
            let (ty, nullable) = infer_expr_type(&parse_expr(sql), &scope);
            assert_eq!(ty, RockyType::Boolean, "{sql}");
            assert!(nullable, "{sql}: a NULL operand or item makes IN nullable");
        }
    }

    #[test]
    fn test_infer_expr_case_when() {
        let mut scope = TypeScope::new();
        scope.columns.insert(
            CiKey::owned("status".to_string()),
            (RockyType::String, false),
        );
        let expr = parse_expr("CASE WHEN status = 'a' THEN 1 ELSE 0 END");
        assert_eq!(infer_expr_type(&expr, &scope).0, RockyType::Int64);
    }

    #[test]
    fn test_infer_expr_coalesce_non_nullable() {
        let mut scope = TypeScope::new();
        scope
            .columns
            .insert(CiKey::owned("a".to_string()), (RockyType::Int64, true));
        let expr = parse_expr("COALESCE(a, 0)");
        let (ty, nullable) = infer_expr_type(&expr, &scope);
        assert_eq!(ty, RockyType::Int64);
        assert!(
            !nullable,
            "COALESCE with literal fallback should be non-nullable"
        );
    }

    #[test]
    fn test_infer_select_types_full() {
        let sql =
            "SELECT id, CAST(amount AS DECIMAL(10,2)) AS amount_dec, COUNT(*) AS cnt FROM orders";
        let mut scope = HashMap::new();
        scope.insert(
            "orders".to_string(),
            vec![
                TypedColumn {
                    name: "id".into(),
                    data_type: RockyType::Int64,
                    nullable: false,
                },
                TypedColumn {
                    name: "amount".into(),
                    data_type: RockyType::Float64,
                    nullable: true,
                },
            ],
        );

        let result = infer_select_types(sql, &scope, "test").unwrap();
        assert_eq!(result.len(), 3);
        assert_eq!(result[0].name, "id");
        assert_eq!(result[0].data_type, RockyType::Int64);
        assert_eq!(result[1].name, "amount_dec");
        assert_eq!(
            result[1].data_type,
            RockyType::Decimal {
                precision: 10,
                scale: 2
            }
        );
        assert_eq!(result[2].name, "cnt");
        assert_eq!(result[2].data_type, RockyType::Int64);
    }

    // --- CTE tests ---

    #[test]
    fn test_cte_simple() {
        let sql = "WITH cte AS (SELECT 1 AS x, 'hello' AS y) SELECT x, y FROM cte";
        let result = infer_select_types(sql, &HashMap::new(), "test").unwrap();
        assert_eq!(result.len(), 2);
        assert_eq!(result[0].name, "x");
        assert_eq!(result[0].data_type, RockyType::Int64);
        assert_eq!(result[1].name, "y");
        assert_eq!(result[1].data_type, RockyType::String);
    }

    #[test]
    fn test_cte_chain() {
        let sql = "WITH a AS (SELECT 1 AS id), b AS (SELECT id FROM a) SELECT id FROM b";
        let result = infer_select_types(sql, &HashMap::new(), "test").unwrap();
        assert_eq!(result.len(), 1);
        assert_eq!(result[0].name, "id");
        assert_eq!(result[0].data_type, RockyType::Int64);
    }

    #[test]
    fn test_cte_with_upstream_scope() {
        let sql = "WITH filtered AS (SELECT id, amount FROM orders WHERE amount > 0) SELECT id, amount FROM filtered";
        let mut scope = HashMap::new();
        scope.insert(
            "orders".to_string(),
            vec![
                TypedColumn {
                    name: "id".into(),
                    data_type: RockyType::Int64,
                    nullable: false,
                },
                TypedColumn {
                    name: "amount".into(),
                    data_type: RockyType::Float64,
                    nullable: true,
                },
            ],
        );
        let result = infer_select_types(sql, &scope, "test").unwrap();
        assert_eq!(result.len(), 2);
        assert_eq!(result[0].data_type, RockyType::Int64);
        assert_eq!(result[1].data_type, RockyType::Float64);
    }

    #[test]
    fn test_cte_with_aggregation() {
        let sql = "WITH totals AS (SELECT customer_id, SUM(amount) AS total FROM orders GROUP BY customer_id) SELECT customer_id, total FROM totals";
        let mut scope = HashMap::new();
        scope.insert(
            "orders".to_string(),
            vec![
                TypedColumn {
                    name: "customer_id".into(),
                    data_type: RockyType::Int64,
                    nullable: false,
                },
                TypedColumn {
                    name: "amount".into(),
                    data_type: RockyType::Int64,
                    nullable: false,
                },
            ],
        );
        let result = infer_select_types(sql, &scope, "test").unwrap();
        assert_eq!(result.len(), 2);
        assert_eq!(result[0].name, "customer_id");
        assert_eq!(result[1].name, "total");
        // SUM of Int64 → Int64
        assert_eq!(result[1].data_type, RockyType::Int64);
    }

    // --- Window function tests ---

    #[test]
    fn test_infer_window_row_number() {
        let scope = TypeScope::new();
        let expr = parse_expr("ROW_NUMBER() OVER (PARTITION BY x ORDER BY y)");
        let (ty, nullable) = infer_expr_type(&expr, &scope);
        assert_eq!(ty, RockyType::Int64);
        assert!(!nullable, "ROW_NUMBER is never null");
    }

    #[test]
    fn test_infer_window_rank() {
        let scope = TypeScope::new();
        let expr = parse_expr("RANK() OVER (ORDER BY amount DESC)");
        assert_eq!(infer_expr_type(&expr, &scope).0, RockyType::Int64);
    }

    #[test]
    fn test_infer_window_percent_rank() {
        let scope = TypeScope::new();
        let expr = parse_expr("PERCENT_RANK() OVER (ORDER BY amount)");
        assert_eq!(infer_expr_type(&expr, &scope).0, RockyType::Float64);
    }

    #[test]
    fn test_infer_window_cume_dist() {
        let scope = TypeScope::new();
        let expr = parse_expr("CUME_DIST() OVER (ORDER BY amount)");
        assert_eq!(infer_expr_type(&expr, &scope).0, RockyType::Float64);
    }

    #[test]
    fn test_infer_window_lag() {
        let mut scope = TypeScope::new();
        scope.columns.insert(
            CiKey::owned("amount".to_string()),
            (RockyType::Float64, false),
        );
        let expr = parse_expr("LAG(amount, 1) OVER (ORDER BY order_date)");
        let (ty, nullable) = infer_expr_type(&expr, &scope);
        assert_eq!(ty, RockyType::Float64);
        assert!(nullable, "LAG can produce nulls");
    }

    #[test]
    fn test_infer_window_lead() {
        let mut scope = TypeScope::new();
        scope.columns.insert(
            CiKey::owned("status".to_string()),
            (RockyType::String, false),
        );
        let expr = parse_expr("LEAD(status) OVER (ORDER BY id)");
        let (ty, nullable) = infer_expr_type(&expr, &scope);
        assert_eq!(ty, RockyType::String);
        assert!(nullable);
    }

    #[test]
    fn test_infer_window_first_value() {
        let mut scope = TypeScope::new();
        scope.columns.insert(
            CiKey::owned("amount".to_string()),
            (RockyType::Int64, false),
        );
        let expr = parse_expr("FIRST_VALUE(amount) OVER (PARTITION BY customer_id ORDER BY ts)");
        assert_eq!(infer_expr_type(&expr, &scope).0, RockyType::Int64);
    }

    #[test]
    fn test_infer_window_sum_over() {
        let mut scope = TypeScope::new();
        scope.columns.insert(
            CiKey::owned("amount".to_string()),
            (RockyType::Int64, false),
        );
        let expr = parse_expr("SUM(amount) OVER (PARTITION BY customer_id)");
        let (ty, nullable) = infer_expr_type(&expr, &scope);
        assert_eq!(ty, RockyType::Int64);
        assert!(nullable, "windowed SUM is nullable");
    }

    #[test]
    fn test_infer_window_count_over() {
        let scope = TypeScope::new();
        let expr = parse_expr("COUNT(*) OVER (PARTITION BY customer_id)");
        let (ty, nullable) = infer_expr_type(&expr, &scope);
        assert_eq!(ty, RockyType::Int64);
        assert!(!nullable, "COUNT is never null");
    }

    #[test]
    fn test_infer_window_avg_over() {
        let mut scope = TypeScope::new();
        let expr = parse_expr("AVG(amount) OVER (ORDER BY id)");
        assert_eq!(infer_expr_type(&expr, &scope).0, RockyType::Float64);

        // The windowed form routes through the same rule as the aggregate form.
        scope.columns.insert(
            CiKey::owned("amount".to_string()),
            (
                RockyType::Decimal {
                    precision: 10,
                    scale: 2,
                },
                false,
            ),
        );
        assert_eq!(infer_expr_type(&expr, &scope).0, RockyType::Unknown);
    }

    #[test]
    fn test_infer_window_ntile() {
        let scope = TypeScope::new();
        let expr = parse_expr("NTILE(4) OVER (ORDER BY amount)");
        assert_eq!(infer_expr_type(&expr, &scope).0, RockyType::Int64);
    }

    #[test]
    fn test_infer_window_nth_value() {
        let mut scope = TypeScope::new();
        scope
            .columns
            .insert(CiKey::owned("name".to_string()), (RockyType::String, false));
        let expr = parse_expr("NTH_VALUE(name, 2) OVER (ORDER BY id)");
        let (ty, nullable) = infer_expr_type(&expr, &scope);
        assert_eq!(ty, RockyType::String);
        assert!(nullable, "NTH_VALUE is nullable");
    }

    // --- Subquery tests ---

    #[test]
    fn test_infer_exists_is_boolean() {
        let scope = TypeScope::new();
        let expr = parse_expr("EXISTS (SELECT 1 FROM orders)");
        assert_eq!(infer_expr_type(&expr, &scope).0, RockyType::Boolean);
    }

    #[test]
    fn test_infer_in_subquery_is_boolean() {
        let scope = TypeScope::new();
        let expr = parse_expr("id IN (SELECT order_id FROM orders)");
        assert_eq!(infer_expr_type(&expr, &scope).0, RockyType::Boolean);
    }

    // --- Additional function tests ---

    #[test]
    fn test_infer_length() {
        let scope = TypeScope::new();
        let expr = parse_expr("LENGTH('hello')");
        assert_eq!(infer_expr_type(&expr, &scope).0, RockyType::Int64);
    }

    #[test]
    fn test_infer_year() {
        let scope = TypeScope::new();
        let expr = parse_expr("YEAR(order_date)");
        assert_eq!(infer_expr_type(&expr, &scope).0, RockyType::Int32);
    }

    #[test]
    fn test_infer_datediff() {
        let scope = TypeScope::new();
        let expr = parse_expr("DATEDIFF(DAY, start_date, end_date)");
        assert_eq!(infer_expr_type(&expr, &scope).0, RockyType::Int64);
    }

    #[test]
    fn test_infer_nullif() {
        let mut scope = TypeScope::new();
        scope
            .columns
            .insert(CiKey::owned("x".to_string()), (RockyType::Int64, false));
        let expr = parse_expr("NULLIF(x, 0)");
        let (ty, nullable) = infer_expr_type(&expr, &scope);
        assert_eq!(ty, RockyType::Int64);
        assert!(nullable, "NULLIF always nullable");
    }

    /// Helper to parse a single SQL expression for testing.
    fn parse_expr(expr_str: &str) -> Expr {
        let sql = format!("SELECT {expr_str}");
        let dialect = ParseDialect::UNTARGETED;
        let stmts = dialect.parse(&sql).unwrap();
        if let Statement::Query(q) = &stmts[0]
            && let SetExpr::Select(s) = q.body.as_ref()
        {
            if let SelectItem::UnnamedExpr(e) = &s.projection[0] {
                return e.clone();
            }
            if let SelectItem::ExprWithAlias { expr, .. } = &s.projection[0] {
                return expr.clone();
            }
        }
        panic!("failed to parse expression: {expr_str}");
    }

    // ----- time_interval validation tests (Phase 1.5) -----

    use rocky_ir::TimeGrain;
    use std::num::NonZeroU32;

    /// Build a `Model` whose strategy is `time_interval` with the given fields,
    /// and whose SQL contains both `@start_date` and `@end_date` (so the
    /// placeholder check passes by default — individual tests override `sql`
    /// when they want to exercise E024).
    fn make_time_interval_model(
        name: &str,
        time_column: &str,
        granularity: TimeGrain,
        first_partition: Option<&str>,
    ) -> Model {
        Model {
            drop_existing_kind: None,
            config: ModelConfig {
                name: name.to_string(),
                depends_on: vec![],
                strategy: StrategyConfig::TimeInterval {
                    time_column: time_column.to_string(),
                    granularity,
                    lookback: 0,
                    batch_size: NonZeroU32::new(1).unwrap(),
                    first_partition: first_partition.map(String::from),
                },
                target: TargetConfig {
                    catalog: "warehouse".into(),
                    schema: "marts".into(),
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
            sql: format!(
                "SELECT {time_column} FROM upstream WHERE {time_column} >= @start_date AND {time_column} < @end_date"
            ),
            file_path: format!("models/{name}.sql").into(),
            contract_path: None,
        }
    }

    fn typed_col(name: &str, ty: RockyType, nullable: bool) -> TypedColumn {
        TypedColumn {
            name: name.into(),
            data_type: ty,
            nullable,
        }
    }

    #[test]
    fn test_time_interval_clean_model_no_diags() {
        let model = make_time_interval_model("m", "order_date", TimeGrain::Day, None);
        let cols = vec![typed_col("order_date", RockyType::Date, false)];
        let diags = check_time_interval_strategy(&model, &cols, &[], &[], ParseDialect::UNTARGETED);
        assert!(
            diags.is_empty(),
            "expected no diagnostics for clean time_interval model, got: {diags:?}"
        );
    }

    #[test]
    fn test_time_interval_non_time_interval_strategy_no_diags() {
        // A FullRefresh model should produce zero diagnostics from the
        // time_interval pass.
        let mut model = make_time_interval_model("m", "order_date", TimeGrain::Day, None);
        model.config.strategy = StrategyConfig::FullRefresh;
        let cols = vec![typed_col("order_date", RockyType::Date, false)];
        let diags = check_time_interval_strategy(&model, &cols, &[], &[], ParseDialect::UNTARGETED);
        assert!(diags.is_empty());
    }

    #[test]
    fn test_e020_missing_time_column() {
        let model = make_time_interval_model("m", "order_date", TimeGrain::Day, None);
        let cols = vec![typed_col("other_col", RockyType::Date, false)];
        let diags = check_time_interval_strategy(&model, &cols, &[], &[], ParseDialect::UNTARGETED);
        assert!(diags.iter().any(|d| &*d.code == "E020"));
    }

    #[test]
    fn test_e021_wrong_column_type() {
        let model = make_time_interval_model("m", "order_date", TimeGrain::Day, None);
        let cols = vec![typed_col("order_date", RockyType::String, false)];
        let diags = check_time_interval_strategy(&model, &cols, &[], &[], ParseDialect::UNTARGETED);
        assert!(diags.iter().any(|d| &*d.code == "E021"));
    }

    #[test]
    fn test_e021_e022_e025_skipped_for_unknown_type() {
        // The compiler couldn't infer the type (e.g., source schema not
        // declared). E021/E022/E025 should NOT fire — the runtime will
        // catch any actual type mismatch when SQL execution fails.
        let model = make_time_interval_model("m", "order_date", TimeGrain::Hour, None);
        // Unknown + nullable=true would normally fire E021 (not temporal),
        // E022 (nullable), AND E025 (hour grain on non-TIMESTAMP).
        let cols = vec![typed_col("order_date", RockyType::Unknown, true)];
        let diags = check_time_interval_strategy(&model, &cols, &[], &[], ParseDialect::UNTARGETED);
        let codes: Vec<&str> = diags.iter().map(|d| &*d.code).collect();
        assert!(
            !codes.contains(&"E021"),
            "E021 should be skipped when type is Unknown, got: {codes:?}"
        );
        assert!(
            !codes.contains(&"E022"),
            "E022 should be skipped when type is Unknown, got: {codes:?}"
        );
        assert!(
            !codes.contains(&"E025"),
            "E025 should be skipped when type is Unknown, got: {codes:?}"
        );
    }

    #[test]
    fn test_e022_nullable_column() {
        // The WHERE filters `ts`, not the emitted `order_date`, so nothing
        // proves the key non-NULL.
        let mut model = make_time_interval_model("m", "order_date", TimeGrain::Day, None);
        model.sql = "SELECT CAST(ts AS DATE) AS order_date FROM upstream \
                     WHERE ts >= @start_date AND ts < @end_date"
            .to_string();
        let cols = vec![typed_col("order_date", RockyType::Date, true)];
        let diags = check_time_interval_strategy(&model, &cols, &[], &[], ParseDialect::UNTARGETED);
        assert!(diags.iter().any(|d| &*d.code == "E022"));
    }

    /// A nullable upstream column is no refusal when the model's own WHERE
    /// compares it: the comparison is never TRUE on NULL, so no emitted row
    /// has a NULL key. The standard `time_column >= @start_date` shape, on a
    /// column typed from a seed (every seed column reads as nullable).
    #[test]
    fn test_e022_skipped_when_where_compares_the_time_column() {
        let model = make_time_interval_model("m", "order_date", TimeGrain::Day, None);
        let cols = vec![typed_col("order_date", RockyType::Date, true)];
        let diags = check_time_interval_strategy(&model, &cols, &[], &[], ParseDialect::UNTARGETED);
        assert!(
            !diags.iter().any(|d| &*d.code == "E022"),
            "unexpected E022: {diags:?}"
        );

        // Qualified, aliased to its own name, the comparison on the right.
        let mut qualified = make_time_interval_model("m", "order_date", TimeGrain::Day, None);
        qualified.sql = "SELECT f.order_date AS order_date, f.category FROM fct AS f \
                         WHERE @start_date <= f.order_date AND f.order_date < @end_date"
            .to_string();
        let diags =
            check_time_interval_strategy(&qualified, &cols, &[], &[], ParseDialect::UNTARGETED);
        assert!(
            !diags.iter().any(|d| &*d.code == "E022"),
            "unexpected E022: {diags:?}"
        );
    }

    /// The null-rejection must be on the emitted column and certain: a
    /// comparison under OR, on another table's same-named column, or in a
    /// UNION keeps E022.
    #[test]
    fn test_e022_kept_when_the_where_does_not_reject_null_keys() {
        let cols = vec![typed_col("order_date", RockyType::Date, true)];
        for sql in [
            // OR: a row with a NULL key passes through the other branch.
            "SELECT order_date FROM upstream WHERE (order_date >= @start_date OR flag) \
             AND ts < @end_date AND ts >= @start_date",
            // The filter reads `o.order_date`; the output carries `p.order_date`.
            "SELECT p.order_date FROM o JOIN p ON o.id = p.id \
             WHERE o.order_date >= @start_date AND o.order_date < @end_date",
            // A set operation: the other branch is not filtered on the key.
            "SELECT order_date FROM a WHERE order_date >= @start_date AND order_date < @end_date \
             UNION ALL SELECT order_date FROM b WHERE ts >= @start_date AND ts < @end_date",
            // ROLLUP adds a grand-total row with a NULL key after the WHERE.
            "SELECT order_date, SUM(x) AS s FROM t \
             WHERE order_date >= @start_date AND order_date < @end_date GROUP BY ROLLUP(order_date)",
            "SELECT order_date, SUM(x) AS s FROM t \
             WHERE order_date >= @start_date AND order_date < @end_date \
             GROUP BY GROUPING SETS ((order_date), ())",
            // The comparison is on another column, not the key.
            "SELECT order_date FROM t WHERE ts >= @start_date AND ts < @end_date AND amount > 0",
            // The comparison is on an expression over the key.
            "SELECT order_date FROM t WHERE COALESCE(order_date, ts) >= @start_date \
             AND ts < @end_date",
            // A computed projection named like the key.
            "SELECT CAST(order_date AS DATE) AS order_date FROM t \
             WHERE order_date >= @start_date AND order_date < @end_date",
            // A wildcard projection.
            "SELECT * FROM t WHERE order_date >= @start_date AND order_date < @end_date",
        ] {
            let mut model = make_time_interval_model("m", "order_date", TimeGrain::Day, None);
            model.sql = sql.to_string();
            let diags =
                check_time_interval_strategy(&model, &cols, &[], &[], ParseDialect::UNTARGETED);
            assert!(
                diags.iter().any(|d| &*d.code == "E022"),
                "expected E022 for {sql}: {diags:?}"
            );
        }
    }

    #[test]
    fn test_e023_invalid_identifier() {
        let model = make_time_interval_model("m", "order date", TimeGrain::Day, None);
        let cols = vec![typed_col("order date", RockyType::Date, false)];
        let diags = check_time_interval_strategy(&model, &cols, &[], &[], ParseDialect::UNTARGETED);
        assert!(diags.iter().any(|d| &*d.code == "E023"));
    }

    #[test]
    fn test_e024_no_placeholders() {
        let mut model = make_time_interval_model("m", "order_date", TimeGrain::Day, None);
        model.sql = "SELECT order_date FROM upstream".into();
        let cols = vec![typed_col("order_date", RockyType::Date, false)];
        let diags = check_time_interval_strategy(&model, &cols, &[], &[], ParseDialect::UNTARGETED);
        assert!(diags.iter().any(|d| &*d.code == "E024"));
    }

    #[test]
    fn test_e024_only_start_date() {
        let mut model = make_time_interval_model("m", "order_date", TimeGrain::Day, None);
        model.sql = "SELECT order_date FROM upstream WHERE order_date >= @start_date".into();
        let cols = vec![typed_col("order_date", RockyType::Date, false)];
        let diags = check_time_interval_strategy(&model, &cols, &[], &[], ParseDialect::UNTARGETED);
        let e024: Vec<_> = diags.iter().filter(|d| &*d.code == "E024").collect();
        assert_eq!(e024.len(), 1, "expected one E024, got: {diags:?}");
        assert!(e024[0].is_error());
    }

    #[test]
    fn test_e024_only_end_date() {
        let mut model = make_time_interval_model("m", "order_date", TimeGrain::Day, None);
        model.sql = "SELECT order_date FROM upstream WHERE order_date < @end_date".into();
        let cols = vec![typed_col("order_date", RockyType::Date, false)];
        let diags = check_time_interval_strategy(&model, &cols, &[], &[], ParseDialect::UNTARGETED);
        assert!(diags.iter().any(|d| &*d.code == "E024" && d.is_error()));
    }

    #[test]
    fn test_e025_hour_grain_on_date_column() {
        let model = make_time_interval_model("m", "order_date", TimeGrain::Hour, None);
        let cols = vec![typed_col("order_date", RockyType::Date, false)];
        let diags = check_time_interval_strategy(&model, &cols, &[], &[], ParseDialect::UNTARGETED);
        assert!(diags.iter().any(|d| &*d.code == "E025"));
    }

    #[test]
    fn test_e025_hour_grain_on_timestamp_ok() {
        let model = make_time_interval_model("m", "event_at", TimeGrain::Hour, None);
        let cols = vec![typed_col("event_at", RockyType::Timestamp, false)];
        let diags = check_time_interval_strategy(&model, &cols, &[], &[], ParseDialect::UNTARGETED);
        assert!(
            !diags.iter().any(|d| &*d.code == "E025"),
            "TIMESTAMP column should accept hour granularity"
        );
    }

    #[test]
    fn test_e026_bad_first_partition_format() {
        let model = make_time_interval_model("m", "order_date", TimeGrain::Day, Some("2024-13-01"));
        let cols = vec![typed_col("order_date", RockyType::Date, false)];
        let diags = check_time_interval_strategy(&model, &cols, &[], &[], ParseDialect::UNTARGETED);
        assert!(diags.iter().any(|d| &*d.code == "E026"));
    }

    #[test]
    fn test_e026_first_partition_grain_mismatch() {
        // first_partition "2024-01-01" passed to a Year-grain model should
        // fail because Year keys are "YYYY" not "YYYY-MM-DD".
        let model = make_time_interval_model("m", "year_col", TimeGrain::Year, Some("2024-01-01"));
        let cols = vec![typed_col("year_col", RockyType::Date, false)];
        let diags = check_time_interval_strategy(&model, &cols, &[], &[], ParseDialect::UNTARGETED);
        assert!(diags.iter().any(|d| &*d.code == "E026"));
    }

    #[test]
    fn test_first_partition_valid_passes() {
        let model = make_time_interval_model("m", "order_date", TimeGrain::Day, Some("2024-01-01"));
        let cols = vec![typed_col("order_date", RockyType::Date, false)];
        let diags = check_time_interval_strategy(&model, &cols, &[], &[], ParseDialect::UNTARGETED);
        assert!(!diags.iter().any(|d| &*d.code == "E026"));
    }

    #[test]
    fn test_placeholder_word_boundary() {
        // `@start_date_extra` should NOT match `@start_date`.
        let mut model = make_time_interval_model("m", "order_date", TimeGrain::Day, None);
        model.sql = "SELECT order_date FROM upstream WHERE x = @start_date_extra".into();
        let cols = vec![typed_col("order_date", RockyType::Date, false)];
        let diags = check_time_interval_strategy(&model, &cols, &[], &[], ParseDialect::UNTARGETED);
        // Should fire E024 (neither placeholder present, since @start_date_extra
        // doesn't count).
        assert!(diags.iter().any(|d| &*d.code == "E024"));
    }

    /// E024 verdict for one SQL body: `true` when E024 fires as an error.
    fn e024_fires(sql: &str) -> bool {
        let mut model = make_time_interval_model("m", "order_date", TimeGrain::Day, None);
        model.sql = sql.into();
        let cols = vec![typed_col("order_date", RockyType::Date, false)];
        check_time_interval_strategy(&model, &cols, &[], &[], ParseDialect::UNTARGETED)
            .iter()
            .any(|d| &*d.code == "E024" && d.is_error())
    }

    /// #3038: a `FROM` name reads a `WITH` name as the target warehouse
    /// matches them. The CTE is bounded by the window; the table `updates` is
    /// not, so E024 fires only when the read is the table.
    #[test]
    fn test_e024_matches_with_names_by_the_target_warehouse() {
        use crate::operand_check::OperandDialect;
        use rocky_sql::with_names::{NameRule, NameRules};
        let duckdb = OperandDialect::parse_dialect_of("duckdb");
        let snowflake = ParseDialect {
            with_names: NameRules::only(NameRule::UnquotedUpper),
            ..ParseDialect::UNTARGETED
        };
        let snowflake_either = OperandDialect::parse_dialect_of("snowflake");
        let fires = |with: &str, read: &str, dialect: ParseDialect| {
            let mut model = make_time_interval_model("m", "order_date", TimeGrain::Day, None);
            model.sql = format!(
                "WITH {with} AS (SELECT order_date FROM upstream \
                 WHERE order_date >= @start_date AND order_date < @end_date) \
                 SELECT order_date FROM {read}"
            );
            let cols = vec![typed_col("order_date", RockyType::Date, false)];
            check_time_interval_strategy(&model, &cols, &[], &[], dialect)
                .iter()
                .any(|d| &*d.code == "E024" && d.is_error())
        };
        for (with, read, duck_table, snow_table) in [
            ("\"Updates\"", "updates", false, true),
            ("updates", "\"Updates\"", false, true),
            ("updates", "\"UPDATES\"", false, false),
            ("\"UPDATES\"", "updates", false, false),
            ("updates", "updates", false, false),
            ("\"updates\"", "updates", false, true),
        ] {
            assert_eq!(
                fires(with, read, duckdb),
                duck_table,
                "DuckDB {with} / {read}"
            );
            assert_eq!(
                fires(with, read, snowflake),
                snow_table,
                "Snowflake {with} / {read}"
            );
        }
        // A read that depends on a setting fails closed.
        assert!(fires("\"Updates\"", "updates", snowflake_either));
    }

    /// #3038: `E024` names the two spellings, as written, when a `FROM` name
    /// may be a table or a `WITH` name, and only then.
    #[test]
    fn test_e024_names_the_spellings_of_an_unsure_read() {
        use crate::operand_check::OperandDialect;
        let suggestion = |with: &str, read: &str, warehouse: &str| {
            let mut model = make_time_interval_model("m", "order_date", TimeGrain::Day, None);
            model.sql = format!(
                "WITH {with} AS (SELECT order_date FROM upstream) SELECT order_date FROM {read}"
            );
            let cols = vec![typed_col("order_date", RockyType::Date, false)];
            let dialect = OperandDialect::parse_dialect_of(warehouse);
            check_time_interval_strategy(&model, &cols, &[], &[], dialect)
                .into_iter()
                .find(|d| &*d.code == "E024")
                .and_then(|d| d.suggestion)
                .expect("E024 with a suggestion")
        };
        let plain = "Add `WHERE <ts_col> >= @start_date AND <ts_col> < @end_date` to the model SQL";
        for (with, read) in [("\"Updates\"", "updates"), ("updates", "\"Updates\"")] {
            assert_eq!(
                suggestion(with, read, "snowflake"),
                format!(
                    "{plain}. `FROM {read}` may read the `WITH` name `{with}` or a table, \
                     depending on the warehouse or a setting: spell the two alike"
                )
            );
            // DuckDB ignores the case: the read is the `WITH` name.
            assert_eq!(suggestion(with, read, "duckdb"), plain);
        }
        assert_eq!(suggestion("updates", "updates", "snowflake"), plain);
    }

    /// #2233: placeholders that bound nothing must not satisfy E024. Each of
    /// these bodies copies every source row on every partition run.
    #[test]
    fn test_e024_placeholders_that_bound_nothing() {
        for sql in [
            // The issue's repro: only in a block comment.
            "SELECT order_date FROM upstream /* @start_date @end_date */",
            // Only in a line comment.
            "SELECT order_date FROM upstream -- @start_date @end_date\n",
            // Inside a longer string literal in the WHERE.
            "SELECT order_date FROM upstream WHERE note <> 'x @start_date @end_date'",
            // Only in the SELECT list.
            "SELECT order_date, @start_date AS s, @end_date AS e FROM upstream",
            // A LEFT JOIN ON keeps every left row whatever the ON says.
            "SELECT u.order_date FROM upstream u LEFT JOIN cal c \
             ON u.order_date >= @start_date AND u.order_date < @end_date",
            // One bound in a filter, the other only in a comment.
            "SELECT order_date FROM upstream WHERE order_date >= @start_date /* @end_date */",
        ] {
            assert!(e024_fires(sql), "E024 must fire for: {sql}");
        }
    }

    /// The filter positions that do bound the rows keep passing E024.
    #[test]
    fn test_e024_placeholders_in_row_filters_pass() {
        for sql in [
            "SELECT order_date FROM upstream \
             WHERE order_date >= @start_date AND order_date < @end_date",
            // The quoted form, which the runtime also substitutes.
            "SELECT order_date FROM upstream \
             WHERE order_date >= '@start_date' AND order_date < '@end_date'",
            // In a CTE.
            "WITH w AS (SELECT order_date FROM upstream \
             WHERE order_date >= @start_date AND order_date < @end_date) \
             SELECT order_date FROM w",
            // In a derived table.
            "SELECT * FROM (SELECT order_date FROM upstream \
             WHERE order_date BETWEEN @start_date AND @end_date) AS x",
            // In an inner JOIN ON.
            "SELECT u.order_date FROM upstream u JOIN cal c \
             ON u.order_date >= @start_date AND u.order_date < @end_date",
            // In HAVING.
            "SELECT order_date FROM upstream GROUP BY order_date \
             HAVING order_date >= @start_date AND order_date < @end_date",
            // A comment beside a real filter is harmless.
            "SELECT order_date FROM upstream /* @start_date */ \
             WHERE order_date >= @start_date AND order_date < @end_date",
        ] {
            assert!(!e024_fires(sql), "E024 must not fire for: {sql}");
        }
    }

    /// SQL that does not parse cannot be checked, so E024 fails closed.
    #[test]
    fn test_e024_unparseable_sql_fails_closed() {
        assert!(e024_fires(
            "SELECT order_date FROM upstream WHERE order_date >= @start_date \
             AND order_date < @end_date AND ((("
        ));
    }

    /// A filter must reach every row the model emits, not just some (#2233
    /// follow-up). Each of these bodies holds a correct filter somewhere,
    /// yet copies unbounded rows on every partition run.
    #[test]
    fn test_e024_filter_that_misses_some_rows() {
        for sql in [
            // One UNION ALL branch is unfiltered.
            "SELECT order_date FROM upstream \
             WHERE order_date >= @start_date AND order_date < @end_date \
             UNION ALL SELECT order_date FROM other",
            // Same with the unfiltered branch first, and plain UNION.
            "SELECT order_date FROM other UNION SELECT order_date FROM upstream \
             WHERE order_date >= @start_date AND order_date < @end_date",
            // Each branch bounds one end only.
            "SELECT order_date FROM upstream WHERE order_date >= @start_date \
             UNION ALL SELECT order_date FROM upstream WHERE order_date < @end_date",
            // EXCEPT keeps the left rows; a filter on the right bounds nothing.
            "SELECT order_date FROM upstream EXCEPT SELECT order_date FROM upstream \
             WHERE order_date >= @start_date AND order_date < @end_date",
            // The only filter sits in a CTE that is never read.
            "WITH w AS (SELECT order_date FROM upstream \
             WHERE order_date >= @start_date AND order_date < @end_date) \
             SELECT order_date FROM upstream",
            // The filtered CTE is read only by another unused CTE.
            "WITH w AS (SELECT order_date FROM upstream \
             WHERE order_date >= @start_date AND order_date < @end_date), \
             v AS (SELECT * FROM w) SELECT order_date FROM upstream",
            // The only filter is in a scalar subquery in the SELECT list.
            "SELECT order_date, (SELECT COUNT(*) FROM upstream \
             WHERE order_date >= @start_date AND order_date < @end_date) AS n FROM other",
            // A scalar subquery with no FROM on the outer query.
            "SELECT (SELECT MAX(order_date) FROM upstream \
             WHERE order_date >= @start_date AND order_date < @end_date) AS order_date",
            // A bounded CTE on the dropped side of a LEFT JOIN.
            "WITH w AS (SELECT order_date FROM upstream \
             WHERE order_date >= @start_date AND order_date < @end_date) \
             SELECT o.order_date FROM other o LEFT JOIN w ON o.order_date = w.order_date",
            // A FULL OUTER JOIN keeps the unbounded side's rows.
            "SELECT o.order_date FROM other o FULL OUTER JOIN (SELECT order_date FROM upstream \
             WHERE order_date >= @start_date AND order_date < @end_date) w \
             ON o.order_date = w.order_date",
            // NOT IN a bounded set keeps rows outside the window.
            "WITH w AS (SELECT order_date FROM upstream \
             WHERE order_date >= @start_date AND order_date < @end_date) \
             SELECT order_date FROM other WHERE order_date NOT IN (SELECT order_date FROM w)",
            // A bare date spine: its end is inclusive in most warehouses, so
            // it emits a row in the next partition.
            "SELECT d AS order_date FROM GENERATE_SERIES(@start_date, @end_date, INTERVAL 1 DAY) AS s(d)",
            // A shadowing inner CTE hides the bounded outer one.
            "WITH w AS (SELECT order_date FROM upstream \
             WHERE order_date >= @start_date AND order_date < @end_date) \
             SELECT * FROM (WITH w AS (SELECT order_date FROM other) SELECT order_date FROM w) x",
            // VALUES rows are not filtered by the window.
            "SELECT order_date FROM upstream \
             WHERE order_date >= @start_date AND order_date < @end_date \
             UNION ALL VALUES (DATE '2020-01-01')",
        ] {
            assert!(e024_fires(sql), "E024 must fire for: {sql}");
        }
    }

    /// #2233 follow-up (P2): a placeholder must sit in a top-level `AND`
    /// conjunct that bounds a column, in the filter's own scope. Each of these
    /// mentions both placeholders in a filter, yet copies unbounded rows.
    #[test]
    fn test_e024_placeholder_that_does_not_bound_the_filter() {
        for sql in [
            // An OR branch lets every row through.
            "SELECT order_date FROM upstream \
             WHERE order_date >= @start_date AND order_date < @end_date OR 1 = 1",
            "SELECT order_date FROM upstream \
             WHERE (order_date >= @start_date OR 1 = 1) AND order_date < @end_date",
            // A null test on the placeholder short-circuits the bound.
            "SELECT order_date FROM upstream \
             WHERE @start_date IS NULL OR (order_date >= @start_date AND order_date < @end_date)",
            // NOT inverts the window: every row outside it.
            "SELECT order_date FROM upstream \
             WHERE NOT (order_date >= @start_date AND order_date < @end_date)",
            // A bounded set the outer rows are NOT IN.
            "SELECT order_date FROM upstream WHERE order_date NOT IN \
             (SELECT d FROM cal WHERE d >= @start_date AND d < @end_date)",
            // EXISTS over a bounded subquery restricts nothing per row.
            "SELECT order_date FROM upstream WHERE EXISTS \
             (SELECT 1 FROM cal WHERE d >= @start_date AND d < @end_date)",
            // A scalar subquery compared to a column: the placeholders bound
            // the subquery's rows, not this filter's.
            "SELECT order_date FROM upstream WHERE order_date >= \
             (SELECT MIN(d) FROM cal WHERE d >= @start_date AND d < @end_date)",
            // Bounds facing the wrong way.
            "SELECT order_date FROM upstream \
             WHERE order_date <= @start_date AND order_date > @end_date",
            "SELECT order_date FROM upstream \
             WHERE @start_date >= order_date AND @end_date < order_date",
            // NOT BETWEEN keeps the rows outside the window.
            "SELECT order_date FROM upstream \
             WHERE order_date NOT BETWEEN @start_date AND @end_date",
            // One OR branch bounds only one end.
            "SELECT order_date FROM upstream \
             WHERE (order_date >= @start_date AND order_date < @end_date) \
             OR ship_date >= @start_date",
            // IN on a constant, not a column, restricts no row.
            "WITH w AS (SELECT order_date FROM upstream \
             WHERE order_date >= @start_date AND order_date < @end_date) \
             SELECT order_date FROM other WHERE 1 IN (SELECT 1 FROM w)",
            // A comparison between the placeholders bounds no column.
            "SELECT order_date FROM upstream WHERE @start_date < @end_date",
            // A CASE that only sometimes uses the window.
            "SELECT order_date FROM upstream WHERE order_date >= \
             CASE WHEN flag THEN @start_date ELSE DATE '1900-01-01' END \
             AND order_date < @end_date",
        ] {
            assert!(e024_fires(sql), "E024 must fire for: {sql}");
        }
    }

    /// The forms a real window filter takes keep passing.
    #[test]
    fn test_e024_column_bounds_in_common_forms_pass() {
        for sql in [
            // Placeholder on the left.
            "SELECT order_date FROM upstream \
             WHERE @start_date <= order_date AND @end_date > order_date",
            // Parenthesised conjuncts and extra unrelated conjuncts.
            "SELECT order_date FROM upstream \
             WHERE (order_date >= @start_date) AND (status = 'ok' OR status = 'late') \
             AND (order_date < @end_date)",
            // A cast or function on either side.
            "SELECT order_date FROM upstream \
             WHERE CAST(ts AS DATE) >= CAST(@start_date AS DATE) AND DATE(ts) < DATE(@end_date)",
            "SELECT order_date FROM upstream \
             WHERE DATE_TRUNC('day', ts) >= @start_date AND ts < TIMESTAMP '@end_date'",
            // A lookback shift by a constant.
            "SELECT order_date FROM upstream \
             WHERE order_date >= @start_date - INTERVAL 1 DAY AND order_date < @end_date",
            // Every OR branch bounds both ends.
            "SELECT order_date FROM upstream \
             WHERE (order_date >= @start_date AND order_date < @end_date) \
             OR (ship_date >= @start_date AND ship_date < @end_date)",
            // A qualified column.
            "SELECT u.order_date FROM upstream u \
             WHERE u.order_date >= @start_date AND u.order_date < @end_date",
            // An EXISTS beside a real window filter is harmless.
            "SELECT order_date FROM upstream WHERE EXISTS (SELECT 1 FROM cal) \
             AND order_date >= @start_date AND order_date < @end_date",
        ] {
            assert!(!e024_fires(sql), "E024 must not fire for: {sql}");
        }
    }

    /// Shapes where the filter does reach every emitted row keep passing.
    #[test]
    fn test_e024_filter_reaching_every_row_passes() {
        for sql in [
            // Every UNION ALL branch is filtered.
            "SELECT order_date FROM upstream \
             WHERE order_date >= @start_date AND order_date < @end_date \
             UNION ALL SELECT order_date FROM other \
             WHERE order_date >= @start_date AND order_date < @end_date",
            // A filter on top of the union bounds both branches.
            "SELECT order_date FROM (SELECT order_date FROM upstream \
             UNION ALL SELECT order_date FROM other) u \
             WHERE order_date >= @start_date AND order_date < @end_date",
            // INTERSECT needs one filtered side.
            "SELECT order_date FROM upstream INTERSECT SELECT order_date FROM other \
             WHERE order_date >= @start_date AND order_date < @end_date",
            // A filtered CTE read through a chain of CTEs.
            "WITH w AS (SELECT order_date FROM upstream \
             WHERE order_date >= @start_date AND order_date < @end_date), \
             v AS (SELECT order_date FROM w) SELECT order_date FROM v",
            // CTE names match case-insensitively.
            "WITH W AS (SELECT order_date FROM upstream \
             WHERE order_date >= @start_date AND order_date < @end_date) \
             SELECT order_date FROM w",
            // A bounded CTE inner-joined to a dimension.
            "WITH w AS (SELECT order_date, k FROM upstream \
             WHERE order_date >= @start_date AND order_date < @end_date) \
             SELECT w.order_date FROM w JOIN dim d ON w.k = d.k",
            // A bounded CTE on the kept side of a LEFT JOIN.
            "WITH w AS (SELECT order_date, k FROM upstream \
             WHERE order_date >= @start_date AND order_date < @end_date) \
             SELECT w.order_date FROM w LEFT JOIN dim d ON w.k = d.k",
            // A bounded CTE on the kept side of a RIGHT JOIN.
            "WITH w AS (SELECT order_date, k FROM upstream \
             WHERE order_date >= @start_date AND order_date < @end_date) \
             SELECT w.order_date FROM dim d RIGHT JOIN w ON w.k = d.k",
            // A semi-join through IN on a bounded CTE.
            "WITH w AS (SELECT order_date FROM upstream \
             WHERE order_date >= @start_date AND order_date < @end_date) \
             SELECT order_date FROM other WHERE order_date IN (SELECT order_date FROM w)",
            // A date spine filtered by a WHERE.
            "SELECT d AS order_date FROM GENERATE_SERIES(@start_date, @end_date, INTERVAL 1 DAY) AS s(d) \
             WHERE d >= @start_date AND d < @end_date",
            // A SELECT-list scalar subquery beside a real filter is harmless.
            "SELECT order_date, (SELECT 1) AS one FROM upstream \
             WHERE order_date >= @start_date AND order_date < @end_date",
        ] {
            assert!(!e024_fires(sql), "E024 must not fire for: {sql}");
        }
    }

    /// Only a single query statement is checked; anything else fails closed.
    #[test]
    fn test_e024_non_query_statement_fails_closed() {
        assert!(e024_fires(
            "SELECT order_date FROM upstream \
             WHERE order_date >= @start_date AND order_date < @end_date; \
             SELECT order_date FROM other"
        ));
    }

    /// W024 verdict for one SQL body with the given `time_column`: `true`
    /// when W024 fires. Asserts it is a warning and that E024 stays quiet
    /// beside it.
    fn w024_fires(time_column: &str, sql: &str) -> bool {
        w024_fires_at(TimeGrain::Day, time_column, sql)
    }

    /// [`w024_fires`] at a given grain. The time_column is a TIMESTAMP at
    /// `hour` (E025 refuses a DATE there) and a DATE otherwise.
    fn w024_fires_at(grain: TimeGrain, time_column: &str, sql: &str) -> bool {
        let (w024, e024) = w024_and_e024(grain, time_column, sql);
        // A quiet verdict is only a verdict when E024 passed: W024 is judged
        // after it.
        assert!(!e024, "E024 must stay quiet beside the W024 verdict: {sql}");
        w024
    }

    /// Whether W024 and E024 fire for one SQL body.
    fn w024_and_e024(grain: TimeGrain, time_column: &str, sql: &str) -> (bool, bool) {
        let mut model = make_time_interval_model("m", time_column, grain, None);
        model.sql = sql.into();
        let ty = if grain == TimeGrain::Hour {
            RockyType::Timestamp
        } else {
            RockyType::Date
        };
        let cols = vec![typed_col(time_column, ty, false)];
        let diags = check_time_interval_strategy(&model, &cols, &[], &[], ParseDialect::UNTARGETED);
        let w024: Vec<_> = diags.iter().filter(|d| &*d.code == "W024").collect();
        assert!(w024.len() <= 1, "at most one W024, got: {diags:?}");
        if let Some(d) = w024.first() {
            assert!(!d.is_error(), "W024 must be a warning: {d:?}");
        }
        (!w024.is_empty(), diags.iter().any(|d| &*d.code == "E024"))
    }

    /// The W024 message for one SQL body at `granularity = "day"`.
    fn w024_message(time_column: &str, sql: &str) -> String {
        let mut model = make_time_interval_model("m", time_column, TimeGrain::Day, None);
        model.sql = sql.into();
        let cols = vec![typed_col(time_column, RockyType::Date, false)];
        let diags = check_time_interval_strategy(&model, &cols, &[], &[], ParseDialect::UNTARGETED);
        diags
            .into_iter()
            .find(|d| &*d.code == "W024")
            .expect("W024 must fire")
            .message
            .to_string()
    }

    /// #3083: a later branch that filters its own unaliased column links to
    /// the first branch's name by position, so W024 stays quiet.
    #[test]
    fn test_w024_later_union_branch_filters_own_column_quiet() {
        let w = "WHERE order_at >= @start_date AND order_at < @end_date";
        let v = "WHERE ts >= @start_date AND ts < @end_date";
        for sql in [
            format!("SELECT order_at AS order_date FROM a {w} UNION ALL SELECT ts FROM b {v}"),
            format!(
                "SELECT order_at AS order_date FROM a {w} UNION ALL SELECT ts FROM b {v} \
                 UNION ALL SELECT ts FROM c {v}"
            ),
            format!("SELECT order_at AS order_date FROM a {w} UNION ALL SELECT ts AS t FROM b {v}"),
            format!("SELECT order_at AS order_date FROM a {w} UNION ALL (SELECT ts FROM b {v})"),
            format!(
                "SELECT order_at AS order_date FROM a {w} UNION ALL \
                 (SELECT ts FROM b {v} UNION ALL SELECT ts FROM c {v})"
            ),
        ] {
            assert!(
                !w024_fires("order_date", &sql),
                "W024 must not fire for: {sql}"
            );
        }
    }

    /// #3104: a name that a positional link adds feeds a rename in a later
    /// hop, so the two-hop case stays quiet.
    #[test]
    fn test_w024_two_hop_positional_link_quiet() {
        let w = "WHERE order_at >= @start_date AND order_at < @end_date";
        let sql = format!(
            "SELECT order_at AS order_date FROM a {w} UNION ALL SELECT x FROM \
             (SELECT ts AS x FROM b WHERE ts >= @start_date AND ts < @end_date \
              UNION ALL SELECT y FROM c WHERE y >= @start_date AND y < @end_date) s"
        );
        assert!(!w024_fires("order_date", &sql), "{sql}");
    }

    /// #3038: the rename walk follows a `FROM` name into a CTE only where the
    /// warehouse reads it as that CTE. Every row here is filtered, so `E024`
    /// passes on both, and only the links decide `W024`: `y` reaches
    /// `order_date` only through the positional link inside the CTE `"u"`.
    #[test]
    fn test_w024_alone_follows_the_target_rules_for_with_links() {
        use rocky_sql::with_names::{NameRule, NameRules};
        let x = "WHERE x >= @start_date AND x < @end_date";
        let sql = format!(
            "WITH \"u\" AS (SELECT x FROM b UNION ALL SELECT y FROM c) \
             SELECT order_date FROM a WHERE y >= @start_date AND y < @end_date \
             UNION ALL SELECT x FROM u {x}"
        );
        let snowflake = ParseDialect {
            with_names: NameRules::only(NameRule::UnquotedUpper),
            ..ParseDialect::UNTARGETED
        };
        let codes = |dialect: ParseDialect| {
            let mut model = make_time_interval_model("m", "order_date", TimeGrain::Day, None);
            model.sql = sql.clone();
            let cols = vec![typed_col("order_date", RockyType::Date, false)];
            check_time_interval_strategy(&model, &cols, &[], &[], dialect)
                .iter()
                .map(|d| d.code.to_string())
                .filter(|code| code == "W024" || code == "E024")
                .collect::<Vec<_>>()
        };
        assert!(codes(ParseDialect::UNTARGETED).is_empty());
        assert_eq!(codes(snowflake), ["W024"]);
    }

    /// #3038: a `FROM` name reaches a CTE's positional links only where the
    /// warehouse reads the name as that CTE. The CTE `"u"` holds the two-hop
    /// model of #3104: DuckDB reads `FROM u` as it and stays quiet. Snowflake
    /// reads `u` as `U`, not `"u"`, so the links are not followed.
    #[test]
    fn test_w024_with_name_links_follow_the_target_rules() {
        use crate::operand_check::OperandDialect;
        use rocky_sql::with_names::{NameRule, NameRules};
        let w = "WHERE order_at >= @start_date AND order_at < @end_date";
        let sql = format!(
            "WITH \"u\" AS (SELECT order_at AS order_date FROM a {w} UNION ALL SELECT x FROM \
             (SELECT ts AS x FROM b WHERE ts >= @start_date AND ts < @end_date \
              UNION ALL SELECT y FROM c WHERE y >= @start_date AND y < @end_date) s) \
             SELECT order_date FROM u"
        );
        let snowflake = ParseDialect {
            with_names: NameRules::only(NameRule::UnquotedUpper),
            ..ParseDialect::UNTARGETED
        };
        let fires = |dialect: ParseDialect| {
            let mut model = make_time_interval_model("m", "order_date", TimeGrain::Day, None);
            model.sql = sql.clone();
            let cols = vec![typed_col("order_date", RockyType::Date, false)];
            check_time_interval_strategy(&model, &cols, &[], &[], dialect)
                .iter()
                .any(|d| &*d.code == "W024" || &*d.code == "E024")
        };
        assert!(!fires(OperandDialect::parse_dialect_of("duckdb")), "DuckDB");
        assert!(fires(snowflake), "Snowflake");
    }

    /// #3111 review: a rename or a join equality after a positional link must
    /// not carry one branch's column to another's, so both models warn.
    #[test]
    fn test_w024_positional_chain_through_rename_or_equality_fires() {
        let w = "WHERE order_at >= @start_date AND order_at < @end_date";
        let l = "WHERE loaded_at >= @start_date AND loaded_at < @end_date";
        let t = "WHERE ts >= @start_date AND ts < @end_date";
        for sql in [
            format!(
                "SELECT order_at AS order_date, updated_at FROM a {w} UNION ALL \
                 SELECT created_at, loaded_at FROM \
                 (SELECT updated_at AS created_at, loaded_at FROM b) s {l}"
            ),
            format!(
                "SELECT order_id, order_at AS order_date FROM a {w} UNION ALL \
                 SELECT ts, id FROM b JOIN c ON b.id = c.order_id {t}"
            ),
        ] {
            assert!(w024_fires("order_date", &sql), "{sql}");
        }
    }

    /// Known limit (#3111 review): names are not scoped to a branch. A name a
    /// later hop adds (`d`, from the inner branch `c`) matches another
    /// branch's truncated `d`, so W024 fires on a correct model.
    #[test]
    fn test_w024_known_limit_later_hop_name_matches_other_branch() {
        let w = "WHERE order_at >= @start_date AND order_at < @end_date";
        let x = "WHERE x >= @start_date AND x < @end_date";
        let sql = format!(
            "SELECT order_at AS order_date, DATE_TRUNC('month', order_at) AS d FROM a {w} \
             UNION ALL SELECT x, m FROM \
             (SELECT ts AS x, m FROM b UNION ALL SELECT d, m FROM c) s {x}"
        );
        assert!(w024_fires("order_date", &sql), "{sql}");
    }

    /// A second set operation inside a branch records its own id, so its
    /// positional links key off the outer ones across two hops.
    #[test]
    fn test_w024_nested_set_operation_in_later_branch_quiet() {
        let w = "WHERE order_at >= @start_date AND order_at < @end_date";
        let sql = format!(
            "SELECT order_at AS order_date FROM a {w} UNION ALL SELECT x FROM \
             (SELECT ts AS x FROM b WHERE ts >= @start_date AND ts < @end_date \
              UNION ALL SELECT z FROM \
              (SELECT y AS z FROM c WHERE y >= @start_date AND y < @end_date \
               UNION ALL SELECT q FROM d WHERE q >= @start_date AND q < @end_date) t) s"
        );
        assert!(!w024_fires("order_date", &sql), "{sql}");
    }

    /// #3083: positional links do not chain by name. Branch `b` emits its
    /// unfiltered `id` as `order_date`, so W024 fires.
    #[test]
    fn test_w024_later_union_branch_swapped_columns_fires() {
        let w = "WHERE order_at >= @start_date AND order_at < @end_date";
        let v = "WHERE ts >= @start_date AND ts < @end_date";
        let a = format!("SELECT id, order_at AS order_date FROM a {w}");
        let b = format!("SELECT ts, id FROM b {v}");
        let c = format!("SELECT id, order_at FROM c {w}");
        for sql in [
            format!("{a} UNION ALL {b}"),
            // #3111 review: parentheses do not make it a second operation.
            format!("({a} UNION ALL {b})"),
            format!("(({a} UNION ALL {b}))"),
            format!("({a} UNION ALL {b}) UNION ALL {c}"),
            format!("({a} UNION ALL {b}) ORDER BY 1"),
            format!("WITH u AS (({a} UNION ALL {b})) SELECT id, order_date FROM u"),
            format!("SELECT * FROM (({a} UNION ALL {b})) s"),
            format!("{a} UNION ALL ({b} UNION ALL {c})"),
        ] {
            assert!(w024_fires("order_date", &sql), "{sql}");
        }
    }

    /// #3111 review: a set operation that the branch does not read cannot
    /// link its columns, so the swapped-columns model still warns. The last
    /// model reads a table with the name of the CTE it is in.
    #[test]
    fn test_w024_unrelated_set_operation_does_not_silence() {
        let w = "WHERE order_at >= @start_date AND order_at < @end_date";
        let v = "WHERE ts >= @start_date AND ts < @end_date";
        let a = format!("SELECT id, order_at AS order_date FROM a {w}");
        let k = "SELECT id FROM x UNION ALL SELECT ts FROM y";
        for sql in [
            format!("WITH k AS ({k}) {a} UNION ALL SELECT ts, id FROM b {v}"),
            format!(
                "WITH k AS ({k}) {a} AND id IN (SELECT id FROM k) UNION ALL SELECT ts, id FROM b {v}"
            ),
            format!(
                "{a} UNION ALL SELECT ts, id FROM (WITH k AS ({k}) SELECT ts, id FROM b) s {v}"
            ),
            format!(
                "WITH b AS ({a} UNION ALL SELECT ts, id FROM b {v}) SELECT id, order_date FROM b"
            ),
        ] {
            assert!(w024_fires("order_date", &sql), "{sql}");
        }
    }

    /// #3104: the two-hop case also stays quiet when the inner set operation
    /// is in a CTE, read directly or through another CTE.
    #[test]
    fn test_w024_two_hop_positional_link_through_cte_quiet() {
        let w = "WHERE order_at >= @start_date AND order_at < @end_date";
        let s = "S AS (SELECT ts AS x FROM b WHERE ts >= @start_date AND ts < @end_date \
                 UNION ALL SELECT y FROM c WHERE y >= @start_date AND y < @end_date)";
        for sql in [
            format!("WITH {s} SELECT order_at AS order_date FROM a {w} UNION ALL SELECT x FROM s"),
            format!(
                "WITH {s}, t AS (SELECT x FROM s) \
                 SELECT order_at AS order_date FROM a {w} UNION ALL SELECT x FROM t"
            ),
            format!(
                "WITH {s} SELECT order_at AS order_date FROM a {w} UNION ALL \
                 (SELECT x FROM s UNION ALL SELECT x FROM s)"
            ),
        ] {
            assert!(!w024_fires("order_date", &sql), "{sql}");
        }
    }

    /// #3038: a union branch over a `WITH` name is bounded only when the
    /// target warehouse reads the `FROM` name as that `WITH` name. On DuckDB
    /// `"S"` is `s`, a bounded CTE. On PostgreSQL it is not, so the read is an
    /// unbounded table and E024 fires.
    #[test]
    fn test_e024_union_branch_through_a_with_name_follows_the_target_rules() {
        use crate::operand_check::OperandDialect;
        let sql = "WITH \"S\" AS (SELECT ts AS x FROM b \
                   WHERE ts >= @start_date AND ts < @end_date) \
                   SELECT order_at AS order_date FROM a \
                   WHERE order_at >= @start_date AND order_at < @end_date \
                   UNION ALL SELECT x FROM s";
        let fires = |target: &str| {
            let mut model = make_time_interval_model("m", "order_date", TimeGrain::Day, None);
            model.sql = sql.into();
            let cols = vec![typed_col("order_date", RockyType::Date, false)];
            let dialect = OperandDialect::parse_dialect_of(target);
            check_time_interval_strategy(&model, &cols, &[], &[], dialect)
                .iter()
                .any(|d| &*d.code == "E024")
        };
        assert!(!fires("duckdb"));
        assert!(fires("postgres"));
    }

    /// #3038: DuckDB reads `FROM 'updates'` as the name `updates`, so it reads
    /// the `WITH` name and E024 stays quiet.
    #[test]
    fn test_e024_single_quoted_from_name_reads_the_with_name() {
        let duckdb = crate::operand_check::OperandDialect::parse_dialect_of("duckdb");
        let mut model = make_time_interval_model("m", "order_date", TimeGrain::Day, None);
        model.sql = "WITH updates AS (SELECT order_date FROM upstream \
                     WHERE order_date >= @start_date AND order_date < @end_date) \
                     SELECT order_date FROM 'updates'"
            .into();
        let cols = vec![typed_col("order_date", RockyType::Date, false)];
        assert!(
            !check_time_interval_strategy(&model, &cols, &[], &[], duckdb)
                .iter()
                .any(|d| &*d.code == "E024")
        );
    }

    /// #3113: a parenthesised branch read inside a later branch is read once,
    /// with the names of the first branch. It gives the same verdict as the
    /// flat form. Read a second time with its own first branch's names, the
    /// inner `y` link kept the model quiet.
    #[test]
    fn test_w024_parenthesised_inner_operation_matches_flat() {
        let f = |col: &str| format!("WHERE {col} >= @start_date AND {col} < @end_date");
        // `ts` is in the set through the equality. The first branch names
        // position 1 `id`, which is not.
        let a = format!(
            "SELECT id, order_at AS order_date FROM a {} AND order_at = ts",
            f("order_at")
        );
        let b = format!("SELECT ts, order_at FROM b {}", f("ts"));
        // Its filtered `k` sits at position 1; the unfiltered `u` at 2.
        let c = format!("SELECT k, u FROM c {}", f("k"));
        let flat = format!("{a} UNION ALL {b} UNION ALL {c}");
        let paren = format!("{a} UNION ALL ({b} UNION ALL {c})");
        assert!(w024_fires("order_date", &flat), "{flat}");
        assert!(w024_fires("order_date", &paren), "{paren}");
    }

    /// #3113: two CTEs with one name in different scopes. A link inside one
    /// does not reach a read of the other.
    #[test]
    fn test_w024_same_name_ctes_in_different_scopes() {
        let w = "WHERE order_at >= @start_date AND order_at < @end_date";
        let v = "WHERE ts >= @start_date AND ts < @end_date";
        // The inner `s` links `id` to `ts`. The outer `s` does not. The
        // later branch reads the outer `s`, so `id` stays unfiltered and
        // W024 fires. If the inner CTE leaked out of its scope, the link
        // would silence W024.
        let sql = format!(
            "WITH s AS (SELECT ts, id FROM b {v}) \
             SELECT id, order_at AS order_date FROM a {w} UNION ALL \
             SELECT kk, order_at FROM (WITH s AS (SELECT id FROM x UNION ALL SELECT ts FROM y) \
             SELECT e.kk, e.order_at FROM e JOIN s ON e.j = s.j) t {w} UNION ALL \
             SELECT ts, id FROM s"
        );
        assert!(w024_fires("order_date", &sql), "{sql}");
    }

    /// Known limit (#3111 review): names are not scoped to a subquery. The
    /// later branch emits its unfiltered `id`, but `k`, which it reads, links
    /// `id` to `ts`, so W024 stays quiet on a wrong model.
    #[test]
    fn test_w024_known_limit_set_operation_inside_branch_silences() {
        let w = "WHERE order_at >= @start_date AND order_at < @end_date";
        let v = "WHERE b.ts >= @start_date AND b.ts < @end_date";
        let sql = format!(
            "WITH k AS (SELECT id FROM x UNION ALL SELECT ts FROM y) \
             SELECT id, order_at AS order_date FROM a {w} UNION ALL \
             SELECT b.ts, b.id FROM b JOIN k ON b.k_id = k.id {v}"
        );
        assert!(!w024_fires("order_date", &sql), "{sql}");
    }

    /// #3111 review: the work stays polynomial when two set operations link
    /// each pair of names in a chain. Counting every combination of set
    /// operations doubles the work at each step. The judging runs in a thread
    /// so that such a regression fails here and does not hang.
    #[test]
    fn test_w024_many_set_operations_stay_fast() {
        const STEPS: usize = 20;
        let mut ctes = Vec::new();
        for i in (0..STEPS).rev() {
            let next = i + 1;
            // Two unrelated set operations link `n{i}` to `n{next}`.
            for side in ["a", "b"] {
                ctes.push(format!(
                    "{side}{i} AS (SELECT n{i} FROM x UNION ALL SELECT n{next} FROM y)"
                ));
            }
            // So do two branches of one that reads the next, so links chain.
            let from = if next == STEPS {
                "z".into()
            } else {
                format!("v{next}")
            };
            ctes.push(format!(
                "v{i} AS (SELECT n{i} FROM x UNION ALL SELECT n{next} FROM {from} \
                 UNION ALL SELECT n{next} FROM {from})"
            ));
        }
        let sql = format!(
            "WITH {} SELECT n0 FROM v0 WHERE n0 >= @start_date AND n0 < @end_date",
            ctes.join(", ")
        );
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || tx.send(w024_and_e024(TimeGrain::Day, "n0", &sql)));
        let verdict = rx.recv_timeout(std::time::Duration::from_secs(20));
        assert_eq!(verdict, Ok((false, false)));
    }

    /// #3077: a set operation's output names come from the first branch by
    /// position, so a later branch that moves the time column under no
    /// alias, or another alias, still fires.
    #[test]
    fn test_w024_later_union_branch_moves_under_other_name_fires() {
        let w = "WHERE order_at >= @start_date AND order_at < @end_date";
        for sql in [
            format!(
                "SELECT order_at AS order_date FROM a {w} UNION ALL \
                 SELECT DATE_TRUNC('month', order_at) FROM b {w}"
            ),
            format!(
                "SELECT order_at AS order_date FROM a {w} UNION ALL \
                 SELECT DATE_TRUNC('month', order_at) AS m FROM b {w}"
            ),
            format!(
                "SELECT order_date FROM a {w} UNION ALL \
                 SELECT DATE_TRUNC('month', order_date) FROM b {w}"
            ),
            format!(
                "WITH u AS (SELECT order_at AS order_date FROM a {w} UNION ALL \
                 SELECT DATE_TRUNC('month', order_at) FROM b {w}) SELECT order_date FROM u"
            ),
        ] {
            assert!(w024_fires("order_date", &sql), "{sql}");
        }
    }

    /// #3077: a `BY NAME` operation nested under a positional one judges its
    /// right branch by its own aliases.
    #[test]
    fn test_w024_by_name_nested_under_positional_fires() {
        let w = "WHERE order_at >= @start_date AND order_at < @end_date";
        let sql = format!(
            "SELECT order_at AS order_date, id FROM a {w} UNION ALL BY NAME \
             SELECT id, DATE_TRUNC('month', order_at) AS order_date FROM b {w} \
             UNION ALL SELECT order_at, id FROM c {w}"
        );
        assert!(w024_fires("order_date", &sql), "{sql}");
    }

    /// #3077: under a column list, a `BY NAME` right column takes the list
    /// entry at the position of the left column with its name.
    #[test]
    fn test_w024_by_name_under_column_list_maps_by_name() {
        let w = "WHERE order_at >= @start_date AND order_at < @end_date";
        for sql in [
            format!(
                "WITH u(order_date) AS (SELECT order_at AS x FROM a {w} UNION ALL BY NAME \
                 SELECT DATE_TRUNC('month', order_at) AS x FROM b {w}) \
                 SELECT order_date FROM u"
            ),
            format!(
                "WITH u(order_date, id) AS (SELECT order_at AS t, id FROM a {w} \
                 UNION ALL BY NAME SELECT id, DATE_TRUNC('month', order_at) AS t FROM b {w}) \
                 SELECT order_date, id FROM u"
            ),
        ] {
            assert!(w024_fires("order_date", &sql), "{sql}");
        }
        // The moving right column matches the second left column, which the
        // list names `m`, not the first position's `order_date`.
        let sql = format!(
            "WITH u(order_date, m) AS (SELECT order_at AS t, id AS x FROM a {w} \
             UNION ALL BY NAME SELECT DATE_TRUNC('month', order_at) AS x, order_at AS t \
             FROM b {w}) SELECT order_date, m FROM u"
        );
        assert!(!w024_fires("order_date", &sql), "{sql}");
    }

    /// #3086: a column list shorter than the output renames only the first
    /// positions. Later positions keep the first branch's names.
    #[test]
    fn test_w024_short_column_list_keeps_first_branch_names() {
        let w = "WHERE order_at >= @start_date AND order_at < @end_date";
        let sql = format!(
            "WITH u(a) AS (SELECT id, order_at AS order_date FROM a {w} \
             UNION ALL SELECT id, DATE_TRUNC('month', order_at) FROM b {w}) \
             SELECT a, order_date FROM u"
        );
        assert!(w024_fires("order_date", &sql), "{sql}");
        // The list names position 0, so a moving term there is not `order_date`.
        let sql = format!(
            "WITH u(a) AS (SELECT order_at AS order_date, id FROM a {w} \
             UNION ALL SELECT DATE_TRUNC('month', order_at), id FROM b {w}) \
             SELECT a, id FROM u"
        );
        assert!(!w024_fires("order_date", &sql), "{sql}");
    }

    /// #3086: the first branch's names come from a qualified column's last
    /// part, and stop at a wildcard, which hides the positions after it.
    #[test]
    fn test_w024_first_branch_names_qualified_column_and_wildcard_stop() {
        let w = "WHERE order_at >= @start_date AND order_at < @end_date";
        let sql = format!(
            "SELECT a.id, order_at AS order_date FROM a {w} \
             UNION ALL SELECT id, DATE_TRUNC('month', order_at) FROM b {w}"
        );
        assert!(w024_fires("order_date", &sql), "{sql}");
        // #3094: the linked name is the qualified column's last part. An
        // empty name there would stop W024 firing.
        let wq = "WHERE a.order_date >= @start_date AND a.order_date < @end_date";
        let wr = "WHERE order_date >= @start_date AND order_date < @end_date";
        let sql = format!(
            "SELECT a.order_date FROM a {wq} \
             UNION ALL SELECT DATE_TRUNC('month', order_date) FROM b {wr}"
        );
        assert!(w024_fires("order_date", &sql), "{sql}");
        // After `*` the positions are unknown, so the right branch's unnamed
        // moving term takes no name from the left.
        let sql = format!(
            "SELECT *, order_at AS order_date FROM a {w} \
             UNION ALL SELECT DATE_TRUNC('month', order_at), x FROM b {w}"
        );
        assert!(!w024_fires("order_date", &sql), "{sql}");
    }

    /// #3077: a later branch that keeps the value in the window stays quiet.
    #[test]
    fn test_w024_later_union_branch_keeping_window_is_quiet() {
        let w = "WHERE order_at >= @start_date AND order_at < @end_date";
        let sql = format!(
            "SELECT order_at AS order_date FROM a {w} UNION ALL \
             SELECT order_at FROM b {w}"
        );
        assert!(!w024_fires("order_date", &sql), "{sql}");
    }

    /// #2770: a window filter that does not bound `time_column` lets a row
    /// outside the window through. The run's delete never matches it, so each
    /// re-run inserts it again.
    #[test]
    fn test_w024_window_on_another_column_fires() {
        for sql in [
            // The issue's shape: the filter is on another column.
            "SELECT order_date FROM upstream \
             WHERE created_at >= @start_date AND created_at < @end_date",
            // Only one edge is on the time_column.
            "SELECT order_date FROM upstream \
             WHERE order_date >= @start_date AND created_at < @end_date",
            "SELECT order_date FROM upstream \
             WHERE created_at BETWEEN @start_date AND @end_date",
            // An OR branch bounds another column.
            "SELECT order_date FROM upstream \
             WHERE (order_date >= @start_date AND order_date < @end_date) \
             OR (ship_date >= @start_date AND ship_date < @end_date)",
            // One UNION branch is filtered on another column.
            "SELECT order_date FROM upstream \
             WHERE order_date >= @start_date AND order_date < @end_date \
             UNION ALL SELECT order_date FROM other \
             WHERE created_at >= @start_date AND created_at < @end_date",
            // A CTE filtered on another column.
            "WITH w AS (SELECT order_date FROM upstream \
             WHERE created_at >= @start_date AND created_at < @end_date) \
             SELECT order_date FROM w",
            // A rename the other way round does not count: `created_at` is
            // renamed to something else, not to the time_column.
            "SELECT order_date, created_at AS created FROM upstream \
             WHERE created_at >= @start_date AND created_at < @end_date",
            // A semi-join on a spine bounded on another column.
            "SELECT order_date FROM upstream \
             WHERE order_date IN (SELECT d FROM spine \
             WHERE other_d >= @start_date AND other_d < @end_date)",
        ] {
            assert!(w024_fires("order_date", sql), "W024 must fire for: {sql}");
        }
        // A date-part keyword is not a column: `day` in `DATEADD(day, ...)`
        // does not name a time_column called `day`.
        let sql = "SELECT day FROM upstream \
                   WHERE DATEADD(day, 0, other) >= @start_date \
                   AND DATEADD(day, 0, other) < @end_date";
        assert!(w024_fires("day", sql), "W024 must fire for: {sql}");
        // A CTE column list that renames another column to the time_column
        // does not count when the window is on a third column.
        let sql = "WITH w(order_date) AS (SELECT ts FROM upstream \
                   WHERE created_at >= @start_date AND created_at < @end_date) \
                   SELECT order_date FROM w";
        assert!(w024_fires("order_date", sql), "W024 must fire for: {sql}");
    }

    /// A placeholder shift that widens the window fires W024 (#3065); one
    /// that narrows it stays quiet. E024 accepts every shift.
    #[test]
    fn w024_judges_the_direction_of_a_placeholder_shift() {
        for sql in [
            "SELECT order_date FROM raw.orders \
             WHERE order_date >= @start_date - INTERVAL 1 DAY AND order_date < @end_date",
            "SELECT order_date FROM raw.orders \
             WHERE order_date >= @start_date AND order_date < @end_date + INTERVAL 1 DAY",
            "SELECT order_date FROM raw.orders \
             WHERE order_date >= @start_date + INTERVAL '-1' DAY AND order_date < @end_date",
            "SELECT order_date FROM raw.orders \
             WHERE @start_date - INTERVAL 1 DAY <= order_date AND order_date < @end_date",
            "SELECT order_date FROM raw.orders \
             WHERE order_date BETWEEN @start_date - INTERVAL 1 DAY AND @end_date",
            "SELECT order_date FROM raw.orders \
             WHERE order_date >= @start_date AND order_date < CAST(@end_date AS DATE) + INTERVAL 2 DAY",
            "SELECT order_date FROM raw.orders \
             WHERE order_date >= DATE(@start_date - INTERVAL 1 DAY) AND order_date < @end_date",
            "SELECT order_date FROM raw.orders \
             WHERE order_date >= DATE(@start_date) - INTERVAL 1 DAY AND order_date < @end_date",
            "SELECT order_date FROM raw.orders \
             WHERE order_date >= @start_date - INTERVAL 1 DAY - INTERVAL 1 DAY \
             AND order_date < @end_date",
        ] {
            assert!(w024_fires("order_date", sql), "W024 must fire for: {sql}");
            assert!(!e024_fires(sql), "E024 must stay quiet for: {sql}");
            // The message names the placeholder shift, not another column.
            let message = w024_message("order_date", sql);
            assert!(
                message.contains("it moves `@start_date` earlier or `@end_date` later"),
                "{message}"
            );
            assert!(
                !message.contains("on a column other than its time_column"),
                "{message}"
            );
        }
        for sql in [
            "SELECT order_date FROM raw.orders \
             WHERE order_date >= @start_date + INTERVAL 1 HOUR AND order_date < @end_date",
            "SELECT order_date FROM raw.orders \
             WHERE order_date >= @start_date AND order_date < @end_date - INTERVAL 1 HOUR",
            "SELECT order_date FROM raw.orders \
             WHERE order_date >= @start_date + INTERVAL 0 DAY AND order_date < @end_date",
            "SELECT order_date FROM raw.orders \
             WHERE order_date >= @start_date - INTERVAL '-1' DAY AND order_date < @end_date",
            // Unknown direction stays quiet: a function with another
            // argument, a shift applied to one, and shifts both ways.
            "SELECT order_date FROM raw.orders \
             WHERE order_date >= DATEADD(day, -1, @start_date) AND order_date < @end_date",
            "SELECT order_date FROM raw.orders \
             WHERE order_date >= DATEADD(day, 5, @start_date) - INTERVAL 1 DAY \
             AND order_date < @end_date",
            "SELECT order_date FROM raw.orders \
             WHERE order_date >= @start_date - INTERVAL 2 DAY + INTERVAL 1 DAY \
             AND order_date < @end_date",
        ] {
            assert!(
                !w024_fires("order_date", sql),
                "W024 must not fire for: {sql}"
            );
        }
    }

    /// #3089: `<= @end_date` and `BETWEEN ... AND @end_date` read the first
    /// instant of the next partition, so W024 fires and names that cause.
    #[test]
    fn w024_fires_for_an_inclusive_end() {
        for sql in [
            "SELECT order_date FROM raw.orders \
             WHERE order_date >= @start_date AND order_date <= @end_date",
            "SELECT order_date FROM raw.orders \
             WHERE order_date BETWEEN @start_date AND @end_date",
            "SELECT order_date FROM raw.orders \
             WHERE @end_date >= order_date AND order_date >= @start_date",
        ] {
            assert!(w024_fires("order_date", sql), "W024 must fire for: {sql}");
            assert!(!e024_fires(sql), "E024 must stay quiet for: {sql}");
            let message = w024_message("order_date", sql);
            assert!(message.contains("`<= @end_date`"), "{message}");
            assert!(
                !message.contains("moves `@start_date` earlier"),
                "{message}"
            );
        }
    }

    /// An inclusive end that is moved earlier, or whose shift has no known
    /// direction, may stop inside the partition: W024 stays quiet.
    #[test]
    fn w024_quiet_for_an_inclusive_end_that_is_shifted_earlier() {
        for sql in [
            "SELECT order_date FROM raw.orders WHERE order_date >= @start_date \
             AND order_date <= @end_date - INTERVAL 1 DAY",
            "SELECT order_date FROM raw.orders \
             WHERE order_date BETWEEN @start_date AND @end_date - INTERVAL 1 DAY",
            "SELECT order_date FROM raw.orders WHERE order_date >= @start_date \
             AND order_date <= DATEADD(day, -1, @end_date)",
        ] {
            assert!(
                !w024_fires("order_date", sql),
                "W024 must stay quiet: {sql}"
            );
        }
    }

    /// A model with a widening shift and an inclusive end gets one message
    /// that names both causes.
    #[test]
    fn w024_names_both_a_widening_shift_and_an_inclusive_end() {
        let sql = "SELECT order_date FROM raw.orders \
                   WHERE order_date >= @start_date - INTERVAL 1 DAY \
                   AND order_date <= @end_date";
        let message = w024_message("order_date", sql);
        assert!(message.contains("moves `@start_date` earlier"), "{message}");
        assert!(message.contains("`<= @end_date`"), "{message}");
    }

    /// An inclusive end alone does not name a truncation.
    #[test]
    fn w024_inclusive_end_alone_does_not_name_a_truncation() {
        let sql = "SELECT order_date FROM raw.orders \
                   WHERE order_date >= @start_date AND order_date <= @end_date";
        let message = w024_message("order_date", sql);
        assert!(message.contains("`<= @end_date`"), "{message}");
        assert!(!message.contains("truncation"), "{message}");
    }

    /// A truncation plus an inclusive end gets one message that names both.
    #[test]
    fn w024_names_both_a_truncation_and_an_inclusive_end() {
        let sql = "SELECT DATE_TRUNC('month', order_date) AS order_date FROM raw.orders \
                   WHERE order_date >= @start_date AND order_date <= @end_date";
        let message = w024_message("order_date", sql);
        assert!(message.contains("`<= @end_date`"), "{message}");
        assert!(message.contains("a truncation coarser"), "{message}");
    }

    /// #3116: a truncation inside a subquery that feeds the filter is named.
    #[test]
    fn w024_names_a_truncation_in_a_subquery() {
        let sql = "SELECT order_date FROM t WHERE order_date IN \
                   (SELECT DATE_TRUNC('month', d) FROM s \
                   WHERE d >= @start_date AND d <= @end_date)";
        let message = w024_message("order_date", sql);
        assert!(message.contains("a truncation coarser"), "{message}");
    }

    /// #3116: a CTE that truncates a different column leaves the cause
    /// unnamed as a truncation of the filtered column.
    #[test]
    fn w024_does_not_name_a_truncation_the_filter_does_not_reach() {
        let sql = "WITH k AS (SELECT DATE_TRUNC('month', b) AS order_date FROM z) \
                   SELECT order_date, COALESCE(b, c) AS b FROM t \
                   WHERE order_date >= @start_date AND order_date <= @end_date";
        let message = w024_message("order_date", sql);
        assert!(message.contains("`<= @end_date`"), "{message}");
        assert!(!message.contains("a truncation coarser"), "{message}");
    }

    /// #3089: a zero interval written as a time is no shift, and the
    /// sub-hour unit names of Snowflake and DuckDB keep the value in range.
    #[test]
    fn w024_zero_time_interval_and_subhour_unit_names() {
        let sql = "SELECT order_date FROM raw.orders WHERE order_date >= @start_date \
                   AND order_date < @end_date + INTERVAL '00:00:00'";
        assert!(!w024_fires("order_date", sql), "{sql}");
        for unit in ["mins", "sec", "secs", "s", "msec", "usec"] {
            let sql = format!(
                "SELECT DATE_TRUNC('{unit}', order_at) AS order_at FROM raw.orders \
                 WHERE order_at >= @start_date AND order_at < @end_date"
            );
            assert!(!w024_fires_at(TimeGrain::Hour, "order_at", &sql), "{sql}");
        }
    }

    /// A time_column whose name is a date-part word (`day`, `hour`, `month`)
    /// is a column wherever it is not the unit argument of a function.
    #[test]
    fn test_w024_date_part_named_time_column_passes() {
        for (time_column, sql) in [
            (
                "day",
                "SELECT day, amount FROM upstream \
                 WHERE day >= @start_date AND day < @end_date",
            ),
            (
                "hour",
                "SELECT hour, amount FROM upstream \
                 WHERE hour >= @start_date AND hour < @end_date",
            ),
            (
                "month",
                "SELECT month FROM upstream WHERE month >= @start_date AND month < @end_date",
            ),
            // The column is the value argument, after the unit.
            (
                "day",
                "SELECT day FROM upstream \
                 WHERE DATE_TRUNC(day, day) >= @start_date \
                 AND DATE_TRUNC(day, day) < @end_date",
            ),
            // A one-argument call of the column.
            (
                "day",
                "SELECT day FROM upstream \
                 WHERE DATE(day) >= @start_date AND DATE(day) < @end_date",
            ),
            // The equality and IN links with a bare `day` column.
            (
                "day",
                "SELECT e.day FROM spine s JOIN events e ON e.day = s.d \
                 WHERE s.d >= @start_date AND s.d < @end_date",
            ),
            (
                "day",
                "SELECT day FROM upstream WHERE day IN (SELECT d FROM spine \
                 WHERE d >= @start_date AND d < @end_date)",
            ),
        ] {
            assert!(
                !w024_fires(time_column, sql),
                "W024 must not fire for time_column {time_column}: {sql}"
            );
        }
    }

    /// A window on the time_column, or on a column the SQL renames or equates
    /// to it, keeps W024 quiet.
    #[test]
    fn test_w024_window_on_time_column_passes() {
        for sql in [
            "SELECT order_date FROM upstream \
             WHERE order_date >= @start_date AND order_date < @end_date",
            "SELECT order_date FROM upstream \
             WHERE order_date >= @start_date AND order_date < @end_date + INTERVAL 0 DAY",
            // Case and qualifiers are ignored; a cast or function is allowed.
            "SELECT u.ORDER_DATE FROM upstream u \
             WHERE u.order_date >= @start_date AND DATE(u.Order_Date) < @end_date",
            // The playground shapes: the SELECT renames the filtered column.
            "SELECT CAST(order_at AS DATE) AS order_date, region, SUM(amount) AS revenue \
             FROM raw__sales.orders WHERE order_at >= @start_date AND order_at < @end_date \
             GROUP BY 1, 2",
            "SELECT TIMESTAMP_TRUNC(order_at, DAY) AS order_date, customer_id \
             FROM orders_src WHERE order_at >= @start_date AND order_at < @end_date",
            // A rename in a CTE, read through another CTE.
            "WITH a AS (SELECT created_at FROM upstream \
             WHERE created_at >= @start_date AND created_at < @end_date), \
             b AS (SELECT created_at AS ts FROM a) \
             SELECT ts AS order_date FROM b",
            // A plain rename in the outer SELECT of a filtered CTE.
            "WITH w AS (SELECT event_ts FROM upstream \
             WHERE event_ts >= @start_date AND event_ts < @end_date) \
             SELECT event_ts AS order_date FROM w",
            // A spine joined on equality, filtered on the spine column.
            "SELECT e.order_date FROM spine s JOIN events e ON e.order_date = s.d \
             WHERE s.d >= @start_date AND s.d < @end_date",
            // A semi-join on a spine filtered on its own column.
            "SELECT order_date FROM upstream \
             WHERE order_date IN (SELECT d FROM spine \
             WHERE d >= @start_date AND d < @end_date)",
            // The same through a bounded CTE.
            "WITH w AS (SELECT d FROM spine WHERE d >= @start_date AND d < @end_date) \
             SELECT order_date FROM upstream WHERE order_date IN (SELECT d FROM w)",
            // A CTE or derived-table column list renames by position.
            "WITH w(order_date) AS (SELECT ts FROM upstream \
             WHERE ts >= @start_date AND ts < @end_date) \
             SELECT order_date FROM w",
            "SELECT order_date FROM (SELECT k, CAST(ts AS DATE) FROM upstream \
             WHERE ts >= @start_date AND ts < @end_date) AS x(k, order_date)",
            // A date spine filtered by a WHERE.
            "SELECT d AS order_date FROM GENERATE_SERIES(@start_date, @end_date, INTERVAL 1 DAY) AS s(d) \
             WHERE d >= @start_date AND d < @end_date",
            // Every OR branch bounds the time_column.
            "SELECT order_date FROM upstream \
             WHERE (order_date >= @start_date AND order_date < @end_date AND k = 1) \
             OR (order_date >= @start_date AND order_date < @end_date AND k = 2)",
        ] {
            assert!(
                !w024_fires("order_date", sql),
                "W024 must not fire for: {sql}"
            );
        }
    }

    /// #2907: a rename that moves the value off the window does not link the
    /// filtered column to the time_column. The filter bounds `order_at`, but
    /// the emitted `order_date` can be in another partition.
    #[test]
    fn test_w024_rename_off_the_window_fires() {
        let filter = "WHERE order_at >= @start_date AND order_at < @end_date";
        for (grain, term) in [
            // A truncation coarser than the grain, in each dialect's form.
            (TimeGrain::Day, "DATE_TRUNC('month', order_at)"),
            (TimeGrain::Day, "DATE_TRUNC(month, order_at)"),
            (TimeGrain::Day, "DATE_TRUNC(order_at, MONTH)"),
            (TimeGrain::Day, "TIMESTAMP_TRUNC(order_at, YEAR)"),
            (TimeGrain::Day, "TRUNC(order_at, 'MM')"),
            (
                TimeGrain::Day,
                "CAST(DATE_TRUNC('month', order_at) AS DATE)",
            ),
            (TimeGrain::Month, "DATE_TRUNC('quarter', order_at)"),
            (TimeGrain::Hour, "DATE_TRUNC('day', order_at)"),
            // A week does not nest in a month or a year.
            (TimeGrain::Day, "DATE_TRUNC('week', order_at)"),
            (TimeGrain::Month, "DATE_TRUNC('week', order_at)"),
            (TimeGrain::Year, "DATE_TRUNC('week', order_at)"),
            // A cast to DATE truncates to the day.
            (TimeGrain::Hour, "CAST(order_at AS DATE)"),
            (TimeGrain::Hour, "order_at::DATE"),
            (TimeGrain::Hour, "DATE(order_at)"),
            // A shift.
            (TimeGrain::Day, "order_at - INTERVAL 1 DAY"),
            (TimeGrain::Day, "order_at + INTERVAL '1' DAY"),
            (TimeGrain::Day, "CAST(order_at - INTERVAL 1 DAY AS DATE)"),
            (TimeGrain::Day, "DATEADD(day, -1, order_at)"),
            (TimeGrain::Day, "DATE_ADD(order_at, INTERVAL 1 DAY)"),
            // A function that may move the value: not on the keep list.
            (TimeGrain::Day, "LAST_DAY(order_at)"),
            (TimeGrain::Day, "COALESCE(order_at, DATE '1970-01-01')"),
        ] {
            // The same term over the time_column itself, and over `d`.
            let same = term.replace("order_at", "order_date");
            let same_filter = "WHERE order_date >= @start_date AND order_date < @end_date";
            let on_d = term.replace("order_at", "d");
            for sql in [
                format!("SELECT {term} AS order_date FROM upstream {filter}"),
                // A same-name rename: the WHERE reads the source column,
                // the output carries the moved value.
                format!("SELECT {same} AS order_date FROM upstream {same_filter}"),
                format!(
                    "SELECT {same} AS order_date, SUM(amount) AS amount \
                     FROM upstream {same_filter} GROUP BY 1"
                ),
                format!(
                    "SELECT {} AS order_date FROM upstream AS o {same_filter}",
                    term.replace("order_at", "o.order_date")
                ),
                format!(
                    "WITH m AS (SELECT {same} AS order_date FROM upstream {same_filter}) \
                     SELECT order_date FROM m"
                ),
                format!(
                    "SELECT * FROM (SELECT {same} AS order_date FROM upstream {same_filter}) AS s"
                ),
                // One UNION branch keeps the value, the other moves it.
                format!(
                    "SELECT order_at AS order_date FROM a {filter} \
                     UNION ALL SELECT {term} AS order_date FROM b {filter}"
                ),
                // A CTE chain that reuses an alias.
                format!(
                    "WITH a AS (SELECT order_at AS d FROM upstream {filter}), \
                     b AS (SELECT {on_d} AS d FROM a) \
                     SELECT d AS order_date FROM b"
                ),
                // A CTE column list.
                format!(
                    "WITH w(order_date) AS (SELECT {term} FROM upstream {filter}) \
                     SELECT order_date FROM w"
                ),
                // A chain: the moving rename sits in an inner CTE.
                format!(
                    "WITH a AS (SELECT {term} AS d FROM upstream {filter}) \
                     SELECT d AS order_date FROM a"
                ),
                // The window filter itself wraps the time_column.
                format!(
                    "SELECT order_at AS order_date FROM upstream \
                     WHERE {term} >= @start_date AND {term} < @end_date"
                ),
                format!(
                    "SELECT order_at AS order_date FROM upstream \
                     WHERE {term} BETWEEN @start_date AND @end_date"
                ),
            ] {
                assert!(
                    w024_fires_at(grain, "order_date", &sql),
                    "W024 must fire at {grain:?} for: {sql}"
                );
            }
        }
        // An IN link through a coarser truncation of the time_column.
        let sql = "SELECT order_date FROM upstream \
                   WHERE DATE_TRUNC('month', order_date) IN (SELECT d FROM spine \
                   WHERE d >= @start_date AND d < @end_date)";
        assert!(w024_fires("order_date", sql), "W024 must fire for: {sql}");
        let sql = "SELECT order_date FROM upstream \
                   WHERE order_date IN (SELECT d - INTERVAL 1 DAY FROM spine \
                   WHERE d >= @start_date AND d < @end_date)";
        assert!(w024_fires("order_date", sql), "W024 must fire for: {sql}");
    }

    /// A column named like a unit is not read as the unit when the other
    /// argument is one: `DATE_TRUNC(day, MONTH)` truncates the column `day`
    /// to the month.
    #[test]
    fn test_w024_column_named_like_a_unit() {
        for (grain, column, term) in [
            (TimeGrain::Day, "day", "DATE_TRUNC(day, MONTH)"),
            (TimeGrain::Day, "day", "TRUNC(day, 'MM')"),
            (TimeGrain::Day, "day", "DATE_TRUNC(MONTH, day)"),
            (TimeGrain::Hour, "hour", "TIMESTAMP_TRUNC(hour, DAY)"),
            (TimeGrain::Hour, "hour", "DATE_TRUNC('day', hour)"),
        ] {
            let filter = format!("WHERE {column} >= @start_date AND {column} < @end_date");
            for sql in [
                format!("SELECT {term} AS {column} FROM upstream {filter}"),
                format!(
                    "SELECT {column} FROM upstream \
                     WHERE {term} >= @start_date AND {term} < @end_date"
                ),
            ] {
                assert!(
                    w024_fires_at(grain, column, &sql),
                    "W024 must fire at {grain:?} for: {sql}"
                );
            }
        }
        for (grain, column, term) in [
            (TimeGrain::Day, "day", "DATE_TRUNC(day, day)"),
            (TimeGrain::Day, "day", "TRUNC(day, 'DD')"),
            (TimeGrain::Day, "day", "DATE_TRUNC('day', day)"),
            (TimeGrain::Hour, "hour", "TIMESTAMP_TRUNC(hour, HOUR)"),
        ] {
            let filter = format!("WHERE {column} >= @start_date AND {column} < @end_date");
            for sql in [
                format!("SELECT {term} AS {column} FROM upstream {filter}"),
                format!(
                    "SELECT {column} FROM upstream \
                     WHERE {term} >= @start_date AND {term} < @end_date"
                ),
            ] {
                assert!(
                    !w024_fires_at(grain, column, &sql),
                    "W024 must not fire at {grain:?} for: {sql}"
                );
            }
        }
    }

    /// The W024 message names the moving rename, not "another column".
    #[test]
    fn test_w024_rename_off_the_window_message() {
        let mut model = make_time_interval_model("m", "order_date", TimeGrain::Day, None);
        model.sql = "SELECT DATE_TRUNC('month', order_at) AS order_date FROM upstream \
                     WHERE order_at >= @start_date AND order_at < @end_date"
            .into();
        let cols = vec![typed_col("order_date", RockyType::Date, false)];
        let diags = check_time_interval_strategy(&model, &cols, &[], &[], ParseDialect::UNTARGETED);
        let w024 = diags
            .iter()
            .find(|d| &*d.code == "W024")
            .expect("W024 must fire");
        assert!(
            w024.message.contains(
                "only through a shift, a truncation coarser than the granularity 'day', \
                 or a function Rocky does not know to keep the value in the window"
            ),
            "{}",
            w024.message
        );
        // A same-name rename gets the same message.
        model.sql = "SELECT DATE_TRUNC('month', order_date) AS order_date FROM upstream \
                     WHERE order_date >= @start_date AND order_date < @end_date"
            .into();
        let diags = check_time_interval_strategy(&model, &cols, &[], &[], ParseDialect::UNTARGETED);
        let w024 = diags
            .iter()
            .find(|d| &*d.code == "W024")
            .expect("W024 must fire");
        assert!(
            w024.message.contains("only through a shift"),
            "{}",
            w024.message
        );
        // A filter on an unrelated column keeps the original message.
        model.sql = "SELECT order_date FROM upstream \
                     WHERE created_at >= @start_date AND created_at < @end_date"
            .into();
        let diags = check_time_interval_strategy(&model, &cols, &[], &[], ParseDialect::UNTARGETED);
        let w024 = diags
            .iter()
            .find(|d| &*d.code == "W024")
            .expect("W024 must fire");
        assert!(
            w024.message
                .contains("on a column other than its time_column"),
            "{}",
            w024.message
        );
    }

    /// #2907: a rename that keeps the value inside the window still links
    /// the filtered column to the time_column.
    #[test]
    fn test_w024_rename_inside_the_window_passes() {
        let filter = "WHERE order_at >= @start_date AND order_at < @end_date";
        for (grain, term) in [
            (TimeGrain::Day, "order_at"),
            (TimeGrain::Day, "CAST(order_at AS DATE)"),
            (TimeGrain::Day, "order_at::DATE"),
            (TimeGrain::Day, "DATE(order_at)"),
            (TimeGrain::Day, "TO_DATE(order_at)"),
            (TimeGrain::Day, "TO_DATE(order_at, 'YYYY-MM-DD')"),
            (TimeGrain::Hour, "TIMESTAMP(order_at)"),
            (TimeGrain::Hour, "TO_TIMESTAMP(order_at)"),
            (TimeGrain::Hour, "CAST(order_at AS TIMESTAMP)"),
            (TimeGrain::Hour, "DATE_TRUNC('hour', order_at)"),
            (TimeGrain::Hour, "DATE_TRUNC('minute', order_at)"),
            // A truncation no coarser than the grain, in each form.
            (TimeGrain::Day, "DATE_TRUNC('day', order_at)"),
            (TimeGrain::Day, "DATE_TRUNC(day, order_at)"),
            (TimeGrain::Day, "DATE_TRUNC(order_at, DAY)"),
            (TimeGrain::Day, "TIMESTAMP_TRUNC(order_at, DAY)"),
            (TimeGrain::Day, "DATE_TRUNC('HOUR', order_at)"),
            // Short sub-hour names (Snowflake, DuckDB).
            (TimeGrain::Day, "DATE_TRUNC('min', order_at)"),
            (TimeGrain::Day, "DATE_TRUNC('mi', order_at)"),
            (TimeGrain::Day, "DATE_TRUNC('ms', order_at)"),
            (TimeGrain::Day, "DATE_TRUNC('us', order_at)"),
            (TimeGrain::Month, "DATE_TRUNC('month', order_at)"),
            (TimeGrain::Month, "TRUNC(order_at, 'MM')"),
            (TimeGrain::Month, "CAST(order_at AS DATE)"),
            (TimeGrain::Year, "DATE_TRUNC('quarter', order_at)"),
            (TimeGrain::Year, "DATE_TRUNC('year', order_at)"),
            (
                TimeGrain::Year,
                "CAST(DATE_TRUNC('month', order_at) AS DATE)",
            ),
            // Other dialects' spellings.
            (TimeGrain::Day, "DATETRUNC(day, order_at)"),
            (TimeGrain::Day, "DATE_TRUNC('d', order_at)"),
            (TimeGrain::Hour, "TIMESTAMP_TRUNC(order_at, MILLISECOND)"),
            (TimeGrain::Day, "toDate(order_at)"),
            (TimeGrain::Hour, "toDateTime(order_at)"),
            (TimeGrain::Day, "toStartOfDay(order_at)"),
            (TimeGrain::Month, "toStartOfMonth(order_at)"),
            (TimeGrain::Hour, "toStartOfMinute(order_at)"),
            (TimeGrain::Hour, "toStartOfFifteenMinutes(order_at)"),
            (TimeGrain::Day, "toStartOfSecond(order_at)"),
            (TimeGrain::Day, "TRY_TO_DATE(order_at)"),
            (TimeGrain::Hour, "TO_TIMESTAMP_NTZ(order_at)"),
            (TimeGrain::Month, "LAST_DAY(order_at)"),
        ] {
            let same = term.replace("order_at", "order_date");
            let same_filter = "WHERE order_date >= @start_date AND order_date < @end_date";
            for sql in [
                format!("SELECT {term} AS order_date FROM upstream {filter}"),
                // A same-name rename that keeps the value.
                format!("SELECT {same} AS order_date FROM upstream {same_filter}"),
                format!(
                    "SELECT order_at AS order_date FROM a {filter} \
                     UNION ALL SELECT {term} AS order_date FROM b {filter}"
                ),
                format!(
                    "WITH w(order_date) AS (SELECT {term} FROM upstream {filter}) \
                     SELECT order_date FROM w"
                ),
                format!(
                    "SELECT order_at AS order_date FROM upstream \
                     WHERE {term} >= @start_date AND {term} < @end_date"
                ),
            ] {
                assert!(
                    !w024_fires_at(grain, "order_date", &sql),
                    "W024 must not fire at {grain:?} for: {sql}"
                );
            }
        }
        // A filter on the time_column itself is never in question, whatever
        // the projection does upstream of it.
        let sql = "WITH a AS (SELECT DATE_TRUNC('month', order_at) AS order_date \
                   FROM upstream) \
                   SELECT order_date FROM a \
                   WHERE order_date >= @start_date AND order_date < @end_date";
        assert!(
            !w024_fires("order_date", sql),
            "W024 must not fire for: {sql}"
        );
        // The latest value in the window is in the window.
        let sql = "SELECT MAX(order_at) AS order_date, k FROM upstream \
                   WHERE order_at >= @start_date AND order_at < @end_date GROUP BY k";
        assert!(
            !w024_fires("order_date", sql),
            "W024 must not fire for: {sql}"
        );
    }

    /// #2907: `* REPLACE (<term> AS time_column)` emits the moved value.
    #[test]
    fn test_w024_wildcard_replace_off_the_window_fires() {
        let sql = "SELECT * REPLACE (DATE_TRUNC('month', order_date) AS order_date) \
                   FROM upstream WHERE order_date >= @start_date AND order_date < @end_date";
        assert!(w024_fires("order_date", sql), "W024 must fire for: {sql}");
        let sql = "SELECT * REPLACE (CAST(order_date AS DATE) AS order_date) \
                   FROM upstream WHERE order_date >= @start_date AND order_date < @end_date";
        assert!(
            !w024_fires("order_date", sql),
            "W024 must not fire for: {sql}"
        );
    }

    /// W024 is judged only when E024 passes: a model E024 refuses gets E024
    /// alone.
    #[test]
    fn test_w024_not_beside_e024() {
        for sql in [
            "SELECT order_date FROM upstream",
            "SELECT order_date FROM upstream WHERE created_at >= @start_date",
        ] {
            assert!(e024_fires(sql), "E024 must fire for: {sql}");
            assert!(
                !w024_and_e024(TimeGrain::Day, "order_date", sql).0,
                "W024 must not fire for: {sql}"
            );
        }
    }

    // ----- W006: merge unique_key existence -----

    /// Build a `merge`-strategy model with the given `unique_key`. Mirrors
    /// `make_time_interval_model` but swaps the strategy so the merge checks
    /// have something to bite on.
    fn make_merge_model(name: &str, unique_key: &[&str]) -> Model {
        let mut m = make_time_interval_model(name, "order_date", TimeGrain::Day, None);
        m.config.strategy = StrategyConfig::Merge {
            unique_key: unique_key.iter().map(|k| (*k).to_string()).collect(),
            update_columns: None,
        };
        m
    }

    #[test]
    fn test_merge_clean_model_no_diags() {
        let model = make_merge_model("m", &["customer_id"]);
        let cols = vec![
            typed_col("customer_id", RockyType::String, false),
            typed_col("order_date", RockyType::Date, false),
        ];
        let diags = check_merge_strategy(&model, &cols, true);
        assert!(
            diags.is_empty(),
            "expected no diagnostics for clean merge model, got: {diags:?}"
        );
    }

    #[test]
    fn test_merge_non_merge_strategy_no_diags() {
        // A FullRefresh model should produce zero diagnostics from the merge
        // pass, even though it has no matching columns at all.
        let mut model = make_merge_model("m", &["customer_id"]);
        model.config.strategy = StrategyConfig::FullRefresh;
        let diags = check_merge_strategy(&model, &[], true);
        assert!(diags.is_empty());
    }

    #[test]
    fn test_w006_missing_unique_key() {
        // `custommer_id` is a typo — the real column is `customer_id`.
        let model = make_merge_model("m", &["custommer_id"]);
        let cols = vec![typed_col("customer_id", RockyType::String, false)];
        let diags = check_merge_strategy(&model, &cols, true);
        assert!(diags.iter().any(|d| &*d.code == "W006"));
    }

    #[test]
    fn test_w006_reports_every_missing_key() {
        // A composite key with two typos should report both, not just the
        // first — one diagnostic per missing key.
        let model = make_merge_model("m", &["tenant_id", "custommer_id", "ordr_id"]);
        let cols = vec![
            typed_col("tenant_id", RockyType::String, false),
            typed_col("customer_id", RockyType::String, false),
            typed_col("order_id", RockyType::String, false),
        ];
        let diags = check_merge_strategy(&model, &cols, true);
        let w006: Vec<_> = diags.iter().filter(|d| &*d.code == "W006").collect();
        assert_eq!(w006.len(), 2, "expected both bad keys reported: {diags:?}");
        assert!(w006.iter().any(|d| d.message.contains("custommer_id")));
        assert!(w006.iter().any(|d| d.message.contains("ordr_id")));
        // The valid key must not be reported.
        assert!(!w006.iter().any(|d| d.message.contains("tenant_id")));
    }

    #[test]
    fn test_w006_skipped_when_schema_unknown() {
        // `SELECT *` over an unknown upstream: typed_cols isn't the model's
        // real output, so we must stay quiet rather than flag every key.
        let model = make_merge_model("m", &["customer_id"]);
        let diags = check_merge_strategy(&model, &[], false);
        assert!(
            diags.is_empty(),
            "must not fire when the output schema is incomplete, got: {diags:?}"
        );
    }

    #[test]
    fn test_w006_suggestion_lists_available_columns() {
        let model = make_merge_model("m", &["nope"]);
        let cols = vec![
            typed_col("customer_id", RockyType::String, false),
            typed_col("order_date", RockyType::Date, false),
        ];
        let diags = check_merge_strategy(&model, &cols, true);
        let d = diags
            .iter()
            .find(|d| &*d.code == "W006")
            .expect("expected W006");
        let suggestion = d.suggestion.as_deref().expect("expected a suggestion");
        assert!(suggestion.contains("customer_id"));
        assert!(suggestion.contains("order_date"));
    }

    #[test]
    fn test_w006_is_a_warning_not_an_error() {
        // Severity in this codebase follows the code prefix, so a `W` code
        // emitted at `Error` severity would be a contradiction — and would
        // silently reintroduce the build-breaking behaviour this check was
        // downgraded away from.
        let model = make_merge_model("m", &["nope"]);
        let cols = vec![typed_col("customer_id", RockyType::String, false)];
        let diags = check_merge_strategy(&model, &cols, true);
        let d = diags
            .iter()
            .find(|d| &*d.code == "W006")
            .expect("expected W006");
        assert_eq!(d.severity, crate::diagnostic::Severity::Warning);
    }

    // ----- W006 end-to-end: the completeness flag as the caller computes it.
    // The unit tests above hand the flag to `check_merge_strategy`, so they can
    // only prove the check behaves correctly *given* a correct flag — the two
    // false-positive classes this check shipped with were both a caller
    // computing it wrong, which such a test can never catch. Everything below
    // goes through `typecheck_project_with_models`, which derives it. -----

    /// A `merge` model with the given SQL and `unique_key`, suitable for
    /// building a real `Project` (unlike `make_merge_model`, which is shaped
    /// for direct `check_merge_strategy` calls).
    fn make_merge_project_model(name: &str, sql: &str, unique_key: &[&str]) -> Model {
        let mut m = make_model(name, sql);
        m.config.strategy = StrategyConfig::Merge {
            unique_key: unique_key.iter().map(|k| (*k).to_string()).collect(),
            update_columns: None,
        };
        m
    }

    #[test]
    fn test_w006_not_fired_for_select_star_over_non_model_source() {
        // Regression: `SELECT *` over a raw (non-model) source produces an
        // empty typed output schema, because `ModelSchema::upstream` lists
        // only *models*. The original guard asked "does any upstream have an
        // unknown schema?" — for a root model `upstream` is empty, so that was
        // vacuously false and the check ran against zero columns, flagging
        // every unique_key as missing on a perfectly valid model.
        let models = vec![make_merge_project_model(
            "ingest_orders",
            "SELECT * FROM poc.raw.orders",
            &["order_id"],
        )];
        let project = Project::from_models(models).unwrap();
        let graph = build_semantic_graph(&project, &HashMap::new()).unwrap();
        let result =
            typecheck_project_with_models(&graph, &HashMap::new(), None, &project.models, None);

        assert!(
            !result.diagnostics.iter().any(|d| &*d.code == "W006"),
            "W006 must not fire for `SELECT *` over a non-model source: {:?}",
            result.diagnostics
        );
    }

    #[test]
    fn test_w006_not_fired_for_select_star_joining_non_model_source() {
        // The under-inclusive sibling of the case above: here `upstream` is
        // `["up"]` and `up`'s schema *is* known, so an "any upstream unknown?"
        // guard is false — yet the star also pulls columns from
        // `poc.raw.orders`, which is not a model, so the enumerated output is
        // still not the model's real output set. `order_id` lives in the raw
        // side and must not be reported missing.
        let models = vec![
            make_model("up", "SELECT customer_id FROM poc.raw.customers"),
            make_merge_project_model(
                "joined",
                "SELECT * FROM up JOIN poc.raw.orders o ON up.customer_id = o.customer_id",
                &["order_id"],
            ),
        ];
        let project = Project::from_models(models).unwrap();
        let graph = build_semantic_graph(&project, &HashMap::new()).unwrap();
        let result =
            typecheck_project_with_models(&graph, &HashMap::new(), None, &project.models, None);

        assert!(
            !result.diagnostics.iter().any(|d| &*d.code == "W006"),
            "W006 must not fire when a star also expands a non-model source: {:?}",
            result.diagnostics
        );
    }

    #[test]
    fn test_w006_still_fires_end_to_end_for_explicit_columns() {
        // The true positive must survive the fix: an explicit column list is
        // fully enumerable, so a typo'd `unique_key` is provably wrong.
        let models = vec![make_merge_project_model(
            "orders",
            "SELECT order_id, amount FROM poc.raw.orders",
            &["ordr_id"],
        )];
        let project = Project::from_models(models).unwrap();
        let graph = build_semantic_graph(&project, &HashMap::new()).unwrap();
        let result =
            typecheck_project_with_models(&graph, &HashMap::new(), None, &project.models, None);

        let w006: Vec<_> = result
            .diagnostics
            .iter()
            .filter(|d| &*d.code == "W006")
            .collect();
        assert_eq!(
            w006.len(),
            1,
            "expected exactly one W006 for the typo'd key: {:?}",
            result.diagnostics
        );
        assert!(w006[0].message.contains("ordr_id"));
    }

    #[test]
    fn test_w006_not_fired_end_to_end_for_correct_explicit_key() {
        let models = vec![make_merge_project_model(
            "orders",
            "SELECT order_id, amount FROM poc.raw.orders",
            &["order_id"],
        )];
        let project = Project::from_models(models).unwrap();
        let graph = build_semantic_graph(&project, &HashMap::new()).unwrap();
        let result =
            typecheck_project_with_models(&graph, &HashMap::new(), None, &project.models, None);

        assert!(
            !result.diagnostics.iter().any(|d| &*d.code == "W006"),
            "W006 must not fire when the key is a real column: {:?}",
            result.diagnostics
        );
    }

    #[test]
    fn test_w006_not_fired_for_parenthesised_projection() {
        // Regression: `(order_id)` parses as `Expr::Nested`, which the lineage
        // extractor does not resolve — so the item yields no output column, and
        // being unnamed it gets no alias fallback either. The projection has no
        // star, so a `!has_star` completeness test called this schema fully
        // known while `typed_cols` was in fact *empty*, and the check flagged a
        // model whose generated MERGE runs perfectly well.
        let models = vec![make_merge_project_model(
            "orders",
            "SELECT (order_id) FROM poc.raw.orders",
            &["order_id"],
        )];
        let project = Project::from_models(models).unwrap();
        let graph = build_semantic_graph(&project, &HashMap::new()).unwrap();
        let result =
            typecheck_project_with_models(&graph, &HashMap::new(), None, &project.models, None);

        assert!(
            !result.diagnostics.iter().any(|d| &*d.code == "W006"),
            "W006 must not fire when a projection item could not be enumerated: {:?}",
            result.diagnostics
        );
    }

    #[test]
    fn test_w006_not_fired_for_partially_parenthesised_projection() {
        // The partial sibling of the case above, and the reason a
        // `typed_cols.is_empty()` guard is not a sufficient fix: `amount`
        // resolves, `(order_id)` does not, so the enumerated schema is
        // non-empty *and* incomplete. Only a completeness signal from the
        // extractor itself distinguishes this from a genuinely one-column
        // model with a typo'd key.
        let models = vec![make_merge_project_model(
            "orders",
            "SELECT (order_id), amount FROM poc.raw.orders",
            &["order_id"],
        )];
        let project = Project::from_models(models).unwrap();
        let graph = build_semantic_graph(&project, &HashMap::new()).unwrap();
        let result =
            typecheck_project_with_models(&graph, &HashMap::new(), None, &project.models, None);

        assert!(
            !result.diagnostics.iter().any(|d| &*d.code == "W006"),
            "a non-empty but incomplete schema must still suppress W006: {:?}",
            result.diagnostics
        );
    }

    #[test]
    fn test_w006_not_fired_for_unnamed_computed_projection() {
        // The general form of the same defect: an unnamed item the extractor
        // *can* trace still has no predictable output name — `UPPER(order_id)`
        // is recorded as lineage from `order_id`, which is the right answer for
        // impact analysis and the wrong one for "what columns does this model
        // output?". The schema is therefore not complete and the check must
        // stay quiet. Guards against a fix that only special-cases `Nested`.
        let models = vec![make_merge_project_model(
            "orders",
            "SELECT UPPER(order_id), amount FROM poc.raw.orders",
            &["order_key"],
        )];
        let project = Project::from_models(models).unwrap();
        let graph = build_semantic_graph(&project, &HashMap::new()).unwrap();
        let result =
            typecheck_project_with_models(&graph, &HashMap::new(), None, &project.models, None);

        assert!(
            !result.diagnostics.iter().any(|d| &*d.code == "W006"),
            "W006 must not fire when an unnamed expression has no predictable name: {:?}",
            result.diagnostics
        );
    }

    #[test]
    fn test_w006_still_fires_when_expressions_are_aliased() {
        // The flip side: aliasing restores completeness, because `expr AS name`
        // always yields a correctly named output column. A model that computes
        // things is still fully checkable as long as it names its outputs — so
        // the completeness gate costs coverage only on genuinely unnameable
        // projections, not on every model that uses an expression.
        let models = vec![make_merge_project_model(
            "orders",
            "SELECT UPPER(order_id) AS order_key, amount FROM poc.raw.orders",
            &["ordr_key"],
        )];
        let project = Project::from_models(models).unwrap();
        let graph = build_semantic_graph(&project, &HashMap::new()).unwrap();
        let result =
            typecheck_project_with_models(&graph, &HashMap::new(), None, &project.models, None);

        let w006: Vec<_> = result
            .diagnostics
            .iter()
            .filter(|d| &*d.code == "W006")
            .collect();
        assert_eq!(
            w006.len(),
            1,
            "aliased expressions keep the schema complete: {:?}",
            result.diagnostics
        );
        assert!(w006[0].message.contains("ordr_key"));
    }

    #[test]
    fn test_w006_qualified_identifier_projection_stays_complete() {
        // `o.order_id` is a `CompoundIdentifier` — still a bare identifier with
        // a predictable output name (`order_id`), so it must not be counted as
        // unresolved. Without this the completeness gate would silently switch
        // the check off for every model that qualifies its columns, which is
        // most joined models.
        let models = vec![make_merge_project_model(
            "orders",
            "SELECT o.order_id, o.amount FROM poc.raw.orders o",
            &["ordr_id"],
        )];
        let project = Project::from_models(models).unwrap();
        let graph = build_semantic_graph(&project, &HashMap::new()).unwrap();
        let result =
            typecheck_project_with_models(&graph, &HashMap::new(), None, &project.models, None);

        assert!(
            result.diagnostics.iter().any(|d| &*d.code == "W006"),
            "qualified identifiers must not suppress W006: {:?}",
            result.diagnostics
        );
    }

    // ----- W006: identifier case -----

    #[test]
    fn test_w006_not_fired_for_case_mismatched_unique_key() {
        // `ORDER_ID` vs the projected `order_id`. Rocky interpolates the key
        // into `MERGE ... ON t.ORDER_ID = s.ORDER_ID` as a bare unquoted
        // identifier, which every supported warehouse resolves
        // case-insensitively, so this model is valid and must compile.
        let models = vec![make_merge_project_model(
            "ingest_orders",
            "SELECT order_id, amount FROM poc.raw.orders",
            &["ORDER_ID"],
        )];
        let project = Project::from_models(models).unwrap();
        let graph = build_semantic_graph(&project, &HashMap::new()).unwrap();
        let result =
            typecheck_project_with_models(&graph, &HashMap::new(), None, &project.models, None);

        assert!(
            !result.diagnostics.iter().any(|d| &*d.code == "W006"),
            "W006 must not fire on a case-mismatched but valid key: {:?}",
            result.diagnostics
        );
    }

    #[test]
    fn test_w006_case_insensitive_match_both_directions() {
        // Mixed case on either side must match: the model may project
        // `Order_ID` just as easily as the key may be written `order_id`.
        let model = make_merge_model("m", &["order_id"]);
        let cols = vec![typed_col("Order_ID", RockyType::String, false)];
        assert!(
            check_merge_strategy(&model, &cols, true).is_empty(),
            "lowercase key must match a mixed-case column"
        );

        let model = make_merge_model("m", &["Order_ID"]);
        let cols = vec![typed_col("order_id", RockyType::String, false)];
        assert!(
            check_merge_strategy(&model, &cols, true).is_empty(),
            "mixed-case key must match a lowercase column"
        );
    }

    #[test]
    fn test_w006_case_insensitivity_does_not_swallow_near_miss_typos() {
        // The true positive must survive: `order_idd` differs from `order_id`
        // by more than case, so case-insensitive matching must still reject
        // it. Guards against a fix that over-corrects into fuzzy matching.
        let models = vec![make_merge_project_model(
            "orders",
            "SELECT order_id, amount FROM poc.raw.orders",
            &["order_idd"],
        )];
        let project = Project::from_models(models).unwrap();
        let graph = build_semantic_graph(&project, &HashMap::new()).unwrap();
        let result =
            typecheck_project_with_models(&graph, &HashMap::new(), None, &project.models, None);

        let w006: Vec<_> = result
            .diagnostics
            .iter()
            .filter(|d| &*d.code == "W006")
            .collect();
        assert_eq!(
            w006.len(),
            1,
            "expected W006 for a genuine typo: {:?}",
            result.diagnostics
        );
        assert!(w006[0].message.contains("order_idd"));
    }

    #[test]
    fn test_w006_case_insensitive_only_ignores_case_not_separators() {
        // `orderid` (no underscore) is a different identifier, not a case
        // variant, and must still error.
        let model = make_merge_model("m", &["ORDERID"]);
        let cols = vec![typed_col("order_id", RockyType::String, false)];
        let diags = check_merge_strategy(&model, &cols, true);
        assert!(
            diags.iter().any(|d| &*d.code == "W006"),
            "separator differences are not case differences: {diags:?}"
        );
    }

    // ----- W004: classification-tag completeness -----

    /// Build a bare model carrying a single `[classification]` entry.
    /// Mirrors `make_model` but lets each test customise the column → tag
    /// map without rebuilding the whole `ModelConfig` literal.
    fn make_classified_model(
        name: &str,
        classification: &[(&str, &str)],
    ) -> rocky_core::models::Model {
        let mut m = make_model(name, "SELECT 1 AS id");
        m.config.classification = classification
            .iter()
            .map(|(col, tag)| ((*col).to_string(), (*tag).to_string()))
            .collect();
        m
    }

    /// Build a `[mask]` table seeded with default strategies for `tags`,
    /// plus optional `[mask.<env>]` override tables. Returns the shape
    /// `CompilerConfig.mask` expects.
    fn mask_table(
        defaults: &[&str],
        env_overrides: &[(&str, &[&str])],
    ) -> std::collections::BTreeMap<String, rocky_core::config::MaskEntry> {
        use rocky_core::config::MaskEntry;
        use rocky_ir::MaskStrategy;

        let mut out = std::collections::BTreeMap::new();
        for tag in defaults {
            out.insert((*tag).to_string(), MaskEntry::Strategy(MaskStrategy::Hash));
        }
        for (env, tags) in env_overrides {
            let inner: std::collections::BTreeMap<String, MaskStrategy> = tags
                .iter()
                .map(|t| ((*t).to_string(), MaskStrategy::Redact))
                .collect();
            out.insert((*env).to_string(), MaskEntry::EnvOverride(inner));
        }
        out
    }

    #[test]
    fn w004_resolved_tag_emits_no_diagnostic() {
        let models = vec![make_classified_model("users", &[("email", "pii")])];
        let mask = mask_table(&["pii"], &[]);
        let diags = check_classification_tags(&models, &mask, &[]);
        assert!(
            diags.is_empty(),
            "a tag resolved via [mask] should emit no W004, got: {diags:?}"
        );
    }

    #[test]
    fn w004_unresolved_tag_emits_diagnostic_with_helpful_text() {
        let models = vec![make_classified_model(
            "users",
            &[("audit_note", "audit_only")],
        )];
        // No mask entry for `audit_only`, and no allow-list entry.
        let mask = mask_table(&["pii"], &[]);
        let diags = check_classification_tags(&models, &mask, &[]);

        assert_eq!(diags.len(), 1, "expected exactly one W004, got: {diags:?}");
        let d = &diags[0];
        assert_eq!(&*d.code, "W004");
        assert_eq!(d.severity, crate::diagnostic::Severity::Warning);
        assert_eq!(d.model, "users");
        // The message must name the model/column/tag so it's actionable.
        let msg = d.message.as_ref();
        assert!(msg.contains("audit_only"), "message missing tag: {msg}");
        assert!(msg.contains("audit_note"), "message missing column: {msg}");
        // And the remedy must point at both escape hatches.
        let help = d.suggestion.as_deref().unwrap_or("");
        assert!(
            help.contains("[mask.audit_only]"),
            "suggestion missing mask hint: {help}"
        );
        assert!(
            help.contains("allow_unmasked"),
            "suggestion missing allow_unmasked hint: {help}"
        );
    }

    #[test]
    fn w004_allow_unmasked_suppresses_diagnostic() {
        let models = vec![make_classified_model(
            "users",
            &[("audit_note", "audit_only")],
        )];
        let mask = mask_table(&["pii"], &[]);
        let allow = vec!["audit_only".to_string()];
        let diags = check_classification_tags(&models, &mask, &allow);
        assert!(
            diags.is_empty(),
            "allow_unmasked should suppress W004 for listed tags, got: {diags:?}"
        );
    }

    #[test]
    fn w004_tag_resolved_only_via_env_override_is_resolved() {
        // `pii_high` only appears under `[mask.prod]` — the compile-time
        // check must treat it as resolved regardless of the active env.
        let models = vec![make_classified_model("users", &[("ssn", "pii_high")])];
        let mask = mask_table(&[], &[("prod", &["pii_high"])]);
        let diags = check_classification_tags(&models, &mask, &[]);
        assert!(
            diags.is_empty(),
            "tag present only in [mask.prod] should still resolve, got: {diags:?}"
        );
    }

    #[test]
    fn w004_emits_one_diagnostic_per_model_column_tag() {
        // Two models, each with a distinct unresolved tag. Expect two
        // W004s, each attributed to its owning model.
        let models = vec![
            make_classified_model("users", &[("nickname", "internal_only")]),
            make_classified_model("accounts", &[("audit_note", "audit_only")]),
        ];
        let mask = mask_table(&["pii"], &[]);
        let diags = check_classification_tags(&models, &mask, &[]);

        assert_eq!(
            diags.len(),
            2,
            "expected one W004 per (model, column, tag): {diags:?}"
        );
        let mut models_seen: Vec<&str> = diags.iter().map(|d| d.model.as_str()).collect();
        models_seen.sort();
        assert_eq!(models_seen, vec!["accounts", "users"]);
        for d in &diags {
            assert_eq!(&*d.code, "W004");
        }
    }

    // ----- W005: freshness-coverage soft-warn -----

    /// Build a `typed_models` map with a single entry. `check_freshness_coverage`
    /// keys columns by model name, mirroring `TypeCheckResult::typed_models`.
    fn typed_models_for(
        name: &str,
        cols: &[(&str, RockyType)],
    ) -> IndexMap<String, Vec<TypedColumn>> {
        let mut out = IndexMap::new();
        out.insert(
            name.to_string(),
            cols.iter()
                .map(|(c, ty)| typed_col(c, ty.clone(), false))
                .collect(),
        );
        out
    }

    #[test]
    fn w005_temporal_column_without_freshness_emits_diagnostic() {
        let models = vec![make_model("events", "SELECT 1")];
        let typed = typed_models_for(
            "events",
            &[("id", RockyType::Int64), ("event_ts", RockyType::Timestamp)],
        );

        let diags = check_freshness_coverage(&models, &typed, false);

        assert_eq!(diags.len(), 1, "expected exactly one W005, got: {diags:?}");
        let d = &diags[0];
        assert_eq!(&*d.code, "W005");
        assert_eq!(d.severity, crate::diagnostic::Severity::Warning);
        assert_eq!(d.model, "events");
        let msg = d.message.as_ref();
        assert!(msg.contains("event_ts"), "message missing column: {msg}");
        // The suggestion must name the public-facing field + a candidate column.
        let help = d.suggestion.as_deref().unwrap_or("");
        assert!(
            help.contains("warn_after"),
            "suggestion missing TTL hint: {help}"
        );
        assert!(
            help.contains("event_ts"),
            "suggestion missing candidate time_column: {help}"
        );
    }

    #[test]
    fn w005_no_temporal_column_emits_nothing() {
        let models = vec![make_model("dims", "SELECT 1")];
        let typed = typed_models_for(
            "dims",
            &[("id", RockyType::Int64), ("label", RockyType::String)],
        );

        let diags = check_freshness_coverage(&models, &typed, false);
        assert!(
            diags.is_empty(),
            "a model with no temporal column should emit no W005, got: {diags:?}"
        );
    }

    #[test]
    fn w005_model_freshness_block_suppresses_diagnostic() {
        let mut model = make_model("events", "SELECT 1");
        model.config.freshness = Some(rocky_core::models::ModelFreshnessConfig {
            declared_in_sidecar: true,
            ..rocky_core::models::ModelFreshnessConfig::levels(
                Some("1h"),
                None,
                Some("event_ts".to_string()),
            )
        });
        let models = vec![model];
        let typed = typed_models_for("events", &[("event_ts", RockyType::Timestamp)]);

        let diags = check_freshness_coverage(&models, &typed, false);
        assert!(
            diags.is_empty(),
            "a per-model [freshness] block should suppress W005, got: {diags:?}"
        );
    }

    #[test]
    fn w005_project_default_suppresses_diagnostic_globally() {
        let models = vec![make_model("events", "SELECT 1")];
        let typed = typed_models_for("events", &[("event_ts", RockyType::Timestamp)]);

        // `project_freshness_default = true` => every model inherits the
        // project-level TTL, so W005 stays silent.
        let diags = check_freshness_coverage(&models, &typed, true);
        assert!(
            diags.is_empty(),
            "a project-level [freshness] default should suppress all W005s, got: {diags:?}"
        );
    }

    // ----- E035: managed-Iceberg format_options -----

    fn make_iceberg_model(name: &str, options: rocky_ir::LakehouseOptions) -> Model {
        let mut m = make_model(name, "SELECT 1 AS id");
        m.config.format = Some(rocky_ir::LakehouseFormat::IcebergTable);
        m.config.format_options = Some(options);
        m
    }

    #[test]
    fn e035_partition_and_cluster_together_emits_error_naming_options() {
        let models = vec![make_iceberg_model(
            "fct_events",
            rocky_ir::LakehouseOptions {
                partition_by: vec!["event_date".into()],
                cluster_by: vec!["user_id".into()],
                ..Default::default()
            },
        )];
        let diags = check_lakehouse_format_options(&models);
        assert_eq!(diags.len(), 1, "expected one E035, got: {diags:?}");
        let d = &diags[0];
        assert_eq!(&*d.code, "E035");
        assert!(d.is_error());
        assert_eq!(d.model, "fct_events");
        let msg = d.message.as_ref();
        assert!(msg.contains("partition_by"), "names partition_by: {msg}");
        assert!(msg.contains("cluster_by"), "names cluster_by: {msg}");
        assert!(d.suggestion.is_some());
    }

    #[test]
    fn e035_write_format_property_emits_error_naming_key() {
        let models = vec![make_iceberg_model(
            "fct_events",
            rocky_ir::LakehouseOptions {
                table_properties: vec![("write.format.default".into(), "parquet".into())],
                ..Default::default()
            },
        )];
        let diags = check_lakehouse_format_options(&models);
        assert_eq!(diags.len(), 1);
        assert_eq!(&*diags[0].code, "E035");
        assert!(
            diags[0].message.contains("write.format.default"),
            "names the offending key: {}",
            diags[0].message
        );
    }

    #[test]
    fn e035_valid_iceberg_options_emit_nothing() {
        let models = vec![
            make_iceberg_model(
                "partitioned",
                rocky_ir::LakehouseOptions {
                    partition_by: vec!["event_date".into()],
                    table_properties: vec![("delta.enableChangeDataFeed".into(), "true".into())],
                    ..Default::default()
                },
            ),
            make_iceberg_model(
                "clustered",
                rocky_ir::LakehouseOptions {
                    cluster_by: vec!["user_id".into()],
                    ..Default::default()
                },
            ),
        ];
        let diags = check_lakehouse_format_options(&models);
        assert!(
            diags.is_empty(),
            "valid combos emit nothing, got: {diags:?}"
        );
    }

    #[test]
    fn e035_non_iceberg_and_formatless_models_skipped() {
        // Delta with partition+cluster+write.format is fine; a model with no
        // lakehouse format is skipped entirely.
        let mut delta = make_model("delta_m", "SELECT 1 AS id");
        delta.config.format = Some(rocky_ir::LakehouseFormat::DeltaTable);
        delta.config.format_options = Some(rocky_ir::LakehouseOptions {
            partition_by: vec!["region".into()],
            cluster_by: vec!["id".into()],
            table_properties: vec![("write.format.default".into(), "parquet".into())],
            ..Default::default()
        });
        let plain = make_model("plain_m", "SELECT 1 AS id");
        let diags = check_lakehouse_format_options(&[delta, plain]);
        assert!(diags.is_empty(), "got: {diags:?}");
    }

    /// Compile `models` with `sources` and return the typed columns and the
    /// diagnostics.
    fn compile_typed(
        models: &[(&str, &str)],
        sources: HashMap<String, Vec<TypedColumn>>,
    ) -> crate::compile::CompileResult {
        compile_typed_on(models, sources, OperandTarget::Unconfigured)
    }

    /// [`compile_typed`] for models that run on `target`.
    fn compile_typed_on(
        models: &[(&str, &str)],
        sources: HashMap<String, Vec<TypedColumn>>,
        target: OperandTarget,
    ) -> crate::compile::CompileResult {
        let models: Vec<Model> = models.iter().map(|(n, s)| make_model(n, s)).collect();
        let config = crate::compile::CompilerConfig {
            source_schemas: sources,
            target_dialects: TargetDialects::uniform(target),
            ..Default::default()
        };
        crate::compile::compile_preloaded_models(models, &config).expect("compile")
    }

    fn column<'a>(
        result: &'a crate::compile::CompileResult,
        model: &str,
        name: &str,
    ) -> &'a TypedColumn {
        result.type_check.typed_models[model]
            .iter()
            .find(|c| c.name == name)
            .unwrap_or_else(|| panic!("{model}.{name} missing"))
    }

    fn duckdb_target() -> OperandTarget {
        OperandTarget::Targets {
            dialects: vec![OperandDialect::DuckDb],
            unruled: vec![],
        }
    }

    fn division_sources() -> HashMap<String, Vec<TypedColumn>> {
        HashMap::from([(
            "raw.orders".to_string(),
            source_schema(&[
                ("cents", RockyType::Int32, false),
                ("qty", RockyType::Int64, false),
                (
                    "price",
                    RockyType::Decimal {
                        precision: 12,
                        scale: 2,
                    },
                    false,
                ),
                ("ratio", RockyType::Float32, false),
                ("weight", RockyType::Float64, false),
                ("status", RockyType::String, false),
                ("note", RockyType::String, true),
                ("blob", RockyType::Binary, false),
            ]),
        )])
    }

    /// DuckDB's `/` has one type per operand category (probed with `typeof`
    /// on the bundled DuckDB): DOUBLE with a DOUBLE, FLOAT with a FLOAT and no DOUBLE,
    /// DOUBLE over integers and decimals. Always nullable (#2295). The same
    /// SQL on an unconfigured or non-DuckDB target stays `Unknown`.
    #[test]
    fn duckdb_division_types_from_the_operand_categories() {
        let cases = [
            ("CAST(price AS DECIMAL(12, 2)) / 100", RockyType::Float64),
            ("cents / 100", RockyType::Float64),
            ("cents / qty", RockyType::Float64),
            ("price / price", RockyType::Float64),
            ("price / 1.5", RockyType::Float64),
            ("ratio / 2", RockyType::Float32),
            ("ratio / price", RockyType::Float32),
            ("ratio / ratio", RockyType::Float32),
            ("ratio / weight", RockyType::Float64),
            ("weight / cents", RockyType::Float64),
            ("(cents) / -(2)", RockyType::Float64),
            // `1e3` is a DOUBLE in DuckDB, so a FLOAT over it is not a FLOAT.
            ("ratio / 1e3", RockyType::Unknown),
            // 38 digits is a DECIMAL in DuckDB; 39 is a DOUBLE.
            (
                "ratio / 12345678901234567890123456789012345678",
                RockyType::Float32,
            ),
            (
                "ratio / 123456789012345678901234567890123456789",
                RockyType::Unknown,
            ),
            ("status / 2", RockyType::Unknown),
        ];
        for (expr, expected) in &cases {
            let sql = format!("SELECT {expr} AS v FROM raw.orders");
            let r = compile_typed_on(&[("m", &sql)], division_sources(), duckdb_target());
            let col = column(&r, "m", "v");
            assert_eq!(&col.data_type, expected, "{expr}");
            assert!(col.nullable, "{expr}: `/` is nullable");
            for other in [
                OperandTarget::Unconfigured,
                OperandTarget::Targets {
                    dialects: vec![OperandDialect::DuckDb, OperandDialect::Databricks],
                    unruled: vec![],
                },
                OperandTarget::Targets {
                    dialects: vec![OperandDialect::Postgres],
                    unruled: vec![],
                },
            ] {
                let r = compile_typed_on(&[("m", &sql)], division_sources(), other.clone());
                assert_eq!(
                    column(&r, "m", "v").data_type,
                    RockyType::Unknown,
                    "{expr} on {other:?}"
                );
            }
        }
    }

    /// Each `/` Rocky types exactly on DuckDB has that type on the bundled
    /// DuckDB, probed with `typeof`. A DuckDB upgrade that changes a cell
    /// fails here instead of turning a correct contract into a false `E011`.
    /// `SUM` of a `FLOAT` is a `DOUBLE` in DuckDB, so Rocky must not claim
    /// the `FLOAT` it infers for it.
    #[test]
    fn duckdb_division_types_match_the_bundled_duckdb() {
        let conn = duckdb::Connection::open_in_memory().unwrap();
        conn.execute_batch(
            "CREATE SCHEMA raw; CREATE TABLE raw.orders (cents INTEGER, qty BIGINT, \
             price DECIMAL(12, 2), ratio FLOAT, weight DOUBLE); \
             INSERT INTO raw.orders VALUES (1, 2, 3.50, 0.5, 0.25);",
        )
        .unwrap();
        // Rows Rocky must leave untyped; every other row must carry DuckDB's
        // own type, so no row passes by being `Unknown`.
        let untyped = [
            "ratio / 1e3",
            "ratio / 123456789012345678901234567890123456789",
        ];
        let exprs = [
            "ratio / .5",
            "ratio / 1.",
            "cents / 100",
            "cents / qty",
            "price / price",
            "price / 1.5",
            "CAST(price AS DECIMAL(12, 2)) / 100",
            "ratio / 2",
            "ratio / price",
            "ratio / ratio",
            "ratio / weight",
            "weight / cents",
            "(cents) / -(2)",
            "ratio / 1e3",
            "ratio / 12345678901234567890123456789012345678",
            "ratio / 123456789012345678901234567890123456789",
            "SUM(ratio) / 2",
            "SUM(ratio)",
            "SUM(cents) / 2",
            "MAX(ratio) / 2",
        ];
        for expr in exprs {
            let duck: String = conn
                .query_row(&format!("SELECT typeof({expr}) FROM raw.orders"), [], |r| {
                    r.get(0)
                })
                .unwrap();
            let (duck_type, duck_rocky) = match duck.as_str() {
                "DOUBLE" => ("Float64", RockyType::Float64),
                "FLOAT" => ("Float32", RockyType::Float32),
                other => panic!("{expr}: unmapped DuckDB type {other}"),
            };
            let sql = format!("SELECT {expr} AS v FROM raw.orders");
            let r = compile_typed_on(&[("m", &sql)], division_sources(), duckdb_target());
            let contract: crate::contracts::CompilerContract = toml::from_str(&format!(
                "[[columns]]\nname = \"v\"\ntype = \"{duck_type}\"\n"
            ))
            .unwrap();
            let diags = crate::contracts::validate_contract(
                "m",
                &r.type_check.typed_models["m"],
                &contract,
            );
            let rocky = &column(&r, "m", "v").data_type;
            assert!(
                diags.iter().all(|d| &*d.code != "E011"),
                "{expr}: DuckDB says {duck}, Rocky says {rocky:?}: {diags:?}"
            );
            if untyped.contains(&expr) {
                assert_eq!(rocky, &RockyType::Unknown, "{expr}");
            } else {
                assert_eq!(rocky, &duck_rocky, "{expr}: DuckDB says {duck}");
            }
        }
        // An operand read through a CTE or a derived table is exact only when
        // the expression that built it is: `1e3` is a DOUBLE in DuckDB, so
        // `ratio / k` is too, and Rocky leaves it untyped.
        for sql in [
            "WITH c AS (SELECT 1e3 AS k, ratio FROM raw.orders) SELECT ratio / k AS v FROM c",
            "SELECT d.ratio / d.k AS v FROM (SELECT 1e3 AS k, ratio FROM raw.orders) AS d",
        ] {
            let duck: String = conn
                .query_row(&format!("SELECT typeof(v) FROM ({sql})"), [], |r| r.get(0))
                .unwrap();
            assert_eq!(duck, "DOUBLE", "{sql}");
            let r = compile_typed_on(&[("m", sql)], division_sources(), duckdb_target());
            assert_eq!(column(&r, "m", "v").data_type, RockyType::Unknown, "{sql}");
        }
    }

    /// `SUM` over a `FLOAT` has the type every target warehouse gives:
    /// `Float64` on DuckDB and Databricks, `Float32` on PostgreSQL and Trino,
    /// `Unknown` when they disagree or a warehouse is not ruled.
    #[test]
    fn sum_of_a_float_follows_the_target_warehouses() {
        use OperandDialect as D;
        let sql = "SELECT SUM(ratio) AS v FROM raw.orders";
        let on = |dialects: Vec<D>| OperandTarget::Targets {
            dialects,
            unruled: vec![],
        };
        let cases = [
            (on(vec![D::DuckDb]), RockyType::Float64),
            (on(vec![D::DuckDb, D::Databricks]), RockyType::Float64),
            (on(vec![D::Postgres]), RockyType::Float32),
            (on(vec![D::Postgres, D::Trino]), RockyType::Float32),
            (on(vec![D::DuckDb, D::Postgres]), RockyType::Unknown),
            (on(vec![D::Snowflake]), RockyType::Unknown),
            (on(vec![D::DuckDb, D::Redshift]), RockyType::Unknown),
            (OperandTarget::Unconfigured, RockyType::Unknown),
        ];
        for (target, expected) in cases {
            let r = compile_typed_on(&[("m", sql)], division_sources(), target.clone());
            assert_eq!(column(&r, "m", "v").data_type, expected, "{target:?}");
        }
    }

    /// `AVG` over a `DATE` or `TIMESTAMP` and `SUM` over a `BOOLEAN` are not
    /// the numeric types Rocky used to claim: DuckDB returns `TIMESTAMP`,
    /// `TIMESTAMP` and `HUGEINT` (#2578). They are `Unknown`, so a contract
    /// on them is reported as not checked instead of wrongly passing or
    /// failing. A numeric input keeps its type.
    #[test]
    fn avg_and_sum_over_non_numeric_input_are_unknown() {
        let sources = HashMap::from([(
            "raw.t".to_string(),
            source_schema(&[
                ("ts", RockyType::Timestamp, false),
                ("tsn", RockyType::TimestampNtz, false),
                ("d", RockyType::Date, false),
                ("b", RockyType::Boolean, false),
                ("s", RockyType::String, false),
                ("n", RockyType::Int64, false),
                ("f", RockyType::Float64, false),
            ]),
        )]);
        let sql = "SELECT AVG(ts) AS avg_ts, AVG(tsn) AS avg_tsn, AVG(d) AS avg_d, \
                   AVG(b) AS avg_b, SUM(b) AS sum_b, SUM(s) AS sum_s, SUM(d) AS sum_d, \
                   AVG(n) AS avg_n, SUM(n) AS sum_n, SUM(f) AS sum_f, \
                   AVG(CAST(n AS INTERVAL)) AS avg_iv FROM raw.t";
        for target in [duckdb_target(), OperandTarget::Unconfigured] {
            let r = compile_typed_on(&[("m", sql)], sources.clone(), target.clone());
            for name in [
                "avg_ts", "avg_tsn", "avg_d", "avg_b", "sum_b", "sum_s", "sum_d",
            ] {
                assert_eq!(
                    column(&r, "m", name).data_type,
                    RockyType::Unknown,
                    "{name} on {target:?}"
                );
            }
            assert_eq!(column(&r, "m", "avg_n").data_type, RockyType::Float64);
            assert_eq!(
                column(&r, "m", "avg_iv").data_type,
                RockyType::Unknown,
                "AVG over a cast to an unmodelled type on {target:?}"
            );
            assert_eq!(column(&r, "m", "sum_n").data_type, RockyType::Int64);
            assert_eq!(column(&r, "m", "sum_f").data_type, RockyType::Float64);
        }
    }

    /// The DuckDB division type reaches a downstream aggregate, and a contract
    /// that declares the wrong type is refused instead of passing as `I003`.
    #[test]
    fn duckdb_division_type_flows_downstream_and_is_checked() {
        let r = compile_typed_on(
            &[
                (
                    "stg",
                    "SELECT CAST(cents AS DECIMAL(12, 2)) / 100 AS amount FROM raw.orders",
                ),
                ("agg", "SELECT SUM(s.amount) AS total FROM stg AS s"),
            ],
            division_sources(),
            duckdb_target(),
        );
        assert_eq!(column(&r, "stg", "amount").data_type, RockyType::Float64);
        assert_eq!(column(&r, "agg", "total").data_type, RockyType::Float64);
        let contract: crate::contracts::CompilerContract =
            toml::from_str("[[columns]]\nname = \"amount\"\ntype = \"Decimal\"\n").unwrap();
        let diags = crate::contracts::validate_contract(
            "stg",
            &r.type_check.typed_models["stg"],
            &contract,
        );
        assert!(
            diags.iter().any(|d| &*d.code == "E011"),
            "a Decimal contract over a DOUBLE column is refused: {diags:?}"
        );
    }

    /// `UPPER` / `LOWER` over an exact string column is a string, and non-null
    /// over a NOT NULL one (#2298). Over a binary, `Unknown`, or a nullable
    /// column the result keeps what is proven.
    #[test]
    fn case_change_of_a_string_is_an_exact_string() {
        for target in [OperandTarget::Unconfigured, duckdb_target()] {
            let r = compile_typed_on(
                &[
                    (
                        "stg",
                        "SELECT LOWER(status) AS lo, UPPER(o.status) AS up, \
                         LOWER(note) AS ln, UPPER(blob) AS ub, LOWER(mystery) AS lm \
                         FROM raw.orders AS o",
                    ),
                    ("agg", "SELECT MAX(s.lo) AS last_lo FROM stg AS s"),
                ],
                division_sources(),
                target.clone(),
            );
            let lo = column(&r, "stg", "lo");
            assert_eq!((&lo.data_type, lo.nullable), (&RockyType::String, false));
            let up = column(&r, "stg", "up");
            assert_eq!((&up.data_type, up.nullable), (&RockyType::String, false));
            let ln = column(&r, "stg", "ln");
            assert_eq!((&ln.data_type, ln.nullable), (&RockyType::String, true));
            assert_eq!(column(&r, "stg", "ub").data_type, RockyType::Unknown);
            assert_eq!(column(&r, "stg", "lm").data_type, RockyType::Unknown);
            let last = column(&r, "agg", "last_lo");
            assert_eq!((&last.data_type, last.nullable), (&RockyType::String, true));
        }
    }

    fn product_sources() -> HashMap<String, Vec<TypedColumn>> {
        HashMap::from([(
            "raw.products".to_string(),
            source_schema(&[
                ("product_id", RockyType::Int64, false),
                ("name", RockyType::String, true),
                ("qty", RockyType::Int32, true),
                (
                    "price",
                    RockyType::Decimal {
                        precision: 10,
                        scale: 2,
                    },
                    true,
                ),
            ]),
        )])
    }

    #[test]
    fn case_over_text_literals_is_text() {
        let result = compile_typed(
            &[(
                "stg_products",
                "SELECT product_id, name, price, \
                 CASE WHEN price < 20 THEN 'budget' WHEN price < 60 THEN 'standard' \
                 ELSE 'premium' END AS price_band FROM raw.products",
            )],
            product_sources(),
        );
        let band = column(&result, "stg_products", "price_band");
        assert_eq!(band.data_type, RockyType::String);
        assert!(!band.nullable, "every branch is a non-null literal");
        assert!(
            !result.diagnostics.iter().any(|d| &*d.code == "I002"),
            "{:?}",
            result.diagnostics
        );
    }

    /// The decimal algebra (ADR-TYPES §3) shapes expression inference, but
    /// only exact types reach a model's typed columns: arithmetic is never
    /// exact, and a `CASE` / `COALESCE` is exact only when its branches
    /// already agree. So the new rules move no typed column type; they move
    /// only the nullable bit of a cast over arithmetic (below).
    #[test]
    fn decimal_algebra_does_not_reach_typed_columns_through_arithmetic() {
        let d = |precision, scale| RockyType::Decimal { precision, scale };
        let sources = HashMap::from([(
            "raw.t".to_string(),
            source_schema(&[
                ("a", d(10, 2), false),
                ("b", d(10, 2), false),
                ("e", d(10, 0), false),
                ("f", d(10, 10), false),
                ("i", RockyType::Int32, false),
                ("x", RockyType::Float64, false),
            ]),
        )]);
        let result = compile_typed(
            &[(
                "m",
                "SELECT a * b AS product, a + b AS total, i + i AS ints, \
                 COALESCE(e, f) AS widened, COALESCE(a, b) AS agreed, \
                 CASE WHEN i > 0 THEN a ELSE NULL END AS a_or_null, \
                 CAST(x * a AS DOUBLE) AS float_cast, CAST(i + i AS INT) AS int_cast \
                 FROM raw.t",
            )],
            sources,
        );
        let ty = |name: &str| column(&result, "m", name).data_type.clone();
        assert_eq!(ty("product"), RockyType::Unknown);
        assert_eq!(ty("total"), RockyType::Unknown);
        assert_eq!(ty("ints"), RockyType::Unknown);
        assert_eq!(ty("widened"), RockyType::Unknown);
        assert_eq!(ty("agreed"), d(10, 2));
        assert_eq!(ty("a_or_null"), d(10, 2));
        assert!(column(&result, "m", "a_or_null").nullable);
        // The one place the algebra reaches a typed column: the nullable bit
        // of a cast over arithmetic, through `cast_can_fail`. `DOUBLE *
        // DECIMAL` is now `Float64` (it was `Unknown`), so a cast of it to
        // `DOUBLE` cannot fail and the column is non-null (it was nullable).
        // `INT + INT` is now `BIGINT`, so a cast of it to `INT` can fail.
        let float_cast = column(&result, "m", "float_cast");
        assert_eq!(
            (&float_cast.data_type, float_cast.nullable),
            (&RockyType::Float64, false)
        );
        assert!(column(&result, "m", "int_cast").nullable);
    }

    /// ADR-TYPES §1: a result over 38 digits is `(Unknown, true)`, because
    /// Databricks with ANSI mode off writes NULL for a decimal overflow. The
    /// nullable bit reaches a typed column through a non-null-preserving
    /// function: `CONCAT` is non-null only when every argument is, and a
    /// cast to `STRING` cannot fail. Before, `w * w` was non-null here, so
    /// the column was a non-null `STRING` that Databricks can write NULL to.
    #[test]
    fn decimal_overflow_past_the_cap_makes_a_typed_column_nullable() {
        let d = |precision, scale| RockyType::Decimal { precision, scale };
        let sources = HashMap::from([(
            "raw.t".to_string(),
            source_schema(&[("w", d(30, 0), false), ("z", d(30, 30), false)]),
        )]);
        let result = compile_typed(
            &[
                (
                    "m",
                    "SELECT CAST(CONCAT(w * w, 'x') AS STRING) AS product, \
                     CAST(CONCAT(w + z, 'x') AS STRING) AS mixed_sum, \
                     CAST(CONCAT(COALESCE(w, z), 'x') AS STRING) AS branches, \
                     CAST(CONCAT(w + w, 'x') AS STRING) AS within_cap \
                     FROM raw.t",
                ),
                (
                    "u",
                    "SELECT w AS c FROM raw.t UNION ALL SELECT z AS c FROM raw.t",
                ),
            ],
            sources,
        );
        for name in ["product", "mixed_sum", "branches"] {
            let col = column(&result, "m", name);
            assert_eq!(
                (&col.data_type, col.nullable),
                (&RockyType::String, true),
                "{name}"
            );
        }
        // Control: `w + w` is `DECIMAL(31,0)`, within the cap, so the column
        // stays non-null.
        let within_cap = column(&result, "m", "within_cap");
        assert_eq!(
            (&within_cap.data_type, within_cap.nullable),
            (&RockyType::String, false)
        );
        // A set operation casts both branches to one type, so it overflows
        // the same way.
        let union = column(&result, "u", "c");
        assert_eq!(
            (&union.data_type, union.nullable),
            (&RockyType::Unknown, true)
        );
    }

    /// The over-cap bit of a branch set does not depend on branch order,
    /// and no other branch hides it (ADR-TYPES §3, line 184). `w` with `z`
    /// needs 60 digits. The third branch is `m`, a non-null column Rocky
    /// cannot type; `s`, a `DECIMAL` of unknown precision; or `f`, a
    /// `DOUBLE`. Every order of `[w, z, third]` is nullable, for `UNION ALL`,
    /// a parenthesised `UNION ALL` and `COALESCE`. Before, a `UNION ALL` fold
    /// that met the third branch before `z` lost `w`'s digits, and a
    /// `COALESCE` with any of the three was never flagged.
    #[test]
    fn decimal_over_cap_is_order_independent_with_an_unknown_branch() {
        let d = |precision, scale| RockyType::Decimal { precision, scale };
        let schema = |with_z: bool| {
            let mut cols = vec![
                ("w", d(30, 0), false),
                ("m", RockyType::Unknown, false),
                ("s", RockyType::DecimalUnsized { scale: None }, false),
                ("f", RockyType::Float64, false),
            ];
            if with_z {
                cols.push(("z", d(30, 30), false));
            }
            HashMap::from([("raw.t".to_string(), source_schema(&cols))])
        };
        let mut models = Vec::new();
        for third in ["m", "s", "f"] {
            let permutations = [
                ["w", "z", third],
                ["w", third, "z"],
                ["z", "w", third],
                ["z", third, "w"],
                [third, "w", "z"],
                [third, "z", "w"],
            ];
            for (index, [a, b, c]) in permutations.iter().enumerate() {
                models.push((
                    format!("u_{third}{index}"),
                    format!(
                        "SELECT {a} AS c FROM raw.t UNION ALL SELECT {b} FROM raw.t \
                         UNION ALL SELECT {c} FROM raw.t"
                    ),
                ));
                // Parenthesised: the inner set operation keeps its branches.
                models.push((
                    format!("p_{third}{index}"),
                    format!(
                        "SELECT {a} AS c FROM raw.t UNION ALL \
                         (SELECT {b} FROM raw.t UNION ALL SELECT {c} FROM raw.t)"
                    ),
                ));
                models.push((
                    format!("k_{third}{index}"),
                    format!(
                        "SELECT CAST(CONCAT(COALESCE({a}, {b}, {c}), 'x') AS STRING) AS c \
                         FROM raw.t"
                    ),
                ));
            }
        }
        let model_refs: Vec<(&str, &str)> = models
            .iter()
            .map(|(name, sql)| (name.as_str(), sql.as_str()))
            .collect();
        let result = compile_typed(&model_refs, schema(true));
        for (name, sql) in &models {
            let col = column(&result, name, "c");
            assert!(col.nullable, "{name}: {sql}: {col:?}");
        }
        // Control: without `z` the set is within the cap, so no order makes
        // it nullable. The third branch is not first in `COALESCE`: a cast's
        // lineage edge reads the first column, and a cast from `Unknown` is
        // nullable on its own.
        let mut controls = Vec::new();
        for third in ["m", "s", "f"] {
            controls.push((
                format!("a_{third}"),
                format!(
                    "SELECT w AS c FROM raw.t UNION ALL SELECT {third} FROM raw.t \
                     UNION ALL SELECT w FROM raw.t"
                ),
            ));
            controls.push((
                format!("b_{third}"),
                format!(
                    "SELECT CAST(CONCAT(COALESCE(w, {third}, w), 'x') AS STRING) AS c FROM raw.t"
                ),
            ));
        }
        let control_refs: Vec<(&str, &str)> = controls
            .iter()
            .map(|(name, sql)| (name.as_str(), sql.as_str()))
            .collect();
        let result = compile_typed(&control_refs, schema(false));
        for (name, sql) in &controls {
            let col = column(&result, name, "c");
            assert!(!col.nullable, "{name}: {sql}: {col:?}");
        }
    }

    /// A set operation unifies all its branches at once with
    /// `common_supertype_of`. Before, it folded two at a time with
    /// `common_supertype`, an `Unknown` side or an incompatible pair giving
    /// `Unknown`. Within the cap both give the same type for every ordered
    /// triple of these types.
    #[test]
    fn set_operation_types_match_the_pairwise_fold_within_the_cap() {
        let d = |precision, scale| RockyType::Decimal { precision, scale };
        let columns = [
            ("i", RockyType::Int32),
            ("l", RockyType::Int64),
            ("d", d(10, 2)),
            ("e", d(5, 0)),
            ("s", RockyType::DecimalUnsized { scale: Some(2) }),
            ("g", RockyType::Float32),
            ("h", RockyType::Float64),
            ("b", RockyType::Boolean),
            ("n", RockyType::String),
            ("m", RockyType::Unknown),
        ];
        let cols: Vec<(&str, RockyType, bool)> = columns
            .iter()
            .map(|(name, ty)| (*name, ty.clone(), false))
            .collect();
        let sources = HashMap::from([("t".to_string(), source_schema(&cols))]);
        let base_fold = |types: [&RockyType; 3]| -> RockyType {
            types[1..].iter().fold(types[0].clone(), |acc, ty| {
                if acc == RockyType::Unknown || **ty == RockyType::Unknown {
                    RockyType::Unknown
                } else {
                    crate::types::common_supertype(&acc, ty)
                        .map_or(RockyType::Unknown, |sup| sup.ty)
                }
            })
        };
        let mut failures = Vec::new();
        let mut order_dependent = 0;
        for (a, ta) in &columns {
            for (b, tb) in &columns {
                for (c, tc) in &columns {
                    let sql = format!(
                        "SELECT {a} AS c FROM t UNION ALL SELECT {b} FROM t \
                         UNION ALL SELECT {c} FROM t"
                    );
                    let got = infer_select_types(&sql, &sources, "m").unwrap()[0]
                        .data_type
                        .clone();
                    // Where the old fold gave one type for every order, the
                    // type is unchanged. Where it depended on the order
                    // (`d e s`: two decimal scales, then an unsized scale),
                    // the set's answer is the one with no order.
                    let orders = [
                        [ta, tb, tc],
                        [ta, tc, tb],
                        [tb, ta, tc],
                        [tb, tc, ta],
                        [tc, ta, tb],
                        [tc, tb, ta],
                    ];
                    let mut base = orders.iter().map(|order| base_fold(*order));
                    let first = base.next().unwrap();
                    let want = if base.all(|other| other == first) {
                        first
                    } else {
                        order_dependent += 1;
                        common_supertype_of(&[ta.clone(), tb.clone(), tc.clone()]).ty
                    };
                    if got != want {
                        failures.push(format!("{a} {b} {c}: got {got:?}, want {want:?}"));
                    }
                }
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
        // The old fold depended on the order only for the six orders of
        // `d e s`.
        assert_eq!(order_dependent, 6);
    }

    /// `REAL op REAL` is now `DOUBLE` (ADR-TYPES §3: a float operand gives
    /// `Float64`), so a cast of it back to `REAL` can fail and the column is
    /// nullable. It was non-null when the product was `REAL`. `REAL` is
    /// `Float32` only on a known dialect, so this compiles for DuckDB.
    #[test]
    fn real_arithmetic_is_double_so_a_cast_back_to_real_is_nullable() {
        let sources = HashMap::from([(
            "raw.t".to_string(),
            source_schema(&[("r", RockyType::Float32, false)]),
        )]);
        let result = compile_typed_on(
            &[(
                "m",
                "SELECT CAST(r * r AS REAL) AS narrowed, CAST(r * r AS DOUBLE) AS kept FROM raw.t",
            )],
            sources,
            duckdb(),
        );
        let narrowed = column(&result, "m", "narrowed");
        assert_eq!(
            (&narrowed.data_type, narrowed.nullable),
            (&RockyType::Float32, true)
        );
        let kept = column(&result, "m", "kept");
        assert_eq!(
            (&kept.data_type, kept.nullable),
            (&RockyType::Float64, false)
        );
    }

    #[test]
    fn case_and_coalesce_type_only_when_branches_agree() {
        let result = compile_typed(
            &[(
                "m",
                "SELECT product_id, \
                 CASE WHEN qty > 1 THEN 'x' END AS no_else, \
                 COALESCE(product_id, 0) AS id_or_zero, \
                 COALESCE(name, 'unknown') AS name_or_default, \
                 COALESCE(qty, 0) AS qty_or_zero, \
                 COALESCE(price, 0) AS price_or_zero, \
                 COALESCE(product_id, 1.5) AS id_or_fraction, \
                 CASE WHEN qty > 1 THEN 1 ELSE 2 END AS literals_only, \
                 CASE WHEN qty > 1 THEN qty ELSE product_id END AS widened, \
                 CASE WHEN qty > 1 THEN name ELSE NULL END AS name_or_null \
                 FROM raw.products",
            )],
            product_sources(),
        );
        let ty = |name: &str| column(&result, "m", name).data_type.clone();
        let no_else = column(&result, "m", "no_else");
        assert_eq!(no_else.data_type, RockyType::String);
        assert!(no_else.nullable, "no ELSE yields NULL");
        assert_eq!(ty("id_or_zero"), RockyType::Int64);
        assert!(!column(&result, "m", "id_or_zero").nullable);
        assert_eq!(ty("name_or_default"), RockyType::String);
        assert_eq!(ty("name_or_null"), RockyType::String);
        // DuckDB types `COALESCE(INTEGER, 0)` INTEGER and
        // `COALESCE(DECIMAL(10,2), 0)` DECIMAL(10,2); Rocky would widen
        // both, so it claims no type.
        assert_eq!(ty("qty_or_zero"), RockyType::Unknown);
        assert_eq!(ty("price_or_zero"), RockyType::Unknown);
        // `1.5` is not an integer literal; numeric-literal-only and widening
        // branches have no exact type.
        assert_eq!(ty("id_or_fraction"), RockyType::Unknown);
        assert_eq!(ty("literals_only"), RockyType::Unknown);
        assert_eq!(ty("widened"), RockyType::Unknown);
    }

    #[test]
    fn a_cast_takes_its_target_with_or_without_a_known_input() {
        let sql = "SELECT o.id, \
                   CAST(o.qty * o.price AS DECIMAL(12, 2)) AS amount, \
                   CAST(o.id AS BIGINT) AS id_big, \
                   CAST(o.id AS DECIMAL) AS bare_decimal \
                   FROM raw.orders AS o";
        let known = HashMap::from([(
            "raw.orders".to_string(),
            source_schema(&[
                ("id", RockyType::Int32, false),
                ("qty", RockyType::Int32, false),
                (
                    "price",
                    RockyType::Decimal {
                        precision: 10,
                        scale: 2,
                    },
                    false,
                ),
            ]),
        )]);
        let result = compile_typed_on(&[("m", sql)], known.clone(), duckdb());
        assert_eq!(
            column(&result, "m", "amount").data_type,
            RockyType::Decimal {
                precision: 12,
                scale: 2
            }
        );
        assert_eq!(column(&result, "m", "id_big").data_type, RockyType::Int64);
        // A bare DECIMAL names no digits: a decimal that claims none
        // (#2398).
        assert_eq!(
            column(&result, "m", "bare_decimal").data_type,
            RockyType::DecimalUnsized { scale: None }
        );
        // With no known warehouse, BIGINT has no single width (#2333): a
        // known input does not change that.
        let result = compile_typed(&[("m", sql)], known);
        assert_eq!(column(&result, "m", "id_big").data_type, RockyType::Unknown);
        assert_eq!(
            column(&result, "m", "amount").data_type,
            RockyType::Decimal {
                precision: 12,
                scale: 2
            }
        );

        // No schema: the target is still the type, whatever the input is. The
        // nullable bit stays true, because an unknown input proves nothing.
        let result = compile_typed(&[("m", sql)], HashMap::new());
        assert_eq!(
            column(&result, "m", "amount").data_type,
            RockyType::Decimal {
                precision: 12,
                scale: 2
            }
        );
        // BIGINT is Decimal(38,0) on Snowflake: no target without an input.
        assert_eq!(column(&result, "m", "id_big").data_type, RockyType::Unknown);
        // A bare DECIMAL is a decimal on every warehouse (#2398).
        assert_eq!(
            column(&result, "m", "bare_decimal").data_type,
            RockyType::DecimalUnsized { scale: None }
        );
        assert!(column(&result, "m", "amount").nullable);
    }

    /// A `[[surrogate_key]]` column is in the schema of a `time_interval`
    /// model, but it cannot be the partition column (#3257).
    #[test]
    fn a_surrogate_key_as_the_time_column_raises_e020() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("m.toml"),
            "[[surrogate_key]]\nname = \"sk\"\ncolumns = [\"order_date\"]\n",
        )
        .unwrap();
        let mut model = make_model(
            "m",
            "SELECT CAST(order_date AS DATE) AS order_date FROM raw.orders \
             WHERE order_date >= @start_date AND order_date < @end_date",
        );
        model.file_path = dir.path().join("m.sql");
        model.config.strategy = StrategyConfig::TimeInterval {
            time_column: "sk".to_string(),
            granularity: TimeGrain::Day,
            lookback: 0,
            batch_size: NonZeroU32::new(1).unwrap(),
            first_partition: None,
        };
        let config = crate::compile::CompilerConfig::default();
        let result =
            crate::compile::compile_preloaded_models(vec![model], &config).expect("compile");
        // The key is in the schema, so only the refusal keeps it out.
        column(&result, "m", "sk");
        assert!(has_code(&result, "E020"), "{:?}", result.diagnostics);
    }

    /// A model `m` with a `[[surrogate_key]]` block per name in `keys`,
    /// compiled beside an upstream `up` that selects `id` and `sk`.
    fn keyed_compile(
        sql: &str,
        keys: &[&str],
        strategy: StrategyConfig,
    ) -> crate::compile::CompileResult {
        keyed_compile_on(
            Some(crate::operand_check::OperandDialect::DuckDb).into(),
            sql,
            keys,
            strategy,
        )
    }

    /// [`keyed_compile`] for a model that runs on `target`.
    fn keyed_compile_on(
        target: OperandTarget,
        sql: &str,
        keys: &[&str],
        strategy: StrategyConfig,
    ) -> crate::compile::CompileResult {
        keyed_compile_over(
            target,
            &[("up", "SELECT 1 AS id, 'a' AS sk")],
            sql,
            keys,
            strategy,
        )
    }

    /// [`keyed_compile_on`] with `upstreams` as the `(name, SQL)` models beside
    /// `m`. `m` depends on the last one.
    fn keyed_compile_over(
        target: OperandTarget,
        upstreams: &[(&str, &str)],
        sql: &str,
        keys: &[&str],
        strategy: StrategyConfig,
    ) -> crate::compile::CompileResult {
        let dir = tempfile::tempdir().unwrap();
        let sidecar: String = keys
            .iter()
            .map(|key| format!("[[surrogate_key]]\nname = \"{key}\"\ncolumns = [\"id\"]\n"))
            .collect();
        std::fs::write(dir.path().join("m.toml"), sidecar).unwrap();
        let mut models: Vec<_> = upstreams
            .iter()
            .enumerate()
            .map(|(index, (name, sql))| {
                let mut up = make_model(name, sql);
                if index > 0 {
                    up.config.depends_on = vec![upstreams[index - 1].0.to_string()];
                }
                up
            })
            .collect();
        let mut model = make_model("m", sql);
        model.file_path = dir.path().join("m.sql");
        model.config.strategy = strategy;
        model.config.depends_on = upstreams
            .last()
            .map(|(name, _)| vec![(*name).to_string()])
            .unwrap_or_default();
        models.push(model);
        let config = crate::compile::CompilerConfig {
            target_dialects: TargetDialects::uniform(target),
            ..Default::default()
        };
        crate::compile::compile_preloaded_models(models, &config).expect("compile")
    }

    fn e075(result: &crate::compile::CompileResult) -> Vec<String> {
        result
            .diagnostics
            .iter()
            .filter(|d| &*d.code == "E075")
            .map(|d| d.message.to_string())
            .collect()
    }

    /// #3259: a key name that repeats a selected column, spelled out or
    /// expanded by a star, is refused. So is a repeated key.
    #[test]
    fn a_surrogate_key_named_like_a_selected_column_raises_e075() {
        for (sql, keys) in [
            ("SELECT id, md5('x') AS sk FROM up", &["sk"][..]),
            ("SELECT id, sk FROM up", &["SK"][..]),
            ("SELECT * FROM up", &["sk"][..]),
            ("SELECT id FROM up", &["sk", "SK"][..]),
        ] {
            let result = keyed_compile(sql, keys, StrategyConfig::FullRefresh);
            let found = e075(&result);
            assert_eq!(found.len(), 1, "{sql} {keys:?}: {:?}", result.diagnostics);
            assert!(result.has_errors);
        }
        let result = keyed_compile(
            "SELECT id AS order_date FROM up",
            &["ORDER_DATE"],
            StrategyConfig::FullRefresh,
        );
        let found = e075(&result);
        assert!(found[0].contains("'ORDER_DATE'"), "{found:?}");
        assert!(found[0].contains("'order_date'"), "{found:?}");
    }

    /// #3262: a column a star expands to keeps its quoting, so a warehouse
    /// that keeps quoted case checks it like a selected column.
    #[test]
    fn a_surrogate_key_named_like_a_star_column_follows_its_quoting() {
        use crate::operand_check::OperandDialect::{Postgres, Redshift, Snowflake, SqlServer};

        // (upstream column, key, warehouse, E075 count)
        for (column, key, dialect, expected) in [
            ("sk", "SK", Some(Snowflake), 1),
            (r#""SK""#, "sk", Some(Snowflake), 1),
            (r#""sk""#, "sk", Some(Snowflake), 0),
            ("SK", "sk", Some(Postgres), 1),
            (r#""sk""#, "SK", Some(Postgres), 1),
            (r#""SK""#, "sk", Some(Postgres), 0),
            ("sk", "SK", Some(Redshift), 1),
            (r#""SK""#, "sk", Some(Redshift), 0),
            ("sk", "SK", Some(SqlServer), 1),
            (r#""sk""#, "sk", Some(SqlServer), 0),
            ("sk", "sk", None, 1),
            (r#""sk""#, "sk", None, 0),
        ] {
            let up = format!("SELECT 1 AS id, 'a' AS {column}");
            // Directly, and through a second star.
            for upstreams in [
                &[("up", up.as_str())][..],
                &[("up", up.as_str()), ("mid", "SELECT * FROM up")][..],
            ] {
                let from = upstreams[upstreams.len() - 1].0;
                let result = keyed_compile_over(
                    dialect.into(),
                    upstreams,
                    &format!("SELECT * FROM {from}"),
                    &[key],
                    StrategyConfig::FullRefresh,
                );
                assert_eq!(
                    e075(&result).len(),
                    expected,
                    "{column} {key} {dialect:?} {from}: {:?}",
                    result.diagnostics
                );
            }
        }
    }

    #[test]
    fn a_surrogate_key_with_its_own_name_or_on_an_ephemeral_model_is_accepted() {
        for (sql, keys, strategy) in [
            (
                "SELECT id, sk FROM up",
                &["row_key"][..],
                StrategyConfig::FullRefresh,
            ),
            (
                "SELECT * FROM up",
                &["row_key", "other"][..],
                StrategyConfig::FullRefresh,
            ),
            (
                "SELECT id, sk FROM up",
                &["sk"][..],
                StrategyConfig::Ephemeral,
            ),
        ] {
            let result = keyed_compile(sql, keys, strategy);
            assert!(
                e075(&result).is_empty(),
                "{sql} {keys:?}: {:?}",
                result.diagnostics
            );
        }
    }

    /// The time column is in the SELECT, so the refusal is `E075`, not the
    /// `E020` that says it is not.
    #[test]
    fn a_surrogate_key_named_like_a_selected_time_column_raises_e075_not_e020() {
        for sql in [
            "SELECT CAST(id AS DATE) AS sk FROM up WHERE sk >= @start_date AND sk < @end_date",
            "SELECT * FROM up WHERE sk >= @start_date AND sk < @end_date",
        ] {
            let result = keyed_compile(
                sql,
                &["sk"],
                StrategyConfig::TimeInterval {
                    time_column: "sk".to_string(),
                    granularity: TimeGrain::Day,
                    lookback: 0,
                    batch_size: NonZeroU32::new(1).unwrap(),
                    first_partition: None,
                },
            );
            assert_eq!(e075(&result).len(), 1, "{sql}: {:?}", result.diagnostics);
            assert!(
                !has_code(&result, "E020"),
                "{sql}: {:?}",
                result.diagnostics
            );
        }
    }

    /// A `time_column` that a target can read as a key is refused: `E020`
    /// stays wherever `E075` does not fire, so the partition filter never
    /// reads the hash unreported. The filter writes the name unquoted, so case
    /// matters only on ClickHouse.
    #[test]
    fn a_time_column_that_names_a_surrogate_key_is_refused_on_every_target() {
        use crate::operand_check::OperandDialect as D;
        let clickhouse = OperandTarget::Targets {
            dialects: Vec::new(),
            unruled: vec!["clickhouse".to_string()],
        };
        let mut targets: Vec<OperandTarget> = [
            D::DuckDb,
            D::Databricks,
            D::BigQuery,
            D::Trino,
            D::Snowflake,
            D::Postgres,
            D::Redshift,
            D::SqlServer,
        ]
        .into_iter()
        .map(|dialect| Some(dialect).into())
        .collect();
        targets.push(OperandTarget::Unconfigured);
        targets.push(clickhouse.clone());
        for (select, time_column, keys) in [
            ("*", "sk", &["sk"][..]),
            ("id, sk AS \"SK\"", "SK", &["SK"][..]),
            ("id, sk AS \"sk\"", "sk", &["sk"][..]),
            ("id, sk", "sk", &["sk"][..]),
            // The second key repeats the first, not a selected column.
            ("id", "sk", &["sk", "sk"][..]),
            // The key and the time column differ by case.
            ("*", "sk", &["SK"][..]),
            ("id, sk AS \"SK\"", "SK", &["sk"][..]),
            ("id, sk AS \"sk\"", "sk", &["SK"][..]),
            ("id, sk", "sk", &["SK"][..]),
        ] {
            let sql = format!("SELECT {select} FROM up WHERE sk >= @start_date AND sk < @end_date");
            for target in &targets {
                let result = keyed_compile_on(
                    target.clone(),
                    &sql,
                    keys,
                    StrategyConfig::TimeInterval {
                        time_column: time_column.to_string(),
                        granularity: TimeGrain::Day,
                        lookback: 0,
                        batch_size: NonZeroU32::new(1).unwrap(),
                        first_partition: None,
                    },
                );
                // `E075` against a column replaces `E020`; otherwise `E020`.
                // On ClickHouse a key in another case is another column.
                let against_column = e075(&result)
                    .iter()
                    .any(|message| message.contains("the selected column"));
                let two_columns = *target == clickhouse && keys[0] != time_column;
                assert_eq!(
                    has_code(&result, "E020"),
                    !against_column && !two_columns,
                    "{target:?} {sql} {time_column} {keys:?}: {:?}",
                    result.diagnostics
                );
                assert!(!(two_columns && against_column), "{sql} {keys:?}");
            }
        }
    }

    /// The `E020` advice names the key block as its sidecar spells it, not as
    /// the `time_column` does.
    #[test]
    fn the_e020_for_a_key_in_another_case_names_the_key_block() {
        let result = keyed_compile_on(
            Some(crate::operand_check::OperandDialect::Postgres).into(),
            "SELECT id, sk AS \"SK\" FROM up WHERE sk >= @start_date AND sk < @end_date",
            &["sk"],
            StrategyConfig::TimeInterval {
                time_column: "SK".to_string(),
                granularity: TimeGrain::Day,
                lookback: 0,
                batch_size: NonZeroU32::new(1).unwrap(),
                first_partition: None,
            },
        );
        let e020 = result
            .diagnostics
            .iter()
            .find(|d| &*d.code == "E020")
            .expect("E020");
        assert!(e020.message.contains("time_column 'SK'"), "{e020:?}");
        assert!(
            e020.suggestion.as_deref().unwrap().contains("block 'sk'"),
            "{e020:?}"
        );
    }

    /// Why `E022` is withheld for a cast over an unknown input: the cast gives
    /// the column its type, but the nullable bit is only a guess about an
    /// input Rocky knows nothing of. Refusing the model on that guess is the
    /// false positive the old "leave it Unknown" rule existed to avoid.
    fn time_interval_compile(
        sql: &str,
        sources: HashMap<String, Vec<TypedColumn>>,
    ) -> crate::compile::CompileResult {
        let mut model = make_model("m", sql);
        model.config.strategy = StrategyConfig::TimeInterval {
            time_column: "order_date".to_string(),
            granularity: TimeGrain::Day,
            lookback: 0,
            batch_size: NonZeroU32::new(1).unwrap(),
            first_partition: None,
        };
        let config = crate::compile::CompilerConfig {
            source_schemas: sources,
            ..Default::default()
        };
        crate::compile::compile_preloaded_models(vec![model], &config).expect("compile")
    }

    fn has_code(result: &crate::compile::CompileResult, code: &str) -> bool {
        result.diagnostics.iter().any(|d| &*d.code == code)
    }

    #[test]
    fn a_typed_cast_over_an_unknown_input_does_not_raise_e022() {
        let sql = "SELECT CAST(order_date AS DATE) AS order_date FROM raw.orders \
                   WHERE order_date >= @start_date AND order_date < @end_date";
        let result = time_interval_compile(sql, HashMap::new());
        let col = column(&result, "m", "order_date");
        assert_eq!(col.data_type, RockyType::Date);
        assert!(col.nullable);
        assert!(!has_code(&result, "E022"), "{:?}", result.diagnostics);
    }

    #[test]
    fn a_cast_of_a_literal_time_column_does_not_raise_e022() {
        // The cast has no source column, so lineage has no edge to prove its
        // nullable bit (a cast over an unknown input is nullable by default).
        let sql = "SELECT CAST('2024-01-01' AS DATE) AS order_date FROM raw.orders \
                   WHERE order_date >= @start_date AND order_date < @end_date";
        let result = time_interval_compile(sql, HashMap::new());
        assert_eq!(
            column(&result, "m", "order_date").data_type,
            RockyType::Date
        );
        assert!(!has_code(&result, "E022"), "{:?}", result.diagnostics);
    }

    /// The trace reaches an upstream project model's column that has no edge
    /// of its own, so the nullable bit is a guess in `up` as well.
    #[test]
    fn a_time_column_cast_over_an_edgeless_upstream_column_does_not_raise_e022() {
        let up = make_model(
            "up",
            "SELECT CAST('2024-01-01' AS DATE) AS d FROM raw.orders",
        );
        let mut down = make_model(
            "down",
            "SELECT CAST(d AS DATE) AS d FROM up WHERE d >= @start_date AND d < @end_date",
        );
        down.config.strategy = StrategyConfig::TimeInterval {
            time_column: "d".to_string(),
            granularity: TimeGrain::Day,
            lookback: 0,
            batch_size: NonZeroU32::new(1).unwrap(),
            first_partition: None,
        };
        let config = crate::compile::CompilerConfig::default();
        let result =
            crate::compile::compile_preloaded_models(vec![up, down], &config).expect("compile");
        assert_eq!(column(&result, "down", "d").data_type, RockyType::Date);
        assert!(!has_code(&result, "E022"), "{:?}", result.diagnostics);
    }

    #[test]
    fn a_nullable_known_input_still_raises_e022() {
        let sql = "SELECT CAST(order_date AS DATE) AS order_date FROM raw.orders \
                   WHERE order_date >= @start_date AND order_date < @end_date";
        let sources = HashMap::from([(
            "raw.orders".to_string(),
            source_schema(&[("order_date", RockyType::Date, true)]),
        )]);
        let result = time_interval_compile(sql, sources);
        assert!(has_code(&result, "E022"), "{:?}", result.diagnostics);
    }

    /// `raw.orders` with a nullable `order_date`, a NOT NULL `fallback_date`,
    /// a nullable `other_date` and a NOT NULL `ts`, all known.
    fn orders_with_dates() -> HashMap<String, Vec<TypedColumn>> {
        HashMap::from([(
            "raw.orders".to_string(),
            source_schema(&[
                ("order_date", RockyType::Date, true),
                ("fallback_date", RockyType::Date, false),
                ("other_date", RockyType::Date, true),
                ("ts", RockyType::Timestamp, false),
            ]),
        )])
    }

    /// End to end through `compile`: an `IFNULL` / `NVL` time column is a
    /// typed DATE, non-null with a NOT NULL fallback (no `E022`) and
    /// nullable with a nullable one (`E022`).
    #[test]
    fn ifnull_and_nvl_time_columns_compile_like_coalesce() {
        for func in ["COALESCE", "IFNULL", "NVL"] {
            let non_null = format!(
                "SELECT {func}(order_date, fallback_date) AS order_date FROM raw.orders \
                 WHERE ts >= @start_date AND ts < @end_date"
            );
            let result = time_interval_compile(&non_null, orders_with_dates());
            let col = column(&result, "m", "order_date");
            assert_eq!(col.data_type, RockyType::Date, "{non_null}");
            assert!(!col.nullable, "{non_null}");
            assert!(
                !has_code(&result, "E022"),
                "{non_null}: {:?}",
                result.diagnostics
            );

            let nullable = format!(
                "SELECT {func}(order_date, other_date) AS order_date FROM raw.orders \
                 WHERE ts >= @start_date AND ts < @end_date"
            );
            let result = time_interval_compile(&nullable, orders_with_dates());
            let col = column(&result, "m", "order_date");
            assert_eq!(col.data_type, RockyType::Date, "{nullable}");
            assert!(col.nullable, "{nullable}");
            assert!(
                has_code(&result, "E022"),
                "{nullable}: {:?}",
                result.diagnostics
            );
        }
    }

    /// The `E022` help names only remedies that clear it. A comparison on
    /// the bare column in the model's own WHERE and a `COALESCE` with a NOT
    /// NULL value do. `WHERE order_date IS NOT NULL` and a filter in an
    /// upstream model do not, so the help must not offer them.
    #[test]
    fn e022_help_names_only_remedies_that_clear_it() {
        let e022 = |result: &crate::compile::CompileResult| {
            result
                .diagnostics
                .iter()
                .find(|d| &*d.code == "E022")
                .cloned()
        };
        // Remedies the help names.
        for sql in [
            "SELECT order_date FROM raw.orders \
             WHERE order_date >= @start_date AND order_date < @end_date",
            "SELECT COALESCE(order_date, fallback_date) AS order_date FROM raw.orders \
             WHERE ts >= @start_date AND ts < @end_date",
            "SELECT fallback_date AS order_date FROM raw.orders \
             WHERE ts >= @start_date AND ts < @end_date",
        ] {
            let result = time_interval_compile(sql, orders_with_dates());
            assert!(e022(&result).is_none(), "{sql}: {:?}", result.diagnostics);
        }
        // Not remedies: `BETWEEN`, `OR`, a WHERE that spells the column
        // without the SELECT's qualifier, and ROLLUP.
        for sql in [
            "SELECT o.order_date FROM raw.orders AS o \
             WHERE order_date >= @start_date AND order_date < @end_date",
            "SELECT order_date, COUNT(*) AS n FROM raw.orders \
             WHERE order_date >= @start_date AND order_date < @end_date \
             GROUP BY ROLLUP(order_date)",
            "SELECT order_date FROM raw.orders \
             WHERE order_date BETWEEN @start_date AND @end_date",
            "SELECT order_date FROM raw.orders \
             WHERE (order_date >= @start_date OR ts >= @start_date) AND ts < @end_date",
        ] {
            let result = time_interval_compile(sql, orders_with_dates());
            assert!(e022(&result).is_some(), "{sql}: {:?}", result.diagnostics);
        }
        // A NOT NULL column of another type: the supertype is lost, so E022
        // is skipped for want of a type, not because non-null is proven.
        // The help asks for the same type.
        let sql = "SELECT COALESCE(order_date, ts) AS order_date FROM raw.orders \
                   WHERE ts >= @start_date AND ts < @end_date";
        let result = time_interval_compile(sql, orders_with_dates());
        assert_eq!(
            column(&result, "m", "order_date").data_type,
            RockyType::Unknown,
            "{sql}"
        );
        // Not remedies: `IS NOT NULL` in this model's WHERE.
        let sql = "SELECT order_date FROM raw.orders \
                   WHERE order_date IS NOT NULL AND ts >= @start_date AND ts < @end_date";
        let result = time_interval_compile(sql, orders_with_dates());
        let help = e022(&result)
            .and_then(|d| d.suggestion)
            .expect("E022 carries a suggestion");
        // Not remedies: a filter in an upstream model.
        let up = make_model(
            "up",
            "SELECT order_date, ts FROM raw.orders WHERE order_date IS NOT NULL \
             AND order_date > DATE '1900-01-01'",
        );
        let mut down = make_model(
            "down",
            "SELECT order_date FROM up WHERE ts >= @start_date AND ts < @end_date",
        );
        down.config.strategy = StrategyConfig::TimeInterval {
            time_column: "order_date".to_string(),
            granularity: TimeGrain::Day,
            lookback: 0,
            batch_size: NonZeroU32::new(1).unwrap(),
            first_partition: None,
        };
        let config = crate::compile::CompilerConfig {
            source_schemas: orders_with_dates(),
            ..Default::default()
        };
        let result =
            crate::compile::compile_preloaded_models(vec![up, down], &config).expect("compile");
        assert!(
            result
                .diagnostics
                .iter()
                .any(|d| &*d.code == "E022" && d.model == "down"),
            "{:?}",
            result.diagnostics
        );
        for remedy in [
            "`WHERE order_date >= @start_date AND order_date < @end_date`",
            "select it as a bare column",
            "exactly as in the SELECT, with the same qualifier",
            "`BETWEEN` and `OR` do not count",
            "GROUP BY ROLLUP, CUBE or GROUPING SETS",
            "`COALESCE(order_date, other_col)`",
            "COALESCE it with a NOT NULL column of the same type",
            "NOT NULL as Rocky knows it (declared or inferred)",
            "NOT NULL in a source schema",
            "A filter in an upstream model, or `WHERE order_date IS NOT NULL`, does not help",
        ] {
            assert!(help.contains(remedy), "{remedy}: {help}");
        }
        assert!(!help.contains("filter out NULLs"), "{help}");
        // A cast literal (`CAST('1970-01-01' AS DATE)`) can fail, so
        // inference keeps it nullable and it does not clear E022: the help
        // must not offer it.
        assert!(!help.contains("CAST("), "{help}");
    }

    #[test]
    fn date_arithmetic_is_unknown() {
        let sources = HashMap::from([(
            "raw.orders".to_string(),
            source_schema(&[
                ("first_order", RockyType::Date, false),
                ("last_order", RockyType::Date, false),
                ("n", RockyType::Int64, false),
            ]),
        )]);
        let columns = infer_select_types(
            "SELECT last_order - first_order AS span, last_order - 5 AS earlier, \
             first_order + n AS later, missing + 1 AS unknown_plus, n + 1 AS next_n \
             FROM raw.orders",
            &sources,
            "m",
        )
        .unwrap();
        let ty = |name: &str| {
            columns
                .iter()
                .find(|c| c.name == name)
                .map(|c| c.data_type.clone())
                .unwrap()
        };
        for name in ["span", "earlier", "later", "unknown_plus"] {
            assert_eq!(ty(name), RockyType::Unknown, "{name}");
        }
        assert_eq!(ty("next_n"), RockyType::Int64);
    }

    #[test]
    fn a_qualified_read_of_an_upstream_target_types_from_that_model() {
        let sources = HashMap::from([(
            "raw.orders".to_string(),
            source_schema(&[
                ("customer_id", RockyType::Int64, false),
                ("amount", RockyType::Float64, true),
            ]),
        )]);
        let ltv = make_model(
            "customer_ltv",
            "SELECT customer_id, SUM(amount) AS lifetime_value, COUNT(*) AS order_count \
             FROM raw.orders GROUP BY customer_id",
        );
        // Ephemeral, reads its upstream by the physical name it writes, and
        // declares the dependency.
        let mut active = make_model(
            "int_active",
            "SELECT customer_id, lifetime_value, order_count \
             FROM warehouse.silver.customer_ltv WHERE order_count > 0",
        );
        active.config.depends_on = vec!["customer_ltv".to_string()];
        active.config.strategy = StrategyConfig::Ephemeral;
        let top = make_model(
            "top",
            "WITH ranked AS (SELECT customer_id, lifetime_value AS ltv, order_count \
             FROM int_active) SELECT customer_id, ltv, order_count FROM ranked",
        );
        // Same read, but no dependency on the model: the name may be any
        // physical table, so nothing binds.
        let stray = make_model(
            "stray",
            "SELECT customer_id FROM warehouse.silver.customer_ltv",
        );
        let models = vec![ltv, active, top, stray];
        let config = crate::compile::CompilerConfig {
            source_schemas: sources,
            ..Default::default()
        };
        let result = crate::compile::compile_preloaded_models(models, &config).expect("compile");
        for model in ["int_active", "top"] {
            let ty = |name: &str| column(&result, model, name).data_type.clone();
            assert_eq!(ty("customer_id"), RockyType::Int64, "{model}");
            assert_eq!(ty("order_count"), RockyType::Int64, "{model}");
        }
        assert_eq!(column(&result, "top", "ltv").data_type, RockyType::Float64);
        assert_eq!(
            column(&result, "stray", "customer_id").data_type,
            RockyType::Unknown
        );
    }

    /// An upstream whose output names are fixed by aliases over expressions.
    const ORDER_LINES: &str = "SELECT o.order_id, o.customer_id, o.status, o.order_date, \
                               CAST(o.quantity * o.price AS DECIMAL(12, 2)) AS amount \
                               FROM raw.orders AS o";

    #[test]
    fn known_missing_upstream_column_is_refused_in_every_clause() {
        for sql in [
            "SELECT order_id FROM order_lines WHERE stats = 'completed'",
            "SELECT l.order_id FROM order_lines AS l WHERE l.stats = 'completed'",
            "SELECT a.order_id FROM order_lines AS a JOIN order_lines AS b ON a.order_id = b.ordr_id",
            "SELECT customer_id, COUNT(*) AS n FROM order_lines GROUP BY customer_id, stats",
            "SELECT customer_id FROM order_lines GROUP BY customer_id HAVING MAX(amout) > 0",
            "SELECT CASE WHEN stats = 'x' THEN 1 END AS flag FROM order_lines",
            "SELECT UPPER(stats) AS s FROM order_lines",
            "SELECT order_id FROM order_lines WHERE stats IN ('a', 'b')",
            "SELECT order_id FROM order_lines WHERE order_id IN (SELECT order_id FROM order_lines WHERE stats = 'x')",
            "WITH c AS (SELECT order_id, stats FROM order_lines) SELECT order_id FROM c",
        ] {
            let mut consumer = make_model("consumer", sql);
            consumer.config.depends_on = vec!["order_lines".to_string()];
            let result = compile_typechecks(vec![make_model("order_lines", ORDER_LINES), consumer]);
            let found = e039_diagnostics(&result);
            assert_eq!(found.len(), 1, "`{sql}`: {:?}", result.diagnostics);
            assert!(found[0].message.contains("'order_lines'"), "{:?}", found[0]);
            assert!(found[0].is_error());
        }
    }

    #[test]
    fn known_missing_column_of_a_case_aliased_upstream_is_refused() {
        // The upstream projects an aliased CASE (what a `.rocky` derive
        // lowers to) and drops `category`; the reader still reads it.
        let result = compile_typechecks(vec![
            make_model(
                "products",
                "SELECT product_id, name, price, \
                 CASE WHEN price < 20 THEN 'budget' ELSE 'premium' END AS price_band \
                 FROM raw.products",
            ),
            make_model("order_lines", ORDER_LINES),
            make_model(
                "lines",
                "SELECT o.order_id, p.category FROM order_lines AS o \
                 JOIN products AS p ON o.order_id = p.product_id",
            ),
        ]);
        let found = e039_diagnostics(&result);
        assert_eq!(found.len(), 1, "{:?}", result.diagnostics);
        assert!(found[0].message.contains("'category'"));
        assert!(found[0].message.contains("'products'"));
    }

    #[test]
    fn known_missing_upstream_controls_stay_clean() {
        for sql in [
            // Every column exists.
            "SELECT order_id, status, amount FROM order_lines WHERE status = 'completed' \
             AND order_id >= '1'",
            // A SELECT alias reused later in the projection (DuckDB lateral alias).
            "SELECT customer_id, MIN(order_date) AS first_order, MAX(order_date) AS last_order, \
             last_order - first_order AS span_days FROM order_lines GROUP BY customer_id",
            // ORDER BY an output alias.
            "SELECT order_id AS id FROM order_lines ORDER BY id",
            // A correlated subquery reading the outer relation.
            "SELECT c.customer_id, (SELECT COUNT(*) FROM order_lines AS so \
             WHERE so.customer_id = c.customer_id) AS n FROM raw.customers AS c",
            // A join with a relation Rocky cannot enumerate: unqualified names
            // may come from it.
            "SELECT tier FROM order_lines JOIN raw.customers USING (customer_id)",
            // A CTE that shadows the model's name.
            "WITH order_lines AS (SELECT 1 AS stats) SELECT stats FROM order_lines",
            // A derived table with its own columns.
            "SELECT d.stats FROM (SELECT status AS stats FROM order_lines) AS d",
            // A lambda parameter is not a column.
            "SELECT list_transform([1], x -> x + 1) AS l FROM order_lines",
            // A qualified read of the target is not checked (`rocky run
            // --defer` keeps such a read local).
            "SELECT order_id FROM warehouse.silver.order_lines WHERE stats = 'x'",
            "SELECT order_id FROM silver.order_lines WHERE stats = 'x'",
        ] {
            let mut consumer = make_model("consumer", sql);
            consumer.config.depends_on = vec!["order_lines".to_string()];
            let result = compile_typechecks(vec![make_model("order_lines", ORDER_LINES), consumer]);
            assert!(
                e039_diagnostics(&result).is_empty(),
                "`{sql}`: {:?}",
                result.diagnostics
            );
        }
    }

    #[test]
    fn a_bare_read_binds_only_to_the_model_that_writes_that_table() {
        // `order_lines` writes `silver.order_lines_v2`: a bare `order_lines`
        // reaches some other table, so nothing is provable about it.
        let mut renamed = make_model("order_lines", ORDER_LINES);
        renamed.config.target.table = "order_lines_v2".to_string();
        let mut reader = make_model("consumer", "SELECT stats FROM order_lines");
        reader.config.depends_on = vec!["order_lines".to_string()];
        let result = compile_typechecks(vec![renamed, reader]);
        assert!(
            e039_diagnostics(&result).is_empty(),
            "{:?}",
            result.diagnostics
        );
        // The same reader with the default target is refused.
        let mut reader = make_model("consumer", "SELECT stats FROM order_lines");
        reader.config.depends_on = vec!["order_lines".to_string()];
        let result = compile_typechecks(vec![make_model("order_lines", ORDER_LINES), reader]);
        assert_eq!(
            e039_diagnostics(&result).len(),
            1,
            "{:?}",
            result.diagnostics
        );
    }

    #[test]
    fn an_upstream_with_an_expanding_or_unaliased_expression_proves_nothing() {
        for upstream in [
            "SELECT order_id, unnest(items) AS item FROM raw.orders",
            "SELECT order_id, amount * 2 FROM raw.orders",
            "SELECT order_id FROM raw.a UNION ALL SELECT order_id FROM raw.b",
            "SELECT order_id, 'x' AS 'quoted' FROM raw.orders",
        ] {
            let result = compile_typechecks(vec![
                make_model("up", upstream),
                make_model("consumer", "SELECT order_id FROM up WHERE missing = 1"),
            ]);
            assert!(
                e039_diagnostics(&result).is_empty(),
                "`{upstream}`: {:?}",
                result.diagnostics
            );
        }
    }

    /// Typecheck `sql` as model `m` on `target` and return output `c`'s
    /// nullable bit, and whether a `nullable = false` contract on `c` gives
    /// `E012`. Sources: `t` (`x INT`, `n STRING`, `f DOUBLE`,
    /// `d DECIMAL(10,2)`, `big DECIMAL(38,2)`, `p DECIMAL(9,0)`, `b BIGINT`,
    /// all NOT NULL, and a nullable `y INT`) and `u` (`k INT`, `v INT`, NOT NULL).
    fn not_null_contract_on_c(sql: &str, target: OperandTarget) -> (bool, bool) {
        let dec = |precision, scale| RockyType::Decimal { precision, scale };
        let sources = HashMap::from([
            (
                "t".to_string(),
                source_schema(&[
                    ("x", RockyType::Int32, false),
                    ("n", RockyType::String, false),
                    ("f", RockyType::Float64, false),
                    ("d", dec(10, 2), false),
                    ("big", dec(38, 2), false),
                    ("p", dec(9, 0), false),
                    ("b", RockyType::Int64, false),
                    ("y", RockyType::Int32, true),
                ]),
            ),
            (
                "u".to_string(),
                source_schema(&[
                    ("k", RockyType::Int32, false),
                    ("v", RockyType::Int32, false),
                ]),
            ),
        ]);
        let project = Project::from_models(vec![make_model("m", sql)]).unwrap();
        let graph = build_semantic_graph(&project, &HashMap::new()).unwrap();
        let result = typecheck_project_for_targets(
            &graph,
            &sources,
            &project.models,
            None,
            &TargetDialects::uniform(target),
        );
        let columns = &result.typed_models["m"];
        let c = columns
            .iter()
            .find(|col| col.name == "c")
            .unwrap_or_else(|| panic!("{sql}: no column c in {columns:?}"));
        let contract = CompilerContract {
            columns: vec![ContractColumn {
                name: "c".to_string(),
                type_name: None,
                nullable: Some(false),
                description: None,
            }],
            rules: ContractRules::default(),
        };
        let e012 = validate_contract("m", columns, &contract)
            .iter()
            .any(|d| &*d.code == "E012");
        (c.nullable, e012)
    }

    fn assert_not_null_contract(rows: &[(&str, bool)], target: &OperandTarget, label: &str) {
        for &(sql, nullable) in rows {
            assert_eq!(
                not_null_contract_on_c(sql, target.clone()),
                (nullable, nullable),
                "{label}: {sql} (expected nullable = {nullable}, E012 = {nullable})"
            );
        }
    }

    /// #2658: with a plain `GROUP BY` every group has a row, so `SUM` over a
    /// NOT NULL number is NOT NULL and passes a `nullable = false` contract.
    /// Every shape that can sum no rows, or a NULL, keeps `E012`.
    #[test]
    fn a_grouped_sum_over_a_not_null_number_is_not_null() {
        assert_not_null_contract(
            &[
                // The issue's repro (DuckDB, a DECIMAL column) and its forms.
                ("select n, sum(d) as c from t group by n", false),
                ("select n, sum(x) as c from t group by n", false),
                ("select n, sum(f) as c from t group by n", false),
                ("select sum(x) as c from t group by n", false),
                ("select sum(x) as c from t group by y", false),
                ("select n, sum(distinct x) as c from t group by n", false),
                ("select n, sum(t.x) as c from t group by 1", false),
                (
                    "select t.n, sum(t.x) as c from t join u on t.x = u.k group by t.n",
                    false,
                ),
                // No GROUP BY: an empty input gives one row, and SUM is NULL.
                ("select sum(x) as c from t", true),
                // A nullable argument.
                ("select n, sum(y) as c from t group by n", true),
                // A grouping set that holds the empty set () gives a row over
                // empty input.
                ("select n, sum(x) as c from t group by rollup (n)", true),
                ("select n, sum(x) as c from t group by cube (n)", true),
                (
                    "select n, sum(x) as c from t group by grouping sets ((n), ())",
                    true,
                ),
                (
                    "select n, sum(x) as c from t group by grouping sets ((n))",
                    true,
                ),
                ("select sum(x) as c from t group by ()", true),
                // A parenthesised ROLLUP or CUBE parses as a function call,
                // not as the grouping construct (red team, #2566).
                ("select n, sum(x) as c from t group by (rollup(n))", true),
                ("select n, sum(x) as c from t group by (cube(n))", true),
                ("select n, sum(x) as c from t group by n, (rollup(x))", true),
                // Plain keys of every shape.
                (
                    "select sum(x) as c from t group by cast(n as string)",
                    false,
                ),
                ("select sum(x) as c from t group by x + 1", false),
                ("select sum(x) as c from t group by -x", false),
                (
                    "select sum(x) as c from t group by case when x > 0 then 1 else 0 end",
                    false,
                ),
                ("select sum(x) as c from t group by floor(f)", false),
                (
                    "select sum(x) as c from t group by substring(n, 1, 2)",
                    false,
                ),
                ("select sum(x) as c from t group by n is null", false),
                // Accepted arithmetic as the argument.
                ("select n, sum(x * x) as c from t group by n", false),
                // A literal above the BIGINT range is a decimal on Databricks
                // and Spark, not an integer (red team).
                (
                    "select n, sum(case when b > 0 then b \
                     else 99999999999999999999999999999999999999 end) as c from t group by n",
                    true,
                ),
                (
                    "select n, sum(coalesce(y, 99999999999999999999999999999999999999)) as c \
                     from t group by n",
                    true,
                ),
                // A qualified or quoted ROLLUP / CUBE call (Opus review).
                (
                    "select n, sum(x) as c from t group by builtin.rollup(n)",
                    true,
                ),
                (
                    "select n, sum(x) as c from t group by (builtin.cube(n))",
                    true,
                ),
                ("select n, sum(x) as c from t group by `rollup`(n)", true),
                // A plain key beside a construct or the empty set.
                (
                    "select n, sum(x) as c from t group by floor(f), (rollup(n))",
                    true,
                ),
                (
                    "select n, sum(x) as c from t group by case when x > 0 then 1 end, ()",
                    true,
                ),
                // Constant keys only: an optimizer may fold them into one
                // global group, which has a row over empty input.
                ("select sum(x) as c from t group by 'a'", true),
                (
                    "select sum(x) as c from t group by floor(1.5), null is null",
                    true,
                ),
                ("select 'k' as k, sum(x) as c from t group by 1", true),
                ("select 'k' as k, sum(x) as c from t group by k", true),
                // An alias of a column still reads it.
                ("select upper(n) as k, sum(x) as c from t group by k", false),
                // A constant beside a column is still plain.
                ("select n, sum(x) as c from t group by 'a', n", false),
                // A tuple key may be the empty set; it is kept nullable.
                ("select n, sum(x) as c from t group by (n, x)", true),
                // GROUP BY ALL with no plain output groups nothing.
                ("select sum(x) as c from t group by all", true),
                ("select n, sum(x) as c from t group by all", true),
                // FILTER: a group may have no row that passes.
                (
                    "select n, sum(x) filter (where x > 0) as c from t group by n",
                    true,
                ),
                // A window frame can be empty, grouped or not.
                ("select sum(x) over (partition by n) as c from t", true),
                (
                    "select sum(x) over (order by x rows between 1 following and 2 following) \
                     as c from t",
                    true,
                ),
                (
                    "select n, sum(sum(x)) over (order by n rows between 1 following and 1 following) as c from t group by n",
                    true,
                ),
                // The null-extended side of an outer join.
                (
                    "select t.n, sum(u.v) as c from t left join u on t.x = u.k group by t.n",
                    true,
                ),
                // The grouped flag belongs to one SELECT: a subquery, and a
                // grouped CTE read by an ungrouped sum.
                (
                    "select n, (select sum(v) from u) as c from t group by n",
                    true,
                ),
                (
                    "select n, (select sum(v) from u group by k limit 1) as c from t group by n",
                    true,
                ),
                // The null-extended side of a RIGHT or FULL join.
                (
                    "select u.k, sum(t.x) as c from t right join u on t.x = u.k group by u.k",
                    true,
                ),
                (
                    "select u.k, sum(t.x) as c from t full join u on t.x = u.k group by u.k",
                    true,
                ),
                (
                    "select t.n, sum(u.v) as c from t full join u on t.x = u.k group by t.n",
                    true,
                ),
                (
                    "with g as (select n, sum(x) as s from t group by n) select sum(s) as c from g",
                    true,
                ),
            ],
            &duckdb(),
            "duckdb",
        );
    }

    /// #2658: a grouped `SUM` over a DECIMAL is NOT NULL only where every
    /// warehouse is known and none is Databricks, which writes NULL on a
    /// decimal overflow with `ANSI_MODE` off. Integer and float sums are NOT
    /// NULL on every target.
    #[test]
    fn a_grouped_decimal_sum_is_not_null_only_off_databricks() {
        let decimal = "select n, sum(d) as c from t group by n";
        let integer = "select n, sum(x) as c from t group by n";
        let float = "select n, sum(f) as c from t group by n";
        let databricks: OperandTarget = Some(OperandDialect::Databricks).into();
        let spark = OperandTarget::Targets {
            dialects: Vec::new(),
            unruled: vec!["spark".to_string()],
        };
        let duckdb_and_databricks = OperandTarget::Targets {
            dialects: vec![OperandDialect::DuckDb, OperandDialect::Databricks],
            unruled: Vec::new(),
        };
        // A literal Rocky types as `Int64` makes `x * 1.5` look like an
        // integer, but it is a decimal: the sum stays under the decimal rule
        // (red team).
        let guessed = "select n, sum(x * 1.5) as c from t group by n";
        for target in [Some(OperandDialect::Databricks).into(), duckdb()] {
            assert_not_null_contract(&[(guessed, true)], &target, "guessed argument");
        }
        // Accepted arithmetic over a decimal is a decimal sum.
        let product = "select n, sum(x * d) as c from t group by n";
        assert_not_null_contract(&[(product, false)], &duckdb(), "duckdb product");
        assert_not_null_contract(
            &[(product, true)],
            &Some(OperandDialect::Databricks).into(),
            "databricks product",
        );
        for (label, target, decimal_nullable) in [
            ("duckdb", duckdb(), false),
            ("trino", Some(OperandDialect::Trino).into(), false),
            ("sqlserver", Some(OperandDialect::SqlServer).into(), false),
            ("redshift", Some(OperandDialect::Redshift).into(), false),
            ("snowflake", Some(OperandDialect::Snowflake).into(), false),
            ("bigquery", Some(OperandDialect::BigQuery).into(), false),
            ("postgres", Some(OperandDialect::Postgres).into(), false),
            ("databricks", databricks, true),
            ("duckdb and databricks", duckdb_and_databricks, true),
            ("spark", spark, true),
            ("unconfigured", OperandTarget::Unconfigured, true),
        ] {
            assert_not_null_contract(
                &[
                    (decimal, decimal_nullable),
                    (integer, false),
                    (float, false),
                ],
                &target,
                label,
            );
        }
    }

    /// #2658: `+`, `-` and `*` over NOT NULL typed numbers are NOT NULL,
    /// though their type stays `Unknown` (#2295). NULL, division, a cast, an
    /// unknown or nullable operand, a non-integer literal and a product over
    /// the 38-digit cap keep `E012`.
    #[test]
    fn arithmetic_over_not_null_numbers_is_not_null() {
        let rows = [
            // The issue's repro: INTEGER * DECIMAL(10,2).
            ("select x * d as c from t", false),
            ("select d * x as c from t", false),
            ("select x * x as c from t", false),
            ("select d * d as c from t", false),
            ("select x + d as c from t", false),
            ("select d - x as c from t", false),
            ("select d * 2 as c from t", false),
            ("select (x + 1) * -d as c from t", false),
            ("select f * x as c from t", false),
            ("select t.x * u.v as c from t join u on t.x = u.k", false),
            // A nullable operand, or the null-extended side of an outer join.
            ("select x * y as c from t", true),
            (
                "select t.x * u.v as c from t left join u on t.x = u.k",
                true,
            ),
            // NULL is not a numeric literal.
            ("select x * null as c from t", true),
            ("select x + cast(null as int) as c from t", true),
            // Division, modulo and casts stay out.
            ("select x / d as c from t", true),
            ("select x % d as c from t", true),
            ("select cast(x as int) * d as c from t", true),
            // A column Rocky has no type for, and a function call.
            ("select x * missing as c from t", true),
            ("select abs(x) * d as c from t", true),
            // A literal Rocky types as Int64 may need more digits.
            ("select x * 2.5 as c from t", true),
            ("select x * 99999999999999999999 as c from t", true),
            // Over the 38-digit cap: Databricks with ANSI off writes NULL.
            ("select big * x as c from t", true),
            ("select big + big as c from t", true),
            // A derived column built from a decimal literal has a guessed
            // type whose digit bound is too low: Spark types `a` as
            // DECIMAL(31,3), and `a * p` can overflow (red team).
            (
                "select s.a * s.p as c from (select d * 1000000000000000000.5 as a, p from t) s",
                true,
            ),
            (
                "with s as (select d * 1000000000000000000.5 as a, p from t) select a * p as c from s",
                true,
            ),
            // A CASE with a literal above the BIGINT range is not an exact
            // BIGINT (red team).
            (
                "with s as (select case when b > 0 then b \
                 else 99999999999999999999999999999999999999 end as a, p from t) \
                 select a * p as c from s",
                true,
            ),
            // An exact derived column keeps the rule.
            ("select s.x * s.d as c from (select x, d from t) s", false),
        ];
        for (label, target) in [
            ("duckdb", duckdb()),
            ("databricks", Some(OperandDialect::Databricks).into()),
        ] {
            assert_not_null_contract(&rows, &target, label);
        }
    }

    /// #2660: `E065`, `E066` and `E067` reach the project typecheck, which
    /// `rocky compile` and the compile in `rocky run` both call.
    #[test]
    fn clause_placement_errors_reach_the_typecheck() {
        for (sql, code) in [
            (
                "select customer_id from main.orders where sum(amount) > 1 group by customer_id",
                "E065",
            ),
            (
                "select order_id from main.orders where row_number() over (order by order_id) = 1",
                "E066",
            ),
            (
                "select customer_id, count(*) as n from main.orders group by 3",
                "E067",
            ),
        ] {
            let project = Project::from_models(vec![make_model("m", sql)]).unwrap();
            let graph = build_semantic_graph(&project, &HashMap::new()).unwrap();
            let result = typecheck_project_for_targets(
                &graph,
                &HashMap::new(),
                &project.models,
                None,
                &TargetDialects::uniform(duckdb()),
            );
            let found: Vec<_> = result
                .diagnostics
                .iter()
                .filter(|d| d.model == "m" && d.is_error())
                .map(|d| d.code.to_string())
                .collect();
            assert_eq!(found, [code], "{sql}");
        }
    }

    /// #2658: a cast over a grouped `SUM`. Only `CAST(SUM(int) AS BIGINT)`
    /// is NOT NULL, on a known warehouse that names `BIGINT` (#2333): the
    /// sum of an integer is a `BIGINT` on Databricks and Spark, so the cast
    /// is a no-op there, and on DuckDB a `HUGEINT` cast overflow is an
    /// error, not NULL. Every cast that can narrow stays nullable on every
    /// target, and a Spark or unknown target types none of them.
    #[test]
    fn a_cast_over_a_grouped_sum_is_not_null_only_when_it_cannot_fail() {
        let casts = [
            "select n, cast(sum(x) as bigint) as c from t group by n",
            "select n, cast(sum(x) as int) as c from t group by n",
            "select n, cast(sum(d) as bigint) as c from t group by n",
            "select n, cast(sum(d) as decimal(12,2)) as c from t group by n",
            "select n, cast(sum(f) as bigint) as c from t group by n",
        ];
        let spark = OperandTarget::Targets {
            dialects: Vec::new(),
            unruled: vec!["spark".to_string()],
        };
        for (label, target, bigint_of_int_nullable) in [
            ("duckdb", duckdb(), false),
            ("databricks", Some(OperandDialect::Databricks).into(), false),
            ("spark", spark, true),
            ("unconfigured", OperandTarget::Unconfigured, true),
        ] {
            let rows: Vec<(&str, bool)> = casts
                .iter()
                .enumerate()
                .map(|(i, sql)| (*sql, if i == 0 { bigint_of_int_nullable } else { true }))
                .collect();
            assert_not_null_contract(&rows, &target, label);
        }
    }

    /// #2658: inference now also runs for a model whose only reason is a
    /// nullable `SUM`. When it then fails (a `VALUES` CTE it does not read),
    /// the model keeps lineage's answer, as before: the sum is still typed
    /// `Int64`, not wiped to `Unknown`, and stays nullable.
    #[test]
    fn a_failed_sum_only_inference_keeps_the_lineage_type() {
        assert_eq!(
            typecheck_over_decimal_t("with v as (values (1)) select sum(x) as c from t group by n"),
            vec![("c".to_string(), RockyType::Int64, true)]
        );
    }

    /// The columns of `sources` as the semantic graph reads them.
    fn external_columns_of(
        sources: &HashMap<String, Vec<TypedColumn>>,
    ) -> HashMap<String, Vec<rocky_ir::ColumnInfo>> {
        sources
            .iter()
            .map(|(name, columns)| {
                let columns = columns
                    .iter()
                    .map(|col| rocky_ir::ColumnInfo {
                        name: col.name.clone(),
                        data_type: "BIGINT".to_string(),
                        nullable: col.nullable,
                    })
                    .collect();
                (name.clone(), columns)
            })
            .collect()
    }

    /// #3336: a failed inference (a `VALUES` CTE) may not have read a
    /// `USING` or `NATURAL` join, so no column keeps one side's type.
    #[test]
    fn a_failed_inference_over_a_merging_join_claims_no_type() {
        let sources = HashMap::from([
            (
                "a".to_string(),
                source_schema(&[("n", RockyType::Int64, false)]),
            ),
            (
                "b".to_string(),
                source_schema(&[("n", RockyType::String, false)]),
            ),
        ]);
        let typed = |sql: &str| {
            let project = Project::from_models(vec![make_model("m", sql)]).unwrap();
            let graph = build_semantic_graph(&project, &external_columns_of(&sources)).unwrap();
            let result = typecheck_project_for_targets(
                &graph,
                &sources,
                &project.models,
                None,
                &TargetDialects::uniform(duckdb()),
            );
            result.typed_models["m"]
                .iter()
                .map(|c| (c.name.clone(), c.data_type.clone(), c.nullable))
                .collect::<Vec<_>>()
        };
        let unclaimed = vec![("n".to_string(), RockyType::Unknown, true)];
        for query in [
            "SELECT * FROM a AS l RIGHT JOIN b AS r USING (n)",
            "SELECT * FROM a AS l NATURAL RIGHT JOIN b AS r",
            "SELECT n FROM (a AS l RIGHT JOIN b AS r USING (n))",
            "SELECT * FROM (SELECT * FROM a AS l RIGHT JOIN b AS r USING (n)) AS q",
        ] {
            let sql = format!("WITH v AS (VALUES (1)) {query}");
            assert_eq!(typed(&sql), unclaimed, "{sql}");
        }
        // The word alone, with no such join, wipes nothing.
        let sql = "WITH v AS (VALUES (1)) SELECT n FROM a -- natural key";
        assert_eq!(
            typed(sql),
            vec![("n".to_string(), RockyType::Int64, true)],
            "{sql}"
        );
    }

    /// #2658: a grouped `SUM` that is NOT NULL stays NOT NULL in a model that
    /// reads it, so a downstream `nullable = false` contract passes too.
    #[test]
    fn a_not_null_grouped_sum_reaches_a_downstream_model() {
        let sources = HashMap::from([(
            "t".to_string(),
            source_schema(&[
                ("x", RockyType::Int32, false),
                ("n", RockyType::String, false),
            ]),
        )]);
        let project = Project::from_models(vec![
            make_model("m1", "select n, sum(x) as c from t group by n"),
            make_model("m2", "select n, c from m1"),
        ])
        .unwrap();
        let graph = build_semantic_graph(&project, &HashMap::new()).unwrap();
        let result = typecheck_project_for_targets(
            &graph,
            &sources,
            &project.models,
            None,
            &TargetDialects::uniform(duckdb()),
        );
        for model in ["m1", "m2"] {
            let c = result.typed_models[model]
                .iter()
                .find(|col| col.name == "c")
                .unwrap();
            assert_eq!(
                (&c.data_type, c.nullable),
                (&RockyType::Int64, false),
                "{model}"
            );
        }
    }

    /// #2658: `GROUP BY` modifiers and tuple keys are not plain, in the
    /// dialects whose parser reads them, even where the lineage parser
    /// refuses the model first.
    #[test]
    fn grouping_modifiers_and_tuples_are_not_a_plain_group_by() {
        use sqlparser::dialect::{ClickHouseDialect, GenericDialect, MySqlDialect};
        let select_of = |dialect: &dyn sqlparser::dialect::Dialect, sql: &str| {
            let statements = Parser::parse_sql(dialect, sql).unwrap();
            let Statement::Query(query) = &statements[0] else {
                panic!("{sql}");
            };
            let SetExpr::Select(select) = query.body.as_ref() else {
                panic!("{sql}");
            };
            has_plain_group_by(select)
        };
        assert!(!select_of(
            &MySqlDialect {},
            "select n from t group by n with rollup"
        ));
        assert!(!select_of(
            &ClickHouseDialect {},
            "select n from t group by n with totals"
        ));
        assert!(!select_of(
            &GenericDialect {},
            "select n from t group by (n, x)"
        ));
        assert!(!select_of(
            &GenericDialect {},
            "select n from t group by (rollup(n))"
        ));
        assert!(!select_of(
            &GenericDialect {},
            "select n from t group by grouping sets ((n), ())"
        ));
        assert!(select_of(
            &GenericDialect {},
            "select n from t group by n, upper(n), 1"
        ));
    }

    /// #3230: a qualified read takes a model's columns only when spelled as
    /// the model's target, where names match by exact spelling.
    #[test]
    fn a_qualified_read_in_another_case_names_no_model_where_names_match_exactly() {
        let mut orders = make_model("orders", "SELECT 1 AS id");
        orders.config.target.schema = "main".to_string();
        orders.config.target.table = "orders".to_string();
        let by_name = HashMap::from([("orders", &orders)]);
        let upstream = ["orders".to_string()];
        for read in ["main.Orders", "Main.orders"] {
            assert_eq!(
                qualified_upstream_model(read, &upstream, &by_name, true),
                None,
                "{read}"
            );
            assert_eq!(
                qualified_upstream_model(read, &upstream, &by_name, false),
                Some("orders"),
                "{read}"
            );
        }
        assert_eq!(
            qualified_upstream_model("main.orders", &upstream, &by_name, true),
            Some("orders")
        );
    }
}
