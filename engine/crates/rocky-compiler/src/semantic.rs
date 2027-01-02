//! Cross-DAG semantic graph: column-level lineage across model boundaries.
//!
//! Chains single-model lineage from `rocky_sql::lineage` into a full-project
//! semantic graph tracking which source columns flow through which models to
//! which final outputs.

use rocky_core::physical_edges::{fold_identifier, same_identifier, unquote_identifier};
use rocky_sql::dialect::ParseDialect;
use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use crate::operand_check::{OperandDialect, OperandTarget};
use crate::typecheck::{DuckDbNames, every_target_is_duckdb};
use crate::with_names::ColumnNames;
use indexmap::IndexMap;
use rocky_ir::ColumnInfo;
pub use rocky_sql::lineage::LineageGap;
use rocky_sql::lineage::{self, RowSelectionKind, StarColumn, TransformKind};
use serde::{Deserialize, Serialize};

use crate::project::Project;

// `LineageEdge` and `QualifiedColumn` were relocated to `rocky-core::lineage`
// as part of Typed-IR Option B Phase 1 PR-1, so that IR types in `rocky-core`
// can reference them without inducing a dependency cycle (rocky-compiler
// already depends on rocky-core, one-way). They are re-exported here so that
// `rocky_compiler::semantic::{LineageEdge, QualifiedColumn}` keeps resolving.
pub use rocky_ir::lineage::{LineageEdge, QualifiedColumn};

/// A row-selection lineage edge across model boundaries: `source` decides which
/// rows or groups `target_model` produces (join key, filter, group key, window
/// key). The counterpart of a value [`LineageEdge`], kept separate so value
/// lineage stays exactly as it was. See [`rocky_sql::lineage::RowSelectionLineage`]
/// for which SQL constructs are covered.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct RowSelectionEdge {
    /// The column that influences row selection.
    pub source: QualifiedColumn,
    /// The model whose rows it influences.
    pub target_model: Arc<str>,
    /// The one output column affected, for window keys. `None` means every
    /// output column of `target_model`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_column: Option<Arc<str>>,
    /// Which clause the column appears in.
    pub kind: RowSelectionKind,
}

impl RowSelectionEdge {
    /// Whether this edge affects output column `column` of its target model.
    #[must_use]
    pub fn affects_column(&self, column: &str) -> bool {
        self.target_column.as_deref().is_none_or(|c| c == column)
    }
}

/// Definition of a column in a model's output schema.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ColumnDef {
    /// Column name.
    pub name: String,
}

/// Inferred schema for a single model.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ModelSchema {
    /// Output columns of this model.
    pub columns: Vec<ColumnDef>,
    /// Whether this model uses SELECT * (schema depends on upstream).
    pub has_star: bool,
    /// Projection items whose true output column name the extractor could not
    /// determine — carried through from
    /// [`rocky_sql::lineage::LineageResult::unresolved_projections`].
    ///
    /// [`Self::columns`] is the model's **complete** output schema only when
    /// this is `0` *and* [`Self::has_star`] is `false`; see
    /// [`Self::schema_is_complete`]. `has_star` alone is not a completeness
    /// proxy: `SELECT (order_id) FROM raw.t` has no star yet yields no column
    /// entry at all, and `SELECT (order_id), amount FROM raw.t` yields a
    /// non-empty but incomplete set — so an emptiness check doesn't cover it
    /// either.
    ///
    /// `#[serde(default)]` keeps graphs serialized by an older build loadable;
    /// they deserialize as "fully understood", matching how they behaved then.
    #[serde(default)]
    pub unresolved_projections: usize,
    /// Whether the model's `SELECT *` expands to a column list Rocky knows in
    /// full (#2701): every star is a plain `*` (no qualifier, no `EXCLUDE`,
    /// `REPLACE` or other modifier), and every relation it expands is an
    /// in-project model this model depends on, whose own schema is complete,
    /// that is not a snapshot (its table adds SCD2 columns the graph does not
    /// list), and whose columns collide with no other output name (a warehouse
    /// can rename a duplicate). `false` when the model has no star.
    ///
    /// `#[serde(default)]`: a graph serialized by an older build reads as
    /// `false`, so its star models stay incomplete, as they were then.
    #[serde(default)]
    pub star_columns_complete: bool,
    /// Constructs in this model whose lineage Rocky does not record, sorted
    /// (#2377): the extractor's [`rocky_sql::lineage::LineageResult::lineage_gaps`]
    /// plus [`LineageGap::UnresolvedStar`] when a `SELECT *` expanded columns
    /// with no edges. `Some(vec![])` means none was found.
    ///
    /// `None` means **unknown**, never "complete". A graph serialized by a
    /// build that did not compute it deserializes to `None` (unlike
    /// [`Self::unresolved_projections`], whose `0` default reads an old graph
    /// as fully understood). Read it through [`Self::lineage_is_incomplete`].
    #[serde(default)]
    pub lineage_gaps: Option<Vec<LineageGap>>,
    /// Output columns that a `[[surrogate_key]]` name repeats, ignoring ASCII
    /// case (#3259). The run would add the key beside the column, so no key is
    /// listed in [`Self::columns`] for it. Read by `E075`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub surrogate_key_repeats: Vec<String>,
    /// Whether this model's warehouse matches names by exact spelling, so a
    /// read reaches a model only when it is spelled as the model's target
    /// (#3230). Set by the graph builder; not serialized.
    #[serde(skip)]
    pub exact_names: bool,
    /// Whether each name in [`Self::columns`] was written quoted (#3262), kept
    /// through a `SELECT *` over project models. A name that is absent has no
    /// known quoting, such as one a star takes from a source table, a CTE or a
    /// subquery. Read by `E075`. Not serialized.
    #[serde(skip)]
    pub name_quoting: HashMap<String, bool>,
    /// Models this model depends on.
    pub upstream: Vec<String>,
    /// Models that depend on this model.
    pub downstream: Vec<String>,
    /// Natural language intent (from model config).
    pub intent: Option<String>,
    /// What each bare table read in this model's SQL reaches when it runs
    /// (#2674), keyed by [`read_key`]: the read folded, or as spelled where
    /// [`Self::exact_names`] is set. Look a read up with
    /// [`Self::read_target`]. The rule is the one
    /// `resolve.rs` derives the DAG edge with (#1354). A `WITH` name the
    /// query reads is listed too, as [`ReadTarget::Local`], unless a table of
    /// that name is also read. Which of the two a read is follows the model's
    /// target warehouse (#2696). A qualified read of an upstream model's
    /// target table is listed too, as [`ReadTarget::Model`] of that model
    /// (#2695).
    ///
    /// `None` for a schema built without the project's SQL, such as a
    /// hand-built graph: read it through [`Self::named_read`]. Not serialized.
    #[serde(skip)]
    pub reads: Option<HashMap<String, ReadTarget>>,
    /// Models a read of this model may reach although [`Self::reads`] does
    /// not bind it to them (#3059): an ambiguous or unsure read, a binding
    /// dropped to break a cycle (`D013`), a name that another model writes
    /// too, in another schema (#3385), a read in a place that derives no edge,
    /// such as inside `PIVOT` (#3387), or a qualified read that several
    /// upstream models write. Not serialized.
    #[serde(skip)]
    pub possible_reads: HashSet<String>,
}

/// The key of a read in [`ModelSchema::reads`]: without its quotes, and
/// lower-cased unless the reader's warehouse matches names by exact spelling
/// (`exact`), where `Orders` and `orders` are two tables (#3230).
#[must_use]
pub fn read_key(read: &str, exact: bool) -> String {
    if exact {
        unquote_identifier(read)
    } else {
        fold_identifier(read)
    }
}

/// What a bare name read in a model's SQL reaches when it runs (#2674).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReadTarget {
    /// The output of this model: the read binds to it and its DAG edge
    /// survived (a binding that would close a cycle is dropped, `D013`).
    Model(String),
    /// A table no model of the project is bound to: external, ambiguous
    /// (`E056`), or a binding whose edge was dropped.
    Table,
    /// The table this model itself writes, read under the model's own name:
    /// the table as it was before the run. It binds to no model.
    OwnTable,
    /// A `WITH` name of the query, not a table.
    Local,
}

/// What a read spelled with a model's exact name reaches, for the reader
/// (#2674). See [`ModelSchema::named_read`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NamedRead {
    /// The read binds to the model of that name.
    ThatModel,
    /// The read binds to no model: it reaches the table of that name, typed
    /// from the source schema the model's name shadows.
    Source,
    /// `resolve.rs` binds the read to another model, one that writes a table
    /// of that name. That binding ignores the schema, and the run reads the
    /// connection's default schema: the read reaches that model's table if it
    /// writes the default schema, and the source table otherwise. The
    /// compiler cannot tell which, so the read's type is unknown (`D012`
    /// names the read).
    OtherModel,
    /// A `WITH` name of the reader's query. A walker that matches `WITH`
    /// names in another case than lineage does can ask about one; it is not
    /// a table, so its type is unknown.
    Local,
    /// The reader's SQL has no bare read of that name the bindings list.
    /// Asking about it is a walker mismatch; the type is unknown.
    Unlisted,
    /// The bindings were not computed (a hand-built schema).
    NotComputed,
}

impl ModelSchema {
    /// Whether [`Self::columns`] is provably the model's **entire** output
    /// schema, so that "column X is absent" is a fact rather than a gap in
    /// what the compiler could recover.
    ///
    /// Two independent things can leave the enumeration short, and a check that
    /// must not fire on a valid model has to rule out both:
    ///
    /// - **A star.** `SELECT *` expands from whatever the source turns out to
    ///   be. The builder resolves it when every source is a known model or has
    ///   a cached schema, but it cannot when the star expands a raw table Rocky
    ///   has never described — and a root `SELECT * FROM raw.t` records *no*
    ///   upstream models, so "is any upstream unknown?" is vacuously false
    ///   there. A star is therefore treated as not-provably-complete unless
    ///   [`Self::star_columns_complete`] proves its expansion (#2701).
    /// - **A projection item lineage could not name**, counted in
    ///   [`Self::unresolved_projections`]. This is the part `has_star` says
    ///   nothing about: `SELECT (order_id) FROM raw.t` is star-free and yields
    ///   zero columns; `SELECT (order_id), amount FROM raw.t` yields exactly
    ///   one. Neither is empty-vs-non-empty distinguishable from a genuinely
    ///   one-column model, which is why this needs a signal from the extractor
    ///   rather than a heuristic here.
    ///
    /// Absence-style diagnostics (today: W006) must gate on this. Presence-style
    /// ones need not — a column that *is* listed really is produced.
    #[must_use]
    pub fn schema_is_complete(&self) -> bool {
        (!self.has_star || self.star_columns_complete) && self.unresolved_projections == 0
    }

    /// What the read spelled `read` reaches ([`Self::reads`]). `None` when it
    /// is not listed, or the bindings were not computed.
    ///
    /// Where names match by exact spelling, a name listed only in another case
    /// reaches no model: it is a `WITH` name if one of its spellings is, else
    /// a table (#3230).
    #[must_use]
    pub fn read_target(&self, read: &str) -> Option<&ReadTarget> {
        let reads = self.reads.as_ref()?;
        let listed = reads.get(&read_key(read, self.exact_names));
        if listed.is_some() || !self.exact_names {
            return listed;
        }
        let folded = fold_identifier(read);
        let mut in_another_case = reads
            .iter()
            .filter(|(key, _)| fold_identifier(key) == folded)
            .map(|(_, target)| target)
            .peekable();
        in_another_case.peek()?;
        if in_another_case.any(|target| *target == ReadTarget::Local) {
            Some(&ReadTarget::Local)
        } else {
            Some(&ReadTarget::Table)
        }
    }

    /// What this model's bare read of `name`, a model's exact name, reaches
    /// when the SQL runs (#2674). A bare read is resolved by the table a
    /// model WRITES, not by its name (#1354), and `depends_on` orders a run
    /// without rewriting a read, so the name alone never says.
    #[must_use]
    pub fn named_read(&self, name: &str) -> NamedRead {
        if self.reads.is_none() {
            return NamedRead::NotComputed;
        }
        match self.read_target(name) {
            Some(ReadTarget::Model(model)) if model == name => NamedRead::ThatModel,
            Some(ReadTarget::Model(_)) => NamedRead::OtherModel,
            Some(ReadTarget::Table | ReadTarget::OwnTable) => NamedRead::Source,
            Some(ReadTarget::Local) => NamedRead::Local,
            None => NamedRead::Unlisted,
        }
    }

    /// The model `name`'s bare read is bound to, of any name.
    pub(crate) fn bound_model(&self, name: &str) -> Option<&str> {
        match self.read_target(name)? {
            ReadTarget::Model(model) => Some(model),
            ReadTarget::Table | ReadTarget::OwnTable | ReadTarget::Local => None,
        }
    }

    /// Whether the bare read spelled `name` is listed as a table no model is
    /// bound to, the reader's own table included.
    pub(crate) fn reads_table(&self, name: &str) -> bool {
        matches!(
            self.read_target(name),
            Some(ReadTarget::Table | ReadTarget::OwnTable)
        )
    }

    /// Whether some read of this model reaches the project model `model`
    /// (#3059). `true` for a schema built without bindings. A model only
    /// listed in `depends_on` is not reached.
    pub(crate) fn reads_model(&self, model: &str) -> bool {
        self.reads.as_ref().is_none_or(|reads| {
            reads
                .values()
                .any(|target| matches!(target, ReadTarget::Model(m) if m == model))
        })
    }

    /// Whether this model's lineage may be missing edges: a known gap, or
    /// gaps that were never computed (`None`). Only `Some(vec![])` is
    /// complete.
    #[must_use]
    pub fn lineage_is_incomplete(&self) -> bool {
        self.lineage_gaps
            .as_ref()
            .is_none_or(|gaps| !gaps.is_empty())
    }
}

/// The schema bare names are read from, and the models that write it.
#[derive(Debug, Clone)]
pub(crate) struct DefaultSchema {
    pub(crate) schema: String,
    /// The models a bare read reaches: their table is in [`Self::schema`],
    /// or they are inlined by name (ephemeral).
    pub(crate) writers: HashSet<String>,
    /// Set for a warehouse that matches names by exact spelling.
    pub(crate) exact: Option<ExactReads>,
}

/// What an exact-spelling warehouse needs a read to be before it reaches a
/// model.
#[derive(Debug, Clone, Default)]
pub(crate) struct ExactReads {
    /// The one spelling a bare read must have to reach each writer: its
    /// table, or its name when it is ephemeral.
    spelling: HashMap<String, String>,
    /// Per reader, the models one of its reads reaches.
    reached: HashMap<String, HashSet<String>>,
    /// Per reader, the models one of its bare reads is bound to but spelled
    /// so that it cannot reach them.
    missed: HashMap<String, HashSet<String>>,
}

impl DefaultSchema {
    /// Whether the bare read spelled `read` can reach the table `model`
    /// writes. Always true where names fold.
    pub(crate) fn spells(&self, model: &str, read: &str) -> bool {
        self.exact.as_ref().is_none_or(|exact| {
            // Quotes are not part of the name.
            let read = rocky_core::physical_edges::unquote_identifier(read);
            exact.spelling.get(model).is_some_and(|s| *s == read)
        })
    }

    /// Whether some bare read of `reader` is bound to `model` and cannot reach
    /// it by its spelling. A check keyed by the model's name cannot tell that
    /// read from another one of `reader` that does reach it. Always false
    /// where names fold.
    pub(crate) fn misses(&self, reader: &str, model: &str) -> bool {
        self.exact.as_ref().is_some_and(|exact| {
            exact
                .missed
                .get(reader)
                .is_some_and(|models| models.contains(model))
        })
    }

    /// Whether any read of `reader` reaches the table `model` writes. Always
    /// true where names fold.
    pub(crate) fn reaches(&self, reader: &str, model: &str) -> bool {
        self.exact.as_ref().is_none_or(|exact| {
            exact
                .reached
                .get(reader)
                .is_some_and(|models| models.contains(model))
        })
    }

    /// The key of a cached source schema for a bare read. An exact-spelling
    /// warehouse writes no cache entries, and their keys are lower-cased, so
    /// it has none.
    pub(crate) fn cache_keys(&self, read: &str) -> Option<[String; 2]> {
        self.exact.is_none().then(|| {
            [
                format!("{}.{read}", self.schema),
                rocky_core::schema_cache::bare_read_cache_key(&self.schema, read),
            ]
        })
    }
}

/// The full semantic graph for a project.
///
/// `edges` is the canonical store; the two index maps below are derived from
/// it and exist purely to avoid the O(N·E) scan-all-edges pattern that bends
/// the type-checker's curve at 10k+ models. Always construct via
/// [`SemanticGraph::new`] (or call [`SemanticGraph::rebuild_indices`] manually
/// if you mutate `edges` after construction or load from a deserialized form).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SemanticGraph {
    /// Per-model schemas, in topological order.
    pub models: IndexMap<String, ModelSchema>,
    /// All column lineage edges across the project.
    pub edges: Vec<LineageEdge>,
    /// `target.model` → indices into `edges`. Built from `edges`; not serialized.
    #[serde(skip, default)]
    edges_by_target_model: HashMap<String, Vec<usize>>,
    /// `(target.model, target.column)` → index into `edges`. Built from `edges`; not serialized.
    #[serde(skip, default)]
    edge_by_target_column: HashMap<(String, String), usize>,
    /// The project model each edge's source read reaches
    /// ([`SemanticGraph::read_model`]) → indices into `edges`. Built from
    /// `edges`; not serialized. Symmetric counterpart to
    /// `edges_by_target_model` used by the downstream walk in
    /// [`SemanticGraph::trace_column_downstream`].
    #[serde(skip, default)]
    edges_by_source_model: HashMap<String, Vec<usize>>,
    /// `source.model` → indices into `edges`, for the edges whose source read
    /// reaches no project model: a table outside the project (#2695). Kept
    /// apart from `edges_by_source_model`, so a source table that has a
    /// model's name never lists as that model's consumers.
    #[serde(skip, default)]
    edges_by_source_table: HashMap<String, Vec<usize>>,
    /// The inverse of [`ModelSchema::possible_reads`], each list sorted. Built
    /// from `models`; not serialized. See [`SemanticGraph::possible_readers`].
    #[serde(skip, default)]
    possible_readers: HashMap<String, Vec<String>>,
    /// The project's user-defined functions (`functions/`). Carried on the
    /// graph so the type checker, which already receives the graph, can type
    /// UDF calls. Empty unless set via [`SemanticGraph::set_functions`];
    /// not serialized.
    #[serde(skip, default)]
    functions: Arc<crate::udf::FunctionRegistry>,
    /// The schema a bare table name is read from, when the builder knew it
    /// ([`TargetDialects::default_schema`]); not serialized (#3059).
    ///
    /// [`TargetDialects::default_schema`]: crate::operand_check::TargetDialects::default_schema
    #[serde(skip, default)]
    pub(crate) default_schema: Option<DefaultSchema>,
    /// Row-selection edges (join keys, filters, group keys, window keys).
    /// Additive: [`Self::edges`] stays value-derivation only, so every
    /// existing value-lineage consumer is unaffected.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub row_selection_edges: Vec<RowSelectionEdge>,
}

impl SemanticGraph {
    /// Construct a graph and build the edge indices in one shot.
    pub fn new(models: IndexMap<String, ModelSchema>, edges: Vec<LineageEdge>) -> Self {
        let mut graph = SemanticGraph {
            models,
            edges,
            edges_by_target_model: HashMap::new(),
            edge_by_target_column: HashMap::new(),
            edges_by_source_model: HashMap::new(),
            edges_by_source_table: HashMap::new(),
            possible_readers: HashMap::new(),
            functions: Arc::default(),
            default_schema: None,
            row_selection_edges: Vec::new(),
        };
        graph.rebuild_indices();
        graph
    }

    /// The project's user-defined functions.
    #[must_use]
    pub fn functions(&self) -> &Arc<crate::udf::FunctionRegistry> {
        &self.functions
    }

    /// Attach the project's user-defined functions.
    pub fn set_functions(&mut self, functions: Arc<crate::udf::FunctionRegistry>) {
        self.functions = functions;
    }

    /// Attach row-selection edges to the graph.
    #[must_use]
    pub fn with_row_selection_edges(mut self, edges: Vec<RowSelectionEdge>) -> Self {
        self.row_selection_edges = edges;
        self
    }

    /// Row-selection edges whose source is `(model, column)`: the models whose
    /// rows this column filters, joins, groups or partitions.
    pub fn row_selection_consumers(&self, model: &str, column: &str) -> Vec<&RowSelectionEdge> {
        self.row_selection_edges
            .iter()
            .filter(|e| {
                &*e.source.column == column && self.read_is(&e.target_model, &e.source.model, model)
            })
            .collect()
    }

    /// Row-selection edges into `model` that affect its output `column`.
    pub fn row_selection_into(&self, model: &str, column: &str) -> Vec<&RowSelectionEdge> {
        self.row_selection_edges
            .iter()
            .filter(|e| &*e.target_model == model && e.affects_column(column))
            .collect()
    }

    /// Models that may read the output of `model` although no DAG edge says so
    /// ([`ModelSchema::possible_reads`]), sorted (#3385). A model can also be
    /// in [`ModelSchema::downstream`].
    ///
    /// A count of what a change to `model` reaches must include them: a guess
    /// left out of it reads as "nothing is affected". Empty for a graph read
    /// back from JSON, which does not carry the possible reads.
    #[must_use]
    pub fn possible_readers(&self, model: &str) -> &[String] {
        self.possible_readers.get(model).map_or(&[], Vec::as_slice)
    }

    /// Rebuild the derived edge indices from `self.edges`, and
    /// [`Self::possible_readers`] from `self.models`.
    ///
    /// Call this after any mutation to `edges` or after loading from a
    /// deserialized form (the index maps are `#[serde(skip)]`).
    pub fn rebuild_indices(&mut self) {
        let mut by_target_model: HashMap<String, Vec<usize>> =
            HashMap::with_capacity(self.models.len());
        let mut by_source_model: HashMap<String, Vec<usize>> =
            HashMap::with_capacity(self.models.len());
        let mut by_source_table: HashMap<String, Vec<usize>> = HashMap::new();
        let mut by_column: HashMap<(String, String), usize> =
            HashMap::with_capacity(self.edges.len());
        for (idx, edge) in self.edges.iter().enumerate() {
            by_target_model
                .entry(edge.target.model.to_string())
                .or_default()
                .push(idx);
            match self.read_model(&edge.target.model, &edge.source.model) {
                Some(model) => by_source_model.entry(model.to_string()),
                None => by_source_table.entry(edge.source.model.to_string()),
            }
            .or_default()
            .push(idx);
            // First-writer-wins: matches the semantics of the prior `iter().find(...)`
            // call site at typecheck.rs:172. Multiple edges may target the same
            // (model, column) when SELECT * expansion overlaps with explicit projections;
            // the first edge inserted is the producing one.
            by_column
                .entry((
                    edge.target.model.to_string(),
                    edge.target.column.to_string(),
                ))
                .or_insert(idx);
        }
        let mut possible_readers: HashMap<String, Vec<String>> = HashMap::new();
        for (reader, schema) in &self.models {
            for producer in &schema.possible_reads {
                possible_readers
                    .entry(producer.clone())
                    .or_default()
                    .push(reader.clone());
            }
        }
        for readers in possible_readers.values_mut() {
            readers.sort();
        }
        self.possible_readers = possible_readers;
        self.edges_by_target_model = by_target_model;
        self.edges_by_source_model = by_source_model;
        self.edges_by_source_table = by_source_table;
        self.edge_by_target_column = by_column;
    }

    /// The project model that `reader`'s table read spelled `read` reaches
    /// when the SQL runs (#2695): the model [`ModelSchema::reads`] binds it
    /// to, the binding `resolve.rs` derives the DAG edge from (#1354). `None`
    /// for a table outside the project and for a `WITH` name. A model's read
    /// of its own name or target table binds to no model: it reads the table
    /// as it is before the run (see `Relations::reach` in the type checker).
    ///
    /// A bare read binds to the model that writes a table of that name, not
    /// to a model of that name. So when model `orders` writes `orders_v2`,
    /// `FROM orders` reaches the table `orders` and `FROM orders_v2` reaches
    /// model `orders`. Lineage, the LSP and the AI prompts ask this, never
    /// the read's spelling: [`LineageEdge::source`] names the read as spelled.
    ///
    /// The binding ignores the schema the writer writes: a run reads the
    /// connection's default schema. The type checker therefore types a read
    /// bound to a model of another name as unknown; lineage follows the
    /// binding, as the DAG does.
    ///
    /// Looked up by name, as before #2674, where the bindings do not decide:
    /// a qualified read, a read the bindings do not list, or a schema built
    /// without them (a graph read back from JSON).
    #[must_use]
    pub fn read_model(&self, reader: &str, read: &str) -> Option<&str> {
        let by_name = || {
            self.models
                .get_key_value(read)
                .map(|(name, _)| name.as_str())
        };
        if read.contains('.') {
            return by_name();
        }
        let Some(schema) = self.models.get(reader) else {
            return by_name();
        };
        match schema.read_target(read) {
            Some(ReadTarget::Model(model)) => self
                .models
                .get_key_value(model.as_str())
                .map(|(name, _)| name.as_str()),
            Some(ReadTarget::Table | ReadTarget::OwnTable | ReadTarget::Local) => None,
            None => by_name(),
        }
    }

    /// Whether `reader` may read the output of project model `model` (#2695).
    ///
    /// `true` when a read of the reader binds to `model` and can reach it, or
    /// may reach it ([`ModelSchema::possible_reads`]), or the read bindings
    /// were not computed. On a warehouse that matches names by exact spelling,
    /// a binding no read can reach is `false`. A model no read names, such as a `depends_on` entry that
    /// only orders the run, is `true` only when Rocky does not know all the
    /// reader reads ([`ModelSchema::lineage_is_incomplete`]). A read spelled
    /// with `model`'s name that Rocky knows reaches another table stays
    /// `false`.
    ///
    /// Surfaces that list what a model reads (LSP hover, quick fixes, AI
    /// prompts) filter the reader's upstream models with this.
    #[must_use]
    pub fn may_read_model(&self, reader: &str, model: &str) -> bool {
        let Some(schema) = self.models.get(reader) else {
            return true;
        };
        let Some(reads) = schema.reads.as_ref() else {
            return true;
        };
        // A binding orders the run and carries lineage even where no read of
        // the reader is spelled so as to reach the model's table.
        let reaches = self
            .default_schema
            .as_ref()
            .is_none_or(|d| d.reaches(reader, model));
        (reaches
            && reads
                .values()
                .any(|target| matches!(target, ReadTarget::Model(m) if m == model)))
            || schema.possible_reads.contains(model)
            || (schema.lineage_is_incomplete()
                && !reads.contains_key(&read_key(model, schema.exact_names)))
    }

    /// The upstream models of `reader` whose output it may read
    /// ([`Self::may_read_model`]), in [`ModelSchema::upstream`] order.
    #[must_use]
    pub fn read_upstream(&self, reader: &str) -> Vec<&str> {
        self.models
            .get(reader)
            .map(|schema| {
                schema
                    .upstream
                    .iter()
                    .map(String::as_str)
                    .filter(|up| self.may_read_model(reader, up))
                    .collect()
            })
            .unwrap_or_default()
    }

    /// The project model the source of `edge` reaches: [`Self::read_model`]
    /// of the edge's reader and read.
    #[must_use]
    pub fn edge_source_model(&self, edge: &LineageEdge) -> Option<&str> {
        self.read_model(&edge.target.model, &edge.source.model)
    }

    /// The name of what the source of `edge` reaches, for output that joins
    /// edges to nodes by name: the project model the read binds to, else the
    /// read as spelled (a table outside the project).
    #[must_use]
    pub fn edge_source_name<'a>(&'a self, edge: &'a LineageEdge) -> &'a str {
        self.edge_source_model(edge).unwrap_or(&edge.source.model)
    }

    /// The source name for output that joins edges to nodes by name (JSON,
    /// DOT): the model `reader`'s read reaches, else the table as spelled.
    /// `None` when the read reaches a table spelled like a model (#3061):
    /// naming it would link the read to that model, so the edge is left out.
    /// A model that reads the table it writes, under its own name, keeps the
    /// edge: that table is the model's own.
    ///
    /// Text a person reads keeps [`Self::edge_source_name`].
    #[must_use]
    pub fn joinable_source_name<'a>(&'a self, reader: &str, read: &'a str) -> Option<&'a str> {
        match self.read_model(reader, read) {
            Some(model) => Some(model),
            None => (!self.models.contains_key(read) || self.reads_own_table(reader, read))
                .then_some(read),
        }
    }

    /// Whether `read` is `reader`'s own name and the table `reader` writes.
    fn reads_own_table(&self, reader: &str, read: &str) -> bool {
        read == reader
            && self.models.get(reader).and_then(|s| s.read_target(read))
                == Some(&ReadTarget::OwnTable)
    }

    /// Whether the source of `edge` reaches `name`: the project model `name`
    /// when one has that name, else the table `name` (#2695).
    #[must_use]
    pub fn edge_source_is(&self, edge: &LineageEdge, name: &str) -> bool {
        self.read_is(&edge.target.model, &edge.source.model, name)
    }

    /// Whether `reader`'s read spelled `read` reaches `name`: the project
    /// model `name` when one has that name, else the table `name`.
    fn read_is(&self, reader: &str, read: &str, name: &str) -> bool {
        match self.read_model(reader, read) {
            Some(model) => model == name,
            None => read == name && !self.models.contains_key(name),
        }
    }

    /// Get the schema for a model.
    pub fn model_schema(&self, name: &str) -> Option<&ModelSchema> {
        self.models.get(name)
    }

    /// Iterate edges whose `target.model` equals `model`. O(fan-in) lookup.
    pub fn edges_targeting<'a>(&'a self, model: &str) -> impl Iterator<Item = &'a LineageEdge> {
        self.edges_by_target_model
            .get(model)
            .map(std::vec::Vec::as_slice)
            .unwrap_or(&[])
            .iter()
            .map(move |&idx| &self.edges[idx])
    }

    /// Find the producing edge for `(model, column)`. O(1) lookup.
    pub fn producing_edge(&self, model: &str, column: &str) -> Option<&LineageEdge> {
        // Allocation-free lookup is awkward without nightly raw_entry; the cost
        // of one String alloc per call is negligible vs the prior full edge scan.
        let key = (model.to_string(), column.to_string());
        self.edge_by_target_column
            .get(&key)
            .map(|&idx| &self.edges[idx])
    }

    /// Trace a column backward to its ultimate sources.
    pub fn trace_column(&self, model: &str, column: &str) -> Vec<&LineageEdge> {
        let mut result = Vec::new();
        let mut stack = vec![QualifiedColumn {
            model: Arc::from(model),
            column: Arc::from(column),
        }];
        let mut visited = std::collections::HashSet::new();

        while let Some(current) = stack.pop() {
            if !visited.insert(current.clone()) {
                continue;
            }
            for edge in self.edges_targeting(&current.model) {
                if edge.target.column == current.column {
                    result.push(edge);
                    // Walk on into the model the read reaches, not the model
                    // the read's spelling names (#2695). A table outside the
                    // project ends the trace.
                    if let Some(model) = self.edge_source_model(edge) {
                        stack.push(QualifiedColumn {
                            model: Arc::from(model),
                            column: edge.source.column.clone(),
                        });
                    }
                }
            }
        }

        result
    }

    /// Iterate edges whose source read reaches `model` (#2695): the project
    /// model of that name, or, when no model has that name, the table of that
    /// name. O(fan-out) lookup.
    pub fn edges_sourced_from<'a>(&'a self, model: &str) -> impl Iterator<Item = &'a LineageEdge> {
        let index = if self.models.contains_key(model) {
            &self.edges_by_source_model
        } else {
            &self.edges_by_source_table
        };
        index
            .get(model)
            .map(std::vec::Vec::as_slice)
            .unwrap_or(&[])
            .iter()
            .map(move |&idx| &self.edges[idx])
    }

    /// Find direct downstream consumers of a column: edges where `source` matches
    /// `(model, column)`. Uses the `edges_by_source_model` index — O(fan-out).
    pub fn column_consumers(&self, model: &str, column: &str) -> Vec<&LineageEdge> {
        self.edges_sourced_from(model)
            .filter(|e| &*e.source.column == column)
            .collect()
    }

    /// Trace a column forward through every downstream consumer, transitively.
    ///
    /// Mirror of [`Self::trace_column`] walking the graph in the opposite
    /// direction. Returns every edge reachable by following `source → target`
    /// steps starting from `(model, column)`. Cycles are cut by a visited-set.
    pub fn trace_column_downstream(&self, model: &str, column: &str) -> Vec<&LineageEdge> {
        let mut result = Vec::new();
        let mut stack = vec![QualifiedColumn {
            model: Arc::from(model),
            column: Arc::from(column),
        }];
        let mut visited = std::collections::HashSet::new();

        while let Some(current) = stack.pop() {
            if !visited.insert(current.clone()) {
                continue;
            }
            for edge in self.edges_sourced_from(&current.model) {
                if edge.source.column == current.column {
                    result.push(edge);
                    stack.push(edge.target.clone()); // cheap: atomic ref-count inc
                }
            }
        }

        result
    }
}

/// The names a per-relation star modifier can use for a table a `WITH`
/// body or derived table passes on: its name and the last part of it.
fn source_names(name: &str) -> [&str; 2] {
    [name, name.rsplit('.').next().unwrap_or(name)]
}

/// Build a semantic graph from a resolved project.
///
/// Iterates models in topological order, extracts per-model lineage,
/// and chains edges across model boundaries.
///
/// `source_schemas` provides column info for external sources (from warehouse
/// `DESCRIBE TABLE` or cache). Models that reference external tables without
/// schema info get `has_star = true` treatment.
/// Whether `item` is a plain `*`: no qualifier and no modifier.
pub(crate) fn is_plain_star(item: &sqlparser::ast::SelectItem) -> bool {
    match item {
        sqlparser::ast::SelectItem::Wildcard(options) => {
            options.opt_ilike.is_none()
                && options.opt_exclude.is_none()
                && options.opt_except.is_none()
                && options.opt_replace.is_none()
                && options.opt_rename.is_none()
                && options.opt_alias.is_none()
        }
        _ => false,
    }
}

/// The columns a star returns over one source of a derived table or `WITH`
/// body, as `(output name, source column, effect)`. The inner star's
/// modifiers act on the source's names, then a column list renames them
/// ([`lineage::TableReference::derived_column_list`], #3197), then the outer
/// star's modifiers act on the new names. With
/// [`lineage::TableReference::derived_list_unplaced`] set, no name has a
/// source column, also when a star excluded every listed name.
fn star_columns<'a>(
    names: impl Iterator<Item = &'a str>,
    table_ref: &'a lineage::TableReference,
    outer: &lineage::StarModifiers,
    source_names: &[&str],
    positions_known: bool,
    duckdb: bool,
) -> Vec<(Cow<'a, str>, Option<&'a str>, StarColumn)> {
    let inner = table_ref.star_modifiers.for_relation(source_names);
    let list = &table_ref.derived_column_list;
    if list.is_empty() {
        let through = outer
            .over(&table_ref.star_modifiers)
            .for_relation(source_names);
        let placed = !table_ref.derived_list_unplaced;
        return names
            .map(|name| {
                (
                    Cow::Borrowed(name),
                    placed.then_some(name),
                    through.column(name),
                )
            })
            .collect();
    }
    let kept = names.filter(|name| inner.column(name) != StarColumn::Excluded);
    let positions_known = positions_known && !table_ref.derived_list_unplaced;
    let through = through_column_list(kept, list, positions_known);
    relation_column_names(through, duckdb && positions_known)
        .into_iter()
        .map(|(name, source)| {
            let effect = match outer.column(&name) {
                StarColumn::Kept
                    if source.is_some_and(|s| inner.column(s) == StarColumn::Replaced) =>
                {
                    StarColumn::Replaced
                }
                effect => effect,
            };
            (name, source, effect)
        })
        .collect()
}

/// The names a star sees for one relation's `(output name, source column)`
/// pairs. With `duckdb` set, a later column of a repeated name is renamed as
/// DuckDB renames it, so `EXCLUDE (n)` removes the first `n` only (#3246).
/// No rule is known for another warehouse, and no position is known where
/// the caller leaves `duckdb` unset, so the names stay.
fn relation_column_names<'a>(
    columns: Vec<(&'a str, Option<&'a str>)>,
    duckdb: bool,
) -> Vec<(Cow<'a, str>, Option<&'a str>)> {
    let mut taken = DuckDbNames::default();
    columns
        .into_iter()
        .map(|(name, source)| {
            let name = if duckdb {
                Cow::Owned(taken.claim(name))
            } else {
                Cow::Borrowed(name)
            };
            (name, source)
        })
        .collect()
}

/// Whether a star removes or recomputes a name its relation has more than
/// once. Which of those columns it acts on is then unknown. Names that
/// [`relation_column_names`] renamed never repeat.
fn changes_repeated_name<'a>(
    columns: impl IntoIterator<Item = (&'a str, StarColumn)>,
    names: ColumnNames,
) -> bool {
    let mut seen = std::collections::HashSet::new();
    columns
        .into_iter()
        .any(|(name, effect)| !seen.insert(names.key(name)) && effect != StarColumn::Kept)
}

/// The columns a star returns over a table read with a column list on its
/// alias, `FROM u AS k(z)` (#3197), as `(output name, table column)`. The
/// list renames the first of `names`, the table's columns, by position. With
/// `positions_known` unset, `names` may miss columns or be out of order, so
/// which were renamed is unknown: every listed and every known name is
/// returned, none traced. With no known column the list claims none either, as
/// a partial list would narrow a `MERGE` (#3192). An empty `list` returns
/// `names` unchanged.
fn through_column_list<'a>(
    names: impl Iterator<Item = &'a str>,
    list: &'a [String],
    positions_known: bool,
) -> Vec<(&'a str, Option<&'a str>)> {
    let names: Vec<&str> = names.collect();
    if list.is_empty() {
        return names.into_iter().map(|n| (n, Some(n))).collect();
    }
    if names.is_empty() {
        return Vec::new();
    }
    let listed = list.iter().map(String::as_str);
    if positions_known {
        let rest = names.iter().skip(list.len()).map(|&n| (n, Some(n)));
        listed
            .enumerate()
            .map(|(i, out)| (out, names.get(i).copied()))
            .chain(rest)
            .collect()
    } else {
        listed.chain(names).map(|n| (n, None)).collect()
    }
}

/// Whether `sql` has the one shape whose star Rocky can expand exactly
/// (#2701): one `SELECT` with exactly one plain `*` and no qualified star,
/// no lateral view and no pipe operator, reading only named tables (no
/// arguments, no alias column list, no sample or time travel) joined by
/// inner, outer or cross joins. Anything else (a nested join, a derived
/// table, `PIVOT`, a table function, a semi or anti join, a second star) can
/// add, drop or rename columns the expansion would not see.
fn has_only_plain_stars(sql: &str, dialect: ParseDialect) -> bool {
    use sqlparser::ast::{JoinOperator, SelectItem, SetExpr, Statement, TableFactor};
    fn plain_table(factor: &TableFactor) -> bool {
        matches!(
            factor,
            TableFactor::Table {
                alias,
                args: None,
                with_hints,
                version: None,
                with_ordinality: false,
                partitions,
                json_path: None,
                sample: None,
                index_directives,
                inheritance: None,
                ..
            } if alias.as_ref().is_none_or(|a| a.columns.is_empty())
                && with_hints.is_empty()
                && partitions.is_empty()
                && index_directives.is_empty()
        )
    }
    let Ok(statements) = dialect.parse(sql) else {
        return false;
    };
    let [Statement::Query(query)] = statements.as_slice() else {
        return false;
    };
    let SetExpr::Select(select) = query.body.as_ref() else {
        return false;
    };
    let stars = select
        .projection
        .iter()
        .filter(|item| {
            matches!(
                item,
                SelectItem::Wildcard(_) | SelectItem::QualifiedWildcard(..)
            )
        })
        .count();
    let star_is_plain = select.projection.iter().any(is_plain_star);
    query.pipe_operators.is_empty()
        && stars == 1
        && star_is_plain
        && select.lateral_views.is_empty()
        && select.exclude.is_none()
        && select.value_table_mode.is_none()
        && select.flavor == sqlparser::ast::SelectFlavor::Standard
        && !select.from.is_empty()
        && select.from.iter().all(|twj| {
            plain_table(&twj.relation)
                && twj.joins.iter().all(|join| {
                    plain_table(&join.relation)
                        && matches!(
                            join.join_operator,
                            JoinOperator::Join(_)
                                | JoinOperator::Inner(_)
                                | JoinOperator::Left(_)
                                | JoinOperator::LeftOuter(_)
                                | JoinOperator::Right(_)
                                | JoinOperator::RightOuter(_)
                                | JoinOperator::FullOuter(_)
                                | JoinOperator::CrossJoin(_)
                        )
                })
        })
}

pub fn build_semantic_graph(
    project: &Project,
    source_schemas: &HashMap<String, Vec<ColumnInfo>>,
) -> Result<SemanticGraph, String> {
    let mut models: IndexMap<String, ModelSchema> = IndexMap::new();
    let mut edges: Vec<LineageEdge> = Vec::new();
    let mut row_selection_edges: Vec<RowSelectionEdge> = Vec::new();

    // Build upstream/downstream maps from DAG using references to avoid
    // cloning every model name into both maps.
    let mut downstream_map: HashMap<&str, Vec<&str>> = HashMap::new();
    let mut upstream_map: HashMap<&str, &[String]> = HashMap::new();

    for node in &project.dag_nodes {
        upstream_map.insert(node.name.as_str(), node.depends_on.as_slice());
        for dep in &node.depends_on {
            downstream_map
                .entry(dep.as_str())
                .or_default()
                .push(node.name.as_str());
        }
    }

    // Index models by name once. `build_semantic_graph` runs on every compile
    // (and every LSP recompile); resolving each model with the linear
    // `Project::model` scan inside this per-model loop made the phase O(M²) in
    // the project's model count — the `cold_compile` bench exercises it at 10k
    // models. Mirrors the lookup map in `typecheck.rs`.
    let model_by_name: HashMap<&str, &rocky_core::models::Model> = project
        .models
        .iter()
        .map(|m| (m.config.name.as_str(), m))
        .collect();

    // Every model a bare read could bind to (#1354), for `reads` (#2674).
    let bare_reads = crate::resolve::BareReadIndex::new(&project.models, &project.target_dialects);
    let model_names: std::collections::HashSet<&str> = project
        .models
        .iter()
        .map(|m| m.config.name.as_str())
        .collect();

    // Process models in topological order
    let default_schema = project.target_dialects.default_schema().map(|schema| {
        let folded = fold_identifier(schema);
        let is_exact = project.target_dialects.default_schema_is_exact();
        let ephemeral = |m: &rocky_core::models::Model| {
            matches!(
                m.config.strategy,
                rocky_core::models::StrategyConfig::Ephemeral
            )
        };
        let writers: Vec<&rocky_core::models::Model> = project
            .models
            .iter()
            .filter(|m| {
                ephemeral(m)
                    || if is_exact {
                        m.config.target.schema == schema
                    } else {
                        fold_identifier(&m.config.target.schema) == folded
                    }
            })
            .collect();
        DefaultSchema {
            schema: schema.to_string(),
            exact: is_exact.then(|| ExactReads {
                spelling: writers
                    .iter()
                    .map(|m| {
                        let spelled = if ephemeral(m) {
                            &m.config.name
                        } else {
                            &m.config.target.table
                        };
                        (m.config.name.clone(), spelled.clone())
                    })
                    .collect(),
                reached: HashMap::new(),
                missed: HashMap::new(),
            }),
            writers: writers.iter().map(|m| m.config.name.clone()).collect(),
        }
    });
    let mut reached: HashMap<String, HashSet<String>> = HashMap::new();
    let mut missed: HashMap<String, HashSet<String>> = HashMap::new();
    // Whether a bare `read` bound to model `bound`, or spelled like the table
    // the reader `bound` writes, reaches a source table instead: `bound`
    // writes another schema, and Rocky knows a table of that name in the
    // default one (#3059). With no such table the binding decides as before,
    // so `rocky test` and `rocky ci`, which run models by name, keep their
    // lineage.
    let reads_source_instead = |bound: &str, read: &str| {
        default_schema.as_ref().is_some_and(|d| {
            !d.writers.contains(bound)
                && (source_schemas.contains_key(read)
                    || d.cache_keys(read)
                        .is_some_and(|[_, key]| source_schemas.contains_key(&key)))
        })
    };

    for model_name in &project.execution_order {
        let model = match model_by_name.get(model_name.as_str()) {
            Some(m) => *m,
            None => continue,
        };

        // Create one Arc<str> for this model name — every edge targeting this
        // model reuses this arc via cheap atomic ref-count increments.
        let model_name_arc: Arc<str> = Arc::from(model_name.as_str());

        let lineage_result = match project.lineage_cache.get(model_name) {
            Some(cached) => cached.clone(),
            None => lineage::extract_lineage_with(
                &model.sql,
                project.target_dialects.parse_dialect(model_name),
            )
            .map_err(|e| format!("lineage extraction failed for '{}': {}", model_name, e))?,
        };

        // What each bare read reaches (#2674): the binding `resolve.rs` derived
        // the edge from, kept only when that edge is in the DAG (a binding
        // that would close a cycle is dropped there, `D013`).
        let reader_upstream: &[String] = upstream_map
            .get(model_name.as_str())
            .copied()
            .unwrap_or_default();
        let exact_names = project.target_dialects.matches_names_exactly(model_name);
        let mut reads: HashMap<String, ReadTarget> = HashMap::new();
        let mut possible_reads: HashSet<String> = HashSet::new();
        // The reads that may be a `WITH` name or a table (#2696), and those
        // that derive no edge for the place they are in (#3387).
        let unsure = lineage_result
            .source_tables
            .iter()
            .filter(|t| t.binding == lineage::TableBinding::Unsure)
            .map(|t| &t.name)
            .chain(lineage_result.unsure_sources.iter())
            .chain(
                lineage_result
                    .unlisted_sources
                    .iter()
                    .filter(|name| !name.contains('.')),
            );
        // Whether a bare read spelled `read` can reach `m`'s table at all.
        let can_reach =
            |m: &str, read: &str| default_schema.as_ref().is_none_or(|d| d.spells(m, read));
        // The other models the search path may choose (#3385). A known default
        // schema settles it: only its writers are reached.
        let others = |read: &str, binding: &crate::resolve::BareBinding| {
            bare_reads
                .other_writers(read, model, binding)
                .into_iter()
                .filter(|m| {
                    can_reach(m, read)
                        && default_schema
                            .as_ref()
                            .is_none_or(|d| d.writers.contains(*m))
                })
                .map(str::to_string)
                .collect::<Vec<_>>()
        };
        for name in unsure {
            possible_reads.extend(
                bare_reads
                    .ephemerals_like(name)
                    .filter(|m| *m != model_name && can_reach(m, name))
                    .map(str::to_string),
            );
            let binding = bare_reads.bind(name, model);
            possible_reads.extend(others(name, &binding));
            match binding {
                crate::resolve::BareBinding::Model(m) => {
                    if can_reach(&m, name) {
                        possible_reads.insert(m);
                    }
                }
                crate::resolve::BareBinding::Ambiguous(several) => {
                    possible_reads.extend(several.into_iter().filter(|m| can_reach(m, name)));
                }
                crate::resolve::BareBinding::External => {}
            }
        }
        let bound = lineage_result
            .source_tables
            .iter()
            .filter(|t| t.binding == lineage::TableBinding::Physical)
            .map(|t| &t.name)
            .chain(lineage_result.nested_sources.iter())
            .filter(|name| !name.contains('.'))
            .map(|name| {
                let binding = bare_reads.bind(name, model);
                possible_reads.extend(others(name, &binding));
                // The inliner looks through the quotes of `FROM "stg"`, and
                // `bind` does not (#3387).
                possible_reads.extend(
                    bare_reads
                        .unbound_ephemerals_like(name, &binding)
                        .filter(|m| *m != model_name && can_reach(m, name))
                        .map(str::to_string),
                );
                match &binding {
                    crate::resolve::BareBinding::Model(m)
                        if !reader_upstream.contains(m) && can_reach(m, name) =>
                    {
                        possible_reads.insert(m.clone());
                    }
                    crate::resolve::BareBinding::Ambiguous(several) => {
                        possible_reads
                            .extend(several.iter().filter(|m| can_reach(m, name)).cloned());
                    }
                    crate::resolve::BareBinding::Model(_)
                    | crate::resolve::BareBinding::External => {}
                }
                if default_schema.is_some()
                    && let crate::resolve::BareBinding::Model(m) = &binding
                {
                    let seen = if can_reach(m, name) {
                        &mut reached
                    } else {
                        &mut missed
                    };
                    seen.entry(model_name.clone())
                        .or_default()
                        .insert(m.clone());
                }
                // Exact binding leaves `Orders` unbound beside an upstream
                // `orders`. The column checks look a relation up ignoring
                // case, so the reader is not judged against that upstream.
                if default_schema.is_some()
                    && exact_names
                    && matches!(binding, crate::resolve::BareBinding::External)
                {
                    let folded = fold_identifier(name);
                    for upstream in reader_upstream.iter().filter(|up| {
                        model_by_name
                            .get(up.as_str())
                            .is_some_and(|m| fold_identifier(&m.config.target.table) == folded)
                    }) {
                        missed
                            .entry(model_name.clone())
                            .or_default()
                            .insert(upstream.clone());
                    }
                }
                let target = match binding {
                    crate::resolve::BareBinding::Model(m)
                        if reader_upstream.contains(&m) && !reads_source_instead(&m, name) =>
                    {
                        ReadTarget::Model(m)
                    }
                    // An ephemeral model writes no table, so it has none
                    // of its own. A model that writes another schema than
                    // the one bare names are read from does not read its
                    // own table when a source table of that name is known.
                    crate::resolve::BareBinding::External
                        if same_identifier(name, &model.config.target.table, exact_names)
                            && !matches!(
                                model.config.strategy,
                                rocky_core::models::StrategyConfig::Ephemeral
                            )
                            && !reads_source_instead(&model.config.name, name) =>
                    {
                        ReadTarget::OwnTable
                    }
                    crate::resolve::BareBinding::Model(_)
                    | crate::resolve::BareBinding::External
                    | crate::resolve::BareBinding::Ambiguous(_) => ReadTarget::Table,
                };
                (read_key(name, exact_names), target)
            });
        // Two spellings with one key reach one table. `bind` matches an ephemeral model's name exactly, so a
        // binding to a model wins over a spelling that missed it, one that
        // reads as the model's own table included.
        for (key, target) in bound {
            match reads.entry(key) {
                std::collections::hash_map::Entry::Vacant(slot) => {
                    slot.insert(target);
                }
                std::collections::hash_map::Entry::Occupied(mut slot) => {
                    let replace = match slot.get() {
                        ReadTarget::Table => true,
                        ReadTarget::OwnTable => matches!(target, ReadTarget::Model(_)),
                        ReadTarget::Model(_) | ReadTarget::Local => false,
                    };
                    if replace {
                        slot.insert(target);
                    }
                }
            }
        }
        // A qualified read of an upstream model's target table binds to that
        // model, as the type checker types it (`qualified_upstream_model`).
        // Listed so `may_read_model` keeps the model among what the reader
        // reads (#2695). Under these dotted keys a bare name finds nothing and
        // `read_model` resolves by name; only the star expansion below looks
        // one up (#3059).
        let qualified = lineage_result
            .source_tables
            .iter()
            .filter(|t| t.binding == lineage::TableBinding::Physical)
            .map(|t| &t.name)
            .chain(lineage_result.nested_sources.iter())
            .filter(|name| name.contains('.'));
        for name in qualified {
            if let Some(m) = crate::typecheck::qualified_upstream_model(
                name,
                reader_upstream,
                &model_by_name,
                exact_names,
            ) {
                reached
                    .entry(model_name.clone())
                    .or_default()
                    .insert(m.to_string());
                reads
                    .entry(read_key(name, exact_names))
                    .or_insert_with(|| ReadTarget::Model(m.to_string()));
            } else {
                possible_reads.extend(
                    reader_upstream
                        .iter()
                        .filter(|up| {
                            model_by_name.get(up.as_str()).is_some_and(|m| {
                                crate::typecheck::qualified_upstream_model(
                                    name,
                                    std::slice::from_ref(up),
                                    &model_by_name,
                                    exact_names,
                                )
                                .is_some_and(|found| found == m.config.name)
                            })
                        })
                        .cloned(),
                );
            }
        }
        // A read that may be the `WITH` name or a table (#2696) is listed as
        // the `WITH` name: its type is unknown either way.
        for cte in lineage_result
            .source_tables
            .iter()
            .filter(|t| t.binding != lineage::TableBinding::Physical)
        {
            reads
                .entry(read_key(&cte.name, exact_names))
                .or_insert(ReadTarget::Local);
        }
        // Whether this model's read of `name`, a model's name, binds to another
        // model. Which table it reaches depends on the schema that model
        // writes (see `NamedRead::OtherModel`), so a star over it stays
        // unexpanded: neither that model's columns nor the source's (#2674).
        let star_reads_other_model = |name: &str| {
            model_names.contains(name)
                && matches!(
                    reads.get(&read_key(name, exact_names)),
                    Some(ReadTarget::Model(m)) if m != name
                )
        };
        // Whether this model's star over `name` reads the model of that name.
        let star_reads_model = |name: &str| {
            reads.get(&read_key(name, exact_names)) == Some(&ReadTarget::Model(name.to_string()))
        };

        // The model whose columns a star over `name` takes: the model of that
        // name when the read reaches it, else, when Rocky knows the default
        // schema, the model the bare read is bound to if it writes that
        // schema. Same answer as the type checker (`named_read`, then
        // `bound_in_default_schema`) (#3059).
        let star_model = |name: &str| -> Option<String> {
            // Where names match by exact spelling, a bare read reaches a
            // model only when it is spelled as that model's table. A
            // qualified name never is, so a star over one stays unexpanded:
            // the binding behind it ignores case.
            let spelled = |model: &str| can_reach(model, name);
            if star_reads_model(name) && models.contains_key(name) {
                return spelled(name).then(|| name.to_string());
            }
            let default = default_schema.as_ref()?;
            match reads.get(&read_key(name, exact_names))? {
                ReadTarget::Model(m)
                    if default.writers.contains(m) && models.contains_key(m) && spelled(m) =>
                {
                    Some(m.clone())
                }
                _ => None,
            }
        };
        // The known columns of the source table a star over `name` reads. A
        // warehouse schema cache is keyed `<schema>.<table>`, so a read listed
        // as a table is also looked up in the default schema, as the type
        // checker does (#3059).
        let star_source = |name: &str| -> Option<&Vec<ColumnInfo>> {
            if star_reads_other_model(name) {
                return None;
            }
            source_schemas.get(name).or_else(|| {
                let [qualified, bare] = default_schema.as_ref()?.cache_keys(name)?;
                let key = read_key(name, exact_names);
                if !matches!(
                    reads.get(&key),
                    Some(ReadTarget::Table | ReadTarget::OwnTable)
                ) {
                    return None;
                }
                source_schemas
                    .get(&qualified)
                    .or_else(|| source_schemas.get(&bare))
            })
        };

        // Whether the columns known for a table read are all of its columns,
        // in order, so a column list can rename them by position (#3197). A
        // model needs a complete schema with fixed output names, and the bare
        // read must reach it. A source schema's columns are taken as ordered.
        let positions_known = |table: &str| -> bool {
            let bound = star_model(table);
            let Some((bound, upstream)) = bound.as_deref().and_then(|m| Some((m, models.get(m)?)))
            else {
                return true;
            };
            model_by_name.get(bound).is_some_and(|m| {
                upstream.schema_is_complete()
                    && crate::typecheck::has_provably_fixed_output_names(
                        &m.sql,
                        upstream.star_columns_complete,
                        project.target_dialects.parse_dialect(bound),
                    )
                    && (matches!(
                        m.config.strategy,
                        rocky_core::models::StrategyConfig::Ephemeral
                    ) || same_identifier(&m.config.target.table, table, exact_names))
            })
        };

        // Build table alias → resolved name map for this model's SQL
        let alias_to_table: HashMap<String, String> = lineage_result
            .source_tables
            .iter()
            .filter_map(|t| t.alias.as_ref().map(|a| (a.clone(), t.name.clone())))
            .collect();

        // Row-selection edges: a reference whose table could not be
        // determined statically (an unqualified column in a join) is dropped,
        // as value lineage does. Dedup is per model (alias resolution can fold
        // two spellings into one edge); edges of different models never collide.
        let mut seen_row_selection: std::collections::HashSet<RowSelectionEdge> =
            std::collections::HashSet::new();
        for rs in &lineage_result.row_selection {
            let Some(table) = rs.source_table.as_ref() else {
                continue;
            };
            let source_name = if rs.physical {
                table
            } else {
                alias_to_table.get(table).unwrap_or(table)
            };
            let edge = RowSelectionEdge {
                source: QualifiedColumn {
                    model: Arc::from(source_name.as_str()),
                    column: Arc::from(rs.source_column.as_str()),
                },
                target_model: model_name_arc.clone(),
                target_column: rs.target_column.as_deref().map(Arc::from),
                kind: rs.kind,
            };
            if seen_row_selection.insert(edge.clone()) {
                row_selection_edges.push(edge);
            }
        }

        // Collect output columns. We track names in a parallel HashSet so the
        // SELECT * dedup pass below is O(1) per column instead of O(C²) per
        // model — at 20k models with wide schemas the Vec::contains pattern
        // dominated star-expanded models.
        let mut output_columns: Vec<ColumnDef> = Vec::new();
        let mut output_names: std::collections::HashSet<String> = std::collections::HashSet::new();
        // Quoting of the names the projection spells out; the star pass below
        // adds what it takes from upstream models.
        let mut name_quoting = crate::duplicate_output::written_quoting(
            &model.sql,
            project.target_dialects.parse_dialect(model_name),
        );

        for col_lineage in &lineage_result.columns {
            // An output built from several columns has one lineage entry per
            // source column but is one output column (#2318).
            output_names.insert(col_lineage.target_column.clone());
            if !col_lineage.extra_source {
                output_columns.push(ColumnDef {
                    name: col_lineage.target_column.clone(),
                });
            }

            // Resolve source table name to a model or external source
            let source_table = col_lineage.source_table.as_ref().and_then(|t| {
                if col_lineage.physical {
                    return Some(t.clone());
                }
                // If it's an alias, resolve to the real table name
                alias_to_table.get(t).cloned().or(Some(t.clone()))
            });

            // A read through a CTE already names the CTE body's physical
            // origin, or no table at all: lineage never leaves a CTE's name
            // here for a same-named source or model to capture (#2307).
            if let Some(ref source_name) = source_table {
                edges.push(LineageEdge {
                    source: QualifiedColumn {
                        model: Arc::from(source_name.as_str()),
                        column: Arc::from(col_lineage.source_column.as_str()),
                    },
                    target: QualifiedColumn {
                        model: model_name_arc.clone(), // cheap: atomic inc
                        column: Arc::from(col_lineage.target_column.as_str()),
                    },
                    transform: col_lineage.transform.clone(),
                });
            }
        }

        // A `SELECT *` whose columns come with no edge (a raw table with no
        // schema, a derived table) is a lineage gap (#2377).
        let mut star_unresolved = false;
        // `* EXCEPT` / `* EXCLUDE` drop a column the star would otherwise
        // expand to; `* REPLACE` keeps it but not as the source column, so it
        // gets no `Direct` edge (#2618). A star the modifiers cannot describe
        // expands to nothing: its columns are unknown, not over-claimed.
        let top = &lineage_result.star_modifiers;
        if lineage_result.has_star && top.unmodelled {
            star_unresolved = true;
        }
        // Whether the star's expansion is the model's whole star output
        // (#2701); cleared below by any relation or name that cannot prove it.
        let mut star_complete = lineage_result.has_star
            && !top.unmodelled
            && top.excluded.is_empty()
            && top.replaced.is_empty()
            && top.by_relation.is_empty()
            && has_only_plain_stars(
                &model.sql,
                project.target_dialects.parse_dialect(model_name),
            );
        let column_names =
            ColumnNames::of(project.target_dialects.parse_dialect(model_name).with_names);
        let duckdb = every_target_is_duckdb(project.target_dialects.for_model(model_name));
        // Output names so far, as compared, to spot a name the star repeats.
        let mut star_names: std::collections::HashSet<String> = if star_complete {
            output_names.iter().map(|n| column_names.key(n)).collect()
        } else {
            std::collections::HashSet::new()
        };
        // If SELECT *, expand upstream model columns into output
        if lineage_result.has_star && !top.unmodelled {
            // A qualified star, or a bare one over a `SEMI` or `ANTI` join,
            // does not return every relation in `FROM` (#3286). Only DuckDB
            // and Databricks drop the filtering side: ClickHouse returns it,
            // and elsewhere `i semi JOIN j` gives `i` an alias.
            let skipped = lineage::relations_no_star_returns(
                &model.sql,
                project.target_dialects.parse_dialect(model_name),
                &lineage_result.source_tables,
                matches!(
                    project.target_dialects.for_model(model_name),
                    OperandTarget::Targets { dialects, unruled }
                        if !dialects.is_empty()
                            && unruled.is_empty()
                            && dialects.iter().all(|d| matches!(
                                d,
                                OperandDialect::DuckDb | OperandDialect::Databricks
                            ))
                ),
            );
            for (index, table_ref) in lineage_result.source_tables.iter().enumerate() {
                if skipped.contains(&index) {
                    continue;
                }
                // The modifiers for the sources a derived table or `WITH`
                // body passes through its own star: the outer star's over
                // the inner one's.
                // A star qualified by this relation applies its own modifiers
                // here and nowhere else (`t.* EXCEPT (a), u.*`).
                let rel = top.for_relation(&lineage::relation_names(table_ref));
                let through = rel.over(&table_ref.star_modifiers);
                if through.unmodelled {
                    star_unresolved = true;
                }
                // The table or the `WITH` name, depending on the warehouse
                // (#2696): neither one's columns may be claimed.
                if table_ref.binding == lineage::TableBinding::Unsure {
                    star_complete = false;
                    star_unresolved = true;
                    continue;
                }
                // A star over a CTE returns the CTE body's columns, never
                // those of a source or model that shares its name (#2307).
                // Lineage has already traced each body column to its physical
                // origin, and a body that is itself an unresolved `SELECT *`
                // lists the physical tables it passes through.
                if table_ref.binding == lineage::TableBinding::Cte {
                    star_complete = false;
                    star_unresolved |=
                        table_ref.star_reads_with_name || table_ref.derived_list_unplaced;
                    // A CTE column built from several columns has one entry
                    // per origin: one output column, several edges (#2318).
                    let mut keep = false;
                    let mut replaced = false;
                    for col in &table_ref.cte_columns {
                        if !col.extra_source {
                            let effect = rel.column(&col.target_column);
                            replaced = effect == StarColumn::Replaced;
                            keep = effect != StarColumn::Excluded
                                && output_names.insert(col.target_column.clone());
                            if keep {
                                output_columns.push(ColumnDef {
                                    name: col.target_column.clone(),
                                });
                            }
                        }
                        if !keep || replaced {
                            continue;
                        }
                        if let Some(source) = &col.source_table {
                            edges.push(LineageEdge {
                                source: QualifiedColumn {
                                    model: Arc::from(source.as_str()),
                                    column: Arc::from(col.source_column.as_str()),
                                },
                                target: QualifiedColumn {
                                    model: model_name_arc.clone(),
                                    column: Arc::from(col.target_column.as_str()),
                                },
                                transform: col.transform.clone(),
                            });
                        }
                    }
                    for inner_name in &table_ref.derived_sources {
                        // Same rule as a direct star: a model's columns only
                        // when the read reaches that model (#1631, #2674).
                        let inner_model = star_model(inner_name);
                        let inner_columns: Vec<&str> = if let Some(upstream_schema) =
                            inner_model.as_ref().and_then(|m| models.get(m.as_str()))
                        {
                            upstream_schema
                                .columns
                                .iter()
                                .map(|c| c.name.as_str())
                                .collect()
                        } else if let Some(source_cols) = star_source(inner_name) {
                            source_cols.iter().map(|c| c.name.as_str()).collect()
                        } else {
                            star_unresolved = true;
                            Vec::new()
                        };
                        let inner_arc: Arc<str> = Arc::from(inner_name.as_str());
                        let inner_names = source_names(inner_name);
                        if through.unmodelled {
                            continue;
                        }
                        // A list over unknown positions traces no column, as
                        // for a table read directly (#3197). The upstream may
                        // have no known column at all.
                        let positions_known = positions_known(inner_name);
                        star_unresolved |=
                            !table_ref.derived_column_list.is_empty() && !positions_known;
                        let columns = star_columns(
                            inner_columns.into_iter(),
                            table_ref,
                            &rel,
                            &inner_names,
                            positions_known,
                            duckdb,
                        );
                        star_unresolved |= changes_repeated_name(
                            columns.iter().map(|(n, _, e)| (n.as_ref(), *e)),
                            column_names,
                        );
                        for (name, source, effect) in columns {
                            if effect == StarColumn::Excluded {
                                continue;
                            }
                            star_unresolved |= source.is_none();
                            if output_names.insert(name.to_string()) {
                                let col_arc: Arc<str> = Arc::from(name.as_ref());
                                output_columns.push(ColumnDef {
                                    name: name.to_string(),
                                });
                                let Some(source) = source else {
                                    continue;
                                };
                                if effect == StarColumn::Replaced {
                                    continue;
                                }
                                edges.push(LineageEdge {
                                    source: QualifiedColumn {
                                        model: inner_arc.clone(),
                                        column: Arc::from(source),
                                    },
                                    target: QualifiedColumn {
                                        model: model_name_arc.clone(),
                                        column: col_arc,
                                    },
                                    transform: TransformKind::Direct,
                                });
                            }
                        }
                    }
                    continue;
                }
                let table_name = &table_ref.name;
                let table_name_arc: Arc<str> = Arc::from(table_name.as_str());
                // A star takes a model's columns only when the reader actually
                // DEPENDS on that model (#1631). The map lookup alone binds by
                // NAME, independently of the DAG edge, so a `SELECT * FROM
                // customers` took model `customers`'s columns even when the
                // read resolves to some other physical object — and it
                // consulted the model map before `source_schemas`, so a
                // genuinely external table could be typed with a model's
                // columns.
                //
                // The edge is the compiler's own answer to "does this read
                // reach that model", derived once in `resolve_dependencies`
                // and carried on `dag_nodes[].depends_on`. Asking it here
                // means the star cannot bind where the graph does not.
                //
                // Falling through reaches `source_schemas` below, which is the
                // right answer for an external table of the same name.
                //
                // #2674: depending on the model is not enough either. A bare
                // read reaches the table a model WRITES (#1354), and
                // `depends_on` orders the run without rewriting the read, so
                // a reader that declares model `orders`, which writes
                // `orders_v2`, still reads a table called `orders`. The
                // star takes the model's columns only when the read binds to
                // it.
                let bound = star_model(table_name);
                if let Some((bound, upstream_schema)) =
                    bound.as_deref().and_then(|m| Some((m, models.get(m)?)))
                {
                    let is_snapshot = model_by_name
                        .get(bound)
                        .is_some_and(|m| m.config.strategy.snapshot_lowered().is_some());
                    // The upstream's names must be fixed by its own SQL too: a
                    // complete schema can still hide columns a set operation
                    // or an expanding function adds (`UNION BY NAME`,
                    // `unnest`), and the star would pass them on.
                    let names_fixed = model_by_name.get(bound).is_some_and(|m| {
                        crate::typecheck::has_provably_fixed_output_names(
                            &m.sql,
                            upstream_schema.star_columns_complete,
                            project.target_dialects.parse_dialect(bound),
                        )
                    });
                    // A dependency can be declared while the bare read reaches
                    // another table of that name: the star then expands that
                    // table, not this model. Same rule as E039's bare binding.
                    let bare_read_reaches_it = model_by_name.get(bound).is_some_and(|m| {
                        matches!(
                            m.config.strategy,
                            rocky_core::models::StrategyConfig::Ephemeral
                        ) || same_identifier(&m.config.target.table, table_name, exact_names)
                    });
                    if !upstream_schema.schema_is_complete()
                        || is_snapshot
                        || !names_fixed
                        || !bare_read_reaches_it
                    {
                        star_complete = false;
                    }
                    // An alias column list renames by position (#3197).
                    let positions_known = positions_known(table_name);
                    if !table_ref.column_list.is_empty() {
                        star_complete = false;
                        star_unresolved |= !positions_known;
                    }
                    let names = upstream_schema.columns.iter().map(|c| c.name.as_str());
                    let columns = relation_column_names(
                        through_column_list(names, &table_ref.column_list, positions_known),
                        duckdb && positions_known && !table_ref.column_list.is_empty(),
                    );
                    star_unresolved |= changes_repeated_name(
                        columns.iter().map(|(n, _)| (n.as_ref(), rel.column(n))),
                        column_names,
                    );
                    for (name, source) in columns {
                        let effect = rel.column(&name);
                        if effect == StarColumn::Excluded {
                            continue;
                        }
                        star_unresolved |= source.is_none();
                        if star_complete && !star_names.insert(column_names.key(&name)) {
                            // Two outputs share a name: the warehouse keeps
                            // both, and may rename one (`id_1`).
                            star_complete = false;
                        }
                        if output_names.insert(name.to_string()) {
                            // A column list or a `REPLACE` changes what is
                            // written, so only a plain pass-through keeps it.
                            if table_ref.column_list.is_empty()
                                && effect != StarColumn::Replaced
                                && let Some(quoted) =
                                    upstream_schema.name_quoting.get(name.as_ref())
                            {
                                name_quoting.insert(name.to_string(), *quoted);
                            }
                            let col_arc: Arc<str> = Arc::from(name.as_ref());
                            output_columns.push(ColumnDef {
                                name: name.to_string(),
                            });
                            let Some(source) = source else {
                                continue;
                            };
                            if effect == StarColumn::Replaced {
                                continue;
                            }
                            edges.push(LineageEdge {
                                source: QualifiedColumn {
                                    model: table_name_arc.clone(), // cheap: atomic inc
                                    column: Arc::from(source),
                                },
                                target: QualifiedColumn {
                                    model: model_name_arc.clone(), // cheap: atomic inc
                                    column: col_arc,
                                },
                                transform: TransformKind::Direct,
                            });
                        }
                    }
                } else if table_ref.derived_columns.is_some()
                    || !table_ref.derived_sources.is_empty()
                {
                    star_complete = false;
                    // Derived table (subquery in FROM). Its columns are the
                    // inner query's statically-resolved output columns, and,
                    // for an inner `SELECT *` over tables (e.g. the importer's
                    // microbatch wrapper `SELECT * FROM (SELECT * FROM up) AS
                    // x`), the columns of each table the model/source graph
                    // knows. Both can be present: `SELECT *, 1 AS b FROM up`,
                    // or a `WITH` name joined to a table (#3208).
                    // None carries a cross-model edge (the subquery isn't a
                    // named model or source), so their types stay Unknown.
                    // That is enough for presence checks like E020 without
                    // weakening any type-shape diagnostic. The list may be
                    // only a part of the output, so it is never complete.
                    star_unresolved = true;
                    for inner_name in &table_ref.derived_sources {
                        if through.unmodelled {
                            break;
                        }
                        let inner_model = star_model(inner_name);
                        let inner_columns: Vec<&str> = if let Some(upstream_schema) =
                            inner_model.as_ref().and_then(|m| models.get(m.as_str()))
                        {
                            upstream_schema
                                .columns
                                .iter()
                                .map(|c| c.name.as_str())
                                .collect()
                        } else if let Some(source_cols) = star_source(inner_name) {
                            source_cols.iter().map(|c| c.name.as_str()).collect()
                        } else {
                            Vec::new()
                        };
                        for (name, _, effect) in star_columns(
                            inner_columns.into_iter(),
                            table_ref,
                            &rel,
                            &source_names(inner_name),
                            positions_known(inner_name),
                            duckdb,
                        ) {
                            if effect != StarColumn::Excluded
                                && output_names.insert(name.to_string())
                            {
                                output_columns.push(ColumnDef {
                                    name: name.to_string(),
                                });
                            }
                        }
                    }
                    for col_name in table_ref.derived_columns.iter().flatten() {
                        if rel.column(col_name) == StarColumn::Excluded {
                            continue;
                        }
                        if output_names.insert(col_name.clone()) {
                            output_columns.push(ColumnDef {
                                name: col_name.clone(),
                            });
                        }
                    }
                } else if let Some(source_cols) = star_source(table_name) {
                    // A source schema lists what Rocky was told, which may be
                    // fewer columns than the table has.
                    star_complete = false;
                    // External source with known schema
                    let names = source_cols.iter().map(|c| c.name.as_str());
                    let columns = relation_column_names(
                        through_column_list(names, &table_ref.column_list, true),
                        duckdb && !table_ref.column_list.is_empty(),
                    );
                    star_unresolved |= changes_repeated_name(
                        columns.iter().map(|(n, _)| (n.as_ref(), rel.column(n))),
                        column_names,
                    );
                    for (name, source) in columns {
                        let effect = rel.column(&name);
                        if effect == StarColumn::Excluded {
                            continue;
                        }
                        star_unresolved |= source.is_none();
                        if output_names.insert(name.to_string()) {
                            let col_arc: Arc<str> = Arc::from(name.as_ref());
                            output_columns.push(ColumnDef {
                                name: name.to_string(),
                            });
                            let Some(source) = source else {
                                continue;
                            };
                            if effect == StarColumn::Replaced {
                                continue;
                            }
                            edges.push(LineageEdge {
                                source: QualifiedColumn {
                                    model: table_name_arc.clone(), // cheap: atomic inc
                                    column: Arc::from(source),
                                },
                                target: QualifiedColumn {
                                    model: model_name_arc.clone(), // cheap: atomic inc
                                    column: col_arc,
                                },
                                transform: TransformKind::Direct,
                            });
                        }
                    }
                } else {
                    // A raw table with no known schema: nothing to expand.
                    star_unresolved = true;
                    star_complete = false;
                }
            }
        }
        // A `[[surrogate_key]]` column: `rocky run` wraps the model's SELECT
        // as `SELECT *, <hash> AS <name> FROM (...)`, so the table holds it
        // (#2705). Not where the run adds no key: an ephemeral model (readers
        // inline it unwrapped). Only on a schema that is complete
        // without the key: on a partial list the key would be the one typed
        // column, and a `merge` would update only the key. A key name that
        // repeats an output column, or keys Rocky cannot read, leave the
        // schema not provably complete.
        let mut unresolved_projections = lineage_result.unresolved_projections;
        let complete_without_key = (!lineage_result.has_star
            || (star_complete && !star_unresolved))
            && unresolved_projections == 0;
        let run_adds_key = !matches!(
            model.config.strategy,
            rocky_core::models::StrategyConfig::Ephemeral
        );
        let mut surrogate_key_repeats = Vec::new();
        if run_adds_key && complete_without_key {
            let selected = output_columns.len();
            match rocky_core::models::surrogate_keys_for_model_file(&model.file_path) {
                Ok(Some((_, specs))) => {
                    for spec in specs {
                        let repeats = output_columns
                            .iter()
                            .any(|c| column_names.same(&c.name, &spec.name));
                        if repeats {
                            surrogate_key_repeats.extend(
                                output_columns[..selected]
                                    .iter()
                                    .filter(|c| column_names.same(&c.name, &spec.name))
                                    .map(|c| c.name.clone()),
                            );
                            unresolved_projections += 1;
                        } else {
                            output_names.insert(spec.name.clone());
                            // The run writes the key name unquoted.
                            name_quoting.insert(spec.name.clone(), false);
                            output_columns.push(ColumnDef { name: spec.name });
                        }
                    }
                }
                Ok(None) => {}
                Err(_) => unresolved_projections += 1,
            }
        }
        let lineage_gaps = lineage_result.lineage_gaps.clone().map(|mut gaps| {
            if star_unresolved && !gaps.contains(&LineageGap::UnresolvedStar) {
                gaps.push(LineageGap::UnresolvedStar);
                gaps.sort();
            }
            gaps
        });

        models.insert(
            model_name.clone(),
            ModelSchema {
                columns: output_columns,
                has_star: lineage_result.has_star,
                unresolved_projections,
                star_columns_complete: star_complete && !star_unresolved,
                lineage_gaps,
                surrogate_key_repeats,
                exact_names,
                name_quoting,
                upstream: upstream_map
                    .get(model_name.as_str())
                    .map(|deps| deps.iter().map(std::string::ToString::to_string).collect())
                    .unwrap_or_default(),
                downstream: downstream_map
                    .get(model_name.as_str())
                    .map(|v| v.iter().map(std::string::ToString::to_string).collect())
                    .unwrap_or_default(),
                intent: model.config.intent.clone(),
                reads: Some(reads),
                possible_reads,
            },
        );
    }

    let mut graph = SemanticGraph::new(models, edges).with_row_selection_edges(row_selection_edges);
    graph.default_schema = default_schema.map(|mut default| {
        if let Some(exact) = default.exact.as_mut() {
            exact.reached = reached;
            exact.missed = missed;
        }
        default
    });
    Ok(graph)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rocky_core::models::{Model, ModelConfig, StrategyConfig, TargetConfig};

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

    /// #2377: the graph carries each model's lineage gaps. A star over a
    /// raw table with no schema adds `UnresolvedStar`; a star over a model
    /// does not.
    #[test]
    fn model_schema_carries_lineage_gaps() {
        let models = vec![
            make_model("up", "SELECT id, v FROM raw.t"),
            make_model("star_model", "SELECT * FROM up"),
            make_model("star_raw", "SELECT * FROM raw.undescribed"),
            make_model(
                "unioned",
                "SELECT id FROM up UNION ALL SELECT id FROM raw.t",
            ),
        ];
        let mut models = models;
        models[1].config.depends_on = vec!["up".to_string()];
        models[3].config.depends_on = vec!["up".to_string()];
        let project = Project::from_models(models).unwrap();
        let graph = build_semantic_graph(&project, &HashMap::new()).unwrap();
        let gaps = |name: &str| graph.model_schema(name).unwrap().lineage_gaps.clone();
        assert_eq!(gaps("up"), Some(Vec::new()));
        assert_eq!(gaps("star_model"), Some(Vec::new()));
        assert_eq!(gaps("star_raw"), Some(vec![LineageGap::UnresolvedStar]));
        assert_eq!(gaps("unioned"), Some(vec![LineageGap::SetOperation]));
        assert!(!graph.model_schema("up").unwrap().lineage_is_incomplete());
        assert!(
            graph
                .model_schema("unioned")
                .unwrap()
                .lineage_is_incomplete()
        );
    }

    /// #3385: a reader the graph has no edge for is still listed as a possible
    /// one, at any depth of the query, for a table and for an ephemeral model.
    #[test]
    fn possible_readers_lists_a_read_that_may_be_a_with_name() {
        use crate::operand_check::{OperandDialect, OperandTarget, TargetDialects};

        let mut inlined = make_model("Inlined", "SELECT 1 AS id");
        inlined.config.strategy = StrategyConfig::Ephemeral;
        let mut own_name = make_model(
            "own_name",
            "WITH orders AS (SELECT 1 AS id) SELECT id FROM \"orders\"",
        );
        own_name.config.target.schema = "marts".to_string();
        own_name.config.target.table = "orders".to_string();
        let models = vec![
            make_model("orders", "SELECT 1 AS id"),
            inlined,
            make_model(
                "top",
                "WITH orders AS (SELECT 1 AS id) SELECT id FROM \"orders\"",
            ),
            make_model(
                "nested",
                "SELECT id FROM raw.t WHERE id IN \
                 (WITH orders AS (SELECT 1 AS id) SELECT id FROM \"orders\")",
            ),
            make_model(
                "nested_ephemeral",
                "SELECT id FROM raw.t WHERE id IN \
                 (WITH \"inlined\" AS (SELECT 1 AS id) SELECT id FROM Inlined)",
            ),
            make_model(
                "local",
                "WITH orders AS (SELECT 1 AS id) SELECT id FROM orders",
            ),
            own_name,
        ];
        let dialects = TargetDialects::uniform(OperandTarget::Targets {
            dialects: vec![OperandDialect::Snowflake],
            unruled: Vec::new(),
        });
        let project =
            Project::from_models_for_targets(models, &Default::default(), &dialects).unwrap();
        let graph = build_semantic_graph(&project, &HashMap::new()).unwrap();
        assert!(graph.model_schema("orders").unwrap().downstream.is_empty());
        assert_eq!(
            graph.possible_readers("orders"),
            ["nested", "own_name", "top"]
        );
        assert_eq!(graph.possible_readers("Inlined"), ["nested_ephemeral"]);
        assert!(graph.possible_readers("top").is_empty());
    }

    /// #3387: a read in a place that derives no edge is a possible one. It
    /// still derives no edge. So is a quoted read of an ephemeral model, which
    /// the inliner replaces. A name that is not the model's is neither.
    #[test]
    fn possible_readers_lists_a_read_in_a_place_that_derives_no_edge() {
        let mut stg = make_model("stg", "SELECT 1 AS id");
        stg.config.strategy = StrategyConfig::Ephemeral;
        let models = vec![
            make_model("orders", "SELECT 1 AS id"),
            stg,
            make_model("limited", "SELECT 1 AS id LIMIT (SELECT id FROM orders)"),
            make_model("limited_stg", "SELECT 1 AS id LIMIT (SELECT id FROM stg)"),
            make_model("quoted", "SELECT id FROM \"stg\""),
            make_model("plain", "SELECT id FROM stg"),
            make_model("schema", "SELECT 1 AS id LIMIT (SELECT id FROM raw.orders)"),
        ];
        let project = Project::from_models(models).unwrap();
        let graph = build_semantic_graph(&project, &HashMap::new()).unwrap();
        assert!(graph.model_schema("orders").unwrap().downstream.is_empty());
        assert_eq!(graph.possible_readers("orders"), ["limited"]);
        assert_eq!(graph.model_schema("stg").unwrap().downstream, ["plain"]);
        assert_eq!(graph.possible_readers("stg"), ["limited_stg", "quoted"]);
    }

    /// #3061: a model's own name is its own table only when it writes a
    /// table of that name. Model `orders` writes `orders_v2`, so its read of
    /// `orders` reaches another table, and joinable output leaves the edge
    /// out.
    #[test]
    fn a_read_of_the_own_name_is_left_out_when_the_model_writes_another_table() {
        let mut models = vec![make_model("orders", "SELECT id FROM orders")];
        models[0].config.target.table = "orders_v2".to_string();
        let project = Project::from_models(models).unwrap();
        let graph = build_semantic_graph(&project, &HashMap::new()).unwrap();
        assert_eq!(graph.read_model("orders", "orders"), None);
        assert_eq!(graph.joinable_source_name("orders", "orders"), None);
    }

    /// #3061: an ephemeral model writes no table, so a read of its own name
    /// reaches another table.
    #[test]
    fn an_ephemeral_model_has_no_own_table() {
        let mut models = vec![make_model("counter", "SELECT n FROM counter")];
        models[0].config.strategy = StrategyConfig::Ephemeral;
        let project = Project::from_models(models).unwrap();
        let graph = build_semantic_graph(&project, &HashMap::new()).unwrap();
        assert_eq!(graph.joinable_source_name("counter", "counter"), None);
    }

    /// #3061, #3059: bare names are read from `main`. A model that writes
    /// `silver.counter` reads the source table `main.counter` when Rocky
    /// knows one, so its edge is left out. With no such table, or when the
    /// model writes `main`, the read is its own table and the edge stays.
    #[test]
    fn an_own_name_read_of_a_known_default_schema_table_is_not_the_own_table() {
        let joined = |schema: &str, source: Option<&str>| {
            let mut models = vec![make_model("counter", "SELECT n + 1 AS n FROM counter")];
            models[0].config.target.schema = schema.to_string();
            let mut project = Project::from_models(models).unwrap();
            project.target_dialects.set_default_schema("main");
            let sources: HashMap<String, Vec<ColumnInfo>> = source
                .map(|key| (key.to_string(), Vec::new()))
                .into_iter()
                .collect();
            let graph = build_semantic_graph(&project, &sources).unwrap();
            graph
                .joinable_source_name("counter", "counter")
                .map(str::to_string)
        };
        let own = Some("counter".to_string());
        assert_eq!(joined("silver", Some("main.counter")), None);
        assert_eq!(joined("silver", Some("silver.counter")), own);
        assert_eq!(joined("silver", None), own);
        assert_eq!(joined("main", Some("main.counter")), own);
    }

    /// #3183: the source table is found under the key the schema cache writes,
    /// which lower-cases ASCII letters only.
    #[test]
    fn an_own_table_read_outside_ascii_finds_the_cached_source() {
        let mut models = vec![make_model("menu", "SELECT n + 1 AS n FROM \"CAF\u{c9}\"")];
        models[0].config.target.schema = "silver".to_string();
        models[0].config.target.table = "CAF\u{c9}".to_string();
        let mut project = Project::from_models(models).unwrap();
        project.target_dialects.set_default_schema("main");
        let key = rocky_core::schema_cache::schema_cache_key("c", "main", "CAF\u{c9}");
        let sources = HashMap::from([(key["c.".len()..].to_string(), Vec::new())]);
        let read = |sources: &HashMap<String, Vec<ColumnInfo>>| {
            let graph = build_semantic_graph(&project, sources).unwrap();
            graph.models["menu"].reads.clone().unwrap()["caf\u{e9}"].clone()
        };
        assert_eq!(read(&sources), ReadTarget::Table);
        assert_eq!(read(&HashMap::new()), ReadTarget::OwnTable);
    }

    /// #3061: two spellings of one name fold to one binding. The one that
    /// reaches the ephemeral model wins over the one that looks like the
    /// model's own table, in either order.
    #[test]
    fn a_model_binding_wins_over_an_own_table_spelling() {
        for sql in [
            "SELECT b.id FROM ORDERS a JOIN orders b ON a.id = b.id",
            "SELECT b.id FROM orders b JOIN ORDERS a ON a.id = b.id",
        ] {
            let mut models = vec![
                make_model("orders", "SELECT id FROM raw.ord"),
                make_model("report", sql),
            ];
            models[0].config.strategy = StrategyConfig::Ephemeral;
            models[1].config.target.table = "orders".to_string();
            models[1].config.depends_on = vec!["orders".to_string()];
            let project = Project::from_models(models).unwrap();
            let graph = build_semantic_graph(&project, &HashMap::new()).unwrap();
            assert_eq!(
                graph.read_model("report", "orders"),
                Some("orders"),
                "{sql}"
            );
        }
    }

    /// HARD RULE (#2377): a `ModelSchema` serialized before the field
    /// existed reads as unknown, and unknown counts as incomplete.
    #[test]
    fn an_old_cached_model_schema_reads_as_unknown_lineage() {
        let old = r#"{"columns":[],"has_star":false,"upstream":[],"downstream":[],"intent":null}"#;
        let schema: ModelSchema = serde_json::from_str(old).unwrap();
        assert_eq!(schema.lineage_gaps, None);
        assert!(schema.lineage_is_incomplete());
    }

    #[test]
    fn test_linear_chain_lineage() {
        let models = vec![
            make_model("a", "SELECT id, name FROM source.raw.users"),
            make_model("b", "SELECT id, name FROM a"),
            make_model("c", "SELECT id FROM b"),
        ];

        let project = Project::from_models(models).unwrap();
        let graph = build_semantic_graph(&project, &HashMap::new()).unwrap();

        assert_eq!(graph.models.len(), 3);

        // c.id traces back through b to a
        let c_edges: Vec<_> = graph
            .edges
            .iter()
            .filter(|e| &*e.target.model == "c")
            .collect();
        assert!(!c_edges.is_empty());
        assert_eq!(&*c_edges[0].source.model, "b");
        assert_eq!(&*c_edges[0].source.column, "id");
    }

    // ----- `schema_is_complete` -----
    //
    // The flag that absence-style diagnostics gate on. It must be derived from
    // the extractor rather than guessed at the consumer, so these pin the
    // derivation end-to-end through `build_semantic_graph`.

    #[test]
    fn test_schema_is_complete_for_explicit_projection() {
        let models = vec![make_model("a", "SELECT id, name FROM source.raw.users")];
        let project = Project::from_models(models).unwrap();
        let graph = build_semantic_graph(&project, &HashMap::new()).unwrap();

        let schema = graph.models.get("a").expect("model present");
        assert_eq!(schema.unresolved_projections, 0);
        assert!(schema.schema_is_complete());
    }

    #[test]
    fn test_schema_not_complete_for_star() {
        let models = vec![make_model("a", "SELECT * FROM source.raw.users")];
        let project = Project::from_models(models).unwrap();
        let graph = build_semantic_graph(&project, &HashMap::new()).unwrap();

        let schema = graph.models.get("a").expect("model present");
        assert!(!schema.schema_is_complete());
    }

    #[test]
    fn test_schema_not_complete_for_unnameable_projection_item() {
        // Star-free and yet not enumerable — the case `has_star` alone cannot
        // express, and the reason this flag exists as a separate signal.
        let models = vec![make_model("a", "SELECT (id), name FROM source.raw.users")];
        let project = Project::from_models(models).unwrap();
        let graph = build_semantic_graph(&project, &HashMap::new()).unwrap();

        let schema = graph.models.get("a").expect("model present");
        assert!(!schema.has_star, "no star in this projection");
        assert_eq!(schema.unresolved_projections, 1);
        assert!(!schema.schema_is_complete());
        // Non-empty but incomplete: an emptiness heuristic would miss this.
        assert_eq!(schema.columns.len(), 1);
    }

    fn star_schema(models: Vec<Model>, name: &str) -> ModelSchema {
        let project = Project::from_models(models).unwrap();
        let graph = build_semantic_graph(&project, &HashMap::new()).unwrap();
        graph.models.get(name).expect("model present").clone()
    }

    /// A star in a model's own `SELECT` lists the columns it returns, not
    /// those of every relation in `FROM` (#3286).
    #[test]
    fn a_qualified_star_takes_only_its_relation() {
        use crate::operand_check::{OperandDialect, OperandTarget, TargetDialects};
        let targets = |dialects: &[OperandDialect], unruled: &[&str]| OperandTarget::Targets {
            dialects: dialects.to_vec(),
            unruled: unruled.iter().map(ToString::to_string).collect(),
        };
        let duckdb = targets(&[OperandDialect::DuckDb], &[]);
        let clickhouse = targets(&[], &["clickhouse"]);
        let listed = |sql: &str, target: &OperandTarget| {
            let models = vec![
                make_model("i", "SELECT 1 AS a"),
                make_model("j", "SELECT 2 AS b"),
                make_model("k", "SELECT 3 AS c"),
                make_model("m", sql),
            ];
            let mut project = Project::from_models(models).unwrap();
            project.target_dialects = TargetDialects::uniform(target.clone());
            let graph = build_semantic_graph(&project, &HashMap::new()).unwrap();
            let columns: Vec<String> = graph.models["m"]
                .columns
                .iter()
                .map(|c| c.name.clone())
                .collect();
            let mut sources: Vec<String> = graph
                .edges
                .iter()
                .filter(|e| &*e.target.model == "m")
                .map(|e| format!("{}.{}", e.source.model, e.source.column))
                .collect();
            sources.sort();
            (columns, sources)
        };
        let want = |columns: &[&str], sources: &[&str]| {
            let own = |names: &[&str]| names.iter().map(ToString::to_string).collect::<Vec<_>>();
            (own(columns), own(sources))
        };
        let only_i = want(&["a"], &["i.a"]);
        let only_j = want(&["b"], &["j.b"]);
        let both = want(&["a", "b"], &["i.a", "j.b"]);
        let i_and_k = want(&["a", "c"], &["i.a", "k.c"]);
        for (sql, expected) in [
            ("SELECT i.* FROM i JOIN j ON true", &only_i),
            ("SELECT x.* FROM i AS x JOIN j ON true", &only_i),
            ("SELECT j.* FROM i JOIN j ON true", &only_j),
            ("SELECT i.*, j.* FROM i JOIN j ON true", &both),
            ("SELECT *, i.* FROM i JOIN j ON true", &both),
            ("SELECT * FROM i JOIN j ON true", &both),
            ("SELECT * FROM i SEMI JOIN j ON true", &only_i),
            ("SELECT * FROM i LEFT ANTI JOIN j ON true", &only_i),
            (
                "SELECT * FROM i SEMI JOIN j ON true JOIN k ON true",
                &i_and_k,
            ),
            (
                "SELECT * FROM i JOIN k ON true ANTI JOIN j ON true",
                &i_and_k,
            ),
            // The side a `RIGHT SEMI` join keeps is not worked out.
            ("SELECT * FROM i RIGHT SEMI JOIN j ON true", &both),
        ] {
            assert_eq!(&listed(sql, &duckdb), expected, "{sql}");
        }
        // A column the query names by itself stays. The graph lists named
        // columns before star columns.
        assert_eq!(
            listed("SELECT i.*, j.b FROM i JOIN j ON true", &duckdb).0,
            ["b", "a"]
        );
        // Not certain: an unnamed item, or a qualifier that is no relation.
        for sql in [
            "SELECT i.*, (j.b) FROM i JOIN j ON true",
            "SELECT s.* FROM i JOIN j ON true",
        ] {
            assert!(listed(sql, &duckdb).0.contains(&"b".to_string()), "{sql}");
        }
        // A warehouse without the join, ClickHouse, a model that also runs on
        // one of them, and an unknown warehouse keep both sides.
        let semi = "SELECT * FROM i LEFT SEMI JOIN j ON true";
        assert_eq!(
            listed(semi, &targets(&[OperandDialect::Databricks], &[])),
            only_i
        );
        for target in [
            targets(&[OperandDialect::Postgres], &[]),
            targets(&[OperandDialect::Snowflake], &[]),
            targets(&[OperandDialect::DuckDb, OperandDialect::Postgres], &[]),
            targets(&[OperandDialect::DuckDb], &["clickhouse"]),
            clickhouse.clone(),
            OperandTarget::default(),
        ] {
            assert_eq!(listed(semi, &target), both, "{target:?}");
        }
        // PostgreSQL reads `semi` as an alias of `i`.
        assert_eq!(
            listed(
                "SELECT * FROM i semi JOIN j ON true",
                &targets(&[OperandDialect::Postgres], &[])
            ),
            both
        );
    }

    /// `up` with its SQL and sidecar written to `dir`, so the builder reads
    /// its `[[surrogate_key]]` blocks from disk as `rocky run` does.
    fn keyed_model(dir: &std::path::Path, sidecar: &str) -> Model {
        let sql = "SELECT id, name FROM source.raw.users";
        let path = dir.join("up.sql");
        std::fs::write(&path, sql).unwrap();
        std::fs::write(dir.join("up.toml"), sidecar).unwrap();
        let mut model = make_model("up", sql);
        model.file_path = path;
        model
    }

    const KEY: &str = "[[surrogate_key]]\nname = \"sk\"\ncolumns = [\"id\", \"name\"]\n";

    /// A `[[surrogate_key]]` column is in the model's schema, as in its table
    /// (#2705), and a plain star passes it on.
    #[test]
    fn a_surrogate_key_column_is_in_the_schema() {
        let dir = tempfile::tempdir().unwrap();
        let schema = star_schema(vec![keyed_model(dir.path(), KEY)], "up");
        let names: Vec<&str> = schema.columns.iter().map(|c| c.name.as_str()).collect();
        assert_eq!(names, ["id", "name", "sk"]);
        assert!(schema.schema_is_complete());

        let schema = star_schema(
            vec![
                keyed_model(dir.path(), KEY),
                make_model("mid", "SELECT * FROM up"),
            ],
            "mid",
        );
        let names: Vec<&str> = schema.columns.iter().map(|c| c.name.as_str()).collect();
        assert_eq!(names, ["id", "name", "sk"]);
        assert!(schema.schema_is_complete());
    }

    /// `rocky run` adds the key to a `time_interval` and a `microbatch` table
    /// too (#3257).
    #[test]
    fn a_partitioned_models_surrogate_key_is_in_the_schema() {
        let dir = tempfile::tempdir().unwrap();
        for strategy in [
            StrategyConfig::TimeInterval {
                time_column: "id".into(),
                granularity: rocky_ir::TimeGrain::Day,
                lookback: 0,
                batch_size: std::num::NonZeroU32::new(1).unwrap(),
                first_partition: None,
            },
            StrategyConfig::Microbatch {
                timestamp_column: "id".into(),
                granularity: rocky_ir::TimeGrain::Hour,
            },
        ] {
            let mut model = keyed_model(dir.path(), KEY);
            model.config.strategy = strategy;
            let schema = star_schema(vec![model], "up");
            let names: Vec<&str> = schema.columns.iter().map(|c| c.name.as_str()).collect();
            assert_eq!(names, ["id", "name", "sk"]);
        }
    }

    /// No key column where the run adds none, and no completeness claim where
    /// the keys cannot be read or repeat a column.
    #[test]
    fn a_surrogate_key_the_run_may_not_add_is_not_claimed() {
        let dir = tempfile::tempdir().unwrap();
        // Ephemeral: inlined into readers without the key wrap.
        let mut model = keyed_model(dir.path(), KEY);
        model.config.strategy = StrategyConfig::Ephemeral;
        let schema = star_schema(vec![model], "up");
        assert!(!schema.columns.iter().any(|c| c.name == "sk"));
        // A star Rocky cannot expand: the key would be the only known
        // column, and a `merge` would update only it.
        let mut model = keyed_model(dir.path(), KEY);
        model.sql = "SELECT * FROM source.raw.users".into();
        let schema = star_schema(vec![model], "up");
        assert!(schema.columns.is_empty());
        // A key named like an output column: the table holds both.
        let repeat = "[[surrogate_key]]\nname = \"NAME\"\ncolumns = [\"id\"]\n";
        let schema = star_schema(vec![keyed_model(dir.path(), repeat)], "up");
        assert!(!schema.schema_is_complete());
        // A spec that does not validate.
        let bad = "[[surrogate_key]]\nname = \"sk\"\ncolumns = []\n";
        let schema = star_schema(vec![keyed_model(dir.path(), bad)], "up");
        assert!(!schema.schema_is_complete());
    }

    /// A plain star over a complete in-project model expands to a known
    /// column list, so the reader's schema is complete (#2701).
    #[test]
    fn a_plain_star_over_a_complete_model_is_complete() {
        for sql in [
            "SELECT * FROM up",
            "SELECT *, upper(name) AS name_clean FROM up WHERE id > 0",
            "SELECT * FROM up u",
        ] {
            let schema = star_schema(
                vec![
                    make_model("up", "SELECT id, name FROM source.raw.users"),
                    make_model("reader", sql),
                ],
                "reader",
            );
            assert!(schema.has_star, "{sql}");
            assert!(schema.star_columns_complete, "{sql}");
            assert!(schema.schema_is_complete(), "{sql}");
        }
        // Transitively: a star over a star over a complete model.
        let schema = star_schema(
            vec![
                make_model("up", "SELECT id, name FROM source.raw.users"),
                make_model("mid", "SELECT * FROM up"),
                make_model("reader", "SELECT *, 1 AS one FROM mid"),
            ],
            "reader",
        );
        assert!(schema.schema_is_complete());
    }

    /// Every way the star's expansion is not provably the whole output.
    #[test]
    fn a_star_stays_incomplete_when_its_expansion_is_not_proven() {
        let up = || make_model("up", "SELECT id, name FROM source.raw.users");
        let other = || make_model("other", "SELECT id, total FROM source.raw.orders");
        let cases: Vec<(&str, Vec<Model>)> = vec![
            // Over a raw table, with or without a cached schema.
            ("SELECT * FROM source.raw.users", vec![]),
            // Over a model whose own star is over a raw table.
            (
                "SELECT * FROM mid",
                vec![make_model("mid", "SELECT * FROM source.raw.users")],
            ),
            // Qualified star and star modifiers.
            ("SELECT u.* FROM up u", vec![up()]),
            ("SELECT * EXCLUDE (name) FROM up", vec![up()]),
            ("SELECT * REPLACE (upper(name) AS name) FROM up", vec![up()]),
            // A name the star repeats: an explicit alias, or a joined column.
            ("SELECT *, upper(name) AS NAME FROM up", vec![up()]),
            (
                "SELECT * FROM up JOIN other USING (id)",
                vec![up(), other()],
            ),
            (
                "SELECT * FROM up JOIN other ON up.id = other.id",
                vec![up(), other()],
            ),
            // A CTE, a derived table, a set operation.
            ("WITH c AS (SELECT id FROM up) SELECT * FROM c", vec![up()]),
            ("SELECT * FROM (SELECT id FROM up) AS d", vec![up()]),
            ("SELECT * FROM up UNION ALL SELECT * FROM up", vec![up()]),
            // FROM shapes lineage does not list as star sources (red team).
            (
                "SELECT * FROM (up JOIN other ON up.id = other.id)",
                vec![up(), other()],
            ),
            ("SELECT * FROM up, (SELECT 1 AS extra)", vec![up()]),
            ("SELECT * FROM up AS u(x, y)", vec![up()]),
            (
                "SELECT * FROM up PIVOT (count(*) FOR name IN ('a', 'b'))",
                vec![up()],
            ),
            (
                "SELECT * FROM up LATERAL VIEW explode(array(1)) x AS tag",
                vec![up()],
            ),
            ("SELECT *, * FROM up", vec![up()]),
            (
                "SELECT * FROM up LEFT SEMI JOIN other ON up.id = other.id",
                vec![up(), other()],
            ),
            (
                "SELECT * FROM up LEFT ANTI JOIN other ON up.id = other.id",
                vec![up(), other()],
            ),
            // An upstream whose complete schema hides columns its own SQL adds.
            (
                "SELECT * FROM a",
                vec![
                    up(),
                    other(),
                    make_model(
                        "a",
                        "SELECT id FROM up UNION BY NAME SELECT total FROM other",
                    ),
                ],
            ),
            (
                "SELECT * FROM a",
                vec![
                    up(),
                    make_model("a", "SELECT id, unnest(name) AS s FROM up"),
                ],
            ),
        ];
        for (sql, mut models) in cases {
            models.push(make_model("reader", sql));
            let schema = star_schema(models, "reader");
            assert!(!schema.star_columns_complete, "{sql}");
            assert!(!schema.schema_is_complete(), "{sql}");
        }
        // A snapshot's table adds SCD2 columns the graph does not list.
        let mut snap = make_model("snap", "SELECT id, name, ts FROM source.raw.users");
        snap.config.strategy = toml::from_str(
            "type = \"snapshot\"\nunique_key = \"id\"\nstrategy = \"timestamp\"\nupdated_at = \"ts\"",
        )
        .unwrap();
        let schema = star_schema(
            vec![snap, make_model("reader", "SELECT * FROM snap")],
            "reader",
        );
        assert!(!schema.schema_is_complete());
        // A model that writes another table: a bare `FROM up` reads table
        // `up`, which this model does not write.
        let mut renamed = up();
        renamed.config.target.table = "users_v2".to_string();
        let mut reader = make_model("reader", "SELECT * FROM up");
        reader.config.depends_on = vec!["up".to_string()];
        let schema = star_schema(vec![renamed, reader], "reader");
        assert!(!schema.schema_is_complete());
    }

    #[test]
    fn test_select_star_over_derived_table_expands_inner_columns() {
        // `SELECT * FROM (<subquery>) AS alias` must expose the inner query's
        // output columns in the model's schema, not an empty column set.
        let models = vec![make_model(
            "ti",
            "SELECT * FROM (SELECT ts, id FROM raw.base) AS x \
             WHERE ts >= @start_date AND ts < @end_date",
        )];

        let project = Project::from_models(models).unwrap();
        let graph = build_semantic_graph(&project, &HashMap::new()).unwrap();

        let schema = graph.models.get("ti").expect("model present");
        assert!(schema.has_star);
        let names: Vec<&str> = schema.columns.iter().map(|c| c.name.as_str()).collect();
        assert!(names.contains(&"ts"), "expected ts in {names:?}");
        assert!(names.contains(&"id"), "expected id in {names:?}");
    }

    #[test]
    fn test_select_star_over_derived_table_missing_column() {
        // The negative case: a column the inner query does NOT project must
        // stay absent from the schema (so E020 still fires for it).
        let models = vec![make_model(
            "ti",
            "SELECT * FROM (SELECT id FROM raw.base) AS x",
        )];

        let project = Project::from_models(models).unwrap();
        let graph = build_semantic_graph(&project, &HashMap::new()).unwrap();

        let schema = graph.models.get("ti").expect("model present");
        let names: Vec<&str> = schema.columns.iter().map(|c| c.name.as_str()).collect();
        assert!(names.contains(&"id"), "expected id in {names:?}");
        assert!(!names.contains(&"ts"), "ts must be absent in {names:?}");
    }

    #[test]
    fn test_diamond_lineage() {
        let models = vec![
            make_model("a", "SELECT id, value FROM source.raw.data"),
            make_model("b", "SELECT id, value AS b_value FROM a"),
            make_model("c", "SELECT id, value AS c_value FROM a"),
            make_model(
                "d",
                "SELECT b.id, b.b_value, c.c_value FROM b JOIN c ON b.id = c.id",
            ),
        ];

        let project = Project::from_models(models).unwrap();
        let graph = build_semantic_graph(&project, &HashMap::new()).unwrap();

        // d should have edges from both b and c
        let d_edges: Vec<_> = graph
            .edges
            .iter()
            .filter(|e| &*e.target.model == "d")
            .collect();
        let d_sources: Vec<&str> = d_edges.iter().map(|e| &*e.source.model).collect();
        assert!(d_sources.contains(&"b"));
        assert!(d_sources.contains(&"c"));
    }

    #[test]
    fn test_star_expansion_from_model() {
        let models = vec![
            make_model("a", "SELECT id, name, email FROM source.raw.users"),
            make_model("b", "SELECT * FROM a"),
        ];

        let project = Project::from_models(models).unwrap();
        let graph = build_semantic_graph(&project, &HashMap::new()).unwrap();

        // b should inherit a's columns
        let b_schema = graph.model_schema("b").unwrap();
        assert!(b_schema.has_star);
        let b_col_names: Vec<&str> = b_schema.columns.iter().map(|c| c.name.as_str()).collect();
        assert!(b_col_names.contains(&"id"));
        assert!(b_col_names.contains(&"name"));
        assert!(b_col_names.contains(&"email"));
    }

    /// #2696: on Snowflake `orders` past `WITH "Orders"` is the CTE or the
    /// source table `orders`, by a session setting. A star over it expands
    /// neither one's columns.
    #[test]
    fn a_star_over_an_unsure_read_expands_neither_relation() {
        use crate::operand_check::{OperandDialect, TargetDialects};
        let models = vec![make_model(
            "reader",
            "WITH \"Orders\" AS (SELECT 1 AS cte_col) SELECT * FROM orders",
        )];
        let source_schemas = HashMap::from([(
            "orders".to_string(),
            vec![ColumnInfo {
                name: "source_col".to_string(),
                data_type: "STRING".to_string(),
                nullable: true,
            }],
        )]);
        let columns_on = |dialect: OperandDialect| {
            let project = Project::from_models_for_targets(
                models.clone(),
                &std::collections::BTreeSet::new(),
                &TargetDialects::uniform(Some(dialect).into()),
            )
            .unwrap();
            let graph = build_semantic_graph(&project, &source_schemas).unwrap();
            let schema = graph.model_schema("reader").unwrap();
            let names: Vec<String> = schema.columns.iter().map(|c| c.name.clone()).collect();
            (names, schema.star_columns_complete)
        };
        assert_eq!(columns_on(OperandDialect::Snowflake), (Vec::new(), false));
        // DuckDB reads the CTE.
        assert_eq!(
            columns_on(OperandDialect::DuckDb).0,
            vec!["cte_col".to_string()]
        );
    }

    /// #3038: on Snowflake `orders` may be either of two `WITH` names. A star
    /// over it inside a third `WITH` body is a lineage gap, and neither one's
    /// column is claimed. DuckDB reads the newer name.
    #[test]
    fn a_with_body_star_over_some_with_name_is_a_lineage_gap() {
        use crate::operand_check::{OperandDialect, TargetDialects};
        for with in [
            "\"Orders\" AS (SELECT b FROM raw.u), c AS (SELECT * FROM orders)",
            "c AS (WITH \"Orders\" AS (SELECT b FROM raw.u) SELECT * FROM orders)",
        ] {
            let sql = format!("WITH orders AS (SELECT a FROM raw.t), {with} SELECT * FROM c");
            let on = |dialect: OperandDialect| {
                let project = Project::from_models_for_targets(
                    vec![make_model("reader", &sql)],
                    &std::collections::BTreeSet::new(),
                    &TargetDialects::uniform(Some(dialect).into()),
                )
                .unwrap();
                let graph = build_semantic_graph(&project, &HashMap::new()).unwrap();
                let schema = graph.model_schema("reader").unwrap();
                let names: Vec<String> = schema.columns.iter().map(|c| c.name.clone()).collect();
                (names, schema.lineage_gaps.clone())
            };
            assert_eq!(
                on(OperandDialect::Snowflake),
                (Vec::new(), Some(vec![LineageGap::UnresolvedStar])),
                "{sql}"
            );
            assert_eq!(
                on(OperandDialect::DuckDb),
                (vec!["b".to_string()], Some(Vec::new())),
                "{sql}"
            );
        }
    }

    /// A star does not take a model's columns when no DAG edge reaches it
    /// (#1631), and `source_schemas` answers instead.
    ///
    /// The shape is a model whose NAME carries a dot, which is legal
    /// (`rocky-core/src/models.rs`, `test_filename_with_dot_in_stem`). A
    /// 2-part read is classified external by `classify_table_ref`, so no edge
    /// is derived — while the model map lookup on the same string HITS. That
    /// is the only way the direct branch reaches a model the reader does not
    /// depend on, which is why the test is built this way rather than with an
    /// ordinary bare read.
    ///
    /// Verified fix-sensitive with `scripts/mutation-check.sh`: reverting the
    /// gate makes this fail. An earlier version of this test used a 3-part
    /// read, whose `table_ref.name` is the whole dotted string, so the model
    /// lookup missed either way and the test guarded nothing.
    #[test]
    fn a_star_prefers_the_source_schema_when_no_edge_reaches_the_model() {
        let models = vec![
            make_model(
                "a2.fct_orders",
                "SELECT id, model_only_col FROM source.raw.o",
            ),
            make_model("zreader", "SELECT * FROM a2.fct_orders"),
        ];

        let mut source_schemas = HashMap::new();
        source_schemas.insert(
            "a2.fct_orders".to_string(),
            vec![ColumnInfo {
                name: "source_only_col".to_string(),
                data_type: "STRING".to_string(),
                nullable: true,
            }],
        );

        let project = Project::from_models(models).unwrap();
        let reader_deps = project
            .dag_nodes
            .iter()
            .find(|n| n.name == "zreader")
            .map(|n| n.depends_on.clone())
            .unwrap_or_default();
        assert!(
            !reader_deps.iter().any(|d| d == "a2.fct_orders"),
            "precondition: the 2-part read must derive no edge, else this test \
             proves nothing about binding on the edge; got {reader_deps:?}"
        );

        let graph = build_semantic_graph(&project, &source_schemas).unwrap();
        let reader = graph.model_schema("zreader").unwrap();
        let names: Vec<&str> = reader.columns.iter().map(|c| c.name.as_str()).collect();
        assert!(
            names.contains(&"source_only_col"),
            "the external table's own columns must win: {names:?}"
        );
        assert!(
            !names.contains(&"model_only_col"),
            "a model no edge reaches must not supply its columns: {names:?}"
        );
    }

    /// #1892's consequence here, stated as a test rather than left implicit.
    ///
    /// Removing the invented CTE edge removes the thing `reader_depends_on_it`
    /// above consults, so a `SELECT *` over a CTE named after a model stops
    /// taking that model's columns. It falls through to `source_schemas`,
    /// which is the same fall-through an external table of that name gets.
    ///
    /// This is a behaviour change, and it replaces a WRONG answer rather than
    /// a right one: the CTE's own columns are what the query returns, and the
    /// model's columns were never that. Resolving the star to the CTE body is
    /// the further fix, and it needs `lineage.rs` to carry those columns —
    /// #1867's half of the work.
    #[test]
    fn a_star_over_a_cte_no_longer_takes_the_shadowed_models_columns() {
        let models = vec![
            make_model("orders", "SELECT id, model_only_col FROM source.raw.o"),
            make_model(
                "zreader",
                "WITH orders AS (SELECT 1 AS cte_only_col) SELECT * FROM orders",
            ),
        ];

        let project = Project::from_models(models).unwrap();
        let reader_deps = project
            .dag_nodes
            .iter()
            .find(|n| n.name == "zreader")
            .map(|n| n.depends_on.clone())
            .unwrap_or_default();
        assert!(
            reader_deps.is_empty(),
            "the CTE shadows the model, so no edge is derived: {reader_deps:?}"
        );

        let graph = build_semantic_graph(&project, &HashMap::new()).unwrap();
        let reader = graph.model_schema("zreader").unwrap();
        let names: Vec<&str> = reader.columns.iter().map(|c| c.name.as_str()).collect();
        assert!(
            !names.contains(&"model_only_col"),
            "the shadowed model's columns are not what the query returns: {names:?}"
        );
    }

    /// #2307: the same shadowing for a source. A star over a CTE must not take
    /// the columns of an external source that shares the CTE's name.
    #[test]
    fn a_star_over_a_cte_does_not_take_the_shadowed_sources_columns() {
        let models = vec![make_model(
            "reader",
            "WITH t AS (SELECT 1 AS cte_only_col) SELECT * FROM t",
        )];
        let project = Project::from_models(models).unwrap();
        let sources = HashMap::from([(
            "t".to_string(),
            vec![ColumnInfo {
                name: "source_only_col".to_string(),
                data_type: "INT".to_string(),
                nullable: true,
            }],
        )]);
        let graph = build_semantic_graph(&project, &sources).unwrap();
        let reader = graph.model_schema("reader").unwrap();
        let names: Vec<&str> = reader.columns.iter().map(|c| c.name.as_str()).collect();
        assert!(!names.contains(&"source_only_col"), "{names:?}");
    }

    /// #2307: a star over an import CTE (`WITH t AS (SELECT * FROM t)`)
    /// passes the same-named external source through, with an edge per column.
    #[test]
    fn a_star_over_an_import_cte_expands_the_sources_columns() {
        let models = vec![make_model(
            "reader",
            "WITH t AS (SELECT * FROM t) SELECT * FROM t",
        )];
        let project = Project::from_models(models).unwrap();
        let sources = HashMap::from([(
            "t".to_string(),
            vec![ColumnInfo {
                name: "source_col".to_string(),
                data_type: "INT".to_string(),
                nullable: true,
            }],
        )]);
        let graph = build_semantic_graph(&project, &sources).unwrap();
        let reader = graph.model_schema("reader").unwrap();
        let names: Vec<&str> = reader.columns.iter().map(|c| c.name.as_str()).collect();
        assert_eq!(names, vec!["source_col"]);
        let trace = graph.trace_column("reader", "source_col");
        assert!(
            trace
                .iter()
                .any(|e| &*e.source.model == "t" && &*e.source.column == "source_col"),
            "{trace:?}"
        );
    }

    /// The expansion must not depend on which model the topological walk
    /// reaches first.
    ///
    /// DAG roots are walked alphabetically (`rocky-ir/src/dag.rs`, a min-heap),
    /// so a name-keyed lookup gives different answers for the same project
    /// depending on how the models sort. Binding on the edge removes that:
    /// both orderings must agree.
    #[test]
    fn star_expansion_does_not_depend_on_alphabetical_order() {
        let expand = |upstream: &str, reader: &str| {
            let models = vec![
                make_model(upstream, "SELECT id, name FROM source.raw.users"),
                make_model(reader, &format!("SELECT * FROM {upstream}")),
            ];
            let project = Project::from_models(models).unwrap();
            let graph = build_semantic_graph(&project, &HashMap::new()).unwrap();
            let mut names: Vec<String> = graph
                .model_schema(reader)
                .unwrap()
                .columns
                .iter()
                .map(|c| c.name.clone())
                .collect();
            names.sort();
            names
        };

        // `aaa` sorts before `zzz`, so the reader is walked first in one case
        // and second in the other.
        assert_eq!(
            expand("aaa_upstream", "zzz_reader"),
            expand("zzz_upstream", "aaa_reader"),
            "the same project must expand the same columns whichever model sorts first"
        );
    }

    #[test]
    fn test_star_expansion_from_source_schema() {
        let models = vec![make_model(
            "a",
            "SELECT * FROM catalog.schema.external_table",
        )];

        let mut source_schemas = HashMap::new();
        source_schemas.insert(
            "catalog.schema.external_table".to_string(),
            vec![
                ColumnInfo {
                    name: "col1".to_string(),
                    data_type: "STRING".to_string(),
                    nullable: true,
                },
                ColumnInfo {
                    name: "col2".to_string(),
                    data_type: "INT".to_string(),
                    nullable: false,
                },
            ],
        );

        let project = Project::from_models(models).unwrap();
        let graph = build_semantic_graph(&project, &source_schemas).unwrap();

        let a_schema = graph.model_schema("a").unwrap();
        assert_eq!(a_schema.columns.len(), 2);
        assert_eq!(a_schema.columns[0].name, "col1");
        assert_eq!(a_schema.columns[1].name, "col2");
    }

    #[test]
    fn test_trace_column() {
        let models = vec![
            make_model("a", "SELECT id, name FROM source.raw.users"),
            make_model("b", "SELECT id, name FROM a"),
            make_model("c", "SELECT id FROM b"),
        ];

        let project = Project::from_models(models).unwrap();
        let graph = build_semantic_graph(&project, &HashMap::new()).unwrap();

        // Trace c.id backward
        let trace = graph.trace_column("c", "id");
        assert!(!trace.is_empty());
        // Should find edges from b→c and a→b
        let source_models: Vec<&str> = trace.iter().map(|e| &*e.source.model).collect();
        assert!(source_models.contains(&"b"));
        assert!(source_models.contains(&"a"));
    }

    /// #2318: the issue's repro. `amount` is built with `*` over two models,
    /// so it has one value edge per operand, and still one output column.
    #[test]
    fn a_column_built_with_an_operator_traces_to_every_operand() {
        let models = vec![
            make_model("a", "SELECT 1 AS id, 2 AS x"),
            make_model("b", "SELECT 1 AS id, 3 AS y"),
            make_model(
                "m",
                "SELECT a.id, CAST(a.x * b.y AS DECIMAL(18, 2)) AS amount \
                 FROM a JOIN b ON a.id = b.id",
            ),
            make_model(
                "n",
                "WITH c AS (SELECT a.x * b.y AS amount FROM a JOIN b ON a.id = b.id) \
                 SELECT * FROM c",
            ),
        ];
        let project = Project::from_models(models).unwrap();
        let graph = build_semantic_graph(&project, &HashMap::new()).unwrap();

        for model in ["m", "n"] {
            let mut sources: Vec<(String, String, TransformKind)> = graph
                .trace_column(model, "amount")
                .into_iter()
                .map(|e| {
                    (
                        e.source.model.to_string(),
                        e.source.column.to_string(),
                        e.transform.clone(),
                    )
                })
                .collect();
            sources.sort_by(|l, r| (&l.0, &l.1).cmp(&(&r.0, &r.1)));
            assert_eq!(
                sources,
                vec![
                    ("a".to_string(), "x".to_string(), TransformKind::Expression),
                    ("b".to_string(), "y".to_string(), TransformKind::Expression),
                ],
                "{model}"
            );
            let outputs = graph
                .model_schema(model)
                .unwrap()
                .columns
                .iter()
                .filter(|c| c.name == "amount")
                .count();
            assert_eq!(outputs, 1, "{model}: one output column");
        }
    }

    #[test]
    fn test_upstream_downstream() {
        let models = vec![
            make_model("a", "SELECT 1 AS id"),
            make_model("b", "SELECT id FROM a"),
        ];

        let project = Project::from_models(models).unwrap();
        let graph = build_semantic_graph(&project, &HashMap::new()).unwrap();

        let a_schema = graph.model_schema("a").unwrap();
        assert_eq!(a_schema.downstream, vec!["b"]);
        assert!(a_schema.upstream.is_empty());

        let b_schema = graph.model_schema("b").unwrap();
        assert_eq!(b_schema.upstream, vec!["a"]);
        assert!(b_schema.downstream.is_empty());
    }

    #[test]
    fn test_transform_kind_tracked() {
        let models = vec![
            make_model("a", "SELECT id, amount FROM source.raw.orders"),
            make_model(
                "b",
                "SELECT id, CAST(amount AS BIGINT) AS amount_int FROM a",
            ),
        ];

        let project = Project::from_models(models).unwrap();
        let graph = build_semantic_graph(&project, &HashMap::new()).unwrap();

        let cast_edge = graph
            .edges
            .iter()
            .find(|e| &*e.target.model == "b" && &*e.target.column == "amount_int");
        assert!(cast_edge.is_some());
        assert_eq!(cast_edge.unwrap().transform, TransformKind::Cast);
    }

    #[test]
    fn test_column_consumers() {
        let models = vec![
            make_model("a", "SELECT id, name FROM source.raw.users"),
            make_model("b", "SELECT id, name FROM a"),
            make_model("c", "SELECT id FROM a"),
        ];

        let project = Project::from_models(models).unwrap();
        let graph = build_semantic_graph(&project, &HashMap::new()).unwrap();

        // a.id is consumed by both b and c
        let consumers = graph.column_consumers("a", "id");
        let consumer_models: Vec<&str> = consumers.iter().map(|e| &*e.target.model).collect();
        assert!(consumer_models.contains(&"b"));
        assert!(consumer_models.contains(&"c"));
        assert_eq!(consumers.len(), 2);

        // a.name is consumed by b only
        let name_consumers = graph.column_consumers("a", "name");
        assert_eq!(name_consumers.len(), 1);
        assert_eq!(&*name_consumers[0].target.model, "b");

        // c.id has no consumers (leaf model)
        let leaf_consumers = graph.column_consumers("c", "id");
        assert!(leaf_consumers.is_empty());
    }

    #[test]
    fn test_trace_column_downstream() {
        let models = vec![
            make_model("a", "SELECT id, name FROM source.raw.users"),
            make_model("b", "SELECT id, name FROM a"),
            make_model("c", "SELECT id, name FROM b"),
            make_model("d", "SELECT id FROM c"),
        ];

        let project = Project::from_models(models).unwrap();
        let graph = build_semantic_graph(&project, &HashMap::new()).unwrap();

        // a.id flows through b, c, d transitively
        let downstream = graph.trace_column_downstream("a", "id");
        let target_models: std::collections::HashSet<&str> =
            downstream.iter().map(|e| &*e.target.model).collect();
        assert!(target_models.contains("b"));
        assert!(target_models.contains("c"));
        assert!(target_models.contains("d"));

        // a.name flows through b and c but not d (d only selects id)
        let name_downstream = graph.trace_column_downstream("a", "name");
        let name_targets: std::collections::HashSet<&str> =
            name_downstream.iter().map(|e| &*e.target.model).collect();
        assert!(name_targets.contains("b"));
        assert!(name_targets.contains("c"));
        assert!(!name_targets.contains("d"));
    }

    #[test]
    fn test_trace_column_downstream_cycle_safe() {
        // Non-cyclic graph; verifies the visited set doesn't produce duplicate edges
        // when multiple paths converge on the same downstream node.
        let models = vec![
            make_model("a", "SELECT id FROM source.raw.data"),
            make_model("b", "SELECT id FROM a"),
            make_model("c", "SELECT id FROM a"),
            make_model("d", "SELECT b.id FROM b JOIN c ON b.id = c.id"),
        ];

        let project = Project::from_models(models).unwrap();
        let graph = build_semantic_graph(&project, &HashMap::new()).unwrap();

        // a.id reaches b, c, d — d through two paths but visited once
        let downstream = graph.trace_column_downstream("a", "id");
        let target_models: Vec<&str> = downstream.iter().map(|e| &*e.target.model).collect();
        assert!(target_models.contains(&"b"));
        assert!(target_models.contains(&"c"));
        assert!(target_models.contains(&"d"));
    }

    #[test]
    fn test_column_consumers_diamond() {
        let models = vec![
            make_model("a", "SELECT id, value FROM source.raw.data"),
            make_model("b", "SELECT id, value AS b_value FROM a"),
            make_model("c", "SELECT id, value AS c_value FROM a"),
            make_model(
                "d",
                "SELECT b.id, b.b_value, c.c_value FROM b JOIN c ON b.id = c.id",
            ),
        ];

        let project = Project::from_models(models).unwrap();
        let graph = build_semantic_graph(&project, &HashMap::new()).unwrap();

        // b.id is consumed by d
        let consumers = graph.column_consumers("b", "id");
        assert_eq!(consumers.len(), 1);
        assert_eq!(&*consumers[0].target.model, "d");

        // b.b_value is consumed by d
        let bv_consumers = graph.column_consumers("b", "b_value");
        assert_eq!(bv_consumers.len(), 1);
        assert_eq!(&*bv_consumers[0].target.model, "d");
    }

    #[test]
    fn row_selection_edges_resolve_aliases_and_stay_out_of_value_edges() {
        let models = vec![
            make_model("a", "SELECT id, status FROM source.raw.data"),
            make_model("b", "SELECT id, region FROM source.raw.regions"),
            make_model(
                "d",
                "SELECT x.id, y.region FROM a x JOIN b y ON x.id = y.id WHERE x.status = 'ok'",
            ),
        ];
        let project = Project::from_models(models).unwrap();
        let graph = build_semantic_graph(&project, &HashMap::new()).unwrap();

        // Value lineage unchanged: `a.status` feeds no output value of d.
        assert!(graph.column_consumers("a", "status").is_empty());

        let status = graph.row_selection_consumers("a", "status");
        assert_eq!(status.len(), 1);
        assert_eq!(&*status[0].target_model, "d");
        assert_eq!(status[0].kind, RowSelectionKind::Filter);
        assert!(status[0].affects_column("region"));

        let join_keys: Vec<_> = graph
            .row_selection_into("d", "region")
            .into_iter()
            .filter(|e| e.kind == RowSelectionKind::JoinKey)
            .map(|e| (e.source.model.to_string(), e.source.column.to_string()))
            .collect();
        assert!(join_keys.contains(&("a".to_string(), "id".to_string())));
        assert!(join_keys.contains(&("b".to_string(), "id".to_string())));
    }
}
